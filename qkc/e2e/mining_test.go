// Copyright 2026-2027 The quarkchain Authors
// This file is part of the quarkchain library.
//
// The quarkchain library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The quarkchain library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the quarkchain library. If not, see <http://www.gnu.org/licenses/>.

//go:build e2e

package e2e

import (
	"context"
	"math/big"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"
)

// E2E Case 3 — Staking lowers shard mining difficulty. A delegated signer
// can use the staker's root discount, but the staker keeps the reward.
func testMiningAndPoSW(t *testing.T, binDir string) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	// Below the adjustment factor (512), base difficulty stays constant.
	full, discounted := big.NewInt(40), big.NewInt(4) // dev DiffDivider = 10
	root, a, _, endpoints := startCluster(t, ctx, binDir, func(file string, settings map[string]string) {
		if file == "slave-110002.toml" {
			return
		}
		settings["ConsensusType"] = `"POW_ETHASH"`
		settings["StakingEnabled"] = "true"
		settings["MinimumDifficulty"] = strconv.Quote(full.String())
		if file == "master.toml" {
			settings["Difficulty"] = strconv.Quote(full.String())
		} else {
			settings["Mixhash"] = strconv.Quote(common.BigToHash(full).Hex())
			settings["WindowSize"] = "2"
		}
	})

	miner := common.Address{0xaa}
	engine := &posw.PoSW{EthashVerifier: posw.NewEthashVerifier()}
	defer engine.Close()
	// A discounted seal must fail the full target. Otherwise an unauthorized
	// signer could mine the same block legitimately at ordinary difficulty.
	solve := func(work mining.RPCMiningWork, target *big.Int) (types.BlockNonce, common.Hash) {
		t.Helper()
		number := uint64(work.Number)
		for start := uint64(0); ; {
			nonce, mix, ok := engine.SearchNonce(ctx, number, work.SealHash, target, start)
			require.True(t, ok, "Ethash search for block %d failed", number)
			if target.Cmp(full) == 0 || engine.Verify(number, work.SealHash, nonce.Uint64(), mix, full) != nil {
				return nonce, mix
			}
			start = nonce.Uint64() + 1
		}
	}
	mineFull := func(client *rpc.Client, namespace string) {
		t.Helper()
		work := getWork(t, ctx, client, namespace, miner)
		require.Equal(t, full, work.Difficulty.ToInt())
		nonce, mix := solve(work, full)
		var accepted bool
		require.NoError(t, client.CallContext(ctx, &accepted, namespace+"_submitWork", work.SealHash, nonce, mix))
		require.True(t, accepted)
	}

	// 1. Stake for one shard block and two root blocks on A and delegate root
	// signing. The CLI mines all three transactions in A1 at full difficulty.
	require.Equal(t, full, getWork(t, ctx, a.Client(), "shard", sender).Difficulty.ToInt())
	signerKey := crypto.ToECDSAUnsafe([]byte{1})
	signer := crypto.PubkeyToAddress(signerKey.PublicKey)
	setSigner := append(crypto.Keccak256([]byte("setSigner(address)"))[:4], common.LeftPadBytes(signer[:], 32)...)
	for i, tx := range []*types.DynamicFeeTx{
		{To: &params.ShardStakingContractAddress, Value: big.NewInt(params.Ether)},
		{To: &params.RootStakingContractAddress, Value: big.NewInt(2 * params.Ether)},
		{To: &params.RootStakingContractAddress, Data: setSigner},
	} {
		tx.Nonce = uint64(i)
		tx.Gas = 120_000
		tx.GasFeeCap, tx.GasTipCap = big.NewInt(3*params.GWei), big.NewInt(params.GWei)
		sendTx(t, ctx, a, signTx(t, 110001, tx))
	}
	cmd := exec.CommandContext(ctx, filepath.Join(binDir, "cluster"), "mine", "--rpc", endpoints[1], "--coinbase", miner.Hex())
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	a1, err := a.BlockByNumber(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), a1.NumberU64())
	require.Equal(t, miner, a1.Coinbase())
	require.Equal(t, full, a1.Header().QKCDifficulty())
	require.Len(t, a1.Transactions(), 3)
	extra, err := a1.Header().QKCExtra()
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, extra.MixHash)

	// 2. R1 still uses genesis stakes. It confirms A1 for the next root.
	// A2 already qualifies for the shard discount before R1 confirms A1.
	require.Equal(t, discounted, getWork(t, ctx, a.Client(), "shard", sender).Difficulty.ToInt())
	require.Zero(t, getWork(t, ctx, root, "root", sender).DiffDivider)
	mineFull(root, "root")

	// 3. A2 uses the staker's discounted shard difficulty.
	a2 := getWork(t, ctx, a.Client(), "shard", sender)
	require.Equal(t, discounted, a2.Difficulty.ToInt())
	nonce, mix := solve(a2, discounted)
	var accepted bool
	require.NoError(t, a.Client().CallContext(ctx, &accepted, "shard_submitWork", a2.SealHash, nonce, mix))
	require.True(t, accepted)

	// A2 consumed the only shard slot. A discounted proof must leave A2 canonical.
	head, err := a.HeaderByNumber(ctx, nil)
	require.NoError(t, err)
	a3 := getWork(t, ctx, a.Client(), "shard", sender)
	require.Equal(t, a2.Number+1, a3.Number)
	require.Equal(t, full, a3.Difficulty.ToInt())
	nonce, mix = solve(a3, discounted)
	err = a.Client().CallContext(ctx, nil, "shard_submitWork", a3.SealHash, nonce, mix)
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	after, err := a.HeaderByNumber(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, head.Hash(), after.Hash())

	// 4. Submit the same discounted R2 proof unsigned, signed by the
	// staker, then signed by the delegate. Only the last may succeed.
	r2 := getWork(t, ctx, root, "root", sender)
	require.Equal(t, full, r2.Difficulty.ToInt())
	require.Equal(t, hexutil.Uint64(10), r2.DiffDivider)
	nonce, mix = solve(r2, discounted)
	err = root.CallContext(ctx, nil, "root_submitWork", r2.SealHash, nonce, mix)
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	wrong, err := crypto.Sign(r2.SealHash[:], senderKey)
	require.NoError(t, err)
	err = root.CallContext(ctx, nil, "root_submitWork", r2.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	sig, err := crypto.Sign(r2.SealHash[:], signerKey)
	require.NoError(t, err)
	require.NoError(t, root.CallContext(ctx, &accepted, "root_submitWork", r2.SealHash, nonce, mix, hexutil.Bytes(sig)))
	require.True(t, accepted)

	var tip struct {
		Number         hexutil.Uint64
		Miner          common.Address
		CoinbaseAmount hexutil.Big
		Signature      hexutil.Bytes
	}
	require.NoError(t, root.CallContext(ctx, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r2.Number, tip.Number)
	require.Equal(t, sender, tip.Miner)

	// 5. A3 credits R2's reward to the staker. The deposit pays no fee,
	// so the shard miner earns only the after-tax subsidy of floor(123 / 2).
	mineFull(a.Client(), "shard")
	checkReward := func(account common.Address, want *big.Int) {
		t.Helper()
		before, err := a.BalanceAt(ctx, account, big.NewInt(2))
		require.NoError(t, err)
		after, err := a.BalanceAt(ctx, account, big.NewInt(3))
		require.NoError(t, err)
		credited := new(big.Int).Sub(after, before)
		require.Zerof(t, credited.Cmp(want), "A3 credited %s wei to %s, want %s", credited, account, want)
	}
	require.Positive(t, tip.CoinbaseAmount.ToInt().Sign())
	checkReward(sender, tip.CoinbaseAmount.ToInt())
	checkReward(signer, common.Big0)
	checkReward(miner, big.NewInt(61))

	// A4's two-block window starts at A3. A2 drops out, so the staker regains the discount.
	a4 := getWork(t, ctx, a.Client(), "shard", sender)
	require.Equal(t, a3.Number+1, a4.Number)
	require.Equal(t, discounted, a4.Difficulty.ToInt())

	// 6. One root slot remains. With the staker's unauthorized signature,
	// the same R3 work must fail at discounted difficulty and pass at full difficulty.
	r3 := getWork(t, ctx, root, "root", sender)
	require.Equal(t, r2.Number+1, r3.Number)
	require.Equal(t, full, r3.Difficulty.ToInt())
	require.Equal(t, hexutil.Uint64(10), r3.DiffDivider)
	wrong, err = crypto.Sign(r3.SealHash[:], senderKey)
	require.NoError(t, err)
	nonce, mix = solve(r3, discounted)
	err = root.CallContext(ctx, nil, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	nonce, mix = solve(r3, full)
	require.NoError(t, root.CallContext(ctx, &accepted, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(wrong)))
	require.True(t, accepted)

	// 7. R3 counts toward the quota even at full difficulty. The delegate
	// can no longer claim a discount for R4.
	r4 := getWork(t, ctx, root, "root", sender)
	require.Equal(t, r3.Number+1, r4.Number)
	require.Equal(t, full, r4.Difficulty.ToInt())
	require.Zero(t, r4.DiffDivider)
	nonce, mix = solve(r4, discounted)
	sig, err = crypto.Sign(r4.SealHash[:], signerKey)
	require.NoError(t, err)
	err = root.CallContext(ctx, nil, "root_submitWork", r4.SealHash, nonce, mix, hexutil.Bytes(sig))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	require.NoError(t, root.CallContext(ctx, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r3.Number, tip.Number)
	require.Equal(t, sender, tip.Miner)
	require.Equal(t, hexutil.Bytes(wrong), tip.Signature)
}
