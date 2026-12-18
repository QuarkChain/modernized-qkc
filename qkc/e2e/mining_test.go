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

// E2E Case 3 — Real Ethash mining rewards the shard miner. Staking lowers
// shard difficulty, while root discounts require a valid signer and unused quota.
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
		}
	})

	// 1. cluster mine fetches and submits real work for an empty A1.
	// The miner receives floor(123 / 2) wei after the dev reward tax.
	miner := common.Address{0xaa}
	before, err := a.BalanceAt(ctx, miner, nil)
	require.NoError(t, err)
	cmd := exec.CommandContext(ctx, filepath.Join(binDir, "cluster"), "mine", "--rpc", endpoints[1], "--coinbase", miner.Hex())
	output, err := cmd.CombinedOutput()
	require.NoError(t, err, "%s", output)
	a1, err := a.HeaderByNumber(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), a1.Number.Uint64())
	require.Equal(t, miner, a1.Coinbase)
	require.Equal(t, full, a1.QKCDifficulty())
	require.Equal(t, types.EmptyTxsHash, a1.TxHash)
	require.Zero(t, a1.GasUsed)
	extra, err := a1.QKCExtra()
	require.NoError(t, err)
	require.NotEqual(t, common.Hash{}, extra.MixHash)
	after, err := a.BalanceAtHash(ctx, miner, a1.Hash())
	require.NoError(t, err)
	require.Equal(t, big.NewInt(61), new(big.Int).Sub(after, before))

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

	// 2. R1 confirms A1. Stake one block's worth in each contract on A.
	mineFull(root, "root")
	require.Equal(t, full, getWork(t, ctx, a.Client(), "shard", sender).Difficulty.ToInt())
	for i, contract := range []common.Address{params.ShardStakingContractAddress, params.RootStakingContractAddress} {
		tx := signTx(t, 110001, &types.DynamicFeeTx{
			Nonce: uint64(i), To: &contract, Value: big.NewInt(params.Ether), Gas: 120_000,
			GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
		})
		sendTx(t, ctx, a, tx)
	}
	mineFull(a.Client(), "shard") // A2 locks both stakes.
	// The root must still use R1's confirmed state, even though A2 is mined.
	require.Zero(t, getWork(t, ctx, root, "root", sender).DiffDivider)
	mineFull(root, "root") // R2 confirms A2.

	// 3. Shard work reports the effective difficulty and accepts that proof.
	a3 := getWork(t, ctx, a.Client(), "shard", sender)
	require.Equal(t, discounted, a3.Difficulty.ToInt())
	nonce, mix := solve(a3, discounted)
	var accepted bool
	require.NoError(t, a.Client().CallContext(ctx, &accepted, "shard_submitWork", a3.SealHash, nonce, mix))
	require.True(t, accepted)

	// 4. R3 offers a discount. Only the staker can use it for this exact seal.
	r3 := getWork(t, ctx, root, "root", sender)
	require.Equal(t, full, r3.Difficulty.ToInt())
	require.Equal(t, hexutil.Uint64(10), r3.DiffDivider)
	nonce, mix = solve(r3, discounted)
	wrong, err := crypto.Sign(r3.SealHash[:], crypto.ToECDSAUnsafe([]byte{1}))
	require.NoError(t, err)
	err = root.CallContext(ctx, nil, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	sig, err := crypto.Sign(r3.SealHash[:], senderKey)
	require.NoError(t, err)
	require.NoError(t, root.CallContext(ctx, &accepted, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(sig)))
	require.True(t, accepted)

	// 5. R3 used the only slot. Even the correct signature cannot discount R4.
	r4 := getWork(t, ctx, root, "root", sender)
	require.Equal(t, r3.Number+1, r4.Number)
	require.Equal(t, full, r4.Difficulty.ToInt())
	require.Zero(t, r4.DiffDivider)
	nonce, mix = solve(r4, discounted)
	sig, err = crypto.Sign(r4.SealHash[:], senderKey)
	require.NoError(t, err)
	err = root.CallContext(ctx, nil, "root_submitWork", r4.SealHash, nonce, mix, hexutil.Bytes(sig))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	var tip struct {
		Number hexutil.Uint64
		Miner  common.Address
	}
	require.NoError(t, root.CallContext(ctx, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r3.Number, tip.Number)
	require.Equal(t, sender, tip.Miner)
}
