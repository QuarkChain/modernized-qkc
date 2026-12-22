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

//go:build unix

package e2e

import (
	"math/big"
	"os/exec"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/stretchr/testify/require"
)

// TestMiningAndPoSW checks when staking reduces mining difficulty on shard A
// and the root chain, who can use the root discount and who earns the reward.
//
// A1 and R1 denote the first blocks on shard A and the root chain. The staker
// (sender) delegates root signing to a separate account (signer). A third
// account (miner) mines A1, R1 and A3. All user transactions are sent in step 1.
//
//  1. On shard A, the staker deposits 1 QKC for one shard slot and 2 QKC
//     for two root slots, then calls setSigner(address) on the root staking
//     contract. Mine A1 with the CLI and check the transaction count (3),
//     miner, full difficulty (40) and nonzero Ethash mix hash.
//  2. Check that A2 offers the staker difficulty 4 while R1 has no discount.
//     Mine R1 at difficulty 40 to confirm A1. Each root block uses the stake
//     confirmed by its parent, so root_getWork for R2 now reports base
//     difficulty 40 and a divider of 10 even before A2 is mined.
//  3. The staker mines A2 at difficulty 4, using the only shard slot.
//     Check that A3 requires 40. Submit a discounted proof for A3 and
//     verify that the node rejects it and keeps A2 as the shard tip.
//  4. Submit the same discounted R2 proof unsigned, then signed by the
//     staker and finally by the delegate. Only the delegate's signature
//     succeeds. Check that R2 names the staker as its miner.
//  5. Mine A3 at full difficulty. Check that the staker receives R2's reward,
//     the delegate receives nothing and A3's miner earns 61 wei. A2 has
//     left A4's two-block window, so shard_getWork reports 4 for A4.
//  6. With one root slot left, submit R3 with the staker's own signature.
//     Check that difficulty 4 fails and difficulty 40 succeeds.
//  7. R3 consumes the last root slot even at full difficulty. Check that
//     R4 offers no discount. The node rejects the delegate's discounted
//     proof for R4 and keeps R3 as the root tip with the staker's signature.
//  8. Fetch fresh A4 work after R3. The shard window has not moved, so
//     the staker mines A4 at difficulty 4. Check that shard_getWork reports
//     40 for A5 because A4 now occupies the only shard slot.
//
// Closest scenarios in pyquarkchain's test_cluster.py
//
//   - test_get_work_from_slave toggles PoSW and compares work difficulty.
//     Here PoSW stays enabled and the test mines at both difficulties.
//   - test_posw_on_root_chain mocks a stake for one discounted root block.
//     Here the staker funds two slots on chain. A block mined at full
//     difficulty with an unauthorized signature consumes the second slot.
func TestMiningAndPoSW(t *testing.T) {
	// Below the adjustment factor (512), base difficulty stays constant.
	full, discounted := big.NewInt(40), big.NewInt(4) // dev DiffDivider = 10
	ctx, cluster := startSingleCluster(t, func(id uint64, genesis, rules map[string]any) {
		if id == shardB {
			return
		}
		rules["ConsensusType"] = string(params.ConsensusEthash)
		staking := rules["PoSW"].(map[string]any)
		staking["StakingEnabled"] = true
		staking["MinimumDifficulty"] = full.String()
		if id == 0 {
			genesis["Difficulty"] = full.String()
		} else {
			genesis["Mixhash"] = common.BigToHash(full).Hex()
			staking["WindowSize"] = 2
		}
	})
	a := cluster.shardClient(ctx, t, shardA)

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
	mineFull := func(chainID uint64) {
		t.Helper()
		work := cluster.getWork(ctx, t, chainID, miner)
		require.Equal(t, full, work.Difficulty.ToInt())
		nonce, mix := solve(work, full)
		var accepted bool
		require.NoError(t, cluster.miningRPC(ctx, chainID, &accepted, "submitWork", work.SealHash, nonce, mix))
		require.True(t, accepted)
	}

	// 1. Stake for one shard block and two root blocks on A and delegate root
	// signing. The CLI mines all three transactions in A1 at full difficulty.
	require.Equal(t, full, cluster.getWork(ctx, t, shardA, sender).Difficulty.ToInt())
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
		sendTx(t, ctx, a, signTx(t, shardA, tx))
	}
	cmd := exec.CommandContext(ctx, cluster.executable, "mine", "--rpc", cluster.shardRPC[shardA], "--coinbase", miner.Hex())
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

	// 2. Shard A can use the stake in A1 immediately. Each root block uses
	// the stakes confirmed by its parent, so R1 still uses the genesis state.
	require.Equal(t, discounted, cluster.getWork(ctx, t, shardA, sender).Difficulty.ToInt())
	require.Zero(t, cluster.getWork(ctx, t, 0, sender).DiffDivider)
	mineFull(0)

	// R1 confirms A1, so the delegate qualifies for the R2 discount before
	// A2 is mined. Root work reports the base difficulty and divider separately.
	r2 := cluster.getWork(ctx, t, 0, sender)
	require.Equal(t, hexutil.Uint64(2), r2.Number)
	require.Equal(t, full, r2.Difficulty.ToInt())
	require.Equal(t, hexutil.Uint64(10), r2.DiffDivider)
	require.Equal(t, discounted, posw.DiscountDifficulty(uint64(r2.DiffDivider), r2.Difficulty.ToInt()))

	// 3. A2 uses the staker's discounted shard difficulty.
	a2 := cluster.getWork(ctx, t, shardA, sender)
	require.Equal(t, discounted, a2.Difficulty.ToInt())
	nonce, mix := solve(a2, discounted)
	var accepted bool
	require.NoError(t, a.Client().CallContext(ctx, &accepted, "shard_submitWork", a2.SealHash, nonce, mix))
	require.True(t, accepted)

	// A2 consumed the only shard slot. A discounted proof must leave A2 canonical.
	head, err := a.HeaderByNumber(ctx, nil)
	require.NoError(t, err)
	a3 := cluster.getWork(ctx, t, shardA, sender)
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
	nonce, mix = solve(r2, discounted)
	err = clusterRPCCall(ctx, cluster.rootRPC, nil, "root_submitWork", r2.SealHash, nonce, mix)
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	wrong, err := crypto.Sign(r2.SealHash[:], senderKey)
	require.NoError(t, err)
	err = clusterRPCCall(ctx, cluster.rootRPC, nil, "root_submitWork", r2.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	sig, err := crypto.Sign(r2.SealHash[:], signerKey)
	require.NoError(t, err)
	require.NoError(t, clusterRPCCall(ctx, cluster.rootRPC, &accepted, "root_submitWork", r2.SealHash, nonce, mix, hexutil.Bytes(sig)))
	require.True(t, accepted)

	var tip struct {
		Number         hexutil.Uint64
		Miner          common.Address
		CoinbaseAmount hexutil.Big
		Signature      hexutil.Bytes
	}
	require.NoError(t, clusterRPCCall(ctx, cluster.rootRPC, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r2.Number, tip.Number)
	require.Equal(t, sender, tip.Miner)

	// 5. A3 credits R2's reward to the staker. The deposit pays no fee,
	// so the shard miner earns only the after-tax subsidy of floor(123 / 2).
	mineFull(shardA)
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
	a4 := cluster.getWork(ctx, t, shardA, sender)
	require.Equal(t, a3.Number+1, a4.Number)
	require.Equal(t, discounted, a4.Difficulty.ToInt())

	// 6. One root slot remains. With the staker's unauthorized signature,
	// the same R3 work must fail at discounted difficulty and pass at full difficulty.
	r3 := cluster.getWork(ctx, t, 0, sender)
	require.Equal(t, r2.Number+1, r3.Number)
	require.Equal(t, full, r3.Difficulty.ToInt())
	require.Equal(t, hexutil.Uint64(10), r3.DiffDivider)
	wrong, err = crypto.Sign(r3.SealHash[:], senderKey)
	require.NoError(t, err)
	nonce, mix = solve(r3, discounted)
	err = clusterRPCCall(ctx, cluster.rootRPC, nil, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	nonce, mix = solve(r3, full)
	require.NoError(t, clusterRPCCall(ctx, cluster.rootRPC, &accepted, "root_submitWork", r3.SealHash, nonce, mix, hexutil.Bytes(wrong)))
	require.True(t, accepted)

	// 7. R3 counts toward the quota even at full difficulty. The delegate
	// can no longer claim a discount for R4.
	r4 := cluster.getWork(ctx, t, 0, sender)
	require.Equal(t, r3.Number+1, r4.Number)
	require.Equal(t, full, r4.Difficulty.ToInt())
	require.Zero(t, r4.DiffDivider)
	nonce, mix = solve(r4, discounted)
	sig, err = crypto.Sign(r4.SealHash[:], signerKey)
	require.NoError(t, err)
	err = clusterRPCCall(ctx, cluster.rootRPC, nil, "root_submitWork", r4.SealHash, nonce, mix, hexutil.Bytes(sig))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	require.NoError(t, clusterRPCCall(ctx, cluster.rootRPC, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r3.Number, tip.Number)
	require.Equal(t, sender, tip.Miner)
	require.Equal(t, hexutil.Bytes(wrong), tip.Signature)

	// 8. R3 advanced the root tip but left the shard window unchanged.
	// Fetch fresh work for A4 and submit a seal valid only at the discount.
	a4AfterR3 := cluster.getWork(ctx, t, shardA, sender)
	require.Equal(t, a4.Number, a4AfterR3.Number)
	require.Equal(t, discounted, a4AfterR3.Difficulty.ToInt())
	nonce, mix = solve(a4AfterR3, discounted)
	require.NoError(t, a.Client().CallContext(ctx, &accepted, "shard_submitWork", a4AfterR3.SealHash, nonce, mix))
	require.True(t, accepted)

	// A4 now occupies the staker's only slot in A5's two-block window.
	a5 := cluster.getWork(ctx, t, shardA, sender)
	require.Equal(t, a4.Number+1, a5.Number)
	require.Equal(t, full, a5.Difficulty.ToInt())
}

// TestShardWorkAfterRootAdvance checks when an outstanding shard candidate
// becomes stale and which deposits its root reference allows it to include.
//
//  1. Request work on B before and after a root confirms a transfer from A.
//  2. Submit the earlier work and verify that B has not paid the deposit.
//  3. Reject the competing candidate after B advances.
//  4. Pay the deposit once on the new shard head.
//
// Like test_submit_work in pyquarkchain's test_miner.py, this rejects work
// on an old parent. Here a new root alone keeps the shard parent valid.
func TestShardWorkAfterRootAdvance(t *testing.T) {
	ctx, cluster := startSingleCluster(t)
	recipient := common.Address{0xbe}

	// 1. The first root (R1) confirms A's transfer. Both candidates for
	// B's first block (B1) still extend B's genesis, but only the new
	// candidate can see the deposit.
	r0, err := cluster.blockByNumber(ctx, 0, "0x0")
	require.NoError(t, err)
	require.NotNil(t, r0)
	before := cluster.getWork(ctx, t, shardB)
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, senderKey,
		[]crossShardTransfer{{shardB, recipient, 42, 1}})
	r1 := cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	after := cluster.getWork(ctx, t, shardB)
	require.Equal(t, before.Number, after.Number)
	require.NotEqual(t, before.SealHash, after.SealHash)

	// 2. The original root (R0) remains canonical, so B accepts the
	// earlier candidate with its original reference and no deposit.
	var accepted bool
	err = cluster.miningRPC(ctx, shardB, &accepted, "submitWork", before.SealHash, types.BlockNonce{}, common.Hash{})
	require.NoError(t, err)
	require.True(t, accepted)
	b1 := cluster.waitForBlock(ctx, t, shardB, 1, common.Hash{})
	unpaid := cluster.checkBlockDeposits(ctx, t, shardB, b1, recipient, 0)
	extra, err := unpaid.Header().QKCExtra()
	require.NoError(t, err)
	require.Equal(t, r0.Hash, extra.PrevRootBlock)

	// 3. Although the second candidate references R1, its parent is
	// no longer B's head. Submitting it must leave B1 in place.
	err = cluster.miningRPC(ctx, shardB, nil, "submitWork", after.SealHash, types.BlockNonce{}, common.Hash{})
	require.ErrorContains(t, err, mining.ErrStaleWork.Error())
	cluster.requireTip(ctx, t, shardB, 1, b1.Hash)

	// 4. B's second block references R1 and credits the transfer. A
	// further block must leave the recipient's balance unchanged.
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	paid := cluster.checkBlockDeposits(ctx, t, shardB, b2, recipient, 42, deposits[0])
	extra, err = paid.Header().QKCExtra()
	require.NoError(t, err)
	require.Equal(t, r1.Hash, extra.PrevRootBlock)
	b3 := cluster.mineBlock(ctx, t, nil, shardB, 3)
	cluster.checkBlockDeposits(ctx, t, shardB, b3, recipient, 42)
}
