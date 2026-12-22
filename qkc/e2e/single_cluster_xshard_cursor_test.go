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
	"context"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// limitDeposits sets the gas budget for value transfers on one destination.
// Shard blocks inherit the genesis gas limit and reserve half for deposits.
func limitDeposits(t *testing.T, shard, count uint64) nodeOverride {
	return func(id uint64, genesis, _ map[string]any) {
		if id != shard {
			return
		}
		extra := shardGenesisExtra(t, genesis)
		extra.XShardGasLimit = count * params.XShardSendGas
		genesis["GasLimit"] = extra.XShardGasLimit * params.XShardGasLimitDivisor
		genesis["ExtraData"] = extra.Encode()
	}
}

// TestCrossShardDepositCursor checks that shards B and C advance their
// deposit cursors independently as the root chain advances.
//
//  1. Mine B before A, filter A's logs by destination and confirm A first.
//  2. Credit C with 11 wei and B with 22 wei. Only B finishes the first root.
//  3. Mine the next root block and resume on C with 33 wei from A.
//  4. Credit C with 44 wei from B and check its final balance of 88 wei.
//
// Closest scenarios in pyquarkchain's test_cluster.py
//
//   - test_broadcast_cross_shard_transactions_1x2 sends one transfer to each
//     destination. Here A sends a transfer to B between two transfers to C.
//   - test_broadcast_cross_shard_transactions_2x1 credits three deposits in
//     one block. Here C's gas limit allows only one deposit per block, so C
//     must resume processing the first root after the next root arrives.
//
// Like test_getLogs in test_jsonrpc.py, filter logs by address and topics.
// Here the Outbox logs identify which transfers each shard must execute.
func TestCrossShardDepositCursor(t *testing.T) {
	const shardC = 110003
	cluster := newE2EClustersWithExtraShards(t, 1, []uint64{shardC}, useSimulatedMining, limitDeposits(t, shardC, 1))[0]

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cluster.start(t)

	// 1. Mine shard B's first block (B1) before shard A's (A1).
	recipient := common.HexToAddress("0xcafe")
	b1, fromB := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardB, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardC, recipient, 44, 1},
	})
	a1, fromA := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardC, recipient, 11, 1},
		{shardB, recipient, 22, 1},
		{shardC, recipient, 33, 1},
	})
	// The Outbox indexes the destination, sender and recipient in that order.
	// Filtering for C must preserve the gap left by B's transfer at log 1.
	a := cluster.shardClient(ctx, t, shardA)
	logs, err := a.FilterLogs(ctx, ethereum.FilterQuery{
		BlockHash: &a1.Hash,
		Addresses: []common.Address{params.XShardOutboxAddress},
		Topics: [][]common.Hash{
			{vm.XShardSentMessageTopic}, {common.BigToHash(big.NewInt(shardC))}, nil, {common.BytesToHash(recipient[:])},
		},
	})
	require.NoError(t, err)
	require.Len(t, logs, 2)
	for i, index := range []int{0, 2} {
		require.Equal(t, a1.Hash, logs[i].BlockHash)
		require.Equal(t, a1.Transactions[index], logs[i].TxHash)
		require.Equal(t, fromA[index].logIndex, uint64(logs[i].Index))
	}
	// The first root block (R1) orders headers by chain ID, so C must
	// apply both transfers from A1 before the earlier transfer from B1.
	r1 := cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1, b1})
	require.Equal(t, a1.Hash, r1.ShardBlockHeaders[0].Hash, "R1 must confirm A1 before B1")

	// Check the deposit and the recipient's cumulative credit on this shard.
	// The root reference can advance while the cursor still points into R1.
	checkDeposit := func(shard uint64, block, root *e2eBlock, deposit transferDeposit, credit uint64, cursor types.XShardCursor) {
		t.Helper()
		mined := cluster.checkBlockDeposits(ctx, t, shard, block, recipient, credit, deposit)
		extra, err := mined.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, root.Hash, extra.PrevRootBlock)
		if shard == shardC {
			require.Equal(t, params.XShardSendGas, extra.XShardGasLimit)
			require.Equal(t, extra.XShardGasLimit, extra.XShardGasUsed)
		}
		require.Equal(t, cursor, extra.Cursor, "shard %d block %d", shard, block.Number)
	}

	// 2. C's first block (C1) has room for just the first deposit. B's next
	// block (B2) takes the middle transfer from A1 and skips B1 because it
	// came from B. B finishes R1 while C still has two deposits pending.
	c1 := cluster.mineBlock(ctx, t, nil, shardC, 1)
	checkDeposit(shardC, c1, r1, fromA[0], 11, types.XShardCursor{RootBlockHeight: 1, ShardBlockIndex: 1})
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	checkDeposit(shardB, b2, r1, fromA[1], 22, types.XShardCursor{RootBlockHeight: 2})

	// 3. The second root block (R2) confirms B2 and C1. C's next block (C2)
	// references R2 but resumes at A1's log 2 in R1. The deposit keeps log
	// index 2, while the cursor records its index in C's deposit list (1).
	r2 := cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{b2, c1})
	require.Equal(t, b2.Hash, r2.ShardBlockHeaders[0].Hash, "R2 must confirm B2 before C1")
	c2 := cluster.mineBlock(ctx, t, nil, shardC, 2)
	require.Equal(t, uint64(2), fromA[2].logIndex)
	checkDeposit(shardC, c2, r2, fromA[2], 44, types.XShardCursor{
		RootBlockHeight: 1, ShardBlockIndex: 1, XShardDepositIndex: 1,
	})

	// 4. C's third block spends its entire deposit budget on B1's transfer.
	// R2 has no deposits for C, so the cursor advances to root height 3.
	c3 := cluster.mineBlock(ctx, t, nil, shardC, 3)
	checkDeposit(shardC, c3, r2, fromB[0], 88, types.XShardCursor{RootBlockHeight: 3})
}

// TestRootRewardAndTransferOrder checks that root rewards and user transfers
// share the same deposit budget on shard A, the root reward shard.
//
//  1. Confirm two transfers from B in separate roots while A stays idle.
//  2. Pay each root's miner before the transfer confirmed by that root.
//  3. Mine one more block and check that neither payment repeats.
//
// In pyquarkchain's test_shard_state.py, test_xshard_for_two_root_blocks
// and test_xshard_gas_limit treat root rewards as free of gas. Here the
// reward pays no fee but uses the same 9,000 gas as a regular deposit.
func TestRootRewardAndTransferOrder(t *testing.T) {
	ctx, cluster := startSingleCluster(t, limitDeposits(t, shardA, 1))
	a := cluster.shardClient(ctx, t, shardA)
	rootMiner, recipient := common.Address{0x11}, common.Address{0xbe}

	// 1. Each root confirms one block from B. A has seen both roots by
	// the time it mines its first block, so it has four deposits waiting.
	send := func(height, amount uint64) (*e2eBlock, transferDeposit) {
		t.Helper()
		source, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardB, height, utils.DeveloperKey,
			[]crossShardTransfer{{shardA, recipient, amount, 1}})
		root := cluster.mineAndCheckRootBlock(ctx, t, nil, height, []*e2eBlock{source}, rootMiner)
		return root, deposits[0]
	}
	r1, first := send(1, 11)
	r2, second := send(2, 22)

	// 2. The cursor records the last paid deposit while work remains.
	// A reward occupies index 1 at shard index 0. The transfer that
	// follows it is deposit 0 of the first confirmed shard block.
	reward := func(root *e2eBlock) transferDeposit {
		return transferDeposit{
			sourceBlock: root.Hash, sender: rootMiner, recipient: rootMiner,
			value: root.CoinbaseAmount.ToInt(), gasPrice: new(big.Int),
		}
	}
	check := func(height uint64, want transferDeposit, cursor types.XShardCursor, credit int64, rewards *big.Int) {
		t.Helper()
		block := cluster.mineBlock(ctx, t, nil, shardA, height)
		mined, err := a.BlockByHash(ctx, block.Hash)
		require.NoError(t, err)
		extra, err := mined.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r2.Hash, extra.PrevRootBlock)
		require.Equal(t, params.XShardSendGas, extra.XShardGasUsed)
		require.Equal(t, cursor, extra.Cursor, "shard A block %d", height)
		require.Len(t, mined.Transactions(), 1)
		deposit := mined.Transactions()[0].Deposit()
		require.NotNil(t, deposit)
		got := observedTransferDeposit(t, deposit)
		require.Equal(t, want.sourceBlock, got.sourceBlock)
		require.Equal(t, want.logIndex, got.logIndex)
		require.Equal(t, want.sender, got.sender)
		require.Equal(t, want.recipient, got.recipient)
		require.Zero(t, want.value.Cmp(got.value))
		require.Zero(t, want.gasPrice.Cmp(got.gasPrice))
		require.Zero(t, big.NewInt(credit).Cmp(balanceChange(ctx, t, a, recipient, block.Hash)))
		require.Equal(t, rewards, balanceChange(ctx, t, a, rootMiner, block.Hash))
	}
	one := r1.CoinbaseAmount.ToInt()
	both := new(big.Int).Add(one, r2.CoinbaseAmount.ToInt())
	check(1, reward(r1), types.XShardCursor{RootBlockHeight: 1, XShardDepositIndex: 1}, 0, one)
	check(2, first, types.XShardCursor{RootBlockHeight: 1, ShardBlockIndex: 1}, 11, one)
	check(3, reward(r2), types.XShardCursor{RootBlockHeight: 2, XShardDepositIndex: 1}, 11, both)
	end := types.XShardCursor{RootBlockHeight: 3}
	check(4, second, end, 33, both)

	// 3. With no new root, A's cursor stays one height past R2.
	a5 := cluster.mineBlock(ctx, t, nil, shardA, 5)
	require.Empty(t, a5.Transactions)
	header, err := a.HeaderByHash(ctx, a5.Hash)
	require.NoError(t, err)
	extra, err := header.QKCExtra()
	require.NoError(t, err)
	require.Equal(t, end, extra.Cursor)
	require.Zero(t, extra.XShardGasUsed)
	require.Equal(t, big.NewInt(33), balanceChange(ctx, t, a, recipient, a5.Hash))
	require.Equal(t, both, balanceChange(ctx, t, a, rootMiner, a5.Hash))
}

// TestCrossShardDepositRestart checks that a confirmed deposit cursor
// survives a restart in the middle of a source block's deposit list.
//
//  1. Confirm three transfers from A and pay the first two on B.
//  2. Confirm B's partial progress and restart the same deployment.
//  3. Check the restored heads, cursor and balance.
//  4. Pay only the third transfer and check the following block is empty.
//
// This extends test_shard_state_recovery_from_root_block in pyquarkchain's
// test_shard_state.py by restarting the cluster with a pending deposit.
func TestCrossShardDepositRestart(t *testing.T) {
	cluster := newE2EClusters(t, 1, useSimulatedMining, limitDeposits(t, shardB, 2))[0]
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stop := cluster.start(t)
	recipient := common.Address{0xbe}

	// 1. The first root (R1) confirms all three transfers in A's first block
	// (A1). B's first block (B1) can only afford the first two.
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardB, recipient, 11, 1}, {shardB, recipient, 22, 1}, {shardB, recipient, 33, 1},
	})
	r1 := cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	checkPartial := func() {
		t.Helper()
		block := cluster.checkBlockDeposits(ctx, t, shardB, b1, recipient, 33, deposits[:2]...)
		extra, err := block.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r1.Hash, extra.PrevRootBlock)
		require.Equal(t, types.XShardCursor{RootBlockHeight: 1, ShardBlockIndex: 1, XShardDepositIndex: 1}, extra.Cursor)
	}
	checkPartial()

	// 2. A restarting shard selects its last root-confirmed block. The
	// second root (R2) must confirm B1 before we stop the cluster.
	r2 := cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{b1})
	stop()
	cluster.start(t)

	// 3. R2 is the restored root tip, but B1's cursor still points into R1.
	cluster.requireTip(ctx, t, 0, 2, r2.Hash)
	cluster.requireTip(ctx, t, shardA, 1, a1.Hash)
	cluster.requireTip(ctx, t, shardB, 1, b1.Hash)
	checkPartial()

	// 4. B resumes with A1's last transfer. R2 confirms no further payments.
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	paid := cluster.checkBlockDeposits(ctx, t, shardB, b2, recipient, 66, deposits[2])
	extra, err := paid.Header().QKCExtra()
	require.NoError(t, err)
	require.Equal(t, r2.Hash, extra.PrevRootBlock)
	require.Equal(t, types.XShardCursor{RootBlockHeight: 3}, extra.Cursor)
	b3 := cluster.mineBlock(ctx, t, nil, shardB, 3)
	require.Empty(t, b3.Transactions)
	cluster.checkBlockDeposits(ctx, t, shardB, b3, recipient, 66)
}
