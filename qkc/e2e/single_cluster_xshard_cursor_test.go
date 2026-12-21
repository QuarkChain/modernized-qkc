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
