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
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// TestCrossShardDepositCursor checks that shards B and C independently
// consume deposits from shard A's first block (A1). The second root block
// (R2) arrives before C has finished applying the deposits confirmed by R1.
func TestCrossShardDepositCursor(t *testing.T) {
	const shardC = 110003
	// Shard blocks keep the genesis gas limit. Deposits can use up to half
	// of that limit, so give C room for exactly one transfer per block.
	limitC := func(id uint64, genesis, _ map[string]any) {
		if id != shardC {
			return
		}
		extra := shardGenesisExtra(t, genesis)
		extra.XShardGasLimit = params.XShardSendGas
		genesis["GasLimit"] = extra.XShardGasLimit * params.XShardGasLimitDivisor
		genesis["ExtraData"] = extra.Encode()
	}
	cluster := newE2EClustersWithExtraShards(t, 1, []uint64{shardC}, useSimulatedMining, limitC)[0]

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cluster.start(t)

	// Mine B1 first. R1 orders the headers by chain ID, so C must apply
	// both transfers from A1 before the earlier transfer from B1.
	recipient := common.HexToAddress("0xcafe")
	b1, fromB := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardB, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardC, recipient, 44, 1},
	})
	a1, fromA := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardC, recipient, 11, 1},
		{shardB, recipient, 22, 1},
		{shardC, recipient, 33, 1},
	})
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

	// C can only take the first transfer. B takes the middle transfer
	// from A1 and skips its own B1, finishing R1 independently of C.
	c1 := cluster.mineBlock(ctx, t, nil, shardC, 1)
	checkDeposit(shardC, c1, r1, fromA[0], 11, types.XShardCursor{RootBlockHeight: 1, ShardBlockIndex: 1})
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	checkDeposit(shardB, b2, r1, fromA[1], 22, types.XShardCursor{RootBlockHeight: 2})

	// R2 confirms B2 and C1 while C still has two transfers pending from R1.
	// A1's log 2 is the second deposit for C. The cursor uses its zero-based
	// position in C's list (1), while the deposit keeps the original log index.
	r2 := cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{b2, c1})
	require.Equal(t, b2.Hash, r2.ShardBlockHeaders[0].Hash, "R2 must confirm B2 before C1")
	c2 := cluster.mineBlock(ctx, t, nil, shardC, 2)
	require.Equal(t, uint64(2), fromA[2].logIndex)
	checkDeposit(shardC, c2, r2, fromA[2], 44, types.XShardCursor{
		RootBlockHeight: 1, ShardBlockIndex: 1, XShardDepositIndex: 1,
	})

	// B1 supplies the last deposit. R2 has none for C, so the next
	// unprocessed root is R3 even though C3 spent its entire deposit budget.
	c3 := cluster.mineBlock(ctx, t, nil, shardC, 3)
	checkDeposit(shardC, c3, r2, fromB[0], 88, types.XShardCursor{RootBlockHeight: 3})
}
