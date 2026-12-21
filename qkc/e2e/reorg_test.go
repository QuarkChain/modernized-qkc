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
	"github.com/stretchr/testify/require"
)

// TestMultiClusterDropDeposit checks that a root fork confirming an empty
// sibling of the source block removes the recipient's credit on shard B.
func TestMultiClusterDropDeposit(t *testing.T) {
	clusters := newE2EClusters(t, 2, useSimulatedMining)
	paid, empty := clusters[0], clusters[1]
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	paid.start(t)
	empty.start(t)

	recipient := common.Address{0xbe}
	const amount = 42
	dst := paid.shardClient(ctx, t, shardB)
	checkUnpaid := func() {
		t.Helper()
		balance, err := dst.BalanceAt(ctx, recipient, nil)
		require.NoError(t, err)
		require.Zero(t, balance.Sign(), "recipient balance on B = %s wei", balance)
	}

	// The clusters start disconnected. On the first cluster, shard A sends
	// 42 wei in its first block (A1). The first root block (R1) confirms A1,
	// so shard B credits the transfer in its first block (B1).
	a1, deposits := paid.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardB, recipient, amount, 1},
	})
	require.Len(t, a1.Transactions, 1)
	checkUnpaid()
	r1 := paid.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	b1 := paid.mineBlock(ctx, t, nil, shardB, 1)
	require.Len(t, b1.Transactions, 1)
	paid.checkBlockDeposits(ctx, t, shardB, b1, recipient, amount, deposits...)
	a2 := paid.mineBlock(ctx, t, nil, shardA, 2)
	require.Equal(t, a1.Hash, a2.ParentHash)

	// The second cluster confirms A1's empty sibling A1' in R1'. Both first
	// roots have the dev minimum difficulty. A tie leaves R1 in place, so
	// extend R1' with an empty root block (R2') before connecting the peers.
	sibling := empty.mineBlock(ctx, t, nil, shardA, 1)
	require.Equal(t, a1.ParentHash, sibling.ParentHash)
	require.NotEqual(t, a1.Hash, sibling.Hash)
	require.Empty(t, sibling.Transactions)
	r1Fork := empty.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{sibling})
	require.Equal(t, r1.ParentHash, r1Fork.ParentHash)
	require.Equal(t, r1.TotalDifficulty, r1Fork.TotalDifficulty)
	r2Fork := empty.mineAndCheckRootBlock(ctx, t, nil, 2, nil)
	require.Equal(t, r1Fork.Hash, r2Fork.ParentHash)
	require.Positive(t, r2Fork.TotalDifficulty.ToInt().Cmp(r1.TotalDifficulty.ToInt()))

	// The handshake advertises R2'. Its branch confirms A1' in place of A1,
	// so A drops A2. B1 references the orphaned R1, so B returns to genesis.
	paid.requestPeer(ctx, t, empty, true)
	paid.waitForBlockByNumber(ctx, t, 0, "latest", r2Fork.Hash)
	paid.waitForBlockByNumber(ctx, t, shardA, "latest", sibling.Hash)
	paid.waitForBlockByNumber(ctx, t, shardB, "latest", b1.ParentHash)
	checkUnpaid()

	// The first two blocks B mines on the new fork must both skip A1's deposit.
	for height := uint64(1); height <= 2; height++ {
		block := paid.mineBlock(ctx, t, nil, shardB, height)
		mined := paid.checkBlockDeposits(ctx, t, shardB, block, recipient, 0)
		require.Empty(t, mined.Transactions())
		extra, err := mined.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r2Fork.Hash, extra.PrevRootBlock)
	}
}
