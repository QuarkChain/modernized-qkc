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
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/stretchr/testify/require"
)

// TestRootConfirmationAndRewards checks confirmation order and payment of
// the root miner's reward.
//
//  1. Confirm one block per shard and check the subsidy and taxes.
//  2. Verify that only shard A credits the root miner.
//  3. Confirm two pending pairs in order, one per root block.
//  4. Look up the first root by hash and height after the tip advances.
//
// The closest scenario in pyquarkchain's test_cluster.py is
// test_create_shard_at_different_height. It checks header inclusion and
// root rewards as shards start at different root heights. Here both shards
// start at genesis, and the header limit lets us check confirmation order.
// The final lookup extends test_getRootBlockById and test_getRootBlockByHeight
// in test_jsonrpc.py to a historical root with two confirmed shard headers.
func TestRootConfirmationAndRewards(t *testing.T) {
	// Limit each shard to one header. If shard A still considers A1 unconfirmed
	// after R1, it returns only A1, so R2 cannot include A2. With [A1, A2],
	// the root builder could skip A1 and include A2, hiding the bug.
	ctx, cluster := startSingleCluster(t, func(id uint64, _, rules map[string]any) {
		if id != 0 {
			rules["MaxBlocksPerRootBlock"] = 1
		}
	})
	a := cluster.shardClient(ctx, t, shardA)
	b := cluster.shardClient(ctx, t, shardB)
	rootMiner := common.Address{0x11}
	// At the dev preset's 50% tax rate, the root gets each shard's rounded after-tax amount.
	const reward = 123 + 123/2 + 0 // Root subsidy + shard A tax + shard B tax

	confirm := func(height uint64, blockA, blockB *e2eBlock) common.Hash {
		t.Helper()
		root := cluster.mineAndCheckRootBlock(ctx, t, nil, height, []*e2eBlock{blockA, blockB}, rootMiner)
		// The shared check verifies membership. Root headers follow chain ID order.
		require.Equal(t, blockA.Hash, root.ShardBlockHeaders[0].Hash, "R%d must confirm A before B", height)
		require.Equal(t, rootMiner, root.Miner)
		require.Equal(t, big.NewInt(reward), root.CoinbaseAmount.ToInt(), "R%d reward", height)
		return root.Hash
	}
	checkBalance := func(shard *ethclient.Client, block *e2eBlock, want int64) {
		t.Helper()
		got, err := shard.BalanceAtHash(ctx, rootMiner, block.Hash)
		require.NoError(t, err)
		require.Zerof(t, got.Cmp(big.NewInt(want)), "root miner balance at %s = %s wei, want %d", block.Hash, got, want)
	}

	// 1. R1 confirms A1 and B1 and awards the root subsidy plus shard taxes.
	a1 := cluster.mineBlock(ctx, t, nil, shardA, 1)
	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	checkBalance(a, a1, 0)
	checkBalance(b, b1, 0)
	r1 := confirm(1, a1, b1)

	// 2. A2 and B2 both reference R1. Only A2 credits the root miner's 184 wei.
	a2 := cluster.mineBlock(ctx, t, nil, shardA, 2)
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	blockA, err := a.BlockByHash(ctx, a2.Hash)
	require.NoError(t, err)
	blockB, err := b.BlockByHash(ctx, b2.Hash)
	require.NoError(t, err)
	for _, block := range []*types.Block{blockA, blockB} {
		extra, err := block.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r1, extra.PrevRootBlock, "shard %d root reference", extra.ChainID)
	}
	require.Len(t, blockA.Transactions(), 1)
	require.Empty(t, blockB.Transactions())
	deposit := blockA.Transactions()[0].Deposit()
	require.NotNil(t, deposit)
	require.Equal(t, r1, deposit.SourceBlockHash)
	require.Zero(t, deposit.SourceLogIndex)
	require.Equal(t, &rootMiner, deposit.To)
	require.Zero(t, deposit.Value.CmpUint64(reward))
	checkBalance(a, a2, reward)
	checkBalance(b, b2, 0)

	// 3. Leave two blocks pending on each shard. R2 must confirm the oldest
	// pair, and R3 must pick up the remaining pair without new shard blocks.
	a3 := cluster.mineBlock(ctx, t, nil, shardA, 3)
	b3 := cluster.mineBlock(ctx, t, nil, shardB, 3)
	confirm(2, a2, b2)
	confirm(3, a3, b3)

	// 4. Both queries must still return R1 with the original pair of headers.
	byHeight, err := cluster.blockByNumber(ctx, 0, "0x1")
	require.NoError(t, err)
	require.NotNil(t, byHeight)
	require.Equal(t, r1, byHeight.Hash)
	var byHash e2eBlock
	require.NoError(t, clusterRPCCall(ctx, cluster.rootRPC, &byHash, "root_getBlockByHash", r1))
	require.Equal(t, *byHeight, byHash)
	require.Len(t, byHash.ShardBlockHeaders, 2)
	require.Equal(t, a1.Hash, byHash.ShardBlockHeaders[0].Hash)
	require.Equal(t, b1.Hash, byHash.ShardBlockHeaders[1].Hash)
}
