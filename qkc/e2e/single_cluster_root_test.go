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

// TestRootConfirmationAndRewards checks that each root block confirms up to
// MaxBlocksPerRootBlock pending blocks per shard, oldest first. Headers must
// appear in order of chain ID, then height. The root miner earns one subsidy
// plus taxes on the confirmed shard blocks. Only the first shard in ChainIDs
// credits that reward to the miner's account.
//
// Block names give the chain (R for root, A or B for a shard) followed by
// the block height.
//
//  1. Shards A and B mine A1 and B1 and report their headers to the master.
//     The master fetches both unconfirmed headers and includes them in R1.
//     R1's reward is the root subsidy plus shard taxes based on RewardTaxRate.
//  2. After the master broadcasts R1, both shards mark their first blocks
//     as confirmed. A2 and B2 both reference R1, but only A2 deposits the
//     reward into the root miner's account because A is first in ChainIDs.
//  3. The shards mine A3 and B3 before R2. With a per-shard limit of one,
//     R2 confirms A2 and B2. R3 then confirms A3 and B3 without further
//     shard mining. With a limit of two, R2 confirms A2, A3, B2 and B3 in order.
//  4. After the tip advances, look up R1 by height one and by its original
//     hash. Both queries must return R1 with the same two shard headers,
//     A1 followed by B1.
//
// The closest scenario in pyquarkchain's test_cluster.py is
// test_create_shard_at_different_height. It checks header inclusion and
// root rewards as shards start at different root heights. Here both shards
// start at genesis, and the header limit lets us check confirmation order.
// The final lookup extends test_getRootBlockById and test_getRootBlockByHeight
// in test_jsonrpc.py to a historical root with two confirmed shard headers.
func TestRootConfirmationAndRewards(t *testing.T) {
	t.Run("limit_1", func(t *testing.T) { testRootConfirmationAndRewards(t, 1) })
	t.Run("limit_2", func(t *testing.T) { testRootConfirmationAndRewards(t, 2) })
}

func testRootConfirmationAndRewards(t *testing.T, limit int) {
	// With a limit of one, shard A can return only A1 if it still considers A1
	// unconfirmed after R1. With [A1, A2], the root builder could skip A1 and
	// include A2, hiding the bug.
	ctx, cluster := startSingleCluster(t, func(id uint64, _, rules map[string]any) {
		if id != 0 {
			rules["MaxBlocksPerRootBlock"] = limit
		}
	})
	a := cluster.shardClient(ctx, t, shardA)
	b := cluster.shardClient(ctx, t, shardB)
	rootMiner := common.Address{0x11}
	// At the dev preset's 50% tax rate, each A block contributes 61 wei
	// after rounding and each B block contributes zero. The root subsidy is paid once.
	const (
		rootSubsidy   = 123
		taxPerPair    = 123/2 + 0
		onePairReward = rootSubsidy + taxPerPair
	)

	confirm := func(height uint64, wantReward int64, blocks ...*e2eBlock) common.Hash {
		t.Helper()
		root := cluster.mineAndCheckRootBlock(ctx, t, nil, height, blocks, rootMiner)
		// The shared check verifies membership. Headers are ordered by chain ID, then height.
		for i, block := range blocks {
			require.Equal(t, block.Hash, root.ShardBlockHeaders[i].Hash, "R%d shard header %d", height, i)
		}
		require.Equal(t, rootMiner, root.Miner)
		require.Equal(t, big.NewInt(wantReward), root.CoinbaseAmount.ToInt(), "R%d reward", height)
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
	r1 := confirm(1, onePairReward, a1, b1)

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
	require.Zero(t, deposit.Value.CmpUint64(onePairReward))
	checkBalance(a, a2, onePairReward)
	checkBalance(b, b2, 0)

	// 3. Leave two blocks pending on each shard. With a limit of two, R2
	// must confirm all four blocks.
	a3 := cluster.mineBlock(ctx, t, nil, shardA, 3)
	b3 := cluster.mineBlock(ctx, t, nil, shardB, 3)
	if limit == 2 {
		confirm(2, rootSubsidy+2*taxPerPair, a2, a3, b2, b3)
	} else {
		// A root block cannot confirm shard blocks newer than itself. Wait until
		// both pairs are eligible so the per-shard limit keeps A3 and B3 out of R2.
		waitForShardTimestamps(ctx, t, a3, b3)
		confirm(2, onePairReward, a2, b2)
		// R3 must pick up the remaining pair without new shard blocks.
		confirm(3, onePairReward, a3, b3)
	}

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
