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

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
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
		extra := decodeGenesisExtra(t, genesis["ExtraData"])
		extra.XShardGasLimit = count * params.XShardSendGas
		genesis["GasLimit"] = extra.XShardGasLimit * params.XShardGasLimitDivisor
		genesis["ExtraData"] = extra.Encode()
	}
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
		source, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardB, height, utils.DeveloperKey,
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
