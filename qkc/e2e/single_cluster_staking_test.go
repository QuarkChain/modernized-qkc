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

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// sendStakeTx calls a staking contract on A from the funded test account.
// An empty method deposits the call value through the contract's fallback.
func sendStakeTx(t *testing.T, ctx context.Context, a *ethclient.Client, nonce uint64, contract common.Address, value int64, method string) *types.Transaction {
	t.Helper()
	var data []byte
	if method != "" {
		data = crypto.Keccak256([]byte(method))[:4]
	}
	tx := signTx(t, shardA, &types.DynamicFeeTx{
		Nonce: nonce, To: &contract, Data: data, Value: big.NewInt(value), Gas: 120_000,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	})
	sendTx(t, ctx, a, tx)
	return tx
}

// checkLockedStake reads the first return word of getLockedStakes at the
// exact shard block. The second word identifies the mining signer.
func checkLockedStake(t *testing.T, ctx context.Context, a *ethclient.Client, contract common.Address, block *e2eBlock, want int64) {
	t.Helper()
	data := append(crypto.Keccak256([]byte("getLockedStakes(address)"))[:4], common.LeftPadBytes(sender[:], 32)...)
	result, err := a.CallContractAtHash(ctx, ethereum.CallMsg{To: &contract, Data: data}, block.Hash)
	require.NoError(t, err)
	require.Len(t, result, 64)
	got := new(big.Int).SetBytes(result[:32])
	require.Zerof(t, got.Cmp(big.NewInt(want)), "locked stake at block %d = %s, want %d", block.Number, got, want)
}

// TestRootStakeUnlock checks when unlocking and relocking on shard A
// change the root mining discount.
//
//  1. Lock one root slot and confirm it in the first root.
//  2. Unlock on A, reject early withdrawal and check the next root's work.
//  3. Confirm the unlock and check that the discount disappears.
//  4. Relock the same funds and restore the discount after confirmation.
//
// Like test_get_root_chain_stakes in pyquarkchain's test_shard_state.py,
// this checks locked stakes through the staking contract. Here we follow
// root work across confirmations without advancing the withdrawal clock.
func TestRootStakeUnlock(t *testing.T) {
	ctx, cluster := startSingleCluster(t, func(id uint64, _, rules map[string]any) {
		if id == 0 {
			rules["PoSW"].(map[string]any)["StakingEnabled"] = true
		}
	})
	a := cluster.shardClient(ctx, t, shardA)
	contract := params.RootStakingContractAddress
	// A separate miner produces every root, so the staker never uses a slot.
	miner := common.Address{0xaa}
	checkWork := func(height, divider uint64) {
		t.Helper()
		work := cluster.getWork(ctx, t, 0, sender)
		require.Equal(t, hexutil.Uint64(height), work.Number)
		require.Equal(t, hexutil.Uint64(divider), work.DiffDivider)
	}

	// 1. The first shard block (A1) locks one QKC. The first root (R1)
	// still uses the genesis state, then confirms A1 for the next root.
	stake := sendStakeTx(t, ctx, a, 0, contract, params.Ether, "")
	a1 := cluster.mineBlock(ctx, t, nil, shardA, 1)
	waitForReceipt(ctx, t, a, stake.Hash(), a1.Hash)
	checkLockedStake(t, ctx, a, contract, a1, params.Ether)
	checkWork(1, 0)
	cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1}, miner)

	// 2. Unlocking in A2 immediately removes the locked stake on A.
	// Withdrawal is still in its waiting period. R2 uses A1, the state
	// confirmed by its parent R1, so the staker still gets a discount.
	unlock := sendStakeTx(t, ctx, a, 1, contract, 0, "unlock()")
	withdraw := sendStakeTx(t, ctx, a, 2, contract, 0, "withdrawAll()")
	a2 := cluster.mineBlock(ctx, t, nil, shardA, 2)
	waitForReceipt(ctx, t, a, unlock.Hash(), a2.Hash)
	failed, err := a.TransactionReceipt(ctx, withdraw.Hash())
	require.NoError(t, err)
	require.Equal(t, a2.Hash, failed.BlockHash)
	require.Equal(t, types.ReceiptStatusFailed, failed.Status)
	checkLockedStake(t, ctx, a, contract, a2, 0)
	checkWork(2, 10)

	// 3. R2 confirms A2. R3 is the first root without the discount.
	cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{a2}, miner)
	checkWork(3, 0)

	// 4. Relocking sends no new value. R3 confirms the restored stake
	// in A3, so the discount returns for R4.
	lock := sendStakeTx(t, ctx, a, 3, contract, 0, "lock()")
	a3 := cluster.mineBlock(ctx, t, nil, shardA, 3)
	waitForReceipt(ctx, t, a, lock.Hash(), a3.Hash)
	checkLockedStake(t, ctx, a, contract, a3, params.Ether)
	checkWork(3, 0)
	cluster.mineAndCheckRootBlock(ctx, t, nil, 3, []*e2eBlock{a3}, miner)
	checkWork(4, 10)
}

// TestEpochRewardsAndStake checks subsidy rounding and staking eligibility
// at the first epoch boundary on the root chain and shard A.
//
//  1. Lock half a QKC for each chain.
//  2. Check full difficulty and both subsidies before the boundary.
//  3. Check the lower subsidies and the shard-only discount at height three.
//  4. Collect the second root payment and verify the total on A.
//
// This combines test_root_coinbase_decay in pyquarkchain's test_root_state.py
// with test_shard_coinbase_decay and test_posw_stake_by_block_decay_by_epoch
// in test_shard_state.py. Here the same stake funds both chains, but only
// the shard's stake requirement decays.
func TestEpochRewardsAndStake(t *testing.T) {
	ctx, cluster := startSingleCluster(t, func(id uint64, genesis, rules map[string]any) {
		if id == shardB {
			return
		}
		staking := rules["PoSW"].(map[string]any)
		staking["EpochInterval"] = 3
		staking["DecayFactor"] = "0.5"
		staking["StakingEnabled"] = true
		if id == shardA {
			staking["PoSWStakingDecayEnabled"] = true
			// Below the adjustment factor of 512, the base stays at 40.
			staking["MinimumDifficulty"] = "40"
			genesis["Mixhash"] = common.BigToHash(big.NewInt(40)).Hex()
		}
	})
	a := cluster.shardClient(ctx, t, shardA)
	rootMiner, shardMiner := common.Address{0xaa}, common.Address{0xbb}

	// 1. Both contracts require one QKC per slot in the first epoch.
	// Shard A's first block (A1) records both stakes. The first root (R1)
	// confirms A1, making the root stake visible to later candidates.
	const stake = params.Ether / 2
	sendStakeTx(t, ctx, a, 0, params.ShardStakingContractAddress, stake, "")
	sendStakeTx(t, ctx, a, 1, params.RootStakingContractAddress, stake, "")
	a1 := cluster.mineBlock(ctx, t, nil, shardA, 1)
	checkLockedStake(t, ctx, a, params.ShardStakingContractAddress, a1, stake)
	checkLockedStake(t, ctx, a, params.RootStakingContractAddress, a1, stake)
	cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})

	// 2. A2 credits the miner floor(123 / 2) = 61 wei. R2 gets the other
	// rounded share plus its own 123 wei. The R1 reward pays no gas fee.
	require.Equal(t, big.NewInt(40), cluster.getWork(ctx, t, shardA, sender).Difficulty.ToInt())
	require.Zero(t, cluster.getWork(ctx, t, 0, sender).DiffDivider)
	a2 := cluster.mineBlock(ctx, t, nil, shardA, 2, shardMiner)
	require.Equal(t, big.NewInt(61), balanceChange(ctx, t, a, shardMiner, a2.Hash))
	r2 := cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{a2}, rootMiner)
	require.Equal(t, big.NewInt(184), r2.CoinbaseAmount.ToInt())

	// 3. At height three, half a QKC buys a shard slot but still falls
	// short on the root chain. Both subsidies drop to floor(123 / 2) = 61
	// before the shard tax splits that subsidy into two 30-wei shares.
	require.Equal(t, big.NewInt(4), cluster.getWork(ctx, t, shardA, sender).Difficulty.ToInt())
	a3 := cluster.mineBlock(ctx, t, nil, shardA, 3, sender)
	before, err := a.BalanceAtHash(ctx, sender, a2.Hash)
	require.NoError(t, err)
	after, err := a.BalanceAtHash(ctx, sender, a3.Hash)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(30), new(big.Int).Sub(after, before))
	require.Equal(t, big.NewInt(184), balanceChange(ctx, t, a, rootMiner, a3.Hash))
	require.Zero(t, cluster.getWork(ctx, t, 0, sender).DiffDivider)
	r3 := cluster.mineAndCheckRootBlock(ctx, t, nil, 3, []*e2eBlock{a3}, rootMiner)
	require.Equal(t, big.NewInt(91), r3.CoinbaseAmount.ToInt())

	// 4. A4 pays R3's 91 wei on top of the 184 wei paid for R2 in A3.
	a4 := cluster.mineBlock(ctx, t, nil, shardA, 4)
	require.Equal(t, big.NewInt(275), balanceChange(ctx, t, a, rootMiner, a4.Hash))
}
