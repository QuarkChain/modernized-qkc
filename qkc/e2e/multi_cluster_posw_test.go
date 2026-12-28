// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

//go:build unix

package e2e

import (
	"context"
	"math/big"
	"path/filepath"
	"strconv"
	"testing"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/stretchr/testify/require"
)

const (
	poswDiffDivider   = 10
	poswStakePerBlock = params.Ether // 1 QKC in wei
)

// setTestPoSWRules gives one deposit one discounted block in a two-block window.
func setTestPoSWRules(rules map[string]any, enabled bool) {
	rules["StakingEnabled"] = enabled
	rules["StakePerBlock"] = strconv.FormatInt(poswStakePerBlock, 10)
	rules["DiffDivider"] = poswDiffDivider
	rules["WindowSize"] = 2
}

// TestMultiClusterShardPoSW checks that A and B agree on the staker's shard
// mining difficulty as blocks enter and leave the two-block window.
//
//  1. A locks the same stake on shards 110001 (PoSW disabled) and 110002 (enabled).
//  2. Once B syncs the stake, query both clusters. Only the enabled shard
//     discounts work for the staker. An unstaked miner still gets full difficulty.
//  3. B mines with the discount. After A syncs the block, both clusters must
//     offer full difficulty again because the staker used its one slot.
//  4. After another miner produces block 3, both clusters offer the discount again.
//
// Covers test_get_work_from_slave in pyquarkchain's test_cluster.py.
func TestMultiClusterShardPoSW(t *testing.T) {
	const disabled, enabled = 110001, 110002
	const baseDifficulty = 100
	clusters := newE2EClusters(t, 2, true, nil)
	for _, c := range clusters {
		for _, id := range []uint64{disabled, enabled} {
			path := filepath.Join(c.dir, e2eConfigFile(id))
			config := readE2EConfig(t, path)
			genesis := config["Eth"].(map[string]any)["Genesis"].(map[string]any)
			rules := genesis["Config"].(map[string]any)["QuarkChain"].(map[string]any)["PoSW"].(map[string]any)
			setTestPoSWRules(rules, id == enabled)
			// A factor larger than the base keeps the difficulty adjustment at zero.
			rules["AdjustmentFactor"] = baseDifficulty + 1
			genesis["Mixhash"] = common.BigToHash(big.NewInt(baseDifficulty)).Hex()
			rules["MinimumDifficulty"] = strconv.Itoa(baseDifficulty)
			writeE2EConfig(t, path, config)
		}
	}
	a, b := clusters[0], clusters[1]
	ctx, pow := startClusterPair(t, a, b)
	for _, id := range []uint64{disabled, enabled} {
		block := mineStakeDeposit(ctx, t, a, pow, id, params.ShardStakingContractAddress, nil)
		b.waitForBlock(ctx, t, id, 1, block.Hash)
	}
	for _, c := range clusters {
		require.Equal(t, big.NewInt(baseDifficulty), c.getWorkAtHeight(ctx, t, disabled, 2, utils.DeveloperAddr).Difficulty.ToInt())
		require.Equal(t, big.NewInt(baseDifficulty), c.getWorkAtHeight(ctx, t, enabled, 2, common.Address{0xbb}).Difficulty.ToInt())
		require.Equal(t, big.NewInt(baseDifficulty/poswDiffDivider), c.getWorkAtHeight(ctx, t, enabled, 2, utils.DeveloperAddr).Difficulty.ToInt())
	}
	work := b.getWorkAtHeight(ctx, t, enabled, 2, utils.DeveloperAddr)
	nonce, mix := discountedSeal(ctx, t, pow, work, big.NewInt(baseDifficulty))
	var accepted bool
	require.NoError(t, b.miningRPC(ctx, enabled, &accepted, "submitWork", work.SealHash, nonce, mix))
	require.True(t, accepted)
	block := b.waitForBlock(ctx, t, enabled, 2, common.Hash{})
	require.Equal(t, utils.DeveloperAddr, block.Miner)
	a.waitForBlock(ctx, t, enabled, 2, block.Hash)
	for _, c := range clusters {
		require.Equal(t, big.NewInt(baseDifficulty), c.getWorkAtHeight(ctx, t, enabled, 3, utils.DeveloperAddr).Difficulty.ToInt())
	}
	next := a.mineBlock(ctx, t, pow, enabled, 3, common.Address{0xbb})
	b.waitForBlock(ctx, t, enabled, 3, next.Hash)
	for _, c := range clusters {
		require.Equal(t, big.NewInt(baseDifficulty/poswDiffDivider), c.getWorkAtHeight(ctx, t, enabled, 4, utils.DeveloperAddr).Difficulty.ToInt())
	}
}

// TestMultiClusterRootPoSW checks that root mining at discounted difficulty
// requires the authorized signer and that both clusters enforce the staker's quota.
//
//  1. A locks one root mining slot on shard 110001 and sets a separate signer.
//     The discount becomes available after root block 2 confirms the deposit.
//  2. On B, submit the same discounted work unsigned, signed by the staker,
//     and signed by the authorized signer. B rejects the first two submissions,
//     accepts the third, and A syncs the resulting root block.
//  3. Both clusters report the quota is exhausted. Even the authorized signer
//     cannot use the discount again, but ordinary full-difficulty mining succeeds.
//  4. After another miner produces block 5, both clusters offer the discount again.
//
// Covers test_posw_on_root_chain in pyquarkchain's test_cluster.py.
func TestMultiClusterRootPoSW(t *testing.T) {
	const stakingChain = 110001
	clusters := newE2EClusters(t, 2, true, nil)
	for _, c := range clusters {
		path := filepath.Join(c.dir, e2eConfigFile(0))
		config := readE2EConfig(t, path)
		rules := config["Root"].(map[string]any)["Genesis"].(map[string]any)["Config"].(map[string]any)["PoSW"].(map[string]any)
		setTestPoSWRules(rules, true)
		writeE2EConfig(t, path, config)
	}
	a, b := clusters[0], clusters[1]
	ctx, pow := startClusterPair(t, a, b)
	signer, err := crypto.GenerateKey()
	require.NoError(t, err)
	address := crypto.PubkeyToAddress(signer.PublicKey)
	setSigner := append(crypto.Keccak256([]byte("setSigner(address)"))[:4], common.LeftPadBytes(address.Bytes(), 32)...)
	deposit := mineStakeDeposit(ctx, t, a, pow, stakingChain, params.RootStakingContractAddress, setSigner)
	require.Zero(t, a.getWorkAtHeight(ctx, t, 0, 2, utils.DeveloperAddr).DiffDivider, "unconfirmed stake")
	root := a.mineAndCheckRootBlock(ctx, t, pow, 2, []*e2eBlock{deposit})
	b.waitForRootDelivery(ctx, t, root)

	work := b.getWorkAtHeight(ctx, t, 0, 3, utils.DeveloperAddr)
	require.EqualValues(t, poswDiffDivider, work.DiffDivider)
	nonce, mix := discountedSeal(ctx, t, pow, work, work.Difficulty.ToInt())
	var accepted bool
	err = b.miningRPC(ctx, 0, &accepted, "submitWork", work.SealHash, nonce, mix)
	require.ErrorContains(t, err, "invalid Ethash proof of work", "unsigned discounted work")
	wrong, err := crypto.Sign(work.SealHash[:], utils.DeveloperKey)
	require.NoError(t, err)
	err = b.miningRPC(ctx, 0, &accepted, "submitWork", work.SealHash, nonce, mix, hexutil.Bytes(wrong))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	valid, err := crypto.Sign(work.SealHash[:], signer)
	require.NoError(t, err)
	require.NoError(t, b.miningRPC(ctx, 0, &accepted, "submitWork", work.SealHash, nonce, mix, hexutil.Bytes(valid)))
	require.True(t, accepted)
	signed := b.waitForBlock(ctx, t, 0, 3, common.Hash{})
	require.Equal(t, utils.DeveloperAddr, signed.Miner)
	a.waitForRootDelivery(ctx, t, signed)

	next := a.getWorkAtHeight(ctx, t, 0, 4, utils.DeveloperAddr)
	require.Zero(t, next.DiffDivider, "A must count the synced block against the quota")
	require.Zero(t, b.getWorkAtHeight(ctx, t, 0, 4, utils.DeveloperAddr).DiffDivider)
	nonce, mix = discountedSeal(ctx, t, pow, next, next.Difficulty.ToInt())
	valid, err = crypto.Sign(next.SealHash[:], signer)
	require.NoError(t, err)
	err = a.miningRPC(ctx, 0, &accepted, "submitWork", next.SealHash, nonce, mix, hexutil.Bytes(valid))
	require.ErrorContains(t, err, "invalid Ethash proof of work")
	full := a.mineBlock(ctx, t, pow, 0, 4, utils.DeveloperAddr)
	b.waitForRootDelivery(ctx, t, full)
	other := a.mineBlock(ctx, t, pow, 0, 5, common.Address{0xbb})
	b.waitForRootDelivery(ctx, t, other)
	for _, c := range clusters {
		require.EqualValues(t, poswDiffDivider, c.getWorkAtHeight(ctx, t, 0, 6, utils.DeveloperAddr).DiffDivider)
	}
}

// mineStakeDeposit locks one mining slot with the funded dev account in
// the first shard block. The root staking contract also takes setSigner calldata.
func mineStakeDeposit(ctx context.Context, t *testing.T, c *e2eCluster, pow *poswshard.PoSW, id uint64, contract common.Address, data []byte) *e2eBlock {
	t.Helper()
	client := c.shardClient(ctx, t, id)
	tx := signShardTx(t, utils.DeveloperKey, id, types.DynamicFeeTx{
		To: &contract, Value: big.NewInt(poswStakePerBlock), Data: data, Gas: 200_000,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	})
	require.NoError(t, client.SendTransaction(ctx, tx))
	waitForPendingTx(ctx, t, client, tx)
	block := c.mineBlock(ctx, t, pow, id, 1)
	waitForReceipt(ctx, t, client, tx.Hash(), block.Hash)
	return block
}

// discountedSeal picks a proof valid only at the discounted difficulty, so an
// ordinary PoW solution cannot mask a signature or quota validation failure.
func discountedSeal(ctx context.Context, t *testing.T, pow *poswshard.PoSW, work *mining.RPCMiningWork, base *big.Int) (types.BlockNonce, common.Hash) {
	t.Helper()
	discount := poswshard.DiscountDifficulty(poswDiffDivider, base)
	require.Negative(t, discount.Cmp(base))
	for start := uint64(0); ; {
		nonce, mix, ok := pow.SearchNonce(ctx, uint64(work.Number), work.SealHash, discount, start)
		require.True(t, ok, "discounted nonce search: %v", ctx.Err())
		if pow.Verify(uint64(work.Number), work.SealHash, nonce.Uint64(), mix, base) != nil {
			return nonce, mix
		}
		start = nonce.Uint64() + 1
	}
}
