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

// TestMultiClusterDropDeposit carries the following original notice.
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
	"path/filepath"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"
)

// startTwoConnectedClusters starts A and B, each with shards 110001, 110002 and
// any extraChainIDs. It connects B to A and waits for B to sync A's first root block.
func startTwoConnectedClusters(t *testing.T, extraChainIDs ...uint64) (context.Context, *e2eCluster, *e2eCluster, *poswshard.PoSW) {
	t.Helper()
	return startConnectedPair(t, newE2EClusters(t, 2, nil, extraChainIDs...))
}

func startConnectedPair(t *testing.T, clusters []*e2eCluster) (context.Context, *e2eCluster, *e2eCluster, *poswshard.PoSW) {
	t.Helper()
	a, b := clusters[0], clusters[1]
	a.start(t)
	b.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	t.Cleanup(func() { require.NoError(t, pow.Close()) })
	root := a.mineBlock(ctx, t, pow, 0, 1)
	b.setPeer(t, a, true)
	b.waitForRootDelivery(ctx, t, root)
	return ctx, a, b, pow
}

// TestMultiClusterTransactionBroadcast checks that A rejects an underpriced
// transaction and broadcasts valid transactions to the matching shards on B.
//
//  1. On A, submit a zero-tip transfer on shard 110001. After rejection,
//     reuse its nonce for a valid transfer. On 110002 submit an outbox transfer to 110001.
//  2. Before mining, check on A and B that each hash is pending only on its source shard.
//  3. B mines one block on each shard. On A and B, verify each receipt against
//     B's block, the sender and recipient nonces, and the locally credited amount.
//
// Covers the pool admission and relay in pyquarkchain's test_add_transaction
// and the account nonce change in test_get_primary_account_data (test_cluster.py).
func TestMultiClusterTransactionBroadcast(t *testing.T) {
	ctx, a, b, pow := startTwoConnectedClusters(t)
	recipient := common.HexToAddress("0xcafe")
	shards := []struct {
		id     uint64
		a, b   *ethclient.Client
		tx     *types.Transaction
		before *big.Int
		credit int64
	}{{id: 110001, credit: 12345}, {id: 110002}}
	for i := range shards {
		shard := &shards[i]
		shard.a = a.shardClient(ctx, t, shard.id)
		shard.b = b.shardClient(ctx, t, shard.id)
		nonce, err := shard.a.PendingNonceAt(ctx, utils.DeveloperAddr)
		require.NoError(t, err)
		shard.before, err = shard.a.BalanceAt(ctx, recipient, nil)
		require.NoError(t, err)
		require.Zero(t, nonce, "sender nonce at genesis on shard %d", shard.id)
		if i == 0 {
			transfer := types.DynamicFeeTx{Nonce: nonce, To: &recipient, Value: big.NewInt(shard.credit),
				Gas: params.TxGas, GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: new(big.Int)}
			lowTip := signShardTx(t, utils.DeveloperKey, shard.id, transfer)
			require.ErrorContains(t, shard.a.SendTransaction(ctx, lowTip), txpool.ErrTxGasPriceTooLow.Error())
			transfer.GasTipCap = big.NewInt(params.GWei)
			shard.tx = signShardTx(t, utils.DeveloperKey, shard.id, transfer)
		} else {
			transfer := crossShardTransfer{110001, recipient, 12346, 1}
			shard.tx = transfer.signedTx(t, utils.DeveloperKey, shard.id, nonce)
		}
		require.NoError(t, shard.a.SendTransaction(ctx, shard.tx))
	}
	for _, shard := range shards {
		waitForPendingTx(ctx, t, shard.b, shard.tx)
	}
	for _, shard := range shards {
		a.requireOnlyPendingTx(ctx, t, shard.id, utils.DeveloperAddr, shard.tx)
		b.requireOnlyPendingTx(ctx, t, shard.id, utils.DeveloperAddr, shard.tx)
	}
	for _, shard := range shards {
		block := b.mineBlock(ctx, t, pow, shard.id, 1)
		a.waitForBlock(ctx, t, shard.id, 1, block.Hash)
		wantBalance := new(big.Int).Add(shard.before, big.NewInt(shard.credit))
		for _, client := range []*ethclient.Client{shard.a, shard.b} {
			waitForReceipt(ctx, t, client, shard.tx.Hash(), block.Hash)
			nonce, err := client.NonceAtHash(ctx, utils.DeveloperAddr, block.Hash)
			require.NoError(t, err)
			require.Equal(t, shard.tx.Nonce()+1, nonce, "shard %d sender nonce", shard.id)
			inactiveNonce, err := client.NonceAtHash(ctx, recipient, block.Hash)
			require.NoError(t, err)
			require.Zero(t, inactiveNonce, "recipient never sent a transaction")
			balance, err := client.BalanceAtHash(ctx, recipient, block.Hash)
			require.NoError(t, err)
			require.Zerof(t, balance.Cmp(wantBalance), "shard %d recipient balance: got %s, want %s", shard.id, balance, wantBalance)
		}
	}
}

// TestMultiClusterCrossShardTransfer checks when a root-confirmed transfer
// from shard 110001 is credited on shard 110002, with B following A.
//
//  1. Disconnect the clusters. B mines an empty root. Each cluster mines the same
//     transfer in a different source block at height 1. Check delivery on both.
//  2. Reconnect and wait for A to sync B's empty root, then extend A's source chain.
//     B switches to A's branch and retains the deposit lists for both forks.
//  3. Mine a destination block before root confirmation and verify zero credit.
//     Confirm A's source chain, reimport the known blocks on B, and check that
//     only A's source deposit pays in B's next destination block.
//
// Covers the transfer, fork switch and known-block replay in pyquarkchain's
// test_broadcast_cross_shard_transactions (test_cluster.py).
func TestMultiClusterCrossShardTransfer(t *testing.T) {
	const source, destination = 110001, 110002
	ctx, a, b, pow := startTwoConnectedClusters(t)
	transfer := crossShardTransfer{destination, common.HexToAddress("0xcafe"), 54321, 1}
	fork := mineTransferFork(ctx, t, a, b, pow, source, []crossShardTransfer{transfer})

	destBefore := a.mineBlock(ctx, t, pow, destination, 1)
	for _, cluster := range []*e2eCluster{a, b} {
		cluster.checkBlockDeposits(ctx, t, destination, destBefore, transfer.recipient, 0)
	}

	root := a.mineAndCheckRootBlock(ctx, t, pow, 3, []*e2eBlock{fork.canonical, fork.tip, destBefore})
	b.waitForRootDelivery(ctx, t, root)
	for _, cluster := range []*e2eCluster{a, b} {
		balance, err := cluster.shardClient(ctx, t, destination).BalanceAt(ctx, transfer.recipient, nil)
		require.NoError(t, err)
		require.Zero(t, balance.Sign(), "cluster %s credited recipient before the next destination block", cluster.dir)
	}
	b.replayKnownShardBlocks(ctx, t, source, fork.canonical.Hash, fork.side.Hash)
	b.replayKnownShardBlocks(ctx, t, destination, destBefore.Hash)
	b.requireTip(ctx, t, source, 2, fork.tip.Hash)
	destAfter := b.mineBlock(ctx, t, pow, destination, 2)
	for _, cluster := range []*e2eCluster{a, b} {
		cluster.checkBlockDeposits(ctx, t, destination, destAfter, transfer.recipient, transfer.amount, fork.deposits...)
	}
}

// TestMultiClusterCrossShardTransferAcrossBlocks checks that B resumes deposit
// execution at the correct source log after importing A's destination block.
//
//  1. Limit shard 110002 to two deposits per block. On shard 110001, A mines
//     transfers of 11, 22 and 33 wei to one recipient and confirms them in root 2.
//  2. After B syncs root 2, A mines block 1 on shard 110002. On both clusters,
//     check that it executes the first two deposits in order and credits 33 wei.
//  3. B mines destination block 2. On both clusters, check that it executes
//     only the third deposit and that the recipient now has a total credit of 66 wei.
//
// Extends TestCluster/CrossShardTransfers from qkc/e2e/xshard_test.go.
func TestMultiClusterCrossShardTransferAcrossBlocks(t *testing.T) {
	const source, destination = 110001, 110002
	const budget = 2 * params.XShardSendGas
	clusters := newE2EClusters(t, 2, nil)
	for _, cluster := range clusters {
		path := filepath.Join(cluster.dir, e2eConfigFile(destination))
		cfg := readE2EConfig(t, path)
		eth := cfg["Eth"].(map[string]any)
		genesis := eth["Genesis"].(map[string]any)
		extra := decodeGenesisExtra(t, genesis["ExtraData"])
		extra.XShardGasLimit = budget
		genesis["ExtraData"] = extra.Encode()
		gasLimit := budget * params.XShardGasLimitDivisor
		genesis["GasLimit"] = gasLimit
		eth["Miner"] = map[string]any{"GasCeil": gasLimit, "Recommit": int64(miner.DefaultConfig.Recommit)}
		writeE2EConfig(t, path, cfg)
	}
	ctx, a, b, pow := startConnectedPair(t, clusters)
	recipient := common.HexToAddress("0xcafe")
	transfers := []crossShardTransfer{{destination, recipient, 11, 1}, {destination, recipient, 22, 1}, {destination, recipient, 33, 1}}
	sourceBlock, deposits := a.mineBlockWithCrossShardTransfers(ctx, t, pow, source, 1, utils.DeveloperKey, transfers)
	root := a.mineAndCheckRootBlock(ctx, t, pow, 2, []*e2eBlock{sourceBlock})
	b.waitForRootDelivery(ctx, t, root)
	first := a.mineBlock(ctx, t, pow, destination, 1)
	for _, cluster := range clusters {
		cluster.checkBlockDeposits(ctx, t, destination, first, recipient, 11+22, deposits[:2]...)
	}
	second := b.mineBlock(ctx, t, pow, destination, 2)
	for _, cluster := range clusters {
		cluster.checkBlockDeposits(ctx, t, destination, second, recipient, 11+22+33, deposits[2])
	}
}

// TestMultiClusterCrossShardTransferRootReorg checks that removing a root
// confirmation rolls back a cross-shard credit and that confirming the same
// source block again credits the recipient exactly once on the winning fork.
//
//  1. Disconnect A and B at root 1. On A, mine a transfer on shard 110001,
//     confirm it in root 2, and verify that shard 110002 pays the recipient.
//  2. On B, mine a competing root fork through height 3 that confirms an
//     empty destination block. Reconnect and check that A adopts B's higher-TD
//     fork and the recipient's balance returns to its pre-transfer value.
//  3. A confirms the original source block in root 4. On both clusters, check
//     that B's next destination block pays the deposit and the following block
//     leaves the balance unchanged.
//
// Extends pyquarkchain's test_broadcast_cross_shard_transactions (test_cluster.py)
// with the root-driven shard reorg in test_shard_reorg_by_adding_root_block
// (test_shard_state.py).
func TestMultiClusterCrossShardTransferRootReorg(t *testing.T) {
	const source, destination = 110001, 110002
	ctx, a, b, pow := startTwoConnectedClusters(t)
	b.setPeer(t, a, false)

	// The source block references the common root, so either fork can confirm it.
	transfer := crossShardTransfer{destination, common.HexToAddress("0xcafe"), 54321, 1}
	sourceBlock, deposits := a.mineBlockWithCrossShardTransfers(ctx, t, pow, source, 1, utils.DeveloperKey, []crossShardTransfer{transfer})
	payingRoot := a.mineAndCheckRootBlock(ctx, t, pow, 2, []*e2eBlock{sourceBlock})
	paid := a.mineBlock(ctx, t, pow, destination, 1)
	a.checkBlockDeposits(ctx, t, destination, paid, transfer.recipient, transfer.amount, deposits...)

	b.mineAndCheckRootBlock(ctx, t, pow, 2, nil)
	unpaid := b.mineBlock(ctx, t, pow, destination, 1)
	winningRoot := b.mineAndCheckRootBlock(ctx, t, pow, 3, []*e2eBlock{unpaid})
	require.NotNil(t, payingRoot.TotalDifficulty)
	require.NotNil(t, winningRoot.TotalDifficulty)
	require.Positive(t, winningRoot.TotalDifficulty.ToInt().Cmp(payingRoot.TotalDifficulty.ToInt()), "B's root fork must have higher TD")

	a.setPeer(t, b, true)
	a.waitForRootDelivery(ctx, t, winningRoot)
	a.requireTip(ctx, t, destination, 1, unpaid.Hash)
	a.checkBlockDeposits(ctx, t, destination, unpaid, transfer.recipient, 0)

	confirmed := a.mineAndCheckRootBlock(ctx, t, pow, 4, []*e2eBlock{sourceBlock})
	b.waitForRootDelivery(ctx, t, confirmed)
	credited := b.mineBlock(ctx, t, pow, destination, 2)
	next := b.mineBlock(ctx, t, pow, destination, 3)
	for _, cluster := range []*e2eCluster{a, b} {
		cluster.checkBlockDeposits(ctx, t, destination, credited, transfer.recipient, transfer.amount, deposits...)
		cluster.checkBlockDeposits(ctx, t, destination, next, transfer.recipient, transfer.amount)
	}
}

// TestMultiClusterDropDeposit checks that a recipient loses a cross-shard
// payment when the winning root chain confirms a different source block
// that contains no transfer.
//
// A is the sending shard, B is the receiving shard, and R is the root
// chain. A number gives the block height. A prime marks the competing
// cluster's block at that height, so A1 and A1' share a parent.
//
//  1. The clusters start disconnected. On the first cluster, A1 sends
//     42 wei to a recipient on B. R1 confirms A1, then B1 credits the
//     recipient. A mines A2 on top of A1.
//  2. On the second cluster, A1' is empty. R1' confirms A1', and R2'
//     extends R1', giving this root chain a higher total difficulty than R1.
//  3. Connect the clusters. The first cluster adopts R2' and replaces A1
//     and A2 with A1'. Because B1 referenced the discarded R1, B returns
//     to genesis and the recipient's balance falls from 42 wei to zero.
//  4. B mines two blocks against R2'. Both are empty and the balance stays
//     at zero because the winning chain never confirmed the transfer.
//
// The related pyquarkchain test_broadcast_cross_shard_transactions in
// test_cluster.py includes the transfer on both branches.
func TestMultiClusterDropDeposit(t *testing.T) {
	clusters := newE2EClusters(t, 2, []nodeOverride{useSimulatedMining})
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

	a1, deposits := paid.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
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

	sibling := empty.mineBlock(ctx, t, nil, shardA, 1)
	require.Equal(t, a1.ParentHash, sibling.ParentHash)
	require.NotEqual(t, a1.Hash, sibling.Hash)
	require.Empty(t, sibling.Transactions)
	// A sends B an empty deposit list for A1'. B needs that list to accept
	// the root that confirms A1', even though it has nothing to credit.
	r1Fork := empty.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{sibling})
	require.Equal(t, r1.ParentHash, r1Fork.ParentHash)
	require.Equal(t, r1.TotalDifficulty, r1Fork.TotalDifficulty)
	r2Fork := empty.mineAndCheckRootBlock(ctx, t, nil, 2, nil)
	require.Equal(t, r1Fork.Hash, r2Fork.ParentHash)
	require.Positive(t, r2Fork.TotalDifficulty.ToInt().Cmp(r1.TotalDifficulty.ToInt()))

	paid.setPeer(t, empty, true)
	paid.waitForBlockByNumber(ctx, t, 0, "latest", r2Fork.Hash)
	paid.waitForBlockByNumber(ctx, t, shardA, "latest", sibling.Hash)
	paid.waitForBlockByNumber(ctx, t, shardB, "latest", b1.ParentHash)
	checkUnpaid()

	for height := uint64(1); height <= 2; height++ {
		block := paid.mineBlock(ctx, t, nil, shardB, height)
		mined := paid.checkBlockDeposits(ctx, t, shardB, block, recipient, 0)
		require.Empty(t, mined.Transactions())
		extra, err := mined.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r2Fork.Hash, extra.PrevRootBlock)
	}
}

// TestMultiClusterCrossShardTransfer1x2 checks routing from one source block
// to two destination shards, as in
// test_broadcast_cross_shard_transactions_1x2 in pyquarkchain's test_cluster.py.
//
//  1. Mine the same pair of transfers on competing branches of shard 110001.
//     Reconnect, sync B's empty root, and extend A's branch. After B switches,
//     check each destination's list for both source hashes.
//  2. Mine on 110002 before root confirmation and check zero credit. Confirm
//     A's branch, then check each destination credits only its own recipient and amount.
func TestMultiClusterCrossShardTransfer1x2(t *testing.T) {
	ctx, a, b, pow := startTwoConnectedClusters(t, 110003)
	transfers := []crossShardTransfer{{110002, common.HexToAddress("0xcafe"), 54321, 1}, {110003, common.HexToAddress("0xbeef"), 1234, 1}}
	fork := mineTransferFork(ctx, t, a, b, pow, 110001, transfers)
	before := a.mineBlock(ctx, t, pow, transfers[0].destination, 1)
	a.checkBlockDeposits(ctx, t, transfers[0].destination, before, transfers[0].recipient, 0)
	root := a.mineAndCheckRootBlock(ctx, t, pow, 3, []*e2eBlock{fork.canonical, fork.tip, before})
	b.waitForRootDelivery(ctx, t, root)

	for i, transfer := range transfers {
		height := uint64(1)
		if i == 0 {
			height = 2
		}
		block := a.mineBlock(ctx, t, pow, transfer.destination, height)
		for _, cluster := range []*e2eCluster{a, b} {
			cluster.checkBlockDeposits(ctx, t, transfer.destination, block, transfer.recipient, transfer.amount, fork.deposits[i])
		}
	}
}

type transferFork struct {
	canonical, side, tip *e2eBlock
	deposits             []transferDeposit
}

// mineTransferFork mines one transfer per destination in competing blocks at height one.
// After B adopts A's longer branch, both source hashes must still identify their own lists.
func mineTransferFork(ctx context.Context, t *testing.T, a, b *e2eCluster, pow *poswshard.PoSW, source uint64, transfers []crossShardTransfer) transferFork {
	t.Helper()
	b.setPeer(t, a, false)
	// The reconnect handshake advertises this root even if a one-off tip broadcast
	// would be missed. It confirms neither fork, so B can keep its own shard tip.
	checkpoint := b.mineAndCheckRootBlock(ctx, t, pow, 2, nil)
	canonical, deposits := a.mineBlockWithCrossShardTransfers(ctx, t, pow, source, 1, utils.DeveloperKey, transfers)
	side, sideDeposits := b.mineBlockWithCrossShardTransfers(ctx, t, pow, source, 1, utils.DeveloperKey, transfers, common.HexToAddress("0xb"))
	require.NotEqual(t, canonical.Hash, side.Hash)
	for i, transfer := range transfers {
		a.checkDeliveredDeposits(ctx, t, transfer.destination, canonical.Hash, deposits[i])
		b.checkDeliveredDeposits(ctx, t, transfer.destination, side.Hash, sideDeposits[i])
	}
	a.setPeer(t, b, true)
	a.waitForRootDelivery(ctx, t, checkpoint)
	b.requireTip(ctx, t, source, 1, side.Hash)
	tip := a.mineBlock(ctx, t, pow, source, 2)
	b.waitForBlock(ctx, t, source, 2, tip.Hash)
	b.waitForBlock(ctx, t, source, 1, canonical.Hash)
	for i, transfer := range transfers {
		b.checkDeliveredDeposits(ctx, t, transfer.destination, side.Hash, sideDeposits[i])
		b.checkDeliveredDeposits(ctx, t, transfer.destination, canonical.Hash, deposits[i])
	}
	return transferFork{canonical: canonical, side: side, tip: tip, deposits: deposits}
}

// TestMultiClusterCrossShardTransfer2x1 checks delivery from two source shards
// to one recipient and fee distribution, as in test_broadcast_cross_shard_transactions_2x1
// in pyquarkchain's test_cluster.py.
//
//  1. On A, shard 110001 mines two transfers and shard 110002 mines one.
//     All three pay the same address on shard 110003.
//  2. Confirm both source blocks in one root. A mines a destination block.
//     On A and B, check deposit order, each deposit's gas price and the total credited.
//     Check that both senders keep their genesis balances on the destination shard.
//     Mine another destination block and check that none of the deposits is credited again.
//  3. Confirm the destination fees and collect root rewards on shard 110001.
//     Reconcile senders, miners and recipient against issuance and burnt base fees.
func TestMultiClusterCrossShardTransfer2x1(t *testing.T) {
	const destination = 110003
	ctx, a, b, pow := startTwoConnectedClusters(t, destination)
	recipient := common.HexToAddress("0xcafe")
	// The second funded genesis account in qkc/config/dev uses private key 2.
	secondKey, err := crypto.ToECDSA(common.BigToHash(big.NewInt(2)).Bytes())
	require.NoError(t, err)
	firstTransfers := []crossShardTransfer{{destination, recipient, 54321, 1}, {destination, recipient, 5555, 3}}
	secondTransfers := []crossShardTransfer{{destination, recipient, 7787, 2}}
	firstBlock, first := a.mineBlockWithCrossShardTransfers(ctx, t, pow, 110001, 1, utils.DeveloperKey, firstTransfers)
	secondBlock, second := a.mineBlockWithCrossShardTransfers(ctx, t, pow, 110002, 1, secondKey, secondTransfers)
	require.Equal(t, first[0].logIndex, second[0].logIndex, "different source blocks should exercise the same log index")
	a.checkDeliveredDeposits(ctx, t, destination, firstBlock.Hash, first...)
	a.checkDeliveredDeposits(ctx, t, destination, secondBlock.Hash, second...)

	src1, src2 := a.shardClient(ctx, t, 110001), a.shardClient(ctx, t, 110002)
	dst := a.shardClient(ctx, t, destination)
	// The dev preset gives shard 110001 and the root a subsidy of 123 wei.
	// Shards retain half of each reward (rounded down). The other shards have zero subsidy.
	const subsidy = 123
	fees1 := checkSourceTransferCosts(ctx, t, src1, firstBlock, first[0].sender, firstTransfers, subsidy)
	fees2 := checkSourceTransferCosts(ctx, t, src2, secondBlock, second[0].sender, secondTransfers, 0)
	pendingBalance, err := dst.BalanceAt(ctx, recipient, nil)
	require.NoError(t, err)
	require.Zero(t, pendingBalance.Sign())
	firstRoot := a.waitForBlock(ctx, t, 0, 1, common.Hash{})
	root := a.mineAndCheckRootBlock(ctx, t, pow, 2, []*e2eBlock{firstBlock, secondBlock}, second[0].sender)
	require.Equal(t, second[0].sender, root.Miner)
	// At the dev tax rate of 1/2, root receives as much as the confirmed shard miners retained.
	wantRoot := new(big.Int).Add(fees1.sourceMiner, fees2.sourceMiner)
	wantRoot.Add(wantRoot, big.NewInt(subsidy))
	require.Equal(t, wantRoot, root.CoinbaseAmount.ToInt())
	b.waitForRootDelivery(ctx, t, root)
	const total = 54321 + 5555 + 7787
	paid := a.mineBlock(ctx, t, pow, destination, 1)
	for _, cluster := range []*e2eCluster{a, b} {
		cluster.checkBlockDeposits(ctx, t, destination, paid, recipient, total, first[0], first[1], second[0])
	}
	for _, sender := range []common.Address{first[0].sender, second[0].sender} {
		change := balanceChange(ctx, t, dst, sender, paid.Hash)
		require.Zerof(t, change.Sign(), "destination balance of sender %s changed by %s wei", sender, change)
	}
	next := a.mineBlock(ctx, t, pow, destination, 2)
	for _, cluster := range []*e2eCluster{a, b} {
		cluster.checkBlockDeposits(ctx, t, destination, next, recipient, total)
	}
	dstMiner := new(big.Int).Add(fees1.destinationMiner, fees2.destinationMiner)
	require.Equal(t, dstMiner, balanceChange(ctx, t, dst, paid.Miner, next.Hash))

	// Confirm the destination fees, then mine on the root coinbase shard to collect both roots.
	feeRoot := a.mineAndCheckRootBlock(ctx, t, pow, 3, []*e2eBlock{paid, next}, recipient)
	require.Equal(t, recipient, feeRoot.Miner)
	require.Equal(t, new(big.Int).Add(big.NewInt(subsidy), dstMiner), feeRoot.CoinbaseAmount.ToInt())
	b.waitForRootDelivery(ctx, t, feeRoot)
	settlement := a.mineBlock(ctx, t, pow, 110001, 2)
	b.waitForBlock(ctx, t, 110001, 2, settlement.Hash)
	require.Equal(t, big.NewInt(subsidy), firstRoot.CoinbaseAmount.ToInt())
	for _, confirmed := range []*e2eBlock{firstRoot, root, feeRoot} {
		require.Equal(t, confirmed.CoinbaseAmount.ToInt(), balanceChange(ctx, t, src1, confirmed.Miner, settlement.Hash))
	}

	// Sum actual balance changes across the affected accounts. The first shard subsidy
	// has paid both halves; the last shard block has paid only its local half so far.
	net := new(big.Int)
	for _, addr := range []common.Address{first[0].sender, firstBlock.Miner, firstRoot.Miner, root.Miner, feeRoot.Miner} {
		net.Add(net, balanceChange(ctx, t, src1, addr, settlement.Hash))
	}
	for _, addr := range []common.Address{second[0].sender, secondBlock.Miner} {
		net.Add(net, balanceChange(ctx, t, src2, addr, secondBlock.Hash))
	}
	for _, addr := range []common.Address{recipient, paid.Miner} {
		net.Add(net, balanceChange(ctx, t, dst, addr, next.Hash))
	}
	wantNet := big.NewInt(3*subsidy + 3*(subsidy/2))
	wantNet.Sub(wantNet, fees1.baseFeeBurn).Sub(wantNet, fees2.baseFeeBurn)
	require.Equal(t, wantNet, net, "issuance less burnt source base fees")
}

type transferFees struct {
	sourceMiner, destinationMiner, baseFeeBurn *big.Int
}

// checkSourceTransferCosts checks the sender debit and source miner income at the
// source block, then returns the fees to reconcile on the destination and root chains.
func checkSourceTransferCosts(ctx context.Context, t *testing.T, client *ethclient.Client, block *e2eBlock, sender common.Address, transfers []crossShardTransfer, subsidy int64) transferFees {
	t.Helper()
	header, err := client.HeaderByHash(ctx, block.Hash)
	require.NoError(t, err)
	receipts, err := client.BlockReceipts(ctx, rpc.BlockNumberOrHashWithHash(block.Hash, true))
	require.NoError(t, err)
	fees := transferFees{big.NewInt(subsidy / 2), new(big.Int), new(big.Int)}
	debit := new(big.Int)
	var index int
	for _, receipt := range receipts {
		if receipt.Type == types.DepositTxType {
			continue // root coinbase deposit on 110001 carries no fee
		}
		require.Less(t, index, len(transfers))
		transfer := transfers[index]
		index++
		debit.Add(debit, new(big.Int).SetUint64(transfer.amount))
		price := new(big.Int).Add(header.BaseFee, big.NewInt(transfer.tipGWei*params.GWei))
		require.Equal(t, price, receipt.EffectiveGasPrice)
		used := new(big.Int).SetUint64(receipt.GasUsed)
		sourceGas := new(big.Int).Mul(used, price)
		destinationGas := new(big.Int).Mul(new(big.Int).SetUint64(params.XShardSendGas), price)
		debit.Add(debit, sourceGas).Add(debit, destinationGas)
		burn := new(big.Int).Mul(used, header.BaseFee)
		fees.baseFeeBurn.Add(fees.baseFeeBurn, burn)
		tip := new(big.Int).Sub(sourceGas, burn)
		fees.sourceMiner.Add(fees.sourceMiner, tip.Div(tip, big.NewInt(2)))
		fees.destinationMiner.Add(fees.destinationMiner, destinationGas.Div(destinationGas, big.NewInt(2)))
	}
	require.Equal(t, len(transfers), index)
	require.Equal(t, debit.Neg(debit), balanceChange(ctx, t, client, sender, block.Hash))
	require.Equal(t, fees.sourceMiner, balanceChange(ctx, t, client, block.Miner, block.Hash))
	return fees
}
