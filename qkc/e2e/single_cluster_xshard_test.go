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
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/core/vm/program"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/stretchr/testify/require"
)

// TestCrossShardTransfers checks deposit order, gas use and total supply
// as shard A sends three transfers to shard B.
//
//  1. Mine all three transfers on A and prepay gas for B.
//  2. Verify that B credits nothing before root confirmation.
//  3. Confirm A's block and credit the root reward on A.
//  4. Process two deposits on B, leaving too little gas for a local transfer.
//  5. Execute the last deposit, then the local transfer.
//  6. Confirm the remaining blocks and check root rewards and total supply.
//
// Closest scenarios in pyquarkchain's test_cluster.py
//
//   - test_total_balance_handle_xshard_deposit queries a shard's balance
//     with and without a root hash. Here we sum balances across both shards
//     and include pending deposits, prepaid gas and unpaid shard taxes.
func TestCrossShardTransfers(t *testing.T) {
	cfg, err := config.LoadMaster("../config/dev/master.toml")
	require.NoError(t, err)
	const budget uint64 = 18_000
	ctx, cluster := startSingleCluster(t, func(id uint64, genesis, _ map[string]any) {
		if id != shardB {
			return
		}
		// Shard blocks inherit the genesis gas limit. The genesis header
		// commits to the portion reserved for cross-shard deposits.
		extra, err := types.DecodeQKCExtra(cfg.Slaves[1].Genesis.ExtraData)
		require.NoError(t, err)
		extra.XShardGasLimit = budget
		genesis["ExtraData"] = extra.Encode()
		genesis["GasLimit"] = budget * params.XShardGasLimitDivisor
	})
	a := cluster.shardClient(ctx, t, shardA)
	b := cluster.shardClient(ctx, t, shardB)
	clients := map[uint64]*ethclient.Client{shardA: a, shardB: b}
	mineShard := func(id, height uint64) (*types.Block, *e2eBlock) {
		t.Helper()
		block := cluster.mineBlock(ctx, t, nil, id, height)
		mined, err := clients[id].BlockByHash(ctx, block.Hash)
		require.NoError(t, err)
		return mined, block
	}
	recipient := common.Address{0xbe}
	rootMiner := common.Address{0x11}
	amounts := []int64{11, 22, 33}

	// 1. A1 includes all three Outbox calls and prepays gas on B.
	before, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	var value int64
	for i, amount := range amounts {
		sendToB(t, ctx, a, uint64(i), recipient, amount)
		value += amount
	}
	a1, a1Header := mineShard(shardA, 1)
	require.Len(t, a1.Transactions(), len(amounts))
	receipts, err := a.BlockReceipts(ctx, rpc.BlockNumberOrHashWithHash(a1.Hash(), false))
	require.NoError(t, err)
	require.Len(t, receipts, len(amounts))

	// In A1 the Outbox charges B's gas at each source transaction's effective
	// gas price and refunds the excess to the sender.
	var a1Fees, prepaidFees int64
	depositFees := make([]int64, len(receipts))
	for i, receipt := range receipts {
		require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
		price := receipt.EffectiveGasPrice.Int64()
		require.Less(t, price, a1.Transactions()[i].GasFeeCap().Int64())
		a1Fees += int64(receipt.GasUsed) * price
		depositFees[i] = int64(params.XShardSendGas) * price
		prepaidFees += depositFees[i]
	}
	after, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(value+a1Fees+prepaidFees), new(big.Int).Sub(before, after))

	// 2. B1 cannot spend any of the deposits until R1 confirms A1.
	checkBalance := func(block *types.Block, want int64) {
		t.Helper()
		balance, err := b.BalanceAtHash(ctx, recipient, block.Hash())
		require.NoError(t, err)
		require.Zerof(t, balance.Cmp(big.NewInt(want)), "balance at B%d = %s wei, want %d", block.NumberU64(), balance, want)
	}
	b1, b1Header := mineShard(shardB, 1)
	require.Empty(t, b1.Transactions())
	checkBalance(b1, 0)

	// The dev preset splits each 123-wei A subsidy into two 61-wei
	// shares, losing one wei to rounding. B has no subsidy. A1 burns
	// its London base fee and splits only the remaining tip.
	const shardShare, rootSubsidy = 123 / 2, 123
	a1Burn := int64(a1.GasUsed()) * a1.BaseFee().Int64()
	require.Positive(t, a1Burn)
	tips := a1Fees - a1Burn
	a1Tax := shardShare + tips/2

	// Include every genesis account and every new address this scenario touches.
	genesis := new(big.Int)
	accounts := map[*ethclient.Client][]common.Address{
		a: {a1.Coinbase(), rootMiner, recipient, params.XShardOutboxAddress},
		b: {b1.Coinbase(), rootMiner, recipient},
	}
	for i, shard := range []*ethclient.Client{a, b} {
		for addr, account := range cfg.Slaves[i].Genesis.Alloc {
			genesis.Add(genesis, account.Balance)
			accounts[shard] = append(accounts[shard], addr)
		}
	}
	checkSupply := func(delivered int, netIssued, pendingTax int64) {
		t.Helper()
		// Unexecuted deposits carry both value and prepaid gas.
		inFlight := pendingTax
		for i := delivered; i < len(amounts); i++ {
			inFlight += amounts[i] + depositFees[i]
		}
		total := big.NewInt(inFlight)
		for shard, addrs := range accounts {
			for _, addr := range addrs {
				balance, err := shard.BalanceAt(ctx, addr, nil)
				require.NoError(t, err)
				total.Add(total, balance)
			}
		}
		want := new(big.Int).Add(genesis, big.NewInt(netIssued))
		require.Zerof(t, total.Cmp(want), "supply after %d deposits = %s wei, want %s", delivered, total, want)
	}
	checkSupply(0, 2*shardShare-a1Burn, a1Tax)

	// 3. R1 confirms A1 and B1. A2 credits the root subsidy and A1's tax.
	r1 := cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1Header, b1Header}, rootMiner)
	a2 := cluster.mineBlock(ctx, t, nil, shardA, 2)
	reward, err := a.BalanceAtHash(ctx, rootMiner, a2.Hash)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(rootSubsidy+a1Tax), reward)
	netIssued := 4*shardShare + rootSubsidy - a1Burn // A1, A2 and R1
	checkSupply(0, netIssued, shardShare)            // A2's tax is still pending.

	checkDeposits := func(block *types.Block, first, count int) {
		t.Helper()
		extra, err := block.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r1.Hash, extra.PrevRootBlock)
		require.Equal(t, block.GasLimit()/params.XShardGasLimitDivisor, extra.XShardGasLimit)
		require.Equal(t, budget, extra.XShardGasLimit)
		require.Equal(t, uint64(count)*params.XShardSendGas, extra.XShardGasUsed)
		txs := block.Transactions()
		require.Len(t, txs, 2)
		for i, tx := range txs[:count] {
			dep := tx.Deposit()
			require.NotNil(t, dep)
			require.Equal(t, a1.Hash(), dep.SourceBlockHash)
			require.Equal(t, uint64(first+i), dep.SourceLogIndex)
			require.Equal(t, sender, dep.From)
			require.Equal(t, &recipient, dep.To)
			require.Equal(t, big.NewInt(amounts[first+i]), dep.Value.ToBig())
			require.Equal(t, params.XShardSendGas, dep.Gas)
			require.Equal(t, receipts[first+i].EffectiveGasPrice, dep.GasPrice.ToBig())
		}
	}

	// 4. B2's two deposits leave only 18,000 gas for the 21,000-gas transfer.
	local := signTx(t, shardB, &types.DynamicFeeTx{
		To: &recipient, Value: big.NewInt(42), Gas: params.TxGas,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	})
	sendTx(t, ctx, b, local)
	b2, b2Header := mineShard(shardB, 2)
	checkDeposits(b2, 0, 2)
	require.Equal(t, budget, b2.GasUsed())
	require.Less(t, b2.GasLimit()-b2.GasUsed(), local.Gas())
	checkBalance(b2, amounts[0]+amounts[1])
	checkSupply(2, netIssued, shardShare+(depositFees[0]+depositFees[1])/2)

	// 5. B3 uses the remaining gas for the transfer after the last deposit.
	b3, b3Header := mineShard(shardB, 3)
	checkDeposits(b3, 2, 1)
	require.Equal(t, local.Hash(), b3.Transactions()[1].Hash())
	require.Equal(t, params.XShardSendGas+params.TxGas, b3.GasUsed())
	checkBalance(b3, value+local.Value().Int64())

	// Only the local transfer burns the base fee. Half its tip awaits the next root.
	tip, err := local.EffectiveGasTip(b3.BaseFee())
	require.NoError(t, err)
	b3Burn := int64(params.TxGas) * b3.BaseFee().Int64()
	b3Tax := int64(params.TxGas) * tip.Int64() / 2
	netIssued -= b3Burn
	pendingTax := shardShare + prepaidFees/2 + b3Tax
	checkSupply(len(amounts), netIssued, pendingTax)

	// 6. R2 can only confirm shard blocks at or before its timestamp.
	// Wait for all three so A3 credits R2's subsidy and all the pending tax.
	cluster.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{a2, b2Header, b3Header}, rootMiner)
	a3 := cluster.mineBlock(ctx, t, nil, shardA, 3)
	paid, err := a.BalanceAtHash(ctx, rootMiner, a3.Hash)
	require.NoError(t, err)
	require.Equal(t, big.NewInt(rootSubsidy+pendingTax), new(big.Int).Sub(paid, reward))
	checkSupply(len(amounts), netIssued+rootSubsidy+2*shardShare, shardShare) // Only A3's tax remains.
}

// sendToB submits an Outbox move from the dev preset's second funded account.
func sendToB(t *testing.T, ctx context.Context, a *ethclient.Client, nonce uint64, to common.Address, amount int64) {
	t.Helper()
	outbox, err := abi.JSON(strings.NewReader(`[{"type":"function","name":"send","inputs":[
		{"type":"uint256"},{"type":"address"},{"type":"uint256"},{"type":"uint64"},{"type":"bool"},{"type":"bytes"}]}]`))
	require.NoError(t, err)
	data, err := outbox.Pack("send", big.NewInt(shardB), to, big.NewInt(amount), params.XShardSendGas, true, []byte{})
	require.NoError(t, err)
	// Prepay B's gas at the fee cap to cover any valid execution price.
	const feeCap = 3 * params.GWei
	tx := signTx(t, shardA, &types.DynamicFeeTx{
		Nonce: nonce, To: &params.XShardOutboxAddress, Data: data, Gas: 120_000,
		GasFeeCap: big.NewInt(feeCap), GasTipCap: big.NewInt(params.GWei),
		Value: big.NewInt(amount + int64(params.XShardSendGas)*feeCap),
	})
	sendTx(t, ctx, a, tx)
}

// TestCrossShardTransferReceipts checks which transaction hash identifies an
// incoming deposit on shard B and how its receipt counts gas within a block.
//
//  1. Shard A mines three transfers to B in its first block. A root block
//     confirms that block, making all three deposits eligible for payment.
//  2. Each block on B reserves 18,000 gas for deposits. B's first block pays
//     two deposits at 9,000 gas each. Each deposit's hash retrieves its mined
//     transaction and receipt on B. Looking up the source transaction hash
//     from A returns no receipt on B.
//  3. B's second block pays the last deposit at index 0, then includes a
//     local transfer at index 1. Cumulative gas starts over in this block:
//     the two receipts report 9,000 and 30,000 gas respectively.
//
// The receipt lookup follows pyquarkchain's
// test_getTransactionReceipt_on_xshard_transfer_after_enabling_EVM in test_jsonrpc.py.
func TestCrossShardTransferReceipts(t *testing.T) {
	ctx, cluster := startSingleCluster(t, limitDeposits(t, shardB, 2))
	b := cluster.shardClient(ctx, t, shardB)
	recipient := common.Address{0xbe}
	transfers := []crossShardTransfer{{shardB, recipient, 11, 1}, {shardB, recipient, 22, 1}, {shardB, recipient, 33, 1}}
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, senderKey, transfers)
	require.Len(t, a1.Transactions, len(transfers))
	root := cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	cluster.waitForRootDelivery(ctx, t, root)

	local := signTx(t, shardB, &types.DynamicFeeTx{
		To: &recipient, Value: big.NewInt(42), Gas: params.TxGas,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	})
	sendTx(t, ctx, b, local)
	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	require.Len(t, b1.Transactions, 2)
	require.Len(t, b2.Transactions, 2)

	checkDeposit := func(block *e2eBlock, index, sourceIndex int) {
		t.Helper()
		hash := block.Transactions[index]
		receipt := waitForReceipt(ctx, t, b, hash, block.Hash)
		require.Equal(t, uint8(types.DepositTxType), receipt.Type)
		require.Equal(t, uint(index), receipt.TransactionIndex)
		require.Equal(t, params.XShardSendGas, receipt.GasUsed)
		require.Equal(t, uint64(index+1)*params.XShardSendGas, receipt.CumulativeGasUsed)
		require.Equal(t, deposits[sourceIndex].gasPrice, receipt.EffectiveGasPrice)

		tx, pending, err := b.TransactionByHash(ctx, hash)
		require.NoError(t, err)
		require.False(t, pending)
		require.Equal(t, hash, tx.Hash())
		require.NotNil(t, tx.Deposit())
		require.Equal(t, deposits[sourceIndex], observedTransferDeposit(t, tx.Deposit()))
		_, err = b.TransactionReceipt(ctx, a1.Transactions[sourceIndex])
		require.ErrorIs(t, err, ethereum.NotFound)
	}
	checkDeposit(b1, 0, 0)
	checkDeposit(b1, 1, 1)
	checkDeposit(b2, 0, 2)
	receipt := waitForReceipt(ctx, t, b, local.Hash(), b2.Hash)
	require.Equal(t, uint(1), receipt.TransactionIndex)
	require.Equal(t, params.XShardSendGas+params.TxGas, receipt.CumulativeGasUsed)
}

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

// TestRootRewardAndTransferOrder checks how shard A resumes paying deposits
// when each block has room for only one. A pays the root miner because it
// is the first shard in ChainIDs. For each root, A pays that reward before
// crediting transfers from the shard blocks confirmed by the same root.
//
// A and B label shard blocks, R labels root blocks, and the number is the height.
//
//  1. On shard B, the sender transfers 11 wei in B1 and 22 wei in B2 to
//     the same recipient on A. R1 confirms B1 and R2 confirms B2. A
//     has mined no blocks yet, so both rewards and both transfers are pending.
//  2. A1 through A4 all reference R2. Each spends its 9,000-gas deposit
//     budget on one payment. A1 pays the R1 miner, A2 credits the 11 wei
//     from B1, A3 pays the R2 miner, and A4 credits the 22 wei from B2.
//     Each block resumes from its parent's cursor. After A4 the cursor
//     points to root height 3, the first height beyond R2.
//  3. Mine A5 with R2 still the latest root. The cursor stays at height 3
//     and deposit gas used is zero. The recipient still has the 33 wei
//     from B, and the root miner has received exactly the two rewards.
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

// TestCrossShardDepositCursor checks how each destination shard keeps track
// of the deposits it has paid. Each shard records its own position (the
// cursor), so B can finish a root's deposits while C is still paying them.
//
// A, B and C label shard blocks, R labels root blocks, and the number is the height.
//
//  1. B1 sends 44 wei to C. A1 then sends 11 to C, 22 to B and 33 to C.
//     Filtering A1's Outbox logs for C returns the original positions 0 and 2.
//     R1 confirms both blocks in chain ID order, putting A1 ahead of B1.
//  2. C has gas for one deposit per block. C1 pays the first 11 wei from A1.
//     B2 pays the 22 wei, the only deposit for B, so B's cursor moves past R1.
//  3. R2 confirms B2 and C1. C2 references this newer root and resumes
//     paying R1's deposits. It takes 33 wei from A1's log 2, bringing the
//     recipient's balance on C to 44 wei.
//  4. C3 pays the 44 wei from B1. The recipient now has 88 wei on C.
//     R2 contains no more deposits for C, so C's cursor advances to height 3.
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
	cluster := newE2EClusters(t, 1, false, []nodeOverride{useSimulatedMining, limitDeposits(t, shardC, 1)}, shardC)[0]

	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cluster.start(t)

	// 1. Mine shard B's first block (B1) before shard A's (A1).
	recipient := common.HexToAddress("0xcafe")
	b1, fromB := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardB, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardC, recipient, 44, 1},
	})
	a1, fromA := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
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

// TestCrossShardDepositRestart checks that shard B resumes at the first
// unpaid transfer after the cluster restarts. The cursor in B's block
// header records how far B has worked through the confirmed deposits.
//
// A and B label shard blocks, R labels root blocks, and the number is the height.
//
//  1. R1 confirms A1's transfers of 11, 22 and 33 wei to the same recipient
//     on B. B1 has gas for two deposits. It credits 33 wei in total and
//     records the second transfer as the last one paid.
//  2. R2 confirms B1. Restart the cluster using the same data directories
//     so B recovers from the block that recorded the two payments.
//  3. The root and shard heads are R2, A1 and B1. The recipient still has
//     33 wei on B, and B1's cursor still points to the second transfer in A1.
//  4. B2 pays A1's remaining 33 wei and advances past R2. B3 is empty,
//     and the recipient's balance stays at 66 wei.
//
// This extends test_shard_state_recovery_from_root_block in pyquarkchain's
// test_shard_state.py by restarting the cluster with a pending deposit.
func TestCrossShardDepositRestart(t *testing.T) {
	cluster := newE2EClusters(t, 1, false, []nodeOverride{useSimulatedMining, limitDeposits(t, shardB, 2)})[0]
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	stop := cluster.start(t)
	recipient := common.Address{0xbe}

	// 1. The first root (R1) confirms all three transfers in A's first block
	// (A1). B's first block (B1) can only afford the first two.
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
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
	require.NoError(t, stop(syscall.SIGTERM))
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

// TestFailedOutboxTransfer checks what the sender pays when an Outbox call
// on shard A fails. The Outbox requires the sender to fund both the transfer
// value and the gas for crediting the recipient on shard B.
//
//  1. Simulate an 11-wei transfer with the gas payment for B, then again
//     with just the 11 wei. Only the fully funded call succeeds. Submit
//     the underfunded transaction followed by a fully funded 22-wei transfer.
//  2. Shard A mines both in its first block. The first consumes its nonce
//     and all its source gas, emits no log and sends no value. The second
//     emits the block's first Outbox log. The sender has used two nonces
//     and paid source gas for both attempts, plus 22 wei and B's gas for
//     the successful transfer.
//  3. The first root block confirms A's block. B credits 22 wei in its
//     first block. Its second block is empty and the balance stays at 22.
//
// In pyquarkchain's test_shard_state.py, test_xshard_tx_insufficient_gas
// keeps the transaction out of the block. Here the source has enough gas
// to execute the call, so we check its fee as in test_failed_transaction_gas.
func TestFailedOutboxTransfer(t *testing.T) {
	ctx, cluster := startSingleCluster(t)
	a := cluster.shardClient(ctx, t, shardA)
	recipient := common.Address{0xbe}

	// 1. Simulate the first move with its full prepayment. Removing the
	// prepayment makes the same call fail, but the pool can still accept it.
	funded := crossShardTransfer{shardB, recipient, 11, 1}.signedTx(t, senderKey, shardA, 0)
	msg := ethereum.CallMsg{
		From: sender, To: funded.To(), Data: funded.Data(), Value: funded.Value(),
		GasFeeCap: funded.GasFeeCap(), GasTipCap: funded.GasTipCap(),
	}
	gas, err := a.EstimateGas(ctx, msg)
	require.NoError(t, err)
	require.LessOrEqual(t, gas, funded.Gas())
	_, err = a.CallContract(ctx, msg, nil)
	require.NoError(t, err)
	msg.Value = big.NewInt(11)
	_, err = a.CallContract(ctx, msg, nil)
	require.ErrorContains(t, err, "xshard: call value below value plus gas cost")
	bad := signTx(t, shardA, &types.DynamicFeeTx{
		Nonce: funded.Nonce(), To: msg.To, Data: msg.Data, Value: msg.Value,
		Gas: funded.Gas(), GasFeeCap: msg.GasFeeCap, GasTipCap: msg.GasTipCap,
	})
	sendTx(t, ctx, a, bad)
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, senderKey,
		[]crossShardTransfer{{shardB, recipient, 22, 1}})
	require.Len(t, a1.Transactions, 2)
	require.Equal(t, bad.Hash(), a1.Transactions[0])

	// 2. The failed call rolls back its value and emits no log. The second
	// transaction therefore produces log zero in A's first block (A1).
	failed, err := a.TransactionReceipt(ctx, bad.Hash())
	require.NoError(t, err)
	require.Equal(t, a1.Hash, failed.BlockHash)
	require.Equal(t, types.ReceiptStatusFailed, failed.Status)
	require.Empty(t, failed.Logs)
	require.Equal(t, bad.Gas(), failed.GasUsed)
	good := waitForReceipt(ctx, t, a, a1.Transactions[1], a1.Hash)
	require.Equal(t, uint(1), good.TransactionIndex)
	require.Zero(t, deposits[0].logIndex)
	nonce, err := a.NonceAtHash(ctx, sender, a1.Hash)
	require.NoError(t, err)
	require.Equal(t, uint64(2), nonce)
	// Only the second move charges value and destination gas.
	debit := int64(failed.GasUsed)*failed.EffectiveGasPrice.Int64() +
		int64(good.GasUsed+params.XShardSendGas)*good.EffectiveGasPrice.Int64() + 22
	require.Equal(t, big.NewInt(-debit), balanceChange(ctx, t, a, sender, a1.Hash))

	// 3. B credits 22 wei once, even after a second block has room to
	// execute any remaining deposit from the confirmed source block.
	cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	cluster.checkBlockDeposits(ctx, t, shardB, b1, recipient, 22, deposits[0])
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	require.Empty(t, b2.Transactions)
	cluster.checkBlockDeposits(ctx, t, shardB, b2, recipient, 22)
}

// TestCrossShardMoveToContract checks how a contract on shard B receives
// a value-only transfer from shard A. A local call runs the contract's
// code. A cross-shard deposit credits the same address directly.
//
//  1. In B's first block, deploy a contract that records the amount of
//     its latest call in storage slot zero and emits a log on each call.
//  2. In B's second block, a local account calls the contract with 7 wei.
//     The contract has 7 wei, slot zero holds 7 and the receipt has one log.
//  3. A different account sends 22 wei from A. The first root block
//     confirms the transfer and B's first two blocks. B's third block
//     credits the contract, raising its balance to 29 wei. Slot zero
//     still holds 7, and the deposit emits no log. The sender's nonce
//     on B stays at zero because it signed the transaction on A.
//
// In pyquarkchain's test_cluster.py, test_cross_shard_contract_call executes
// destination code. Here the Outbox supports only value transfers, even when
// the recipient is a contract.
func TestCrossShardMoveToContract(t *testing.T) {
	ctx, cluster := startSingleCluster(t)
	b := cluster.shardClient(ctx, t, shardB)
	send := func(nonce uint64, to *common.Address, value int64, data []byte) *types.Transaction {
		t.Helper()
		tx := signTx(t, shardB, &types.DynamicFeeTx{
			Nonce: nonce, To: to, Value: big.NewInt(value), Data: data, Gas: 120_000,
			GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
		})
		sendTx(t, ctx, b, tx)
		return tx
	}

	// 1. Store CALLVALUE in slot zero and emit an empty log on every call.
	runtime := program.New().Op(vm.CALLVALUE).Push(0).Op(vm.SSTORE).Push(0).Push(0).Op(vm.LOG0).Bytes()
	create := send(0, nil, 0, program.New().ReturnViaCodeCopy(runtime).Bytes())
	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	contract := waitForReceipt(ctx, t, b, create.Hash(), b1.Hash).ContractAddress
	require.Equal(t, crypto.CreateAddress(sender, 0), contract)

	// 2. A local transfer of 7 wei sets slot zero to 7. If the later
	// deposit runs this code, the slot would change to 22.
	call := send(1, &contract, 7, nil)
	b2 := cluster.mineBlock(ctx, t, nil, shardB, 2)
	called := waitForReceipt(ctx, t, b, call.Hash(), b2.Hash)
	require.Len(t, called.Logs, 1)
	require.Equal(t, contract, called.Logs[0].Address)
	checkContract := func(hash common.Hash, wantBalance int64) {
		t.Helper()
		code, err := b.CodeAtHash(ctx, contract, hash)
		require.NoError(t, err)
		require.Equal(t, runtime, code)
		value, err := b.StorageAtHash(ctx, contract, common.Hash{}, hash)
		require.NoError(t, err)
		require.Equal(t, big.NewInt(7), new(big.Int).SetBytes(value))
		balance, err := b.BalanceAtHash(ctx, contract, hash)
		require.NoError(t, err)
		require.Equal(t, big.NewInt(wantBalance), balance)
	}
	checkContract(b2.Hash, 7)

	// 3. B's third block includes only the move from A. The deposit adds
	// 22 wei without a log or a change to the contract's code or storage.
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, utils.DeveloperKey,
		[]crossShardTransfer{{shardB, contract, 22, 1}})
	cluster.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1, b1, b2})
	b3 := cluster.mineBlock(ctx, t, nil, shardB, 3)
	require.Len(t, b3.Transactions, 1)
	cluster.checkBlockDeposits(ctx, t, shardB, b3, contract, 29, deposits[0])
	paid := waitForReceipt(ctx, t, b, b3.Transactions[0], b3.Hash)
	require.Empty(t, paid.Logs)
	// The source account signed on A. B credits the contract without
	// consuming that account's local nonce.
	nonce, err := b.NonceAtHash(ctx, utils.DeveloperAddr, b3.Hash)
	require.NoError(t, err)
	require.Zero(t, nonce)
	checkContract(b3.Hash, 29)
}
