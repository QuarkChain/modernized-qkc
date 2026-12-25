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
	"testing"

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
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
