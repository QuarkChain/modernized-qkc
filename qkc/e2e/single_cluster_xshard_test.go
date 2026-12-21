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
//  4. Check both deposit receipts on B and the deferred local transfer.
//  5. Execute the last deposit, then the local transfer.
//  6. Confirm the remaining blocks and check root rewards and total supply.
//
// Closest scenarios in pyquarkchain's test_cluster.py
//
//   - test_total_balance_handle_xshard_deposit queries a shard's balance
//     with and without a root hash. Here we sum balances across both shards
//     and include pending deposits, prepaid gas and unpaid shard taxes.
//
// The target receipt check follows test_jsonrpc.py's
// test_getTransactionReceipt_on_xshard_transfer_after_enabling_EVM.
// Here each deposit has its own transaction hash on the destination shard.
func TestCrossShardTransfers(t *testing.T) {
	cfg, err := config.LoadMaster("../config/dev/master.toml")
	require.NoError(t, err)
	const budget = 2 * params.XShardSendGas
	ctx, cluster := startSingleCluster(t, limitDeposits(t, shardB, 2))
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

			// B indexes the deposit by its own hash. A's transaction hash
			// identifies only the source receipt, even after B pays the deposit.
			_, err := b.TransactionReceipt(ctx, receipts[first+i].TxHash)
			require.ErrorIs(t, err, ethereum.NotFound)
			indexed, pending, err := b.TransactionByHash(ctx, tx.Hash())
			require.NoError(t, err)
			require.False(t, pending)
			require.Equal(t, dep, indexed.Deposit())
			receipt := waitForReceipt(ctx, t, b, tx.Hash(), block.Hash())
			require.Equal(t, uint8(types.DepositTxType), receipt.Type)
			require.Equal(t, uint(i), receipt.TransactionIndex)
			require.Equal(t, params.XShardSendGas, receipt.GasUsed)
			require.Equal(t, uint64(i+1)*params.XShardSendGas, receipt.CumulativeGasUsed)
			require.Equal(t, dep.GasPrice.ToBig(), receipt.EffectiveGasPrice)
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
	localReceipt := waitForReceipt(ctx, t, b, local.Hash(), b3.Hash())
	require.Equal(t, uint(1), localReceipt.TransactionIndex)
	require.Equal(t, b3.GasUsed(), localReceipt.CumulativeGasUsed)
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
