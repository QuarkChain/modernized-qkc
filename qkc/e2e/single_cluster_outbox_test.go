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

	"github.com/ethereum/go-ethereum"
	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/core/vm/program"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// TestFailedOutboxTransfer checks that an underfunded Outbox call consumes
// a nonce and source gas without creating a deposit on shard B.
//
//  1. Send an underfunded move and a fully funded move from the same account.
//  2. Check the failed receipt, the successful log and the sender's debit.
//  3. Confirm the source block and credit only the successful move on B.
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
	unfunded := crossShardTransfer{shardB, recipient, 11, 1}.outboxTx(t, 0)
	msg := ethereum.CallMsg{
		From: sender, To: unfunded.To, Data: unfunded.Data, Value: unfunded.Value,
		GasFeeCap: unfunded.GasFeeCap, GasTipCap: unfunded.GasTipCap,
	}
	gas, err := a.EstimateGas(ctx, msg)
	require.NoError(t, err)
	require.LessOrEqual(t, gas, unfunded.Gas)
	_, err = a.CallContract(ctx, msg, nil)
	require.NoError(t, err)
	msg.Value = big.NewInt(11)
	_, err = a.CallContract(ctx, msg, nil)
	require.ErrorContains(t, err, "xshard: call value below value plus gas cost")
	unfunded.Value = msg.Value
	bad := signTx(t, shardA, &unfunded)
	sendTx(t, ctx, a, bad)
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, senderKey,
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

// TestCrossShardMoveToContract checks that a deposit credits a contract on
// shard B without invoking its code.
//
//  1. Deploy a contract on B that stores the call value and emits a log.
//  2. Make a local call to verify that the code runs.
//  3. Confirm a move from A and verify only the contract's balance changes.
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
	a1, deposits := cluster.mineBlockWithCrossShardTransfers(ctx, t, shardA, 1, utils.DeveloperKey,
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
