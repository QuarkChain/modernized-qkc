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
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// The dev preset's second funded account.
var (
	senderKey = crypto.ToECDSAUnsafe([]byte{2})
	sender    = crypto.PubkeyToAddress(senderKey.PublicKey)
)

// TestSameShardTransactions checks transaction admission and settlement
// on shard A through the public RPC.
//
//  1. Reject three transfers without consuming nonce zero.
//  2. Mine a valid transfer at nonce zero and check its receipt.
//  3. Check both balances and the gas fee paid by the sender.
//
// Closest scenarios in pyquarkchain's test_cluster.py
//
//   - test_add_transaction checks a minimum gas price and propagation to a
//     second cluster. Here one cluster checks the tip cap and mines the
//     accepted transaction.
//   - test_get_primary_account_data checks the nonce after a self-transfer.
//     Here a distinct recipient lets us check that only the sender pays gas.
func TestSameShardTransactions(t *testing.T) {
	ctx, cluster := startSingleCluster(t)
	a := cluster.shardClient(ctx, t, shardA)

	to := common.Address{0xbe}
	transfer := &types.DynamicFeeTx{
		To: &to, Value: big.NewInt(42), Gas: params.TxGas,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	}
	tx := signTx(t, shardA, transfer)

	// 1. Keep the same nonce and change one field at a time.
	badSig, err := tx.WithSignature(types.LatestSignerForChainID(big.NewInt(shardA)), make([]byte, crypto.SignatureLength))
	require.NoError(t, err)
	require.ErrorContains(t, a.SendTransaction(ctx, badSig), types.ErrInvalidSig.Error())
	require.ErrorContains(t, a.SendTransaction(ctx, signTx(t, shardB, transfer)), types.ErrInvalidChainId.Error())
	transfer.GasTipCap = new(big.Int)
	require.ErrorContains(t, a.SendTransaction(ctx, signTx(t, shardA, transfer)), txpool.ErrTxGasPriceTooLow.Error())
	nonce, err := a.PendingNonceAt(ctx, sender)
	require.NoError(t, err)
	require.Zero(t, nonce)

	// 2. The valid transaction consumes nonce zero and succeeds in A1.
	before, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	sendTx(t, ctx, a, tx)
	a1 := cluster.mineBlock(ctx, t, nil, shardA, 1)
	receipt, err := a.TransactionReceipt(ctx, tx.Hash())
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), receipt.TxHash)
	require.Equal(t, a1.Hash, receipt.BlockHash)
	require.Equal(t, uint8(types.DynamicFeeTxType), receipt.Type)
	require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
	require.Equal(t, params.TxGas, receipt.GasUsed)
	// The fee cap leaves room for the full tip at A1's base fee.
	price := new(big.Int).Add(a1.BaseFeePerGas.ToInt(), tx.GasTipCap())
	require.Equal(t, price, receipt.EffectiveGasPrice)

	// 3. The receiver gets the full value. Only the sender pays for gas.
	nonce, err = a.NonceAt(ctx, sender, nil)
	require.NoError(t, err)
	require.Equal(t, uint64(1), nonce)
	after, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	fee := new(big.Int).Mul(receipt.EffectiveGasPrice, new(big.Int).SetUint64(receipt.GasUsed))
	require.Equal(t, new(big.Int).Add(tx.Value(), fee), new(big.Int).Sub(before, after))
	received, err := a.BalanceAt(ctx, to, nil)
	require.NoError(t, err)
	require.Equal(t, tx.Value(), received)
}

// TestDuplicateTransactionsAndShardIsolation checks how mining on shard A
// changes the sender's balance and nonce on A while the same account on B
// stays at its genesis state.
//
//  1. Send 42 wei on A at nonce zero. A second submission while the transfer
//     is pending returns "already known". A1, the first block on A, includes
//     the transfer exactly once. Submitting it again after A1 also fails.
//  2. In A2 the sender transfers 42 wei to itself at nonce one. The value
//     returns to the sender, so its balance falls only by the fee. Its nonce
//     at genesis, A1 and A2 is 0, 1 and 2, respectively.
//  3. Mine an empty first block on B. The same address still has nonce zero
//     and its original balance because each shard tracks accounts separately.
//
// This covers the duplicate submissions in pyquarkchain's test_duplicated_tx
// and the self-transfer in test_get_primary_account_data.
func TestDuplicateTransactionsAndShardIsolation(t *testing.T) {
	ctx, cluster := startSingleCluster(t)
	a := cluster.shardClient(ctx, t, shardA)
	b := cluster.shardClient(ctx, t, shardB)

	to := common.Address{0xbe}
	transfer := &types.DynamicFeeTx{
		To: &to, Value: big.NewInt(42), Gas: params.TxGas,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	}
	tx := signTx(t, shardA, transfer)
	sendTx(t, ctx, a, tx)
	require.ErrorContains(t, a.SendTransaction(ctx, tx), txpool.ErrAlreadyKnown.Error())
	a1 := cluster.mineBlock(ctx, t, nil, shardA, 1)
	require.Equal(t, []common.Hash{tx.Hash()}, a1.Transactions)
	require.Error(t, a.SendTransaction(ctx, tx))

	transfer.Nonce, transfer.To = 1, &sender
	self := signTx(t, shardA, transfer)
	sendTx(t, ctx, a, self)
	a2 := cluster.mineBlock(ctx, t, nil, shardA, 2)
	require.Equal(t, []common.Hash{self.Hash()}, a2.Transactions)
	receipt := waitForReceipt(ctx, t, a, self.Hash(), a2.Hash)
	fee := new(big.Int).Mul(receipt.EffectiveGasPrice, new(big.Int).SetUint64(receipt.GasUsed))
	before, err := a.BalanceAtHash(ctx, sender, a1.Hash)
	require.NoError(t, err)
	after, err := a.BalanceAtHash(ctx, sender, a2.Hash)
	require.NoError(t, err)
	require.Equal(t, fee, new(big.Int).Sub(before, after))
	for height := int64(0); height <= 2; height++ {
		nonce, err := a.NonceAt(ctx, sender, big.NewInt(height))
		require.NoError(t, err)
		require.Equal(t, uint64(height), nonce)
	}

	b1 := cluster.mineBlock(ctx, t, nil, shardB, 1)
	require.Empty(t, b1.Transactions)
	nonce, err := b.NonceAtHash(ctx, sender, b1.Hash)
	require.NoError(t, err)
	require.Zero(t, nonce)
	change := balanceChange(ctx, t, b, sender, b1.Hash)
	require.Zero(t, change.Sign())
}

func signTx(t *testing.T, chainID int64, tx *types.DynamicFeeTx) *types.Transaction {
	t.Helper()
	signed, err := types.SignNewTx(senderKey, types.LatestSignerForChainID(big.NewInt(chainID)), tx)
	require.NoError(t, err)
	return signed
}

func sendTx(t *testing.T, ctx context.Context, shard *ethclient.Client, tx *types.Transaction) {
	t.Helper()
	require.NoError(t, shard.SendTransaction(ctx, tx))
	// Txpool promotion is asynchronous. Wait before requesting mining work.
	require.Eventually(t, func() bool {
		nonce, err := shard.PendingNonceAt(ctx, sender)
		return err == nil && nonce == tx.Nonce()+1
	}, 5*time.Second, 10*time.Millisecond, "transaction %s did not become pending", tx.Hash())
}
