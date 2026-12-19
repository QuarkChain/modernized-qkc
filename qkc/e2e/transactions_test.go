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

//go:build e2e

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

// E2E Case 5 — Public RPC rejects invalid transactions and settles a
// same-shard transfer, charging the sender for the value and gas.
func testSameShardTransactions(t *testing.T, binDir string) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	_, a, _, _ := startCluster(t, ctx, binDir, nil)

	to := common.Address{0xbe}
	transfer := &types.DynamicFeeTx{
		To: &to, Value: big.NewInt(42), Gas: params.TxGas,
		GasFeeCap: big.NewInt(3 * params.GWei), GasTipCap: big.NewInt(params.GWei),
	}
	tx := signTx(t, 110001, transfer)

	// 1. Keep the same nonce and change one field at a time.
	badSig, err := tx.WithSignature(types.LatestSignerForChainID(big.NewInt(110001)), make([]byte, crypto.SignatureLength))
	require.NoError(t, err)
	require.ErrorContains(t, a.SendTransaction(ctx, badSig), types.ErrInvalidSig.Error())
	require.ErrorContains(t, a.SendTransaction(ctx, signTx(t, 110002, transfer)), types.ErrInvalidChainId.Error())
	transfer.GasTipCap = new(big.Int)
	require.ErrorContains(t, a.SendTransaction(ctx, signTx(t, 110001, transfer)), txpool.ErrTxGasPriceTooLow.Error())
	nonce, err := a.PendingNonceAt(ctx, sender)
	require.NoError(t, err)
	require.Zero(t, nonce)

	// 2. The valid transaction consumes nonce zero and succeeds in A1.
	before, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	sendTx(t, ctx, a, tx)
	a1 := mineShard(t, ctx, a, 1)
	receipt, err := a.TransactionReceipt(ctx, tx.Hash())
	require.NoError(t, err)
	require.Equal(t, tx.Hash(), receipt.TxHash)
	require.Equal(t, a1.Hash(), receipt.BlockHash)
	require.Equal(t, uint8(types.DynamicFeeTxType), receipt.Type)
	require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status)
	require.Equal(t, params.TxGas, receipt.GasUsed)
	// The fee cap leaves room for the full tip at A1's base fee.
	price := new(big.Int).Add(a1.BaseFee(), tx.GasTipCap())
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
