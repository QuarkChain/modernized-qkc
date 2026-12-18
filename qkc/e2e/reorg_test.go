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
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/stretchr/testify/require"
)

// E2E Case 2 — A root reorg switches both shards to the new fork.
// The destination shard rolls back the deposit and credits it once
// only if the new fork confirms the transfer.
func testReorgs(t *testing.T, binDir string) {
	t.Run("ReplayDeposit", func(t *testing.T) {
		testReorg(t, binDir, false)
	})
	t.Run("DropDeposit", func(t *testing.T) {
		testReorg(t, binDir, true)
	})
}

func testReorg(t *testing.T, binDir string, noTxs bool) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	root, a, b := startCluster(t, ctx, binDir, nil)

	recipient := common.Address{0xbe}
	const amount = 42
	checkHead := func(shard *ethclient.Client, want common.Hash) {
		t.Helper()
		head, err := shard.HeaderByNumber(ctx, nil)
		require.NoError(t, err)
		require.Equal(t, want, head.Hash())
	}
	checkBalance := func(want int64) {
		t.Helper()
		balance, err := b.BalanceAt(ctx, recipient, nil)
		require.NoError(t, err)
		require.Zerof(t, balance.Cmp(big.NewInt(want)), "balance on B = %s wei, want %d", balance, want)
	}
	checkDeposit := func(deposit *types.DepositTx, hash common.Hash) {
		t.Helper()
		require.NotNil(t, deposit)
		require.Equal(t, hash, deposit.SourceBlockHash)
		require.Zero(t, deposit.SourceLogIndex)
		require.Equal(t, &recipient, deposit.To)
		require.Zero(t, deposit.Value.CmpUint64(amount))
	}
	// credit mines B1 and checks that its only transaction credits the
	// recipient with the deposit from the specified block on A.
	credit := func(hash common.Hash) *types.Block {
		t.Helper()
		block := mineShard(t, ctx, b, 1)
		require.Len(t, block.Transactions(), 1)
		checkDeposit(block.Transactions()[0].Deposit(), hash)
		checkBalance(amount)
		return block
	}

	// 1. A1 carries the Outbox transaction. A1' either repeats it or is empty.
	// Both deposit lists reach B before confirmation. A1 wins the initial tie.
	tx := sendToB(t, ctx, a, recipient, amount)
	a1 := mineShard(t, ctx, a, 1)
	require.Len(t, a1.Transactions(), 1)
	require.Equal(t, tx, a1.Transactions()[0].Hash())
	var sibling types.Header
	require.NoError(t, a.Client().CallContext(ctx, &sibling, "shard_testInsertSibling", a1.Hash(), noTxs))
	require.NotEqual(t, a1.Hash(), sibling.Hash())
	require.Equal(t, a1.ParentHash(), sibling.ParentHash)
	if noTxs {
		require.Equal(t, types.EmptyTxsHash, sibling.TxHash)
	} else {
		require.Equal(t, a1.TxHash(), sibling.TxHash)
	}
	checkHead(a, a1.Hash())
	for _, hash := range []common.Hash{a1.Hash(), sibling.Hash()} {
		var deposits []*types.DepositTx
		require.NoError(t, b.Client().CallContext(ctx, &deposits, "shard_testXShardDeposits", hash))
		if noTxs && hash == sibling.Hash() {
			// A missing list is nil. B must receive an explicit empty list.
			require.Equal(t, []*types.DepositTx{}, deposits)
			continue
		}
		require.Len(t, deposits, 1)
		checkDeposit(deposits[0], hash)
	}
	checkBalance(0)

	// 2. R1 confirms A1. B1 credits A1's deposit, and A extends its local tip.
	mine(t, ctx, root, "root", common.Address{0x11})
	b1 := credit(a1.Hash())
	a2 := mineShard(t, ctx, a, 2)

	// 3. R1' confirms A1' but ties R1. Its empty child R2' makes this fork
	// heavier, overriding A2 and rolling B1 back to its parent.
	extra, err := a1.Header().QKCExtra()
	require.NoError(t, err)
	var r1Fork, r2Fork common.Hash
	headers := map[string][]*types.Header{"110001": {&sibling}}
	require.NoError(t, root.CallContext(ctx, &r1Fork, "root_testInsertBlock", extra.PrevRootBlock, headers))
	checkHead(a, a2.Hash())
	checkHead(b, b1.Hash())
	require.NoError(t, root.CallContext(ctx, &r2Fork, "root_testInsertBlock", r1Fork, map[string][]*types.Header{}))
	var tip struct{ Hash common.Hash }
	require.NoError(t, root.CallContext(ctx, &tip, "root_getHeaderByNumber", "latest"))
	require.Equal(t, r2Fork, tip.Hash)
	checkHead(a, sibling.Hash())
	checkHead(b, b1.ParentHash())
	checkBalance(0)

	// 4. B can only credit deposits from A1'. If it was empty, neither B1'
	// nor B2' may restore the old branch's credit.
	if noTxs {
		for height := uint64(1); height <= 2; height++ {
			require.Empty(t, mineShard(t, ctx, b, height).Transactions())
			checkBalance(0)
		}
		return
	}
	credit(sibling.Hash())
	require.Empty(t, mineShard(t, ctx, b, 2).Transactions())
	checkBalance(amount)
}

// sendToB submits an Outbox move from the dev preset's second funded account.
func sendToB(t *testing.T, ctx context.Context, a *ethclient.Client, to common.Address, amount int64) common.Hash {
	t.Helper()
	outbox, err := abi.JSON(strings.NewReader(`[{"type":"function","name":"send","inputs":[
		{"type":"uint256"},{"type":"address"},{"type":"uint256"},{"type":"uint64"},{"type":"bool"},{"type":"bytes"}]}]`))
	require.NoError(t, err)
	data, err := outbox.Pack("send", big.NewInt(110002), to, big.NewInt(amount), params.XShardSendGas, true, []byte{})
	require.NoError(t, err)
	key := crypto.ToECDSAUnsafe([]byte{2})
	const gasPrice = 2 * params.GWei
	tx, err := types.SignNewTx(key, types.LatestSignerForChainID(big.NewInt(110001)), &types.LegacyTx{
		To: &params.XShardOutboxAddress, Data: data, Gas: 120_000, GasPrice: big.NewInt(gasPrice),
		Value: big.NewInt(amount + int64(params.XShardSendGas)*gasPrice),
	})
	require.NoError(t, err)
	require.NoError(t, a.SendTransaction(ctx, tx))
	// Txpool promotion is asynchronous. Wait before requesting mining work.
	from := crypto.PubkeyToAddress(key.PublicKey)
	require.Eventually(t, func() bool {
		nonce, err := a.PendingNonceAt(ctx, from)
		return err == nil && nonce == tx.Nonce()+1
	}, 5*time.Second, 10*time.Millisecond, "Outbox transaction %s did not become pending", tx.Hash())
	return tx.Hash()
}
