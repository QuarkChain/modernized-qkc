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
	"encoding/json"
	"math/big"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/stretchr/testify/require"
)

const xShardGasPrice = 2 * params.GWei

// E2E Case 4 — B executes confirmed Outbox deposits in order across two
// blocks. Balances and in-flight funds account for issuance and burnt fees.
func testCrossShardTransfers(t *testing.T, binDir string) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	cfg, err := config.LoadMaster("../config/dev/master.toml")
	require.NoError(t, err)
	const budget uint64 = 18_000
	root, a, b, _ := startCluster(t, ctx, binDir, func(file string, settings map[string]string) {
		if file != "slave-110002.toml" {
			return
		}
		// The genesis header also commits to the cross-shard gas limit.
		extra, err := types.DecodeQKCExtra(cfg.Slaves[1].Genesis.ExtraData)
		require.NoError(t, err)
		extra.XShardGasLimit = budget
		data, err := json.Marshal([types.QKCExtraSize]byte(extra.Encode()))
		require.NoError(t, err)
		settings["ExtraData"] = string(data)
		settings["GasLimit"] = strconv.FormatUint(budget*params.XShardGasLimitDivisor, 10)
	})
	recipient := common.Address{0xbe}
	rootMiner := common.Address{0x11}
	amounts := []int64{11, 22, 33}

	// 1. A1 includes all three Outbox calls in nonce order.
	before, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	var hashes []common.Hash
	var value int64
	for i, amount := range amounts {
		hashes = append(hashes, sendToB(t, ctx, a, uint64(i), recipient, amount))
		value += amount
	}
	a1 := mineShard(t, ctx, a, 1)
	require.Len(t, a1.Transactions(), len(amounts))
	for i, hash := range hashes {
		require.Equal(t, hash, a1.Transactions()[i].Hash())
	}
	// The sender also prepays the destination gas for every deposit.
	after, err := a.BalanceAt(ctx, sender, nil)
	require.NoError(t, err)
	prepaidGas := uint64(len(amounts)) * params.XShardSendGas
	require.Equal(t, big.NewInt(value+int64(a1.GasUsed()+prepaidGas)*xShardGasPrice), new(big.Int).Sub(before, after))

	// 2. B1 cannot spend any of the deposits until R1 confirms A1.
	b1 := mineShard(t, ctx, b, 1)
	require.Empty(t, b1.Transactions())
	balance, err := b.BalanceAt(ctx, recipient, nil)
	require.NoError(t, err)
	require.Zero(t, balance.Sign())

	// The dev preset splits each 123-wei A subsidy into two 61-wei
	// shares, losing one wei to rounding. B has no subsidy. A1 burns
	// its London base fee and splits only the remaining tip.
	const shardShare, rootSubsidy = 123 / 2, 123
	burn := int64(a1.GasUsed()) * a1.BaseFee().Int64()
	require.Positive(t, burn)
	tips := int64(a1.GasUsed())*xShardGasPrice - burn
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
	checkSupply := func(delivered int, issued, pendingTax int64) {
		t.Helper()
		// Unexecuted deposits carry both value and prepaid gas. Once B
		// executes a move, half its gas fee awaits the next root block.
		const fee = int64(params.XShardSendGas) * xShardGasPrice
		inFlight := pendingTax + int64(delivered)*fee/2
		for _, amount := range amounts[delivered:] {
			inFlight += amount + fee
		}
		total := big.NewInt(inFlight)
		for shard, addrs := range accounts {
			for _, addr := range addrs {
				balance, err := shard.BalanceAt(ctx, addr, nil)
				require.NoError(t, err)
				total.Add(total, balance)
			}
		}
		want := new(big.Int).Add(genesis, big.NewInt(issued-burn))
		require.Zerof(t, total.Cmp(want), "supply after %d deposits = %s wei, want %s", delivered, total, want)
	}
	checkSupply(0, 2*shardShare, a1Tax)

	// 3. R1 confirms A1 and B1. A2 credits the root subsidy and A1's tax.
	mine(t, ctx, root, "root", rootMiner)
	var r1 struct {
		Hash              common.Hash
		ShardBlockHeaders []struct{ Hash common.Hash }
	}
	require.NoError(t, root.CallContext(ctx, &r1, "root_getBlockByNumber", "0x1"))
	require.Len(t, r1.ShardBlockHeaders, 2)
	require.Equal(t, a1.Hash(), r1.ShardBlockHeaders[0].Hash)
	require.Equal(t, b1.Hash(), r1.ShardBlockHeaders[1].Hash)
	a2 := mineShard(t, ctx, a, 2)
	reward, err := a.BalanceAtHash(ctx, rootMiner, a2.Hash())
	require.NoError(t, err)
	require.Equal(t, big.NewInt(rootSubsidy+a1Tax), reward)
	const issued = 4*shardShare + rootSubsidy // A1, A2 and R1
	checkSupply(0, issued, shardShare)        // A2's tax is still pending.

	// 4. Two moves fill B2's 18,000 gas. Only the third remains for B3.
	var delivered int
	var credited int64
	for i, count := range []int{2, 1} {
		block := mineShard(t, ctx, b, uint64(i+2))
		extra, err := block.Header().QKCExtra()
		require.NoError(t, err)
		require.Equal(t, r1.Hash, extra.PrevRootBlock)
		require.Equal(t, block.GasLimit()/params.XShardGasLimitDivisor, extra.XShardGasLimit)
		require.Equal(t, budget, extra.XShardGasLimit)
		require.Equal(t, uint64(count)*params.XShardSendGas, extra.XShardGasUsed)
		require.Len(t, block.Transactions(), count)
		for _, tx := range block.Transactions() {
			dep := tx.Deposit()
			require.NotNil(t, dep)
			require.Equal(t, types.DepositTxVersion, dep.Version)
			require.Equal(t, a1.Hash(), dep.SourceBlockHash)
			require.Equal(t, uint64(delivered), dep.SourceLogIndex)
			require.Equal(t, sender, dep.From)
			require.Equal(t, &recipient, dep.To)
			require.Equal(t, big.NewInt(amounts[delivered]), dep.Value.ToBig())
			require.True(t, dep.IsMove)
			require.Empty(t, dep.Data)
			require.Equal(t, params.XShardSendGas, dep.Gas)
			require.Equal(t, big.NewInt(xShardGasPrice), dep.GasPrice.ToBig())
			credited += amounts[delivered]
			delivered++
		}
		balance, err := b.BalanceAtHash(ctx, recipient, block.Hash())
		require.NoError(t, err)
		require.Equal(t, big.NewInt(credited), balance)
		checkSupply(delivered, issued, shardShare)
	}
}

// sendToB submits an Outbox move from the dev preset's second funded account.
func sendToB(t *testing.T, ctx context.Context, a *ethclient.Client, nonce uint64, to common.Address, amount int64) common.Hash {
	t.Helper()
	outbox, err := abi.JSON(strings.NewReader(`[{"type":"function","name":"send","inputs":[
		{"type":"uint256"},{"type":"address"},{"type":"uint256"},{"type":"uint64"},{"type":"bool"},{"type":"bytes"}]}]`))
	require.NoError(t, err)
	data, err := outbox.Pack("send", big.NewInt(110002), to, big.NewInt(amount), params.XShardSendGas, true, []byte{})
	require.NoError(t, err)
	// Equal caps fix the effective price used to prepay B's gas.
	tx := signTx(t, 110001, &types.DynamicFeeTx{
		Nonce: nonce, To: &params.XShardOutboxAddress, Data: data, Gas: 120_000,
		GasFeeCap: big.NewInt(xShardGasPrice), GasTipCap: big.NewInt(xShardGasPrice),
		Value: big.NewInt(amount + int64(params.XShardSendGas)*xShardGasPrice),
	})
	sendTx(t, ctx, a, tx)
	return tx.Hash()
}
