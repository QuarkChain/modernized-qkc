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
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
)

// E2E Case 1 — The root chain confirms blocks from both shards.
// Only the first shard credits the root miner's reward.
func testRootConfirmationAndRewards(t *testing.T, binDir string) {
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()
	// Limit each shard to one header. If shard A still considers A1 unconfirmed
	// after R1, it returns only A1, so R2 cannot include A2. With [A1, A2],
	// the root builder could skip A1 and include A2, hiding the bug.
	root, a, b, _ := startCluster(t, ctx, binDir, func(_ string, settings map[string]string) {
		settings["MaxBlocksPerRootBlock"] = "1"
	})
	rootMiner := common.Address{0x11}
	// At the dev preset's 50% tax rate, the root gets each shard's rounded after-tax amount.
	const reward = 123 + 123/2 + 0 // Root subsidy + shard A tax + shard B tax

	// confirm mines a root block and checks that it includes blockA then
	// blockB and pays rootMiner the expected reward. The returned hash lets
	// us verify the next shard blocks' root references and reward deposit.
	confirm := func(height uint64, blockA, blockB *types.Block) common.Hash {
		t.Helper()
		mine(t, ctx, root, "root", rootMiner)
		var block struct {
			Hash              common.Hash
			Miner             common.Address
			CoinbaseAmount    hexutil.Big
			ShardBlockHeaders []struct{ Hash common.Hash }
		}
		if err := root.CallContext(ctx, &block, "root_getBlockByNumber", hexutil.EncodeUint64(height)); err != nil {
			t.Fatalf("read R%d: %v", height, err)
		}
		headers := block.ShardBlockHeaders
		if len(headers) != 2 || headers[0].Hash != blockA.Hash() || headers[1].Hash != blockB.Hash() {
			t.Fatalf("R%d confirmed %v, want A%d %s and B%d %s", height, headers, height, blockA.Hash(), height, blockB.Hash())
		}
		if block.Miner != rootMiner || block.CoinbaseAmount.ToInt().Cmp(big.NewInt(reward)) != 0 {
			t.Fatalf("R%d pays %s %s wei, want %s %d wei", height, block.Miner, block.CoinbaseAmount.ToInt(), rootMiner, reward)
		}
		return block.Hash
	}
	checkBalance := func(shard *ethclient.Client, block *types.Block, want int64) {
		t.Helper()
		got, err := shard.BalanceAtHash(ctx, rootMiner, block.Hash())
		if err != nil {
			t.Fatal(err)
		}
		if got.Cmp(big.NewInt(want)) != 0 {
			t.Fatalf("root miner balance at %s = %s wei, want %d", block.Hash(), got, want)
		}
	}

	// 1. R1 confirms A1 and B1 and awards the root subsidy plus shard taxes.
	a1, b1 := mineShard(t, ctx, a, 1), mineShard(t, ctx, b, 1)
	checkBalance(a, a1, 0)
	checkBalance(b, b1, 0)
	r1 := confirm(1, a1, b1)

	// 2. A2 and B2 both reference R1. Only A2 credits the root miner's 184 wei.
	a2, b2 := mineShard(t, ctx, a, 2), mineShard(t, ctx, b, 2)
	for _, block := range []*types.Block{a2, b2} {
		extra, err := block.Header().QKCExtra()
		if err != nil {
			t.Fatal(err)
		}
		if extra.PrevRootBlock != r1 {
			t.Fatalf("shard %d references %s, want R1 %s", extra.ChainID, extra.PrevRootBlock, r1)
		}
	}
	if len(a2.Transactions()) != 1 || len(b2.Transactions()) != 0 {
		t.Fatalf("transaction counts A2=%d B2=%d, want only the R1 deposit on A2", len(a2.Transactions()), len(b2.Transactions()))
	}
	deposit := a2.Transactions()[0].Deposit()
	if deposit == nil || deposit.SourceBlockHash != r1 || deposit.SourceLogIndex != 0 {
		t.Fatalf("A2 deposit = %+v, want source (%s, 0)", deposit, r1)
	}
	if deposit.To == nil || *deposit.To != rootMiner || deposit.Value.CmpUint64(reward) != 0 {
		t.Fatalf("A2 deposit = %+v, want %d wei to %s", deposit, reward, rootMiner)
	}
	checkBalance(a, a2, reward)
	checkBalance(b, b2, 0)

	// 3. Leave two blocks pending on each shard. R2 must confirm the oldest
	// pair, and R3 must pick up the remaining pair without new shard blocks.
	a3, b3 := mineShard(t, ctx, a, 3), mineShard(t, ctx, b, 3)
	confirm(2, a2, b2)
	confirm(3, a3, b3)
}
