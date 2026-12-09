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

package master

import (
	"errors"
	"math"
	"math/big"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/types"
)

// TestBackendAcceptsTipAfterFailedSync ensures an unverified high-TD target
// does not prevent a later announcement from scheduling another attempt.
func TestBackendAcceptsTipAfterFailedSync(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	b := newTestBackend(t, stack, cfg)
	tip := types.CopyRootBlockHeader(b.RootTip())
	tip.Number++
	tip.TotalDifficulty.AddUint64(&tip.TotalDifficulty, 100)
	if err := b.HandleNewTip(1, tip); err != nil {
		t.Fatal(err)
	}
	// No worker has started. Run the selected task against the real service,
	// which has no connected peer, to exercise a failed synchronization.
	task, err := b.synchronizer.popBestTask()
	if err != nil {
		t.Fatal(err)
	}
	if task == nil {
		t.Fatal("missing task")
	}
	if err := task.Run(t.Context()); !errors.Is(err, ErrSyncPeer) {
		t.Fatalf("disconnected peer sync: %v", err)
	}
	tip = types.CopyRootBlockHeader(tip)
	tip.TotalDifficulty.SubUint64(&tip.TotalDifficulty, 1)
	if err := b.HandleNewTip(1, tip); err != nil {
		t.Fatal(err)
	}
	next, err := b.synchronizer.popBestTask()
	if err != nil {
		t.Fatal(err)
	}
	if next == nil || next.targetHeader.Hash() != tip.Hash() {
		t.Fatal("failed target suppressed a later tip")
	}
	if err := b.HandleNewTip(1, nil); err == nil {
		t.Fatal("accepted nil tip")
	}
}

// TestBackendServesRootQueries covers canonical header traversal, branch hash
// lookups, partial block responses and query bounds using imported root blocks.
func TestBackendServesRootQueries(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	b := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	hashes := []common.Hash{b.RootTip().Hash()}
	for range 4 {
		block := nextAPITestBlock(t, b, cfg)
		if err := b.chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
		hashes = append(hashes, block.Hash())
	}
	for _, tc := range []struct {
		height  int64
		skip    uint32
		reverse bool
		want    []uint32
	}{
		{0, 1, false, []uint32{0, 2, 4}},
		{4, 1, true, []uint32{4, 2, 0}},
		{4, math.MaxUint32, false, []uint32{4}},
		{4, math.MaxUint32, true, []uint32{4}},
		{5, 0, false, nil},
	} {
		result, err := b.GetRootHeaders(1, common.Hash{}, big.NewInt(tc.height), 10, tc.skip, tc.reverse)
		if err != nil {
			t.Fatal(err)
		}
		if result.RootTip.Hash() != hashes[4] || len(result.Headers) != len(tc.want) {
			t.Fatalf("unexpected snapshot: %+v", result)
		}
		for i, number := range tc.want {
			if result.Headers[i].Number != number {
				t.Fatal("incorrect traversal")
			}
		}
	}
	branch := types.CopyRootBlockHeader(b.RootTip())
	branch.Extra = []byte("side branch")
	block := types.NewRootBlock(branch, nil, nil)
	if err := qkcrawdb.WriteRootBlockWithError(b.db, block); err != nil {
		t.Fatal(err)
	}
	for _, hash := range []common.Hash{common.Hash{0xff}, block.Hash()} {
		result, err := b.GetRootHeaders(1, hash, nil, 10, 0, false)
		if err != nil || len(result.Headers) != 0 {
			t.Fatalf("noncanonical origin: %+v %v", result, err)
		}
	}
	result, err := b.GetRootHeaders(1, hashes[2], nil, 10, 0, false)
	if err != nil || len(result.Headers) != 3 {
		t.Fatalf("hash origin: %+v %v", result, err)
	}
	blocks, err := b.GetRootBlocks(1, []common.Hash{hashes[4], common.Hash{0xff}, block.Hash(), hashes[1]})
	if err != nil || len(blocks) != 3 || blocks[0].Hash() != hashes[4] || blocks[1].Hash() != block.Hash() || blocks[2].Hash() != hashes[1] {
		t.Fatalf("block lookups: %v %v", blocks, err)
	}
	// Large repeated blocks exercise the full encoded response budget, rather
	// than only the request count. Partial responses remain valid SSZ frames.
	largeHeader := types.CopyRootBlockHeader(branch)
	largeHeader.Extra = []byte("large stored block")
	large := types.NewRootBlock(largeHeader, nil, make([]byte, 1024*1024))
	if err := qkcrawdb.WriteRootBlockWithError(b.db, large); err != nil {
		t.Fatal(err)
	}
	requested := make([]common.Hash, 20)
	for i := range requested {
		requested[i] = large.Hash()
	}
	partial, err := b.GetRootBlocks(1, requested)
	if err != nil || len(partial) == 0 || len(partial) >= len(requested) {
		t.Fatalf("expected partial response: %d, %v", len(partial), err)
	}
	response := new(wire.GetRootBlocksResponse)
	for _, block := range partial {
		encoded, err := block.MarshalSSZ()
		if err != nil {
			t.Fatal(err)
		}
		response.Blocks = append(response.Blocks, encoded)
	}
	encoded, err := response.MarshalSSZ()
	if err != nil || len(encoded) > wire.MaxP2PPayloadLen {
		t.Fatalf("oversized response: %d, %v", len(encoded), err)
	}

	if _, err := b.GetRootBlocks(1, make([]common.Hash, 201)); err == nil {
		t.Fatal("accepted oversized block query")
	}
	for _, limit := range []uint32{0, 1001} {
		if _, err := b.GetRootHeaders(1, common.Hash{}, big.NewInt(0), limit, 0, false); err == nil {
			t.Fatal("accepted invalid header limit")
		}
	}
	result, err = b.GetRootHeaders(1, common.Hash{}, new(big.Int).Lsh(big.NewInt(1), 256), 1, 0, false)
	if err != nil || len(result.Headers) != 0 {
		t.Fatal("large height did not return empty snapshot")
	}
}

// TestBackendSynchronizesOverP2P exercises HELLO scheduling, real header/block
// RPCs and a later canonical head event broadcast between two master nodes.
func TestBackendSynchronizesOverP2P(t *testing.T) {
	var backends []*Backend
	var remoteCfg *config.MasterConfig
	for range 2 {
		stack := newTestNode(t, "pebble", func(cfg *node.Config) {
			cfg.P2P.NoDial = false
			cfg.P2P.ListenAddr = "127.0.0.1:0"
			cfg.P2P.MaxPeers = 2
		})
		cfg, _ := newTestConfig(t, new(testShard))
		b := newTestBackend(t, stack, cfg)
		if err := startTestBackend(t, b); err != nil {
			t.Fatal(err)
		}
		backends = append(backends, b)
		remoteCfg = cfg
	}
	local, remote := backends[0], backends[1]
	// Build roots with the remote node's consensus configuration.
	for range 3 {
		block := nextAPITestBlock(t, remote, remoteCfg)
		if err := remote.chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	local.stack.Server().AddPeer(remote.stack.Server().Self())
	waitTip := func() {
		t.Helper()
		ticker := time.NewTicker(10 * time.Millisecond)
		defer ticker.Stop()
		ctx := testContext(t)
		for local.RootTip().Hash() != remote.RootTip().Hash() {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatal("root synchronization did not finish")
			}
		}
	}
	waitTip()
	block := nextAPITestBlock(t, remote, remoteCfg)
	if err := remote.chain.InsertBlock(block); err != nil {
		t.Fatal(err)
	}
	waitTip()
}
