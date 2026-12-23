// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

//go:build unix

package e2e

import (
	"context"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/internal/reexec"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/naoina/toml"
)

func TestMain(m *testing.M) {
	if reexec.Init() {
		return
	}
	var binDir string
	clusterExecutable = sync.OnceValues(func() (string, error) {
		var err error
		binDir, err = os.MkdirTemp("", "qkc-e2e-bin-")
		if err != nil {
			return "", err
		}
		return clustertest.Build(context.Background(), "../..", binDir)
	})
	code := m.Run()
	if binDir != "" {
		if err := os.RemoveAll(binDir); err != nil {
			fmt.Fprintln(os.Stderr, err)
			code = 1
		}
	}
	os.Exit(code)
}

func TestE2EMiningConfig(t *testing.T) {
	simulated := []nodeOverride{useSimulatedMining}
	for _, tt := range []struct {
		name, table string
		chainID     uint64
		p2pPort     int
		configure   []nodeOverride
		consensus   string
	}{
		{"master", "Root.Genesis.Config", 0, 3, nil, "POW_ETHASH"},
		{"shard", "Eth.Genesis.Config.QuarkChain", shardA, 3, nil, "POW_ETHASH"},
		{"isolated master", "Root.Genesis.Config", 0, 0, nil, "POW_ETHASH"},
		{"isolated shard", "Eth.Genesis.Config.QuarkChain", shardA, 0, nil, "POW_ETHASH"},
		{"simulated master", "Root.Genesis.Config", 0, 3, simulated, "POW_SIMULATE"},
		{"simulated shard", "Eth.Genesis.Config.QuarkChain", shardA, 3, simulated, "POW_SIMULATE"},
		{"isolated simulated master", "Root.Genesis.Config", 0, 0, simulated, "POW_SIMULATE"},
		{"isolated simulated shard", "Eth.Genesis.Config.QuarkChain", shardA, 0, simulated, "POW_SIMULATE"},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// The preset can change whitespace and quoting without changing its meaning.
			template := "[Node]\nStartLocalMining  = true\nIPCPath = 'node.ipc'\nHTTPModules = ['web3']\n[Node.P2P]\n[" + tt.table + "]\nConsensusType\t= 'POW_SIMULATE'\n"
			data, err := e2eNodeConfig([]byte(template), tt.chainID, t.TempDir(), 1, 2, tt.p2pPort, tt.configure...)
			if err != nil {
				t.Fatal(err)
			}
			var config map[string]any
			if err := toml.Unmarshal(data, &config); err != nil {
				t.Fatal(err)
			}
			node, _ := config["Node"].(map[string]any)
			if got := node["IPCPath"]; got != "" {
				t.Errorf("IPCPath = %v, want empty", got)
			}
			modules, _ := node["HTTPModules"].([]any)
			wantModules := []any{"web3"}
			var wantListenAddr string
			if tt.p2pPort != 0 {
				wantModules = append(wantModules, "admin")
				if tt.chainID == 0 {
					wantListenAddr = fmt.Sprintf("127.0.0.1:%d", tt.p2pPort)
				} else {
					wantModules = append(wantModules, "txpool", "debug")
				}
			}
			if !slices.Equal(modules, wantModules) {
				t.Errorf("HTTPModules = %v, want %v", modules, wantModules)
			}
			peers, _ := node["P2P"].(map[string]any)
			if got, _ := peers["ListenAddr"].(string); got != wantListenAddr {
				t.Errorf("ListenAddr = %q, want %q", got, wantListenAddr)
			}
			if got := node["StartLocalMining"]; got != false {
				t.Errorf("StartLocalMining = %v, want false", got)
			}
			table := config
			for _, key := range strings.Split(tt.table, ".") {
				table, _ = table[key].(map[string]any)
			}
			if got := table["ConsensusType"]; got != tt.consensus {
				t.Errorf("[%s] ConsensusType = %v, want %s", tt.table, got, tt.consensus)
			}
		})
	}
}

// TestMultiClusterE2E drives mining through RPC to verify cold catch-up and live sync.
//
//  1. Start A and B at genesis with automatic mining disabled and keep them disconnected.
//  2. On A, run two rounds. Mine two blocks on each shard, then mine one root
//     block and verify that it confirms all four shard blocks from that round.
//  3. Connect B to A and compare canonical hashes for root heights 1–2 and
//     shard heights 1–4 on both shards.
//  4. Mine two more blocks on each shard of A, waiting for B to sync each block
//     before mining the next. Check that B's root is still at height 2, then
//     mine root block 3 on A and check that B reaches the same root hash.
//  5. Start C at genesis and connect it only to B. Verify C catches up to
//     root height 3 and shard height 6 on both shards.
//
// Corresponding scenarios in pyquarkchain's test_cluster.py
//
//   - test_single_cluster and test_three_clusters — cluster startup (steps 1 and 5).
//   - test_get_root_block_header_sync_from_genesis — sync from genesis to the
//     peer's root tip (steps 3 and 5).
//   - test_add_root_block_request_list (partial) — fetch missing shard blocks
//     confirmed by a root (steps 3 and 5).
//   - test_add_minor_block_request_list (partial) — receive each new shard
//     block from a connected peer before the next root is mined (step 4).
func TestMultiClusterE2E(t *testing.T) {
	clusters := newE2EClusters(t, 3, nil)
	a, b, c := clusters[0], clusters[1], clusters[2]
	a.start(t)
	b.start(t)

	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	// Reuse the Ethash epoch cache for the test-driven mining on all three chains.
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer pow.Close()

	type targetBlock struct {
		chainID, height uint64
		hash            common.Hash
	}
	// Record canonical hashes for B and C to check when they join.
	var history []targetBlock
	shards := []uint64{110001, 110002}
	// Each round produces two blocks per shard followed by one confirming root.
	for rootHeight := uint64(1); rootHeight <= 3; rootHeight++ {
		var shardBlocks []*e2eBlock
		for _, chainID := range shards {
			for height := 2*rootHeight - 1; height <= 2*rootHeight; height++ {
				block := a.mineBlock(ctx, t, pow, chainID, height)
				if rootHeight == 3 {
					// B must learn this block from A before any later shard or root tip.
					b.waitForBlock(ctx, t, chainID, height, block.Hash)
				}
				shardBlocks = append(shardBlocks, block)
				history = append(history, targetBlock{chainID, height, block.Hash})
			}
		}
		if rootHeight == 3 {
			b.requireTip(ctx, t, 0, rootHeight-1, common.Hash{})
		}

		root := a.mineAndCheckRootBlock(ctx, t, pow, rootHeight, shardBlocks)
		t.Logf("A root %d confirmed both shards through height %d", rootHeight, 2*rootHeight)

		history = append(history, targetBlock{0, rootHeight, root.Hash})
		if rootHeight == 2 {
			// Start catch-up from genesis so B must fetch the shard blocks referenced
			// by both roots through the peer connection.
			for _, chainID := range []uint64{0, 110001, 110002} {
				b.requireTip(ctx, t, chainID, 0, common.Hash{})
			}
			b.setPeer(t, a, true)
			for _, block := range history {
				b.waitForBlock(ctx, t, block.chainID, block.height, block.hash)
			}
			t.Log("B caught up to A's first two rounds")
		}
		if rootHeight == 3 {
			// With the shard blocks already synced, verify that B imports the new root.
			b.waitForBlock(ctx, t, 0, rootHeight, root.Hash)
			t.Log("B followed the third round while connected")
		}
	}

	// Give C a single peer so its catch-up verifies that B can serve synced blocks.
	c.start(t)
	c.setPeer(t, b, true)
	for _, block := range history {
		c.waitForBlock(ctx, t, block.chainID, block.height, block.hash)
	}
	t.Log("C caught up to all three rounds from B")
}
