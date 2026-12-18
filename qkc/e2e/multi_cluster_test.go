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
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/internal/clustertest"
	"github.com/ethereum/go-ethereum/internal/reexec"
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
	for _, tt := range []struct {
		name, table string
		master      bool
	}{
		{"master", "Root.Genesis.Config", true},
		{"shard", "Eth.Genesis.Config.QuarkChain", false},
	} {
		t.Run(tt.name, func(t *testing.T) {
			// The preset can change whitespace and quoting without changing its meaning.
			template := "[Node]\nStartLocalMining  = true\n[Node.P2P]\n[" + tt.table + "]\nConsensusType\t= 'POW_SIMULATE'\n"
			data, err := e2eNodeConfig([]byte(template), tt.master, t.TempDir(), 1, 2, 3)
			if err != nil {
				t.Fatal(err)
			}
			var config map[string]any
			if err := toml.Unmarshal(data, &config); err != nil {
				t.Fatal(err)
			}
			node, _ := config["Node"].(map[string]any)
			if got := node["StartLocalMining"]; got != false {
				t.Errorf("StartLocalMining = %v, want false", got)
			}
			table := config
			for _, key := range strings.Split(tt.table, ".") {
				table, _ = table[key].(map[string]any)
			}
			if got := table["ConsensusType"]; got != "POW_ETHASH" {
				t.Errorf("[%s] ConsensusType = %v, want POW_ETHASH", tt.table, got)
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
	clusters := newE2EClusters(t, 3)
	a, b, c := clusters[0], clusters[1], clusters[2]
	a.start(t)
	b.start(t)

	ctx, cancel := context.WithTimeout(t.Context(), 90*time.Second)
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
				block := a.mineBlock(ctx, t, pow, chainID, height, nil)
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

// TestMultiClusterRootSync verifies that a peer can resume root sync from a
// shared tip and that a peer on a fork replaces its divergent root blocks.
//
//  1. Mine two root blocks on A. Connect C to A, wait for it to sync block 2,
//     then disconnect C.
//  2. Mine root block 3 on A. Connect B to A, wait for it to sync block 3,
//     then disconnect B.
//  3. Mine competing root blocks 3–5 on C with a different coinbase and extend
//     A to height 10. Check that B is still at A's block 3 and C is at its own block 5.
//  4. Reconnect A to each peer. Check that B and C both reach A's tip and
//     that their canonical root hashes match A's at every height from 1 to 10.
//
// Corresponding scenarios in pyquarkchain's test_cluster.py
//
//   - test_get_root_block_header_sync_from_height_3 — B resumes from block 3 (steps 2–4).
//   - test_get_root_block_header_sync_with_fork — C switches branches after its
//     last common block at height 2 (steps 1, 3, and 4).
func TestMultiClusterRootSync(t *testing.T) {
	clusters := newE2EClusters(t, 3)
	a, b, c := clusters[0], clusters[1], clusters[2]
	for _, cluster := range clusters {
		cluster.start(t)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer pow.Close()

	roots := a.mineBlocks(ctx, t, pow, 0, 1, 2, nil)
	c.setPeer(t, a, true)
	c.waitForBlock(ctx, t, 0, 2, roots[1].Hash)
	c.setPeer(t, a, false)

	root3 := a.mineBlock(ctx, t, pow, 0, 3, nil)
	roots = append(roots, root3)
	b.setPeer(t, a, true)
	b.waitForBlock(ctx, t, 0, 3, root3.Hash)
	b.setPeer(t, a, false)

	// A different coinbase guarantees a fork even if both miners use the same timestamp.
	forkMiner := common.Address{0xcc}
	fork := c.mineBlocks(ctx, t, pow, 0, 3, 5, &forkMiner)
	if fork[0].Hash == root3.Hash {
		t.Fatal("expected different root blocks at height 3")
	}
	roots = append(roots, a.mineBlocks(ctx, t, pow, 0, 4, 10, nil)...)
	b.requireTip(ctx, t, 0, 3, root3.Hash)
	c.requireTip(ctx, t, 0, 5, fork[2].Hash)

	for _, peer := range []*e2eCluster{b, c} {
		a.setPeer(t, peer, true)
		for _, root := range roots {
			peer.waitForBlock(ctx, t, 0, uint64(root.Number), root.Hash)
		}
		peer.requireTip(ctx, t, 0, 10, roots[9].Hash)
	}
}

// TestMultiClusterShardSync verifies shard fork choice on a new shard tip and
// when a root block confirms a competing shard block at the same height.
//
//  1. With A and B disconnected, mine independent branches on shard 110001
//     from genesis to height 13 on A and height 12 on B.
//  2. Connect B to A and mine block 14 on A. Check that B's canonical hashes
//     match A's at heights 1–14 while B's root is still at genesis.
//  3. With C still isolated, mine different blocks at height 1 on shard 110002
//     on B and C. Mine root block 1 on B and check that it confirms all 14
//     synced blocks on shard 110001 and B's block on shard 110002.
//  4. Connect C only to B. Check that C imports B's root, fetches all 14
//     blocks on shard 110001, and replaces its own block 1 on shard 110002
//     with the block confirmed by that root.
//
// Corresponding scenarios in pyquarkchain's test_cluster.py
//
//   - test_shard_synchronizer_with_fork — B follows A's new shard tip (steps 1–2).
//   - test_add_root_block_request_list — C fetches missing blocks and adopts
//     the root-confirmed branch on the other shard (steps 3–4).
func TestMultiClusterShardSync(t *testing.T) {
	const shard1, shard2 = 110001, 110002
	clusters := newE2EClusters(t, 3)
	a, b, c := clusters[0], clusters[1], clusters[2]
	for _, cluster := range clusters {
		cluster.start(t)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer pow.Close()

	blocks := a.mineBlocks(ctx, t, pow, shard1, 1, 13, nil)
	forkMiner := common.Address{0xbb}
	fork := b.mineBlocks(ctx, t, pow, shard1, 1, 12, &forkMiner)
	if fork[0].Hash == blocks[0].Hash {
		t.Fatal("expected different shard branches from genesis")
	}
	b.requireTip(ctx, t, shard1, 12, fork[11].Hash)
	b.setPeer(t, a, true)
	blocks = append(blocks, a.mineBlock(ctx, t, pow, shard1, 14, nil))
	for _, block := range blocks {
		b.waitForBlock(ctx, t, shard1, uint64(block.Number), block.Hash)
	}
	b.requireTip(ctx, t, 0, 0, common.Hash{})

	// C has no blocks on shard1 and a competing block at height 1 on shard2.
	competing := c.mineBlock(ctx, t, pow, shard2, 1, &forkMiner)
	chosen := b.mineBlock(ctx, t, pow, shard2, 1, nil)
	if competing.Hash == chosen.Hash {
		t.Fatal("expected different blocks at height 1 on the second shard")
	}
	// Mining on B also verifies its master received all the synced shard headers.
	root := b.mineAndCheckRootBlock(ctx, t, pow, 1, append(blocks, chosen))
	c.requireTip(ctx, t, shard1, 0, common.Hash{})
	c.requireTip(ctx, t, shard2, 1, competing.Hash)
	c.setPeer(t, b, true)
	c.waitForBlock(ctx, t, 0, 1, root.Hash)
	for _, block := range blocks {
		c.waitForBlock(ctx, t, shard1, uint64(block.Number), block.Hash)
	}
	c.waitForBlock(ctx, t, shard2, 1, chosen.Hash)
}
