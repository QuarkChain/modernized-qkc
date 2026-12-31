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
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/internal/reexec"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/naoina/toml"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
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

// TestE2EMiningConfig checks that both master and shard configs select Ethash
// and disable automatic mining when the TOML template uses different spacing and quotes.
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
			if tt.chainID == 0 && tt.p2pPort != 0 {
				wantModules = append(wantModules, "admin")
				wantListenAddr = fmt.Sprintf("127.0.0.1:%d", tt.p2pPort)
			} else if tt.chainID != 0 && tt.p2pPort != 0 {
				wantModules = append(wantModules, "admin", "txpool", "debug")
			} else if tt.chainID != 0 {
				wantModules = append(wantModules, "debug")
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

// TestMultiClusterE2E checks that B can sync from genesis, follow new blocks
// mined by A, and serve those blocks to a third cluster.
//
//  1. Start clusters A and B at genesis and keep them disconnected.
//  2. A mines two rounds. In each round it mines two blocks on each of its two
//     shards, then a root block. Check that the root confirms exactly those four blocks.
//  3. B connects to A. Check that B's canonical hashes match A's at root
//     heights 1–2 and at heights 1–4 on each shard.
//  4. A mines two more blocks on each shard. Wait for B to import each block
//     before A mines the next. B's root tip is still at height 2 when all four
//     arrive. A then mines root block 3 and B imports that same block.
//  5. Start C at genesis and connect it only to B. Compare C's canonical hashes
//     with A's at root heights 1–3 and at heights 1–6 on each shard.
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
	clusters := newE2EClusters(t, 3, true, nil)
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

// TestMultiClusterRootSync checks how two clusters resume root sync with A.
// B already has the first three blocks of A's chain. C has its own fork after block 2.
//
//  1. A mines root blocks 1 and 2. C connects to A, syncs A's block 2, then
//     disconnects from A.
//  2. A mines root block 3. B connects to A, syncs A's block 3, then
//     disconnects from A.
//  3. While disconnected, C mines its own root blocks 3–5 and A mines blocks
//     4–10. Check that A and C have different hashes at height 3 and that B
//     still has A's block 3 as its tip.
//  4. A reconnects to B and then to C. B catches up from height 3 and C
//     replaces its fork. Compare each peer's canonical hashes with A's at heights 1–10.
//
// Corresponding scenarios in pyquarkchain's test_cluster.py
//
//   - test_get_root_block_header_sync_from_height_3 — B resumes from block 3 (steps 2–4).
//   - test_get_root_block_header_sync_with_fork — C switches branches after its
//     last common block at height 2 (steps 1, 3, and 4).
func TestMultiClusterRootSync(t *testing.T) {
	ctx, clusters, pow := startE2EClusters(t, 3, nil)
	a, b, c := clusters[0], clusters[1], clusters[2]

	roots := a.mineBlocks(ctx, t, pow, 0, 1, 2)
	c.setPeer(t, a, true)
	c.waitForBlock(ctx, t, 0, 2, roots[1].Hash)
	c.setPeer(t, a, false)

	root3 := a.mineBlock(ctx, t, pow, 0, 3)
	roots = append(roots, root3)
	b.setPeer(t, a, true)
	b.waitForBlock(ctx, t, 0, 3, root3.Hash)
	b.setPeer(t, a, false)

	// A different coinbase guarantees a fork even if both miners use the same timestamp.
	forkMiner := common.Address{0xcc}
	fork := c.mineBlocks(ctx, t, pow, 0, 3, 5, forkMiner)
	if fork[0].Hash == root3.Hash {
		t.Fatal("expected different root blocks at height 3")
	}
	roots = append(roots, a.mineBlocks(ctx, t, pow, 0, 4, 10)...)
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

// TestMasterCrashRecovery checks that acknowledged shard reports survive a
// master crash and the restarted cluster follows new blocks from its peer.
//
//  1. Send 33 wei from shard A to shard B. R1 confirms the source block A1.
//     B1 credits the recipient, and R2 confirms B1.
//  2. Connect the peer cluster and wait for R2 to reach its shards, then
//     disconnect it before stopping the local master.
//  3. Kill only the local master with SIGKILL and wait for its shards to stop.
//     Read the master database and check that it contains both shard reports.
//  4. Restart and check both shard blocks, their confirmations at R2 and B's
//     deposit list before reconnecting. After sync, check the tips and balance.
//  5. Mine B2 on the peer and wait for the local shard to import it. Then mine
//     R3 confirming B2 on the peer and wait for R3 to reach both local shards.
func TestMasterCrashRecovery(t *testing.T) {
	clusters := newE2EClusters(t, 2, true, []nodeOverride{useSimulatedMining})
	local, peer := clusters[0], clusters[1]
	stopMaster := local.start(t)
	peer.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()

	// 1. Wait for the master to acknowledge A1 and B1 before confirming each
	// in a root block. Check that B1 credits the transfer.
	recipient := common.Address{0xbe}
	a1, deposits := local.mineBlockWithCrossShardTransfers(ctx, t, nil, shardA, 1, utils.DeveloperKey, []crossShardTransfer{
		{shardB, recipient, 33, 1},
	})
	local.waitForShardBlockCommit(ctx, t, shardA, a1.Hash)
	r1 := local.mineAndCheckRootBlock(ctx, t, nil, 1, []*e2eBlock{a1})
	local.waitForRootDelivery(ctx, t, r1)
	b1 := local.mineBlock(ctx, t, nil, shardB, 1)
	local.waitForShardBlockCommit(ctx, t, shardB, b1.Hash)
	local.checkBlockDeposits(ctx, t, shardB, b1, recipient, 33, deposits...)
	r2 := local.mineAndCheckRootBlock(ctx, t, nil, 2, []*e2eBlock{b1})
	local.waitForRootDelivery(ctx, t, r2)

	// 2. Let the peer sync R2 so it can serve the same block after restart.
	peer.setPeer(t, local, true)
	peer.waitForRootDelivery(ctx, t, r2)
	peer.setPeer(t, local, false)

	// 3. Inspect the reports after the master dies, before restart or peer sync
	// can change the database.
	err := stopMaster(syscall.SIGKILL)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, syscall.SIGKILL, exitErr.Sys().(syscall.WaitStatus).Signal())
	local.waitForSlavesStopped(ctx, t)
	local.checkStoredShardReports(t, a1.Hash, b1.Hash)

	// 4. The master may restart below R2. Look up each shard block by hash
	// and check its confirmation and deposit data before the peer can supply them.
	local.start(t)
	confirmedKey := hexutil.Encode(append([]byte("qkc_rLM"), r2.Hash.Bytes()...))
	for id, want := range map[uint64]common.Hash{shardA: a1.Hash, shardB: b1.Hash} {
		block, err := local.shardClient(ctx, t, id).BlockByHash(ctx, want)
		require.NoError(t, err)
		require.Equal(t, want, block.Hash())
		var confirmed common.Hash
		require.NoError(t, clusterRPCCall(ctx, local.shardRPC[id], &confirmed, "debug_dbGet", confirmedKey))
		require.Equal(t, want, confirmed, "shard %d confirmation at R2", id)
	}
	local.checkDeliveredDeposits(ctx, t, shardB, a1.Hash, deposits...)
	local.setPeer(t, peer, true)
	local.waitForRootDelivery(ctx, t, r2)
	local.requireTip(ctx, t, 0, 2, r2.Hash)
	local.waitForBlockByNumber(ctx, t, shardB, "latest", b1.Hash)
	balance, err := local.shardClient(ctx, t, shardB).BalanceAt(ctx, recipient, nil)
	require.NoError(t, err)
	require.Zero(t, balance.Cmp(big.NewInt(33)), "recipient balance after restart: %s", balance)

	// 5. Check that the local shard imports B2 before the peer confirms it in R3.
	b2 := peer.mineBlock(ctx, t, nil, shardB, 2)
	local.waitForBlockByNumber(ctx, t, shardB, "latest", b2.Hash)
	peer.waitForShardBlockCommit(ctx, t, shardB, b2.Hash)
	r3 := peer.mineAndCheckRootBlock(ctx, t, nil, 3, []*e2eBlock{b2})
	local.waitForRootDelivery(ctx, t, r3)
}

// checkStoredShardReports reads the stopped master's database before restart or peer sync.
func (c *e2eCluster) checkStoredShardReports(t *testing.T, hashes ...common.Hash) {
	t.Helper()
	cfg, err := config.LoadMaster(filepath.Join(c.dir, e2eConfigFile(0)))
	require.NoError(t, err)
	stack, err := node.New(&cfg.Node)
	require.NoError(t, err)
	defer func() { assert.NoError(t, stack.Close()) }()
	db, err := stack.OpenDatabaseWithOptions("rootchaindata", node.DatabaseOptions{ReadOnly: true, DisableFreezer: true})
	require.NoError(t, err)
	for _, hash := range hashes {
		amount, err := rawdb.ReadShardBlockCoinbaseAmount(db, hash)
		require.NoError(t, err)
		require.NotNil(t, amount, "missing acknowledged shard report for %s", hash)
	}
}

// TestMultiClusterRootForkChoice checks two root forks. Each cluster keeps its
// own tip on equal total difficulty (TD). Once the shorter fork has higher TD,
// both clusters should agree on that fork.
//
//  1. A and B each mine a root block at height 1. Check that the hashes differ
//     and the TDs match. B connects to A, then C connects only to B. Once C
//     has B's block, check that A and B still have their own blocks as tips.
//  2. B disconnects from A. A mines nine more blocks to height 10. B waits
//     before mining block 2 so the longer interval lowers its difficulty.
//     Once ten blocks at that difficulty would add less TD than A's nine,
//     B mines blocks 2–11. Compare both tips' TDs via RPC.
//  3. A reconnects to B. Check that B's canonical hashes match A's at heights
//     1–10, that B's tip is A's block 10, and that height 11 has no canonical block on B.
//
// Corresponding scenarios in pyquarkchain's test_root_state.py
//
//   - test_root_chain_fork_using_largest_total_diff — the shorter root chain wins on TD.
//   - test_reorg_with_shorter_chain — the old height above the new tip has no canonical block.
func TestMultiClusterRootForkChoice(t *testing.T) {
	// With a one-second cutoff, later blocks can never increase difficulty.
	rules := &params.PoSWConfig{AdjustmentCutoff: 1, AdjustmentFactor: 128, MinimumDifficulty: big.NewInt(1)}
	ctx, clusters, pow := startE2EClusters(t, 3, rules)
	a, b, c := clusters[0], clusters[1], clusters[2]

	forkMiner := common.Address{0xbb}
	b1 := b.mineBlock(ctx, t, pow, 0, 1, forkMiner)
	a1 := a.mineBlock(ctx, t, pow, 0, 1)
	if a1.Hash == b1.Hash || a1.TotalDifficulty.ToInt().Cmp(b1.TotalDifficulty.ToInt()) != 0 {
		t.Fatalf("expected distinct roots with equal TD: A %s TD %s, B %s TD %s", a1.Hash, a1.TotalDifficulty, b1.Hash, b1.TotalDifficulty)
	}
	b.setPeer(t, a, true)
	c.setPeer(t, b, true)
	c.waitForBlock(ctx, t, 0, 1, b1.Hash)
	a.requireTip(ctx, t, 0, 1, a1.Hash)
	b.requireTip(ctx, t, 0, 1, b1.Hash)
	b.setPeer(t, a, false)

	roots := append([]*e2eBlock{a1}, a.mineBlocks(ctx, t, pow, 0, 2, 10)...)
	heavy := roots[len(roots)-1]
	const forkHeight = 11
	waitForLighterRootFork(ctx, t, rules, b1, heavy, int64(forkHeight-b1.Number))
	fork := b.mineBlocks(ctx, t, pow, 0, 2, forkHeight, forkMiner)
	light := fork[len(fork)-1]
	if light.Number <= heavy.Number || light.TotalDifficulty.ToInt().Cmp(heavy.TotalDifficulty.ToInt()) >= 0 {
		t.Fatalf("expected B's fork to be longer and lighter: A height %d TD %s, B height %d TD %s", heavy.Number, heavy.TotalDifficulty, light.Number, light.TotalDifficulty)
	}
	a.setPeer(t, b, true)
	for _, root := range roots {
		b.waitForBlock(ctx, t, 0, uint64(root.Number), root.Hash)
	}
	b.waitForRewind(ctx, t, 0, forkHeight, heavy)
}

// waitForLighterRootFork finds the earliest time B can mine its next block
// such that parent TD + length * next block difficulty < target TD.
// With the one-second cutoff, each subsequent block's difficulty can only stay
// the same or fall, so this bounds the TD of B's entire fork.
func waitForLighterRootFork(ctx context.Context, t *testing.T, rules *params.PoSWConfig, parent, target *e2eBlock, length int64) {
	t.Helper()
	budget := new(big.Int).Sub(target.TotalDifficulty.ToInt(), parent.TotalDifficulty.ToInt())
	for gap := uint64(1); gap <= 100; gap++ {
		timestamp := uint64(parent.Timestamp) + gap
		diff := poswshard.CalcDifficulty(rules, timestamp, uint64(parent.Timestamp), parent.Difficulty.ToInt())
		if new(big.Int).Mul(diff, big.NewInt(length)).Cmp(budget) < 0 {
			waitForBlockTime(ctx, t, timestamp)
			return
		}
	}
	t.Fatalf("cannot mine a lighter %d-block fork from root %d to compete with root %d", length, parent.Number, target.Number)
}

// TestMultiClusterShardSync checks that B switches to A's longer shard branch
// when both clusters still have the genesis root as their tip.
//
//  1. With A and B disconnected, A mines to height 13 on shard 110001 and B
//     mines to height 12 on the same shard. Their blocks differ from height 1.
//  2. B connects to A, then A mines shard block 14. Check that B's canonical
//     hashes match A's at heights 1–14 and that B's root tip is still at genesis.
//  3. B mines its first root block. Check that it confirms all 14 shard blocks
//     that B synced from A.
//
// Covers test_shard_synchronizer_with_fork in pyquarkchain's test_cluster.py.
func TestMultiClusterShardSync(t *testing.T) {
	const shard = 110001
	ctx, clusters, pow := startE2EClusters(t, 2, nil)
	a, b := clusters[0], clusters[1]

	blocks := a.mineBlocks(ctx, t, pow, shard, 1, 13)
	forkMiner := common.Address{0xbb}
	fork := b.mineBlocks(ctx, t, pow, shard, 1, 12, forkMiner)
	if fork[0].Hash == blocks[0].Hash {
		t.Fatal("expected different shard branches from genesis")
	}
	b.requireTip(ctx, t, shard, 12, fork[11].Hash)
	b.setPeer(t, a, true)
	blocks = append(blocks, a.mineBlock(ctx, t, pow, shard, 14))
	for _, block := range blocks {
		b.waitForBlock(ctx, t, shard, uint64(block.Number), block.Hash)
		b.waitForShardBlockCommit(ctx, t, shard, block.Hash)
	}
	b.requireTip(ctx, t, 0, 0, common.Hash{})
	b.mineAndCheckRootBlock(ctx, t, pow, 1, blocks)
}

// TestMultiClusterRootConfirmedShardSync checks that B fetches the shard blocks
// confirmed by A's root, even when B already has a longer, conflicting shard branch.
//
//  1. A mines seven blocks on shard 110001 and one on shard 110002, then
//     mines root block 1. Check that it confirms all eight shard blocks.
//  2. While disconnected from A, B mines two blocks on shard 110002. Its
//     block 1 differs from A's. B's shard 110001 is still at genesis.
//  3. B connects to A and imports A's root block 1. Check that B has A's
//     blocks 1–7 on shard 110001. On shard 110002, B's tip must switch from
//     its own block 2 to A's confirmed block 1, and height 2 must have no canonical block.
//
// Covers test_add_root_block_request_list in pyquarkchain's test_cluster.py.
func TestMultiClusterRootConfirmedShardSync(t *testing.T) {
	const shard1, shard2 = 110001, 110002
	ctx, clusters, pow := startE2EClusters(t, 2, nil)
	a, b := clusters[0], clusters[1]

	blocks := a.mineBlocks(ctx, t, pow, shard1, 1, 7)
	chosen := a.mineBlock(ctx, t, pow, shard2, 1)
	root := a.mineAndCheckRootBlock(ctx, t, pow, 1, append(blocks, chosen))
	forkMiner := common.Address{0xbb}
	fork := b.mineBlocks(ctx, t, pow, shard2, 1, 2, forkMiner)
	if fork[0].Hash == chosen.Hash {
		t.Fatal("expected different blocks at height 1 on the second shard")
	}
	b.requireTip(ctx, t, shard1, 0, common.Hash{})
	b.requireTip(ctx, t, shard2, 2, fork[1].Hash)

	b.setPeer(t, a, true)
	b.waitForBlock(ctx, t, 0, 1, root.Hash)
	for _, block := range blocks {
		b.waitForBlock(ctx, t, shard1, uint64(block.Number), block.Hash)
	}
	b.waitForRewind(ctx, t, shard2, 2, chosen)
}

// TestMultiClusterShardRewindOnRootReorg checks that B rewinds shard 110001
// after switching to a root fork with higher TD and that A can sync and
// confirm the next shard block mined by B.
//
//  1. B connects to A, syncs A's root block 1, then disconnects.
//  2. A mines root block 2 without shard headers. B mines shard block 1, then
//     delays its own root block 2 so it has lower TD. B's root confirms shard
//     block 1, and B mines shard blocks 2 and 3 referencing that root.
//  3. A reconnects to B. Check that B adopts A's root block 2 and rewinds to
//     shard block 1. Heights 2 and 3 must have no canonical shard blocks on B.
//  4. B mines a replacement shard block 2. Check that A receives it before
//     mining root block 3, then confirms shard block 1 and the replacement.
//
// Related pyquarkchain scenarios
//
//   - test_shard_state.py: test_add_root_block_revert_header_tip — rewind to
//     the last shard block that still references a canonical root.
//   - test_cluster.py: test_handle_get_minor_block_list_request_with_total_diff —
//     propagate a new shard block after switching to a higher-TD root fork.
func TestMultiClusterShardRewindOnRootReorg(t *testing.T) {
	const shard = 110001
	rules := &params.PoSWConfig{AdjustmentCutoff: 1, AdjustmentFactor: 128, MinimumDifficulty: big.NewInt(1)}
	ctx, clusters, pow := startE2EClusters(t, 2, rules)
	a, b := clusters[0], clusters[1]

	root1 := a.mineBlock(ctx, t, pow, 0, 1)
	b.setPeer(t, a, true)
	b.waitForBlock(ctx, t, 0, 1, root1.Hash)
	b.setPeer(t, a, false)

	root2 := a.mineAndCheckRootBlock(ctx, t, pow, 2, nil)
	compatible := b.mineBlock(ctx, t, pow, shard, 1)
	waitForLighterRootFork(ctx, t, rules, root1, root2, 1)
	forkRoot := b.mineAndCheckRootBlock(ctx, t, pow, 2, []*e2eBlock{compatible})
	if root2.Hash == forkRoot.Hash || root2.TotalDifficulty.ToInt().Cmp(forkRoot.TotalDifficulty.ToInt()) <= 0 {
		t.Fatalf("expected distinct roots at height 2 with higher TD on A: A %s TD %s, B %s TD %s", root2.Hash, root2.TotalDifficulty, forkRoot.Hash, forkRoot.TotalDifficulty)
	}
	tail := b.mineBlocks(ctx, t, pow, shard, 2, 3)
	b.requireTip(ctx, t, shard, 3, tail[1].Hash)

	a.setPeer(t, b, true)
	b.waitForBlock(ctx, t, 0, 2, root2.Hash)
	b.waitForRewind(ctx, t, shard, 3, compatible)

	replacement := b.mineBlock(ctx, t, pow, shard, 2)
	if replacement.Hash == tail[0].Hash {
		t.Fatalf("B reused old shard block 2 (%s) after the root switch", replacement.Hash)
	}
	a.waitForBlock(ctx, t, shard, 2, replacement.Hash)
	a.waitForShardBlockCommit(ctx, t, shard, replacement.Hash)
	a.mineAndCheckRootBlock(ctx, t, pow, 3, []*e2eBlock{compatible, replacement})
}

// TestMultiClusterRootConfirmationAndRewards checks how B applies A's root
// reward and continues confirming shard blocks after syncing A's first root.
//
//  1. Limit each root to one header per shard. A mines block 1 on shards
//     110001 and 110002, then confirms both in root 1. B syncs root 1.
//  2. B mines block 2 on each shard. On both clusters, check that both blocks
//     reference root 1 and that only shard 110001 credits its 184 wei reward.
//     Check the deposit's source hash, log index, recipient and value.
//  3. B mines block 3 on both shards. Check that root 2 confirms the two
//     height-2 headers in shard order and root 3 confirms the height-3 pair.
//     A then syncs root 3.
//
// Extends TestCluster/RootConfirmationAndRewards from qkc/e2e/root_test.go.
func TestMultiClusterRootConfirmationAndRewards(t *testing.T) {
	clusters := newE2EClusters(t, 2, true, nil)
	shards := []uint64{110001, 110002}
	for _, cluster := range clusters {
		for _, id := range shards {
			path := filepath.Join(cluster.dir, fmt.Sprintf("slave-%d.toml", id))
			data, err := os.ReadFile(path)
			require.NoError(t, err)
			var cfg map[string]any
			require.NoError(t, toml.Unmarshal(data, &cfg))
			genesis := cfg["Eth"].(map[string]any)["Genesis"].(map[string]any)
			genesis["Config"].(map[string]any)["QuarkChain"].(map[string]any)["MaxBlocksPerRootBlock"] = 1
			data, err = toml.Marshal(cfg)
			require.NoError(t, err)
			require.NoError(t, os.WriteFile(path, data, 0600))
		}
	}
	ctx, _, pow := startConfiguredClusters(t, clusters)
	a, b := clusters[0], clusters[1]
	b.setPeer(t, a, true)
	minePair := func(cluster *e2eCluster, height uint64) []*e2eBlock {
		t.Helper()
		var pair []*e2eBlock
		for _, id := range shards {
			pair = append(pair, cluster.mineBlock(ctx, t, pow, id, height))
		}
		return pair
	}
	rootMiner := common.Address{0x11}
	const reward = 123 + 123/2 // dev root subsidy and the first shard's tax
	confirm := func(cluster *e2eCluster, height uint64, pair []*e2eBlock) *e2eBlock {
		t.Helper()
		waitForBlockTime(ctx, t, uint64(max(pair[0].Timestamp, pair[1].Timestamp)))
		root := cluster.mineBlock(ctx, t, pow, 0, height, rootMiner)
		require.Len(t, root.ShardBlockHeaders, len(pair))
		for i, block := range pair {
			require.Equal(t, block.Hash, root.ShardBlockHeaders[i].Hash)
		}
		require.Equal(t, rootMiner, root.Miner)
		require.NotNil(t, root.CoinbaseAmount)
		require.Equal(t, big.NewInt(reward), root.CoinbaseAmount.ToInt())
		return root
	}

	first := minePair(a, 1)
	root := confirm(a, 1, first)
	b.waitForRootDelivery(ctx, t, root)
	second := minePair(b, 2)
	for _, cluster := range clusters {
		for i, id := range shards {
			cluster.waitForBlock(ctx, t, id, 2, second[i].Hash)
			client, err := ethclient.DialContext(ctx, cluster.shardRPC[id])
			require.NoError(t, err)
			t.Cleanup(client.Close)
			before, err := client.BalanceAtHash(ctx, rootMiner, first[i].Hash)
			require.NoError(t, err)
			require.Zero(t, before.Sign())
			block, err := client.BlockByHash(ctx, second[i].Hash)
			require.NoError(t, err)
			extra, err := block.Header().QKCExtra()
			require.NoError(t, err)
			require.Equal(t, root.Hash, extra.PrevRootBlock)
			balance, err := client.BalanceAtHash(ctx, rootMiner, block.Hash())
			require.NoError(t, err)
			if id == 110002 {
				require.Empty(t, block.Transactions())
				require.Zero(t, balance.Sign())
				continue
			}
			require.Len(t, block.Transactions(), 1)
			deposit := block.Transactions()[0].Deposit()
			require.NotNil(t, deposit)
			require.Equal(t, root.Hash, deposit.SourceBlockHash)
			require.Zero(t, deposit.SourceLogIndex)
			require.Equal(t, &rootMiner, deposit.To)
			require.Equal(t, big.NewInt(reward), deposit.Value.ToBig())
			require.Equal(t, big.NewInt(reward), balance)
		}
	}

	third := minePair(b, 3)
	confirm(b, 2, second)
	last := confirm(b, 3, third)
	a.waitForRootDelivery(ctx, t, last)
}
