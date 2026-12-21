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
	"errors"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/naoina/toml"
)

// e2eCluster holds one deployment and its RPC endpoints across process restarts.
type e2eCluster struct {
	executable string
	dir        string
	rootRPC    string
	shardRPC   map[uint64]string
}

// TestMain owns the build directory and shares the result across fixture calls.
var clusterExecutable func() (string, error)

// newE2EClusters gives each cluster its own ports and data directories while
// sharing genesis and network settings. The test controls startup and peering.
func newE2EClusters(t *testing.T, count int, rootPoSW *params.PoSWConfig) []*e2eCluster {
	t.Helper()
	executable, err := clusterExecutable()
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	devDir := filepath.Join("..", "..", "qkc", "config", "dev")
	type devNode struct {
		file    string
		chainID uint64
	}
	nodes := []devNode{
		{"master.toml", 0},
		{"slave-110001.toml", 110001},
		{"slave-110002.toml", 110002},
	}
	// Allocate one master P2P port and two RPC ports per process in each cluster.
	ports := clustertest.ReservePorts(t, (2*len(nodes)+1)*count)
	clusters := make([]*e2eCluster, count)
	for i := range clusters {
		p2pPort := ports[0]
		ports = ports[1:]
		clusterDir := filepath.Join(dir, strconv.Itoa(i))
		if err := os.Mkdir(clusterDir, 0700); err != nil {
			t.Fatal(err)
		}
		cluster := &e2eCluster{
			executable: executable,
			dir:        clusterDir,
			shardRPC:   make(map[uint64]string),
		}
		for _, node := range nodes {
			privatePort, httpPort := ports[0], ports[1]
			ports = ports[2:]
			dataDir := filepath.Join(clusterDir, strings.TrimSuffix(node.file, ".toml"))
			template, err := os.ReadFile(filepath.Join(devDir, node.file))
			if err != nil {
				t.Fatal(err)
			}
			contents, err := e2eNodeConfig(template, node.chainID == 0, dataDir, privatePort, httpPort, p2pPort, rootPoSW)
			if err != nil {
				t.Fatalf("configure %s: %v", node.file, err)
			}
			endpoint := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
			if node.chainID == 0 {
				cluster.rootRPC = endpoint
			} else {
				cluster.shardRPC[node.chainID] = endpoint
			}
			if err := os.WriteFile(filepath.Join(clusterDir, node.file), contents, 0600); err != nil {
				t.Fatal(err)
			}
		}
		clusters[i] = cluster
	}
	return clusters
}

// startE2EClusters starts isolated clusters and shares a test miner across them.
func startE2EClusters(t *testing.T, count int, rootPoSW *params.PoSWConfig) (context.Context, []*e2eCluster, *poswshard.PoSW) {
	t.Helper()
	return startConfiguredClusters(t, newE2EClusters(t, count, rootPoSW))
}

func startConfiguredClusters(t *testing.T, clusters []*e2eCluster) (context.Context, []*e2eCluster, *poswshard.PoSW) {
	t.Helper()
	for _, cluster := range clusters {
		cluster.start(t)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	t.Cleanup(func() {
		if err := pow.Close(); err != nil {
			t.Error(err)
		}
	})
	return ctx, clusters, pow
}

// e2eNodeConfig overrides the dev preset by TOML key so formatting cannot change the test's consensus mode.
func e2eNodeConfig(template []byte, master bool, dataDir string, privatePort, httpPort, p2pPort int, rootPoSW *params.PoSWConfig) ([]byte, error) {
	var config map[string]any
	if err := toml.Unmarshal(template, &config); err != nil {
		return nil, err
	}
	node, ok := config["Node"].(map[string]any)
	if !ok {
		return nil, errors.New("missing [Node] table")
	}
	node["DataDir"] = dataDir
	// Test data directories can exceed the Unix socket path limit. Use loopback HTTP for RPC.
	node["IPCPath"] = ""
	node["HTTPHost"] = "127.0.0.1"
	node["PrivatePort"] = privatePort
	node["HTTPPort"] = httpPort
	node["StartLocalMining"] = false

	consensusPath := "Eth.Genesis.Config.QuarkChain"
	if master {
		consensusPath = "Root.Genesis.Config"
		modules, _ := node["HTTPModules"].([]any)
		node["HTTPModules"] = append(modules, "admin")
		p2pConfig, ok := node["P2P"].(map[string]any)
		if !ok {
			return nil, errors.New("missing [Node.P2P] table")
		}
		p2pConfig["ListenAddr"] = fmt.Sprintf("127.0.0.1:%d", p2pPort)
		p2pConfig["NAT"] = "extip:127.0.0.1"
		p2pConfig["MaxPeers"] = 8
		p2pConfig["NoDial"] = false
	} else {
		modules, _ := node["HTTPModules"].([]any)
		node["HTTPModules"] = append(modules, "debug")
	}
	consensus := config
	for _, key := range strings.Split(consensusPath, ".") {
		consensus, ok = consensus[key].(map[string]any)
		if !ok {
			return nil, fmt.Errorf("missing [%s] table", consensusPath)
		}
	}
	consensus["ConsensusType"] = string(params.ConsensusEthash)
	if master && rootPoSW != nil {
		posw, ok := consensus["PoSW"].(map[string]any)
		if !ok {
			return nil, errors.New("missing [Root.Genesis.Config.PoSW] table")
		}
		posw["AdjustmentCutoff"] = rootPoSW.AdjustmentCutoff
		posw["AdjustmentFactor"] = rootPoSW.AdjustmentFactor
		posw["MinimumDifficulty"] = rootPoSW.MinimumDifficulty.String()
	}
	return toml.Marshal(config)
}

// start launches the master and its shards, waits for root RPC readiness and
// returns an idempotent stop function. Later starts reuse this deployment.
func (c *e2eCluster) start(t *testing.T) func() {
	t.Helper()
	logFile, err := os.CreateTemp(c.dir, "cluster-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	// Cleanup runs in reverse registration order. Stop the processes before
	// collecting their final logs, then remove the deployment directory.
	t.Cleanup(func() {
		if t.Failed() || testing.Verbose() {
			logs, err := os.ReadFile(logFile.Name())
			if err != nil {
				t.Error(err)
			} else {
				t.Logf("cluster %s (%s):\n%s", filepath.Base(c.dir), logFile.Name(), logs)
			}
		}
	})
	cmd := exec.Command(c.executable, "--config", "master.toml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = c.dir, logFile, logFile
	cleanupGroup := sync.OnceFunc(clustertest.Start(t, cmd))
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = cmd.Wait()
	}()
	// Give the launcher time to stop its shards before ending the process group.
	stop := sync.OnceFunc(func() {
		defer cleanupGroup()
		if err := cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
			t.Errorf("stop cluster %s: %v", c.dir, err)
		}
		select {
		case <-done:
			if runErr != nil {
				t.Errorf("cluster %s exited: %v", c.dir, runErr)
			}
		case <-time.After(15 * time.Second):
			t.Errorf("cluster %s did not shut down", c.dir)
			cleanupGroup()
			<-done
		}
	})
	t.Cleanup(stop)

	// The master opens its HTTP RPC after initializing its shard connections.
	// A successful genesis query confirms that endpoint is ready to use.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var root struct{ Hash common.Hash }
		err := clusterRPCCall(ctx, c.rootRPC, &root, "root_getHeaderByNumber", "0x0")
		if err == nil && root.Hash != (common.Hash{}) {
			return stop
		}
		select {
		case <-done:
			t.Fatalf("cluster %s exited before readiness: %v", c.dir, runErr)
		case <-ctx.Done():
			t.Fatalf("cluster %s did not become ready: %v (last RPC error: %v)", c.dir, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// clusterRPCCall uses a short-lived HTTP client for one RPC request.
func clusterRPCCall(ctx context.Context, endpoint string, result any, method string, args ...any) error {
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		return fmt.Errorf("dial %s: %w", endpoint, err)
	}
	defer client.Close()
	if err := client.CallContext(ctx, result, method, args...); err != nil {
		return fmt.Errorf("%s at %s: %w", method, endpoint, err)
	}
	return nil
}

// setPeer uses the master's HTTP RPC to add or remove a static TCP peer, then waits for
// the dialing master to report the expected devp2p peer state. Callers use
// block RPCs separately to check sync progress.
func (c *e2eCluster) setPeer(t *testing.T, remote *e2eCluster, connected bool) {
	t.Helper()
	// Allow for devp2p dial history when reconnecting the same peer.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var node p2p.NodeInfo
	if err := clusterRPCCall(ctx, remote.rootRPC, &node, "admin_nodeInfo"); err != nil {
		t.Fatal(err)
	}
	// addPeer schedules a dial. Poll admin_peers for the connection result.
	method := "admin_removePeer"
	if connected {
		method = "admin_addPeer"
	}
	var ok bool
	if err := clusterRPCCall(ctx, c.rootRPC, &ok, method, node.Enode); err != nil || !ok {
		t.Fatalf("%s for %s: result %t, error %v", method, node.Enode, ok, err)
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var peers []p2p.PeerInfo
		if err := clusterRPCCall(ctx, c.rootRPC, &peers, "admin_peers"); err != nil {
			t.Fatal(err)
		}
		var present bool
		for _, peer := range peers {
			if _, qkc := peer.Protocols["qkc"]; qkc && peer.ID == node.ID {
				present = true
				break
			}
		}
		if present == connected {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("peer %s connected = %t, want %t: %v", node.ID, present, connected, ctx.Err())
		case <-ticker.C:
		}
	}
}

// e2eBlock holds the RPC fields used to check canonical blocks and confirmations.
type e2eBlock struct {
	Hash              common.Hash
	Number            hexutil.Uint64
	Timestamp         hexutil.Uint64
	Difficulty        *hexutil.Big
	TotalDifficulty   *hexutil.Big
	Miner             common.Address
	CoinbaseAmount    *hexutil.Big
	ShardBlockHeaders []struct{ Hash common.Hash }
}

// blockByNumber queries the canonical chain by height or block tag. Chain ID
// zero selects the root, and a missing block is returned as nil.
func (c *e2eCluster) blockByNumber(ctx context.Context, chainID uint64, number string) (*e2eBlock, error) {
	var block *e2eBlock
	if chainID == 0 {
		err := clusterRPCCall(ctx, c.rootRPC, &block, "root_getBlockByNumber", number)
		if err == nil && block != nil && (block.Difficulty == nil || block.TotalDifficulty == nil) {
			return nil, errors.New("root block RPC omitted difficulty or total difficulty")
		}
		return block, err
	}
	err := clusterRPCCall(ctx, c.shardRPC[chainID], &block, "eth_getBlockByNumber", number, false)
	return block, err
}

// requireTip checks the current head without waiting for it to change.
func (c *e2eCluster) requireTip(ctx context.Context, t *testing.T, chainID, height uint64, want common.Hash) {
	t.Helper()
	tip, err := c.blockByNumber(ctx, chainID, "latest")
	if err != nil || tip == nil || uint64(tip.Number) != height || (want != (common.Hash{}) && tip.Hash != want) {
		t.Fatalf("cluster %s chain %d: want tip at %d (hash %s), got %+v, error %v", c.dir, chainID, height, want, tip, err)
	}
}

// waitForRewind checks the new head and all former canonical heights above it.
func (c *e2eCluster) waitForRewind(ctx context.Context, t *testing.T, chainID, oldHeight uint64, head *e2eBlock) {
	t.Helper()
	c.waitForBlockByNumber(ctx, t, chainID, "latest", head.Hash)
	for height := uint64(head.Number) + 1; height <= oldHeight; height++ {
		block, err := c.blockByNumber(ctx, chainID, hexutil.EncodeUint64(height))
		if err != nil || block != nil {
			t.Fatalf("cluster %s chain %d: want no canonical block at %d after rewind to %d, got %+v, error %v", c.dir, chainID, height, head.Number, block, err)
		}
	}
}

// waitForBlock polls the canonical block at height. A source hash in want
// identifies the expected branch. A zero hash accepts any block at that height.
func (c *e2eCluster) waitForBlock(ctx context.Context, t *testing.T, chainID, height uint64, want common.Hash) *e2eBlock {
	t.Helper()
	return c.waitForBlockByNumber(ctx, t, chainID, hexutil.EncodeUint64(height), want)
}

func (c *e2eCluster) waitForBlockByNumber(ctx context.Context, t *testing.T, chainID uint64, number string, want common.Hash) *e2eBlock {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var got common.Hash
	for {
		block, err := c.blockByNumber(ctx, chainID, number)
		if err == nil && block != nil {
			got = block.Hash
			if got != (common.Hash{}) && (want == (common.Hash{}) || want == got) {
				return block
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("cluster %s chain %d block %s: got %s, want %s: %v (last RPC error: %v)", c.dir, chainID, number, got, want, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// mineBlock requests work at the expected next height, seals it, and waits
// for the submitted block to appear on the selected canonical chain.
func (c *e2eCluster) mineBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, height uint64, coinbase *common.Address) *e2eBlock {
	t.Helper()
	endpoint, namespace := c.rootRPC, "root"
	if chainID != 0 {
		endpoint, namespace = c.shardRPC[chainID], "shard"
	}
	var work struct {
		SealHash   common.Hash
		Number     hexutil.Uint64
		Difficulty *hexutil.Big
	}
	if err := clusterRPCCall(ctx, endpoint, &work, namespace+"_getWork", coinbase); err != nil {
		t.Fatal(err)
	}
	if uint64(work.Number) != height || work.Difficulty == nil || work.Difficulty.ToInt().Sign() <= 0 {
		t.Fatalf("chain %d work: height %d, difficulty %v, want height %d and positive difficulty", chainID, work.Number, work.Difficulty, height)
	}
	// Shards report effective difficulty. Root staking is disabled in the dev
	// preset, so root work uses the reported base difficulty.
	nonce, mixHash, ok := pow.SearchNonce(ctx, height, work.SealHash, work.Difficulty.ToInt(), 0)
	if !ok {
		t.Fatalf("chain %d failed to seal block %d: %v", chainID, height, ctx.Err())
	}
	var accepted bool
	if err := clusterRPCCall(ctx, endpoint, &accepted, namespace+"_submitWork", work.SealHash, nonce, mixHash); err != nil || !accepted {
		t.Fatalf("chain %d submit block %d: accepted %t, error %v", chainID, height, accepted, err)
	}
	return c.waitForBlock(ctx, t, chainID, height, common.Hash{})
}

// mineBlocks returns the canonical blocks mined over the inclusive height range.
func (c *e2eCluster) mineBlocks(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, first, last uint64, coinbase *common.Address) []*e2eBlock {
	t.Helper()
	var blocks []*e2eBlock
	for height := first; height <= last; height++ {
		blocks = append(blocks, c.mineBlock(ctx, t, pow, chainID, height, coinbase))
	}
	return blocks
}

// mineAndCheckRootBlock waits until the root timestamp can include all expected
// shard headers, mines the root block, and checks that it confirms exactly those blocks.
func (c *e2eCluster) mineAndCheckRootBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, height uint64, shardBlocks []*e2eBlock) *e2eBlock {
	t.Helper()
	var latest hexutil.Uint64
	for _, block := range shardBlocks {
		latest = max(latest, block.Timestamp)
	}
	waitForBlockTime(ctx, t, uint64(latest))
	root := c.mineBlock(ctx, t, pow, 0, height, nil)
	if len(root.ShardBlockHeaders) != len(shardBlocks) {
		t.Fatalf("root %d confirmed %d shard blocks, want %d", height, len(root.ShardBlockHeaders), len(shardBlocks))
	}
	confirmed := make(map[common.Hash]bool)
	for _, header := range root.ShardBlockHeaders {
		confirmed[header.Hash] = true
	}
	for _, block := range shardBlocks {
		if !confirmed[block.Hash] {
			t.Fatalf("root %d did not confirm shard block %d (%s)", height, block.Number, block.Hash)
		}
	}
	return root
}

func waitForBlockTime(ctx context.Context, t *testing.T, timestamp uint64) {
	t.Helper()
	timer := time.NewTimer(time.Until(time.Unix(int64(timestamp), 0)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// waitForShardBlockCommit waits for the commit marker written after the master
// acknowledges the block's header and coinbase amount.
func (c *e2eCluster) waitForShardBlockCommit(ctx context.Context, t *testing.T, chainID uint64, hash common.Hash) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	key := hexutil.Encode(append([]byte("qkc_shard_commit"), hash.Bytes()...))
	for {
		var marker hexutil.Bytes
		err := clusterRPCCall(ctx, c.shardRPC[chainID], &marker, "debug_dbGet", key)
		if err == nil {
			if len(marker) != 1 || marker[0] != 1 {
				t.Fatalf("unexpected shard commit marker for %s: %x", hash, []byte(marker))
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for shard %d block %s report: %v (last RPC error: %v)", chainID, hash, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// waitForRootDelivery waits for the canonical root to reach every shard in this cluster.
// The master's RPC can expose the root before the shards persist it and its confirmations.
func (c *e2eCluster) waitForRootDelivery(ctx context.Context, t *testing.T, root *e2eBlock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c.waitForBlock(ctx, t, 0, uint64(root.Number), root.Hash)
	key := hexutil.Encode(append([]byte("qkc_rb"), root.Hash[:]...))
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for id := range c.shardRPC {
		for {
			var data hexutil.Bytes
			err := clusterRPCCall(ctx, c.shardRPC[id], &data, "debug_dbGet", key)
			if err == nil && len(data) > 0 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("cluster %s shard %d waiting for root %d (%s): %v (last RPC error: %v)", c.dir, id, root.Number, root.Hash, ctx.Err(), err)
			case <-ticker.C:
			}
		}
	}
}
