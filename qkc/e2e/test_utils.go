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
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/naoina/toml"
	"github.com/stretchr/testify/require"
)

// The dev preset has two shards. Chain ID zero denotes the master.
const shardA, shardB = 110001, 110002

// e2eCluster holds one deployment and its RPC endpoints across process restarts.
type e2eCluster struct {
	executable string
	dir        string
	logPath    string // Log of the most recent start.
	rootRPC    string
	shardRPC   map[uint64]string
}

// TestMain owns the build directory and shares the result across fixture calls.
var clusterExecutable func() (string, error)

// nodeOverride edits the genesis and QuarkChain rules before the TOML is written.
type nodeOverride func(chainID uint64, genesis, rules map[string]any)

func useSimulatedMining(_ uint64, _, rules map[string]any) {
	rules["ConsensusType"] = string(params.ConsensusSimulate)
}

// startSingleCluster starts the scenario clock after the shared binaries are built.
func startSingleCluster(t *testing.T, configure ...nodeOverride) (context.Context, *e2eCluster) {
	t.Helper()
	// Apply the single-cluster default first so the PoSW test can select Ethash
	// for the root and shard A while shard B keeps simulated mining.
	configure = append([]nodeOverride{useSimulatedMining}, configure...)
	cluster := newE2EClusters(t, 1, false, configure...)[0]
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	cluster.start(t)
	return ctx, cluster
}

// newE2EClusters gives each cluster its own ports and data directories.
// Clusters use Ethash by default. Pass useSimulatedMining to simulate mining
// on all nodes, including when the masters need to peer with each other.
func newE2EClusters(t *testing.T, count int, enableP2P bool, configure ...nodeOverride) []*e2eCluster {
	t.Helper()
	executable, err := clusterExecutable()
	if err != nil {
		t.Fatal(err)
	}
	return newE2EClustersWithBinary(t, count, executable, enableP2P, configure...)
}

func newE2EClustersWithBinary(t *testing.T, count int, executable string, enableP2P bool, configure ...nodeOverride) []*e2eCluster {
	t.Helper()
	dir := t.TempDir()
	devDir := filepath.Join("..", "..", "qkc", "config", "dev")
	type devNode struct {
		file    string
		chainID uint64
	}
	nodes := []devNode{
		{"master.toml", 0},
		{"slave-110001.toml", shardA},
		{"slave-110002.toml", shardB},
	}
	// Reserve a master P2P port when the test connects another cluster or a test peer.
	portsPerCluster := 2 * len(nodes)
	if enableP2P {
		portsPerCluster++
	}
	ports := clustertest.ReservePorts(t, portsPerCluster*count)
	clusters := make([]*e2eCluster, count)
	for i := range clusters {
		var p2pPort int
		if enableP2P {
			p2pPort, ports = ports[0], ports[1:]
		}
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
			contents, err := e2eNodeConfig(template, node.chainID, dataDir, privatePort, httpPort, p2pPort, configure...)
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
	var configure []nodeOverride
	if rootPoSW != nil {
		configure = append(configure, func(chainID uint64, _, rules map[string]any) {
			if chainID == 0 {
				posw, ok := rules["PoSW"].(map[string]any)
				require.True(t, ok, "missing root PoSW config")
				posw["AdjustmentCutoff"] = rootPoSW.AdjustmentCutoff
				posw["AdjustmentFactor"] = rootPoSW.AdjustmentFactor
				posw["MinimumDifficulty"] = rootPoSW.MinimumDifficulty.String()
			}
		})
	}
	return startConfiguredClusters(t, newE2EClusters(t, count, true, configure...))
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

// e2eNodeConfig applies the scenario's overrides to the dev preset before writing TOML.
func e2eNodeConfig(template []byte, chainID uint64, dataDir string, privatePort, httpPort, p2pPort int, configure ...nodeOverride) ([]byte, error) {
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

	if chainID == 0 && p2pPort != 0 {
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
	} else if chainID != 0 {
		modules, _ := node["HTTPModules"].([]any)
		node["HTTPModules"] = append(modules, "debug")
	}
	section := "Eth"
	if chainID == 0 {
		section = "Root"
	}
	chain, _ := config[section].(map[string]any)
	genesis, _ := chain["Genesis"].(map[string]any)
	rules, _ := genesis["Config"].(map[string]any)
	if chainID != 0 {
		rules, _ = rules["QuarkChain"].(map[string]any)
	}
	if rules == nil {
		return nil, fmt.Errorf("missing QuarkChain rules for chain %d", chainID)
	}
	rules["ConsensusType"] = string(params.ConsensusEthash)
	for _, override := range configure {
		override(chainID, genesis, rules)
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
	c.logPath = logFile.Name()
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

// shardClient opens an Ethereum RPC client for the specified shard and closes it during test cleanup.
func (c *e2eCluster) shardClient(ctx context.Context, t *testing.T, chainID uint64) *ethclient.Client {
	t.Helper()
	client, err := ethclient.DialContext(ctx, c.shardRPC[chainID])
	require.NoError(t, err, "dial shard %d on %s", chainID, c.dir)
	t.Cleanup(client.Close)
	return client
}

// setPeer waits until both masters report the other peer as QKC-ready after
// adding a static peer, or absent after removing it.
func (c *e2eCluster) setPeer(t *testing.T, remote *e2eCluster, connected bool) {
	t.Helper()
	// Allow for devp2p dial history when reconnecting the same peer.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var localNode, remoteNode p2p.NodeInfo
	require.NoError(t, clusterRPCCall(ctx, c.rootRPC, &localNode, "admin_nodeInfo"))
	require.NoError(t, clusterRPCCall(ctx, remote.rootRPC, &remoteNode, "admin_nodeInfo"))
	method, want := "admin_removePeer", "absent"
	if connected {
		method, want = "admin_addPeer", "ready"
	}
	var ok bool
	if err := clusterRPCCall(ctx, c.rootRPC, &ok, method, remoteNode.Enode); err != nil || !ok {
		t.Fatalf("%s for %s: result %t, error %v", method, remoteNode.Enode, ok, err)
	}

	peerStatus := func(endpoint, id string) string {
		var peers []p2p.PeerInfo
		require.NoError(t, clusterRPCCall(ctx, endpoint, &peers, "admin_peers"))
		for _, peer := range peers {
			if peer.ID == id {
				info, _ := peer.Protocols["qkc"].(map[string]any)
				if status, ok := info["status"].(string); ok {
					return status
				}
				return "handshake"
			}
		}
		return "absent"
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		local := peerStatus(c.rootRPC, remoteNode.ID)
		other := peerStatus(remote.rootRPC, localNode.ID)
		if local == want && other == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("peer status on %s: %s, on %s: %s, want %s: %v", localNode.ID, local, remoteNode.ID, other, want, ctx.Err())
		case <-ticker.C:
		}
	}
}

// e2eBlock holds the RPC fields used to check canonical blocks and confirmations.
type e2eBlock struct {
	Hash              common.Hash
	Miner             common.Address
	CoinbaseAmount    *hexutil.Big
	BaseFeePerGas     hexutil.Big
	Number            hexutil.Uint64
	Timestamp         hexutil.Uint64
	Difficulty        *hexutil.Big
	TotalDifficulty   *hexutil.Big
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

func (c *e2eCluster) miningRPC(ctx context.Context, chainID uint64, result any, method string, args ...any) error {
	if chainID == 0 {
		return clusterRPCCall(ctx, c.rootRPC, result, "root_"+method, args...)
	}
	return clusterRPCCall(ctx, c.shardRPC[chainID], result, "shard_"+method, args...)
}

func (c *e2eCluster) getWork(ctx context.Context, t *testing.T, chainID uint64, coinbase ...common.Address) mining.RPCMiningWork {
	t.Helper()
	var miner *common.Address
	if len(coinbase) > 0 {
		require.Len(t, coinbase, 1)
		miner = &coinbase[0]
	}
	var work mining.RPCMiningWork
	require.NoError(t, c.miningRPC(ctx, chainID, &work, "getWork", miner))
	return work
}

// mineBlock uses a zero seal for POW_SIMULATE when pow is nil. Both modes
// wait for the submitted block to appear on the canonical chain.
func (c *e2eCluster) mineBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, height uint64, coinbase ...common.Address) *e2eBlock {
	t.Helper()
	work := c.getWork(ctx, t, chainID, coinbase...)
	if uint64(work.Number) != height || work.Difficulty == nil || work.Difficulty.ToInt().Sign() <= 0 {
		t.Fatalf("chain %d work: height %d, difficulty %v, want height %d and positive difficulty", chainID, work.Number, work.Difficulty, height)
	}
	var nonce types.BlockNonce
	var mixHash common.Hash
	if pow != nil {
		var ok bool
		nonce, mixHash, ok = pow.SearchNonce(ctx, height, work.SealHash, work.Difficulty.ToInt(), 0)
		if !ok {
			t.Fatalf("chain %d failed to seal block %d: %v", chainID, height, ctx.Err())
		}
	}
	var accepted bool
	if err := c.miningRPC(ctx, chainID, &accepted, "submitWork", work.SealHash, nonce, mixHash); err != nil || !accepted {
		t.Fatalf("chain %d submit block %d: accepted %t, error %v", chainID, height, accepted, err)
	}
	return c.waitForBlock(ctx, t, chainID, height, common.Hash{})
}

// mineBlocks returns the canonical blocks mined over the inclusive height range.
func (c *e2eCluster) mineBlocks(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, first, last uint64, coinbase ...common.Address) []*e2eBlock {
	t.Helper()
	var blocks []*e2eBlock
	for height := first; height <= last; height++ {
		blocks = append(blocks, c.mineBlock(ctx, t, pow, chainID, height, coinbase...))
	}
	return blocks
}

// waitForShardTimestamps waits until the clock reaches the latest shard timestamp.
func waitForShardTimestamps(ctx context.Context, t *testing.T, shardBlocks ...*e2eBlock) {
	t.Helper()
	var latest hexutil.Uint64
	for _, block := range shardBlocks {
		latest = max(latest, block.Timestamp)
	}
	timer := time.NewTimer(time.Until(time.Unix(int64(latest), 0)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// mineAndCheckRootBlock waits until the root timestamp can include all expected
// shard headers, mines the root block, and checks that it confirms exactly those blocks.
func (c *e2eCluster) mineAndCheckRootBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, height uint64, shardBlocks []*e2eBlock, coinbase ...common.Address) *e2eBlock {
	t.Helper()
	waitForShardTimestamps(ctx, t, shardBlocks...)
	root := c.mineBlock(ctx, t, pow, 0, height, coinbase...)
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
