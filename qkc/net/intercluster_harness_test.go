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

package qkcnet_test

import (
	"bytes"
	"context"
	"encoding/binary"
	"fmt"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/internal/reexec"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/gofrs/flock"
	"github.com/naoina/toml"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	// clustertest.Start re-executes this test binary to launch the watchdog.
	if !reexec.Init() {
		os.Exit(m.Run())
	}
}

const (
	rootChainID = 0
	shard1ID    = 110001
	shard2ID    = 110002
)

// processCluster holds the endpoints and process handle for one master and its slaves.
type processCluster struct {
	bin, dir string
	// rootRPC is the master's HTTP endpoint; shardRPC maps a shard chain ID
	// to that slave's HTTP endpoint.
	rootRPC  string
	shardRPC map[uint64]string
	// info is the master's geth node identity from admin_nodeInfo. Other
	// clusters use info.Enode for admin_addPeer and info.ID for peer checks.
	info p2p.NodeInfo
	// signalMasterAndWait signals only the master and waits for its exit and log pipe EOF.
	signalMasterAndWait func(syscall.Signal) error
}

// startDisconnectedClusters starts A, B and C with static peering left to the tests.
// The four-minute context covers mining and RPC operations after startup.
func startDisconnectedClusters(t *testing.T) (context.Context, *processCluster, *processCluster, *processCluster) {
	t.Helper()
	bin, err := clustertest.Build(t.Context(), "../..", t.TempDir())
	require.NoError(t, err)
	const portsPerCluster = 7 // Private TCP and HTTP per node, plus master P2P.
	ports := clustertest.ReservePorts(t, 3*portsPerCluster)
	hub := startProcessCluster(t, bin, ports[:portsPerCluster])
	a := startProcessCluster(t, bin, ports[portsPerCluster:2*portsPerCluster])
	b := startProcessCluster(t, bin, ports[2*portsPerCluster:])

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	return ctx, hub, a, b
}

// startProcessCluster starts one master and two slaves using separate datadirs
// and loopback endpoints, then waits for the master's RPC.
func startProcessCluster(t *testing.T, bin string, ports []int) *processCluster {
	t.Helper()
	c := &processCluster{bin: bin, dir: t.TempDir(), shardRPC: make(map[uint64]string)}
	// Each node gets a private port and an HTTP port. The final port is for master P2P.
	for i, id := range []uint64{rootChainID, shard1ID, shard2ID} {
		name := "master"
		if id != 0 {
			name = fmt.Sprintf("slave-%d", id)
		}
		template, err := os.ReadFile(filepath.Join("..", "config", "dev", name+".toml"))
		require.NoError(t, err)
		var cfg map[string]any
		require.NoError(t, toml.Unmarshal(template, &cfg))
		table := func(path ...string) map[string]any {
			t.Helper()
			current := cfg
			for _, key := range path {
				var ok bool
				current, ok = current[key].(map[string]any)
				require.True(t, ok, "missing table %v in %s.toml", path, name)
			}
			return current
		}
		node := table("Node")
		node["DataDir"] = filepath.Join(c.dir, name)
		node["IPCPath"] = ""
		node["PrivatePort"] = ports[2*i]
		node["HTTPPort"] = ports[2*i+1]
		node["StartLocalMining"] = false
		endpoint := fmt.Sprintf("http://127.0.0.1:%d", ports[2*i+1])
		if id == 0 {
			// External QKC peers connect through the master.
			c.rootRPC = endpoint
			node["HTTPModules"] = []string{"admin", "root"}
			network := table("Node", "P2P")
			network["ListenAddr"] = fmt.Sprintf("127.0.0.1:%d", ports[6])
			network["NAT"] = "extip:127.0.0.1"
			network["MaxPeers"] = 4 // Leave room for two inbound peers and the reserved outbound slots.
			network["NoDial"] = false
			network["NoDiscovery"] = true
			table("Root", "Genesis", "Config")["ConsensusType"] = string(params.ConsensusEthash)
		} else {
			c.shardRPC[id] = endpoint
			table("Eth", "Genesis", "Config", "QuarkChain")["ConsensusType"] = string(params.ConsensusEthash)
		}
		data, err := toml.Marshal(cfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(c.dir, name+".toml"), data, 0600))
	}

	// The watchdog cleans up the process group even if the test binary exits early.
	var logs bytes.Buffer
	cmd := exec.Command(bin, "--config", "master.toml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = c.dir, &logs, &logs
	cleanupGroup := clustertest.Start(t, cmd)
	// The slaves inherit the log pipe. Even after the master dies, cmd.Wait
	// waits for EOF while any slave still holds the write end.
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = cmd.Wait()
		close(done)
	}()
	// Registered before the graceful stop so group cleanup and log collection run last.
	t.Cleanup(func() {
		cleanupGroup()
		<-done
		if t.Failed() || testing.Verbose() {
			t.Logf("cluster %s:\n%s", c.dir, logs.String())
		}
	})
	// Signal only the master. The watchdog stays alive until test cleanup.
	stopRequested := false
	c.signalMasterAndWait = func(sig syscall.Signal) error {
		stopRequested = true
		if err := cmd.Process.Signal(sig); err != nil {
			return err
		}
		select {
		case <-done:
			return runErr
		case <-time.After(15 * time.Second):
			return fmt.Errorf("cluster %s did not exit on %s before watchdog cleanup", c.dir, sig)
		}
	}
	t.Cleanup(func() {
		if !stopRequested {
			if err := c.signalMasterAndWait(syscall.SIGTERM); err != nil {
				t.Errorf("stop cluster %s: %v", c.dir, err)
			}
		}
	})
	// The master starts HTTP after initializing its slaves. Cache its node ID
	// so the test can identify the peer after its master exits.
	waitForRPC(t, t.Context(), func(ctx context.Context) error {
		return callRPC(ctx, c.rootRPC, &c.info, "admin_nodeInfo")
	})
	require.NotEmpty(t, c.info.ID)
	require.NotEmpty(t, c.info.Enode)
	return c
}

// setPeer adds or removes a static dial from c to remote. admin_addPeer starts
// background dialing: geth establishes the connection and invokes QKC runPeer,
// which exchanges HELLO automatically. The RPC returns without waiting for these
// steps or for synchronization of the root tip advertised in HELLO.
func (c *processCluster) setPeer(ctx context.Context, t *testing.T, remote *processCluster, method string) {
	t.Helper()
	var ok bool
	require.NoError(t, callRPC(ctx, c.rootRPC, &ok, method, remote.info.Enode))
	require.True(t, ok, "%s for %s", method, remote.info.ID)
}

// waitForPeerSet waits until admin_peers lists exactly the requested IDs
// and reports the QKC protocol for each. Pending dials are outside this snapshot.
// This only observes connections; it does not trigger dialing or handshakes.
// Only the presence of the QKC protocol entry is checked, not its value:
// "handshake", status "connected", and status "ready" all pass this check.
// It therefore does not wait for QKC readiness or root synchronization.
func (c *processCluster) waitForPeerSet(ctx context.Context, t *testing.T, ids ...string) map[string]p2p.PeerInfo {
	t.Helper()
	var byID map[string]p2p.PeerInfo
	waitForRPC(t, ctx, func(ctx context.Context) error {
		var peers []p2p.PeerInfo
		if err := callRPC(ctx, c.rootRPC, &peers, "admin_peers"); err != nil {
			return err
		}
		byID = make(map[string]p2p.PeerInfo, len(peers))
		for _, peer := range peers {
			byID[peer.ID] = peer
		}
		if len(peers) != len(ids) {
			return fmt.Errorf("%s: expected peers %v, got %+v", c.rootRPC, ids, peers)
		}
		for _, id := range ids {
			if _, ok := byID[id].Protocols["qkc"]; !ok {
				return fmt.Errorf("%s: missing QKC peer %s", c.rootRPC, id)
			}
		}
		return nil
	})
	return byID
}

// blockTip is the minimal block identity the tests compare across clusters.
type blockTip struct {
	Hash   common.Hash
	Number hexutil.Uint64
}

// tip reads the canonical tip of one chain: the root chain from the master,
// a shard chain from that shard's slave.
func (c *processCluster) tip(ctx context.Context, chainID uint64) (blockTip, error) {
	var tip blockTip
	var err error
	if chainID == rootChainID {
		err = callRPC(ctx, c.rootRPC, &tip, "root_getHeaderByNumber", "latest")
	} else {
		err = callRPC(ctx, c.shardRPC[chainID], &tip, "eth_getBlockByNumber", "latest", false)
	}
	return tip, err
}

// mineBlock returns a fresh tip so a receiver already at the old tip cannot
// satisfy the delivery check before a message crosses the connection.
func (c *processCluster) mineBlock(ctx context.Context, t *testing.T, chainID uint64) blockTip {
	t.Helper()
	previous, err := c.tip(ctx, chainID)
	require.NoError(t, err)
	var args []string
	if chainID == rootChainID {
		args = []string{"mine", "--root", "--rpc", c.rootRPC}
	} else {
		args = []string{"mine", "--rpc", c.shardRPC[chainID]}
	}
	output, err := exec.CommandContext(ctx, c.bin, args...).CombinedOutput()
	require.NoError(t, err, "cluster mine: %s", output)
	tip, err := c.tip(ctx, chainID)
	require.NoError(t, err)
	require.NotZero(t, tip.Hash)
	require.Greater(t, tip.Number, previous.Number, "mining on chain %d must produce a fresh tip", chainID)
	return tip
}

// waitForTip waits for the receiving cluster to report the sender's canonical block.
func (c *processCluster) waitForTip(ctx context.Context, t *testing.T, chainID uint64, want blockTip) {
	t.Helper()
	waitForRPC(t, ctx, func(ctx context.Context) error {
		tip, err := c.tip(ctx, chainID)
		if err == nil && tip != want {
			return fmt.Errorf("%s chain %d: want #%d %s, got #%d %s", c.dir, chainID, want.Number, want.Hash, tip.Number, tip.Hash)
		}
		return err
	})
}

// waitForRootDelivery waits for receiving cluster c to import root and finish
// forwarding it from its master to its slaves. It does not mine or send a root.
// In these tests hub mines root before A/B connect or reconnect. hub's QKC HELLO
// advertises its root tip, triggering the receiving master's synchronization
// from hub; an already connected receiver can learn the tip through a broadcast.
//
// Observing the master's root tip alone is insufficient: it becomes visible
// before the slaves acknowledge delivery. root_getWork waits for that delivery
// when building work on root; height root.Number+1 confirms the work uses root.
// This must finish before the next shard tip broadcast, because a slave ignores
// a shard tip referencing an unknown root and does not retry it.
func (c *processCluster) waitForRootDelivery(ctx context.Context, t *testing.T, root blockTip) {
	t.Helper()
	c.waitForTip(ctx, t, rootChainID, root)
	waitForRPC(t, ctx, func(ctx context.Context) error {
		var work mining.RPCMiningWork
		if err := callRPC(ctx, c.rootRPC, &work, "root_getWork"); err != nil {
			return err
		}
		if work.Number != root.Number+1 {
			return fmt.Errorf("%s: want root work at height %d, got %d", c.rootRPC, root.Number+1, work.Number)
		}
		return nil
	})
}

// requireSlavesStopped checks that each slave released its datadir lock and
// closed its RPC listener before watchdog cleanup. Both checks work even if
// an exited slave's PID is still present as a zombie.
func (c *processCluster) requireSlavesStopped(ctx context.Context, t *testing.T) {
	t.Helper()
	for id, endpoint := range c.shardRPC {
		path := filepath.Join(c.dir, fmt.Sprintf("slave-%d", id), "geth", "LOCK")
		lock := flock.New(path, flock.SetFlag(os.O_RDWR))
		acquired, err := lock.TryLock()
		require.NoError(t, err)
		require.True(t, acquired, "slave %d still holds its datadir", id)
		require.NoError(t, lock.Unlock())
		var chainID hexutil.Uint64
		require.ErrorIs(t, callRPC(ctx, endpoint, &chainID, "eth_chainId"), syscall.ECONNREFUSED)
	}
}

func callRPC(ctx context.Context, endpoint string, result any, method string, args ...any) error {
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := client.CallContext(ctx, result, method, args...); err != nil {
		return fmt.Errorf("%s at %s: %w", method, endpoint, err)
	}
	return nil
}

// All attempts in one wait share a deadline of at most 45 seconds to allow
// geth's static dial history to expire on reconnect.
func waitForRPC(t *testing.T, ctx context.Context, check func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		err := check(ctx)
		if err == nil {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for RPC state: %v (last observation: %v)", ctx.Err(), err)
		}
	}
}

// routeTestCluster holds an in-process cluster's devp2p server and slave
// fixtures, indexed by shard chain ID.
type routeTestCluster struct {
	server *p2p.Server
	peerID uint64
	slaves map[uint64]*routeTestSlave
}

// Only shard business handlers are stubbed. Master owns the production P2P
// and cluster services, including forwarding and peer cleanup.
func startRouteTestCluster(ctx context.Context, t *testing.T, name string) *routeTestCluster {
	t.Helper()
	cfg, err := config.LoadMaster(filepath.Join("..", "config", "dev", "master.toml"))
	require.NoError(t, err)
	cfg.Node = node.Config{Name: name, P2P: p2p.Config{
		ListenAddr: "127.0.0.1:0", MaxPeers: 4, NoDial: true, NoDiscovery: true,
	}}
	cluster := &routeTestCluster{slaves: make(map[uint64]*routeTestSlave)}
	for i := range cfg.Slaves {
		deployment := &cfg.Slaves[i]
		slave := &routeTestSlave{genesis: deployment.Genesis.ToBlock()}
		// The shutdown callback fires from the master-conn failure path and
		// must not block it, hence the goroutine.
		service, err := slavenet.NewService(slavenet.ServiceConfig{
			LocalChainID: deployment.Info.ChainID, ConfiguredChainIDs: cfg.Genesis.Config.ChainIDs,
			ListenAddr: "127.0.0.1:0", Shutdown: func() { go slave.service.Stop() },
		}, slave)
		require.NoError(t, err)
		slave.service = service
		t.Cleanup(func() { require.NoError(t, service.Stop()) })
		require.NoError(t, service.Start())
		deployment.Info.Port = uint16(service.Addr().(*net.TCPAddr).Port)
		cluster.slaves[deployment.Info.ChainID.Uint64()] = slave
	}
	stack, err := node.New(&cfg.Node)
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, stack.Close()) })
	backend, err := master.New(stack, cfg, node.DatabaseOptions{})
	require.NoError(t, err)
	// Node.Close stops registered lifecycles only after a successful Start.
	if err := backend.InitCluster(ctx); err != nil {
		require.NoError(t, backend.Stop())
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		require.NoError(t, backend.Stop())
		t.Fatal(err)
	}
	cluster.server = stack.Server()
	// Derive the cluster peer ID from the low 64 bits of the devp2p node ID,
	// using the same mapping as p2pnet.
	id := cluster.server.Self().ID()
	cluster.peerID = binary.BigEndian.Uint64(id[len(id)-8:])
	return cluster
}

// A one-shot TCP dial runs geth's normal handshake without registering a
// static peer that could reconnect during the cleanup assertions.
func (cluster *routeTestCluster) dialOnce(ctx context.Context, t *testing.T, hub *routeTestCluster) {
	t.Helper()
	fd, err := new(net.Dialer).DialContext(ctx, "tcp", hub.server.ListenAddr)
	require.NoError(t, err)
	require.NoError(t, cluster.server.SetupConn(fd, 0, hub.server.Self()))
}

type routeTestSlave struct {
	testutil.SlaveBackendAdapter
	service     *slavenet.Service
	genesis     *types.Block
	closedPeers sync.Map // PeerIDs passed to the shard's HandlePeerClosed callback.
}

func (s *routeTestSlave) Init(*qkctypes.RootBlock) error { return nil }

func (s *routeTestSlave) HandlePeerClosed(peerID uint64) { s.closedPeers.Store(peerID, true) }

// GetShardBlocks serves the local genesis. All clusters share the dev preset,
// so the hash a remote route asks for equals this slave's genesis hash.
func (s *routeTestSlave) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	if slices.Contains(hashes, s.genesis.Hash()) {
		return []*types.Block{s.genesis}, nil
	}
	return nil, nil
}

func (s *routeTestSlave) AddXshardTxList(common.Hash, []*types.DepositTx) error { return nil }

// waitForShardReply sends an RPC request for peerID's shard genesis block.
// It retries until the expected block comes back, confirming this slave can
// send requests to that peer's slave and receive its replies.
func (s *routeTestSlave) waitForShardReply(ctx context.Context, t *testing.T, peerID uint64) {
	t.Helper()
	hash := s.genesis.Hash()
	waitForRPC(t, ctx, func(ctx context.Context) error {
		attempt, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		blocks, err := s.service.SendGetShardBlocks(attempt, peerID, []common.Hash{hash})
		if err != nil {
			return err
		}
		if len(blocks) != 1 || blocks[0].Hash() != hash {
			return fmt.Errorf("peer %d did not serve shard block %s", peerID, hash)
		}
		return nil
	})
}
