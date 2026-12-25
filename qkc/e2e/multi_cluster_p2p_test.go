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
	"encoding/binary"
	"fmt"
	"math/big"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/gofrs/flock"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// A and B each dial hub. The scenarios isolate A and check that B stays connected.
//
//	A ──dial──▶ hub ◀──dial── B

// TestP2PConnectionLifecycle checks that removing hub from A's static peers
// stops shard block delivery to A, adding hub back restores it, and a clean
// shutdown of A's master stops its slaves. B keeps its connection to hub.
//
//  1. Start hub, A, and B disconnected. Hub mines root block 1, then A and B
//     add hub as a static peer. Check the peer lists and save B's TCP connection
//     addresses. Once the root reaches A's and B's slaves, hub mines block 1
//     on shard 110002. Check that both receive it.
//  2. Remove hub from A's static peers. Check that A has no peers and hub
//     lists only B. Hub mines shard block 2. B receives it and A's tip stays
//     at block 1.
//  3. Hub mines root block 2 while A is disconnected. Add hub back on A and
//     wait for the root to reach A's and B's slaves. Check that both receive
//     hub's shard block 3.
//  4. Send SIGTERM to A's master. Check that it exits cleanly, its slaves stop,
//     and hub drops A. B mines shard block 4 and hub receives it. Compare B's
//     TCP addresses after removal, reconnection, and shutdown.
func TestP2PConnectionLifecycle(t *testing.T) {
	ctx, hub, a, b, signalA := startDisconnectedClusters(t)
	hubID, aID, bID := hub.nodeID(ctx, t), a.nodeID(ctx, t), b.nodeID(ctx, t)

	// 1. Prepare working connections before testing disconnects: connect A/B to
	// hub, check who is connected, and confirm both receive a block from hub.
	// Mine a root first so the handshake has a new root for A/B to sync.
	initialRoot := hub.mineBlock(ctx, t, nil, 0, 1)
	a.setPeer(t, hub, true)
	b.setPeer(t, hub, true)
	// admin_addPeer starts dialing and handshakes automatically. Wait until
	// hub lists A/B and each of A/B lists only hub; root sync may still be running.
	peers := hub.waitForPeerSet(ctx, t, aID, bID)
	a.waitForPeerSet(ctx, t, hubID)
	b.waitForPeerSet(ctx, t, hubID)
	// Save B's TCP addresses to check later that changing A did not reconnect B.
	// B's node ID alone cannot tell us whether B reconnected.
	originalBConnection := peers[bID].Network

	// The handshake tells A/B about hub's root. Wait for their masters to fetch
	// it and send it to their slaves, or the slaves would ignore the next shard block.
	a.waitForRootDelivery(ctx, t, initialRoot)
	b.waitForRootDelivery(ctx, t, initialRoot)

	// Send a new shard block and confirm both A/B receive it, proving delivery
	// works before we disconnect A. Use shard 2 to avoid shard 1's root rewards.
	initialBlock := hub.mineBlock(ctx, t, nil, shardB, 1)
	a.waitForBlockByNumber(ctx, t, shardB, "latest", initialBlock.Hash)
	b.waitForBlockByNumber(ctx, t, shardB, "latest", initialBlock.Hash)

	// 2. Remove hub from A's static peers so A disconnects without redialing.
	// Expect A to have no peers, while hub and B keep their original connection.
	a.setPeer(t, hub, false)
	peers = hub.waitForPeerSet(ctx, t, bID)
	a.waitForPeerSet(ctx, t)
	b.waitForPeerSet(ctx, t, hubID)
	require.Equal(t, originalBConnection, peers[bID].Network)

	// Send another block: B must receive it, while A must still report the old
	// block. This checks that removing A actually stops block delivery to it.
	blockWhileIsolated := hub.mineBlock(ctx, t, nil, shardB, 2)
	b.waitForBlockByNumber(ctx, t, shardB, "latest", blockWhileIsolated.Hash)
	a.requireTip(ctx, t, shardB, 1, initialBlock.Hash)

	// 3. Mine a root while A is disconnected, then reconnect A. A must be able
	// to sync the missed root and receive new shard blocks again; B must stay connected.
	reconnectRoot := hub.mineBlock(ctx, t, nil, 0, 2)
	a.setPeer(t, hub, true)
	peers = hub.waitForPeerSet(ctx, t, aID, bID)
	a.waitForPeerSet(ctx, t, hubID)
	b.waitForPeerSet(ctx, t, hubID)
	require.Equal(t, originalBConnection, peers[bID].Network)

	// A learns about the missed root during the new handshake; B receives the
	// announcement over its existing connection. Wait until their slaves have it.
	a.waitForRootDelivery(ctx, t, reconnectRoot)
	b.waitForRootDelivery(ctx, t, reconnectRoot)

	// A receiving this new block proves delivery works again after reconnecting.
	blockAfterReconnect := hub.mineBlock(ctx, t, nil, shardB, 3)
	a.waitForBlockByNumber(ctx, t, shardB, "latest", blockAfterReconnect.Hash)
	b.waitForBlockByNumber(ctx, t, shardB, "latest", blockAfterReconnect.Hash)

	// 4. Shut down A's master normally while connected. Its slaves must also
	// stop, and hub must remove A without disconnecting B.
	hub.waitForPeerSet(ctx, t, aID, bID)
	require.NoError(t, signalA(syscall.SIGTERM), "A's master must exit cleanly")
	a.waitForSlavesStopped(ctx, t)
	hub.waitForPeerSet(ctx, t, bID)
	b.waitForPeerSet(ctx, t, hubID)

	// Send a block from B to hub to confirm they can still communicate after A stops.
	blockAfterShutdown := b.mineBlock(ctx, t, nil, shardB, 4)
	hub.waitForBlockByNumber(ctx, t, shardB, "latest", blockAfterShutdown.Hash)
	peers = hub.waitForPeerSet(ctx, t, bID)
	require.Equal(t, originalBConnection, peers[bID].Network)
}

// TestRemoteMasterFailure checks that A's slaves stop on their own after A's
// master is killed and that hub drops A while keeping its connection to B.
//
//  1. Start hub, A, and B disconnected. Hub mines root block 1, then A and B
//     add hub as a static peer. Check the peer lists and save B's TCP connection
//     addresses. Once the root reaches A's and B's slaves, hub mines block 1
//     on shard 110002. Check that both receive it.
//  2. Send SIGKILL only to A's master and verify its exit signal. Before test
//     cleanup, check that A's slaves release their datadir locks and their
//     RPC ports refuse connections.
//  3. Check that hub lists only B and B still lists hub. B mines shard block 2
//     and hub receives it. Check that B's TCP connection addresses still match.
func TestRemoteMasterFailure(t *testing.T) {
	ctx, hub, a, b, signalA := startDisconnectedClusters(t)
	hubID, aID, bID := hub.nodeID(ctx, t), a.nodeID(ctx, t), b.nodeID(ctx, t)

	// 1. Prepare working connections before killing A: connect A/B to hub,
	// check the peer lists, and confirm both receive a block from hub.
	// Mine a root first; A/B learn about it during the automatic handshake.
	initialRoot := hub.mineBlock(ctx, t, nil, 0, 1)
	a.setPeer(t, hub, true)
	b.setPeer(t, hub, true)
	peers := hub.waitForPeerSet(ctx, t, aID, bID)
	a.waitForPeerSet(ctx, t, hubID)
	b.waitForPeerSet(ctx, t, hubID)
	originalBConnection := peers[bID].Network

	// Wait for A/B to fetch hub's root and send it to their slaves, so the
	// slaves can accept the shard block we send next.
	a.waitForRootDelivery(ctx, t, initialRoot)
	b.waitForRootDelivery(ctx, t, initialRoot)

	initialBlock := hub.mineBlock(ctx, t, nil, shardB, 1)
	a.waitForBlockByNumber(ctx, t, shardB, "latest", initialBlock.Hash)
	b.waitForBlockByNumber(ctx, t, shardB, "latest", initialBlock.Hash)

	// 2. Kill only A's master with SIGKILL, so it cannot tell its slaves to stop.
	// Check that it really died from SIGKILL and its slaves stopped on their own.
	err := signalA(syscall.SIGKILL)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, syscall.SIGKILL, exitErr.Sys().(syscall.WaitStatus).Signal())
	a.waitForSlavesStopped(ctx, t)

	// 3. Check that hub removed the dead A but kept B. Send a new block from B
	// to hub to prove A's crash did not stop their communication or reconnect B.
	hub.waitForPeerSet(ctx, t, bID)
	b.waitForPeerSet(ctx, t, hubID)

	blockAfterFailure := b.mineBlock(ctx, t, nil, shardB, 2)
	hub.waitForBlockByNumber(ctx, t, shardB, "latest", blockAfterFailure.Hash)
	peers = hub.waitForPeerSet(ctx, t, bID)
	require.Equal(t, originalBConnection, peers[bID].Network)
}

// TestVirtualConnFailureDisconnectsPeer checks that closing one hub slave's
// virtual connection to A drops A's P2P session and removes A's routes from
// both hub slaves. Routes to B and between hub's own slaves keep working.
// The three clusters run in one process using real TCP connections and stubbed
// shard handlers.
//
//  1. Use one-shot dials from A and B to hub to prevent automatic redials.
//     Each hub slave fetches the probe block for its shard from both peers.
//     Save B's peer connection to hub.
//  2. Close the virtual connection from hub's shard 110001 to A. Check that
//     hub lists only B and A has no peers.
//  3. Check that both hub slaves record A's peer removal and that requests to
//     A fail with "no virtual connection". Both slaves still fetch B's probe
//     blocks and keep B's routes. Check that B retains the same peer connection.
//  4. Send an empty cross-shard deposit list from hub's shard 110001 to 110002
//     and check that the receiving slave records it.
func TestVirtualConnFailureDisconnectsPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	// A and B each dial hub once.
	hub := startRouteTestCluster(ctx, t, "hub")
	a := startRouteTestCluster(ctx, t, "A")
	b := startRouteTestCluster(ctx, t, "B")

	// 1. Connect A and B to hub, then send RPC requests to confirm they can
	// exchange shard blocks before testing what happens when A disconnects.
	a.dialOnce(ctx, t, hub)
	b.dialOnce(ctx, t, hub)
	// Each hub slave requests the distinct probe block of its counterpart on A and B.
	for chainID, slave := range hub.slaves {
		slave.waitForShardReply(ctx, t, a.peerID, a.slaves[chainID].probeBlock.Hash())
		slave.waitForShardReply(ctx, t, b.peerID, b.slaves[chainID].probeBlock.Hash())
	}
	require.Len(t, hub.server.Peers(), 2)
	// B should only be connected to hub: check its peer count and the peer's node ID.
	// Save this connection so we can check it is still the same one after A disconnects.
	bPeers := b.server.Peers()
	require.Len(t, bPeers, 1)
	require.Equal(t, hub.server.Self().ID(), bPeers[0].ID())

	// 2. Break only hub shard 1's connection to A to simulate a slave connection
	// failure. Expect hub's master to disconnect A completely while keeping B.
	hub.slaves[shardA].service.ClosePeer(a.peerID)
	require.Eventually(t, func() bool {
		hubPeers := hub.server.Peers()
		hubKeptOnlyB := len(hubPeers) == 1 && hubPeers[0].ID() == b.server.Self().ID()
		return hubKeptOnlyB && a.server.PeerCount() == 0
	}, 5*time.Second, 10*time.Millisecond, "hub should drop A and retain B")

	// 3. Check that both hub slaves removed A, not just the one we closed.
	// Requests to A must fail because its connection is missing, not time out.
	// Requests to B must still return blocks, proving B was not affected.
	for chainID, slave := range hub.slaves {
		// Request A's shard block: expect "no virtual connection" and a recorded close.
		_, err := slave.service.SendGetShardBlocks(ctx, a.peerID, []common.Hash{a.slaves[chainID].probeBlock.Hash()})
		require.EqualError(t, err, fmt.Sprintf("no virtual connection for peer %d", a.peerID), "shard %d", chainID)
		_, aDestroyed := slave.closedPeers.Load(a.peerID)
		require.True(t, aDestroyed, "shard %d must receive A's destroy command", chainID)

		// Request B's shard block: expect a reply and no recorded close.
		slave.waitForShardReply(ctx, t, b.peerID, b.slaves[chainID].probeBlock.Hash())
		_, bDestroyed := slave.closedPeers.Load(b.peerID)
		require.False(t, bDestroyed, "shard %d must retain B's route", chainID)
	}
	// B must still use the same connection to hub, rather than having reconnected.
	remaining := b.server.Peers()
	require.Len(t, remaining, 1)
	require.Same(t, bPeers[0], remaining[0], "B must retain its connection to hub")

	// 4. Check that disconnecting A did not break communication inside hub:
	// Send an empty cross-shard deposit list and verify that shard 2 receives it.
	sender := hub.slaves[shardA]
	sourceHash := sender.probeBlock.Hash()
	require.NoError(t, sender.service.BroadcastXShardTxList(ctx, big.NewInt(shardB), sourceHash, nil))
	_, received := hub.slaves[shardB].receivedXShardLists.Load(sourceHash)
	require.True(t, received, "hub shard %d did not receive the cross-shard list for %s", shardB, sourceHash)
}

// startDisconnectedClusters starts three clusters with RPC-controlled simulated mining.
func startDisconnectedClusters(t *testing.T) (context.Context, *e2eCluster, *e2eCluster, *e2eCluster, func(syscall.Signal) error) {
	t.Helper()
	clusters := newE2EClusters(t, 3, true, []nodeOverride{useSimulatedMining})
	hub, a, b := clusters[0], clusters[1], clusters[2]
	hub.start(t)
	signalA := a.start(t)
	b.start(t)

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	return ctx, hub, a, b, signalA
}

func (c *e2eCluster) nodeID(ctx context.Context, t *testing.T) string {
	t.Helper()
	var info p2p.NodeInfo
	require.NoError(t, clusterRPCCall(ctx, c.rootRPC, &info, "admin_nodeInfo"))
	require.NotEmpty(t, info.ID)
	return info.ID
}

// waitForPeerSet waits until admin_peers lists exactly the requested QKC peers.
func (c *e2eCluster) waitForPeerSet(ctx context.Context, t *testing.T, ids ...string) map[string]p2p.PeerInfo {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()

	var byID map[string]p2p.PeerInfo
	require.EventuallyWithT(t, func(check *assert.CollectT) {
		var peers []p2p.PeerInfo
		require.NoError(check, clusterRPCCall(ctx, c.rootRPC, &peers, "admin_peers"))
		require.Len(check, peers, len(ids), "%s: expected peers %v, got %+v", c.dir, ids, peers)
		observed := make(map[string]p2p.PeerInfo, len(peers))
		for _, peer := range peers {
			observed[peer.ID] = peer
		}
		for _, id := range ids {
			require.Contains(check, observed[id].Protocols, "qkc", "%s: missing QKC peer %s", c.dir, id)
		}
		byID = observed
	}, 45*time.Second, 50*time.Millisecond)
	return byID
}

// waitForSlavesStopped checks datadir locks and RPC listeners before the
// watchdog cleans up the process group.
func (c *e2eCluster) waitForSlavesStopped(ctx context.Context, t *testing.T) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 15*time.Second)
	defer cancel()

	require.EventuallyWithT(t, func(check *assert.CollectT) {
		for id, endpoint := range c.shardRPC {
			shardDir := strings.TrimSuffix(e2eConfigFile(id), ".toml")
			lock := flock.New(filepath.Join(c.dir, shardDir, "geth", "LOCK"), flock.SetFlag(os.O_RDWR))
			acquired, err := lock.TryLock()
			require.NoError(check, err)
			require.True(check, acquired, "slave %d still holds its datadir", id)
			require.NoError(check, lock.Unlock())

			var chainID hexutil.Uint64
			require.ErrorIs(check, clusterRPCCall(ctx, endpoint, &chainID, "eth_chainId"), syscall.ECONNREFUSED)
		}
	}, 15*time.Second, 50*time.Millisecond)
}

// waitForRPC retries a routing check within the scenario's deadline.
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
		// Tag the response block with the cluster's name and keep the handshake genesis intact.
		header := deployment.Genesis.ToBlock().Header()
		header.Coinbase = common.BytesToAddress([]byte(name))
		slave := &routeTestSlave{probeBlock: types.NewBlockWithHeader(header)}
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
	service             *slavenet.Service
	probeBlock          *types.Block
	closedPeers         sync.Map // PeerIDs passed to the shard's HandlePeerClosed callback.
	receivedXShardLists sync.Map // Source block hashes received by AddXshardTxList.
}

func (s *routeTestSlave) Init(*qkctypes.RootBlock) error { return nil }

func (s *routeTestSlave) HandlePeerClosed(peerID uint64) { s.closedPeers.Store(peerID, true) }

// GetShardBlocks serves the probe block unique to this cluster and shard.
func (s *routeTestSlave) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	if slices.Contains(hashes, s.probeBlock.Hash()) {
		return []*types.Block{s.probeBlock}, nil
	}
	return nil, nil
}

func (s *routeTestSlave) AddXshardTxList(sourceHash common.Hash, _ []*types.DepositTx) error {
	s.receivedXShardLists.Store(sourceHash, true)
	return nil
}

// waitForShardReply retries until the targeted peer serves its shard's probe block.
func (s *routeTestSlave) waitForShardReply(ctx context.Context, t *testing.T, peerID uint64, hash common.Hash) {
	t.Helper()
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
