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
	"context"
	"fmt"
	"math/big"
	"os/exec"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/stretchr/testify/require"
)

// All three scenarios use A as the hub. B and C each connect to A.
//
//	B ──dial──▶ A ◀──dial── C

// TestP2PConnectionLifecycle disconnects, reconnects and stops B while C stays peered with A.
func TestP2PConnectionLifecycle(t *testing.T) {
	ctx, a, b, c := startDisconnectedClusters(t)

	// 1. Connect B and C to A. A advertises this root in HELLO. Each receiving shard
	// needs the root before it can follow a tip that references it.
	initialRoot := a.mineBlock(ctx, t, rootChainID)
	b.setPeer(ctx, t, a, "admin_addPeer")
	c.setPeer(ctx, t, a, "admin_addPeer")
	peers := a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	b.waitForPeerSet(ctx, t, a.info.ID)
	c.waitForPeerSet(ctx, t, a.info.ID)
	// C keeps its node ID across redials. Compare its TCP endpoints at the later checkpoints.
	originalCConnection := peers[c.info.ID].Network

	b.waitForRootDelivery(ctx, t, initialRoot)
	c.waitForRootDelivery(ctx, t, initialRoot)

	// Use shard 2 for test traffic because the dev preset sends root rewards to shard 1.
	// Even an empty block requires the sibling slave's ACK and a header report to the master.
	initialBlock := a.mineBlock(ctx, t, shard2ID)
	b.waitForTip(ctx, t, shard2ID, initialBlock)
	c.waitForTip(ctx, t, shard2ID, initialBlock)

	// 2. Disconnect B on the dialing side so it stays isolated. C remains connected to A.
	b.setPeer(ctx, t, a, "admin_removePeer")
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	b.waitForPeerSet(ctx, t)
	c.waitForPeerSet(ctx, t, a.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)

	// While B is isolated, C follows the new block and B still serves its old tip.
	blockWhileIsolated := a.mineBlock(ctx, t, shard2ID)
	c.waitForTip(ctx, t, shard2ID, blockWhileIsolated)
	isolatedTip, err := b.tip(ctx, shard2ID)
	require.NoError(t, err)
	require.Equal(t, initialBlock.Hash, isolatedTip.Hash)

	// 3. Reconnect B after A mines a new root. C can follow it while B is isolated.
	// Both clusters must deliver the root to their slaves before the next shard broadcast.
	reconnectRoot := a.mineBlock(ctx, t, rootChainID)
	b.setPeer(ctx, t, a, "admin_addPeer")
	peers = a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	b.waitForPeerSet(ctx, t, a.info.ID)
	c.waitForPeerSet(ctx, t, a.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)

	b.waitForRootDelivery(ctx, t, reconnectRoot)
	c.waitForRootDelivery(ctx, t, reconnectRoot)

	blockAfterReconnect := a.mineBlock(ctx, t, shard2ID)
	b.waitForTip(ctx, t, shard2ID, blockAfterReconnect)
	c.waitForTip(ctx, t, shard2ID, blockAfterReconnect)

	// 4. Shut B down while its connection to A is active.
	a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	require.NoError(t, b.signalMasterAndWait(syscall.SIGTERM), "B's master must exit cleanly")
	b.requireSlavesStopped(ctx, t)
	a.waitForPeerSet(ctx, t, c.info.ID)
	c.waitForPeerSet(ctx, t, a.info.ID)

	blockAfterShutdown := c.mineBlock(ctx, t, shard2ID)
	a.waitForTip(ctx, t, shard2ID, blockAfterShutdown)
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)
}

// TestRemoteMasterFailure checks that B's slaves stop after losing their master
// and that C can still send a new shard block to A.
func TestRemoteMasterFailure(t *testing.T) {
	ctx, a, b, c := startDisconnectedClusters(t)

	// 1. Connect B and C to A. Their slaves need A's root before they can follow the first shard tip.
	initialRoot := a.mineBlock(ctx, t, rootChainID)
	b.setPeer(ctx, t, a, "admin_addPeer")
	c.setPeer(ctx, t, a, "admin_addPeer")
	peers := a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	b.waitForPeerSet(ctx, t, a.info.ID)
	c.waitForPeerSet(ctx, t, a.info.ID)
	originalCConnection := peers[c.info.ID].Network

	b.waitForRootDelivery(ctx, t, initialRoot)
	c.waitForRootDelivery(ctx, t, initialRoot)

	initialBlock := a.mineBlock(ctx, t, shard2ID)
	b.waitForTip(ctx, t, shard2ID, initialBlock)
	c.waitForTip(ctx, t, shard2ID, initialBlock)

	// 2. Kill only B's master. If a slave keeps the log pipe open, the wait
	// returns a timeout and the exit-error assertion fails before the slave checks.
	err := b.signalMasterAndWait(syscall.SIGKILL)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, syscall.SIGKILL, exitErr.Sys().(syscall.WaitStatus).Signal())
	b.requireSlavesStopped(ctx, t)

	// 3. Wait for A to drop B before C sends a fresh block to A.
	a.waitForPeerSet(ctx, t, c.info.ID)
	c.waitForPeerSet(ctx, t, a.info.ID)

	blockAfterFailure := c.mineBlock(ctx, t, shard2ID)
	a.waitForTip(ctx, t, shard2ID, blockAfterFailure)
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)
}

// TestVirtualConnFailureDisconnectsPeer closes one virtual connection to B
// and checks that A disconnects B and removes B's routes from both slaves
// while C stays connected. All three clusters communicate over TCP in this
// process, with shard business handlers stubbed.
func TestVirtualConnFailureDisconnectsPeer(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	// A is the hub; B and C each dial it once.
	a := startRouteTestCluster(ctx, t, "A")
	b := startRouteTestCluster(ctx, t, "B")
	c := startRouteTestCluster(ctx, t, "C")

	// 1. Verify that both of A's slaves can request a shard block from B and C.
	b.dialOnce(ctx, t, a)
	c.dialOnce(ctx, t, a)
	for _, slave := range a.slaves {
		slave.waitForShardReply(ctx, t, b.peerID)
		slave.waitForShardReply(ctx, t, c.peerID)
	}
	require.Len(t, a.server.Peers(), 2)
	cPeers := c.server.Peers() // compared by identity after B's teardown
	require.Len(t, cPeers, 1)
	require.Equal(t, a.server.Self().ID(), cPeers[0].ID())

	// 2. Close shard 1's virtual connection to B. The virtual connection manager
	// reports the closure to A's master, which disconnects B.
	a.slaves[shard1ID].service.ClosePeer(b.peerID)
	require.Eventually(t, func() bool {
		aPeers := a.server.Peers()
		aKeptOnlyC := len(aPeers) == 1 && aPeers[0].ID() == c.server.Self().ID()
		return aKeptOnlyC && b.server.PeerCount() == 0
	}, 5*time.Second, 10*time.Millisecond, "A should drop B and retain C")

	// 3. Each slave must report a local lookup miss for B. A timeout or a
	// closed transport would leave open the possibility of a stale route.
	for chainID, slave := range a.slaves {
		// B: the route is gone from the manager and the destroy callback fired.
		_, err := slave.service.SendGetShardBlocks(ctx, b.peerID, []common.Hash{slave.genesis.Hash()})
		require.EqualError(t, err, fmt.Sprintf("no virtual connection for peer %d", b.peerID), "shard %d", chainID)
		_, bDestroyed := slave.closedPeers.Load(b.peerID)
		require.True(t, bDestroyed, "shard %d must receive B's destroy command", chainID)

		// C: the route still works and no close callback has been recorded.
		slave.waitForShardReply(ctx, t, c.peerID)
		_, cDestroyed := slave.closedPeers.Load(c.peerID)
		require.False(t, cDestroyed, "shard %d must retain C's route", chainID)
	}
	remaining := c.server.Peers()
	require.Len(t, remaining, 1)
	require.Same(t, cPeers[0], remaining[0], "C must retain its connection to A")

	// 4. B's teardown must not disturb cluster-internal traffic: shard 1 still
	// reaches shard 2 and gets its ACK (empty deposit lists are ACKed too).
	sender := a.slaves[shard1ID]
	require.NoError(t, sender.service.BroadcastXShardTxList(ctx, big.NewInt(shard2ID), sender.genesis.Hash(), nil))
}
