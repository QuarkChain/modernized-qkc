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

// All three tests connect A and B to hub. A is disconnected or stopped;
// B stays connected so we can check that A's failure does not affect B.
//
//	A ──dial──▶ hub ◀──dial── B

// TestP2PConnectionLifecycle checks that removing A stops block delivery to A,
// adding A back restores delivery, and shutting A down stops its slaves.
// B must keep its original connection and continue exchanging blocks with hub.
func TestP2PConnectionLifecycle(t *testing.T) {
	ctx, hub, a, b := startDisconnectedClusters(t)

	// 1. Prepare working connections before testing disconnects: connect A/B to
	// hub, check who is connected, and confirm both receive a block from hub.
	// Mine a root first so the handshake has a new root for A/B to sync.
	initialRoot := hub.mineBlock(ctx, t, rootChainID)
	a.setPeer(ctx, t, hub, "admin_addPeer")
	b.setPeer(ctx, t, hub, "admin_addPeer")
	// admin_addPeer starts dialing and handshakes automatically. Wait until
	// hub lists A/B and each of A/B lists only hub; root sync may still be running.
	peers := hub.waitForPeerSet(ctx, t, a.info.ID, b.info.ID)
	a.waitForPeerSet(ctx, t, hub.info.ID)
	b.waitForPeerSet(ctx, t, hub.info.ID)
	// Save B's TCP addresses to check later that changing A did not reconnect B.
	// B's node ID alone cannot tell us whether B reconnected.
	originalBConnection := peers[b.info.ID].Network

	// The handshake tells A/B about hub's root. Wait for their masters to fetch
	// it and send it to their slaves, or the slaves would ignore the next shard block.
	a.waitForRootDelivery(ctx, t, initialRoot)
	b.waitForRootDelivery(ctx, t, initialRoot)

	// Send a new shard block and confirm both A/B receive it, proving delivery
	// works before we disconnect A. Use shard 2 to avoid shard 1's root rewards.
	initialBlock := hub.mineBlock(ctx, t, shard2ID)
	a.waitForTip(ctx, t, shard2ID, initialBlock)
	b.waitForTip(ctx, t, shard2ID, initialBlock)

	// 2. Remove hub from A's static peers so A disconnects without redialing.
	// Expect A to have no peers, while hub and B keep their original connection.
	a.setPeer(ctx, t, hub, "admin_removePeer")
	peers = hub.waitForPeerSet(ctx, t, b.info.ID)
	a.waitForPeerSet(ctx, t)
	b.waitForPeerSet(ctx, t, hub.info.ID)
	require.Equal(t, originalBConnection, peers[b.info.ID].Network)

	// Send another block: B must receive it, while A must still report the old
	// block. This checks that removing A actually stops block delivery to it.
	blockWhileIsolated := hub.mineBlock(ctx, t, shard2ID)
	b.waitForTip(ctx, t, shard2ID, blockWhileIsolated)
	isolatedTip, err := a.tip(ctx, shard2ID)
	require.NoError(t, err)
	require.Equal(t, initialBlock.Hash, isolatedTip.Hash)

	// 3. Mine a root while A is disconnected, then reconnect A. A must be able
	// to sync the missed root and receive new shard blocks again; B must stay connected.
	reconnectRoot := hub.mineBlock(ctx, t, rootChainID)
	a.setPeer(ctx, t, hub, "admin_addPeer")
	peers = hub.waitForPeerSet(ctx, t, a.info.ID, b.info.ID)
	a.waitForPeerSet(ctx, t, hub.info.ID)
	b.waitForPeerSet(ctx, t, hub.info.ID)
	require.Equal(t, originalBConnection, peers[b.info.ID].Network)

	// A learns about the missed root during the new handshake; B receives the
	// announcement over its existing connection. Wait until their slaves have it.
	a.waitForRootDelivery(ctx, t, reconnectRoot)
	b.waitForRootDelivery(ctx, t, reconnectRoot)

	// A receiving this new block proves delivery works again after reconnecting.
	blockAfterReconnect := hub.mineBlock(ctx, t, shard2ID)
	a.waitForTip(ctx, t, shard2ID, blockAfterReconnect)
	b.waitForTip(ctx, t, shard2ID, blockAfterReconnect)

	// 4. Shut down A's master normally while connected. Its slaves must also
	// stop, and hub must remove A without disconnecting B.
	hub.waitForPeerSet(ctx, t, a.info.ID, b.info.ID)
	require.NoError(t, a.signalMasterAndWait(syscall.SIGTERM), "A's master must exit cleanly")
	a.requireSlavesStopped(ctx, t)
	hub.waitForPeerSet(ctx, t, b.info.ID)
	b.waitForPeerSet(ctx, t, hub.info.ID)

	// Send a block from B to hub to confirm they can still communicate after A stops.
	blockAfterShutdown := b.mineBlock(ctx, t, shard2ID)
	hub.waitForTip(ctx, t, shard2ID, blockAfterShutdown)
	peers = hub.waitForPeerSet(ctx, t, b.info.ID)
	require.Equal(t, originalBConnection, peers[b.info.ID].Network)
}

// TestRemoteMasterFailure kills A's master without letting it clean up.
// A's slaves must stop on their own, and B must still exchange blocks with hub.
func TestRemoteMasterFailure(t *testing.T) {
	ctx, hub, a, b := startDisconnectedClusters(t)

	// 1. Prepare working connections before killing A: connect A/B to hub,
	// check the peer lists, and confirm both receive a block from hub.
	// Mine a root first; A/B learn about it during the automatic handshake.
	initialRoot := hub.mineBlock(ctx, t, rootChainID)
	a.setPeer(ctx, t, hub, "admin_addPeer")
	b.setPeer(ctx, t, hub, "admin_addPeer")
	peers := hub.waitForPeerSet(ctx, t, a.info.ID, b.info.ID)
	a.waitForPeerSet(ctx, t, hub.info.ID)
	b.waitForPeerSet(ctx, t, hub.info.ID)
	originalBConnection := peers[b.info.ID].Network

	// Wait for A/B to fetch hub's root and send it to their slaves, so the
	// slaves can accept the shard block we send next.
	a.waitForRootDelivery(ctx, t, initialRoot)
	b.waitForRootDelivery(ctx, t, initialRoot)

	initialBlock := hub.mineBlock(ctx, t, shard2ID)
	a.waitForTip(ctx, t, shard2ID, initialBlock)
	b.waitForTip(ctx, t, shard2ID, initialBlock)

	// 2. Kill only A's master with SIGKILL, so it cannot tell its slaves to stop.
	// Check that it really died from SIGKILL and its slaves stopped on their own.
	err := a.signalMasterAndWait(syscall.SIGKILL)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, syscall.SIGKILL, exitErr.Sys().(syscall.WaitStatus).Signal())
	a.requireSlavesStopped(ctx, t)

	// 3. Check that hub removed the dead A but kept B. Send a new block from B
	// to hub to prove A's crash did not stop their communication or reconnect B.
	hub.waitForPeerSet(ctx, t, b.info.ID)
	b.waitForPeerSet(ctx, t, hub.info.ID)

	blockAfterFailure := b.mineBlock(ctx, t, shard2ID)
	hub.waitForTip(ctx, t, shard2ID, blockAfterFailure)
	peers = hub.waitForPeerSet(ctx, t, b.info.ID)
	require.Equal(t, originalBConnection, peers[b.info.ID].Network)
}

// TestVirtualConnFailureDisconnectsPeer breaks one hub slave's connection to A.
// hub must then disconnect A and remove A's connections from both slaves.
// Requests to B and requests between hub's own slaves must still work.
// The clusters run in this process over TCP; shard handlers return test data.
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
	// Each hub slave sends RPC requests for A's and B's shard genesis block.
	// Getting the expected block back confirms it can talk to that peer's slave.
	for _, slave := range hub.slaves {
		slave.waitForShardReply(ctx, t, a.peerID)
		slave.waitForShardReply(ctx, t, b.peerID)
	}
	require.Len(t, hub.server.Peers(), 2)
	// B should only be connected to hub: check its peer count and the peer's node ID.
	// Save this connection so we can check it is still the same one after A disconnects.
	bPeers := b.server.Peers()
	require.Len(t, bPeers, 1)
	require.Equal(t, hub.server.Self().ID(), bPeers[0].ID())

	// 2. Break only hub shard 1's connection to A to simulate a slave connection
	// failure. Expect hub's master to disconnect A completely while keeping B.
	hub.slaves[shard1ID].service.ClosePeer(a.peerID)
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
		_, err := slave.service.SendGetShardBlocks(ctx, a.peerID, []common.Hash{slave.genesis.Hash()})
		require.EqualError(t, err, fmt.Sprintf("no virtual connection for peer %d", a.peerID), "shard %d", chainID)
		_, aDestroyed := slave.closedPeers.Load(a.peerID)
		require.True(t, aDestroyed, "shard %d must receive A's destroy command", chainID)

		// Request B's shard block: expect a reply and no recorded close.
		slave.waitForShardReply(ctx, t, b.peerID)
		_, bDestroyed := slave.closedPeers.Load(b.peerID)
		require.False(t, bDestroyed, "shard %d must retain B's route", chainID)
	}
	// B must still use the same connection to hub, rather than having reconnected.
	remaining := b.server.Peers()
	require.Len(t, remaining, 1)
	require.Same(t, bPeers[0], remaining[0], "B must retain its connection to hub")

	// 4. Check that disconnecting A did not break communication inside hub:
	// send a cross-shard transaction list from shard 1 to shard 2 and expect a reply.
	// An empty list is enough because shard 2 still has to acknowledge it.
	sender := hub.slaves[shard1ID]
	require.NoError(t, sender.service.BroadcastXShardTxList(ctx, big.NewInt(shard2ID), sender.genesis.Hash(), nil))
}
