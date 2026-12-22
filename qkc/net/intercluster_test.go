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
	"os/exec"
	"syscall"
	"testing"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/stretchr/testify/require"
)

// B and C dial A. B disconnects, rejoins and shuts down while C stays connected.
func TestP2PConnectionLifecycle(t *testing.T) {
	ctx, a, b, c := startDisconnectedClusters(t)

	// admin_peers can report a TCP peer before QKC installs the shard routes.
	// A advertises this non-genesis tip in HELLO. Wait for B and C to deliver
	// it to their slaves before broadcasting a shard block that refers to it.
	initialRoot := a.mineBlock(ctx, t, rootChainID)
	require.EqualValues(t, 1, initialRoot.Number)
	b.setPeer(ctx, t, a, "admin_addPeer")
	c.setPeer(ctx, t, a, "admin_addPeer")
	b.waitForRootDelivery(ctx, t, initialRoot)
	c.waitForRootDelivery(ctx, t, initialRoot)
	peers := a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	// A redial would keep C's node ID but change its TCP endpoints.
	originalCConnection := peers[c.info.ID].Network

	// Even an empty shard block needs the sibling slave to acknowledge its
	// deposit list and the master to accept its header.
	initialBlock := a.mineBlock(ctx, t, emptyBlockShardID)
	require.EqualValues(t, 1, initialBlock.Number)
	require.Equal(t, types.EmptyTxsHash, initialBlock.TransactionsRoot)
	b.waitForTip(ctx, t, emptyBlockShardID, initialBlock)
	c.waitForTip(ctx, t, emptyBlockShardID, initialBlock)

	// B owns the static dial to A. Removing it on B keeps B isolated.
	b.setPeer(ctx, t, a, "admin_removePeer")
	b.waitForPeerSet(ctx, t)
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)

	blockWhileIsolated := a.mineBlock(ctx, t, emptyBlockShardID)
	require.Equal(t, initialBlock.Number+1, blockWhileIsolated.Number)
	require.Equal(t, types.EmptyTxsHash, blockWhileIsolated.TransactionsRoot)
	c.waitForTip(ctx, t, emptyBlockShardID, blockWhileIsolated)
	isolatedTip, err := b.tip(ctx, emptyBlockShardID)
	require.NoError(t, err)
	require.Equal(t, initialBlock, isolatedTip)

	// B can learn this new root only over the re-established connection.
	// Both B and C need it on their slaves before the next shard broadcast.
	reconnectRoot := a.mineBlock(ctx, t, rootChainID)
	require.Equal(t, initialRoot.Number+1, reconnectRoot.Number)
	b.setPeer(ctx, t, a, "admin_addPeer")
	b.waitForPeerSet(ctx, t, a.info.ID)
	b.waitForRootDelivery(ctx, t, reconnectRoot)
	c.waitForRootDelivery(ctx, t, reconnectRoot)

	blockAfterReconnect := a.mineBlock(ctx, t, emptyBlockShardID)
	require.Equal(t, blockWhileIsolated.Number+1, blockAfterReconnect.Number)
	require.Equal(t, types.EmptyTxsHash, blockAfterReconnect.TransactionsRoot)
	b.waitForTip(ctx, t, emptyBlockShardID, blockAfterReconnect)
	c.waitForTip(ctx, t, emptyBlockShardID, blockAfterReconnect)
	a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)

	require.NoError(t, b.signalMasterAndWait(syscall.SIGTERM), "B's master must exit cleanly")
	b.requireSlavesStopped(ctx, t)
	a.waitForPeerSet(ctx, t, c.info.ID)

	blockAfterShutdown := c.mineBlock(ctx, t, emptyBlockShardID)
	require.Equal(t, blockAfterReconnect.Number+1, blockAfterShutdown.Number)
	require.Equal(t, types.EmptyTxsHash, blockAfterShutdown.TransactionsRoot)
	a.waitForTip(ctx, t, emptyBlockShardID, blockAfterShutdown)
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)
}

// Killing B's master must stop its slaves while C can still send blocks to A.
func TestRemoteMasterFailure(t *testing.T) {
	ctx, a, b, c := startDisconnectedClusters(t)

	// HELLO advertises A's root tip after TCP peering. B and C must deliver
	// it to their slaves before those slaves can follow the first shard tip.
	initialRoot := a.mineBlock(ctx, t, rootChainID)
	require.EqualValues(t, 1, initialRoot.Number)
	b.setPeer(ctx, t, a, "admin_addPeer")
	c.setPeer(ctx, t, a, "admin_addPeer")
	b.waitForRootDelivery(ctx, t, initialRoot)
	c.waitForRootDelivery(ctx, t, initialRoot)
	peers := a.waitForPeerSet(ctx, t, b.info.ID, c.info.ID)
	originalCConnection := peers[c.info.ID].Network

	initialBlock := a.mineBlock(ctx, t, emptyBlockShardID)
	require.EqualValues(t, 1, initialBlock.Number)
	require.Equal(t, types.EmptyTxsHash, initialBlock.TransactionsRoot)
	b.waitForTip(ctx, t, emptyBlockShardID, initialBlock)
	c.waitForTip(ctx, t, emptyBlockShardID, initialBlock)

	// Only B's master receives SIGKILL. Its slaves must exit on their own.
	err := b.signalMasterAndWait(syscall.SIGKILL)
	var exitErr *exec.ExitError
	require.ErrorAs(t, err, &exitErr)
	require.Equal(t, syscall.SIGKILL, exitErr.Sys().(syscall.WaitStatus).Signal())
	b.requireSlavesStopped(ctx, t)
	a.waitForPeerSet(ctx, t, c.info.ID)

	blockAfterFailure := c.mineBlock(ctx, t, emptyBlockShardID)
	require.Equal(t, initialBlock.Number+1, blockAfterFailure.Number)
	require.Equal(t, types.EmptyTxsHash, blockAfterFailure.TransactionsRoot)
	a.waitForTip(ctx, t, emptyBlockShardID, blockAfterFailure)
	peers = a.waitForPeerSet(ctx, t, c.info.ID)
	require.Equal(t, originalCConnection, peers[c.info.ID].Network)
}
