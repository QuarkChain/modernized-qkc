// Copyright 2026-2027 The quarkchain Authors
// This file is part of the quarkchain library.
//
// The quarkchain library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The quarkchain library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the quarkchain library. If not, see <http://www.gnu.org/licenses/>.

package slavenet

import (
	"errors"
	"slices"
	"sync"

	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

// VirtualConnManager owns peer routes multiplexed over the master's connection.
// Closing a route leaves Master and other peers usable. All routes, including
// removed ones, remain tracked until their admitted handlers finish.
type VirtualConnManager struct {
	mu             sync.RWMutex
	conns          map[uint64]*VirtualConn
	closed         bool
	handlerWaiters sync.WaitGroup
}

var _ VirtualConnResolver = (*VirtualConnManager)(nil)

func NewVirtualConnManager() *VirtualConnManager {
	return &VirtualConnManager{conns: make(map[uint64]*VirtualConn)}
}

// Create registers and starts a route before its RPC is acknowledged.
// Repeating a create for an active peer leaves the existing connection intact.
func (manager *VirtualConnManager) Create(cfg VirtualConnConfig) error {
	manager.mu.Lock()
	defer manager.mu.Unlock()
	if manager.closed || cfg.MasterConn == nil || !cfg.MasterConn.IsActive() {
		return conn.ErrConnectionClosed
	}
	if peer := manager.conns[cfg.ClusterPeerID]; peer != nil && peer.IsActive() {
		return nil
	}
	peer, err := NewVirtualConn(cfg)
	if err != nil {
		return err
	}
	manager.conns[cfg.ClusterPeerID] = peer
	manager.handlerWaiters.Add(1)
	peer.Start()
	go func() {
		defer manager.handlerWaiters.Done()
		<-peer.WaitUntilClosed()
		// Destroy and shutdown detach routes first. Only a connection that closes
		// while still registered needs a report to Master.
		peerID := peer.ClusterPeerID()
		manager.mu.Lock()
		registered := manager.conns[peerID] == peer
		if registered {
			delete(manager.conns, peerID)
		}
		manager.mu.Unlock()
		if registered && cfg.MasterConn.IsActive() {
			if err := cfg.MasterConn.SendClosePeer(peerID); err != nil {
				peer.Logger().Warn("Failed to report closed virtual connection", "peer", peerID, "err", err)
			}
		}
		peer.WaitHandlers()
	}()
	return nil
}

// Lookup implements VirtualConnResolver. The returned peer may close at any time.
func (manager *VirtualConnManager) Lookup(clusterPeerID uint64) *VirtualConn {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	return manager.conns[clusterPeerID]
}

func (manager *VirtualConnManager) BroadcastNewTip(rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	if rootTip == nil || shardTip == nil {
		return errors.New("root and shard tips must not be nil")
	}
	return manager.broadcast(func(peer *VirtualConn) error { return peer.SendNewTip(rootTip, shardTip) }, nil)
}

func (manager *VirtualConnManager) BroadcastTransactions(transactions types.Transactions, excludePeerIDs []uint64) error {
	if len(transactions) == 0 {
		return nil
	}
	return manager.broadcast(func(peer *VirtualConn) error { return peer.SendTransactions(transactions) }, excludePeerIDs)
}

// broadcast starts independent send goroutines on each call, so consecutive
// broadcasts to the same peer may be delivered out of order. An older tip may
// arrive after a newer one; receivers must not treat a decreasing tip alone as
// a protocol violation.
func (manager *VirtualConnManager) broadcast(send func(*VirtualConn) error, excludePeerIDs []uint64) error {
	manager.mu.RLock()
	if manager.closed {
		manager.mu.RUnlock()
		return conn.ErrConnectionClosed
	}
	recipients := make([]*VirtualConn, 0, len(manager.conns))
	for peerID, peer := range manager.conns {
		if !slices.Contains(excludePeerIDs, peerID) {
			recipients = append(recipients, peer)
		}
	}
	manager.mu.RUnlock()

	for _, peer := range recipients {
		if !peer.IsActive() {
			continue
		}
		go func(peer *VirtualConn) {
			if err := send(peer); err != nil {
				peer.Logger().Warn("peer broadcast failed", "peer", peer.ClusterPeerID(), "err", err)
			}
		}(peer)
	}
	return nil
}

// Destroy removes and closes a route without waiting for its handlers.
// Missing peers are ignored. WaitHandlers still tracks removed peers.
func (manager *VirtualConnManager) Destroy(clusterPeerID uint64) {
	manager.mu.Lock()
	peer := manager.conns[clusterPeerID]
	delete(manager.conns, clusterPeerID)
	manager.mu.Unlock()
	if peer != nil {
		peer.Close()
	}
}

// Close stops route creation and closes every virtual connection, leaving the
// shared MasterConn open. It does not wait for business handlers.
func (manager *VirtualConnManager) Close() {
	manager.mu.Lock()
	if manager.closed {
		manager.mu.Unlock()
		return
	}
	manager.closed = true
	peers := manager.conns
	manager.conns = nil
	manager.mu.Unlock()

	for _, peer := range peers {
		peer.Close()
	}
}

// WaitHandlers waits for all tracked handlers after Close. The owner must call
// it before releasing the backend, never from a virtual connection handler.
func (manager *VirtualConnManager) WaitHandlers() {
	manager.handlerWaiters.Wait()
}
