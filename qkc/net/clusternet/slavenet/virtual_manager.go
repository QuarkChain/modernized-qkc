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
	"fmt"
	"slices"
	"sync"

	"github.com/ethereum/go-ethereum/core/types"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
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
		manager.mu.Lock()
		if manager.conns[peer.ClusterPeerID()] == peer {
			delete(manager.conns, peer.ClusterPeerID())
		}
		manager.mu.Unlock()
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

func (manager *VirtualConnManager) peerTips() map[uint64]qkcnet.PeerTip {
	manager.mu.RLock()
	defer manager.mu.RUnlock()
	tips := make(map[uint64]qkcnet.PeerTip, len(manager.conns))
	for peerID, peer := range manager.conns {
		if peer.IsActive() {
			tips[peerID] = peer.tipSnapshot()
		}
	}
	return tips
}

func (manager *VirtualConnManager) broadcastTransactions(transactions types.Transactions, excludePeerIDs []uint64) error {
	if len(transactions) == 0 {
		return nil
	}
	manager.mu.RLock()
	recipients := make([]*VirtualConn, 0, len(manager.conns))
	for peerID, peer := range manager.conns {
		if !slices.Contains(excludePeerIDs, peerID) && peer.IsActive() {
			recipients = append(recipients, peer)
		}
	}
	manager.mu.RUnlock()

	var failures []error
	for _, peer := range recipients {
		if err := peer.SendTransactions(transactions); err != nil {
			failures = append(failures, fmt.Errorf("send transactions to peer %d: %w", peer.ClusterPeerID(), err))
		}
	}
	return errors.Join(failures...)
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
