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

// Package p2pnet adapts QKC frames to a geth devp2p subprotocol.
package p2pnet

import (
	"context"
	"encoding/binary"
	"errors"
	"fmt"
	"io"
	"math/big"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

// protocolVersion is the QKC subprotocol version negotiated through devp2p.
const protocolVersion = 1

var errServiceClosed = errors.New("QKC peer service closed")

// MasterBackend is the master-side interface used by Service for peer admission,
// the local root tip and inbound root-chain messages.
// HandleNewTip receives the peer's HELLO head after registration and can run
// concurrently with later announcements from the same peer. It should enqueue
// synchronization work and ignore stale or duplicate tips.
// Backend calls must return when the owner cancels backend work at shutdown.
type MasterBackend interface {
	PeerHandler

	// Ready reports whether cluster initialization has completed and the
	// backend can serve peers. It must return promptly.
	Ready() bool

	// RootTip returns a read-only snapshot of the current local root head for
	// each HELLO exchange.
	RootTip() *qkctypes.RootBlockHeader

	// HandlePeerClosed runs after admitted handlers drain and before the peer ID is
	// released, so a reconnect cannot inherit old synchronization work.
	HandlePeerClosed(peerID uint64)

	// Virtual connection RPCs wait for ACKs until backend work is canceled.
	CreateVirtualConn(clusterPeerID uint64) error
	DestroyVirtualConn(clusterPeerID uint64) error
}

type ServiceConfig struct {
	NetworkID   uint64
	GenesisHash common.Hash
	Logger      log.Logger
}

type peerEntry struct {
	conn  *PeerConn
	ready bool // protected by Service.mu
}

type peerInfo struct {
	Status string `json:"status"`
}

// Service owns the QKC subprotocol, peer admission and peer connections.
// The master calls NewService with its backend, then registers Protocols before
// starting the node. node.Node.Start opens the network before calling the
// master's lifecycle Start, so Run rejects peers until the backend is ready.
type Service struct {
	cfg     ServiceConfig
	backend MasterBackend
	ctx     context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	peers    map[uint64]*peerEntry
	peerRuns sync.WaitGroup // protocol callbacks from admission through handler drain
}

// -- Service lifecycle and protocol registration ------------------------------

// NewService stores the backend without invoking it or starting communication.
func NewService(cfg ServiceConfig, backend MasterBackend) (*Service, error) {
	if backend == nil {
		return nil, errors.New("QKC peer service has no backend")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		cfg:     cfg,
		backend: backend,
		ctx:     ctx,
		cancel:  cancel,
		peers:   make(map[uint64]*peerEntry),
	}, nil
}

// Protocols returns the QKC subprotocol for registration before geth starts.
// Its Run callback rejects peers until the backend is ready.
func (service *Service) Protocols() []p2p.Protocol {
	// Reserve one devp2p message code (frameCode 0) for all QKC frames.
	// The QKC opcode is carried inside each frame.
	return []p2p.Protocol{{
		Name: "qkc", Version: protocolVersion, Length: 1, Run: service.runPeer,
		PeerInfo: service.peerInfo,
	}}
}

// peerInfo supplies protocols.qkc in admin_peers. Before QKC registers a
// connection, geth displays "handshake". The status
// becomes ready once the shard routes exist and the backend accepts HELLO.
func (service *Service) peerInfo(id enode.ID) any {
	clusterPeerID := binary.BigEndian.Uint64(id[len(id)-8:])
	service.mu.Lock()
	defer service.mu.Unlock()
	entry := service.peers[clusterPeerID]
	if entry == nil || entry.conn.ID() != id || entry.conn.IsClosed() {
		return nil
	}
	if entry.ready {
		return peerInfo{Status: "ready"}
	}
	return peerInfo{Status: "connected"}
}

// Close stops admitting peers, cancels HELLO exchanges, disconnects
// peers and waits for protocol callbacks and admitted handlers. The owner cancels
// backend work first and calls Close outside peer callbacks, before releasing
// backend resources.
func (service *Service) Close() error {
	service.mu.Lock()
	service.cancel()
	peers := service.peers
	service.peers = nil
	service.mu.Unlock()

	for _, entry := range peers {
		entry.conn.Close()
	}
	// Each runPeer waits for its admitted handlers before returning.
	service.peerRuns.Wait()
	return nil
}

// ClosePeer disconnects one peer without waiting for its handlers to return.
// Keep the peer in the map until runPeer's deferred cleanup drains its handlers
// and removes it, preventing reuse of the ID while old handlers still run.
// An unknown or already closed peer is harmless.
func (service *Service) ClosePeer(clusterPeerID uint64) {
	service.mu.Lock()
	entry := service.peers[clusterPeerID]
	service.mu.Unlock()
	if entry != nil {
		entry.conn.Close()
	}
}

// -- Handshake and peer admission ---------------------------------------------

func (service *Service) runPeer(remote *p2p.Peer, rw p2p.MsgReadWriter) error {
	service.mu.Lock()
	if service.ctx.Err() != nil {
		service.mu.Unlock()
		return errServiceClosed
	}
	// Register under the same lock that Close uses to stop admission.
	service.peerRuns.Add(1)
	service.mu.Unlock()
	defer service.peerRuns.Done()

	if !service.backend.Ready() {
		return errors.New("QKC peer backend not ready")
	}
	localHello, err := service.buildHelloMessage()
	if err != nil {
		return err
	}
	remoteHello, err := handshake(service.ctx, remote, rw, localHello)
	if err != nil {
		return err
	}
	remoteTip := new(qkctypes.RootBlockHeader)
	if err := remoteTip.UnmarshalSSZ(remoteHello.RootBlockHeader); err != nil {
		return fmt.Errorf("decode HELLO root tip: %w", err)
	}

	peer, err := service.startPeer(remote, rw, remoteTip)
	if err != nil {
		return err
	}
	defer service.cleanupPeer(peer)

	if err := service.backend.HandleNewTip(peer.ClusterPeerID(), remoteTip); err != nil {
		return fmt.Errorf("handle HELLO root tip: %w", err)
	}
	service.mu.Lock()
	if entry := service.peers[peer.ClusterPeerID()]; entry != nil && entry.conn == peer {
		entry.ready = true
	}
	service.mu.Unlock()

	<-peer.WaitUntilClosed()
	return io.EOF
}

func (service *Service) startPeer(remote *p2p.Peer, rw p2p.MsgReadWriter, remoteTip *qkctypes.RootBlockHeader) (_ *PeerConn, err error) {
	// Match pyQuarkchain's devp2p mapping: remote.id modulo 2^64.
	remoteID := remote.ID()
	clusterPeerID := binary.BigEndian.Uint64(remoteID[len(remoteID)-8:])
	peer, err := NewPeerConn(PeerConnConfig{
		Remote:        remote,
		ReadWriter:    rw,
		ClusterPeerID: clusterPeerID,
		Handler:       service.backend,
		Logger:        service.cfg.Logger,
	})
	if err != nil {
		return nil, err
	}
	if remoteTip != nil {
		peer.updateRootTip(remoteTip)
	}

	service.mu.Lock()
	if service.ctx.Err() != nil {
		service.mu.Unlock()
		return nil, errServiceClosed
	}
	if service.peers[clusterPeerID] != nil {
		service.mu.Unlock()
		return nil, fmt.Errorf("cluster peer ID %#x already in use", clusterPeerID)
	}
	service.peers[clusterPeerID] = &peerEntry{conn: peer}
	service.mu.Unlock()

	defer func() {
		if err != nil {
			service.cleanupPeer(peer)
		}
	}()

	if err := service.backend.CreateVirtualConn(clusterPeerID); err != nil {
		return nil, fmt.Errorf("create peer virtual connections: %w", err)
	}

	service.mu.Lock()
	defer service.mu.Unlock()
	if service.ctx.Err() != nil {
		return nil, errServiceClosed
	}
	peer.Start()
	return peer, nil
}

// cleanupPeer closes the peer, waits for its handlers and attempts to destroy
// slave routes before removing the peer. It must not run in a peer handler.
func (service *Service) cleanupPeer(peer *PeerConn) {
	peer.Close()
	peer.WaitHandlers()
	peerID := peer.ClusterPeerID()
	service.backend.HandlePeerClosed(peerID)
	// During shutdown the backend context is canceled and cluster connections
	// are closing, so per-peer destroy RPCs cannot reliably complete. Closing
	// master-slave connections triggers slave shutdown, which closes all virtual
	// connections instead.
	if service.ctx.Err() == nil {
		if err := service.backend.DestroyVirtualConn(peerID); err != nil && service.ctx.Err() == nil {
			peer.Logger().Warn("Failed to destroy peer virtual connections", "cluster_peer_id", peerID, "err", err)
		}
	}
	service.mu.Lock()
	delete(service.peers, peerID)
	service.mu.Unlock()
}

func (service *Service) buildHelloMessage() (*wire.HelloCommand, error) {
	tip := service.backend.RootTip()
	if tip == nil {
		return nil, errors.New("missing local root tip")
	}
	rootHeader, err := tip.MarshalSSZ()
	if err != nil {
		return nil, fmt.Errorf("encode local root tip: %w", err)
	}
	return &wire.HelloCommand{
		NetworkID:            service.cfg.NetworkID,
		RootBlockHeader:      rootHeader,
		GenesisRootBlockHash: service.cfg.GenesisHash,
	}, nil
}

// -- Private send helpers ----------------------------------------------------

func (service *Service) peerForSend(clusterPeerID uint64) (*PeerConn, error) {
	service.mu.Lock()
	entry := service.peers[clusterPeerID]
	service.mu.Unlock()

	if service.ctx.Err() != nil {
		return nil, errServiceClosed
	}
	if entry == nil || !entry.conn.IsActive() {
		return nil, errors.New("QKC peer not active")
	}
	return entry.conn, nil
}

// broadcast deliberately detaches per-peer sends: broadcasts are best-effort,
// so callers neither wait for delivery nor receive per-peer errors. Failed
// network writes close the affected peer through the connection's write path.
func (service *Service) broadcast(send func(*PeerConn) error) error {
	service.mu.Lock()
	peers := make([]*PeerConn, 0, len(service.peers))
	for _, entry := range service.peers {
		peers = append(peers, entry.conn)
	}
	service.mu.Unlock()

	if service.ctx.Err() != nil {
		return errServiceClosed
	}

	for _, peer := range peers {
		if !peer.IsActive() {
			continue
		}

		go func(peer *PeerConn) {
			if err := send(peer); err != nil {
				peer.Logger().Warn("peer broadcast failed", "peer", peer.ID(), "err", err)
			}
		}(peer)
	}
	return nil
}

// -- Send to external peers (P2P) ---------------------------------------------

// BroadcastNewTip rejects a nil root tip, then schedules best-effort delivery to
// active peers with a lower advertised total difficulty, without waiting for
// encoding or writes. The root tip and its referenced data must remain immutable
// after the call. Errors report a nil root tip or a closed service. Encoding and
// delivery failures are logged per peer and are not returned to the caller.
func (service *Service) BroadcastNewTip(rootTip *qkctypes.RootBlockHeader) error {
	if rootTip == nil {
		return errors.New("root tip must not be nil")
	}
	return service.broadcast(func(peer *PeerConn) error { return peer.SendNewTip(rootTip) })
}

// SendGetRootHeaders requests headers from one peer using the caller's context.
func (service *Service) SendGetRootHeaders(ctx context.Context, clusterPeerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	peer, err := service.peerForSend(clusterPeerID)
	if err != nil {
		return nil, err
	}
	return peer.SendGetRootHeaders(ctx, hash, height, limit, skip, reverse)
}

// SendGetRootBlocks requests blocks from one peer using the caller's context.
func (service *Service) SendGetRootBlocks(ctx context.Context, clusterPeerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	peer, err := service.peerForSend(clusterPeerID)
	if err != nil {
		return nil, err
	}
	return peer.SendGetRootBlocks(ctx, hashes)
}

// -- Forward from cluster to P2P ----------------------------------------------

// ForwardToPeer queues a frame without waiting for delivery. Its referenced data
// must remain immutable after the call. Queue overflow disconnects the peer.
func (service *Service) ForwardToPeer(peerID uint64, frame *wire.P2PFrame) error {
	if frame == nil {
		return errors.New("missing peer frame")
	}
	peer, err := service.peerForSend(peerID)
	if err != nil {
		return err
	}
	return peer.WriteFrame(frame)
}
