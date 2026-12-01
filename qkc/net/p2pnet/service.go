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
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
)

const protocolVersion = 1

var (
	errServiceClosed   = errors.New("QKC peer service closed")
	errBackendUnbound  = errors.New("QKC peer service has no root backend")
	errBackendNotReady = errors.New("QKC root backend not ready")
)

// RootBackend supplies the root-chain operations that Service calls for peers.
// NewTip receives the peer's HELLO head after registration and can run
// concurrently with later announcements from the same peer. It should enqueue
// synchronization work and ignore stale or duplicate tips.
// Backend calls must return when the owner cancels backend work at shutdown.
type RootBackend interface {
	PeerRequestHandler

	// Ready reports whether cluster initialization has completed and the
	// backend can serve peers. It must return promptly.
	Ready() bool

	// RootTip returns a read-only snapshot of the current local root head for
	// each HELLO exchange.
	RootTip() *qkctypes.RootBlockHeader
}

type ServiceConfig struct {
	NetworkID   uint64
	GenesisHash common.Hash
	// LocalNode supplies the advertised endpoint and authenticated identity.
	// With geth, capture stack.Server().Self during assembly. Each HELLO then
	// reads the current record without taking the node lock during rollback.
	LocalNode func() *enode.Node
	Logger    log.Logger
}

// Service owns the QKC subprotocol and its peer connections. The owner binds
// the root backend and registers Protocols before starting geth.
type Service struct {
	cfg     ServiceConfig
	backend RootBackend
	ctx     context.Context
	cancel  context.CancelFunc

	mu       sync.Mutex
	peers    map[uint64]*PeerConn
	peerRuns sync.WaitGroup // protocol callbacks from admission through handler drain
}

// -- Service lifecycle and protocol registration ------------------------------

func NewService(cfg ServiceConfig) (*Service, error) {
	if cfg.LocalNode == nil {
		return nil, errors.New("missing local node provider")
	}
	ctx, cancel := context.WithCancel(context.Background())
	return &Service{
		cfg:    cfg,
		ctx:    ctx,
		cancel: cancel,
		peers:  make(map[uint64]*PeerConn),
	}, nil
}

// BindBackend installs the root handlers once, before concurrent use.
// When the owner registers Protocols with geth, bind before starting the node.
func (service *Service) BindBackend(backend RootBackend) error {
	if backend == nil {
		return errBackendUnbound
	}
	if service.backend != nil {
		return errors.New("QKC peer service already has a root backend")
	}
	service.backend = backend
	return nil
}

// Protocols returns the QKC subprotocol for registration before geth starts.
// Its Run callback rejects peers until the backend is ready.
func (service *Service) Protocols() []p2p.Protocol {
	// Reserve one devp2p message code (frameCode 0) for all QKC frames.
	// The QKC opcode is carried inside each frame.
	return []p2p.Protocol{{
		Name: "qkc", Version: protocolVersion, Length: 1, Run: service.runPeer,
	}}
}

// Close stops admitting peers, cancels HELLO exchanges, disconnects peers and
// waits for protocol callbacks and admitted handlers. The owner must call it
// outside peer callbacks and wait for it before releasing backend resources.
func (service *Service) Close() error {
	service.mu.Lock()
	service.cancel()
	peers := service.peers
	service.peers = nil
	service.mu.Unlock()

	for _, peer := range peers {
		peer.Close()
	}
	// Each runPeer waits for its admitted handlers before returning.
	service.peerRuns.Wait()
	return nil
}

// -- Handshake and peer admission ---------------------------------------------

func (service *Service) runPeer(remote *p2p.Peer, rw p2p.MsgReadWriter) error {
	if service.backend == nil {
		return errBackendUnbound
	}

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
		return errBackendNotReady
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

	peer, err := service.startPeer(remote, rw)
	if err != nil {
		return err
	}
	defer func() {
		// Close also covers a failed initial NewTip. Keep the ID reserved while
		// admitted handlers can still use it.
		peer.Close()
		peer.WaitHandlers()
		// TODO: Notify all slaves to destroy this peer's virtual connections
		// before releasing the cluster peer ID.
		service.mu.Lock()
		delete(service.peers, peer.ClusterPeerID())
		service.mu.Unlock()
	}()

	if err := service.backend.NewTip(peer.ClusterPeerID(), remoteTip); err != nil {
		return fmt.Errorf("handle HELLO root tip: %w", err)
	}
	<-peer.WaitUntilClosed()
	return io.EOF
}

func (service *Service) startPeer(remote *p2p.Peer, rw p2p.MsgReadWriter) (*PeerConn, error) {
	// Match pyQuarkchain's devp2p mapping: remote.id modulo 2^64.
	remoteID := remote.ID()
	clusterPeerID := binary.BigEndian.Uint64(remoteID[len(remoteID)-8:])
	peer, err := NewPeerConn(PeerConnConfig{
		Remote:        remote,
		ReadWriter:    rw,
		ClusterPeerID: clusterPeerID,
		Handler:       service.backend,
		Logger:        service.cfg.Logger,
		Forwarder: func(*big.Int, *wire.ClusterFrame) error {
			// TODO: Hand off to the destination slave once shard routing is wired up.
			return errors.New("shard routing unavailable")
		},
	})
	if err != nil {
		return nil, err
	}

	// TODO: Reserve the cluster peer ID and create its virtual connections on
	// all slaves before starting and publishing the peer. Run the cluster RPCs
	// outside service.mu and tear down any partial setup on failure.
	service.mu.Lock()
	defer service.mu.Unlock()
	if service.ctx.Err() != nil {
		return nil, errServiceClosed
	}
	if service.peers[clusterPeerID] != nil {
		return nil, fmt.Errorf("cluster peer ID %#x already in use", clusterPeerID)
	}
	// Start and publish together so Close can take ownership of every started peer.
	peer.Start()
	service.peers[clusterPeerID] = peer
	return peer, nil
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
	node := service.cfg.LocalNode()
	if node == nil {
		return nil, errors.New("missing local node")
	}
	hello := &wire.HelloCommand{
		Version:              protocolVersion,
		NetworkID:            service.cfg.NetworkID,
		PeerID:               common.Hash(node.ID()),
		PeerPort:             uint16(node.TCP()),
		RootBlockHeader:      rootHeader,
		GenesisRootBlockHash: service.cfg.GenesisHash,
	}
	ip := node.IPAddr().Unmap()
	if ip.Is4() {
		ip4 := ip.As4()
		copy(hello.PeerIP[12:], ip4[:])
	} else if ip.Is6() {
		hello.PeerIP = ip.As16()
	}
	return hello, nil
}

// -- Private send helpers ----------------------------------------------------

func (service *Service) peerForSend(clusterPeerID uint64) (*PeerConn, error) {
	service.mu.Lock()
	peer := service.peers[clusterPeerID]
	service.mu.Unlock()

	if service.ctx.Err() != nil {
		return nil, errServiceClosed
	}

	if peer == nil || !peer.IsActive() {
		return nil, errors.New("QKC peer not active")
	}
	return peer, nil
}

func (service *Service) broadcast(send func(*PeerConn) error) error {
	service.mu.Lock()
	peers := make([]*PeerConn, 0, len(service.peers))
	for _, peer := range service.peers {
		if peer.IsActive() {
			peers = append(peers, peer)
		}
	}
	service.mu.Unlock()

	if service.ctx.Err() != nil {
		return errServiceClosed
	}

	errs := make([]error, len(peers))
	var wg sync.WaitGroup
	for i, peer := range peers {
		wg.Go(func() {
			if err := send(peer); err != nil {
				errs[i] = fmt.Errorf("peer %#x: %w", peer.ClusterPeerID(), err)
			}
		})
	}
	wg.Wait()
	return errors.Join(errs...)
}

// -- Outbound business API ---------------------------------------------------

// BroadcastNewTip announces the current root tip to all active peers.
func (service *Service) BroadcastNewTip(rootTip *qkctypes.RootBlockHeader) error {
	return service.broadcast(func(peer *PeerConn) error { return peer.SendNewTip(rootTip) })
}

// BroadcastShardTransactions relays transactions accepted by a shard over the
// master's P2P connections. Each frame carries shardChainID so the remote
// master can route it to that shard.
func (service *Service) BroadcastShardTransactions(shardChainID *big.Int, transactions types.Transactions) error {
	if err := conn.ValidateSlaveChainID(shardChainID); err != nil {
		return err
	}
	for i, tx := range transactions {
		if tx == nil {
			return fmt.Errorf("nil transaction at index %d", i)
		}
	}
	encoded, err := rlp.EncodeToBytes(transactions)
	if err != nil {
		return fmt.Errorf("encode transactions: %w", err)
	}
	command := &wire.NewTransactionsCommand{Transactions: encoded}
	return service.broadcast(func(peer *PeerConn) error {
		return peer.SendP2PCommand(shardChainID, byte(wire.CommandOpNewTransactions), command)
	})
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
