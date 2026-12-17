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
	"context"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"
	"syscall"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/log"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// SlaveBackend supplies concurrent-safe business operations borrowed by Service.
// Init errors close the master connection. Other methods may return
// *wire.RemoteError as a protocol rejection; all other errors close the connection.
// Initialization must finish before mining and block imports.
// Peer callbacks may run concurrently, including across successive connections
// for the same peer. Their errors close only the virtual connection.
// Retrieval methods must bound their work and
// encoded responses as required by VirtualRequestHandler.
type SlaveBackend interface {
	SyncShardBlocks(context.Context, []common.Hash, uint64) error
	Init(*qkctypes.RootBlock) error
	AddRootBlock(*qkctypes.RootBlock) (bool, error)
	GetRootChainStakes(common.Address, common.Hash) (*uint256.Int, common.Address, error)
	GetUnconfirmedHeaderList() ([]*types.Header, error)
	AddXshardTxList(common.Hash, []*types.DepositTx) error
	HandlePeerClosed(peerID uint64)
	VirtualRequestHandler
}

// ServiceConfig supplies validated deployment settings, not wire messages.
// ConfiguredChainIDs includes the local chain and allowed remote chains.
type ServiceConfig struct {
	ListenAddr         string
	LocalChainID       *big.Int
	ConfiguredChainIDs []*big.Int
	Logger             log.Logger
	// Shutdown requests node shutdown on unexpected disconnect or listener failure.
	// It is called at most once, never as a result of Stop. It must return promptly and
	// schedule shutdown asynchronously. The owner stops Service before releasing
	// shard resources; Master's owner stops the cluster.
	Shutdown func()

	// SubscribeTransactions supplies the backend's pool events. A nil callback
	// disables automatic transaction broadcasts.
	SubscribeTransactions func(chan<- core.NewTxsEvent, bool) event.Subscription
}

// Service owns the slave listener and cluster connections, not shard resources.
// Assembly is NewService(cfg, backend) -> shard.New(client=Service) -> Start(),
// coordinated by eth.Ethereum.
// Master must connect to every slave first (the first connection is treated as
// Master), then await each slave's interconnection command in turn, aborting on
// failure. PING(rootTip) initializes the shard afterward; Service trusts this order.
// Outbound RPC callers supply context deadlines and handle errors. Only connection
// closure or listener failure requests shutdown; RPC rejection/timeout alone does not.
type Service struct {
	cfg            ServiceConfig
	backend        SlaveBackend
	xshardManager  *XshardConnManager
	virtualManager *VirtualConnManager
	master         *MasterConn
	listener       net.Listener
	txSub          event.Subscription
	txDone         chan struct{}

	mu           sync.Mutex // protects lifecycle
	stopOnce     sync.Once
	shutdownOnce sync.Once
	stopping     bool
}

var (
	_ MasterRequestHandler = (*Service)(nil)
	_ MasterCommHandler    = (*Service)(nil)
	_ XshardRequestHandler = (*Service)(nil)
)

// -- Communication lifecycle and topology ------------------------------------

// NewService creates an inactive service without opening a listener or invoking
// the backend. LocalChainID is copied; the xshard manager records configured IDs.
func NewService(cfg ServiceConfig, backend SlaveBackend) (*Service, error) {
	if backend == nil {
		return nil, errors.New("missing slave backend")
	}
	if cfg.ListenAddr == "" {
		return nil, errors.New("missing slave listen address")
	}
	if cfg.Shutdown == nil {
		return nil, errors.New("missing node shutdown callback")
	}
	if cfg.Logger == nil {
		cfg.Logger = log.Root()
	}
	s := &Service{cfg: cfg, backend: backend}
	manager, err := NewXshardConnManager(cfg.LocalChainID, cfg.ConfiguredChainIDs, s, s.shutdown, cfg.Logger)
	if err != nil {
		return nil, err
	}
	s.virtualManager = NewVirtualConnManager()
	s.xshardManager = manager
	s.cfg.LocalChainID = new(big.Int).Set(cfg.LocalChainID)
	return s, nil
}

// Start listens without waiting for Master or root
// initialization.
func (s *Service) Start() error {
	// Publish the listener and transaction subscription together so Stop can
	// close both even when it races with Start.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.listener != nil || s.stopping {
		return errors.New("slave service already started or stopped")
	}
	listener, err := net.Listen("tcp", s.cfg.ListenAddr)
	if err != nil {
		return err
	}
	s.listener = listener
	if s.cfg.SubscribeTransactions != nil {
		// A peer transaction can publish an event as soon as its route is active.
		// Subscribe before acceptLoop and use the same buffer size as eth.txChanSize.
		txs := make(chan core.NewTxsEvent, 4096)
		s.txSub = s.cfg.SubscribeTransactions(txs, false)
		s.txDone = make(chan struct{})
		go s.transactionBroadcastLoop(txs)
	}
	go s.acceptLoop(listener)
	return nil
}

// Addr returns the bound address, or nil before Start.
func (s *Service) Addr() net.Addr {
	if s.listener == nil {
		return nil
	}
	return s.listener.Addr()
}

// Stop closes the listener and connections, then waits for the transaction
// broadcast loop and admitted request handlers to finish. It does not cancel
// handlers; topology handlers may finish pending dials before returning. Late
// dial results are closed by the manager.
// The owner may release shard resources after Stop returns. Normal Stop does not
// request Shutdown. Stop must not be called from a request handler.
func (s *Service) Stop() error {
	s.stopOnce.Do(func() {
		s.mu.Lock()
		s.stopping = true
		listener, master := s.listener, s.master
		txSub, txDone := s.txSub, s.txDone
		s.mu.Unlock()

		if txSub != nil {
			txSub.Unsubscribe()
		}
		if listener != nil {
			listener.Close()
		}
		s.xshardManager.Close()
		s.virtualManager.Close()
		if master != nil {
			master.Close()
			master.WaitHandlers()
		}
		s.xshardManager.WaitHandlers()
		s.virtualManager.WaitHandlers()
		if txDone != nil {
			<-txDone
		}
	})
	return nil
}

// shutdown forwards the first unexpected failure to the owner.
// Stop sets stopping before closing anything, so its failures are ignored.
func (s *Service) shutdown() {
	s.shutdownOnce.Do(func() {
		s.mu.Lock()
		stopping := s.stopping
		s.mu.Unlock()
		if stopping {
			return
		}
		s.cfg.Shutdown()
	})
}

func (s *Service) acceptLoop(listener net.Listener) {
	for {
		nc, err := listener.Accept()
		// An aborted pending connection does not invalidate the listener.
		if errors.Is(err, syscall.ECONNABORTED) {
			continue
		}
		if err != nil {
			s.cfg.Logger.Debug("Accept failed", "err", err)
			s.shutdown()
			return
		}

		s.mu.Lock()
		if s.stopping {
			s.mu.Unlock()
			nc.Close()
			return
		}
		if s.master == nil {
			mc, err := NewMasterConn(MasterConnConfig{
				Conn: nc, LocalChainID: s.cfg.LocalChainID,
				Handler: s, CommHandler: s,
				VirtualConnResolver: s.virtualManager,
				Logger:              s.cfg.Logger,
			})
			if err != nil {
				s.mu.Unlock()
				nc.Close()
				s.shutdown()
				return
			}
			s.master = mc
			go func() {
				<-mc.WaitUntilClosed()
				s.shutdown()
			}()
			mc.Start()
		} else {
			go s.xshardManager.HandleInbound(nc)
		}
		s.mu.Unlock()
	}
}

// DialToSlave connects a slave advertised by Master through the connection manager.
// It reuses known connections and does not retry or reconnect after failure.
// Command failures are returned to Master, whose owner must abort cluster startup.
func (s *Service) DialToSlave(ctx context.Context, info qkcnet.SlaveInfo) error {
	return s.xshardManager.DialToSlave(ctx, info)
}

// CreateVirtualConn delegates Master's create command to the virtual manager.
func (s *Service) CreateVirtualConn(clusterPeerID uint64) error {
	return s.virtualManager.Create(VirtualConnConfig{
		ClusterPeerID: clusterPeerID, MasterConn: s.master,
		Handler: s.backend, Logger: s.cfg.Logger,
	})
}

// DestroyVirtualConn closes the peer route and cancels sync without waiting for handlers.
func (s *Service) DestroyVirtualConn(clusterPeerID uint64) {
	s.virtualManager.Destroy(clusterPeerID)
	s.backend.HandlePeerClosed(clusterPeerID)
}

// ClosePeer closes one virtual route without waiting or calling the backend.
// Master still owns the route's destruction and the peer ID's reuse.
// TODO(sync): This only closes the slave's route. Master is not notified, so its P2P
// connection stays up and the route is not re-created until the peer reconnects.
// Same as pyquarkchain; add a slave-to-master close request.
func (s *Service) ClosePeer(clusterPeerID uint64) {
	if peer := s.virtualManager.Lookup(clusterPeerID); peer != nil {
		peer.Close()
	}
}

// -- Business calls into communication (shard.ClusterClient) ------------------

// BroadcastXShardTxList implements shard.ClusterClient for the current topology
// of one host per chain. Empty deposit lists are sent and require an ACK too.
func (s *Service) BroadcastXShardTxList(ctx context.Context, chainID *big.Int, hash common.Hash, deposits []*types.DepositTx) error {
	c := s.xshardManager.Lookup(chainID)
	if c == nil {
		return fmt.Errorf("no xshard connection for chain %v", chainID)
	}
	return c.SendAddXshardTxList(ctx, hash, deposits)
}

// SendShardBlockHeaderToMaster implements shard.ClusterClient. Success means
// that Master returned a zero ErrorCode, not merely that the write completed.
func (s *Service) SendShardBlockHeaderToMaster(ctx context.Context, header *types.Header, amount *uint256.Int) error {
	s.mu.Lock()
	master := s.master
	s.mu.Unlock()
	if master == nil {
		return errors.New("master connection is not established")
	}
	return master.SendAddShardBlockHeader(ctx, header, amount)
}

// BroadcastNewTip schedules best-effort delivery to active virtual peers,
// filtering by each peer's cached tip. Tips must remain immutable after the call.
// Encoding and delivery failures are logged per peer, not returned to the caller.
func (s *Service) BroadcastNewTip(rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	return s.virtualManager.BroadcastNewTip(rootTip, shardTip)
}

// transactionBroadcastLoop follows the pool-event broadcast pattern in
// eth/handler.go. The service owns the subscription and waits for the loop
// after closing the listener and connections.
func (s *Service) transactionBroadcastLoop(txs <-chan core.NewTxsEvent) {
	defer close(s.txDone)
	for {
		select {
		case <-s.txSub.Err():
			return
		case event := <-txs:
			if err := s.BroadcastTransactions(event.Txs); err != nil {
				s.cfg.Logger.Debug("Failed to broadcast transactions", "err", err)
			}
		}
	}
}

// BroadcastTransactions sends accepted transactions to active virtual peers
// that do not already know them.
// Delivery is best-effort and asynchronous; transactions and the slice must
// remain immutable after the call. Per-peer failures are logged, not returned.
func (s *Service) BroadcastTransactions(transactions types.Transactions) error {
	return s.virtualManager.BroadcastTransactions(transactions)
}

func (s *Service) SendGetShardHeaders(ctx context.Context, clusterPeerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	peer := s.virtualManager.Lookup(clusterPeerID)
	if peer == nil {
		return nil, fmt.Errorf("no virtual connection for peer %d", clusterPeerID)
	}
	return peer.SendGetShardHeaders(ctx, hash, height, limit, skip, reverse)
}

func (s *Service) SendGetShardBlocks(ctx context.Context, clusterPeerID uint64, hashes []common.Hash) ([]*types.Block, error) {
	peer := s.virtualManager.Lookup(clusterPeerID)
	if peer == nil {
		return nil, fmt.Errorf("no virtual connection for peer %d", clusterPeerID)
	}
	return peer.SendGetShardBlocks(ctx, hashes)
}

// -- Request handlers calling business methods -------------------------------

// CreateShards handles Master's PING(rootTip) after slave interconnection.
// The single Shard already exists; Init establishes its root checkpoint.
func (s *Service) CreateShards(root *qkctypes.RootBlock) error {
	return s.backend.Init(root)
}

func (s *Service) AddRootBlock(root *qkctypes.RootBlock) error {
	_, err := s.backend.AddRootBlock(root)
	return err
}

func (s *Service) GetRootChainStakes(address common.Address, hash common.Hash) (*qkcnet.RootChainStakesResult, error) {
	stakes, signer, err := s.backend.GetRootChainStakes(address, hash)
	if err != nil {
		return nil, err
	}
	return &qkcnet.RootChainStakesResult{Stakes: stakes, Signer: signer}, nil
}

func (s *Service) SyncShardBlocks(hashes []common.Hash, peerID uint64) error {
	s.mu.Lock()
	master := s.master
	s.mu.Unlock()
	if master == nil {
		return errors.New("no master connection for shard synchronization")
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	go func() {
		select {
		case <-master.WaitUntilClosed():
			cancel()
		case <-ctx.Done():
		}
	}()
	return s.backend.SyncShardBlocks(ctx, hashes, peerID)
}

func (s *Service) GetUnconfirmedHeaders() ([]*types.Header, error) {
	headers, err := s.backend.GetUnconfirmedHeaderList()
	return headers, err
}

func (s *Service) AddXshardTxList(hash common.Hash, deposits []*types.DepositTx) error {
	return s.backend.AddXshardTxList(hash, deposits)
}
