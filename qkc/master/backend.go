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

// Package master owns the master node's business components and lifecycle.
package master

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"strings"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswroot"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/mining"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/masternet"
	"github.com/ethereum/go-ethereum/qkc/net/p2pnet"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/holiman/uint256"
)

// Backend owns the root chain, engine, database and cluster service. Node owns
// the external endpoints and serializes Start/Stop through its lifecycle.
// Callers close the node, not this backend directly. All access to business
// resources must start after Start and finish before Stop returns.
type Backend struct {
	stack        *node.Node
	ctx          context.Context
	cancel       context.CancelFunc
	cluster      *masternet.Service
	p2pService   *p2pnet.Service
	p2pDiscovery *p2pnet.Discovery
	chain        *root.RootChain
	devMiner     *mining.PoWMiner
	engine       poswroot.RootEngine
	db           ethdb.Database
	logger       log.Logger

	APIBackend *APIBackend

	initTasks    sync.WaitGroup
	shutdownOnce sync.Once
	// Start or initialize writes initErr once, before closing initDone.
	// Waiters read it only after receiving the completion notification.
	initDone chan struct{}
	initErr  error
}

var (
	_ node.Lifecycle          = (*Backend)(nil)
	_ masternet.MasterBackend = (*Backend)(nil)
	_ root.ClusterClient      = (*masternet.Service)(nil)
	_ p2pnet.MasterBackend    = (*Backend)(nil)
)

// New initializes or verifies genesis and recovers the persisted root head.
// Configuration and referenced genesis inputs must remain immutable after New.
// No cluster traffic or business goroutines run until Start.
func New(stack *node.Node, cfg *config.MasterConfig, dbOptions node.DatabaseOptions) (_ *Backend, err error) {
	if stack == nil || cfg == nil {
		return nil, errors.New("missing node or master configuration")
	}
	if dbOptions.ReadOnly {
		return nil, errors.New("master requires a writable root database")
	}
	// QuarkChain uses discv5 for peer discovery over geth's devp2p transport.
	// Override the TOML and CLI discovery version flags; NoDiscovery still controls whether discovery is enabled.
	stack.Server().Config.DiscoveryV4 = false
	stack.Server().Config.DiscoveryV5 = true
	ctx, cancel := context.WithCancel(context.Background())
	b := &Backend{stack: stack, ctx: ctx, cancel: cancel, logger: stack.Config().Logger, initDone: make(chan struct{})}
	defer func() {
		if err != nil {
			// No lifecycle or background tasks have been registered yet.
			// Release construction resources without calling lifecycle Stop.
			cancel()
			if b.p2pDiscovery != nil {
				b.p2pDiscovery.Close()
			}
			if b.p2pService != nil {
				err = errors.Join(err, b.p2pService.Close())
			}
			if b.chain != nil {
				b.chain.Close()
			}
			if b.engine != nil {
				err = errors.Join(err, b.engine.Close())
			}
			if b.db != nil {
				err = errors.Join(err, b.db.Close())
			}
		}
	}()
	if dbOptions.MetricsNamespace == "" {
		dbOptions.MetricsNamespace = "qkc/db/master/"
	}
	b.db, err = stack.OpenDatabaseWithOptions("rootchaindata", dbOptions)
	if err != nil {
		return nil, err
	}
	// Genesis setup supplies the same effective rules to the engine and chain.
	rules, genesisHash, err := root.SetupRootGenesisBlock(b.db, cfg.Genesis, cfg.ShardGeneses())
	if err != nil {
		return nil, fmt.Errorf("setup root genesis: %w", err)
	}
	if cfg.Node.QKCDev && rules.ConsensusType != params.ConsensusSimulate {
		return nil, fmt.Errorf("dev mode requires POW_SIMULATE, stored root uses %s", rules.ConsensusType)
	}
	if rules.ConsensusType == params.ConsensusSimulate {
		b.engine, err = poswroot.NewSimulate(rules)
	} else {
		b.engine, err = poswroot.New(rules)
	}
	if err != nil {
		return nil, err
	}
	clusterCfg := masternet.ServiceConfig{
		ConfiguredChainIDs: rules.ChainIDs, Shutdown: b.requestShutdown, Logger: b.logger,
		SlaveInfos: make([]qkcnet.SlaveInfo, len(cfg.Slaves)),
	}
	for i, slave := range cfg.Slaves {
		clusterCfg.SlaveInfos[i] = slave.Info
	}
	b.cluster, err = masternet.NewService(clusterCfg)
	if err != nil {
		return nil, err
	}
	b.p2pDiscovery = p2pnet.NewDiscovery(cfg.NetworkID, genesisHash)
	b.p2pService, err = p2pnet.NewService(p2pnet.ServiceConfig{
		NetworkID: cfg.NetworkID, GenesisHash: genesisHash, Logger: b.logger,
	})
	if err != nil {
		return nil, err
	}
	b.chain, err = root.New(ctx, rules, b.cluster, b.db, b.engine)
	if err != nil {
		return nil, fmt.Errorf("initialize root chain: %w", err)
	}
	if cfg.Node.QKCDev {
		b.devMiner = mining.NewPoWMiner(b.chain, mining.PoWMinerConfig{
			Coinbase: cfg.Node.CoinbaseAddress,
			Search:   mining.NewSimulatedSearch(cfg.Node.QKCTargetBlockTime(10 * time.Second)),
		})
	}
	// TODO: Split Backend coordination from RootChain business handlers in both
	// P2P and cluster services when wiring internal/external communication.
	// Both services need Backend to coordinate with the other service; RootChain
	// alone only supplies chain business operations and cannot handle that routing.
	// Pass Backend at construction and bind RootChain separately.
	if err := b.p2pService.BindBackend(b); err != nil {
		return nil, err
	}
	b.logger.Info("")
	b.logger.Info(strings.Repeat("-", 153))
	b.logger.Info("QuarkChain root configuration (initialization in progress)")
	b.logger.Info(fmt.Sprintf("Network ID: %d", cfg.NetworkID))
	b.logger.Info(fmt.Sprintf("Consensus:  QuarkChain (%s)", rules.ConsensusType))
	b.logger.Info(fmt.Sprintf("Genesis:    %s", genesisHash))
	b.logger.Info(fmt.Sprintf("Shard IDs:  %v", rules.ChainIDs))
	b.logger.Info(strings.Repeat("-", 153))
	b.logger.Info("")
	b.APIBackend = &APIBackend{backend: b}
	stack.RegisterAPIs(b.APIs())
	stack.RegisterProtocols(b.Protocols())
	stack.RegisterLifecycle(b)
	return b, nil
}

// Start launches initialization without waiting for the cluster. Node.Start
// holds its startStopLock until this method returns, and Node.Close needs the
// same lock before it can call Stop. Waiting here for an unavailable slave
// would prevent shutdown from stopping the service's connection retries.
// Node serializes lifecycle calls, so task registration finishes before Stop
// can wait on it; the backend needs no separate lifecycle lock or state machine.
func (b *Backend) Start() error {
	if err := b.cluster.Start(b); err != nil {
		b.initErr = err
		close(b.initDone)
		return errors.Join(err, b.Stop())
	}
	b.p2pDiscovery.SetupDiscovery(b.stack.Server())
	b.initTasks.Add(1)
	go b.initialize()
	return nil
}

func (b *Backend) initialize() {
	defer b.initTasks.Done()
	var err error
	select {
	case <-b.ctx.Done():
	case <-b.cluster.WaitForInitialization():
		if !b.cluster.IsActive() {
			err = errors.New("master cluster initialization failed")
		} else {
			err = b.chain.Init()
			if err == nil && b.devMiner != nil {
				err = b.devMiner.StartLocalMining()
			}
		}
	}
	// Publish the result before shutdown cancels the backend context, so waiters
	// retain the actual startup failure instead of seeing only cancellation.
	b.initErr = err
	close(b.initDone)
	if err != nil && b.ctx.Err() == nil {
		b.logger.Error("Master initialization failed", "err", err)
		b.requestShutdown()
	}
}

// Ready includes shutdown cancellation as well as shard checkpoint initialization.
func (b *Backend) Ready() bool { return b.chain.Ready() }

// WaitReady waits for asynchronous startup after node.Start and returns its
// retained error, if any. Canceling ctx stops only this wait. A backend stopped
// after successful initialization returns its lifetime cancellation error.
func (b *Backend) WaitReady(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.initDone:
		if b.initErr != nil {
			return b.initErr
		}
		return b.ctx.Err()
	}
}

// Stop closes admission before canceling work. Service.Stop releases network
// waits and drains report handlers before chain/engine/database resources close.
// Start calls it to roll back failed startup; otherwise Node calls it once for a
// successfully started backend. It is not a concurrent/repeated-call API.
func (b *Backend) Stop() error {
	b.cancel()
	b.p2pDiscovery.Close()
	peerErr := b.p2pService.Close()
	err := b.cluster.Stop()
	b.initTasks.Wait()
	if b.devMiner != nil {
		b.devMiner.StopLocalMining()
	}
	b.chain.Close()
	return errors.Join(peerErr, err, b.engine.Close(), b.db.Close())
}

// Never wait here: Service or initialization may invoke this callback while
// Stop is waiting for that very operation to finish.
func (b *Backend) requestShutdown() {
	b.shutdownOnce.Do(func() {
		b.cancel()
		go func() {
			if err := b.stack.Close(); err != nil && !errors.Is(err, node.ErrNodeStopped) {
				b.logger.Error("Failed to close master node", "err", err)
			}
		}()
	})
}

// RootChain and Engine are borrowed components. Callers must honor Ready and
// coordinate their work with the backend lifecycle; they must not close them.
func (b *Backend) RootChain() *root.RootChain  { return b.chain }
func (b *Backend) Engine() poswroot.RootEngine { return b.engine }

// AddShardBlockHeader accepts a dev shard's first report even when another
// shard is still acknowledging the startup checkpoint.
func (b *Backend) AddShardBlockHeader(chainID *big.Int, header *types.Header, amount *uint256.Int) error {
	if b.devMiner != nil {
		if err := b.WaitReady(b.ctx); err != nil {
			return err
		}
	}
	return b.chain.AddShardBlockHeader(chainID, header, amount)
}

// APIs exposes the read-only root RPC service for node to register and host.
func (b *Backend) APIs() []rpc.API {
	return []rpc.API{{Namespace: "root", Service: &API{backend: b.APIBackend}}}
}

// Protocols supplies the qkc/1 protocol registered by New before node.Start.
// Registration alone does not open sockets or start peer handshakes.
func (b *Backend) Protocols() []p2p.Protocol {
	protocols := b.p2pService.Protocols()
	b.p2pDiscovery.ConfigureProtocols(protocols)
	return protocols
}

// RootTip supplies the current local head for p2pService's HELLO message after
// its Ready check. Unlike the identity in ENR, this head changes as blocks arrive.
func (backend *Backend) RootTip() *qkctypes.RootBlockHeader { return backend.chain.RootTip() }

// NewTip receives both the remote HELLO head and subsequent tip announcements.
// It is currently a no-op so peers can connect before synchronization is wired up.
// Returning an error here would disconnect the announcing peer.
func (backend *Backend) NewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader) error {
	// TODO: Submit the announced root tip and source peer to the synchronizer.
	return nil
}

// GetRootHeaders is the callback for inbound root-header queries. Serving headers
// is not wired up yet. This error is propagated to the peer handler, which closes
// that peer connection rather than returning a successful empty response.
func (backend *Backend) GetRootHeaders(peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	return nil, root.ErrNotImplemented
}

// GetRootBlocks is the callback for inbound root-block queries. Like header
// serving, it is a placeholder: the error closes only the requesting peer's
// connection, not the master node or its internal cluster connections.
func (backend *Backend) GetRootBlocks(peerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	return nil, root.ErrNotImplemented
}
