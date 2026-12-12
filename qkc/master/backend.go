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

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswroot"
	coretypes "github.com/ethereum/go-ethereum/core/types"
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

// Match geth's chainHeadChanSize to buffer bursts of canonical head events.
const rootHeadChanSize = 128

// Backend owns the root chain, engine and cluster service. Node owns the
// database and external endpoints, and serializes lifecycle Start/Stop.
// The creator calls InitCluster before node.Start, then waits for a signal or
// Done and closes the node. Stop also releases construction resources when node
// startup fails or never runs. The creator serializes InitCluster, Start and Stop.
type Backend struct {
	stack        *node.Node
	ctx          context.Context
	cancel       context.CancelFunc
	cluster      *masternet.Service
	p2pService   *p2pnet.Service
	p2pDiscovery *p2pnet.Discovery
	chain        *root.RootChain
	powMiner     *mining.PoWMiner
	mineLocally  bool
	remoteMining bool
	miningMu     sync.Mutex // serializes mining RPC admission with Stop
	engine       poswroot.RootEngine
	db           ethdb.Database
	logger       log.Logger

	APIBackend *APIBackend

	synchronizer *Synchronizer
	stopOnce     sync.Once
	stopErr      error
	tasks        sync.WaitGroup
}

var (
	_ node.Lifecycle          = (*Backend)(nil)
	_ masternet.MasterBackend = (*Backend)(nil)
	_ root.ClusterClient      = (*masternet.Service)(nil)
	_ p2pnet.MasterBackend    = (*Backend)(nil)
)

// New initializes or verifies genesis and recovers the persisted root head.
// Configuration and referenced genesis inputs must remain immutable after New.
// No cluster traffic or business goroutines run until InitCluster.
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
	b := &Backend{
		stack: stack, ctx: ctx, cancel: cancel, logger: stack.Config().Logger,
		mineLocally:  cfg.StartLocalMining,
		remoteMining: cfg.RemoteMining,
	}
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
			if b.synchronizer != nil {
				b.synchronizer.Close()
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
	// Local mining currently uses simulated search: its random nonce and zero
	// mix hash cannot satisfy Ethash. Check the rules recovered from the root DB.
	// TODO(mining): Select nonce searches for other PoW consensus types.
	if cfg.StartLocalMining && rules.ConsensusType != params.ConsensusSimulate {
		return nil, fmt.Errorf("StartLocalMining requires POW_SIMULATE, root uses %s", rules.ConsensusType)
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
	minerConfig := mining.PoWMinerConfig{Coinbase: cfg.Node.CoinbaseAddress}
	if cfg.StartLocalMining {
		minerConfig.Search = mining.NewSimulatedSearch(cfg.Node.SimulatedBlockTimeOrDefault(mining.DefaultSimulatedRootBlockTime))
	}
	b.powMiner = mining.NewPoWMiner(b.chain, minerConfig)
	b.synchronizer, err = NewSynchronizer(ctx, rules.ChainIDs, b.p2pService, b.cluster, b.chain)
	if err != nil {
		return nil, err
	}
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

// InitCluster synchronously initializes cluster communication and shard
// checkpoints before node.Start opens external endpoints. Call it once, and
// finish this call before Start or Stop. Canceling ctx aborts initialization;
// after success, ctx no longer controls the backend lifetime.
//
// Known issue: if node.Start fails before Backend.Start, Node closes the DB
// without stopping this cluster. In-flight shard reports may then fail.
// The creator must still call Stop to release the pre-start cluster.
// TODO: Drain pre-start cluster work before Node closes the DB on startup failure.
func (b *Backend) InitCluster(ctx context.Context) (err error) {
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if err := b.cluster.Start(b); err != nil {
		return err
	}
	// RootChain RPCs use b.ctx. Also close cluster connections on startup
	// cancellation: RPC contexts alone cannot interrupt a blocked transport write.
	stopCancellation := context.AfterFunc(ctx, func() {
		b.cancel()
		b.cluster.Stop()
	})
	defer func() {
		// Detach before deciding success. An already started callback implies
		// ctx.Err is set; the error path joins its cluster.Stop through sync.Once.
		stopCancellation()
		if ctxErr := ctx.Err(); ctxErr != nil {
			err = ctxErr
		} else if err == nil {
			err = b.ctx.Err()
		}
		if err != nil {
			b.cancel()
			err = errors.Join(err, b.cluster.Stop())
		}
	}()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-b.ctx.Done():
		return b.ctx.Err()
	case <-b.cluster.WaitForInitialization():
	}
	if !b.cluster.IsActive() {
		return errors.New("master cluster initialization failed")
	}
	return b.chain.Init()
}

// Start launches synchronization, head broadcasts and discovery after InitCluster.
// Node serializes it with Stop. Failed startup rolls back here because Node only
// stops lifecycles whose Start returned successfully.
func (b *Backend) Start() (err error) {
	defer func() {
		if err != nil {
			err = errors.Join(err, b.Stop())
		}
	}()
	if err := b.ctx.Err(); err != nil {
		return err
	}
	if !b.chain.Ready() {
		return errors.New("master cluster is not ready: call InitCluster before node.Start")
	}
	heads := make(chan common.Hash, rootHeadChanSize)
	sub := b.chain.SubscribeRootHeadEvent(heads)
	if sub == nil {
		return errors.New("root chain is closed")
	}
	if err := b.synchronizer.Start(); err != nil {
		sub.Unsubscribe()
		return err
	}
	b.tasks.Add(1)
	go b.rootHeadLoop(heads, sub)
	b.p2pDiscovery.SetupDiscovery(b.stack.Server())
	if b.mineLocally {
		return b.powMiner.StartLocalMining()
	}
	return nil
}

// Ready permits peer admission as soon as InitCluster completes, including the
// interval between Node opening its endpoints and invoking Backend.Start.
func (b *Backend) Ready() bool { return b.chain.Ready() }

// Done tells the creator to stop the node, either on internal failure or Stop.
func (b *Backend) Done() <-chan struct{} { return b.ctx.Done() }

// Stop releases backend resources. If startup fails, the creator must call Stop
// after InitCluster returns. Closing a running node invokes Stop. Node owns the
// database. Repeated or concurrent Stop calls share one cleanup result.
func (b *Backend) Stop() error {
	b.stopOnce.Do(func() {
		b.miningMu.Lock()
		b.cancel()
		b.miningMu.Unlock()
		b.p2pDiscovery.Close()
		clusterErr := b.cluster.Stop()
		peerErr := b.p2pService.Close()
		b.synchronizer.Close()
		b.tasks.Wait()
		b.powMiner.StopLocalMining()
		b.chain.Close()
		b.stopErr = errors.Join(clusterErr, peerErr, b.engine.Close())
	})
	return b.stopErr
}

// requestShutdown only notifies the creator. Closing Node or waiting for Stop
// here could race startup or wait for the handler invoking this callback.
func (b *Backend) requestShutdown() {
	b.cancel()
}

// RootChain and Engine are borrowed components. Callers must honor Ready and
// coordinate their work with the backend lifecycle; they must not close them.
func (b *Backend) RootChain() *root.RootChain  { return b.chain }
func (b *Backend) Engine() poswroot.RootEngine { return b.engine }

// APIs exposes root queries and, when enabled, remote mining.
func (b *Backend) APIs() []rpc.API {
	apis := []rpc.API{{Namespace: "root", Service: &API{backend: b.APIBackend}}}
	if b.remoteMining {
		apis = append(apis, rpc.API{Namespace: "root", Service: &miningAPI{backend: b.APIBackend}})
	}
	return apis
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

// AddShardBlockHeader routes slave validation reports to the root chain.
func (b *Backend) AddShardBlockHeader(chainID *big.Int, header *coretypes.Header, amount *uint256.Int) error {
	return b.chain.AddShardBlockHeader(chainID, header, amount)
}
