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

package master

import (
	"context"
	"encoding/binary"
	"errors"
	"math/big"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/p2pnet"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// Use the real TCP services; only shard business logic is replaced. Hooks are
// installed before Start and channels coordinate initialization without sleeps.
type testShard struct {
	testutil.SlaveBackendAdapter
	inits        atomic.Int32
	init         func(*qkctypes.RootBlock) error
	transactions func(uint64, coretypes.Transactions) error
	addRoot      func(*qkctypes.RootBlock)
	stakes       func(common.Address, common.Hash) (*uint256.Int, common.Address, error)
	unconfirmed  func()
}

func (s *testShard) Init(block *qkctypes.RootBlock) error {
	s.inits.Add(1)
	if s.init != nil {
		return s.init(block)
	}
	return nil
}

func (s *testShard) AddRootBlock(block *qkctypes.RootBlock) (bool, error) {
	if s.addRoot != nil {
		s.addRoot(block)
	}
	return true, nil
}

func (s *testShard) GetRootChainStakes(address common.Address, hash common.Hash) (*uint256.Int, common.Address, error) {
	if s.stakes != nil {
		return s.stakes(address, hash)
	}
	return new(uint256.Int), common.Address{}, nil
}

func (s *testShard) GetUnconfirmedHeaderList() ([]*coretypes.Header, error) {
	if s.unconfirmed != nil {
		s.unconfirmed()
	}
	return nil, nil
}

func (s *testShard) HandleNewTransactions(peerID uint64, txs coretypes.Transactions) error {
	if s.transactions != nil {
		return s.transactions(peerID, txs)
	}
	return s.SlaveBackendAdapter.HandleNewTransactions(peerID, txs)
}

func newTestNode(t *testing.T, engine string, configure ...func(*node.Config)) *node.Node {
	t.Helper()
	cfg := &node.Config{
		Name: "master-test", DataDir: t.TempDir(), DBEngine: engine,
		P2P: p2p.Config{NoDiscovery: true, NoDial: true}, UseLightweightKDF: true,
	}
	for _, apply := range configure {
		apply(cfg)
	}
	stack, err := node.New(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = stack.Close() })
	return stack
}

func newTestConfig(t *testing.T, shard *testShard) (*config.MasterConfig, *slavenet.Service) {
	t.Helper()
	chain := params.NewTestQuarkChainConfig(10001, 10001).QuarkChain
	chain.ConsensusType = params.ConsensusSimulate
	s, err := slavenet.NewService(slavenet.ServiceConfig{
		ListenAddr: "127.0.0.1:0", LocalChainID: chain.ChainIDs[0],
		ConfiguredChainIDs: chain.ChainIDs, Shutdown: func() {},
	}, shard)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = s.Stop() })
	addr := s.Addr().(*net.TCPAddr)
	shardConfig := params.NewTestQuarkChainConfig(10001, 10001)
	const gasLimit = 1_000_000
	genesis := &core.Genesis{
		Config: shardConfig, Timestamp: 1, GasLimit: gasLimit, Difficulty: new(big.Int),
		Mixhash: common.BigToHash(shardConfig.QuarkChain.PoSW.MinimumDifficulty),
		Alloc:   core.PoSWStakingContractAllocs(shardConfig),
		ExtraData: (&coretypes.QKCExtra{
			ChainID: shardConfig.ChainID, Cursor: coretypes.XShardCursor{RootBlockHeight: 1},
			XShardGasLimit: gasLimit / params.XShardGasLimitDivisor,
		}).Encode(),
	}
	return &config.MasterConfig{
		Genesis: &root.RootGenesis{Config: chain, Timestamp: 1, Difficulty: big.NewInt(100)},
		Slaves: []config.SlaveConfig{{Genesis: genesis,
			Info: qkcnet.SlaveInfo{Host: "127.0.0.1", Port: uint16(addr.Port), ChainID: chain.ChainIDs[0]},
		}},
	}, s
}

func testDatabaseOptions() node.DatabaseOptions {
	return node.DatabaseOptions{Cache: 16, Handles: 16}
}

// Seed through the production genesis setup to exercise recovery separately.
func seedRoot(t *testing.T, stack *node.Node, cfg *config.MasterConfig) *qkctypes.RootBlock {
	t.Helper()
	db, err := stack.OpenDatabaseWithOptions("rootchaindata", testDatabaseOptions())
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	_, hash, err := root.SetupRootGenesisBlock(db, cfg.Genesis, cfg.ShardGeneses())
	if err != nil {
		t.Fatal(err)
	}
	return qkcrawdb.ReadRootBlock(db, hash)
}

func newTestBackend(t *testing.T, stack *node.Node, cfg *config.MasterConfig) *Backend {
	t.Helper()
	b, err := New(stack, cfg, testDatabaseOptions())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := stack.Close(); err != nil && !errors.Is(err, node.ErrNodeStopped) {
			t.Error(err)
		}
		if err := b.Stop(); err != nil {
			t.Error(err)
		}
	})
	return b
}

func testContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	t.Cleanup(cancel)
	return ctx
}

// initTestCluster also updates the synchronizer in tests replacing RootChain.
func initTestCluster(t *testing.T, b *Backend) error {
	b.synchronizer.rootChain = b.chain
	return b.InitCluster(testContext(t))
}

func startTestBackend(t *testing.T, b *Backend) error {
	t.Helper()
	if err := initTestCluster(t, b); err != nil {
		return errors.Join(err, b.Stop())
	}
	if err := b.stack.Start(); err != nil {
		return errors.Join(err, b.Stop())
	}
	return nil
}

func waitBackendReady(t *testing.T, b *Backend) {
	t.Helper()
	if !b.Ready() {
		t.Fatal("backend completed initialization without becoming ready")
	}
}

func closeNodeOnRequest(t *testing.T, b *Backend) {
	t.Helper()
	select {
	case <-b.Done():
	case <-testContext(t).Done():
		t.Fatal("backend did not request shutdown")
	}
	// The creator owns shutdown; the notification must leave the DB available
	// until Node drains endpoints and invokes Stop.
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err != nil {
		t.Fatalf("backend closed resources before creator cleanup: %v", err)
	}
	if err := b.stack.Close(); err != nil {
		t.Fatal(err)
	}
}

type shutdownObserver struct {
	stop func() error
}

func (shutdownObserver) Start() error  { return nil }
func (o shutdownObserver) Stop() error { return o.stop() }

// TestBackendShutdownUsesNodeLifecycle keeps resource shutdown behind node's
// endpoint shutdown and lifecycle ordering, rather than closing the DB first.
func TestBackendShutdownUsesNodeLifecycle(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	b := newTestBackend(t, stack, cfg)
	observed := make(chan error, 1)
	stack.RegisterLifecycle(&shutdownObserver{stop: func() error {
		_, err := qkcrawdb.ReadRootHeadBlockHash(b.db)
		observed <- err
		return nil
	}})
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	b.requestShutdown()
	closeNodeOnRequest(t, b)
	if err := <-observed; err != nil {
		t.Fatalf("backend resources closed before node lifecycle shutdown: %v", err)
	}
}

// TestBackendStartupAndReports covers construction without RPC traffic, startup,
// shard report persistence, and resource cleanup through the node lifecycle.
func TestBackendStartupAndReports(t *testing.T) {
	stack := newTestNode(t, "pebble")
	shard := new(testShard)
	cfg, slave := newTestConfig(t, shard)
	genesis, err := root.BuildRootGenesis(cfg.Genesis, cfg.ShardGeneses())
	if err != nil {
		t.Fatal(err)
	}
	b := newTestBackend(t, stack, cfg)
	if b.Ready() || b.RootChain().RootTip().Hash() != genesis.Hash() || b.Engine() == nil {
		t.Fatal("unexpected construction state")
	}
	if shard.inits.Load() != 0 || b.cluster.IsActive() {
		t.Fatal("constructor started business")
	}
	if protocols := b.Protocols(); len(protocols) != 1 || protocols[0].Name != "qkc" || protocols[0].Version != 1 {
		t.Fatal("unexpected P2P protocol registration")
	}
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	waitBackendReady(t, b)
	if !b.Ready() || shard.inits.Load() != 1 {
		t.Fatal("missing shard initialization")
	}
	if err := b.powMiner.StartLocalMining(); err == nil {
		t.Fatal("root miner accepted local mining with StartLocalMining disabled")
	}
	if stack.Server().DiscoveryV4() != nil || stack.Server().DiscoveryV5() != nil {
		t.Fatal("master started discovery despite NoDiscovery")
	}
	if err := stack.Start(); !errors.Is(err, node.ErrNodeRunning) {
		t.Fatalf("second Start: %v", err)
	}
	header := &coretypes.Header{
		Number: big.NewInt(1), Difficulty: new(big.Int), UncleHash: coretypes.EmptyUncleHash,
		Extra: (&coretypes.QKCExtra{ChainID: cfg.Genesis.Config.ChainIDs[0]}).Encode(),
	}
	for _, amount := range []uint64{0, 42, 42} {
		if err := slave.SendShardBlockHeaderToMaster(testContext(t), header, uint256.NewInt(amount)); err != nil {
			t.Fatal(err)
		}
		got, err := b.RootChain().GetShardBlockCoinbaseAmount(header.Hash())
		if err != nil || got == nil || got.Uint64() != amount {
			t.Fatalf("report did not reach RootChain: %v, %v", got, err)
		}
	}
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	if b.Ready() {
		t.Fatal("closed backend remained ready")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
		t.Fatal("database remained open")
	}
}

// TestBackendNodeCloseBeforeStart checks storage paths and that Node closes
// the database even when Backend.Start was never called.
func TestBackendNodeCloseBeforeStart(t *testing.T) {
	for _, engine := range []string{"pebble", "leveldb"} {
		t.Run(engine, func(t *testing.T) {
			stack := newTestNode(t, engine)
			shard := new(testShard)
			cfg, _ := newTestConfig(t, shard)
			seedRoot(t, stack, cfg)
			b := newTestBackend(t, stack, cfg)
			if _, err := b.db.Ancients(); err == nil {
				t.Fatal("root database has a chain freezer")
			}
			if got := rawdb.PreexistingDatabase(stack.ResolvePath("rootchaindata")); got != engine {
				t.Fatalf("database not stored in rootchaindata: got %q, want %q", got, engine)
			}
			if got := rawdb.PreexistingDatabase(stack.Config().DataDir); got != "" {
				t.Fatalf("database stored at DataDir root: %q", got)
			}
			if err := stack.Close(); err != nil {
				t.Fatal(err)
			}
			if b.Ready() || shard.inits.Load() != 0 {
				t.Fatal("unstarted backend performed initialization")
			}
			if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
				t.Fatal("node left database open")
			}
			if err := b.Stop(); err != nil {
				t.Fatal(err)
			}
			if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
				t.Fatal("database reopened during backend cleanup")
			}
		})
	}
}

// TestBackendStartFailureStopsResources checks rollback without cluster setup.
func TestBackendStartFailureStopsResources(t *testing.T) {
	for _, initialized := range []bool{false, true} {
		t.Run(map[bool]string{false: "missing initialization", true: "worker startup failure"}[initialized], func(t *testing.T) {
			stack := newTestNode(t, "pebble")
			cfg, _ := newTestConfig(t, new(testShard))
			b := newTestBackend(t, stack, cfg)
			if initialized {
				if err := initTestCluster(t, b); err != nil {
					t.Fatal(err)
				}
				b.synchronizer.Close()
			}
			if err := stack.Start(); err == nil {
				t.Fatal("startup accepted invalid backend state")
			}
			if b.ctx.Err() == nil || b.Ready() || b.cluster.IsActive() {
				t.Fatal("failed startup left backend work active")
			}
			if _, err := b.chain.GetRootTipWithLock(); err == nil {
				t.Fatal("failed startup left chain open")
			}
		})
	}
}

// TestBackendInitializationFailureReturnsToCreator checks startup failure cleanup
// and notification without closing the creator's node or database.
func TestBackendInitializationFailureReturnsToCreator(t *testing.T) {
	for _, stage := range []string{"checkpoint", "identity"} {
		t.Run(stage, func(t *testing.T) {
			stack := newTestNode(t, "pebble")
			shard := &testShard{init: func(*qkctypes.RootBlock) error { return errors.New("checkpoint rejected") }}
			cfg, _ := newTestConfig(t, shard)
			if stage == "identity" {
				cfg.Genesis.Config.ChainIDs[0] = big.NewInt(999)
				cfg.Slaves[0].Info.ChainID = cfg.Genesis.Config.ChainIDs[0]
				// Change genesis membership while the remote identity stays unchanged.
				cfg.Slaves[0].Genesis.Config.ChainID = big.NewInt(999)
				cfg.Slaves[0].Genesis.Config.QuarkChain.ChainIDs[0] = big.NewInt(999)
				extra, _ := coretypes.DecodeQKCExtra(cfg.Slaves[0].Genesis.ExtraData)
				extra.ChainID = big.NewInt(999)
				cfg.Slaves[0].Genesis.ExtraData = extra.Encode()
			}
			b := newTestBackend(t, stack, cfg)
			if err := initTestCluster(t, b); err == nil {
				t.Fatal("initialization failure was not returned")
			}
			if b.Ready() || b.cluster.IsActive() || shard.inits.Load() > 1 {
				t.Fatal("failed initialization stayed active or retried Init")
			}
			select {
			case <-b.Done():
			default:
				t.Fatal("initialization failure did not notify the creator")
			}
			if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err != nil {
				t.Fatal("initialization failure closed the node database", err)
			}
			// Before node.Start, the creator releases Backend before Node.
			if err := b.Stop(); err != nil {
				t.Fatal(err)
			}
			if err := stack.Close(); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// TestBackendInitClusterCancellationInterruptsCheckpoint checks that the startup
// context interrupts a pending RPC without waiting for the remote shard handler.
func TestBackendInitClusterCancellationInterruptsCheckpoint(t *testing.T) {
	stack := newTestNode(t, "pebble")
	entered, release := make(chan struct{}), make(chan struct{})
	var releaseOnce sync.Once
	cfg, _ := newTestConfig(t, &testShard{init: func(*qkctypes.RootBlock) error {
		close(entered)
		<-release
		return nil
	}})
	t.Cleanup(func() { releaseOnce.Do(func() { close(release) }) })
	b := newTestBackend(t, stack, cfg)
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	initialized := make(chan error, 1)
	go func() { initialized <- b.InitCluster(ctx) }()
	select {
	case <-entered:
	case <-testContext(t).Done():
		t.Fatal("checkpoint initialization did not begin")
	}
	cancel()
	select {
	case err := <-initialized:
		if !errors.Is(err, context.Canceled) {
			t.Fatalf("canceled initialization: %v", err)
		}
	case <-testContext(t).Done():
		t.Fatal("context cancellation did not interrupt checkpoint RPC")
	}
	if b.Ready() || b.cluster.IsActive() {
		t.Fatal("caller cancellation retained active work")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err != nil {
		t.Fatal("initialization cancellation closed the node database", err)
	}
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	releaseOnce.Do(func() { close(release) })
}

// TestBackendConstructionFailures checks that failed recovery releases the DB
// and leaves node registration untouched, allowing construction to be retried.
func TestBackendConstructionFailures(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	seed := cfg.Genesis
	cfg.Genesis = nil
	if _, err := New(stack, cfg, testDatabaseOptions()); err == nil {
		t.Fatalf("empty database: %v", err)
	}
	// Failure must close the database and leave node registration untouched.
	// Reopening, seeding and constructing on the same stack must work.
	cfg.Genesis = seed
	genesis := seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	if b.RootChain().RootTip().Hash() != genesis.Hash() {
		t.Fatal("head not recovered")
	}
	if err := startTestBackend(t, b); err != nil {
		t.Fatalf("failed constructor registered a broken lifecycle: %v", err)
	}
	waitBackendReady(t, b)
}

// TestBackendBecomesReadyAfterCheckpointInitialization checks that readiness is
// published only after the shard acknowledges its checkpoint.
func TestBackendBecomesReadyAfterCheckpointInitialization(t *testing.T) {
	stack := newTestNode(t, "pebble")
	entered, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	cfg, slave := newTestConfig(t, &testShard{init: func(*qkctypes.RootBlock) error {
		close(entered)
		<-release
		return nil
	}})
	t.Cleanup(func() { once.Do(func() { close(release) }) })
	b := newTestBackend(t, stack, cfg)
	ctx, cancel := context.WithCancel(testContext(t))
	defer cancel()
	initialized := make(chan error, 1)
	go func() { initialized <- b.InitCluster(ctx) }()
	select {
	case <-entered:
	case <-testContext(t).Done():
		t.Fatal("initialization did not begin")
	}
	// The report must reach the database while the checkpoint PONG is pending.
	header := cfg.Slaves[0].Genesis.ToBlock().Header()
	header.Number = big.NewInt(1)
	wantAmount := uint256.NewInt(42)
	if err := slave.SendShardBlockHeaderToMaster(testContext(t), header, wantAmount); err != nil {
		t.Fatalf("report before PONG: %v", err)
	}
	if amount, err := b.RootChain().GetShardBlockCoinbaseAmount(header.Hash()); err != nil || amount == nil || amount.Cmp(wantAmount) != 0 {
		t.Fatalf("report was not persisted before PONG: %v, %v", amount, err)
	}
	if b.Ready() {
		t.Fatal("ready before shard acknowledgment")
	}
	once.Do(func() { close(release) })
	if err := <-initialized; err != nil {
		t.Fatal(err)
	}
	cancel() // Successful initialization must detach from the startup context.
	select {
	case <-b.Done():
		t.Fatal("completed initialization retained the startup cancellation")
	default:
	}
	if !b.Ready() {
		t.Fatal("cluster not ready before node.Start")
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	waitBackendReady(t, b)
}

// startupGate holds Node between opening endpoints and starting Backend.
type startupGate struct {
	start func() error
}

func (g startupGate) Start() error { return g.start() }
func (startupGate) Stop() error    { return nil }

// TestBackendAcceptsPeerBeforeLifecycleStart verifies that the first connection
// can complete HELLO and a root query while Backend.Start has not yet run.
func TestBackendAcceptsPeerBeforeLifecycleStart(t *testing.T) {
	configure := func(cfg *node.Config) {
		cfg.P2P.NoDial = false
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
	}
	remoteStack := newTestNode(t, "pebble", configure)
	remoteCfg, _ := newTestConfig(t, new(testShard))
	remote := newTestBackend(t, remoteStack, remoteCfg)
	if err := startTestBackend(t, remote); err != nil {
		t.Fatal(err)
	}
	stack := newTestNode(t, "pebble", configure)
	entered, release := make(chan struct{}), make(chan struct{})
	releaseGate := sync.OnceFunc(func() { close(release) })
	defer releaseGate()
	stack.RegisterLifecycle(startupGate{start: func() error {
		close(entered)
		<-release
		return nil
	}})
	cfg, _ := newTestConfig(t, new(testShard))
	b := newTestBackend(t, stack, cfg)
	if err := initTestCluster(t, b); err != nil {
		t.Fatal(err)
	}
	started := make(chan error, 1)
	go func() { started <- stack.Start() }()
	ctx := testContext(t)
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("Node did not open endpoints")
	}
	id := stack.Server().Self().ID()
	peerID := binary.BigEndian.Uint64(id[len(id)-8:])
	remoteStack.Server().AddPeer(stack.Server().Self())
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		result, err := remote.p2pService.SendGetRootHeaders(ctx, peerID, common.Hash{}, big.NewInt(0), 1, 0, false)
		if err == nil {
			if len(result.Headers) != 1 || result.RootTip.Hash() != b.RootTip().Hash() {
				t.Fatal("incorrect root query before Backend.Start")
			}
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("initial peer connection failed before Backend.Start: %v", err)
		}
	}
	releaseGate()
	select {
	case err := <-started:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("Node startup did not finish")
	}
}

// TestBackendRelaysShardTransactions follows an announcement from one shard
// through both masters over devp2p and checks the transaction hash and source
// peer ID at the receiving shard. The eth backend tests cover admission and
// pool events separately.
func TestBackendRelaysShardTransactions(t *testing.T) {
	type announcement struct {
		source uint64
		txs    coretypes.Transactions
	}
	received := make(chan announcement, 1)
	configure := func(cfg *node.Config) {
		cfg.P2P.NoDial = false
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
	}
	start := func(shard *testShard) (*Backend, *slavenet.Service) {
		stack := newTestNode(t, "pebble", configure)
		cfg, slave := newTestConfig(t, shard)
		backend := newTestBackend(t, stack, cfg)
		if err := startTestBackend(t, backend); err != nil {
			t.Fatal(err)
		}
		return backend, slave
	}
	sender, slave := start(new(testShard))
	receiver, _ := start(&testShard{transactions: func(peerID uint64, txs coretypes.Transactions) error {
		received <- announcement{source: peerID, txs: txs}
		return nil
	}})
	sender.stack.Server().AddPeer(receiver.stack.Server().Self())

	ctx := testContext(t)
	id := receiver.stack.Server().Self().ID()
	receiverID := binary.BigEndian.Uint64(id[len(id)-8:])
	ticker := time.NewTicker(10 * time.Millisecond)
	defer ticker.Stop()
	for {
		_, err := sender.p2pService.SendGetRootHeaders(ctx, receiverID, common.Hash{}, big.NewInt(0), 1, 0, false)
		if err == nil {
			break
		}
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("peer connection not ready: %v", err)
		}
	}
	tx := coretypes.NewTx(&coretypes.LegacyTx{Gas: 21000})
	if err := slave.BroadcastTransactions(coretypes.Transactions{tx}); err != nil {
		t.Fatal(err)
	}
	id = sender.stack.Server().Self().ID()
	senderID := binary.BigEndian.Uint64(id[len(id)-8:])
	select {
	case event := <-received:
		if event.source != senderID || len(event.txs) != 1 || event.txs[0].Hash() != tx.Hash() {
			t.Fatalf("unexpected transaction announcement: %+v", event)
		}
	case <-ctx.Done():
		t.Fatal("transaction did not reach the remote shard")
	}
}

// cancelAtReadyContext snapshots Err before canceling, modeling cancellation
// immediately after InitCluster's final context check has observed success.
type cancelAtReadyContext struct {
	context.Context
	ready  func() bool
	cancel context.CancelFunc
	once   sync.Once
}

func (c *cancelAtReadyContext) Err() error {
	err := c.Context.Err()
	if err == nil && c.ready() {
		c.once.Do(c.cancel)
	}
	return err
}

func TestBackendInitClusterDetachesBeforeReturningSuccess(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	b := newTestBackend(t, stack, cfg)
	parent, cancel := context.WithCancel(testContext(t))
	defer cancel()
	ctx := &cancelAtReadyContext{Context: parent, ready: b.Ready, cancel: cancel}
	if err := b.InitCluster(ctx); err != nil {
		t.Fatal(err)
	}
	select {
	case <-b.Done():
		t.Fatal("successful initialization was canceled at its return boundary")
	case <-time.After(50 * time.Millisecond):
	}
	if !b.Ready() {
		t.Fatal("successful initialization did not retain readiness")
	}
}

// TestBackendEndpointFailureCleanup checks that Node closes its database on
// endpoint failure and explicit Backend.Stop releases pre-start cluster work.
func TestBackendEndpointFailureCleanup(t *testing.T) {
	occupied, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer occupied.Close()
	stack := newTestNode(t, "leveldb", func(cfg *node.Config) {
		cfg.HTTPHost = "127.0.0.1"
		cfg.HTTPPort = occupied.Addr().(*net.TCPAddr).Port
	})
	cfg, _ := newTestConfig(t, new(testShard))
	seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	if err := initTestCluster(t, b); err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err == nil {
		t.Fatal("endpoint startup unexpectedly succeeded")
	}
	// Known issue: endpoint startup failure closes the DB before the creator
	// can stop the pre-start cluster.
	if !b.cluster.IsActive() {
		t.Fatal("expected pre-start cluster awaiting creator cleanup")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
		t.Fatal("node left database open after endpoint failure")
	}
	if err := b.Stop(); err != nil {
		t.Fatal(err)
	}
	if b.cluster.IsActive() {
		t.Fatal("backend left cluster active")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
		t.Fatal("database reopened during backend cleanup")
	}
}

// TestBackendDisconnectRequestsShutdown checks that losing an initialized shard
// propagates through the shutdown callback and closes the node.
func TestBackendDisconnectRequestsShutdown(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, slave := newTestConfig(t, new(testShard))
	seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	waitBackendReady(t, b)
	if err := slave.Stop(); err != nil {
		t.Fatal(err)
	}
	closeNodeOnRequest(t, b)
	if b.Ready() {
		t.Fatal("disconnected backend remained ready")
	}
}

type failedReportDB struct{ ethdb.Database }

func (failedReportDB) Put([]byte, []byte) error { return errors.New("report storage failed") }

// TestBackendReportFailureClosesNode checks that a report storage failure closes
// the connection and node instead of returning a business error code.
func TestBackendReportFailureClosesNode(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, slave := newTestConfig(t, new(testShard))
	seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	b.chain.Close()
	chain, err := root.New(b.ctx, cfg.Genesis.Config, b.cluster, failedReportDB{b.db}, b.engine)
	if err != nil {
		t.Fatal(err)
	}
	b.chain = chain
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	waitBackendReady(t, b)
	header := &coretypes.Header{
		Number: big.NewInt(1), Difficulty: new(big.Int), UncleHash: coretypes.EmptyUncleHash,
		Extra: (&coretypes.QKCExtra{ChainID: cfg.Genesis.Config.ChainIDs[0]}).Encode(),
	}
	var remote *wire.RemoteError
	if err := slave.SendShardBlockHeaderToMaster(testContext(t), header, uint256.NewInt(1)); err == nil || errors.As(err, &remote) {
		t.Fatalf("expected connection failure, not a business error code: %v", err)
	}
	closeNodeOnRequest(t, b)
	if b.Ready() {
		t.Fatal("backend remained ready after report failure")
	}
}

type blockingReportDB struct {
	ethdb.Database
	entered chan struct{}
	release chan struct{}
	written atomic.Bool
}

func (db *blockingReportDB) Put(key, value []byte) error {
	close(db.entered)
	<-db.release
	err := db.Database.Put(key, value)
	db.written.Store(err == nil)
	return err
}

// TestBackendStopDrainsReportsBeforeClosingDatabase checks that normal Node
// shutdown drains admitted reports through Backend.Stop before closing its DB.
func TestBackendStopDrainsReportsBeforeClosingDatabase(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, slave := newTestConfig(t, new(testShard))
	seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	db := &blockingReportDB{Database: b.db, entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	t.Cleanup(func() { releaseOnce.Do(func() { close(db.release) }) })
	b.chain.Close()
	chain, err := root.New(b.ctx, cfg.Genesis.Config, b.cluster, db, b.engine)
	if err != nil {
		t.Fatal(err)
	}
	b.chain = chain
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	header := &coretypes.Header{
		Number: big.NewInt(1), Difficulty: new(big.Int), UncleHash: coretypes.EmptyUncleHash,
		Extra: (&coretypes.QKCExtra{ChainID: cfg.Genesis.Config.ChainIDs[0]}).Encode(),
	}
	reportDone := make(chan error, 1)
	go func() { reportDone <- slave.SendShardBlockHeaderToMaster(testContext(t), header, uint256.NewInt(1)) }()
	select {
	case <-db.entered:
	case <-testContext(t).Done():
		t.Fatal("report did not reach DB")
	}
	stopDone := make(chan error, 1)
	go func() { stopDone <- stack.Close() }()
	select {
	case <-b.ctx.Done():
	case <-testContext(t).Done():
		t.Fatal("Stop did not cancel backend")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err != nil {
		t.Fatalf("database closed while report was writing: %v", err)
	}
	select {
	case err := <-stopDone:
		t.Fatalf("Stop returned before report drained: %v", err)
	case <-time.After(50 * time.Millisecond):
		// Keep the write blocked while network teardown reaches handler draining.
	}
	releaseOnce.Do(func() { close(db.release) })
	select {
	case err := <-stopDone:
		if err != nil || !db.written.Load() {
			t.Fatalf("report did not finish before shutdown: %v", err)
		}
	case <-testContext(t).Done():
		t.Fatal("report handler was not drained")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err == nil {
		t.Fatal("node left database open after drain")
	}
	select {
	case <-reportDone:
	case <-testContext(t).Done():
		t.Fatal("report caller remained blocked")
	}
}

// A restart may omit the root seed but must preserve an advanced persisted head.
func TestBackendRestartWithoutRootGenesis(t *testing.T) {
	for _, dbEngine := range []string{"pebble", "leveldb"} {
		t.Run(dbEngine, func(t *testing.T) {
			stack := newTestNode(t, dbEngine)
			cfg, _ := newTestConfig(t, new(testShard))
			genesis := seedRoot(t, stack, cfg)
			db, err := stack.OpenDatabaseWithOptions("rootchaindata", testDatabaseOptions())
			if err != nil {
				t.Fatal(err)
			}
			head := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
				Number: 1, ParentHash: genesis.Hash(), Time: 2,
				Difficulty: *uint256.NewInt(100), TotalDifficulty: *uint256.NewInt(200),
			}, nil, nil)
			confirmed, err := qkcrawdb.ReadRootConfirmedShardBlocks(db, genesis.Hash())
			if err != nil {
				t.Fatal(err)
			}
			qkcrawdb.WriteRootBlock(db, head)
			for _, err := range []error{
				qkcrawdb.WriteRootCanonicalHash(db, head.Hash(), 1),
				qkcrawdb.WriteRootHeadBlockHash(db, head.Hash()),
				qkcrawdb.WriteRootConfirmedShardBlocks(db, head.Hash(), confirmed),
				db.Close(),
			} {
				if err != nil {
					t.Fatal(err)
				}
			}
			cfg.Genesis = nil
			b := newTestBackend(t, stack, cfg)
			if got := b.RootChain().RootTip().Hash(); got != head.Hash() {
				t.Fatalf("recovered tip %s, want %s", got, head.Hash())
			}
			if err := startTestBackend(t, b); err != nil {
				t.Fatal(err)
			}
			waitBackendReady(t, b)
		})
	}
}

func TestStartLocalMiningRejectsStoredEthashRoot(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	cfg.Genesis.Config.ConsensusType = params.ConsensusEthash
	seedRoot(t, stack, cfg)
	cfg.Genesis = nil
	cfg.Node.StartLocalMining = true
	if _, err := New(stack, cfg, testDatabaseOptions()); err == nil || !strings.Contains(err.Error(), "StartLocalMining requires POW_SIMULATE") {
		t.Fatalf("opening an Ethash root with StartLocalMining: %v", err)
	}
}

func TestBackendRejectsGenesisMismatch(t *testing.T) {
	for _, mismatch := range []string{"root block", "root rules", "shard genesis"} {
		t.Run(mismatch, func(t *testing.T) {
			stack := newTestNode(t, "pebble")
			shard := new(testShard)
			cfg, _ := newTestConfig(t, shard)
			genesis := seedRoot(t, stack, cfg)
			var restore func()
			switch mismatch {
			case "root block":
				cfg.Genesis.Timestamp++
				restore = func() { cfg.Genesis.Timestamp-- }
			case "root rules":
				cfg.Genesis.Config.PoSW.AdjustmentFactor++
				restore = func() { cfg.Genesis.Config.PoSW.AdjustmentFactor-- }
			case "shard genesis":
				cfg.Genesis = nil
				cfg.Slaves[0].Genesis.Coinbase = common.Address{1}
				restore = func() { cfg.Slaves[0].Genesis.Coinbase = common.Address{} }
			}
			if b, err := New(stack, cfg, testDatabaseOptions()); err == nil || b != nil {
				t.Fatalf("accepted %s mismatch: %v", mismatch, err)
			}
			if shard.inits.Load() != 0 {
				t.Fatal("failed constructor initialized shards")
			}
			restore()
			// Reopening proves failed construction released its database and
			// did not register a lifecycle or change the persisted head.
			b := newTestBackend(t, stack, cfg)
			if b.RootChain().RootTip().Hash() != genesis.Hash() {
				t.Fatal("failed constructor changed persisted head")
			}
			if err := startTestBackend(t, b); err != nil {
				t.Fatal(err)
			}
			waitBackendReady(t, b)
		})
	}
}

func TestBackendInitClusterCancelsDialRetries(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, slave := newTestConfig(t, new(testShard))
	if err := slave.Stop(); err != nil {
		t.Fatal(err)
	}
	b := newTestBackend(t, stack, cfg)
	ctx, cancel := context.WithTimeout(testContext(t), 50*time.Millisecond)
	defer cancel()
	if err := b.InitCluster(ctx); !errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("dial retry cancellation: %v", err)
	}
	if b.Ready() || b.cluster.IsActive() {
		t.Fatal("canceled startup retained active work")
	}
	if _, err := qkcrawdb.ReadRootHeadBlockHash(b.db); err != nil {
		t.Fatal("canceled startup closed the database", err)
	}
}

// Override only the startup RPC that fails; retain real cluster connections.
type failingInitializationClient struct {
	root.ClusterClient
	pingErr   error
	replayErr error
}

func (c failingInitializationClient) Ping(ctx context.Context, block *qkctypes.RootBlock) error {
	if c.pingErr != nil {
		return c.pingErr
	}
	return c.ClusterClient.Ping(ctx, block)
}

func (c failingInitializationClient) BroadcastRootBlock(ctx context.Context, block *qkctypes.RootBlock) error {
	if c.replayErr != nil {
		return c.replayErr
	}
	return c.ClusterClient.BroadcastRootBlock(ctx, block)
}

func TestBackendInitClusterReturnsFailure(t *testing.T) {
	for _, stage := range []string{"checkpoint timeout", "replay timeout", "checkpoint rejection", "checkpoint canceled"} {
		t.Run(stage, func(t *testing.T) {
			stack := newTestNode(t, "pebble")
			cfg, _ := newTestConfig(t, new(testShard))
			b := newTestBackend(t, stack, cfg)
			client := failingInitializationClient{ClusterClient: b.cluster}
			failure := context.DeadlineExceeded
			if stage == "checkpoint rejection" {
				failure = errors.New("checkpoint rejected")
			}
			if stage == "checkpoint canceled" {
				failure = context.Canceled
			}
			if stage == "replay timeout" {
				pending := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
					Number: 1, ParentHash: b.chain.RootTip().Hash(), Time: 2,
					Difficulty: *uint256.NewInt(100), TotalDifficulty: *uint256.NewInt(200),
				}, nil, nil)
				if err := qkcrawdb.WriteRootBlockWithError(b.db, pending); err != nil {
					t.Fatal(err)
				}
				if err := qkcrawdb.WriteRootCommittingHash(b.db, pending.Hash()); err != nil {
					t.Fatal(err)
				}
				client.replayErr = failure
			} else {
				client.pingErr = failure
			}
			chain, err := root.New(b.ctx, cfg.Genesis.Config, client, b.db, b.engine)
			if err != nil {
				t.Fatal(err)
			}
			b.chain.Close()
			b.chain = chain
			if err := initTestCluster(t, b); !errors.Is(err, failure) {
				t.Fatalf("initialization error: %v, want %v", err, failure)
			}
			for range 2 {
				if err := b.Stop(); err != nil {
					t.Fatal(err)
				}
				if b.Ready() || b.cluster.IsActive() {
					t.Fatal("failed initialization remained active after stop")
				}
			}
		})
	}
}

type observingPeerBackend struct {
	*Backend
	ctx  context.Context
	tips chan *qkctypes.RootBlockHeader
}

func (backend *observingPeerBackend) HandleNewTip(peerID uint64, tip *qkctypes.RootBlockHeader) error {
	select {
	case backend.tips <- tip:
		return nil
	case <-backend.ctx.Done():
		return backend.ctx.Err()
	}
}

func TestBackendP2PDiscoveryOverGeth(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	bootstrap := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery = false
		cfg.P2P.DiscoveryV5 = true
		cfg.P2P.DiscAddr = "127.0.0.1:0"
	})
	if err := bootstrap.Start(); err != nil {
		t.Fatal(err)
	}
	seed := bootstrap.Server().Self()
	stack := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery, cfg.P2P.NoDial = false, false
		cfg.P2P.DiscoveryV4, cfg.P2P.DiscoveryV5 = true, false
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.DiscAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
		cfg.P2P.BootstrapNodesV5 = []*enode.Node{seed}
	})
	cfg, _ := newTestConfig(t, new(testShard))
	cfg.NetworkID = 42
	backend := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, backend); err != nil {
		t.Fatal(err)
	}
	if stack.Server().DiscoveryV4() != nil || stack.Server().DiscoveryV5() == nil {
		t.Fatal("master must use discv5 regardless of the configured discovery versions")
	}
	waitBackendReady(t, backend)
	var advertised struct {
		NetworkID   uint64
		GenesisHash common.Hash
	}
	if err := stack.Server().Self().Load(enr.WithEntry("qkc", &advertised)); err != nil || advertised.NetworkID != cfg.NetworkID || advertised.GenesisHash != backend.RootTip().Hash() {
		t.Fatalf("unexpected QKC ENR entry: %+v, error %v", advertised, err)
	}

	remote := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery = false
		cfg.P2P.DiscoveryV5 = true
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.DiscAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
		cfg.P2P.BootstrapNodesV5 = []*enode.Node{seed}
	})
	observer := &observingPeerBackend{Backend: backend, ctx: ctx, tips: make(chan *qkctypes.RootBlockHeader, 16)}
	p2pService, err := p2pnet.NewService(p2pnet.ServiceConfig{NetworkID: cfg.NetworkID, GenesisHash: advertised.GenesisHash}, observer)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p2pService.Close() })
	protocols := p2pService.Protocols()
	protocols[0].Attributes = []enr.Entry{enr.WithEntry("qkc", advertised)}
	remote.RegisterProtocols(protocols)
	if err := remote.Start(); err != nil {
		t.Fatal(err)
	}
	// Look up the inbound-only peer by ID so dialing doesn't depend on random FINDNODE distances.
	ticker := time.NewTicker(100 * time.Millisecond)
	defer ticker.Stop()
	for stack.Server().DiscoveryV5().ResolveNodeId(remote.Server().Self().ID()) == nil {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("master did not discover remote through bootstrap: %v", ctx.Err())
		}
	}
	select {
	case tip := <-observer.tips:
		if tip.Hash() != backend.RootTip().Hash() {
			t.Fatal("discovered master advertised the wrong root tip")
		}
	case <-ctx.Done():
		t.Fatalf("master did not connect through discv5: %v", ctx.Err())
	}

	tip := qkctypes.CopyRootBlockHeader(backend.RootTip())
	tip.Number++
	tip.TotalDifficulty.Add(&tip.TotalDifficulty, &tip.Difficulty)
	ticker.Reset(20 * time.Millisecond)
broadcast:
	for {
		if err := backend.p2pService.BroadcastNewTip(tip); err != nil {
			t.Fatal(err)
		}
		select {
		case received := <-observer.tips:
			if received.Hash() != tip.Hash() {
				t.Fatal("peer received the wrong broadcast tip")
			}
			break broadcast
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("master did not broadcast to the discovered peer: %v", ctx.Err())
		}
	}
	if err := p2pService.Close(); err != nil {
		t.Fatal(err)
	}
	for stack.Server().PeerCount() != 0 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("master did not remove the disconnected peer")
		}
	}
	if !backend.Ready() || !backend.cluster.IsActive() {
		t.Fatal("peer disconnection stopped the cluster")
	}
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	if err := backend.p2pService.BroadcastNewTip(tip); err == nil {
		t.Fatal("master left the peer service open after stopping")
	}
}
