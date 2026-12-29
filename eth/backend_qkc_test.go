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

package eth

import (
	"context"
	"errors"
	"maps"
	"math/big"
	"slices"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/triedb"
	"github.com/ethereum/go-ethereum/triedb/pathdb"
	"github.com/holiman/uint256"
)

func qkcBackendConfig() ethconfig.Config {
	config := ethconfig.Defaults
	chainConfig := params.NewTestQuarkChainConfig(10001)
	alloc := core.SystemContractAllocs()
	maps.Copy(alloc, core.PoSWStakingContractAllocs(chainConfig))
	alloc[address] = types.Account{Balance: new(big.Int).Set(funds)}
	config.Genesis = &core.Genesis{
		Config: chainConfig, Alloc: alloc, GasLimit: 12_000_000,
		Difficulty: new(big.Int), Mixhash: common.BigToHash(common.Big1),
	}
	config.Genesis.ExtraData = (&types.QKCExtra{
		ChainID: chainConfig.ChainID, Cursor: types.XShardCursor{RootBlockHeight: 1},
		XShardGasLimit: config.Genesis.GasLimit / params.XShardGasLimitDivisor,
	}).Encode()
	config.StateScheme, config.SyncMode = rawdb.HashScheme, ethconfig.FullSync
	config.DatabaseCache, config.DatabaseHandles = 16, 16
	config.TrieCleanCache, config.TrieDirtyCache, config.SnapshotCache = 16, 16, 0
	config.TxPool.Journal = ""
	config.Miner.PendingFeeRecipient = common.Address{0xaa}
	return config
}

func qkcBackendNode(t *testing.T, datadir string) *node.Node {
	t.Helper()
	if datadir == "" {
		datadir = t.TempDir()
	}
	stack, err := node.New(&node.Config{
		Name: "qkc-backend-test", DataDir: datadir,
		P2P: p2p.Config{NoDiscovery: true, NoDial: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stack.Close() })
	return stack
}

var errMockClusterNoPeers = errors.New("mock cluster has no peers")

// mockClusterClient acknowledges shard headers without a master connection.
type mockClusterClient struct {
	testutil.SlaveClientAdapter
	Backend slavenet.SlaveBackend
}

func (*mockClusterClient) Start() error     { return nil }
func (*mockClusterClient) Stop() error      { return nil }
func (*mockClusterClient) ClosePeer(uint64) {}
func (*mockClusterClient) SendGetShardHeaders(context.Context, uint64, common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
	return nil, errMockClusterNoPeers
}
func (*mockClusterClient) SendGetShardBlocks(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
	return nil, errMockClusterNoPeers
}
func (*mockClusterClient) BroadcastNewTip(*qkctypes.RootBlockHeader, *types.Header) error {
	return nil
}
func (*mockClusterClient) SendShardBlockHeaderToMaster(context.Context, *types.Header, *uint256.Int) error {
	return nil
}

func startQKCBackend(t *testing.T, stack *node.Node, config *ethconfig.Config) *Ethereum {
	t.Helper()
	prepareQKCGenesis(t, stack, config)
	privateHost := stack.Config().PrivateHost
	backend, err := newBackend(stack, config, func(_ slavenet.ServiceConfig, backend slavenet.SlaveBackend) (clusterClient, error) {
		return &mockClusterClient{Backend: backend}, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if stack.Config().PrivateHost != privateHost {
		t.Fatal("mock backend changed the private host")
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	if backend.isQKC() {
		if client, ok := backend.clusterClient.(*mockClusterClient); !ok || client.Backend != backend {
			t.Fatal("cluster client is not bound to the Ethereum backend")
		}
	}
	return backend
}

// Initialize genesis as the deployment setup does, before Ethereum opens its DB.
func prepareQKCGenesis(t *testing.T, stack *node.Node, config *ethconfig.Config) {
	t.Helper()
	if config.Genesis == nil {
		return
	}
	db, err := stack.OpenDatabaseWithOptions("chaindata", node.DatabaseOptions{Cache: 16, Handles: 16})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	if rawdb.ReadCanonicalHash(db, 0) != (common.Hash{}) {
		return
	}
	trieConfig := triedb.HashDefaults
	if config.StateScheme == rawdb.PathScheme {
		trieConfig = &triedb.Config{PathDB: pathdb.Defaults}
	}
	tdb := triedb.NewDatabase(db, trieConfig)
	defer tdb.Close()
	if _, err := config.Genesis.Commit(db, tdb, nil); err != nil {
		t.Fatal(err)
	}
}

func initQKCBackend(t *testing.T, backend *Ethereum) *qkctypes.RootBlock {
	t.Helper()
	root := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
		Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1),
	}, qkctypes.ShardBlockHeaders{backend.BlockChain().Genesis().Header()}, nil)
	if err := backend.Init(root); err != nil {
		t.Fatal(err)
	}
	return root
}

// Build a transaction from Ethereum's public pool to check that ShardChain uses
// the same chain, PoSW engine and builder. Starting Node must not fake master Init.
func TestQKCBackendIntegration(t *testing.T) {
	for _, scheme := range []string{rawdb.HashScheme, rawdb.PathScheme} {
		t.Run(scheme, func(t *testing.T) {
			config := qkcBackendConfig()
			config.StateScheme = scheme
			stack := qkcBackendNode(t, "")
			backend := startQKCBackend(t, stack, &config)
			if _, ok := backend.Engine().(*posw.PoSW); !ok || backend.BlockChain().Engine() != backend.Engine() {
				t.Fatal("BlockChain must use the Ethereum-owned PoSW engine")
			}
			if backend.Shard().CurrentBlock() != backend.BlockChain().CurrentBlock() {
				t.Fatal("Shard uses a different BlockChain")
			}
			if backend.Shard().RootTip() != (common.Hash{}) {
				t.Fatal("mock service initialized the shard")
			}
			if _, err := backend.PoWMiner().GetWork(context.Background(), address); !errors.Is(err, shard.ErrRootChainUninitialized) {
				t.Fatalf("work before Init: %v", err)
			}
			if len(backend.Protocols()) != 0 || backend.BlobTxPool() != nil || backend.BlobCache() != nil {
				t.Fatal("native network protocols and blob pool must be disabled")
			}
			if backend.Downloader() == nil || backend.BlobFetcher() == nil {
				t.Fatal("existing handler components must remain available")
			}
			backend.APIBackend.SyncProgress(context.Background())
			if err := backend.APIBackend.SetHead(0); err == nil {
				t.Fatal("debug_setHead must not bypass ShardChain")
			}
			client := stack.Attach()
			defer client.Close()
			var chainID hexutil.Big
			if err := client.Call(&chainID, "eth_chainId"); err != nil || (*big.Int)(&chainID).Cmp(config.Genesis.Config.ChainID) != 0 {
				t.Fatalf("existing eth API: chain ID %v, error %v", chainID, err)
			}
			var tip hexutil.Uint64
			if err := client.Call(&tip, "eth_maxPriorityFeePerGas"); err != nil || tip != 1_000_000 {
				t.Fatalf("suggested priority fee = %d wei, want 1000000 wei, error %v", tip, err)
			}
			initQKCBackend(t, backend)
			// The default miner must include a 1 wei tip even though the RPC suggests more.
			tx := types.MustSignNewTx(key, types.LatestSigner(config.Genesis.Config), &types.DynamicFeeTx{
				Gas: params.TxGas, GasFeeCap: big.NewInt(2 * params.InitialBaseFee), GasTipCap: big.NewInt(1),
				To: &address, Value: big.NewInt(1),
			})
			if err := backend.TxPool().Add([]*types.Transaction{tx}, true)[0]; err != nil {
				t.Fatal(err)
			}
			block, _, err := backend.Shard().CreateBlockToMine(context.Background(), config.Miner.PendingFeeRecipient)
			if err != nil {
				t.Fatal(err)
			}
			if len(block.Transactions()) != 1 || block.Transactions()[0].Hash() != tx.Hash() {
				t.Fatal("expected the default miner to include the pool transaction with a 1 wei tip")
			}
			if err := client.Call(nil, "miner_setGasPrice", hexutil.Uint64(1)); err != nil {
				t.Fatalf("existing MinerAPI: %v", err)
			}
		})
	}
}

func TestQKCPendingRPC(t *testing.T) {
	config := qkcBackendConfig()
	recipient := common.Address{0xbb}
	// PUSH1 0, PUSH1 0, LOG0 emits one empty event when the transfer arrives.
	config.Genesis.Alloc[recipient] = types.Account{Balance: new(big.Int), Code: common.FromHex("0x60006000a0")}
	stack := qkcBackendNode(t, "")
	backend := startQKCBackend(t, stack, &config)
	client := stack.Attach()
	defer client.Close()

	if err := client.Call(nil, "eth_getBlockByNumber", "pending", false); err == nil {
		t.Fatal("pending block available before shard initialization")
	}
	root := initQKCBackend(t, backend)
	tx := types.MustSignNewTx(key, types.LatestSigner(config.Genesis.Config), &types.LegacyTx{
		Gas: 30_000, GasPrice: big.NewInt(2 * params.InitialBaseFee), To: &recipient, Value: big.NewInt(1),
	})
	if err := backend.TxPool().Add([]*types.Transaction{tx}, true)[0]; err != nil {
		t.Fatal(err)
	}
	checkPending := func(root *qkctypes.RootBlock, wantTxs int, wantBalance hexutil.Uint64) {
		t.Helper()
		var block struct {
			Number       hexutil.Uint64
			ParentHash   common.Hash
			ExtraData    hexutil.Bytes
			Transactions []common.Hash
		}
		if err := client.Call(&block, "eth_getBlockByNumber", "pending", false); err != nil {
			t.Fatal(err)
		}
		if block.Number != 1 || block.ParentHash != backend.BlockChain().Genesis().Hash() {
			t.Fatalf("pending block #%d has parent %s, want a child of shard genesis", block.Number, block.ParentHash)
		}
		extra, err := types.DecodeQKCExtra(block.ExtraData)
		if err != nil || extra.ChainID.Cmp(config.Genesis.Config.ChainID) != 0 || extra.PrevRootBlock != root.Hash() {
			t.Fatalf("pending extra data for root %s: %+v, %v", root.Hash(), extra, err)
		}
		if len(block.Transactions) != wantTxs || block.Transactions[wantTxs-1] != tx.Hash() {
			t.Fatalf("pending transactions %v, want %d ending with %s", block.Transactions, wantTxs, tx.Hash())
		}
		var balance hexutil.Uint64
		if err := client.Call(&balance, "eth_getBalance", recipient, "pending"); err != nil || balance != wantBalance {
			t.Fatalf("pending balance %d, want %d, error %v", balance, wantBalance, err)
		}
		if err := client.Call(&balance, "eth_getBalance", recipient, "latest"); err != nil || balance != 0 {
			t.Fatalf("latest balance %d, want 0, error %v", balance, err)
		}
	}
	checkPending(root, 1, 1)
	var gas hexutil.Uint64
	if err := client.Call(&gas, "eth_estimateGas", map[string]any{"to": address}, "pending"); err != nil || uint64(gas) != params.TxGas {
		t.Fatalf("pending gas estimate %d, want %d, error %v", gas, params.TxGas, err)
	}

	// Only the root tip changes. This shard pays the new root's 1 wei reward
	// before the pool transfer, so the cached pending block must be rebuilt.
	next := root.Header().CreateBlockToAppend(nil, nil, nil, nil, nil).Finalize(uint256.NewInt(1), &recipient)
	if switched, err := backend.AddRootBlock(next); err != nil || !switched {
		t.Fatalf("root tip update: switched %t, error %v", switched, err)
	}
	checkPending(next, 2, 2)
	var receipts types.Receipts
	if err := client.Call(&receipts, "eth_getBlockReceipts", "pending"); err != nil {
		t.Fatal(err)
	}
	if len(receipts) != 2 || receipts[1].TxHash != tx.Hash() {
		t.Fatalf("pending receipts %v, want root reward followed by %s", receipts, tx.Hash())
	}
	receipt := receipts[1]
	if receipt.EffectiveGasPrice == nil || receipt.EffectiveGasPrice.Cmp(tx.GasPrice()) != 0 {
		t.Errorf("pending effective gas price %v, want %v", receipt.EffectiveGasPrice, tx.GasPrice())
	}
	if len(receipt.Logs) != 1 {
		t.Fatalf("pending transfer emitted %d logs, want 1", len(receipt.Logs))
	}
	if got := receipt.Logs[0].BlockHash; got != receipt.BlockHash {
		t.Errorf("pending log block hash %s, want receipt block hash %s", got, receipt.BlockHash)
	}
}

// TestQKCBackendTransactionPoolEvents checks that accepted peer transactions
// and local submissions publish pool events, and that rejected and duplicate
// transactions produce no additional events.
func TestQKCBackendTransactionPoolEvents(t *testing.T) {
	config := qkcBackendConfig()
	backend := startQKCBackend(t, qkcBackendNode(t, ""), &config)
	initQKCBackend(t, backend)
	events := make(chan core.NewTxsEvent, 4)
	sub := backend.TxPool().SubscribeTransactions(events, false)
	defer sub.Unsubscribe()

	signer := types.LatestSigner(config.Genesis.Config)
	signed := func(nonce uint64) *types.Transaction {
		return types.MustSignNewTx(key, signer, &types.LegacyTx{
			Nonce: nonce, Gas: params.TxGas, GasPrice: big.NewInt(2 * params.InitialBaseFee), To: &address,
		})
	}
	remote, local := signed(0), signed(1)
	rejected := types.NewTx(&types.LegacyTx{Gas: params.TxGas})
	if err := backend.HandleNewTransactions(7, types.Transactions{rejected, remote}); err != nil {
		t.Fatal(err)
	}
	expectEvent := func(tx *types.Transaction) {
		t.Helper()
		select {
		case event := <-events:
			txs := event.Txs
			if len(txs) != 1 || txs[0].Hash() != tx.Hash() {
				t.Fatalf("unexpected transactions in pool event: %v", txs)
			}
		case <-time.After(5 * time.Second):
			t.Fatalf("pool did not publish transaction %s", tx.Hash())
		}
	}
	expectEvent(remote)
	if !backend.TxPool().Has(remote.Hash()) || backend.TxPool().Has(rejected.Hash()) {
		t.Fatal("pool accepted the wrong transactions")
	}
	if err := backend.HandleNewTransactions(7, types.Transactions{remote}); err != nil {
		t.Fatal(err)
	}
	if err := backend.APIBackend.SendTx(t.Context(), local); err != nil {
		t.Fatal(err)
	}
	expectEvent(local)
}

// An accepted genesis checkpoint starts shard synchronization and dev mining.
func TestQKCBackendSimulatedMining(t *testing.T) {
	// Initialize the process-wide sender workers outside the test clock.
	core.SenderCacher()
	synctest.Test(t, testQKCBackendSimulatedMining)
}

func testQKCBackendSimulatedMining(t *testing.T) {
	// Let the discovery database drain its LevelDB pool after the node closes.
	t.Cleanup(func() { time.Sleep(time.Second) })
	config := qkcBackendConfig()
	config.Genesis.Config.QuarkChain.ConsensusType = params.ConsensusSimulate
	coinbase := common.Address{0x42}
	stack, err := node.New(&node.Config{
		Name: "qkc-backend-test", StartLocalMining: true, CoinbaseAddress: coinbase,
		P2P: p2p.Config{NoDiscovery: true, NoDial: true},
	})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { stack.Close() })
	backend := startQKCBackend(t, stack, &config)
	pow, ok := backend.Engine().(*posw.PoSW)
	if !ok || !pow.IsSimulate() {
		t.Fatalf("consensus engine %T, want simulated PoSW", backend.Engine())
	}
	chain := backend.BlockChain()
	if chain.Engine() != pow {
		t.Fatal("BlockChain must use the Ethereum-owned PoSW engine")
	}
	if err := backend.Init(nil); !errors.Is(err, shard.ErrUnknownRootBlock) {
		t.Fatalf("invalid initial checkpoint: %v", err)
	}
	root := initQKCBackend(t, backend)
	const miningTimeout = 2 * time.Minute
	for deadline := time.Now().Add(miningTimeout); chain.CurrentBlock().Number.Uint64() < 3; {
		if time.Now().After(deadline) {
			t.Fatalf("head #%d did not reach #3", chain.CurrentBlock().Number)
		}
		time.Sleep(time.Second)
	}
	backend.PoWMiner().StopLocalMining()
	// The synchronizer must consume peer targets even when local mining is enabled.
	// The mock client fails downloads, so processing this target cannot import a block.
	target, _, err := backend.Shard().CreateBlockToMine(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	if err := backend.HandleNewTip(42, root.Header(), target.Header()); err != nil {
		t.Fatal(err)
	}
	synctest.Wait()
	if backend.IsSyncing() {
		t.Fatal("local mining left the shard synchronizer's queue unprocessed")
	}
	head := chain.CurrentBlock()
	parent := chain.Genesis()
	for n := uint64(1); n <= head.Number.Uint64(); n++ {
		block := chain.GetBlockByNumber(n)
		if block == nil || block.NumberU64() != n || block.ParentHash() != parent.Hash() {
			t.Fatalf("block #%d does not extend the canonical chain", n)
		}
		if block.Coinbase() != coinbase || block.Time() <= parent.Time() || block.Time() > uint64(time.Now().Unix()) {
			t.Fatalf("unexpected block #%d: coinbase %x, time %d after %d", n, block.Coinbase(), block.Time(), parent.Time())
		}
		if err := pow.VerifyHeader(chain, block.Header()); err != nil {
			t.Fatalf("block #%d header verification: %v", n, err)
		}
		if err := pow.VerifySeal(chain, block.Header()); err != nil {
			t.Fatalf("block #%d seal verification: %v", n, err)
		}
		if committed, err := qkcrawdb.IsShardBlockCommitted(backend.ChainDb(), block.Hash()); err != nil || !committed {
			t.Fatalf("block #%d delivery not committed: %v", n, err)
		}
		parent = block
	}
	if head.Hash() != parent.Hash() {
		t.Fatal("head is not the last validated block")
	}
	t.Logf("Validated %d consecutive canonical blocks with simulated consensus and committed delivery", head.Number.Uint64())
}

type qkcWaitingSearch struct {
	started, cancelled, release chan struct{}
}

func (s *qkcWaitingSearch) Search(ctx context.Context, _ *mining.MiningWork) (types.BlockNonce, common.Hash, bool) {
	close(s.started)
	<-ctx.Done()
	close(s.cancelled)
	<-s.release
	return types.BlockNonce{}, common.Hash{}, false
}

// A cancelled search can still be releasing resources. Node shutdown must wait
// for that real mining task to return before closing its shared database.
func TestQKCBackendStopWaitsForMining(t *testing.T) {
	config := qkcBackendConfig()
	config.Genesis.Config.QuarkChain.ConsensusType = params.ConsensusSimulate
	stack := qkcBackendNode(t, "")
	backend := startQKCBackend(t, stack, &config)
	initQKCBackend(t, backend)
	search := &qkcWaitingSearch{make(chan struct{}), make(chan struct{}), make(chan struct{})}
	release := sync.OnceFunc(func() { close(search.release) })
	defer release()
	if err := backend.PoWMiner().StartLocalMining(); err == nil {
		t.Fatal("simulated consensus enabled local mining without opting in")
	}
	// The default miner is idle; construct the test miner with its searcher.
	backend.powMiner = mining.NewPoWMiner(backend.Shard(), mining.PoWMinerConfig{
		Coinbase: config.Miner.PendingFeeRecipient, Search: search,
	})
	if err := backend.PoWMiner().StartLocalMining(); err != nil {
		t.Fatal(err)
	}
	select {
	case <-search.started:
	case <-time.After(5 * time.Second):
		t.Fatal("local mining did not start")
	}
	stopped := make(chan error, 1)
	go func() { stopped <- stack.Close() }()
	select {
	case <-search.cancelled:
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not cancel mining")
	}
	if err := backend.ChainDb().Put([]byte("in-flight"), []byte{1}); err != nil {
		t.Fatalf("database closed before mining returned: %v", err)
	}
	select {
	case err := <-stopped:
		t.Fatalf("shutdown returned before mining completed: %v", err)
	default:
	}
	release()
	select {
	case err := <-stopped:
		if err != nil {
			t.Fatal(err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("shutdown did not finish")
	}
}

// Restart without a genesis file must create PoSW from the persisted genesis,
// while master still supplies Init explicitly.
func TestQKCBackendRestart(t *testing.T) {
	config := qkcBackendConfig()
	datadir := t.TempDir()
	stack := qkcBackendNode(t, datadir)
	root := initQKCBackend(t, startQKCBackend(t, stack, &config))
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	config.Genesis = nil
	backend := startQKCBackend(t, qkcBackendNode(t, datadir), &config)
	if backend.Shard().RootTip() != (common.Hash{}) {
		t.Fatal("restart bypassed explicit Init")
	}
	if err := backend.Init(root); err != nil {
		t.Fatal(err)
	}
}

// QKC forces full sync even when the chain config is loaded only from DB.
func TestQKCBackendSyncMode(t *testing.T) {
	for _, restart := range []bool{false, true} {
		name := "snap sync"
		if restart {
			name = "snap sync without genesis file"
		}
		t.Run(name, func(t *testing.T) {
			config := qkcBackendConfig()
			stack := qkcBackendNode(t, t.TempDir())
			config.SyncMode = ethconfig.SnapSync
			if restart {
				prepareQKCGenesis(t, stack, &config)
				config.Genesis = nil
			}
			backend := startQKCBackend(t, stack, &config)
			if config.SyncMode != ethconfig.FullSync || backend.Downloader().ConfigSyncMode() != ethconfig.FullSync {
				t.Fatal("QKC did not force full sync")
			}
		})
	}
}

// Startup errors are returned to cmd/geth, which exits rather than retrying New.
func TestQKCBackendConstructionErrors(t *testing.T) {
	t.Run("invalid genesis", func(t *testing.T) {
		config := qkcBackendConfig()
		config.Genesis.ExtraData = []byte{0}
		stack := qkcBackendNode(t, t.TempDir())
		if backend, err := New(stack, &config); err == nil || backend != nil {
			t.Fatalf("invalid genesis accepted: %v", err)
		}
	})
	t.Run("invalid tracer", func(t *testing.T) {
		config := qkcBackendConfig()
		stack := qkcBackendNode(t, t.TempDir())
		prepareQKCGenesis(t, stack, &config)
		config.VMTrace = "missing-qkc-test-tracer"
		if backend, err := New(stack, &config); err == nil || backend != nil {
			t.Fatalf("invalid tracer accepted: %v", err)
		}
	})
}

// qkcSyncClusterClient keeps the mock lifecycle and exposes sync RPC results.
type qkcSyncClusterClient struct {
	mockClusterClient
	broadcast func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error
	report    func(context.Context, *types.Header, *uint256.Int) error
	tip       func(*qkctypes.RootBlockHeader, *types.Header) error
	download  func(context.Context, uint64, []common.Hash) ([]*types.Block, error)
}

func (c *qkcSyncClusterClient) BroadcastXShardTxList(ctx context.Context, chainID *big.Int, hash common.Hash, list []*types.DepositTx) error {
	if c.broadcast != nil {
		return c.broadcast(ctx, chainID, hash, list)
	}
	return nil
}

func (c *qkcSyncClusterClient) SendShardBlockHeaderToMaster(ctx context.Context, header *types.Header, amount *uint256.Int) error {
	if c.report != nil {
		return c.report(ctx, header, amount)
	}
	return nil
}

func (c *qkcSyncClusterClient) BroadcastNewTip(root *qkctypes.RootBlockHeader, head *types.Header) error {
	if c.tip != nil {
		return c.tip(root, head)
	}
	return nil
}

func (c *qkcSyncClusterClient) SendGetShardBlocks(ctx context.Context, peer uint64, hashes []common.Hash) ([]*types.Block, error) {
	if c.download != nil {
		return c.download(ctx, peer, hashes)
	}
	return nil, errMockClusterNoPeers
}

func newQKCSyncBackend(t *testing.T) *Ethereum {
	t.Helper()
	config := qkcBackendConfig()
	config.Genesis.Config.QuarkChain.ConsensusType = params.ConsensusSimulate
	config.Genesis.Config.QuarkChain.ChainIDs = append(config.Genesis.Config.QuarkChain.ChainIDs, big.NewInt(10002))
	stack := qkcBackendNode(t, "")
	prepareQKCGenesis(t, stack, &config)
	client := new(qkcSyncClusterClient)
	backend, err := newBackend(stack, &config, func(_ slavenet.ServiceConfig, backend slavenet.SlaveBackend) (clusterClient, error) {
		client.Backend = backend
		return client, nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	initQKCBackend(t, backend)
	return backend
}

// qkcSyncBlocks builds parent-first blocks on a separate backend with the same
// genesis and root checkpoint, using the real builder and import pipeline.
func qkcSyncBlocks(t *testing.T, count int) []*types.Block {
	t.Helper()
	source := newQKCSyncBackend(t)
	parent := source.BlockChain().Genesis()
	blocks := make([]*types.Block, 0, count)
	for range count {
		block, err := source.Miner().BuildQKCBlock(t.Context(), miner.QKCBlockArgs{
			Parent: parent.Hash(), PrevRootBlock: source.Shard().RootTip(),
			Timestamp: parent.Time() + 1, FeeRecipient: common.Address{1}, NoTxs: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := source.Shard().AddShardBlockForRootSync(t.Context(), block); err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, block)
		parent = block
	}
	return blocks
}

// TestSyncShardBlocksRecovery checks local-body reuse and skips the committed
// first block. Partial and reversed replies are restored to import order, and
// each remaining block is reported only after its deposits are acknowledged.
// Root-driven backfill must not broadcast shard tips, even when the head changes.
func TestSyncShardBlocksRecovery(t *testing.T) {
	backend := newQKCSyncBackend(t)
	blocks := qkcSyncBlocks(t, qkc.ShardBlockBatchSize+2)
	if err := backend.Shard().AddShardBlockForRootSync(t.Context(), blocks[0]); err != nil {
		t.Fatal(err)
	}
	hashes := make([]common.Hash, len(blocks))
	byHash := make(map[common.Hash]*types.Block)
	for i, block := range blocks {
		hashes[i], byHash[block.Hash()] = block.Hash(), block
	}
	var requests [][]common.Hash
	var reported []common.Hash
	delivered := make(map[common.Hash]bool)
	client := &qkcSyncClusterClient{
		tip: func(*qkctypes.RootBlockHeader, *types.Header) error {
			t.Fatal("root-driven backfill broadcast a shard tip")
			return nil
		},
		download: func(ctx context.Context, peer uint64, missing []common.Hash) ([]*types.Block, error) {
			if peer != 42 || len(missing) > qkc.ShardBlockBatchSize || slices.Contains(missing, blocks[0].Hash()) {
				t.Fatal("wrong peer, oversized request or redownloaded local block")
			}
			if deadline, ok := ctx.Deadline(); !ok || time.Until(deadline) > qkc.SyncTimeout {
				t.Fatal("download request is not independently bounded")
			}
			requests = append(requests, slices.Clone(missing))
			var reply []*types.Block
			for i := len(missing) - 1; i >= 0; i-- {
				if len(requests) != 1 || i%2 == 0 {
					reply = append(reply, byHash[missing[i]])
				}
			}
			return reply, nil
		},
		broadcast: func(_ context.Context, _ *big.Int, hash common.Hash, _ []*types.DepositTx) error {
			if committed, err := qkcrawdb.IsShardBlockCommitted(backend.ChainDb(), hash); err != nil || committed {
				t.Fatalf("committed block must not be redelivered: %t, %v", committed, err)
			}
			delivered[hash] = true
			return nil
		},
		report: func(_ context.Context, header *types.Header, _ *uint256.Int) error {
			if !delivered[header.Hash()] {
				t.Fatal("reported before delivering deposits")
			}
			reported = append(reported, header.Hash())
			return nil
		},
	}
	*backend.clusterClient.(*qkcSyncClusterClient) = *client
	if err := backend.SyncShardBlocks(t.Context(), hashes, 42); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(reported, hashes[1:]) || len(requests) != 3 {
		t.Fatalf("wrong report order or request count: %d reports, %d requests", len(reported), len(requests))
	}
	for _, hash := range hashes {
		if committed, err := qkcrawdb.IsShardBlockCommitted(backend.ChainDb(), hash); err != nil || !committed {
			t.Fatalf("block %x not committed: %v", hash, err)
		}
	}
	if backend.Shard().CurrentBlock().Hash() != hashes[len(hashes)-1] {
		t.Fatal("complete batches were not imported in ancestry order")
	}
}

// TestSyncShardBlocksRejectsInvalidReplies checks malformed requests/responses,
// request budgets and sync error codes without partial imports.
func TestSyncShardBlocksRejectsInvalidReplies(t *testing.T) {
	for _, name := range []string{"empty", "nil", "duplicate", "duplicate request", "unrequested", "wrong shard", "request budget", "timeout", "cluster failure"} {
		t.Run(name, func(t *testing.T) {
			backend := newQKCSyncBackend(t)
			blocks := qkcSyncBlocks(t, 4)
			calls := 0
			client := &qkcSyncClusterClient{download: func(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
				calls++
				switch name {
				case "empty":
					return nil, nil
				case "nil":
					return []*types.Block{nil}, nil
				case "duplicate":
					return []*types.Block{blocks[0], blocks[0]}, nil
				case "duplicate request":
					return []*types.Block{blocks[0]}, nil
				case "unrequested":
					h := blocks[0].Header()
					h.Time++
					return []*types.Block{blocks[0].WithSeal(h)}, nil
				case "wrong shard":
					h := blocks[0].Header()
					extra, _ := h.QKCExtra()
					extra.ChainID = big.NewInt(10002)
					h.Extra = extra.Encode()
					return []*types.Block{blocks[0].WithSeal(h)}, nil
				case "request budget":
					return []*types.Block{blocks[calls-1]}, nil
				case "cluster failure":
					return nil, errMockClusterNoPeers
				default:
					return nil, context.DeadlineExceeded
				}
			}}
			*backend.clusterClient.(*qkcSyncClusterClient) = *client
			hashes := []common.Hash{blocks[0].Hash(), blocks[1].Hash(), blocks[2].Hash(), blocks[3].Hash()}
			if name == "duplicate request" {
				hashes = []common.Hash{blocks[0].Hash(), blocks[0].Hash()}
			}
			err := backend.SyncShardBlocks(t.Context(), hashes, 42)
			var remoteErr *wire.RemoteError
			if !errors.As(err, &remoteErr) || remoteErr.Code != wire.SyncShardBlocksErrorCode {
				t.Fatalf("expected sync error code, got %v", err)
			}
			if calls > 3 || backend.Shard().CurrentBlock().Hash() != backend.BlockChain().Genesis().Hash() {
				t.Fatal("exceeded request budget or imported an incomplete/invalid batch")
			}
			if name == "duplicate request" && calls != 0 {
				t.Fatal("duplicate missing hashes must fail before downloading")
			}
		})
	}
}

// TestSyncShardBlocksPreservesProgress checks that failed or canceled reporting
// retains imports and earlier commits, and retries reuse the stored bodies.
func TestSyncShardBlocksPreservesProgress(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "report failure", true: "canceled"}[canceled], func(t *testing.T) {
			backend := newQKCSyncBackend(t)
			blocks := qkcSyncBlocks(t, 2)
			failure := errors.New("master report failed")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fail, downloads := true, 0
			client := backend.clusterClient.(*qkcSyncClusterClient)
			*client = qkcSyncClusterClient{
				download: func(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
					downloads++
					return blocks, nil
				},
				broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error { return nil },
				report: func(_ context.Context, h *types.Header, _ *uint256.Int) error {
					if fail && h.Hash() == blocks[1].Hash() {
						if canceled {
							cancel()
							return ctx.Err()
						}
						return failure
					}
					return nil
				},
			}
			hashes := []common.Hash{blocks[0].Hash(), blocks[1].Hash()}
			err := backend.SyncShardBlocks(ctx, hashes, 42)
			var remoteErr *wire.RemoteError
			if !errors.As(err, &remoteErr) || remoteErr.Code != wire.SyncShardBlocksErrorCode {
				t.Fatalf("expected sync error code, got %v", err)
			}
			for i, block := range blocks {
				committed, err := qkcrawdb.IsShardBlockCommitted(backend.ChainDb(), block.Hash())
				if err != nil || committed != (i == 0) || !backend.BlockChain().HasBlockAndState(block.Hash(), block.NumberU64()) {
					t.Fatal("failed request lost completed progress or committed unfinished delivery")
				}
			}
			fail = false
			if err := backend.SyncShardBlocks(t.Context(), hashes, 42); err != nil {
				t.Fatal(err)
			}
			if downloads != 1 {
				t.Fatal("retry downloaded already stored blocks")
			}
		})
	}
}

// TestSyncShardBlocksCancelsDownload checks in-flight cancellation and gives it
// precedence over a response delivered at the same time.
func TestSyncShardBlocksCancelsDownload(t *testing.T) {
	backend := newQKCSyncBackend(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	client := backend.clusterClient.(*qkcSyncClusterClient)
	*client = qkcSyncClusterClient{
		download: func(ctx context.Context, _ uint64, _ []common.Hash) ([]*types.Block, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}
	result := make(chan error, 1)
	go func() { result <- backend.SyncShardBlocks(ctx, []common.Hash{{1}}, 42) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("download did not start")
	}
	cancel()
	select {
	case err := <-result:
		var remoteErr *wire.RemoteError
		if !errors.As(err, &remoteErr) || remoteErr.Code != wire.SyncShardBlocksErrorCode {
			t.Fatalf("expected sync error code, got %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("download ignored cancellation")
	}
	t.Run("response returned with cancellation", func(t *testing.T) {
		replyCtx, cancelReply := context.WithCancel(t.Context())
		defer cancelReply()
		*client = qkcSyncClusterClient{
			download: func(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
				cancelReply()
				return []*types.Block{nil}, nil
			},
		}
		var remoteErr *wire.RemoteError
		if err := backend.SyncShardBlocks(replyCtx, []common.Hash{{1}}, 42); !errors.As(err, &remoteErr) || remoteErr.Code != wire.SyncShardBlocksErrorCode {
			t.Fatalf("expected sync error code, got %v", err)
		}
	})
}
