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

package slave

import (
	"context"
	"errors"
	"maps"
	"math/big"
	"slices"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

var _ shard.ClusterClient = (*slavenet.Service)(nil)
var _ syncBackend = (*shard.Shard)(nil)

// taskEnv uses the production storage, execution, and delivery path. Only the
// remote peer, cluster RPCs, and optional seal precheck are replaced in tests.
type taskEnv struct {
	db     ethdb.Database
	chain  *core.BlockChain
	sc     *shard.ShardChain
	shard  *shard.Shard
	engine *poswshard.PoSW
	client *taskClient
}

// Empty candidates do not need a transaction pool.
type taskMiningBackend struct{ chain *core.BlockChain }

func (b taskMiningBackend) BlockChain() *core.BlockChain { return b.chain }
func (taskMiningBackend) TxPool() *txpool.TxPool         { return nil }

func newTaskEnv(t *testing.T, config *params.ChainConfig) *taskEnv {
	t.Helper()
	env, root := newUninitializedTaskEnv(t, config)
	if err := env.shard.Init(root); err != nil {
		t.Fatal(err)
	}
	return env
}

func newUninitializedTaskEnv(t *testing.T, config *params.ChainConfig) (*taskEnv, *qkctypes.RootBlock) {
	t.Helper()
	if config == nil {
		config = params.NewTestQuarkChainConfig(10001, 10001, 10002, 10003)
		config.QuarkChain.ConsensusType = params.ConsensusSimulate
	}
	alloc := core.SystemContractAllocs()
	maps.Copy(alloc, core.PoSWStakingContractAllocs(config))
	genesis := &core.Genesis{
		Config: config, GasLimit: 12_000_000, Alloc: alloc,
		Difficulty: new(big.Int), Mixhash: common.BigToHash(big.NewInt(1000)),
		ExtraData: (&types.QKCExtra{
			ChainID:        config.ChainID,
			Cursor:         types.XShardCursor{RootBlockHeight: 1},
			XShardGasLimit: 12_000_000 / params.XShardGasLimitDivisor,
		}).Encode(),
	}
	db := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { db.Close() })
	newEngine := poswshard.NewSimulate
	if config.QuarkChain.ConsensusType == params.ConsensusEthash {
		newEngine = poswshard.New
	}
	engine, err := newEngine(config, genesis.ToBlock().Header())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { engine.Close() })
	chain, err := core.NewBlockChain(db, genesis, engine, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(chain.Stop)
	minerConfig := miner.DefaultConfig
	minerConfig.GasCeil = genesis.GasLimit
	builder := miner.New(taskMiningBackend{chain}, minerConfig, engine)
	sc := shard.NewShardChain(db, chain, builder)
	root := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
		Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1),
	}, qkctypes.ShardBlockHeaders{chain.Genesis().Header()}, nil)
	client := new(taskClient)
	s, err := shard.New(sc, client)
	if err != nil {
		t.Fatal(err)
	}
	return &taskEnv{db: db, chain: chain, sc: sc, shard: s, engine: engine, client: client}, root
}

func (e *taskEnv) committed(t *testing.T, hash common.Hash) bool {
	t.Helper()
	committed, err := qkcrawdb.IsShardBlockCommitted(e.db, hash)
	if err != nil {
		t.Fatal(err)
	}
	return committed
}

type taskClient struct {
	reported  []common.Hash
	broadcast func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error
	report    func(context.Context, *types.Header, *uint256.Int) error
}

func (*taskClient) ClosePeer(uint64) {}

func (c *taskClient) BroadcastXShardTxList(ctx context.Context, chainID *big.Int, hash common.Hash, list []*types.DepositTx) error {
	if c.broadcast != nil {
		return c.broadcast(ctx, chainID, hash, list)
	}
	return nil
}

func (c *taskClient) SendShardBlockHeaderToMaster(ctx context.Context, header *types.Header, amount *uint256.Int) error {
	c.reported = append(c.reported, header.Hash())
	if c.report != nil {
		return c.report(ctx, header, amount)
	}
	return nil
}

func (*taskClient) BroadcastNewTip(*qkctypes.RootBlockHeader, *types.Header) error {
	return nil
}

func (*taskClient) BroadcastTransactions(types.Transactions, ...uint64) error { return nil }

func (*taskClient) SendGetShardHeaders(context.Context, uint64, common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
	return nil, errors.New("unexpected cluster shard header request")
}

func (*taskClient) SendGetShardBlocks(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
	return nil, errors.New("unexpected cluster shard block request")
}

// taskPeer records requests and allows each test to replace remote responses or timing.
type taskPeer struct {
	taskClient
	peerID        uint64
	blocks        map[common.Hash]*types.Block
	headerQueries int
	blockQueries  [][]common.Hash
	headers       func(context.Context, common.Hash, uint32) ([]*types.Header, error)
	download      func(context.Context, []common.Hash) ([]*types.Block, error)
}

// SendGetShardHeaders enforces reverse hash queries before serving or injecting a response.
func (p *taskPeer) SendGetShardHeaders(ctx context.Context, peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	p.headerQueries++
	if peerID != p.peerID || height != nil || !reverse || skip != 0 || limit == 0 || limit > 100 {
		return nil, errors.New("unexpected header query")
	}
	if p.headers != nil {
		return p.headers(ctx, hash, limit)
	}
	return p.headerResponse(hash, limit), nil
}

// headerResponse follows the remote fixture's parent hashes, including genesis if reached.
func (p *taskPeer) headerResponse(hash common.Hash, limit uint32) []*types.Header {
	var headers []*types.Header
	for block := p.blocks[hash]; block != nil && len(headers) < int(limit); block = p.blocks[block.ParentHash()] {
		headers = append(headers, block.Header())
		if block.NumberU64() == 0 {
			break
		}
	}
	return headers
}

// SendGetShardBlocks snapshots requested hashes so partial-response tests can
// verify that later requests contain only unresolved blocks.
func (p *taskPeer) SendGetShardBlocks(ctx context.Context, peerID uint64, hashes []common.Hash) ([]*types.Block, error) {
	p.blockQueries = append(p.blockQueries, slices.Clone(hashes))
	if peerID != p.peerID || len(hashes) == 0 || len(hashes) > 50 {
		return nil, errors.New("unexpected block query")
	}
	if p.download != nil {
		return p.download(ctx, hashes)
	}
	var blocks []*types.Block
	for _, hash := range hashes {
		if block := p.blocks[hash]; block != nil {
			blocks = append(blocks, block)
		}
	}
	return blocks, nil
}

// taskVerifier records precheck difficulty without requiring mined fixture headers.
type taskVerifier struct {
	difficulties []*big.Int
	verify       func(uint64, *big.Int) error
}

func (*taskVerifier) IsSimulate() bool { return false }

// Verify records the supplied difficulty and optionally injects a proof failure or cancellation.
func (v *taskVerifier) Verify(number uint64, _ common.Hash, _ uint64, _ common.Hash, difficulty *big.Int) error {
	v.difficulties = append(v.difficulties, new(big.Int).Set(difficulty))
	if v.verify != nil {
		return v.verify(number, difficulty)
	}
	return nil
}

// taskBlocks builds and executes valid candidates on the source chain. Parent
// and seed allow forks without replacing the real ancestry or state validation.
func taskBlocks(t *testing.T, env *taskEnv, parent *types.Block, count int, seed byte) []*types.Block {
	t.Helper()
	var blocks []*types.Block
	for range count {
		block, err := env.sc.BuildBlock(t.Context(), miner.QKCBlockArgs{
			Parent: parent.Hash(), Timestamp: parent.Time() + 1,
			FeeRecipient: common.Address{seed}, NoTxs: true,
		})
		if err != nil {
			t.Fatal(err)
		}
		if err := env.sc.InsertShardBlock(block); err != nil {
			t.Fatal(err)
		}
		blocks = append(blocks, block)
		parent = block
	}
	return blocks
}

func newTaskTest(t *testing.T, count int) (*SyncTask, *taskEnv, *taskPeer, *taskVerifier, []*types.Block) {
	t.Helper()
	env, remote := newTaskEnv(t, nil), newTaskEnv(t, nil)
	blocks := append([]*types.Block{remote.chain.Genesis()}, taskBlocks(t, remote, remote.chain.Genesis(), count, 1)...)
	peer := &taskPeer{peerID: 42, blocks: make(map[common.Hash]*types.Block)}
	for _, block := range blocks {
		peer.blocks[block.Hash()] = block
	}
	verifier := new(taskVerifier)
	task := &SyncTask{lifetimeCtx: t.Context(), target: blocks[len(blocks)-1].Header(), peerID: 42, client: peer, chain: env.shard, verifier: verifier, chainID: env.chain.Config().ChainID, maxStaleness: 1000}
	return task, env, peer, verifier, blocks
}

// TestSyncTaskBatchesAndImportsInOrder covers catch-up across header and body
// batches, real execution, cross-shard delivery, reports, and persistent completion.
func TestSyncTaskBatchesAndImportsInOrder(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 102)
	// Reports must follow delivery to both other configured shards.
	delivered := make(map[common.Hash]map[string]bool)
	var mu sync.Mutex
	env.client.broadcast = func(_ context.Context, id *big.Int, hash common.Hash, _ []*types.DepositTx) error {
		if id.Int64() != 10002 && id.Int64() != 10003 {
			t.Errorf("delivery to wrong shard: %v", id)
		}
		mu.Lock()
		defer mu.Unlock()
		if delivered[hash] == nil {
			delivered[hash] = make(map[string]bool)
		}
		delivered[hash][id.String()] = true
		return nil
	}
	env.client.report = func(_ context.Context, header *types.Header, _ *uint256.Int) error {
		mu.Lock()
		defer mu.Unlock()
		if len(delivered[header.Hash()]) != 2 {
			t.Error("reported before cross-shard delivery")
		}
		return nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(env.client.reported) != 102 || len(peer.blockQueries) != 3 || peer.headerQueries != 2 {
		t.Fatalf("reports %d, block requests %d, header requests %d", len(env.client.reported), len(peer.blockQueries), peer.headerQueries)
	}
	if env.shard.CurrentBlock().Hash() != task.target.Hash() {
		t.Fatal("local head did not reach the target")
	}
	for i, hash := range env.client.reported {
		if hash != blocks[i+1].Hash() || !env.committed(t, hash) {
			t.Fatal("blocks were not imported and committed in ascending order")
		}
		if env.shard.GetShardHeader(hash) == nil || env.shard.GetShardBlock(hash) == nil {
			t.Fatal("completed block unavailable through sync backend")
		}
	}
}

// TestSyncTaskPartialBlocks accepts unordered partial progress, enforces the
// request budget, and prevents incomplete or invalid batches from being imported.
func TestSyncTaskPartialBlocks(t *testing.T) {
	for _, mode := range []string{"unordered", "partial", "empty", "partial then empty", "budget", "duplicate", "unrequested", "nil", "too many"} {
		t.Run(mode, func(t *testing.T) {
			task, env, peer, _, blocks := newTaskTest(t, 5)
			calls := 0
			peer.download = func(_ context.Context, hashes []common.Hash) ([]*types.Block, error) {
				calls++
				switch mode {
				case "unordered":
					return []*types.Block{blocks[5], blocks[4], blocks[3], blocks[2], blocks[1]}, nil
				case "partial":
					switch calls {
					case 1:
						return []*types.Block{blocks[5]}, nil
					case 2:
						return []*types.Block{blocks[3], blocks[1]}, nil
					default:
						return []*types.Block{blocks[4], blocks[2]}, nil
					}
				case "empty":
					return nil, nil
				case "partial then empty":
					if calls == 1 {
						return []*types.Block{blocks[1]}, nil
					}
					return nil, nil
				case "budget":
					return []*types.Block{peer.blocks[hashes[0]]}, nil
				case "duplicate":
					return []*types.Block{blocks[1]}, nil
				case "unrequested":
					return []*types.Block{blocks[0]}, nil
				case "nil":
					return []*types.Block{nil}, nil
				default:
					return append(slices.Clone(blocks), blocks[1]), nil
				}
			}
			err := task.Run(t.Context())
			if mode == "unordered" || mode == "partial" {
				if err != nil || len(env.client.reported) != 5 {
					t.Fatalf("imports %d, error %v", len(env.client.reported), err)
				}
				for i, hash := range env.client.reported {
					if hash != blocks[i+1].Hash() {
						t.Fatal("response order changed import order")
					}
				}
				if mode == "partial" {
					for i, want := range []int{5, 4, 2} {
						if len(peer.blockQueries[i]) != want {
							t.Fatal("received blocks were requested again")
						}
					}
				}
				return
			}
			if err == nil || len(env.client.reported) != 0 {
				t.Fatalf("incomplete or invalid batch imported: %d, %v", len(env.client.reported), err)
			}
			wantCalls := 1
			if mode == "partial then empty" || mode == "duplicate" {
				wantCalls = 2
			} else if mode == "budget" {
				wantCalls = 3
			}
			if calls != wantCalls {
				t.Fatalf("requests %d, want %d", calls, wantCalls)
			}
		})
	}
}

// downloadTestBackend overrides local lookup while retaining the real import backend.
type downloadTestBackend struct {
	syncBackend
	getBlock func(common.Hash) *types.Block
}

func (b downloadTestBackend) GetShardBlock(hash common.Hash) *types.Block {
	return b.getBlock(hash)
}

// TestDownloadShardBlocksLocalBodies checks local reuse and ordered results for
// mixed local/remote batches. A wrong local hash fails before downloading.
func TestDownloadShardBlocksLocalBodies(t *testing.T) {
	for _, mode := range []string{"all local", "mixed", "wrong local hash", "canceled local lookup"} {
		t.Run(mode, func(t *testing.T) {
			task, _, peer, _, blocks := newTaskTest(t, 3)
			hashes := []common.Hash{blocks[1].Hash(), blocks[2].Hash(), blocks[3].Hash()}
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			getBlock := func(hash common.Hash) *types.Block {
				if mode == "canceled local lookup" {
					cancel()
					return blocks[0]
				}
				if mode == "wrong local hash" {
					return blocks[0]
				}
				if mode == "all local" || hash == blocks[2].Hash() {
					return peer.blocks[hash]
				}
				return nil
			}
			peer.download = func(_ context.Context, missing []common.Hash) ([]*types.Block, error) {
				if slices.Contains(missing, blocks[2].Hash()) {
					t.Fatal("download requested a locally available block")
				}
				var reply []*types.Block
				for i := len(missing) - 1; i >= 0; i-- {
					reply = append(reply, peer.blocks[missing[i]])
				}
				return reply, nil
			}
			chain := downloadTestBackend{syncBackend: task.chain, getBlock: getBlock}
			got, err := DownloadShardBlocks(ctx, hashes, 42, task.chainID, peer, chain)
			if mode == "canceled local lookup" {
				if !errors.Is(err, context.Canceled) || errors.Is(err, ErrSyncPeer) || len(peer.blockQueries) != 0 {
					t.Fatalf("local lookup cancellation lost precedence: %v", err)
				}
				return
			}
			if mode == "wrong local hash" {
				if !errors.Is(err, ErrSyncPeer) || len(peer.blockQueries) != 0 {
					t.Fatalf("wrong local body was accepted or downloaded: %v", err)
				}
				return
			}
			wantRequests := 1
			if mode == "all local" {
				wantRequests = 0
			}
			if err != nil || len(got) != len(hashes) || len(peer.blockQueries) != wantRequests {
				t.Fatalf("local reuse failed: blocks %d, requests %d, error %v", len(got), len(peer.blockQueries), err)
			}
			for i, block := range got {
				if block.Hash() != hashes[i] {
					t.Fatal("mixed local and remote bodies lost the requested order")
				}
			}
		})
	}
}

// TestSyncTaskRejectsMalformedHeaders rejects invalid response sizes, shard
// identity, and parent continuity before any block body is requested.
func TestSyncTaskRejectsMalformedHeaders(t *testing.T) {
	for _, mode := range []string{"empty", "too many", "nil", "nil tail", "origin", "height", "link", "chain ID", "difficulty", "extra"} {
		t.Run(mode, func(t *testing.T) {
			task, env, peer, _, blocks := newTaskTest(t, 3)
			peer.headers = func(_ context.Context, hash common.Hash, limit uint32) ([]*types.Header, error) {
				headers := peer.headerResponse(hash, limit)
				switch mode {
				case "empty":
					return nil, nil
				case "too many":
					return append(headers, headers[0]), nil
				case "nil":
					headers[0] = nil
				case "nil tail":
					headers[len(headers)-1] = nil
				case "origin":
					return []*types.Header{blocks[1].Header()}, nil
				case "height":
					headers[0].Number.SetUint64(9)
				case "link":
					headers[1].ParentHash = common.Hash{0xff}
				case "chain ID":
					extra, _ := headers[0].QKCExtra()
					extra.ChainID = big.NewInt(10002)
					headers[0].Extra = extra.Encode()
				case "difficulty":
					headers[0].MixDigest = common.Hash{}
				case "extra":
					headers[0].Extra = nil
				}
				return headers, nil
			}
			if err := task.Run(t.Context()); err == nil || len(peer.blockQueries) != 0 || len(env.client.reported) != 0 {
				t.Fatalf("malformed headers progressed: error %v, block requests %d, imports %d", err, len(peer.blockQueries), len(env.client.reported))
			}
		})
	}
}

// TestSyncTaskRejectsCrossBatchHeaderFork ensures a later response cannot switch
// branches at the boundary between two backward header requests.
func TestSyncTaskRejectsCrossBatchHeaderFork(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 102)
	other := blocks[1].Header()
	other.Coinbase = common.Address{2}
	peer.headers = func(_ context.Context, hash common.Hash, limit uint32) ([]*types.Header, error) {
		if peer.headerQueries == 2 {
			return []*types.Header{other}, nil
		}
		return peer.headerResponse(hash, limit), nil
	}
	if err := task.Run(t.Context()); err == nil || peer.headerQueries != 2 || len(env.client.reported) != 0 {
		t.Fatalf("cross-batch fork accepted: headers %d, imports %d, error %v", peer.headerQueries, len(env.client.reported), err)
	}
}

// TestSyncTaskOptimisticSealPrecheck covers base difficulty, maximum PoSW
// discount, the minimum difficulty of one, simulation, and rejected proofs.
func TestSyncTaskOptimisticSealPrecheck(t *testing.T) {
	for _, test := range []struct {
		name     string
		divider  uint64
		simulate bool
		want     int64
	}{
		{name: "ordinary PoW"},
		{name: "PoSW", divider: 100, want: 10},
		{name: "minimum one", divider: 10000, want: 1},
		{name: "simulate", divider: 100, simulate: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			original, env, _, sealVerifier, blocks := newTaskTest(t, 3)
			var v verifier = sealVerifier
			if test.simulate {
				v = nil
			}
			task := *original
			task.verifier, task.diffDivider = v, test.divider
			if err := task.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			if test.simulate {
				if len(sealVerifier.difficulties) != 0 {
					t.Fatal("simulation executed Ethash")
				}
				if len(env.client.reported) != 3 {
					t.Fatal("nil verifier skipped block import")
				}
				return
			}
			if len(sealVerifier.difficulties) != 3 {
				t.Fatalf("checked %d seals, want all 3 non-genesis headers", len(sealVerifier.difficulties))
			}
			for i, difficulty := range sealVerifier.difficulties {
				want := test.want
				if test.divider == 0 {
					want = blocks[i+1].Header().QKCDifficulty().Int64()
				}
				if difficulty.Int64() != want {
					t.Fatalf("precheck difficulty %v, want %d", difficulty, want)
				}
			}
		})
	}
	t.Run("invalid seal", func(t *testing.T) {
		task, env, peer, verifier, _ := newTaskTest(t, 3)
		failure := errors.New("invalid proof")
		verifier.verify = func(number uint64, _ *big.Int) error {
			if number == 2 {
				return failure
			}
			return nil
		}
		if err := task.Run(t.Context()); !errors.Is(err, failure) || len(peer.blockQueries) != 0 || len(env.client.reported) != 0 {
			t.Fatalf("bad seal progressed or lost cause: %v", err)
		}
	})
}

// TestSyncTaskRejectsUnknownRoot checks failures at a header batch boundary and
// during import after finding an ancestor. Target roots are a caller precondition.
func TestSyncTaskRejectsUnknownRoot(t *testing.T) {
	for _, stage := range []string{"headers", "stored ancestor"} {
		t.Run(stage, func(t *testing.T) {
			task, env, peer, verifier, blocks := newTaskTest(t, 2)
			header := blocks[1].Header()
			extra, _ := header.QKCExtra()
			extra.PrevRootBlock = common.Hash{99}
			header.Extra = extra.Encode()
			unknown := blocks[1].WithSeal(header)
			target := blocks[2].Header()
			target.ParentHash = unknown.Hash()
			task.target = target
			peer.blocks = map[common.Hash]*types.Block{
				blocks[0].Hash(): blocks[0], unknown.Hash(): unknown,
				target.Hash(): blocks[2].WithSeal(target),
			}
			if stage == "headers" {
				// End the response at the unknown root, before the stored genesis.
				peer.headers = func(context.Context, common.Hash, uint32) ([]*types.Header, error) {
					return []*types.Header{unknown.Header()}, nil
				}
			}
			err := task.Run(t.Context())
			if err == nil || len(env.client.reported) != 0 || env.shard.GetShardHeader(unknown.Hash()) != nil {
				t.Fatalf("missing root dependency should fail before storage or reporting: %v", err)
			}
			if stage == "headers" {
				if !strings.Contains(err.Error(), "missing root block") || len(peer.blockQueries) != 0 || len(verifier.difficulties) != 0 {
					t.Fatalf("unknown batch root triggered block downloads or seal checks: %v", err)
				}
			} else if !errors.Is(err, shard.ErrUnknownRootBlock) || !strings.Contains(err.Error(), "import shard block") {
				t.Fatalf("missing root was not rejected during import: %v", err)
			}
		})
	}
}

// TestSyncTaskStalenessBoundary bounds the starting parent of each header
// request. An accepted batch may connect to a local ancestor below the floor.
func TestSyncTaskStalenessBoundary(t *testing.T) {
	// With local head 15 and a window of 10, the request floor is 5.
	for _, test := range []struct {
		name        string
		ancestor    int
		length      int
		wantImports int
	}{
		{name: "at floor", ancestor: 4, length: 2, wantImports: 2},
		{name: "below floor", ancestor: 3, length: 2},
		{name: "stored parent below floor", ancestor: 4, length: 1, wantImports: 1},
		{name: "ancestor below floor within batch", ancestor: 4, length: 12, wantImports: 12},
	} {
		t.Run(test.name, func(t *testing.T) {
			env, remote := newTaskEnv(t, nil), newTaskEnv(t, nil)
			blocks := append([]*types.Block{remote.chain.Genesis()}, taskBlocks(t, remote, remote.chain.Genesis(), 15, 1)...)
			for _, block := range blocks[1:] {
				if err := env.sc.InsertShardBlock(block); err != nil {
					t.Fatal(err)
				}
			}
			fork := taskBlocks(t, remote, blocks[test.ancestor], test.length, 2)
			peer := &taskPeer{peerID: 42, blocks: make(map[common.Hash]*types.Block)}
			for _, block := range append(blocks, fork...) {
				peer.blocks[block.Hash()] = block
			}
			task := &SyncTask{lifetimeCtx: t.Context(), target: fork[len(fork)-1].Header(), peerID: 42, client: peer, chain: env.shard, chainID: env.chain.Config().ChainID, maxStaleness: 10}
			if err := task.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			if len(env.client.reported) != test.wantImports {
				t.Fatalf("reports %d, want %d", len(env.client.reported), test.wantImports)
			}
			if test.wantImports == 0 && (peer.headerQueries != 0 || len(peer.blockQueries) != 0) {
				t.Fatal("header request started below the fork floor")
			}
		})
	}
}

// TestSyncTaskStopsAtStoredAncestor leaves unfinished ancestor delivery to
// root sync and downloads only the descendants missing locally.
func TestSyncTaskStopsAtStoredAncestor(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 5)
	for _, block := range blocks[1:3] {
		if err := env.sc.InsertShardBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	// The peer still serves ancestor headers; their bodies must not be requested
	// and their unfinished delivery must not be retried by this task.
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(env.client.reported) != 3 || len(peer.blockQueries) != 1 || len(peer.blockQueries[0]) != 3 {
		t.Fatalf("imports %d, requests %v", len(env.client.reported), peer.blockQueries)
	}
	for i, hash := range env.client.reported {
		if hash != blocks[i+3].Hash() || !env.committed(t, hash) {
			t.Fatal("missing descendants were not imported in order")
		}
	}
	if env.committed(t, blocks[1].Hash()) || env.committed(t, blocks[2].Hash()) {
		t.Fatal("sync retried stored ancestor delivery")
	}
}

// TestSyncTaskSkipsHeaderDownloadWithStoredParent imports the target without
// depending on a remote header response when its parent is already local.
func TestSyncTaskSkipsHeaderDownloadWithStoredParent(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 2)
	if err := env.sc.InsertShardBlock(blocks[1]); err != nil {
		t.Fatal(err)
	}
	peer.headers = func(context.Context, common.Hash, uint32) ([]*types.Header, error) {
		return nil, errors.New("remote headers unavailable")
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if peer.headerQueries != 0 || !slices.Equal(env.client.reported, []common.Hash{blocks[2].Hash()}) || env.committed(t, blocks[1].Hash()) {
		t.Fatal("local parent triggered a header download or delivery retry")
	}
}

// TestSyncTaskSkipsStoredTarget leaves unfinished delivery to root sync,
// including when the stored target is below the fork floor.
func TestSyncTaskSkipsStoredTarget(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 4)
	for _, block := range blocks[1:] {
		if err := env.sc.InsertShardBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	task.target, task.maxStaleness = blocks[1].Header(), 2
	if err := task.Run(t.Context()); err != nil || len(env.client.reported) != 0 || env.committed(t, blocks[1].Hash()) || peer.headerQueries != 0 || len(peer.blockQueries) != 0 {
		t.Fatalf("stored target triggered delivery or downloads: %v", err)
	}
}

// TestSyncTaskStopsAtGenesisFloor stops at height zero without importing genesis
// or checking its empty root reference.
func TestSyncTaskStopsAtGenesisFloor(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 1)
	header := blocks[0].Header()
	header.Time++
	genesis := types.NewBlockWithHeader(header)
	task.target.ParentHash = genesis.Hash()
	peer.headers = func(context.Context, common.Hash, uint32) ([]*types.Header, error) {
		return []*types.Header{genesis.Header()}, nil
	}
	if err := task.Run(t.Context()); err != nil || len(env.client.reported) != 0 || len(peer.blockQueries) != 0 {
		t.Fatalf("genesis did not stop at the fork floor: %v", err)
	}
}

// TestSyncTaskAnchorsHeadersBeforeSealChecks rejects oversized or unanchored
// heights before they can control Ethash cache allocation.
func TestSyncTaskAnchorsHeadersBeforeSealChecks(t *testing.T) {
	for _, test := range []struct {
		name   string
		number *big.Int
	}{
		{name: "oversized", number: new(big.Int).Lsh(common.Big1, 64)},
		{name: "unanchored", number: new(big.Int).SetUint64(^uint64(0))},
	} {
		t.Run(test.name, func(t *testing.T) {
			original, _, peer, verifier, _ := newTaskTest(t, 1)
			target := types.CopyHeader(original.target)
			target.Number = test.number
			task := *original
			task.target = target
			err := checkHeader(target, original.chainID)
			if err == nil {
				err = task.Run(t.Context())
			}
			if err == nil || len(verifier.difficulties) != 0 || peer.headerQueries != 0 || len(peer.blockQueries) != 0 {
				t.Fatalf("invalid height reached downloads or seal checks: %d calls, error %v", len(verifier.difficulties), err)
			}
		})
	}
}

// TestSyncTaskCancellationDuringSealChecks allows the ascending seal pass to
// finish, then observes cancellation before requesting any block bodies.
func TestSyncTaskCancellationDuringSealChecks(t *testing.T) {
	task, _, peer, verifier, _ := newTaskTest(t, 3)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var numbers []uint64
	verifier.verify = func(number uint64, _ *big.Int) error {
		numbers = append(numbers, number)
		cancel()
		return nil
	}
	if err := task.Run(ctx); !errors.Is(err, context.Canceled) || !slices.Equal(numbers, []uint64{1, 2, 3}) || len(peer.blockQueries) != 0 {
		t.Fatalf("seal pass order or cancellation before body download failed: %v, %v", numbers, err)
	}
}

// TestSyncTaskSkipsStoredBlockAfterFailedDelivery preserves an imported block
// after reporting fails and leaves its delivery retry to root sync.
func TestSyncTaskSkipsStoredBlockAfterFailedDelivery(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 5)
	failure := errors.New("master report failed")
	env.client.report = func(_ context.Context, header *types.Header, _ *uint256.Int) error {
		if header.Hash() == blocks[3].Hash() {
			return failure
		}
		return nil
	}
	if err := task.Run(t.Context()); !errors.Is(err, failure) || env.shard.GetShardBlock(blocks[3].Hash()) == nil || !env.committed(t, blocks[2].Hash()) || env.committed(t, blocks[3].Hash()) {
		t.Fatalf("failed delivery lost commit state or cause: %v", err)
	}
	env.client.report = nil
	// Keep the stored block's header available so the retry can find its local
	// ancestor. Only the two missing descendants should need body downloads.
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	want := []common.Hash{blocks[1].Hash(), blocks[2].Hash(), blocks[3].Hash(), blocks[4].Hash(), blocks[5].Hash()}
	if !slices.Equal(env.client.reported, want) || env.committed(t, blocks[3].Hash()) || !env.committed(t, blocks[5].Hash()) || len(peer.blockQueries) != 2 || len(peer.blockQueries[1]) != 2 {
		t.Fatal("sync retried stored delivery or failed to import missing descendants")
	}
}

// TestSyncTaskPreservesCompletedBatches leaves the first batch committed when
// downloading a later batch fails, preserving progress for the next task.
func TestSyncTaskPreservesCompletedBatches(t *testing.T) {
	task, env, peer, _, blocks := newTaskTest(t, 51)
	failure := errors.New("second batch failed")
	peer.download = func(_ context.Context, hashes []common.Hash) ([]*types.Block, error) {
		if len(peer.blockQueries) > 1 {
			return nil, failure
		}
		var blocks []*types.Block
		for _, hash := range hashes {
			blocks = append(blocks, peer.blocks[hash])
		}
		return blocks, nil
	}
	if err := task.Run(t.Context()); !errors.Is(err, failure) || len(env.client.reported) != 50 || !env.committed(t, blocks[50].Hash()) || env.shard.CurrentBlock().Hash() != blocks[50].Hash() {
		t.Fatalf("completed imports %d, error %v", len(env.client.reported), err)
	}
}

// TestSyncTaskNetworkCancellation checks that both header and block RPCs stop
// at the earlier of the remote-request timeout and the caller's deadline.
func TestSyncTaskNetworkCancellation(t *testing.T) {
	for _, stage := range []string{"headers", "blocks"} {
		for _, callerDeadline := range []bool{false, true} {
			name := "request timeout"
			if callerDeadline {
				name = "caller deadline"
			}
			t.Run(stage+"/"+name, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					task, env, peer, _, _ := newTaskTest(t, 3)
					if stage == "headers" {
						peer.headers = func(ctx context.Context, _ common.Hash, _ uint32) ([]*types.Header, error) {
							<-ctx.Done()
							return nil, ctx.Err()
						}
					} else {
						peer.download = func(ctx context.Context, _ []common.Hash) ([]*types.Block, error) {
							<-ctx.Done()
							return nil, ctx.Err()
						}
					}
					ctx := t.Context()
					elapsed := 30 * time.Second
					if callerDeadline {
						var cancel context.CancelFunc
						ctx, cancel = context.WithTimeout(ctx, 5*time.Second)
						defer cancel()
						elapsed = 5 * time.Second
					}
					start := time.Now()
					if err := task.Run(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != elapsed || len(env.client.reported) != 0 {
						t.Fatalf("elapsed %v, imports %d, error %v", time.Since(start), len(env.client.reported), err)
					}
				})
			})
		}
	}
}

// TestSyncTaskDeliveryUsesCallerLifetime allows propagation to exceed the
// remote-download timeout while remaining under the caller's context.
func TestSyncTaskDeliveryUsesCallerLifetime(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task, env, _, _, _ := newTaskTest(t, 1)
		env.client.report = func(ctx context.Context, _ *types.Header, _ *uint256.Int) error {
			select {
			case <-time.After(35 * time.Second):
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		start := time.Now()
		if err := task.Run(t.Context()); err != nil || time.Since(start) != 35*time.Second {
			t.Fatalf("delivery inherited RPC timeout: elapsed %v, error %v", time.Since(start), err)
		}
	})
}

// TestSyncTaskCancellationPreservesImports stops before the next import while
// finishing the current block on peer cancellation. Shutdown can still cancel
// delivery or reporting through the owner's lifetime context.
func TestSyncTaskCancellationPreservesImports(t *testing.T) {
	for _, stage := range []string{"delivery", "reporting"} {
		for _, mode := range []string{"peer disconnect", "shutdown"} {
			t.Run(stage+"/"+mode, func(t *testing.T) {
				task, env, _, _, blocks := newTaskTest(t, 3)
				lifetimeCtx, cancelLifetime := context.WithCancel(t.Context())
				defer cancelLifetime()
				task.lifetimeCtx = lifetimeCtx
				ctx, cancelTask := context.WithCancel(lifetimeCtx)
				defer cancelTask()
				cancel := cancelTask
				if mode == "shutdown" {
					cancel = cancelLifetime
				}
				if stage == "delivery" {
					env.client.broadcast = func(ctx context.Context, _ *big.Int, _ common.Hash, _ []*types.DepositTx) error {
						cancel()
						return ctx.Err()
					}
				} else {
					env.client.report = func(ctx context.Context, _ *types.Header, _ *uint256.Int) error {
						cancel()
						return ctx.Err()
					}
				}
				if err := task.Run(ctx); !errors.Is(err, context.Canceled) {
					t.Fatalf("task did not observe cancellation: %v", err)
				}
				if env.shard.GetShardBlock(blocks[1].Hash()) == nil || env.committed(t, blocks[1].Hash()) != (mode == "peer disconnect") {
					t.Fatal("current block was lost or has the wrong commit status")
				}
				if env.shard.GetShardBlock(blocks[2].Hash()) != nil {
					t.Fatal("task started another import after cancellation")
				}
			})
		}
	}
}

// TestSyncTaskPrecheckDoesNotGrantPoSWEligibility uses a real discounted Ethash
// seal that passes precheck but fails full validation without parent-state stake.
func TestSyncTaskPrecheckDoesNotGrantPoSWEligibility(t *testing.T) {
	config := params.NewTestQuarkChainConfig(10001, 10001, 10002, 10003)
	config.QuarkChain.ConsensusType = params.ConsensusEthash
	posw := config.QuarkChain.PoSW
	posw.StakingEnabled, posw.WindowSize, posw.DiffDivider = true, 3, 100
	posw.StakePerBlock = big.NewInt(1)
	env := newTaskEnv(t, config)
	candidate, err := env.sc.BuildBlock(t.Context(), miner.QKCBlockArgs{Timestamp: 1, FeeRecipient: common.Address{1}, NoTxs: true})
	if err != nil {
		t.Fatal(err)
	}
	header := candidate.Header()
	sealHash, err := header.QKCSealHash()
	if err != nil {
		t.Fatal(err)
	}
	difficulty := poswshard.DiscountDifficulty(posw.DiffDivider, header.QKCDifficulty())
	var sealed *types.Block
	for start, attempts := uint64(0), 0; attempts < 16; attempts++ {
		nonce, mix, ok := env.engine.SearchNonce(t.Context(), header.Number.Uint64(), sealHash, difficulty, start)
		if !ok {
			t.Fatal("could not create discounted seal")
		}
		if env.engine.Verify(header.Number.Uint64(), sealHash, nonce.Uint64(), mix, header.QKCDifficulty()) != nil {
			extra, _ := header.QKCExtra()
			extra.Nonce, extra.MixHash = nonce, mix
			header.Extra = extra.Encode()
			sealed = candidate.WithSeal(header)
			break
		}
		start = nonce.Uint64() + 1
	}
	if sealed == nil {
		t.Fatal("could not find a seal that requires the staking discount")
	}
	peer := &taskPeer{peerID: 42, blocks: map[common.Hash]*types.Block{sealed.Hash(): sealed}}
	task := &SyncTask{lifetimeCtx: t.Context(), target: sealed.Header(), peerID: 42, client: peer, chain: env.shard, verifier: env.engine, chainID: config.ChainID, diffDivider: posw.DiffDivider, maxStaleness: 100}
	err = task.Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), "invalid Ethash proof of work") || len(peer.blockQueries) != 1 || env.shard.GetShardHeader(sealed.Hash()) != nil || env.committed(t, sealed.Hash()) {
		t.Fatalf("optimistic precheck bypassed full PoSW validation: %v", err)
	}
}
