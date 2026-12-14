// Copyright 2026 The quarkchain Authors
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

package shard

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/big"
	"reflect"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/trie"
	"github.com/holiman/uint256"
)

// backendClusterClient exposes RPC calls so tests can check payloads, ordering and failures.
type backendClusterClient struct {
	broadcast func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error
	report    func(context.Context, *types.Header, *uint256.Int) error
	tip       func(*qkctypes.RootBlockHeader, *types.Header) error
	download  func(context.Context, uint64, []common.Hash) ([]*types.Block, error)
}

func (c *backendClusterClient) BroadcastXShardTxList(ctx context.Context, chainID *big.Int, hash common.Hash, list []*types.DepositTx) error {
	return c.broadcast(ctx, chainID, hash, list)
}

func (c *backendClusterClient) SendShardBlockHeaderToMaster(ctx context.Context, header *types.Header, amount *uint256.Int) error {
	return c.report(ctx, header, amount)
}

var errTestClusterNoPeers = errors.New("test cluster has no peers")

func (c *backendClusterClient) BroadcastNewTip(root *qkctypes.RootBlockHeader, head *types.Header) error {
	if c.tip != nil {
		return c.tip(root, head)
	}
	return nil
}

func (*backendClusterClient) BroadcastTransactions(types.Transactions, ...uint64) error { return nil }

func (*backendClusterClient) SendGetShardHeaders(context.Context, uint64, common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
	return nil, errTestClusterNoPeers
}

func (c *backendClusterClient) SendGetShardBlocks(ctx context.Context, peer uint64, hashes []common.Hash) ([]*types.Block, error) {
	if c.download != nil {
		return c.download(ctx, peer, hashes)
	}
	return nil, errTestClusterNoPeers
}

// TestBackendLifecycle checks binding the supplied chain and client with Ethash
// or simulated PoSW, and separate root initialization without propagating genesis
// again. Root-chain stake queries are restricted to the root-coinbase chain, and
// missing query headers must produce an error identifying the requested hash.
func TestBackendLifecycle(t *testing.T) {
	for _, chainID := range []int64{10001, 10002} {
		t.Run(big.NewInt(chainID).String(), func(t *testing.T) {
			config := *params.NewTestQuarkChainConfig(chainID, 10001, 10002)
			if chainID == 10002 {
				config.QuarkChain.ConsensusType = params.ConsensusSimulate
			}
			alloc := core.SystemContractAllocs()
			maps.Copy(alloc, core.PoSWStakingContractAllocs(&config))
			genesis := &core.Genesis{
				Config:   &config,
				GasLimit: 12_000_000, Difficulty: new(big.Int), Mixhash: common.BigToHash(common.Big1),
				ExtraData: (&types.QKCExtra{
					ChainID: big.NewInt(chainID), Cursor: pos(1, 0, 0),
					XShardGasLimit: 12_000_000 / params.XShardGasLimitDivisor,
				}).Encode(), Alloc: alloc,
			}
			db := rawdb.NewMemoryDatabase()
			t.Cleanup(func() { db.Close() })
			client := &backendClusterClient{
				broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error {
					t.Fatal("Init must not broadcast genesis")
					return nil
				},
				report: func(context.Context, *types.Header, *uint256.Int) error {
					t.Fatal("Init must not report genesis")
					return nil
				},
			}
			var (
				engine consensus.Engine
				err    error
			)
			if chainID == 10002 {
				engine, err = posw.NewSimulate(&config, genesis.ToBlock().Header())
			} else {
				engine, err = posw.New(&config, genesis.ToBlock().Header())
			}
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { engine.Close() })
			chain, err := core.NewBlockChain(db, genesis, engine, nil)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(chain.Stop)
			shardChain := NewShardChain(db, chain, nil)
			s, err := New(shardChain, client)
			if err != nil {
				t.Fatal(err)
			}
			if s.chain != shardChain || s.clusterClient != client {
				t.Fatal("New must borrow the supplied chain and client")
			}
			shardEngine, ok := s.chain.chain.Engine().(*posw.PoSW)
			if !ok {
				t.Fatalf("New selected engine %T, want *posw.PoSW", s.chain.chain.Engine())
			}
			if wantSimulate := config.QuarkChain.ConsensusType == params.ConsensusSimulate; shardEngine.IsSimulate() != wantSimulate {
				t.Fatalf("simulate=%t, want %t", shardEngine.IsSimulate(), wantSimulate)
			}
			if genesis.Config != &config {
				t.Fatal("New mutated the supplied genesis")
			}
			if s.RootTip() != (common.Hash{}) {
				t.Fatal("New selected a root before Init")
			}
			if _, err := s.GetUnconfirmedHeaderList(); !errors.Is(err, ErrRootChainUninitialized) {
				t.Fatalf("uninitialized headers: %v", err)
			}
			// Cancellation takes precedence even before Init on import-only shards.
			ctx, cancel := context.WithCancel(t.Context())
			cancel()
			if block, diff, err := s.CreateBlockToMine(ctx, common.Address{}); block != nil || diff != nil || !errors.Is(err, context.Canceled) {
				t.Fatalf("canceled mining before Init: block %v, difficulty %v, error %v", block, diff, err)
			}
			if block, diff, err := s.CreateBlockToMine(t.Context(), common.Address{}); block != nil || diff != nil || err == nil || err.Error() != "block builder not configured" {
				t.Fatalf("mining without builder: block %v, difficulty %v, error %v", block, diff, err)
			}
			root := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
				Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1),
			}, qkctypes.ShardBlockHeaders{s.CurrentBlock()}, nil)
			if err := s.Init(root); err != nil {
				t.Fatal(err)
			}
			if err := s.Init(root); err != nil {
				t.Fatalf("repeated master PING must succeed: %v", err)
			}
			differentRoot := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
				Time: 1, Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1),
			}, qkctypes.ShardBlockHeaders{s.CurrentBlock()}, nil)
			for _, test := range []struct {
				name string
				root *qkctypes.RootBlock
			}{
				{"different root", differentRoot},
				{"nil root", nil},
			} {
				t.Run(test.name, func(t *testing.T) {
					if err := s.Init(test.root); !errors.Is(err, ErrRootChainAlreadyInitialized) {
						t.Fatalf("repeat Init must reject a root other than the current tip: %v", err)
					}
					if s.RootTip() != root.Hash() {
						t.Fatal("rejected Init changed the root tip")
					}
				})
			}
			if err := shardChain.Init(root); !errors.Is(err, ErrRootChainAlreadyInitialized) {
				t.Fatalf("ShardChain must retain its repeat-init error: %v", err)
			}
			if s.RootTip() != root.Hash() {
				t.Fatal("Init did not select the master's root")
			}
			stakes, signer, err := s.GetRootChainStakes(common.Address{}, s.CurrentBlock().Hash())
			if chainID == 10001 {
				if err != nil || stakes == nil || !stakes.IsZero() || signer != (common.Address{}) {
					t.Fatalf("root stakes: %v, %v, %v", stakes, signer, err)
				}
				// A missing query header is a lookup failure and must identify its hash.
				missing := common.Hash{0xff}
				stakes, signer, err = s.GetRootChainStakes(common.Address{}, missing)
				if err == nil || !strings.Contains(err.Error(), missing.Hex()) || stakes != nil || signer != (common.Address{}) {
					t.Fatalf("missing shard block header: stakes %v, signer %v, error %v", stakes, signer, err)
				}
			} else if err == nil {
				t.Fatal("non-root-coinbase chain served root-chain stakes")
			}
		})
	}
}

func TestBackendChainRejectsInvalidGenesis(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*core.Genesis)
		want   string
	}{
		{"extra-data", func(g *core.Genesis) { g.ExtraData = []byte{0} }, "invalid extra-data"},
		{"balance overflow", func(g *core.Genesis) {
			g.Alloc[common.Address{1}] = types.Account{Balance: new(big.Int).Lsh(common.Big1, 256)}
		}, "balance must be a nonnegative uint256"},
	} {
		for _, stored := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/stored=%t", test.name, stored), func(t *testing.T) {
				config := params.NewTestQuarkChainConfig(10001)
				genesis := &core.Genesis{
					Config:   config,
					GasLimit: 12_000_000, Difficulty: new(big.Int), Mixhash: common.BigToHash(common.Big1),
					ExtraData: (&types.QKCExtra{
						ChainID: config.ChainID, Cursor: pos(1, 0, 0),
						XShardGasLimit: 12_000_000 / params.XShardGasLimitDivisor,
					}).Encode(),
					Alloc: core.SystemContractAllocs(),
				}
				maps.Copy(genesis.Alloc, core.PoSWStakingContractAllocs(config))
				db := rawdb.NewMemoryDatabase()
				defer db.Close()
				engine, err := posw.New(config, genesis.ToBlock().Header())
				if err != nil {
					t.Fatal(err)
				}
				defer engine.Close()
				// The caller constructs and validates the chain before binding a backend.
				if stored {
					chain, err := core.NewBlockChain(db, genesis, engine, nil)
					if err != nil {
						t.Fatal(err)
					}
					chain.Stop()
				}
				genesisHash, headHash := rawdb.ReadCanonicalHash(db, 0), rawdb.ReadHeadBlockHash(db)
				test.change(genesis)
				chain, err := core.NewBlockChain(db, genesis, engine, nil)
				if chain != nil {
					chain.Stop()
					t.Fatal("created a chain with invalid genesis")
				}
				if err == nil || !strings.Contains(err.Error(), test.want) {
					t.Fatalf("error %v, want %q", err, test.want)
				}
				if rawdb.ReadCanonicalHash(db, 0) != genesisHash || rawdb.ReadHeadBlockHash(db) != headHash {
					t.Fatal("invalid genesis changed the chain database")
				}
				if genesis.Config != config {
					t.Fatal("NewBlockChain modified the caller's genesis configuration")
				}
			})
		}
	}
}

func TestShardCreateBlockToMine(t *testing.T) {
	testPoWMiner(t, func(t *testing.T) {
		env, _, _ := newMiningEnv(t, 10002)
		s := newMiningShard(env.sc)
		coinbase := common.Address{0xaa}
		block, diff, err := s.CreateBlockToMine(context.Background(), coinbase)
		if err != nil {
			t.Fatal(err)
		}
		if block.ParentHash() != env.genesis.Hash() || block.Coinbase() != coinbase || block.Time() != uint64(time.Now().Unix()) {
			t.Fatal("candidate was not built on the head for coinbase at the current time")
		}
		// Without staking, the seal must meet the base difficulty.
		if diff.Sign() <= 0 || diff.Cmp(block.Header().QKCDifficulty()) != 0 {
			t.Fatalf("difficulty %v, want base difficulty %v", diff, block.Header().QKCDifficulty())
		}
		if err := s.InsertMinedBlock(block); err != nil {
			t.Fatal(err)
		}
		if s.CurrentBlock().Hash() != block.Hash() {
			t.Fatal("mined block did not become the head")
		}
		// A candidate built within the same second still follows its parent.
		next, _, err := s.CreateBlockToMine(context.Background(), coinbase)
		if err != nil {
			t.Fatal(err)
		}
		if next.ParentHash() != block.Hash() || next.Time() != block.Time()+1 {
			t.Fatalf("candidate time %d does not follow parent time %d", next.Time(), block.Time())
		}
	})
}

// TestBackendBroadcastXShardTxList checks that every other configured shard gets
// its deposits or an empty list, with the source block hash preserved.
func TestBackendBroadcastXShardTxList(t *testing.T) {
	env := newTestEnv(t)
	env.chain.Config().QuarkChain.ChainIDs = []*big.Int{big.NewInt(10001), big.NewInt(10002), big.NewInt(10003)}
	// Broadcast reads stored receipts; outbox execution is covered by TestXShardDeposits.
	tx := types.NewTx(&types.LegacyTx{
		To: &params.XShardOutboxAddress, Gas: params.TxGas, GasPrice: big.NewInt(params.GWei),
	})
	receipts := types.Receipts{{
		Status: types.ReceiptStatusSuccessful, CumulativeGasUsed: params.TxGas,
		Logs: []*types.Log{sentMessageLog(10002)},
	}}
	block := types.NewBlock(&types.Header{
		ParentHash: env.genesis.Hash(), Number: big.NewInt(1), Time: 1,
		GasLimit: env.genesis.GasLimit(), GasUsed: params.TxGas,
	}, &types.Body{Transactions: []*types.Transaction{tx}}, receipts, trie.NewStackTrie(nil))
	rawdb.WriteBlock(env.db, block)
	rawdb.WriteReceipts(env.db, block.Hash(), block.NumberU64(), receipts)
	to := common.Address{19: 0x0e}
	want := map[string][]*types.DepositTx{
		"10002": {{
			Version: types.DepositTxVersion, SourceBlockHash: block.Hash(), SourceLogIndex: 0,
			From: common.Address{19: 0x0d}, To: &to, Value: uint256.NewInt(0x0a),
			GasPrice: uint256.NewInt(0x0b), Gas: 0x0c, IsMove: true, Data: []byte{1, 2, 3},
		}},
		"10003": {}, // Configured destinations with no messages still receive a list.
	}
	delivered := make(map[string][]*types.DepositTx)
	var deliveredMu sync.Mutex
	otherStarted := make(chan struct{})
	s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
		broadcast: func(ctx context.Context, chainID *big.Int, hash common.Hash, list []*types.DepositTx) error {
			if hash != block.Hash() {
				t.Fatalf("delivered block %x, want %x", hash, block.Hash())
			}
			// The first destination must not prevent the other from starting.
			if chainID.String() == "10002" {
				select {
				case <-otherStarted:
				case <-ctx.Done():
					return ctx.Err()
				}
			} else {
				close(otherStarted)
			}
			deliveredMu.Lock()
			delivered[chainID.String()] = list
			deliveredMu.Unlock()
			return nil
		},
	}}
	ctx, cancel := context.WithTimeout(context.Background(), 3*time.Second)
	defer cancel()
	if err := s.BroadcastXShardTxList(ctx, block.Hash()); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(delivered, want) {
		t.Fatalf("broadcast deposits: have %v, want %v", delivered, want)
	}
}

// TestBackendAddShardBlockRetry fails either propagation stage after local import.
// Retrying the stored block must resend all lists before reporting to master;
// a broadcast failure must prevent reporting. Reports carry the nonzero reward
// derived from the stored empty block, including on a known-block retry.
func TestBackendAddShardBlockRetry(t *testing.T) {
	for _, failReport := range []bool{false, true} {
		name := "broadcast failure"
		if failReport {
			name = "master failure"
		}
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			env.config.QuarkChain.ChainIDs = []*big.Int{big.NewInt(10001), big.NewInt(10002), big.NewInt(10003)}
			env.chain.Config().QuarkChain.ChainIDs = []*big.Int{big.NewInt(10001), big.NewInt(10002), big.NewInt(10003)}
			env.config.QuarkChain.PoSW.CoinbaseAmount = big.NewInt(100)
			block := env.makeBlocks(env.genesis, 1, env.rootGenesis, 1)[0]
			failure := errors.New("delivery failed")
			fail := true
			delivered := make(map[string]bool)
			var deliveredMu sync.Mutex
			reports := 0
			client := &backendClusterClient{
				broadcast: func(_ context.Context, chainID *big.Int, hash common.Hash, list []*types.DepositTx) error {
					if hash != block.Hash() || (chainID.String() != "10002" && chainID.String() != "10003") || len(list) != 0 {
						t.Fatalf("unexpected delivery: chain %s, block %x, list %v", chainID, hash, list)
					}
					if fail && !failReport && chainID.String() == "10002" {
						return failure
					}
					deliveredMu.Lock()
					delivered[chainID.String()] = true
					deliveredMu.Unlock()
					return nil
				},
				report: func(_ context.Context, header *types.Header, amount *uint256.Int) error {
					reports++
					if !delivered["10002"] || !delivered["10003"] {
						t.Fatal("master notified before all shards received their lists")
					}
					if header.Hash() != block.Hash() || !amount.Eq(uint256.NewInt(50)) {
						t.Fatalf("reported block %x, coinbase amount %v", header.Hash(), amount)
					}
					if fail && failReport {
						return failure
					}
					return nil
				},
			}
			s := &Shard{chain: env.sc, clusterClient: client}
			if err := s.AddShardBlock(context.Background(), block); !errors.Is(err, failure) {
				t.Fatalf("failed delivery: %v", err)
			}
			if !env.chain.HasBlockAndState(block.Hash(), block.NumberU64()) {
				t.Fatal("fixture must fail propagation after the block is stored")
			}
			if !failReport && reports != 0 {
				t.Fatal("broadcast failure still reported to master")
			}
			if committed, err := qkcrawdb.IsShardBlockCommitted(env.db, block.Hash()); err != nil || committed {
				t.Fatalf("failed delivery committed: %v, %v", committed, err)
			}
			fail, reports, delivered = false, 0, make(map[string]bool)
			// A fresh wrapper has no in-memory delivery progress to rely on.
			s = &Shard{chain: env.sc, clusterClient: client}
			if err := s.AddShardBlock(context.Background(), block); err != nil {
				t.Fatal(err)
			}
			if len(delivered) != 2 || reports != 1 {
				t.Fatalf("retry deliveries %v, master reports %d", delivered, reports)
			}
			// Completion survives replacing the backend and suppresses future RPCs.
			if committed, err := qkcrawdb.IsShardBlockCommitted(env.db, block.Hash()); err != nil || !committed {
				t.Fatalf("successful delivery not committed: %v, %v", committed, err)
			}
			s = &Shard{chain: env.sc, clusterClient: &backendClusterClient{}}
			if err := s.AddShardBlock(context.Background(), block); err != nil {
				t.Fatal(err)
			}
		})
	}
}

// Missing receipts for a known empty block must fail before any RPC, on the
// initial delivery attempt and on retries.
func TestBackendAddShardBlockCoinbaseAmountFailure(t *testing.T) {
	env := newTestEnv(t)
	header := env.makeBlocks(env.genesis, 1, env.rootGenesis, 1)[0].Header()
	block := types.NewBlock(header, &types.Body{Withdrawals: types.Withdrawals{}}, nil, trie.NewStackTrie(nil))
	rawdb.WriteBlock(env.db, block)
	s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
		broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error {
			t.Error("coinbase calculation failure must prevent broadcasting")
			return nil
		},
		report: func(context.Context, *types.Header, *uint256.Int) error {
			t.Error("coinbase calculation failure must prevent reporting")
			return nil
		},
	}}
	for attempt := 0; attempt < 2; attempt++ {
		if err := s.AddShardBlock(context.Background(), block); err == nil || !strings.Contains(err.Error(), "receipts") {
			t.Fatalf("attempt %d: have %v, want missing receipts error", attempt, err)
		}
	}
}

// Mining submissions bound either RPC stage without changing the miner interface.
func TestBackendInsertMinedBlockTimeout(t *testing.T) {
	for _, stage := range []string{"broadcast", "report"} {
		t.Run(stage, func(t *testing.T) {
			testPoWMiner(t, func(t *testing.T) {
				env := newTestEnv(t)
				block := env.makeBlocks(env.genesis, 1, env.rootGenesis, 1)[0]
				wait := func(ctx context.Context) error { <-ctx.Done(); return ctx.Err() }
				s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
					broadcast: func(ctx context.Context, _ *big.Int, _ common.Hash, _ []*types.DepositTx) error {
						if stage == "broadcast" {
							return wait(ctx)
						}
						return nil
					},
					report: func(ctx context.Context, _ *types.Header, _ *uint256.Int) error { return wait(ctx) },
				}}
				if err := s.InsertMinedBlock(block); !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("hung %s: %v", stage, err)
				}
				if committed, err := qkcrawdb.IsShardBlockCommitted(env.db, block.Hash()); err != nil || committed {
					t.Fatalf("timed-out delivery committed: %v, %v", committed, err)
				}
			})
		})
	}
}

// TestBackendCommitStorageFailure keeps read/write errors retryable rather than
// mistaking a failed marker write for successful delivery.
func TestBackendCommitStorageFailure(t *testing.T) {
	for _, writeFailure := range []bool{false, true} {
		name := "read failure"
		if writeFailure {
			name = "write failure"
		}
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			block := env.makeBlocks(env.genesis, 1, env.rootGenesis, 1)[0]
			failure := errors.New("commit database failed")
			db := &failingDepositDB{KeyValueStore: env.db}
			if writeFailure {
				db.err = failure
			} else {
				db.hasErr = failure
			}
			env.sc.db = db
			reports := 0
			s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
				broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error { return nil },
				report:    func(context.Context, *types.Header, *uint256.Int) error { reports++; return nil },
			}}
			if err := s.AddShardBlock(context.Background(), block); !errors.Is(err, failure) {
				t.Fatalf("storage error: %v", err)
			}
			wantReports := 0
			if writeFailure {
				wantReports = 1
			}
			if reports != wantReports {
				t.Fatalf("reports before retry = %d, want %d", reports, wantReports)
			}
			if committed, _ := qkcrawdb.IsShardBlockCommitted(env.db, block.Hash()); committed {
				t.Fatal("failed operation committed")
			}
			db.err, db.hasErr = nil, nil
			if err := s.AddShardBlock(context.Background(), block); err != nil {
				t.Fatal(err)
			}
			if reports != wantReports+1 {
				t.Fatal("retry did not report to master")
			}
		})
	}
}

// failingDepositDB injects storage errors without changing the underlying data.
type failingDepositDB struct {
	ethdb.KeyValueStore
	err    error
	hasErr error
}

func (db *failingDepositDB) Has(key []byte) (bool, error) {
	if db.hasErr != nil {
		return false, db.hasErr
	}
	return db.KeyValueStore.Has(key)
}

func (db *failingDepositDB) Put(key, value []byte) error {
	if db.err != nil {
		return db.err
	}
	return db.KeyValueStore.Put(key, value)
}

// TestBackendReceivedDeposits checks write-error propagation and caller retries.
// Stored empty and nonempty lists must survive replacing the ShardChain, while
// an empty received list remains distinguishable from a list not yet received.
func TestBackendReceivedDeposits(t *testing.T) {
	env := newTestEnv(t)
	failure := errors.New("deposit write failed")
	db := &failingDepositDB{KeyValueStore: env.db, err: failure}
	env.sc.db = db
	s := &Shard{chain: env.sc}
	empty, full := common.Hash{1}, common.Hash{2}
	if err := s.AddXshardTxList(empty, nil); !errors.Is(err, failure) {
		t.Fatalf("failed write: %v", err)
	}
	if qkcrawdb.HasXShardDeposits(env.db, empty) {
		t.Fatal("failed write stored an empty list")
	}
	db.err = nil
	if err := s.AddXshardTxList(empty, nil); err != nil {
		t.Fatal(err)
	}
	deposits := []*types.DepositTx{{
		SourceBlockHash: full, SourceLogIndex: 1, To: &common.Address{3},
		Value: uint256.NewInt(4), GasPrice: uint256.NewInt(5), Gas: params.XShardSendGas, IsMove: true, Data: []byte{},
	}}
	if err := s.AddXshardTxList(full, deposits); err != nil {
		t.Fatal(err)
	}
	// The result survives replacing the ShardChain; no in-memory marker is needed.
	s = &Shard{chain: NewShardChain(env.db, env.chain, nil)}
	if !qkcrawdb.HasXShardDeposits(s.chain.db, empty) || qkcrawdb.ReadXShardDeposits(s.chain.db, empty) == nil {
		t.Fatal("received empty list became missing")
	}
	if have := qkcrawdb.ReadXShardDeposits(s.chain.db, full); !reflect.DeepEqual(have, deposits) {
		t.Fatalf("received deposits: have %v, want %v", have, deposits)
	}
	if qkcrawdb.ReadXShardDeposits(s.chain.db, common.Hash{9}) != nil {
		t.Fatal("missing list was reported as received")
	}
}

// TestShardHeaderQueries covers branch ancestry, canonical queries, skip and
// height boundaries, plus partial block replies and query limits.
func TestShardHeaderQueries(t *testing.T) {
	env := newTestEnv(t)
	main := env.makeBlocks(env.genesis, 4, env.rootGenesis, 1)
	for _, block := range main {
		env.insert(block)
	}
	fork := env.makeBlocks(main[0], 2, env.rootGenesis, 2)
	for _, block := range fork {
		env.insert(block)
	}
	s := &Shard{chain: env.sc}
	for _, test := range []struct {
		name    string
		hash    common.Hash
		height  *big.Int
		skip    uint32
		reverse bool
		want    []*types.Block
	}{
		{"canonical reverse", main[3].Hash(), nil, 0, true, []*types.Block{main[3], main[2], main[1], main[0], env.genesis}},
		{"fork reverse", fork[1].Hash(), nil, 0, true, []*types.Block{fork[1], fork[0], main[0], env.genesis}},
		{"fork skip", fork[1].Hash(), nil, 1, true, []*types.Block{fork[1], main[0]}},
		{"canonical forward", main[0].Hash(), nil, 1, false, []*types.Block{main[0], main[2]}},
		{"fork forward", fork[0].Hash(), nil, 0, false, nil},
		{"height forward", common.Hash{}, big.NewInt(2), 0, false, []*types.Block{main[1], main[2], main[3]}},
		{"height reverse", common.Hash{}, big.NewInt(3), 1, true, []*types.Block{main[2], main[0]}},
		{"unknown", common.Hash{99}, nil, 0, true, nil},
		{"past tip", common.Hash{}, big.NewInt(5), 0, false, nil},
		{"large height", common.Hash{}, new(big.Int).Lsh(big.NewInt(1), 64), 0, false, nil},
		{"large reverse skip", fork[1].Hash(), nil, ^uint32(0), true, []*types.Block{fork[1]}},
		{"large forward skip", main[0].Hash(), nil, ^uint32(0), false, []*types.Block{main[0]}},
	} {
		t.Run(test.name, func(t *testing.T) {
			headers, err := s.GetShardHeaders(test.hash, test.height, 10, test.skip, test.reverse)
			if err != nil || len(headers) != len(test.want) {
				t.Fatalf("got %d headers, error %v; want %d", len(headers), err, len(test.want))
			}
			for i, header := range headers {
				if header.Hash() != test.want[i].Hash() {
					t.Fatalf("header %d is from the wrong branch or height", i)
				}
			}
		})
	}
	for _, limit := range []uint32{0, 2*qkc.ShardBlockHeaderListLimit + 1} {
		if _, err := s.GetShardHeaders(main[3].Hash(), nil, limit, 0, true); err == nil {
			t.Fatal("invalid header limit accepted")
		}
	}
	if _, err := s.GetShardHeaders(common.Hash{}, big.NewInt(-1), 1, 0, true); err == nil {
		t.Fatal("negative height accepted")
	}
	// Stored side-chain bodies are available even without commit markers.
	got, err := s.GetShardBlocks([]common.Hash{fork[1].Hash(), common.Hash{99}, main[0].Hash()})
	if err != nil || len(got) != 2 || got[0].Hash() != fork[1].Hash() || got[1].Hash() != main[0].Hash() {
		t.Fatalf("partial block lookup: %v, %v", got, err)
	}
	if _, err := s.GetShardBlocks(make([]common.Hash, 2*qkc.ShardBlockBatchSize+1)); err == nil {
		t.Fatal("oversized block query accepted")
	}
	t.Run("side branch traversal budget", func(t *testing.T) {
		// Store a long side branch without executing it to isolate ancestry
		// lookups. The third requested ancestor exists above genesis, but
		// reaching it would exceed the noncanonical traversal budget.
		var hashes []common.Hash
		parent := env.genesis.Hash()
		for number := 1; number <= 2*qkc.ShardBlockHeaderListLimit+10; number++ {
			header := env.genesis.Header()
			header.Number = big.NewInt(int64(number))
			header.ParentHash, header.Coinbase = parent, common.Address{9}
			rawdb.WriteHeader(env.db, header)
			parent = header.Hash()
			hashes = append(hashes, parent)
		}
		step := qkc.ShardBlockHeaderListLimit + 1
		headers, err := s.GetShardHeaders(parent, nil, 3, qkc.ShardBlockHeaderListLimit, true)
		if err != nil || len(headers) != 2 {
			t.Fatalf("traversal budget should return two headers: count %d, error %v", len(headers), err)
		}
		for i, header := range headers {
			if header.Hash() != hashes[len(hashes)-1-i*step] {
				t.Fatalf("header %d did not follow side-chain ancestry", i)
			}
		}
	})
}

// TestShardQueryResponseBudgets checks the full SSZ budget, including offsets.
// Synthetic oversized objects are written directly to storage to exercise the
// encoding limit; they are not consensus-valid blocks or headers.
func TestShardQueryResponseBudgets(t *testing.T) {
	env := newTestEnv(t)
	s := &Shard{chain: env.sc}
	var headerHashes []common.Hash
	parent := env.genesis.Hash()
	for i := 1; i <= 5; i++ {
		h := env.genesis.Header()
		h.Number, h.ParentHash = big.NewInt(int64(i)), parent
		h.Extra = make([]byte, wire.MaxP2PPayloadLen/3)
		rawdb.WriteHeader(env.db, h)
		parent = h.Hash()
		headerHashes = append(headerHashes, parent)
	}
	headers, err := s.GetShardHeaders(headerHashes[4], nil, 5, 0, true)
	if err != nil || len(headers) == 0 || len(headers) >= 5 {
		t.Fatalf("header budget did not produce a partial reply: %d, %v", len(headers), err)
	}
	response := &wire.GetShardHeadersResponse{}
	for _, header := range headers {
		data, err := rlp.EncodeToBytes(header)
		if err != nil {
			t.Fatal(err)
		}
		response.Headers = append(response.Headers, data)
	}
	if response.SizeSSZ() > wire.MaxP2PPayloadLen {
		t.Fatal("header response exceeds the wire budget")
	}
	var hashes []common.Hash
	for i := 1; i <= 4; i++ {
		h := env.genesis.Header()
		h.Number = big.NewInt(int64(i))
		tx := types.NewTx(&types.LegacyTx{Data: make([]byte, wire.MaxP2PPayloadLen/3)})
		block := types.NewBlockWithHeader(h).WithBody(types.Body{Transactions: []*types.Transaction{tx}})
		rawdb.WriteBlock(env.db, block)
		hashes = append(hashes, block.Hash())
	}
	blocks, err := s.GetShardBlocks(hashes)
	if err != nil || len(blocks) == 0 || len(blocks) >= len(hashes) {
		t.Fatalf("block budget did not produce a partial reply: %d, %v", len(blocks), err)
	}
	blockResponse := &wire.GetShardBlocksResponse{}
	for _, block := range blocks {
		data, err := rlp.EncodeToBytes(block)
		if err != nil {
			t.Fatal(err)
		}
		blockResponse.Blocks = append(blockResponse.Blocks, data)
	}
	if blockResponse.SizeSSZ() > wire.MaxP2PPayloadLen {
		t.Fatal("block response exceeds the wire budget")
	}
}

// TestSyncShardBlocksRecovery checks local-body reuse and skips the committed
// first block. Partial and reversed replies are restored to import order, and
// each remaining block is reported only after its deposits are acknowledged.
// Root-driven backfill must not broadcast shard tips, even when the head changes.
func TestSyncShardBlocksRecovery(t *testing.T) {
	env := newTestEnv(t)
	blocks := env.makeBlocks(env.genesis, qkc.ShardBlockBatchSize+2, env.rootGenesis, 1)
	env.insert(blocks[0])
	if err := qkcrawdb.WriteShardBlockCommit(env.db, blocks[0].Hash()); err != nil {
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
	client := &backendClusterClient{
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
			if committed, err := qkcrawdb.IsShardBlockCommitted(env.db, hash); err != nil || committed {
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
	s := &Shard{chain: env.sc, clusterClient: client}
	if err := s.SyncShardBlocks(t.Context(), hashes, 42); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(reported, hashes[1:]) || len(requests) != 3 {
		t.Fatalf("wrong report order or request count: %d reports, %d requests", len(reported), len(requests))
	}
	for _, hash := range hashes {
		if committed, err := qkcrawdb.IsShardBlockCommitted(env.db, hash); err != nil || !committed {
			t.Fatalf("block %x not committed: %v", hash, err)
		}
	}
	if s.CurrentBlock().Hash() != hashes[len(hashes)-1] {
		t.Fatal("complete batches were not imported in ancestry order")
	}
}

// TestSyncShardBlocksRejectsInvalidReplies checks malformed requests/responses,
// request budgets and peer/local error classification without partial imports.
func TestSyncShardBlocksRejectsInvalidReplies(t *testing.T) {
	for _, name := range []string{"empty", "nil", "duplicate", "duplicate request", "unrequested", "wrong shard", "request budget", "timeout", "cluster failure"} {
		t.Run(name, func(t *testing.T) {
			env := newTestEnv(t)
			blocks := env.makeBlocks(env.genesis, 4, env.rootGenesis, 1)
			calls := 0
			client := &backendClusterClient{download: func(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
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
					return nil, errTestClusterNoPeers
				default:
					return nil, context.DeadlineExceeded
				}
			}}
			s := &Shard{chain: env.sc, clusterClient: client}
			hashes := []common.Hash{blocks[0].Hash(), blocks[1].Hash(), blocks[2].Hash(), blocks[3].Hash()}
			if name == "duplicate request" {
				hashes = []common.Hash{blocks[0].Hash(), blocks[0].Hash()}
			}
			if err := s.SyncShardBlocks(t.Context(), hashes, 42); err == nil || errors.Is(err, ErrSyncPeer) != (name != "cluster failure") {
				t.Fatalf("incorrect peer/local classification: %v", err)
			}
			if calls > syncBlockAttempts || s.CurrentBlock().Hash() != env.genesis.Hash() {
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
			env := newTestEnv(t)
			blocks := env.makeBlocks(env.genesis, 2, env.rootGenesis, 1)
			failure := errors.New("master report failed")
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			fail, downloads := true, 0
			s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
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
			}}
			hashes := []common.Hash{blocks[0].Hash(), blocks[1].Hash()}
			err := s.SyncShardBlocks(ctx, hashes, 42)
			if canceled {
				failure = context.Canceled
			}
			if !errors.Is(err, failure) || errors.Is(err, ErrSyncPeer) {
				t.Fatalf("local failure misclassified: %v", err)
			}
			for i, block := range blocks {
				committed, err := qkcrawdb.IsShardBlockCommitted(env.db, block.Hash())
				if err != nil || committed != (i == 0) || !env.chain.HasBlockAndState(block.Hash(), block.NumberU64()) {
					t.Fatal("failed request lost completed progress or committed unfinished delivery")
				}
			}
			fail = false
			if err := s.SyncShardBlocks(t.Context(), hashes, 42); err != nil {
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
	env := newTestEnv(t)
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	entered := make(chan struct{})
	s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
		download: func(ctx context.Context, _ uint64, _ []common.Hash) ([]*types.Block, error) {
			close(entered)
			<-ctx.Done()
			return nil, ctx.Err()
		},
	}}
	result := make(chan error, 1)
	go func() { result <- s.SyncShardBlocks(ctx, []common.Hash{{1}}, 42) }()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("download did not start")
	}
	cancel()
	select {
	case err := <-result:
		if !errors.Is(err, context.Canceled) || errors.Is(err, ErrSyncPeer) {
			t.Fatalf("cancellation misclassified as peer failure: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("download ignored cancellation")
	}
	t.Run("response returned with cancellation", func(t *testing.T) {
		replyCtx, cancelReply := context.WithCancel(t.Context())
		defer cancelReply()
		s.clusterClient = &backendClusterClient{
			download: func(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
				cancelReply()
				return []*types.Block{nil}, nil
			},
		}
		if err := s.SyncShardBlocks(replyCtx, []common.Hash{{1}}, 42); !errors.Is(err, context.Canceled) || errors.Is(err, ErrSyncPeer) {
			t.Fatalf("canceled response misclassified as peer failure: %v", err)
		}
	})
}

// TestShardTipBroadcasts checks import-triggered announcements after reporting,
// best-effort broadcast failures and unchanged-head suppression. Root updates do
// not trigger announcements; the next shard announcement carries the latest root.
func TestShardTipBroadcasts(t *testing.T) {
	env := newTestEnv(t)
	main := env.makeBlocks(env.genesis, 3, env.rootGenesis, 1)
	fork := env.makeBlocks(env.genesis, 2, env.rootGenesis, 2)
	var heads, roots []common.Hash
	reported := make(map[common.Hash]bool)
	failReport := true
	failure := errors.New("notification failed")
	s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
		broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error { return nil },
		report: func(_ context.Context, header *types.Header, _ *uint256.Int) error {
			if failReport {
				return failure
			}
			reported[header.Hash()] = true
			return nil
		},
		tip: func(root *qkctypes.RootBlockHeader, header *types.Header) error {
			if !reported[header.Hash()] {
				t.Fatal("shard tip announced before master acknowledged its header")
			}
			heads, roots = append(heads, header.Hash()), append(roots, root.Hash())
			return failure // A failed broadcast must not turn a successful import into failure.
		},
	}}
	if err := s.AddShardBlock(t.Context(), main[0]); !errors.Is(err, failure) || len(heads) != 0 {
		t.Fatalf("failed report triggered an announcement: %v, %d", err, len(heads))
	}
	failReport = false
	for _, block := range main {
		if err := s.AddShardBlock(t.Context(), block); err != nil {
			t.Fatal(err)
		}
	}
	wantAnnouncements := len(main) - 1 // The first head's report failed; its retry does not change the head.
	if len(heads) != wantAnnouncements {
		t.Fatal("delivery retry repeated an unchanged tip announcement")
	}
	for _, block := range fork {
		if err := s.AddShardBlock(t.Context(), block); err != nil {
			t.Fatal(err)
		}
	}
	if len(heads) != wantAnnouncements {
		t.Fatal("side-chain imports announced a canonical tip change")
	}
	root := newRoot(env.rootGenesis, 1, fork[0].Header(), fork[1].Header())
	if switched, err := s.AddRootBlock(root); err != nil || !switched {
		t.Fatalf("root confirmation failed: %t, %v", switched, err)
	}
	if len(heads) != wantAnnouncements {
		t.Fatal("root import triggered a shard tip announcement")
	}
	if _, err := s.AddRootBlock(root); err != nil || len(heads) != wantAnnouncements {
		t.Fatal("unchanged root/head triggered another announcement")
	}
	nextRoot := newRoot(root, 1)
	if switched, err := s.AddRootBlock(nextRoot); err != nil || !switched {
		t.Fatalf("next root failed: %t, %v", switched, err)
	}
	if len(heads) != wantAnnouncements {
		t.Fatal("root tip change triggered a shard tip announcement")
	}
	// The next shard head announcement carries the latest root as context.
	nextBlock := env.makeBlocks(fork[1], 1, nextRoot, 3)[0]
	if err := s.AddShardBlock(t.Context(), nextBlock); err != nil {
		t.Fatal(err)
	}
	if len(heads) != wantAnnouncements+1 || heads[wantAnnouncements] != nextBlock.Hash() || roots[wantAnnouncements] != nextRoot.Hash() {
		t.Fatal("shard head change did not announce the latest shard tip with its root")
	}
	t.Run("head advances during reporting", func(t *testing.T) {
		env := newTestEnv(t)
		blocks := env.makeBlocks(env.genesis, 2, env.rootGenesis, 1)
		s := &Shard{chain: env.sc, clusterClient: &backendClusterClient{
			broadcast: func(context.Context, *big.Int, common.Hash, []*types.DepositTx) error { return nil },
			report: func(context.Context, *types.Header, *uint256.Int) error {
				// Simulate another import advancing the head while this report is pending.
				env.insert(blocks[1])
				return nil
			},
			tip: func(*qkctypes.RootBlockHeader, *types.Header) error {
				t.Error("import broadcast a tip after its block was replaced as head")
				return nil
			},
		}}
		if err := s.AddShardBlock(t.Context(), blocks[0]); err != nil {
			t.Fatal(err)
		}
		if s.CurrentBlock().Hash() != blocks[1].Hash() {
			t.Fatal("head did not advance during reporting")
		}
	})
}
