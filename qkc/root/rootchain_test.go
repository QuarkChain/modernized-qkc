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

package root

import (
	"context"
	"errors"
	"math/big"
	"reflect"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	posw "github.com/ethereum/go-ethereum/consensus/poswroot"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/rawdb"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// Record cluster RPCs and inject failures without real connections.
type rootClient struct {
	ClusterClient
	calls        []string
	checkpoints  []common.Hash
	broadcasts   []common.Hash
	pingErr      error
	onPing       func(context.Context, *types.RootBlock) error
	onHeaders    func(context.Context) error
	broadcastErr error
	onBroadcast  func(context.Context, *types.RootBlock) error
	onStakes     func(context.Context, *big.Int, common.Address, common.Hash) (*qkcnet.RootChainStakesResult, error)
}

func (c *rootClient) Ping(ctx context.Context, block *types.RootBlock) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.calls = append(c.calls, "ping")
	c.checkpoints = append(c.checkpoints, block.Hash())
	if c.onPing != nil {
		return c.onPing(ctx, block)
	}
	return c.pingErr
}

func (c *rootClient) BroadcastRootBlock(ctx context.Context, block *types.RootBlock) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	c.calls = append(c.calls, "broadcast")
	c.broadcasts = append(c.broadcasts, block.Hash())
	if c.onBroadcast != nil {
		return c.onBroadcast(ctx, block)
	}
	return c.broadcastErr
}

func (c *rootClient) GetUnconfirmedHeaderList(ctx context.Context) (map[string][]*coretypes.Header, error) {
	c.calls = append(c.calls, "headers")
	if c.onHeaders != nil {
		return nil, c.onHeaders(ctx)
	}
	return nil, ctx.Err()
}

func (c *rootClient) GetRootChainStakes(ctx context.Context, chainID *big.Int, coinbase common.Address, hash common.Hash) (*qkcnet.RootChainStakesResult, error) {
	c.calls = append(c.calls, "stakes")
	if c.onStakes != nil {
		return c.onStakes(ctx, chainID, coinbase, hash)
	}
	return nil, nil
}

// Inject storage failures during recovery, initialization and insertion.
type rootDB struct {
	ethdb.Database
	readErr        error
	hasErr         error
	nextRead       func() ([]byte, error)
	syncErr        error
	putErr         error
	putKey         string
	batchErr       error
	batchDeleteErr error
	deleteErr      error
}

func (db *rootDB) SyncKeyValue() error {
	if db.syncErr != nil {
		return db.syncErr
	}
	return db.Database.SyncKeyValue()
}

func (db *rootDB) Delete(key []byte) error {
	if db.deleteErr != nil {
		return db.deleteErr
	}
	return db.Database.Delete(key)
}

func (db *rootDB) NewBatch() ethdb.Batch {
	return &rootBatch{Batch: db.Database.NewBatch(), db: db}
}

type rootBatch struct {
	ethdb.Batch
	db *rootDB
}

func (b *rootBatch) Put(key, value []byte) error {
	if b.db.putErr != nil && (b.db.putKey == "" || b.db.putKey == string(key)) {
		return b.db.putErr
	}
	return b.Batch.Put(key, value)
}

func (b *rootBatch) Delete(key []byte) error {
	if b.db.batchDeleteErr != nil {
		return b.db.batchDeleteErr
	}
	return b.Batch.Delete(key)
}

func (b *rootBatch) Write() error {
	if b.db.batchErr != nil {
		return b.db.batchErr
	}
	return b.Batch.Write()
}

func (db *rootDB) Has(key []byte) (bool, error) {
	if db.hasErr != nil {
		return false, db.hasErr
	}
	return db.Database.Has(key)
}

func (db *rootDB) Put(key, value []byte) error {
	if db.putErr != nil {
		return db.putErr
	}
	return db.Database.Put(key, value)
}

func (db *rootDB) Get(key []byte) ([]byte, error) {
	if db.nextRead != nil {
		read := db.nextRead
		db.nextRead = nil
		return read()
	}
	if db.readErr != nil {
		return nil, db.readErr
	}
	return db.Database.Get(key)
}

type rootEnv struct {
	backendCtx context.Context
	cancel     context.CancelFunc
	t          *testing.T
	config     *params.QuarkChainConfig
	db         *rootDB
	client     *rootClient
	engine     posw.RootEngine
	chain      *RootChain
	genesis    *types.RootBlock
	confirmed  map[string]common.Hash
}

// Seed genesis directly so startup tests do not depend on block insertion.
// Unlike Python's empty-DB startup, root genesis already confirms every member.
func newRootEnv(t *testing.T) *rootEnv {
	t.Helper()
	return newRootEnvWithConsensus(t, params.ConsensusEthash)
}

func newRootEnvWithConsensus(t *testing.T, consensus params.ConsensusType, configure ...func(*params.PoSWConfig)) *rootEnv {
	t.Helper()
	f := &rootEnv{
		t: t, config: params.NewTestQuarkChainConfig(10001, 10001, 10002).QuarkChain,
		db: &rootDB{Database: rawdb.NewMemoryDatabase()}, client: new(rootClient),
		confirmed: make(map[string]common.Hash),
	}
	t.Cleanup(func() { f.db.Close() })
	// An old parent brings a candidate down to difficulty one for the Ethash test.
	f.config.PoSW.AdjustmentFactor = 1
	for _, apply := range configure {
		apply(f.config.PoSW)
	}
	f.config.ConsensusType = consensus
	newEngine := posw.New
	if consensus == params.ConsensusSimulate {
		newEngine = posw.NewSimulate
	}
	engine, err := newEngine(f.config)
	if err != nil {
		t.Fatal(err)
	}
	f.engine = engine
	t.Cleanup(func() { engine.Close() })
	f.backendCtx, f.cancel = context.WithCancel(context.Background())
	t.Cleanup(f.cancel)
	var headers types.ShardBlockHeaders
	for _, id := range f.config.ChainIDs {
		header := &coretypes.Header{
			Number: new(big.Int), Difficulty: new(big.Int), Time: 1,
			Extra: (&coretypes.QKCExtra{ChainID: id}).Encode(),
		}
		headers = append(headers, header)
		f.confirmed[id.String()] = header.Hash()
	}
	f.genesis = types.NewRootBlock(&types.RootBlockHeader{
		Time: 1, Difficulty: *uint256.NewInt(100), TotalDifficulty: *uint256.NewInt(100),
	}, headers, nil)
	f.store(f.genesis, true)
	f.chain = f.open()
	return f
}

func (f *rootEnv) open() *RootChain {
	f.t.Helper()
	c, err := New(f.backendCtx, f.config, f.client, f.db, f.engine)
	if err != nil {
		f.t.Fatal(err)
	}
	return c
}

// Build root fixtures; consensus validation is exercised separately in poswroot.
func (f *rootEnv) block(parent *types.RootBlock, seed byte) *types.RootBlock {
	f.t.Helper()
	header := &types.RootBlockHeader{
		Number: parent.Number() + 1, ParentHash: parent.Hash(),
		Time: parent.Time() + 1, Extra: []byte{seed}, Difficulty: *uint256.NewInt(100),
	}
	header.TotalDifficulty.Add(parent.TotalDifficulty(), &header.Difficulty)
	return types.NewRootBlock(header, nil, nil)
}

// Seed side branches without changing the head that New will load.
func (f *rootEnv) store(block *types.RootBlock, canonical bool) {
	f.t.Helper()
	batch := f.db.NewBatch()
	defer batch.Close()
	qkcrawdb.WriteRootBlock(batch, block)
	if err := qkcrawdb.WriteRootConfirmedShardBlocks(batch, block.Hash(), f.confirmed); err != nil {
		f.t.Fatal(err)
	}
	if canonical {
		if err := qkcrawdb.WriteRootCanonicalHash(batch, block.Hash(), block.Number()); err != nil {
			f.t.Fatal(err)
		}
		if err := qkcrawdb.WriteRootHeadBlockHash(batch, block.Hash()); err != nil {
			f.t.Fatal(err)
		}
	}
	if err := batch.Write(); err != nil {
		f.t.Fatal(err)
	}
}

// Genesis is immediately available without cluster initialization.
// The fixture supplies genesis instead of running RootState.__create_genesis_block.
func TestRootGenesisRecovery(t *testing.T) {
	f := newRootEnv(t)
	if f.chain.engine != f.engine || f.chain.client != f.client || f.chain.db != f.db {
		t.Fatal("New did not use the supplied engine, client and database")
	}
	tip := f.chain.RootTip()
	if tip == nil || tip.Hash() != f.genesis.Hash() {
		t.Fatal("New did not recover genesis")
	}
	if block, err := f.chain.GetRootBlockByNumber(0); err != nil || block == nil || block.Hash() != f.genesis.Hash() {
		t.Fatal("genesis block is not available", err)
	}
	if header, err := f.chain.GetRootHeaderByNumber(0); err != nil || header == nil || header.Hash() != f.genesis.Hash() {
		t.Fatal("genesis header is not available", err)
	}
	if len(f.client.calls) != 0 {
		t.Fatal("local recovery made cluster RPCs")
	}
}

func TestRootCreateBlockToMine(t *testing.T) {
	f := newRootEnv(t)
	parent := f.block(f.genesis, 1)
	f.store(parent, true)
	chain := f.open()
	coinbase := common.Address{42}
	if block, err := chain.CreateBlockToMine(t.Context(), coinbase); block != nil || !errors.Is(err, errChainNotReady) {
		t.Fatalf("before Init: block %v, error %v", block, err)
	}
	if err := chain.Init(); err != nil {
		t.Fatal(err)
	}
	block, err := chain.CreateBlockToMine(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	if block.ParentHash() != parent.Hash() || block.Number() != parent.Number()+1 || block.Coinbase() != coinbase {
		t.Fatal("candidate does not extend the root tip or pay the requested coinbase")
	}
	if len(f.client.calls) != 2 || f.client.calls[1] != "headers" {
		t.Fatalf("expected a shard header request after initialization, got %v", f.client.calls)
	}
	difficulty := block.Difficulty().ToBig()
	if difficulty.Cmp(common.Big1) != 0 {
		t.Fatalf("candidate difficulty %v, want 1", difficulty)
	}
	miner := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer miner.Close()
	nonce, mix, ok := miner.SearchNonce(t.Context(), block.NumberU64(), f.engine.SealHash(block.Header()), difficulty, 0)
	if !ok {
		t.Fatal("Ethash search failed")
	}
	sealed := block.WithMiningResult(nonce.Uint64(), mix, nil)
	if err := f.engine.VerifyBlock(t.Context(), chain, sealed); err != nil {
		t.Fatalf("valid Ethash seal rejected: %v", err)
	}
	mix[0] ^= 1
	if err := f.engine.VerifyBlock(t.Context(), chain, block.WithMiningResult(nonce.Uint64(), mix, nil)); err == nil {
		t.Fatal("invalid Ethash mix digest accepted")
	}
	if block.Nonce() != 0 || block.MixDigest() != (common.Hash{}) || block.Signature() != ([65]byte{}) {
		t.Fatal("original candidate is sealed or signed")
	}
	if chain.RootTip().Hash() != parent.Hash() || qkcrawdb.HasRootBlock(f.db, block.Hash()) || len(f.client.broadcasts) != 0 {
		t.Fatal("candidate construction advanced the tip, stored or broadcast the block")
	}
}

func TestRootPoWMiner(t *testing.T) {
	f := newRootEnv(t)
	if err := f.chain.Init(); err != nil {
		t.Fatal(err)
	}
	m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{})
	coinbase := common.Address{42}
	work, err := m.GetWork(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	if work.DiffDivider != 0 {
		t.Fatalf("staking disabled: got divider %d, want 0", work.DiffDivider)
	}
	search := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer search.Close()
	nonce, mix, ok := search.SearchNonce(t.Context(), work.Number, work.SealHash, work.Difficulty, 1)
	if !ok {
		t.Fatal("Ethash search failed")
	}
	badMix := mix
	badMix[0] ^= 1
	if err := m.SubmitWork(work.SealHash, nonce, badMix); err == nil || len(f.client.broadcasts) != 0 {
		t.Fatal("invalid seal was accepted or broadcast")
	}
	if err := m.SubmitWork(work.SealHash, nonce, mix); err != nil {
		t.Fatal(err)
	}
	tip := f.chain.RootTip()
	if tip.ParentHash != f.genesis.Hash() || tip.Coinbase != coinbase || tip.SealHash() != work.SealHash ||
		uint64(tip.Number) != work.Number || tip.Time != work.Time || tip.Difficulty.ToBig().Cmp(work.Difficulty) != 0 ||
		tip.Nonce != nonce.Uint64() || tip.MixDigest != mix || tip.Signature != ([65]byte{}) {
		t.Fatal("root tip does not match the unsigned work and submitted seal")
	}
	if !qkcrawdb.HasRootBlock(f.db, tip.Hash()) || len(f.client.broadcasts) != 1 || f.client.broadcasts[0] != tip.Hash() {
		t.Fatal("sealed root was not persisted and broadcast")
	}
}

func TestRootPoSWMiner(t *testing.T) {
	synctest.Test(t, testRootPoSWMiner)
}

func testRootPoSWMiner(t *testing.T) {
	f := newRootEnvWithConsensus(t, params.ConsensusEthash, func(cfg *params.PoSWConfig) {
		cfg.StakingEnabled = true
		cfg.WindowSize, cfg.DiffDivider = 2, 10
		cfg.StakePerBlock, cfg.MinimumDifficulty = big.NewInt(100), big.NewInt(10)
	})
	if err := f.chain.Init(); err != nil {
		t.Fatal(err)
	}
	staker, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	signer, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	coinbase := crypto.PubkeyToAddress(staker.PublicKey)
	local := new(waitingRootSearch)
	m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{Coinbase: coinbase, Search: local})
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	f.client.onStakes = func(rpcCtx context.Context, _ *big.Int, _ common.Address, _ common.Hash) (*qkcnet.RootChainStakesResult, error) {
		cancel()
		<-rpcCtx.Done()
		return nil, rpcCtx.Err()
	}
	if work, err := m.GetWork(ctx, coinbase); work != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled stake lookup: got work %+v, err %v", work, err)
	}
	f.client.onStakes = func(_ context.Context, id *big.Int, addr common.Address, hash common.Hash) (*qkcnet.RootChainStakesResult, error) {
		if id.Cmp(f.config.ChainIDs[0]) != 0 || hash != f.confirmed[id.String()] {
			t.Fatalf("unexpected staking snapshot: chain %v, block %v", id, hash)
		}
		result := &qkcnet.RootChainStakesResult{Stakes: uint256.NewInt(100)}
		if addr == coinbase {
			result.Signer = crypto.PubkeyToAddress(signer.PublicKey)
		}
		return result, nil
	}
	if work, err := m.GetWork(t.Context(), common.Address{42}); err != nil || work.DiffDivider != 0 {
		t.Fatalf("stake with no signer: got work %+v, err %v", work, err)
	}
	work, err := m.GetWork(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	if work.Difficulty.Cmp(big.NewInt(10)) != 0 || work.DiffDivider != 10 {
		t.Fatalf("eligible root work: base %v, divider %d, want 10, 10", work.Difficulty, work.DiffDivider)
	}
	if err := m.StartLocalMining(); err != nil {
		t.Fatal(err)
	}
	defer m.StopLocalMining()
	synctest.Wait()
	if local.work == nil || local.work.SealHash != work.SealHash || local.work.DiffDivider != 0 || local.work.Difficulty.Cmp(work.Difficulty) != 0 {
		t.Fatalf("unsigned local search: got %+v, want the same work at base difficulty", local.work)
	}
	m.StopLocalMining()
	if current, err := m.GetWork(t.Context(), coinbase); err != nil || current.DiffDivider != work.DiffDivider {
		t.Fatalf("remote work after unsigned local search: got %+v, err %v", current, err)
	}
	// Find a real Ethash seal that only passes at the advertised discount.
	search := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer search.Close()
	discount := poswshard.DiscountDifficulty(work.DiffDivider, work.Difficulty)
	var nonce coretypes.BlockNonce
	var mix common.Hash
	for start := uint64(0); ; start = nonce.Uint64() + 1 {
		var ok bool
		nonce, mix, ok = search.SearchNonce(t.Context(), work.Number, work.SealHash, discount, start)
		if !ok {
			t.Fatal("discounted Ethash search failed")
		}
		if search.Verify(work.Number, work.SealHash, nonce.Uint64(), mix, work.Difficulty) != nil {
			break
		}
	}
	if err := m.SubmitWork(work.SealHash, nonce, mix); err == nil {
		t.Fatal("unsigned discounted seal accepted")
	}
	wrong, err := crypto.Sign(work.SealHash[:], staker)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SubmitWorkWithSignature(work.SealHash, nonce, mix, (*[65]byte)(wrong)); err == nil {
		t.Fatal("discounted seal signed by the staker instead of the authorized signer accepted")
	}
	valid, err := crypto.Sign(work.SealHash[:], signer)
	if err != nil {
		t.Fatal(err)
	}
	if err := m.SubmitWorkWithSignature(work.SealHash, nonce, mix, (*[65]byte)(valid)); err != nil {
		t.Fatal(err)
	}
	tip := f.chain.RootTip()
	if tip.SealHash() != work.SealHash || tip.Signature != [65]byte(valid) || tip.Difficulty.Uint64() != 10 ||
		tip.TotalDifficulty.Uint64() != f.genesis.TotalDifficulty().Uint64()+10 || len(f.client.broadcasts) != 1 {
		t.Fatal("signed root was not imported and broadcast at base difficulty")
	}
	next, err := m.GetWork(t.Context(), coinbase)
	if err != nil || next.DiffDivider != 0 {
		t.Fatalf("exhausted quota: got work %+v, err %v", next, err)
	}
	nonce, mix, ok := search.SearchNonce(t.Context(), next.Number, next.SealHash, next.Difficulty, 0)
	if !ok {
		t.Fatal("base-difficulty Ethash search failed")
	}
	if err := m.SubmitWork(next.SealHash, nonce, mix); err != nil {
		t.Fatalf("unsigned full-difficulty work after exhausting quota: %v", err)
	}
	f.client.onStakes = func(ctx context.Context, _ *big.Int, _ common.Address, _ common.Hash) (*qkcnet.RootChainStakesResult, error) {
		f.cancel()
		<-ctx.Done()
		return nil, ctx.Err()
	}
	if work, err := m.GetWork(t.Context(), coinbase); work != nil || !errors.Is(err, context.Canceled) {
		t.Fatalf("backend stopped during stake lookup: got work %+v, err %v", work, err)
	}
}

func TestRootPoWMinerSimulated(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRootEnvWithConsensus(t, params.ConsensusSimulate)
		if err := f.chain.Init(); err != nil {
			t.Fatal(err)
		}
		coinbase := common.Address{42}
		m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{
			Coinbase: coinbase, Search: mining.NewSimulatedSearch(time.Second),
		})
		if err := m.StartLocalMining(); err != nil {
			t.Fatal(err)
		}
		const wantHeight = 3
		deadline := time.Now().Add(time.Minute)
		for f.chain.RootTip().Number < wantHeight && time.Now().Before(deadline) {
			time.Sleep(time.Second)
		}
		m.StopLocalMining()

		height := f.chain.RootTip().Number
		if height < wantHeight || len(f.client.broadcasts) != int(height) {
			t.Fatalf("root tip #%d, %d broadcasts, want at least %d blocks and one broadcast per block", height, len(f.client.broadcasts), wantHeight)
		}
		parent := f.genesis
		for n := uint32(1); n <= height; n++ {
			block, err := f.chain.GetRootBlockByNumber(n)
			if err != nil || block == nil {
				t.Fatalf("read canonical root #%d: block %v, err %v", n, block, err)
			}
			if block.ParentHash() != parent.Hash() {
				t.Fatalf("root #%d has parent %s, want %s", n, block.ParentHash(), parent.Hash())
			}
			if got := f.client.broadcasts[n-1]; got != block.Hash() {
				t.Fatalf("broadcast root #%d has hash %s, want %s", n, got, block.Hash())
			}
			if block.Coinbase() != coinbase || block.Time() <= parent.Time() || block.Time() > uint64(time.Now().Unix()) {
				t.Fatalf("root #%d has coinbase %s and time %d after parent time %d", n, block.Coinbase(), block.Time(), parent.Time())
			}
			parent = block
		}
	})
}

func TestRootPoWMinerTipChange(t *testing.T) {
	f, _ := newInsertEnv(t)
	m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{WorkRefresh: time.Hour})
	coinbase := common.Address{42}
	old, err := m.GetWork(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	tip := f.block(f.genesis, 1)
	if err := f.chain.InsertBlock(tip); err != nil {
		t.Fatal(err)
	}
	// Request work while the old candidate is still cached for this coinbase.
	if next, err := m.GetWork(t.Context(), coinbase); err != nil || next.Number != tip.NumberU64()+1 || next.SealHash == old.SealHash {
		t.Fatalf("work after tip change: got %+v, err %v", next, err)
	}
	if err := m.SubmitWork(old.SealHash, coretypes.BlockNonce{}, common.Hash{}); !errors.Is(err, mining.ErrStaleWork) {
		t.Fatalf("submit work on old tip: got %v, want ErrStaleWork", err)
	}
}

func TestRootPoWMinerTipChangeDuringHeaderRequest(t *testing.T) {
	f, _ := newInsertEnv(t)
	tip := f.block(f.genesis, 1)
	requests := 0
	f.client.onHeaders = func(context.Context) error {
		requests++
		return f.chain.InsertBlock(tip)
	}
	m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{})
	work, err := m.GetWork(t.Context(), common.Address{42})
	if err != nil {
		t.Fatal(err)
	}
	if requests != 1 {
		t.Fatalf("GetWork made %d shard header requests, want 1", requests)
	}
	if err := m.SubmitWork(work.SealHash, coretypes.BlockNonce{}, common.Hash{}); err != nil {
		t.Fatalf("submit work on new root tip: %v", err)
	}
	if got := f.chain.RootTip().ParentHash; got != tip.Hash() {
		t.Fatalf("served work extends %s, want %s", got, tip.Hash())
	}
}

func TestRootPoWMinerTipChangeDuringStakeQuery(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, _ := newInsertEnv(t, func(cfg *params.PoSWConfig) {
			cfg.StakingEnabled = true
			cfg.WindowSize, cfg.DiffDivider = 1, 2
			cfg.StakePerBlock = big.NewInt(1)
		})
		coinbase := common.Address{42}
		// With the clock fixed, GetWork will build this same candidate before querying stakes.
		stale, err := f.chain.CreateBlockToMine(t.Context(), coinbase)
		if err != nil {
			t.Fatal(err)
		}
		tip := f.genesis
		changesLeft, queries := 1, 0
		f.client.onStakes = func(context.Context, *big.Int, common.Address, common.Hash) (*qkcnet.RootChainStakesResult, error) {
			queries++
			if changesLeft > 0 {
				changesLeft--
				tip = f.block(tip, 1)
				if err := f.chain.InsertBlock(tip); err != nil {
					return nil, err
				}
			}
			return &qkcnet.RootChainStakesResult{Stakes: new(uint256.Int)}, nil
		}
		search := new(waitingRootSearch)
		m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{Coinbase: coinbase, Search: search})
		work, err := m.GetWork(t.Context(), coinbase)
		if err != nil || work == nil || work.Number != tip.NumberU64()+1 || queries != 2 {
			t.Fatalf("one tip change: got work %+v, error %v, queries %d, want height %d after two queries", work, err, queries, tip.NumberU64()+1)
		}
		if err := m.SubmitWork(stale.Header().SealHash(), coretypes.BlockNonce{}, common.Hash{}); !errors.Is(err, mining.ErrUnknownWork) {
			t.Fatalf("submit discarded candidate: got %v, want ErrUnknownWork", err)
		}
		if cached, err := m.GetWork(t.Context(), coinbase); err != nil || cached == nil || cached.SealHash != work.SealHash || queries != 2 {
			t.Fatalf("cached retry: got %+v, error %v, queries %d, want seal hash %s and two queries", cached, err, queries, work.SealHash)
		}
		// A different coinbase forces a new build. Move the head on both attempts.
		changesLeft, queries = 2, 0
		if work, err := m.GetWork(t.Context(), common.Address{43}); work != nil || !errors.Is(err, mining.ErrStaleWork) || queries != 2 {
			t.Fatalf("two tip changes: got work %+v, error %v, queries %d, want nil, ErrStaleWork and two queries", work, err, queries)
		}
		// The local miner can request fresh work immediately after exhausting its retry.
		changesLeft = 2
		if err := m.StartLocalMining(); err != nil {
			t.Fatal(err)
		}
		defer m.StopLocalMining()
		synctest.Wait()
		if search.work == nil || search.work.Number != tip.NumberU64()+1 {
			t.Fatalf("local work before retry timer: got %+v, want height %d", search.work, tip.NumberU64()+1)
		}
	})
}

// delayedRootSearch seals a candidate after a fixed amount of local search time.
type delayedRootSearch time.Duration

func (delay delayedRootSearch) Search(ctx context.Context, _ *mining.MiningWork) (coretypes.BlockNonce, common.Hash, bool) {
	select {
	case <-time.After(time.Duration(delay)):
		return coretypes.EncodeNonce(1), common.Hash{}, true
	case <-ctx.Done():
		return coretypes.BlockNonce{}, common.Hash{}, false
	}
}

func TestRootPoWMinerLocalSlowStakeQuery(t *testing.T) {
	const sealTime = 2 * time.Second
	for _, delay := range []time.Duration{mining.DefaultWorkRefresh - time.Second, mining.DefaultWorkRefresh + time.Second} {
		t.Run(delay.String(), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRootEnvWithConsensus(t, params.ConsensusSimulate, func(cfg *params.PoSWConfig) {
					cfg.StakingEnabled = true
					cfg.WindowSize, cfg.DiffDivider = 1, 2
					cfg.StakePerBlock = big.NewInt(1)
				})
				if err := f.chain.Init(); err != nil {
					t.Fatal(err)
				}
				f.client.onStakes = func(ctx context.Context, _ *big.Int, _ common.Address, _ common.Hash) (*qkcnet.RootChainStakesResult, error) {
					select {
					case <-time.After(delay):
						return &qkcnet.RootChainStakesResult{Stakes: new(uint256.Int)}, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{Search: delayedRootSearch(sealTime)})
				if err := m.StartLocalMining(); err != nil {
					t.Fatal(err)
				}
				defer m.StopLocalMining()

				// Both building the candidate and verifying its seal query stakes.
				time.Sleep(delay + sealTime + delay)
				synctest.Wait()
				if got := f.chain.RootTip().Number; got != 1 {
					t.Fatalf("root height after sealing with a %v stake query: got %d, want 1", delay, got)
				}
			})
		})
	}
}

// waitingRootSearch holds the local work until the search is canceled.
type waitingRootSearch struct{ work *mining.MiningWork }

func (s *waitingRootSearch) Search(ctx context.Context, work *mining.MiningWork) (coretypes.BlockNonce, common.Hash, bool) {
	s.work = work
	<-ctx.Done()
	s.work = nil
	return coretypes.BlockNonce{}, common.Hash{}, false
}

func TestRootPoWMinerLocalHeadChange(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f, _ := newInsertEnv(t)
		search := new(waitingRootSearch)
		m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{Search: search, WorkRefresh: time.Hour})
		if err := m.StartLocalMining(); err != nil {
			t.Fatal(err)
		}
		defer m.StopLocalMining()
		synctest.Wait()
		if search.work == nil || search.work.Number != 1 {
			t.Fatalf("local work on genesis: got %+v, want height 1", search.work)
		}
		tip := f.block(f.genesis, 1)
		if err := f.chain.InsertBlock(tip); err != nil {
			t.Fatal(err)
		}
		// Drain the head event without advancing the work refresh timer.
		synctest.Wait()
		if search.work == nil || search.work.Number != tip.NumberU64()+1 {
			t.Fatalf("local work after head change: got %+v, want height %d", search.work, tip.NumberU64()+1)
		}
		f.cancel()
		f.chain.Close()
		synctest.Wait()
		if search.work != nil {
			t.Fatalf("still mining height %d after closing the chain", search.work.Number)
		}
		m.StopLocalMining()
		if err := m.StartLocalMining(); err == nil {
			t.Fatal("started mining on a closed root chain")
		}
	})
}

func TestRootPoWMinerNotReady(t *testing.T) {
	f := newRootEnv(t)
	m := mining.NewPoWMiner(f.chain, mining.PoWMinerConfig{WorkRefresh: time.Hour})
	coinbase := common.Address{42}
	if work, err := m.GetWork(t.Context(), coinbase); work != nil || !errors.Is(err, errChainNotReady) {
		t.Fatalf("work before Init: got %+v, err %v", work, err)
	}
	if err := f.chain.Init(); err != nil {
		t.Fatal(err)
	}
	cached, err := m.GetWork(t.Context(), coinbase)
	if err != nil {
		t.Fatal(err)
	}
	// Cancel the backend with the same tip and unexpired work in the cache.
	f.cancel()
	if work, err := m.GetWork(t.Context(), coinbase); work != nil || !errors.Is(err, errChainNotReady) {
		t.Fatalf("cached work after shutdown: got %+v, err %v", work, err)
	}
	if err := m.SubmitWork(cached.SealHash, coretypes.BlockNonce{}, common.Hash{}); !errors.Is(err, mining.ErrStaleWork) {
		t.Fatalf("submit work after shutdown: got %v, want ErrStaleWork", err)
	}
}

func TestRootCreateBlockToMineWaitsForDelivery(t *testing.T) {
	for _, test := range []struct {
		name        string
		deliveryErr error
	}{
		{name: "success"},
		{name: "failure", deliveryErr: errors.New("root delivery failed")},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f, _ := newInsertEnv(t)
				parent := f.block(f.genesis, 1)
				delivering, release := make(chan struct{}), make(chan struct{})
				f.client.onBroadcast = func(context.Context, *types.RootBlock) error {
					close(delivering)
					<-release
					return test.deliveryErr
				}
				inserted := make(chan error, 1)
				go func() { inserted <- f.chain.InsertBlock(parent) }()
				<-delivering

				type result struct {
					block *types.RootBlock
					err   error
				}
				built := make(chan result, 1)
				go func() {
					block, err := f.chain.CreateBlockToMine(t.Context(), common.Address{})
					built <- result{block, err}
				}()
				synctest.Wait()
				if len(built) != 0 || len(f.client.calls) != 2 {
					t.Errorf("mining proceeded before root delivery completed: calls %v", f.client.calls)
				}
				close(release)
				if err := <-inserted; !errors.Is(err, test.deliveryErr) {
					t.Fatal("unexpected insert result", err)
				}
				got := <-built
				if test.deliveryErr != nil {
					if got.block != nil || !errors.Is(got.err, errChainNotReady) || len(f.client.calls) != 2 {
						t.Fatalf("mining after failed delivery: block %v, error %v, calls %v", got.block, got.err, f.client.calls)
					}
					return
				}
				if got.err != nil || got.block == nil || got.block.ParentHash() != parent.Hash() {
					t.Fatalf("mining after delivery: block %v, error %v", got.block, got.err)
				}
			})
		})
	}
}

func TestRootCreateBlockToMineCancelsShardRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRootEnv(t)
		if err := f.chain.Init(); err != nil {
			t.Fatal(err)
		}
		f.client.onHeaders = func(ctx context.Context) error {
			f.cancel()
			<-ctx.Done()
			return ctx.Err()
		}
		if block, err := f.chain.CreateBlockToMine(t.Context(), common.Address{}); block != nil || !errors.Is(err, context.Canceled) {
			t.Fatalf("backend shutdown during shard request: block %v, error %v", block, err)
		}
		if block, err := f.chain.CreateBlockToMine(t.Context(), common.Address{}); block != nil || !errors.Is(err, errChainNotReady) {
			t.Fatalf("new request after backend shutdown: block %v, error %v", block, err)
		}
	})
}

// Recovery selects the persisted head on every restart, retaining canonical and
// side-branch queries without rewinding the stored head.
func TestRootRecoveryKeepsPersistedTip(t *testing.T) {
	f := newRootEnv(t)
	a := f.block(f.genesis, 1)
	f.store(a, true)
	b := f.block(a, 2)
	f.store(b, true)
	side := f.block(f.genesis, 3)
	f.store(side, false)
	for range 2 {
		c := f.open()
		if c.RootTip().Hash() != b.Hash() {
			t.Fatal("restart did not select the persisted tip")
		}
		if hash, err := qkcrawdb.ReadRootHeadBlockHash(f.db); err != nil || hash != b.Hash() {
			t.Fatal("recovery changed the persisted head")
		}
		if block, err := c.GetRootBlockByNumber(a.Number()); err != nil || block == nil || block.Hash() != a.Hash() {
			t.Fatal("checkpoint is not available by number", err)
		}
		if block, err := c.GetRootBlockByNumber(b.Number()); err != nil || block == nil || block.Hash() != b.Hash() {
			t.Fatal("number query lost the stored canonical head", err)
		}
		if header, err := c.GetRootHeaderByNumber(b.Number()); err != nil || header == nil || header.Hash() != b.Hash() {
			t.Fatal("number query lost the stored canonical header", err)
		}
		for _, want := range []*types.RootBlock{b, side} {
			if block, err := c.GetRootBlock(want.Hash()); err != nil || block == nil || block.Hash() != want.Hash() {
				t.Fatal("hash query lost a stored branch", err)
			}
		}
	}
}

// A persisted head must reference a stored block; New does not recreate it.
// goquarkchain loadLastState can Reset here; RootChain requires external DB setup.
func TestRootNewRejectsMissingHead(t *testing.T) {
	f := newRootEnv(t)
	if err := qkcrawdb.WriteRootHeadBlockHash(f.db, common.Hash{1}); err != nil {
		t.Fatal(err)
	}
	if _, err := New(f.backendCtx, f.config, f.client, f.db, f.engine); !errors.Is(err, ErrRootDataMissing) {
		t.Fatal("missing head block accepted", err)
	}
}

// Local recovery failures are constructor errors. Repairing the database permits
// another construction attempt without advancing or rewinding the stored head.
func TestRootNewRejectsMissingRecoveryData(t *testing.T) {
	for _, missing := range []string{"canonical index", "stale canonical index", "snapshot", "empty snapshot", "shard confirmation", "body commitment", "stale confirmation"} {
		t.Run(missing, func(t *testing.T) {
			f := newRootEnv(t)
			// Two headers from one shard exercise its last-header confirmation;
			// the other shard keeps its inherited genesis confirmation.
			first := coretypes.CopyHeader(f.genesis.ShardBlockHeaders()[0])
			first.Number, first.ParentHash = big.NewInt(1), f.confirmed["10001"]
			last := coretypes.CopyHeader(first)
			last.Number, last.ParentHash = big.NewInt(2), first.Hash()
			headers := types.ShardBlockHeaders{first, last}
			tip := types.NewRootBlock(f.block(f.genesis, 1).Header(), headers, nil)
			f.confirmed["10001"] = last.Hash()
			qkcrawdb.WriteRootBlock(f.db, tip)
			if err := qkcrawdb.WriteRootHeadBlockHash(f.db, tip.Hash()); err != nil {
				t.Fatal(err)
			}
			if missing != "canonical index" {
				hash := tip.Hash()
				if missing == "stale canonical index" {
					hash = f.genesis.Hash()
				}
				if err := qkcrawdb.WriteRootCanonicalHash(f.db, hash, tip.Number()); err != nil {
					t.Fatal(err)
				}
			}
			switch missing {
			case "canonical index", "stale canonical index", "body commitment":
				if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, tip.Hash(), f.confirmed); err != nil {
					t.Fatal(err)
				}
				if missing == "body commitment" {
					qkcrawdb.WriteRootBlock(f.db, tip.WithBody(headers[:1], nil))
				}
			case "stale confirmation":
				confirmed := map[string]common.Hash{"10001": first.Hash(), "10002": f.confirmed["10002"]}
				if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, tip.Hash(), confirmed); err != nil {
					t.Fatal(err)
				}
			case "empty snapshot":
				if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, tip.Hash(), nil); err != nil {
					t.Fatal(err)
				}
			case "shard confirmation":
				if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, tip.Hash(), map[string]common.Hash{"10001": f.confirmed["10001"]}); err != nil {
					t.Fatal(err)
				}
			}
			if chain, err := New(f.backendCtx, f.config, f.client, f.db, f.engine); err == nil || chain != nil {
				t.Fatal("invalid persisted tip recovery data accepted", err)
			}
			qkcrawdb.WriteRootBlock(f.db, tip)
			if err := qkcrawdb.WriteRootCanonicalHash(f.db, tip.Hash(), tip.Number()); err != nil {
				t.Fatal(err)
			}
			if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, tip.Hash(), f.confirmed); err != nil {
				t.Fatal(err)
			}
			if c := f.open(); c.RootTip().Hash() != tip.Hash() {
				t.Fatal("recovery after repair did not select the persisted tip")
			}
			if hash, err := qkcrawdb.ReadRootHeadBlockHash(f.db); err != nil || hash != tip.Hash() {
				t.Fatal("recovery changed the persisted head", err)
			}
		})
	}
}

func TestRootNewRejectsUnexpectedConfirmationChains(t *testing.T) {
	for _, replace := range []bool{false, true} {
		name := "extra chain"
		if replace {
			name = "replacement chain"
		}
		t.Run(name, func(t *testing.T) {
			f := newRootEnv(t)
			confirmed := map[string]common.Hash{
				"10001": f.confirmed["10001"],
				"10002": f.confirmed["10002"],
				"10003": {1},
			}
			if replace {
				delete(confirmed, "10002")
			}
			if err := qkcrawdb.WriteRootConfirmedShardBlocks(f.db, f.genesis.Hash(), confirmed); err != nil {
				t.Fatal(err)
			}
			if chain, err := New(f.backendCtx, f.config, f.client, f.db, f.engine); err == nil || chain != nil {
				t.Fatal("unexpected confirmation chain accepted", err)
			}
		})
	}
}

func TestRootReadErrors(t *testing.T) {
	f := newRootEnv(t)
	if confirmed, err := f.chain.GetLastConfirmedShardBlocks(common.Hash{1}); confirmed != nil || err == nil {
		t.Fatal("missing confirmations returned data or no error", confirmed, err)
	}
	failure := errors.New("database failed")
	f.db.readErr = failure
	if chain, err := New(f.backendCtx, f.config, f.client, f.db, f.engine); !errors.Is(err, failure) || chain != nil {
		t.Fatal("head read failure accepted", err)
	}
	if confirmed, err := f.chain.GetLastConfirmedShardBlocks(f.genesis.Hash()); confirmed != nil || !errors.Is(err, failure) || errors.Is(err, ErrRootDataMissing) {
		t.Fatal("confirmation read failure misclassified or lost its cause", confirmed, err)
	}
}

func TestRootInitGenesis(t *testing.T) {
	f := newRootEnv(t)
	if f.chain.Ready() {
		t.Fatal("New initialized the cluster")
	}
	if err := f.chain.Init(); err != nil || !f.chain.Ready() {
		t.Fatal("cluster initialization failed", err)
	}
	if len(f.client.checkpoints) != 1 || f.client.checkpoints[0] != f.genesis.Hash() || len(f.client.broadcasts) != 0 {
		t.Fatal("genesis startup did not only initialize shards")
	}
	f.db.readErr = errors.New("successful Init should not read again")
	if err := f.chain.Init(); err != nil || len(f.client.calls) != 1 {
		t.Fatal("successful Init was not idempotent", err)
	}
	f.cancel()
	if f.chain.Ready() {
		t.Fatal("backend cancellation left the chain ready")
	}
	if err := f.chain.Init(); !errors.Is(err, context.Canceled) {
		t.Fatal("Init ignored backend cancellation", err)
	}
}

// Without pending broadcasts, PING carries the complete persisted tip and
// startup does not broadcast roots.
func TestRootInitUsesPersistedTip(t *testing.T) {
	f := newRootEnv(t)
	a := f.block(f.genesis, 1)
	f.store(a, true)
	b := f.block(a, 2).WithBody(nil, []byte("persisted tip"))
	f.store(b, true)
	c := f.open()
	if c.RootTip().Hash() != b.Hash() || c.Ready() || len(f.client.calls) != 0 {
		t.Fatal("local recovery did not select the persisted tip before cluster initialization")
	}
	f.client.onPing = func(_ context.Context, block *types.RootBlock) error {
		if c.Ready() || block.Hash() != b.Hash() || string(block.TrackingData()) != "persisted tip" {
			t.Fatal("PING did not carry the complete persisted tip before readiness")
		}
		return nil
	}
	if err := c.Init(); err != nil || !c.Ready() || c.RootTip().Hash() != b.Hash() {
		t.Fatal("initialization at persisted tip failed", err)
	}
	if len(f.client.calls) != 1 || f.client.calls[0] != "ping" || len(f.client.broadcasts) != 0 {
		t.Fatal("startup must only initialize shards with PING at the persisted tip")
	}
	if hash, err := qkcrawdb.ReadRootHeadBlockHash(f.db); err != nil || hash != b.Hash() {
		t.Fatal("startup changed the persisted head", err)
	}
}

// PING failures and cancellation keep the chain unready without changing its tip.
func TestRootInitFailure(t *testing.T) {
	for _, stage := range []string{"ping", "cancel before init", "cancel ping"} {
		t.Run(stage, func(t *testing.T) {
			f := newRootEnv(t)
			failure := errors.New("startup failed")
			switch stage {
			case "ping":
				f.client.pingErr = failure
			case "cancel before init":
				failure = context.Canceled
				f.cancel()
			case "cancel ping":
				failure = context.Canceled
				f.client.onPing = func(ctx context.Context, _ *types.RootBlock) error { f.cancel(); return ctx.Err() }
			}
			if err := f.chain.Init(); !errors.Is(err, failure) || f.chain.Ready() {
				t.Fatal("failed startup lost the error or published readiness", err)
			}
			if f.chain.RootTip().Hash() != f.genesis.Hash() || len(f.client.broadcasts) != 0 {
				t.Fatal("failed startup changed the tip or broadcast a block")
			}
			if stage == "cancel before init" && len(f.client.calls) != 0 {
				t.Fatal("canceled startup made cluster RPCs")
			}
		})
	}
}

// Concurrent callers reuse successful initialization after acquiring the lock.
func TestRootInitConcurrentCallers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRootEnv(t)
		started, release := make(chan struct{}), make(chan struct{})
		f.client.onPing = func(context.Context, *types.RootBlock) error {
			close(started)
			<-release
			return nil
		}
		results := make(chan error, 3)
		go func() { results <- f.chain.Init() }()
		<-started
		for range 2 {
			go func() { results <- f.chain.Init() }()
		}
		synctest.Wait()
		if f.chain.Ready() || f.chain.RootTip() == nil {
			t.Fatal("cluster readiness was not separate from local recovery")
		}
		close(release)
		for range 3 {
			if err := <-results; err != nil {
				t.Fatal("concurrent initialization failed", err)
			}
		}
		if !f.chain.Ready() || len(f.client.calls) != 1 {
			t.Fatal("concurrent callers repeated initialization or lost readiness")
		}
	})
}

func TestRootCloseWaitsForInit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRootEnv(t)
		started, release := make(chan struct{}), make(chan struct{})
		f.client.onPing = func(ctx context.Context, _ *types.RootBlock) error {
			close(started)
			<-ctx.Done()
			<-release // RPC cleanup must finish before Close returns.
			return ctx.Err()
		}
		initialized := make(chan error, 1)
		go func() { initialized <- f.chain.Init() }()
		<-started
		f.cancel() // The backend owns cancellation, before calling Close.
		closed := make(chan struct{}, 2)
		go func() {
			f.chain.Close()
			closed <- struct{}{}
		}()
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("Close returned before initialization finished")
		default:
		}
		// Start the second closer after Wait: sync.Once's mutex wait is not
		// considered durably blocked by synctest.
		go func() {
			f.chain.Close()
			closed <- struct{}{}
		}()
		close(release)
		if err := <-initialized; !errors.Is(err, context.Canceled) {
			t.Fatal("backend cancellation did not reach the initialization RPC", err)
		}
		for range 2 {
			<-closed
		}
		f.chain.Close()
		if f.chain.Ready() {
			t.Fatal("closed chain remained ready")
		}
		if err := f.chain.Init(); !errors.Is(err, errChainStopped) {
			t.Fatal("closed chain accepted initialization", err)
		}
	})
}

func TestRootCloseWaitsForWrites(t *testing.T) {
	for _, operation := range []string{"init", "insert"} {
		t.Run(operation, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRootEnv(t)
				block := f.block(f.genesis, 1)
				started, release := make(chan struct{}), make(chan struct{})
				holdRPC := func(context.Context, *types.RootBlock) error {
					close(started)
					<-release
					return nil
				}
				write := func() error { return f.chain.Init() }
				if operation == "init" {
					f.client.onPing = holdRPC
				} else {
					f.engine = &insertEngine{RootEngine: f.engine}
					f.chain.engine = f.engine
					if err := f.chain.Init(); err != nil {
						t.Fatal(err)
					}
					f.client.onBroadcast = holdRPC
					write = func() error { return f.chain.InsertBlock(block) }
				}
				written := make(chan error, 1)
				go func() { written <- write() }()
				<-started
				if f.chain.Ready() != (operation == "insert") {
					t.Fatal("unexpected readiness before Close")
				}
				closed := make(chan struct{}, 2)
				go func() {
					f.chain.Close()
					closed <- struct{}{}
				}()
				synctest.Wait()
				if !f.chain.stopping.Load() || f.chain.Ready() {
					t.Fatal("Close did not disable readiness before waiting for the write")
				}
				select {
				case <-closed:
					t.Fatal("Close returned before the write finished")
				default:
				}
				// Start the second closer after Wait: sync.Once's mutex wait is not
				// considered durably blocked by synctest.
				go func() {
					f.chain.Close()
					closed <- struct{}{}
				}()
				close(release)
				if err := <-written; err != nil {
					t.Fatal(err)
				}
				for range 2 {
					<-closed
				}
				f.chain.Close()
				if !f.chain.initialized.Load() || f.chain.Ready() {
					t.Fatal("closed chain lost initialization or remained ready")
				}
				if err := f.chain.Init(); !errors.Is(err, errChainStopped) {
					t.Fatal("closed chain accepted initialization", err)
				}
				if err := f.chain.InsertBlock(block); !errors.Is(err, errChainStopped) {
					t.Fatal("closed chain accepted insertion", err)
				}
				if candidate, err := f.chain.CreateBlockToMine(t.Context(), common.Address{}); candidate != nil || !errors.Is(err, errChainNotReady) {
					t.Fatalf("mining after Close: candidate %v, error %v", candidate, err)
				}
			})
		})
	}
}

func TestRootInitRecordsSuccessfulPingAfterBackendCancellation(t *testing.T) {
	f := newRootEnv(t)
	f.client.onPing = func(context.Context, *types.RootBlock) error { f.cancel(); return nil }
	if err := f.chain.Init(); err != nil {
		t.Fatal("successful PING did not complete initialization", err)
	}
	if !f.chain.initialized.Load() || f.chain.Ready() {
		t.Fatal("initialization must be recorded without reporting readiness after cancellation")
	}
}

func TestRootNewRequiresBackendContext(t *testing.T) {
	f := newRootEnv(t)
	if chain, err := New(nil, f.config, f.client, f.db, f.engine); chain != nil || err == nil {
		t.Fatal("missing backend context accepted", err)
	}
}

func TestRootShardIncomePersistenceAndErrors(t *testing.T) {
	f := newRootEnv(t)
	hash := common.Hash{9}
	if err := f.chain.AddShardBlockCoinbaseAmount(hash, uint256.NewInt(0)); err != nil {
		t.Fatal(err)
	}
	// Income reports must not reenter the chain write lock, and must survive a
	// RootChain restart independently of whether their shard block is canonical.
	f.chain = f.open()
	if !f.chain.chainmu.TryLock() {
		t.Fatal("chain already closed")
	}
	defer f.chain.chainmu.Unlock()
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(hash); err != nil || amount == nil || !amount.IsZero() {
		t.Fatal("stored zero income was lost", amount, err)
	}
	if known, err := f.chain.HasValidatedShardBlock(hash); err != nil || !known {
		t.Fatal("zero income was treated as an unvalidated block", known, err)
	}
	if err := f.chain.AddShardBlockCoinbaseAmount(hash, uint256.NewInt(42)); err != nil {
		t.Fatal(err)
	}
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(hash); err != nil || amount == nil || amount.Uint64() != 42 {
		t.Fatal("repeated income report did not overwrite", amount, err)
	}
	f.db.syncErr = errors.New("report sync failed")
	other := common.Hash{11}
	if err := f.chain.AddShardBlockCoinbaseAmount(other, uint256.NewInt(1)); !errors.Is(err, f.db.syncErr) {
		t.Fatal("report acknowledged despite sync failure", err)
	}
	if known, err := f.chain.HasValidatedShardBlock(other); err != nil || !known {
		t.Fatal("report must be written before sync", known, err)
	}
	f.db.syncErr = nil
	failure := errors.New("income storage failed")
	f.db.putErr = failure
	if err := f.chain.AddShardBlockCoinbaseAmount(hash, uint256.NewInt(99)); !errors.Is(err, failure) {
		t.Fatal("write error lost", err)
	}
	f.db.putErr = nil
	for _, stage := range []string{"has", "get"} {
		if stage == "has" {
			f.db.hasErr = failure
		} else {
			f.db.readErr = failure
		}
		if amount, err := f.chain.GetShardBlockCoinbaseAmount(hash); amount != nil || !errors.Is(err, failure) {
			t.Fatal("failed report read was treated as unreported", stage, amount, err)
		}
		known, err := f.chain.HasValidatedShardBlock(hash)
		if stage == "has" {
			if known || !errors.Is(err, failure) {
				t.Fatal("validation lookup lost the storage error", known, err)
			}
		} else if !known || err != nil {
			t.Fatal("validation lookup unnecessarily read the amount", known, err)
		}
		f.db.hasErr, f.db.readErr = nil, nil
	}
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(hash); err != nil || amount == nil || amount.Uint64() != 42 {
		t.Fatal("failed write changed persisted income", amount, err)
	}
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(common.Hash{10}); amount != nil || err != nil {
		t.Fatal("unreported block returned data or error", amount, err)
	}
	if known, err := f.chain.HasValidatedShardBlock(common.Hash{10}); known || err != nil {
		t.Fatal("unreported block was treated as validated", known, err)
	}
}

func TestRootTipWithLockWaitsForWrites(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		f := newRootEnv(t)
		if tip, err := f.chain.GetRootTipWithLock(); err != nil || tip.Hash() != f.genesis.Hash() || f.chain.Ready() {
			t.Fatal("locked tip should also be available before Init", tip, err)
		}
		if !f.chain.chainmu.TryLock() {
			t.Fatal("chain already closed")
		}
		// Model an import which has published its local tip but still holds the
		// write lock while delivering the root to shards.
		next := f.block(f.genesis, 1).Header()
		f.chain.tip.Store(next)
		tips := make(chan *types.RootBlockHeader, 1)
		errs := make(chan error, 1)
		go func() {
			tip, err := f.chain.GetRootTipWithLock()
			tips <- tip
			errs <- err
		}()
		synctest.Wait()
		select {
		case <-tips:
			t.Fatal("locked tip returned before delivery finished")
		default:
		}
		if f.chain.RootTip() != next {
			t.Fatal("atomic tip query blocked or lost the locally published tip")
		}
		f.chain.chainmu.Unlock()
		if tip, err := <-tips, <-errs; tip != next || err != nil {
			t.Fatal("wrong tip after delivery", tip, err)
		}
		f.chain.Close()
		if tip, err := f.chain.GetRootTipWithLock(); tip != nil || err != errChainStopped {
			t.Fatal("closed chain returned a locked tip", tip, err)
		}
	})
}

func TestRootChainStakeQuery(t *testing.T) {
	f := newRootEnv(t)
	id, hash, coinbase := big.NewInt(10002), common.Hash{9}, common.Address{10}
	want := &qkcnet.RootChainStakesResult{Stakes: uint256.NewInt(123), Signer: common.Address{11}}
	var rpcCtx context.Context
	f.client.onStakes = func(ctx context.Context, gotID *big.Int, gotCoinbase common.Address, gotHash common.Hash) (*qkcnet.RootChainStakesResult, error) {
		rpcCtx = ctx
		if gotID.Cmp(id) != 0 || gotCoinbase != coinbase || gotHash != hash {
			t.Fatal("stake query changed the requested shard, block or account")
		}
		if deadline, ok := ctx.Deadline(); !ok || !deadline.After(time.Now()) {
			t.Fatal("stake query has no usable deadline")
		}
		// A shard can report a block while consensus is waiting for its RPC.
		if err := f.chain.AddShardBlockCoinbaseAmount(hash, uint256.NewInt(0)); err != nil {
			t.Fatal(err)
		}
		return want, nil
	}
	if !f.chain.chainmu.TryLock() {
		t.Fatal("chain already closed")
	}
	amount, signer, err := f.chain.GetRootChainStakes(t.Context(), id, hash, coinbase)
	f.chain.chainmu.Unlock()
	if err != nil || amount == nil || !amount.Eq(want.Stakes) || signer != want.Signer {
		t.Fatal("stake response changed", amount, signer, err)
	}
	if !errors.Is(rpcCtx.Err(), context.Canceled) {
		t.Fatal("stake query context leaked after returning")
	}
	failure := &wire.RemoteError{Code: 7}
	for _, stage := range []string{"zero", "missing response", "missing stakes", "rpc error"} {
		f.client.onStakes = func(context.Context, *big.Int, common.Address, common.Hash) (*qkcnet.RootChainStakesResult, error) {
			switch stage {
			case "missing response":
				return nil, nil
			case "missing stakes":
				return &qkcnet.RootChainStakesResult{}, nil
			case "rpc error":
				return nil, failure
			default:
				return &qkcnet.RootChainStakesResult{Stakes: uint256.NewInt(0)}, nil
			}
		}
		amount, signer, err := f.chain.GetRootChainStakes(t.Context(), id, hash, coinbase)
		if stage == "zero" {
			if err != nil || amount == nil || !amount.IsZero() || signer != (common.Address{}) {
				t.Fatal("valid zero stakes or unset signer rejected", amount, signer, err)
			}
		} else if amount != nil || err == nil || (stage == "rpc error" && !errors.Is(err, failure)) {
			t.Fatal("missing or failed stake response accepted", stage, amount, err)
		}
		if stage == "rpc error" {
			var remote *wire.RemoteError
			if !errors.As(err, &remote) || remote.Code != failure.Code {
				t.Fatal("remote error code lost after wrapping", err)
			}
		}
	}
}

func TestRootChainStakeQueryCancellation(t *testing.T) {
	for _, stage := range []string{"already canceled", "backend shutdown", "timeout"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRootEnv(t)
				if stage == "already canceled" {
					f.cancel()
				}
				f.client.onStakes = func(ctx context.Context, _ *big.Int, _ common.Address, _ common.Hash) (*qkcnet.RootChainStakesResult, error) {
					if stage == "backend shutdown" {
						f.cancel()
					}
					<-ctx.Done()
					return nil, ctx.Err()
				}
				want := context.Canceled
				if stage == "timeout" {
					want = context.DeadlineExceeded
				}
				if amount, _, err := f.chain.GetRootChainStakes(t.Context(), big.NewInt(10001), common.Hash{9}, common.Address{}); amount != nil || !errors.Is(err, want) {
					t.Fatal("stake query did not observe cancellation", amount, err)
				}
				if stage == "already canceled" && len(f.client.calls) != 0 {
					t.Fatal("canceled backend started a cluster RPC")
				}
				if stage == "timeout" {
					// A read timeout expires only this query, not the backend or
					// future queries against the same confirmed shard state.
					f.client.onStakes = func(ctx context.Context, _ *big.Int, _ common.Address, _ common.Hash) (*qkcnet.RootChainStakesResult, error) {
						return &qkcnet.RootChainStakesResult{Stakes: uint256.NewInt(1)}, ctx.Err()
					}
					if amount, _, err := f.chain.GetRootChainStakes(t.Context(), big.NewInt(10001), common.Hash{9}, common.Address{}); err != nil || amount == nil || amount.Uint64() != 1 {
						t.Fatal("query timeout affected subsequent stake queries", amount, err)
					}
				}
			})
		})
	}
}

// Interrupted delivery can leave either the canonical tip or a side root pending.
// PING covers the former; the latter must replay before readiness is published.
func TestRootCommittingRecovery(t *testing.T) {
	for _, side := range []bool{false, true} {
		name := "canonical tip"
		if side {
			name = "side root"
		}
		t.Run(name, func(t *testing.T) {
			f := newRootEnv(t)
			tip := f.block(f.genesis, 1)
			f.store(tip, true)
			pending := tip
			if side {
				pending = f.block(f.genesis, 3)
				f.store(pending, false)
			}
			if err := qkcrawdb.WriteRootCommittingHash(f.db, pending.Hash()); err != nil {
				t.Fatal(err)
			}
			f.chain.Close()
			f.chain = f.open()
			f.client.onPing = func(_ context.Context, block *types.RootBlock) error {
				if block.Hash() != tip.Hash() || f.chain.Ready() {
					t.Fatal("PING did not initialize the persisted tip before replay")
				}
				return nil
			}
			f.client.onBroadcast = func(_ context.Context, block *types.RootBlock) error {
				if !reflect.DeepEqual(f.client.calls, []string{"ping", "broadcast"}) || block.Hash() != pending.Hash() || f.chain.Ready() {
					t.Fatal("pending root was not replayed after PING and before readiness")
				}
				if hash, err := qkcrawdb.ReadRootCommittingHash(f.db); err != nil || hash != pending.Hash() {
					t.Fatal("recovery marker cleared before acknowledgement", hash, err)
				}
				return nil
			}
			if err := f.chain.Init(); err != nil || !f.chain.Ready() {
				t.Fatal("recovery failed:", err)
			}
			want := []string{"ping"}
			if side {
				want = append(want, "broadcast")
			}
			if !reflect.DeepEqual(f.client.calls, want) || f.chain.RootTip().Hash() != tip.Hash() {
				t.Fatal("unexpected recovery calls or tip", f.client.calls)
			}
			if hash, err := qkcrawdb.ReadRootCommittingHash(f.db); err != nil || hash != (common.Hash{}) {
				t.Fatal("recovery did not clear the marker", hash, err)
			}
		})
	}
}

func TestRootCommittingRecoveryResults(t *testing.T) {
	for _, stage := range []string{"missing block", "changed header", "corrupt block", "broadcast", "clear"} {
		t.Run(stage, func(t *testing.T) {
			f := newRootEnv(t)
			pending := f.block(f.genesis, 2)
			if stage != "missing block" {
				f.store(pending, false)
			}
			if err := qkcrawdb.WriteRootCommittingHash(f.db, pending.Hash()); err != nil {
				t.Fatal(err)
			}
			failure := errors.New("recovery failed")
			switch stage {
			case "changed header":
				header := pending.Header()
				header.Nonce++
				changed := types.NewRootBlock(header, nil, nil)
				// The replay hash check also covers values returned from the cache.
				f.chain.blockCache.Add(pending.Hash(), changed)
			case "corrupt block":
				qkcrawdb.WriteRootBlock(f.db, pending.WithBody(f.genesis.ShardBlockHeaders(), nil))
			case "broadcast":
				f.client.broadcastErr = failure
			case "clear":
				f.db.deleteErr = failure
			}
			err := f.chain.Init()
			if stage == "clear" {
				if err != nil || !f.chain.Ready() {
					t.Fatal("cleanup failure prevented successful recovery:", err)
				}
			} else {
				if err == nil || (stage == "broadcast" && !errors.Is(err, failure)) {
					t.Fatal("recovery failure lost:", err)
				}
				if f.chain.Ready() {
					t.Fatal("failed recovery published readiness")
				}
			}
			f.db.deleteErr = nil
			if hash, err := qkcrawdb.ReadRootCommittingHash(f.db); err != nil || hash != pending.Hash() {
				t.Fatal("failed recovery discarded the pending root", hash, err)
			}
		})
	}
}

func TestRootInitializationRPCDeadlines(t *testing.T) {
	for _, stage := range []string{"checkpoint", "replay"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				f := newRootEnv(t)
				pending := f.block(f.genesis, 2)
				f.store(pending, false)
				if err := qkcrawdb.WriteRootCommittingHash(f.db, pending.Hash()); err != nil {
					t.Fatal(err)
				}
				var rpcCtx context.Context
				blockedRPC := func(ctx context.Context, _ *types.RootBlock) error {
					rpcCtx = ctx
					deadline, ok := ctx.Deadline()
					if !ok || deadline.Sub(time.Now()) != rpcTimeout {
						t.Fatal("startup RPC must have its own deadline")
					}
					<-ctx.Done()
					return ctx.Err()
				}
				if stage == "checkpoint" {
					f.client.onPing = blockedRPC
				} else {
					f.client.onPing = func(ctx context.Context, _ *types.RootBlock) error {
						rpcCtx = ctx
						time.Sleep(rpcTimeout / 2)
						return nil
					}
					f.client.onBroadcast = func(ctx context.Context, block *types.RootBlock) error {
						if !errors.Is(rpcCtx.Err(), context.Canceled) {
							t.Fatal("checkpoint context not released before replay")
						}
						return blockedRPC(ctx, block)
					}
				}
				if err := f.chain.Init(); !errors.Is(err, context.DeadlineExceeded) || f.chain.Ready() {
					t.Fatalf("startup timeout: ready %t, error %v", f.chain.Ready(), err)
				}
				if f.backendCtx.Err() != nil || !errors.Is(rpcCtx.Err(), context.DeadlineExceeded) {
					t.Fatal("RPC timeout canceled the backend or lost its cause")
				}
				if hash, err := qkcrawdb.ReadRootCommittingHash(f.db); err != nil || hash != pending.Hash() {
					t.Fatalf("timeout changed the pending marker: %s, %v", hash, err)
				}
				if f.chain.RootTip().Hash() != f.genesis.Hash() {
					t.Fatal("timeout changed the persisted tip")
				}
			})
		})
	}
}

func TestRootShardReportSource(t *testing.T) {
	f := newRootEnv(t)
	if err := f.chain.Init(); err != nil {
		t.Fatal(err)
	}
	header := coretypes.CopyHeader(f.genesis.ShardBlockHeaders()[0])
	extra, err := header.QKCExtra()
	if err != nil {
		t.Fatal(err)
	}
	id := extra.ChainID
	// A valid report establishes the amount that rejected reports must preserve.
	if err := f.chain.AddShardBlockHeader(id, header, uint256.NewInt(42)); err != nil {
		t.Fatal(err)
	}
	for _, source := range []*big.Int{nil, big.NewInt(10002)} {
		if err := f.chain.AddShardBlockHeader(source, header, uint256.NewInt(99)); err == nil {
			t.Fatalf("accepted reporting shard %v for header from %v", source, id)
		}
	}
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(header.Hash()); err != nil || amount == nil || amount.Uint64() != 42 {
		t.Fatalf("rejected report overwrote stored amount: %v, %v", amount, err)
	}
	header.Extra = []byte{1}
	if err := f.chain.AddShardBlockHeader(id, header, uint256.NewInt(99)); err == nil {
		t.Fatal("accepted malformed QKC extra")
	}
	if amount, err := f.chain.GetShardBlockCoinbaseAmount(header.Hash()); err != nil || amount != nil {
		t.Fatalf("malformed report persisted: %v, %v", amount, err)
	}
	if err := f.chain.AddShardBlockHeader(id, nil, uint256.NewInt(99)); err == nil {
		t.Fatal("accepted missing header")
	}
}
