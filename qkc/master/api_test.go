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
	"errors"
	"math"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/mining"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/holiman/uint256"
)

// TestAPIBackendQueries covers canonical selectors, side-branch hash lookups,
// missing data, unsupported heights and cancellation without requiring readiness.
func TestAPIBackendQueries(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	genesis := seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	api := b.APIBackend
	// Queue a heavier tip before Start so the worker cannot finish it during the query.
	target := genesis.Header().CreateBlockToAppend(nil, nil, nil, nil, nil)
	if err := b.synchronizer.AddTask(1, target.Header()); err != nil {
		t.Fatal(err)
	}
	if syncing, err := api.IsSyncing(t.Context()); err != nil || !syncing {
		t.Fatalf("queued root sync: %v, %v", syncing, err)
	}
	b.synchronizer.CancelPeerSync(1)
	for _, number := range []rpc.BlockNumber{rpc.LatestBlockNumber, rpc.EarliestBlockNumber, 0} {
		header, err := api.HeaderByNumber(t.Context(), number)
		if err != nil || header == nil || header.Hash() != genesis.Hash() {
			t.Fatalf("header %s: %v, %v", number, header, err)
		}
		block, err := api.BlockByNumber(t.Context(), number)
		if err != nil || block == nil || block.Hash() != genesis.Hash() {
			t.Fatalf("block %s: %v, %v", number, block, err)
		}
	}
	for _, number := range []rpc.BlockNumber{
		rpc.PendingBlockNumber, rpc.SafeBlockNumber, rpc.FinalizedBlockNumber, -6, math.MaxUint32 + 1,
	} {
		if _, err := api.HeaderByNumber(t.Context(), number); err == nil {
			t.Fatalf("unsupported header selector accepted: %s", number)
		}
		if _, err := api.BlockByNumber(t.Context(), number); err == nil {
			t.Fatalf("unsupported block selector accepted: %s", number)
		}
	}
	if header, err := api.HeaderByNumber(t.Context(), 1); header != nil || err != nil {
		t.Fatalf("missing header: %v, %v", header, err)
	}
	if block, err := api.BlockByNumber(t.Context(), math.MaxUint32); block != nil || err != nil {
		t.Fatalf("missing block at maximum height: %v, %v", block, err)
	}
	// Store a noncanonical block to distinguish hash lookup from height lookup.
	header := genesis.Header()
	header.Extra = []byte{1}
	side := qkctypes.NewRootBlock(header, nil, nil)
	if err := qkcrawdb.WriteRootBlockWithError(b.db, side); err != nil {
		t.Fatal(err)
	}
	for _, hash := range []common.Hash{genesis.Hash(), side.Hash(), {0xff}} {
		header, headerErr := api.HeaderByHash(t.Context(), hash)
		block, blockErr := api.BlockByHash(t.Context(), hash)
		if headerErr != nil || blockErr != nil {
			t.Fatal(headerErr, blockErr)
		}
		if hash == (common.Hash{0xff}) {
			if header != nil || block != nil {
				t.Fatal("unknown hash returned data")
			}
		} else if header == nil || block == nil || header.Hash() != hash || block.Hash() != hash {
			t.Fatal("hash lookup returned another block")
		}
	}
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	if _, err := api.IsSyncing(ctx); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled sync query: %v", err)
	}
	if _, err := api.HeaderByNumber(ctx, 0); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled query: %v", err)
	}
	if _, err := api.BlockByHash(ctx, genesis.Hash()); !errors.Is(err, context.Canceled) {
		t.Fatalf("canceled hash query: %v", err)
	}
	// Node invokes Backend.Stop only for a started lifecycle.
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	waitBackendReady(t, b)
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	if _, err := api.BlockByNumber(t.Context(), rpc.LatestBlockNumber); !errors.Is(err, context.Canceled) {
		t.Fatalf("query after shutdown: %v", err)
	}
}

// Build valid query fixtures through the existing builder.
func nextAPITestBlock(t *testing.T, b *Backend, cfg *config.MasterConfig) *qkctypes.RootBlock {
	t.Helper()
	builder, err := root.NewRootBlockBuilder(cfg.Genesis.Config, b.chain, b.engine, nil)
	if err != nil {
		t.Fatal(err)
	}
	block, err := builder.BuildBlock(t.Context(), root.RootBlockArgs{
		Parent: b.chain.RootTip(), ShardHeaders: map[string][]*coretypes.Header{},
	})
	if err != nil {
		t.Fatal(err)
	}
	return block
}

// TestMasterRPCQueries checks real node registration after cluster setup,
// hex JSON encoding, null results and exclusion of internal mutation methods.
func TestMasterRPCQueries(t *testing.T) {
	stack := newTestNode(t, "pebble")
	cfg, _ := newTestConfig(t, new(testShard))
	cfg.Node.EnableMiningRPC = false
	genesis := seedRoot(t, stack, cfg)
	b := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	client := stack.Attach()
	defer client.Close()
	var syncing bool
	if err := client.CallContext(testContext(t), &syncing, "root_isSyncing"); err != nil || syncing {
		t.Fatalf("idle root sync: %v, %v", syncing, err)
	}
	for _, query := range []struct {
		method string
		arg    interface{}
		block  bool
	}{
		{"root_getHeaderByNumber", "latest", false},
		{"root_getHeaderByHash", genesis.Hash(), false},
		{"root_getBlockByNumber", "earliest", true},
		{"root_getBlockByHash", genesis.Hash(), true},
	} {
		var got map[string]interface{}
		if err := client.CallContext(testContext(t), &got, query.method, query.arg); err != nil {
			t.Fatal(err)
		}
		for field, want := range map[string]interface{}{
			"hash": genesis.Hash().Hex(), "version": "0x0", "number": "0x0",
			"timestamp": "0x1", "difficulty": "0x64", "totalDifficulty": "0x64",
			"coinbaseAmount": "0x0", "extraData": "0x", "nonce": "0x0",
			"signature": "0x" + strings.Repeat("00", 65),
		} {
			if got[field] != want {
				t.Fatalf("%s %s: got %v, want %v", query.method, field, got[field], want)
			}
		}
		if query.block {
			headers, ok := got["shardBlockHeaders"].([]interface{})
			if !ok || len(headers) != 1 {
				t.Fatalf("missing shard headers: %v", got["shardBlockHeaders"])
			}
			shard := headers[0].(map[string]interface{})
			if shard["hash"] != genesis.ShardBlockHeaders()[0].Hash().Hex() || shard["number"] != "0x0" {
				t.Fatal("shard header did not use existing JSON encoding")
			}
			if got["trackingData"] != "0x" || got["size"] != hexutil.EncodeUint64(genesis.Size()) {
				t.Fatal("incorrect root body encoding")
			}
		} else if _, ok := got["shardBlockHeaders"]; ok {
			t.Fatal("header query included the block body")
		}
	}
	var result interface{}
	for _, query := range []struct {
		method string
		arg    interface{}
	}{
		{"root_getHeaderByNumber", "0x1"},
		{"root_getBlockByNumber", "0x1"},
		{"root_getHeaderByHash", common.Hash{0xff}},
		{"root_getBlockByHash", common.Hash{0xff}},
	} {
		if err := client.CallContext(testContext(t), &result, query.method, query.arg); err != nil || result != nil {
			t.Fatalf("missing RPC data: %v, %v", result, err)
		}
	}
	for _, selector := range []string{"pending", "safe", "finalized", "0x100000000"} {
		if err := client.CallContext(testContext(t), &result, "root_getBlockByNumber", selector); err == nil {
			t.Fatalf("unsupported selector accepted: %s", selector)
		}
	}
	for _, method := range []string{"root_insertMinedBlock", "root_setHead", "root_getWork", "root_submitWork"} {
		err := client.CallContext(testContext(t), &result, method)
		var rpcErr rpc.Error
		if !errors.As(err, &rpcErr) || rpcErr.ErrorCode() != -32601 {
			t.Fatalf("unexpected method enabled: %s: %v", method, err)
		}
	}
	waitBackendReady(t, b)
	block := nextAPITestBlock(t, b, cfg)
	if err := b.RootChain().InsertBlock(block); err != nil {
		t.Fatal(err)
	}
	var got map[string]interface{}
	if err := client.CallContext(testContext(t), &got, "root_getBlockByNumber", "latest"); err != nil {
		t.Fatal(err)
	}
	if got["hash"] != block.Hash().Hex() || got["number"] != "0x1" || len(got["shardBlockHeaders"].([]interface{})) != 0 {
		t.Fatal("latest block or empty shard header list encoded incorrectly")
	}
}

func TestMasterMiningRPC(t *testing.T) {
	defaultCoinbase, stakedCoinbase := common.Address{1}, common.Address{2}
	signer, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	delivered := make(chan common.Hash, 2)
	cfg, _ := newTestConfig(t, &testShard{
		addRoot: func(block *qkctypes.RootBlock) { delivered <- block.Hash() },
		stakes: func(address common.Address, _ common.Hash) (*uint256.Int, common.Address, error) {
			if address == stakedCoinbase {
				return uint256.NewInt(100), crypto.PubkeyToAddress(signer.PublicKey), nil
			}
			return new(uint256.Int), common.Address{}, nil
		},
	})
	cfg.Node.EnableMiningRPC = true
	cfg.Node.CoinbaseAddress = defaultCoinbase
	cfg.Genesis.Config.ConsensusType = params.ConsensusEthash
	posw := cfg.Genesis.Config.PoSW
	posw.StakingEnabled = true
	posw.WindowSize, posw.DiffDivider = 2, 100
	posw.StakePerBlock = uint256.NewInt(100).ToBig()
	stack := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.HTTPHost = "127.0.0.1"
		cfg.HTTPModules = []string{"root"}
	})
	b := newTestBackend(t, stack, cfg)
	// Master HTTP opens only after InitCluster. Check earlier calls directly.
	if _, err := b.APIBackend.GetWork(t.Context(), nil); !errors.Is(err, errMiningNotReady) {
		t.Fatalf("getWork before initialization: %v", err)
	}
	if err := b.APIBackend.SubmitWork(t.Context(), common.Hash{}, coretypes.BlockNonce{}, common.Hash{}, nil); !errors.Is(err, errMiningNotReady) {
		t.Fatalf("submitWork before initialization: %v", err)
	}
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	// The client and server each build an Ethash cache, including under -race.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	client, err := rpc.DialContext(ctx, stack.HTTPEndpoint())
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	requireError := func(code int, method string, args ...any) {
		t.Helper()
		var rpcErr rpc.Error
		err := client.CallContext(ctx, nil, method, args...)
		if !errors.As(err, &rpcErr) || rpcErr.ErrorCode() != code {
			t.Fatalf("%s: got %v, want RPC code %d", method, err, code)
		}
	}
	requireError(mining.MiningWorkUnavailableCode, "root_submitWork", common.Hash{}, coretypes.BlockNonce{}, common.Hash{})
	getWork := func(args ...any) mining.RPCMiningWork {
		t.Helper()
		var work mining.RPCMiningWork
		if err := client.CallContext(ctx, &work, "root_getWork", args...); err != nil || work.Difficulty == nil || work.SealHash == (common.Hash{}) {
			t.Fatalf("getWork: %+v, %v", work, err)
		}
		return work
	}
	search := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer search.Close()
	verifySubmission := func(work mining.RPCMiningWork, nonce coretypes.BlockNonce, mix common.Hash, coinbase common.Address, sig ...hexutil.Bytes) {
		t.Helper()
		args := []any{work.SealHash, nonce, mix}
		if len(sig) != 0 {
			args = append(args, sig[0])
		}
		var accepted bool
		if err := client.CallContext(ctx, &accepted, "root_submitWork", args...); err != nil || !accepted {
			t.Fatalf("submitWork: accepted %v, %v", accepted, err)
		}
		tip := b.RootTip()
		if tip.SealHash() != work.SealHash || tip.Coinbase != coinbase || tip.MixDigest != mix || tip.Nonce != nonce.Uint64() {
			t.Fatalf("root tip does not match the proposed work: %+v", tip)
		}
		select {
		case hash := <-delivered:
			if hash != tip.Hash() {
				t.Fatalf("shard received %s, want %s", hash, tip.Hash())
			}
		default:
			t.Fatal("submitWork returned before delivery to the shard")
		}
	}
	work := getWork()
	stale := getWork(stakedCoinbase)
	if work.Number != 1 || work.DiffDivider != 0 || stale.DiffDivider != 100 || stale.SealHash == work.SealHash {
		t.Fatalf("unexpected ordinary and PoSW work: %+v, %+v", work, stale)
	}
	if cached := getWork(nil); cached.SealHash != work.SealHash {
		t.Fatal("null coinbase did not use the same template as an omitted coinbase")
	}
	requireError(-32602, "root_submitWork", work.SealHash, "0x1", common.Hash{})
	requireError(-32602, "root_submitWork", work.SealHash, coretypes.BlockNonce{}, common.Hash{}, "0x01")
	nonce, mix, ok := search.SearchNonce(ctx, uint64(work.Number), work.SealHash, work.Difficulty.ToInt(), 0)
	if !ok {
		t.Fatal("Ethash search failed")
	}
	verifySubmission(work, nonce, mix, defaultCoinbase)
	requireError(mining.MiningWorkUnavailableCode, "root_submitWork", work.SealHash, nonce, mix)
	requireError(mining.MiningWorkUnavailableCode, "root_submitWork", stale.SealHash, nonce, mix)

	work = getWork(stakedCoinbase)
	if work.Number != 2 || work.DiffDivider != 100 {
		t.Fatalf("unexpected next PoSW work: %+v", work)
	}
	discounted := poswshard.DiscountDifficulty(uint64(work.DiffDivider), work.Difficulty.ToInt())
	for start := uint64(0); ; start = nonce.Uint64() + 1 {
		nonce, mix, ok = search.SearchNonce(ctx, uint64(work.Number), work.SealHash, discounted, start)
		if !ok {
			t.Fatal("discounted Ethash search failed")
		}
		if search.Verify(uint64(work.Number), work.SealHash, nonce.Uint64(), mix, work.Difficulty.ToInt()) != nil {
			break
		}
	}
	other, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	wrong, err := crypto.Sign(work.SealHash[:], other)
	if err != nil {
		t.Fatal(err)
	}
	if err := client.CallContext(ctx, nil, "root_submitWork", work.SealHash, nonce, mix, hexutil.Bytes(wrong)); err == nil {
		t.Fatal("accepted a discounted seal from the wrong signer")
	}
	valid, err := crypto.Sign(work.SealHash[:], signer)
	if err != nil {
		t.Fatal(err)
	}
	verifySubmission(work, nonce, mix, stakedCoinbase, valid)
	if tip := b.RootTip(); tip.Signature != [65]byte(valid) || tip.Difficulty.ToBig().Cmp(work.Difficulty.ToInt()) != 0 {
		t.Fatalf("root tip lost the signature or base difficulty: %+v", tip)
	}
}

func TestMasterMiningRPCFutureBlock(t *testing.T) {
	cfg, _ := newTestConfig(t, new(testShard))
	cfg.Node.EnableMiningRPC = true
	// Start with the root tip ahead of the clock so Prepare rejects the next candidate.
	cfg.Genesis.Timestamp = uint64(time.Now().Add(time.Minute).Unix())
	stack := newTestNode(t, "pebble")
	b := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	client := stack.Attach()
	defer client.Close()
	err := client.CallContext(testContext(t), nil, "root_getWork")
	var rpcErr rpc.Error
	if !errors.As(err, &rpcErr) || !strings.Contains(err.Error(), consensus.ErrFutureBlock.Error()) {
		t.Fatalf("root_getWork: got %v, want %v", err, consensus.ErrFutureBlock)
	}
	if code := rpcErr.ErrorCode(); code != mining.MiningWorkUnavailableCode {
		t.Fatalf("root_getWork: got RPC code %d, want %d", code, mining.MiningWorkUnavailableCode)
	}
}

func TestBackendStopDuringMiningRPC(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	cfg, _ := newTestConfig(t, &testShard{unconfirmed: func() {
		close(entered)
		<-release
	}})
	cfg.Node.EnableMiningRPC = true
	stack := newTestNode(t, "pebble")
	b := newTestBackend(t, stack, cfg)
	if err := startTestBackend(t, b); err != nil {
		t.Fatal(err)
	}
	ctx := testContext(t)
	workErr := make(chan error, 1)
	go func() {
		_, err := b.APIBackend.GetWork(t.Context(), nil)
		workErr <- err
	}()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("getWork did not query the shard")
	}
	closed := make(chan error, 1)
	go func() { closed <- stack.Close() }()
	select {
	case err := <-closed:
		if err != nil {
			t.Fatal(err)
		}
	case <-ctx.Done():
		t.Fatal("master shutdown was blocked by getWork")
	}
	select {
	case err := <-workErr:
		if err == nil {
			t.Fatal("getWork succeeded during shutdown")
		}
	case <-ctx.Done():
		t.Fatal("getWork did not return after shutdown")
	}
	if _, err := b.APIBackend.GetWork(ctx, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("getWork after shutdown: %v", err)
	}
}
