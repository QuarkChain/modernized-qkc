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
	"fmt"
	"math/big"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/lru"
	posw "github.com/ethereum/go-ethereum/consensus/poswroot"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethdb"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/internal/syncx"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

const (
	// Match pyquarkchain's RootDb block cache.
	blockCacheLimit = 4096
	// MaxStaleRootBlockHeightDiff bounds both root admission and synchronization
	// ancestry searches, matching pyquarkchain's MAX_STALE_ROOT_BLOCK_HEIGHT_DIFF.
	MaxStaleRootBlockHeightDiff uint32 = 22500
	// Default timeout for RootChain cluster RPCs.
	rpcTimeout = 30 * time.Second
)

var (
	// ErrBlockVerification identifies VerifyBlock failures, including errors from
	// dependencies used during verification.
	ErrBlockVerification   = errors.New("verify root block")
	ErrRootDataMissing     = errors.New("missing root chain data")
	ErrNotImplemented      = errors.New("root chain: function not implemented")
	errChainNotInitialized = errors.New("root chain is not initialized")
	errChainStopped        = errors.New("root chain is stopped")
	errChainNotReady       = errors.New("root chain is not ready")
)

// RootChain manages root-chain data and recovery using a caller-provided database,
// client and consensus engine. The backend owns their lifetimes and cancels
// backendCtx before calling Close. Configuration must match the engine and stay
// unchanged after New. The caller must drain in-flight operations before closing
// shared resources.
// master.Backend calls Init after cluster connections are ready. Root block
// construction and import require successful initialization.
//
// TODO: Split this into RootChain for local chain state and Root for cluster
// consistency (delivery, acknowledgements and recovery), matching ShardChain/Shard.
type RootChain struct {
	backendCtx context.Context
	config     *params.QuarkChainConfig
	client     ClusterClient
	db         ethdb.Database
	engine     posw.RootEngine
	builder    *RootBlockBuilder

	// Blocks are immutable and keyed by hash, so side branches share this cache.
	blockCache *lru.Cache[common.Hash, *types.RootBlock]

	// Serialize chain writes, including Init. Readers use atomic state or the DB.
	chainmu   *syncx.ClosableMutex
	closeOnce sync.Once

	// Published headers are immutable; updates replace the tip pointer.
	// TODO: Consider using a plain tip pointer guarded by chainmu. RootTip currently
	// reads without the lock, so its callers and locking must be adjusted first.
	tip      atomic.Pointer[types.RootBlockHeader]
	headFeed event.FeedOf[common.Hash]
	scope    event.SubscriptionScope

	// Initialization stays recorded when delivery fails or Close begins.
	initialized atomic.Bool
	// Stopping is terminal and makes Ready false before in-flight writes finish.
	stopping atomic.Bool
}

var _ posw.RootChainReader = (*RootChain)(nil)

// New recovers the persisted root head as the runtime tip without rewinding
// or changing the stored head.
// It binds the supplied client and engine without taking ownership of them or
// making cluster RPCs. The caller must validate configuration when creating the engine.
// backendCtx controls RootChain's lifetime and is canceled only by the backend.
// Call SetupRootGenesisBlock first and use its returned config for both the
// engine and this chain. Genesis and recovery records must already be stored.
func New(backendCtx context.Context, config *params.QuarkChainConfig, client ClusterClient, db ethdb.Database, engine posw.RootEngine) (*RootChain, error) {
	if backendCtx == nil || config == nil || client == nil || db == nil || engine == nil {
		return nil, errors.New("missing backend context, root configuration, cluster client, database or engine")
	}
	if err := backendCtx.Err(); err != nil {
		return nil, err
	}
	hash, err := rawdb.ReadRootHeadBlockHash(db)
	if err != nil {
		return nil, fmt.Errorf("read persisted root head: %w", err)
	}
	if hash == (common.Hash{}) {
		return nil, fmt.Errorf("%w: persisted root head", ErrRootDataMissing)
	}
	tip := rawdb.ReadRootBlock(db, hash)
	if tip == nil {
		return nil, fmt.Errorf("%w: persisted root tip", ErrRootDataMissing)
	}
	if tip.Hash() != hash {
		return nil, fmt.Errorf("root block does not match stored hash %x", hash)
	}
	// Hash and height lookups must agree before publishing the persisted tip.
	if canonical := rawdb.ReadRootCanonicalHash(db, tip.Number()); canonical != hash {
		return nil, fmt.Errorf("canonical root hash at height %d does not match persisted head: have %x, want %x", tip.Number(), canonical, hash)
	}
	c := &RootChain{
		backendCtx: backendCtx,
		config:     config, client: client, db: db, engine: engine,
		chainmu:    syncx.NewClosableMutex(),
		blockCache: lru.NewCache[common.Hash, *types.RootBlock](blockCacheLimit),
	}
	if err := c.checkConfirmations(tip); err != nil {
		return nil, err
	}
	c.builder, err = NewRootBlockBuilder(config, c, engine, client)
	if err != nil {
		return nil, err
	}
	c.blockCache.Add(hash, tip)
	c.tip.Store(tip.Header())
	return c, nil
}

// Recovery requires exactly one nonzero confirmation for every configured shard.
// Non-genesis tips must also match their body commitment and the last carried
// header for each shard; shards absent from the body retain inherited confirmations.
func (c *RootChain) checkConfirmations(tip *types.RootBlock) error {
	hash := tip.Hash()
	confirmed, err := c.readConfirmations(hash)
	if err != nil {
		return err
	}
	if tip.Number() == 0 {
		return nil
	}
	headers := tip.ShardBlockHeaders()
	if types.CalcShardHeaderHash(headers) != tip.ShardHeaderHash() {
		return fmt.Errorf("root %x shard header commitment mismatch", hash)
	}
	last := make(map[string]common.Hash)
	for _, header := range headers {
		extra, err := header.QKCExtra()
		if err != nil {
			return fmt.Errorf("decode shard header %x in root %x: %w", header.Hash(), hash, err)
		}
		last[extra.ChainID.String()] = header.Hash()
	}
	for id, want := range last {
		if got := confirmed[id]; got != want {
			return fmt.Errorf("root %x chain %s confirmation mismatch: have %x, want %x", hash, id, got, want)
		}
	}
	return nil
}

// readConfirmations requires exactly one nonzero confirmation for every
// configured shard, including shards omitted by the next root's body.
func (c *RootChain) readConfirmations(hash common.Hash) (map[string]common.Hash, error) {
	confirmed, err := c.GetLastConfirmedShardBlocks(hash)
	if err != nil {
		return nil, err
	}
	if len(confirmed) != len(c.config.ChainIDs) {
		return nil, fmt.Errorf("root %x shard confirmation count mismatch: have %d, want %d", hash, len(confirmed), len(c.config.ChainIDs))
	}
	for _, id := range c.config.ChainIDs {
		if confirmed[id.String()] == (common.Hash{}) {
			return nil, fmt.Errorf("%w: root %x chain %s confirmation", ErrRootDataMissing, hash, id)
		}
	}
	return confirmed, nil
}

// Init sends the persisted root tip recovered by New to every shard in PING.
// Shards that already store this root block restore their confirmed shard head
// from it. Otherwise, they must restore its locally stored direct parent, then
// import the supplied root block through the normal root-block path. Missing
// parents or required shard blocks, state or cross-shard data must return an error.
// Connections must be ready before this call. Init records initialization after
// PING and any pending side-root broadcast succeed. Marker cleanup is best-effort.
// Each startup RPC has its own deadline derived from the backend lifetime.
// Ready becomes true only while backendCtx is active and not stopping.
// On failure, the backend must abort startup and stop the node.
// Do not retry Init: shards may already have handled PING. Recovery requires
// a cluster restart. Repeating a successful Init is a no-op until the chain stops;
// calls after that return errChainStopped.
// Init does not change the local tip.
func (c *RootChain) Init() error {
	if !c.chainmu.TryLock() {
		return errChainStopped
	}
	defer c.chainmu.Unlock()
	if c.stopping.Load() {
		return errChainStopped
	}
	if err := c.backendCtx.Err(); err != nil {
		return err
	}
	if c.initialized.Load() {
		return nil
	}
	block, err := c.GetRootBlock(c.tip.Load().Hash())
	if err != nil {
		return err
	}
	if block == nil {
		return fmt.Errorf("%w: recovery checkpoint", ErrRootDataMissing)
	}
	// Every shard must acknowledge initialization at the master's persisted tip.
	ctx, cancel := context.WithTimeout(c.backendCtx, rpcTimeout)
	err = c.client.Ping(ctx, block)
	cancel()
	if err != nil {
		return fmt.Errorf("initialize shards: %w", err)
	}
	if err := c.replayCommittingBlock(block.Hash()); err != nil {
		// PING or replay may already have changed shards. Keep the marker and
		// require a fresh cluster lifetime instead of repeating initialization.
		c.stopping.Store(true)
		return err
	}
	c.initialized.Store(true)
	return nil
}

// replayCommittingBlock requires chainmu and runs after every shard accepts tip.
// PING already covers a committing tip; a side root still needs an explicit RPC.
func (c *RootChain) replayCommittingBlock(tip common.Hash) error {
	committingHash, err := rawdb.ReadRootCommittingHash(c.db)
	if err != nil {
		return fmt.Errorf("read committing root: %w", err)
	}
	if committingHash == (common.Hash{}) {
		return nil
	}
	// PING already recovered the canonical tip on every shard. Only a pending
	// side-chain root, whose hash differs from the tip, still needs a broadcast.
	if committingHash != tip {
		block, err := c.GetRootBlock(committingHash)
		if err != nil {
			return err
		}
		if block == nil {
			// The block and committing marker are persisted in one batch. A
			// marker without a readable block indicates missing or corrupt data;
			// keep it and fail recovery rather than hide the inconsistency.
			return fmt.Errorf("%w: committing root %x", ErrRootDataMissing, committingHash)
		}
		if block.Hash() != committingHash {
			return fmt.Errorf("committing root hash mismatch: have %x, want %x", block.Hash(), committingHash)
		}
		// Stored blocks were validated at insertion. Replay only checks that
		// the block hash and body still match their persisted commitments.
		if types.CalcShardHeaderHash(block.ShardBlockHeaders()) != block.ShardHeaderHash() {
			return fmt.Errorf("committing root %x shard header commitment mismatch", committingHash)
		}
		ctx, cancel := context.WithTimeout(c.backendCtx, rpcTimeout)
		defer cancel()
		if err := c.client.BroadcastRootBlock(ctx, block); err != nil {
			return fmt.Errorf("replay committing root %x: %w", committingHash, err)
		}
	}
	// Clear the marker in both cases: a committing tip was acknowledged by
	// PING, while a side-chain root was acknowledged by the replay above.
	// A cleanup failure only leaves an acknowledged block for safe replay.
	if err := rawdb.DeleteRootCommittingHash(c.db); err != nil {
		log.Warn("Failed to clear committing root", "root", committingHash, "err", err)
	}
	return nil
}

// InsertBlock verifies and stores a root block, then delivers it to all shards.
// Init must complete first. Insertion and delivery use backendCtx, so cancellation
// is controlled by the backend. Delivery failures leave the local commit intact,
// disable Init and insertion, and return an error. The client handles connection
// failures and requests master shutdown for cluster recovery.
func (c *RootChain) InsertBlock(block *types.RootBlock) error {
	if block == nil || block.Number() == 0 {
		return errors.New("missing or genesis root block")
	}
	if !c.chainmu.TryLock() {
		return errChainStopped
	}
	defer c.chainmu.Unlock()
	if c.stopping.Load() {
		return errChainStopped
	}
	if err := c.backendCtx.Err(); err != nil {
		return err
	}
	if !c.initialized.Load() {
		return errChainNotInitialized
	}
	// Reject stale blocks before loading, verifying or broadcasting them, even
	// if already stored. Compare heights first to avoid unsigned underflow.
	if tip := c.tip.Load().Number; tip > block.Number() && tip-block.Number() > MaxStaleRootBlockHeightDiff {
		return fmt.Errorf("root block is too old: height %d, tip %d, maximum difference %d", block.Number(), tip, MaxStaleRootBlockHeightDiff)
	}
	hash := block.Hash()
	stored, err := c.GetRootBlock(hash)
	batch := c.db.NewBatch()
	defer batch.Close()
	if err == nil && stored != nil {
		// The hash identifies only the header. Use the previously verified DB
		// body, not the supplied body, and require its atomic confirmation record.
		block = stored
		if _, err := c.readConfirmations(hash); err != nil {
			return err
		}
	} else {
		// Missing, unreadable or hash-mismatched records are repaired only after
		// fully verifying the supplied block and atomically rewriting its snapshot.
		// Consensus reader methods do not acquire chainmu, so engine queries can run while
		// insertion holds the write lock without reentering it.
		if err := c.engine.VerifyBlock(c.backendCtx, c, block); err != nil {
			return fmt.Errorf("%w: %w", ErrBlockVerification, err)
		}
		confirmed, err := c.readConfirmations(block.ParentHash())
		if err != nil {
			return err
		}
		// Each snapshot inherits chains omitted by this root from its parent
		// branch, then advances chains to the last header confirmed in this root.
		for _, header := range block.ShardBlockHeaders() {
			extra, err := header.QKCExtra()
			if err != nil {
				return err
			}
			confirmed[extra.ChainID.String()] = header.Hash()
		}
		if err := rawdb.WriteRootBlockWithError(batch, block); err != nil {
			return fmt.Errorf("store root block: %w", err)
		}
		if err := rawdb.WriteRootConfirmedShardBlocks(batch, hash, confirmed); err != nil {
			return fmt.Errorf("store root confirmations: %w", err)
		}
	}
	header := block.Header()
	// Stored blocks can belong to side branches. Re-evaluate fork choice and
	// promote a block only when its TD strictly exceeds the current runtime tip.
	updateTip := header.TotalDifficulty.Cmp(&c.tip.Load().TotalDifficulty) > 0
	if updateTip {
		if err := c.rewriteCanonical(batch, header); err != nil {
			return err
		}
		if err := rawdb.WriteRootHeadBlockHash(batch, hash); err != nil {
			return fmt.Errorf("store root head: %w", err)
		}
	}
	// Every broadcast, including a side root or a known block, must be
	// recoverable once its local commit succeeds. Never publish the marker alone.
	if err := rawdb.WriteRootCommittingHash(batch, hash); err != nil {
		return fmt.Errorf("store committing root: %w", err)
	}
	// Validation and batch preparation may outlive backendCtx. Check again before
	// committing so an already canceled import leaves DB and runtime tip unchanged.
	// Once the batch succeeds, publish the tip without another cancellation check.
	if err := c.backendCtx.Err(); err != nil {
		return err
	}
	if err := batch.Write(); err != nil {
		return fmt.Errorf("commit root block: %w", err)
	}
	c.blockCache.Add(hash, block)
	if updateTip {
		c.tip.Store(header)
		logRootHead(c.backendCtx, block)
		c.headFeed.Send(hash)
	}
	// Keep serialization through delivery so another insertion cannot overtake
	// this block's broadcast.
	if err := c.client.BroadcastRootBlock(c.backendCtx, block); err != nil {
		// The communication layer requests master shutdown on connection failure.
		// Some shards may already have advanced. Prevent further writes and
		// reinitialization until the cluster restarts from the persisted tip.
		c.stopping.Store(true)
		return fmt.Errorf("broadcast root block: %w", err)
	}
	if err := rawdb.DeleteRootCommittingHash(c.db); err != nil {
		// Every shard acknowledged this block. A stale marker can be safely
		// replayed after restart or overwritten by the next local commit.
		log.Warn("Failed to clear committing root", "root", hash, "err", err)
	}
	return nil
}

func logRootHead(ctx context.Context, block *types.RootBlock) {
	logger := log.Root()
	if !logger.Enabled(ctx, log.LevelInfo) {
		return
	}
	shardHeights := make(map[string][]uint64)
	for _, header := range block.ShardBlockHeaders() {
		chainID := "unknown"
		if extra, err := header.QKCExtra(); err == nil {
			chainID = extra.ChainID.String()
		}
		shardHeights[chainID] = append(shardHeights[chainID], header.Number.Uint64())
	}
	logger.Info("Root chain head was updated", "number", block.Number(), "hash", block.Hash(), "shardHeights", shardHeights)
}

// SetHead is reserved for rewinding the canonical root head to the given height.
// TODO: Implement when a caller needs it and the use case is confirmed.
// Serialize with chainmu and use rewriteCanonical to atomically update
// canonical indices and the persisted head, retaining blocks and confirmations.
// Coordinate forced shard switching and wait for all acknowledgements before
// resuming cluster work; return an error and stop further writes on failure.
func (c *RootChain) SetHead(number uint32) error {
	return ErrNotImplemented
}

// rewriteCanonical stages only changed indices, walking back to the shared
// canonical ancestor. It does not acquire chainmu or commit the batch.
// The caller must hold chainmu until the batch is committed and the runtime
// tip is updated.
func (c *RootChain) rewriteCanonical(batch ethdb.KeyValueWriter, header *types.RootBlockHeader) error {
	// The persisted head bounds canonical indices above a shorter, heavier tip.
	headHash, err := rawdb.ReadRootHeadBlockHash(c.db)
	if err != nil {
		return fmt.Errorf("read persisted root head: %w", err)
	}
	head, err := c.GetRootHeader(headHash)
	if err != nil {
		return err
	}
	if head == nil {
		return fmt.Errorf("%w: persisted root head", ErrRootDataMissing)
	}
	for number := uint64(header.Number) + 1; number <= uint64(head.Number); number++ {
		if err := rawdb.DeleteRootCanonicalHash(batch, uint32(number)); err != nil {
			return fmt.Errorf("delete canonical root %d: %w", number, err)
		}
	}
	for {
		if header.Number <= head.Number {
			hash := rawdb.ReadRootCanonicalHash(c.db, header.Number)
			if hash == header.Hash() {
				return nil
			}
		}
		if header.Number == 0 {
			return errors.New("root branch does not share canonical genesis")
		}
		if err := rawdb.WriteRootCanonicalHash(batch, header.Hash(), header.Number); err != nil {
			return fmt.Errorf("store canonical root %d: %w", header.Number, err)
		}
		parent, err := c.GetRootHeader(header.ParentHash)
		if err != nil {
			return err
		}
		if parent == nil {
			return fmt.Errorf("%w: canonical ancestor %x", ErrRootDataMissing, header.ParentHash)
		}
		if parent.Number != header.Number-1 {
			return errors.New("invalid root ancestor height")
		}
		header = parent
	}
}

// Close marks the chain as stopping, then waits for Init/InsertBlock to finish and
// prevents further calls to them. Ready becomes false immediately; initialization stays
// recorded. It is safe to call repeatedly or concurrently.
// The backend must cancel backendCtx and stop new requests, cancel other RPC
// contexts and wait for masternet.Service.Stop before calling Close.
// Stop closes cluster connections and waits for calls to finish.
// Close waits only for Init and InsertBlock; the owner must also wait for request
// handlers and other readers before closing the shared engine and database.
// Context cancellation belongs to the backend; Close does not request shutdown.
func (c *RootChain) Close() {
	c.closeOnce.Do(func() {
		c.stopping.Store(true)
		c.scope.Close()
		c.chainmu.Close()
	})
}

// SubscribeRootHeadEvent sends the hash of each new canonical root tip.
// Subscribers must drain ch until they unsubscribe. A closed chain returns nil.
func (c *RootChain) SubscribeRootHeadEvent(ch chan<- common.Hash) event.Subscription {
	sub := c.headFeed.Subscribe(ch)
	tracked := c.scope.Track(sub)
	if tracked == nil {
		sub.Unsubscribe()
	}
	return tracked
}

// Ready reports whether Init completed, backendCtx is active, and shutdown has
// not begun, either from Close or a root-block delivery failure.
// Sync, mining and imports must wait for it.
func (c *RootChain) Ready() bool {
	return c.initialized.Load() && !c.stopping.Load() && c.backendCtx.Err() == nil
}

// RootTip returns the recovered local tip, including before Init.
// The returned header is read-only; callers must copy it before modification.
func (c *RootChain) RootTip() *types.RootBlockHeader {
	return c.tip.Load()
}

// CreateBlockToMine builds an unsigned, unsealed candidate on the initialized root tip.
// It waits for in-flight root delivery before querying shards and selects the
// parent after the header request returns.
// TODO(sync): Skip candidate construction while the root synchronizer is running.
func (c *RootChain) CreateBlockToMine(ctx context.Context, coinbase common.Address) (*types.RootBlock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if _, err := c.GetRootTipWithLock(); err != nil || !c.Ready() {
		return nil, errChainNotReady
	}
	// A pending shard RPC must stop on either request cancellation or shutdown.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(c.backendCtx, cancel)
	defer stop()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	headers, err := c.client.GetUnconfirmedHeaderList(ctx)
	if err != nil {
		return nil, err
	}
	parent, err := c.GetRootTipWithLock()
	if err != nil || !c.Ready() {
		return nil, errChainNotReady
	}
	// A nil ShardHeaders argument asks the builder to fetch them again.
	if headers == nil {
		headers = map[string][]*coretypes.Header{}
	}
	return c.builder.BuildBlock(ctx, RootBlockArgs{Parent: parent, Coinbase: coinbase, ShardHeaders: headers})
}

// GetRootTipWithLock waits for chain writes, including Init and root delivery,
// before reading the tip. It does not check Ready: construction callers must do
// that after obtaining the snapshot. The returned header is read-only; subsequent
// inserts may replace the tip after this method releases chainmu.
func (c *RootChain) GetRootTipWithLock() (*types.RootBlockHeader, error) {
	if !c.chainmu.TryLock() {
		return nil, errChainStopped
	}
	defer c.chainmu.Unlock()
	return c.tip.Load(), nil
}

// GetRootHeaders serves canonical headers without acquiring the chain write lock.
// RootTip is sampled once; each height is read on a best-effort basis, so a reorg
// may mix branches in the reply. Unknown and side-branch hash origins return no
// headers. Skip counts omitted heights; reverse walks towards genesis.
func (c *RootChain) GetRootHeaders(ctx context.Context, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	if limit == 0 || limit > 2*qkc.RootBlockHeaderListLimit {
		return nil, errors.New("invalid root header limit")
	}
	if height != nil && height.Sign() < 0 {
		return nil, errors.New("negative root header height")
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if c.stopping.Load() {
		return nil, errChainStopped
	}
	result := &qkcnet.RootHeadersResult{RootTip: c.RootTip()}
	var number int64
	if height != nil {
		if height.BitLen() > 32 {
			return result, nil
		}
		number = height.Int64()
	} else {
		header, err := c.GetRootHeader(hash)
		if err != nil || header == nil {
			return result, err
		}
		canonical, err := c.GetRootHeaderByNumber(header.Number)
		if err != nil {
			return nil, err
		}
		if canonical == nil || canonical.Hash() != hash {
			return result, nil
		}
		number = int64(header.Number)
	}
	// Heights and skip are uint32, so signed 64-bit arithmetic also handles a
	// step beyond genesis or the maximum height without wrapping.
	step := int64(skip) + 1
	if reverse {
		step = -step
	}
	for len(result.Headers) < int(limit) && number >= 0 && number <= int64(result.RootTip.Number) {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		header, err := c.GetRootHeaderByNumber(uint32(number))
		if err != nil {
			return nil, err
		}
		if header == nil {
			break
		}
		result.Headers = append(result.Headers, header)
		number += step
	}
	return result, nil
}

// GetRootBlocks looks up hashes on any stored branch, skipping unavailable blocks.
// The SSZ response budget includes its outer and per-block list offsets.
func (c *RootChain) GetRootBlocks(ctx context.Context, hashes []common.Hash) ([]*types.RootBlock, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(hashes) > 2*qkc.RootBlockBatchSize {
		return nil, errors.New("too many root block hashes")
	}
	blocks := make([]*types.RootBlock, 0, len(hashes))
	size := uint64(4)
	for _, hash := range hashes {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		block, err := c.GetRootBlock(hash)
		if err != nil {
			return nil, err
		}
		if block == nil {
			continue
		}
		encodedSize := uint64(4) + block.Size()
		if encodedSize > uint64(wire.MaxP2PPayloadLen)-size {
			break
		}
		blocks = append(blocks, block)
		size += encodedSize
	}
	return blocks, nil
}

// GetRootHeader reads a header by hash from any stored branch.
// It shares GetRootBlock's cache and unavailable-data convention, returning a
// copy of the header. Consensus treats an unavailable header as unknown ancestry.
func (c *RootChain) GetRootHeader(hash common.Hash) (*types.RootBlockHeader, error) {
	block, err := c.GetRootBlock(hash)
	if err != nil || block == nil {
		return nil, err
	}
	return block.Header(), nil
}

// GetRootBlock reads a block by hash from any stored branch.
// Like geth, missing or unreadable data and SSZ decode failures return nil
// without an error; decoded blocks with the wrong hash return an error.
// Startup stops if its persisted tip cannot be loaded.
// Returned blocks are shared through the cache and must not be modified.
func (c *RootChain) GetRootBlock(hash common.Hash) (*types.RootBlock, error) {
	if block, ok := c.blockCache.Get(hash); ok {
		return block, nil
	}
	block := rawdb.ReadRootBlock(c.db, hash)
	if block == nil {
		return nil, nil
	}
	if block.Hash() != hash {
		return nil, fmt.Errorf("root block does not match stored hash %x", hash)
	}
	c.blockCache.Add(hash, block)
	return block, nil
}

// GetRootHeaderByNumber reads the stored canonical header.
// A missing or unreadable index returns nil without an error, as in geth.
func (c *RootChain) GetRootHeaderByNumber(number uint32) (*types.RootBlockHeader, error) {
	hash := rawdb.ReadRootCanonicalHash(c.db, number)
	if hash == (common.Hash{}) {
		return nil, nil
	}
	return c.GetRootHeader(hash)
}

// GetRootBlockByNumber follows the stored canonical index.
// A missing or unreadable index returns nil without an error, as in geth.
func (c *RootChain) GetRootBlockByNumber(number uint32) (*types.RootBlock, error) {
	hash := rawdb.ReadRootCanonicalHash(c.db, number)
	if hash == (common.Hash{}) {
		return nil, nil
	}
	return c.GetRootBlock(hash)
}

// GetLastConfirmedShardBlocks reads this root's cumulative branch snapshot.
func (c *RootChain) GetLastConfirmedShardBlocks(hash common.Hash) (map[string]common.Hash, error) {
	confirmed, err := rawdb.ReadRootConfirmedShardBlocks(c.db, hash)
	if err != nil {
		return nil, fmt.Errorf("read confirmations for root %x: %w", hash, err)
	}
	return confirmed, nil
}

// AddShardBlockHeader records the coinbase amount for a block already validated
// by a configured shard. Reports are keyed by block hash and can be stored
// before Init completes.
// Service supplies the configured connection identity; root binds the header's
// chain ID to that source without repeating shard consensus validation.
// Failures are handler errors, not recoverable business rejections. Avoid
// chainmu because a root insertion may itself be awaiting a shard RPC. The
// backend drains Service handlers before releasing the database.
func (c *RootChain) AddShardBlockHeader(sourceChainID *big.Int, header *coretypes.Header, amount *uint256.Int) error {
	if c.stopping.Load() || c.backendCtx.Err() != nil {
		return errChainNotReady
	}
	if header == nil {
		return errors.New("missing shard block header")
	}
	if sourceChainID == nil {
		return errors.New("missing reporting shard chain ID")
	}
	extra, err := header.QKCExtra()
	if err != nil {
		return fmt.Errorf("decode reported shard header: %w", err)
	}
	if sourceChainID.Cmp(extra.ChainID) != 0 {
		return fmt.Errorf("reporting shard %s does not match header chain %s", sourceChainID, extra.ChainID)
	}
	return c.AddShardBlockCoinbaseAmount(header.Hash(), amount)
}

// AddShardBlockCoinbaseAmount stores reported after-tax income; the caller
// verifies the source. It avoids chainmu so reports can proceed during RPCs.
func (c *RootChain) AddShardBlockCoinbaseAmount(hash common.Hash, amount *uint256.Int) error {
	if err := rawdb.WriteShardBlockCoinbaseAmount(c.db, hash, amount); err != nil {
		return fmt.Errorf("store shard coinbase amount %x: %w", hash, err)
	}
	return nil
}

// GetShardBlockCoinbaseAmount returns validated after-tax income. Nil without an
// error means unreported; storage and decoding failures must not hide as missing.
func (c *RootChain) GetShardBlockCoinbaseAmount(hash common.Hash) (*uint256.Int, error) {
	amount, err := rawdb.ReadShardBlockCoinbaseAmount(c.db, hash)
	if err != nil {
		return nil, fmt.Errorf("read shard coinbase amount %x: %w", hash, err)
	}
	return amount, nil
}

// HasValidatedShardBlock reports whether master has a shard validation record.
// A reported zero coinbase amount is valid. Import validates the stored amount.
func (c *RootChain) HasValidatedShardBlock(hash common.Hash) (bool, error) {
	return rawdb.HasShardBlockCoinbaseAmount(c.db, hash)
}

// GetRootChainStakes returns stakes and signer at the confirmed shard state.
// The RPC is bounded by ctx, backend shutdown and rpcTimeout.
// Zero stakes and an unset signer are valid responses.
// Query failures, including timeouts, abort the caller's operation without
// substituting zero stakes or retrying here. Connection failures are managed by
// the client. Wrapped context and remote errors remain identifiable with errors.Is/As.
func (c *RootChain) GetRootChainStakes(ctx context.Context, chainID *big.Int, shardBlockHash common.Hash, coinbase common.Address) (*uint256.Int, common.Address, error) {
	if err := c.backendCtx.Err(); err != nil {
		return nil, common.Address{}, err
	}
	ctx, cancel := context.WithTimeout(ctx, rpcTimeout)
	defer cancel()
	// A mining request has its own context and must also stop at backend shutdown.
	stop := context.AfterFunc(c.backendCtx, cancel)
	defer stop()
	if err := ctx.Err(); err != nil {
		return nil, common.Address{}, err
	}
	result, err := c.client.GetRootChainStakes(ctx, chainID, coinbase, shardBlockHash)
	if err != nil {
		return nil, common.Address{}, fmt.Errorf("query root stakes for chain %v, shard block %x, coinbase %s: %w", chainID, shardBlockHash, coinbase, err)
	}
	if result == nil || result.Stakes == nil {
		return nil, common.Address{}, fmt.Errorf("missing root stakes response for chain %v, shard block %x, coinbase %s", chainID, shardBlockHash, coinbase)
	}
	return result.Stakes, result.Signer, nil
}
