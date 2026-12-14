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
	"fmt"
	"math/big"
	"slices"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/shard"
)

// shardSyncBlockAttempts bounds requests per block batch, including the initial request.
const shardSyncBlockAttempts = 3

// syncBackend exposes the shard's stored history and existing import pipeline.
type syncBackend interface {
	// CurrentBlock supplies the initial canonical tip for the fixed fork floor.
	CurrentBlock() *types.Header
	// GetShardHeader finds stored ancestors on either canonical or side branches.
	GetShardHeader(common.Hash) *types.Header
	// GetShardBlock supplies locally stored bodies.
	GetShardBlock(common.Hash) *types.Block
	// HasRootBlock checks availability; root ancestry is validated during import.
	HasRootBlock(common.Hash) bool
	// AddShardBlock validates and imports, then delivers deposits and reports to master.
	AddShardBlock(context.Context, *types.Block) error
}

// verifier borrows the existing PoSW engine's state-free Ethash verifier.
// It deliberately excludes VerifySeal, which reads actual parent-state stakes.
// A nil verifier skips seal prechecks for simulation.
type verifier interface {
	// Verify checks the seal against the supplied difficulty without consulting state.
	Verify(uint64, common.Hash, uint64, common.Hash, *big.Int) error
}

var _ verifier = (*poswshard.PoSW)(nil)

// SyncTask follows one fixed shard target. Its owner supplies initialized
// components for the entire Run call and runs this task exclusively. Scheduling,
// connection closure, and retrying after root updates belong to the owner.
type SyncTask struct {
	lifetimeCtx  context.Context // Canceled by the owner on shutdown, not on peer disconnect.
	target       *types.Header
	client       shard.ClusterClient
	peerID       uint64
	chain        syncBackend
	verifier     verifier
	maxStaleness uint64 // Bounds each header request's starting parent height below the initial tip.
	chainID      *big.Int
	diffDivider  uint64 // Zero disables the PoSW discount.
}

// NewSyncTask snapshots the target and chain ID. The client, backend and any
// non-nil verifier are borrowed and must stay available until Run returns.
// lifetimeCtx controls in-progress delivery and reporting independently of the peer.
// A nil verifier selects simulation; block import still performs its own validation.
// The caller supplies the shard's fork window and a zero diffDivider when staking
// is disabled; a positive divider enables the optimistic PoSW discount.
// TODO(sync): Move stable dependency/configuration validation and snapshots into
// NewSynchronizer. Validate and copy targets in AddTask, then construct SyncTask
// directly with the prepared dependencies and read-only shared settings. Before
// creating or enqueueing a task, require the target's PrevRootBlock to exist locally.
// Valid shard ancestors can only reference that root or its ancestors, which must
// also exist locally. Remove this constructor when the shard Synchronizer is
// introduced in the next PR.
func NewSyncTask(lifetimeCtx context.Context, target *types.Header, peerID uint64, client shard.ClusterClient, chain syncBackend, verifier verifier, chainID *big.Int, diffDivider, maxStaleness uint64) (*SyncTask, error) {
	if client == nil || peerID == 0 || chain == nil {
		return nil, errors.New("missing shard sync client, peer ID or chain")
	}
	if maxStaleness == 0 {
		return nil, errors.New("shard sync requires a positive staleness limit")
	}
	if chainID == nil || chainID.Sign() <= 0 {
		return nil, errors.New("shard sync requires a positive chain ID")
	}
	t := &SyncTask{
		lifetimeCtx:  lifetimeCtx,
		client:       client,
		peerID:       peerID,
		chain:        chain,
		verifier:     verifier,
		maxStaleness: maxStaleness,
		chainID:      new(big.Int).Set(chainID),
		diffDivider:  diffDivider,
	}
	if err := t.checkHeader(target); err != nil {
		return nil, fmt.Errorf("invalid shard sync target: %w", err)
	}
	t.target = types.CopyHeader(target)
	return t, nil
}

// Run skips stored targets, collects a backward header path, then imports
// complete batches in ascending order. Missing roots fail the task; a header
// request below the fork floor ends normally. Completed imports and deliveries
// are never rolled back.
func (t *SyncTask) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	// Local storage is enough to skip this task, even without a commit marker.
	// When root sync needs this block before importing a root, it retries
	// AddShardBlock to finish cross-shard delivery and reporting to master.
	if t.chain.GetShardHeader(t.target.Hash()) != nil {
		// TODO(sync): Consider calling AddShardBlock for stored but uncommitted
		// targets to retry cross-shard delivery and master reporting. Coordinate
		// with in-flight processing to avoid duplicate delivery and reporting.
		return nil
	}
	headers, err := t.findHeaders(ctx)
	if err != nil {
		return err
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	// Backward traversal returns newest first; imports require parents first.
	slices.Reverse(headers)
	// Ethash allocates by epoch. Check seals only after the header heights
	// connect to local history, before requesting any block bodies.
	// Cancellation during this pass is observed before body downloads.
	for _, header := range headers {
		if err := t.checkSeal(header); err != nil {
			return err
		}
	}
	for start := 0; start < len(headers); start += qkc.ShardBlockBatchSize {
		blocks, err := t.downloadBlocks(ctx, headers[start:min(start+qkc.ShardBlockBatchSize, len(headers))])
		if err != nil {
			return err
		}
		for _, block := range blocks {
			if err := ctx.Err(); err != nil {
				return err
			}
			// The shard owns full execution, actual PoSW eligibility, cross-shard
			// delivery and master reporting.
			// Peer cancellation stops the next block; only shutdown cancels this
			// block's delivery and reporting through the owner's lifetime context.
			if err := t.chain.AddShardBlock(t.lifetimeCtx, block); err != nil {
				return fmt.Errorf("import shard block %x: %w", block.Hash(), err)
			}
		}
	}
	return ctx.Err()
}

// findHeaders downloads reverse header batches until reaching a stored ancestor,
// returning only the missing headers from newest to oldest.
func (t *SyncTask) findHeaders(ctx context.Context) ([]*types.Header, error) {
	head := t.chain.CurrentBlock()
	if head == nil || head.Number == nil || !head.Number.IsUint64() {
		return nil, errors.New("missing local shard head")
	}
	floor := new(big.Int).Sub(head.Number, new(big.Int).SetUint64(t.maxStaleness))
	if floor.Sign() < 0 {
		floor.SetUint64(0)
	}
	// Like Python, retain the path until a local ancestor is found. The per-request
	// header limit does not cap the total distance the shard can catch up.
	last := t.target
	path := []*types.Header{last}
	for t.chain.GetShardHeader(last.ParentHash) == nil {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		// Bound each new request by the initial local tip. An accepted batch may
		// still connect to a stored ancestor below the floor.
		if last.Number.Cmp(floor) <= 0 {
			log.Warn("Aborting shard sync below fork staleness limit", "chain", t.chainID, "peer", t.peerID, "height", last.Number, "floor", floor)
			return nil, nil
		}
		headers, err := t.downloadHeaders(ctx, last)
		if err != nil {
			return nil, err
		}
		for _, header := range headers {
			if err := ctx.Err(); err != nil {
				return nil, err
			}
			if err := t.checkHeader(header); err != nil {
				return nil, fmt.Errorf("invalid shard parent header: %w", err)
			}
			if header.Number.Uint64() != last.Number.Uint64()-1 || header.Hash() != last.ParentHash {
				return nil, errors.New("shard headers do not connect to requested parent")
			}
			// This return skips the batch-tail root precheck; AddShardBlock
			// validates the collected path's roots during import.
			if t.chain.GetShardHeader(header.Hash()) != nil {
				// TODO(sync): Consider retrying cross-shard delivery and master reporting
				// for stored but uncommitted ancestors.
				return path, nil
			}
			path = append(path, header)
			last = header
		}
		extra, _ := last.QKCExtra()
		// The target's root must be available before task creation. Valid shard
		// ancestors reference that root or its ancestors, which must also exist locally.
		// Check this batch's oldest header before requesting more; a missing root
		// fails the task. Genesis has no root reference.
		if last.Number.Sign() != 0 && !t.chain.HasRootBlock(extra.PrevRootBlock) {
			return nil, fmt.Errorf("missing root block %s referenced by shard header %s", extra.PrevRootBlock, last.Hash())
		}
	}
	// A known parent hash does not guarantee consecutive heights.
	if t.chain.GetShardHeader(last.ParentHash).Number.Uint64() != last.Number.Uint64()-1 {
		return nil, errors.New("shard headers do not connect to requested parent")
	}
	return path, nil
}

// checkHeader bounds untrusted header fields and checks shard identity before
// copying or hashing them. Traversal checks parent links; seal checks follow
// once the path connects to local history.
func (t *SyncTask) checkHeader(header *types.Header) error {
	if header == nil || header.Number == nil || !header.Number.IsUint64() {
		return errors.New("invalid shard header number")
	}
	if err := header.SanityCheckQKC(); err != nil {
		return err
	}
	extra, _ := header.QKCExtra()
	if extra.ChainID.Cmp(t.chainID) != 0 {
		return errors.New("shard header has the wrong chain ID")
	}
	if header.QKCDifficulty().Sign() <= 0 {
		return errors.New("shard header difficulty must be positive")
	}
	return nil
}

// checkSeal performs an optimistic PoW/PoSW precheck without staking or mined
// counts. AddShardBlock must still verify the actual parent-state eligibility.
func (t *SyncTask) checkSeal(header *types.Header) error {
	if t.verifier == nil {
		return nil
	}
	difficulty := header.QKCDifficulty()
	if t.diffDivider != 0 {
		// Assume the maximum configured discount until execution state is available.
		difficulty = poswshard.DiscountDifficulty(t.diffDivider, difficulty)
	}
	hash, err := header.QKCSealHash()
	if err != nil {
		return err
	}
	extra, _ := header.QKCExtra()
	if err := t.verifier.Verify(header.Number.Uint64(), hash, extra.Nonce.Uint64(), extra.MixHash, difficulty); err != nil {
		return fmt.Errorf("precheck shard header seal: %w", err)
	}
	return nil
}

// downloadHeaders requests a bounded reverse batch starting at the anchor's
// parent hash. findHeaders validates only the portion needed before a stop.
func (t *SyncTask) downloadHeaders(ctx context.Context, anchor *types.Header) ([]*types.Header, error) {
	limit := uint32(min(uint64(qkc.ShardBlockHeaderListLimit), anchor.Number.Uint64()))
	requestCtx, cancel := context.WithTimeout(ctx, qkc.SyncTimeout)
	defer cancel()
	headers, err := t.client.SendGetShardHeaders(requestCtx, t.peerID, anchor.ParentHash, nil, limit, 0, true)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("download shard headers: %w", err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if len(headers) == 0 || len(headers) > int(limit) {
		return nil, errors.New("invalid shard header response length")
	}
	return headers, nil
}

// downloadBlocks reuses local bodies and only requests missing hashes. A batch
// is returned in header order after it is complete, never partially imported.
func (t *SyncTask) downloadBlocks(ctx context.Context, headers []*types.Header) ([]*types.Block, error) {
	blocks := make([]*types.Block, len(headers))
	// Keep each missing hash's original position so response order cannot
	// change import order, and local bodies can participate in the same batch.
	missing := make(map[common.Hash]int, len(headers))
	for i, header := range headers {
		hash := header.Hash()
		if block := t.chain.GetShardBlock(hash); block != nil {
			if block.Hash() != hash {
				return nil, errors.New("stored shard block has the wrong hash")
			}
			blocks[i] = block
		} else {
			missing[hash] = i
		}
	}
	for attempt := 0; len(missing) > 0 && attempt < shardSyncBlockAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		hashes := make([]common.Hash, 0, len(missing))
		// Partial replies leave only unresolved hashes for the next request.
		for hash := range missing {
			hashes = append(hashes, hash)
		}
		requestCtx, cancel := context.WithTimeout(ctx, qkc.SyncTimeout)
		received, err := t.client.SendGetShardBlocks(requestCtx, t.peerID, hashes)
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("download shard blocks: %w", err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(received) == 0 {
			// Stop immediately instead of spending the remaining budget without progress.
			return nil, errors.New("shard block download made no progress")
		}
		if len(received) > len(missing) {
			return nil, errors.New("too many shard blocks")
		}
		for _, block := range received {
			if block == nil {
				return nil, errors.New("nil shard block")
			}
			hash := block.Hash()
			index, ok := missing[hash]
			if !ok {
				return nil, errors.New("unexpected or duplicate shard block")
			}
			blocks[index] = block
			// Removing accepted hashes also rejects duplicates within or across replies.
			delete(missing, hash)
		}
	}
	if len(missing) != 0 {
		return nil, fmt.Errorf("shard block download incomplete after %d requests: %d missing", shardSyncBlockAttempts, len(missing))
	}
	return blocks, nil
}
