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
	"fmt"
	"maps"
	"math/big"
	"slices"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
	"golang.org/x/sync/errgroup"
)

const (
	rootSyncHeaderLimit   = 500              // ROOT_BLOCK_HEADER_LIST_LIMIT in pyquarkchain.
	rootSyncBlockBatch    = 100              // ROOT_BLOCK_BATCH_SIZE in pyquarkchain.
	rootSyncTimeout       = 30 * time.Second // SYNC_TIMEOUT in pyquarkchain.
	rootSyncBlockAttempts = 3                // Maximum requests per batch, including the initial request.
)

// Run failures are classified for scheduling without discarding their causes.
var (
	// ErrSyncPeer identifies failed peer requests or unusable responses. The
	// wrapped cause distinguishes transport failures from invalid peer data.
	ErrSyncPeer = errors.New("root sync peer failure")
	// ErrSyncReorg means the peer branch no longer connects to the task's
	// search/import state. Target supplies the latest checked tip for rescheduling.
	ErrSyncReorg = errors.New("root sync target changed")
	// ErrSyncLocal identifies failed chain operations or shard dependencies;
	// an InsertBlock error alone does not establish that the peer is at fault.
	ErrSyncLocal = errors.New("root sync local failure")
)

// syncBackend exposes the chain operations used by root synchronization.
// Stored, validated roots include side branches.
// Nil lookup results mean unavailable data; other failures must be returned.
type syncBackend interface {
	// Ready reports completed root initialization and an active chain lifetime.
	Ready() bool
	// RootTip is an immutable snapshot used to compare fork-choice weight.
	RootTip() *types.RootBlockHeader
	// Hash lookups must work on stored side branches, not only the canonical chain.
	GetRootBlock(common.Hash) (*types.RootBlock, error)
	// GetRootHeader supplies a known parent for the ancestor fast path.
	GetRootHeader(common.Hash) (*types.RootBlockHeader, error)
	// InsertBlock owns full consensus validation, storage and shard delivery.
	InsertBlock(*types.RootBlock) error
	// A reported zero coinbase amount also counts as a validation record.
	HasValidatedShardBlock(common.Hash) (bool, error)
}

var _ syncBackend = (*root.RootChain)(nil)

// SyncTask synchronizes roots from one peer, following the tip reported in header
// responses. The owner runs tasks serially and supplies initialized components
// for the entire Run call.
// Task scheduling belongs to the synchronizer.
type SyncTask struct {
	targetHeader  *types.RootBlockHeader
	peerID        uint64
	p2pClient     root.P2PClient
	clusterClient root.ClusterClient
	rootChain     syncBackend
	chainIDs      map[string]bool
}

// NewSyncTask takes chainIDs from the validated node configuration.
// The caller must not modify target while the task is in use.
func NewSyncTask(target *types.RootBlockHeader, peerID uint64, chainIDs []*big.Int, p2pClient root.P2PClient, clusterClient root.ClusterClient, chain syncBackend) (*SyncTask, error) {
	if peerID == 0 || p2pClient == nil || clusterClient == nil || chain == nil {
		return nil, errors.New("missing sync peer or client")
	}
	if err := target.SanityCheck(); err != nil {
		return nil, fmt.Errorf("invalid sync target: %w", err)
	}
	if len(chainIDs) == 0 {
		return nil, errors.New("missing shard chain IDs")
	}
	allowedChainIDs := make(map[string]bool, len(chainIDs))
	for _, id := range chainIDs {
		allowedChainIDs[id.String()] = true
	}
	return &SyncTask{
		targetHeader:  target,
		peerID:        peerID,
		p2pClient:     p2pClient,
		clusterClient: clusterClient,
		rootChain:     chain,
		chainIDs:      allowedChainIDs,
	}, nil
}

// Target returns the latest checked peer tip, including updates retained when
// Run fails. The header is immutable; call Target before or after Run, not during it.
func (t *SyncTask) Target() *types.RootBlockHeader { return t.targetHeader }

// Run imports missing roots up to the latest reported target after their shard
// dependencies complete. Completed imports remain stored on failure. Cancellation
// stops downloads and shard work, but an InsertBlock already in progress retains
// its own lifetime and atomic commit/delivery semantics.
func (t *SyncTask) Run(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	tip := t.rootChain.RootTip()
	if tip == nil {
		return fmt.Errorf("%w: missing local root tip", ErrSyncLocal)
	}
	if t.targetHeader.TotalDifficulty.Cmp(&tip.TotalDifficulty) <= 0 {
		return nil
	}
	known, err := t.rootChain.GetRootBlock(t.targetHeader.Hash())
	if err != nil {
		return fmt.Errorf("%w: look up sync target: %w", ErrSyncLocal, err)
	}
	if known != nil {
		return nil
	}
	ancestor, err := t.findAncestor(ctx, tip)
	if err != nil {
		return err
	}
	for ancestor.Number < t.targetHeader.Number {
		limit := min(uint32(rootSyncHeaderLimit), t.targetHeader.Number-ancestor.Number)
		// skip=0 requests consecutive headers: their hashes identify the next
		// blocks to download, and their parent links must extend this ancestor.
		headers, err := t.downloadHeaders(ctx, uint64(ancestor.Number)+1, 0, limit)
		if err != nil {
			return err
		}
		// A reorg may invalidate the ancestor. Reject disconnected headers before
		// downloading blocks and end the task if they no longer connect.
		if err := t.validateHeaders(ancestor, headers); err != nil {
			return err
		}
		for start := 0; start < len(headers); start += rootSyncBlockBatch {
			blocks, err := t.downloadBlocks(ctx, headers[start:min(start+rootSyncBlockBatch, len(headers))])
			if err != nil {
				return err
			}
			for _, block := range blocks {
				if err := t.addBlock(ctx, block); err != nil {
					return err
				}
			}
		}
		// Short replies are valid. Advance only through the headers whose blocks
		// have finished import, then request the next segment.
		ancestor = headers[len(headers)-1]
	}
	if ancestor.Hash() != t.targetHeader.Hash() {
		return fmt.Errorf("%w: peer root chain no longer reaches sync target", ErrSyncReorg)
	}
	return nil
}

// findAncestor searches for the latest stored block on the peer's branch within
// the fork window, including stored side branches. A reorg between replies can
// invalidate the result; Run checks it against the next consecutive headers.
func (t *SyncTask) findAncestor(ctx context.Context, tip *types.RootBlockHeader) (*types.RootBlockHeader, error) {
	// Like Python, the window bounds the common ancestor itself, even when
	// InsertBlock could individually admit its child from a deeper fork.
	floor := uint64(0)
	if tip.Number > root.MaxStaleRootBlockHeightDiff {
		floor = uint64(tip.Number - root.MaxStaleRootBlockHeightDiff)
	}
	// If the target's direct parent is known, no ancestry search is needed.
	parent, err := t.rootChain.GetRootHeader(t.targetHeader.ParentHash)
	if err != nil {
		return nil, fmt.Errorf("%w: look up target parent: %w", ErrSyncLocal, err)
	}
	if parent != nil && parent.Hash() == t.targetHeader.ParentHash && uint64(parent.Number)+1 == uint64(t.targetHeader.Number) && uint64(parent.Number) >= floor {
		return parent, nil
	}
	start, end := floor, uint64(min(tip.Number, t.targetHeader.Number))
	var best *types.RootBlockHeader
	for start <= end {
		// Sample at most 500 heights, then narrow the interval around the last
		// locally stored sample. uint64 arithmetic avoids height-zero underflow.
		span := (end-start)/rootSyncHeaderLimit + 1
		limit := uint32((end-start)/span + 1)
		// skip counts omitted heights, so skip=span-1 gives samples separated by
		// span blocks. This searches a wide fork window without downloading all
		// its headers; later rounds reduce span as the interval gets smaller.
		headers, err := t.downloadHeaders(ctx, start, uint32(span-1), limit)
		if err != nil {
			return nil, err
		}
		// A heavier tip may be shorter after a reorg. Like Python, keep the
		// search state and shrink its upper bound. If best belongs to an old
		// branch, forward header validation will reject that starting point.
		end = min(end, uint64(t.targetHeader.Number))
		// Search samples from high to low. A missing block rules out all its
		// descendants as stored ancestors; a known block raises the lower bound.
		for i := len(headers) - 1; i >= 0; i-- {
			header := headers[i]
			block, err := t.rootChain.GetRootBlock(header.Hash())
			if err != nil {
				return nil, fmt.Errorf("%w: look up root ancestor: %w", ErrSyncLocal, err)
			}
			if block != nil {
				best = block.Header()
				start = uint64(header.Number) + 1
				break
			}
			if header.Number == 0 {
				return nil, fmt.Errorf("%w: no common root ancestor", ErrSyncPeer)
			}
			end = uint64(header.Number) - 1
		}
	}
	if best == nil {
		return nil, fmt.Errorf("%w: no common root ancestor within staleness limit", ErrSyncPeer)
	}
	return best, nil
}

// downloadHeaders requests up to limit headers at heights start+i*(skip+1).
// For example, start=100 and skip=2 selects 100, 103, 106, ...; skip=0 selects
// consecutive heights. Sparse queries serve ancestor search; consecutive queries
// supply block hashes for forward sync. A short reply is valid, an empty one fails.
// The reported tip becomes the target after sanity and TD checks, even if a reorg
// leaves no usable headers for this request.
func (t *SyncTask) downloadHeaders(ctx context.Context, start uint64, skip, limit uint32) ([]*types.RootBlockHeader, error) {
	requestCtx, cancel := context.WithTimeout(ctx, rootSyncTimeout)
	defer cancel()
	result, err := t.p2pClient.SendGetRootHeaders(requestCtx, t.peerID, common.Hash{}, new(big.Int).SetUint64(start), limit, skip, false)
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, fmt.Errorf("%w: download root headers: %w", ErrSyncPeer, err)
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if result == nil || result.RootTip == nil {
		return nil, fmt.Errorf("%w: missing peer root tip", ErrSyncPeer)
	}
	if err := result.RootTip.SanityCheck(); err != nil {
		return nil, fmt.Errorf("%w: invalid peer root tip: %w", ErrSyncPeer, err)
	}
	// A reorg may lower height while increasing TD. Compare weight to the
	// latest target, and separately check that the requested height is available.
	if result.RootTip.TotalDifficulty.Cmp(&t.targetHeader.TotalDifficulty) < 0 {
		return nil, fmt.Errorf("%w: peer root total difficulty is lower than sync target", ErrSyncPeer)
	}
	// Keep the checked tip as this task's target, even if a reorg makes the
	// requested height unavailable.
	t.targetHeader = result.RootTip
	if uint64(result.RootTip.Number) < start {
		return nil, fmt.Errorf("%w: peer root tip is below requested height", ErrSyncReorg)
	}
	if len(result.Headers) == 0 {
		return nil, fmt.Errorf("%w: root header download made no progress", ErrSyncPeer)
	}
	if len(result.Headers) > int(limit) {
		return nil, fmt.Errorf("%w: too many root headers", ErrSyncPeer)
	}
	for i, header := range result.Headers {
		if err := header.SanityCheck(); err != nil {
			return nil, fmt.Errorf("%w: invalid root header: %w", ErrSyncPeer, err)
		}
		if uint64(header.Number) != start+uint64(i)*(uint64(skip)+1) || header.Number > result.RootTip.Number {
			return nil, fmt.Errorf("%w: root header outside requested heights", ErrSyncPeer)
		}
	}
	return result.Headers, nil
}

// validateHeaders checks a consecutive download against its stored ancestor and
// latest target. Sparse ancestor samples cannot use this parent-link check.
// These are structural checks; InsertBlock still verifies difficulty and seals.
func (t *SyncTask) validateHeaders(parent *types.RootBlockHeader, headers []*types.RootBlockHeader) error {
	for i, header := range headers {
		if uint64(header.Number) != uint64(parent.Number)+1 || header.ParentHash != parent.Hash() {
			// Only the first link crosses response snapshots and may have
			// become stale after a reorg. Broken links within one reply are invalid.
			kind := ErrSyncPeer
			if i == 0 {
				kind = ErrSyncReorg
			}
			return fmt.Errorf("%w: root headers do not connect to ancestor", kind)
		}
		td, overflow := new(uint256.Int).AddOverflow(&parent.TotalDifficulty, &header.Difficulty)
		if overflow || td.Cmp(&header.TotalDifficulty) != 0 {
			return fmt.Errorf("%w: invalid root header total difficulty", ErrSyncPeer)
		}
		if header.Number == t.targetHeader.Number && header.Hash() != t.targetHeader.Hash() {
			return fmt.Errorf("%w: peer root chain no longer reaches sync target", ErrSyncReorg)
		}
		parent = header
	}
	return nil
}

// downloadBlocks fetches one batch without importing and returns blocks in headers
// order. The caller must supply validated, non-nil headers with unique hashes,
// consecutive increasing heights and valid parent links. The batch must contain
// at most rootSyncBlockBatch headers.
// Each request includes all remaining missing hashes; received blocks stay cached.
// Empty replies fail immediately. Otherwise give up after rootSyncBlockAttempts
// requests, even with partial progress.
func (t *SyncTask) downloadBlocks(ctx context.Context, headers []*types.RootBlockHeader) ([]*types.RootBlock, error) {
	// This map holds only missing hashes and their final result positions.
	hashToIndex := make(map[common.Hash]int, len(headers))
	for i, header := range headers {
		hashToIndex[header.Hash()] = i
	}
	blocks := make([]*types.RootBlock, len(headers))
	// Retry missing blocks after partial replies, including payload-limited ones.
	// Partial progress does not reset the limit of three requests in total.
	// Unusually large roots may still leave the batch incomplete after these
	// attempts; keep the request limit rather than adding adaptive batching.
	for attempt := 0; len(hashToIndex) > 0 && attempt < rootSyncBlockAttempts; attempt++ {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		requestCtx, cancel := context.WithTimeout(ctx, rootSyncTimeout)
		// GetRootBlocks looks up hashes independently, so request order need not
		// match header order. The saved indices restore that order on receipt.
		receivedBlocks, err := t.p2pClient.SendGetRootBlocks(requestCtx, t.peerID, slices.Collect(maps.Keys(hashToIndex)))
		cancel()
		if err != nil {
			if ctx.Err() != nil {
				return nil, ctx.Err()
			}
			return nil, fmt.Errorf("%w: download root blocks: %w", ErrSyncPeer, err)
		}
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if len(receivedBlocks) == 0 {
			return nil, fmt.Errorf("%w: root block download made no progress", ErrSyncPeer)
		}
		if len(receivedBlocks) > len(hashToIndex) {
			return nil, fmt.Errorf("%w: too many root blocks", ErrSyncPeer)
		}
		for _, block := range receivedBlocks {
			if block == nil {
				return nil, fmt.Errorf("%w: nil root block", ErrSyncPeer)
			}
			hash := block.Hash()
			// A missing entry means an unrequested block or a duplicate already
			// accepted in this or an earlier reply. Reject it before writing.
			index, ok := hashToIndex[hash]
			if !ok {
				return nil, fmt.Errorf("%w: unexpected or duplicate root block", ErrSyncPeer)
			}
			blocks[index] = block
			// Removing the hash keeps this block cached in the result slice while
			// excluding it from subsequent requests.
			delete(hashToIndex, hash)
		}
	}
	// Return no batch on failure; Run must not import an incomplete result.
	if len(hashToIndex) != 0 {
		return nil, fmt.Errorf("%w: root block download incomplete after %d attempts: %d blocks missing", ErrSyncPeer, rootSyncBlockAttempts, len(hashToIndex))
	}
	return blocks, nil
}

// syncShardBlocks downloads unreported shard blocks through their owning shards.
// All reports must be visible in master before the root can be imported.
func (t *SyncTask) syncShardBlocks(ctx context.Context, block *types.RootBlock) error {
	type shardBlocks struct {
		chainID *big.Int
		hashes  []common.Hash
	}
	// Check the entire header list before starting RPCs. Only configured chain
	// IDs may form groups, so a peer cannot invent extra shard sync destinations.
	missing := make(map[string]*shardBlocks)
	for _, header := range block.ShardBlockHeaders() {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := header.SanityCheckQKC(); err != nil {
			return fmt.Errorf("%w: invalid shard header in root block: %w", ErrSyncPeer, err)
		}
		extra, _ := header.QKCExtra() // SanityCheckQKC validated the encoded fields.
		if !t.chainIDs[extra.ChainID.String()] {
			return fmt.Errorf("%w: unconfigured shard chain ID: %s", ErrSyncPeer, extra.ChainID)
		}
		known, err := t.rootChain.HasValidatedShardBlock(header.Hash())
		if err != nil {
			return fmt.Errorf("%w: read shard validation record: %w", ErrSyncLocal, err)
		}
		if !known {
			key := extra.ChainID.String()
			if missing[key] == nil {
				missing[key] = &shardBlocks{chainID: extra.ChainID}
			}
			missing[key].hashes = append(missing[key].hashes, header.Hash())
		}
	}
	// Shards bound each remote download batch. Validation, cross-shard delivery
	// and reporting share the caller's lifetime rather than one download timeout.
	group, groupCtx := errgroup.WithContext(ctx)
	for _, shard := range missing {
		group.Go(func() error {
			if err := groupCtx.Err(); err != nil {
				return err
			}
			return t.clusterClient.SyncShardBlocks(groupCtx, shard.chainID, shard.hashes, t.peerID)
		})
	}
	if err := group.Wait(); err != nil {
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// TODO(sync): Map explicit peer faults to ErrSyncPeer once SyncShardBlocks
		// exposes them separately from cluster RPC, storage and report failures.
		return fmt.Errorf("%w: sync shard dependencies: %w", ErrSyncLocal, err)
	}
	// Reports are not deleted, so only missing blocks need rechecking.
	for _, shard := range missing {
		for _, hash := range shard.hashes {
			known, err := t.rootChain.HasValidatedShardBlock(hash)
			if err != nil {
				return fmt.Errorf("%w: recheck shard validation record: %w", ErrSyncLocal, err)
			}
			if !known {
				return fmt.Errorf("%w: shard block %x still unavailable after sync", ErrSyncLocal, hash)
			}
		}
	}
	return nil
}

// addBlock checks the body commitment before triggering shard downloads. Once
// shard reports are available, InsertBlock handles full validation and delivery.
func (t *SyncTask) addBlock(ctx context.Context, block *types.RootBlock) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for _, header := range block.ShardBlockHeaders() {
		if header == nil {
			return fmt.Errorf("%w: missing shard header in root block", ErrSyncPeer)
		}
	}
	if types.CalcShardHeaderHash(block.ShardBlockHeaders()) != block.ShardHeaderHash() {
		return fmt.Errorf("%w: invalid root body", ErrSyncPeer)
	}
	if err := t.syncShardBlocks(ctx, block); err != nil {
		return err
	}
	// Cancellation during shard sync must prevent starting an import. Once
	// InsertBlock starts, its backend lifetime controls commit and shard delivery.
	if err := ctx.Err(); err != nil {
		return err
	}
	if err := t.rootChain.InsertBlock(block); err != nil {
		kind := ErrSyncLocal
		if errors.Is(err, root.ErrBlockVerification) {
			// Verification can also fail on local dependencies, such as DB/RPC reads.
			// We accept disconnecting the peer in those cases to keep classification simple.
			kind = ErrSyncPeer
		}
		return fmt.Errorf("%w: insert root block %x: %w", kind, block.Hash(), err)
	}
	return nil
}
