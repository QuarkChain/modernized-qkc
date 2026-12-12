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
	"math/big"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// The network and shard dependency are external to this PR. These fakes keep
// root history in memory and exercise the real task through its Run entry point.
type syncTestChain struct {
	tip       *types.RootBlockHeader
	blocks    map[common.Hash]*types.RootBlock
	inserted  []common.Hash
	readErr   error
	insertErr error
	onInsert  func(*types.RootBlock) error
	mu        sync.Mutex
	validated map[common.Hash]bool
	shardErr  error
}

// Ready keeps this import fixture usable; startup transitions are tested separately.
func (c *syncTestChain) Ready() bool { return true }

// RootTip exposes the fake's fork-choice head independently of stored side roots.
func (c *syncTestChain) RootTip() *types.RootBlockHeader { return c.tip }

// GetRootBlock supports hash lookups and injected storage failures.
func (c *syncTestChain) GetRootBlock(hash common.Hash) (*types.RootBlock, error) {
	return c.blocks[hash], c.readErr
}

// GetRootHeader derives a parent snapshot from the same stored block history.
func (c *syncTestChain) GetRootHeader(hash common.Hash) (*types.RootBlockHeader, error) {
	if block := c.blocks[hash]; block != nil {
		return block.Header(), c.readErr
	}
	return nil, c.readErr
}

// HasValidatedShardBlock observes reports written by concurrent fake shards.
func (c *syncTestChain) HasValidatedShardBlock(hash common.Hash) (bool, error) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return c.validated[hash], c.shardErr
}

// InsertBlock checks task dependency ordering and records completed imports.
// Consensus itself is exercised by the root package's tests, not this fake.
func (c *syncTestChain) InsertBlock(block *types.RootBlock) error {
	if c.insertErr != nil {
		return c.insertErr
	}
	if c.blocks[block.ParentHash()] == nil {
		return errors.New("inserting root before its parent")
	}
	for _, header := range block.ShardBlockHeaders() {
		if known, _ := c.HasValidatedShardBlock(header.Hash()); !known {
			return errors.New("inserting root before shard validation")
		}
	}
	if c.onInsert != nil {
		if err := c.onInsert(block); err != nil {
			return err
		}
	}
	c.blocks[block.Hash()] = block
	c.inserted = append(c.inserted, block.Hash())
	if block.TotalDifficulty().Cmp(&c.tip.TotalDifficulty) > 0 {
		c.tip = block.Header()
	}
	return nil
}

type syncTestPeer struct {
	remote      []*types.RootBlock
	byHash      map[common.Hash]*types.RootBlock
	headerCalls int
	blockCalls  int
	closed      []uint64
	headers     func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error)
	blocks      func(context.Context, []common.Hash) ([]*types.RootBlock, error)
}

func (p *syncTestPeer) ClosePeer(peerID uint64) {
	p.closed = append(p.closed, peerID)
}

// BroadcastNewTip rejects announcements because task execution must not broadcast.
func (*syncTestPeer) BroadcastNewTip(*types.RootBlockHeader) error {
	return errors.New("task must not broadcast tips")
}

// SendGetRootHeaders checks request routing and lets tests inject peer responses.
func (p *syncTestPeer) SendGetRootHeaders(ctx context.Context, peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	p.headerCalls++
	if peerID != 42 || hash != (common.Hash{}) || height == nil || reverse || limit > 500 {
		return nil, errors.New("invalid header request")
	}
	if p.headers != nil {
		return p.headers(ctx, height.Uint64(), limit, skip)
	}
	return p.headerResponse(height.Uint64(), limit, skip), nil
}

// headerResponse models the wire skip rule: each returned height advances skip+1.
func (p *syncTestPeer) headerResponse(start uint64, limit, skip uint32) *qkcnet.RootHeadersResult {
	result := &qkcnet.RootHeadersResult{RootTip: p.remote[len(p.remote)-1].Header()}
	for n := start; n < uint64(len(p.remote)) && len(result.Headers) < int(limit); n += uint64(skip) + 1 {
		result.Headers = append(result.Headers, p.remote[n].Header())
	}
	return result
}

// SendGetRootBlocks serves the fake peer's blocks or an injected partial reply.
func (p *syncTestPeer) SendGetRootBlocks(ctx context.Context, peerID uint64, hashes []common.Hash) ([]*types.RootBlock, error) {
	p.blockCalls++
	if peerID != 42 || len(hashes) == 0 || len(hashes) > 100 {
		return nil, errors.New("invalid block request")
	}
	if p.blocks != nil {
		return p.blocks(ctx, hashes)
	}
	var blocks []*types.RootBlock
	for _, hash := range hashes {
		if block := p.byHash[hash]; block != nil {
			blocks = append(blocks, block)
		}
	}
	return blocks, nil
}

type syncTestCluster struct {
	root.ClusterClient
	syncBlocks func(context.Context, *big.Int, []common.Hash, uint64) error
}

// newSyncTestCluster supplies only shard sync; other cluster operations are unused.
func newSyncTestCluster(syncBlocks func(context.Context, *big.Int, []common.Hash, uint64) error) syncTestCluster {
	return syncTestCluster{syncBlocks: syncBlocks}
}

// SyncShardBlocks delegates validation reports, blocking and failures to test hooks.
func (f syncTestCluster) SyncShardBlocks(ctx context.Context, id *big.Int, hashes []common.Hash, peer uint64) error {
	return f.syncBlocks(ctx, id, hashes, peer)
}

// syncTestRoots builds linked, unit-difficulty roots. The branch marker gives
// forks different hashes without changing their heights or cumulative weight.
func syncTestRoots(parent *types.RootBlock, count int, branch byte) []*types.RootBlock {
	blocks := []*types.RootBlock{parent}
	for range count {
		header := parent.Header()
		header.Number++
		header.Time++
		header.ParentHash = parent.Hash()
		header.Extra = []byte{branch}
		header.TotalDifficulty.AddUint64(&header.TotalDifficulty, 1)
		parent = types.NewRootBlock(header, nil, nil)
		blocks = append(blocks, parent)
	}
	return blocks
}

// newSyncTest starts local history at genesis while the peer owns count successors.
// Optional chain IDs configure the task's allowlist before its construction.
func newSyncTest(t *testing.T, count int, chainIDs ...int64) (*SyncTask, *syncTestChain, *syncTestPeer) {
	t.Helper()
	genesis := types.NewRootBlock(&types.RootBlockHeader{Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1)}, nil, nil)
	remote := syncTestRoots(genesis, count, 1)
	chain := &syncTestChain{
		tip: genesis.Header(), blocks: map[common.Hash]*types.RootBlock{genesis.Hash(): genesis},
		validated: make(map[common.Hash]bool),
	}
	if len(chainIDs) == 0 {
		chainIDs = []int64{10001, 10002}
	}
	ids := make(map[string]bool, len(chainIDs))
	for _, id := range chainIDs {
		ids[big.NewInt(id).String()] = true
	}
	peer := &syncTestPeer{remote: remote, byHash: make(map[common.Hash]*types.RootBlock)}
	for _, block := range remote {
		peer.byHash[block.Hash()] = block
	}
	cluster := newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
		return errors.New("unexpected shard sync")
	})
	task, err := NewSyncTask(remote[len(remote)-1].Header(), 42, ids, peer, cluster, chain)
	if err != nil {
		t.Fatal(err)
	}
	return task, chain, peer
}

// requireSyncError runs the full task and checks which failure reached its caller.
func requireSyncError(t *testing.T, task *SyncTask, contains string) error {
	t.Helper()
	err := task.Run(t.Context())
	if err == nil || !strings.Contains(err.Error(), contains) {
		t.Fatalf("Run error = %v, want %q", err, contains)
	}
	return err
}

// TestSyncTaskBatchesAndImportsInOrder crosses both header and block batch limits
// and checks that the entire target branch is imported in parent-first order.
func TestSyncTaskBatchesAndImportsInOrder(t *testing.T) {
	task, chain, peer := newSyncTest(t, 507)
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	var want []common.Hash
	for _, block := range peer.remote[1:] {
		want = append(want, block.Hash())
	}
	if !slices.Equal(chain.inserted, want) || chain.tip.Hash() != task.targetHeader.Hash() {
		t.Fatal("did not import the entire target branch in order")
	}
}

// TestSyncTaskFollowsGrowingTip updates the target during both ancestor search
// and forward downloads, then imports through the latest reported tip.
func TestSyncTaskFollowsGrowingTip(t *testing.T) {
	task, chain, peer := newSyncTest(t, 6)
	extended := append(slices.Clone(peer.remote), syncTestRoots(peer.remote[6], 4, 1)[1:]...)
	for _, block := range extended[7:] {
		peer.byHash[block.Hash()] = block
	}
	peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
		switch peer.headerCalls {
		case 1:
			peer.remote = extended[:9]
		case 2:
			if task.targetHeader.Hash() != extended[8].Hash() || limit != 8 {
				t.Fatal("forward download did not use the tip reported during ancestor search")
			}
			peer.remote = extended
		}
		return peer.headerResponse(start, limit, skip), nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 10 || task.targetHeader.Hash() != extended[10].Hash() || chain.tip.Hash() != extended[10].Hash() {
		t.Fatal("did not follow the growing peer tip")
	}
}

// TestSyncTaskHandlesReorgDuringDownload follows a shorter, heavier branch when
// it extends the imported ancestor, and keeps the imported prefix if it does not.
func TestSyncTaskHandlesReorgDuringDownload(t *testing.T) {
	for _, test := range []struct {
		name       string
		forkHeight int
		tipHeight  int
		wantError  string
	}{
		{"connected", 2, 5, ""},
		{"disconnected", 0, 5, "connect to ancestor"},
		{"tip below ancestor", 0, 1, "tip is below requested height"},
	} {
		t.Run(test.name, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 6)
			replacement := append(slices.Clone(peer.remote[:test.forkHeight]), syncTestRoots(peer.remote[test.forkHeight], test.tipHeight-test.forkHeight, 3)...)
			// Only the final root needs greater difficulty to make this shorter
			// branch heavier than the original six-block target.
			header := replacement[test.tipHeight].Header()
			header.Difficulty.SetUint64(20)
			header.TotalDifficulty.Add(&replacement[test.tipHeight-1].Header().TotalDifficulty, &header.Difficulty)
			replacement[test.tipHeight] = types.NewRootBlock(header, nil, nil)
			peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				if start >= 3 {
					peer.remote = replacement
					for _, block := range replacement {
						peer.byHash[block.Hash()] = block
					}
				}
				return peer.headerResponse(start, min(limit, 2), skip), nil
			}
			if test.wantError == "" {
				if err := task.Run(t.Context()); err != nil {
					t.Fatal(err)
				}
				if len(chain.inserted) != test.tipHeight || chain.tip.Hash() != replacement[test.tipHeight].Hash() {
					t.Fatal("did not continue along the connected replacement branch")
				}
			} else {
				if err := requireSyncError(t, task, test.wantError); !errors.Is(err, ErrSyncReorg) {
					t.Fatalf("reorg classification: %v", err)
				}
				if len(chain.inserted) != 2 || peer.blockCalls != 1 || chain.tip.Hash() != chain.inserted[1] {
					t.Fatal("downloaded the disconnected branch or lost the imported prefix")
				}
			}
			if task.targetHeader.Hash() != replacement[test.tipHeight].Hash() {
				t.Fatal("did not retain the latest peer tip")
			}
		})
	}
}

// TestSyncTaskShrinksAncestorSearchOnReorg bounds the next sparse request by a
// shorter, heavier tip, then imports its single unknown successor.
func TestSyncTaskShrinksAncestorSearchOnReorg(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1300)
	for _, block := range peer.remote[:1000] {
		chain.blocks[block.Hash()] = block
	}
	local := syncTestRoots(peer.remote[999], 201, 2)
	for _, block := range local[1:] {
		chain.blocks[block.Hash()] = block
	}
	chain.tip = local[201].Header()
	header := peer.remote[1000].Header()
	header.Extra = []byte{3}
	header.Difficulty.SetUint64(400)
	header.TotalDifficulty.Add(&peer.remote[999].Header().TotalDifficulty, &header.Difficulty)
	replacement := types.NewRootBlock(header, nil, nil)
	peer.remote = append(peer.remote[:1000], replacement)
	peer.byHash[replacement.Hash()] = replacement
	peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
		if peer.headerCalls == 2 && (start != 1000 || limit != 1 || skip != 0) {
			t.Fatal("ancestor search did not shrink to the shorter tip")
		}
		return peer.headerResponse(start, limit, skip), nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 1 || chain.tip.Hash() != replacement.Hash() || task.targetHeader.Hash() != replacement.Hash() {
		t.Fatal("did not import the shorter, heavier tip from its stored parent")
	}
}

// TestSyncTaskRejectsAncestorFromPreviousBranch lets a reorg invalidate a stored
// ancestor sample. Forward validation must reject it before downloading blocks.
func TestSyncTaskRejectsAncestorFromPreviousBranch(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1300)
	for _, block := range peer.remote[:901] {
		chain.blocks[block.Hash()] = block
	}
	local := syncTestRoots(peer.remote[900], 300, 2)
	for _, block := range local[1:] {
		chain.blocks[block.Hash()] = block
	}
	chain.tip = local[300].Header()
	replacement := append(slices.Clone(peer.remote[:100]), syncTestRoots(peer.remote[100], 1201, 3)...)
	peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
		if peer.headerCalls == 2 {
			// The first sparse reply saved height 900. The new branch shares
			// history only through height 100, so that saved ancestor is stale.
			peer.remote = replacement
		}
		return peer.headerResponse(start, limit, skip), nil
	}
	requireSyncError(t, task, "connect to ancestor")
	if peer.blockCalls != 0 || len(chain.inserted) != 0 || task.targetHeader.Hash() != replacement[1301].Hash() {
		t.Fatal("accepted a stale ancestor or lost the latest peer tip")
	}
}

// TestSyncTaskSkipsKnownOrLighterTargets ensures obsolete work causes no downloads.
func TestSyncTaskSkipsKnownOrLighterTargets(t *testing.T) {
	for _, known := range []bool{false, true} {
		t.Run(map[bool]string{false: "lighter", true: "known"}[known], func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 2)
			if known {
				chain.blocks[peer.remote[2].Hash()] = peer.remote[2]
			} else {
				chain.tip = peer.remote[2].Header()
			}
			if err := task.Run(t.Context()); err != nil {
				t.Fatal(err)
			}
			if peer.headerCalls != 0 || peer.blockCalls != 0 || len(chain.inserted) != 0 {
				t.Fatal("unnecessary download or import")
			}
		})
	}
}

// TestSyncTaskFindsForkAncestorWithPartialHeaders keeps different local and peer
// tips while truncating replies, so short pages must not end ancestor discovery.
func TestSyncTaskFindsForkAncestorWithPartialHeaders(t *testing.T) {
	task, chain, peer := newSyncTest(t, 20)
	for _, block := range peer.remote[:6] {
		chain.blocks[block.Hash()] = block
	}
	local := syncTestRoots(peer.remote[5], 10, 2)
	for _, block := range local[1:] {
		chain.blocks[block.Hash()] = block
	}
	chain.tip = local[len(local)-1].Header()
	peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
		return peer.headerResponse(start, min(limit, 2), skip), nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 15 || chain.inserted[0] != peer.remote[6].Hash() || chain.tip.Hash() != task.targetHeader.Hash() {
		t.Fatal("did not resume from the shared fork ancestor")
	}
}

// TestSyncTaskFindsSparseAncestor uses a fork interval larger than one header page
// and checks that sparse samples narrow to the latest shared block.
func TestSyncTaskFindsSparseAncestor(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1300)
	for _, block := range peer.remote[:751] {
		chain.blocks[block.Hash()] = block
	}
	local := syncTestRoots(peer.remote[750], 450, 2)
	for _, block := range local[1:] {
		chain.blocks[block.Hash()] = block
	}
	chain.tip = local[450].Header()
	sampled := false
	peer.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
		sampled = sampled || skip > 0
		return peer.headerResponse(start, limit, skip), nil
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if !sampled || peer.headerCalls > 20 || len(chain.inserted) != 550 || chain.inserted[0] != peer.remote[751].Hash() {
		t.Fatal("did not narrow sparse samples to the shared ancestor")
	}
}

// TestSyncTaskReusesStoredSideBranchParent avoids redownloading a target's parent
// merely because it is not on the current canonical branch.
func TestSyncTaskReusesStoredSideBranchParent(t *testing.T) {
	task, chain, peer := newSyncTest(t, 5)
	for _, block := range peer.remote[1:5] {
		chain.blocks[block.Hash()] = block
	}
	local := syncTestRoots(peer.remote[0], 3, 2)
	chain.tip = local[3].Header()
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 1 || peer.headerCalls != 1 {
		t.Fatal("did not use the stored side-branch parent")
	}
}

// sameSyncHashes compares requested hashes without relying on map iteration order.
// Missing, unexpected or duplicate hashes must still make the comparison fail.
func sameSyncHashes(got, want []common.Hash) bool {
	if len(got) != len(want) {
		return false
	}
	remaining := make(map[common.Hash]bool, len(want))
	for _, hash := range want {
		remaining[hash] = true
	}
	for _, hash := range got {
		if !remaining[hash] {
			return false
		}
		delete(remaining, hash)
	}
	return len(remaining) == 0
}

// TestSyncTaskPartialUnorderedBlocks delivers the end of a batch first; filling
// both missing hashes in one follow-up must produce ordered imports.
func TestSyncTaskPartialUnorderedBlocks(t *testing.T) {
	task, chain, peer := newSyncTest(t, 4)
	peer.blocks = func(_ context.Context, hashes []common.Hash) ([]*types.RootBlock, error) {
		if len(chain.inserted) != 0 {
			return nil, errors.New("imported before the download batch completed")
		}
		switch peer.blockCalls {
		case 1:
			return []*types.RootBlock{peer.remote[4], peer.remote[3]}, nil
		case 2:
			if !sameSyncHashes(hashes, []common.Hash{peer.remote[1].Hash(), peer.remote[2].Hash()}) {
				return nil, errors.New("follow-up did not request all missing hashes")
			}
			return []*types.RootBlock{peer.remote[2], peer.remote[1]}, nil
		default:
			return nil, errors.New("unnecessary block request")
		}
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 4 || peer.blockCalls != 2 || chain.tip.Hash() != task.targetHeader.Hash() {
		t.Fatal("partial replies lost or reordered blocks")
	}
}

// TestSyncTaskDownloadBlocksDoesNotImport checks the download method's boundary:
// it returns ordered data and leaves all root writes to its caller.
func TestSyncTaskDownloadBlocksDoesNotImport(t *testing.T) {
	task, chain, peer := newSyncTest(t, 2)
	headers := []*types.RootBlockHeader{peer.remote[1].Header(), peer.remote[2].Header()}
	peer.blocks = func(context.Context, []common.Hash) ([]*types.RootBlock, error) {
		return []*types.RootBlock{peer.remote[2], peer.remote[1]}, nil
	}
	blocks, err := task.downloadBlocks(t.Context(), headers)
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 2 || blocks[0].Hash() != peer.remote[1].Hash() || blocks[1].Hash() != peer.remote[2].Hash() {
		t.Fatal("download returned blocks out of header order")
	}
	if len(chain.inserted) != 0 || chain.tip.Number != 0 {
		t.Fatal("download modified the root chain")
	}
}

// TestSyncTaskRetainsBlocksAcrossFollowUps checks that partial replies retain
// cached blocks and each request contains exactly the missing hashes.
func TestSyncTaskRetainsBlocksAcrossFollowUps(t *testing.T) {
	task, chain, peer := newSyncTest(t, 4)
	peer.blocks = func(_ context.Context, hashes []common.Hash) ([]*types.RootBlock, error) {
		remaining := []common.Hash{peer.remote[1].Hash(), peer.remote[2].Hash()}
		switch peer.blockCalls {
		case 1:
			return []*types.RootBlock{peer.remote[4]}, nil
		case 2:
			if !sameSyncHashes(hashes, append(remaining, peer.remote[3].Hash())) {
				return nil, errors.New("cached block was requested again")
			}
			return []*types.RootBlock{peer.remote[3]}, nil
		case 3:
			if !sameSyncHashes(hashes, remaining) {
				return nil, errors.New("follow-up lost its missing hashes")
			}
			return []*types.RootBlock{peer.remote[2], peer.remote[1]}, nil
		default:
			return nil, errors.New("unnecessary follow-up")
		}
	}
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if peer.blockCalls != 3 || len(chain.inserted) != 4 {
		t.Fatal("failed to complete the batch on the last allowed follow-up")
	}
}

// TestSyncTaskRejectsMalformedReplies checks remote-controlled headers, tips and
// block lists are rejected before any malformed batch is imported.
func TestSyncTaskRejectsMalformedReplies(t *testing.T) {
	tests := []struct {
		name string
		edit func(*SyncTask, *syncTestChain, *syncTestPeer)
		want string
	}{
		{"missing tip", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error) { return nil, nil }
		}, "missing peer root tip"},
		{"lower peer TD", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				r.RootTip.TotalDifficulty.SubUint64(&r.RootTip.TotalDifficulty, 1)
				return r, nil
			}
		}, "total difficulty is lower than sync target"},
		{"tip below requested height", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				if start > 0 {
					r.RootTip.Number = uint32(start - 1)
				}
				return r, nil
			}
		}, "tip is below requested height"},
		{"wrong height", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				r.Headers[0].Number++
				return r, nil
			}
		}, "requested heights"},
		{"nil header", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				r.Headers[0] = nil
				return r, nil
			}
		}, "invalid root header"},
		{"disconnected headers", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				if skip == 0 && start > 0 {
					r.Headers[0].ParentHash = common.Hash{99}
				}
				return r, nil
			}
		}, "connect to ancestor"},
		{"disconnected interior headers", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				if skip == 0 && start > 0 {
					r.Headers[1].ParentHash = common.Hash{99}
				}
				return r, nil
			}
		}, "connect to ancestor"},
		{"invalid TD", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				if start > 0 {
					r.Headers[0].TotalDifficulty.AddUint64(&r.Headers[0].TotalDifficulty, 1)
				}
				return r, nil
			}
		}, "total difficulty"},
		{"wrong target", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.headers = func(_ context.Context, start uint64, limit, skip uint32) (*qkcnet.RootHeadersResult, error) {
				r := p.headerResponse(start, limit, skip)
				r.RootTip.Extra = []byte{99}
				return r, nil
			}
		}, "sync target"},
		{"duplicate blocks", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.blocks = func(_ context.Context, hashes []common.Hash) ([]*types.RootBlock, error) {
				return []*types.RootBlock{p.byHash[hashes[0]], p.byHash[hashes[0]]}, nil
			}
		}, "duplicate"},
		{"wrong block hash", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.blocks = func(context.Context, []common.Hash) ([]*types.RootBlock, error) {
				return []*types.RootBlock{p.remote[0]}, nil
			}
		}, "unexpected"},
		{"nil block", func(_ *SyncTask, _ *syncTestChain, p *syncTestPeer) {
			p.blocks = func(context.Context, []common.Hash) ([]*types.RootBlock, error) { return []*types.RootBlock{nil}, nil }
		}, "nil root block"},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 2)
			initialTarget := task.targetHeader.Hash()
			test.edit(task, chain, peer)
			err := requireSyncError(t, task, test.want)
			want := ErrSyncPeer
			if test.name == "disconnected headers" || test.name == "wrong target" || test.name == "tip below requested height" {
				want = ErrSyncReorg
			}
			if !errors.Is(err, want) {
				t.Fatalf("error classification: %v, want %v", err, want)
			}
			if test.name == "lower peer TD" && task.targetHeader.Hash() != initialTarget {
				t.Fatal("invalid peer tip replaced the task target")
			}
			if len(chain.inserted) != 0 {
				t.Fatal("imported a malformed response")
			}
			if peer.blockCalls > 1 {
				t.Fatal("retried an invalid block response")
			}
		})
	}
}

// TestSyncTaskStopsOnEmptyHeaders keeps header lookup failures separate from
// missing-block follow-ups: empty header replies still fail immediately.
func TestSyncTaskStopsOnEmptyHeaders(t *testing.T) {
	task, chain, peer := newSyncTest(t, 2)
	peer.headers = func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error) {
		return &qkcnet.RootHeadersResult{RootTip: task.targetHeader}, nil
	}
	requireSyncError(t, task, "no progress")
	if peer.headerCalls != 1 || peer.blockCalls != 0 || len(chain.inserted) != 0 {
		t.Fatal("empty headers triggered retries or block processing")
	}
}

// TestSyncTaskBoundsMissingBlockFollowUps checks empty replies stop immediately
// and slow partial progress is limited to three requests in total.
func TestSyncTaskBoundsMissingBlockFollowUps(t *testing.T) {
	for _, mode := range []string{"empty", "one missing", "slow progress"} {
		t.Run(mode, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 5)
			peer.blocks = func(_ context.Context, hashes []common.Hash) ([]*types.RootBlock, error) {
				switch mode {
				case "one missing":
					if peer.blockCalls == 1 {
						return peer.remote[1:5], nil
					}
					if !slices.Equal(hashes, []common.Hash{peer.remote[5].Hash()}) {
						return nil, errors.New("follow-up requested already cached blocks")
					}
				case "slow progress":
					return []*types.RootBlock{peer.byHash[hashes[len(hashes)-1]]}, nil
				}
				return nil, nil
			}
			want, wantCalls := "root block download made no progress", 1
			switch mode {
			case "one missing":
				wantCalls = 2
			case "slow progress":
				want = "incomplete after 3 attempts: 2 blocks missing"
				wantCalls = 3
			}
			requireSyncError(t, task, want)
			if peer.blockCalls != wantCalls || len(chain.inserted) != 0 {
				t.Fatalf("made %d requests and %d imports for an incomplete batch", peer.blockCalls, len(chain.inserted))
			}
		})
	}
}

// TestSyncTaskAncestorBounds covers unrelated genesis, the fork-window limit and
// uint32's maximum height without constructing billions of intervening roots.
func TestSyncTaskAncestorBounds(t *testing.T) {
	for _, kind := range []string{"different genesis", "stale", "maximum height"} {
		t.Run(kind, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 2)
			switch kind {
			case "different genesis":
				chain.blocks = make(map[common.Hash]*types.RootBlock)
			case "stale":
				chain.tip.Number = qkc.MaxStaleRootBlockHeightDiff + 10
			case "maximum height":
				// Only the final two blocks are needed; this also exercises the
				// parent fast path without allocating billions of ancestors.
				parent := peer.remote[0].Header()
				parent.Number = math.MaxUint32 - 1
				block := types.NewRootBlock(parent, nil, nil)
				remote := syncTestRoots(block, 1, 1)
				chain.blocks = map[common.Hash]*types.RootBlock{block.Hash(): block}
				chain.tip = parent
				task.targetHeader = remote[1].Header()
				peer.byHash[remote[1].Hash()] = remote[1]
				peer.headers = func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error) {
					return &qkcnet.RootHeadersResult{RootTip: remote[1].Header(), Headers: []*types.RootBlockHeader{remote[1].Header()}}, nil
				}
			}
			if kind == "maximum height" {
				if err := task.Run(t.Context()); err != nil {
					t.Fatal(err)
				}
				if chain.tip.Number != math.MaxUint32 {
					t.Fatal("lost maximum-height target")
				}
			} else {
				if err := requireSyncError(t, task, "ancestor"); !errors.Is(err, ErrSyncPeer) {
					t.Fatalf("ancestor failure classification = %v, want ErrSyncPeer", err)
				}
				if len(chain.inserted) != 0 {
					t.Fatal("imported without an ancestor")
				}
			}
		})
	}
}

// syncTestShardHeader supplies a header that passes QKC field sanity checks.
func syncTestShardHeader(id int64, number int64) *coretypes.Header {
	return &coretypes.Header{
		Number: big.NewInt(number), Difficulty: new(big.Int), UncleHash: coretypes.EmptyUncleHash,
		Extra: (&coretypes.QKCExtra{ChainID: big.NewInt(id)}).Encode(),
	}
}

// setSyncTestBody replaces the one-block fixture's target before Run, keeping
// its header commitment, peer lookup and task target consistent.
func setSyncTestBody(task *SyncTask, peer *syncTestPeer, headers types.ShardBlockHeaders) {
	block := types.NewRootBlock(peer.remote[1].Header(), headers, nil)
	peer.remote[1] = block
	peer.byHash[block.Hash()] = block
	task.targetHeader = block.Header()
}

// TestSyncTaskWaitsForShardReportsBeforeImport holds both shards at a barrier:
// they must run concurrently, and neither unfinished dependency permits import.
func TestSyncTaskWaitsForShardReportsBeforeImport(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1)
	a, b := syncTestShardHeader(10001, 1), syncTestShardHeader(10002, 1)
	setSyncTestBody(task, peer, types.ShardBlockHeaders{a, b})
	started := make(chan int64, 2)
	release := make(chan struct{})
	task.clusterClient = newSyncTestCluster(func(ctx context.Context, id *big.Int, hashes []common.Hash, source uint64) error {
		if source != 42 {
			return errors.New("wrong shard source")
		}
		started <- id.Int64()
		select {
		case <-release:
		case <-ctx.Done():
			return ctx.Err()
		}
		chain.mu.Lock()
		for _, hash := range hashes {
			chain.validated[hash] = true
		}
		chain.mu.Unlock()
		return nil
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() { done <- task.Run(ctx) }()
	for range 2 {
		select {
		case <-started:
		case <-ctx.Done():
			close(release)
			<-done
			t.Fatal("shard dependencies were not synchronized concurrently")
		}
	}
	close(release)
	if err := <-done; err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 1 {
		t.Fatal("root was not imported after shard sync")
	}
}

// TestSyncTaskShardSyncUsesCallerContext allows shard download and validation to
// exceed one download timeout while still honoring caller cancellation/deadlines.
func TestSyncTaskShardSyncUsesCallerContext(t *testing.T) {
	for _, mode := range []string{"complete", "deadline", "cancel"} {
		t.Run(mode, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				task, chain, peer := newSyncTest(t, 1)
				setSyncTestBody(task, peer, types.ShardBlockHeaders{syncTestShardHeader(10001, 1)})
				task.clusterClient = newSyncTestCluster(func(ctx context.Context, _ *big.Int, hashes []common.Hash, _ uint64) error {
					// Model a 20-second download followed by 15 seconds of validation,
					// delivery and reporting. Only download batches own a 30s timeout.
					for _, delay := range []time.Duration{20 * time.Second, 15 * time.Second} {
						select {
						case <-time.After(delay):
						case <-ctx.Done():
							return ctx.Err()
						}
					}
					chain.mu.Lock()
					defer chain.mu.Unlock()
					for _, hash := range hashes {
						chain.validated[hash] = true
					}
					return nil
				})
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				var wantErr error
				wantElapsed := 35 * time.Second
				switch mode {
				case "deadline":
					var cancelDeadline context.CancelFunc
					ctx, cancelDeadline = context.WithTimeout(ctx, 25*time.Second)
					defer cancelDeadline()
					wantErr, wantElapsed = context.DeadlineExceeded, 25*time.Second
				case "cancel":
					timer := time.AfterFunc(25*time.Second, cancel)
					defer timer.Stop()
					wantErr, wantElapsed = context.Canceled, 25*time.Second
				}
				start := time.Now()
				err := task.Run(ctx)
				if !errors.Is(err, wantErr) || time.Since(start) != wantElapsed {
					t.Fatalf("error = %v, elapsed = %v; want %v after %v", err, time.Since(start), wantErr, wantElapsed)
				}
				wantImports := 0
				if mode == "complete" {
					wantImports = 1
				}
				if len(chain.inserted) != wantImports {
					t.Fatalf("imports = %d, want %d", len(chain.inserted), wantImports)
				}
			})
		})
	}
}

// TestSyncTaskTimesOutNetworkRequests uses a virtual clock to exercise
// request deadlines without waiting 30 real seconds for each stage.
func TestSyncTaskTimesOutNetworkRequests(t *testing.T) {
	for _, stage := range []string{"headers", "blocks"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				task, chain, peer := newSyncTest(t, 1)
				switch stage {
				case "headers":
					peer.headers = func(ctx context.Context, _ uint64, _, _ uint32) (*qkcnet.RootHeadersResult, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					}
				case "blocks":
					peer.blocks = func(ctx context.Context, _ []common.Hash) ([]*types.RootBlock, error) {
						<-ctx.Done()
						return nil, ctx.Err()
					}
				}
				err := task.Run(t.Context())
				if !errors.Is(err, context.DeadlineExceeded) {
					t.Fatalf("error = %v, want deadline exceeded", err)
				}
				want := ErrSyncPeer
				if stage == "shards" {
					want = ErrSyncLocal
				}
				if !errors.Is(err, want) {
					t.Fatalf("timeout classification = %v, want %v", err, want)
				}
				if len(chain.inserted) != 0 {
					t.Fatal("imported after a request timed out")
				}
			})
		})
	}
}

// TestSyncTaskRejectsIncompleteShardSync prevents import after missing reports or
// RPC/storage failures; an invalid body must not trigger shard downloads at all.
func TestSyncTaskRejectsIncompleteShardSync(t *testing.T) {
	for _, kind := range []string{"missing report", "RPC failure", "read failure", "invalid body", "invalid shard header"} {
		t.Run(kind, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 1)
			shard := syncTestShardHeader(10001, 1)
			if kind == "invalid shard header" {
				shard.GasUsed = 1
			}
			setSyncTestBody(task, peer, types.ShardBlockHeaders{shard})
			called := false
			task.clusterClient = newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
				called = true
				if kind == "RPC failure" {
					return errors.New("RPC failure")
				}
				return nil
			})
			want := "still unavailable"
			switch kind {
			case "RPC failure":
				want = "RPC failure"
			case "read failure":
				chain.shardErr = errors.New("read failure")
				want = "read failure"
			case "invalid shard header":
				want = "invalid shard header"
			case "invalid body":
				good := peer.remote[1]
				peer.byHash[good.Hash()] = types.NewRootBlockWithHeader(good.Header())
				want = "invalid root body"
			}
			err := requireSyncError(t, task, want)
			wantClass := ErrSyncLocal
			if kind == "invalid body" || kind == "invalid shard header" {
				wantClass = ErrSyncPeer
			}
			if !errors.Is(err, wantClass) {
				t.Fatalf("dependency error classification: %v, want %v", err, wantClass)
			}
			if len(chain.inserted) != 0 {
				t.Fatal("imported before shard dependency completion")
			}
			if (kind == "invalid body" || kind == "invalid shard header") && called {
				t.Fatal("downloaded shards for an invalid body")
			}
		})
	}
}

// TestSyncTaskSkipsValidatedShards reuses master's existing reports without RPCs.
func TestSyncTaskSkipsValidatedShards(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1)
	shard := syncTestShardHeader(10001, 1)
	setSyncTestBody(task, peer, types.ShardBlockHeaders{shard})
	chain.validated[shard.Hash()] = true
	if err := task.Run(t.Context()); err != nil {
		t.Fatal(err)
	}
	if len(chain.inserted) != 1 {
		t.Fatal("known shard did not permit root import")
	}
}

// TestSyncTaskPreservesErrorsAndCompletedImports checks errors remain identifiable
// and interruption retains the completed prefix without importing later roots.
func TestSyncTaskPreservesErrorsAndCompletedImports(t *testing.T) {
	for _, stage := range []string{"lookup", "headers", "blocks", "insert", "verify", "cancel"} {
		t.Run(stage, func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 3)
			sentinel := errors.New(stage)
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			switch stage {
			case "lookup":
				chain.readErr = sentinel
			case "headers":
				peer.headers = func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error) { return nil, sentinel }
			case "blocks":
				peer.blocks = func(context.Context, []common.Hash) ([]*types.RootBlock, error) { return nil, sentinel }
			case "insert", "verify":
				chain.onInsert = func(block *types.RootBlock) error {
					if block.Number() == 2 {
						if stage == "verify" {
							return errors.Join(root.ErrBlockVerification, sentinel)
						}
						return sentinel
					}
					return nil
				}
			case "cancel":
				sentinel = context.Canceled
				chain.onInsert = func(*types.RootBlock) error { cancel(); return nil }
			}
			err := task.Run(ctx)
			if !errors.Is(err, sentinel) {
				t.Fatalf("error = %v, want %v", err, sentinel)
			}
			want := ErrSyncLocal
			if stage == "headers" || stage == "blocks" || stage == "verify" {
				want = ErrSyncPeer
			}
			if stage == "cancel" {
				if errors.Is(err, ErrSyncPeer) || errors.Is(err, ErrSyncLocal) || errors.Is(err, ErrSyncReorg) {
					t.Fatalf("caller cancellation was classified as a sync failure: %v", err)
				}
			} else if !errors.Is(err, want) {
				t.Fatalf("error classification = %v, want %v", err, want)
			}
			if stage == "verify" && (!errors.Is(err, root.ErrBlockVerification) || errors.Is(err, ErrSyncLocal)) {
				t.Fatalf("verification failure was not preserved as a peer error: %v", err)
			}
			if stage == "blocks" && peer.blockCalls != 1 {
				t.Fatal("retried a failed block RPC")
			}
			wantImported := 0
			if stage == "insert" || stage == "verify" || stage == "cancel" {
				wantImported = 1
			}
			if len(chain.inserted) != wantImported {
				t.Fatalf("imported %d roots, want %d", len(chain.inserted), wantImported)
			}
		})
	}
}

// TestSyncTaskCancelsSiblingShardRequests starts all shard calls before one fails,
// then checks its siblings are canceled and drained before Run returns.
func TestSyncTaskCancelsSiblingShardRequests(t *testing.T) {
	ids := make([]int64, 20)
	for i := range ids {
		ids[i] = int64(i + 1)
	}
	task, chain, peer := newSyncTest(t, 1, ids...)
	var headers types.ShardBlockHeaders
	for id := int64(1); id <= 20; id++ {
		headers = append(headers, syncTestShardHeader(id, 1))
	}
	setSyncTestBody(task, peer, headers)
	ready := make(chan struct{})
	var started, stopped atomic.Int32
	sentinel := errors.New("shard failed")
	task.clusterClient = newSyncTestCluster(func(ctx context.Context, _ *big.Int, _ []common.Hash, _ uint64) error {
		n := started.Add(1)
		defer stopped.Add(1)
		if n == 20 {
			close(ready)
		}
		select {
		case <-ready:
		case <-ctx.Done():
			return ctx.Err()
		}
		if n == 1 {
			return sentinel
		}
		<-ctx.Done()
		return ctx.Err()
	})
	ctx, cancel := context.WithTimeout(t.Context(), time.Second)
	defer cancel()
	if err := task.Run(ctx); !errors.Is(err, sentinel) {
		t.Fatalf("error = %v", err)
	}
	if started.Load() != 20 || stopped.Load() != 20 {
		t.Fatalf("started %d requests, drained %d; sibling requests must stop on failure", started.Load(), stopped.Load())
	}
	if len(chain.inserted) != 0 {
		t.Fatal("imported after a shard failed")
	}
}

// TestSyncTaskSyncsConfiguredShardsConcurrently checks that configured shards run
// together rather than being serialized or restricted by an arbitrary worker cap.
func TestSyncTaskSyncsConfiguredShardsConcurrently(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ids := make([]int64, 20)
		for i := range ids {
			ids[i] = int64(i + 1)
		}
		task, chain, peer := newSyncTest(t, 1, ids...)
		var headers types.ShardBlockHeaders
		for id := int64(1); id <= 20; id++ {
			headers = append(headers, syncTestShardHeader(id, 1))
		}
		setSyncTestBody(task, peer, headers)
		active, peak := 0, 0
		task.clusterClient = newSyncTestCluster(func(ctx context.Context, _ *big.Int, hashes []common.Hash, _ uint64) error {
			chain.mu.Lock()
			active++
			peak = max(peak, active)
			chain.mu.Unlock()
			time.Sleep(time.Second)
			chain.mu.Lock()
			active--
			for _, hash := range hashes {
				chain.validated[hash] = true
			}
			chain.mu.Unlock()
			return ctx.Err()
		})
		if err := task.Run(t.Context()); err != nil {
			t.Fatal(err)
		}
		if peak != 20 || len(chain.inserted) != 1 {
			t.Fatalf("peak shard requests = %d, imported roots = %d", peak, len(chain.inserted))
		}
	})
}

// TestSyncTaskRejectsUnconfiguredShardsBeforeSync checks every header's chain ID
// before any RPC, including headers that already have a validation record.
func TestSyncTaskRejectsUnconfiguredShardsBeforeSync(t *testing.T) {
	for _, alreadyValidated := range []bool{false, true} {
		t.Run(map[bool]string{false: "unknown", true: "reported"}[alreadyValidated], func(t *testing.T) {
			task, chain, peer := newSyncTest(t, 1)
			unknown := syncTestShardHeader(99999, 1)
			// A configured header first must not start a request before the rest
			// of the body has been checked, even if the unknown shard is reported.
			setSyncTestBody(task, peer, types.ShardBlockHeaders{syncTestShardHeader(10001, 1), unknown})
			chain.validated[unknown.Hash()] = alreadyValidated
			called := false
			task.clusterClient = newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
				called = true
				return nil
			})
			requireSyncError(t, task, "unconfigured shard chain ID")
			if called || len(chain.inserted) != 0 {
				t.Fatal("unconfigured shard allowed a sync request or root import")
			}
		})
	}
}

// Tracking-data limits belong to InsertBlock's consensus validation. The task
// checks the body commitment before dependencies, then preserves insertion errors.
func TestSyncTaskDefersTrackingDataValidation(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1)
	block := peer.remote[1]
	peer.byHash[block.Hash()] = block.WithBody(nil, make([]byte, 1025))
	failure := errors.New("root tracking data exceeds 1024 bytes")
	chain.onInsert = func(*types.RootBlock) error { return failure }
	if err := task.Run(t.Context()); !errors.Is(err, failure) {
		t.Fatalf("tracking data validation did not reach InsertBlock: %v", err)
	}
}
