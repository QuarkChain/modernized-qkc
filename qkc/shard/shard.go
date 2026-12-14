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
	"math/big"
	"time"

	"github.com/ethereum/go-ethereum/common"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
	"golang.org/x/sync/errgroup"
)

var _ mining.MinerBackend = (*Shard)(nil)

// ErrSyncPeer identifies download timeouts and invalid peer responses.
// Import, storage, delivery and reporting failures retain their original errors;
// the RPC adapter must preserve this distinction without closing MasterConn.
var ErrSyncPeer = errors.New("shard sync peer failure")

// syncBlockAttempts bounds requests per batch, including the initial request.
const syncBlockAttempts = 3

// Shard imports blocks, sends cross-shard lists and reports headers to master.
// ShardChain handles chain rules, root confirmations, and head selection.
//
// Ethereum owns the chain and cluster client. It must stop incoming requests
// and wait for in-flight calls before closing those shared resources.
type Shard struct {
	chain         *ShardChain
	clusterClient ClusterClient
}

// minedBlockDeliveryTimeout bounds RPC delivery for mining submissions.
const minedBlockDeliveryTimeout = 30 * time.Second

// New binds the existing chain and client without taking ownership of them.
// Init separately selects the root checkpoint supplied by master.
func New(chain *ShardChain, client ClusterClient) (*Shard, error) {
	if chain == nil || chain.chain == nil {
		return nil, errors.New("missing shard chain")
	}
	if chain.chain.Config().QuarkChain == nil {
		return nil, errNotQuarkChain
	}
	if client == nil {
		return nil, errors.New("missing cluster client")
	}
	return &Shard{chain: chain, clusterClient: client}, nil
}

// Init restores the master's persisted root tip and its last confirmed shard
// block. If the supplied root is absent locally, restore its stored direct
// parent, then import the supplied root. Missing required recovery data returns
// an error; master does not rewind its persisted tip.
func (s *Shard) Init(root *qkctypes.RootBlock) error {
	err := s.chain.Init(root)
	if errors.Is(err, ErrRootChainAlreadyInitialized) && root != nil && root.Hash() == s.RootTip() {
		// Acknowledge repeated PINGs only when master agrees with the current
		// root tip, without resetting the shard's checkpoint.
		log.Warn("Shard already initialized; acknowledging repeated PING")
		return nil
	}
	if err != nil {
		var rootHash common.Hash
		if root != nil {
			rootHash = root.Hash()
		}
		log.Error("Failed to initialize shard", "chain", s.chain.chain.Config().ChainID, "root", rootHash, "err", err)
	}
	return err
}

// CreateBlockToMine builds an unsealed candidate on the shard head, paying
// coinbase, and returns the adjusted difficulty its seal must meet.
// It reuses the chain's bound builder. Like pyquarkchain, the timestamp follows
// the parent even when its next second is ahead of the clock.
// TODO(cluster): Also require master-reported readiness once the notification exists.
func (s *Shard) CreateBlockToMine(ctx context.Context, coinbase common.Address) (*types.Block, *big.Int, error) {
	bc := s.chain.chain
	parent := bc.CurrentBlock()
	block, err := s.chain.BuildBlock(ctx, miner.QKCBlockArgs{
		Parent:       parent.Hash(),
		Timestamp:    max(uint64(time.Now().Unix()), parent.Time+1),
		FeeRecipient: coinbase,
	})
	if err != nil {
		return nil, nil, err
	}
	diff, err := posw.GetAdjustedDifficulty(bc.Config().QuarkChain.PoSW, bc, block.Header())
	if err != nil {
		return nil, nil, err
	}
	return block, diff, nil
}

// InsertMinedBlock imports and propagates a sealed candidate through the same
// path as a block received from the network.
func (s *Shard) InsertMinedBlock(block *types.Block) error {
	ctx, cancel := context.WithTimeout(context.Background(), minedBlockDeliveryTimeout)
	defer cancel()
	return s.AddShardBlock(ctx, block)
}

// SubscribeChainHeadEvent registers a subscription for shard head changes.
func (s *Shard) SubscribeChainHeadEvent(ch chan<- core.ChainHeadEvent) event.Subscription {
	return s.chain.chain.SubscribeChainHeadEvent(ch)
}

// AddRootBlock imports a root and reports whether it became the root tip.
func (s *Shard) AddRootBlock(root *qkctypes.RootBlock) (bool, error) {
	if root == nil {
		return false, fmt.Errorf("%w: nil root block", ErrInvalidRootBlock)
	}
	return s.chain.InsertRootBlock(root)
}

// BroadcastXShardTxList delivers an imported block's deposits to every other
// shard in config, sending an empty list when it has no deposits for that shard.
// Empty lists mark the source block as received so destinations can process a
// root that confirms it. Destinations come from config, not from emitted messages.
// Deliveries run concurrently, and every call must succeed for all hosts serving
// that shard before reporting to master. A failure cancels outstanding calls;
// all calls finish before returning. Retrying repeats all deliveries by block hash.
func (s *Shard) BroadcastXShardTxList(ctx context.Context, blockHash common.Hash) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	deposits, err := XShardDeposits(s.chain.chain, blockHash)
	if err != nil {
		return err
	}
	config := s.chain.chain.Config()
	// Wait for all deliveries before reporting to master. A delivery failure
	// cancels the other deliveries through a child context; the caller's context
	// is unaffected, and Wait returns the first error after all tasks finish.
	group, ctx := errgroup.WithContext(ctx)
	for _, chainID := range config.QuarkChain.ChainIDs {
		if chainID.Cmp(config.ChainID) == 0 {
			continue
		}
		group.Go(func() error {
			if err := ctx.Err(); err != nil {
				return err
			}
			list := deposits[chainID.String()]
			if list == nil {
				list = []*types.DepositTx{}
			}
			if err := s.clusterClient.BroadcastXShardTxList(ctx, chainID, blockHash, list); err != nil {
				return fmt.Errorf("broadcast block %x deposits to shard %d: %w", blockHash, chainID, err)
			}
			return nil
		})
	}
	return group.Wait()
}

// AddShardBlock imports a block, delivers all cross-shard lists, then reports
// its header and after-tax coinbase amount to master, matching pyquarkchain's
// propagation order. This method waits for every destination to acknowledge its
// list, including empty lists, before reporting the header, because a root may
// confirm it afterward.
//
// Most errors can be resolved through retries or recovery. The main retry
// paths are:
//
//  1. After an error, the caller calls AddShardBlock again with the same block.
//  2. Root sync retries the same pipeline for shard blocks needed before
//     importing a root block, without broadcasting shard tips.
//
// Retry results by failed stage:
//
//   - Invalid block: discard it without retrying. If required data is missing,
//     the caller can sync that data and try again.
//   - Storage succeeds but SetCanonical fails: a retry skips the known block and
//     continues broadcasting and reporting without calling SetCanonical again.
//     A later descendant selected as head, or a root confirming this branch,
//     may make the stored block canonical.
//   - Import succeeds but broadcasting fails: a retry skips import, sends all
//     cross-shard lists again, and reports to master after all sends succeed.
//     Recipients accept repeated inserts.
//   - Reporting or the commit-marker write fails: a retry sends all lists and
//     reports to master again. Master may already have accepted the earlier
//     report, so recipients must accept duplicate requests.
//
// A persisted commit marker skips completed blocks, including after restart.
// Concurrent calls may repeat delivery before the marker is stored; recipients
// must handle duplicates just as they do for retries.
// TODO(sync): Network handlers must skip only committed blocks, so receiving an
// uncommitted known block retries delivery. Also retry uncommitted blocks in the
// unconfirmed range in a background loop, including failed mined blocks and
// single-cluster setups where root-sync recovery cannot trigger a retry.
func (s *Shard) AddShardBlock(ctx context.Context, block *types.Block) error {
	return s.addShardBlock(ctx, block, true)
}

// addShardBlock shares the import and delivery pipeline. Root-driven backfill
// disables tip broadcasts, matching pyquarkchain's add_block_list_for_sync.
func (s *Shard) addShardBlock(ctx context.Context, block *types.Block, broadcastTip bool) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if block == nil {
		return errors.New("nil shard block")
	}
	// Skip completed deliveries so replaying old blocks cannot repeatedly amplify
	// traffic into cross-shard broadcasts and master reports.
	committed, err := rawdb.IsShardBlockCommitted(s.chain.db, block.Hash())
	if err != nil {
		log.Error("Failed to read shard block commit marker", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "err", err)
		return fmt.Errorf("read block %x commit marker: %w", block.Hash(), err)
	}
	if committed {
		return nil
	}
	previousHead := s.CurrentBlock().Hash()
	if err := s.chain.InsertShardBlock(block); err != nil {
		// Log import failures here; ShardChain only returns errors to avoid duplicate logs.
		log.Error("Failed to import shard block", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "number", block.NumberU64(), "err", err)
		return err
	}
	// Resolve local reporting data before sending RPCs, so calculation failures
	// do not repeat cross-shard delivery on every retry.
	coinbaseAmount, err := s.chain.chain.GetCoinbaseAmount(block.Hash())
	if err != nil {
		log.Error("Failed to calculate shard block coinbase amount", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "err", err)
		return err
	}
	// Genesis follows a separate bootstrap path:
	//   - It emits no cross-shard messages, and its initial cursor starts at root
	//     height 1, so recipients do not need even empty genesis deposit lists.
	//   - The root genesis supplied by master already contains the shard genesis
	//     header. Init verifies it and records genesis as confirmed, so no report
	//     to master is needed.
	//   - The commit marker records completed delivery for retries, not block or
	//     state persistence. Genesis has no delivery to retry; core.Genesis.Commit
	//     persists it separately, and InsertShardBlock rejects height zero.
	if err := s.BroadcastXShardTxList(ctx, block.Hash()); err != nil {
		if !errors.Is(err, context.Canceled) {
			log.Error("Failed to broadcast cross-shard deposits", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "err", err)
		}
		return err
	}
	if err := s.clusterClient.SendShardBlockHeaderToMaster(ctx, block.Header(), coinbaseAmount); err != nil {
		if !errors.Is(err, context.Canceled) {
			log.Error("Failed to report shard block to master", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "err", err)
		}
		return fmt.Errorf("report block %x to master: %w", block.Hash(), err)
	}
	if err := rawdb.WriteShardBlockCommit(s.chain.db, block.Hash()); err != nil {
		log.Error("Failed to commit shard block delivery", "chain", s.chain.chain.Config().ChainID, "block", block.Hash(), "err", err)
		return fmt.Errorf("commit block %x delivery: %w", block.Hash(), err)
	}
	// Broadcast the tip only if this block became the current head.
	head := s.CurrentBlock().Hash()
	if broadcastTip && previousHead != head && head == block.Hash() {
		s.broadcastNewTip()
	}
	return nil
}

// GetShardHeader reads a stored header on any branch. The result is read-only;
// nil means unavailable, following the underlying blockchain's lookup contract.
func (s *Shard) GetShardHeader(hash common.Hash) *types.Header {
	return s.chain.chain.GetHeaderByHash(hash)
}

// GetShardBlock reads a stored block on any branch. The result is read-only;
// its presence alone does not imply completed cross-shard delivery and reporting.
func (s *Shard) GetShardBlock(hash common.Hash) *types.Block {
	return s.chain.chain.GetBlockByHash(hash)
}

// HasRootBlock reports whether master has supplied this root, on any branch.
// ShardChain separately validates root ancestry and selects the canonical head.
func (s *Shard) HasRootBlock(hash common.Hash) bool {
	return rawdb.HasRootBlock(s.chain.db, hash)
}

// CurrentBlock returns the canonical shard head.
func (s *Shard) CurrentBlock() *types.Header {
	return s.chain.chain.CurrentBlock()
}

// RootTip returns the root-tip hash, or zero before Init, for mining compatibility.
func (s *Shard) RootTip() common.Hash {
	if tip := s.chain.RootTip(); tip != nil {
		return tip.Hash()
	}
	return common.Hash{}
}

// GetRootChainStakes reads stakes at the requested shard block. Only the first
// configured chain serves root-chain stakes; the blockchain enforces that restriction.
func (s *Shard) GetRootChainStakes(address common.Address, shardBlockHash common.Hash) (*uint256.Int, common.Address, error) {
	header := s.chain.chain.GetHeaderByHash(shardBlockHash)
	if header == nil {
		return nil, common.Address{}, fmt.Errorf("shard block header %s not found", shardBlockHash.Hex())
	}
	return s.chain.chain.GetRootChainStakes(header, address)
}

// AddXshardTxList stores a validated remote block's deposits. An empty list is
// still RLP-encoded and written, distinguishing it from a list not yet received.
// The remote shard validates the list; repeated deliveries overwrite the same key.
func (s *Shard) AddXshardTxList(shardBlockHash common.Hash, deposits []*types.DepositTx) error {
	if err := rawdb.WriteXShardDepositsWithError(s.chain.db, shardBlockHash, deposits); err != nil {
		log.Error("Failed to store cross-shard deposits", "chain", s.chain.chain.Config().ChainID, "block", shardBlockHash, "deposits", len(deposits), "err", err)
		return fmt.Errorf("store block %x cross-shard deposits: %w", shardBlockHash, err)
	}
	return nil
}

// GetUnconfirmedHeaderList returns the earliest unconfirmed canonical headers
// selected by ShardChain, independently of propagation status.
func (s *Shard) GetUnconfirmedHeaderList() ([]*types.Header, error) {
	return s.chain.GetUnconfirmedHeaderList()
}

// broadcastNewTip announces the current shard tip with its root-chain context.
// It is triggered by shard block imports; the network layer filters recipients.
func (s *Shard) broadcastNewTip() {
	s.chain.mu.Lock()
	head, root := s.CurrentBlock(), s.chain.rootTip
	s.chain.mu.Unlock()
	if err := s.clusterClient.BroadcastNewTip(root, head); err != nil {
		log.Warn("Failed to broadcast shard tip", "chain", s.chain.chain.Config().ChainID, "head", head.Hash(), "err", err)
	}
}

// GetShardHeaders serves canonical height/forward queries and hash-based reverse
// ancestry queries on any branch. Skip counts omitted headers. Reads are best
// effort across concurrent reorgs, matching the root query contract.
func (s *Shard) GetShardHeaders(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	if limit == 0 || limit > 2*qkc.ShardBlockHeaderListLimit {
		return nil, errors.New("invalid shard header limit")
	}
	if height != nil && (height.Sign() < 0 || hash != (common.Hash{})) {
		return nil, errors.New("invalid shard header origin")
	}
	chain := s.chain.chain
	var header *types.Header
	if height != nil {
		if !height.IsUint64() {
			return nil, nil
		}
		header = chain.GetHeaderByNumber(height.Uint64())
	} else {
		header = chain.GetHeaderByHash(hash)
		if header != nil && !reverse && chain.GetCanonicalHash(header.Number.Uint64()) != hash {
			return nil, nil
		}
	}
	var headers []*types.Header
	// SSZ has one outer offset and one offset per RLP-encoded header.
	size := uint64(4)
	step := uint64(skip) + 1
	// GetAncestor skips canonical ranges in constant time. Bound individual side
	// branch reads too, so a large skip cannot cause billions of lookups.
	remaining := uint64(2 * qkc.ShardBlockHeaderListLimit)
	for header != nil && len(headers) < int(limit) {
		encoded, err := rlp.EncodeToBytes(header)
		if err != nil {
			return nil, err
		}
		cost := uint64(4 + len(encoded))
		if cost > uint64(wire.MaxP2PPayloadLen)-size {
			break
		}
		headers = append(headers, header)
		size += cost
		number := header.Number.Uint64()
		if reverse {
			ancestor, n := chain.GetAncestor(header.Hash(), number, step, &remaining)
			header = chain.GetHeader(ancestor, n)
		} else {
			next := number + step
			if next <= number || next > chain.CurrentBlock().Number.Uint64() {
				break
			}
			header = chain.GetHeaderByNumber(next)
		}
	}
	return headers, nil
}

// GetShardBlocks looks up hashes on any stored branch, omitting missing blocks.
// The response budget includes the SSZ outer and per-block list offsets.
func (s *Shard) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	if len(hashes) > 2*qkc.ShardBlockBatchSize {
		return nil, errors.New("too many shard block hashes")
	}
	blocks := make([]*types.Block, 0, len(hashes))
	size := uint64(4)
	for _, hash := range hashes {
		block := s.chain.chain.GetBlockByHash(hash)
		if block == nil {
			continue
		}
		cost := uint64(4) + block.Size()
		if cost > uint64(wire.MaxP2PPayloadLen)-size {
			break
		}
		blocks = append(blocks, block)
		size += cost
	}
	return blocks, nil
}

// SyncShardBlocks satisfies a root dependency in the caller's hash order,
// reusing stored blocks and completing any unfinished delivery without tip broadcasts.
// The caller owns cancellation and must wait for this call before releasing
// shard resources.
func (s *Shard) SyncShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if peerID == 0 {
		return errors.New("missing shard sync peer")
	}
	if s.RootTip() == (common.Hash{}) {
		return ErrRootChainUninitialized
	}
	for start := 0; start < len(hashes); start += qkc.ShardBlockBatchSize {
		blocks, err := s.downloadSyncBlocks(ctx, hashes[start:min(start+qkc.ShardBlockBatchSize, len(hashes))], peerID)
		if err != nil {
			return err
		}
		for _, block := range blocks {
			// A block may become committed after master checks for missing shard headers.
			// Committed blocks are skipped because cross-shard delivery and
			// header reporting have already succeeded.
			if err := s.addShardBlock(ctx, block, false); err != nil {
				return fmt.Errorf("sync shard block %x: %w", block.Hash(), err)
			}
		}
	}
	return nil
}

// downloadSyncBlocks returns only complete batches. Bodies are matched by hash
// and imports keep the original order, regardless of reply order or retries.
func (s *Shard) downloadSyncBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) ([]*types.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	blocks := make([]*types.Block, len(hashes))
	missing := make(map[common.Hash]int, len(hashes))
	for i, hash := range hashes {
		if block := s.chain.chain.GetBlockByHash(hash); block != nil {
			blocks[i] = block
		} else {
			if _, ok := missing[hash]; ok {
				return nil, fmt.Errorf("%w: duplicate hash %x", ErrSyncPeer, hash)
			}
			missing[hash] = i
		}
	}
	for attempt := 0; len(missing) != 0 && attempt < syncBlockAttempts; attempt++ {
		pending := make([]common.Hash, 0, len(missing))
		for hash := range missing {
			pending = append(pending, hash)
		}
		requestCtx, cancel := context.WithTimeout(ctx, qkc.SyncTimeout)
		received, err := s.clusterClient.SendGetShardBlocks(requestCtx, peerID, pending)
		cancel()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			if errors.Is(err, context.DeadlineExceeded) {
				return nil, fmt.Errorf("%w: download blocks: %w", ErrSyncPeer, err)
			}
			// The client can fail because a local route or shared cluster link is
			// unavailable. Without an explicit peer fault, do not blame the peer.
			return nil, fmt.Errorf("download shard blocks: %w", err)
		}
		if len(received) == 0 || len(received) > len(missing) {
			return nil, fmt.Errorf("%w: invalid block response length", ErrSyncPeer)
		}
		for _, block := range received {
			if block == nil {
				return nil, fmt.Errorf("%w: nil block", ErrSyncPeer)
			}
			header := block.Header()
			if header.Number == nil || !header.Number.IsUint64() {
				return nil, fmt.Errorf("%w: invalid block number", ErrSyncPeer)
			}
			if err := header.SanityCheckQKC(); err != nil {
				return nil, fmt.Errorf("%w: invalid shard header: %w", ErrSyncPeer, err)
			}
			extra, _ := header.QKCExtra()
			if extra.ChainID.Cmp(s.chain.chain.Config().ChainID) != 0 {
				return nil, fmt.Errorf("%w: wrong shard chain ID", ErrSyncPeer)
			}
			hash := block.Hash()
			index, ok := missing[hash]
			if !ok {
				return nil, fmt.Errorf("%w: unexpected or duplicate block", ErrSyncPeer)
			}
			blocks[index] = block
			delete(missing, hash)
		}
	}
	if len(missing) != 0 {
		return nil, fmt.Errorf("%w: incomplete block batch after %d requests", ErrSyncPeer, syncBlockAttempts)
	}
	return blocks, nil
}
