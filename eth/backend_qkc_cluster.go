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
	"fmt"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

var _ slavenet.SlaveBackend = (*Ethereum)(nil)

// syncBlockAttempts bounds requests per batch, including the initial request.
const syncBlockAttempts = 3

// Init accepts the master's checkpoint and starts local mining if enabled.
func (s *Ethereum) Init(root *qkctypes.RootBlock) error {
	if err := s.shard.Init(root); err != nil {
		return err
	}
	if s.mineLocally {
		return s.powMiner.StartLocalMining()
	}
	return nil
}

func (s *Ethereum) AddRootBlock(root *qkctypes.RootBlock) (bool, error) {
	return s.shard.AddRootBlock(root)
}

func (s *Ethereum) GetRootChainStakes(address common.Address, hash common.Hash) (*uint256.Int, common.Address, error) {
	return s.shard.GetRootChainStakes(address, hash)
}

func (s *Ethereum) GetUnconfirmedHeaderList() ([]*types.Header, error) {
	return s.shard.GetUnconfirmedHeaderList()
}

func (s *Ethereum) AddXshardTxList(hash common.Hash, deposits []*types.DepositTx) error {
	return s.shard.AddXshardTxList(hash, deposits)
}

func (s *Ethereum) GetShardHeaders(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	return s.shard.GetShardHeaders(hash, height, limit, skip, reverse)
}

func (s *Ethereum) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	return s.shard.GetShardBlocks(hashes)
}

// SyncShardBlocks is the business entry for the master dependency-sync RPC.
// Hashes must be ordered parent before child. Success includes
// cross-shard delivery and master acknowledgement of every block's report.
// Stored blocks are reused, and root-driven backfill does not broadcast tips.
// The network adapter owns request decoding and mapping shard.ErrSyncPeer versus
// local errors to response codes. An ordinary sync failure must not close the
// shared MasterConn. The network owner drains this synchronous handler before
// releasing shard resources; ctx controls request cancellation.
func (s *Ethereum) SyncShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if peerID == 0 {
		return errors.New("missing shard sync peer")
	}
	if s.shard.RootTip() == (common.Hash{}) {
		return shard.ErrRootChainUninitialized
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
			if err := s.shard.AddShardBlockForRootSync(ctx, block); err != nil {
				return fmt.Errorf("sync shard block %x: %w", block.Hash(), err)
			}
		}
	}
	return nil
}

func (s *Ethereum) HandleNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	// TODO: Forward the announced tips and source peer ID to the shard synchronizer.
	return nil
}

func (s *Ethereum) HandleNewTransactions(peerID uint64, transactions types.Transactions) error {
	// TODO: Validate and accept transactions through the pool before relaying them,
	// excluding the source peer. Coordinate with local transaction propagation to
	// broadcast accepted transactions once and avoid duplicate broadcasts.
	return nil
}

// downloadSyncBlocks returns only complete batches. Bodies are matched by hash
// and imports keep the original order, regardless of reply order or retries.
func (s *Ethereum) downloadSyncBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) ([]*types.Block, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	blocks := make([]*types.Block, len(hashes))
	missing := make(map[common.Hash]int, len(hashes))
	for i, hash := range hashes {
		if block := s.shard.GetShardBlock(hash); block != nil {
			blocks[i] = block
		} else {
			if _, ok := missing[hash]; ok {
				return nil, fmt.Errorf("%w: duplicate hash %x", shard.ErrSyncPeer, hash)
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
				return nil, fmt.Errorf("%w: download blocks: %w", shard.ErrSyncPeer, err)
			}
			// The client can fail because a local route or shared cluster link is
			// unavailable. Without an explicit peer fault, do not blame the peer.
			return nil, fmt.Errorf("download shard blocks: %w", err)
		}
		if len(received) == 0 || len(received) > len(missing) {
			return nil, fmt.Errorf("%w: invalid block response length", shard.ErrSyncPeer)
		}
		for _, block := range received {
			if block == nil {
				return nil, fmt.Errorf("%w: nil block", shard.ErrSyncPeer)
			}
			header := block.Header()
			if header.Number == nil || !header.Number.IsUint64() {
				return nil, fmt.Errorf("%w: invalid block number", shard.ErrSyncPeer)
			}
			if err := header.SanityCheckQKC(); err != nil {
				return nil, fmt.Errorf("%w: invalid shard header: %w", shard.ErrSyncPeer, err)
			}
			extra, _ := header.QKCExtra()
			if extra.ChainID.Cmp(s.blockchain.Config().ChainID) != 0 {
				return nil, fmt.Errorf("%w: wrong shard chain ID", shard.ErrSyncPeer)
			}
			hash := block.Hash()
			index, ok := missing[hash]
			if !ok {
				return nil, fmt.Errorf("%w: unexpected or duplicate block", shard.ErrSyncPeer)
			}
			blocks[index] = block
			delete(missing, hash)
		}
	}
	if len(missing) != 0 {
		return nil, fmt.Errorf("%w: incomplete block batch after %d requests", shard.ErrSyncPeer, syncBlockAttempts)
	}
	return blocks, nil
}
