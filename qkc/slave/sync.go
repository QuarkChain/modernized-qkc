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

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

// ErrSyncPeer marks failed block downloads, root-reference validation and core
// imports. Caller context cancellation is returned without this marker.
var ErrSyncPeer = errors.New("shard sync peer failure")

// shardSyncBlockAttempts bounds requests per block batch, including the initial request.
const shardSyncBlockAttempts = 3

// syncBackend exposes shard history, root checkpoints and the existing import pipeline.
type syncBackend interface {
	// CurrentBlock supplies the initial canonical tip for the fixed fork floor.
	CurrentBlock() *types.Header
	// RootTip is zero until shard initialization completes.
	RootTip() common.Hash
	// GetRootHeader returns a shared, read-only root header for task admission.
	GetRootHeader(common.Hash) *qkctypes.RootBlockHeader
	// GetLastConfirmedShardHeader returns the latest shard header confirmed by the
	// root chain up to the current root tip.
	GetLastConfirmedShardHeader() (*types.Header, error)
	// GetShardHeader finds stored ancestors on either canonical or side branches.
	GetShardHeader(common.Hash) *types.Header
	// GetShardBlock supplies locally stored bodies.
	GetShardBlock(common.Hash) *types.Block
	// HasRootBlock checks availability; root ancestry is validated during import.
	HasRootBlock(common.Hash) bool
	// AddShardBlock validates and imports, then delivers deposits and reports to master.
	AddShardBlock(context.Context, *types.Block) error
	// AddShardBlockForRootSync uses the same pipeline without broadcasting shard tips.
	AddShardBlockForRootSync(context.Context, *types.Block) error
}

// SyncShardBlocks satisfies root dependencies in caller-provided parent-first
// order. Callers validate the peer and shard initialization before calling it.
// The request context controls downloads, delivery and reporting. Completed
// imports and commits are retained on failure; no tip broadcasts are triggered.
func SyncShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64, chainID *big.Int, client shard.ClusterClient, chain syncBackend) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	for start := 0; start < len(hashes); start += qkc.ShardBlockBatchSize {
		blocks, err := DownloadShardBlocks(ctx, hashes[start:min(start+qkc.ShardBlockBatchSize, len(hashes))], peerID, chainID, client, chain)
		if err != nil {
			return err
		}
		for _, block := range blocks {
			// A block may become committed after master checks for missing shard headers.
			// Committed blocks are skipped because cross-shard delivery and
			// header reporting have already succeeded.
			if err := chain.AddShardBlockForRootSync(ctx, block); err != nil {
				if errors.Is(err, shard.ErrVerifyShardBlock) || errors.Is(err, shard.ErrInsertShardBlock) {
					err = fmt.Errorf("%w: %w", ErrSyncPeer, err)
				}
				return fmt.Errorf("sync shard block %x: %w", block.Hash(), err)
			}
		}
	}
	return nil
}

// DownloadShardBlocks reuses local bodies and downloads missing blocks, returning
// a complete batch in input order without importing it. Remote headers are checked
// for shard identity; full block validation remains with the import pipeline.
// Callers supply initialized dependencies and at most qkc.ShardBlockBatchSize hashes.
// Each request has its own timeout, and a batch allows at most three requests.
func DownloadShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64, chainID *big.Int, client shard.ClusterClient, chain syncBackend) (blocks []*types.Block, err error) {
	defer func() {
		// Caller cancellation takes precedence over a concurrently returned error.
		if ctxErr := ctx.Err(); ctxErr != nil {
			blocks, err = nil, ctxErr
		} else if err != nil {
			err = fmt.Errorf("%w: %w", ErrSyncPeer, err)
		}
	}()
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	blocks = make([]*types.Block, len(hashes))
	missing := make(map[common.Hash]int, len(hashes))
	for i, hash := range hashes {
		if block := chain.GetShardBlock(hash); block != nil {
			if block.Hash() != hash {
				return nil, errors.New("stored shard block has the wrong hash")
			}
			blocks[i] = block
		} else {
			if _, ok := missing[hash]; ok {
				return nil, fmt.Errorf("duplicate hash %x", hash)
			}
			missing[hash] = i
		}
	}
	for attempt := 0; len(missing) != 0 && attempt < shardSyncBlockAttempts; attempt++ {
		pending := make([]common.Hash, 0, len(missing))
		for hash := range missing {
			pending = append(pending, hash)
		}
		requestCtx, cancel := context.WithTimeout(ctx, qkc.SyncTimeout)
		received, err := client.SendGetShardBlocks(requestCtx, peerID, pending)
		cancel()
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, ctxErr
		}
		if err != nil {
			return nil, fmt.Errorf("download shard blocks: %w", err)
		}
		if len(received) == 0 || len(received) > len(missing) {
			return nil, errors.New("invalid block response length")
		}
		for _, block := range received {
			if block == nil {
				return nil, errors.New("nil block")
			}
			header := block.Header()
			if header.Number == nil || !header.Number.IsUint64() {
				return nil, errors.New("invalid block number")
			}
			if err := header.SanityCheckQKC(); err != nil {
				return nil, fmt.Errorf("invalid shard header: %w", err)
			}
			extra, _ := header.QKCExtra()
			if extra.ChainID.Cmp(chainID) != 0 {
				return nil, errors.New("wrong shard chain ID")
			}
			hash := block.Hash()
			index, ok := missing[hash]
			if !ok {
				return nil, errors.New("unexpected or duplicate block")
			}
			blocks[index] = block
			delete(missing, hash)
		}
	}
	if len(missing) != 0 {
		return nil, fmt.Errorf("incomplete block batch after %d requests", shardSyncBlockAttempts)
	}
	return blocks, nil
}
