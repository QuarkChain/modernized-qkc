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
	"slices"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/txpool/legacypool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/shard"
	"github.com/ethereum/go-ethereum/qkc/slave"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// Match Geth's addTxsBatchSize in eth/fetcher/tx_fetcher.go. The legacy pool
// takes a write lock per Add call, so admit a P2P batch in smaller chunks.
const qkcTxPoolBatchSize = 128

var _ slavenet.SlaveBackend = (*Ethereum)(nil)

// Init handles Master's PING checkpoint and starts synchronization only after
// shard initialization succeeds. Both operations acknowledge repeated calls.
func (s *Ethereum) Init(root *qkctypes.RootBlock) error {
	if err := s.shard.Init(root); err != nil {
		return err
	}
	// Ethereum.Start opens the listener before Master sends PING to initialize
	// the shard. Start synchronization here so its root checkpoint and shard
	// history are ready before any sync task runs.
	if err := s.synchronizer.Start(); err != nil {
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
// The backend logs errors from slave.SyncShardBlocks and maps them to a response
// code so sync failures do not close the shared MasterConn. Precondition errors
// are returned unchanged. The network owner drains this synchronous handler before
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
	if err := slave.SyncShardBlocks(ctx, hashes, peerID, s.blockchain.Config().ChainID, s.clusterClient, s.shard); err != nil {
		log.Warn("Failed to sync shard blocks", "peer", peerID, "err", err)
		return &wire.RemoteError{Code: wire.SyncShardBlocksErrorCode}
	}
	return nil
}

func (s *Ethereum) HandleNewTip(peerID uint64, _ *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	return s.synchronizer.AddTask(shardTip, peerID)
}

func (s *Ethereum) HandlePeerClosed(peerID uint64) {
	s.synchronizer.CancelPeerSync(peerID)
}

// IsSyncing reports queued or running shard sync work for mining coordination.
func (s *Ethereum) IsSyncing() bool {
	return s.synchronizer != nil && s.synchronizer.IsSyncing()
}

// HandleNewTransactions submits peer transactions to the same pool as local RPC
// submissions. Both paths rely on the pool's new-transaction events for relay.
func (s *Ethereum) HandleNewTransactions(peerID uint64, transactions types.Transactions) error {
	for i, tx := range transactions {
		if tx == nil {
			return fmt.Errorf("nil transaction at index %d", i)
		}
	}
	// As in eth/fetcher.TxFetcher.Enqueue, the pool validates each transaction.
	// A stale, invalid or already known transaction is a per-item rejection.
	// Returning it as a handler error would close the virtual connection.
	var accepted, known, capacity, rejected int
	for batch := range slices.Chunk(transactions, qkcTxPoolBatchSize) {
		for _, err := range s.txPool.Add(batch, false) {
			switch {
			case err == nil:
				accepted++
			case errors.Is(err, txpool.ErrAlreadyKnown):
				known++
			case errors.Is(err, txpool.ErrOutOfCapacity), errors.Is(err, legacypool.ErrTxPoolOverflow):
				capacity++
			default:
				rejected++
			}
		}
	}
	// Log packet acceptance below 75%, excluding already-known transactions.
	if accepted*4 < (len(transactions)-known)*3 {
		// TODO: Use sustained low acceptance to limit inbound transactions per peer.
		log.Debug("Low peer transaction acceptance", "peer", peerID, "accepted", accepted, "known", known, "capacity", capacity, "rejected", rejected)
	}
	return nil
}
