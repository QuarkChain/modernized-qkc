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
	"fmt"
	"math/big"
	"slices"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/txpool"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// Match geth's addTxsBatchSize in eth/fetcher/tx_fetcher.go. The legacy pool
// takes a write lock per Add call, so a full P2P frame is admitted in chunks.
const qkcTxPoolBatchSize = 128

var _ slavenet.SlaveBackend = (*Ethereum)(nil)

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

func (s *Ethereum) HandleNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	// TODO: Forward the announced tips and source peer ID to the shard synchronizer.
	return nil
}

// HandleNewTransactions admits peer transactions and relays accepted entries
// to the other peers. Individual pool rejections are normal for remote batches.
func (s *Ethereum) HandleNewTransactions(peerID uint64, transactions types.Transactions) error {
	for i, tx := range transactions {
		if tx == nil {
			return fmt.Errorf("nil transaction at index %d", i)
		}
	}
	s.addAndBroadcastQKCTransactions(transactions, false, peerID)
	return nil
}

// addAndBroadcastQKCTransactions follows pyQuarkChain's Shard.add_tx_list.
// Use Add's per-transaction results so the pool decides which submission won
// when the same transaction arrives concurrently. Queued transactions can be
// relayed immediately, including transactions waiting to fill a nonce gap.
func (s *Ethereum) addAndBroadcastQKCTransactions(transactions types.Transactions, sync bool, excludePeerIDs ...uint64) []error {
	results := make([]error, 0, len(transactions))
	for batch := range slices.Chunk(transactions, qkcTxPoolBatchSize) {
		results = append(results, s.txPool.Add(batch, sync)...)
	}
	var accepted types.Transactions
	for i, err := range results {
		if err == nil {
			accepted = append(accepted, transactions[i])
		}
	}
	if len(accepted) != 0 {
		// TODO: Consider batching transactions across broadcast calls.
		// Log broadcast errors and preserve the original pool results.
		if err := s.clusterClient.BroadcastTransactions(accepted, excludePeerIDs...); err != nil {
			log.Debug("Failed to broadcast QKC transactions", "err", err)
		}
	}
	// If the local tracker is enabled, SendTx uses these results to hand it
	// temporarily rejected RPC transactions. The tracker later resubmits
	// the same transactions by calling TxPool.Add again.
	return results
}

// qkcLocalTxPool gives the local tracker its usual pool lookups while routing
// resubmissions through the same admission and relay path as the QKC RPC.
type qkcLocalTxPool struct {
	*txpool.TxPool
	backend *Ethereum
}

func (p qkcLocalTxPool) Add(txs []*types.Transaction, sync bool) []error {
	return p.backend.addAndBroadcastQKCTransactions(txs, sync)
}
