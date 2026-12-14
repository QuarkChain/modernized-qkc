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
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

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

// SyncShardBlocks is the business entry for the master dependency-sync RPC.
// Hashes must be ordered parent before child. Success includes
// cross-shard delivery and master acknowledgement of every block's report.
// The network adapter owns request decoding and mapping shard.ErrSyncPeer versus
// local errors to response codes. An ordinary sync failure must not close the
// shared MasterConn. The network owner drains this synchronous handler before
// releasing shard resources; ctx controls request cancellation.
func (s *Ethereum) SyncShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) error {
	return s.shard.SyncShardBlocks(ctx, hashes, peerID)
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
