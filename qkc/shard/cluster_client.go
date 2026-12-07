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

package shard

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// ClusterClient is implemented by the component that owns the cluster
// connections. A Shard holds this narrow interface instead of the connections
// or wire-message encoders.
// Implementations must support concurrent calls and honor context cancellation and deadlines.
type ClusterClient interface {
	// BroadcastXShardTxList delivers depositTxList from shardBlockHash to the
	// hosts serving chainID. An empty transaction list still advances that
	// chain's inbox cursor. A send failure, a nonzero remote ErrorCode
	// (returned as *wire.RemoteError), or no connection for chainID is returned
	// as an error. If only some hosts acknowledge the request, the caller must
	// not report the block header to Master and must retry delivery to chainID.
	BroadcastXShardTxList(ctx context.Context, chainID *big.Int, shardBlockHash common.Hash, depositTxList []*types.DepositTx) error

	// SendShardBlockHeaderToMaster reports an accepted shard block to Master.
	// It returns nil after a completed RPC whose remote ErrorCode is zero. A
	// nonzero Master ErrorCode is returned as *wire.RemoteError; a transport or
	// RPC failure is returned as is.
	SendShardBlockHeaderToMaster(ctx context.Context, blockHeader *types.Header, coinbaseAmount *uint256.Int) error

	// PeerTips returns the most recent tip announcements keyed by active peer ID.
	PeerTips() map[uint64]qkcnet.PeerTip

	// SendNewTip announces the local tips to one peer selected by the caller.
	// Use PeerTips to select recipients before sending an announcement.
	SendNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error

	// BroadcastTransactions sends accepted transactions to all active peers.
	// Pass the source peer ID when relaying received transactions to skip it.
	// Omit exclusions for locally submitted transactions.
	BroadcastTransactions(transactions types.Transactions, excludePeerIDs ...uint64) error

	SendGetShardHeaders(ctx context.Context, peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error)
	SendGetShardBlocks(ctx context.Context, peerID uint64, hashes []common.Hash) ([]*types.Block, error)
}
