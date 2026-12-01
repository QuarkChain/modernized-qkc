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

package root

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

// P2PClient is the master's outbound P2P API. The master owns the service
// lifecycle. Cluster peer IDs supplied to backend callbacks identify the peers
// to query. Broadcasts write to active peers concurrently and wait for all
// writes to finish, returning the combined errors.
type P2PClient interface {
	// BroadcastShardTransactions lets the master announce transactions on behalf
	// of one shard. All transactions in the batch must belong to shardChainID.
	// The announcement carries that ID so receiving masters can route it once
	// shard forwarding is wired up.
	BroadcastShardTransactions(shardChainID *big.Int, transactions types.Transactions) error

	BroadcastNewTip(rootTip *qkctypes.RootBlockHeader) error
	// SendGetRootHeaders starts at hash when height is nil. To query by height,
	// pass a zero hash. Reverse walks toward genesis. Results may be partial.
	SendGetRootHeaders(ctx context.Context, clusterPeerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error)
	// SendGetRootBlocks may return a subset of the requested blocks.
	SendGetRootBlocks(ctx context.Context, clusterPeerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error)
}
