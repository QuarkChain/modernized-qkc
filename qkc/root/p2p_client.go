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

// RootClient is the root chain's outbound P2P API. The master owns the service
// lifecycle. Cluster peer IDs supplied to backend callbacks identify the peers
// to query.
type RootClient interface {
	BroadcastNewTip(rootTip *qkctypes.RootBlockHeader) error
	// BroadcastShardTransactions uses the master's P2P connections to relay
	// transactions to the shard identified by shardChainID on each remote node.
	BroadcastShardTransactions(shardChainID *big.Int, transactions types.Transactions) error
	// SendGetRootHeaders starts at hash when height is nil. To query by height,
	// pass a zero hash. Reverse walks toward genesis. Results may be partial.
	SendGetRootHeaders(ctx context.Context, clusterPeerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error)
	// SendGetRootBlocks may return a subset of the requested blocks.
	SendGetRootBlocks(ctx context.Context, clusterPeerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error)
}
