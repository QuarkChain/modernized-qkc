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
	"fmt"
	"math"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
)

// APIBackend adapts Backend's RootChain for read-only API queries.
// It returns root types and checks query cancellation. API handles RPC JSON.
// APIBackend itself is not registered as an RPC service.
// Returned blocks and the latest header are shared and must not be modified.
type APIBackend struct {
	backend *Backend
}

// HeaderByNumber resolves latest, earliest or a canonical uint32 height, even
// during cluster initialization. Missing data returns nil; pending, safe,
// finalized and out-of-range heights return an error.
func (b *APIBackend) HeaderByNumber(ctx context.Context, number rpc.BlockNumber) (*types.RootBlockHeader, error) {
	if err := b.checkContext(ctx); err != nil {
		return nil, err
	}
	switch number {
	case rpc.LatestBlockNumber:
		return b.backend.chain.RootTip(), nil
	case rpc.EarliestBlockNumber:
		return b.backend.chain.GetRootHeaderByNumber(0)
	default:
		if number < 0 || uint64(number) > math.MaxUint32 {
			return nil, fmt.Errorf("unsupported root block number: %s", number)
		}
		return b.backend.chain.GetRootHeaderByNumber(uint32(number))
	}
}

// HeaderByHash returns a header copy from any stored branch, or nil if absent.
func (b *APIBackend) HeaderByHash(ctx context.Context, hash common.Hash) (*types.RootBlockHeader, error) {
	if err := b.checkContext(ctx); err != nil {
		return nil, err
	}
	return b.backend.chain.GetRootHeader(hash)
}

// BlockByNumber resolves latest, earliest or a canonical uint32 height, returning
// nil if absent. Latest uses one tip snapshot so a reorg cannot change its hash.
func (b *APIBackend) BlockByNumber(ctx context.Context, number rpc.BlockNumber) (*types.RootBlock, error) {
	if err := b.checkContext(ctx); err != nil {
		return nil, err
	}
	switch number {
	case rpc.LatestBlockNumber:
		header := b.backend.chain.RootTip()
		return b.backend.chain.GetRootBlock(header.Hash())
	case rpc.EarliestBlockNumber:
		return b.backend.chain.GetRootBlockByNumber(0)
	default:
		if number < 0 || uint64(number) > math.MaxUint32 {
			return nil, fmt.Errorf("unsupported root block number: %s", number)
		}
		return b.backend.chain.GetRootBlockByNumber(uint32(number))
	}
}

// BlockByHash returns a shared, read-only block from any stored branch, or nil
// if absent. It does not require cluster readiness.
func (b *APIBackend) BlockByHash(ctx context.Context, hash common.Hash) (*types.RootBlock, error) {
	if err := b.checkContext(ctx); err != nil {
		return nil, err
	}
	return b.backend.chain.GetRootBlock(hash)
}

// checkContext rejects queries canceled by the caller or backend shutdown.
func (b *APIBackend) checkContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.backend.ctx.Err()
}
