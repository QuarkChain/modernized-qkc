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
	"errors"
	"fmt"
	"math"

	"github.com/ethereum/go-ethereum/common"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rpc"
)

var errMiningNotReady = errors.New("root chain is not ready for mining")

// APIBackend adapts Backend's root chain and miner for RPC services.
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

// GetWork returns work for coinbase, or for the node's configured recipient if nil.
func (b *APIBackend) GetWork(ctx context.Context, coinbase *common.Address) (*mining.MiningWork, error) {
	if err := b.beginMiningRPC(ctx); err != nil {
		return nil, err
	}
	defer b.backend.miningRPCs.Done()
	recipient := b.backend.stack.Config().CoinbaseAddress
	if coinbase != nil {
		recipient = *coinbase
	}
	// Stop also cancels calls waiting for the miner's build slot.
	ctx, cancel := context.WithCancel(ctx)
	defer cancel()
	stop := context.AfterFunc(b.backend.ctx, cancel)
	defer stop()
	return b.backend.miner.GetWork(ctx, recipient)
}

// SubmitWork imports a served candidate and waits for shard delivery. After
// admission, the import uses the backend lifetime even if the caller disconnects.
func (b *APIBackend) SubmitWork(ctx context.Context, sealHash common.Hash, nonce coretypes.BlockNonce, mixHash common.Hash, signature *[65]byte) error {
	if err := b.beginMiningRPC(ctx); err != nil {
		return err
	}
	defer b.backend.miningRPCs.Done()
	return b.backend.miner.SubmitWorkWithSignature(sealHash, nonce, mixHash, signature)
}

func (b *APIBackend) beginMiningRPC(ctx context.Context) error {
	backend := b.backend
	backend.miningMu.Lock()
	defer backend.miningMu.Unlock()
	if err := b.checkContext(ctx); err != nil {
		return err
	}
	if backend.miner == nil {
		return errors.New("root remote mining is disabled")
	}
	if !backend.Ready() {
		return errMiningNotReady
	}
	backend.miningRPCs.Add(1)
	return nil
}

// checkContext rejects calls canceled by the caller or backend shutdown.
func (b *APIBackend) checkContext(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	return b.backend.ctx.Err()
}
