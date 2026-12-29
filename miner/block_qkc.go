// Copyright 2026 The quarkchain Authors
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

package miner

import (
	"context"
	"errors"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
)

// QKCBlockArgs specifies a shard candidate. The shard consensus layer selects
// Parent and PrevRootBlock and validates their ancestry before calling the miner.
// Timestamp must be later than the parent's timestamp. Difficulty and rewards
// belong to the engine; Ethereum beacon fields are fixed internally.
type QKCBlockArgs struct {
	Parent         common.Hash
	PrevRootBlock  common.Hash
	Timestamp      uint64
	FeeRecipient   common.Address
	TargetGasLimit *uint64
	NoTxs          bool // Skip pool transactions, but always include mandatory deposits.
}

// BuildQKCBlock builds one unsealed shard candidate using the configured inbox
// and transaction pool. It neither imports the block nor starts background work.
// Callers must validate root ancestry; shard.ShardChain.BuildBlock does this.
func (miner *Miner) BuildQKCBlock(ctx context.Context, args QKCBlockArgs) (*types.Block, error) {
	result, err := miner.generateQKCWork(ctx, args, true)
	if err != nil {
		return nil, err
	}
	return result.block, nil
}

// SetQKCPendingResolver binds the shard chain's function for selecting and
// validating Parent and PrevRootBlock before building a pending block.
func (miner *Miner) SetQKCPendingResolver(resolve func(*QKCBlockArgs) error) {
	miner.pendingMu.Lock()
	defer miner.pendingMu.Unlock()
	miner.resolveQKCRefs = resolve
}

// getPendingQKC runs under pendingMu, like the Ethereum pending cache lookup.
func (miner *Miner) getPendingQKC() *newPayloadResult {
	var args QKCBlockArgs
	if miner.resolveQKCRefs == nil || miner.resolveQKCRefs(&args) != nil {
		return nil
	}
	if cached := miner.pending.resolve(args.Parent, args.PrevRootBlock); cached != nil {
		return cached
	}
	args.Timestamp = uint64(time.Now().Unix())
	args.FeeRecipient = miner.config.PendingFeeRecipient
	result, err := miner.generateQKCWork(context.Background(), args, false)
	if err != nil {
		return nil
	}
	// Execution logs carry the hash of the unfinished header. Derive the receipt
	// fields from the assembled block.
	block := result.block
	receipts := types.Receipts(result.receipts)
	if err := receipts.DeriveFields(miner.chainConfig, block.Hash(), block.NumberU64(), block.Time(), block.BaseFee(), nil, block.Transactions()); err != nil {
		return nil
	}
	miner.pending.update(args.Parent, args.PrevRootBlock, result)
	return result
}

// generateQKCWork keeps the receipts and state needed by pending queries.
// Mining fixes the timestamp. For pending queries, prepareWork can advance
// the clock time to one second after the parent when necessary.
func (miner *Miner) generateQKCWork(ctx context.Context, args QKCBlockArgs, forceTime bool) (*newPayloadResult, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	if miner.chainConfig.QuarkChain == nil {
		return nil, errors.New("not a QuarkChain shard")
	}
	if args.Parent == (common.Hash{}) || args.PrevRootBlock == (common.Hash{}) {
		return nil, errors.New("shard block requires parent and previous root block")
	}
	if !args.NoTxs && miner.txpool == nil {
		return nil, errors.New("transaction pool not configured")
	}
	result := miner.generateWork(ctx, &generateParams{
		parentHash:     args.Parent,
		timestamp:      args.Timestamp,
		forceTime:      forceTime,
		coinbase:       args.FeeRecipient,
		targetGasLimit: args.TargetGasLimit,
		noTxs:          args.NoTxs,
		qkc: &types.QKCExtra{
			ChainID:       miner.chainConfig.ChainID,
			PrevRootBlock: args.PrevRootBlock,
		},
	}, false)
	if result.err != nil {
		return nil, result.err
	}
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return result, nil
}
