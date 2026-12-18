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

//go:build e2e

package eth

import (
	"context"
	"errors"
	"os"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
)

// TestInsertSibling changes only the simulated seal by default. With noTxs it
// rebuilds the block without pool transactions, keeping mandatory deposits.
// The normal import path delivers the sibling's deposits even if it loses the tie.
func (api *shardMiningAPI) TestInsertSibling(ctx context.Context, hash common.Hash, noTxs *bool) (*types.Header, error) {
	if os.Getenv("QKC_E2E") != "1" {
		return nil, errors.New("e2e RPC disabled")
	}
	if err := api.begin(); err != nil {
		return nil, err
	}
	defer api.e.miningRPCs.Done()

	block := api.e.Shard().GetShardBlock(hash)
	if block == nil {
		return nil, errors.New("unknown shard block")
	}
	header := block.Header()
	extra, err := header.QKCExtra()
	if err != nil {
		return nil, err
	}
	sibling := block
	if noTxs != nil && *noTxs {
		sibling, err = api.e.Miner().BuildQKCBlock(ctx, miner.QKCBlockArgs{
			Parent:        header.ParentHash,
			PrevRootBlock: extra.PrevRootBlock,
			Timestamp:     header.Time,
			FeeRecipient:  header.Coinbase,
			NoTxs:         true,
		})
		if err != nil {
			return nil, err
		}
	}
	if sibling.Hash() == hash {
		extra.Nonce = types.EncodeNonce(extra.Nonce.Uint64() + 1)
		header.Extra = extra.Encode()
		sibling = block.WithSeal(header)
	}
	return sibling.Header(), api.e.Shard().AddShardBlock(ctx, sibling)
}

// TestXShardDeposits reads the incoming list before root confirmation.
func (api *shardMiningAPI) TestXShardDeposits(hash common.Hash) ([]*types.DepositTx, error) {
	if os.Getenv("QKC_E2E") != "1" {
		return nil, errors.New("e2e RPC disabled")
	}
	if err := api.begin(); err != nil {
		return nil, err
	}
	defer api.e.miningRPCs.Done()
	return rawdb.ReadXShardDeposits(api.e.ChainDb(), hash), nil
}
