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

package master

import (
	"context"
	"errors"
	"os"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/root"
)

// TestInsertBlock builds on a chosen parent because submitWork rejects stale work.
// InsertBlock still validates the block, selects the tip and broadcasts to both shards.
func (api *miningAPI) TestInsertBlock(ctx context.Context, parentHash common.Hash, headers map[string][]*types.Header) (common.Hash, error) {
	if os.Getenv("QKC_E2E") != "1" {
		return common.Hash{}, errors.New("e2e RPC disabled")
	}
	b := api.backend.backend
	parent, err := b.chain.GetRootHeader(parentHash)
	if err != nil {
		return common.Hash{}, err
	}
	config, err := rawdb.ReadRootChainConfig(b.db)
	if err != nil {
		return common.Hash{}, err
	}
	builder, err := root.NewRootBlockBuilder(config, b.chain, b.engine, nil)
	if err != nil {
		return common.Hash{}, err
	}
	block, err := builder.BuildBlock(ctx, root.RootBlockArgs{Parent: parent, ShardHeaders: headers})
	if err != nil {
		return common.Hash{}, err
	}
	return block.Hash(), b.chain.InsertBlock(block)
}
