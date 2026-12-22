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

//go:build qkc_e2e_small_limits

// Package qkc defines constants shared by QKC components.
package qkc

import "time"

// Small limits let short E2E chains exercise the fork window, header pagination
// and block batching on both the root chain and the shards.
const (
	MaxStaleRootBlockHeightDiff uint32 = 5
	RootBlockHeaderListLimit           = 3
	RootBlockBatchSize                 = 2
	ShardBlockHeaderListLimit          = 3
	ShardBlockBatchSize                = 2
	// TestMultiClusterShardSync forks at genesis with the syncing shard at height 12.
	DefaultShardMaxStaleness uint64 = 12
	SyncTimeout                     = 30 * time.Second
)
