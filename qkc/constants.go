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

//go:build !qkc_e2e_small_limits

// Package qkc defines constants shared by QKC components.
package qkc

import "time"

const (
	// MaxStaleRootBlockHeightDiff bounds both root admission and synchronization
	// ancestry searches, matching pyquarkchain's MAX_STALE_ROOT_BLOCK_HEIGHT_DIFF.
	MaxStaleRootBlockHeightDiff uint32 = 22500
	// RootBlockHeaderListLimit matches pyquarkchain's ROOT_BLOCK_HEADER_LIST_LIMIT.
	RootBlockHeaderListLimit = 500
	// RootBlockBatchSize matches pyquarkchain's ROOT_BLOCK_BATCH_SIZE.
	RootBlockBatchSize = 100
	// ShardBlockHeaderListLimit matches pyquarkchain's MINOR_BLOCK_HEADER_LIST_LIMIT.
	ShardBlockHeaderListLimit = 100
	// ShardBlockBatchSize matches pyquarkchain's MINOR_BLOCK_BATCH_SIZE.
	ShardBlockBatchSize = 50
	// DefaultShardMaxStaleness follows Python's configuration formula with a root
	// staleness window of 22500, 60s root blocks and 10s shard blocks: 22500 * 60 / 10 = 135000.
	// TODO(sync): Derive this from the actual root and shard configuration.
	DefaultShardMaxStaleness = uint64(MaxStaleRootBlockHeightDiff) * 60 / 10
	// SyncTimeout bounds individual synchronization requests, matching SYNC_TIMEOUT.
	SyncTimeout = 30 * time.Second
)
