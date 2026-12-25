// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

//go:build unix

package e2e

import (
	"context"
	"fmt"
	"math/big"
	"os"
	"slices"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/stretchr/testify/require"
)

// TestMultiClusterPeerHeaderQueries checks the root and shard header lists
// returned by a running cluster to its devp2p peer.
//
//  1. Mine five blocks on each chain, recording the canonical hashes over RPC.
//     Check that each new root tip is also announced to the peer.
//  2. Query by height and by hash, with both directions and different skips.
//  3. Compare the whole reply with the recorded chain, including truncated
//     ranges at genesis or tip and empty results for an unknown origin.
//
// Covers test_get_root_block_headers_with_skip and test_get_minor_block_headers_with_skip
// in pyquarkchain's test_cluster.py.
func TestMultiClusterPeerHeaderQueries(t *testing.T) {
	c := newE2EClusters(t, 1, true, nil)[0]
	c.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer pow.Close()
	peer := connectTestPeer(ctx, t, c, nil, 0, 0)
	// A reply confirms the master has registered this peer for tip broadcasts.
	genesis, err := peer.service.SendGetRootHeaders(ctx, peer.id, common.Hash{}, big.NewInt(0), 1, 0, false)
	require.NoError(t, err)
	require.Len(t, genesis.Headers, 1)
	require.Equal(t, peer.history[0].Hash(), genesis.Headers[0].Hash())
	for _, chainID := range []uint64{0, peer.shardID.Uint64()} {
		chainName := "root"
		if chainID != 0 {
			chainName = "shard"
		}
		t.Run(chainName, func(t *testing.T) {
			// Use the RPC block hashes at heights 0 through 5 as the expected P2P results.
			chain := []common.Hash{c.waitForBlock(ctx, t, chainID, 0, common.Hash{}).Hash}
			for height := uint64(1); height <= 5; height++ {
				block := c.mineBlock(ctx, t, pow, chainID, height)
				chain = append(chain, block.Hash)
				if chainID == 0 {
					// Wait for this exact root tip before mining the next one.
					peer.waitForRootTip(ctx, t, block)
				}
			}
			// Each result starts at the origin, then moves by skip+1 heights.
			// Stop at the requested limit, the tip (5), or genesis (0).
			for _, query := range []struct {
				start       int
				limit, skip uint32
				reverse     bool
				want        []int
			}{
				{1, 3, 1, false, []int{1, 3, 5}},
				{1, 2, 0, false, []int{1, 2}},
				{2, 4, 2, false, []int{2, 5}},
				{4, 5, 1, true, []int{4, 2, 0}},
				{2, 4, 2, true, []int{2}},
				{6, 3, 0, true, nil}, // An unknown starting height or hash gives an empty reply.
			} {
				want := make([]common.Hash, len(query.want))
				for i, index := range query.want {
					want[i] = chain[index]
				}
				// Run the same query twice. Starting by height or by its block hash
				// must yield the same ordered list of headers.
				for _, byHash := range []bool{false, true} {
					var hash common.Hash
					height := big.NewInt(int64(query.start))
					if byHash {
						height = nil
						if query.start < len(chain) {
							hash = chain[query.start]
						} else {
							hash = common.Hash{0xff}
						}
					}
					var got []common.Hash
					if chainID == 0 {
						result, err := peer.service.SendGetRootHeaders(ctx, peer.id, hash, height, query.limit, query.skip, query.reverse)
						require.NoError(t, err)
						// Even an empty root header list must carry the current root tip.
						require.Equal(t, chain[5], result.RootTip.Hash())
						for _, h := range result.Headers {
							got = append(got, h.Hash())
						}
					} else {
						// The master forwards this query to the shard. The helper checks the
						// shard route and request ID before returning the header hashes.
						got = peer.shardHeaders(ctx, t, hash, height, query.limit, query.skip, query.reverse)
					}
					// Compare the whole reply to catch a missing, extra, or out-of-order header.
					require.Truef(t, slices.Equal(want, got), "origin %d byHash=%t limit=%d skip=%d reverse=%t: got %v, want %v", query.start, byHash, query.limit, query.skip, query.reverse, got, want)
				}
			}
		})
	}
}

// TestMultiClusterPeerRootSync checks how a running master finds a common
// ancestor and validates downloaded root blocks. These clusters use short sync limits.
//
// Each fork case sets two root block heights. `tc.shared` is the height of the
// last block common to the local and saved chains. `tc.local` is the local tip
// height just before the peer announces the saved chain's tip.
//
//  1. Prepare the test data once. A source cluster mines 11 root blocks.
//     A test peer fetches each full block by hash. Save genesis and the mined
//     blocks in `history`, then stop the source cluster and its peer.
//  2. For each fork case, start a fresh cluster and let it sync from the seed
//     peer through `tc.shared`. Disconnect the seed peer. If `tc.local` is
//     higher, let the cluster mine its own blocks up to that height.
//  3. Connect a new peer that serves the full saved chain. In HELLO it announces
//     the block at `tc.shared`. In NEW_TIP it announces block 11 to trigger
//     sync. Check the ancestor queries. Downloads must start at `tc.shared + 1`
//     if the ancestor is within the window. Otherwise expect no block requests.
//  4. From a shared root tip, announce its child with an invalid seal. Check
//     that the master requests the block, disconnects the peer, and keeps its tip.
//
// Covers these cases in pyquarkchain's test_cluster.py:
//   - test_get_root_block_header_sync_with_staleness
//   - test_get_root_block_header_sync_with_multiple_lookup
//   - test_get_root_block_header_sync_with_start_equal_end
//   - test_get_root_block_header_sync_with_best_ancestor
func TestMultiClusterPeerRootSync(t *testing.T) {
	// A five-block fork window lets a chain at height 8 exercise both sides of the cutoff.
	executable, err := clustertest.Build(t.Context(), "../..", t.TempDir(), "qkc_e2e_small_limits")
	require.NoError(t, err)
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	defer pow.Close()

	// mineBlock returns an RPC summary. Fetch each full block so the peers in
	// the subtests can serve its original body and seal.
	sourceCluster := newE2EClustersWithBinary(t, 1, executable, true, nil)[0]
	stopSourceCluster := sourceCluster.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	defer cancel()
	blockFetchPeer := connectTestPeer(ctx, t, sourceCluster, nil, 0, 0)
	history := slices.Clone(blockFetchPeer.history)
	for height := uint64(1); height <= 11; height++ {
		b := sourceCluster.mineBlock(ctx, t, pow, 0, height)
		blocks, err := blockFetchPeer.service.SendGetRootBlocks(ctx, blockFetchPeer.id, []common.Hash{b.Hash})
		require.NoError(t, err)
		// Keep history indexed by height and verify that the peer fetched the block just mined.
		require.Len(t, blocks, 1)
		require.Equal(t, b.Hash, blocks[0].Hash())
		history = append(history, blocks[0])
	}
	blockFetchPeer.stop()
	require.NoError(t, stopSourceCluster(syscall.SIGTERM))

	for _, tc := range []struct {
		name               string
		shared, local      int
		maxHeadersPerReply uint32
		reject             bool
		firstQueries       []rootHeaderQuery
	}{
		// At local height 8, syncing from ancestor 3 is allowed. An ancestor at
		// height 2 must trigger a disconnect before any blocks are requested.
		{name: "window-boundary", shared: 3, local: 8, firstQueries: []rootHeaderQuery{{3, 3, 1}, {4, 1, 0}}},
		{name: "stale-ancestor", shared: 2, local: 8, reject: true, firstQueries: []rootHeaderQuery{{3, 3, 1}}},
		// Heights 3 and 5 are shared. The sample at 7 differs, leaving 6 to check.
		{name: "sparse-best-ancestor", shared: 6, local: 8, firstQueries: []rootHeaderQuery{{3, 3, 1}, {6, 1, 0}}},
		// The first query asks for heights 0 through 2. Returning only 0 and 1
		// makes the cluster request height 2 separately.
		{name: "single-height", shared: 2, local: 2, maxHeadersPerReply: 2, firstQueries: []rootHeaderQuery{{0, 3, 0}, {2, 1, 0}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
			defer cancel()
			c := newE2EClustersWithBinary(t, 1, executable, true, nil)[0]
			stopCluster := c.start(t)
			// The seed peer serves only heights 0 through `tc.shared`. Confirm the master
			// has the exact shared block before disconnecting the seed.
			seed := connectTestPeer(ctx, t, c, history[:tc.shared+1], tc.shared, 0)
			localHash := history[tc.shared].Hash()
			c.waitForBlock(ctx, t, 0, uint64(tc.shared), localHash)
			seed.stop()
			// A different coinbase gives the local branch different hashes at the same heights.
			for h := tc.shared + 1; h <= tc.local; h++ {
				block := c.mineBlock(ctx, t, pow, 0, uint64(h), common.Address{0xbb})
				require.NotEqual(t, history[h].Hash(), block.Hash)
				localHash = block.Hash
			}

			// HELLO advertises the block the master already has. Announcing block 11
			// in NEW_TIP starts the sync attempt against the full saved chain.
			peer := connectTestPeer(ctx, t, c, history, tc.shared, tc.maxHeadersPerReply)
			target := history[len(history)-1]
			require.NoError(t, peer.service.BroadcastNewTip(target.Header()))
			if tc.reject {
				// Wait for the master to disconnect the peer, then verify that it kept
				// its local tip and reported the out-of-window ancestor.
				select {
				case <-peer.closed:
				case <-ctx.Done():
					t.Fatalf("peer serving an out-of-window fork was not disconnected: %v", ctx.Err())
				}
				c.requireTip(ctx, t, 0, uint64(tc.local), localHash)
				require.NoError(t, stopCluster(syscall.SIGTERM))
				require.Contains(t, c.rootSyncFailure(t), "no common root ancestor within staleness limit")
			} else {
				// The canonical block at the target height must match the peer's hash.
				c.waitForBlock(ctx, t, 0, uint64(target.Number()), target.Hash())
			}

			peer.mu.Lock()
			defer peer.mu.Unlock()
			if tc.reject {
				// One ancestor query and zero block requests show where sync stopped.
				require.Equal(t, tc.firstQueries, peer.queries)
				require.Empty(t, peer.blockBatches)
				return
			}
			// Check the initial ancestor queries separately from later header downloads.
			// The block requests must cover every height after `tc.shared` exactly once.
			require.GreaterOrEqual(t, len(peer.queries), len(tc.firstQueries))
			require.Equal(t, tc.firstQueries, peer.queries[:len(tc.firstQueries)])
			assertDownloadedFork(t, history[tc.shared+1:], peer.blockBatches)
		})
	}

	t.Run("invalid-root-seal", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
		defer cancel()
		c := newE2EClustersWithBinary(t, 1, executable, true, nil)[0]
		stopCluster := c.start(t)

		// Sync the master to the valid parent so its next block request is for the child.
		parent := history[1]
		seed := connectTestPeer(ctx, t, c, history[:2], 1, 0)
		c.waitForBlock(ctx, t, 0, parent.NumberU64(), parent.Hash())
		seed.stop()

		// Keep the mined block's body and nonce so only the seal is invalid.
		child := history[2]
		header := child.Header()
		header.MixDigest[0] ^= 1
		invalid := child.WithSeal(header)
		// The test peer's root tip is the header with the invalid seal. It advertises
		// the valid parent in HELLO, then announces the invalid header in NEW_TIP.
		peer := connectTestPeer(ctx, t, c, []*qkctypes.RootBlock{history[0], parent, invalid}, 1, 0)
		c.requireTip(ctx, t, 0, parent.NumberU64(), parent.Hash())
		require.NoError(t, peer.service.BroadcastNewTip(invalid.Header()))

		// The peer signals closed when the master disconnects it. Fail if the
		// test deadline expires while the connection is still open.
		select {
		case <-peer.closed:
		case <-ctx.Done():
			t.Fatalf("peer serving root %s with an invalid seal was not disconnected: %v", invalid.Hash(), ctx.Err())
		}

		// GetRootBlocks records one batch of requested hashes per call. Copy the
		// batches under its lock and check for a single request for the invalid child.
		peer.mu.Lock()
		batches := slices.Clone(peer.blockBatches)
		peer.mu.Unlock()
		require.Equal(t, [][]common.Hash{{invalid.Hash()}}, batches)

		// The rejected child must leave the valid parent as the canonical tip.
		c.requireTip(ctx, t, 0, parent.NumberU64(), parent.Hash())
		// Stop the cluster so its log is complete, then check that this block's
		// seal caused the import failure.
		require.NoError(t, stopCluster(syscall.SIGTERM))
		failure := c.rootSyncFailure(t)
		require.Contains(t, failure, fmt.Sprintf("insert root block %x", invalid.Hash()))
		require.Contains(t, failure, "invalid Ethash mix hash")
	})
}

// rootSyncFailure returns the master's single sync failure after the cluster stops.
func (c *e2eCluster) rootSyncFailure(t *testing.T) string {
	t.Helper()
	logs, err := os.ReadFile(c.logPath)
	require.NoError(t, err)
	var failures []string
	for line := range strings.SplitSeq(string(logs), "\n") {
		if strings.Contains(line, "Root synchronization failed") {
			failures = append(failures, line)
		}
	}
	require.Len(t, failures, 1)
	return failures[0]
}

// The sync task groups consecutive blocks into batches; hashes within a single
// request are unordered. Every block after the fork must be requested once.
func assertDownloadedFork(t *testing.T, fork []*qkctypes.RootBlock, batches [][]common.Hash) {
	t.Helper()
	// Only the node binary is built with qkc_e2e_small_limits (RootBlockBatchSize = 2).
	const maxRootBlocksPerBatch = 2
	require.NotEmpty(t, batches)
	for _, batch := range batches {
		require.NotEmpty(t, batch)
		require.LessOrEqual(t, len(batch), maxRootBlocksPerBatch)
		require.LessOrEqual(t, len(batch), len(fork))
		var want []common.Hash
		for _, block := range fork[:len(batch)] {
			want = append(want, block.Hash())
		}
		require.ElementsMatch(t, want, batch)
		fork = fork[len(batch):]
	}
	require.Empty(t, fork)
}
