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
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/qkc/config"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/p2pnet"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"
)

type rootHeaderQuery struct {
	start uint64
	limit uint32
	skip  uint32
}

type announcedRootTip struct {
	peerID uint64
	height uint32
}

// testPeer serves an immutable root history over the same devp2p service as a
// master. The test can advertise a later block with NEW_TIP after the handshake.
type testPeer struct {
	history            []*qkctypes.RootBlock
	hello              *qkctypes.RootBlock
	maxHeadersPerReply uint32 // Zero uses the limit in the root header request.

	service *p2pnet.Service
	id      uint64
	stop    func()
	closed  chan struct{}

	mu           sync.Mutex
	tips         map[common.Hash]announcedRootTip
	tipChanged   chan struct{}
	queries      []rootHeaderQuery
	blockBatches [][]common.Hash

	// The test issues one shard request at a time on this connection.
	shardReplies chan *wire.ClusterFrame
	shardRPCID   uint64
	shardID      *big.Int
}

// connectTestPeer advertises history[helloHeight] in HELLO and waits for the
// cluster to announce its current root tip. An empty history defaults to genesis.
func connectTestPeer(ctx context.Context, t *testing.T, c *e2eCluster, history []*qkctypes.RootBlock, helloHeight int, maxHeadersPerReply uint32) *testPeer {
	t.Helper()
	cfg, err := config.LoadMaster(filepath.Join(c.dir, "master.toml"))
	require.NoError(t, err)
	genesis, err := root.BuildRootGenesis(cfg.Genesis, cfg.ShardGeneses())
	require.NoError(t, err)
	if len(history) == 0 {
		history = []*qkctypes.RootBlock{genesis}
	}
	require.Equal(t, genesis.Hash(), history[0].Hash())
	p := &testPeer{
		history: history, hello: history[helloHeight], maxHeadersPerReply: maxHeadersPerReply,
		tips: make(map[common.Hash]announcedRootTip), tipChanged: make(chan struct{}, 1),
		closed:       make(chan struct{}, 1),
		shardReplies: make(chan *wire.ClusterFrame, 1), shardID: big.NewInt(110001),
	}
	p.service, err = p2pnet.NewService(p2pnet.ServiceConfig{NetworkID: cfg.NetworkID, GenesisHash: genesis.Hash()}, p)
	require.NoError(t, err)
	var info p2p.NodeInfo
	require.NoError(t, clusterRPCCall(ctx, c.rootRPC, &info, "admin_nodeInfo"))
	remote, err := enode.ParseV4(info.Enode)
	require.NoError(t, err)
	// The cluster has no other peer or automatic miner before this connection.
	wantTip, err := c.blockByNumber(ctx, 0, "latest")
	require.NoError(t, err)
	require.NotNil(t, wantTip)
	stack, err := node.New(&node.Config{
		Name: "qkc-e2e-peer",
		P2P:  p2p.Config{ListenAddr: "127.0.0.1:0", MaxPeers: 1, NoDiscovery: true, StaticNodes: []*enode.Node{remote}},
	})
	require.NoError(t, err)
	p.stop = sync.OnceFunc(func() {
		if err := p.service.Close(); err != nil {
			t.Error(err)
		}
		if err := stack.Close(); err != nil {
			t.Error(err)
		}
	})
	t.Cleanup(p.stop)
	stack.RegisterProtocols(p.service.Protocols())
	require.NoError(t, stack.Start())
	p.id = p.waitForRootTip(ctx, t, wantTip)
	return p
}

// Ready reports that the test peer can accept a connection immediately.
func (p *testPeer) Ready() bool { return true }

// RootTip returns the root header selected for the HELLO handshake.
func (p *testPeer) RootTip() *qkctypes.RootBlockHeader { return p.hello.Header() }

// CreateVirtualConn is a no-op because the test peer has no slave connections.
func (p *testPeer) CreateVirtualConn(uint64) error { return nil }

// DestroyVirtualConn is a no-op because the test peer has no slave connections.
func (p *testPeer) DestroyVirtualConn(uint64) error { return nil }

// HandleNewTip records the root hash and height announced by the remote peer
// and wakes any test waiting for that tip.
func (p *testPeer) HandleNewTip(id uint64, tip *qkctypes.RootBlockHeader) error {
	p.mu.Lock()
	p.tips[tip.Hash()] = announcedRootTip{peerID: id, height: tip.Number}
	p.mu.Unlock()
	select {
	case p.tipChanged <- struct{}{}:
	default:
	}
	return nil
}

// waitForRootTip returns the ID of the peer that announced the expected hash
// and checks its height. HELLO and NEW_TIP can arrive in either order.
func (p *testPeer) waitForRootTip(ctx context.Context, t *testing.T, want *e2eBlock) uint64 {
	t.Helper()
	for {
		p.mu.Lock()
		tip, seen := p.tips[want.Hash]
		p.mu.Unlock()
		if seen {
			require.Equal(t, uint64(want.Number), uint64(tip.height))
			return tip.peerID
		}
		select {
		case <-p.tipChanged:
		case <-ctx.Done():
			t.Fatalf("waiting for announced root %d (%s): %v", want.Number, want.Hash, ctx.Err())
		}
	}
}

// HandlePeerClosed signals that the connection to the cluster has closed.
func (p *testPeer) HandlePeerClosed(uint64) {
	select {
	case p.closed <- struct{}{}:
	default:
	}
}

// GetRootHeaders records the cluster's forward query by height and returns
// the matching headers, applying the peer's reply limit when configured.
func (p *testPeer) GetRootHeaders(_ uint64, origin common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	if height == nil || !height.IsUint64() || origin != (common.Hash{}) || reverse || limit == 0 {
		return nil, fmt.Errorf("unexpected root sync query: hash %s height %v limit %d reverse %t", origin, height, limit, reverse)
	}
	start := height.Uint64()
	p.mu.Lock()
	p.queries = append(p.queries, rootHeaderQuery{start, limit, skip})
	p.mu.Unlock()
	if p.maxHeadersPerReply > 0 {
		limit = min(limit, p.maxHeadersPerReply)
	}
	result := &qkcnet.RootHeadersResult{RootTip: p.history[len(p.history)-1].Header()}
	for i := start; i < uint64(len(p.history)) && len(result.Headers) < int(limit); i += uint64(skip) + 1 {
		result.Headers = append(result.Headers, p.history[i].Header())
	}
	return result, nil
}

// GetRootBlocks records each batch of requested hashes and returns the blocks
// it finds in the test chain in request order.
func (p *testPeer) GetRootBlocks(_ uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	p.mu.Lock()
	p.blockBatches = append(p.blockBatches, slices.Clone(hashes))
	p.mu.Unlock()
	var result []*qkctypes.RootBlock
	for _, hash := range hashes {
		for _, block := range p.history {
			if block.Hash() == hash {
				result = append(result, block)
				break
			}
		}
	}
	return result, nil
}

// ForwardToSlave delivers the master's forwarded shard header response to
// shardHeaders after checking that it arrived on the expected shard.
func (p *testPeer) ForwardToSlave(chainID *big.Int, frame *wire.ClusterFrame) error {
	if frame.Opcode != byte(wire.CommandOpGetShardHeadersResponse) {
		return nil
	}
	if chainID.Cmp(p.shardID) != 0 {
		return fmt.Errorf("shard headers returned on chain %v", chainID)
	}
	select {
	case p.shardReplies <- frame:
		return nil
	default:
		return fmt.Errorf("unsolicited shard headers response %d", frame.RPCID)
	}
}

// shardHeaders requests headers through the remote master, checks the response
// IDs, and returns the header hashes in the order received.
func (p *testPeer) shardHeaders(ctx context.Context, t *testing.T, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) []common.Hash {
	t.Helper()
	req := wire.GetShardHeadersRequest{Type: wire.HeaderOriginHash, Data: hash, Limit: limit, Skip: skip, Direction: uint8(wire.DirectionTip)}
	if height != nil {
		req.Type, req.Data = wire.HeaderOriginHeight, common.BigToHash(height)
	}
	if reverse {
		req.Direction = uint8(wire.DirectionGenesis)
	}
	data, err := req.MarshalSSZ()
	require.NoError(t, err)
	p.shardRPCID++
	err = p.service.ForwardToPeer(p.id, &wire.P2PFrame{ChainID: p.shardID, Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: p.shardRPCID, Payload: data})
	require.NoError(t, err)
	select {
	case frame := <-p.shardReplies:
		require.Equal(t, p.shardRPCID, frame.RPCID)
		require.Equal(t, p.id, frame.ClusterPeerID)
		var result wire.GetShardHeadersResponse
		require.NoError(t, result.UnmarshalSSZ(frame.Payload))
		hashes := make([]common.Hash, len(result.Headers))
		for i, encoded := range result.Headers {
			var header types.Header
			require.NoError(t, rlp.DecodeBytes(encoded, &header))
			hashes[i] = header.Hash()
		}
		return hashes
	case <-ctx.Done():
		t.Fatalf("waiting for shard header response %d: %v", p.shardRPCID, ctx.Err())
		return nil
	}
}
