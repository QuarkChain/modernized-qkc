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
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/event"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/types"
)

// -- Receive from external peers (P2P) ----------------------------------------

// HandleNewTip submits HELLO heads and later announcements to the synchronizer,
// which owns task coalescing and stale target filtering.
func (b *Backend) HandleNewTip(peerID uint64, tip *types.RootBlockHeader) error {
	if err := b.ctx.Err(); err != nil {
		return err
	}
	return b.synchronizer.AddTask(peerID, tip)
}

// HandlePeerClosed cancels queued or active sync work after inbound handlers drain.
func (b *Backend) HandlePeerClosed(peerID uint64) {
	b.synchronizer.CancelPeerSync(peerID)
}

// PeerMessageHandled releases the source shard's inbound slot on the external peer.
func (b *Backend) PeerMessageHandled(peerID uint64, sourceChainID *big.Int) {
	b.p2pService.PeerMessageHandled(peerID, sourceChainID)
}

// ClosePeer asks the P2P service to disconnect the external peer identified by
// its cluster peer ID. It does not wait for peer handlers or sync cleanup.
func (b *Backend) ClosePeer(peerID uint64) {
	b.p2pService.ClosePeer(peerID)
}

// GetRootHeaders serves a bounded, best-effort canonical reply and a sampled tip.
func (b *Backend) GetRootHeaders(_ uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	return b.chain.GetRootHeaders(b.ctx, hash, height, limit, skip, reverse)
}

// GetRootBlocks serves bounded block queries through the root chain.
func (b *Backend) GetRootBlocks(_ uint64, hashes []common.Hash) ([]*types.RootBlock, error) {
	return b.chain.GetRootBlocks(b.ctx, hashes)
}

// -- Send to external peers (P2P) ---------------------------------------------

// rootHeadLoop consumes head events and broadcasts the current canonical root tip.
// Peers need the latest tip, so an event may announce a head newer than its hash.
func (b *Backend) rootHeadLoop(heads <-chan common.Hash, sub event.Subscription) {
	defer b.tasks.Done()
	defer sub.Unsubscribe()
	for {
		select {
		case <-b.ctx.Done():
			return
		case <-sub.Err():
			return
		case <-heads:
			if b.ctx.Err() != nil {
				return
			}
			if err := b.p2pService.BroadcastNewTip(b.chain.RootTip()); err != nil && b.ctx.Err() == nil {
				b.logger.Warn("Failed to broadcast root tip", "err", err)
			}
		}
	}
}

// -- Send to slaves (cluster) -------------------------------------------------

func (b *Backend) CreateVirtualConn(clusterPeerID uint64) error {
	return b.cluster.CreateVirtualConn(b.ctx, clusterPeerID)
}

func (b *Backend) DestroyVirtualConn(clusterPeerID uint64) error {
	return b.cluster.DestroyVirtualConn(b.ctx, clusterPeerID)
}

// -- Forward between P2P and cluster ------------------------------------------

func (b *Backend) ForwardToPeer(peerID uint64, frame *wire.P2PFrame) error {
	return b.p2pService.ForwardToPeer(peerID, frame)
}

func (b *Backend) ForwardToSlave(chainID *big.Int, frame *wire.ClusterFrame) error {
	return b.cluster.ForwardToSlave(chainID, frame)
}
