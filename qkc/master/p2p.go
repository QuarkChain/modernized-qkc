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
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

// This file connects the master backend to the external QKC peer network.
// node.Node owns the P2P server, listeners and discovery transport; p2pnet.Service
// owns qkc/1 handshakes and peer connections. The local p2pDiscovery component adds
// discovery metadata and candidate filtering; Backend handles chain callbacks.

// enrEntry advertises the root network's identity in the local Ethereum Node
// Record (ENR). GenesisHash is the fixed R0 hash, not the changing root tip.
// Discovery uses these fields to avoid dialing nodes from a different network.
type enrEntry struct {
	NetworkID   uint64
	GenesisHash common.Hash
}

// ENRKey stores this entry under "qkc", independently of Ethereum's "eth" entry.
func (enrEntry) ENRKey() string { return "qkc" }

// p2pDiscovery groups the root node's discovery state, independently of the peer
// service. Backend owns both components and coordinates their lifecycles.
type p2pDiscovery struct {
	discmix  *enode.FairMix
	identity enrEntry
}

func newP2PDiscovery(networkID uint64, genesisHash common.Hash) *p2pDiscovery {
	return &p2pDiscovery{
		discmix:  enode.NewFairMix(0),
		identity: enrEntry{NetworkID: networkID, GenesisHash: genesisHash},
	}
}

// Close releases the candidate iterator and its sources, not the server's UDP
// discovery transport. Backend closes the peer service separately.
func (discovery *p2pDiscovery) Close() {
	discovery.discmix.Close()
}

// configureProtocols adds discovery candidates and local ENR metadata in place.
// The peer service supplies the protocol version and Run callback.
func (discovery *p2pDiscovery) configureProtocols(protocols []p2p.Protocol) {
	for index := range protocols {
		// New creates this iterator before registration. Start attaches the
		// discovery source after node.Node has started the P2P server.
		protocols[index].DialCandidates = discovery.discmix
		protocols[index].Attributes = []enr.Entry{discovery.identity}
	}
}

// setupDiscovery attaches the running server's discv5 candidates to the iterator
// consumed by geth's dial scheduler. It does not start discovery itself.
// master.New fixes root discovery to discv5; NoDiscovery is the overall switch.
// When discovery is disabled, there is no source to attach, but static peers
// and inbound connections can still connect. Close releases discmix and its source.
func (discovery *p2pDiscovery) setupDiscovery(server *p2p.Server) {
	if discv5 := server.DiscoveryV5(); discv5 != nil {
		candidates := enode.Filter(discv5.RandomNodes(), discovery.acceptNode)
		discovery.discmix.AddSource(enode.WithSourceName("qkc-discv5", candidates))
	}
}

// acceptNode requires a matching QKC ENR entry for discovered dial candidates.
// This is only a pre-dial filter: static peers and inbound connections bypass it,
// and discovery records can be stale. p2pService therefore checks NetworkID and
// the R0 hash again in HELLO on every connection, regardless of its origin.
func (discovery *p2pDiscovery) acceptNode(remote *enode.Node) bool {
	var entry enrEntry
	return remote.Load(&entry) == nil && entry == discovery.identity
}

// RootTip supplies the current local head for p2pService's HELLO message after
// its Ready check. Unlike the identity in ENR, this head changes as blocks arrive.
func (backend *Backend) RootTip() *qkctypes.RootBlockHeader { return backend.chain.RootTip() }

// NewTip receives both the remote HELLO head and subsequent tip announcements.
// It is currently a no-op so peers can connect before synchronization is wired up.
// Returning an error here would disconnect the announcing peer.
func (backend *Backend) NewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader) error {
	// TODO: Submit the announced root tip and source peer to the synchronizer.
	return nil
}

// GetRootHeaders is the callback for inbound root-header queries. Serving headers
// is not wired up yet. This error is propagated to the peer handler, which closes
// that peer connection rather than returning a successful empty response.
func (backend *Backend) GetRootHeaders(peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	return nil, root.ErrNotImplemented
}

// GetRootBlocks is the callback for inbound root-block queries. Like header
// serving, it is a placeholder: the error closes only the requesting peer's
// connection, not the master node or its internal cluster connections.
func (backend *Backend) GetRootBlocks(peerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	return nil, root.ErrNotImplemented
}
