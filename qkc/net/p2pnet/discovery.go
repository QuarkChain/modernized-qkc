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

package p2pnet

import (
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/rlp"
)

// enrEntry advertises the root network's identity in the local Ethereum Node
// Record (ENR). GenesisHash is the fixed R0 hash, not the changing root tip.
// Discovery uses these fields to avoid dialing nodes from a different network.
type enrEntry struct {
	NetworkID   uint64
	GenesisHash common.Hash
	Rest        []rlp.RawValue `rlp:"tail"`
}

// ENRKey stores this entry under "qkc", independently of Ethereum's "eth" entry.
func (enrEntry) ENRKey() string { return "qkc" }

// Discovery groups the root node's discovery state, independently of the peer
// service. Backend owns both components and coordinates their lifecycles.
type Discovery struct {
	discmix  *enode.FairMix
	identity enrEntry
}

func NewDiscovery(networkID uint64, genesisHash common.Hash) *Discovery {
	return &Discovery{
		discmix:  enode.NewFairMix(0),
		identity: enrEntry{NetworkID: networkID, GenesisHash: genesisHash},
	}
}

// Close releases the candidate iterator and its sources, not the server's UDP
// discovery transport. Backend closes the peer service separately.
func (discovery *Discovery) Close() {
	discovery.discmix.Close()
}

// ConfigureProtocols adds discovery candidates and local ENR metadata in place.
// The peer service supplies the protocol version and Run callback.
func (discovery *Discovery) ConfigureProtocols(protocols []p2p.Protocol) {
	for index := range protocols {
		// New creates this iterator before registration. Start attaches the
		// discovery source after node.Node has started the P2P server.
		protocols[index].DialCandidates = discovery.discmix
		protocols[index].Attributes = []enr.Entry{discovery.identity}
	}
}

// SetupDiscovery attaches the running server's discv5 candidates to the iterator
// consumed by geth's dial scheduler. It does not start discovery itself.
// master.New fixes root discovery to discv5; NoDiscovery is the overall switch.
// When discovery is disabled, there is no source to attach, but static peers
// and inbound connections can still connect. Close releases discmix and its source.
func (discovery *Discovery) SetupDiscovery(server *p2p.Server) {
	if discv5 := server.DiscoveryV5(); discv5 != nil {
		candidates := enode.Filter(discv5.RandomNodes(), discovery.acceptNode)
		discovery.discmix.AddSource(enode.WithSourceName("qkc-discv5", candidates))
	}
}

// acceptNode requires a matching QKC ENR entry for discovered dial candidates.
// This is only a pre-dial filter: static peers and inbound connections bypass it,
// and discovery records can be stale. Service therefore checks NetworkID and
// the R0 hash again in HELLO on every connection, regardless of its origin.
func (discovery *Discovery) acceptNode(remote *enode.Node) bool {
	var entry enrEntry
	return remote.Load(&entry) == nil &&
		entry.NetworkID == discovery.identity.NetworkID &&
		entry.GenesisHash == discovery.identity.GenesisHash
}
