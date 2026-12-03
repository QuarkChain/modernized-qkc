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
	"context"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/qkc/net/p2pnet"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

func TestBackendDiscoveryFilter(t *testing.T) {
	discovery := newP2PDiscovery(42, common.Hash{1})
	t.Cleanup(discovery.Close)
	for _, test := range []struct {
		name  string
		entry *enrEntry
		want  bool
	}{
		{"matching network", &enrEntry{42, common.Hash{1}}, true},
		{"different network", &enrEntry{43, common.Hash{1}}, false},
		{"different genesis", &enrEntry{42, common.Hash{2}}, false},
		{"missing entry", nil, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			var record enr.Record
			if test.entry != nil {
				record.Set(test.entry)
			}
			key, err := crypto.GenerateKey()
			if err != nil {
				t.Fatal(err)
			}
			if err := enode.SignV4(&record, key); err != nil {
				t.Fatal(err)
			}
			remote, err := enode.New(enode.ValidSchemes, &record)
			if err != nil {
				t.Fatal(err)
			}
			if got := discovery.acceptNode(remote); got != test.want {
				t.Fatalf("acceptNode = %t, want %t", got, test.want)
			}
		})
	}
}

type observingPeerBackend struct {
	*Backend
	ctx  context.Context
	tips chan *qkctypes.RootBlockHeader
}

func (backend *observingPeerBackend) NewTip(peerID uint64, tip *qkctypes.RootBlockHeader) error {
	select {
	case backend.tips <- tip:
		return nil
	case <-backend.ctx.Done():
		return backend.ctx.Err()
	}
}

func TestBackendP2PDiscoveryOverGeth(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
	defer cancel()
	bootstrap := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery = false
		cfg.P2P.DiscoveryV5 = true
		cfg.P2P.DiscAddr = "127.0.0.1:0"
	})
	if err := bootstrap.Start(); err != nil {
		t.Fatal(err)
	}
	seed := bootstrap.Server().Self()
	stack := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery, cfg.P2P.NoDial = false, false
		cfg.P2P.DiscoveryV4, cfg.P2P.DiscoveryV5 = true, false
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
		cfg.P2P.BootstrapNodesV5 = []*enode.Node{seed}
	})
	cfg, _ := newTestConfig(t, new(testShard))
	cfg.NetworkID = 42
	backend := newTestBackend(t, stack, cfg)
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	if stack.Server().DiscoveryV4() != nil || stack.Server().DiscoveryV5() == nil {
		t.Fatal("master must use discv5 regardless of the configured discovery versions")
	}
	waitBackendReady(t, backend)
	var advertised enrEntry
	if err := stack.Server().Self().Load(&advertised); err != nil || advertised.NetworkID != cfg.NetworkID || advertised.GenesisHash != backend.RootTip().Hash() {
		t.Fatalf("unexpected QKC ENR entry: %+v, error %v", advertised, err)
	}

	remote := newTestNode(t, "pebble", func(cfg *node.Config) {
		cfg.P2P.NoDiscovery = false
		cfg.P2P.DiscoveryV5 = true
		cfg.P2P.ListenAddr = "127.0.0.1:0"
		cfg.P2P.MaxPeers = 2
		cfg.P2P.BootstrapNodesV5 = []*enode.Node{seed}
	})
	observer := &observingPeerBackend{Backend: backend, ctx: ctx, tips: make(chan *qkctypes.RootBlockHeader, 16)}
	p2pService, err := p2pnet.NewService(p2pnet.ServiceConfig{NetworkID: cfg.NetworkID, GenesisHash: advertised.GenesisHash})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { p2pService.Close() })
	if err := p2pService.BindBackend(observer); err != nil {
		t.Fatal(err)
	}
	protocols := p2pService.Protocols()
	protocols[0].Attributes = []enr.Entry{advertised}
	remote.RegisterProtocols(protocols)
	if err := remote.Start(); err != nil {
		t.Fatal(err)
	}
	select {
	case tip := <-observer.tips:
		if tip.Hash() != backend.RootTip().Hash() {
			t.Fatal("discovered master advertised the wrong root tip")
		}
	case <-ctx.Done():
		t.Fatalf("master did not connect through discv5: %v", ctx.Err())
	}

	tip := qkctypes.CopyRootBlockHeader(backend.RootTip())
	tip.Number++
	ticker := time.NewTicker(20 * time.Millisecond)
	defer ticker.Stop()
broadcast:
	for {
		if err := backend.p2pService.BroadcastNewTip(tip); err != nil {
			t.Fatal(err)
		}
		select {
		case received := <-observer.tips:
			if received.Hash() != tip.Hash() {
				t.Fatal("peer received the wrong broadcast tip")
			}
			break broadcast
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatalf("master did not broadcast to the discovered peer: %v", ctx.Err())
		}
	}
	if err := p2pService.Close(); err != nil {
		t.Fatal(err)
	}
	for stack.Server().PeerCount() != 0 {
		select {
		case <-ticker.C:
		case <-ctx.Done():
			t.Fatal("master did not remove the disconnected peer")
		}
	}
	if !backend.Ready() || !backend.cluster.IsActive() {
		t.Fatal("peer disconnection stopped the cluster")
	}
	if err := stack.Close(); err != nil {
		t.Fatal(err)
	}
	if err := backend.p2pService.BroadcastNewTip(tip); err == nil {
		t.Fatal("master left the peer service open after stopping")
	}
}
