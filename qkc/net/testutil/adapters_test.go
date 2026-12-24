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

package testutil_test

import (
	"testing"

	"github.com/ethereum/go-ethereum/qkc/net/clusternet/masternet"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/p2pnet"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/ethereum/go-ethereum/qkc/shard"
)

var (
	_ shard.ClusterClient            = testutil.SlaveClientAdapter{}
	_ root.P2PClient                 = testutil.P2PClientAdapter{}
	_ slavenet.VirtualRequestHandler = testutil.VirtualHandlerAdapter{}
	_ slavenet.SlaveBackend          = testutil.SlaveBackendAdapter{}
	_ slavenet.MasterRequestHandler  = testutil.MasterHandlerAdapter{}
	_ slavenet.MasterCommHandler     = testutil.MasterCommHandlerAdapter{}
	_ slavenet.XshardRequestHandler  = testutil.XshardHandlerAdapter{}
	_ masternet.SlaveHandler         = testutil.SlaveHandlerAdapter{}
	_ masternet.MasterBackend        = testutil.SlaveHandlerAdapter{}
	_ p2pnet.PeerHandler             = testutil.PeerHandlerAdapter{}
	_ p2pnet.MasterBackend           = testutil.PeerBackendAdapter{}
)

func TestUnimplementedCall(t *testing.T) {
	defer func() {
		if message := recover(); message != "unexpected ClosePeer" {
			t.Fatalf("expected descriptive unexpected-call panic, got %v", message)
		}
	}()
	testutil.P2PClientAdapter{}.ClosePeer(42)
}
