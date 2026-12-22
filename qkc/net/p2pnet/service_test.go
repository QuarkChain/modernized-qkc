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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"math/big"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/root"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/stretchr/testify/require"
)

var _ root.P2PClient = (*Service)(nil)

type serviceTestBackend struct {
	testutil.PeerBackendAdapter
	ctx                context.Context
	cancel             context.CancelFunc
	ready              atomic.Bool
	checkReady         func() bool
	tip                atomic.Pointer[qkctypes.RootBlockHeader]
	newTip             func(uint64, *qkctypes.RootBlockHeader) error
	peerClosed         func(uint64)
	createVirtualConn  func(uint64) error
	destroyVirtualConn func(uint64) error
	forwardToSlave     func(*big.Int, *wire.ClusterFrame) error
	getRootBlocks      func(uint64, []common.Hash) ([]*qkctypes.RootBlock, error)
}

func (backend *serviceTestBackend) Ready() bool {
	if backend.checkReady != nil {
		return backend.checkReady()
	}
	return backend.ready.Load()
}

func (backend *serviceTestBackend) RootTip() *qkctypes.RootBlockHeader {
	return backend.tip.Load()
}

func (backend *serviceTestBackend) HandleNewTip(source uint64, tip *qkctypes.RootBlockHeader) error {
	return backend.newTip(source, tip)
}

func (backend *serviceTestBackend) HandlePeerClosed(peerID uint64) {
	if backend.peerClosed != nil {
		backend.peerClosed(peerID)
	}
}

func (backend *serviceTestBackend) CreateVirtualConn(peerID uint64) error {
	if backend.createVirtualConn != nil {
		return backend.createVirtualConn(peerID)
	}
	return nil
}

func (backend *serviceTestBackend) DestroyVirtualConn(peerID uint64) error {
	if backend.destroyVirtualConn != nil {
		return backend.destroyVirtualConn(peerID)
	}
	return nil
}

func (backend *serviceTestBackend) ForwardToSlave(chainID *big.Int, frame *wire.ClusterFrame) error {
	if backend.forwardToSlave != nil {
		return backend.forwardToSlave(chainID, frame)
	}
	return backend.PeerBackendAdapter.ForwardToSlave(chainID, frame)
}

func (backend *serviceTestBackend) GetRootBlocks(source uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	if backend.getRootBlocks == nil {
		return backend.PeerBackendAdapter.GetRootBlocks(source, hashes)
	}
	return backend.getRootBlocks(source, hashes)
}

func newTestService(t *testing.T) (*Service, *serviceTestBackend) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	backend := &serviceTestBackend{ctx: ctx, cancel: cancel}
	backend.ready.Store(true)
	backend.tip.Store(&qkctypes.RootBlockHeader{Number: 1})
	backend.newTip = func(uint64, *qkctypes.RootBlockHeader) error { return nil }
	service, err := NewService(ServiceConfig{
		NetworkID: 42, GenesisHash: common.Hash{1},
	}, backend)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		backend.cancel()
		service.Close()
	})
	return service, backend
}

func startServicePeer(t *testing.T, service *Service, id enode.ID) (*p2p.MsgPipeRW, <-chan error) {
	t.Helper()
	local, remote := p2p.MsgPipe()
	t.Cleanup(func() { remote.Close() })
	peer := p2p.NewPeerPipe(id, "service test", nil, local)
	done := make(chan error, 1)
	go func() { done <- service.Protocols()[0].Run(peer, local) }()
	return remote, done
}

func readServiceHello(t *testing.T, remote *p2p.MsgPipeRW) wire.HelloCommand {
	t.Helper()
	frame, err := (&Transport{rw: remote}).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	if frame.GetOpcode() != byte(wire.CommandOpHello) || frame.GetRPCID() != 0 || frame.(*wire.P2PFrame).ChainID.Sign() != 0 {
		t.Fatalf("unexpected handshake frame: %+v", frame)
	}
	var hello wire.HelloCommand
	if err := hello.UnmarshalSSZ(frame.GetPayload()); err != nil {
		t.Fatal(err)
	}
	return hello
}

func replyServiceHello(t *testing.T, remote *p2p.MsgPipeRW, hello wire.HelloCommand, tip *qkctypes.RootBlockHeader) {
	t.Helper()
	if err := (&Transport{rw: remote}).WriteFrame(serviceHelloReply(t, hello, tip)); err != nil {
		t.Fatal(err)
	}
}

func TestServiceForwardsShardFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		forwarded := make(chan *wire.ClusterFrame, 1)
		backend.forwardToSlave = func(chainID *big.Int, frame *wire.ClusterFrame) error {
			if chainID.Cmp(big.NewInt(3)) != 0 {
				t.Errorf("incorrect destination chain: %v", chainID)
			}
			forwarded <- frame
			return nil
		}
		remote, _ := startServicePeer(t, service, enode.ID{31: 2})
		replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
		synctest.Wait()
		transport := &Transport{rw: remote}
		for _, opcode := range []wire.CommandOp{wire.CommandOpNewTransactions, wire.CommandOpGetShardHeadersRequest, wire.CommandOpGetShardHeadersResponse} {
			original := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(opcode), RPCID: 123, Payload: []byte{1, 2, 3}}
			if opcode == wire.CommandOpNewTransactions {
				original.RPCID = 0
			}
			if err := transport.WriteFrame(original); err != nil {
				t.Fatal(err)
			}
			got := <-forwarded
			if got.ClusterPeerID != 2 || got.Opcode != original.Opcode || got.RPCID != original.RPCID || !bytes.Equal(got.Payload, original.Payload) {
				t.Fatalf("altered shard frame: %+v", got)
			}
			result := make(chan error, 1)
			go func() { result <- service.ForwardToPeer(2, original) }()
			value, err := transport.ReadFrame()
			if err != nil {
				t.Fatal(err)
			}
			if err := <-result; err != nil {
				t.Fatal(err)
			}
			reply := value.(*wire.P2PFrame)
			if reply.ChainID.Cmp(original.ChainID) != 0 || reply.Opcode != original.Opcode || reply.RPCID != original.RPCID || !bytes.Equal(reply.Payload, original.Payload) {
				t.Fatalf("altered peer frame: %+v", reply)
			}
		}
		if err := service.ForwardToPeer(99, &wire.P2PFrame{ChainID: big.NewInt(3)}); err == nil {
			t.Fatal("accepted unknown peer")
		}
		if err := service.ForwardToPeer(2, nil); err == nil {
			t.Fatal("accepted nil frame")
		}
	})
}

func TestServiceSlowPeerDoesNotBlockForwarding(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _ := newTestService(t)
		slow, slowDone := startServicePeer(t, service, enode.ID{31: 2})
		replyServiceHello(t, slow, readServiceHello(t, slow), new(qkctypes.RootBlockHeader))
		healthy, _ := startServicePeer(t, service, enode.ID{31: 3})
		replyServiceHello(t, healthy, readServiceHello(t, healthy), new(qkctypes.RootBlockHeader))
		synctest.Wait()
		frame := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTransactions)}
		if err := service.ForwardToPeer(2, frame); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if err := service.ForwardToPeer(3, frame); err != nil {
			t.Fatal(err)
		}
		if _, err := (&Transport{rw: healthy}).ReadFrame(); err != nil {
			t.Fatal(err)
		}
		for range maxQueuedPeerFrames - 1 {
			if err := service.ForwardToPeer(2, frame); err != nil {
				t.Fatal(err)
			}
		}
		if err := service.ForwardToPeer(2, frame); !errors.Is(err, errPeerQueueFull) {
			t.Fatalf("overflow returned %v", err)
		}
		await(t, slowDone)
		if err := service.ForwardToPeer(3, frame); err != nil {
			t.Fatal(err)
		}
		if _, err := (&Transport{rw: healthy}).ReadFrame(); err != nil {
			t.Fatal(err)
		}
	})
}

func serviceHelloReply(t *testing.T, hello wire.HelloCommand, tip *qkctypes.RootBlockHeader) *wire.P2PFrame {
	t.Helper()
	header, err := tip.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	hello.RootBlockHeader = header
	payload, err := hello.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	return &wire.P2PFrame{ChainID: wire.RootChainID(), Opcode: byte(wire.CommandOpHello), Payload: payload}
}

func countServicePeers(service *Service) int {
	service.mu.Lock()
	defer service.mu.Unlock()
	return len(service.peers)
}

func TestServiceRequiresBackend(t *testing.T) {
	if _, err := NewService(ServiceConfig{}, nil); err == nil {
		t.Fatal("accepted nil backend")
	}
	service, backend := newTestService(t)
	if service.backend != backend {
		t.Fatal("constructor did not retain backend")
	}
}

func TestServiceRejectsPeerUntilBackendReady(t *testing.T) {
	service, backend := newTestService(t)
	backend.ready.Store(false)
	active := make(chan uint64, 1)
	backend.newTip = func(source uint64, _ *qkctypes.RootBlockHeader) error {
		active <- source
		return nil
	}

	id := enode.ID{31: 2}
	_, rejected := startServicePeer(t, service, id)
	if err := await(t, rejected); err == nil {
		t.Fatal("protocol accepted a peer before the backend was ready")
	}
	if count := countServicePeers(service); count != 0 {
		t.Fatalf("unready service registered %d peers", count)
	}

	backend.ready.Store(true)
	remote, _ := startServicePeer(t, service, id)
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	peerID := await(t, active)
	if _, err := service.peerForSend(peerID); err != nil {
		t.Fatalf("ready service did not admit peer: %v", err)
	}
}

func TestServiceAdvertisesCurrentRootTip(t *testing.T) {
	service, backend := newTestService(t)
	type announcement struct {
		source uint64
		height uint32
	}
	tips := make(chan announcement, 1)
	closed := make(chan uint64, 2)
	backend.peerClosed = func(peerID uint64) { closed <- peerID }
	backend.newTip = func(source uint64, tip *qkctypes.RootBlockHeader) error {
		tips <- announcement{source, tip.Number}
		return nil
	}
	id := enode.ID{0: 0x99, 23: 0xaa, 24: 0x10, 31: 0x42}
	const clusterPeerID uint64 = 0x1000000000000042
	for _, height := range []uint32{12, 13} {
		backend.tip.Store(&qkctypes.RootBlockHeader{Number: height})
		remote, done := startServicePeer(t, service, id)
		hello := readServiceHello(t, remote)
		if count := countServicePeers(service); count != 0 {
			t.Fatalf("peers published before HELLO: %d", count)
		}
		header := new(qkctypes.RootBlockHeader)
		if err := header.UnmarshalSSZ(hello.RootBlockHeader); err != nil {
			t.Fatal(err)
		}
		if header.Number != height {
			t.Fatalf("HELLO tip %d at current height %d", header.Number, height)
		}
		if hello.NetworkID != service.cfg.NetworkID || hello.GenesisRootBlockHash != service.cfg.GenesisHash {
			t.Fatalf("unexpected HELLO network ID or genesis: %+v", hello)
		}
		replyServiceHello(t, remote, hello, &qkctypes.RootBlockHeader{Number: height + 10})
		got := await(t, tips)
		if got.height != height+10 {
			t.Fatalf("backend saw remote tip %d, want %d", got.height, height+10)
		}
		if got.source != clusterPeerID || countServicePeers(service) != 1 {
			t.Fatalf("HELLO registered peer ID %#x, want %#x", got.source, clusterPeerID)
		}
		remote.Close()
		if err := await(t, done); !errors.Is(err, io.EOF) {
			t.Fatalf("closed peer returned %v", err)
		}
		if countServicePeers(service) != 0 {
			t.Fatal("disconnected peer still registered")
		}
		select {
		case peerID := <-closed:
			if peerID != clusterPeerID {
				t.Fatalf("closed peer ID %#x, want %#x", peerID, clusterPeerID)
			}
		default:
			t.Fatal("disconnected peer did not notify backend")
		}
		if _, err := service.SendGetRootBlocks(t.Context(), got.source, nil); err == nil {
			t.Fatal("client accepted a disconnected peer")
		}
	}
}

func TestServicePeerInfo(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		hello, accept := context.WithCancel(t.Context())
		defer accept()
		backend.newTip = func(uint64, *qkctypes.RootBlockHeader) error {
			<-hello.Done()
			return nil
		}
		id := enode.ID{31: 2}
		remote, _ := startServicePeer(t, service, id)
		getInfo := service.Protocols()[0].PeerInfo
		tip := &qkctypes.RootBlockHeader{Number: 7}
		hash := tip.Hash()
		require.Nil(t, getInfo(id))
		replyServiceHello(t, remote, readServiceHello(t, remote), tip)
		synctest.Wait()
		require.Equal(t, peerInfo{Status: "connected", TipHash: &hash}, getInfo(id))

		// NEW_TIP updates the advertised hash even while HELLO is pending.
		next := &qkctypes.RootBlockHeader{Number: 8}
		next.TotalDifficulty.SetUint64(1)
		encoded, err := next.MarshalSSZ()
		require.NoError(t, err)
		sendRaw(t, remote, byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{RootTip: encoded})
		synctest.Wait()
		hash = next.Hash()
		require.Equal(t, peerInfo{Status: "connected", TipHash: &hash}, getInfo(id))
		accept()
		synctest.Wait()
		require.Equal(t, peerInfo{Status: "ready", TipHash: &hash}, getInfo(id))
		require.Nil(t, getInfo(enode.ID{0: 1, 31: 2}))
	})
}

func TestServiceRejectsUnavailableClusterPeerID(t *testing.T) {
	service, backend := newTestService(t)
	active := make(chan uint64, 1)
	backend.newTip = func(source uint64, _ *qkctypes.RootBlockHeader) error {
		active <- source
		return nil
	}
	id := enode.ID{0: 1, 31: 2}
	remote, _ := startServicePeer(t, service, id)
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	clusterPeerID := await(t, active)
	original, err := service.peerForSend(clusterPeerID)
	if err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		name string
		id   enode.ID
	}{
		{"reserved zero", enode.ID{0: 2}},
		{"collision", enode.ID{0: 2, 31: 2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			remote, done := startServicePeer(t, service, tc.id)
			replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
			if err := await(t, done); err == nil {
				t.Fatal("unavailable cluster peer ID was accepted")
			}
			peer, err := service.peerForSend(clusterPeerID)
			if err != nil || peer != original || countServicePeers(service) != 1 {
				t.Fatal("original peer was displaced")
			}
		})
	}
}

func TestServiceConcurrentClusterPeerIDCollision(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _ := newTestService(t)
		var peers [2]<-chan error
		start := make(chan struct{})
		sent := make(chan error, len(peers))
		for i := range peers {
			id := enode.ID{0: byte(i + 1), 31: 2}
			remote, done := startServicePeer(t, service, id)
			peers[i] = done
			reply := serviceHelloReply(t, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
			go func() {
				<-start
				sent <- (&Transport{rw: remote}).WriteFrame(reply)
			}()
		}
		close(start)
		for range peers {
			if err := await(t, sent); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if count := countServicePeers(service); count != 1 {
			t.Fatalf("registered %d peers for the same cluster peer ID", count)
		}
		var winner <-chan error
		var err error
		select {
		case err = <-peers[0]:
			winner = peers[1]
		case err = <-peers[1]:
			winner = peers[0]
		default:
			t.Fatal("neither connection was rejected")
		}
		if err == nil || err.Error() != "cluster peer ID 0x2 already in use" {
			t.Fatalf("colliding peer returned %v", err)
		}
		if err := service.Close(); err != nil {
			t.Fatal(err)
		}
		if err := await(t, winner); !errors.Is(err, io.EOF) {
			t.Fatalf("registered peer returned %v, want EOF", err)
		}
	})
}

func TestServiceRejectsInvalidHello(t *testing.T) {
	for _, tc := range []struct {
		name   string
		mutate func(*wire.HelloCommand)
	}{
		{"wrong network ID", func(hello *wire.HelloCommand) { hello.NetworkID++ }},
		{"wrong genesis", func(hello *wire.HelloCommand) { hello.GenesisRootBlockHash[0] ^= 1 }},
		{"malformed root tip", func(hello *wire.HelloCommand) { hello.RootBlockHeader = wire.Data{1} }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			service, _ := newTestService(t)
			id := enode.ID{31: 2}
			remote, done := startServicePeer(t, service, id)
			hello := readServiceHello(t, remote)
			tc.mutate(&hello)
			sendRaw(t, remote, byte(wire.CommandOpHello), 0, &hello)
			if err := await(t, done); err == nil {
				t.Fatal("invalid HELLO was accepted")
			}
			if countServicePeers(service) != 0 {
				t.Fatal("peer registered after invalid HELLO")
			}
		})
	}
}

func TestServiceClosePeer(t *testing.T) {
	service, backend := newTestService(t)
	active := make(chan uint64, 2)
	backend.newTip = func(source uint64, _ *qkctypes.RootBlockHeader) error {
		active <- source
		return nil
	}
	remote, done := startServicePeer(t, service, enode.ID{31: 2})
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	peerID := await(t, active)
	other, _ := startServicePeer(t, service, enode.ID{31: 3})
	replyServiceHello(t, other, readServiceHello(t, other), new(qkctypes.RootBlockHeader))
	otherID := await(t, active)

	service.ClosePeer(peerID)
	if err := await(t, done); !errors.Is(err, io.EOF) {
		t.Fatalf("closed peer returned %v, want EOF", err)
	}
	if _, err := service.peerForSend(peerID); err == nil {
		t.Fatal("closed peer is still available")
	}
	if _, err := service.peerForSend(otherID); err != nil {
		t.Fatalf("closing one peer affected another: %v", err)
	}
	service.ClosePeer(peerID)
	service.ClosePeer(999)
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	service.ClosePeer(otherID)
}

func TestServiceRootRPCUsesCallerContext(t *testing.T) {
	service, backend := newTestService(t)
	active := make(chan uint64, 1)
	backend.newTip = func(source uint64, _ *qkctypes.RootBlockHeader) error {
		active <- source
		return nil
	}
	id := enode.ID{31: 2}
	remote, _ := startServicePeer(t, service, id)
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	peerID := await(t, active)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := service.SendGetRootBlocks(ctx, peerID, []common.Hash{{1}})
		done <- err
	}()
	request := make(chan wire.Frame, 1)
	readErr := make(chan error, 1)
	go func() {
		frame, err := (&Transport{rw: remote}).ReadFrame()
		readErr <- err
		request <- frame
	}()
	if err := await(t, readErr); err != nil {
		t.Fatal(err)
	}
	frame := await(t, request)
	if frame.GetOpcode() != byte(wire.CommandOpGetRootBlocksRequest) || frame.GetRPCID() == 0 {
		t.Fatalf("unexpected root RPC frame: %+v", frame)
	}
	cancel()
	if err := await(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("root RPC returned %v, want canceled context", err)
	}
	sendRaw(t, remote, byte(wire.CommandOpGetRootBlocksResponse), frame.GetRPCID(), &wire.GetRootBlocksResponse{})
	if _, err := service.peerForSend(peerID); err != nil {
		t.Fatalf("peer unavailable after canceled RPC: %v", err)
	}
	if _, err := service.SendGetRootBlocks(ctx, peerID, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("new RPC with canceled context returned %v", err)
	}
}

func TestServiceBroadcastsNewTip(t *testing.T) {
	service, backend := newTestService(t)
	active := make(chan uint64, 1)
	backend.newTip = func(source uint64, _ *qkctypes.RootBlockHeader) error {
		active <- source
		return nil
	}
	remotes := make(map[uint64]*p2p.MsgPipeRW)
	for _, id := range []enode.ID{{31: 2}, {31: 3}} {
		remote, _ := startServicePeer(t, service, id)
		replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
		remotes[await(t, active)] = remote
	}
	tip := &qkctypes.RootBlockHeader{Number: 2, Extra: []byte{1}}
	tip.TotalDifficulty.SetUint64(1)
	sent := make(chan error, 1)
	go func() { sent <- service.BroadcastNewTip(tip) }()
	if err := await(t, sent); err != nil {
		t.Fatal(err)
	}

	type readResult struct {
		frame wire.Frame
		err   error
	}
	for id, remote := range remotes {
		read := make(chan readResult, 1)
		go func() {
			frame, err := (&Transport{rw: remote}).ReadFrame()
			read <- readResult{frame, err}
		}()
		got := await(t, read)
		if got.err != nil {
			t.Fatal(got.err)
		}
		if got.frame.GetOpcode() != byte(wire.CommandOpNewTip) {
			t.Fatalf("peer %#x received opcode %#x, want %#x", id, got.frame.GetOpcode(), wire.CommandOpNewTip)
		}
		if got.frame.GetRPCID() != 0 {
			t.Fatalf("peer %#x received announcement with RPC ID %d", id, got.frame.GetRPCID())
		}
		var command wire.NewTipCommand
		if err := command.UnmarshalSSZ(got.frame.GetPayload()); err != nil {
			t.Fatal(err)
		}
		var header qkctypes.RootBlockHeader
		if err := header.UnmarshalSSZ(command.RootTip); err != nil {
			t.Fatal(err)
		}
		if header.Number != 2 || len(header.Extra) != 1 || header.Extra[0] != 1 {
			t.Fatalf("peer %#x received incorrect root tip: %+v", id, header)
		}
	}
}

func TestServiceBroadcastFiltersPeerTips(t *testing.T) {
	for _, test := range []struct {
		name               string
		announcementHeight uint32
		announcementTD     uint64
		localHeight        uint32
		localTD            uint64
		repeats            int
		wantSend           bool
	}{
		{name: "lower height heavier tip", localHeight: 9, localTD: 6, wantSend: true},
		{name: "same height heavier tip", localHeight: 10, localTD: 6, wantSend: true},
		{name: "higher height heavier tip", localHeight: 11, localTD: 6, repeats: 2, wantSend: true},
		{name: "higher height same difficulty", localHeight: 11, localTD: 5},
		{name: "higher height lower difficulty", localHeight: 11, localTD: 4},
		{name: "new announcement", announcementHeight: 20, announcementTD: 6, localHeight: 20, localTD: 6},
		{name: "heavier shorter announcement", announcementHeight: 5, announcementTD: 7, localHeight: 6, localTD: 6},
		{name: "stale announcement", announcementHeight: 30, announcementTD: 4, localHeight: 11, localTD: 6, wantSend: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				service, backend := newTestService(t)
				active := make(chan uint64, 1)
				backend.newTip = func(peerID uint64, _ *qkctypes.RootBlockHeader) error {
					active <- peerID
					return nil
				}
				remote, _ := startServicePeer(t, service, enode.ID{31: 2})
				defer remote.Close()
				helloTip := &qkctypes.RootBlockHeader{Number: 10}
				helloTip.TotalDifficulty.SetUint64(5)
				replyServiceHello(t, remote, readServiceHello(t, remote), helloTip)
				peerID := await(t, active)
				if test.announcementTD != 0 {
					tip := &qkctypes.RootBlockHeader{Number: test.announcementHeight}
					tip.TotalDifficulty.SetUint64(test.announcementTD)
					encoded, err := tip.MarshalSSZ()
					if err != nil {
						t.Fatal(err)
					}
					sendRaw(t, remote, byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{RootTip: encoded})
					await(t, active)
				}
				for range max(1, test.repeats) {
					type readResult struct {
						frame wire.Frame
						err   error
					}
					received := make(chan readResult, 1)
					go func() {
						frame, err := (&Transport{rw: remote}).ReadFrame()
						received <- readResult{frame, err}
					}()
					localTip := &qkctypes.RootBlockHeader{Number: test.localHeight}
					localTip.TotalDifficulty.SetUint64(test.localTD)
					if err := service.BroadcastNewTip(localTip); err != nil {
						t.Fatal(err)
					}
					synctest.Wait()
					select {
					case result := <-received:
						if !test.wantSend || result.err != nil || result.frame.GetOpcode() != byte(wire.CommandOpNewTip) {
							t.Fatalf("broadcast returned frame %v, error %v; want send %t", result.frame, result.err, test.wantSend)
						}
					default:
						if test.wantSend {
							t.Fatal("missing root tip announcement")
						}
					}
				}
				if _, err := service.peerForSend(peerID); err != nil {
					t.Fatalf("tip filtering closed peer: %v", err)
				}
			})
		})
	}
}

func TestServiceBroadcastIgnoresPeerWriteErrors(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		active := make(chan struct{}, 1)
		backend.newTip = func(uint64, *qkctypes.RootBlockHeader) error {
			active <- struct{}{}
			return nil
		}
		var remotes [3]*p2p.MsgPipeRW
		for i := range remotes {
			id := enode.ID{31: byte(i + 2)}
			remote, _ := startServicePeer(t, service, id)
			replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
			await(t, active)
			remotes[i] = remote
		}

		sent := make(chan error, 1)
		tip := &qkctypes.RootBlockHeader{Number: 1}
		tip.TotalDifficulty.SetUint64(1)
		go func() { sent <- service.BroadcastNewTip(tip) }()
		if err := await(t, sent); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		frame, err := (&Transport{rw: remotes[2]}).ReadFrame()
		if err != nil || frame.GetOpcode() != byte(wire.CommandOpNewTip) {
			t.Fatalf("healthy peer received frame %v, error %v", frame, err)
		}
		for index := range 2 {
			peer, err := service.peerForSend(uint64(index + 2))
			if err != nil {
				t.Fatal(err)
			}
			remotes[index].Close()
			await(t, peer.WaitUntilClosed())
		}
	})
}

func TestServiceBroadcastRejectsInvalidInputAndClosedService(t *testing.T) {
	service, _ := newTestService(t)
	if err := service.BroadcastNewTip(nil); err == nil {
		t.Fatal("broadcast accepted a nil root tip without peers")
	}
	if err := service.BroadcastNewTip(new(qkctypes.RootBlockHeader)); err != nil {
		t.Fatalf("broadcast without peers returned %v", err)
	}
	service.Close()
	if err := service.BroadcastNewTip(new(qkctypes.RootBlockHeader)); !errors.Is(err, errServiceClosed) {
		t.Fatalf("broadcast after close returned %v, want service closed", err)
	}
}

func TestServiceDisconnectsPeerWhenShardForwardingFails(t *testing.T) {
	service, backend := newTestService(t)
	var calls atomic.Int32
	backend.forwardToSlave = func(*big.Int, *wire.ClusterFrame) error {
		calls.Add(1)
		return errors.New("shard forwarding failed")
	}
	id := enode.ID{31: 2}
	remote, done := startServicePeer(t, service, id)
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	payload, err := (&wire.NewTransactionsCommand{Transactions: []byte{0xc0}}).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	err = (&Transport{rw: remote}).WriteFrame(&wire.P2PFrame{
		ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTransactions), Payload: payload,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := await(t, done); !errors.Is(err, io.EOF) {
		t.Fatalf("peer returned %v, want EOF after receiving a shard frame", err)
	}
	if got := calls.Load(); got != 1 {
		t.Fatalf("ForwardToSlave called %d times, want 1", got)
	}
	if count := countServicePeers(service); count != 0 {
		t.Fatalf("service kept %d peers after disconnect", count)
	}
}

func TestServiceCloseWaitsForReadinessCheck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		entered := make(chan struct{})
		readyCtx, release := context.WithCancel(t.Context())
		defer release()
		backend.checkReady = func() bool {
			close(entered)
			<-readyCtx.Done()
			return false
		}
		_, peerDone := startServicePeer(t, service, enode.ID{31: 2})
		await(t, entered)

		closed := make(chan error, 1)
		go func() { closed <- service.Close() }()
		synctest.Wait()
		select {
		case err := <-closed:
			t.Fatalf("Close returned during a readiness check: %v", err)
		default:
		}
		release()
		if err := await(t, peerDone); err == nil {
			t.Fatal("service admitted a peer during shutdown")
		}
		if err := await(t, closed); err != nil {
			t.Fatal(err)
		}
	})
}

func TestServiceCloseCancelsHandshake(t *testing.T) {
	service, _ := newTestService(t)
	remote, done := startServicePeer(t, service, enode.ID{31: 2})
	readServiceHello(t, remote)
	closed := make(chan error, 1)
	go func() { closed <- service.Close() }()
	if err := await(t, done); !errors.Is(err, context.Canceled) {
		t.Fatalf("peer returned %v, want canceled handshake", err)
	}
	if err := await(t, closed); err != nil {
		t.Fatal(err)
	}
	if _, err := remote.ReadMsg(); !errors.Is(err, p2p.ErrPipeClosed) {
		t.Fatalf("closing the service left the peer connected: %v", err)
	}
}

func TestServiceCloseRejectsStartAfterHandshake(t *testing.T) {
	service, _ := newTestService(t)
	local, remote := p2p.MsgPipe()
	defer local.Close()
	id := enode.ID{31: 2}
	gethPeer := p2p.NewPeerPipe(id, "service test", nil, local)
	hello, err := service.buildHelloMessage()
	if err != nil {
		t.Fatal(err)
	}
	exchanged := make(chan error, 1)
	go func() {
		_, err := handshake(service.ctx, gethPeer, local, hello)
		exchanged <- err
	}()
	replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
	if err := await(t, exchanged); err != nil {
		t.Fatal(err)
	}
	if err := service.Close(); err != nil {
		t.Fatal(err)
	}
	if peer, err := service.startPeer(gethPeer, local, nil); peer != nil || !errors.Is(err, errServiceClosed) {
		t.Fatalf("start after Close returned peer %v and error %v", peer, err)
	}
	if count := countServicePeers(service); count != 0 {
		t.Fatalf("registered %d peers after Close", count)
	}
}

func TestServiceCloseRacesPeerAdmission(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, _ := newTestService(t)
		id := enode.ID{31: 2}
		remote, peerDone := startServicePeer(t, service, id)
		reply := serviceHelloReply(t, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
		closed := make(chan error, 1)
		start := make(chan struct{})
		go func() {
			<-start
			closed <- service.Close()
		}()
		close(start)
		if err := (&Transport{rw: remote}).WriteFrame(reply); err != nil && !errors.Is(err, p2p.ErrPipeClosed) {
			t.Fatal(err)
		}
		if err := await(t, closed); err != nil {
			t.Fatal(err)
		}
		if err := await(t, peerDone); !errors.Is(err, context.Canceled) && !errors.Is(err, errServiceClosed) && !errors.Is(err, io.EOF) {
			t.Fatalf("peer returned %v during Close", err)
		}
		if count := countServicePeers(service); count != 0 {
			t.Fatalf("registered %d peers after Close", count)
		}
	})
}

func TestServiceNotifiesBeforeDestroyingVirtualConnections(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		active := make(chan uint64, 1)
		backend.newTip = func(peerID uint64, _ *qkctypes.RootBlockHeader) error {
			active <- peerID
			return nil
		}
		notified := make(chan uint64, 1)
		backend.peerClosed = func(peerID uint64) { notified <- peerID }
		destroying := make(chan uint64, 1)
		destroyCtx, release := context.WithCancel(t.Context())
		defer release()
		backend.destroyVirtualConn = func(peerID uint64) error {
			destroying <- peerID
			<-destroyCtx.Done()
			return nil
		}
		remote, done := startServicePeer(t, service, enode.ID{31: 2})
		replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
		peerID := await(t, active)
		remote.Close()
		if got := await(t, destroying); got != peerID {
			t.Fatalf("destroying peer %d, want %d", got, peerID)
		}
		select {
		case got := <-notified:
			if got != peerID {
				t.Fatalf("closed peer %d, want %d", got, peerID)
			}
		default:
			t.Fatal("peer notification waited for virtual connection destruction")
		}
		if countServicePeers(service) != 1 {
			t.Fatal("peer ID released before virtual connections were destroyed")
		}
		release()
		if err := await(t, done); !errors.Is(err, io.EOF) {
			t.Fatalf("closed peer returned %v, want EOF", err)
		}
		if countServicePeers(service) != 0 {
			t.Fatal("peer ID retained after cleanup")
		}
	})
}

func TestServiceVirtualConnACKWait(t *testing.T) {
	for _, operation := range []string{"create", "destroy"} {
		for _, finish := range []string{"ack", "close"} {
			t.Run(operation+"/"+finish, func(t *testing.T) {
				synctest.Test(t, func(t *testing.T) {
					service, backend := newTestService(t)
					active := make(chan uint64, 2)
					backend.newTip = func(peerID uint64, _ *qkctypes.RootBlockHeader) error {
						active <- peerID
						return nil
					}
					waiting := make(chan struct{})
					release := make(chan struct{})
					result := make(chan error, 1)
					waitForACK := func(_ uint64) error {
						select {
						case <-waiting:
							return nil // Subsequent connections receive their ACK immediately.
						default:
							close(waiting)
						}
						if _, deadline := backend.ctx.Deadline(); deadline {
							t.Error("virtual connection RPC has a deadline")
						}
						var err error
						select {
						case <-release:
						case <-backend.ctx.Done():
							err = backend.ctx.Err()
						}
						result <- err
						return err
					}
					if operation == "create" {
						backend.createVirtualConn = waitForACK
					} else {
						backend.destroyVirtualConn = waitForACK
					}
					id := enode.ID{31: 2}
					remote, done := startServicePeer(t, service, id)
					replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
					if operation == "destroy" {
						await(t, active)
						remote.Close()
					}
					await(t, waiting)
					time.Sleep(time.Minute)
					select {
					case err := <-result:
						t.Fatalf("ACK wait ended before acknowledgment: %v", err)
					default:
					}
					if countServicePeers(service) != 1 {
						t.Fatal("peer ID released while waiting for ACK")
					}
					if operation == "destroy" {
						require.Nil(t, service.peerInfo(id), "closed peer is still awaiting its destroy ACK")
					}
					if finish == "close" {
						backend.cancel()
						if err := service.Close(); err != nil {
							t.Fatal(err)
						}
						if err := await(t, result); !errors.Is(err, context.Canceled) {
							t.Fatalf("ACK wait after Close: %v", err)
						}
						return
					}
					close(release)
					if err := await(t, result); err != nil {
						t.Fatal(err)
					}
					if operation == "create" {
						if got := await(t, active); got != 2 {
							t.Fatalf("admitted peer %d, want 2", got)
						}
						remote.Close()
					}
					if err := await(t, done); !errors.Is(err, io.EOF) {
						t.Fatalf("peer cleanup returned %v, want EOF", err)
					}
					if countServicePeers(service) != 0 {
						t.Fatal("peer ID retained after cleanup")
					}
					reconnected, _ := startServicePeer(t, service, id)
					replyServiceHello(t, reconnected, readServiceHello(t, reconnected), new(qkctypes.RootBlockHeader))
					if got := await(t, active); got != 2 {
						t.Fatalf("reconnected peer %d, want 2", got)
					}
				})
			})
		}
	}
}

func TestServiceCloseWaitsForDisconnectedPeerHandlers(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		service, backend := newTestService(t)
		entered := make(chan struct{})
		notified := make(chan uint64, 1)
		backend.peerClosed = func(peerID uint64) { notified <- peerID }
		handlerCtx, release := context.WithCancel(t.Context())
		defer release()
		backend.getRootBlocks = func(uint64, []common.Hash) ([]*qkctypes.RootBlock, error) {
			close(entered)
			<-handlerCtx.Done()
			return nil, nil
		}

		id := enode.ID{31: 2}
		remote, peerDone := startServicePeer(t, service, id)
		replyServiceHello(t, remote, readServiceHello(t, remote), new(qkctypes.RootBlockHeader))
		sendRaw(t, remote, byte(wire.CommandOpGetRootBlocksRequest), 1, &wire.GetRootBlocksRequest{})
		await(t, entered)
		remote.Close()
		// The reader is in the handler, so detect the disconnect on a write.
		if _, err := service.SendGetRootBlocks(t.Context(), 2, nil); !errors.Is(err, conn.ErrConnectionClosed) {
			t.Fatalf("send after disconnect: %v, want connection closed", err)
		}
		synctest.Wait()

		select {
		case <-notified:
			t.Fatal("backend notified before handlers drained")
		default:
		}
		if _, err := service.peerForSend(2); err == nil {
			t.Fatal("disconnected peer is still available for sends")
		}
		// A distinct geth peer with the same cluster peer ID must wait for drain.
		conflictingID := enode.ID{0: 1, 31: 2}
		conflicting, rejected := startServicePeer(t, service, conflictingID)
		replyServiceHello(t, conflicting, readServiceHello(t, conflicting), new(qkctypes.RootBlockHeader))
		synctest.Wait()
		select {
		case err := <-rejected:
			if err == nil || err.Error() != "cluster peer ID 0x2 already in use" {
				t.Fatalf("colliding peer returned %v", err)
			}
		default:
			t.Fatal("cluster peer ID was reused while the old handler was running")
		}

		closed := make(chan error, 2)
		for range 2 {
			go func() { closed <- service.Close() }()
		}
		synctest.Wait()
		select {
		case err := <-closed:
			t.Fatalf("Close returned while a handler was running: %v", err)
		default:
		}
		release()
		for range 2 {
			if err := await(t, closed); err != nil {
				t.Fatal(err)
			}
		}
		if err := await(t, peerDone); !errors.Is(err, io.EOF) {
			t.Fatalf("disconnected peer returned %v, want EOF", err)
		}
		select {
		case peerID := <-notified:
			if peerID != 2 {
				t.Fatalf("closed peer ID %d, want 2", peerID)
			}
		default:
			t.Fatal("drained peer did not notify backend")
		}
	})
}

func TestServiceDiscoveryOverGeth(t *testing.T) {
	t.Run("discv5", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		bootstrap, err := node.New(&node.Config{
			Name: "qkc-bootstrap",
			P2P: p2p.Config{
				DiscAddr: "127.0.0.1:0", NoDial: true,
				DiscoveryV5: true,
			},
		})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { bootstrap.Close() })
		if err := bootstrap.Start(); err != nil {
			t.Fatal(err)
		}
		seed := bootstrap.Server().Self()
		if seed.UDP() == 0 || seed.TCP() != 0 {
			t.Fatalf("bootstrap must advertise only a UDP endpoint: %v", seed)
		}

		type announcement struct {
			source uint64
			tip    *qkctypes.RootBlockHeader
		}
		tips := [2]chan announcement{make(chan announcement, 2), make(chan announcement, 2)}
		headers := [2]*qkctypes.RootBlockHeader{{Number: 1}, {Number: 2}}
		want := qkctypes.NewRootBlockWithHeader(&qkctypes.RootBlockHeader{Number: 7})
		var stacks [2]*node.Node
		var services [2]*Service
		for index := range stacks {
			// TCP and UDP have different available port ranges on Windows.
			network := p2p.Config{
				ListenAddr: "127.0.0.1:0", DiscAddr: "127.0.0.1:0", MaxPeers: 2,
				DiscoveryV5: true, BootstrapNodesV5: []*enode.Node{seed},
				// Avoid simultaneous outbound connections being rejected as duplicates.
				NoDial: index == 0,
			}
			stack, err := node.New(&node.Config{Name: fmt.Sprint("qkc-discovery-", index), P2P: network})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { stack.Close() })
			backend := &serviceTestBackend{
				newTip: func(source uint64, tip *qkctypes.RootBlockHeader) error {
					select {
					case tips[index] <- announcement{source: source, tip: tip}:
						return nil
					case <-ctx.Done():
						return ctx.Err()
					}
				},
				getRootBlocks: func(_ uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
					if len(hashes) != 1 || hashes[0] != want.Hash() {
						return nil, fmt.Errorf("unexpected block hashes %v", hashes)
					}
					return []*qkctypes.RootBlock{want}, nil
				},
			}
			backend.ready.Store(true)
			backend.tip.Store(headers[index])
			service, err := NewService(ServiceConfig{NetworkID: 42, GenesisHash: common.Hash{1}}, backend)
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { service.Close() })
			stack.RegisterProtocols(service.Protocols())
			if err := stack.Start(); err != nil {
				t.Fatal(err)
			}
			stacks[index], services[index] = stack, service
		}
		// Ask the bootstrap for node 0's distance until it has validated the node.
		// Geth's dialer can then find it in node 1's table on any random lookup.
		firstID := stacks[0].Server().Self().ID()
		ticker := time.NewTicker(100 * time.Millisecond)
		defer ticker.Stop()
		for stacks[1].Server().DiscoveryV5().ResolveNodeId(firstID) == nil {
			select {
			case <-ticker.C:
			case <-ctx.Done():
				t.Fatalf("node 1 did not discover node 0 through bootstrap: %v", ctx.Err())
			}
		}

		receiveTip := func(index int) announcement {
			select {
			case tip := <-tips[index]:
				return tip
			case <-ctx.Done():
				t.Fatalf("node %d did not receive a tip through discovered peer: %v", index, ctx.Err())
				return announcement{}
			}
		}
		var peerIDs [2]uint64
		for index, service := range services {
			hello := receiveTip(index)
			remote := stacks[1-index].Server().Self()
			peer, err := service.peerForSend(hello.source)
			if err != nil {
				t.Fatal(err)
			}
			if peer.ID() != remote.ID() || hello.tip.Hash() != headers[1-index].Hash() {
				t.Fatalf("node %d admitted an unexpected peer or HELLO tip", index)
			}
			peerIDs[index] = hello.source
			blocks, err := service.SendGetRootBlocks(ctx, hello.source, []common.Hash{want.Hash()})
			if err != nil {
				t.Fatal(err)
			}
			if len(blocks) != 1 || blocks[0].Hash() != want.Hash() {
				t.Fatalf("node %d received unexpected root blocks: %v", index, blocks)
			}
		}
		announced := &qkctypes.RootBlockHeader{Number: 20}
		announced.TotalDifficulty.SetUint64(20)
		if err := services[0].BroadcastNewTip(announced); err != nil {
			t.Fatal(err)
		}
		if got := receiveTip(1); got.source != peerIDs[1] || got.tip.Hash() != announced.Hash() {
			t.Fatalf("unexpected broadcast from discovered peer: %+v", got)
		}
		admin := stacks[1].Attach()
		defer admin.Close()
		var peers []p2p.PeerInfo
		require.NoError(t, admin.CallContext(ctx, &peers, "admin_peers"))
		require.Len(t, peers, 1)
		info, _ := peers[0].Protocols["qkc"].(map[string]any)
		require.Contains(t, info, "status")
		require.Equal(t, announced.Hash().Hex(), info["tipHash"])
	})
}

func TestServiceRootRPCOverGeth(t *testing.T) {
	ready := [2]chan uint64{make(chan uint64, 1), make(chan uint64, 1)}
	requests := make(chan uint64, 1)
	want := qkctypes.NewRootBlockWithHeader(&qkctypes.RootBlockHeader{Number: 7})
	var services [2]*Service
	var firstNode *enode.Node
	pendingHash := common.Hash{42}
	handlerEntered := make(chan struct{})
	handlerCtx, release := context.WithCancel(t.Context())
	defer release()
	for index := range 2 {
		network := p2p.Config{ListenAddr: "127.0.0.1:0", MaxPeers: 2, NoDiscovery: true}
		if index == 1 {
			network.StaticNodes = []*enode.Node{firstNode}
		}
		stack, err := node.New(&node.Config{Name: fmt.Sprint("qkc-peer-", index), P2P: network})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stack.Close() })

		backend := &serviceTestBackend{
			newTip: func(source uint64, _ *qkctypes.RootBlockHeader) error {
				ready[index] <- source
				return nil
			},
			getRootBlocks: func(source uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
				if len(hashes) == 1 && hashes[0] == pendingHash {
					close(handlerEntered)
					<-handlerCtx.Done()
					return nil, nil
				}
				if len(hashes) != 1 || hashes[0] != want.Hash() {
					return nil, fmt.Errorf("unexpected block hashes %v", hashes)
				}
				requests <- source
				return []*qkctypes.RootBlock{want}, nil
			},
		}
		backend.ready.Store(true)
		backend.tip.Store(want.Header())
		service, err := NewService(ServiceConfig{
			NetworkID:   42,
			GenesisHash: common.Hash{1},
		}, backend)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { service.Close() })
		stack.RegisterProtocols(service.Protocols())
		if err := stack.Start(); err != nil {
			t.Fatal(err)
		}
		services[index] = service
		if index == 0 {
			firstNode = stack.Server().Self()
		}
	}
	target := await(t, ready[0])
	remoteSource := await(t, ready[1])
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	got, err := services[0].SendGetRootBlocks(ctx, target, []common.Hash{want.Hash()})
	if err != nil {
		t.Fatal(err)
	}
	if len(got) != 1 || got[0].Hash() != want.Hash() {
		t.Fatalf("root block response = %v, want %s", got, want.Hash())
	}
	if await(t, requests) != remoteSource {
		t.Fatal("root block handler received a different source than the HELLO callback")
	}

	pending := make(chan error, 1)
	go func() {
		_, err := services[0].SendGetRootBlocks(t.Context(), target, []common.Hash{pendingHash})
		pending <- err
	}()
	await(t, handlerEntered)
	closed := make(chan error, 1)
	go func() { closed <- services[1].Close() }()
	// geth must disconnect the remote peer while the local handler is still running.
	if err := await(t, pending); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("pending RPC returned %v, want connection closed", err)
	}
	select {
	case err := <-closed:
		t.Fatalf("Close returned while the backend handler was running: %v", err)
	default:
	}
	release()
	if err := await(t, closed); err != nil {
		t.Fatal(err)
	}
}
