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
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/qkc"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

type receivedFrame struct {
	chainID *big.Int
	frame   *wire.ClusterFrame
}

func (r receivedFrame) check(t *testing.T, peerID uint64, frame *wire.P2PFrame) {
	t.Helper()
	if r.frame.ClusterPeerID != peerID || r.chainID.Cmp(frame.ChainID) != 0 ||
		r.frame.Opcode != frame.Opcode || r.frame.RPCID != frame.RPCID || !bytes.Equal(r.frame.Payload, frame.Payload) {
		t.Fatalf("received chain %s frame %+v, want peer %d frame %+v", r.chainID, r.frame, peerID, frame)
	}
}

type peerTestHandler struct {
	testutil.PeerHandlerAdapter
	forwardToSlave func(*big.Int, *wire.ClusterFrame) error
	newTip         func(uint64, *qkctypes.RootBlockHeader) error
	getRootHeaders func(uint64, common.Hash, *big.Int, uint32, uint32, bool) (*qkcnet.RootHeadersResult, error)
	getRootBlocks  func(uint64, []common.Hash) ([]*qkctypes.RootBlock, error)
}

func (handler *peerTestHandler) ForwardToSlave(chainID *big.Int, frame *wire.ClusterFrame) error {
	if handler.forwardToSlave == nil {
		return handler.PeerHandlerAdapter.ForwardToSlave(chainID, frame)
	}
	return handler.forwardToSlave(chainID, frame)
}

func (handler *peerTestHandler) HandleNewTip(peerID uint64, tip *qkctypes.RootBlockHeader) error {
	if handler.newTip == nil {
		return handler.PeerHandlerAdapter.HandleNewTip(peerID, tip)
	}
	return handler.newTip(peerID, tip)
}

func (handler *peerTestHandler) GetRootHeaders(peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	if handler.getRootHeaders == nil {
		return handler.PeerHandlerAdapter.GetRootHeaders(peerID, hash, height, limit, skip, reverse)
	}
	return handler.getRootHeaders(peerID, hash, height, limit, skip, reverse)
}

func (handler *peerTestHandler) GetRootBlocks(peerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	if handler.getRootBlocks == nil {
		return handler.PeerHandlerAdapter.GetRootBlocks(peerID, hashes)
	}
	return handler.getRootBlocks(peerID, hashes)
}

func await[T any](t *testing.T, ch <-chan T) T {
	t.Helper()
	select {
	case result := <-ch:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("timed out waiting for result")
		var zero T
		return zero
	}
}

func testPeerConfig(rw *p2p.MsgPipeRW, id uint64) PeerConnConfig {
	return PeerConnConfig{
		Remote:        p2p.NewPeerPipe(enode.ID{31: byte(id)}, "test", nil, rw),
		ReadWriter:    rw,
		ClusterPeerID: id,
		Handler:       &peerTestHandler{},
	}
}

func TestPeerConnQueuedFramesPreserveOrder(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, remote := rawPeer(t)
		peer.Start()
		peer.Start()
		for index := range 8 {
			frame := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: uint64(index + 1), Payload: []byte{byte(index)}}
			if err := peer.EnqueueFrame(frame); err != nil {
				t.Fatal(err)
			}
		}
		transport := &Transport{rw: remote}
		for index := range 8 {
			value, err := transport.ReadFrame()
			if err != nil {
				t.Fatal(err)
			}
			frame := value.(*wire.P2PFrame)
			if frame.ChainID.Cmp(big.NewInt(3)) != 0 || frame.Opcode != byte(wire.CommandOpGetShardHeadersResponse) || frame.RPCID != uint64(index+1) || !bytes.Equal(frame.Payload, []byte{byte(index)}) {
				t.Fatalf("altered or reordered frame: %+v", frame)
			}
		}
		synctest.Wait()
		peer.sendMu.Lock()
		remaining := peer.sendBytes + peer.sendCount
		peer.sendMu.Unlock()
		if remaining != 0 {
			t.Fatal("sent frames still consume queue capacity")
		}
	})
}

func TestPeerConnCloseBeforeStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, _ := rawPeer(t)
		peer.Close()
		peer.WaitHandlers()
		peer.Start()
		peer.Start()
		peer.WaitHandlers()
		if !peer.IsClosed() {
			t.Fatal("closed peer restarted")
		}
	})
}

func TestPeerConnConcurrentStartAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, _ := rawPeer(t)
		var tasks sync.WaitGroup
		for range 8 {
			tasks.Go(peer.Start)
			tasks.Go(func() {
				peer.Close()
				peer.WaitHandlers()
			})
		}
		tasks.Wait()
		peer.WaitHandlers()
	})
}

func TestPeerConnQueueLimitsDisconnectPeer(t *testing.T) {
	for _, limit := range []string{"frames", "bytes"} {
		t.Run(limit, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				peer, _ := rawPeer(t)
				peer.Start()
				frame := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTransactions)}
				count := maxQueuedPeerFrames
				if limit == "bytes" {
					// Allow one maximum-size response per shard during an eight-shard sync.
					frame.Opcode = byte(wire.CommandOpGetShardBlocksResponse)
					frame.Payload = make([]byte, wire.MaxP2PPayloadLen)
					count = 8
				}
				for i := range count {
					if err := peer.EnqueueFrame(frame); err != nil {
						t.Fatalf("enqueue frame %d: %v", i+1, err)
					}
				}
				synctest.Wait()
				if limit == "bytes" {
					// Fill the remaining 8 MiB while the first response is still in flight.
					broadcast := &wire.P2PFrame{
						ChainID: big.NewInt(3),
						Opcode:  byte(wire.CommandOpNewTransactions),
						Payload: frame.Payload[:8*1024*1024-wire.P2PFrameHeaderSize],
					}
					if err := peer.EnqueueFrame(broadcast); err != nil {
						t.Fatalf("broadcast at byte limit: %v", err)
					}
					frame = &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTip)}
				}
				if err := peer.EnqueueFrame(frame); !errors.Is(err, errPeerQueueFull) {
					t.Fatalf("overflow returned %v", err)
				}
				if !peer.IsClosed() {
					t.Fatal("overflow did not close peer")
				}
				peer.WaitHandlers()
				if peer.sendBytes != 0 || peer.sendCount != 0 || len(peer.sendQueue) != 0 {
					t.Fatal("closed peer retained queued frames")
				}
			})
		})
	}
}

func TestPeerConnQueueRejectsInvalidAndInactiveFrames(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, _ := rawPeer(t)
		frame := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTransactions)}
		if err := peer.EnqueueFrame(frame); err == nil {
			t.Fatal("unstarted peer accepted frame")
		}
		peer.Start()
		for _, invalid := range []*wire.P2PFrame{nil, {}, {ChainID: big.NewInt(-1)}, {ChainID: new(big.Int).Lsh(big.NewInt(1), 256)}, {ChainID: big.NewInt(3), Payload: make([]byte, wire.MaxP2PPayloadLen+1)}} {
			if err := peer.EnqueueFrame(invalid); !errors.Is(err, wire.ErrInvalidFrame) {
				t.Fatalf("invalid frame returned %v", err)
			}
		}
		if !peer.IsActive() {
			t.Fatal("invalid local input closed peer")
		}
		if err := peer.EnqueueFrame(&wire.P2PFrame{ChainID: big.NewInt(3), Payload: make([]byte, wire.MaxP2PPayloadLen)}); err != nil {
			t.Fatalf("maximum-size protocol frame rejected: %v", err)
		}
		peer.Close()
		peer.WaitHandlers()
		if err := peer.EnqueueFrame(frame); err == nil {
			t.Fatal("closed peer accepted frame")
		}
	})
}

func newTestPeer(t *testing.T, cfg PeerConnConfig) *PeerConn {
	t.Helper()
	peer, err := NewPeerConn(cfg)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		peer.Close()
		peer.WaitHandlers()
	})
	return peer
}

func checkChainSlots(t *testing.T, peer *PeerConn, want int) {
	t.Helper()
	peer.inflightMu.Lock()
	got := len(peer.chainSlots)
	peer.inflightMu.Unlock()
	if got != want {
		t.Fatalf("busy chain slots = %d, want %d", got, want)
	}
}

func rawPeer(t *testing.T) (*PeerConn, *p2p.MsgPipeRW) {
	t.Helper()
	local, remote := p2p.MsgPipe()
	t.Cleanup(func() { remote.Close() })
	cfg := testPeerConfig(local, 3)
	cfg.Handler.(*peerTestHandler).forwardToSlave = func(_ *big.Int, frame *wire.ClusterFrame) error {
		return fmt.Errorf("forwarded unexpected opcode 0x%x", frame.Opcode)
	}
	return newTestPeer(t, cfg), remote
}

func sendRaw(test *testing.T, remote p2p.MsgWriter, opcode byte, rpcID uint64, message wire.SSZMessage) {
	sendRawToChain(test, remote, wire.RootChainID(), opcode, rpcID, message)
}

func sendRawToChain(test *testing.T, remote p2p.MsgWriter, chainID *big.Int, opcode byte, rpcID uint64, message wire.SSZMessage) {
	test.Helper()
	payload, err := message.MarshalSSZ()
	if err != nil {
		test.Fatal(err)
	}
	data, err := wire.EncodeP2PFrame(&wire.P2PFrame{ChainID: chainID, Opcode: opcode, RPCID: rpcID, Payload: payload})
	if err != nil {
		test.Fatal(err)
	}
	if err := remote.WriteMsg(p2p.Msg{Code: frameCode, Size: uint32(len(data)), Payload: bytes.NewReader(data)}); err != nil {
		test.Fatal(err)
	}
}

func TestPeerConnConstructionAndIdentity(t *testing.T) {
	local, remote := p2p.MsgPipe()
	defer remote.Close()
	cfg := testPeerConfig(local, 42)
	peer := newTestPeer(t, cfg)
	if peer.ID() != cfg.Remote.ID() || peer.ClusterPeerID() != cfg.ClusterPeerID {
		t.Fatal("incorrect peer identity")
	}
	frame := &wire.P2PFrame{ChainID: wire.RootChainID()}
	if err := peer.WriteFrame(frame); !errors.Is(err, conn.ErrNotActive) {
		t.Fatal("send before Start:", err)
	}
	for _, test := range []struct {
		name string
		edit func(*PeerConnConfig)
	}{
		{"remote", func(cfg *PeerConnConfig) { cfg.Remote = nil }},
		{"writer", func(cfg *PeerConnConfig) { cfg.ReadWriter = nil }},
		{"reserved ID", func(cfg *PeerConnConfig) { cfg.ClusterPeerID = 0 }},
		{"handler", func(cfg *PeerConnConfig) { cfg.Handler = nil }},
	} {
		t.Run(test.name, func(t *testing.T) {
			invalid := cfg
			test.edit(&invalid)
			if _, err := NewPeerConn(invalid); err == nil {
				t.Fatal("accepted invalid config")
			}
		})
	}
	peer.Close()
	peer.Start()
	if err := peer.WriteFrame(frame); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal("send after Close:", err)
	}
}

func TestPeerIngressRootAndShards(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, remote := p2p.MsgPipe()
		defer remote.Close()
		cfg := testPeerConfig(local, 1)
		entered, release := make(chan struct{}), make(chan struct{})
		cfg.Handler.(*peerTestHandler).getRootBlocks = func(uint64, []common.Hash) ([]*qkctypes.RootBlock, error) {
			close(entered)
			<-release
			return nil, nil
		}
		tips := make(chan struct{}, 2)
		cfg.Handler.(*peerTestHandler).newTip = func(uint64, *qkctypes.RootBlockHeader) error {
			tips <- struct{}{}
			return nil
		}
		forwarded := make(chan receivedFrame, 1)
		cfg.Handler.(*peerTestHandler).forwardToSlave = func(id *big.Int, f *wire.ClusterFrame) error {
			forwarded <- receivedFrame{id, f}
			return nil
		}
		peer := newTestPeer(t, cfg)
		peer.Start()
		transport := &Transport{rw: remote}

		// Keep the root handler and all eight shards busy at the same time.
		sendRaw(t, remote, byte(wire.CommandOpGetRootBlocksRequest), 1, &wire.GetRootBlocksRequest{})
		await(t, entered)
		for i := int64(1); i <= 8; i++ {
			frame := &wire.P2PFrame{ChainID: big.NewInt(i), Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: 1}
			if err := transport.WriteFrame(frame); err != nil {
				t.Fatal(err)
			}
			await(t, forwarded).check(t, 1, frame)
		}

		// A second root message waits through both the handler and reply write.
		header, err := new(qkctypes.RootBlockHeader).MarshalSSZ()
		if err != nil {
			t.Fatal(err)
		}
		tip := &wire.NewTipCommand{RootTip: header}
		sendRaw(t, remote, byte(wire.CommandOpNewTip), 0, tip)
		peer.shardMessageHandled(wire.RootChainID())
		peer.shardMessageHandled(big.NewInt(1))
		synctest.Wait()
		time.Sleep(shardSlotTimeout)
		synctest.Wait()
		if peer.IsClosed() {
			t.Error("waiting for a local root handler started a shard slot timeout")
		}
		if len(tips) != 0 {
			t.Fatal("root tip ran while root handler was busy")
		}
		close(release)
		synctest.Wait()
		if len(tips) != 0 {
			t.Fatal("root tip ran before the previous reply was written")
		}
		if reply, err := transport.ReadFrame(); err != nil || reply.GetOpcode() != byte(wire.CommandOpGetRootBlocksResponse) {
			t.Fatalf("root reply: %v, %v", reply, err)
		}
		await(t, tips)
		sendRaw(t, remote, byte(wire.CommandOpNewTip), 0, tip)
		await(t, tips)
	})
}

func TestPeerIngressBusyShard(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, remote := p2p.MsgPipe()
		defer remote.Close()
		cfg := testPeerConfig(local, 1)
		forwarded := make(chan receivedFrame, 3)
		cfg.Handler.(*peerTestHandler).forwardToSlave = func(id *big.Int, f *wire.ClusterFrame) error {
			forwarded <- receivedFrame{id, f}
			return nil
		}
		peer := newTestPeer(t, cfg)
		peer.Start()
		transport := &Transport{rw: remote}
		a := &wire.P2PFrame{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: 1}
		b := &wire.P2PFrame{ChainID: big.NewInt(2), Opcode: byte(wire.CommandOpNewTip)}
		next := &wire.P2PFrame{ChainID: a.ChainID, Opcode: byte(wire.CommandOpNewTransactions)}
		for _, frame := range []*wire.P2PFrame{a, b} {
			if err := transport.WriteFrame(frame); err != nil {
				t.Fatal(err)
			}
			await(t, forwarded).check(t, 1, frame)
		}
		if err := transport.WriteFrame(next); err != nil {
			t.Fatal(err)
		}
		// MsgPipe writes complete only when the reader consumes the payload.
		written := make(chan error, 1)
		go func() { written <- transport.WriteFrame(b) }()
		peer.shardMessageHandled(b.ChainID)

		// 1. Neither a broadcast ACK nor a local request with the same RPC ID
		// can complete the inbound request. A reply must match all three fields.
		peer.shardMessageHandled(a.ChainID)
		for _, frame := range []*wire.P2PFrame{
			a,
			{ChainID: b.ChainID, Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: 1},
			{ChainID: a.ChainID, Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: 1},
			{ChainID: a.ChainID, Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: 2},
		} {
			if err := peer.EnqueueFrame(frame); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if len(forwarded) != 0 || len(written) != 0 {
			t.Fatal("an ACK or unrelated frame released the busy shard")
		}

		// 2. The matching reply releases the slot on enqueue, even while
		// the writer is blocked on the first frame and nothing has been read.
		reply := &wire.P2PFrame{ChainID: a.ChainID, Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: 1}
		if err := peer.EnqueueFrame(reply); err != nil {
			t.Fatal(err)
		}
		await(t, forwarded).check(t, 1, next)
		if err := await(t, written); err != nil {
			t.Fatal(err)
		}
		await(t, forwarded).check(t, 1, b)

		// 3. A duplicate reply cannot release the next broadcast. Closing
		// wakes the reader without forwarding the blocked frame.
		if err := peer.EnqueueFrame(reply); err != nil {
			t.Fatal(err)
		}
		if err := transport.WriteFrame(next); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		checkChainSlots(t, peer, 2)
		peer.Close()
		checkChainSlots(t, peer, 0)
		peer.WaitHandlers()
		if len(forwarded) != 0 {
			t.Fatal("closed peer forwarded the blocked frame")
		}
	})
}

func TestPeerRejectInvalidShardOpcode(t *testing.T) {
	for _, opcode := range []wire.CommandOp{
		wire.CommandOpGetRootHeadersRequest,
		wire.CommandOpGetRootHeadersResponse,
		wire.CommandOpGetRootBlocksRequest,
		wire.CommandOpGetRootBlocksResponse,
		wire.CommandOpHello,
		wire.CommandOp(0x7f),
	} {
		t.Run(fmt.Sprintf("opcode_%x", opcode), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				local, remote := p2p.MsgPipe()
				defer remote.Close()
				cfg := testPeerConfig(local, 1)
				cfg.Handler.(*peerTestHandler).forwardToSlave = func(*big.Int, *wire.ClusterFrame) error {
					t.Error("invalid shard opcode forwarded to slave")
					return nil
				}
				peer := newTestPeer(t, cfg)
				peer.Start()
				transport := &Transport{rw: remote}
				if err := transport.WriteFrame(&wire.P2PFrame{ChainID: big.NewInt(100001), Opcode: byte(opcode), RPCID: 1}); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if !peer.IsClosed() {
					t.Fatal("invalid shard opcode did not close peer")
				}
				checkChainSlots(t, peer, 0)
			})
		})
	}
}

func TestPeerShardResponses(t *testing.T) {
	for _, tc := range []struct {
		name      string
		chain, id int64
		opcode    wire.CommandOp
	}{
		{"replay", 1, 1, wire.CommandOpGetShardHeadersResponse},
		{"wrong chain", 3, 1, wire.CommandOpGetShardHeadersResponse},
		{"wrong opcode", 1, 1, wire.CommandOpGetShardBlocksResponse},
		{"unsolicited", 1, 3, wire.CommandOpGetShardHeadersResponse},
		{"late replay", 1, 1, wire.CommandOpGetShardHeadersResponse},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				local, remote := p2p.MsgPipe()
				defer remote.Close()
				cfg := testPeerConfig(local, 1)
				forwarded := make(chan receivedFrame, 4)
				cfg.Handler.(*peerTestHandler).forwardToSlave = func(id *big.Int, f *wire.ClusterFrame) error {
					forwarded <- receivedFrame{id, f}
					return nil
				}
				peer := newTestPeer(t, cfg)
				peer.Start()
				transport := &Transport{rw: remote}
				for _, req := range []*wire.P2PFrame{
					{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: 1},
					{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: 2},
					{ChainID: big.NewInt(2), Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: 1},
				} {
					if err := peer.EnqueueFrame(req); err != nil {
						t.Fatal(err)
					}
					if _, err := transport.ReadFrame(); err != nil {
						t.Fatal(err)
					}
				}
				if tc.name == "replay" {
					// Replies do not need a completion, even when returned out of order.
					for _, f := range []*wire.P2PFrame{
						{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: 2},
						{ChainID: big.NewInt(2), Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: 1},
						{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: 1},
					} {
						if err := transport.WriteFrame(f); err != nil {
							t.Fatal(err)
						}
						got := await(t, forwarded)
						got.check(t, 1, f)
					}
				}
				reply := &wire.P2PFrame{ChainID: big.NewInt(tc.chain), Opcode: byte(tc.opcode), RPCID: uint64(tc.id)}
				if tc.name == "late replay" {
					// Only the requesting slave knows whether its caller is still waiting.
					// Master must forward the first matching reply even after SyncTimeout.
					time.Sleep(qkc.SyncTimeout + time.Second)
					if err := transport.WriteFrame(reply); err != nil {
						t.Fatal(err)
					}
					await(t, forwarded).check(t, 1, reply)
					if !peer.IsActive() {
						t.Fatal("a late matching reply closed the peer")
					}
				}
				if err := transport.WriteFrame(reply); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if !peer.IsClosed() || len(forwarded) != 0 {
					t.Fatal("invalid reply was not rejected before forwarding")
				}
				peer.WaitHandlers()
				if len(peer.pendingShardRPCs) != 0 {
					t.Fatal("pending requests retained after disconnect")
				}
			})
		})
	}
}

func TestPeerPendingShardRPCLimit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		peer, remote := rawPeer(t)
		peer.Start()
		transport := &Transport{rw: remote}
		send := func(id uint64) {
			t.Helper()
			req := &wire.P2PFrame{ChainID: big.NewInt(1), Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: id}
			if err := peer.EnqueueFrame(req); err != nil {
				t.Fatal(err)
			}
		}
		// Drain the send queue, but leave every request unanswered.
		for i := range maxPendingShardRPCs {
			send(uint64(i + 1))
			if _, err := transport.ReadFrame(); err != nil {
				t.Fatal(err)
			}
		}
		synctest.Wait()
		if !peer.IsActive() {
			t.Fatal("peer closed before exceeding the pending RPC limit")
		}
		send(maxPendingShardRPCs + 1)
		synctest.Wait()
		if !peer.IsClosed() {
			t.Fatal("peer accepted more unanswered requests than the limit")
		}
		peer.WaitHandlers()
		if len(peer.pendingShardRPCs) != 0 {
			t.Fatal("pending requests retained after disconnect")
		}
	})
}

func TestPeerIngressTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, remote := p2p.MsgPipe()
		defer remote.Close()
		cfg := testPeerConfig(local, 1)
		peer := newTestPeer(t, cfg)
		cfg.Handler.(*peerTestHandler).forwardToSlave = func(chain *big.Int, _ *wire.ClusterFrame) error {
			if chain.Cmp(big.NewInt(1)) == 0 {
				peer.shardMessageHandled(chain) // ACK arrives before forwarding returns.
			}
			return nil
		}
		peer.Start()
		sendRawToChain(t, remote, big.NewInt(1), byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{})
		synctest.Wait()
		// An idle shard with no ACK must not time out the entire peer.
		sendRawToChain(t, remote, big.NewInt(2), byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{})
		synctest.Wait()
		time.Sleep(2 * shardSlotTimeout)
		synctest.Wait()
		if peer.IsClosed() {
			t.Fatal("missing ACK closed peer without a blocked reader")
		}
		// Other shards still make progress. Only another frame on shard 2
		// starts the timeout, measured from when the reader actually blocks.
		sendRawToChain(t, remote, big.NewInt(1), byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{})
		sendRawToChain(t, remote, big.NewInt(2), byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{})
		synctest.Wait()
		time.Sleep(shardSlotTimeout - time.Second)
		synctest.Wait()
		if peer.IsClosed() {
			t.Fatal("reader timed out before the full ACK wait elapsed")
		}
		time.Sleep(time.Second)
		synctest.Wait()
		if !peer.IsClosed() {
			t.Fatal("missing ACK did not close peer")
		}
	})
}

func TestPeerConnForwardsRawFrames(t *testing.T) {
	firstRW, secondRW := p2p.MsgPipe()
	defer firstRW.Close()
	secondCfg := testPeerConfig(secondRW, 2)
	frames := make(chan receivedFrame, 2)
	secondCfg.Handler.(*peerTestHandler).forwardToSlave = func(chainID *big.Int, frame *wire.ClusterFrame) error {
		frames <- receivedFrame{chainID, frame}
		return nil
	}
	second := newTestPeer(t, secondCfg)
	second.Start()
	transport := &Transport{rw: firstRW}

	for _, frame := range []*wire.P2PFrame{
		{ChainID: new(big.Int).Lsh(big.NewInt(1), 200), Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: 19, Payload: []byte{0xff, 0x00}},
		{ChainID: big.NewInt(4), Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: 1, Payload: []byte{0xff}},
		{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTip), Payload: []byte{0xff}},
		{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTransactions), Payload: []byte{0xff}},
	} {
		if err := transport.WriteFrame(frame); err != nil {
			t.Fatal(err)
		}
		received := await(t, frames)
		received.check(t, second.ClusterPeerID(), frame)
		if frame.RPCID == 0 {
			second.shardMessageHandled(frame.ChainID)
		}
	}
}

func TestPeerConnRejectsUnregisteredForwardedOpcode(t *testing.T) {
	for _, entry := range []struct {
		name   string
		opcode byte
	}{
		{"unknown", 0x42},
		{"hello after handshake", byte(wire.CommandOpHello)},
		{"internal cluster opcode", byte(wire.ClusterOpPing)},
		{"internal completion", byte(wire.ClusterOpPeerMessageHandledCommand)},
	} {
		t.Run(entry.name, func(t *testing.T) {
			local, remote := p2p.MsgPipe()
			defer remote.Close()
			cfg := testPeerConfig(local, 42)
			forwarded := make(chan *wire.ClusterFrame, 1)
			cfg.Handler.(*peerTestHandler).forwardToSlave = func(_ *big.Int, frame *wire.ClusterFrame) error {
				forwarded <- frame
				return errors.New("unexpected forwarding")
			}
			peer := newTestPeer(t, cfg)
			peer.Start()

			frame := &wire.P2PFrame{ChainID: big.NewInt(3), Opcode: entry.opcode}
			if err := (&Transport{rw: remote}).WriteFrame(frame); err != nil {
				t.Fatal(err)
			}
			await(t, peer.WaitUntilClosed())
			select {
			case frame := <-forwarded:
				t.Fatalf("forwarded unregistered opcode %#x", frame.Opcode)
			default:
			}
		})
	}
}

func TestPeerConnForwarderErrorClosesConnection(t *testing.T) {
	firstRW, secondRW := p2p.MsgPipe()
	defer firstRW.Close()
	first := newTestPeer(t, testPeerConfig(firstRW, 1))
	secondCfg := testPeerConfig(secondRW, 2)
	called := make(chan struct{}, 1)
	secondCfg.Handler.(*peerTestHandler).forwardToSlave = func(*big.Int, *wire.ClusterFrame) error {
		called <- struct{}{}
		return errors.New("forwarding failed")
	}
	second := newTestPeer(t, secondCfg)
	first.Start()
	second.Start()

	if err := first.WriteFrame(&wire.P2PFrame{ChainID: big.NewInt(3), Opcode: byte(wire.CommandOpNewTip)}); err != nil {
		t.Fatal(err)
	}
	await(t, called)
	await(t, second.WaitUntilClosed())
	await(t, first.WaitUntilClosed())
}

func TestPeerConnRejectsOversizedFrame(t *testing.T) {
	local, remote := p2p.MsgPipe()
	defer remote.Close()
	cfg := testPeerConfig(local, 42)
	frames := make(chan *wire.ClusterFrame, 1)
	cfg.Handler.(*peerTestHandler).forwardToSlave = func(_ *big.Int, frame *wire.ClusterFrame) error {
		frames <- frame
		return nil
	}
	peer := newTestPeer(t, cfg)
	peer.Start()
	payload := make([]byte, wire.MaxP2PFrameSize+1)
	if err := remote.WriteMsg(p2p.Msg{Code: frameCode, Size: uint32(len(payload)), Payload: bytes.NewReader(payload)}); err != nil {
		t.Fatal(err)
	}
	await(t, peer.WaitUntilClosed())
	select {
	case frame := <-frames:
		t.Fatalf("unexpected forwarded frame %+v", frame)
	default:
	}
}

func TestPeerRootRPC(t *testing.T) {
	first, remote := rawPeer(t)
	header := &qkctypes.RootBlockHeader{Number: 20}
	block := qkctypes.NewRootBlockWithHeader(header)
	height := new(big.Int).Lsh(big.NewInt(1), 200)
	hash := common.Hash{1}
	cfg := testPeerConfig(remote, 2)
	cfg.Handler = &peerTestHandler{
		getRootHeaders: func(peerID uint64, originHash common.Hash, originHeight *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
			validOrigin := originHeight == nil && originHash == hash && reverse
			if originHeight != nil {
				validOrigin = originHeight.Cmp(height) == 0 && originHash == (common.Hash{}) && !reverse
			}
			if peerID != 2 || !validOrigin || limit != 3 || skip != 4 {
				return nil, errors.New("incorrect decoded root headers request")
			}
			return &qkcnet.RootHeadersResult{RootTip: header, Headers: []*qkctypes.RootBlockHeader{header}}, nil
		},
		getRootBlocks: func(peerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
			if peerID != 2 || len(hashes) != 1 || hashes[0] != block.Hash() {
				return nil, errors.New("incorrect decoded root blocks request")
			}
			return []*qkctypes.RootBlock{block}, nil
		},
	}
	second := newTestPeer(t, cfg)
	first.Start()
	second.Start()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	for _, query := range []struct {
		hash    common.Hash
		height  *big.Int
		reverse bool
	}{
		{hash: hash, reverse: true},
		{height: height},
	} {
		result, err := first.SendGetRootHeaders(ctx, query.hash, query.height, 3, 4, query.reverse)
		if err != nil {
			t.Fatal(err)
		}
		if result.RootTip.Hash() != header.Hash() || len(result.Headers) != 1 || result.Headers[0].Hash() != header.Hash() {
			t.Fatal("incorrect decoded root headers")
		}
	}
	blocks, err := first.SendGetRootBlocks(ctx, []common.Hash{block.Hash()})
	if err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].Hash() != block.Hash() {
		t.Fatal("incorrect decoded root blocks")
	}
}

func TestPeerRootCommands(t *testing.T) {
	first, remote := rawPeer(t)
	rootTip := &qkctypes.RootBlockHeader{Number: 21}
	calls := make(chan error, 1)
	cfg := testPeerConfig(remote, 2)
	cfg.Handler = &peerTestHandler{
		newTip: func(peerID uint64, tip *qkctypes.RootBlockHeader) error {
			var err error
			if peerID != 2 || tip.Hash() != rootTip.Hash() {
				err = errors.New("incorrect decoded root tip")
			}
			calls <- err
			return err
		},
	}
	second := newTestPeer(t, cfg)
	first.Start()
	second.Start()
	if err := first.SendNewTip(rootTip); err != nil {
		t.Fatal(err)
	}
	if err := await(t, calls); err != nil {
		t.Fatal(err)
	}
}

func TestPeerShardResponseDoesNotConsumeRootRPC(t *testing.T) {
	local, remote := p2p.MsgPipe()
	defer remote.Close()
	cfg := testPeerConfig(local, 42)
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	cfg.Handler.(*peerTestHandler).getRootBlocks = func(uint64, []common.Hash) ([]*qkctypes.RootBlock, error) {
		close(entered)
		<-release
		return nil, nil
	}
	frames := make(chan receivedFrame, 1)
	cfg.Handler.(*peerTestHandler).forwardToSlave = func(chainID *big.Int, frame *wire.ClusterFrame) error {
		frames <- receivedFrame{chainID, frame}
		return nil
	}
	peer := newTestPeer(t, cfg)
	peer.Start()
	results := make(chan error, 1)
	go func() {
		_, err := peer.SendGetRootHeaders(t.Context(), common.Hash{1}, nil, 1, 0, true)
		results <- err
	}()
	value, err := (&Transport{rw: remote}).ReadFrame()
	if err != nil {
		t.Fatal(err)
	}
	request := value.(*wire.P2PFrame)
	transport := &Transport{rw: remote}
	chain := big.NewInt(3)
	if err := peer.EnqueueFrame(&wire.P2PFrame{ChainID: chain, Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: request.RPCID}); err != nil {
		t.Fatal(err)
	}
	if _, err := transport.ReadFrame(); err != nil {
		t.Fatal(err)
	}
	// Both replies must bypass the busy slot on their own chain.
	sendRaw(t, remote, byte(wire.CommandOpGetRootBlocksRequest), 1, &wire.GetRootBlocksRequest{})
	await(t, entered)
	sendRawToChain(t, remote, chain, byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{})
	await(t, frames)
	frame := &wire.P2PFrame{ChainID: chain, Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: request.RPCID, Payload: []byte{0xff}}
	if err := transport.WriteFrame(frame); err != nil {
		t.Fatal(err)
	}
	received := await(t, frames)
	received.check(t, 42, frame)
	select {
	case err := <-results:
		t.Fatalf("shard response completed root RPC: %v", err)
	default:
	}
	header, err := new(qkctypes.RootBlockHeader).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	sendRaw(t, remote, byte(wire.CommandOpGetRootHeadersResponse), request.RPCID, &wire.GetRootHeadersResponse{RootTip: header})
	if err := await(t, results); err != nil {
		t.Fatal(err)
	}
}

func TestPeerRootOperationsRejectInvalidArguments(t *testing.T) {
	peer, _ := rawPeer(t)
	peer.Start()
	for _, send := range []func() error{
		func() error { return peer.SendNewTip(nil) },
		func() error {
			_, err := peer.SendGetRootHeaders(t.Context(), common.Hash{1}, big.NewInt(1), 1, 0, true)
			return err
		},
		func() error {
			_, err := peer.SendGetRootHeaders(t.Context(), common.Hash{}, big.NewInt(-1), 1, 0, true)
			return err
		},
		func() error {
			_, err := peer.SendGetRootHeaders(t.Context(), common.Hash{}, new(big.Int).Lsh(big.NewInt(1), 256), 1, 0, true)
			return err
		},
	} {
		if err := send(); err == nil || !peer.IsActive() {
			t.Fatalf("invalid argument: error = %v, active = %v", err, peer.IsActive())
		}
	}
}

func TestPeerRootRejectsInvalidTraffic(t *testing.T) {
	header, err := new(qkctypes.RootBlockHeader).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	for _, entry := range []struct {
		name         string
		opcode       wire.CommandOp
		rpcID        uint64
		message      wire.SSZMessage
		handlerCalls int
	}{
		{"unknown opcode", 0x42, 0, nil, 0},
		{"hello after handshake", wire.CommandOpHello, 0, &wire.HelloCommand{}, 0},
		{"shard request on root", wire.CommandOpGetShardHeadersRequest, 1, nil, 0},
		{"malformed SSZ", wire.CommandOpNewTip, 0, nil, 0},
		{"malformed root tip", wire.CommandOpNewTip, 0, &wire.NewTipCommand{RootTip: []byte{0xff}}, 0},
		{"shard tip on root", wire.CommandOpNewTip, 0, &wire.NewTipCommand{RootTip: header, ShardTip: []byte{1}}, 0},
		{"transactions on root", wire.CommandOpNewTransactions, 0, &wire.NewTransactionsCommand{Transactions: []byte{0xc0}}, 0},
		{"invalid origin type", wire.CommandOpGetRootHeadersRequest, 1, &wire.GetRootHeadersRequest{Type: 2}, 0},
		{"invalid direction", wire.CommandOpGetRootHeadersRequest, 1, &wire.GetRootHeadersRequest{Direction: 2}, 0},
		{"nonzero command ID", wire.CommandOpNewTip, 1, &wire.NewTipCommand{RootTip: header}, 0},
		{"zero request ID", wire.CommandOpGetRootHeadersRequest, 0, &wire.GetRootHeadersRequest{}, 0},
		{"business failure", wire.CommandOpNewTip, 0, &wire.NewTipCommand{RootTip: header}, 1},
	} {
		t.Run(entry.name, func(t *testing.T) {
			local, remote := p2p.MsgPipe()
			defer remote.Close()
			calls := make(chan struct{}, 1)
			cfg := testPeerConfig(local, 42)
			cfg.Handler = &peerTestHandler{
				newTip: func(uint64, *qkctypes.RootBlockHeader) error {
					calls <- struct{}{}
					return errors.New("business failure")
				},
				getRootHeaders: func(uint64, common.Hash, *big.Int, uint32, uint32, bool) (*qkcnet.RootHeadersResult, error) {
					calls <- struct{}{}
					return nil, errors.New("business failure")
				},
			}
			forwarded := make(chan struct{}, 1)
			cfg.Handler.(*peerTestHandler).forwardToSlave = func(*big.Int, *wire.ClusterFrame) error {
				forwarded <- struct{}{}
				return errors.New("unexpected root forwarding")
			}
			peer := newTestPeer(t, cfg)
			peer.Start()
			payload := []byte{0xff}
			if entry.message != nil {
				payload, err = entry.message.MarshalSSZ()
				if err != nil {
					t.Fatal(err)
				}
			}
			if err := (&Transport{rw: remote}).WriteFrame(&wire.P2PFrame{
				ChainID: wire.RootChainID(), Opcode: byte(entry.opcode), RPCID: entry.rpcID, Payload: payload,
			}); err != nil {
				t.Fatal(err)
			}
			await(t, peer.WaitUntilClosed())
			peer.WaitHandlers()
			if len(calls) != entry.handlerCalls || len(forwarded) != 0 {
				t.Fatalf("handler calls = %d, want %d; forwarded = %d", len(calls), entry.handlerCalls, len(forwarded))
			}
		})
	}
}

func TestRPCCancellationAndLateResponses(test *testing.T) {
	peer, remote := rawPeer(test)
	peer.Start()
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	result := make(chan error, 1)
	go func() {
		_, err := peer.SendGetRootHeaders(ctx, common.Hash{1}, nil, 1, 0, true)
		result <- err
	}()
	frame, err := (&Transport{rw: remote}).ReadFrame()
	if err != nil {
		test.Fatal(err)
	}
	request := frame.(*wire.P2PFrame)
	cancel()
	if err := await(test, result); !errors.Is(err, context.Canceled) {
		test.Fatal("RPC cancellation:", err)
	}
	for range 2 {
		sendRaw(test, remote, byte(wire.CommandOpGetRootHeadersResponse), request.RPCID, &wire.GetRootHeadersResponse{})
	}
	if _, err := peer.SendGetRootHeaders(ctx, common.Hash{1}, nil, 1, 0, true); !errors.Is(err, context.Canceled) {
		test.Fatal("cancelled RPC:", err)
	}
	if !peer.IsActive() {
		test.Fatal("late responses closed connection")
	}
}

func TestCloseWakesRPC(test *testing.T) {
	peer, remote := rawPeer(test)
	peer.Start()
	result := make(chan error, 1)
	go func() {
		_, err := peer.SendGetRootHeaders(context.Background(), common.Hash{1}, nil, 1, 0, true)
		result <- err
	}()
	if _, err := (&Transport{rw: remote}).ReadFrame(); err != nil {
		test.Fatal(err)
	}
	peer.Close()
	if err := await(test, result); !errors.Is(err, conn.ErrConnectionClosed) {
		test.Fatal("closed pending RPC:", err)
	}
}

func TestTransportTruncatedPayload(t *testing.T) {
	for _, entry := range []struct {
		name    string
		payload []byte
	}{
		{"empty", nil},
		{"partial", []byte{0}},
	} {
		t.Run(entry.name, func(t *testing.T) {
			local, remote := p2p.MsgPipe()
			defer local.Close()
			defer remote.Close()
			written := make(chan error, 1)
			go func() {
				written <- remote.WriteMsg(p2p.Msg{
					Code: frameCode, Size: wire.P2PFrameHeaderSize, Payload: bytes.NewReader(entry.payload),
				})
			}()
			if _, err := (&Transport{rw: local}).ReadFrame(); !errors.Is(err, io.ErrUnexpectedEOF) {
				t.Fatalf("truncated payload error = %v, want unexpected EOF", err)
			}
			if err := await(t, written); err != nil {
				t.Fatal(err)
			}
		})
	}
}

func TestGetHTransportRoundTrip(t *testing.T) {
	peers := make(chan *PeerConn, 2)
	frames := make(chan receivedFrame, 2)
	var stacks []*node.Node
	for index := range 2 {
		network := p2p.Config{ListenAddr: "127.0.0.1:0", MaxPeers: 2, NoDiscovery: true}
		if index == 1 {
			network.StaticNodes = []*enode.Node{stacks[0].Server().Self()}
		}
		stack, err := node.New(&node.Config{Name: fmt.Sprint("peer", index), P2P: network})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stack.Close() })
		stack.RegisterProtocols([]p2p.Protocol{{Name: "qkc", Version: 1, Length: 1, Run: func(remote *p2p.Peer, rw p2p.MsgReadWriter) error {
			peer, err := NewPeerConn(PeerConnConfig{
				Remote:        remote,
				ReadWriter:    rw,
				ClusterPeerID: uint64(index + 1),
				Handler: &peerTestHandler{forwardToSlave: func(chainID *big.Int, frame *wire.ClusterFrame) error {
					frames <- receivedFrame{chainID, frame}
					return nil
				}},
			})
			if err != nil {
				return err
			}
			defer peer.Close()
			peer.Start()
			peers <- peer
			<-peer.WaitUntilClosed()
			return nil
		}}})
		if err := stack.Start(); err != nil {
			t.Fatal(err)
		}
		stacks = append(stacks, stack)
	}
	first, second := await(t, peers), await(t, peers)
	frame := &wire.P2PFrame{ChainID: big.NewInt(10001), Opcode: byte(wire.CommandOpGetShardHeadersRequest), RPCID: 19, Payload: []byte{0xff, 0x00}}
	if err := first.EnqueueFrame(frame); err != nil {
		t.Fatal(err)
	}
	received := await(t, frames)
	received.check(t, second.ClusterPeerID(), frame)
	response := &wire.P2PFrame{ChainID: frame.ChainID, Opcode: byte(wire.CommandOpGetShardHeadersResponse), RPCID: frame.RPCID, Payload: []byte{0xff}}
	if err := second.EnqueueFrame(response); err != nil {
		t.Fatal(err)
	}
	received = await(t, frames)
	received.check(t, first.ClusterPeerID(), response)
	first.Close()
	await(t, second.WaitUntilClosed())
}
