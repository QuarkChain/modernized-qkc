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
	"math/big"
	"reflect"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

type handshakeResult struct {
	hello *wire.HelloCommand
	err   error
}

func startHandshake(test *testing.T, rw *p2p.MsgPipeRW, ctx context.Context, hello *wire.HelloCommand, remoteID enode.ID) <-chan handshakeResult {
	test.Helper()
	remote := p2p.NewPeerPipe(remoteID, "handshake", nil, rw)
	test.Cleanup(func() { rw.Close() })
	results := make(chan handshakeResult, 1)
	go func() {
		hello, err := handshake(ctx, remote, rw, hello)
		results <- handshakeResult{hello: hello, err: err}
	}()
	return results
}

func TestHandshakeExchange(test *testing.T) {
	firstRW, secondRW := p2p.MsgPipe()
	firstHello := &wire.HelloCommand{Version: 1, NetworkID: 42, PeerID: common.Hash{1}, RootBlockHeader: wire.Data{2}, GenesisRootBlockHash: common.Hash{3}}
	secondHello := *firstHello
	secondHello.PeerID = common.Hash{4}
	secondHello.RootBlockHeader = wire.Data{5}
	first := startHandshake(test, firstRW, context.Background(), firstHello, enode.ID(secondHello.PeerID))
	second := startHandshake(test, secondRW, context.Background(), &secondHello, enode.ID(firstHello.PeerID))
	for _, entry := range []struct {
		result <-chan handshakeResult
		want   *wire.HelloCommand
	}{{first, &secondHello}, {second, firstHello}} {
		result := await(test, entry.result)
		if result.err != nil || !reflect.DeepEqual(result.hello, entry.want) {
			test.Fatalf("HELLO = %+v, error = %v, want %+v", result.hello, result.err, entry.want)
		}
	}
}

func TestHandshakeLeavesBusinessFrameForPeerConn(test *testing.T) {
	local, remote := p2p.MsgPipe()
	defer remote.Close()
	remoteID := enode.ID{31: 3}
	results := startHandshake(test, local, context.Background(), &wire.HelloCommand{NetworkID: 42}, remoteID)
	if _, err := (&Transport{rw: remote}).ReadFrame(); err != nil {
		test.Fatal(err)
	}
	sendRaw(test, remote, byte(wire.CommandOpHello), 0, &wire.HelloCommand{NetworkID: 42, PeerID: common.Hash(remoteID)})
	header := &qkctypes.RootBlockHeader{Number: 7}
	encoded, err := header.MarshalSSZ()
	if err != nil {
		test.Fatal(err)
	}
	written := make(chan error, 1)
	go func() {
		payload, err := (&wire.NewTipCommand{RootTip: encoded}).MarshalSSZ()
		if err == nil {
			err = (&Transport{rw: remote}).WriteFrame(&wire.P2PFrame{ChainID: wire.RootChainID(), Opcode: byte(wire.CommandOpNewTip), Payload: payload})
		}
		written <- err
	}()
	if result := await(test, results); result.err != nil {
		test.Fatal(result.err)
	}
	tips := make(chan *qkctypes.RootBlockHeader, 1)
	cfg := testPeerConfig(local, 3)
	cfg.Handler = &peerTestHandler{newTip: func(_ uint64, tip *qkctypes.RootBlockHeader) error {
		tips <- tip
		return nil
	}}
	peer := newTestPeer(test, cfg)
	peer.Start()
	if got := await(test, tips); got.Hash() != header.Hash() {
		test.Fatal("business frame was lost during handshake")
	}
	if err := await(test, written); err != nil {
		test.Fatal(err)
	}
}

func TestHandshakeRejectsFirstFrame(test *testing.T) {
	for _, entry := range []struct {
		name   string
		code   uint64
		mutate func(*wire.P2PFrame, *wire.HelloCommand)
	}{
		{name: "business command", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) { frame.Opcode = byte(wire.CommandOpNewTip) }},
		{name: "RPC request", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) {
			frame.Opcode = byte(wire.CommandOpGetRootHeadersRequest)
			frame.RPCID = 1
		}},
		{name: "RPC response", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) {
			frame.Opcode = byte(wire.CommandOpGetRootHeadersResponse)
			frame.RPCID = 1
		}},
		{name: "HELLO with RPC ID", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) { frame.RPCID = 1 }},
		{name: "shard HELLO", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) { frame.ChainID = big.NewInt(1) }},
		{name: "malformed HELLO", mutate: func(frame *wire.P2PFrame, _ *wire.HelloCommand) { frame.Payload = []byte{1} }},
		{name: "version mismatch", mutate: func(_ *wire.P2PFrame, hello *wire.HelloCommand) { hello.Version++ }},
		{name: "network mismatch", mutate: func(_ *wire.P2PFrame, hello *wire.HelloCommand) { hello.NetworkID++ }},
		{name: "genesis mismatch", mutate: func(_ *wire.P2PFrame, hello *wire.HelloCommand) { hello.GenesisRootBlockHash[0]++ }},
		{name: "identity mismatch", mutate: func(_ *wire.P2PFrame, hello *wire.HelloCommand) { hello.PeerID[0]++ }},
		{name: "geth message code", code: frameCode + 1, mutate: func(*wire.P2PFrame, *wire.HelloCommand) {}},
	} {
		test.Run(entry.name, func(test *testing.T) {
			local, remote := p2p.MsgPipe()
			defer remote.Close()
			hello := &wire.HelloCommand{Version: 1, NetworkID: 42}
			results := startHandshake(test, local, context.Background(), hello, enode.ID{})
			if _, err := (&Transport{rw: remote}).ReadFrame(); err != nil {
				test.Fatal(err)
			}
			remoteHello := *hello
			frame := &wire.P2PFrame{ChainID: wire.RootChainID(), Opcode: byte(wire.CommandOpHello)}
			entry.mutate(frame, &remoteHello)
			if frame.Payload == nil {
				payload, err := remoteHello.MarshalSSZ()
				if err != nil {
					test.Fatal(err)
				}
				frame.Payload = payload
			}
			data, err := wire.EncodeP2PFrame(frame)
			if err != nil {
				test.Fatal(err)
			}
			if err := remote.WriteMsg(p2p.Msg{Code: entry.code, Size: uint32(len(data)), Payload: bytes.NewReader(data)}); err != nil {
				test.Fatal(err)
			}
			result := await(test, results)
			if result.hello != nil || result.err == nil {
				test.Fatalf("HELLO = %+v, error = %v, want handshake failure", result.hello, result.err)
			}
			if _, err := remote.ReadMsg(); !errors.Is(err, p2p.ErrPipeClosed) {
				test.Fatalf("failed handshake left stream open: %v", err)
			}
		})
	}
}

func TestHandshakeCancellation(test *testing.T) {
	for _, mode := range []string{"blocked read and write", "blocked read", "blocked write", "deadline"} {
		test.Run(mode, func(test *testing.T) {
			local, remote := p2p.MsgPipe()
			defer remote.Close()
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			if mode == "deadline" {
				var deadlineCancel context.CancelFunc
				ctx, deadlineCancel = context.WithTimeout(ctx, 50*time.Millisecond)
				defer deadlineCancel()
			}
			results := startHandshake(test, local, ctx, &wire.HelloCommand{}, enode.ID{})
			switch mode {
			case "blocked read":
				if _, err := (&Transport{rw: remote}).ReadFrame(); err != nil {
					test.Fatal(err)
				}
			case "blocked write":
				sendRaw(test, remote, byte(wire.CommandOpHello), 0, &wire.HelloCommand{})
			}
			wantErr := context.Canceled
			if mode == "deadline" {
				wantErr = context.DeadlineExceeded
			} else {
				cancel()
			}
			result := await(test, results)
			if result.hello != nil || !errors.Is(result.err, wantErr) {
				test.Fatalf("HELLO = %+v, error = %v, want %v", result.hello, result.err, wantErr)
			}
			if _, err := remote.ReadMsg(); !errors.Is(err, p2p.ErrPipeClosed) {
				test.Fatalf("cancelled handshake left stream open: %v", err)
			}
		})
	}
}

func TestHandshakeTransportFailure(test *testing.T) {
	local, remote := p2p.MsgPipe()
	remote.Close()
	result := await(test, startHandshake(test, local, context.Background(), &wire.HelloCommand{}, enode.ID{}))
	if result.hello != nil || !errors.Is(result.err, p2p.ErrPipeClosed) {
		test.Fatalf("HELLO = %+v, error = %v, want pipe closed", result.hello, result.err)
	}
}
