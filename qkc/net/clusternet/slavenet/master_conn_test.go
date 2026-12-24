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

// Package slavenet implements slave-side cluster connections.
package slavenet

import (
	"bytes"
	"context"
	"errors"
	"log/slog"
	"math/big"
	"net"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	coretypes "github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
)

type masterTestHandler struct {
	testutil.MasterHandlerAdapter
	roots    chan *types.RootBlock
	addErr   error
	syncErr  error
	addCalls atomic.Int32
}

func (h *masterTestHandler) SyncShardBlocks([]common.Hash, uint64) error {
	return h.syncErr
}

func TestHandleSyncShardBlocksErrors(t *testing.T) {
	localErr := errors.New("local sync failure")
	for _, handlerErr := range []error{nil, &wire.RemoteError{Code: 17}, localErr} {
		mc, _, _ := masterTestPair(t, &masterTestHandler{syncErr: handlerErr}, 0, big.NewInt(1))
		response, err := mc.handleSyncShardBlocks(&wire.SyncShardBlocksRequest{ClusterPeerID: 42})
		if handlerErr == localErr {
			if !errors.Is(err, localErr) || response != nil {
				t.Fatalf("expected fatal local error, got %v, %v", response, err)
			}
			continue
		}
		code, _ := wire.ErrorCode(handlerErr)
		if err != nil || response.(*wire.SyncShardBlocksResponse).ErrorCode != code {
			t.Fatalf("expected response code %d, got %v, %v", code, response, err)
		}
	}
}

type testMasterCommHandler struct {
	testutil.MasterCommHandlerAdapter
	dialToSlave func(context.Context, qkcnet.SlaveInfo) error
}

func (handler testMasterCommHandler) DialToSlave(ctx context.Context, info qkcnet.SlaveInfo) error {
	if handler.dialToSlave != nil {
		return handler.dialToSlave(ctx, info)
	}
	return handler.MasterCommHandlerAdapter.DialToSlave(ctx, info)
}

func (h *masterTestHandler) CreateShards(root *types.RootBlock) error {
	if h.roots == nil {
		return h.MasterHandlerAdapter.CreateShards(root)
	}
	h.roots <- root
	return nil
}

func (h *masterTestHandler) AddRootBlock(req *types.RootBlock) error {
	h.addCalls.Add(1)
	if h.addErr != nil {
		return h.addErr
	}
	return &wire.RemoteError{Code: 7}
}
func (h *masterTestHandler) GetRootChainStakes(common.Address, common.Hash) (*qkcnet.RootChainStakesResult, error) {
	return nil, &wire.RemoteError{Code: 8}
}
func (h *masterTestHandler) GetUnconfirmedHeaders() ([]*coretypes.Header, error) {
	return []*coretypes.Header{{Difficulty: big.NewInt(1), Number: big.NewInt(1)}}, nil
}

func masterTestPair(t *testing.T, h *masterTestHandler, headerCode uint32, chainID *big.Int) (*MasterConn, *conn.BaseConn, *XshardConnManager) {
	t.Helper()
	pool, err := NewXshardConnManager(chainID, []*big.Int{chainID, big.NewInt(2)}, &testXshardHandler{}, noopShutdown, nil)
	if err != nil {
		t.Fatal(err)
	}
	a, b := net.Pipe()
	mc, err := NewMasterConn(MasterConnConfig{
		Conn: a, LocalChainID: chainID, Handler: h,
		CommHandler: testMasterCommHandler{dialToSlave: pool.DialToSlave}, VirtualConnResolver: &virtualConnRegistry{},
	})
	if err != nil {
		t.Fatal(err)
	}
	transport, err := conn.NewMasterSlaveTransport(b)
	if err != nil {
		t.Fatal(err)
	}
	remote := conn.NewBaseConn(conn.Config{Transport: transport,
		Serializers: conn.ClusterSerializers(), NonRPCOps: conn.ClusterNonRPCOps(), Handlers: map[byte]conn.TypedHandler{byte(wire.ClusterOpAddShardBlockHeaderRequest): func(wire.SSZMessage) (wire.SSZMessage, error) {
			return &wire.AddShardBlockHeaderResponse{ErrorCode: headerCode}, nil
		}}})
	mc.Start()
	remote.Start()
	t.Cleanup(func() { mc.Close(); remote.Close(); pool.Close() })
	return mc, remote, pool
}

func TestMasterConnConfig(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*MasterConnConfig)
		want   string
	}{
		{"nil connection", func(cfg *MasterConnConfig) { cfg.Conn = nil }, "master connection must not be nil"},
		{"nil business handler", func(cfg *MasterConnConfig) { cfg.Handler = nil }, "master handler must not be nil"},
		{"nil communication handler", func(cfg *MasterConnConfig) { cfg.CommHandler = nil }, "master communication handler must not be nil"},
		{"nil resolver", func(cfg *MasterConnConfig) { cfg.VirtualConnResolver = nil }, "virtual connection resolver must not be nil"},
	} {
		t.Run(test.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			defer remote.Close()
			cfg := MasterConnConfig{
				Conn: local, LocalChainID: big.NewInt(1), Handler: &masterTestHandler{},
				CommHandler: testMasterCommHandler{}, VirtualConnResolver: &virtualConnRegistry{},
			}
			test.change(&cfg)
			connection, err := NewMasterConn(cfg)
			if err == nil {
				connection.Close()
				t.Fatal("invalid configuration accepted")
			}
			if err.Error() != test.want {
				t.Fatalf("error %q, want %q", err, test.want)
			}
		})
	}
}

func TestMasterConnRejectsInvalidChainIDs(t *testing.T) {
	for _, chainID := range []*big.Int{nil, new(big.Int), big.NewInt(-1), new(big.Int).Lsh(big.NewInt(1), 256)} {
		local, remote := net.Pipe()
		mc, err := NewMasterConn(MasterConnConfig{
			Conn: local, LocalChainID: chainID, Handler: &masterTestHandler{},
			CommHandler: testMasterCommHandler{}, VirtualConnResolver: &virtualConnRegistry{},
		})
		local.Close()
		remote.Close()
		if err == nil {
			mc.Close()
			t.Fatalf("accepted invalid chain ID %v", chainID)
		}
	}
}

func TestMasterConnRPC(t *testing.T) {
	h := &masterTestHandler{roots: make(chan *types.RootBlock, 1)}
	chainID := new(big.Int).Add(new(big.Int).Lsh(big.NewInt(1), 100), big.NewInt(258))
	encodedID := *uint256.MustFromBig(chainID)
	mc, remote, _ := masterTestPair(t, h, 9, chainID)
	chainID.SetInt64(0)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := remote.SendRPC(ctx, byte(wire.ClusterOpPing), &wire.PingRequest{})
	if err != nil || resp.(*wire.PongResponse).ChainID != encodedID {
		t.Fatalf("ping response %v error %v", resp, err)
	}
	root := types.NewRootBlockWithHeader(&types.RootBlockHeader{})
	encoded, err := root.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	_, err = remote.SendRPC(ctx, byte(wire.ClusterOpPing), &wire.PingRequest{HasRootTip: true, RootTip: encoded})
	if err != nil {
		t.Fatal(err)
	}
	select {
	case <-h.roots:
	case <-ctx.Done():
		t.Fatal("root tip not handled")
	}
	resp, err = remote.SendRPC(ctx, byte(wire.ClusterOpConnectToSlavesRequest), &wire.ConnectToSlavesRequest{SlaveInfoList: []*wire.SlaveInfo{{ChainID: encodedID}, {ChainID: uint256.Int{3}}}})
	if err != nil {
		t.Fatal(err)
	}
	results := resp.(*wire.ConnectToSlavesResponse).ResultList
	if len(results) != 2 || len(results[0]) != 0 || len(results[1]) == 0 {
		t.Fatalf("unexpected connection results: %q", results)
	}
	rootData, err := types.NewRootBlockWithHeader(&types.RootBlockHeader{}).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	resp, err = remote.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: rootData})
	if err != nil || resp.(*wire.AddRootBlockResponse).ErrorCode != 7 {
		t.Fatalf("add root %v, %v", resp, err)
	}
	resp, err = remote.SendRPC(ctx, byte(wire.ClusterOpGetRootChainStakesRequest), &wire.GetRootChainStakesRequest{})
	if err != nil || resp.(*wire.GetRootChainStakesResponse).ErrorCode != 8 {
		t.Fatalf("stakes %v, %v", resp, err)
	}
	resp, err = remote.SendRPC(ctx, byte(wire.ClusterOpGetUnconfirmedHeadersRequest), &wire.GetUnconfirmedHeadersRequest{})
	if err != nil {
		t.Fatal(err)
	}
	headers := resp.(*wire.GetUnconfirmedHeadersResponse).HeaderList
	if len(headers) != 1 {
		t.Fatalf("unconfirmed headers %v, %v", resp, err)
	}
	var decodedHeader coretypes.Header
	if err := rlp.DecodeBytes(headers[0], &decodedHeader); err != nil || decodedHeader.Number.Cmp(big.NewInt(1)) != 0 {
		t.Fatalf("decode unconfirmed header: %v, %v", &decodedHeader, err)
	}
	err = mc.SendAddShardBlockHeader(ctx, &coretypes.Header{Difficulty: big.NewInt(1), Number: big.NewInt(1)}, uint256.NewInt(0))
	var remoteErr *wire.RemoteError
	if !errors.As(err, &remoteErr) || remoteErr.Code != 9 {
		t.Fatalf("expected remote error 9, got %v", err)
	}
	if _, err = remote.SendRPC(ctx, byte(wire.ClusterOpPing), &wire.PingRequest{}); err != nil {
		t.Fatalf("connection closed after business error: %v", err)
	}
}

func TestMasterConnHandlerErrorClosesConnection(t *testing.T) {
	handler := &masterTestHandler{addErr: errors.New("failure")}
	mc, remote, _ := masterTestPair(t, handler, 0, big.NewInt(1))
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	rootData, marshalErr := types.NewRootBlockWithHeader(&types.RootBlockHeader{}).MarshalSSZ()
	if marshalErr != nil {
		t.Fatal(marshalErr)
	}
	if _, err := remote.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: rootData}); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("expected connection closure, got %v", err)
	}
	if got := handler.addCalls.Load(); got != 1 {
		t.Fatalf("AddRootBlock called %d times, want 1", got)
	}
	select {
	case <-mc.WaitUntilClosed():
	case <-ctx.Done():
		t.Fatal("connection did not close")
	}
}

func TestMasterConnDropsUnroutedPeerFrames(t *testing.T) {
	local, remote := net.Pipe()
	defer remote.Close()
	var logs bytes.Buffer
	mc, err := NewMasterConn(MasterConnConfig{
		Conn: local, LocalChainID: big.NewInt(1), Handler: &masterTestHandler{},
		CommHandler: testMasterCommHandler{}, VirtualConnResolver: &virtualConnRegistry{},
		Logger: log.NewLogger(slog.NewJSONHandler(&logs, nil)),
	})
	if err != nil {
		t.Fatal(err)
	}
	mc.Start()
	defer mc.Close()
	if err := remote.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	virtualSend(t, remote, 1, byte(wire.ClusterOpPing), 1, &wire.PingRequest{})
	virtualPing(t, remote, 2)
	if !strings.Contains(logs.String(), "dropping frame for unknown virtual connection") {
		t.Fatalf("missing unknown peer warning: %s", logs.String())
	}
}

func TestMasterConnWritesPeerFrame(t *testing.T) {
	a, b := net.Pipe()
	defer b.Close()
	mc, err := NewMasterConn(MasterConnConfig{
		Conn: a, LocalChainID: big.NewInt(1), Handler: &masterTestHandler{},
		CommHandler: testMasterCommHandler{}, VirtualConnResolver: &virtualConnRegistry{},
	})
	if err != nil {
		t.Fatal(err)
	}
	mc.Start()
	defer mc.Close()
	if err := b.SetDeadline(time.Now().Add(5 * time.Second)); err != nil {
		t.Fatal(err)
	}
	writeErr := make(chan error, 1)
	go func() {
		writeErr <- mc.WriteFrame(&wire.ClusterFrame{ClusterPeerID: 42, Opcode: 3, RPCID: 7, Payload: []byte("peer")})
	}()
	frame, err := wire.ReadClusterFrameWithPeerID(b)
	if err != nil {
		t.Fatal(err)
	}
	if frame.ClusterPeerID != 42 || frame.Opcode != 3 || frame.RPCID != 7 || string(frame.Payload) != "peer" {
		t.Fatalf("unexpected peer frame: %+v", frame)
	}
	if err := <-writeErr; err != nil {
		t.Fatal(err)
	}
}

func TestMasterConnConnectToSlaves(t *testing.T) {
	_, remote, pool := masterTestPair(t, &masterTestHandler{}, 0, big.NewInt(1))
	other, err := NewXshardConnManager(big.NewInt(2), []*big.Int{big.NewInt(1), big.NewInt(2)}, &testXshardHandler{}, noopShutdown, nil)
	if err != nil {
		t.Fatal(err)
	}
	defer other.Close()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	done := make(chan struct{})
	go func() {
		defer close(done)
		if nc, err := listener.Accept(); err == nil {
			other.HandleInbound(nc)
		}
	}()
	addr := listener.Addr().(*net.TCPAddr)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := remote.SendRPC(ctx, byte(wire.ClusterOpConnectToSlavesRequest), &wire.ConnectToSlavesRequest{SlaveInfoList: []*wire.SlaveInfo{
		{ChainID: uint256.Int{1}}, {ChainID: uint256.Int{2}, Host: []byte("127.0.0.1"), Port: uint16(addr.Port)},
	}})
	if err != nil {
		t.Fatal(err)
	}
	results := resp.(*wire.ConnectToSlavesResponse).ResultList
	if len(results) != 2 || len(results[0]) != 0 || len(results[1]) != 0 {
		t.Fatalf("unexpected connection results: %q", results)
	}
	if pool.Lookup(big.NewInt(2)) == nil || other.Lookup(big.NewInt(1)) == nil {
		t.Fatal("both sides should have registered the connection")
	}
	select {
	case <-done:
	case <-ctx.Done():
		t.Fatal("inbound handshake did not finish")
	}
}
