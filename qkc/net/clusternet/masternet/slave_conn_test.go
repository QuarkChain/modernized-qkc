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

package masternet

import (
	"context"
	"errors"
	"math/big"
	"net"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/clusternet/slavenet"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
)

type slaveHandlerFunc struct {
	addShardBlockHeader func(*big.Int, *types.Header, *uint256.Int) error
}

func (handler slaveHandlerFunc) AddShardBlockHeader(source *big.Int, header *types.Header, amount *uint256.Int) error {
	if handler.addShardBlockHeader == nil {
		return nil
	}
	return handler.addShardBlockHeader(source, header, amount)
}

func testRoot(number uint32) *qkctypes.RootBlock {
	return qkctypes.NewRootBlockWithHeader(&qkctypes.RootBlockHeader{Number: number})
}

func testHeader() *types.Header {
	return &types.Header{Number: big.NewInt(7), Difficulty: big.NewInt(1)}
}

func headerRequest(t *testing.T) *wire.AddShardBlockHeaderRequest {
	t.Helper()
	encoded, err := rlp.EncodeToBytes(testHeader())
	if err != nil {
		t.Fatal(err)
	}
	return &wire.AddShardBlockHeaderRequest{ShardBlockHeader: encoded, CoinbaseAmount: uint256.Int{9}}
}

func newSlaveTestPair(t *testing.T, chainID *big.Int, handler SlaveRequestHandler, peerHandlers map[byte]conn.TypedHandler) (*SlaveConn, *conn.BaseConn) {
	t.Helper()
	local, remote := net.Pipe()
	if handler == nil {
		handler = slaveHandlerFunc{}
	}
	sc, err := NewSlaveConn(SlaveConnConfig{Conn: local, RemoteChainID: chainID, Handler: handler})
	if err != nil {
		local.Close()
		remote.Close()
		t.Fatal(err)
	}
	transport, err := conn.NewMasterSlaveTransport(remote)
	if err != nil {
		t.Fatal(err)
	}
	peer := conn.NewBaseConn(conn.Config{
		Transport:   transport,
		Serializers: conn.ClusterSerializers(),
		Handlers:    peerHandlers,
	})
	t.Cleanup(func() { sc.Close(); peer.Close() })
	sc.Start()
	peer.Start()
	return sc, peer
}

func slaveTestContext(t *testing.T) context.Context {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	return ctx
}

func TestSlaveConnConfig(t *testing.T) {
	for _, test := range []struct {
		name   string
		change func(*SlaveConnConfig)
	}{
		{"nil connection", func(cfg *SlaveConnConfig) { cfg.Conn = nil }},
		{"nil handler", func(cfg *SlaveConnConfig) { cfg.Handler = nil }},
		{"nil chain ID", func(cfg *SlaveConnConfig) { cfg.RemoteChainID = nil }},
		{"zero chain ID", func(cfg *SlaveConnConfig) { cfg.RemoteChainID = new(big.Int) }},
		{"negative chain ID", func(cfg *SlaveConnConfig) { cfg.RemoteChainID = big.NewInt(-1) }},
		{"oversized chain ID", func(cfg *SlaveConnConfig) { cfg.RemoteChainID = new(big.Int).Lsh(big.NewInt(1), 256) }},
	} {
		t.Run(test.name, func(t *testing.T) {
			local, remote := net.Pipe()
			defer local.Close()
			defer remote.Close()
			cfg := SlaveConnConfig{
				Conn: local, RemoteChainID: big.NewInt(1),
				Handler: slaveHandlerFunc{},
			}
			test.change(&cfg)
			if connection, err := NewSlaveConn(cfg); err == nil {
				connection.Close()
				t.Fatal("invalid configuration accepted")
			}
		})
	}
}

// The peer is a real slave-side MasterConn so both sides' codecs are exercised.
type businessHandler struct {
	roots     chan *qkctypes.RootBlock
	address   common.Address
	blockHash common.Hash
	setMining func(bool) error
}

func (h *businessHandler) CreateShards(root *qkctypes.RootBlock) error { h.roots <- root; return nil }
func (h *businessHandler) SetMining(enabled bool) error                { return h.setMining(enabled) }
func (h *businessHandler) AddRootBlock(root *qkctypes.RootBlock) error { h.roots <- root; return nil }
func (h *businessHandler) GetRootChainStakes(address common.Address, hash common.Hash) (*qkcnet.RootChainStakesResult, error) {
	if address != h.address || hash != h.blockHash {
		return nil, errors.New("unexpected stakes query")
	}
	return &qkcnet.RootChainStakesResult{Stakes: uint256.NewInt(0x10203), Signer: common.Address{7}}, nil
}
func (h *businessHandler) GetUnconfirmedHeaders() ([]*types.Header, error) {
	return []*types.Header{testHeader()}, nil
}

type slaveDialerFunc func(context.Context, qkcnet.SlaveInfo) error

func (f slaveDialerFunc) DialToSlave(ctx context.Context, info qkcnet.SlaveInfo) error {
	return f(ctx, info)
}

func (slaveDialerFunc) CreateVirtualConn(uint64) error { return nil }
func (slaveDialerFunc) DestroyVirtualConn(uint64)      {}

type testVirtualConnResolver struct{}

func (testVirtualConnResolver) Lookup(uint64) *slavenet.VirtualConn { return nil }

func TestSlaveConnRPC(t *testing.T) {
	chainID := new(big.Int).Lsh(big.NewInt(1), 100)
	wantID := new(big.Int).Set(chainID)
	local, remote := net.Pipe()
	miningRequests := make(chan bool, 1)
	miningErrors := make(chan error, 1)
	h := &businessHandler{
		roots: make(chan *qkctypes.RootBlock, 2), address: common.Address{5}, blockHash: common.Hash{6},
		setMining: func(enabled bool) error {
			miningRequests <- enabled
			return <-miningErrors
		},
	}
	receivedHeader := make(chan *types.Header, 1)
	sc, err := NewSlaveConn(SlaveConnConfig{Conn: local, RemoteChainID: chainID,
		Handler: slaveHandlerFunc{addShardBlockHeader: func(source *big.Int, header *types.Header, amount *uint256.Int) error {
			if source.Cmp(wantID) != 0 || amount.Cmp(uint256.NewInt(0x10203)) != 0 {
				t.Error("incorrect decoded header notification")
			}
			source.SetInt64(0)
			receivedHeader <- header
			return &wire.RemoteError{Code: 9}
		}}})
	if err != nil {
		t.Fatal(err)
	}
	targets := make(chan qkcnet.SlaveInfo, 1)
	mc, err := slavenet.NewMasterConn(slavenet.MasterConnConfig{Conn: remote, LocalChainID: wantID, Handler: h,
		CommHandler:         slaveDialerFunc(func(_ context.Context, info qkcnet.SlaveInfo) error { targets <- info; return nil }),
		VirtualConnResolver: testVirtualConnResolver{},
	})
	if err != nil {
		sc.Close()
		remote.Close()
		t.Fatal(err)
	}
	t.Cleanup(func() { sc.Close(); mc.Close() })
	sc.Start()
	mc.Start()
	chainID.SetInt64(0)
	sc.RemoteChainID().SetInt64(0)
	ctx := slaveTestContext(t)
	if err := sc.SendPing(ctx, nil); err != nil {
		t.Fatal(err)
	}
	root := testRoot(4)
	if err := sc.SendPing(ctx, root); err != nil {
		t.Fatal(err)
	}
	if got := <-h.roots; got.Hash() != root.Hash() {
		t.Fatal("root tip changed")
	}
	miningErrors <- errors.New("no local mining search")
	var mineErr *wire.RemoteError
	if err := sc.SetMining(ctx, true); !errors.As(err, &mineErr) || mineErr.Code != 1 {
		t.Fatalf("start mining rejection: %v", err)
	}
	if got := <-miningRequests; !got {
		t.Fatal("mining rejection received a stop request")
	}
	for _, enabled := range []bool{true, false} {
		miningErrors <- nil
		if err := sc.SetMining(ctx, enabled); err != nil {
			t.Fatalf("set mining to %t: %v", enabled, err)
		}
		if got := <-miningRequests; got != enabled {
			t.Fatalf("received mining state %t, want %t", got, enabled)
		}
	}
	if err := sc.SendAddRootBlock(ctx, root); err != nil {
		t.Fatal(err)
	}
	if got := <-h.roots; got.Hash() != root.Hash() {
		t.Fatal("root block changed")
	}
	if err := sc.SendConnectToSlaves(ctx, []qkcnet.SlaveInfo{{Host: "127.0.0.1", Port: 1234, ChainID: wantID}}); err != nil {
		t.Fatal(err)
	}
	if got := <-targets; got.Host != "127.0.0.1" || got.Port != 1234 || got.ChainID.Cmp(wantID) != 0 {
		t.Fatal("slave endpoint changed")
	}
	stakes, err := sc.SendGetRootChainStakes(ctx, h.address, h.blockHash)
	if err != nil {
		t.Fatal(err)
	}
	if stakes.Stakes.Cmp(uint256.NewInt(0x10203)) != 0 || stakes.Signer != (common.Address{7}) {
		t.Fatalf("incorrect stakes: %+v", stakes)
	}
	headers, err := sc.SendGetUnconfirmedHeaders(ctx)
	if err != nil {
		t.Fatal(err)
	}
	if len(headers) != 1 || headers[0].Hash() != testHeader().Hash() {
		t.Fatal("incorrect unconfirmed headers")
	}
	err = mc.SendAddShardBlockHeader(ctx, testHeader(), uint256.NewInt(0x10203))
	var remoteErr *wire.RemoteError
	if !errors.As(err, &remoteErr) || remoteErr.Code != 9 {
		t.Fatalf("expected rejection 9, got %v", err)
	}
	if got := <-receivedHeader; got.Hash() != testHeader().Hash() {
		t.Fatal("shard header changed")
	}
	if sc.RemoteChainID().Cmp(wantID) != 0 {
		t.Fatal("remote chain ID mutated")
	}
}

func TestSlaveConnRejectsWrongIdentity(t *testing.T) {
	for _, chainID := range []*big.Int{new(big.Int), big.NewInt(2), new(big.Int).Lsh(big.NewInt(1), 100)} {
		t.Run(chainID.String(), func(t *testing.T) {
			encoded := *uint256.MustFromBig(chainID)
			sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, map[byte]conn.TypedHandler{
				byte(wire.ClusterOpPing): func(wire.SSZMessage) (wire.SSZMessage, error) {
					return &wire.PongResponse{ChainID: encoded}, nil
				},
			})
			if err := sc.SendPing(slaveTestContext(t), nil); err == nil || !strings.Contains(err.Error(), "chain ID mismatch") {
				t.Fatalf("expected identity mismatch, got %v", err)
			}
			if sc.IsClosed() {
				t.Fatal("identity mismatch closed owner-managed connection")
			}
		})
	}
}

func TestSlaveConnConnectResults(t *testing.T) {
	for _, test := range []struct {
		name    string
		results [][]byte
		wantErr string
	}{
		{"success", [][]byte{nil, nil}, ""},
		{"too few", [][]byte{nil}, "returned 1 connection results, want 2"},
		{"too many", [][]byte{nil, nil, nil}, "returned 3 connection results, want 2"},
		{"first failure", [][]byte{[]byte("dial failed"), nil}, "failed to connect to slave 2"},
		{"last failure", [][]byte{nil, []byte("ping failed")}, "failed to connect to slave 3"},
	} {
		t.Run(test.name, func(t *testing.T) {
			sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, map[byte]conn.TypedHandler{
				byte(wire.ClusterOpConnectToSlavesRequest): func(wire.SSZMessage) (wire.SSZMessage, error) {
					return &wire.ConnectToSlavesResponse{ResultList: test.results}, nil
				},
			})
			err := sc.SendConnectToSlaves(slaveTestContext(t), []qkcnet.SlaveInfo{{Host: "127.0.0.1", Port: 1, ChainID: big.NewInt(2)}, {Host: "127.0.0.1", Port: 2, ChainID: big.NewInt(3)}})
			if test.wantErr == "" {
				if err != nil {
					t.Fatal(err)
				}
			} else if err == nil || !strings.Contains(err.Error(), test.wantErr) {
				t.Fatalf("error = %v, want %q", err, test.wantErr)
			}
		})
	}
}

func TestSlaveConnRemoteErrorsKeepConnection(t *testing.T) {
	for _, operation := range []string{"root block", "stakes"} {
		t.Run(operation, func(t *testing.T) {
			code := uint32(17)
			sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, map[byte]conn.TypedHandler{
				byte(wire.ClusterOpAddRootBlockRequest): func(req wire.SSZMessage) (wire.SSZMessage, error) {
					var result uint32
					var root qkctypes.RootBlock
					if err := root.UnmarshalSSZ(req.(*wire.AddRootBlockRequest).RootBlock); err != nil {
						return nil, err
					}
					if root.Header().Number != 0 {
						result = code
					}
					return &wire.AddRootBlockResponse{ErrorCode: result}, nil
				},
				byte(wire.ClusterOpGetRootChainStakesRequest): func(req wire.SSZMessage) (wire.SSZMessage, error) {
					var result uint32
					if req.(*wire.GetRootChainStakesRequest).Address != (common.Address{}) {
						result = code
					}
					return &wire.GetRootChainStakesResponse{ErrorCode: result}, nil
				},
			})
			ctx := slaveTestContext(t)
			var err error
			if operation == "root block" {
				err = sc.SendAddRootBlock(ctx, testRoot(1))
			} else {
				var response *qkcnet.RootChainStakesResult
				response, err = sc.SendGetRootChainStakes(ctx, common.Address{1}, common.Hash{})
				if response != nil {
					t.Fatal("business failure returned a success response")
				}
			}
			var remoteErr *wire.RemoteError
			if !errors.As(err, &remoteErr) || remoteErr.Code != code {
				t.Fatalf("expected remote error code %d, got %v", code, err)
			}
			if err := sc.SendAddRootBlock(ctx, testRoot(0)); err != nil {
				t.Fatalf("connection failed after business rejection: %v", err)
			}
		})
	}
}

func TestSlaveConnHandlerFailureClosesConnection(t *testing.T) {
	sc, peer := newSlaveTestPair(t, big.NewInt(1), slaveHandlerFunc{addShardBlockHeader: func(*big.Int, *types.Header, *uint256.Int) error {
		return errors.New("backend unavailable")
	}}, nil)
	_, err := peer.SendRPC(slaveTestContext(t), byte(wire.ClusterOpAddShardBlockHeaderRequest), headerRequest(t))
	if !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("expected connection closed, got %v", err)
	}
	if !sc.IsClosed() {
		t.Fatal("handler failure left master connection open")
	}
}

func TestSlaveConnContextErrorsKeepConnection(t *testing.T) {
	for _, test := range []struct {
		name string
		want error
	}{
		{"cancel", context.Canceled},
		{"timeout", context.DeadlineExceeded},
	} {
		t.Run(test.name, func(t *testing.T) {
			entered := make(chan struct{})
			release := make(chan struct{})
			t.Cleanup(func() { close(release) })
			sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, map[byte]conn.TypedHandler{
				byte(wire.ClusterOpAddRootBlockRequest): func(req wire.SSZMessage) (wire.SSZMessage, error) {
					var root qkctypes.RootBlock
					if err := root.UnmarshalSSZ(req.(*wire.AddRootBlockRequest).RootBlock); err != nil {
						return nil, err
					}
					if root.Header().Number != 0 {
						close(entered)
						<-release
					}
					return &wire.AddRootBlockResponse{}, nil
				},
			})
			timeout := 5 * time.Second
			if test.want == context.DeadlineExceeded {
				timeout = 200 * time.Millisecond
			}
			ctx, cancel := context.WithTimeout(t.Context(), timeout)
			defer cancel()
			result := make(chan error, 1)
			go func() { result <- sc.SendAddRootBlock(ctx, testRoot(1)) }()
			select {
			case <-entered:
			case <-time.After(5 * time.Second):
				t.Fatal("request did not reach slave")
			}
			if test.want == context.Canceled {
				cancel()
			}
			if err := <-result; !errors.Is(err, test.want) {
				t.Fatalf("expected %v, got %v", test.want, err)
			}
			if err := sc.SendAddRootBlock(slaveTestContext(t), testRoot(0)); err != nil {
				t.Fatalf("request after context error: %v", err)
			}
		})
	}
}

func TestSlaveConnPeerFramesDoNotReachLocalDispatch(t *testing.T) {
	received := make(chan *types.Header, 2)
	sc, peer := newSlaveTestPair(t, big.NewInt(1), slaveHandlerFunc{addShardBlockHeader: func(_ *big.Int, header *types.Header, _ *uint256.Int) error {
		received <- header
		return nil
	}}, nil)
	forwarded := &wire.AddShardBlockHeaderRequest{ShardBlockHeader: wire.Data{1}}
	payload, err := forwarded.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	for _, frame := range []*wire.ClusterFrame{
		{ClusterPeerID: 42, Opcode: byte(wire.ClusterOpAddShardBlockHeaderRequest), RPCID: 0, Payload: payload},
		{ClusterPeerID: 42, Opcode: byte(wire.ClusterOpPong), RPCID: 999},
		{ClusterPeerID: 42, Opcode: 0xff, RPCID: 999},
	} {
		if err := peer.WriteFrame(frame); err != nil {
			t.Fatal(err)
		}
	}
	local := headerRequest(t)
	if _, err := peer.SendRPC(slaveTestContext(t), byte(wire.ClusterOpAddShardBlockHeaderRequest), local); err != nil {
		t.Fatalf("local request after peer frames: %v", err)
	}
	if got := <-received; got.Hash() != testHeader().Hash() {
		t.Fatalf("peer frame reached local handler: %+v", got)
	}
	if sc.IsClosed() {
		t.Fatal("peer frame closed the physical connection")
	}
}

func TestSlaveConnUnconfirmedHeadersResponse(t *testing.T) {
	for _, tc := range []struct {
		name     string
		response *wire.GetUnconfirmedHeadersResponse
		wantErr  string
	}{
		{"empty", &wire.GetUnconfirmedHeadersResponse{}, ""},
		{"malformed header", &wire.GetUnconfirmedHeadersResponse{HeaderList: []wire.Data{{1}}}, "decode unconfirmed header 0"},
		{"rejection skips decoding", &wire.GetUnconfirmedHeadersResponse{ErrorCode: 17, HeaderList: []wire.Data{{1}}}, "remote error code"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, map[byte]conn.TypedHandler{
				byte(wire.ClusterOpGetUnconfirmedHeadersRequest): func(wire.SSZMessage) (wire.SSZMessage, error) { return tc.response, nil },
			})
			headers, err := sc.SendGetUnconfirmedHeaders(slaveTestContext(t))
			if tc.wantErr == "" {
				if err != nil || len(headers) != 0 {
					t.Fatalf("headers=%v, err=%v", headers, err)
				}
			} else if err == nil || !strings.Contains(err.Error(), tc.wantErr) || headers != nil {
				t.Fatalf("headers=%v, err=%v, want %q", headers, err, tc.wantErr)
			}
			if sc.IsClosed() {
				t.Fatal("response error closed connection")
			}
		})
	}
}

func TestSlaveConnMalformedHeaderClosesConnection(t *testing.T) {
	called := make(chan struct{}, 1)
	sc, peer := newSlaveTestPair(t, big.NewInt(1), slaveHandlerFunc{addShardBlockHeader: func(*big.Int, *types.Header, *uint256.Int) error { called <- struct{}{}; return nil }}, nil)
	_, err := peer.SendRPC(slaveTestContext(t), byte(wire.ClusterOpAddShardBlockHeaderRequest), &wire.AddShardBlockHeaderRequest{ShardBlockHeader: wire.Data{1}})
	if !errors.Is(err, conn.ErrConnectionClosed) || !sc.IsClosed() {
		t.Fatalf("expected connection closure, got %v", err)
	}
	select {
	case <-called:
		t.Fatal("malformed header reached business handler")
	default:
	}
}

func TestSlaveConnRejectsInvalidBusinessInput(t *testing.T) {
	sc, _ := newSlaveTestPair(t, big.NewInt(1), nil, nil)
	if err := sc.SendAddRootBlock(slaveTestContext(t), nil); err == nil {
		t.Fatal("nil root block accepted")
	}
	for _, id := range []*big.Int{nil, new(big.Int), big.NewInt(-1), new(big.Int).Lsh(big.NewInt(1), 256)} {
		if err := sc.SendConnectToSlaves(slaveTestContext(t), []qkcnet.SlaveInfo{{Host: "127.0.0.1", Port: 1, ChainID: id}}); err == nil {
			t.Fatalf("invalid chain ID accepted: %v", id)
		}
	}
	for _, slave := range []qkcnet.SlaveInfo{{Port: 1, ChainID: big.NewInt(2)}, {Host: "127.0.0.1", ChainID: big.NewInt(2)}} {
		if err := sc.SendConnectToSlaves(slaveTestContext(t), []qkcnet.SlaveInfo{slave}); err == nil {
			t.Fatalf("invalid slave address accepted: %+v", slave)
		}
	}
	if sc.IsClosed() {
		t.Fatal("invalid business input closed connection")
	}
}
