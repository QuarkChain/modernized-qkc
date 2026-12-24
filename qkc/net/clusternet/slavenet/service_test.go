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

package slavenet

import (
	"context"
	"errors"
	"maps"
	"math/big"
	"net"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/rawdb"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/event"
	"github.com/ethereum/go-ethereum/params"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
)

var (
	_ SlaveBackend        = (*serviceBackend)(nil)
	_ shard.ClusterClient = (*Service)(nil)
)

type serviceBackend struct {
	testutil.SlaveBackendAdapter
	inits      atomic.Int32
	initErr    error
	rootErr    error
	roots      atomic.Int32
	deposits   chan common.Hash
	entered    chan struct{}
	release    chan struct{}
	closed     func(uint64)
	syncBlocks func(context.Context, []common.Hash, uint64) error
}

func (b *serviceBackend) SyncShardBlocks(ctx context.Context, hashes []common.Hash, peerID uint64) error {
	return b.syncBlocks(ctx, hashes, peerID)
}

func TestServiceSyncShardBlocksCancelsOnMasterClose(t *testing.T) {
	entered := make(chan struct{})
	finished := make(chan struct{})
	backend := &serviceBackend{syncBlocks: func(ctx context.Context, _ []common.Hash, _ uint64) error {
		close(entered)
		<-ctx.Done()
		close(finished)
		return ctx.Err()
	}}
	s := newTestService(t, 1, backend, func() {})
	master := serviceMaster(t, s, nil)
	go master.SendRPC(t.Context(), byte(wire.ClusterOpSyncShardBlocksRequest), &wire.SyncShardBlocksRequest{ClusterPeerID: 42})
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("sync handler did not start")
	}
	master.Close()
	select {
	case <-finished:
	case <-time.After(5 * time.Second):
		t.Fatal("master close did not cancel sync handler")
	}
}

type serviceShardBackend struct {
	testutil.SlaveBackendAdapter
	shard *shard.Shard
}

func (b *serviceShardBackend) Init(root *qkctypes.RootBlock) error {
	return b.shard.Init(root)
}

func (b *serviceShardBackend) GetUnconfirmedHeaderList() ([]*types.Header, error) {
	return b.shard.GetUnconfirmedHeaderList()
}

func (b *serviceBackend) HandlePeerClosed(peerID uint64) {
	if b.closed != nil {
		b.closed(peerID)
	}
}

func (b *serviceBackend) GetShardBlocks([]common.Hash) ([]*types.Block, error) {
	if b.entered == nil {
		return nil, errors.New("unexpected GetShardBlocks")
	}
	close(b.entered)
	<-b.release
	return nil, nil
}

func (b *serviceBackend) Init(*qkctypes.RootBlock) error { b.inits.Add(1); return b.initErr }
func (b *serviceBackend) AddRootBlock(*qkctypes.RootBlock) (bool, error) {
	b.roots.Add(1)
	if b.entered != nil {
		close(b.entered)
		<-b.release
	}
	return false, b.rootErr
}
func (b *serviceBackend) GetRootChainStakes(common.Address, common.Hash) (*uint256.Int, common.Address, error) {
	return uint256.NewInt(42), common.Address{1}, nil
}

func (*serviceBackend) GetUnconfirmedHeaderList() ([]*types.Header, error) { return nil, nil }

func (b *serviceBackend) AddXshardTxList(hash common.Hash, _ []*types.DepositTx) error {
	if b.entered != nil {
		close(b.entered)
		<-b.release
	}
	if b.deposits != nil {
		b.deposits <- hash
	}
	return nil
}

func newTestService(t *testing.T, id int64, backend *serviceBackend, shutdown func()) *Service {
	t.Helper()
	// The owner schedules shutdown asynchronously; Service deduplicates failures.
	requestShutdown := func() { go shutdown() }
	s, err := NewService(ServiceConfig{ListenAddr: "127.0.0.1:0", LocalChainID: big.NewInt(id), ConfiguredChainIDs: []*big.Int{big.NewInt(1), big.NewInt(2)}, Shutdown: requestShutdown}, backend)
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	return s
}

func serviceMaster(t *testing.T, s *Service, handler conn.TypedHandler) *conn.BaseConn {
	t.Helper()
	nc, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	transport, err := conn.NewMasterSlaveTransport(nc)
	if err != nil {
		t.Fatal(err)
	}
	if handler == nil {
		handler = func(wire.SSZMessage) (wire.SSZMessage, error) {
			return &wire.AddShardBlockHeaderResponse{ErrorCode: 9}, nil
		}
	}
	remote := conn.NewBaseConn(conn.Config{
		Transport:   transport,
		Serializers: conn.ClusterSerializers(),
		NonRPCOps:   conn.ClusterNonRPCOps(),
		Handlers:    map[byte]conn.TypedHandler{byte(wire.ClusterOpAddShardBlockHeaderRequest): handler},
	})
	remote.Start()
	t.Cleanup(remote.Close)
	// A round trip ensures that the Master slot is assigned before xshard dials.
	serviceRPC(t, remote, wire.ClusterOpPing, &wire.PingRequest{})
	return remote
}

func serviceRPC(t *testing.T, remote *conn.BaseConn, op wire.ClusterOp, req wire.SSZMessage) wire.SSZMessage {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	resp, err := remote.SendRPC(ctx, byte(op), req)
	if err != nil {
		t.Fatal(err)
	}
	return resp
}

func initializeService(t *testing.T, remote *conn.BaseConn) []byte {
	t.Helper()
	root := qkctypes.NewRootBlockWithHeader(&qkctypes.RootBlockHeader{})
	data, err := root.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	serviceRPC(t, remote, wire.ClusterOpPing, &wire.PingRequest{HasRootTip: true, RootTip: data})
	return data
}

func TestServiceRecreatesVirtualConnAfterDestroyResponse(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	closed := make(chan uint64, 1)
	backend := &serviceBackend{
		entered: entered, release: release,
		closed: func(peerID uint64) { closed <- peerID },
	}
	service := newTestService(t, 1, backend, noopShutdown)
	master := serviceMaster(t, service, nil)
	const peerID = 7
	request := &wire.CreateVirtualConnRequest{ClusterPeerID: peerID}
	serviceRPC(t, master, wire.ClusterOpCreateVirtualConnRequest, request)
	old := service.virtualManager.Lookup(peerID)
	if old == nil {
		t.Fatal("create response arrived before the route was registered")
	}
	payload, err := (&wire.GetShardBlocksRequest{Hashes: []common.Hash{{1}}}).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	if err := old.HandleFrame(&wire.ClusterFrame{ClusterPeerID: peerID, Opcode: byte(wire.CommandOpGetShardBlocksRequest), RPCID: 1, Payload: payload}); err != nil {
		t.Fatal(err)
	}
	virtualAwait(t, entered)
	serviceRPC(t, master, wire.ClusterOpDestroyVirtualConnRequest, &wire.DestroyVirtualConnRequest{ClusterPeerID: peerID})
	if virtualAwait(t, closed) != peerID || !master.IsActive() {
		t.Fatal("destroy lost the peer callback or closed the shared master connection")
	}
	if service.virtualManager.Lookup(peerID) != nil || !old.IsClosed() {
		t.Fatal("destroy response arrived before the route was removed and closed")
	}
	serviceRPC(t, master, wire.ClusterOpCreateVirtualConnRequest, request)
	if peer := service.virtualManager.Lookup(peerID); peer == nil || peer == old {
		t.Fatal("expected a new virtual connection")
	}
}

func TestVirtualConnCloseReports(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		local, remote := net.Pipe()
		defer remote.Close()
		manager := NewVirtualConnManager()
		service := &Service{virtualManager: manager, backend: &serviceBackend{}}
		master, err := NewMasterConn(MasterConnConfig{
			Conn: local, LocalChainID: big.NewInt(1), Handler: service,
			CommHandler: service, VirtualConnResolver: manager,
		})
		if err != nil {
			t.Fatal(err)
		}
		service.master = master
		master.Start()
		defer master.Close()
		defer manager.Close()
		const peerID = 7
		if err := master.SendClosePeer(0); err == nil {
			t.Fatal("accepted zero peer ID")
		}
		if err := service.CreateVirtualConn(peerID); err != nil {
			t.Fatal(err)
		}
		// An invalid RPC ID closes the virtual connection and reports its peer.
		virtualSend(t, remote, peerID, byte(wire.CommandOpGetShardBlocksRequest), 0, &wire.GetShardBlocksRequest{})
		synctest.Wait()
		if manager.Lookup(peerID) != nil {
			t.Fatal("failed route still registered")
		}
		frame := virtualRead(t, remote)
		var command wire.ClosePeerCommand
		if frame.ClusterPeerID != 0 || frame.RPCID != 0 || frame.Opcode != byte(wire.ClusterOpClosePeerCommand) || command.UnmarshalSSZ(frame.Payload) != nil || command.ClusterPeerID != peerID {
			t.Fatalf("invalid close report: %+v", frame)
		}
		destroy := &wire.DestroyVirtualConnRequest{ClusterPeerID: peerID}
		virtualSend(t, remote, 0, byte(wire.ClusterOpDestroyVirtualConnRequest), 1, destroy)
		if ack := virtualRead(t, remote); ack.Opcode != byte(wire.ClusterOpDestroyVirtualConnResponse) || ack.RPCID != 1 {
			t.Fatalf("unexpected destroy ACK: %+v", ack)
		}
		// Normal destruction must not send a close command.
		if err := service.CreateVirtualConn(peerID); err != nil {
			t.Fatal(err)
		}
		virtualSend(t, remote, 0, byte(wire.ClusterOpDestroyVirtualConnRequest), 2, destroy)
		if ack := virtualRead(t, remote); ack.Opcode != byte(wire.ClusterOpDestroyVirtualConnResponse) || ack.RPCID != 2 {
			t.Fatalf("unexpected frame on normal destroy: %+v", ack)
		}
		if err := service.CreateVirtualConn(peerID); err != nil {
			t.Fatal(err)
		}
		// Closing a registered route directly must report its peer exactly once.
		peer := manager.Lookup(peerID)
		peer.Close()
		peer.Close()
		synctest.Wait()
		if manager.Lookup(peerID) != nil {
			t.Fatal("closed route still registered")
		}
		frame = virtualRead(t, remote)
		if frame.ClusterPeerID != 0 || frame.RPCID != 0 || frame.Opcode != byte(wire.ClusterOpClosePeerCommand) || command.UnmarshalSSZ(frame.Payload) != nil || command.ClusterPeerID != peerID {
			t.Fatalf("invalid report after local close: %+v", frame)
		}
		virtualSend(t, remote, 0, byte(wire.ClusterOpDestroyVirtualConnRequest), 3, destroy)
		if ack := virtualRead(t, remote); ack.Opcode != byte(wire.ClusterOpDestroyVirtualConnResponse) || ack.RPCID != 3 {
			t.Fatalf("unexpected frame after local close: %+v", ack)
		}
		// Shutdown must not send a close command.
		if err := service.CreateVirtualConn(peerID); err != nil {
			t.Fatal(err)
		}
		manager.Close()
		synctest.Wait()
		virtualPing(t, remote, 4)
		manager.WaitHandlers()
	})
}

func TestServiceBroadcastNewTip(t *testing.T) {
	master, remote, _ := virtualMaster(t)
	service := &Service{backend: &serviceBackend{}, virtualManager: NewVirtualConnManager()}
	t.Cleanup(func() {
		service.virtualManager.Close()
		service.virtualManager.WaitHandlers()
	})
	root := &qkctypes.RootBlockHeader{Number: 20, TotalDifficulty: *uint256.NewInt(10)}
	header := virtualHeader(5)
	if err := service.BroadcastNewTip(nil, header); err == nil {
		t.Fatal("nil root tip accepted")
	}
	if err := service.BroadcastNewTip(root, nil); err == nil {
		t.Fatal("nil shard tip accepted")
	}
	if err := service.BroadcastNewTip(root, header); err != nil {
		t.Fatalf("broadcast without peers: %v", err)
	}
	rootAhead := qkctypes.CopyRootBlockHeader(root)
	rootAhead.TotalDifficulty.SetUint64(11)
	rootBehind := qkctypes.CopyRootBlockHeader(root)
	rootBehind.TotalDifficulty.SetUint64(9)
	rootFork := qkctypes.CopyRootBlockHeader(root)
	rootFork.Number++
	shardFork := types.CopyHeader(header)
	shardFork.Extra = []byte{1}
	recipients := make(map[uint64]bool)
	for index, test := range []struct {
		root  *qkctypes.RootBlockHeader
		shard *types.Header
		send  bool
	}{
		{send: true},
		{root: rootAhead, shard: virtualHeader(1)},
		{root: root, shard: virtualHeader(6)},
		{root: root, shard: header},
		{root: root, shard: virtualHeader(4), send: true},
		{root: root, shard: shardFork, send: true},
		{root: rootFork, shard: virtualHeader(6), send: true},
		{root: rootBehind, shard: virtualHeader(6), send: true},
		{send: true},
	} {
		peerID := uint64(index + 1)
		if err := service.virtualManager.Create(VirtualConnConfig{
			ClusterPeerID: peerID, MasterConn: master, Handler: &virtualConnHandler{},
		}); err != nil {
			t.Fatal(err)
		}
		peer := service.virtualManager.Lookup(peerID)
		peer.tipMu.Lock()
		peer.lastTip = peerTip{RootTip: test.root, ShardTip: test.shard}
		peer.tipMu.Unlock()
		if test.send {
			recipients[peerID] = true
		}
	}
	service.DestroyVirtualConn(9)
	delete(recipients, 9)
	for range 2 {
		result := make(chan error, 1)
		go func() { result <- service.BroadcastNewTip(root, header) }()
		if err := virtualAwait(t, result); err != nil {
			t.Fatal(err)
		}
		seen := make(map[uint64]bool)
		for range recipients {
			frame := virtualRead(t, remote)
			if frame.Opcode != byte(wire.CommandOpNewTip) || frame.RPCID != 0 {
				t.Fatalf("unexpected tip frame: %+v", frame)
			}
			var command wire.NewTipCommand
			if err := command.UnmarshalSSZ(frame.Payload); err != nil {
				t.Fatal(err)
			}
			var gotRoot qkctypes.RootBlockHeader
			if err := gotRoot.UnmarshalSSZ(command.RootTip); err != nil {
				t.Fatal(err)
			}
			var gotShard types.Header
			if err := rlp.DecodeBytes(command.ShardTip, &gotShard); err != nil {
				t.Fatal(err)
			}
			if gotRoot.Hash() != root.Hash() || gotShard.Hash() != header.Hash() {
				t.Fatal("broadcast tips changed")
			}
			seen[frame.ClusterPeerID] = true
		}
		if !maps.Equal(seen, recipients) {
			t.Fatalf("tip recipients %v, want %v", seen, recipients)
		}
	}
	service.virtualManager.Close()
	if err := service.BroadcastNewTip(root, header); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("broadcast after close: %v", err)
	}
}

// TestServiceBroadcastsTransactionEvents verifies that the slave service
// forwards pool events as transaction announcements and unsubscribes from
// the pool on shutdown.
func TestServiceBroadcastsTransactionEvents(t *testing.T) {
	master, remote, _ := virtualMaster(t)
	var events event.Feed
	chainID := big.NewInt(1)
	service, err := NewService(ServiceConfig{
		ListenAddr: "127.0.0.1:0", LocalChainID: chainID,
		ConfiguredChainIDs: []*big.Int{chainID},
		Shutdown:           func() {},
		SubscribeTransactions: func(ch chan<- core.NewTxsEvent, _ bool) event.Subscription {
			return events.Subscribe(ch)
		},
	}, &serviceBackend{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { service.Stop() })
	if err := service.Start(); err != nil {
		t.Fatal(err)
	}
	if err := service.virtualManager.Create(VirtualConnConfig{
		ClusterPeerID: 7, MasterConn: master, Handler: &virtualConnHandler{},
	}); err != nil {
		t.Fatal(err)
	}

	tx := types.NewTx(&types.LegacyTx{Gas: 21000})
	poolEvent := core.NewTxsEvent{Txs: types.Transactions{tx}}
	if n := events.Send(poolEvent); n != 1 {
		t.Fatalf("pool event reached %d subscribers, want 1", n)
	}
	frame := virtualRead(t, remote)
	if frame.ClusterPeerID != 7 || frame.Opcode != byte(wire.CommandOpNewTransactions) || frame.RPCID != 0 {
		t.Fatalf("unexpected transaction frame: %+v", frame)
	}
	var command wire.NewTransactionsCommand
	if err := command.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	var txs types.Transactions
	if err := rlp.DecodeBytes(command.Transactions, &txs); err != nil {
		t.Fatal(err)
	}
	if len(txs) != 1 || txs[0].Hash() != tx.Hash() {
		t.Fatalf("unexpected transactions: %v", txs)
	}
	service.Stop()
	if n := events.Send(poolEvent); n != 0 {
		t.Fatalf("pool event reached %d subscribers after shutdown, want 0", n)
	}
}

func TestServiceBroadcastTransactions(t *testing.T) {
	master, remote, _ := virtualMaster(t)
	service := &Service{backend: &serviceBackend{}, virtualManager: NewVirtualConnManager()}
	t.Cleanup(func() {
		service.virtualManager.Close()
		service.virtualManager.WaitHandlers()
	})
	for _, peerID := range []uint64{7, 8, 9} {
		if err := service.virtualManager.Create(VirtualConnConfig{
			ClusterPeerID: peerID, MasterConn: master, Handler: &virtualConnHandler{},
		}); err != nil {
			t.Fatal(err)
		}
	}
	service.DestroyVirtualConn(9)
	var transactions types.Transactions
	for nonce, test := range []struct {
		knownPeer uint64
		want      map[uint64]bool
	}{
		{knownPeer: 7, want: map[uint64]bool{8: true}},
		{want: map[uint64]bool{7: true, 8: true}},
	} {
		transactions = types.Transactions{types.NewTx(&types.LegacyTx{Gas: 21000, Nonce: uint64(nonce)})}
		if test.knownPeer != 0 {
			service.virtualManager.Lookup(test.knownPeer).markTransactionsKnown(transactions)
		}
		result := make(chan error, 1)
		go func() { result <- service.BroadcastTransactions(transactions) }()
		if err := virtualAwait(t, result); err != nil {
			t.Fatal(err)
		}
		seen := make(map[uint64]bool)
		for range test.want {
			frame := virtualRead(t, remote)
			if frame.Opcode != byte(wire.CommandOpNewTransactions) || frame.RPCID != 0 {
				t.Fatalf("unexpected transaction frame: %+v", frame)
			}
			seen[frame.ClusterPeerID] = true
		}
		if !maps.Equal(seen, test.want) {
			t.Fatalf("transaction recipients %v, want %v", seen, test.want)
		}
	}
	service.virtualManager.Close()
	if err := service.BroadcastTransactions(transactions); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("broadcast after close: %v", err)
	}
}

func TestVirtualConnManagerBroadcastIgnoresPeerErrors(t *testing.T) {
	master, _, registry := virtualMaster(t)
	manager := NewVirtualConnManager()
	for _, peerID := range []uint64{7, 8, 9} {
		manager.conns[peerID] = virtualConn(t, master, registry, peerID, &virtualConnHandler{})
	}
	manager.conns[9].Close()
	started := make(chan uint64, 3)
	release := make(chan struct{})
	defer close(release)
	result := make(chan error, 1)
	go func() {
		result <- manager.broadcast(func(peer *VirtualConn) error {
			started <- peer.ClusterPeerID()
			if peer.ClusterPeerID() == 7 {
				<-release
			}
			return errors.New("broadcast failed")
		})
	}()
	if err := virtualAwait(t, result); err != nil {
		t.Fatal(err)
	}
	seen := make(map[uint64]bool)
	for range 2 {
		seen[virtualAwait(t, started)] = true
	}
	if !maps.Equal(seen, map[uint64]bool{7: true, 8: true}) {
		t.Fatalf("broadcast recipients: %v", seen)
	}
	manager.Destroy(7)
}

func TestServiceClusterRoundTrip(t *testing.T) {
	aBackend := &serviceBackend{rootErr: &wire.RemoteError{Code: 9}}
	bBackend := &serviceBackend{deposits: make(chan common.Hash, 1)}
	shutdown := make(chan struct{})
	a, b := newTestService(t, 1, aBackend, func() { close(shutdown) }), newTestService(t, 2, bBackend, noopShutdown)
	am, bm := serviceMaster(t, a, nil), serviceMaster(t, b, nil)
	if aBackend.inits.Load() != 0 || bBackend.inits.Load() != 0 {
		t.Fatal("initial PING must not initialize shards")
	}

	// Ask the service to connect through the real Master topology handler.
	addr := b.Addr().(*net.TCPAddr)
	response := serviceRPC(t, am, wire.ClusterOpConnectToSlavesRequest, &wire.ConnectToSlavesRequest{
		SlaveInfoList: []*wire.SlaveInfo{{Host: []byte("127.0.0.1"), Port: uint16(addr.Port), ChainID: uint256.Int{2}}},
	}).(*wire.ConnectToSlavesResponse)
	if len(response.ResultList) != 1 || len(response.ResultList[0]) != 0 {
		t.Fatalf("dial response: %+v", response)
	}
	if aBackend.inits.Load() != 0 || bBackend.inits.Load() != 0 {
		t.Fatal("interconnection must not initialize shards")
	}
	// Only the subsequent PING(rootTip) initializes each already constructed shard.
	root := initializeService(t, am)
	initializeService(t, bm)
	if aBackend.inits.Load() != 1 || bBackend.inits.Load() != 1 {
		t.Fatal("root PING did not initialize shards")
	}
	hash := common.Hash{3}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if err := a.BroadcastXShardTxList(ctx, big.NewInt(2), hash, nil); err != nil {
		t.Fatal(err)
	}
	select {
	case got := <-bBackend.deposits:
		if got != hash {
			t.Fatalf("deposit block hash: %v", got)
		}
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}

	err := a.SendShardBlockHeaderToMaster(ctx, &types.Header{Number: big.NewInt(1), Difficulty: big.NewInt(1)}, uint256.NewInt(7))
	var remoteErr *wire.RemoteError
	if !errors.As(err, &remoteErr) || remoteErr.Code != 9 {
		t.Fatalf("master rejection lost: %v", err)
	}
	if err := a.BroadcastXShardTxList(ctx, big.NewInt(3), hash, nil); err == nil {
		t.Fatal("missing connection accepted")
	}

	result := serviceRPC(t, am, wire.ClusterOpAddRootBlockRequest, &wire.AddRootBlockRequest{RootBlock: root}).(*wire.AddRootBlockResponse)
	if result.ErrorCode != 9 || aBackend.roots.Load() != 1 {
		t.Fatal("backend failure was not returned")
	}
	// Business rejection must leave the connection usable.
	stakes := serviceRPC(t, am, wire.ClusterOpGetRootChainStakesRequest, &wire.GetRootChainStakesRequest{}).(*wire.GetRootChainStakesResponse)
	if stakes.ErrorCode != 0 || stakes.Stakes[0] != 42 || stakes.Signer != (common.Address{1}) {
		t.Fatalf("stakes adapter: %+v", stakes)
	}
	headers := serviceRPC(t, am, wire.ClusterOpGetUnconfirmedHeadersRequest, &wire.GetUnconfirmedHeadersRequest{}).(*wire.GetUnconfirmedHeadersResponse)
	if headers.ErrorCode != 0 || len(headers.HeaderList) != 0 {
		t.Fatalf("headers adapter: %+v", headers)
	}

	am.Close()
	select {
	case <-shutdown:
	case <-ctx.Done():
		t.Fatal("master loss did not notify owner")
	}
}

func TestServiceBackendErrorClosesConnection(t *testing.T) {
	backend := &serviceBackend{rootErr: errors.New("unknown root parent")}
	s := newTestService(t, 1, backend, noopShutdown)
	remote := serviceMaster(t, s, nil)
	root := initializeService(t, remote)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	if _, err := remote.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: root}); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("expected connection closure, got %v", err)
	}
	if got := backend.roots.Load(); got != 1 {
		t.Fatalf("AddRootBlock called %d times, want 1", got)
	}
	select {
	case <-remote.WaitUntilClosed():
	case <-ctx.Done():
		t.Fatal("backend failure did not close connection")
	}
}

func TestServiceStopWaitsForBackend(t *testing.T) {
	backend := &serviceBackend{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(backend.release) }) }
	defer release()
	s := newTestService(t, 1, backend, noopShutdown)
	remote := serviceMaster(t, s, nil)
	root := initializeService(t, remote)
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		_, err := remote.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: root})
		done <- err
	}()
	select {
	case <-backend.entered:
	case <-time.After(5 * time.Second):
		t.Fatal("backend not called")
	}
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	// Listener closure proves Stop has disabled admission before waiting.
	listenerClosed := make(chan error, 1)
	go func() {
		_, err := s.listener.Accept()
		listenerClosed <- err
	}()
	select {
	case err := <-listenerClosed:
		if !errors.Is(err, net.ErrClosed) {
			t.Fatalf("listener close error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not close listener")
	}
	select {
	case <-stopped:
		t.Fatal("Stop returned while backend was running")
	default:
	}
	select {
	case err := <-done:
		if !errors.Is(err, conn.ErrConnectionClosed) {
			t.Fatalf("pending request after stopping: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("Stop did not close master connection")
	}
	if _, err := remote.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: root}); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("new request after stopping: %v", err)
	}
	release()

	select {
	case <-stopped:
	case <-time.After(5 * time.Second):
		t.Fatal("Stop did not return after backend finished")
	}
}

// Even a connection rejected before PING may have dispatched a business call.
func TestServiceStopWaitsForRejectedXshardHandlers(t *testing.T) {
	backend := &serviceBackend{entered: make(chan struct{}), release: make(chan struct{})}
	var releaseOnce sync.Once
	release := func() { releaseOnce.Do(func() { close(backend.release) }) }
	defer release()
	s := newTestService(t, 1, backend, noopShutdown)
	serviceMaster(t, s, nil)
	nc, err := net.Dial("tcp", s.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	peer, err := newXshardConn(nc, big.NewInt(2), big.NewInt(1), true, &serviceBackend{}, nil)
	if err != nil {
		nc.Close()
		t.Fatal(err)
	}
	peer.Start()
	defer peer.Close()
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	result := make(chan error, 1)
	go func() { result <- peer.SendAddXshardTxList(ctx, common.Hash{}, nil) }()
	select {
	case <-backend.entered:
	case <-ctx.Done():
		t.Fatal("xshard handler not entered")
	}
	// No PING was sent. Closing causes handshake rejection and index removal.
	peer.Close()
	for {
		s.xshardManager.mu.RLock()
		remaining := len(s.xshardManager.connections)
		s.xshardManager.mu.RUnlock()
		if remaining == 0 {
			break
		}
		select {
		case <-ctx.Done():
			t.Fatal("closed handshaking connection was not removed")
		case <-time.After(time.Millisecond):
		}
	}
	stopped := make(chan struct{})
	go func() { s.Stop(); close(stopped) }()
	select {
	case <-stopped:
		t.Fatal("Stop missed handler on rejected connection")
	case <-time.After(20 * time.Millisecond):
	}
	release()
	select {
	case <-stopped:
	case <-ctx.Done():
		t.Fatal("Stop did not finish after xshard handler returned")
	}
	select {
	case err := <-result:
		if !errors.Is(err, conn.ErrConnectionClosed) {
			t.Fatalf("closed request: %v", err)
		}
	case <-ctx.Done():
		t.Fatal("pending RPC was not closed")
	}
}

func TestServiceStopDoesNotRequestShutdown(t *testing.T) {
	var calls atomic.Int32
	s, err := NewService(ServiceConfig{ListenAddr: "127.0.0.1:0", LocalChainID: big.NewInt(1), ConfiguredChainIDs: []*big.Int{big.NewInt(1)}, Shutdown: func() { calls.Add(1) }}, &serviceBackend{})
	if err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	serviceMaster(t, s, nil)
	s.Stop()
	// Exercise late notifications too, irrespective of watcher scheduling.
	s.shutdown()
	s.shutdown()
	if calls.Load() != 0 {
		t.Fatalf("normal Stop requested shutdown %d times", calls.Load())
	}
}

type serviceAcceptListener struct {
	net.Listener
	accept func() (net.Conn, error)
}

func (l serviceAcceptListener) Accept() (net.Conn, error) { return l.accept() }

func TestServiceAcceptErrors(t *testing.T) {
	for _, errno := range []syscall.Errno{syscall.EMFILE, syscall.ENFILE, syscall.ECONNABORTED} {
		t.Run(errno.Error(), func(t *testing.T) {
			var shutdowns int
			s, err := NewService(ServiceConfig{
				ListenAddr: "127.0.0.1:0", LocalChainID: big.NewInt(1),
				ConfiguredChainIDs: []*big.Int{big.NewInt(1)},
				Shutdown:           func() { shutdowns++ },
			}, &serviceBackend{})
			if err != nil {
				t.Fatal(err)
			}
			defer s.Stop()
			nc, peer := net.Pipe()
			defer nc.Close()
			defer peer.Close()
			var accepts int
			s.acceptLoop(serviceAcceptListener{accept: func() (net.Conn, error) {
				accepts++
				switch accepts {
				case 1:
					return nil, &net.OpError{Op: "accept", Net: "tcp", Err: errno}
				case 2:
					if shutdowns != 0 {
						t.Fatal("aborted connection requested shutdown")
					}
					return nc, nil
				default:
					return nil, errors.New("permanent accept failure")
				}
			}})
			if errno == syscall.ECONNABORTED {
				if accepts != 3 || s.master == nil {
					t.Fatalf("did not resume accepting: accepts=%d, master=%v", accepts, s.master)
				}
			} else if accepts != 1 || s.master != nil {
				t.Fatalf("resource exhaustion did not stop accepting: accepts=%d, master=%v", accepts, s.master)
			}
			if shutdowns != 1 {
				t.Fatalf("permanent accept error requested shutdown %d times", shutdowns)
			}
		})
	}
}

func TestServiceStopClosesPendingRPC(t *testing.T) {
	entered, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	shutdown := make(chan struct{})
	s := newTestService(t, 1, &serviceBackend{}, func() { close(shutdown) })
	remote := serviceMaster(t, s, func(wire.SSZMessage) (wire.SSZMessage, error) {
		close(entered)
		<-release
		return &wire.AddShardBlockHeaderResponse{}, nil
	})
	initializeService(t, remote)
	result := make(chan error, 1)
	go func() {
		result <- s.SendShardBlockHeaderToMaster(context.Background(), &types.Header{Number: big.NewInt(1), Difficulty: big.NewInt(1)}, nil)
	}()
	select {
	case <-entered:
	case <-time.After(5 * time.Second):
		t.Fatal("master did not receive report")
	}
	s.Stop()
	select {
	case err := <-result:
		if !errors.Is(err, conn.ErrConnectionClosed) {
			t.Fatalf("pending RPC error: %v", err)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("pending RPC not canceled")
	}
}

func TestServiceAssembly(t *testing.T) {
	cfg := ServiceConfig{ListenAddr: "127.0.0.1:0", LocalChainID: big.NewInt(1), ConfiguredChainIDs: []*big.Int{big.NewInt(1)}, Shutdown: noopShutdown}
	if _, err := NewService(cfg, nil); err == nil {
		t.Fatal("constructed with nil backend")
	}
	backend := &serviceBackend{}
	s, err := NewService(cfg, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	if s.Addr() != nil {
		t.Fatal("constructor opened listener")
	}
	if s.backend != backend {
		t.Fatal("constructor did not bind backend")
	}
	cfg.LocalChainID.SetInt64(99)
	if s.cfg.LocalChainID.Int64() != 1 {
		t.Fatal("configuration ID was not copied")
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err == nil {
		t.Fatal("started twice")
	}
	s.Stop()
	if err := s.Start(); err == nil {
		t.Fatal("restarted stopped service")
	}
}

func TestServiceStartListenFailure(t *testing.T) {
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	defer listener.Close()
	backend := &serviceBackend{}
	s, err := NewService(ServiceConfig{ListenAddr: listener.Addr().String(), LocalChainID: big.NewInt(1), ConfiguredChainIDs: []*big.Int{big.NewInt(1)}, Shutdown: noopShutdown}, backend)
	if err != nil {
		t.Fatal(err)
	}
	defer s.Stop()
	if err := s.Start(); err == nil {
		t.Fatal("started on occupied address")
	}
	if s.backend != backend || s.Addr() != nil {
		t.Fatal("failed start changed backend or retained listener")
	}
	listener.Close()
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	if s.backend != backend {
		t.Fatal("retry changed backend")
	}
}

func TestServiceInitializationErrorClosesConnection(t *testing.T) {
	for _, initErr := range []error{errors.New("checkpoint unavailable"), &wire.RemoteError{Code: 9}} {
		t.Run(initErr.Error(), func(t *testing.T) {
			backend := &serviceBackend{initErr: initErr}
			shutdown := make(chan struct{}, 1)
			s := newTestService(t, 1, backend, func() {
				select {
				case shutdown <- struct{}{}:
				default:
				}
			})
			remote := serviceMaster(t, s, nil)
			root := qkctypes.NewRootBlockWithHeader(&qkctypes.RootBlockHeader{})
			data, err := root.MarshalSSZ()
			if err != nil {
				t.Fatal(err)
			}
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if _, err := remote.SendRPC(ctx, byte(wire.ClusterOpPing), &wire.PingRequest{HasRootTip: true, RootTip: data}); err == nil {
				t.Fatal("initialization failure accepted")
			}
			select {
			case <-remote.WaitUntilClosed():
			case <-ctx.Done():
				t.Fatal("initialization failure did not close connection")
			}
			select {
			case <-shutdown:
			case <-ctx.Done():
				t.Fatal("initialization failure did not request shutdown")
			}
			if backend.inits.Load() != 1 {
				t.Fatal("initialization was not forwarded once")
			}
		})
	}
}

// Fault notification must reach the owner before an in-flight business call
// completes. The owner asynchronously stops Service and only then releases
// business resources. Duplicate socket notifications must not repeat cleanup.
func TestServiceFailureShutdown(t *testing.T) {
	for _, failure := range []string{"master", "xshard", "listener", "simultaneous", "owner"} {
		t.Run(failure, func(t *testing.T) {
			backend := &serviceBackend{entered: make(chan struct{}), release: make(chan struct{})}
			var calls atomic.Int32
			done := make(chan struct{})
			requested := make(chan struct{})
			var a *Service
			a = newTestService(t, 1, backend, func() {
				calls.Add(1)
				close(requested)
				a.Stop()
				close(done)
			})
			b := newTestService(t, 2, &serviceBackend{}, noopShutdown)
			am := serviceMaster(t, a, nil)
			serviceMaster(t, b, nil)
			addr := b.Addr().(*net.TCPAddr)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			if err := a.DialToSlave(ctx, qkcnet.SlaveInfo{Host: "127.0.0.1", Port: uint16(addr.Port), ChainID: big.NewInt(2)}); err != nil {
				t.Fatal(err)
			}
			peer := a.xshardManager.Lookup(big.NewInt(2))
			// Keep a business request running while communication shuts down.
			// Cleanup also releases it if an assertion fails.
			var releaseOnce sync.Once
			release := func() { releaseOnce.Do(func() { close(backend.release) }) }
			defer release()
			root := initializeService(t, am)
			result := make(chan error, 1)
			go func() {
				_, err := am.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), &wire.AddRootBlockRequest{RootBlock: root})
				result <- err
			}()
			select {
			case <-backend.entered:
			case <-ctx.Done():
				t.Fatal("backend not entered")
			}
			switch failure {
			case "master":
				am.Close()
			case "xshard":
				peer.Close()
			case "listener":
				a.listener.Close()
			case "simultaneous":
				var closes sync.WaitGroup
				closes.Add(2)
				go func() { defer closes.Done(); am.Close() }()
				go func() { defer closes.Done(); peer.Close() }()
				closes.Wait()
			case "owner":
				a.shutdown()
			}
			select {
			case <-requested:
			case <-ctx.Done():
				t.Fatal("owner not notified while backend was still running")
			}
			select {
			case <-done:
				t.Fatal("Stop returned while backend was still running")
			default:
			}
			select {
			case err := <-result:
				if !errors.Is(err, conn.ErrConnectionClosed) {
					t.Fatalf("pending request after failure: %v", err)
				}
			case <-ctx.Done():
				t.Fatal("pending request was not closed")
			}
			release()
			select {
			case <-done:
			case <-ctx.Done():
				t.Fatal("owner callback missing or reentrant Stop deadlocked")
			}
			if !a.master.IsClosed() || !peer.IsClosed() {
				t.Fatal("callback ran before connections closed")
			}
			if _, err := a.listener.Accept(); !errors.Is(err, net.ErrClosed) {
				t.Fatalf("listener still open: %v", err)
			}
			a.shutdown()
			a.Stop()
			if calls.Load() != 1 {
				t.Fatalf("owner shutdown calls: %d", calls.Load())
			}
		})
	}
}

func TestServiceWithShard(t *testing.T) {
	chainID := big.NewInt(10001)
	config := params.NewTestQuarkChainConfig(10001, 10001)
	handler := &serviceShardBackend{}
	s, err := NewService(ServiceConfig{
		ListenAddr: "127.0.0.1:0", LocalChainID: chainID,
		ConfiguredChainIDs: []*big.Int{chainID}, Shutdown: noopShutdown,
	}, handler)
	if err != nil {
		t.Fatal(err)
	}
	db := rawdb.NewMemoryDatabase()
	t.Cleanup(func() { db.Close() })
	alloc := core.SystemContractAllocs()
	maps.Copy(alloc, core.PoSWStakingContractAllocs(config))
	genesis := &core.Genesis{
		Config:   config,
		GasLimit: 12_000_000, Difficulty: new(big.Int), Mixhash: common.BigToHash(common.Big1),
		ExtraData: (&types.QKCExtra{
			ChainID: chainID, Cursor: types.XShardCursor{RootBlockHeight: 1},
			XShardGasLimit: 12_000_000 / params.XShardGasLimitDivisor,
		}).Encode(), Alloc: alloc,
	}
	engine, err := posw.New(config, genesis.ToBlock().Header())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { engine.Close() })
	chain, err := core.NewBlockChain(db, genesis, engine, nil)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(chain.Stop)
	backend, err := shard.New(shard.NewShardChain(db, chain, nil), s)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Stop() })
	handler.shard = backend
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	remote := serviceMaster(t, s, nil)
	if backend.RootTip() != (common.Hash{}) {
		t.Fatal("identity PING initialized shard")
	}
	root := qkctypes.NewRootBlock(&qkctypes.RootBlockHeader{
		Difficulty: *uint256.NewInt(1), TotalDifficulty: *uint256.NewInt(1),
	}, qkctypes.ShardBlockHeaders{backend.CurrentBlock()}, nil)
	encoded, err := root.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	serviceRPC(t, remote, wire.ClusterOpPing, &wire.PingRequest{HasRootTip: true, RootTip: encoded})
	if backend.RootTip() != root.Hash() {
		t.Fatal("root PING did not initialize real shard")
	}
	headers := serviceRPC(t, remote, wire.ClusterOpGetUnconfirmedHeadersRequest, &wire.GetUnconfirmedHeadersRequest{}).(*wire.GetUnconfirmedHeadersResponse)
	if headers.ErrorCode != 0 || len(headers.HeaderList) != 0 {
		t.Fatalf("genesis headers: %+v", headers)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	var remoteErr *wire.RemoteError
	if err := s.SendShardBlockHeaderToMaster(ctx, backend.CurrentBlock(), nil); !errors.As(err, &remoteErr) || remoteErr.Code != 9 {
		t.Fatalf("real shard header report: %v", err)
	}
	if err := s.Stop(); err != nil {
		t.Fatal(err)
	}
	if _, err := backend.GetUnconfirmedHeaderList(); err != nil {
		t.Fatalf("Service.Stop closed borrowed shard: %v", err)
	}
}
