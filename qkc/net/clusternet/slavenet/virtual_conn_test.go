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
	"bytes"
	"context"
	"errors"
	"math/big"
	"net"
	"reflect"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/testutil"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/stretchr/testify/require"
)

type virtualConnHandler struct {
	testutil.VirtualHandlerAdapter
	handledOpcode   atomic.Uint32
	newTip          func(uint64, *qkctypes.RootBlockHeader, *types.Header) error
	newTransactions func(uint64, types.Transactions) error
	getHeaders      func(common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error)
	getBlocks       func([]common.Hash) ([]*types.Block, error)
}

func (handler *virtualConnHandler) HandleNewTip(peerID uint64, root *qkctypes.RootBlockHeader, shard *types.Header) error {
	handler.handledOpcode.Store(uint32(wire.CommandOpNewTip))
	if handler.newTip != nil {
		return handler.newTip(peerID, root, shard)
	}
	return handler.VirtualHandlerAdapter.HandleNewTip(peerID, root, shard)
}
func (handler *virtualConnHandler) HandleNewTransactions(peerID uint64, transactions types.Transactions) error {
	handler.handledOpcode.Store(uint32(wire.CommandOpNewTransactions))
	if handler.newTransactions != nil {
		return handler.newTransactions(peerID, transactions)
	}
	return handler.VirtualHandlerAdapter.HandleNewTransactions(peerID, transactions)
}
func (handler *virtualConnHandler) GetShardHeaders(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	handler.handledOpcode.Store(uint32(wire.CommandOpGetShardHeadersRequest))
	if handler.getHeaders != nil {
		return handler.getHeaders(hash, height, limit, skip, reverse)
	}
	return handler.VirtualHandlerAdapter.GetShardHeaders(hash, height, limit, skip, reverse)
}
func (handler *virtualConnHandler) GetShardBlocks(hashes []common.Hash) ([]*types.Block, error) {
	handler.handledOpcode.Store(uint32(wire.CommandOpGetShardBlocksRequest))
	if handler.getBlocks != nil {
		return handler.getBlocks(hashes)
	}
	return handler.VirtualHandlerAdapter.GetShardBlocks(hashes)
}

type virtualConnRegistry struct {
	mu    sync.RWMutex
	peers map[uint64]*VirtualConn
}

func (registry *virtualConnRegistry) Lookup(id uint64) *VirtualConn {
	registry.mu.RLock()
	defer registry.mu.RUnlock()
	return registry.peers[id]
}
func (registry *virtualConnRegistry) add(peer *VirtualConn) {
	registry.mu.Lock()
	defer registry.mu.Unlock()
	registry.peers[peer.ClusterPeerID()] = peer
}

func virtualAwait[T any](t *testing.T, channel <-chan T) T {
	t.Helper()
	select {
	case result := <-channel:
		return result
	case <-time.After(5 * time.Second):
		t.Fatal("timed out")
		var zero T
		return zero
	}
}

func virtualMaster(t *testing.T) (*MasterConn, net.Conn, *virtualConnRegistry) {
	t.Helper()
	local, remote := net.Pipe()
	registry := &virtualConnRegistry{peers: make(map[uint64]*VirtualConn)}
	master, err := NewMasterConn(MasterConnConfig{
		Conn: local, LocalChainID: big.NewInt(1),
		Handler: &masterTestHandler{}, CommHandler: testMasterCommHandler{}, VirtualConnResolver: registry,
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := remote.SetDeadline(time.Now().Add(10 * time.Second)); err != nil {
		t.Fatal(err)
	}
	master.Start()
	t.Cleanup(func() { remote.Close(); master.Close(); master.WaitHandlers() })
	return master, remote, registry
}
func virtualConn(t *testing.T, master *MasterConn, registry *virtualConnRegistry, id uint64, handler VirtualRequestHandler) *VirtualConn {
	t.Helper()
	peer, err := NewVirtualConn(VirtualConnConfig{ClusterPeerID: id, MasterConn: master, Handler: handler})
	if err != nil {
		t.Fatal(err)
	}
	registry.add(peer)
	peer.Start()
	t.Cleanup(func() { peer.Close(); peer.WaitHandlers() })
	return peer
}
func virtualSend(t *testing.T, remote net.Conn, id uint64, opcode byte, rpcID uint64, message wire.SSZMessage) {
	t.Helper()
	payload, err := message.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	if err := wire.WriteClusterFrameWithPeerID(remote, &wire.ClusterFrame{ClusterPeerID: id, Opcode: opcode, RPCID: rpcID, Payload: payload}); err != nil {
		t.Fatal(err)
	}
}
func virtualRead(t *testing.T, remote net.Conn) *wire.ClusterFrame {
	t.Helper()
	frame, err := wire.ReadClusterFrameWithPeerID(remote)
	if err != nil {
		t.Fatal(err)
	}
	return frame
}
func virtualPing(t *testing.T, remote net.Conn, rpcID uint64) {
	t.Helper()
	virtualSend(t, remote, 0, byte(wire.ClusterOpPing), rpcID, &wire.PingRequest{})
	frame := virtualRead(t, remote)
	if frame.ClusterPeerID != 0 || frame.Opcode != byte(wire.ClusterOpPong) || frame.RPCID != rpcID {
		t.Fatalf("unexpected pong: %+v", frame)
	}
}
func virtualHeader(number int64) *types.Header {
	return &types.Header{Number: big.NewInt(number), Difficulty: big.NewInt(1), GasLimit: 1000000}
}

func TestVirtualConnLatestTip(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		master, remote, registry := virtualMaster(t)
		entered := make(chan struct{})
		release := make(chan struct{})
		releaseOlder := sync.OnceFunc(func() { close(release) })
		defer releaseOlder()
		peer := virtualConn(t, master, registry, 7, &virtualConnHandler{
			newTip: func(_ uint64, root *qkctypes.RootBlockHeader, shard *types.Header) error {
				if root.Number == 1 {
					close(entered)
					<-release
				}
				root.Number = 100
				shard.Number.SetInt64(100)
				return nil
			},
		})
		sendTip := func(number uint32) {
			root, err := (&qkctypes.RootBlockHeader{Number: number}).MarshalSSZ()
			require.NoError(t, err)
			shard, err := rlp.EncodeToBytes(virtualHeader(int64(number)))
			require.NoError(t, err)
			virtualSend(t, remote, 7, byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{RootTip: root, ShardTip: shard})
		}
		sendTip(1)
		virtualAwait(t, entered)
		snapshot := peer.tipSnapshot()
		require.NotNil(t, snapshot.RootTip)
		require.Equal(t, uint32(1), snapshot.RootTip.Number)
		sendTip(2)
		synctest.Wait()
		require.Equal(t, uint32(1), peer.tipSnapshot().RootTip.Number)
		virtualPing(t, remote, 1)
		releaseOlder()
		synctest.Wait()
		peer.Close()
		peer.WaitHandlers()
		snapshot = peer.tipSnapshot()
		require.Equal(t, uint32(2), snapshot.RootTip.Number)
		require.Equal(t, int64(2), snapshot.ShardTip.Number.Int64())
		snapshot.RootTip.Number = 3
		snapshot.ShardTip.Number.SetInt64(3)
		snapshot = peer.tipSnapshot()
		require.Equal(t, uint32(2), snapshot.RootTip.Number)
		require.Equal(t, int64(2), snapshot.ShardTip.Number.Int64())
	})
}

func TestVirtualConnConstruction(t *testing.T) {
	master, _, registry := virtualMaster(t)
	cfg := VirtualConnConfig{ClusterPeerID: 7, MasterConn: master, Handler: &virtualConnHandler{}}
	for _, invalid := range []VirtualConnConfig{
		{MasterConn: master, Handler: cfg.Handler},
		{ClusterPeerID: 7, Handler: cfg.Handler},
		{ClusterPeerID: 7, MasterConn: master},
	} {
		if _, err := NewVirtualConn(invalid); err == nil {
			t.Fatal("accepted invalid configuration")
		}
	}
	peer, err := NewVirtualConn(cfg)
	if err != nil {
		t.Fatal(err)
	}
	defer peer.Close()
	registry.add(peer)
	if peer.ClusterPeerID() != 7 || peer.RemoteAddr() != master.RemoteAddr() {
		t.Fatal("incorrect identity")
	}
	// Empty batches can be skipped even before the connection is active.
	require.NoError(t, peer.SendTransactions(nil))
	// A direct caller can bypass the pool's transaction size limit.
	oversized := types.NewTx(&types.LegacyTx{Data: make([]byte, wire.MaxP2PPayloadLen)})
	require.ErrorIs(t, peer.SendTransactions(types.Transactions{oversized}), wire.ErrInvalidFrame)
	txs := types.Transactions{types.NewTx(&types.LegacyTx{Gas: 21000})}
	if err := peer.SendTransactions(txs); !errors.Is(err, conn.ErrNotActive) {
		t.Fatal(err)
	}
	peer.Start()
	if err := peer.SendNewTip(nil, virtualHeader(1)); err == nil {
		t.Fatal("accepted nil root tip")
	}
	if err := peer.SendNewTip(&qkctypes.RootBlockHeader{}, nil); err == nil {
		t.Fatal("accepted nil shard tip")
	}
	if err := peer.SendTransactions(types.Transactions{nil}); err == nil {
		t.Fatal("accepted nil transaction")
	}
	for _, origin := range []struct {
		hash   common.Hash
		height *big.Int
	}{
		{height: big.NewInt(-1)},
		{height: new(big.Int).Lsh(big.NewInt(1), 256)},
		{hash: common.Hash{1}, height: big.NewInt(1)},
	} {
		if _, err := peer.SendGetShardHeaders(context.Background(), origin.hash, origin.height, 1, 0, false); err == nil {
			t.Fatal("accepted invalid origin")
		}
	}
	if !peer.IsActive() || !master.IsActive() {
		t.Fatal("local validation closed a connection")
	}
}

func TestVirtualConnInbound(t *testing.T) {
	master, remote, registry := virtualMaster(t)
	root := &qkctypes.RootBlockHeader{Number: 21}
	header := virtualHeader(3)
	block := types.NewBlockWithHeader(header)
	transaction := types.NewTx(&types.LegacyTx{Nonce: 4, Gas: 21000, GasPrice: big.NewInt(1), Value: big.NewInt(2)})
	calls := make(chan string, 4)
	handler := &virtualConnHandler{
		newTip: func(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
			if peerID != 7 || rootTip.Number != root.Number || shardTip.Hash() != header.Hash() {
				t.Error("incorrect tip")
			}
			calls <- "tip"
			return nil
		},
		newTransactions: func(peerID uint64, transactions types.Transactions) error {
			if peerID != 7 || len(transactions) != 1 || transactions[0].Hash() != transaction.Hash() {
				t.Error("incorrect transactions")
			}
			calls <- "transactions"
			return nil
		},
		getHeaders: func(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
			if hash != (common.Hash{}) || height == nil || height.Int64() != 3 || limit != 2 || skip != 1 || !reverse {
				t.Error("incorrect header query")
			}
			return []*types.Header{header}, nil
		},
		getBlocks: func(hashes []common.Hash) ([]*types.Block, error) {
			if !reflect.DeepEqual(hashes, []common.Hash{block.Hash()}) {
				t.Error("incorrect block query")
			}
			return []*types.Block{block}, nil
		},
	}
	peer := virtualConn(t, master, registry, 7, handler)
	rootData, err := root.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	headerData, err := rlp.EncodeToBytes(header)
	if err != nil {
		t.Fatal(err)
	}
	transactionData, err := rlp.EncodeToBytes(types.Transactions{transaction, transaction})
	if err != nil {
		t.Fatal(err)
	}
	virtualSend(t, remote, 7, byte(wire.CommandOpNewTip), 0, &wire.NewTipCommand{RootTip: rootData, ShardTip: headerData})
	if virtualAwait(t, calls) != "tip" {
		t.Fatal("tip not delivered")
	}
	virtualSend(t, remote, 7, byte(wire.CommandOpNewTransactions), 0, &wire.NewTransactionsCommand{Transactions: transactionData})
	if virtualAwait(t, calls) != "transactions" {
		t.Fatal("transactions not delivered")
	}
	// Skip the inbound transaction and send the new transaction only once.
	newTx := types.NewTx(&types.LegacyTx{Gas: 21000, Nonce: transaction.Nonce() + 1})
	sent := make(chan error, 1)
	go func() { sent <- peer.SendTransactions(types.Transactions{transaction, newTx, newTx}) }()
	broadcast := virtualRead(t, remote)
	var txCommand wire.NewTransactionsCommand
	require.NoError(t, txCommand.UnmarshalSSZ(broadcast.Payload))
	var relayed types.Transactions
	require.NoError(t, rlp.DecodeBytes(txCommand.Transactions, &relayed))
	require.Len(t, relayed, 1)
	require.Equal(t, newTx.Hash(), relayed[0].Hash())
	require.NoError(t, virtualAwait(t, sent))

	virtualSend(t, remote, 7, byte(wire.CommandOpGetShardHeadersRequest), 1, &wire.GetShardHeadersRequest{Type: wire.HeaderOriginHeight, Data: common.BigToHash(big.NewInt(3)), Limit: 2, Skip: 1, Direction: uint8(wire.DirectionGenesis)})
	frame := virtualRead(t, remote)
	var headers wire.GetShardHeadersResponse
	if frame.ClusterPeerID != 7 || frame.RPCID != 1 || frame.Opcode != byte(wire.CommandOpGetShardHeadersResponse) {
		t.Fatalf("incorrect header response: %+v", frame)
	}
	if err := headers.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	if len(headers.Headers) != 1 || !bytes.Equal(headers.Headers[0], headerData) {
		t.Fatal("incorrect headers")
	}
	virtualSend(t, remote, 7, byte(wire.CommandOpGetShardBlocksRequest), 2, &wire.GetShardBlocksRequest{Hashes: []common.Hash{block.Hash()}})
	frame = virtualRead(t, remote)
	var blocks wire.GetShardBlocksResponse
	if frame.ClusterPeerID != 7 || frame.RPCID != 2 || frame.Opcode != byte(wire.CommandOpGetShardBlocksResponse) {
		t.Fatalf("incorrect block response: %+v", frame)
	}
	if err := blocks.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	var decoded types.Block
	if len(blocks.Blocks) != 1 {
		t.Fatal("incorrect block count")
	}
	if err := rlp.DecodeBytes(blocks.Blocks[0], &decoded); err != nil {
		t.Fatal(err)
	}
	if decoded.Hash() != block.Hash() {
		t.Fatal("incorrect block")
	}
	virtualPing(t, remote, 1)
	if !peer.IsActive() {
		t.Fatal("peer closed")
	}
}

// TestVirtualConnTransactionBatchLimits checks the hard count limit and soft
// byte target. It also checks that the receiver accepts a batch over the soft
// target and known transactions do not cause batches to split early.
func TestVirtualConnTransactionBatchLimits(t *testing.T) {
	for _, test := range []struct {
		name        string
		dataSize    int
		batchCounts []int
		known       bool
	}{
		{"count limit", 0, []int{maxTransactionBatchCount, 1}, false},
		{"soft byte target", 120 * 1024, []int{9, 1}, false},
		{"known transaction does not count toward the entry limit", 0, []int{maxTransactionBatchCount}, true},
		{"known transaction does not count toward the byte target", 120 * 1024, []int{9}, true},
	} {
		t.Run(test.name, func(t *testing.T) {
			master, remote, registry := virtualMaster(t)
			received := make(chan types.Transactions, 1)
			peer := virtualConn(t, master, registry, 7, &virtualConnHandler{
				newTransactions: func(_ uint64, txs types.Transactions) error {
					received <- txs
					return nil
				},
			})
			var transactions types.Transactions
			data := make([]byte, test.dataSize)
			for _, count := range test.batchCounts {
				for range count {
					transactions = append(transactions, types.NewTx(&types.LegacyTx{
						Nonce: uint64(len(transactions)), Gas: 21000, Data: data,
					}))
				}
			}
			outgoing := transactions
			if test.known {
				known := types.NewTx(&types.LegacyTx{Nonce: uint64(len(transactions)), Gas: 21000, Data: data})
				encoded, err := rlp.EncodeToBytes(types.Transactions{known})
				require.NoError(t, err)
				virtualSend(t, remote, 7, byte(wire.CommandOpNewTransactions), 0, &wire.NewTransactionsCommand{Transactions: encoded})
				virtualAwait(t, received)
				outgoing = append(types.Transactions{known}, transactions...)
			}
			sent := make(chan error, 1)
			go func() { sent <- peer.SendTransactions(outgoing) }()

			offset := 0
			for _, count := range test.batchCounts {
				frame := virtualRead(t, remote)
				require.Equal(t, byte(wire.CommandOpNewTransactions), frame.Opcode)
				require.LessOrEqual(t, len(frame.Payload), wire.MaxP2PPayloadLen)
				if test.dataSize != 0 && offset == 0 {
					require.Greater(t, len(frame.Payload), targetTransactionBatchSize)
				}
				var command wire.NewTransactionsCommand
				require.NoError(t, command.UnmarshalSSZ(frame.Payload))
				virtualSend(t, remote, 7, byte(wire.CommandOpNewTransactions), 0, &command)
				batch := virtualAwait(t, received)
				require.Equal(t, count, len(batch), "transactions in batch")
				for i, tx := range batch {
					require.Equal(t, transactions[offset+i].Hash(), tx.Hash())
				}
				offset += count
			}
			require.NoError(t, virtualAwait(t, sent))
		})
	}
}

func TestVirtualConnOutbound(t *testing.T) {
	master, remote, registry := virtualMaster(t)
	peer := virtualConn(t, master, registry, 42, &virtualConnHandler{})
	root := &qkctypes.RootBlockHeader{Number: 20}
	header := virtualHeader(5)
	block := types.NewBlockWithHeader(header)
	transaction := types.NewTx(&types.LegacyTx{Nonce: 1, Gas: 21000, GasPrice: big.NewInt(1), Value: big.NewInt(2)})
	sent := make(chan error, 1)
	go func() { sent <- peer.SendNewTip(root, header) }()
	frame := virtualRead(t, remote)
	if err := virtualAwait(t, sent); err != nil {
		t.Fatal(err)
	}
	if frame.ClusterPeerID != 42 || frame.RPCID != 0 || frame.Opcode != byte(wire.CommandOpNewTip) {
		t.Fatalf("incorrect tip frame: %+v", frame)
	}
	var tip wire.NewTipCommand
	if err := tip.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	rootData, err := root.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	headerData, err := rlp.EncodeToBytes(header)
	if err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(tip.RootTip, rootData) || !bytes.Equal(tip.ShardTip, headerData) {
		t.Fatal("incorrect tip payload")
	}
	go func() { sent <- peer.SendTransactions(types.Transactions{transaction}) }()
	frame = virtualRead(t, remote)
	if err := virtualAwait(t, sent); err != nil {
		t.Fatal(err)
	}
	var transactions wire.NewTransactionsCommand
	if frame.ClusterPeerID != 42 || frame.RPCID != 0 || frame.Opcode != byte(wire.CommandOpNewTransactions) {
		t.Fatalf("incorrect transaction frame: %+v", frame)
	}
	if err := transactions.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	var decodedTransactions types.Transactions
	if err := rlp.DecodeBytes(transactions.Transactions, &decodedTransactions); err != nil {
		t.Fatal(err)
	}
	if len(decodedTransactions) != 1 || decodedTransactions[0].Hash() != transaction.Hash() {
		t.Fatal("incorrect transaction payload")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	for _, byHeight := range []bool{false, true} {
		result := make(chan []*types.Header, 1)
		height := (*big.Int)(nil)
		hash := header.Hash()
		if byHeight {
			height = header.Number
			hash = common.Hash{}
		}
		go func() {
			headers, err := peer.SendGetShardHeaders(ctx, hash, height, 3, 2, byHeight)
			result <- headers
			sent <- err
		}()
		frame = virtualRead(t, remote)
		var request wire.GetShardHeadersRequest
		if err := request.UnmarshalSSZ(frame.Payload); err != nil {
			t.Fatal(err)
		}
		if frame.ClusterPeerID != 42 || frame.Opcode != byte(wire.CommandOpGetShardHeadersRequest) || frame.RPCID == 0 || request.Limit != 3 || request.Skip != 2 {
			t.Fatalf("incorrect headers request: %+v %+v", frame, request)
		}
		if byHeight {
			if request.Type != wire.HeaderOriginHeight || request.Data != common.BigToHash(header.Number) || request.Direction != uint8(wire.DirectionGenesis) {
				t.Fatal("incorrect height origin")
			}
		} else if request.Type != wire.HeaderOriginHash || request.Data != hash || request.Direction != uint8(wire.DirectionTip) {
			t.Fatal("incorrect hash origin")
		}
		virtualSend(t, remote, 42, byte(wire.CommandOpGetShardHeadersResponse), frame.RPCID, &wire.GetShardHeadersResponse{Headers: []wire.Data{headerData}})
		headers := virtualAwait(t, result)
		if err := virtualAwait(t, sent); err != nil {
			t.Fatal(err)
		}
		if len(headers) != 1 || headers[0].Hash() != header.Hash() {
			t.Fatal("incorrect returned headers")
		}
	}
	result := make(chan []*types.Block, 1)
	go func() {
		blocks, err := peer.SendGetShardBlocks(ctx, []common.Hash{block.Hash()})
		result <- blocks
		sent <- err
	}()
	frame = virtualRead(t, remote)
	var request wire.GetShardBlocksRequest
	if err := request.UnmarshalSSZ(frame.Payload); err != nil {
		t.Fatal(err)
	}
	if frame.ClusterPeerID != 42 || frame.Opcode != byte(wire.CommandOpGetShardBlocksRequest) || !reflect.DeepEqual(request.Hashes, []common.Hash{block.Hash()}) {
		t.Fatal("incorrect blocks request")
	}
	blockData, err := rlp.EncodeToBytes(block)
	if err != nil {
		t.Fatal(err)
	}
	virtualSend(t, remote, 42, byte(wire.CommandOpGetShardBlocksResponse), frame.RPCID, &wire.GetShardBlocksResponse{Blocks: []wire.Data{blockData}})
	blocks := virtualAwait(t, result)
	if err := virtualAwait(t, sent); err != nil {
		t.Fatal(err)
	}
	if len(blocks) != 1 || blocks[0].Hash() != block.Hash() {
		t.Fatal("incorrect returned blocks")
	}
}

func TestVirtualConnRPCIsolation(t *testing.T) {
	master, remote, registry := virtualMaster(t)
	first := virtualConn(t, master, registry, 1, &virtualConnHandler{})
	second := virtualConn(t, master, registry, 2, &virtualConnHandler{})
	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()
	done := make(chan error, 3)
	for _, peer := range []*VirtualConn{first, second} {
		go func() {
			blocks, err := peer.SendGetShardBlocks(ctx, nil)
			if err == nil && len(blocks) != 0 {
				err = errors.New("unexpected blocks")
			}
			done <- err
		}()
	}
	go func() { _, err := master.SendRPC(ctx, byte(wire.ClusterOpPing), &wire.PingRequest{}); done <- err }()
	frames := make(map[uint64]*wire.ClusterFrame)
	for range 3 {
		frame := virtualRead(t, remote)
		if frame.RPCID != 1 {
			t.Fatalf("RPC namespace not independent: %+v", frame)
		}
		frames[frame.ClusterPeerID] = frame
	}
	if len(frames) != 3 {
		t.Fatal("incorrect routes")
	}
	virtualSend(t, remote, 99, byte(wire.CommandOpGetShardBlocksResponse), 1, &wire.GetShardBlocksResponse{})
	virtualSend(t, remote, 2, byte(wire.CommandOpGetShardBlocksResponse), 1, &wire.GetShardBlocksResponse{})
	virtualSend(t, remote, 0, byte(wire.ClusterOpPong), 1, &wire.PongResponse{})
	virtualSend(t, remote, 1, byte(wire.CommandOpGetShardBlocksResponse), 1, &wire.GetShardBlocksResponse{})
	for range 3 {
		if err := virtualAwait(t, done); err != nil {
			t.Fatal(err)
		}
	}
}

func TestVirtualConnFailureIsolation(t *testing.T) {
	for _, test := range []struct {
		name    string
		opcode  byte
		message wire.SSZMessage
		handler *virtualConnHandler
	}{
		{name: "handler error", opcode: byte(wire.CommandOpGetShardBlocksRequest), message: &wire.GetShardBlocksRequest{}, handler: &virtualConnHandler{getBlocks: func([]common.Hash) ([]*types.Block, error) { return nil, errors.New("failed") }}},
		{name: "handler panic", opcode: byte(wire.CommandOpGetShardBlocksRequest), message: &wire.GetShardBlocksRequest{}, handler: &virtualConnHandler{getBlocks: func([]common.Hash) ([]*types.Block, error) { panic("failed") }}},
		{name: "root opcode", opcode: byte(wire.CommandOpGetRootBlocksRequest), message: &wire.GetRootBlocksRequest{}},
		{name: "invalid SSZ", opcode: byte(wire.CommandOpGetShardHeadersRequest), message: &wire.GetShardBlocksResponse{}},
		{name: "invalid origin", opcode: byte(wire.CommandOpGetShardHeadersRequest), message: &wire.GetShardHeadersRequest{Type: 255}},
		{name: "invalid direction", opcode: byte(wire.CommandOpGetShardHeadersRequest), message: &wire.GetShardHeadersRequest{Direction: 255}},
		{name: "nil header", opcode: byte(wire.CommandOpGetShardHeadersRequest), message: &wire.GetShardHeadersRequest{}, handler: &virtualConnHandler{getHeaders: func(common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
			return []*types.Header{nil}, nil
		}}},
		{name: "nil block", opcode: byte(wire.CommandOpGetShardBlocksRequest), message: &wire.GetShardBlocksRequest{}, handler: &virtualConnHandler{getBlocks: func([]common.Hash) ([]*types.Block, error) { return []*types.Block{nil}, nil }}},
	} {
		t.Run(test.name, func(t *testing.T) {
			master, remote, registry := virtualMaster(t)
			handler := test.handler
			if handler == nil {
				handler = &virtualConnHandler{}
			}
			peer := virtualConn(t, master, registry, 7, handler)
			other := virtualConn(t, master, registry, 8, &virtualConnHandler{
				getBlocks: func([]common.Hash) ([]*types.Block, error) { return nil, nil },
			})
			virtualSend(t, remote, 7, test.opcode, 1, test.message)
			virtualAwait(t, peer.WaitUntilClosed())
			peer.WaitHandlers()
			var wantOpcode byte
			if test.handler != nil {
				wantOpcode = test.opcode
			}
			if got := byte(handler.handledOpcode.Load()); got != wantOpcode {
				t.Fatalf("handled opcode %#x, want %#x", got, wantOpcode)
			}
			virtualSend(t, remote, 7, byte(wire.ClusterOpPing), 1, &wire.PingRequest{})
			virtualSend(t, remote, 99, byte(wire.ClusterOpPing), 1, &wire.PingRequest{})
			virtualPing(t, remote, 1)
			virtualSend(t, remote, 8, byte(wire.CommandOpGetShardBlocksRequest), 1, &wire.GetShardBlocksRequest{})
			frame := virtualRead(t, remote)
			if frame.ClusterPeerID != 8 || frame.Opcode != byte(wire.CommandOpGetShardBlocksResponse) {
				t.Fatalf("incorrect sibling response: %+v", frame)
			}
			if !other.IsActive() || !master.IsActive() {
				t.Fatal("failure affected other connections")
			}
		})
	}
}

func TestVirtualTransportFIFOAndClose(t *testing.T) {
	transport := newVirtualTransport(7, nil)
	for rpcID := uint64(1); rpcID <= 3; rpcID++ {
		if err := transport.receive(&wire.ClusterFrame{ClusterPeerID: 7, RPCID: rpcID, Payload: []byte{byte(rpcID)}}); err != nil {
			t.Fatal(err)
		}
	}
	for rpcID := uint64(1); rpcID <= 2; rpcID++ {
		frame, err := transport.ReadFrame()
		if err != nil || frame.GetRPCID() != rpcID {
			t.Fatalf("incorrect FIFO: %v %v", frame, err)
		}
	}
	require.Equal(t, wire.P2PFrameHeaderSize+1, transport.queuedBytes)
	transport.Close()
	require.Zero(t, transport.queuedBytes)
	transport.Close()
	if frame, err := transport.ReadFrame(); frame != nil || !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatalf("backlog survived close: %v %v", frame, err)
	}
	if err := transport.receive(&wire.ClusterFrame{}); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal(err)
	}
	transport = newVirtualTransport(7, nil)
	done := make(chan error, 1)
	go func() { _, err := transport.ReadFrame(); done <- err }()
	transport.Close()
	if err := virtualAwait(t, done); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal(err)
	}
}

func TestVirtualConnCloseAbortsPendingRPC(t *testing.T) {
	master, remote, registry := virtualMaster(t)
	peer := virtualConn(t, master, registry, 7, &virtualConnHandler{})
	done := make(chan error, 1)
	go func() { _, err := peer.SendGetShardBlocks(context.Background(), nil); done <- err }()
	virtualRead(t, remote)
	peer.Close()
	if err := virtualAwait(t, done); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal(err)
	}
	virtualAwait(t, peer.WaitUntilClosed())
	if err := peer.HandleFrame(&wire.ClusterFrame{ClusterPeerID: 7}); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal(err)
	}
	virtualPing(t, remote, 1)
}

type virtualBlockingTransport struct {
	started chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func (transport *virtualBlockingTransport) ReadFrame() (wire.Frame, error) {
	<-transport.closed
	return nil, conn.ErrConnectionClosed
}
func (transport *virtualBlockingTransport) WriteFrame(wire.Frame) error {
	close(transport.started)
	<-transport.closed
	return conn.ErrConnectionClosed
}
func (transport *virtualBlockingTransport) Close() error {
	transport.once.Do(func() { close(transport.closed) })
	return nil
}
func (*virtualBlockingTransport) RemoteAddr() string { return "" }

func TestVirtualConnCloseUnblocksWrite(t *testing.T) {
	physical := &virtualBlockingTransport{started: make(chan struct{}), closed: make(chan struct{})}
	master := &MasterConn{BaseConn: conn.NewBaseConn(conn.Config{Transport: physical})}
	master.Start()
	defer master.Close()
	registry := &virtualConnRegistry{peers: make(map[uint64]*VirtualConn)}
	peer := virtualConn(t, master, registry, 7, &virtualConnHandler{})
	done := make(chan error, 1)
	txs := types.Transactions{types.NewTx(&types.LegacyTx{Gas: 21000})}
	go func() { done <- peer.SendTransactions(txs) }()
	virtualAwait(t, physical.started)
	peer.Close()
	if err := virtualAwait(t, done); !errors.Is(err, conn.ErrConnectionClosed) {
		t.Fatal(err)
	}
	if !master.IsActive() {
		t.Fatal("closing virtual writer closed master")
	}
}

func TestVirtualConnSlowHandlerDoesNotBlockMaster(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		master, remote, registry := virtualMaster(t)
		started, release := make(chan struct{}), make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		peer := virtualConn(t, master, registry, 7, &virtualConnHandler{
			getBlocks: func([]common.Hash) ([]*types.Block, error) { close(started); <-release; return nil, nil },
		})
		virtualSend(t, remote, 7, byte(wire.CommandOpGetShardBlocksRequest), 1, &wire.GetShardBlocksRequest{})
		virtualAwait(t, started)
		// The virtual reader cannot match a reply until the current handler
		// finishes, but the shared master reader can still process a ping.
		done := make(chan error, 1)
		go func() {
			_, err := peer.SendGetShardBlocks(t.Context(), nil)
			done <- err
		}()
		request := virtualRead(t, remote)
		virtualSend(t, remote, 7, byte(wire.CommandOpGetShardBlocksResponse), request.RPCID, &wire.GetShardBlocksResponse{})
		virtualPing(t, remote, 1)
		synctest.Wait()
		require.Empty(t, done)
		unblock()
		reply := virtualRead(t, remote)
		require.Equal(t, byte(wire.CommandOpGetShardBlocksResponse), reply.Opcode)
		require.NoError(t, virtualAwait(t, done))
		peer.Close()
	})
}

func TestVirtualConnWriteValidation(t *testing.T) {
	master, remote, registry := virtualMaster(t)
	peer := virtualConn(t, master, registry, 7, &virtualConnHandler{})
	if err := peer.WriteFrame(&wire.P2PFrame{}); !errors.Is(err, wire.ErrInvalidFrame) {
		t.Fatal(err)
	}
	frame := &wire.ClusterFrame{ClusterPeerID: 99, Payload: make([]byte, wire.MaxP2PPayloadLen+1)}
	if err := peer.WriteFrame(frame); !errors.Is(err, wire.ErrInvalidFrame) {
		t.Fatal(err)
	}
	if frame.ClusterPeerID != 99 {
		t.Fatal("write mutated caller frame")
	}
	if !peer.IsActive() || !master.IsActive() {
		t.Fatal("validation closed a connection")
	}
	virtualPing(t, remote, 1)
}

func TestVirtualConnInvalidResponse(t *testing.T) {
	for _, headers := range []bool{false, true} {
		t.Run(map[bool]string{false: "blocks", true: "headers"}[headers], func(t *testing.T) {
			master, remote, registry := virtualMaster(t)
			peer := virtualConn(t, master, registry, 7, &virtualConnHandler{})
			done := make(chan error, 1)
			go func() {
				if headers {
					_, err := peer.SendGetShardHeaders(context.Background(), common.Hash{}, nil, 1, 0, false)
					done <- err
				} else {
					_, err := peer.SendGetShardBlocks(context.Background(), nil)
					done <- err
				}
			}()
			frame := virtualRead(t, remote)
			if headers {
				virtualSend(t, remote, 7, byte(wire.CommandOpGetShardHeadersResponse), frame.RPCID, &wire.GetShardHeadersResponse{Headers: []wire.Data{{0xff}}})
			} else {
				virtualSend(t, remote, 7, byte(wire.CommandOpGetShardBlocksResponse), frame.RPCID, &wire.GetShardBlocksResponse{Blocks: []wire.Data{{0xff}}})
			}
			if err := virtualAwait(t, done); err == nil {
				t.Fatal("accepted malformed RLP response")
			}
			virtualPing(t, remote, 1)
		})
	}
}

func TestVirtualConnInvalidCommands(t *testing.T) {
	rootData, err := (&qkctypes.RootBlockHeader{Number: 1}).MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	txs := make(types.Transactions, maxTransactionBatchCount+1)
	for i := range txs {
		txs[i] = types.NewTx(&types.LegacyTx{Nonce: uint64(i), Gas: 21000})
	}
	tooManyTransactions, err := rlp.EncodeToBytes(txs)
	require.NoError(t, err)
	for _, test := range []struct {
		name    string
		opcode  byte
		message wire.SSZMessage
	}{
		{"invalid root tip", byte(wire.CommandOpNewTip), &wire.NewTipCommand{}},
		{"missing shard tip", byte(wire.CommandOpNewTip), &wire.NewTipCommand{RootTip: rootData}},
		{"invalid transactions", byte(wire.CommandOpNewTransactions), &wire.NewTransactionsCommand{Transactions: wire.Data{0xff}}},
		{"too many transactions", byte(wire.CommandOpNewTransactions), &wire.NewTransactionsCommand{Transactions: tooManyTransactions}},
	} {
		t.Run(test.name, func(t *testing.T) {
			master, remote, registry := virtualMaster(t)
			handler := &virtualConnHandler{}
			peer := virtualConn(t, master, registry, 7, handler)
			virtualSend(t, remote, 7, test.opcode, 0, test.message)
			virtualAwait(t, peer.WaitUntilClosed())
			peer.WaitHandlers()
			if got := handler.handledOpcode.Load(); got != 0 {
				t.Fatalf("invalid command reached handler for opcode %#x", got)
			}
			virtualPing(t, remote, 1)
		})
	}
}

func TestVirtualConnQueueOverflow(t *testing.T) {
	for _, limit := range []string{"frames", "bytes"} {
		t.Run(limit, func(t *testing.T) { testVirtualConnQueueOverflow(t, limit) })
	}
}

func testVirtualConnQueueOverflow(t *testing.T, limit string) {
	synctest.Test(t, func(t *testing.T) {
		master, remote, registry := virtualMaster(t)
		release := make(chan struct{})
		defer close(release)
		peer := virtualConn(t, master, registry, 7, &virtualConnHandler{
			getBlocks: func([]common.Hash) ([]*types.Block, error) {
				<-release
				return nil, nil
			},
		})
		virtualSend(t, remote, 7, byte(wire.CommandOpGetShardBlocksRequest), 1, &wire.GetShardBlocksRequest{})
		synctest.Wait()
		switch limit {
		case "frames":
			for range maxQueuedVirtualFrames {
				require.NoError(t, peer.HandleFrame(&wire.ClusterFrame{ClusterPeerID: 7, Opcode: byte(wire.CommandOpNewTip)}))
			}
		case "bytes":
			payload := make([]byte, wire.MaxP2PPayloadLen)
			for id := range 2 {
				require.NoError(t, peer.HandleFrame(&wire.ClusterFrame{
					ClusterPeerID: 7, Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: uint64(id + 1), Payload: payload,
				}))
			}
			// Fill the remaining 8 MiB, including the broadcast header.
			require.NoError(t, peer.HandleFrame(&wire.ClusterFrame{
				ClusterPeerID: 7, Opcode: byte(wire.CommandOpNewTransactions), Payload: payload[:8*1024*1024-wire.P2PFrameHeaderSize],
			}))
		}
		// Replies share the same FIFO and count towards its limit.
		err := peer.HandleFrame(&wire.ClusterFrame{ClusterPeerID: 7, Opcode: byte(wire.CommandOpGetShardBlocksResponse), RPCID: 1})
		require.ErrorIs(t, err, errVirtualQueueFull)
		require.True(t, peer.IsClosed())
		require.Zero(t, peer.transport.queuedBytes)
		require.Empty(t, peer.transport.queue)
		virtualPing(t, remote, 1)
	})
}

func TestVirtualConnConcurrentReceiveClose(t *testing.T) {
	master, _, registry := virtualMaster(t)
	peer := virtualConn(t, master, registry, 7, &virtualConnHandler{})
	var workers sync.WaitGroup
	for range 8 {
		workers.Go(func() {
			for range 100 {
				err := peer.HandleFrame(&wire.ClusterFrame{ClusterPeerID: 7, Opcode: 255})
				if err != nil && !errors.Is(err, conn.ErrConnectionClosed) && !errors.Is(err, errVirtualQueueFull) {
					t.Error(err)
				}
			}
		})
	}
	peer.Close()
	workers.Wait()
	virtualAwait(t, peer.WaitUntilClosed())
}
