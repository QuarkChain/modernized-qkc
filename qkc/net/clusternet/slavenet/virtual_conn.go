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
	"fmt"
	"math/big"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/lru"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
)

// VirtualRequestHandler handles decoded shard traffic. The notification methods
// receive the source peer ID. Calls may run concurrently and
// out of arrival order. Errors close only this virtual connection.
// Retrieval handlers must bound lookup work and encoded response size to fit
// wire.MaxP2PPayloadLen. Queries may return fewer items than requested.
type VirtualRequestHandler interface {
	HandleNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error
	HandleNewTransactions(peerID uint64, transactions types.Transactions) error
	GetShardHeaders(hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error)
	GetShardBlocks(hashes []common.Hash) ([]*types.Block, error)
}

type VirtualConnConfig struct {
	ClusterPeerID uint64
	MasterConn    *MasterConn
	Handler       VirtualRequestHandler
	Logger        log.Logger
}

const (
	// Match the per-peer cache capacity in eth/protocols/eth/peer.go.
	maxKnownTransactions = 32768

	// Like Geth's 100 KiB target in eth/protocols/eth/broadcast.go, stop adding
	// transactions once their combined size reaches this target. The last
	// transaction and encoding overhead may put the batch over the target.
	// The wire frame limit applies to the actual encoded payload.
	// The legacy pool caps a single transaction at 128 KiB (txMaxSize in
	// core/txpool/legacypool).
	// In signed samples, an RLP list item averaged 106.5 B for a Legacy
	// transfer, 116.5 B for an EIP-1559 transfer, and 341.5 B for the signed
	// transaction that initiates a cross-shard transfer.
	targetTransactionBatchSize = 1024 * 1024

	// pyQuarkChain limits NEW_TRANSACTION_LIST to 1,000 entries
	// (quarkchain/constants.py). QKC uses 1,024 on send and receive to bound
	// the work even when small transactions fit well below the byte limit.
	maxTransactionBatchCount = 1024
)

type peerTip struct {
	RootTip  *qkctypes.RootBlockHeader
	ShardTip *types.Header
}

// VirtualConn is a slave-side virtual peer with an independent RPC namespace.
// Frames tunnel through the slave's MasterConn, whose physical link identifies
// the local chain; no branch or chain ID is carried in internal peer frames.
// Closing a peer leaves MasterConn and other peers usable. The owner closes
// the peer when its route is removed or MasterConn closes, and waits for its
// handlers before releasing backend resources.
type VirtualConn struct {
	*conn.BaseConn
	transport *virtualTransport
	handler   VirtualRequestHandler

	tipMu   sync.Mutex
	lastTip peerTip

	// Track transactions received from or selected for sending to this peer
	// on the local shard.
	// txMu protects the LRU, including lookups that update recency.
	txMu     sync.Mutex
	knownTxs lru.BasicLRU[common.Hash, struct{}]
}

// NewVirtualConn wraps a peer route without starting its reader. The caller must
// register the returned peer with Master's VirtualConnResolver and call Start.
func NewVirtualConn(cfg VirtualConnConfig) (*VirtualConn, error) {
	if cfg.ClusterPeerID == 0 {
		return nil, errors.New("cluster peer ID must not be zero")
	}
	if cfg.MasterConn == nil {
		return nil, errors.New("master connection must not be nil")
	}
	if cfg.Handler == nil {
		return nil, errors.New("peer handler must not be nil")
	}
	peer := &VirtualConn{
		transport: newVirtualTransport(cfg.ClusterPeerID, cfg.MasterConn),
		handler:   cfg.Handler,
		knownTxs:  lru.NewBasicLRU[common.Hash, struct{}](maxKnownTransactions),
	}
	peer.BaseConn = conn.NewBaseConn(conn.Config{
		Transport:   peer.transport,
		Serializers: conn.ShardP2PSerializers(),
		NonRPCOps:   conn.ShardP2PNonRPCOps(),
		Handlers: map[byte]conn.TypedHandler{
			byte(wire.CommandOpNewTip):                 peer.withHandledNotification(peer.handleNewTip),
			byte(wire.CommandOpNewTransactions):        peer.withHandledNotification(peer.handleNewTransactions),
			byte(wire.CommandOpGetShardHeadersRequest): peer.withHandledNotification(peer.handleGetShardHeaders),
			byte(wire.CommandOpGetShardBlocksRequest):  peer.withHandledNotification(peer.handleGetShardBlocks),
		},
		Logger: cfg.Logger,
	})
	return peer, nil
}

// withHandledNotification releases this shard's slot after a successful request or broadcast.
// BaseConn writes the RPC reply separately. Handler errors close the route.
func (peer *VirtualConn) withHandledNotification(handler conn.TypedHandler) conn.TypedHandler {
	return func(req wire.SSZMessage) (wire.SSZMessage, error) {
		resp, err := handler(req)
		if err != nil || peer.IsClosed() {
			return resp, err
		}
		return resp, peer.transport.masterConn.SendPeerMessageHandled(peer.ClusterPeerID())
	}
}

func (peer *VirtualConn) ClusterPeerID() uint64 { return peer.transport.clusterPeerID }

func (peer *VirtualConn) tipSnapshot() peerTip {
	peer.tipMu.Lock()
	tip := peer.lastTip
	peer.tipMu.Unlock()
	if tip.RootTip != nil {
		tip.RootTip = qkctypes.CopyRootBlockHeader(tip.RootTip)
		tip.ShardTip = types.CopyHeader(tip.ShardTip)
	}
	return tip
}

// HandleFrame queues a frame already routed by MasterConn without executing
// business logic or blocking its reader. The caller transfers ownership of the
// frame and its payload.
// Master admits one request or broadcast per peer on this shard. Replies bypass that limit.
func (peer *VirtualConn) HandleFrame(frame *wire.ClusterFrame) error {
	return peer.transport.receive(frame)
}

func (peer *VirtualConn) SendNewTip(rootTip *qkctypes.RootBlockHeader, shardTip *types.Header) error {
	if rootTip == nil || shardTip == nil {
		return errors.New("root and shard tips must not be nil")
	}
	tip := peer.tipSnapshot()
	if tip.RootTip != nil {
		if rootTip.TotalDifficulty.Lt(&tip.RootTip.TotalDifficulty) {
			return nil
		}
		if rootTip.Hash() == tip.RootTip.Hash() {
			if shardTip.Number.Cmp(tip.ShardTip.Number) < 0 || shardTip.Hash() == tip.ShardTip.Hash() {
				return nil
			}
		}
	}
	rootData, err := rootTip.MarshalSSZ()
	if err != nil {
		return fmt.Errorf("encode root tip: %w", err)
	}
	shardData, err := rlp.EncodeToBytes(shardTip)
	if err != nil {
		return fmt.Errorf("encode shard tip: %w", err)
	}
	return peer.SendCommand(byte(wire.CommandOpNewTip), &wire.NewTipCommand{RootTip: rootData, ShardTip: shardData})
}

// SendTransactions sends full transactions to the peer. Empty batches are a no-op.
func (peer *VirtualConn) SendTransactions(transactions types.Transactions) error {
	if len(transactions) == 0 {
		return nil
	}
	for index, transaction := range transactions {
		if transaction == nil {
			return fmt.Errorf("nil transaction at index %d", index)
		}
	}
	// Filter known and duplicate transactions before sizing the batches.
	transactions = peer.unknownTransactions(transactions)
	if len(transactions) == 0 {
		return nil
	}
	start := 0
	var size uint64
	for i, tx := range transactions {
		if i-start == maxTransactionBatchCount || size >= targetTransactionBatchSize {
			if err := peer.sendTransactionBatch(transactions[start:i]); err != nil {
				return err
			}
			start, size = i, 0
		}
		size += tx.Size()
	}
	return peer.sendTransactionBatch(transactions[start:])
}

func (peer *VirtualConn) unknownTransactions(transactions types.Transactions) types.Transactions {
	// Compute hashes before taking txMu to keep first-time hashing out of
	// the critical section.
	hashes := make([]common.Hash, len(transactions))
	for i, tx := range transactions {
		hashes[i] = tx.Hash()
	}

	seen := make(map[common.Hash]struct{}, len(hashes))
	peer.txMu.Lock()
	defer peer.txMu.Unlock()

	var unknown types.Transactions
	for i, hash := range hashes {
		if _, duplicate := seen[hash]; duplicate {
			continue
		}
		seen[hash] = struct{}{}
		if _, known := peer.knownTxs.Get(hash); !known {
			unknown = append(unknown, transactions[i])
		}
	}
	return unknown
}

func (peer *VirtualConn) sendTransactionBatch(transactions types.Transactions) error {
	encoded, err := rlp.EncodeToBytes(transactions)
	if err != nil {
		return fmt.Errorf("encode transactions: %w", err)
	}
	command := &wire.NewTransactionsCommand{Transactions: encoded}
	// Direct callers can bypass the pool's per-transaction size limit. Check
	// the actual frame budget before marking the transactions as known.
	if command.SizeSSZ() > wire.MaxP2PPayloadLen {
		return fmt.Errorf("%w: transaction batch exceeds the %d byte frame payload limit", wire.ErrInvalidFrame, wire.MaxP2PPayloadLen)
	}
	// Mark this batch just before sending. Concurrent broadcasts may select
	// the same hash before it is marked.
	peer.markTransactionsKnown(transactions)
	return peer.SendCommand(byte(wire.CommandOpNewTransactions), command)
}

func (peer *VirtualConn) markTransactionsKnown(transactions types.Transactions) {
	// Compute hashes before locking to keep first-time hashing out of txMu.
	hashes := make([]common.Hash, len(transactions))
	for i, tx := range transactions {
		hashes[i] = tx.Hash()
	}

	peer.txMu.Lock()
	for _, hash := range hashes {
		peer.knownTxs.Add(hash, struct{}{})
	}
	peer.txMu.Unlock()
}

// SendGetShardHeaders queries by hash when height is nil, otherwise by a
// nonnegative uint256 height with hash zero. Reverse selects genesis direction.
// The caller bounds request/response sizes and handles partial replies.
func (peer *VirtualConn) SendGetShardHeaders(ctx context.Context, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	request := &wire.GetShardHeadersRequest{Type: wire.HeaderOriginHash, Data: hash, Limit: limit, Skip: skip, Direction: uint8(wire.DirectionTip)}
	if reverse {
		request.Direction = uint8(wire.DirectionGenesis)
	}
	if height != nil {
		if hash != (common.Hash{}) || height.Sign() < 0 || height.BitLen() > 256 {
			return nil, errors.New("shard header origin must be a hash or a nonnegative uint256 height")
		}
		request.Type = wire.HeaderOriginHeight
		height.FillBytes(request.Data[:])
	}
	response, err := peer.SendRPC(ctx, byte(wire.CommandOpGetShardHeadersRequest), request)
	if err != nil {
		return nil, err
	}
	result, ok := response.(*wire.GetShardHeadersResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected shard headers response %T", response)
	}
	headers := make([]*types.Header, len(result.Headers))
	for index, encoded := range result.Headers {
		headers[index] = new(types.Header)
		if err := rlp.DecodeBytes(encoded, headers[index]); err != nil {
			return nil, fmt.Errorf("decode shard header %d: %w", index, err)
		}
	}
	return headers, nil
}

// SendGetShardBlocks requests a bounded batch. Match returned blocks by hash
// and reschedule missing ones with bounded retries.
func (peer *VirtualConn) SendGetShardBlocks(ctx context.Context, hashes []common.Hash) ([]*types.Block, error) {
	response, err := peer.SendRPC(ctx, byte(wire.CommandOpGetShardBlocksRequest), &wire.GetShardBlocksRequest{Hashes: hashes})
	if err != nil {
		return nil, err
	}
	result, ok := response.(*wire.GetShardBlocksResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected shard blocks response %T", response)
	}
	blocks := make([]*types.Block, len(result.Blocks))
	for index, encoded := range result.Blocks {
		blocks[index] = new(types.Block)
		if err := rlp.DecodeBytes(encoded, blocks[index]); err != nil {
			return nil, fmt.Errorf("decode shard block %d: %w", index, err)
		}
	}
	return blocks, nil
}

func (peer *VirtualConn) handleNewTip(req wire.SSZMessage) (wire.SSZMessage, error) {
	command := req.(*wire.NewTipCommand)
	rootTip := new(qkctypes.RootBlockHeader)
	if err := rootTip.UnmarshalSSZ(command.RootTip); err != nil {
		return nil, fmt.Errorf("decode root tip: %w", err)
	}
	shardTip := new(types.Header)
	if err := rlp.DecodeBytes(command.ShardTip, shardTip); err != nil {
		return nil, fmt.Errorf("decode shard tip: %w", err)
	}
	tip := peerTip{
		RootTip:  qkctypes.CopyRootBlockHeader(rootTip),
		ShardTip: types.CopyHeader(shardTip),
	}
	peer.tipMu.Lock()
	peer.lastTip = tip
	peer.tipMu.Unlock()
	return nil, peer.handler.HandleNewTip(peer.ClusterPeerID(), rootTip, shardTip)
}

func (peer *VirtualConn) handleNewTransactions(req wire.SSZMessage) (wire.SSZMessage, error) {
	command := req.(*wire.NewTransactionsCommand)
	// Frame decoding already enforces the wire payload limit.
	var transactions types.Transactions
	if err := rlp.DecodeBytes(command.Transactions, &transactions); err != nil {
		return nil, fmt.Errorf("decode transactions: %w", err)
	}
	if len(transactions) > maxTransactionBatchCount {
		return nil, fmt.Errorf("transaction batch exceeds the %d entry limit", maxTransactionBatchCount)
	}
	seen := make(map[common.Hash]struct{}, len(transactions))
	unique := transactions[:0]
	for _, tx := range transactions {
		hash := tx.Hash()
		if _, duplicate := seen[hash]; !duplicate {
			seen[hash] = struct{}{}
			unique = append(unique, tx)
		}
	}
	// Like eth/handler_eth.go, mark the source peer before handing transactions
	// to the pool. The broadcast event can then skip the source peer.
	peer.markTransactionsKnown(unique)
	// TODO: Handle transaction frames from one peer in order. BaseConn dispatches
	// each frame in its own goroutine, so a later batch can reach the pool first,
	// look nonce-gapped and lose everything beyond AccountQueue. Nothing resends
	// those transactions: they are still in the sender's pool, so no new pool
	// event fires. The planned virtual connection backpressure change should fix
	// this.
	return nil, peer.handler.HandleNewTransactions(peer.ClusterPeerID(), unique)
}

func (peer *VirtualConn) handleGetShardHeaders(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.GetShardHeadersRequest)
	if request.Type != wire.HeaderOriginHash && request.Type != wire.HeaderOriginHeight {
		return nil, errors.New("invalid shard header origin type")
	}
	direction := wire.Direction(request.Direction)
	if direction != wire.DirectionGenesis && direction != wire.DirectionTip {
		return nil, errors.New("invalid shard header direction")
	}
	hash := request.Data
	var height *big.Int
	if request.Type == wire.HeaderOriginHeight {
		height = new(big.Int).SetBytes(request.Data[:])
		hash = common.Hash{}
	}
	headers, err := peer.handler.GetShardHeaders(hash, height, request.Limit, request.Skip, direction == wire.DirectionGenesis)
	if err != nil {
		return nil, err
	}
	response := &wire.GetShardHeadersResponse{Headers: make([]wire.Data, len(headers))}
	for index, header := range headers {
		if header == nil {
			return nil, fmt.Errorf("nil shard header at index %d", index)
		}
		response.Headers[index], err = rlp.EncodeToBytes(header)
		if err != nil {
			return nil, fmt.Errorf("encode shard header %d: %w", index, err)
		}
	}
	return response, nil
}

func (peer *VirtualConn) handleGetShardBlocks(req wire.SSZMessage) (wire.SSZMessage, error) {
	blocks, err := peer.handler.GetShardBlocks(req.(*wire.GetShardBlocksRequest).Hashes)
	if err != nil {
		return nil, err
	}
	response := &wire.GetShardBlocksResponse{Blocks: make([]wire.Data, len(blocks))}
	for index, block := range blocks {
		if block == nil {
			return nil, fmt.Errorf("nil shard block at index %d", index)
		}
		response.Blocks[index], err = rlp.EncodeToBytes(block)
		if err != nil {
			return nil, fmt.Errorf("encode shard block %d: %w", index, err)
		}
	}
	return response, nil
}
