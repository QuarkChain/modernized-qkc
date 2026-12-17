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
	"context"
	"errors"
	"fmt"
	"math/big"
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/qkc"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
)

const (
	// Maximum wait for a slave to handle a peer request or broadcast.
	inboundFrameTimeout = time.Minute

	// Both limits include the frame being written. Allow bursts of tip and
	// transaction broadcasts while a large shard response is in flight.
	maxQueuedPeerFrames = 512

	// Budget one maximum-size response per shard for an eight-shard sync,
	// plus 8 MiB for other traffic. Sizes include headers before compression.
	maxQueuedPeerBytes = 8*wire.MaxP2PFrameSize + 8*1024*1024
)

var errPeerQueueFull = errors.New("peer send queue full")

// shardSerializers is keyed by request and broadcast opcodes. Each RPC entry
// also specifies the response opcode expected from the other side.
var shardSerializers = conn.ShardP2PSerializers()

// PeerHandler handles root-chain traffic and forwards shard frames from peers.
// Post-handshake messages run serially per peer. The initial HELLO tip callback
// may run concurrently. Handlers must not wait for another inbound message
// from the same peer. A returned error closes the peer connection.
// peerID is the locally assigned cluster peer ID.
// Retrieval handlers may return fewer items than requested. Business services
// must bound lookup work and response bytes while gathering items, accounting
// for the complete wire message, including SSZ offsets and the root tip.
// PeerConn serializes handler results without automatic pagination or trimming.
type PeerHandler interface {
	HandleNewTip(peerID uint64, rootTip *qkctypes.RootBlockHeader) error
	GetRootHeaders(peerID uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error)
	GetRootBlocks(peerID uint64, hashes []common.Hash) ([]*qkctypes.RootBlock, error)

	// ForwardToSlave receives shard traffic as internal frames. chainID selects the
	// destination slave; the frame carries this connection's cluster peer ID and
	// the original opcode, RPC ID, and payload without decoding it.
	// Only registered post-handshake P2P opcodes reach this callback.
	// It forwards frames before the reader processes the next frame. Return an
	// error only for failures that should close the peer connection.
	// The destination handler encodes business rejections in the RPC response
	// when the response type defines an error code.
	ForwardToSlave(chainID *big.Int, frame *wire.ClusterFrame) error
}

type PeerConnConfig struct {
	Remote        *p2p.Peer
	ReadWriter    p2p.MsgReadWriter
	ClusterPeerID uint64
	Handler       PeerHandler
	Logger        log.Logger
}

// PeerConn sends and receives frames over one established geth peer.
type PeerConn struct {
	*conn.BaseConn

	remoteID      enode.ID
	clusterPeerID uint64
	handler       PeerHandler

	tipMu   sync.RWMutex
	lastTip *qkctypes.RootBlockHeader

	// ingressMu protects the single inbound wait and all outbound shard RPCs.
	ingressMu sync.Mutex
	// Inbound requests and broadcasts wait for the slave to finish handling them.
	waitingChain   *big.Int
	messageHandled chan struct{}
	// Outbound shard RPCs initiated by our slaves await matching peer responses.
	pendingShardRPCs map[shardResponse]*time.Timer

	sendMu    sync.Mutex
	sendQueue chan *wire.P2PFrame
	sendBytes int
	sendCount int
	sendDone  chan struct{}
}

// NewPeerConn wraps a geth peer without starting its reader. The caller supplies
// a nonzero cluster peer ID and completes the HELLO exchange before calling
// Start. On error, the caller retains ownership of the transport.
func NewPeerConn(cfg PeerConnConfig) (*PeerConn, error) {
	if cfg.ClusterPeerID == 0 {
		return nil, errors.New("cluster peer ID must not be zero")
	}
	if cfg.Handler == nil {
		return nil, errors.New("peer handler must not be nil")
	}

	transport, err := NewTransport(cfg.Remote, cfg.ReadWriter)
	if err != nil {
		return nil, err
	}
	peer := &PeerConn{
		pendingShardRPCs: make(map[shardResponse]*time.Timer),
		remoteID:         cfg.Remote.ID(),
		clusterPeerID:    cfg.ClusterPeerID,
		handler:          cfg.Handler,
		sendQueue:        make(chan *wire.P2PFrame, maxQueuedPeerFrames),
	}
	peer.BaseConn = conn.NewBaseConn(conn.Config{
		Transport:      transport,
		SerialDispatch: true,
		Serializers:    conn.RootP2PSerializers(),
		NonRPCOps:      conn.RootP2PNonRPCOps(),
		Handlers: map[byte]conn.TypedHandler{
			byte(wire.CommandOpNewTip):                peer.handleNewTip,
			byte(wire.CommandOpGetRootHeadersRequest): peer.handleGetRootHeaders,
			byte(wire.CommandOpGetRootBlocksRequest):  peer.handleGetRootBlocks,
		},
		Forwarder: peer.forwardFrame,
		Logger:    cfg.Logger,
	})
	return peer, nil
}

// Start starts the reader and the forwarded-frame writer once.
func (peer *PeerConn) Start() {
	peer.sendMu.Lock()
	defer peer.sendMu.Unlock()
	peer.BaseConn.Start()
	if peer.sendDone == nil && peer.IsActive() {
		peer.sendDone = make(chan struct{})
		go peer.sendLoop()
	}
}

// WaitHandlers also waits for the forwarded-frame writer after closure.
func (peer *PeerConn) WaitHandlers() {
	peer.BaseConn.WaitHandlers()

	peer.sendMu.Lock()
	sendDone := peer.sendDone
	peer.sendMu.Unlock()
	if sendDone != nil {
		<-sendDone
	}
}

func (peer *PeerConn) ID() enode.ID { return peer.remoteID }

// ClusterPeerID returns the caller-assigned ID used for routing within the cluster.
func (peer *PeerConn) ClusterPeerID() uint64 { return peer.clusterPeerID }

func (peer *PeerConn) updateRootTip(rootTip *qkctypes.RootBlockHeader) {
	peer.tipMu.Lock()
	defer peer.tipMu.Unlock()
	if peer.lastTip == nil || rootTip.TotalDifficulty.Cmp(&peer.lastTip.TotalDifficulty) >= 0 {
		peer.lastTip = qkctypes.CopyRootBlockHeader(rootTip)
	}
}

// -- Forward shard traffic between the peer and slaves ------------------------

// forwardFrame runs on the external peer's reader. It returns false for
// root-chain traffic so BaseConn handles it serially. A shard request or
// broadcast pauses reads for this entire peer, including other chains.
func (peer *PeerConn) forwardFrame(value wire.Frame) bool {
	frame := value.(*wire.P2PFrame)
	if frame.ChainID.Sign() == 0 {
		return false
	}

	// 1. Requests and broadcasts from the peer need a slave notification.
	// A response must match a request our slave sent via sendLoop.
	var done chan struct{}
	if shardSerializers[frame.Opcode] != nil {
		// Arm the wait before forwarding. The slave can finish during the write.
		done = make(chan struct{})
		peer.ingressMu.Lock()
		peer.waitingChain, peer.messageHandled = frame.ChainID, done
		peer.ingressMu.Unlock()
	} else if !peer.consumeShardResponse(frame) {
		peer.Logger().Warn("unexpected shard frame", "peer", peer.remoteID, "chain", frame.ChainID, "opcode", frame.Opcode, "rpcid", frame.RPCID)
		peer.Close()
		return true
	}

	// 2. Forward the payload unchanged to the slave selected by the chain ID.
	err := peer.handler.ForwardToSlave(frame.ChainID, &wire.ClusterFrame{
		ClusterPeerID: peer.clusterPeerID,
		Opcode:        frame.Opcode,
		RPCID:         frame.RPCID,
		Payload:       frame.Payload,
	})
	if err != nil {
		peer.Logger().Warn("peer frame forwarding failed", "peer", peer.remoteID, "err", err)
		peer.Close()
	} else if done != nil {
		// 3. Wait for PeerMessageHandled only for requests and broadcasts.
		// Matched responses let the reader continue as soon as forwarding succeeds.
		select {
		case <-done:
		case <-peer.WaitUntilClosed():
		case <-time.After(inboundFrameTimeout):
			peer.Close()
		}
	}
	return true
}

// shardMessageHandled resumes the reader when the expected slave reports
// that its handler returned. Any sync work the handler queued can continue.
func (peer *PeerConn) shardMessageHandled(chainID *big.Int) {
	peer.ingressMu.Lock()
	defer peer.ingressMu.Unlock()
	if peer.waitingChain != nil && peer.waitingChain.Cmp(chainID) == 0 {
		close(peer.messageHandled)
		peer.waitingChain, peer.messageHandled = nil, nil
	}
}

// shardResponse identifies one expected reply. Each shard allocates its own
// increasing RPC IDs, and replies on the same shard can arrive out of order.
type shardResponse struct {
	chain  common.Hash
	rpcID  uint64
	opcode byte
}

// trackShardRequest records the response we expect from the external peer
// when a local slave initiates an RPC. Only the slave waits for the result.
func (peer *PeerConn) trackShardRequest(frame *wire.P2PFrame) {
	// 1. Skip replies, broadcasts and root-chain traffic.
	ser := shardSerializers[frame.Opcode]
	if ser == nil || frame.RPCID == 0 || ser.ResponseOpCode == frame.Opcode || frame.ChainID.Sign() == 0 {
		return
	}
	// 2. Key the entry by the expected reply opcode and the shard's RPC ID.
	key := shardResponse{common.BigToHash(frame.ChainID), frame.RPCID, ser.ResponseOpCode}
	peer.ingressMu.Lock()
	defer peer.ingressMu.Unlock()

	// 3. Expire unanswered requests locally. The slave's RPC timeout is
	// independent and sends no cancellation to the master.
	peer.pendingShardRPCs[key] = time.AfterFunc(qkc.SyncTimeout, func() {
		peer.ingressMu.Lock()
		delete(peer.pendingShardRPCs, key)
		peer.ingressMu.Unlock()
	})
}

// consumeShardResponse checks the chain, RPC ID and response opcode together.
// Removing the match before forwarding allows exactly one reply per request.
func (peer *PeerConn) consumeShardResponse(frame *wire.P2PFrame) bool {
	key := shardResponse{common.BigToHash(frame.ChainID), frame.RPCID, frame.Opcode}
	peer.ingressMu.Lock()
	defer peer.ingressMu.Unlock()
	timer := peer.pendingShardRPCs[key]
	if timer == nil {
		return false
	}
	timer.Stop()
	delete(peer.pendingShardRPCs, key)
	return true
}

// clearShardRPCs stops outstanding response timers when the peer writer exits.
func (peer *PeerConn) clearShardRPCs() {
	peer.ingressMu.Lock()
	defer peer.ingressMu.Unlock()
	for _, timer := range peer.pendingShardRPCs {
		timer.Stop()
	}
	clear(peer.pendingShardRPCs)
}

// -- Send queued shard frames to the peer -------------------------------------

// EnqueueFrame accepts a forwarded frame without waiting for network I/O.
// The frame and its referenced data must remain immutable after the call.
// Limits include the in-flight frame; overflow disconnects only this peer.
func (peer *PeerConn) EnqueueFrame(frame *wire.P2PFrame) error {
	if frame == nil {
		return fmt.Errorf("%w: missing forwarded P2P frame", wire.ErrInvalidFrame)
	}
	if frame.ChainID == nil || frame.ChainID.Sign() < 0 || frame.ChainID.BitLen() > 256 {
		return fmt.Errorf("%w: invalid forwarded chain ID", wire.ErrInvalidFrame)
	}
	if len(frame.Payload) > wire.MaxP2PPayloadLen {
		return fmt.Errorf("%w: forwarded payload too large", wire.ErrInvalidFrame)
	}
	size := wire.P2PFrameHeaderSize + len(frame.Payload)

	peer.sendMu.Lock()
	defer peer.sendMu.Unlock()

	if !peer.IsActive() {
		return conn.ErrNotActive
	}
	if peer.sendCount >= maxQueuedPeerFrames || peer.sendBytes+size > maxQueuedPeerBytes {
		peer.Close()
		return errPeerQueueFull
	}
	peer.sendCount++
	peer.sendBytes += size
	peer.sendQueue <- frame
	return nil
}

// sendLoop writes frames from local slaves to the external peer in queue order.
// A slave's RPC reply carries the result. Its separate PeerMessageHandled
// command releases the reader even if the reply is still queued.
func (peer *PeerConn) sendLoop() {
	defer func() {
		peer.clearShardRPCs()
		peer.sendMu.Lock()
		for len(peer.sendQueue) > 0 {
			<-peer.sendQueue
		}
		peer.sendBytes, peer.sendCount = 0, 0
		peer.sendMu.Unlock()
		close(peer.sendDone)
	}()

	for {
		if peer.IsClosed() {
			return
		}
		select {
		case <-peer.WaitUntilClosed():
			return
		case frame := <-peer.sendQueue:
			// 1. Register slave-initiated requests before the peer can reply.
			peer.trackShardRequest(frame)

			// 2. Write the original frame, preserving the slave's RPC ID.
			if err := peer.WriteFrame(frame); err != nil {
				peer.Close()
				return
			}

			// 3. Release queue capacity only after the write completes.
			peer.sendMu.Lock()
			peer.sendBytes -= wire.P2PFrameHeaderSize + len(frame.Payload)
			peer.sendCount--
			peer.sendMu.Unlock()
		}
	}
}

// -- Send root-chain messages to the peer -------------------------------------

// SendNewTip announces the master's root tip with ChainID zero and no shard tip.
// Slaves announce both their root and shard tips through internal communication;
// the master relays those announcements with the slave's ChainID via WriteFrame.
func (peer *PeerConn) SendNewTip(rootTip *qkctypes.RootBlockHeader) error {
	if rootTip == nil {
		return errors.New("root tip must not be nil")
	}
	peer.tipMu.RLock()
	// Match root-chain fork choice: a heavier fork may have the same or a lower
	// height. Skip tips whose total difficulty does not exceed the peer's tip.
	skip := peer.lastTip != nil && rootTip.TotalDifficulty.Cmp(&peer.lastTip.TotalDifficulty) <= 0
	peer.tipMu.RUnlock()
	if skip {
		return nil
	}
	encoded, err := rootTip.MarshalSSZ()
	if err != nil {
		return fmt.Errorf("encode root tip: %w", err)
	}
	return peer.SendP2PCommand(wire.RootChainID(), byte(wire.CommandOpNewTip), &wire.NewTipCommand{RootTip: encoded})
}

// SendGetRootHeaders queries by hash when height is nil. Otherwise hash must be
// zero and height must be a nonnegative uint256. Reverse selects genesis direction.
// limit is an upper bound; a peer may return fewer headers. The caller sizes
// requests using estimated response bytes and handles partial or empty replies
// without assuming that a short response means the end of the chain.
func (peer *PeerConn) SendGetRootHeaders(ctx context.Context, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) (*qkcnet.RootHeadersResult, error) {
	request := &wire.GetRootHeadersRequest{
		Type: wire.HeaderOriginHash, Data: hash, Limit: limit, Skip: skip, Direction: uint8(wire.DirectionTip),
	}
	if reverse {
		request.Direction = uint8(wire.DirectionGenesis)
	}
	if height != nil {
		if hash != (common.Hash{}) || height.Sign() < 0 || height.BitLen() > 256 {
			return nil, errors.New("root header origin must be a hash or a nonnegative uint256 height")
		}
		request.Type = wire.HeaderOriginHeight
		height.FillBytes(request.Data[:])
	}
	response, err := peer.SendP2PRPC(ctx, wire.RootChainID(), byte(wire.CommandOpGetRootHeadersRequest), request)
	if err != nil {
		return nil, err
	}
	result, ok := response.(*wire.GetRootHeadersResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected root headers response %T", response)
	}
	decoded := &qkcnet.RootHeadersResult{RootTip: new(qkctypes.RootBlockHeader), Headers: make([]*qkctypes.RootBlockHeader, len(result.Headers))}
	if err := decoded.RootTip.UnmarshalSSZ(result.RootTip); err != nil {
		return nil, fmt.Errorf("decode root tip: %w", err)
	}
	for index, encoded := range result.Headers {
		decoded.Headers[index] = new(qkctypes.RootBlockHeader)
		if err := decoded.Headers[index].UnmarshalSSZ(encoded); err != nil {
			return nil, fmt.Errorf("decode root header %d: %w", index, err)
		}
	}
	return decoded, nil
}

// SendGetRootBlocks requests a batch of root blocks. The caller must bound the
// request and expected response sizes. A peer may return fewer blocks; match
// returned blocks by hash and reschedule missing ones with bounded retries.
func (peer *PeerConn) SendGetRootBlocks(ctx context.Context, hashes []common.Hash) ([]*qkctypes.RootBlock, error) {
	response, err := peer.SendP2PRPC(ctx, wire.RootChainID(), byte(wire.CommandOpGetRootBlocksRequest), &wire.GetRootBlocksRequest{Hashes: hashes})
	if err != nil {
		return nil, err
	}
	result, ok := response.(*wire.GetRootBlocksResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected root blocks response %T", response)
	}
	blocks := make([]*qkctypes.RootBlock, len(result.Blocks))
	for index, encoded := range result.Blocks {
		blocks[index] = new(qkctypes.RootBlock)
		if err := blocks[index].UnmarshalSSZ(encoded); err != nil {
			return nil, fmt.Errorf("decode root block %d: %w", index, err)
		}
	}
	return blocks, nil
}

// -- Receive from external peer: root-chain handlers --------------------------

func (peer *PeerConn) handleNewTip(req wire.SSZMessage) (wire.SSZMessage, error) {
	command := req.(*wire.NewTipCommand)
	if len(command.ShardTip) != 0 {
		return nil, errors.New("root-chain tip must omit shard tip")
	}
	rootTip := new(qkctypes.RootBlockHeader)
	if err := rootTip.UnmarshalSSZ(command.RootTip); err != nil {
		return nil, fmt.Errorf("decode root tip: %w", err)
	}
	peer.updateRootTip(rootTip)
	return nil, peer.handler.HandleNewTip(peer.clusterPeerID, rootTip)
}

func (peer *PeerConn) handleGetRootHeaders(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.GetRootHeadersRequest)
	if request.Type != wire.HeaderOriginHash && request.Type != wire.HeaderOriginHeight {
		return nil, errors.New("invalid root header origin type")
	}
	direction := wire.Direction(request.Direction)
	if direction != wire.DirectionGenesis && direction != wire.DirectionTip {
		return nil, errors.New("invalid root header direction")
	}
	hash := request.Data
	var height *big.Int
	if request.Type == wire.HeaderOriginHeight {
		height = new(big.Int).SetBytes(request.Data[:])
		hash = common.Hash{}
	}
	result, err := peer.handler.GetRootHeaders(peer.clusterPeerID, hash, height, request.Limit, request.Skip, direction == wire.DirectionGenesis)
	if err != nil {
		return nil, err
	}
	if result == nil || result.RootTip == nil {
		return nil, errors.New("root headers handler returned no root tip")
	}
	encoded, err := result.RootTip.MarshalSSZ()
	if err != nil {
		return nil, fmt.Errorf("encode root tip: %w", err)
	}
	response := &wire.GetRootHeadersResponse{RootTip: encoded, Headers: make([]wire.Data, len(result.Headers))}
	for index, header := range result.Headers {
		if header == nil {
			return nil, fmt.Errorf("nil root header at index %d", index)
		}
		response.Headers[index], err = header.MarshalSSZ()
		if err != nil {
			return nil, fmt.Errorf("encode root header %d: %w", index, err)
		}
	}
	return response, nil
}

func (peer *PeerConn) handleGetRootBlocks(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.GetRootBlocksRequest)
	blocks, err := peer.handler.GetRootBlocks(peer.clusterPeerID, request.Hashes)
	if err != nil {
		return nil, err
	}
	response := &wire.GetRootBlocksResponse{Blocks: make([]wire.Data, len(blocks))}
	for index, block := range blocks {
		if block == nil {
			return nil, fmt.Errorf("nil root block at index %d", index)
		}
		response.Blocks[index], err = block.MarshalSSZ()
		if err != nil {
			return nil, fmt.Errorf("encode root block %d: %w", index, err)
		}
	}
	return response, nil
}
