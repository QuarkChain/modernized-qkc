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

// Package masternet implements master-side cluster connections.
package masternet

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"net"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
)

// SlaveHandler handles business requests and forwards peer frames from slaves.
// Calls may run concurrently. Business methods return *wire.RemoteError for
// rejections; other business errors close the connection.
// sourceChainID is an independent copy of the configured
// remote chain ID. The owner admits reports after identity checks and slave
// interconnection.
type SlaveHandler interface {
	// ClosePeer asks the backend to disconnect the target peer.
	ClosePeer(peerID uint64)

	// PeerMessageHandled releases the peer reader waiting for this slave.
	PeerMessageHandled(peerID uint64, sourceChainID *big.Int)

	AddShardBlockHeader(sourceChainID *big.Int, header *types.Header, coinbaseAmount *uint256.Int) error

	// ForwardToPeer sends a frame using the source slave chain ID.
	ForwardToPeer(peerID uint64, frame *wire.P2PFrame) error
}

// SlaveConnConfig configures the master's connection to a slave.
type SlaveConnConfig struct {
	Conn          net.Conn
	RemoteChainID *big.Int
	Handler       SlaveHandler
	Logger        log.Logger
}

// SlaveConn wraps one master-to-slave TCP connection. The owner establishes the
// TCP connection, starts it, and verifies the slave with SendPing. The
// owner watches WaitUntilClosed and decides whether to stop the master.
type SlaveConn struct {
	*conn.BaseConn

	remoteChainID *big.Int
	handler       SlaveHandler
}

// NewSlaveConn wraps a TCP connection without starting it. On error the caller
// retains ownership of cfg.Conn. RemoteChainID must be positive and fit in
// uint256.
func NewSlaveConn(cfg SlaveConnConfig) (*SlaveConn, error) {
	if cfg.Conn == nil {
		return nil, errors.New("slave connection must not be nil")
	}
	if cfg.Handler == nil {
		return nil, errors.New("slave handler must not be nil")
	}
	if err := conn.ValidateSlaveChainID(cfg.RemoteChainID); err != nil {
		return nil, err
	}
	transport, err := conn.NewMasterSlaveTransport(cfg.Conn)
	if err != nil {
		return nil, err
	}

	sc := &SlaveConn{
		remoteChainID: new(big.Int).Set(cfg.RemoteChainID),
		handler:       cfg.Handler,
	}
	sc.BaseConn = conn.NewBaseConn(conn.Config{
		Transport:   transport,
		Serializers: conn.ClusterSerializers(),
		NonRPCOps:   conn.ClusterNonRPCOps(),
		Handlers: map[byte]conn.TypedHandler{
			byte(wire.ClusterOpClosePeerCommand):           sc.handleClosePeer,
			byte(wire.ClusterOpPeerMessageHandledCommand):  sc.handlePeerMessageHandled,
			byte(wire.ClusterOpAddShardBlockHeaderRequest): sc.handleAddShardBlockHeader,
		},
		Forwarder: sc.routeFrame,
		Logger:    cfg.Logger,
	})
	return sc, nil
}

// RemoteChainID returns an independent copy of the expected remote chain ID.
func (sc *SlaveConn) RemoteChainID() *big.Int {
	return new(big.Int).Set(sc.remoteChainID)
}

// -- Send to slave (cluster) --------------------------------------------------

// SendPing verifies that the slave's PONG matches its configured chain ID.
// The first PING checks identity without a root tip. After all slaves connect
// to each other, a second PING carries the root tip to initialize their shards.
// A nil rootTip sends an identity-only PING.
// The caller is responsible for setting an appropriate context deadline.
// The owner must close the connection on any error and complete identity
// verification before starting business activity.
func (sc *SlaveConn) SendPing(ctx context.Context, rootTip *qkctypes.RootBlock) error {
	req := &wire.PingRequest{}
	if rootTip != nil {
		encoded, err := rootTip.MarshalSSZ()
		if err != nil {
			return fmt.Errorf("encode ping root tip: %w", err)
		}
		req.HasRootTip, req.RootTip = true, encoded
	}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpPing), req)
	if err != nil {
		return err
	}
	pong, ok := resp.(*wire.PongResponse)
	if !ok {
		return fmt.Errorf("unexpected ping response %T", resp)
	}
	id := pong.ChainID.ToBig()
	if id.Cmp(sc.remoteChainID) != 0 {
		return fmt.Errorf("slave chain ID mismatch: expected %s, got %s", sc.remoteChainID, id)
	}
	return nil
}

// SendConnectToSlaves asks the slave to connect to the listed slaves. As in
// pyquarkchain, success requires one empty result per requested slave. The owner
// must call this on one slave at a time and await its response before sending
// to the next slave; failure aborts cluster initialization without a retry.
// The caller is responsible for setting an appropriate context deadline.
func (sc *SlaveConn) SendConnectToSlaves(ctx context.Context, slaves []qkcnet.SlaveInfo) error {
	req := &wire.ConnectToSlavesRequest{SlaveInfoList: make([]*wire.SlaveInfo, len(slaves))}
	for i, slave := range slaves {
		if slave.Host == "" || slave.Port == 0 {
			return fmt.Errorf("invalid slave address at index %d: host %q, port %d", i, slave.Host, slave.Port)
		}
		if slave.ChainID == nil || slave.ChainID.Sign() <= 0 || slave.ChainID.BitLen() > 256 {
			return fmt.Errorf("invalid slave chain ID at index %d: %v", i, slave.ChainID)
		}
		req.SlaveInfoList[i] = &wire.SlaveInfo{Host: []byte(slave.Host), Port: slave.Port, ChainID: *uint256.MustFromBig(slave.ChainID)}
	}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpConnectToSlavesRequest), req)
	if err != nil {
		return err
	}
	result, ok := resp.(*wire.ConnectToSlavesResponse)
	if !ok {
		return fmt.Errorf("unexpected connect to slaves response %T", resp)
	}
	if len(result.ResultList) != len(req.SlaveInfoList) {
		return fmt.Errorf("slave %s returned %d connection results, want %d", sc.remoteChainID, len(result.ResultList), len(req.SlaveInfoList))
	}
	for index, failure := range result.ResultList {
		if len(failure) != 0 {
			target := req.SlaveInfoList[index].ChainID.ToBig()
			return fmt.Errorf("slave %s failed to connect to slave %s: %q", sc.remoteChainID, target, failure)
		}
	}
	return nil
}

// SendCreateVirtualConn waits until the slave has registered the peer route.
// A nonzero ErrorCode is returned as *wire.RemoteError.
// Transport and context errors are returned unchanged for the owner to handle.
func (sc *SlaveConn) SendCreateVirtualConn(ctx context.Context, clusterPeerID uint64) error {
	if clusterPeerID == 0 {
		return errors.New("cluster peer ID must not be zero")
	}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpCreateVirtualConnRequest), &wire.CreateVirtualConnRequest{ClusterPeerID: clusterPeerID})
	if err != nil {
		return err
	}
	result, ok := resp.(*wire.CreateVirtualConnResponse)
	if !ok {
		return fmt.Errorf("unexpected create virtual connection response %T", resp)
	}
	if result.ErrorCode != 0 {
		return &wire.RemoteError{Code: result.ErrorCode}
	}
	return nil
}

// SendDestroyVirtualConn waits until the slave has removed and closed the route.
// Transport and context errors are returned unchanged for the owner to handle.
func (sc *SlaveConn) SendDestroyVirtualConn(ctx context.Context, clusterPeerID uint64) error {
	if clusterPeerID == 0 {
		return errors.New("cluster peer ID must not be zero")
	}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpDestroyVirtualConnRequest), &wire.DestroyVirtualConnRequest{ClusterPeerID: clusterPeerID})
	if err != nil {
		return err
	}
	if _, ok := resp.(*wire.DestroyVirtualConnResponse); !ok {
		return fmt.Errorf("unexpected destroy virtual connection response %T", resp)
	}
	return nil
}

// SendSyncShardBlocks waits for the slave to import and report the requested blocks.
func (sc *SlaveConn) SendSyncShardBlocks(ctx context.Context, hashes []common.Hash, clusterPeerID uint64) error {
	if clusterPeerID == 0 {
		return errors.New("cluster peer ID must not be zero")
	}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpSyncShardBlocksRequest), &wire.SyncShardBlocksRequest{Hashes: hashes, ClusterPeerID: clusterPeerID})
	if err != nil {
		return err
	}
	result, ok := resp.(*wire.SyncShardBlocksResponse)
	if !ok {
		return fmt.Errorf("unexpected sync shard blocks response %T", resp)
	}
	if result.ErrorCode != 0 {
		return &wire.RemoteError{Code: result.ErrorCode}
	}
	return nil
}

// SendAddRootBlock encodes and sends a root block, preserving remote error codes.
func (sc *SlaveConn) SendAddRootBlock(ctx context.Context, root *qkctypes.RootBlock) error {
	if root == nil {
		return errors.New("root block must not be nil")
	}
	encoded, err := root.MarshalSSZ()
	if err != nil {
		return fmt.Errorf("encode root block: %w", err)
	}
	req := &wire.AddRootBlockRequest{RootBlock: encoded}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpAddRootBlockRequest), req)
	if err != nil {
		return err
	}
	result, ok := resp.(*wire.AddRootBlockResponse)
	if !ok {
		return fmt.Errorf("unexpected add root block response %T", resp)
	}
	if result.ErrorCode != 0 {
		return &wire.RemoteError{Code: result.ErrorCode}
	}
	return nil
}

// SendGetRootChainStakes returns the slave's staking response. A nonzero remote
// ErrorCode is returned as *wire.RemoteError; transport and context errors are
// returned unchanged. Business values are decoded before returning.
func (sc *SlaveConn) SendGetRootChainStakes(ctx context.Context, address common.Address, shardBlockHash common.Hash) (*qkcnet.RootChainStakesResult, error) {
	req := &wire.GetRootChainStakesRequest{Address: address, ShardBlockHash: shardBlockHash}
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpGetRootChainStakesRequest), req)
	if err != nil {
		return nil, err
	}
	result, ok := resp.(*wire.GetRootChainStakesResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected get root chain stakes response %T", resp)
	}
	if result.ErrorCode != 0 {
		return nil, &wire.RemoteError{Code: result.ErrorCode}
	}
	return &qkcnet.RootChainStakesResult{Stakes: result.Stakes.Clone(), Signer: result.Signer}, nil
}

// SendGetUnconfirmedHeaders asks a slave for its unconfirmed shard headers.
func (sc *SlaveConn) SendGetUnconfirmedHeaders(ctx context.Context) ([]*types.Header, error) {
	resp, err := sc.SendRPC(ctx, byte(wire.ClusterOpGetUnconfirmedHeadersRequest), &wire.GetUnconfirmedHeadersRequest{})
	if err != nil {
		return nil, err
	}
	result, ok := resp.(*wire.GetUnconfirmedHeadersResponse)
	if !ok {
		return nil, fmt.Errorf("unexpected get unconfirmed headers response %T", resp)
	}
	if result.ErrorCode != 0 {
		return nil, &wire.RemoteError{Code: result.ErrorCode}
	}
	headers := make([]*types.Header, len(result.HeaderList))
	for i, encoded := range result.HeaderList {
		headers[i] = new(types.Header)
		if err := rlp.DecodeBytes(encoded, headers[i]); err != nil {
			return nil, fmt.Errorf("decode unconfirmed header %d: %w", i, err)
		}
	}
	return headers, nil
}

// -- Receive from slave: forward to external peers (P2P) -----------------------

// routeFrame consumes peer traffic so it cannot enter local RPC dispatch.
func (sc *SlaveConn) routeFrame(frame wire.Frame) bool {
	peerFrame := frame.(*wire.ClusterFrame)
	if peerFrame.ClusterPeerID == 0 {
		return false
	}

	forwarded := &wire.P2PFrame{
		ChainID: sc.RemoteChainID(),
		Opcode:  peerFrame.Opcode,
		RPCID:   peerFrame.RPCID,
		Payload: peerFrame.Payload,
	}
	if err := sc.handler.ForwardToPeer(peerFrame.ClusterPeerID, forwarded); err != nil {
		sc.Logger().Debug("dropping peer frame", "chain", sc.remoteChainID, "peer", peerFrame.ClusterPeerID, "err", err)
	}
	return true
}

// -- Receive from slave: business handlers ------------------------------------

func (sc *SlaveConn) handleClosePeer(req wire.SSZMessage) (wire.SSZMessage, error) {
	command := req.(*wire.ClosePeerCommand)
	if command.ClusterPeerID == 0 {
		return nil, errors.New("cluster peer ID must not be zero")
	}
	sc.handler.ClosePeer(command.ClusterPeerID)
	return nil, nil
}

func (sc *SlaveConn) handlePeerMessageHandled(req wire.SSZMessage) (wire.SSZMessage, error) {
	command := req.(*wire.PeerMessageHandledCommand)
	if command.ClusterPeerID == 0 {
		return nil, errors.New("cluster peer ID must not be zero")
	}
	sc.handler.PeerMessageHandled(command.ClusterPeerID, sc.RemoteChainID())
	return nil, nil
}

func (sc *SlaveConn) handleAddShardBlockHeader(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.AddShardBlockHeaderRequest)
	header := new(types.Header)
	if err := rlp.DecodeBytes(request.ShardBlockHeader, header); err != nil {
		return nil, fmt.Errorf("decode shard block header: %w", err)
	}
	amount := request.CoinbaseAmount.Clone()
	code, err := wire.ErrorCode(sc.handler.AddShardBlockHeader(sc.RemoteChainID(), header, amount))
	if err != nil {
		return nil, err
	}
	return &wire.AddShardBlockHeaderResponse{ErrorCode: code}, nil
}
