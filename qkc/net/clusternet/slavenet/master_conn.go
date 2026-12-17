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
	"context"
	"errors"
	"fmt"
	"math/big"
	"net"
	"sync"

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

// MasterRequestHandler serves business requests received from the master.
// Calls may run concurrently. Return *wire.RemoteError for business rejections;
// other errors indicate handler failures and close the connection.
type MasterRequestHandler interface {
	SyncShardBlocks(hashes []common.Hash, peerID uint64) error
	CreateShards(rootTip *qkctypes.RootBlock) error
	AddRootBlock(root *qkctypes.RootBlock) error
	GetRootChainStakes(address common.Address, shardBlockHash common.Hash) (*qkcnet.RootChainStakesResult, error)
	GetUnconfirmedHeaders() ([]*types.Header, error)
}

// MasterCommHandler serves connection management requests received from Master.
// Calls may run concurrently. Creating and destroying virtual connections must
// return without waiting for peer handlers or performing network I/O.
type MasterCommHandler interface {
	DialToSlave(ctx context.Context, info qkcnet.SlaveInfo) error
	CreateVirtualConn(clusterPeerID uint64) error
	DestroyVirtualConn(clusterPeerID uint64)
}

// VirtualConnResolver looks up virtual peers on the local chain. Lookup runs on
// the MasterConn reader and must not wait for network I/O or business operations.
// The owner registers peers before forwarding traffic and removes closed peers.
type VirtualConnResolver interface {
	Lookup(clusterPeerID uint64) *VirtualConn
}

// MasterConnConfig configures the slave's connection to its master.
type MasterConnConfig struct {
	Conn                net.Conn
	LocalChainID        *big.Int
	Handler             MasterRequestHandler
	CommHandler         MasterCommHandler
	VirtualConnResolver VirtualConnResolver
	Logger              log.Logger
}

// MasterConn handles master requests and sends shard block notifications.
// Its owner watches WaitUntilClosed and decides whether to stop the slave.
type MasterConn struct {
	*conn.BaseConn

	localChainID *big.Int

	handler     MasterRequestHandler
	commHandler MasterCommHandler
	resolver    VirtualConnResolver
}

// NewMasterConn wraps an accepted master connection; the caller starts it with Start.
func NewMasterConn(cfg MasterConnConfig) (*MasterConn, error) {
	if cfg.Conn == nil {
		return nil, errors.New("master connection must not be nil")
	}
	if cfg.Handler == nil {
		return nil, errors.New("master handler must not be nil")
	}
	if cfg.CommHandler == nil {
		return nil, errors.New("master communication handler must not be nil")
	}
	if cfg.VirtualConnResolver == nil {
		return nil, errors.New("virtual connection resolver must not be nil")
	}
	if err := conn.ValidateSlaveChainID(cfg.LocalChainID); err != nil {
		return nil, err
	}
	transport, err := conn.NewMasterSlaveTransport(cfg.Conn)
	if err != nil {
		return nil, err
	}

	mc := &MasterConn{
		handler:      cfg.Handler,
		commHandler:  cfg.CommHandler,
		resolver:     cfg.VirtualConnResolver,
		localChainID: new(big.Int).Set(cfg.LocalChainID),
	}

	// The forwarder runs on the reader goroutine and must not block it.
	forwarder := mc.routeFrame

	mc.BaseConn = conn.NewBaseConn(conn.Config{
		Transport:   transport,
		Forwarder:   forwarder,
		Serializers: conn.ClusterSerializers(),
		NonRPCOps:   conn.ClusterNonRPCOps(),
		Handlers: map[byte]conn.TypedHandler{
			byte(wire.ClusterOpSyncShardBlocksRequest): mc.handleSyncShardBlocks,
			// Handlers process received requests only.
			// Communication layer.
			byte(wire.ClusterOpPing):                      mc.handlePing,
			byte(wire.ClusterOpConnectToSlavesRequest):    mc.handleConnectToSlaves,
			byte(wire.ClusterOpCreateVirtualConnRequest):  mc.handleCreateVirtualConn,
			byte(wire.ClusterOpDestroyVirtualConnRequest): mc.handleDestroyVirtualConn,

			// Business layer.
			byte(wire.ClusterOpSyncShardBlocksRequest):       mc.handleSyncShardBlocks,
			byte(wire.ClusterOpAddRootBlockRequest):          mc.handleAddRootBlock,
			byte(wire.ClusterOpGetRootChainStakesRequest):    mc.handleGetRootChainStakes,
			byte(wire.ClusterOpGetUnconfirmedHeadersRequest): mc.handleGetUnconfirmedHeaders,
		}, Logger: cfg.Logger,
	})
	return mc, nil
}

// SendAddShardBlockHeader reports a shard header and its coinbase reward to
// the master. A nonzero business error code is returned as *wire.RemoteError.
func (mc *MasterConn) SendAddShardBlockHeader(ctx context.Context, header *types.Header, coinbaseAmount *uint256.Int) error {
	if header == nil {
		return errors.New("shard block header must not be nil")
	}
	headerData, err := rlp.EncodeToBytes(header)
	if err != nil {
		return fmt.Errorf("encode shard block header: %w", err)
	}
	request := &wire.AddShardBlockHeaderRequest{ShardBlockHeader: headerData}
	if coinbaseAmount != nil {
		request.CoinbaseAmount = *coinbaseAmount
	}
	resp, err := mc.SendRPC(ctx, byte(wire.ClusterOpAddShardBlockHeaderRequest), request)
	if err != nil {
		return err
	}
	result, ok := resp.(*wire.AddShardBlockHeaderResponse)
	if !ok {
		return fmt.Errorf("unexpected add shard block header response %T", resp)
	}
	if result.ErrorCode != 0 {
		return &wire.RemoteError{Code: result.ErrorCode}
	}
	return nil
}

// ── Frame routing ───────────────────────────────────────────────────────

// routeFrame leaves master-local frames for normal dispatch and queues peer
// frames on their virtual connections.
func (mc *MasterConn) routeFrame(frame wire.Frame) bool {
	f := frame.(*wire.ClusterFrame)
	if f.ClusterPeerID == 0 {
		return false
	}

	peer := mc.resolver.Lookup(f.ClusterPeerID)
	if peer == nil {
		mc.Logger().Warn("dropping frame for unknown virtual connection", "cluster_peer_id", f.ClusterPeerID)
		return true
	}
	if err := peer.HandleFrame(f); err != nil {
		mc.Logger().Warn("dropping frame for closed virtual connection", "cluster_peer_id", f.ClusterPeerID, "err", err)
	}
	return true
}

// SendClosePeer asks Master to disconnect a peer without waiting for cleanup.
func (mc *MasterConn) SendClosePeer(peerID uint64) error {
	if peerID == 0 {
		return errors.New("cluster peer ID must not be zero")
	}
	return mc.SendCommand(byte(wire.ClusterOpClosePeerCommand), &wire.ClosePeerCommand{ClusterPeerID: peerID})
}

// SendPeerMessageHandled tells Master that a peer request or broadcast has finished.
func (mc *MasterConn) SendPeerMessageHandled(peerID uint64) error {
	if peerID == 0 {
		return errors.New("cluster peer ID must not be zero")
	}
	return mc.SendCommand(byte(wire.ClusterOpPeerMessageHandledCommand), &wire.PeerMessageHandledCommand{ClusterPeerID: peerID})
}

// ── topology & shard activation handlers ───────────────────────────────────

// handlePing handles the master's PING.
func (mc *MasterConn) handlePing(req wire.SSZMessage) (wire.SSZMessage, error) {
	ping := req.(*wire.PingRequest)
	if ping.HasRootTip {
		root := new(qkctypes.RootBlock)
		if err := root.UnmarshalSSZ(ping.RootTip); err != nil {
			return nil, fmt.Errorf("decode ping root tip: %w", err)
		}
		if err := mc.handler.CreateShards(root); err != nil {
			return nil, err
		}
	}
	return &wire.PongResponse{ChainID: *uint256.MustFromBig(mc.localChainID)}, nil
}

// handleConnectToSlaves connects to the slaves advertised by the master.
func (mc *MasterConn) handleConnectToSlaves(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.ConnectToSlavesRequest)
	result := &wire.ConnectToSlavesResponse{ResultList: make([][]byte, len(request.SlaveInfoList))}
	var wg sync.WaitGroup
	for i, info := range request.SlaveInfoList {
		wg.Add(1)
		go func(i int, info wire.SlaveInfo) {
			defer wg.Done()
			dialInfo := qkcnet.SlaveInfo{Host: string(info.Host), Port: info.Port, ChainID: info.ChainID.ToBig()}
			if err := mc.commHandler.DialToSlave(context.Background(), dialInfo); err != nil {
				result.ResultList[i] = []byte(err.Error())
			}
		}(i, *info)
	}
	wg.Wait()
	return result, nil
}

func (mc *MasterConn) handleCreateVirtualConn(req wire.SSZMessage) (wire.SSZMessage, error) {
	code, err := wire.ErrorCode(mc.commHandler.CreateVirtualConn(req.(*wire.CreateVirtualConnRequest).ClusterPeerID))
	if err != nil {
		return nil, err
	}
	return &wire.CreateVirtualConnResponse{ErrorCode: code}, nil
}

func (mc *MasterConn) handleDestroyVirtualConn(req wire.SSZMessage) (wire.SSZMessage, error) {
	mc.commHandler.DestroyVirtualConn(req.(*wire.DestroyVirtualConnRequest).ClusterPeerID)
	return &wire.DestroyVirtualConnResponse{}, nil
}

// ── business RPC handlers ──────────────────────────────────────────────────
// Business RPCs operate on runtime-owned state (mining, accounts,
// transactions, queries) and delegate to MasterRequestHandler.

func (mc *MasterConn) handleSyncShardBlocks(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.SyncShardBlocksRequest)
	if request.ClusterPeerID == 0 {
		return nil, errors.New("cluster peer ID must not be zero")
	}
	code, err := wire.ErrorCode(mc.handler.SyncShardBlocks(request.Hashes, request.ClusterPeerID))
	if err != nil {
		return nil, err
	}
	return &wire.SyncShardBlocksResponse{ErrorCode: code}, nil
}

func (mc *MasterConn) handleAddRootBlock(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.AddRootBlockRequest)
	root := new(qkctypes.RootBlock)
	if err := root.UnmarshalSSZ(request.RootBlock); err != nil {
		return nil, fmt.Errorf("decode root block: %w", err)
	}
	err := mc.handler.AddRootBlock(root)
	code, err := wire.ErrorCode(err)
	if err != nil {
		return nil, err
	}
	return &wire.AddRootBlockResponse{ErrorCode: code}, nil
}

func (mc *MasterConn) handleGetRootChainStakes(req wire.SSZMessage) (wire.SSZMessage, error) {
	request := req.(*wire.GetRootChainStakesRequest)
	result, err := mc.handler.GetRootChainStakes(request.Address, request.ShardBlockHash)
	code, err := wire.ErrorCode(err)
	if err != nil {
		return nil, err
	}
	response := &wire.GetRootChainStakesResponse{ErrorCode: code}
	if code != 0 {
		return response, nil
	}
	if result == nil || result.Stakes == nil {
		return nil, errors.New("root chain stakes handler returned no result")
	}
	response.Signer = result.Signer
	response.Stakes = *result.Stakes
	return response, nil
}

func (mc *MasterConn) handleGetUnconfirmedHeaders(req wire.SSZMessage) (wire.SSZMessage, error) {
	headers, err := mc.handler.GetUnconfirmedHeaders()
	code, err := wire.ErrorCode(err)
	if err != nil {
		return nil, err
	}
	response := &wire.GetUnconfirmedHeadersResponse{ErrorCode: code}
	if code != 0 {
		return response, nil
	}
	response.HeaderList = make([]wire.Data, 0, len(headers))
	for _, header := range headers {
		encoded, err := rlp.EncodeToBytes(header)
		if err != nil {
			return nil, fmt.Errorf("encode unconfirmed header: %w", err)
		}
		response.HeaderList = append(response.HeaderList, encoded)
	}
	return response, nil
}
