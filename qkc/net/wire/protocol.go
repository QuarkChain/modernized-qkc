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

package wire

import (
	"fmt"
)

// Direction matches the P2P sync Direction enum in
// quarkchain/cluster/p2p_commands.py.
//
//	DIRECTIONS = [GENESIS, TIP]
//	class Direction(IntEnum):
//	    GENESIS = 0
//	    TIP     = 1
type Direction uint8

const (
	// DirectionGenesis walks toward lower block heights.
	DirectionGenesis Direction = 0
	// DirectionTip walks toward higher block heights.
	DirectionTip Direction = 1
)

func (d Direction) String() string {
	switch d {
	case DirectionGenesis:
		return "GENESIS"
	case DirectionTip:
		return "TIP"
	default:
		return fmt.Sprintf("Direction(%d)", uint8(d))
	}
}

// Header origin types match the root and minor block header requests with skip
// in quarkchain/cluster/p2p_commands.py.
const (
	// HeaderOriginHash interprets Data as a block hash.
	HeaderOriginHash uint8 = 0
	// HeaderOriginHeight interprets Data as a big-endian block height.
	HeaderOriginHeight uint8 = 1
)

// SSZMessage is implemented by every wire message after sszgen runs.
type SSZMessage interface {
	MarshalSSZ() ([]byte, error)
	UnmarshalSSZ([]byte) error
	SizeSSZ() int
}

// NewClusterMessage returns a new empty message struct pointer corresponding
// to the given ClusterOp. Used by the connection layer on both Master and chain
// sides to allocate the concrete type before decoding a frame payload.
func NewClusterMessage(op ClusterOp) (SSZMessage, error) {
	switch op {
	case ClusterOpSyncShardBlocksRequest:
		return &SyncShardBlocksRequest{}, nil
	case ClusterOpSyncShardBlocksResponse:
		return &SyncShardBlocksResponse{}, nil
	case ClusterOpPing:
		return &PingRequest{}, nil
	case ClusterOpPong:
		return &PongResponse{}, nil
	case ClusterOpConnectToSlavesRequest:
		return &ConnectToSlavesRequest{}, nil
	case ClusterOpConnectToSlavesResponse:
		return &ConnectToSlavesResponse{}, nil
	case ClusterOpCreateVirtualConnRequest:
		return &CreateVirtualConnRequest{}, nil
	case ClusterOpCreateVirtualConnResponse:
		return &CreateVirtualConnResponse{}, nil
	case ClusterOpDestroyVirtualConnRequest:
		return &DestroyVirtualConnRequest{}, nil
	case ClusterOpDestroyVirtualConnResponse:
		return &DestroyVirtualConnResponse{}, nil
	case ClusterOpClosePeerCommand:
		return &ClosePeerCommand{}, nil
	case ClusterOpPeerMessageHandledCommand:
		return &PeerMessageHandledCommand{}, nil
	case ClusterOpAddRootBlockRequest:
		return &AddRootBlockRequest{}, nil
	case ClusterOpAddRootBlockResponse:
		return &AddRootBlockResponse{}, nil
	case ClusterOpGetUnconfirmedHeadersRequest:
		return &GetUnconfirmedHeadersRequest{}, nil
	case ClusterOpGetUnconfirmedHeadersResponse:
		return &GetUnconfirmedHeadersResponse{}, nil
	case ClusterOpAddShardBlockHeaderRequest:
		return &AddShardBlockHeaderRequest{}, nil
	case ClusterOpAddShardBlockHeaderResponse:
		return &AddShardBlockHeaderResponse{}, nil
	case ClusterOpAddXshardTxListRequest:
		return &AddXshardTxListRequest{}, nil
	case ClusterOpAddXshardTxListResponse:
		return &AddXshardTxListResponse{}, nil
	case ClusterOpGetRootChainStakesRequest:
		return &GetRootChainStakesRequest{}, nil
	case ClusterOpGetRootChainStakesResponse:
		return &GetRootChainStakesResponse{}, nil

	default:
		return nil, fmt.Errorf("unknown ClusterOp: 0x%x", op)
	}
}

// NewCommandMessage returns a new empty message struct pointer corresponding
// to the given CommandOp.
func NewCommandMessage(op CommandOp) (SSZMessage, error) {
	switch op {
	case CommandOpHello:
		return &HelloCommand{}, nil
	case CommandOpNewTip:
		return &NewTipCommand{}, nil
	case CommandOpNewTransactions:
		return &NewTransactionsCommand{}, nil
	case CommandOpGetRootHeadersRequest:
		return &GetRootHeadersRequest{}, nil
	case CommandOpGetRootHeadersResponse:
		return &GetRootHeadersResponse{}, nil
	case CommandOpGetRootBlocksRequest:
		return &GetRootBlocksRequest{}, nil
	case CommandOpGetRootBlocksResponse:
		return &GetRootBlocksResponse{}, nil
	case CommandOpGetShardHeadersRequest:
		return &GetShardHeadersRequest{}, nil
	case CommandOpGetShardHeadersResponse:
		return &GetShardHeadersResponse{}, nil
	case CommandOpGetShardBlocksRequest:
		return &GetShardBlocksRequest{}, nil
	case CommandOpGetShardBlocksResponse:
		return &GetShardBlocksResponse{}, nil
	default:
		return nil, fmt.Errorf("unknown CommandOp: 0x%x", op)
	}
}
