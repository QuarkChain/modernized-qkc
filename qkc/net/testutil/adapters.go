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

package testutil

import (
	"context"
	"math/big"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

type SlaveClientAdapter struct{}

func (SlaveClientAdapter) ClosePeer(uint64) { panic("unexpected ClosePeer") }

func (SlaveClientAdapter) BroadcastXShardTxList(context.Context, *big.Int, common.Hash, []*types.DepositTx) error {
	panic("unexpected BroadcastXShardTxList")
}
func (SlaveClientAdapter) SendShardBlockHeaderToMaster(context.Context, *types.Header, *uint256.Int) error {
	panic("unexpected SendShardBlockHeaderToMaster")
}
func (SlaveClientAdapter) BroadcastNewTip(*qkctypes.RootBlockHeader, *types.Header) error {
	panic("unexpected BroadcastNewTip")
}
func (SlaveClientAdapter) BroadcastTransactions(types.Transactions, ...uint64) error {
	panic("unexpected BroadcastTransactions")
}
func (SlaveClientAdapter) SendGetShardHeaders(context.Context, uint64, common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
	panic("unexpected SendGetShardHeaders")
}
func (SlaveClientAdapter) SendGetShardBlocks(context.Context, uint64, []common.Hash) ([]*types.Block, error) {
	panic("unexpected SendGetShardBlocks")
}

type P2PClientAdapter struct{}

func (P2PClientAdapter) ClosePeer(uint64) { panic("unexpected ClosePeer") }
func (P2PClientAdapter) BroadcastNewTip(*qkctypes.RootBlockHeader) error {
	panic("unexpected BroadcastNewTip")
}
func (P2PClientAdapter) SendGetRootHeaders(context.Context, uint64, common.Hash, *big.Int, uint32, uint32, bool) (*qkcnet.RootHeadersResult, error) {
	panic("unexpected SendGetRootHeaders")
}
func (P2PClientAdapter) SendGetRootBlocks(context.Context, uint64, []common.Hash) ([]*qkctypes.RootBlock, error) {
	panic("unexpected SendGetRootBlocks")
}

type VirtualHandlerAdapter struct{}

func (VirtualHandlerAdapter) HandleNewTip(uint64, *qkctypes.RootBlockHeader, *types.Header) error {
	panic("unexpected HandleNewTip")
}
func (VirtualHandlerAdapter) HandleNewTransactions(uint64, types.Transactions) error {
	panic("unexpected HandleNewTransactions")
}
func (VirtualHandlerAdapter) GetShardHeaders(common.Hash, *big.Int, uint32, uint32, bool) ([]*types.Header, error) {
	panic("unexpected GetShardHeaders")
}
func (VirtualHandlerAdapter) GetShardBlocks([]common.Hash) ([]*types.Block, error) {
	panic("unexpected GetShardBlocks")
}

type XshardHandlerAdapter struct{}

func (XshardHandlerAdapter) AddXshardTxList(common.Hash, []*types.DepositTx) error {
	panic("unexpected AddXshardTxList")
}

type SlaveBackendAdapter struct {
	VirtualHandlerAdapter
	XshardHandlerAdapter
}

func (SlaveBackendAdapter) SyncShardBlocks(context.Context, []common.Hash, uint64) error {
	panic("unexpected SyncShardBlocks")
}

func (SlaveBackendAdapter) Init(*qkctypes.RootBlock) error { panic("unexpected Init") }
func (SlaveBackendAdapter) HandlePeerClosed(uint64)        {}
func (SlaveBackendAdapter) AddRootBlock(*qkctypes.RootBlock) (bool, error) {
	panic("unexpected AddRootBlock")
}
func (SlaveBackendAdapter) GetRootChainStakes(common.Address, common.Hash) (*uint256.Int, common.Address, error) {
	panic("unexpected GetRootChainStakes")
}
func (SlaveBackendAdapter) GetUnconfirmedHeaderList() ([]*types.Header, error) {
	panic("unexpected GetUnconfirmedHeaderList")
}

type MasterHandlerAdapter struct{}

func (MasterHandlerAdapter) SyncShardBlocks([]common.Hash, uint64) error {
	panic("unexpected SyncShardBlocks")
}

func (MasterHandlerAdapter) CreateShards(*qkctypes.RootBlock) error {
	panic("unexpected CreateShards")
}
func (MasterHandlerAdapter) AddRootBlock(*qkctypes.RootBlock) error {
	panic("unexpected AddRootBlock")
}
func (MasterHandlerAdapter) GetRootChainStakes(common.Address, common.Hash) (*qkcnet.RootChainStakesResult, error) {
	panic("unexpected GetRootChainStakes")
}
func (MasterHandlerAdapter) GetUnconfirmedHeaders() ([]*types.Header, error) {
	panic("unexpected GetUnconfirmedHeaders")
}

type MasterCommHandlerAdapter struct{}

func (MasterCommHandlerAdapter) DialToSlave(context.Context, qkcnet.SlaveInfo) error {
	panic("unexpected DialToSlave")
}
func (MasterCommHandlerAdapter) CreateVirtualConn(uint64) error {
	panic("unexpected CreateVirtualConn")
}
func (MasterCommHandlerAdapter) DestroyVirtualConn(uint64) { panic("unexpected DestroyVirtualConn") }

type SlaveHandlerAdapter struct{}

func (SlaveHandlerAdapter) PeerMessageHandled(uint64, *big.Int) {
	panic("unexpected PeerMessageHandled")
}

func (SlaveHandlerAdapter) ClosePeer(uint64) { panic("unexpected ClosePeer") }

func (SlaveHandlerAdapter) AddShardBlockHeader(*big.Int, *types.Header, *uint256.Int) error {
	panic("unexpected AddShardBlockHeader")
}
func (SlaveHandlerAdapter) ForwardToPeer(uint64, *wire.P2PFrame) error {
	panic("unexpected ForwardToPeer")
}

type PeerHandlerAdapter struct{}

func (PeerHandlerAdapter) HandleNewTip(uint64, *qkctypes.RootBlockHeader) error {
	panic("unexpected HandleNewTip")
}
func (PeerHandlerAdapter) GetRootHeaders(uint64, common.Hash, *big.Int, uint32, uint32, bool) (*qkcnet.RootHeadersResult, error) {
	panic("unexpected GetRootHeaders")
}
func (PeerHandlerAdapter) GetRootBlocks(uint64, []common.Hash) ([]*qkctypes.RootBlock, error) {
	panic("unexpected GetRootBlocks")
}
func (PeerHandlerAdapter) ForwardToSlave(*big.Int, *wire.ClusterFrame) error {
	panic("unexpected ForwardToSlave")
}

type PeerBackendAdapter struct {
	PeerHandlerAdapter
}

func (PeerBackendAdapter) Ready() bool                        { panic("unexpected Ready") }
func (PeerBackendAdapter) RootTip() *qkctypes.RootBlockHeader { panic("unexpected RootTip") }
func (PeerBackendAdapter) HandlePeerClosed(uint64)            { panic("unexpected HandlePeerClosed") }
func (PeerBackendAdapter) CreateVirtualConn(uint64) error     { panic("unexpected CreateVirtualConn") }
func (PeerBackendAdapter) DestroyVirtualConn(uint64) error    { panic("unexpected DestroyVirtualConn") }
