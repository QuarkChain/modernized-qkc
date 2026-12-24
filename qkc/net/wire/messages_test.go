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
	"bytes"
	"encoding/binary"
	"errors"
	"fmt"
	"math"
	"math/big"
	"reflect"
	"testing"

	"github.com/OffchainLabs/methodical-ssz/ssz"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/params"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/holiman/uint256"
)

// ---- opcode → message registry ----

func TestNewClusterMessageRegistry(t *testing.T) {
	cases := []struct {
		op   ClusterOp
		want SSZMessage
	}{
		{ClusterOpPing, &PingRequest{}},
		{ClusterOpPong, &PongResponse{}},
		{ClusterOpConnectToSlavesRequest, &ConnectToSlavesRequest{}},
		{ClusterOpConnectToSlavesResponse, &ConnectToSlavesResponse{}},
		{ClusterOpCreateVirtualConnRequest, &CreateVirtualConnRequest{}},
		{ClusterOpCreateVirtualConnResponse, &CreateVirtualConnResponse{}},
		{ClusterOpDestroyVirtualConnRequest, &DestroyVirtualConnRequest{}},
		{ClusterOpDestroyVirtualConnResponse, &DestroyVirtualConnResponse{}},
		{ClusterOpClosePeerCommand, &ClosePeerCommand{}},
		{ClusterOpAddRootBlockRequest, &AddRootBlockRequest{}},
		{ClusterOpAddRootBlockResponse, &AddRootBlockResponse{}},
		{ClusterOpGetUnconfirmedHeadersRequest, &GetUnconfirmedHeadersRequest{}},
		{ClusterOpGetUnconfirmedHeadersResponse, &GetUnconfirmedHeadersResponse{}},
		{ClusterOpAddShardBlockHeaderRequest, &AddShardBlockHeaderRequest{}},
		{ClusterOpAddShardBlockHeaderResponse, &AddShardBlockHeaderResponse{}},
		{ClusterOpAddXshardTxListRequest, &AddXshardTxListRequest{}},
		{ClusterOpAddXshardTxListResponse, &AddXshardTxListResponse{}},
		{ClusterOpGetRootChainStakesRequest, &GetRootChainStakesRequest{}},
		{ClusterOpGetRootChainStakesResponse, &GetRootChainStakesResponse{}},
		{ClusterOpSyncShardBlocksRequest, &SyncShardBlocksRequest{}},
		{ClusterOpSyncShardBlocksResponse, &SyncShardBlocksResponse{}},
	}
	for _, c := range cases {
		got, err := NewClusterMessage(c.op)
		if err != nil {
			t.Fatalf("NewClusterMessage(0x%02x): %v", byte(c.op), err)
		}
		if reflect.TypeOf(got) != reflect.TypeOf(c.want) {
			t.Fatalf("NewClusterMessage(0x%02x) = %T, want %T", byte(c.op), got, c.want)
		}
		// Exercise each codec with the empty message supplied by the registry.
		t.Run(fmt.Sprintf("%T", got), func(t *testing.T) {
			roundTripSSZ(t, got)
		})
	}

	if _, err := NewClusterMessage(ClusterOp(0x98)); err == nil {
		t.Fatal("NewClusterMessage: unknown opcode must be rejected")
	}
}

func TestVirtualConnMessagesSSZ(t *testing.T) {
	for _, entry := range []struct {
		message SSZMessage
		golden  []byte
	}{
		{&CreateVirtualConnRequest{ClusterPeerID: 0x0807060504030201}, []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{&CreateVirtualConnResponse{ErrorCode: 0x04030201}, []byte{1, 2, 3, 4}},
		{&DestroyVirtualConnRequest{ClusterPeerID: 0x0807060504030201}, []byte{1, 2, 3, 4, 5, 6, 7, 8}},
		{&DestroyVirtualConnResponse{}, nil},
		{&ClosePeerCommand{ClusterPeerID: 0x0807060504030201}, []byte{1, 2, 3, 4, 5, 6, 7, 8}},
	} {
		t.Run(fmt.Sprintf("%T", entry.message), func(t *testing.T) {
			roundTripSSZ(t, entry.message)
			encoded := mustMarshalSSZ(t, entry.message)
			if !bytes.Equal(encoded, entry.golden) {
				t.Fatalf("encoding %x, want %x", encoded, entry.golden)
			}
			if len(encoded) > 0 {
				if err := entry.message.UnmarshalSSZ(encoded[:len(encoded)-1]); err == nil {
					t.Fatal("accepted truncated message")
				}
			}
			if err := entry.message.UnmarshalSSZ(append(encoded, 0)); err == nil {
				t.Fatal("accepted oversized message")
			}
		})
	}
}

func TestNewCommandMessageRegistry(t *testing.T) {
	cases := []struct {
		op   CommandOp
		want SSZMessage
	}{
		{CommandOpHello, &HelloCommand{}},
		{CommandOpNewTip, &NewTipCommand{}},
		{CommandOpNewTransactions, &NewTransactionsCommand{}},
		{CommandOpGetRootBlocksRequest, &GetRootBlocksRequest{}},
		{CommandOpGetRootBlocksResponse, &GetRootBlocksResponse{}},
		{CommandOpGetShardBlocksRequest, &GetShardBlocksRequest{}},
		{CommandOpGetShardBlocksResponse, &GetShardBlocksResponse{}},
		{CommandOpGetRootHeadersRequest, &GetRootHeadersRequest{}},
		{CommandOpGetRootHeadersResponse, &GetRootHeadersResponse{}},
		{CommandOpGetShardHeadersRequest, &GetShardHeadersRequest{}},
		{CommandOpGetShardHeadersResponse, &GetShardHeadersResponse{}},
	}
	for _, entry := range cases {
		message, err := NewCommandMessage(entry.op)
		if err != nil {
			t.Fatalf("NewCommandMessage(0x%02x): %v", byte(entry.op), err)
		}
		if reflect.TypeOf(message) != reflect.TypeOf(entry.want) {
			t.Fatalf("NewCommandMessage(0x%02x) = %T, want %T", byte(entry.op), message, entry.want)
		}
	}
	if _, err := NewCommandMessage(CommandOp(0x03)); err == nil {
		t.Fatal("NewCommandMessage: unknown opcode must be rejected")
	}
}

func TestP2PMessagesSSZ(t *testing.T) {
	registered := 0
	for opcode := 0; opcode < int(ClusterOpBase); opcode++ {
		message, err := NewCommandMessage(CommandOp(opcode))
		if err != nil {
			continue
		}
		registered++
		t.Run(fmt.Sprintf("%02x/%T", opcode, message), func(t *testing.T) {
			roundTripSSZ(t, message)
			encoded := mustMarshalSSZ(t, message)
			if len(encoded) > 0 {
				if err := message.UnmarshalSSZ(encoded[:len(encoded)-1]); err == nil {
					t.Fatal("accepted truncated P2P message")
				}
			}
		})
	}
	if registered == 0 {
		t.Fatal("no P2P messages registered")
	}
}

func TestP2PMessagePayloads(t *testing.T) {
	rootQueryGolden := make([]byte, 42)
	rootQueryGolden[1] = 0xaa
	rootQueryGolden[33], rootQueryGolden[37], rootQueryGolden[41] = 2, 3, 1
	shardQueryGolden := make([]byte, 42)
	shardQueryGolden[0], shardQueryGolden[32] = 1, 7
	shardQueryGolden[33], shardQueryGolden[37], shardQueryGolden[41] = 2, 3, 1
	// The request has a four-byte offset followed by two fixed-width hashes.
	blockHashesGolden := make([]byte, 68)
	blockHashesGolden[0], blockHashesGolden[4], blockHashesGolden[36] = 4, 1, 2
	// The response has a four-byte offset followed by a list. Its element
	// offsets are 8 and 9, measured from the start of the list.
	blocksGolden := []byte{4, 0, 0, 0, 8, 0, 0, 0, 9, 0, 0, 0, 1, 2}
	for _, entry := range []struct {
		message SSZMessage
		golden  []byte
	}{
		{&NewTipCommand{RootTip: Data{0xaa}}, []byte{8, 0, 0, 0, 9, 0, 0, 0, 0xaa}},
		{&NewTransactionsCommand{Transactions: Data{0xc0}}, []byte{4, 0, 0, 0, 0xc0}},
		{&GetRootHeadersRequest{Type: HeaderOriginHash, Data: common.Hash{0xaa}, Limit: 2, Skip: 3, Direction: uint8(DirectionTip)}, rootQueryGolden},
		{&GetShardHeadersRequest{Type: HeaderOriginHeight, Data: common.Hash{31: 7}, Limit: 2, Skip: 3, Direction: uint8(DirectionTip)}, shardQueryGolden},
		{&GetRootHeadersResponse{RootTip: Data{1}, Headers: []Data{{2}, {3}}}, nil},
		{&GetShardHeadersResponse{Headers: []Data{{3}}}, []byte{4, 0, 0, 0, 4, 0, 0, 0, 3}},
		{&GetRootBlocksRequest{Hashes: []common.Hash{{1}, {2}}}, nil},
		{&GetRootBlocksResponse{Blocks: []Data{{1}, {2}}}, nil},
		{&GetShardBlocksRequest{}, []byte{4, 0, 0, 0}},
		{&GetShardBlocksResponse{}, []byte{4, 0, 0, 0}},
		{&GetShardBlocksRequest{Hashes: []common.Hash{{1}, {2}}}, blockHashesGolden},
		{&GetShardBlocksResponse{Blocks: []Data{{1}, {2}}}, blocksGolden},
	} {
		t.Run(fmt.Sprintf("%T", entry.message), func(t *testing.T) {
			roundTripSSZ(t, entry.message)
			encoded, err := entry.message.MarshalSSZ()
			if err != nil {
				t.Fatal(err)
			}
			if entry.golden != nil && !bytes.Equal(encoded, entry.golden) {
				t.Fatalf("encoding %x, want %x", encoded, entry.golden)
			}
		})
	}
	if err := new(NewTipCommand).UnmarshalSSZ([]byte{0, 0, 0, 0, 8, 0, 0, 0}); err == nil {
		t.Fatal("accepted invalid tip offset")
	}
}

// ---- SSZ round trips ----

// roundTripSSZ marshals msg, unmarshals into a fresh value of the same type
// via the registry-independent path, and checks that the canonical encoding
// and hash tree root are preserved. This allows nil and empty lists to be
// treated as equivalent.
func roundTripSSZ(t *testing.T, msg SSZMessage) {
	t.Helper()
	enc, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ: %v", err)
	}
	if size := msg.SizeSSZ(); size != len(enc) {
		t.Fatalf("SizeSSZ() = %d, but MarshalSSZ produced %d bytes", size, len(enc))
	}

	fresh := reflect.New(reflect.TypeOf(msg).Elem()).Interface().(SSZMessage)
	if err := fresh.UnmarshalSSZ(enc); err != nil {
		t.Fatalf("UnmarshalSSZ: %v", err)
	}
	dec, err := fresh.MarshalSSZ()
	if err != nil {
		t.Fatalf("re-MarshalSSZ: %v", err)
	}
	if !bytes.Equal(enc, dec) {
		t.Fatalf("round trip mismatch:\n  got  %x\n  want %x", dec, enc)
	}
	if got, want := mustSSZRoot(t, fresh), mustSSZRoot(t, msg); got != want {
		t.Fatalf("hash tree root changed after round trip: got %x, want %x", got, want)
	}
}

func mustSSZRoot(t *testing.T, msg SSZMessage) [32]byte {
	t.Helper()
	hasher, ok := msg.(interface{ HashTreeRoot() ([32]byte, error) })
	if !ok {
		t.Fatalf("%T has no HashTreeRoot method", msg)
	}
	root, err := hasher.HashTreeRoot()
	if err != nil {
		t.Fatalf("%T.HashTreeRoot: %v", msg, err)
	}
	return root
}

func TestSSZHashTreeRootGolden(t *testing.T) {
	// The expected roots come from the SSZ field layouts. MaxInt32 gives
	// byte lists a tree depth of 26 and lists of roots a depth of 31.
	// Each list root mixes in the actual length as a little-endian chunk.
	for _, tc := range []struct {
		msg  SSZMessage
		want common.Hash
	}{
		{&PingRequest{ChainID: uint256.Int{0x0102}, HasRootTip: true, RootTip: Data{0xaa, 0xbb}},
			common.HexToHash("0xf2b1f1c04943cb36866e2fc322464a2bcee155f86d8029784553a745956eac09")},
		{&ConnectToSlavesResponse{ResultList: [][]byte{nil, []byte("x")}},
			common.HexToHash("0x91a098b1adcf571948cd2c467974d348161d4ec0608478f45c9554b23b24dbff")},
		{&SyncShardBlocksRequest{Hashes: []common.Hash{{0xaa}, {0xbb}}, ClusterPeerID: 0x0102030405060708},
			common.HexToHash("0x2bea3b221225aa3836c24f48367e05bd1acb43bb000763c65b2fd2f95aea3fde")},
	} {
		t.Run(fmt.Sprintf("%T", tc.msg), func(t *testing.T) {
			roundTripSSZ(t, tc.msg)
			if got := mustSSZRoot(t, tc.msg); got != tc.want {
				t.Fatalf("hash tree root = %x, want %x", got, tc.want)
			}
		})
	}
}

func TestChainHeaderMessagesSSZ(t *testing.T) {
	withdrawals := common.HexToHash("0x11")
	header := &types.Header{
		ParentHash:      common.HexToHash("0x12"),
		Coinbase:        common.HexToAddress("0x13"),
		Difficulty:      big.NewInt(0),
		Number:          big.NewInt(42),
		GasLimit:        1000000,
		GasUsed:         21000,
		Time:            12345,
		Extra:           (&types.QKCExtra{ChainID: big.NewInt(10002)}).Encode(),
		MixDigest:       common.HexToHash("0x0304"),
		BaseFee:         big.NewInt(100),
		WithdrawalsHash: &withdrawals,
	}
	header.Bloom[0] = 0x25
	headerData, err := rlp.EncodeToBytes(header)
	if err != nil {
		t.Fatal(err)
	}
	msg := &AddShardBlockHeaderRequest{
		ShardBlockHeader: Data(headerData),
	}
	msg.CoinbaseAmount = uint256.Int{0x0102}
	encoded, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) != msg.SizeSSZ() {
		t.Fatalf("header message size: got %d, want %d", len(encoded), msg.SizeSSZ())
	}
	// Pin the numeric byte order on the wire: reward 0x0102 must be
	// little-endian, unlike the header's MixDigest bytes.
	if want := append([]byte{0x02, 0x01}, make([]byte, 30)...); !bytes.Equal(encoded[4:36], want) {
		t.Fatalf("reward is not little-endian uint256: %x", encoded[4:36])
	}
	var decoded AddShardBlockHeaderRequest
	if err := decoded.UnmarshalSSZ(encoded); err != nil {
		t.Fatal(err)
	}
	if !bytes.Equal(decoded.ShardBlockHeader, headerData) {
		t.Fatal("SSZ changed the encoded header")
	}
	if decoded.CoinbaseAmount != msg.CoinbaseAmount {
		t.Fatal("SSZ changed the reward")
	}
	var decodedHeader types.Header
	if err := rlp.DecodeBytes(decoded.ShardBlockHeader, &decodedHeader); err != nil {
		t.Fatal(err)
	}
	if decodedHeader.Hash() != header.Hash() {
		t.Fatalf("header hash changed in round trip: got %s, want %s", decodedHeader.Hash(), header.Hash())
	}
	if _, err := msg.HashTreeRoot(); err != nil {
		t.Fatalf("header hash tree root: %v", err)
	}
}

func TestGetUnconfirmedHeadersSSZ(t *testing.T) {
	header := &types.Header{Number: big.NewInt(7), Difficulty: big.NewInt(1)}
	msg := &GetUnconfirmedHeadersResponse{HeaderList: []Data{mustRLP(t, header)}}
	encoded, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	var decoded GetUnconfirmedHeadersResponse
	if err := decoded.UnmarshalSSZ(encoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.HeaderList) != 1 {
		t.Fatal("unconfirmed header response changed in SSZ round trip")
	}
}

func mustRLP(t *testing.T, value interface{}) Data {
	t.Helper()
	data, err := rlp.EncodeToBytes(value)
	if err != nil {
		t.Fatal(err)
	}
	return Data(data)
}

func TestCrossChainDepositsSSZ(t *testing.T) {
	to := common.HexToAddress("0x1234")
	deposit := &types.DepositTx{
		Version:         types.DepositTxVersion,
		SourceBlockHash: common.HexToHash("0x56"),
		SourceLogIndex:  9,
		From:            common.HexToAddress("0x78"),
		To:              &to,
		Value:           uint256.NewInt(1000),
		GasPrice:        uint256.NewInt(2),
		Gas:             params.XShardSendGas,
		IsMove:          true,
		Data:            []byte{},
	}
	depositData, err := rlp.EncodeToBytes(deposit)
	if err != nil {
		t.Fatal(err)
	}
	msg := &AddXshardTxListRequest{
		ChainID:        uint256.Int{2},
		ShardBlockHash: deposit.SourceBlockHash,
		DepositTxList:  []Data{Data(depositData)},
	}
	encoded, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	if len(encoded) != msg.SizeSSZ() {
		t.Fatalf("deposit message size: got %d, want %d", len(encoded), msg.SizeSSZ())
	}
	var decoded AddXshardTxListRequest
	if err := decoded.UnmarshalSSZ(encoded); err != nil {
		t.Fatal(err)
	}
	if len(decoded.DepositTxList) != 1 || !bytes.Equal(decoded.DepositTxList[0], depositData) {
		t.Fatal("SSZ changed the encoded deposit")
	}
	var decodedDeposit types.DepositTx
	if err := rlp.DecodeBytes(decoded.DepositTxList[0], &decodedDeposit); err != nil {
		t.Fatal(err)
	}
	if !reflect.DeepEqual(&decodedDeposit, deposit) {
		t.Fatalf("deposit changed in round trip: got %#v, want %#v", &decodedDeposit, deposit)
	}
	if decodedDeposit.SourceBlockHash != decoded.ShardBlockHash {
		t.Fatal("deposit source does not match the enclosing list")
	}
	if _, err := msg.HashTreeRoot(); err != nil {
		t.Fatalf("deposit hash tree root: %v", err)
	}

	empty := &AddXshardTxListRequest{ChainID: uint256.Int{2}, ShardBlockHash: msg.ShardBlockHash}
	var decodedEmpty AddXshardTxListRequest
	encoded, err = empty.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	if err := decodedEmpty.UnmarshalSSZ(encoded); err != nil {
		t.Fatal(err)
	}
	if decodedEmpty.DepositTxList == nil || len(decodedEmpty.DepositTxList) != 0 {
		t.Fatal("empty deposit list must decode as a present empty list")
	}
}

func TestMasterMessagesSSZ(t *testing.T) {
	root := &AddRootBlockRequest{RootBlock: Data{0x01, 0x02}}
	roundTripSSZ(t, root)

	request := &GetRootChainStakesRequest{
		Address:        common.HexToAddress("0x1234"),
		ShardBlockHash: common.HexToHash("0x5678"),
	}
	roundTripSSZ(t, request)

	response := &GetRootChainStakesResponse{
		ErrorCode: 1,
		Signer:    common.HexToAddress("0x9abc"),
	}
	response.Stakes = uint256.Int{0x0102}
	roundTripSSZ(t, response)
}

func TestRootBlockPayloadsSSZ(t *testing.T) {
	header := &qkctypes.RootBlockHeader{Version: 1, Number: 2, Extra: []byte("root")}
	headerData, err := header.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	hello := &HelloCommand{RootBlockHeader: Data(headerData)}
	var decodedHello HelloCommand
	if err := decodedHello.UnmarshalSSZ(mustMarshalSSZ(t, hello)); err != nil {
		t.Fatal(err)
	}
	var decodedHeader qkctypes.RootBlockHeader
	if err := decodedHeader.UnmarshalSSZ(decodedHello.RootBlockHeader); err != nil {
		t.Fatal(err)
	}
	if decodedHeader.Hash() != header.Hash() {
		t.Fatal("root block header changed in SSZ message")
	}

	block := qkctypes.NewRootBlock(header, nil, nil)
	blockData, err := block.MarshalSSZ()
	if err != nil {
		t.Fatal(err)
	}
	ping := &PingRequest{HasRootTip: true, RootTip: Data(blockData)}
	var decodedPing PingRequest
	if err := decodedPing.UnmarshalSSZ(mustMarshalSSZ(t, ping)); err != nil {
		t.Fatal(err)
	}
	var decodedBlock qkctypes.RootBlock
	if err := decodedBlock.UnmarshalSSZ(decodedPing.RootTip); err != nil {
		t.Fatal(err)
	}
	if decodedBlock.Hash() != block.Hash() {
		t.Fatal("root block changed in SSZ message")
	}
}

func TestPingPongSSZRoundTrip(t *testing.T) {
	ping := &PingRequest{
		ChainID:    uint256.Int{0x010002},
		HasRootTip: true,
		RootTip:    []byte{0xaa, 0xbb},
	}
	roundTripSSZ(t, ping)

	// Explicit deep-equality on the non-empty case.
	var got PingRequest
	if err := got.UnmarshalSSZ(mustMarshalSSZ(t, ping)); err != nil {
		t.Fatalf("UnmarshalSSZ: %v", err)
	}
	if !reflect.DeepEqual(&got, ping) {
		t.Fatalf("deep mismatch: got %+v, want %+v", &got, ping)
	}

	pong := &PongResponse{ChainID: uint256.Int{2}}
	roundTripSSZ(t, pong)

	// Boundary: all dynamic fields empty.
	roundTripSSZ(t, &PingRequest{})
	roundTripSSZ(t, &PongResponse{})
}

func TestSSZLargeChainIDs(t *testing.T) {
	// Numeric uint256 is little-endian; this ID uses both the high and low bits.
	value := new(big.Int).Lsh(big.NewInt(0x40), 248)
	value.Add(value, new(big.Int).Lsh(big.NewInt(0x80), 128))
	value.Add(value, big.NewInt(0x31))
	id := *uint256.MustFromBig(value)
	if want := (uint256.Int{0x31, 0, 0x80, 0x4000000000000000}); id != want {
		t.Fatalf("chain ID byte order: have %x, want %x", id, want)
	}
	for _, msg := range []SSZMessage{
		&PingRequest{ChainID: id, HasRootTip: true, RootTip: Data{1}},
		&PongResponse{ChainID: id},
		&SlaveInfo{Host: []byte("localhost"), Port: 38391, ChainID: id},
		&ConnectToSlavesRequest{SlaveInfoList: []*SlaveInfo{{ChainID: id}}},
		&AddXshardTxListRequest{ChainID: id, DepositTxList: []Data{{1}}},
	} {
		roundTripSSZ(t, msg)
	}
	wantEncoding := [32]byte{0: 0x31, 16: 0x80, 31: 0x40}
	if got := mustMarshalSSZ(t, &PongResponse{ChainID: id}); !bytes.Equal(got, wantEncoding[:]) {
		t.Fatalf("chain ID encoding: have %x, want %x", got, id)
	}
	var pong PongResponse
	if err := pong.UnmarshalSSZ(mustMarshalSSZ(t, &PongResponse{ChainID: id})); err != nil {
		t.Fatal(err)
	}
	if got := pong.ChainID.ToBig(); got.Cmp(value) != 0 {
		t.Fatalf("decoded chain ID: have %v, want %v", got, value)
	}
}

func TestChainToChainPingCarriesChainIDWithoutRootTip(t *testing.T) {
	for _, chainID := range []uint256.Int{{1}, {2}} {
		ping := &PingRequest{ChainID: chainID, HasRootTip: false}
		encoded := mustMarshalSSZ(t, ping)

		var got PingRequest
		if err := got.UnmarshalSSZ(encoded); err != nil {
			t.Fatalf("UnmarshalSSZ for chain ID %x: %v", chainID, err)
		}
		if got.ChainID != chainID || got.HasRootTip || len(got.RootTip) != 0 {
			t.Fatalf("decoded ping = %+v, want ChainID=%x and no root tip", got, chainID)
		}
	}
}

func TestConnectToSlavesSSZRoundTrip(t *testing.T) {
	req := &ConnectToSlavesRequest{
		SlaveInfoList: []*SlaveInfo{
			{Host: []byte("10.0.0.1"), Port: 38391, ChainID: uint256.Int{1}},
			{Host: []byte("10.0.0.2"), Port: 38392, ChainID: uint256.Int{2}},
		},
	}
	roundTripSSZ(t, req)

	// Results mirror the request order; empty bytes mean success.
	resp := &ConnectToSlavesResponse{
		ResultList: [][]byte{
			nil,                    // success
			[]byte("dial timeout"), // failure
		},
	}
	roundTripSSZ(t, resp)

	// Boundary: empty lists.
	roundTripSSZ(t, &ConnectToSlavesRequest{})
	roundTripSSZ(t, &ConnectToSlavesResponse{})
}

func TestHelloCommandSSZRoundTrip(t *testing.T) {
	for _, networkID := range []uint64{2, 1<<32 + 1, math.MaxUint64} {
		msg := &HelloCommand{
			NetworkID:            networkID,
			RootBlockHeader:      []byte{0xaa, 0xbb},
			GenesisRootBlockHash: common.Hash{4, 5, 6},
		}
		roundTripSSZ(t, msg)
		var decoded HelloCommand
		if err := decoded.UnmarshalSSZ(mustMarshalSSZ(t, msg)); err != nil {
			t.Fatal(err)
		}
		if decoded.NetworkID != networkID {
			t.Fatalf("NetworkID = %d, want %d", decoded.NetworkID, networkID)
		}
	}
}

func TestSSZRejectsInvalidOffset(t *testing.T) {
	// PingRequest's RootTip offset cannot point inside its 37-byte fixed section.
	bad := make([]byte, 37)
	bad[0], bad[33] = 1, 36
	if err := new(PingRequest).UnmarshalSSZ(bad); err == nil {
		t.Fatal("UnmarshalSSZ accepted an offset inside the fixed section")
	}
}

func TestGeneratedCodecsRejectMalformedPayloads(t *testing.T) {
	cases := []struct {
		name     string
		offsetAt int // Position of the first offset, or -1 for fixed-size messages.
		new      func() SSZMessage
	}{
		{"PingRequest", 33, func() SSZMessage { return new(PingRequest) }},
		{"PongResponse", -1, func() SSZMessage { return new(PongResponse) }},
		{"SlaveInfo", 0, func() SSZMessage { return new(SlaveInfo) }},
		{"ConnectToSlavesRequest", 0, func() SSZMessage { return new(ConnectToSlavesRequest) }},
		{"ConnectToSlavesResponse", 0, func() SSZMessage { return new(ConnectToSlavesResponse) }},
		{"AddRootBlockRequest", 0, func() SSZMessage { return new(AddRootBlockRequest) }},
		{"AddRootBlockResponse", -1, func() SSZMessage { return new(AddRootBlockResponse) }},
		{"HelloCommand", 40, func() SSZMessage { return new(HelloCommand) }},
		{"AddShardBlockHeaderRequest", 0, func() SSZMessage { return new(AddShardBlockHeaderRequest) }},
		{"AddShardBlockHeaderResponse", -1, func() SSZMessage { return new(AddShardBlockHeaderResponse) }},
		{"AddXshardTxListRequest", 64, func() SSZMessage { return new(AddXshardTxListRequest) }},
		{"AddXshardTxListResponse", -1, func() SSZMessage { return new(AddXshardTxListResponse) }},
		{"GetUnconfirmedHeadersResponse", 4, func() SSZMessage { return new(GetUnconfirmedHeadersResponse) }},
		{"GetRootChainStakesRequest", -1, func() SSZMessage { return new(GetRootChainStakesRequest) }},
		{"GetRootChainStakesResponse", -1, func() SSZMessage { return new(GetRootChainStakesResponse) }},
		{"SyncShardBlocksRequest", 0, func() SSZMessage { return new(SyncShardBlocksRequest) }},
		{"SyncShardBlocksResponse", -1, func() SSZMessage { return new(SyncShardBlocksResponse) }},
		{"NewTransactionsCommand", 0, func() SSZMessage { return new(NewTransactionsCommand) }},
		{"GetRootHeadersResponse", 0, func() SSZMessage { return new(GetRootHeadersResponse) }},
		{"GetRootBlocksRequest", 0, func() SSZMessage { return new(GetRootBlocksRequest) }},
		{"GetRootBlocksResponse", 0, func() SSZMessage { return new(GetRootBlocksResponse) }},
		{"GetShardHeadersResponse", 0, func() SSZMessage { return new(GetShardHeadersResponse) }},
		{"GetShardBlocksRequest", 0, func() SSZMessage { return new(GetShardBlocksRequest) }},
		{"GetShardBlocksResponse", 0, func() SSZMessage { return new(GetShardBlocksResponse) }},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			encoded, err := tc.new().MarshalSSZ()
			if err != nil {
				t.Fatalf("MarshalSSZ empty value: %v", err)
			}
			if len(encoded) < tc.offsetAt+4 {
				t.Fatalf("empty encoding too short for offset mutation: %x", encoded)
			}

			if tc.offsetAt >= 0 {
				badOffset := append([]byte(nil), encoded...)
				for i := 0; i < 4; i++ {
					badOffset[tc.offsetAt+i] = 0
				}
				if err := tc.new().UnmarshalSSZ(badOffset); err == nil {
					t.Fatal("UnmarshalSSZ accepted a zero first offset")
				}
			}

			if err := tc.new().UnmarshalSSZ(encoded[:len(encoded)-1]); err == nil {
				t.Fatal("UnmarshalSSZ accepted a truncated fixed section")
			}
			if tc.offsetAt < 0 {
				if err := tc.new().UnmarshalSSZ(append(encoded, 0)); !errors.Is(err, ssz.ErrSize) {
					t.Fatalf("oversized fixed section: error = %v, want %v", err, ssz.ErrSize)
				}
			}
		})
	}
}

// Dynamic lists must validate the offset table before allocating elements.
func TestSSZRejectsMalformedListOffsets(t *testing.T) {
	for _, tc := range []struct {
		name string
		new  func() SSZMessage
	}{
		{"slaves", func() SSZMessage { return new(ConnectToSlavesRequest) }},
		{"results", func() SSZMessage { return new(ConnectToSlavesResponse) }},
		{"deposits", func() SSZMessage { return new(AddXshardTxListRequest) }},
		{"unconfirmed headers", func() SSZMessage { return new(GetUnconfirmedHeadersResponse) }},
		{"root headers", func() SSZMessage { return new(GetRootHeadersResponse) }},
		{"root blocks", func() SSZMessage { return new(GetRootBlocksResponse) }},
		{"shard headers", func() SSZMessage { return new(GetShardHeadersResponse) }},
		{"shard blocks", func() SSZMessage { return new(GetShardBlocksResponse) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, tail := range [][]byte{
				{1}, {1, 2, 3}, // Incomplete offset.
				{0, 0, 0, 0},             // Zero offset.
				{5, 0, 0, 0, 0},          // Misaligned offset table.
				{0xfc, 0xff, 0xff, 0xff}, // Offset table exceeds input.
				{8, 0, 0, 0, 4, 0, 0, 0}, // Descending offsets.
				{8, 0, 0, 0, 9, 0, 0, 0}, // Second element starts beyond input.
			} {
				encoded := append(mustMarshalSSZ(t, tc.new()), tail...)
				if err := tc.new().UnmarshalSSZ(encoded); err == nil {
					t.Fatalf("accepted malformed list tail %x", tail)
				}
			}
		})
	}
}

func TestSSZRejectsInvalidSecondOffset(t *testing.T) {
	for _, msg := range []SSZMessage{new(NewTipCommand), new(GetRootHeadersResponse)} {
		t.Run(fmt.Sprintf("%T", msg), func(t *testing.T) {
			// With both fields empty, the message is an eight-byte offset
			// table. The second offset must fall exactly at its end.
			const fixedSize = 8
			encoded := mustMarshalSSZ(t, msg)
			for _, offset := range []uint32{fixedSize - 1, fixedSize + 1} {
				binary.LittleEndian.PutUint32(encoded[4:8], offset)
				if err := msg.UnmarshalSSZ(encoded); !errors.Is(err, ssz.ErrOffset) {
					t.Fatalf("second offset %d: error = %v, want %v", offset, err, ssz.ErrOffset)
				}
			}
		})
	}
}

func TestSSZRejectsPartialHash(t *testing.T) {
	for _, msg := range []SSZMessage{new(GetRootBlocksRequest), new(GetShardBlocksRequest), new(SyncShardBlocksRequest)} {
		t.Run(fmt.Sprintf("%T", msg), func(t *testing.T) {
			// Append one byte less than a complete hash after the fixed section.
			encoded := append(mustMarshalSSZ(t, msg), make([]byte, common.HashLength-1)...)
			if err := msg.UnmarshalSSZ(encoded); !errors.Is(err, ssz.ErrIncorrectListSize) {
				t.Fatalf("partial hash: error = %v, want %v", err, ssz.ErrIncorrectListSize)
			}
		})
	}
}

func TestSSZRejectsTruncatedSlaveInfo(t *testing.T) {
	// Keep the outer list offset valid while truncating the nested container.
	slaves := &ConnectToSlavesRequest{SlaveInfoList: []*SlaveInfo{{Port: 38391}}}
	encoded := mustMarshalSSZ(t, slaves)
	if err := new(ConnectToSlavesRequest).UnmarshalSSZ(encoded[:len(encoded)-1]); !errors.Is(err, ssz.ErrSize) {
		t.Fatalf("truncated slave info: error = %v, want %v", err, ssz.ErrSize)
	}
}

func TestDirectionString(t *testing.T) {
	for _, tc := range []struct {
		direction Direction
		want      string
	}{
		{DirectionGenesis, "GENESIS"},
		{DirectionTip, "TIP"},
		{Direction(255), "Direction(255)"},
	} {
		if got := tc.direction.String(); got != tc.want {
			t.Errorf("Direction(%d).String() = %q, want %q", tc.direction, got, tc.want)
		}
	}
}

func TestSSZBooleanDecoding(t *testing.T) {
	encoded := mustMarshalSSZ(t, &PingRequest{})
	decoded := &PingRequest{HasRootTip: true}
	if err := decoded.UnmarshalSSZ(encoded); err != nil {
		t.Fatal(err)
	}
	if decoded.HasRootTip {
		t.Fatal("decoding false retained the previous true value")
	}
	for _, value := range []byte{2, 255} {
		encoded[32] = value
		if err := decoded.UnmarshalSSZ(encoded); err == nil {
			t.Fatalf("accepted invalid SSZ boolean %d", value)
		}
	}
}

func TestResultListGoldenEncoding(t *testing.T) {
	msg := &ConnectToSlavesResponse{ResultList: [][]byte{nil, []byte("x")}}
	got, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ: %v", err)
	}
	// The container points to ResultList at offset 4. ResultList's two
	// variable-size elements are located by offsets 8 and 8; the first element
	// is empty and the second contains "x".
	want := []byte{
		0x04, 0x00, 0x00, 0x00,
		0x08, 0x00, 0x00, 0x00,
		0x08, 0x00, 0x00, 0x00,
		0x78,
	}
	if !bytes.Equal(got, want) {
		t.Fatalf("result list encoding mismatch:\n  got  %x\n  want %x", got, want)
	}
}

// ---- golden encoding ----

func TestHelloCommandGoldenEncoding(t *testing.T) {
	msg := &HelloCommand{
		NetworkID:            0x0102030405060708,
		RootBlockHeader:      []byte{0xaa, 0xbb},
		GenesisRootBlockHash: common.Hash{4, 5, 6},
	}
	want := make([]byte, 46)
	copy(want, []byte{8, 7, 6, 5, 4, 3, 2, 1})
	want[8], want[9], want[10] = 4, 5, 6
	want[40] = 44
	want[44], want[45] = 0xaa, 0xbb
	if got := mustMarshalSSZ(t, msg); !bytes.Equal(got, want) {
		t.Fatalf("HELLO encoding mismatch:\n  got  %x\n  want %x", got, want)
	}
}

// TestSSZGoldenEncoding pins the encoding of a PingRequest with a fixed-width
// ChainID, HasRootTip=false, and an empty RootTip.
//
//	PingRequest{ChainID: uint256.Int{1}, HasRootTip: false}
//	  ChainID  = 1 -> 01 followed by 31 zero bytes
//	  HasRootTip   -> 00
//	  offset(RootTip) = 37 -> 25 00 00 00
func TestSSZGoldenEncoding(t *testing.T) {
	ping := &PingRequest{ChainID: uint256.Int{1}}
	got, err := ping.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ: %v", err)
	}
	want := make([]byte, 37)
	want[0], want[33] = 1, 37
	if !bytes.Equal(got, want) {
		t.Fatalf("golden mismatch:\n  got  %x\n  want %x", got, want)
	}

	// Empty RootTip: its offset points to the end of the fixed section.
	empty, err := (&PingRequest{}).MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ: %v", err)
	}
	wantEmpty := make([]byte, 37)
	wantEmpty[33] = 37
	if !bytes.Equal(empty, wantEmpty) {
		t.Fatalf("empty golden mismatch:\n  got  %x\n  want %x", empty, wantEmpty)
	}
}

// ---- helpers ----

func mustMarshalSSZ(t *testing.T, msg SSZMessage) []byte {
	t.Helper()
	enc, err := msg.MarshalSSZ()
	if err != nil {
		t.Fatalf("MarshalSSZ: %v", err)
	}
	return enc
}
