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
	"sync"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
)

// handshakeTimeout matches geth's timeout for exchanging eth Status messages.
const handshakeTimeout = 5 * time.Second

// handshake exchanges HELLO before a PeerConn exists. It requires exclusive use
// of rw, sends and receives concurrently, and consumes exactly one inbound frame.
// The exchange uses handshakeTimeout or an earlier parent deadline. On failure
// or cancellation, it requests a disconnect and waits for pending I/O to exit.
// On success the service decodes the advertised root header and applies its
// admission policy before creating a PeerConn.
func handshake(ctx context.Context, remote *p2p.Peer, rw p2p.MsgReadWriter, local *wire.HelloCommand) (*wire.HelloCommand, error) {
	if local == nil {
		return nil, errors.New("hello command must not be nil")
	}
	payload, err := local.MarshalSSZ()
	if err != nil {
		return nil, fmt.Errorf("encode HELLO: %w", err)
	}

	transport, err := NewTransport(remote, rw)
	if err != nil {
		return nil, err
	}

	ctx, cancel := context.WithTimeout(ctx, handshakeTimeout)
	defer cancel()

	var workers sync.WaitGroup
	var remoteHello *wire.HelloCommand
	results := make(chan error, 2)

	workers.Go(func() {
		results <- transport.WriteFrame(&wire.P2PFrame{
			ChainID: wire.RootChainID(),
			Opcode:  byte(wire.CommandOpHello),
			Payload: payload,
		})
	})
	workers.Go(func() {
		hello, err := readHello(transport, local, common.Hash(remote.ID()))
		remoteHello = hello
		results <- err
	})

	for range 2 {
		select {
		case err = <-results:
		case <-ctx.Done():
			err = ctx.Err()
		}
		if err != nil {
			transport.Close()
			workers.Wait()
			return nil, err
		}
	}

	workers.Wait()

	if err := ctx.Err(); err != nil {
		transport.Close()
		return nil, err
	}
	return remoteHello, nil
}

func readHello(transport *Transport, local *wire.HelloCommand, remoteID common.Hash) (*wire.HelloCommand, error) {
	value, err := transport.ReadFrame()
	if err != nil {
		return nil, fmt.Errorf("read HELLO: %w", err)
	}
	frame, ok := value.(*wire.P2PFrame)
	if !ok || frame == nil || frame.Opcode != byte(wire.CommandOpHello) || frame.RPCID != 0 || frame.ChainID == nil || frame.ChainID.Sign() != 0 {
		return nil, errors.New("first frame must be a root-chain HELLO with RPC ID zero")
	}
	hello := new(wire.HelloCommand)
	if err := hello.UnmarshalSSZ(frame.Payload); err != nil {
		return nil, fmt.Errorf("decode HELLO: %w", err)
	}
	if hello.Version != local.Version || hello.NetworkID != local.NetworkID || hello.GenesisRootBlockHash != local.GenesisRootBlockHash {
		return nil, errors.New("HELLO version, network ID or genesis mismatch")
	}
	if hello.PeerID != remoteID {
		return nil, errors.New("HELLO identity does not match geth peer")
	}
	return hello, nil
}
