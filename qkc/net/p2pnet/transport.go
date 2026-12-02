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
	"bytes"
	"errors"
	"fmt"
	"io"

	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
)

const frameCode = 0

var _ conn.FrameTransport = (*Transport)(nil)

type Transport struct {
	remote *p2p.Peer
	rw     p2p.MsgReadWriter
}

func NewTransport(remote *p2p.Peer, rw p2p.MsgReadWriter) (*Transport, error) {
	if remote == nil || rw == nil {
		return nil, errors.New("missing geth peer or message stream")
	}
	return &Transport{remote: remote, rw: rw}, nil
}

func (transport *Transport) RemoteAddr() string { return transport.remote.RemoteAddr().String() }

func (transport *Transport) ReadFrame() (wire.Frame, error) {
	message, err := transport.rw.ReadMsg()
	if err != nil {
		return nil, err
	}
	if message.Code != frameCode {
		return nil, fmt.Errorf("unexpected P2P message code %d", message.Code)
	}
	if message.Size > wire.MaxP2PFrameSize {
		return nil, fmt.Errorf("P2P frame too large: %d bytes", message.Size)
	}
	data := make([]byte, message.Size)
	if _, err := io.ReadFull(message.Payload, data); err != nil {
		if errors.Is(err, io.EOF) {
			err = io.ErrUnexpectedEOF
		}
		return nil, fmt.Errorf("reading P2P message payload (size=%d): %w", message.Size, err)
	}
	return wire.DecodeP2PFrame(data)
}

func (transport *Transport) WriteFrame(value wire.Frame) error {
	data, err := wire.EncodeP2PFrame(value)
	if err != nil {
		return err
	}
	return transport.rw.WriteMsg(p2p.Msg{
		Code: frameCode, Size: uint32(len(data)), Payload: bytes.NewReader(data),
	})
}

func (transport *Transport) Close() error {
	transport.remote.Disconnect(p2p.DiscRequested)
	return nil
}
