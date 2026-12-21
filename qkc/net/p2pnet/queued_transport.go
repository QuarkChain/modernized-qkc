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
	"errors"
	"fmt"
	"sync"

	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
)

const (
	// Both limits include the frame being written.
	maxQueuedPeerFrames = 512

	// Allow one maximum-size response from each of eight shards and one
	// from the root chain, plus 8 MiB for other traffic. Sizes include
	// headers before compression.
	maxQueuedPeerBytes = (8+1)*wire.MaxP2PFrameSize + 8*1024*1024
)

var errPeerQueueFull = errors.New("peer send queue full")

var _ conn.AsyncFrameTransport = (*queuedTransport)(nil)

// queuedTransport serializes all post-handshake writes to one peer.
type queuedTransport struct {
	conn.FrameTransport

	sendMu    sync.Mutex
	sendQueue chan *wire.P2PFrame
	sendBytes int
	sendCount int
	closed    chan struct{}
	writer    sync.WaitGroup
}

func newQueuedTransport(transport conn.FrameTransport) *queuedTransport {
	return &queuedTransport{
		FrameTransport: transport,
		sendQueue:      make(chan *wire.P2PFrame, maxQueuedPeerFrames),
		closed:         make(chan struct{}),
	}
}

// Start launches the only writer to the underlying transport.
func (t *queuedTransport) Start(onError func(error)) {
	t.writer.Add(1)
	go t.sendLoop(onError)
}

// Close rejects new frames and requests peer disconnection. An in-flight
// devp2p write may continue until it completes or reaches its write deadline.
func (t *queuedTransport) Close() error {
	t.sendMu.Lock()
	close(t.closed)
	t.sendMu.Unlock()
	return t.FrameTransport.Close()
}

// Wait blocks until the writer exits. The writer discards queued frames
// only after any in-flight write finishes or times out.
func (t *queuedTransport) Wait() {
	t.writer.Wait()
}

// WriteFrame validates before enqueueing so callers see invalid frame errors
// synchronously. BaseConn closes the peer on queue overflow.
func (t *queuedTransport) WriteFrame(value wire.Frame) error {
	frame, ok := value.(*wire.P2PFrame)
	if !ok || frame == nil {
		return fmt.Errorf("%w: expected P2P frame, got %T", wire.ErrInvalidFrame, value)
	}
	if frame.ChainID == nil || frame.ChainID.Sign() < 0 || frame.ChainID.BitLen() > 256 {
		return fmt.Errorf("%w: invalid chain ID", wire.ErrInvalidFrame)
	}
	if len(frame.Payload) > wire.MaxP2PPayloadLen {
		return fmt.Errorf("%w: payload too large", wire.ErrInvalidFrame)
	}
	size := wire.P2PFrameHeaderSize + len(frame.Payload)

	t.sendMu.Lock()
	defer t.sendMu.Unlock()

	if t.isClosed() {
		return conn.ErrConnectionClosed
	}
	if t.sendCount >= maxQueuedPeerFrames || t.sendBytes+size > maxQueuedPeerBytes {
		return errPeerQueueFull
	}
	t.sendCount++
	t.sendBytes += size
	t.sendQueue <- frame
	return nil
}

func (t *queuedTransport) isClosed() bool {
	select {
	case <-t.closed:
		return true
	default:
		return false
	}
}

// sendLoop writes frames in submission order until Close or a write failure.
func (t *queuedTransport) sendLoop(onError func(error)) {
	defer t.writer.Done()
	defer func() {
		if recovered := recover(); recovered != nil {
			onError(fmt.Errorf("transport writer panic: %v", recovered))
		}
		t.sendMu.Lock()
		for len(t.sendQueue) > 0 {
			<-t.sendQueue
		}
		t.sendBytes, t.sendCount = 0, 0
		t.sendMu.Unlock()
	}()

	for {
		select {
		case <-t.closed:
			return
		case frame := <-t.sendQueue:
			if t.isClosed() {
				return
			}
			if err := t.FrameTransport.WriteFrame(frame); err != nil {
				if !t.isClosed() {
					onError(err)
				}
				return
			}
			t.sendMu.Lock()
			t.sendBytes -= wire.P2PFrameHeaderSize + len(frame.Payload)
			t.sendCount--
			t.sendMu.Unlock()
		}
	}
}
