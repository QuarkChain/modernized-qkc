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
	"errors"
	"fmt"
	"sync"

	"github.com/ethereum/go-ethereum/qkc/net/conn"
	"github.com/ethereum/go-ethereum/qkc/net/wire"
)

const (
	maxQueuedVirtualFrames = 512

	// Per peer on one shard: one maximum-size reply each for shard sync
	// and root-driven backfill, plus 8 MiB for broadcasts. Count P2P headers.
	maxQueuedVirtualBytes = 2*wire.MaxP2PFrameSize + 8*1024*1024
)

var errVirtualQueueFull = errors.New("virtual connection receive queue full")

type virtualTransport struct {
	clusterPeerID uint64
	masterConn    *MasterConn

	mu          sync.Mutex
	cond        *sync.Cond
	queue       []*wire.ClusterFrame
	queuedBytes int
	closed      bool
	closeCh     chan struct{}
}

func newVirtualTransport(clusterPeerID uint64, masterConn *MasterConn) *virtualTransport {
	transport := &virtualTransport{
		clusterPeerID: clusterPeerID,
		masterConn:    masterConn,
		closeCh:       make(chan struct{}),
	}
	transport.cond = sync.NewCond(&transport.mu)
	return transport
}

func (transport *virtualTransport) ReadFrame() (wire.Frame, error) {
	transport.mu.Lock()
	defer transport.mu.Unlock()

	for len(transport.queue) == 0 && !transport.closed {
		transport.cond.Wait()
	}
	if transport.closed {
		return nil, conn.ErrConnectionClosed
	}

	frame := transport.queue[0]
	transport.queue[0] = nil
	transport.queue = transport.queue[1:]
	transport.queuedBytes -= wire.P2PFrameHeaderSize + len(frame.Payload)
	return frame, nil
}

// WriteFrame adds the peer ID and uses the shared MasterConn writer.
// Closing the virtual transport interrupts the caller's wait. A write
// that passes the writer's close check may still complete afterward.
func (transport *virtualTransport) WriteFrame(value wire.Frame) error {
	frame, ok := value.(*wire.ClusterFrame)
	if !ok || frame == nil {
		return fmt.Errorf("%w: expected cluster frame, got %T", wire.ErrInvalidFrame, value)
	}

	transport.mu.Lock()
	closed := transport.closed
	transport.mu.Unlock()
	if closed {
		return conn.ErrConnectionClosed
	}

	forwarded := &wire.ClusterFrame{
		ClusterPeerID: transport.clusterPeerID,
		Opcode:        frame.Opcode,
		RPCID:         frame.RPCID,
		Payload:       frame.Payload,
	}

	result := make(chan error, 1)
	go func() {
		// The route may have closed before this goroutine was scheduled.
		select {
		case <-transport.closeCh:
			return
		default:
		}
		result <- transport.masterConn.WriteFrame(forwarded)
	}()

	select {
	case err := <-result:
		return err
	case <-transport.closeCh:
		return conn.ErrConnectionClosed
	}
}

func (transport *virtualTransport) Close() error {
	transport.mu.Lock()
	defer transport.mu.Unlock()

	if transport.closed {
		return nil
	}

	transport.closed = true
	transport.queue = nil
	transport.queuedBytes = 0
	close(transport.closeCh)
	transport.cond.Broadcast()
	return nil
}

func (transport *virtualTransport) RemoteAddr() string {
	return transport.masterConn.RemoteAddr()
}

func (transport *virtualTransport) receive(frame *wire.ClusterFrame) error {
	transport.mu.Lock()
	defer transport.mu.Unlock()

	if transport.closed {
		return conn.ErrConnectionClosed
	}
	size := wire.P2PFrameHeaderSize + len(frame.Payload)
	if len(transport.queue) >= maxQueuedVirtualFrames || transport.queuedBytes+size > maxQueuedVirtualBytes {
		return errVirtualQueueFull
	}
	transport.queue = append(transport.queue, frame)
	transport.queuedBytes += size
	transport.cond.Signal()
	return nil
}
