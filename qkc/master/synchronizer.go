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

package master

import (
	"context"
	"errors"
	"sync"

	"github.com/ethereum/go-ethereum/log"
)

var errSynchronizerClosed = errors.New("root synchronizer is closed")

// Synchronizer coalesces tasks by peer and runs them serially in TD order.
// Only AddTask enqueues work; header responses update the running task alone.
// Its caller owns the shared components and must keep them alive until Close
// returns. Tasks passed to it must use the same root chain.
type Synchronizer struct {
	rootChain syncBackend
	ctx       context.Context
	cancel    context.CancelFunc
	wake      chan struct{}
	done      chan struct{}

	mu            sync.Mutex
	tasks         map[uint64]*SyncTask
	current       *SyncTask
	currentCancel context.CancelFunc
	started       bool
	closed        bool
}

// NewSynchronizer prepares task storage and a lifetime bounded by callerCtx or
// Close. Tasks may be queued immediately; Start launches the worker after Init.
func NewSynchronizer(callerCtx context.Context, chain syncBackend) (*Synchronizer, error) {
	if err := callerCtx.Err(); err != nil {
		return nil, err
	}
	if chain == nil {
		return nil, errors.New("missing local root chain")
	}
	ctx, cancel := context.WithCancel(callerCtx)
	s := &Synchronizer{
		rootChain: chain,
		ctx:       ctx,
		cancel:    cancel,
		wake:      make(chan struct{}, 1),
		done:      make(chan struct{}),
		tasks:     make(map[uint64]*SyncTask),
	}
	return s, nil
}

// Start launches one worker after root initialization completes. A failed
// readiness check leaves cached tasks intact so startup can be attempted later.
// Repeated successful calls are harmless; a closed synchronizer cannot restart.
func (s *Synchronizer) Start() error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errSynchronizerClosed
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if s.started {
		return nil
	}
	if !s.rootChain.Ready() {
		return errors.New("root chain is not ready")
	}
	s.started = true
	go s.loop()
	return nil
}

// AddTask takes ownership of a new, unrun task created by NewSyncTask. The caller
// must submit each instance only once and must not run, inspect or modify it
// afterward. Repeated tip notifications require separate task instances.
// Older tips cannot replace heavier queued work for the same peer.
// Tasks submitted before Start are cached until the worker is started.
func (s *Synchronizer) AddTask(task *SyncTask) error {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errSynchronizerClosed
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if task == nil || task.targetHeader == nil {
		return errors.New("missing sync task or target")
	}
	s.addTask(task)
	return nil
}

// addTask merges pending work while mu is held. A separate notification from
// the active peer remains queued unless its current task fails.
func (s *Synchronizer) addTask(task *SyncTask) {
	if tip := s.rootChain.RootTip(); tip != nil && task.targetHeader.TotalDifficulty.Cmp(&tip.TotalDifficulty) <= 0 {
		return
	}
	if previous := s.tasks[task.peerID]; previous != nil {
		if task.targetHeader.TotalDifficulty.Cmp(&previous.targetHeader.TotalDifficulty) < 0 || task.targetHeader.Hash() == previous.targetHeader.Hash() {
			return
		}
	}
	s.tasks[task.peerID] = task
	// One buffered signal is enough: the map retains all pending work, including
	// notifications arriving before the worker starts waiting.
	select {
	case s.wake <- struct{}{}:
	default:
	}
}

// popBestTask drops obsolete tasks and removes the highest-TD task while mu is
// held. Run rechecks the local tip because it may advance after selection.
func (s *Synchronizer) popBestTask() *SyncTask {
	tip := s.rootChain.RootTip()
	var best *SyncTask
	for peerID, task := range s.tasks {
		if task.targetHeader.TotalDifficulty.Cmp(&tip.TotalDifficulty) <= 0 {
			delete(s.tasks, peerID)
			continue
		}
		if best == nil || task.targetHeader.TotalDifficulty.Cmp(&best.targetHeader.TotalDifficulty) > 0 {
			best = task
		}
	}
	if best != nil {
		delete(s.tasks, best.peerID)
	}
	return best
}

// loop owns task execution. Queue-to-active transitions happen under one lock,
// so IsSyncing cannot report idle between selecting and starting a task.
func (s *Synchronizer) loop() {
	defer func() {
		s.cancel()
		s.mu.Lock()
		s.closed = true
		clear(s.tasks)
		s.mu.Unlock()
		close(s.done)
	}()
	for {
		s.mu.Lock()
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		task := s.popBestTask()
		if task == nil {
			s.mu.Unlock()
			select {
			case <-s.wake:
			case <-s.ctx.Done():
			}
			continue
		}
		taskCtx, cancel := context.WithCancel(s.ctx)
		s.current, s.currentCancel = task, cancel
		s.mu.Unlock()

		err := task.Run(taskCtx)

		s.mu.Lock()
		canceled := taskCtx.Err() != nil
		if err != nil && !canceled {
			delete(s.tasks, task.peerID)
			// PeerClosed must finish RemovePeer before the service reuses this
			// ID. Close under mu so an old failure cannot close a reconnect.
			// ClosePeer must not wait for handlers or call back into Synchronizer.
			task.p2pClient.ClosePeer(task.peerID)
		}
		s.current, s.currentCancel = nil, nil
		s.mu.Unlock()
		cancel()
		if err != nil && !canceled {
			log.Warn("Root synchronization failed", "peer", task.peerID, "target", task.targetHeader.Hash(), "err", err)
		}
	}
}

// RemovePeer drops pending work and cancels this peer's active task. It does not
// wait for an InsertBlock already in progress; the worker finishes it normally.
func (s *Synchronizer) RemovePeer(peerID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.tasks, peerID)
	if s.current != nil && s.current.peerID == peerID {
		s.currentCancel()
	}
}

// IsSyncing includes pending and active tasks, including a canceled task whose
// InsertBlock is still finishing.
func (s *Synchronizer) IsSyncing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.current != nil || len(s.tasks) != 0
}

// Close rejects new tasks, discards pending work, cancels the active task and
// waits for the worker. An InsertBlock already in progress is allowed to finish.
// It is safe before Start and may be called repeatedly or concurrently.
func (s *Synchronizer) Close() {
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		clear(s.tasks)
		// Start and Close share mu: either a worker owns done, or this first
		// unstarted Close does. No worker can be launched after this point.
		if !s.started {
			close(s.done)
		}
	}
	s.mu.Unlock()
	s.cancel()
	<-s.done
}
