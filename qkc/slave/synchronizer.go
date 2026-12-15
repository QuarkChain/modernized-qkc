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

package slave

import (
	"context"
	"errors"
	"fmt"
	"math/big"
	"slices"
	"sync"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc"
	"github.com/ethereum/go-ethereum/qkc/shard"
)

var errSynchronizerClosed = errors.New("shard synchronizer is closed")

type syncTarget struct {
	peerID uint64
	header *types.Header
}

// Synchronizer buffers headers received from peers and syncs them one by one,
// following pyquarkchain's FIFO queue with one worker per local shard.
// The owner keeps borrowed dependencies alive until Close returns. Service calls
// CancelPeerSync before acknowledging a peer route's destruction.
type Synchronizer struct {
	chain        syncBackend
	client       shard.ClusterClient
	verifier     verifier
	chainID      *big.Int
	diffDivider  uint64
	maxStaleness uint64
	ctx          context.Context
	cancel       context.CancelFunc
	wake         chan struct{}
	done         chan struct{}

	mu sync.Mutex
	// Follow pyquarkchain's FIFO rather than root sync's per-peer TD ordering.
	// Admission can accept targets referencing stored side-chain roots.
	// Keeping only a peer's highest target could retain a side-chain target
	// and drop a lower target that would advance the canonical shard head.
	queue         []syncTarget
	current       *SyncTask
	currentCancel context.CancelFunc
	started       bool
	closed        bool
}

// NewSynchronizer validates shared dependencies and copies sync settings from config.
// Each admitted target is copied by AddTask; tasks share these settings read-only.
// Simulation engines and nil verifiers skip seal prechecks. Start must follow shard initialization.
// Close owns cancellation and waits for all synchronization work to finish.
func NewSynchronizer(chain syncBackend, client shard.ClusterClient, verifier verifier, config *params.ChainConfig) (*Synchronizer, error) {
	if chain == nil || client == nil {
		return nil, errors.New("missing shard sync chain or client")
	}
	if config == nil || config.QuarkChain == nil || config.QuarkChain.PoSW == nil {
		return nil, errors.New("missing shard sync configuration")
	}
	if config.ChainID == nil || config.ChainID.Sign() <= 0 {
		return nil, errors.New("shard sync requires a positive chain ID")
	}
	if verifier != nil && verifier.IsSimulate() {
		verifier = nil
	}
	// Header prechecks use the maximum PoSW discount when staking is enabled.
	// Actual eligibility is checked by the existing block import path.
	var diffDivider uint64
	if config.QuarkChain.PoSW.StakingEnabled {
		diffDivider = config.QuarkChain.PoSW.DiffDivider
	}
	ctx, cancel := context.WithCancel(context.Background())
	s := &Synchronizer{
		chain: chain, client: client, verifier: verifier, chainID: new(big.Int).Set(config.ChainID),
		diffDivider: diffDivider, maxStaleness: qkc.DefaultShardMaxStaleness,
		ctx: ctx, cancel: cancel, wake: make(chan struct{}, 1), done: make(chan struct{}),
	}
	return s, nil
}

// Start launches the worker after Init. It is safe to call repeatedly; an
// unsuccessful readiness check does not prevent a later successful start.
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
	// Init establishes the root checkpoint needed for admission and synchronization.
	if s.chain.RootTip() == (common.Hash{}) {
		return errors.New("shard chain is not initialized")
	}
	s.started = true
	go s.loop()
	return nil
}

// AddTask applies the new-tip admission rules from pyquarkchain's shard.py.
// Missing roots and obsolete targets are ignored without retaining work to retry
// after a root update.
// The shard must be initialized; notifications may arrive concurrently or out of order.
func (s *Synchronizer) AddTask(header *types.Header, peerID uint64) error {
	// Local admission reads share the lifecycle lock so Close also waits for
	// callbacks still using the borrowed chain. Downloads and imports run outside it.
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.closed {
		return errSynchronizerClosed
	}
	if err := s.ctx.Err(); err != nil {
		return err
	}
	if peerID == 0 {
		return errors.New("missing shard sync peer")
	}
	if err := checkHeader(header, s.chainID); err != nil {
		return fmt.Errorf("invalid shard sync target: %w", err)
	}
	// Do not download if the new header is not higher than the current shard tip.
	// Notifications may arrive out of order, so an older tip alone is not a peer fault.
	if header.Number.Cmp(s.chain.CurrentBlock().Number) <= 0 {
		return nil
	}
	extra, _ := header.QKCExtra()
	// Do not download if the header's previous root block has not been synced.
	// Master/root sync must supply this dependency first.
	root := s.chain.GetRootHeader(extra.PrevRootBlock)
	if root == nil {
		return nil
	}
	// Do not download if the target references a root older than the root referenced
	// by the last shard block confirmed at the current root tip. Such a fork is
	// handled by master/root sync, as in pyquarkchain's new-tip handler.
	confirmed, err := s.chain.GetLastConfirmedShardHeader()
	if err != nil {
		return err
	}
	// Genesis has no previous root, so it imposes no confirmed-root lower bound.
	if confirmed.Number.Sign() != 0 {
		extra, _ := confirmed.QKCExtra()
		confirmedRoot := s.chain.GetRootHeader(extra.PrevRootBlock)
		// A confirmed non-genesis block must have its referenced root stored locally.
		if confirmedRoot == nil {
			return errors.New("missing root referenced by confirmed shard header")
		}
		if root.Number < confirmedRoot.Number {
			return nil
		}
	}
	// Buffer the header and peer ID in arrival order; create SyncTask when dequeued.
	// Copy the header so queued work is unaffected if the caller reuses it.
	s.queue = append(s.queue, syncTarget{peerID: peerID, header: types.CopyHeader(header)})
	// One pending wakeup is enough: the worker drains the FIFO queue.
	select {
	case s.wake <- struct{}{}:
	default:
	}
	return nil
}

// popTask removes the oldest target and creates its task. The caller must hold
// mu until current is set, so cancellation cannot miss a task after dequeueing.
func (s *Synchronizer) popTask() *SyncTask {
	if len(s.queue) == 0 {
		return nil
	}
	target := s.queue[0]
	s.queue[0] = syncTarget{}
	s.queue = s.queue[1:]
	if len(s.queue) == 0 {
		s.queue = nil
	}
	return &SyncTask{
		lifetimeCtx: s.ctx,
		target:      target.header, peerID: target.peerID, client: s.client, chain: s.chain, verifier: s.verifier,
		chainID: s.chainID, diffDivider: s.diffDivider, maxStaleness: s.maxStaleness,
	}
}

func (s *Synchronizer) loop() {
	defer func() {
		s.close()
		close(s.done)
	}()
	for {
		s.mu.Lock()
		if s.closed || s.ctx.Err() != nil {
			s.mu.Unlock()
			return
		}
		// Finish the oldest task before starting another; newer tips do not preempt it.
		task := s.popTask()
		if task == nil {
			s.mu.Unlock()
			select {
			case <-s.wake:
			case <-s.ctx.Done():
			}
			continue
		}
		// Publish queue-to-active transitions atomically for IsSyncing.
		// A task context lets peer cancellation leave the worker and other peers running.
		ctx, cancel := context.WithCancel(s.ctx)
		s.current, s.currentCancel = task, cancel
		s.mu.Unlock()

		err := task.Run(ctx)
		s.mu.Lock()
		// Task failures close this peer and discard its queued targets. Cancellation
		// from Close or CancelPeerSync must not trigger another peer close.
		if err != nil && ctx.Err() == nil {
			s.client.ClosePeer(task.peerID)
			s.cancelPeerSync(task.peerID)
			log.Warn("Shard synchronization failed", "chain", s.chainID, "peer", task.peerID, "target", task.target.Hash(), "err", err)
		}
		s.current, s.currentCancel = nil, nil
		s.mu.Unlock()
		cancel()
	}
}

// CancelPeerSync removes this peer's queued work and cancels its running task.
// An import already in progress, including delivery and reporting, is allowed to
// finish unless Close cancels the synchronizer's lifetime context.
func (s *Synchronizer) CancelPeerSync(peerID uint64) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.cancelPeerSync(peerID)
}

// cancelPeerSync requires s.mu.
func (s *Synchronizer) cancelPeerSync(peerID uint64) {
	s.queue = slices.DeleteFunc(s.queue, func(target syncTarget) bool {
		return target.peerID == peerID
	})
	if s.current != nil && s.current.peerID == peerID {
		s.currentCancel()
	}
}

// IsSyncing includes queued work and a canceled task until Run actually exits.
// TODO(mining): Use this state to coordinate work creation and submissions.
func (s *Synchronizer) IsSyncing() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	return len(s.queue) != 0 || s.current != nil
}

// Close stops admission, clears pending tasks, cancels the active task and waits
// for the worker. It is safe before Start and on repeated or concurrent calls.
func (s *Synchronizer) Close() {
	s.close()
	<-s.done
}

func (s *Synchronizer) close() {
	// Stop admission before waiting for the state lock, including callers
	// whose targets would otherwise be ignored before reaching that lock.
	s.cancel()
	s.mu.Lock()
	if !s.closed {
		s.closed = true
		s.queue = nil
		if !s.started {
			// No worker will close done, so Close must release its waiters here.
			close(s.done)
		}
	}
	s.mu.Unlock()
}
