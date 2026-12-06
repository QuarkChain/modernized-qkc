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
	"math/big"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/common"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// synchronizerTestBackend models readiness changing after cluster initialization.
type synchronizerTestBackend struct {
	syncBackend
	ready bool
}

// Ready is controlled before Start; running tasks keep using the same root data.
func (c *synchronizerTestBackend) Ready() bool { return c.ready }

// synchronizerTestClient drives real SyncTasks through their header RPC boundary.
// Scheduling tests stop there, without duplicating root import or consensus fakes.
type synchronizerTestClient struct {
	root.P2PClient
	headers   func(context.Context, uint64) (*qkcnet.RootHeadersResult, error)
	blocks    func(context.Context) ([]*types.RootBlock, error)
	closed    []uint64
	closePeer func(uint64)
}

func (c *synchronizerTestClient) ClosePeer(peerID uint64) {
	if c.closePeer != nil {
		c.closePeer(peerID)
	}
	c.closed = append(c.closed, peerID)
}

func TestSynchronizerFinishesFailureBeforePeerRemoval(t *testing.T) {
	_, chain, _ := newSyncTest(t, 1)
	s, err := NewSynchronizer(t.Context(), chain)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	task := newSynchronizerTestTask(t, chain, 42, 1, nil)
	closing, release := make(chan struct{}), make(chan struct{})
	// Pause immediately before the service looks up the connection by ID,
	// simulating preemption between task failure and the actual close.
	task.p2pClient.(*synchronizerTestClient).closePeer = func(uint64) {
		close(closing)
		<-release
	}
	if err := s.AddTask(task); err != nil {
		t.Fatal(err)
	}
	if err := s.Start(); err != nil {
		t.Fatal(err)
	}
	<-closing
	removed := make(chan struct{})
	go func() {
		s.RemovePeer(42)
		close(removed)
	}()
	// Service releases the ID for reconnection only after RemovePeer returns.
	select {
	case <-removed:
		t.Error("peer ID released before the old task finished closing it")
	case <-time.After(100 * time.Millisecond):
	}
	close(release)
	<-removed
}

// SendGetRootHeaders exposes the selected peer and supports blocking/cancellation.
func (c *synchronizerTestClient) SendGetRootHeaders(ctx context.Context, peerID uint64, _ common.Hash, _ *big.Int, _, _ uint32, _ bool) (*qkcnet.RootHeadersResult, error) {
	return c.headers(ctx, peerID)
}

// SendGetRootBlocks holds downloads after a header reply has updated the tip.
func (c *synchronizerTestClient) SendGetRootBlocks(ctx context.Context, _ uint64, _ []common.Hash) ([]*types.RootBlock, error) {
	if c.blocks == nil {
		return nil, errors.New("unexpected block download")
	}
	return c.blocks(ctx)
}

// newSynchronizerTestTask creates a one-block target with the requested weight.
// Unchanged failures let the worker advance without importing synthetic roots.
func newSynchronizerTestTask(t *testing.T, chain syncBackend, peerID, weight uint64, run func(context.Context) error) *SyncTask {
	t.Helper()
	header := chain.RootTip().CreateBlockToAppend(nil, uint256.NewInt(weight), nil, nil, []byte{byte(peerID)}).Header()
	client := &synchronizerTestClient{headers: func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
		if run != nil {
			return nil, run(ctx)
		}
		return nil, errors.New("test task finished")
	}}
	cluster := newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
		return errors.New("unexpected shard sync")
	})
	task, err := NewSyncTask(header, peerID, []*big.Int{big.NewInt(10001)}, client, cluster, chain)
	if err != nil {
		t.Fatal(err)
	}
	return task
}

// Any uncanceled failure disconnects the source, including shard and import
// errors. A successful sync keeps the connection for subsequent announcements.
func TestSynchronizerClosesPeerOnTaskFailure(t *testing.T) {
	for _, stage := range []string{"peer", "shard", "insert", "success"} {
		t.Run(stage, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				task, chain, peer := newSyncTest(t, 1)
				failure := errors.New("sync failed")
				failed := false
				switch stage {
				case "peer":
					peer.headers = func(context.Context, uint64, uint32, uint32) (*qkcnet.RootHeadersResult, error) {
						failed = true
						return nil, failure
					}
				case "shard":
					setSyncTestBody(task, peer, types.ShardBlockHeaders{syncTestShardHeader(10001, 1)})
					task.clusterClient = newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
						failed = true
						return failure
					})
				case "insert":
					chain.onInsert = func(*types.RootBlock) error {
						failed = true
						return failure
					}
				}
				s, err := NewSynchronizer(t.Context(), chain)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(s.Close)
				if err := s.AddTask(task); err != nil {
					t.Fatal(err)
				}
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				synctest.Wait()
				if stage == "success" {
					if len(peer.closed) != 0 || len(chain.inserted) != 1 {
						t.Fatalf("closed peers = %v, imports = %d", peer.closed, len(chain.inserted))
					}
				} else if !failed || !slices.Equal(peer.closed, []uint64{task.peerID}) || len(chain.inserted) != 0 {
					t.Fatalf("failed = %v, closed peers = %v, imports = %d", failed, peer.closed, len(chain.inserted))
				}
			})
		})
	}
}

// TestSynchronizerWaitsForReadyAndStart caches notifications before initialization
// and starts exactly one worker after the root chain becomes ready.
func TestSynchronizerWaitsForReadyAndStart(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, chain, _ := newSyncTest(t, 1)
		backend := &synchronizerTestBackend{syncBackend: chain}
		s, err := NewSynchronizer(t.Context(), backend)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		calls := 0
		task := newSynchronizerTestTask(t, backend, 1, 1, func(context.Context) error {
			calls++
			return errors.New("test task finished")
		})
		if err := s.AddTask(task); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if calls != 0 || !s.IsSyncing() {
			t.Fatal("task was executed or lost before Start")
		}
		if err := s.Start(); err == nil {
			t.Fatal("Start accepted a root chain that is not ready")
		}
		synctest.Wait()
		if calls != 0 {
			t.Fatal("failed Start launched a worker")
		}
		backend.ready = true
		var group sync.WaitGroup
		for range 8 {
			group.Go(func() {
				if err := s.Start(); err != nil {
					t.Errorf("Start: %v", err)
				}
			})
		}
		group.Wait()
		synctest.Wait()
		if calls != 1 || s.IsSyncing() {
			t.Fatalf("header calls = %d, syncing = %v", calls, s.IsSyncing())
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if calls != 1 {
			t.Fatal("repeated Start ran the task again")
		}
	})
}

// TestSynchronizerCloseBeforeStart discards cached tasks without waiting for a
// nonexistent worker. Shutdown remains safe after caller cancellation too.
func TestSynchronizerCloseBeforeStart(t *testing.T) {
	for _, canceled := range []bool{false, true} {
		t.Run(map[bool]string{false: "close", true: "caller canceled"}[canceled], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, chain, _ := newSyncTest(t, 1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s, err := NewSynchronizer(ctx, chain)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(s.Close)
				calls := 0
				task := newSynchronizerTestTask(t, chain, 1, 1, func(context.Context) error {
					calls++
					return errors.New("unstarted task ran")
				})
				if err := s.AddTask(task); err != nil {
					t.Fatal(err)
				}
				if canceled {
					cancel()
					if err := s.Start(); !errors.Is(err, context.Canceled) {
						t.Fatalf("Start = %v, want caller cancellation", err)
					}
				}
				var group sync.WaitGroup
				group.Go(s.Close)
				group.Go(s.Close)
				group.Wait()
				if s.IsSyncing() || calls != 0 || !errors.Is(s.Start(), errSynchronizerClosed) || s.AddTask(task) == nil {
					t.Fatal("unstarted shutdown retained or accepted work")
				}
			})
		})
	}
}

// TestSynchronizerConcurrentStartAndClose covers both possible orders: shutdown
// before worker creation, and shutdown while the newly created worker is active.
func TestSynchronizerConcurrentStartAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, chain, _ := newSyncTest(t, 1)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		var calls atomic.Int32
		task := newSynchronizerTestTask(t, chain, 1, 1, func(ctx context.Context) error {
			calls.Add(1)
			<-ctx.Done()
			return ctx.Err()
		})
		if err := s.AddTask(task); err != nil {
			t.Fatal(err)
		}
		var group sync.WaitGroup
		for range 8 {
			group.Go(func() {
				if err := s.Start(); err != nil && !errors.Is(err, errSynchronizerClosed) && !errors.Is(err, context.Canceled) {
					t.Errorf("Start: %v", err)
				}
			})
			group.Go(s.Close)
		}
		group.Wait()
		if calls.Load() > 1 || s.IsSyncing() {
			t.Fatal("concurrent Start/Close created extra workers or retained tasks")
		}
	})
}

// TestSynchronizerSchedulesByTDAndCoalesces queues notifications while a task is
// blocked, checking that only the highest-TD task per peer executes afterward.
func TestSynchronizerSchedulesByTDAndCoalesces(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, chain, _ := newSyncTest(t, 1)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		var order []int
		first := newSynchronizerTestTask(t, chain, 1, 1, func(ctx context.Context) error {
			order = append(order, 1)
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return errors.New("test task finished")
		})
		if err := s.AddTask(first); err != nil {
			t.Fatal(err)
		}
		<-started
		for _, item := range []struct{ peer, weight uint64 }{{2, 2}, {2, 5}, {2, 3}, {3, 4}} {
			// Each notification supplies a fresh task, even for the same tip.
			for range 2 {
				task := newSynchronizerTestTask(t, chain, item.peer, item.weight, func(context.Context) error {
					order = append(order, int(item.peer*10+item.weight))
					return errors.New("test task finished")
				})
				if err := s.AddTask(task); err != nil {
					t.Fatal(err)
				}
			}
		}
		synctest.Wait()
		if !s.IsSyncing() || !slices.Equal(order, []int{1}) {
			t.Fatal("queued tasks overtook the running task or reported idle")
		}
		close(release)
		synctest.Wait()
		if s.IsSyncing() || !slices.Equal(order, []int{1, 25, 34}) {
			t.Fatalf("syncing = %v, execution order = %v", s.IsSyncing(), order)
		}
	})
}

// TestSynchronizerDropsFailedPeerNotifications discards tips queued by a peer
// whose active task failed, including a heavier tip that could monopolize sync.
func TestSynchronizerDropsFailedPeerNotifications(t *testing.T) {
	for _, weight := range []uint64{3, 1, 5} {
		t.Run(map[uint64]string{3: "same tip", 1: "lower TD", 5: "higher TD"}[weight], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, chain, _ := newSyncTest(t, 1)
				s, err := NewSynchronizer(t.Context(), chain)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(s.Close)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				started, release := make(chan struct{}), make(chan struct{})
				var order []int
				first := newSynchronizerTestTask(t, chain, 1, 3, func(ctx context.Context) error {
					order = append(order, 1)
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
					}
					return errors.New("current task failed")
				})
				if err := s.AddTask(first); err != nil {
					t.Fatal(err)
				}
				<-started
				next := newSynchronizerTestTask(t, chain, 1, weight, func(context.Context) error {
					order = append(order, 2)
					return errors.New("test task finished")
				})
				if err := s.AddTask(next); err != nil {
					t.Fatal(err)
				}
				close(release)
				synctest.Wait()
				closed := first.p2pClient.(*synchronizerTestClient).closed
				if s.IsSyncing() || !slices.Equal(order, []int{1}) || !slices.Equal(closed, []uint64{1}) {
					t.Fatalf("syncing = %v, execution order = %v, closed peers = %v", s.IsSyncing(), order, closed)
				}
			})
		})
	}
}

// TestSynchronizerOnlySchedulesExternalTasks keeps an RPC tip update within its
// current task. Failure drops that peer's notifications and lets other peers run.
func TestSynchronizerOnlySchedulesExternalTasks(t *testing.T) {
	for _, heavierQueued := range []bool{false, true} {
		t.Run(map[bool]string{false: "RPC tip only", true: "heavier notification queued"}[heavierQueued], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, chain, _ := newSyncTest(t, 1)
				s, err := NewSynchronizer(t.Context(), chain)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(s.Close)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				started, release := make(chan struct{}), make(chan struct{})
				var order []int
				first := newSynchronizerTestTask(t, chain, 1, 1, nil)
				updated := chain.tip.CreateBlockToAppend(nil, uint256.NewInt(3), nil, nil, []byte{1}).Header()
				calls := 0
				first.p2pClient.(*synchronizerTestClient).headers = func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
					calls++
					if calls == 1 {
						order = append(order, 1)
						close(started)
						select {
						case <-release:
						case <-ctx.Done():
							return nil, ctx.Err()
						}
						// The checked tip is retained even though the empty headers
						// cause this run to fail. No NewTip notification is emitted.
						return &qkcnet.RootHeadersResult{RootTip: updated}, nil
					}
					order = append(order, 3)
					return nil, errors.New("test task finished")
				}
				if err := s.AddTask(first); err != nil {
					t.Fatal(err)
				}
				<-started
				other := newSynchronizerTestTask(t, chain, 2, 2, func(context.Context) error {
					order = append(order, 2)
					return errors.New("test task finished")
				})
				if err := s.AddTask(other); err != nil {
					t.Fatal(err)
				}
				if heavierQueued {
					newer := newSynchronizerTestTask(t, chain, 1, 5, func(context.Context) error {
						order = append(order, 5)
						return errors.New("test task finished")
					})
					if err := s.AddTask(newer); err != nil {
						t.Fatal(err)
					}
				}
				close(release)
				synctest.Wait()
				want := []int{1, 2}
				if s.IsSyncing() || calls != 1 || !slices.Equal(order, want) {
					t.Fatalf("syncing = %v, execution order = %v, want %v", s.IsSyncing(), order, want)
				}
				if first.targetHeader.Hash() != updated.Hash() {
					t.Fatal("header response did not update the current task's tip")
				}
			})
		})
	}
}

// TestSynchronizerPopBestTaskPrunesObsoleteWork advances the local chain after
// enqueueing tasks, checking that selection also removes all obsolete entries.
func TestSynchronizerPopBestTaskPrunesObsoleteWork(t *testing.T) {
	_, chain, peer := newSyncTest(t, 4)
	s, err := NewSynchronizer(t.Context(), chain)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	var tasks []*SyncTask
	for id, weight := range []uint64{1, 2, 4, 5} {
		task := newSynchronizerTestTask(t, chain, uint64(id+1), weight, nil)
		tasks = append(tasks, task)
		if err := s.AddTask(task); err != nil {
			t.Fatal(err)
		}
	}
	for _, block := range peer.remote[1:3] {
		if err := chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	best := s.popBestTask()
	remaining, next := len(s.tasks), s.tasks[tasks[2].peerID]
	s.mu.Unlock()
	if best != tasks[3] || remaining != 1 || next != tasks[2] {
		t.Fatal("selection did not remove tasks below or equal to the local TD")
	}
	for _, block := range peer.remote[3:] {
		if err := chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	best = s.popBestTask()
	remaining = len(s.tasks)
	s.mu.Unlock()
	if best != nil || remaining != 0 {
		t.Fatal("all-obsolete queue did not become empty")
	}
}

// TestSynchronizerSkipsObsoleteTasks imports through the real SyncTask, then
// checks a queued task made obsolete by that import performs no network work.
func TestSynchronizerSkipsObsoleteTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		importTask, chain, _ := newSyncTest(t, 3)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		first := newSynchronizerTestTask(t, chain, 1, 1, func(ctx context.Context) error {
			close(started)
			select {
			case <-release:
			case <-ctx.Done():
			}
			return errors.New("test task finished")
		})
		if err := s.AddTask(first); err != nil {
			t.Fatal(err)
		}
		<-started
		called := false
		stale := newSynchronizerTestTask(t, chain, 2, 1, func(context.Context) error {
			called = true
			return errors.New("obsolete task downloaded headers")
		})
		for _, task := range []*SyncTask{stale, importTask} {
			if err := s.AddTask(task); err != nil {
				t.Fatal(err)
			}
		}
		close(release)
		synctest.Wait()
		if s.IsSyncing() || called || len(chain.inserted) != 3 {
			t.Fatalf("syncing = %v, stale RPC = %v, imports = %d", s.IsSyncing(), called, len(chain.inserted))
		}
	})
}

// TestSynchronizerRemovePeer cancels a running block RPC after a tip update,
// and also drops another peer's pending task before it can start.
func TestSynchronizerRemovePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task, chain, peer := newSyncTest(t, 1)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started := make(chan struct{})
		updated := syncTestRoots(peer.remote[1], 1, 1)[1].Header()
		calls := 0
		task.p2pClient = &synchronizerTestClient{
			headers: func(context.Context, uint64) (*qkcnet.RootHeadersResult, error) {
				calls++
				if calls > 1 {
					return nil, errors.New("removed task was requeued")
				}
				return &qkcnet.RootHeadersResult{RootTip: updated, Headers: []*types.RootBlockHeader{peer.remote[1].Header()}}, nil
			},
			blocks: func(ctx context.Context) ([]*types.RootBlock, error) {
				close(started)
				<-ctx.Done()
				return nil, ctx.Err()
			},
		}
		if err := s.AddTask(task); err != nil {
			t.Fatal(err)
		}
		<-started
		queuedRan := false
		queued := newSynchronizerTestTask(t, chain, 2, 5, func(context.Context) error {
			queuedRan = true
			return errors.New("removed pending task ran")
		})
		if err := s.AddTask(queued); err != nil {
			t.Fatal(err)
		}
		s.RemovePeer(2)
		s.RemovePeer(task.peerID)
		synctest.Wait()
		if s.IsSyncing() || calls != 1 || queuedRan || len(chain.inserted) != 0 {
			t.Fatal("removed work ran again or was imported")
		}
		if task.targetHeader.Hash() != updated.Hash() {
			t.Fatal("test did not reach the updated-tip cancellation boundary")
		}
		if len(task.p2pClient.(*synchronizerTestClient).closed) != 0 {
			t.Fatal("closed peer after task removal")
		}
	})
}

// TestSynchronizerCallerCancellation checks worker shutdown both while idle and
// during a context-aware RPC, without requiring an explicit Close to stop it.
func TestSynchronizerCallerCancellation(t *testing.T) {
	for _, busy := range []bool{false, true} {
		t.Run(map[bool]string{false: "idle", true: "busy"}[busy], func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				_, chain, _ := newSyncTest(t, 1)
				ctx, cancel := context.WithCancel(t.Context())
				defer cancel()
				s, err := NewSynchronizer(ctx, chain)
				if err != nil {
					t.Fatal(err)
				}
				t.Cleanup(s.Close)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				task := newSynchronizerTestTask(t, chain, 1, 1, func(ctx context.Context) error {
					<-ctx.Done()
					return ctx.Err()
				})
				if busy {
					if err := s.AddTask(task); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				cancel()
				synctest.Wait()
				select {
				case <-s.done:
				default:
					t.Fatal("worker did not stop with the caller context")
				}
				if s.IsSyncing() || s.AddTask(task) == nil {
					t.Fatal("canceled synchronizer still accepts work or reports syncing")
				}
				if len(task.p2pClient.(*synchronizerTestClient).closed) != 0 {
					t.Fatal("closed peer after caller cancellation")
				}
			})
		})
	}
}

// TestSynchronizerCloseWaitsForImport keeps InsertBlock in progress while two
// callers close the worker. The completed import remains stored after shutdown.
func TestSynchronizerCloseWaitsForImport(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task, chain, peer := newSyncTest(t, 1)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		chain.onInsert = func(*types.RootBlock) error {
			close(started)
			<-release
			return nil
		}
		if err := s.AddTask(task); err != nil {
			t.Fatal(err)
		}
		<-started
		queuedRan := false
		queued := newSynchronizerTestTask(t, chain, 2, 5, func(context.Context) error {
			queuedRan = true
			return errors.New("queued task ran during Close")
		})
		if err := s.AddTask(queued); err != nil {
			t.Fatal(err)
		}
		closed := []chan struct{}{make(chan struct{}), make(chan struct{})}
		for _, done := range closed {
			go func() { s.Close(); close(done) }()
		}
		synctest.Wait()
		if !s.IsSyncing() || !errors.Is(s.AddTask(queued), errSynchronizerClosed) {
			t.Fatal("Close lost the active import or accepted another task")
		}
		for _, done := range closed {
			select {
			case <-done:
				t.Fatal("Close returned before InsertBlock completed")
			default:
			}
		}
		close(release)
		synctest.Wait()
		for _, done := range closed {
			<-done
		}
		if s.IsSyncing() || queuedRan || len(chain.inserted) != 1 {
			t.Fatal("shutdown ran queued work or lost the completed import")
		}
		if len(peer.closed) != 0 {
			t.Fatal("closed peer during shutdown")
		}
	})
}

// TestSynchronizerConcurrentNotificationsAndClose exercises queue updates, peer
// removal and repeated shutdown together while the active RPC is canceled.
func TestSynchronizerConcurrentNotificationsAndClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, chain, _ := newSyncTest(t, 1)
		s, err := NewSynchronizer(t.Context(), chain)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		first := newSynchronizerTestTask(t, chain, 1, 1, func(ctx context.Context) error {
			<-ctx.Done()
			return ctx.Err()
		})
		if err := s.AddTask(first); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		var group sync.WaitGroup
		for id := uint64(2); id < 34; id++ {
			task := newSynchronizerTestTask(t, chain, id, id, nil)
			group.Go(func() {
				if err := s.AddTask(task); err != nil && !errors.Is(err, errSynchronizerClosed) && !errors.Is(err, context.Canceled) {
					t.Errorf("AddTask: %v", err)
				}
				s.RemovePeer(task.peerID)
			})
		}
		group.Go(s.Close)
		group.Go(s.Close)
		group.Wait()
		if s.IsSyncing() {
			t.Fatal("closed worker still reports pending work")
		}
	})
}
