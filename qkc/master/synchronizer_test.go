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
	if c.headers == nil {
		return nil, errors.New("unexpected header download")
	}
	return c.headers(ctx, peerID)
}

// SendGetRootBlocks holds downloads after a header reply has updated the tip.
func (c *synchronizerTestClient) SendGetRootBlocks(ctx context.Context, _ uint64, _ []common.Hash) ([]*types.RootBlock, error) {
	if c.blocks == nil {
		return nil, errors.New("unexpected block download")
	}
	return c.blocks(ctx)
}

// synchronizerTestHeader creates a one-block target with the requested weight.
func synchronizerTestHeader(chain syncBackend, peerID, weight uint64) *types.RootBlockHeader {
	return chain.RootTip().CreateBlockToAppend(nil, uint256.NewInt(weight), nil, nil, []byte{byte(peerID)}).Header()
}

func newSynchronizerTest(t *testing.T, ctx context.Context, chain syncBackend, client root.P2PClient, cluster root.ClusterClient) *Synchronizer {
	t.Helper()
	if cluster == nil {
		cluster = newSyncTestCluster(func(context.Context, *big.Int, []common.Hash, uint64) error {
			return errors.New("unexpected shard sync")
		})
	}
	s, err := NewSynchronizer(ctx, []*big.Int{big.NewInt(10001), big.NewInt(10002)}, client, cluster, chain)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func TestSynchronizerCopiesInputs(t *testing.T) {
	task, chain, peer := newSyncTest(t, 1)
	id := big.NewInt(10001)
	s, err := NewSynchronizer(t.Context(), []*big.Int{id}, peer, task.clusterClient, chain)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	header := synchronizerTestHeader(chain, 1, 5)
	want := header.Hash()
	if err := s.AddTask(1, header); err != nil {
		t.Fatal(err)
	}
	// Neither mutable configuration nor the caller's header backs queued work.
	id.SetInt64(20001)
	header.TotalDifficulty.SetUint64(1)
	header.Extra[0]++
	s.mu.Lock()
	selected, err := s.popBestTask()
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if selected == nil || selected.targetHeader.Hash() != want || !selected.chainIDs["10001"] || selected.chainIDs["20001"] {
		t.Fatal("queued task changed with caller-owned inputs")
	}
	if selected.rootChain != chain || selected.p2pClient != peer {
		t.Fatal("selected task does not use the synchronizer's dependencies")
	}
}

func TestSynchronizerRejectsInvalidNotification(t *testing.T) {
	_, chain, _ := newSyncTest(t, 1)
	s := newSynchronizerTest(t, t.Context(), chain, &synchronizerTestClient{}, nil)
	header := synchronizerTestHeader(chain, 1, 1)
	invalid := types.CopyRootBlockHeader(header)
	invalid.Difficulty.Clear()
	for _, input := range []struct {
		peerID uint64
		header *types.RootBlockHeader
	}{{0, header}, {1, nil}, {1, invalid}} {
		if err := s.AddTask(input.peerID, input.header); err == nil {
			t.Fatal("accepted invalid peer or header")
		}
	}
	if s.IsSyncing() {
		t.Fatal("invalid notifications queued work")
	}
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
				s := newSynchronizerTest(t, t.Context(), chain, peer, task.clusterClient)
				if err := s.AddTask(task.peerID, task.targetHeader); err != nil {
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
		client := &synchronizerTestClient{}
		s := newSynchronizerTest(t, t.Context(), backend, client, nil)
		calls := 0
		client.headers = func(context.Context, uint64) (*qkcnet.RootHeadersResult, error) {
			calls++
			return nil, errors.New("test task finished")
		}
		if err := s.AddTask(1, synchronizerTestHeader(backend, 1, 1)); err != nil {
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
				client := &synchronizerTestClient{}
				s := newSynchronizerTest(t, ctx, chain, client, nil)
				calls := 0
				client.headers = func(context.Context, uint64) (*qkcnet.RootHeadersResult, error) {
					calls++
					return nil, errors.New("unstarted task ran")
				}
				header := synchronizerTestHeader(chain, 1, 1)
				if err := s.AddTask(1, header); err != nil {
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
				if s.IsSyncing() || calls != 0 || !errors.Is(s.Start(), errSynchronizerClosed) || s.AddTask(1, header) == nil {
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
		client := &synchronizerTestClient{}
		s := newSynchronizerTest(t, t.Context(), chain, client, nil)
		var calls atomic.Int32
		client.headers = func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
			calls.Add(1)
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 1)); err != nil {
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
		client := &synchronizerTestClient{}
		s := newSynchronizerTest(t, t.Context(), chain, client, nil)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		var order []int
		client.headers = func(ctx context.Context, peerID uint64) (*qkcnet.RootHeadersResult, error) {
			order = append(order, int(peerID))
			if peerID == 1 {
				close(started)
				select {
				case <-release:
				case <-ctx.Done():
				}
			}
			return nil, errors.New("test task finished")
		}
		if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 1)); err != nil {
			t.Fatal(err)
		}
		<-started
		for _, item := range []struct{ peer, weight uint64 }{{2, 2}, {2, 5}, {2, 3}, {3, 4}} {
			header := synchronizerTestHeader(chain, item.peer, item.weight)
			for range 2 {
				if err := s.AddTask(item.peer, header); err != nil {
					t.Fatal(err)
				}
			}
		}
		synctest.Wait()
		if !s.IsSyncing() || !slices.Equal(order, []int{1}) {
			t.Fatal("queued tasks overtook the running task or reported idle")
		}
		if got := s.tasks[2].TotalDifficulty.Uint64(); got != 6 {
			t.Fatalf("queued TD = %d, want 6", got)
		}
		close(release)
		synctest.Wait()
		if s.IsSyncing() || !slices.Equal(order, []int{1, 2, 3}) {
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
				client := &synchronizerTestClient{}
				s := newSynchronizerTest(t, t.Context(), chain, client, nil)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				started, release := make(chan struct{}), make(chan struct{})
				var order []int
				client.headers = func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
					order = append(order, 1)
					close(started)
					select {
					case <-release:
					case <-ctx.Done():
					}
					return nil, errors.New("current task failed")
				}
				if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 3)); err != nil {
					t.Fatal(err)
				}
				<-started
				if err := s.AddTask(1, synchronizerTestHeader(chain, 1, weight)); err != nil {
					t.Fatal(err)
				}
				close(release)
				synctest.Wait()
				closed := client.closed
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
				client := &synchronizerTestClient{}
				s := newSynchronizerTest(t, t.Context(), chain, client, nil)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				started, release := make(chan struct{}), make(chan struct{})
				var order []int
				updated := chain.tip.CreateBlockToAppend(nil, uint256.NewInt(3), nil, nil, []byte{1}).Header()
				calls := 0
				client.headers = func(ctx context.Context, peerID uint64) (*qkcnet.RootHeadersResult, error) {
					if peerID == 2 {
						order = append(order, 2)
						return nil, errors.New("test task finished")
					}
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
				if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 1)); err != nil {
					t.Fatal(err)
				}
				<-started
				current := s.current
				if err := s.AddTask(2, synchronizerTestHeader(chain, 2, 2)); err != nil {
					t.Fatal(err)
				}
				if heavierQueued {
					if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 5)); err != nil {
						t.Fatal(err)
					}
				}
				close(release)
				synctest.Wait()
				want := []int{1, 2}
				if s.IsSyncing() || calls != 1 || !slices.Equal(order, want) {
					t.Fatalf("syncing = %v, execution order = %v, want %v", s.IsSyncing(), order, want)
				}
				if current.targetHeader.Hash() != updated.Hash() {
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
	client := &synchronizerTestClient{}
	s := newSynchronizerTest(t, t.Context(), chain, client, nil)
	var headers []*types.RootBlockHeader
	for id, weight := range []uint64{1, 2, 4, 5} {
		peerID := uint64(id + 1)
		header := synchronizerTestHeader(chain, peerID, weight)
		headers = append(headers, header)
		if err := s.AddTask(peerID, header); err != nil {
			t.Fatal(err)
		}
	}
	for _, block := range peer.remote[1:3] {
		if err := chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	best, err := s.popBestTask()
	remaining, next := len(s.tasks), s.tasks[3]
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if best == nil || best.peerID != 4 || best.targetHeader.Hash() != headers[3].Hash() || remaining != 1 || next.Hash() != headers[2].Hash() {
		t.Fatal("selection did not remove tasks below or equal to the local TD")
	}
	for _, block := range peer.remote[3:] {
		if err := chain.InsertBlock(block); err != nil {
			t.Fatal(err)
		}
	}
	s.mu.Lock()
	best, err = s.popBestTask()
	remaining = len(s.tasks)
	s.mu.Unlock()
	if err != nil {
		t.Fatal(err)
	}
	if best != nil || remaining != 0 {
		t.Fatal("all-obsolete queue did not become empty")
	}
}

// TestSynchronizerSkipsObsoleteTasks imports through the real SyncTask, then
// checks a queued task made obsolete by that import performs no network work.
func TestSynchronizerSkipsObsoleteTasks(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task, chain, peer := newSyncTest(t, 3)
		s := newSynchronizerTest(t, t.Context(), chain, peer, task.clusterClient)
		if err := s.AddTask(2, synchronizerTestHeader(chain, 2, 1)); err != nil {
			t.Fatal(err)
		}
		if err := s.AddTask(task.peerID, task.targetHeader); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		// The import uses one ancestor query and one header download; the stale
		// notification must not cause an additional request.
		if s.IsSyncing() || peer.headerCalls != 2 || peer.blockCalls != 1 || len(chain.inserted) != 3 {
			t.Fatalf("syncing = %v, header calls = %d, block calls = %d, imports = %d", s.IsSyncing(), peer.headerCalls, peer.blockCalls, len(chain.inserted))
		}
	})
}

// TestSynchronizerRemovePeer cancels a running block RPC after a tip update,
// and also drops another peer's pending task before it can start.
func TestSynchronizerRemovePeer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		task, chain, peer := newSyncTest(t, 1)
		started := make(chan struct{})
		updated := syncTestRoots(peer.remote[1], 1, 1)[1].Header()
		calls := 0
		queuedRan := false
		client := &synchronizerTestClient{
			headers: func(_ context.Context, peerID uint64) (*qkcnet.RootHeadersResult, error) {
				if peerID == 2 {
					queuedRan = true
					return nil, errors.New("removed pending task ran")
				}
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
		s := newSynchronizerTest(t, t.Context(), chain, client, task.clusterClient)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		if err := s.AddTask(task.peerID, task.targetHeader); err != nil {
			t.Fatal(err)
		}
		<-started
		current := s.current
		if err := s.AddTask(2, synchronizerTestHeader(chain, 2, 5)); err != nil {
			t.Fatal(err)
		}
		s.RemovePeer(2)
		s.RemovePeer(task.peerID)
		synctest.Wait()
		if s.IsSyncing() || calls != 1 || queuedRan || len(chain.inserted) != 0 {
			t.Fatal("removed work ran again or was imported")
		}
		if current.targetHeader.Hash() != updated.Hash() {
			t.Fatal("test did not reach the updated-tip cancellation boundary")
		}
		if len(client.closed) != 0 {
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
				client := &synchronizerTestClient{}
				s := newSynchronizerTest(t, ctx, chain, client, nil)
				if err := s.Start(); err != nil {
					t.Fatal(err)
				}
				client.headers = func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				header := synchronizerTestHeader(chain, 1, 1)
				if busy {
					if err := s.AddTask(1, header); err != nil {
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
				if s.IsSyncing() || s.AddTask(1, header) == nil {
					t.Fatal("canceled synchronizer still accepts work or reports syncing")
				}
				if len(client.closed) != 0 {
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
		s := newSynchronizerTest(t, t.Context(), chain, peer, task.clusterClient)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		started, release := make(chan struct{}), make(chan struct{})
		chain.onInsert = func(*types.RootBlock) error {
			close(started)
			<-release
			return nil
		}
		if err := s.AddTask(task.peerID, task.targetHeader); err != nil {
			t.Fatal(err)
		}
		<-started
		queued := synchronizerTestHeader(chain, 2, 5)
		if err := s.AddTask(2, queued); err != nil {
			t.Fatal(err)
		}
		closed := []chan struct{}{make(chan struct{}), make(chan struct{})}
		for _, done := range closed {
			go func() { s.Close(); close(done) }()
		}
		synctest.Wait()
		if !s.IsSyncing() || !errors.Is(s.AddTask(2, queued), errSynchronizerClosed) {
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
		if s.IsSyncing() || len(chain.inserted) != 1 {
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
		client := &synchronizerTestClient{}
		s := newSynchronizerTest(t, t.Context(), chain, client, nil)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		client.headers = func(ctx context.Context, _ uint64) (*qkcnet.RootHeadersResult, error) {
			<-ctx.Done()
			return nil, ctx.Err()
		}
		if err := s.AddTask(1, synchronizerTestHeader(chain, 1, 1)); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		var group sync.WaitGroup
		for id := uint64(2); id < 34; id++ {
			header := synchronizerTestHeader(chain, id, id)
			group.Go(func() {
				if err := s.AddTask(id, header); err != nil && !errors.Is(err, errSynchronizerClosed) && !errors.Is(err, context.Canceled) {
					t.Errorf("AddTask: %v", err)
				}
				s.RemovePeer(id)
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
