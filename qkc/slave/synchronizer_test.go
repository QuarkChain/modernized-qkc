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
	"math/big"
	"slices"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/core/types"
	qkcrawdb "github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/qkc/shard"
	qkctypes "github.com/ethereum/go-ethereum/qkc/types"
	"github.com/holiman/uint256"
)

// The test client mirrors Service: each request resolves the current peer by ID.
type synchronizerPeer struct {
	*taskPeer
	id     uint64
	closed chan struct{}
	once   sync.Once
}

func newSynchronizerPeer(s *Synchronizer, peer *taskPeer, id uint64) *synchronizerPeer {
	p := &synchronizerPeer{taskPeer: &taskPeer{peerID: id, blocks: peer.blocks}, id: id, closed: make(chan struct{})}
	s.client.(*synchronizerClient).peers[id] = p
	return p
}

func (p *synchronizerPeer) Close() { p.once.Do(func() { close(p.closed) }) }

type synchronizerClient struct {
	taskClient
	peers map[uint64]*synchronizerPeer
}

func (c *synchronizerClient) SendGetShardHeaders(ctx context.Context, id uint64, hash common.Hash, height *big.Int, limit, skip uint32, reverse bool) ([]*types.Header, error) {
	peer := c.peers[id]
	if peer == nil {
		return nil, errors.New("unknown peer")
	}
	select {
	case <-peer.closed:
		return nil, errors.New("peer closed")
	default:
		return peer.SendGetShardHeaders(ctx, id, hash, height, limit, skip, reverse)
	}
}

func (c *synchronizerClient) SendGetShardBlocks(ctx context.Context, id uint64, hashes []common.Hash) ([]*types.Block, error) {
	peer := c.peers[id]
	if peer == nil {
		return nil, errors.New("unknown peer")
	}
	select {
	case <-peer.closed:
		return nil, errors.New("peer closed")
	default:
		return peer.SendGetShardBlocks(ctx, id, hashes)
	}
}

func (c *synchronizerClient) ClosePeer(id uint64) {
	if peer := c.peers[id]; peer != nil {
		peer.Close()
	}
}

func testSynchronizer(t *testing.T, test func(*testing.T)) {
	t.Helper()
	// Process-wide sender workers must outlive the synctest bubble.
	core.SenderCacher()
	synctest.Test(t, test)
}

func newTestSynchronizer(t *testing.T, env *taskEnv) *Synchronizer {
	t.Helper()
	s, err := NewSynchronizer(env.shard, &synchronizerClient{peers: make(map[uint64]*synchronizerPeer)}, env.engine, env.chain.Config())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(s.Close)
	return s
}

func enqueue(t *testing.T, s *Synchronizer, peer *synchronizerPeer, block *types.Block) {
	t.Helper()
	if err := s.AddTask(block.Header(), peer.id); err != nil {
		t.Fatal(err)
	}
}

// TestSynchronizerFIFO preserves arrival order without preemption or coalescing
// and copies caller-owned targets and chain IDs before they can be reused.
func TestSynchronizerFIFO(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, verifier, blocks := newTaskTest(t, 4)
		config := *env.chain.Config()
		config.ChainID = new(big.Int).Set(config.ChainID)
		s, err := NewSynchronizer(env.shard, &synchronizerClient{peers: make(map[uint64]*synchronizerPeer)}, verifier, &config)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		config.ChainID.SetUint64(10002)
		p1, p2, p3 := newSynchronizerPeer(s, source, 1), newSynchronizerPeer(s, source, 2), newSynchronizerPeer(s, source, 3)
		release := make(chan struct{})
		var order []uint64
		for _, peer := range []*synchronizerPeer{p1, p2, p3} {
			peer.download = func(ctx context.Context, hashes []common.Hash) ([]*types.Block, error) {
				order = append(order, peer.id)
				if peer == p1 {
					select {
					case <-release:
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}
				var response []*types.Block
				for _, hash := range hashes {
					response = append(response, source.blocks[hash])
				}
				return response, nil
			}
		}
		enqueue(t, s, p1, blocks[1])
		if !s.IsSyncing() {
			t.Fatal("queued task reported idle")
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		header := blocks[2].Header()
		if err := s.AddTask(header, p2.id); err != nil {
			t.Fatal(err)
		}
		header.Number.SetUint64(99)
		enqueue(t, s, p2, blocks[3])
		enqueue(t, s, p3, blocks[4])
		synctest.Wait()
		if !slices.Equal(order, []uint64{1}) || !s.IsSyncing() {
			t.Fatalf("active task was preempted: %v", order)
		}
		close(release)
		synctest.Wait()
		if s.IsSyncing() || !slices.Equal(order, []uint64{1, 2, 2, 3}) || env.shard.CurrentBlock().Hash() != blocks[4].Hash() {
			t.Fatalf("FIFO order %v, syncing %v, head %v", order, s.IsSyncing(), env.shard.CurrentBlock().Number)
		}
	})
}

// TestSynchronizerAdmission ignores outdated tips and unknown roots, and rejects
// wrong-shard targets before creating synchronization work.
func TestSynchronizerAdmission(t *testing.T) {
	for _, mode := range []string{"local height", "unknown root", "wrong shard"} {
		t.Run(mode, func(t *testing.T) {
			testSynchronizer(t, func(t *testing.T) {
				_, env, source, _, blocks := newTaskTest(t, 1)
				s := newTestSynchronizer(t, env)
				peer := newSynchronizerPeer(s, source, 1)
				header := blocks[1].Header()
				switch mode {
				case "local height":
					if err := env.sc.InsertShardBlock(blocks[1]); err != nil {
						t.Fatal(err)
					}
				case "unknown root":
					extra, _ := header.QKCExtra()
					extra.PrevRootBlock = common.Hash{99}
					header.Extra = extra.Encode()
				case "wrong shard":
					extra, _ := header.QKCExtra()
					extra.ChainID = big.NewInt(10002)
					header.Extra = extra.Encode()
				}
				err := s.AddTask(header, peer.id)
				if (err != nil) != (mode == "wrong shard") || s.IsSyncing() || len(peer.blockQueries) != 0 {
					t.Fatalf("invalid admission: syncing %v, error %v", s.IsSyncing(), err)
				}
				select {
				case <-peer.closed:
					t.Fatal("ignored tip closed its connection")
				default:
				}
			})
		})
	}
}

// TestSynchronizerConfirmedRootAdmission leaves forks referencing roots older
// than the confirmed shard block's root to root sync, and accepts supported tips.
func TestSynchronizerConfirmedRootAdmission(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		env, remote := newTaskEnv(t, nil), newTaskEnv(t, nil)
		root := qkcrawdb.ReadRootBlock(env.db, env.shard.RootTip())
		var blocks []*types.Block
		parent := remote.chain.Genesis()
		for range 2 {
			block := taskBlocks(t, remote, parent, 1, 1)[0]
			if err := env.sc.InsertShardBlock(block); err != nil {
				t.Fatal(err)
			}
			blocks = append(blocks, block)
			next := root.Header().CreateBlockToAppend(nil, nil, nil, nil, nil)
			root = qkctypes.NewRootBlock(next.Header(), qkctypes.ShardBlockHeaders{block.Header()}, nil)
			for _, chain := range []*taskEnv{env, remote} {
				if _, err := chain.shard.AddRootBlock(root); err != nil {
					t.Fatal(err)
				}
			}
			parent = block
		}
		target := taskBlocks(t, remote, parent, 1, 1)[0]
		s := newTestSynchronizer(t, env)
		peer := newSynchronizerPeer(s, &taskPeer{blocks: map[common.Hash]*types.Block{target.Hash(): target}}, 1)
		header := target.Header()
		extra, _ := header.QKCExtra()
		// The second confirmed block references R1. Advertising a target that
		// references the stored R0 must be left to root-driven synchronization.
		oldExtra, _ := blocks[0].Header().QKCExtra()
		extra.PrevRootBlock = oldExtra.PrevRootBlock
		header.Extra = extra.Encode()
		if err := s.AddTask(header, peer.id); err != nil || s.IsSyncing() {
			t.Fatalf("target referencing an older root was admitted: %v", err)
		}
		enqueue(t, s, peer, target)
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		if s.IsSyncing() || !env.committed(t, target.Hash()) {
			t.Fatal("target supported by the current root failed to synchronize")
		}
	})
}

// TestSynchronizerStartsAfterInitialization requires a root checkpoint before
// starting and allows repeated Start calls after Init.
func TestSynchronizerStartsAfterInitialization(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		env, root := newUninitializedTaskEnv(t, nil)
		s := newTestSynchronizer(t, env)
		if s.Start() == nil {
			t.Fatal("worker started before master initialization")
		}
		remote := newTaskEnv(t, nil)
		target := taskBlocks(t, remote, remote.chain.Genesis(), 1, 1)[0]
		peer := newSynchronizerPeer(s, &taskPeer{blocks: map[common.Hash]*types.Block{target.Hash(): target}}, 1)
		if err := env.shard.Init(root); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		enqueue(t, s, peer, target)
		synctest.Wait()
		if s.IsSyncing() || !env.committed(t, target.Hash()) {
			t.Fatal("successful master initialization did not start synchronization")
		}
	})
}

// TestSynchronizerFailureContinuesWithReconnect closes a failed peer and drops
// its queued work while other peers and a later reconnect continue syncing.
func TestSynchronizerFailureContinuesWithReconnect(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 3)
		s := newTestSynchronizer(t, env)
		old, other := newSynchronizerPeer(s, source, 1), newSynchronizerPeer(s, source, 2)
		old.download = func(context.Context, []common.Hash) ([]*types.Block, error) {
			return nil, errors.New("download failed")
		}
		enqueue(t, s, old, blocks[1])
		enqueue(t, s, old, blocks[2])
		enqueue(t, s, other, blocks[2])
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		select {
		case <-old.closed:
		default:
			t.Fatal("failed connection stayed open")
		}
		if s.IsSyncing() || len(old.blockQueries) != 1 || len(other.blockQueries) != 1 || !env.committed(t, blocks[2].Hash()) {
			t.Fatal("failed peer retained work or prevented other tasks")
		}
		// Service completes the old route's cancellation before acknowledging destroy.
		s.CancelPeerSync(old.id)
		replacement := newSynchronizerPeer(s, source, old.id)
		enqueue(t, s, replacement, blocks[3])
		synctest.Wait()
		if s.IsSyncing() || len(replacement.blockQueries) != 1 || !env.committed(t, blocks[3].Hash()) {
			t.Fatal("reconnected peer failed to synchronize")
		}
	})
}

// TestSynchronizerCancelConnection cancels one peer's queued and active work.
// Its delayed exit must preserve other peers and a connection reusing its ID.
func TestSynchronizerCancelConnection(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 3)
		s := newTestSynchronizer(t, env)
		old, other := newSynchronizerPeer(s, source, 1), newSynchronizerPeer(s, source, 2)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		old.download = func(ctx context.Context, _ []common.Hash) ([]*types.Block, error) {
			<-ctx.Done()
			<-release
			return nil, ctx.Err()
		}
		enqueue(t, s, old, blocks[1])
		enqueue(t, s, old, blocks[2])
		enqueue(t, s, other, blocks[2])
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		old.Close()
		s.CancelPeerSync(old.id)
		// The old Run may finish after the ID has been reused. Its canceled
		// context must prevent failure handling from closing the new connection.
		replacement := newSynchronizerPeer(s, source, old.id)
		enqueue(t, s, replacement, blocks[3])
		synctest.Wait()
		if !s.IsSyncing() || len(old.blockQueries) != 1 || len(replacement.blockQueries) != 0 {
			t.Fatal("canceled task lost its lifetime or retained queued work")
		}
		unblock()
		synctest.Wait()
		select {
		case <-replacement.closed:
			t.Fatal("old task closed a reconnect")
		default:
		}
		if s.IsSyncing() || len(other.blockQueries) != 1 || len(replacement.blockQueries) != 1 || !env.committed(t, blocks[3].Hash()) {
			t.Fatal("cancellation prevented other peers or the reconnect")
		}
	})
}

// TestSynchronizerPeerCancellationFinishesImport lets an in-progress report
// complete after peer cancellation, then stops before importing the next block.
func TestSynchronizerPeerCancellationFinishesImport(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 2)
		s := newTestSynchronizer(t, env)
		peer := newSynchronizerPeer(s, source, 1)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		env.client.report = func(ctx context.Context, _ *types.Header, _ *uint256.Int) error {
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		enqueue(t, s, peer, blocks[2])
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		peer.Close()
		s.CancelPeerSync(peer.id)
		synctest.Wait()
		if !s.IsSyncing() {
			t.Fatal("peer cancellation interrupted the current report")
		}
		unblock()
		synctest.Wait()
		if s.IsSyncing() || !env.committed(t, blocks[1].Hash()) || len(env.client.reported) != 1 || env.shard.GetShardBlock(blocks[2].Hash()) != nil {
			t.Fatal("canceled task lost the current commit or started another block")
		}
	})
}

// TestSynchronizerCloseWaitsForImport waits for in-progress delivery, rejects
// new work, and preserves the completed block's persistent delivery marker.
func TestSynchronizerCloseWaitsForImport(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 2)
		s := newTestSynchronizer(t, env)
		peer := newSynchronizerPeer(s, source, 1)
		release := make(chan struct{})
		unblock := sync.OnceFunc(func() { close(release) })
		defer unblock()
		env.client.report = func(context.Context, *types.Header, *uint256.Int) error {
			<-release
			return nil
		}
		enqueue(t, s, peer, blocks[2])
		if err := s.Start(); err != nil {
			t.Fatal(err)
		}
		synctest.Wait()
		done := make(chan struct{}, 2)
		for range 2 {
			go func() { s.Close(); done <- struct{}{} }()
		}
		synctest.Wait()
		if len(done) != 0 || !s.IsSyncing() || s.AddTask(blocks[2].Header(), peer.id) == nil {
			t.Fatal("Close completed before the active import or admitted new work")
		}
		unblock()
		synctest.Wait()
		if len(done) != 2 || s.IsSyncing() || len(env.client.reported) != 1 || !env.committed(t, blocks[1].Hash()) {
			t.Fatal("Close lost the completed import or failed to join the worker")
		}
	})
}

// TestSynchronizerCloseCancelsTasks covers shutdown before Start, while idle,
// during a download or during reporting, discarding work without closing the peer.
func TestSynchronizerCloseCancelsTasks(t *testing.T) {
	for _, mode := range []string{"before start", "idle", "active", "reporting"} {
		t.Run(mode, func(t *testing.T) {
			testSynchronizer(t, func(t *testing.T) {
				_, env, source, _, blocks := newTaskTest(t, 1)
				s := newTestSynchronizer(t, env)
				peer := newSynchronizerPeer(s, source, 1)
				peer.download = func(ctx context.Context, _ []common.Hash) ([]*types.Block, error) {
					<-ctx.Done()
					return nil, ctx.Err()
				}
				if mode == "reporting" {
					peer.download = nil
					env.client.report = func(ctx context.Context, _ *types.Header, _ *uint256.Int) error {
						<-ctx.Done()
						return ctx.Err()
					}
				}
				if mode != "idle" {
					enqueue(t, s, peer, blocks[1])
				}
				if mode != "before start" {
					if err := s.Start(); err != nil {
						t.Fatal(err)
					}
				}
				synctest.Wait()
				s.Close()
				synctest.Wait()
				if s.IsSyncing() || s.Start() == nil || s.AddTask(blocks[1].Header(), peer.id) == nil {
					t.Fatal("closed synchronizer accepted work or retained tasks")
				}
				if mode == "reporting" && (env.shard.GetShardBlock(blocks[1].Hash()) == nil || env.committed(t, blocks[1].Hash())) {
					t.Fatal("shutdown lost the stored block or committed a canceled report")
				}
				select {
				case <-peer.closed:
					t.Fatal("closing synchronizer closed the peer")
				default:
				}
			})
		})
	}
}

// TestSynchronizerConcurrentStartAndClose verifies that racing lifecycle calls
// finish with no pending work and a synchronizer that cannot be restarted.
func TestSynchronizerConcurrentStartAndClose(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 1)
		s := newTestSynchronizer(t, env)
		enqueue(t, s, newSynchronizerPeer(s, source, 1), blocks[1])
		start := make(chan struct{})
		var workers sync.WaitGroup
		workers.Add(2)
		go func() {
			defer workers.Done()
			<-start
			if err := s.Start(); err != nil && !errors.Is(err, errSynchronizerClosed) && !errors.Is(err, context.Canceled) {
				t.Error(err)
			}
		}()
		go func() { defer workers.Done(); <-start; s.Close() }()
		close(start)
		workers.Wait()
		if s.IsSyncing() || s.Start() == nil {
			t.Fatal("closed synchronizer restarted or retained work")
		}
	})
}

type admissionChain struct {
	*shard.Shard
	entered chan struct{}
	release chan struct{}
}

func (c *admissionChain) GetRootHeader(hash common.Hash) *qkctypes.RootBlockHeader {
	close(c.entered)
	<-c.release
	return c.Shard.GetRootHeader(hash)
}

// TestSynchronizerCloseWaitsForAdmission verifies Close waits for an in-progress
// admission read before the owner can release the borrowed chain.
func TestSynchronizerCloseWaitsForAdmission(t *testing.T) {
	testSynchronizer(t, func(t *testing.T) {
		_, env, source, _, blocks := newTaskTest(t, 1)
		chain := &admissionChain{Shard: env.shard, entered: make(chan struct{}), release: make(chan struct{})}
		unblock := sync.OnceFunc(func() { close(chain.release) })
		defer unblock()
		s, err := NewSynchronizer(chain, &synchronizerClient{peers: make(map[uint64]*synchronizerPeer)}, env.engine, env.chain.Config())
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(s.Close)
		admitted := make(chan error, 1)
		go func() { admitted <- s.AddTask(blocks[1].Header(), newSynchronizerPeer(s, source, 1).id) }()
		<-chain.entered
		if s.mu.TryLock() {
			s.mu.Unlock()
			t.Fatal("admission released its lifecycle lock while still reading the chain")
		}
		closed := make(chan struct{})
		go func() { s.Close(); close(closed) }()
		<-s.ctx.Done()
		select {
		case <-closed:
			t.Fatal("Close returned while admission was still using the chain")
		default:
		}
		unblock()
		if err := <-admitted; err != nil {
			t.Fatal(err)
		}
		<-closed
		if s.IsSyncing() {
			t.Fatal("shutdown retained queued work")
		}
	})
}
