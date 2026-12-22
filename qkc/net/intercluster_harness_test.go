// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

//go:build unix

package qkcnet_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"os/exec"
	"path/filepath"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/internal/reexec"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/gofrs/flock"
	"github.com/naoina/toml"
	"github.com/stretchr/testify/require"
)

func TestMain(m *testing.M) {
	// clustertest.Start re-executes this test binary to launch the watchdog.
	if !reexec.Init() {
		os.Exit(m.Run())
	}
}

const (
	rootChainID       = 0
	emptyBlockShardID = 110002 // The dev preset sends mandatory root rewards to shard 110001.
)

type processCluster struct {
	bin, dir            string
	rootRPC             string
	shardRPC            map[uint64]string
	info                p2p.NodeInfo
	signalMasterAndWait func(syscall.Signal) error
}

// startProcessCluster specializes the checked-in dev deployment for one master
// and two slaves. Each process gets its own datadir and loopback endpoints.
func startProcessCluster(t *testing.T, bin string, ports []int) *processCluster {
	t.Helper()
	c := &processCluster{bin: bin, dir: t.TempDir(), shardRPC: make(map[uint64]string)}
	for i, id := range []uint64{rootChainID, 110001, emptyBlockShardID} {
		name := "master"
		if id != 0 {
			name = fmt.Sprintf("slave-%d", id)
		}
		template, err := os.ReadFile(filepath.Join("..", "config", "dev", name+".toml"))
		require.NoError(t, err)
		var cfg map[string]any
		require.NoError(t, toml.Unmarshal(template, &cfg))
		table := func(path ...string) map[string]any {
			t.Helper()
			current := cfg
			for _, key := range path {
				var ok bool
				current, ok = current[key].(map[string]any)
				require.True(t, ok, "missing table %v in %s.toml", path, name)
			}
			return current
		}
		node := table("Node")
		node["DataDir"] = filepath.Join(c.dir, name)
		node["IPCPath"] = ""
		node["PrivatePort"], node["HTTPPort"] = ports[2*i], ports[2*i+1]
		node["StartLocalMining"] = false
		endpoint := fmt.Sprintf("http://127.0.0.1:%d", ports[2*i+1])
		if id == 0 {
			c.rootRPC = endpoint
			node["HTTPModules"] = []string{"admin", "root"}
			network := table("Node", "P2P")
			network["ListenAddr"] = fmt.Sprintf("127.0.0.1:%d", ports[6])
			network["NAT"] = "extip:127.0.0.1"
			// Leave room for two inbound peers as geth reserves outbound slots.
			network["MaxPeers"], network["NoDial"], network["NoDiscovery"] = 4, false, true
			table("Root", "Genesis", "Config")["ConsensusType"] = string(params.ConsensusEthash)
		} else {
			c.shardRPC[id] = endpoint
			table("Eth", "Genesis", "Config", "QuarkChain")["ConsensusType"] = string(params.ConsensusEthash)
		}
		data, err := toml.Marshal(cfg)
		require.NoError(t, err)
		require.NoError(t, os.WriteFile(filepath.Join(c.dir, name+".toml"), data, 0600))
	}

	var logs bytes.Buffer
	cmd := exec.Command(bin, "--config", "master.toml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = c.dir, &logs, &logs
	cleanupGroup := clustertest.Start(t, cmd)
	// Both slaves inherit the log pipe. Even after SIGKILL of the launcher,
	// Wait needs EOF from all writers. Read logs only after the wait completes.
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		cleanupGroup()
		<-done
		if t.Failed() || testing.Verbose() {
			t.Logf("cluster %s:\n%s", c.dir, logs.String())
		}
	})
	// Signal only the master. The watchdog stays alive until test cleanup.
	stopRequested := false
	c.signalMasterAndWait = func(sig syscall.Signal) error {
		stopRequested = true
		if err := cmd.Process.Signal(sig); err != nil {
			return err
		}
		select {
		case <-done:
			return runErr
		case <-time.After(15 * time.Second):
			return fmt.Errorf("cluster %s did not exit on %s before watchdog cleanup", c.dir, sig)
		}
	}
	t.Cleanup(func() {
		if !stopRequested {
			if err := c.signalMasterAndWait(syscall.SIGTERM); err != nil {
				t.Errorf("stop cluster %s: %v", c.dir, err)
			}
		}
	})
	// Master opens HTTP only after the slaves have initialized. Cache the
	// identity now so a surviving peer can check for B after its master dies.
	waitForRPC(t, t.Context(), func(ctx context.Context) error {
		return callRPC(ctx, c.rootRPC, &c.info, "admin_nodeInfo")
	})
	require.NotEmpty(t, c.info.ID)
	require.NotEmpty(t, c.info.Enode)
	return c
}

func callRPC(ctx context.Context, endpoint string, result any, method string, args ...any) error {
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		return err
	}
	defer client.Close()
	if err := client.CallContext(ctx, result, method, args...); err != nil {
		return fmt.Errorf("%s at %s: %w", method, endpoint, err)
	}
	return nil
}

// Re-adding a static peer can wait for geth's dial history to expire. Keep the
// last observation for diagnostics and bound individual RPCs by the same deadline.
func waitForRPC(t *testing.T, ctx context.Context, check func(context.Context) error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 45*time.Second)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		err := check(ctx)
		if err == nil {
			return
		}
		select {
		case <-tick.C:
		case <-ctx.Done():
			t.Fatalf("waiting for RPC state: %v (last observation: %v)", ctx.Err(), err)
		}
	}
}

func (c *processCluster) setPeer(ctx context.Context, t *testing.T, remote *processCluster, method string) {
	t.Helper()
	var ok bool
	require.NoError(t, callRPC(ctx, c.rootRPC, &ok, method, remote.info.Enode))
	require.True(t, ok, "%s for %s", method, remote.info.ID)
}

func (c *processCluster) waitForPeerSet(ctx context.Context, t *testing.T, ids ...string) map[string]p2p.PeerInfo {
	t.Helper()
	var byID map[string]p2p.PeerInfo
	waitForRPC(t, ctx, func(ctx context.Context) error {
		var peers []p2p.PeerInfo
		if err := callRPC(ctx, c.rootRPC, &peers, "admin_peers"); err != nil {
			return err
		}
		byID = make(map[string]p2p.PeerInfo, len(peers))
		for _, peer := range peers {
			byID[peer.ID] = peer
		}
		if len(peers) != len(ids) {
			return fmt.Errorf("%s: expected peers %v, got %+v", c.rootRPC, ids, peers)
		}
		for _, id := range ids {
			if _, ok := byID[id].Protocols["qkc"]; !ok {
				return fmt.Errorf("%s: missing QKC peer %s", c.rootRPC, id)
			}
		}
		return nil
	})
	return byID
}

type blockTip struct {
	Hash             common.Hash
	Number           hexutil.Uint64
	TransactionsRoot common.Hash
}

func (c *processCluster) tip(ctx context.Context, chainID uint64) (blockTip, error) {
	var tip blockTip
	var err error
	if chainID == rootChainID {
		err = callRPC(ctx, c.rootRPC, &tip, "root_getHeaderByNumber", "latest")
	} else {
		err = callRPC(ctx, c.shardRPC[chainID], &tip, "eth_getBlockByNumber", "latest", false)
	}
	return tip, err
}

// mineBlock submits one block through the cluster CLI and reads its canonical tip.
func (c *processCluster) mineBlock(ctx context.Context, t *testing.T, chainID uint64) blockTip {
	t.Helper()
	args := []string{"mine", "--rpc", c.shardRPC[chainID]}
	if chainID == rootChainID {
		args = []string{"mine", "--root", "--rpc", c.rootRPC}
	}
	output, err := exec.CommandContext(ctx, c.bin, args...).CombinedOutput()
	require.NoError(t, err, "cluster mine: %s", output)
	tip, err := c.tip(ctx, chainID)
	require.NoError(t, err)
	require.NotZero(t, tip.Hash)
	return tip
}

func (c *processCluster) waitForTip(ctx context.Context, t *testing.T, chainID uint64, want blockTip) {
	t.Helper()
	waitForRPC(t, ctx, func(ctx context.Context) error {
		tip, err := c.tip(ctx, chainID)
		if err == nil && tip != want {
			return fmt.Errorf("%s chain %d: want #%d %s, got #%d %s", c.dir, chainID, want.Number, want.Hash, tip.Number, tip.Hash)
		}
		return err
	})
}

// The master publishes its root tip before all slaves acknowledge delivery.
// Building work on that tip waits for delivery. A slave that receives a shard
// tip before its referenced root ignores the announcement without retrying.
func (c *processCluster) waitForRootDelivery(ctx context.Context, t *testing.T, root blockTip) {
	t.Helper()
	c.waitForTip(ctx, t, rootChainID, root)
	waitForRPC(t, ctx, func(ctx context.Context) error {
		var work mining.RPCMiningWork
		if err := callRPC(ctx, c.rootRPC, &work, "root_getWork"); err != nil {
			return err
		}
		if work.Number != root.Number+1 {
			return fmt.Errorf("%s: want root work at height %d, got %d", c.rootRPC, root.Number+1, work.Number)
		}
		return nil
	})
}

// With a killed master the OS reaps the slaves. The lock and RPC checks work
// even if a PID briefly remains as a zombie. Group cleanup runs afterwards.
func (c *processCluster) requireSlavesStopped(ctx context.Context, t *testing.T) {
	t.Helper()
	for id, endpoint := range c.shardRPC {
		path := filepath.Join(c.dir, fmt.Sprintf("slave-%d", id), "geth", "LOCK")
		lock := flock.New(path, flock.SetFlag(os.O_RDWR))
		acquired, err := lock.TryLock()
		require.NoError(t, err)
		require.True(t, acquired, "slave %d still holds its datadir", id)
		require.NoError(t, lock.Unlock())
		var chainID hexutil.Uint64
		require.ErrorIs(t, callRPC(ctx, endpoint, &chainID, "eth_chainId"), syscall.ECONNREFUSED)
	}
}

// startDisconnectedClusters starts three independent dev deployments.
func startDisconnectedClusters(t *testing.T) (context.Context, *processCluster, *processCluster, *processCluster) {
	t.Helper()
	bin, err := clustertest.Build(t.Context(), "../..", t.TempDir())
	require.NoError(t, err)
	const portsPerCluster = 7 // Private TCP and HTTP per node, plus master P2P.
	ports := clustertest.ReservePorts(t, 3*portsPerCluster)
	a := startProcessCluster(t, bin, ports[:portsPerCluster])
	b := startProcessCluster(t, bin, ports[portsPerCluster:2*portsPerCluster])
	c := startProcessCluster(t, bin, ports[2*portsPerCluster:])

	ctx, cancel := context.WithTimeout(t.Context(), 4*time.Minute)
	t.Cleanup(cancel)
	return ctx, a, b, c
}
