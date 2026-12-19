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

//go:build e2e

// Package e2e tests a local QKC cluster over RPC.
// TestCluster builds the cluster and geth binaries once per run. Each E2E Case
// calls startCluster to launch a fresh master and two shards from the dev preset.
// Test cleanup stops the processes and removes the temporary data.
package e2e

import (
	"context"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"runtime"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/miner"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
)

func TestCluster(t *testing.T) {
	binDir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binDir, "../../cmd/cluster", "../../cmd/geth")
	if out, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cluster and geth: %v\n%s", err, out)
	}

	t.Run("RootConfirmationAndRewards", func(t *testing.T) {
		t.Log("E2E Case 1 — Root chain confirmation loop")
		testRootConfirmationAndRewards(t, binDir)
	})
	t.Run("MiningAndPoSW", func(t *testing.T) {
		t.Log("E2E Case 3 — Mining and PoSW")
		testMiningAndPoSW(t, binDir)
	})
	t.Run("CrossShardTransfers", func(t *testing.T) {
		t.Log("E2E Case 4 — Cross-shard transfers")
		testCrossShardTransfers(t, binDir)
	})
	t.Run("SameShardTransactions", func(t *testing.T) {
		t.Log("E2E Case 5 — Same-shard transactions over public RPC")
		testSameShardTransactions(t, binDir)
	})
}

// writeConfigs copies the dev preset and returns the master, A and B RPC endpoints.
func writeConfigs(t *testing.T, dir string, configure func(string, map[string]string)) []string {
	t.Helper()
	var endpoints []string
	for _, file := range []string{"master.toml", "slave-110001.toml", "slave-110002.toml"} {
		settings := map[string]string{"IPCPath": `""`, "StartLocalMining": "false"}
		if configure != nil {
			configure(file, settings)
		}
		for _, key := range []string{"PrivatePort", "HTTPPort"} {
			l, err := net.Listen("tcp4", "127.0.0.1:0")
			if err != nil {
				t.Fatal(err)
			}
			defer l.Close() // Hold all six ports until the configs are ready.
			settings[key] = strconv.Itoa(l.Addr().(*net.TCPAddr).Port)
		}
		endpoints = append(endpoints, "http://127.0.0.1:"+settings["HTTPPort"])

		data, err := os.ReadFile(filepath.Join("../config/dev", file))
		if err != nil {
			t.Fatal(err)
		}
		lines := strings.Split(string(data), "\n")
		for i, line := range lines {
			key, _, _ := strings.Cut(line, "=")
			key = strings.TrimSpace(key)
			if value, ok := settings[key]; ok {
				lines[i] = key + " = " + value
			}
		}
		if limit, ok := settings["GasLimit"]; ok {
			// Keep the miner at the requested genesis gas limit.
			// The TOML table replaces the miner defaults. A zero Recommit
			// can interrupt transaction packing as soon as it starts.
			lines = append(lines, "[Eth.Miner]", "GasCeil = "+limit,
				"Recommit = "+strconv.FormatInt(miner.DefaultConfig.Recommit.Nanoseconds(), 10))
		}
		if err := os.WriteFile(filepath.Join(dir, file), []byte(strings.Join(lines, "\n")), 0600); err != nil {
			t.Fatal(err)
		}
	}
	return endpoints
}

func startCluster(t *testing.T, ctx context.Context, binDir string, configure func(string, map[string]string)) (*rpc.Client, *ethclient.Client, *ethclient.Client, []string) {
	t.Helper()
	dir := t.TempDir()
	endpoints := writeConfigs(t, dir, configure)

	// A surviving slave must not keep cmd.Wait blocked on an output pipe.
	logs, err := os.Create(filepath.Join(dir, "cluster.log"))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { logs.Close() })
	cmd := exec.Command(filepath.Join(binDir, "cluster"), "--config", "master.toml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, logs, logs
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var runErr error
	go func() {
		runErr = cmd.Wait()
		close(done)
	}()
	t.Cleanup(func() {
		var stopErr error
		if runtime.GOOS == "windows" {
			// Windows cannot send SIGTERM. Connected shards stop on master disconnect.
			stopErr = cmd.Process.Kill()
		} else {
			stopErr = cmd.Process.Signal(syscall.SIGTERM)
		}
		if stopErr != nil {
			t.Error("stop cluster:", stopErr)
		}
		select {
		case <-done:
		case <-time.After(15 * time.Second):
			t.Error("cluster shutdown timed out")
			if err := cmd.Process.Kill(); err != nil {
				t.Error("kill cluster:", err)
			}
			<-done
		}
		// On Windows Go's Process.Kill terminates the process with exit code 1.
		exitErr, exited := runErr.(*exec.ExitError)
		killed := runtime.GOOS == "windows" && stopErr == nil && exited && exitErr.ExitCode() == 1
		if runErr != nil && !killed {
			t.Error("cluster exited:", runErr)
		}
		if t.Failed() {
			data, err := os.ReadFile(logs.Name())
			if err != nil {
				t.Error(err)
			}
			t.Log(string(data))
		}
	})

	// The master opens its HTTP endpoint only after both shards initialize.
	root := dial(t, ctx, endpoints[0])
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for {
		var genesis struct{ Hash common.Hash }
		err := root.CallContext(ctx, &genesis, "root_getHeaderByNumber", "0x0")
		if err == nil && genesis.Hash != (common.Hash{}) {
			break
		}
		select {
		case <-done:
			t.Fatalf("cluster exited before serving R0: %v", runErr)
		case <-ctx.Done():
			t.Fatalf("waiting for R0: %v (last RPC error: %v)", ctx.Err(), err)
		case <-tick.C:
		}
	}
	return root, ethclient.NewClient(dial(t, ctx, endpoints[1])), ethclient.NewClient(dial(t, ctx, endpoints[2])), endpoints
}

func dial(t *testing.T, ctx context.Context, endpoint string) *rpc.Client {
	t.Helper()
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(client.Close)
	return client
}

func mineShard(t *testing.T, ctx context.Context, shard *ethclient.Client, height uint64) *types.Block {
	t.Helper()
	mine(t, ctx, shard.Client(), "shard", common.Address{0x22})
	block, err := shard.BlockByNumber(ctx, nil)
	if err != nil {
		t.Fatalf("read shard block %d: %v", height, err)
	}
	if block.NumberU64() != height {
		t.Fatalf("shard head at height %d, want %d", block.NumberU64(), height)
	}
	return block
}

func getWork(t *testing.T, ctx context.Context, client *rpc.Client, namespace string, miner common.Address) mining.RPCMiningWork {
	t.Helper()
	var work mining.RPCMiningWork
	if err := client.CallContext(ctx, &work, namespace+"_getWork", miner); err != nil {
		t.Fatalf("%s_getWork: %v", namespace, err)
	}
	return work
}

// The dev preset uses POW_SIMULATE. Both submit RPCs wait for import and delivery.
func mine(t *testing.T, ctx context.Context, client *rpc.Client, namespace string, miner common.Address) {
	t.Helper()
	work := getWork(t, ctx, client, namespace, miner)
	var accepted bool
	err := client.CallContext(ctx, &accepted, namespace+"_submitWork", work.SealHash, types.BlockNonce{}, common.Hash{})
	if err != nil || !accepted {
		t.Fatalf("%s_submitWork(%s): accepted %v, error %v", namespace, work.SealHash, accepted, err)
	}
}
