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

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http/httptest"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/rpc"
)

func TestClusterDevnetRestart(t *testing.T) {
	t.Setenv("GETH_NETWORKID", "99")
	binDir := t.TempDir()
	build := exec.CommandContext(t.Context(), "go", "build", "-o", binDir+string(os.PathSeparator), "./cmd/cluster", "./cmd/geth")
	build.Dir = filepath.Join("..", "..")
	if output, err := build.CombinedOutput(); err != nil {
		t.Fatalf("build cluster and geth: %v\n%s", err, output)
	}
	executable := filepath.Join(binDir, "cluster")
	dir := t.TempDir()
	configDir := filepath.Join("qkc", "config", "devnet")
	dest := filepath.Join(dir, configDir)
	if err := os.MkdirAll(dest, 0700); err != nil {
		t.Fatal(err)
	}
	type nodeConfig struct {
		file, ipc            string
		privatePort, rpcPort int
	}
	configs := []nodeConfig{
		{"master.toml", "qkc-master.ipc", 18491, 18391},
		{"slave-100001.toml", "qkc-shard-100001.ipc", 38000, 18545},
		{"slave-100002.toml", "qkc-shard-100002.ipc", 38001, 18546},
	}
	ports := reserveClusterPorts(t, 2*len(configs)+1)
	endpoints := make([]string, len(configs))
	for i, cfg := range configs {
		original, err := os.ReadFile(filepath.Join("..", "..", configDir, cfg.file))
		if err != nil {
			t.Fatal(err)
		}
		replacer := strings.NewReplacer(
			fmt.Sprintf("PrivatePort = %d", cfg.privatePort), fmt.Sprintf("PrivatePort = %d", ports[2*i]),
			fmt.Sprintf("HTTPPort = %d", cfg.rpcPort), fmt.Sprintf("HTTPPort = %d", ports[2*i+1]),
			"ListenAddr = \":30303\"", "ListenAddr = \"\"\nNoDial = true",
			fmt.Sprintf("IPCPath = %q", cfg.ipc), "IPCPath = \"\"",
		)
		if err := os.WriteFile(filepath.Join(dest, cfg.file), []byte(replacer.Replace(string(original))), 0600); err != nil {
			t.Fatal(err)
		}
		endpoints[i] = fmt.Sprintf("http://127.0.0.1:%d", ports[2*i+1])
	}
	masterPath := filepath.Join(dest, "master.toml")
	// The supplied configuration path and DataDir are relative to the temporary
	// working directory.
	shardHashes := checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
		return syscall.Kill(-p.Pid, syscall.SIGINT) // Terminal Ctrl-C targets the foreground group.
	}, "--config", filepath.Join(configDir, "master.toml"))
	genesis := checkStoredGenesis(t, dir, masterPath, shardHashes)
	contents, err := os.ReadFile(masterPath)
	if err != nil {
		t.Fatal(err)
	}
	withoutGenesis, _, found := strings.Cut(string(contents), "[Root.Genesis]")
	if !found {
		t.Fatal("devnet master TOML has no genesis section")
	}
	if err := os.WriteFile(masterPath, []byte(withoutGenesis), 0600); err != nil {
		t.Fatal(err)
	}
	shardHashes = checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
		return p.Signal(syscall.SIGTERM)
	}, "--config", masterPath)
	if restarted := checkStoredGenesis(t, dir, masterPath, shardHashes); restarted != genesis {
		t.Fatalf("root genesis changed across restart: %s -> %s", genesis, restarted)
	}
	t.Run("any node exit stops the cluster", func(t *testing.T) {
		for i, node := range []string{"slave-100001", "slave-100002"} {
			t.Run(node, func(t *testing.T) {
				checkCluster(t, executable, dir, endpoints, 1, func(_ *os.Process, pids []int) error {
					return signalProcess(pids[i], os.Kill)
				}, "--config", masterPath)
			})
		}
		t.Run("master", func(t *testing.T) {
			checkCluster(t, executable, dir, endpoints, -1, func(p *os.Process, _ []int) error {
				return p.Kill()
			}, "--config", masterPath)
		})
		t.Run("restart after failures", func(t *testing.T) {
			shardHashes := checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
				return p.Signal(syscall.SIGTERM)
			}, "--config", masterPath)
			if restarted := checkStoredGenesis(t, dir, masterPath, shardHashes); restarted != genesis {
				t.Fatalf("root genesis changed after failures: %s -> %s", genesis, restarted)
			}
		})
	})
	t.Run("only an interrupt after the grace period forces a stopped slave to exit", func(t *testing.T) {
		checkCluster(t, executable, dir, endpoints, 1, func(p *os.Process, pids []int) error {
			if err := signalProcess(pids[0], syscall.SIGSTOP); err != nil {
				return err
			}
			if err := p.Signal(os.Interrupt); err != nil {
				return err
			}
			// Use a different signal so the two notifications cannot coalesce.
			if err := p.Signal(syscall.SIGTERM); err != nil {
				return err
			}
			// Wait for the responsive slave to exit on the first interrupt.
			deadline := time.Now().Add(15 * time.Second)
			for !errors.Is(syscall.Kill(pids[1], 0), syscall.ESRCH) {
				if time.Now().After(deadline) {
					return errors.New("first interrupt did not stop the responsive slave")
				}
				time.Sleep(50 * time.Millisecond)
			}
			// The grace period began before the responsive slave exited.
			time.Sleep(shutdownGracePeriod + time.Second)
			if err := signalProcess(pids[0], syscall.Signal(0)); err != nil {
				return fmt.Errorf("stopped slave exited without a new interrupt after the grace period: %w", err)
			}
			return p.Signal(os.Interrupt)
		}, "--config", masterPath)
	})
	t.Run("occupied slave endpoint", func(t *testing.T) {
		// Occupy the second slave's endpoint so even the first slave must stay stopped.
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: ports[4]})
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "--config", masterPath)
		cmd.Dir = dir
		output, err := cmd.CombinedOutput()
		if err == nil || ctx.Err() != nil || !strings.Contains(string(output), "address already in use") {
			t.Fatalf("expected a slave bind failure: %v\n%s", err, output)
		}
		if pids := slaveProcessIDs(string(output)); len(pids) != 0 {
			t.Errorf("started slave processes despite an occupied endpoint: %v", pids)
		}
		if strings.Contains(string(output), "Cluster ready") {
			t.Error("cluster reported readiness despite a slave bind failure")
		}
		if err := listener.SetDeadline(time.Now().Add(100 * time.Millisecond)); err != nil {
			t.Fatal(err)
		}
		if conn, err := listener.Accept(); err == nil {
			conn.Close()
			t.Fatal("launcher connected to the existing endpoint owner")
		} else if !errors.Is(err, os.ErrDeadlineExceeded) {
			t.Fatal(err)
		}
	})
	t.Run("managed slave receives SIGTERM during startup", func(t *testing.T) {
		// geth calls account_version after locking the datadir and before starting the node.
		process := make(chan *os.Process, 1)
		signer := rpc.NewServer()
		defer signer.Stop()
		if err := signer.RegisterName("account", startupSigner(func() {
			if err := (<-process).Signal(syscall.SIGTERM); err != nil {
				t.Error(err)
			}
		})); err != nil {
			t.Fatal(err)
		}
		server := httptest.NewServer(signer)
		defer server.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(binDir, "geth"), "--config", filepath.Join(dest, configs[1].file), "--signer", server.URL)
		cmd.Dir = dir
		cmd.Env = append(cmd.Environ(), "QKC_HANDLE_EARLY_SIGTERM=1")
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		process <- cmd.Process
		if err := cmd.Wait(); err != nil {
			t.Fatalf("slave did not exit cleanly on startup SIGTERM: %v\n%s", err, &output)
		}
	})
	shutdownWhileWaiting := func(t *testing.T, sig syscall.Signal, isolatedSlave int) {
		t.Helper()
		// The master retries the relocated slave's original endpoint during startup.
		bin := t.TempDir()
		if err := os.Link(executable, filepath.Join(bin, "cluster")); err != nil {
			t.Fatal(err)
		}
		t.Setenv("QKC_TEST_GETH", filepath.Join(binDir, "geth"))
		shim := fmt.Sprintf(`#!/bin/sh
case "$2" in
  *%d.toml)
    config="$2.isolated"
    sed 's/^PrivatePort = .*/PrivatePort = %d/' "$2" > "$config" || exit 1
    shift 2
    set -- --config "$config" "$@"
    ;;
esac
exec "$QKC_TEST_GETH" "$@"
`, isolatedSlave, ports[len(ports)-1])
		if err := os.WriteFile(filepath.Join(bin, "geth"), []byte(shim), 0700); err != nil {
			t.Fatal(err)
		}
		logfile, err := os.CreateTemp(t.TempDir(), "cluster.log")
		if err != nil {
			t.Fatal(err)
		}
		defer logfile.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, filepath.Join(bin, "cluster"), "--config", masterPath)
		cmd.Dir, cmd.Stdout, cmd.Stderr = dir, logfile, logfile
		if err := cmd.Start(); err != nil {
			t.Fatal(err)
		}
		defer func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
			if t.Failed() {
				data, _ := os.ReadFile(logfile.Name())
				for _, pid := range slaveProcessIDs(string(data)) {
					signalProcess(pid, os.Kill)
				}
				t.Log(string(data))
			}
		}()
		for _, endpoint := range endpoints[1:] {
			client, err := rpc.Dial(endpoint)
			if err != nil {
				t.Fatal(err)
			}
			defer client.Close()
			var chainID hexutil.Uint64
			for client.CallContext(ctx, &chainID, "eth_chainId") != nil {
				if ctx.Err() != nil {
					t.Fatalf("slave at %s failed to start", endpoint)
				}
				time.Sleep(50 * time.Millisecond)
			}
		}
		if isolatedSlave == 100002 {
			// The master dials in order. Accepting its second dial proves that the
			// first slave is connected while the real second slave is still waiting.
			listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: ports[4]})
			if err != nil {
				t.Fatal(err)
			}
			defer listener.Close()
			deadline, _ := ctx.Deadline()
			if err := listener.SetDeadline(deadline); err != nil {
				t.Fatal(err)
			}
			conn, err := listener.Accept()
			if err != nil {
				t.Fatal(err)
			}
			defer conn.Close()
		}
		if err := cmd.Process.Signal(sig); err != nil {
			t.Fatal(err)
		}
		err = cmd.Wait()
		if sig == syscall.SIGKILL {
			var exitErr *exec.ExitError
			if !errors.As(err, &exitErr) || exitErr.Sys().(syscall.WaitStatus).Signal() != sig {
				t.Fatalf("expected launcher to be killed: %v", err)
			}
		} else if err != nil {
			t.Fatalf("stop launcher during startup: %v", err)
		}
		data, err := os.ReadFile(logfile.Name())
		if err != nil {
			t.Fatal(err)
		}
		output := string(data)
		if strings.Contains(output, "Cluster ready") {
			t.Fatal("cluster reported readiness while a slave was unavailable")
		}
		pids := slaveProcessIDs(output)
		if len(pids) != 2 {
			t.Fatalf("expected two slave processes, got %v", pids)
		}
		if sig == syscall.SIGKILL {
			// With no master connection, the slaves outlive a killed launcher.
			for i, pid := range pids {
				if err := signalProcess(pid, syscall.Signal(0)); err != nil {
					t.Fatalf("slave process %d exited with the launcher: %v", pid, err)
				}
				client, err := rpc.DialContext(ctx, endpoints[i+1])
				if err != nil {
					t.Fatal(err)
				}
				var chainID hexutil.Uint64
				err = client.CallContext(ctx, &chainID, "eth_chainId")
				client.Close()
				if err != nil || chainID != hexutil.Uint64(100001+i) {
					t.Fatalf("orphaned slave %d RPC: chain ID %d, error %v", pid, chainID, err)
				}
				if err := signalProcess(pid, syscall.SIGTERM); err != nil {
					t.Fatalf("stop orphaned slave process %d: %v", pid, err)
				}
			}
		}
		if err := waitForSlaveDatadirs(t, dir); err != nil {
			t.Fatal(err)
		}
		if sig == syscall.SIGKILL {
			return
		}
		for _, pid := range pids {
			if err := signalProcess(pid, syscall.Signal(0)); !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
				t.Errorf("slave process %d was not reaped: %v", pid, err)
			}
		}
	}
	t.Run("shutdown while waiting for a slave", func(t *testing.T) {
		shutdownWhileWaiting(t, syscall.SIGTERM, 100001)
	})
	t.Run("interrupt with one connected slave", func(t *testing.T) {
		shutdownWhileWaiting(t, syscall.SIGINT, 100002)
	})
	t.Run("launcher killed before master connects", func(t *testing.T) {
		shutdownWhileWaiting(t, syscall.SIGKILL, 100001)
		checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
			return p.Signal(syscall.SIGTERM)
		}, "--config", masterPath)
	})
}

type startupSigner func()

func (s startupSigner) Version() string {
	s()
	return "1.0"
}

func reserveClusterPorts(t *testing.T, count int) []int {
	t.Helper()
	var listeners []net.Listener
	defer func() {
		for _, l := range listeners {
			l.Close()
		}
	}()
	var ports []int
	for range count {
		l, err := net.Listen("tcp4", "127.0.0.1:0")
		if err != nil {
			t.Fatal(err)
		}
		listeners = append(listeners, l)
		ports = append(ports, l.Addr().(*net.TCPAddr).Port)
	}
	return ports
}

func checkCluster(t *testing.T, executable, dir string, endpoints []string, wantExit int, stop func(*os.Process, []int) error, flags ...string) []common.Hash {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	output, err := os.CreateTemp(t.TempDir(), "cluster-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer output.Close()
	logOutput := func() string {
		data, err := os.ReadFile(output.Name())
		if err != nil {
			t.Error(err)
		}
		return string(data)
	}
	cmd := exec.Command(executable, flags...)
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, output, output
	if err := cmd.Start(); err != nil {
		t.Fatal(err)
	}
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = cmd.Wait()
	}()
	stopRequested := false
	defer func() {
		if !stopRequested {
			if err := cmd.Process.Signal(syscall.SIGTERM); err != nil && !errors.Is(err, os.ErrProcessDone) {
				t.Error(err)
			}
		}
		select {
		case <-done:
			if got := cmd.ProcessState.ExitCode(); stopRequested && got != wantExit {
				t.Errorf("cluster exit status = %d, want %d: %v", got, wantExit, runErr)
			}
			if stopRequested && wantExit == -1 && cmd.ProcessState.Sys().(syscall.WaitStatus).Signal() != syscall.SIGKILL {
				t.Errorf("cluster did not exit on SIGKILL: %v", runErr)
			}
		case <-time.After(15 * time.Second):
			t.Error("cluster did not finish shutdown")
			cmd.Process.Kill()
			<-done
		}
		logs := logOutput()
		pids := slaveProcessIDs(logs)
		if stopRequested && wantExit == -1 {
			// Once the launcher dies, the OS takes over reaping its children.
			// Data directory locks become available even if the PIDs linger.
			if err := waitForSlaveDatadirs(t, dir); err != nil {
				t.Error(err)
				for _, pid := range pids {
					signalProcess(pid, os.Kill)
				}
			}
		} else {
			for _, pid := range pids {
				if err := signalProcess(pid, syscall.Signal(0)); !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
					t.Errorf("slave process %d was not reaped: %v", pid, err)
					if err == nil {
						signalProcess(pid, os.Kill)
					}
				}
			}
		}
		if t.Failed() {
			t.Log(logs)
		}
	}()

	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for !strings.Contains(logOutput(), "Cluster ready") {
		select {
		case <-done:
			t.Fatalf("cluster exited before readiness: %v", runErr)
		case <-ctx.Done():
			t.Fatal("cluster did not become ready:", ctx.Err())
		case <-tick.C:
		}
	}
	pids := slaveProcessIDs(logOutput())
	if len(pids) != 2 || pids[0] == pids[1] {
		t.Fatalf("expected two distinct slave processes, got %v", pids)
	}
	for _, pid := range pids {
		if group, err := syscall.Getpgid(pid); err != nil || group == cmd.Process.Pid {
			t.Fatalf("slave %d process group = %d, launcher group = %d: %v", pid, group, cmd.Process.Pid, err)
		}
		if pid == cmd.Process.Pid {
			t.Fatalf("slave process has the master PID %d", pid)
		}
		if err := signalProcess(pid, syscall.Signal(0)); err != nil {
			t.Fatalf("slave process %d is unavailable: %v", pid, err)
		}
	}

	call := func(endpoint, method string, result any, args ...any) {
		t.Helper()
		client, err := rpc.DialContext(ctx, endpoint)
		if err != nil {
			t.Fatal(err)
		}
		defer client.Close()
		if err := client.CallContext(ctx, result, method, args...); err != nil {
			t.Fatalf("%s at %s: %v", method, endpoint, err)
		}
	}

	var version string
	call(endpoints[0], "web3_clientVersion", &version)
	if version == "" {
		t.Fatal("master returned an empty client version")
	}
	var rootHeader struct{ Hash common.Hash }
	call(endpoints[0], "root_getHeaderByNumber", &rootHeader, "0x0")
	if rootHeader.Hash == (common.Hash{}) {
		t.Fatal("master returned an empty root genesis header")
	}
	var shardHashes []common.Hash
	for i, endpoint := range endpoints[1:] {
		var network string
		call(endpoint, "net_version", &network)
		if network != "2" {
			t.Fatalf("slave network = %q, want the configured network 2", network)
		}
		var chainID hexutil.Uint64
		call(endpoint, "eth_chainId", &chainID)
		if want := hexutil.Uint64(100001 + i); chainID != want {
			t.Fatalf("slave at %s has chain ID %d, want %d", endpoint, chainID, want)
		}
		var genesis struct{ Hash common.Hash }
		call(endpoint, "eth_getBlockByNumber", &genesis, "0x0", false)
		shardHashes = append(shardHashes, genesis.Hash)
		// The slave rejects work until it has received its root checkpoint.
		var work struct{ SealHash common.Hash }
		call(endpoint, "qkc_getWork", &work, common.Address{19: byte(i + 1)})
		if work.SealHash == (common.Hash{}) {
			t.Fatalf("slave %d returned empty mining work", chainID)
		}
	}
	if err := stop(cmd.Process, pids); err != nil {
		t.Fatal(err)
	}
	stopRequested = true
	return shardHashes
}

func waitForSlaveDatadirs(t *testing.T, dir string) error {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	tick := time.NewTicker(50 * time.Millisecond)
	defer tick.Stop()
	for _, slave := range []string{"shard-100001", "shard-100002"} {
		cfg := &node.Config{Name: "geth", DataDir: filepath.Join(dir, "qkc-data", "devnet", slave)}
		for {
			stack, err := node.New(cfg)
			if err == nil {
				if err := stack.Close(); err != nil {
					return err
				}
				break
			}
			if !errors.Is(err, node.ErrDatadirUsed) {
				return fmt.Errorf("open %s datadir: %w", slave, err)
			}
			select {
			case <-ctx.Done():
				return fmt.Errorf("%s did not release its datadir: %w", slave, ctx.Err())
			case <-tick.C:
			}
		}
	}
	return nil
}

// After shutdown, compare the persisted R0 headers with each slave's RPC response.
func checkStoredGenesis(t *testing.T, dir, masterPath string, shardHashes []common.Hash) common.Hash {
	t.Helper()
	cfg, err := config.LoadMaster(masterPath)
	if err != nil {
		t.Fatal(err)
	}
	cfg.Node.DataDir = filepath.Join(dir, cfg.Node.DataDir)
	stack, err := node.New(&cfg.Node)
	if err != nil {
		t.Fatal(err)
	}
	defer stack.Close()
	db, err := stack.OpenDatabaseWithOptions("rootchaindata", node.DatabaseOptions{ReadOnly: true})
	if err != nil {
		t.Fatal(err)
	}
	defer db.Close()
	hash := rawdb.ReadRootCanonicalHash(db, 0)
	genesis := rawdb.ReadRootBlock(db, hash)
	if genesis == nil || genesis.Hash() != hash || genesis.Number() != 0 {
		t.Fatalf("invalid canonical R0 at %s", hash)
	}
	headers := genesis.ShardBlockHeaders()
	if len(headers) != len(shardHashes) {
		t.Fatalf("R0 contains %d shard headers, want %d", len(headers), len(shardHashes))
	}
	for i, header := range headers {
		if got := header.Hash(); got != shardHashes[i] {
			t.Fatalf("R0 shard header %d has hash %s, want %s", i, got, shardHashes[i])
		}
	}
	return hash
}

func slaveProcessIDs(logs string) []int {
	var pids []int
	for line := range strings.SplitSeq(logs, "\n") {
		if !strings.Contains(line, "Started slave process") {
			continue
		}
		for _, field := range strings.Fields(line) {
			if value, ok := strings.CutPrefix(field, "pid="); ok {
				if pid, err := strconv.Atoi(strings.ReplaceAll(value, ",", "")); err == nil && pid > 0 {
					pids = append(pids, pid)
				}
			}
		}
	}
	return pids
}

func signalProcess(pid int, signal os.Signal) error {
	process, err := os.FindProcess(pid)
	if err != nil {
		return err
	}
	defer process.Release()
	return process.Signal(signal)
}
