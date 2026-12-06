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
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/internal/reexec"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/rawdb"
	"github.com/ethereum/go-ethereum/rpc"
)

func init() {
	reexec.Register("cluster-test-watchdog", func() {
		// The watchdog leads the cluster's process group. Keep it alive when
		// the test sends Ctrl-C to that group.
		signal.Ignore(os.Interrupt)
		_, _ = os.Stdout.Write([]byte{1})
		_, _ = io.Copy(io.Discard, os.Stdin)
		// EOF means the test finished or died. Kill any remaining processes,
		// including this watchdog, while the group still belongs to us.
		_ = syscall.Kill(-os.Getpid(), syscall.SIGKILL)
	})
	reexec.Register("cluster-test-launcher", func() {
		// The group is joined before this check. If the test died while this
		// process was being started, the watchdog may have already signaled it.
		if strconv.Itoa(os.Getppid()) != os.Args[1] {
			os.Exit(1)
		}
		if err := syscall.Exec(os.Args[2], os.Args[2:], os.Environ()); err != nil {
			fmt.Fprintln(os.Stderr, err)
			os.Exit(1)
		}
	})
}

func TestMain(m *testing.M) {
	if !reexec.Init() {
		os.Exit(m.Run())
	}
}

// startTestCluster starts cmd in a group that is cleaned up even if the test
// process dies before its defers can run. Call the returned function to close
// the lifetime pipe and wait for the watchdog.
func startTestCluster(t *testing.T, cmd *exec.Cmd) func() {
	t.Helper()
	readEnd, writeEnd, err := os.Pipe()
	if err != nil {
		t.Fatal(err)
	}
	defer readEnd.Close()
	watchdog := exec.Command(reexec.Self())
	watchdog.Args[0] = "cluster-test-watchdog"
	watchdog.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	watchdog.Stdin = readEnd
	ready, err := watchdog.StdoutPipe()
	if err != nil {
		writeEnd.Close()
		t.Fatal(err)
	}
	if err := watchdog.Start(); err != nil {
		writeEnd.Close()
		t.Fatal(err)
	}
	stop := func() {
		writeEnd.Close()
		_ = watchdog.Wait()
	}
	var ack [1]byte
	if _, err := io.ReadFull(ready, ack[:]); err != nil {
		stop()
		t.Fatalf("start cluster watchdog: %v", err)
	}
	group := watchdog.Process.Pid
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: group}
	cmd.Args = append([]string{"cluster-test-launcher", strconv.Itoa(os.Getpid()), cmd.Path}, cmd.Args[1:]...)
	cmd.Path = reexec.Self()
	if cmd.Cancel != nil {
		cmd.Cancel = func() error {
			return syscall.Kill(-group, syscall.SIGKILL)
		}
	}
	if err := cmd.Start(); err != nil {
		stop()
		t.Fatal(err)
	}
	return stop
}

func TestClusterRejectsEmptyDataDir(t *testing.T) {
	t.Chdir(t.TempDir())
	t.Setenv("QKC_TEST_DATADIR", "")
	for _, args := range [][]string{{"--datadir", ""}, {"--datadir="}, {"--datadir", "${QKC_TEST_DATADIR}"}} {
		err := newApp().Run(append([]string{"cluster", "--dev"}, args...))
		if err == nil || !strings.Contains(err.Error(), "--datadir must not be empty") {
			t.Fatalf("cluster --dev %q: got %v", args, err)
		}
	}
	if entries, err := os.ReadDir("."); err != nil || len(entries) != 0 {
		t.Fatalf("empty --datadir left %v in the working directory: %v", entries, err)
	}
}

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
	devDir := t.TempDir()
	configDir := filepath.Join("qkc", "config", "devnet")
	dest := filepath.Join(dir, configDir)
	devDest := filepath.Join(devDir, configDir)
	for _, path := range []string{dest, devDest} {
		if err := os.MkdirAll(path, 0700); err != nil {
			t.Fatal(err)
		}
	}
	devSettings := strings.NewReplacer(
		"ListenAddr = \"\"", "ListenAddr = \"127.0.0.1:0\"",
		"NoDial = true", "NoDial = false",
		"MaxPeers = 0", "MaxPeers = 8",
		"NoDiscovery = true", "NoDiscovery = false",
		"HTTPModules = [", "HTTPModules = [\"admin\", ",
	)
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
		contents := replacer.Replace(string(original))
		if err := os.WriteFile(filepath.Join(dest, cfg.file), []byte(contents), 0600); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(devDest, cfg.file), []byte(devSettings.Replace(contents)), 0600); err != nil {
			t.Fatal(err)
		}
		endpoints[i] = fmt.Sprintf("http://127.0.0.1:%d", ports[2*i+1])
	}
	masterPath := filepath.Join(dest, "master.toml")
	t.Run("dev", func(t *testing.T) {
		stop := func(p *os.Process, _ []int) error { return p.Signal(syscall.SIGTERM) }
		first := checkCluster(t, executable, devDir, endpoints, 0, stop, "--dev")
		// Fresh in-memory databases accept a different genesis on the next run.
		for _, cfg := range configs {
			file := filepath.Join(devDest, cfg.file)
			data, err := os.ReadFile(file)
			if err != nil {
				t.Fatal(err)
			}
			data = bytes.Replace(data, []byte("Timestamp = 0"), []byte("Timestamp = 1"), 1)
			if err := os.WriteFile(file, data, 0600); err != nil {
				t.Fatal(err)
			}
		}
		for i, h := range checkCluster(t, executable, devDir, endpoints, 0, stop, "--dev") {
			if h == first[i] {
				t.Fatalf("in-memory shard %d retained genesis %s", 100001+i, h)
			}
		}
		saved := filepath.Join(devDir, "saved")
		shards := checkCluster(t, executable, devDir, endpoints, 0, func(p *os.Process, _ []int) error {
			waitForDevConfirmations(t, endpoints[0])
			return p.Signal(syscall.SIGTERM)
		}, "--dev", "--datadir", "saved")
		omitRootGenesis(t, filepath.Join(devDest, "master.toml"))
		// Start inside the saved directory so --datadir . reopens the same databases.
		if err := os.Symlink(filepath.Join(devDir, "qkc"), filepath.Join(saved, "qkc")); err != nil {
			t.Fatal(err)
		}
		if got := checkCluster(t, executable, saved, endpoints, 0, stop, "--dev", "--datadir", "."); !slices.Equal(got, shards) {
			t.Fatalf("restored shard genesis hashes %v, want %v", got, shards)
		}
		for _, db := range []string{"root/qkc-master/rootchaindata", "shard-100001/geth/chaindata", "shard-100002/geth/chaindata"} {
			if _, err := os.Stat(filepath.Join(saved, db)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := os.Stat(filepath.Join(devDir, "qkc-data")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("dev used the TOML data directory: stat error %v", err)
		}
	})
	shardHashes := checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
		group, err := syscall.Getpgid(p.Pid)
		if err != nil {
			return err
		}
		return syscall.Kill(-group, syscall.SIGINT) // Terminal Ctrl-C targets the foreground group.
	}, "--config", filepath.Join(configDir, "master.toml"))
	genesis := checkStoredGenesis(t, dir, masterPath, shardHashes)
	omitRootGenesis(t, masterPath)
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
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		defer startTestCluster(t, cmd)()
		if err := cmd.Wait(); err == nil || ctx.Err() != nil || !strings.Contains(output.String(), "address already in use") {
			t.Fatalf("expected a slave bind failure: %v\n%s", err, &output)
		}
		if pids := slaveProcessIDs(output.String()); len(pids) != 0 {
			t.Errorf("started slave processes despite an occupied endpoint: %v", pids)
		}
		if strings.Contains(output.String(), "Cluster ready") {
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
	t.Run("occupied slave HTTP endpoint", func(t *testing.T) {
		// The HTTP bind fails in geth, after the launcher's private endpoint checks.
		listener, err := net.ListenTCP("tcp4", &net.TCPAddr{IP: net.IPv4(127, 0, 0, 1), Port: ports[5]})
		if err != nil {
			t.Fatal(err)
		}
		defer listener.Close()
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		defer cancel()
		cmd := exec.CommandContext(ctx, executable, "--config", masterPath)
		cmd.Dir = dir
		var output bytes.Buffer
		cmd.Stdout, cmd.Stderr = &output, &output
		defer startTestCluster(t, cmd)()
		var exitErr *exec.ExitError
		if err := cmd.Wait(); !errors.As(err, &exitErr) || exitErr.ExitCode() != 1 || ctx.Err() != nil {
			t.Fatalf("expected launcher to exit on slave startup failure: %v\n%s", err, &output)
		}
		logs := output.String()
		pids := slaveProcessIDs(logs)
		if len(pids) != 2 || !strings.Contains(logs, "address already in use") ||
			!strings.Contains(logs, fmt.Sprintf("slave process %d: exit status 1", pids[1])) {
			t.Fatalf("expected the launcher to report the second slave's failure:\n%s", logs)
		}
		for _, pid := range pids {
			if err := signalProcess(pid, syscall.Signal(0)); !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
				t.Errorf("slave process %d was not reaped: %v", pid, err)
			}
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
		defer startTestCluster(t, cmd)()
		defer func() {
			if cmd.ProcessState == nil {
				cmd.Process.Kill()
				cmd.Wait()
			}
			if t.Failed() {
				data, _ := os.ReadFile(logfile.Name())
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
	cmd.Dir, cmd.Stdout, cmd.Stderr = dir, output, output
	defer startTestCluster(t, cmd)()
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
			}
		} else {
			for _, pid := range pids {
				if err := signalProcess(pid, syscall.Signal(0)); !errors.Is(err, os.ErrProcessDone) && !errors.Is(err, syscall.ESRCH) {
					t.Errorf("slave process %d was not reaped: %v", pid, err)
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

	if slices.Contains(flags, "--dev") {
		for _, endpoint := range endpoints {
			var info p2p.NodeInfo
			call(endpoint, "admin_nodeInfo", &info)
			if info.ListenAddr != "" || info.Ports.Listener != 0 || info.Ports.Discovery != 0 {
				t.Fatalf("dev node %s has an external P2P endpoint: listen %q, ports %+v", endpoint, info.ListenAddr, info.Ports)
			}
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

func omitRootGenesis(t *testing.T, masterPath string) {
	t.Helper()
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
}

// Walk canonical roots until they confirm a mined block from each devnet shard.
func waitForDevConfirmations(t *testing.T, endpoint string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	defer cancel()
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	tick := time.NewTicker(250 * time.Millisecond)
	defer tick.Stop()
	confirmed := make(map[string]bool)
	for height := uint64(1); !confirmed["100001"] || !confirmed["100002"]; {
		var block *struct{ ShardBlockHeaders []*types.Header }
		if err := client.CallContext(ctx, &block, "root_getBlockByNumber", hexutil.EncodeUint64(height)); err != nil {
			t.Fatal(err)
		}
		if block == nil {
			select {
			case <-ctx.Done():
				t.Fatalf("waiting for root #%d, confirmed shards %v: %v", height, confirmed, ctx.Err())
			case <-tick.C:
			}
			continue
		}
		for _, h := range block.ShardBlockHeaders {
			extra, err := h.QKCExtra()
			if err != nil {
				t.Fatal(err)
			}
			if h.Number.Sign() > 0 {
				confirmed[extra.ChainID.String()] = true
			}
		}
		height++
	}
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
