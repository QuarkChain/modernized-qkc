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
	"math/big"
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

func TestDevAccounts(t *testing.T) {
	t.Chdir("../..")
	cfg, err := config.LoadMaster("qkc/config/dev/master.toml")
	if err != nil {
		t.Fatal(err)
	}
	var out strings.Builder
	app := newApp()
	app.Writer = &out
	if err := app.Run([]string{"cluster", "dev-accounts"}); err != nil {
		t.Fatal(err)
	}
	if got, want := out.String(), devAccounts(cfg.Slaves); got != want {
		t.Fatalf("cluster dev-accounts printed:\n%s\nwant:\n%s", got, want)
	}

	// Distinguish the shards and check that a single base unit is preserved.
	addr := common.HexToAddress("0x71562b71999873DB5b286dF957af199Ec94617F7")
	cfg.Slaves[1].Genesis.Alloc[addr] = types.Account{Balance: big.NewInt(1)}
	const want = `
Available Accounts
==================

Shard 110001 (genesis)
(0) 0x71562b71999873DB5b286dF957af199Ec94617F7 (1000000.000000000000000000 QKC)
(1) 0x2B5AD5c4795c026514f8317c7a215E218DcCD6cF (1000000.000000000000000000 QKC)

Shard 110002 (genesis)
(0) 0x71562b71999873DB5b286dF957af199Ec94617F7 (0.000000000000000001 QKC)
(1) 0x2B5AD5c4795c026514f8317c7a215E218DcCD6cF (1000000.000000000000000000 QKC)

Private Keys
==================

(0) 0xb71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291
(1) 0x0000000000000000000000000000000000000000000000000000000000000002

`
	if got := devAccounts(cfg.Slaves); got != want {
		t.Fatalf("unexpected dev accounts:\n%s\nwant:\n%s", got, want)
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
	type nodeConfig struct {
		file, ipc            string
		privatePort, rpcPort int
	}
	configs := []nodeConfig{
		{"master.toml", "qkc-master.ipc", 18491, 18391},
		{"slave-110001.toml", "qkc-shard-110001.ipc", 38000, 18545},
		{"slave-110002.toml", "qkc-shard-110002.ipc", 38001, 18546},
	}
	ports := reserveClusterPorts(t, 2*len(configs)+1)
	endpoints := make([]string, len(configs))
	for i := range configs {
		endpoints[i] = fmt.Sprintf("http://127.0.0.1:%d", ports[2*i+1])
	}
	shortIntervals := strings.NewReplacer("SimulatedBlockTime = 10", "SimulatedBlockTime = 2", "SimulatedBlockTime = 3", "SimulatedBlockTime = 1")
	for _, preset := range []string{"devnet", "dev"} {
		path := filepath.Join("qkc", "config", preset)
		dest := filepath.Join(dir, path)
		if err := os.MkdirAll(dest, 0700); err != nil {
			t.Fatal(err)
		}
		for i, cfg := range configs {
			original, err := os.ReadFile(filepath.Join("..", "..", path, cfg.file))
			if err != nil {
				t.Fatal(err)
			}
			replacer := strings.NewReplacer(
				fmt.Sprintf("PrivatePort = %d", cfg.privatePort), fmt.Sprintf("PrivatePort = %d", ports[2*i]),
				fmt.Sprintf("HTTPPort = %d", cfg.rpcPort), fmt.Sprintf("HTTPPort = %d", ports[2*i+1]),
				fmt.Sprintf("IPCPath = %q", cfg.ipc), "IPCPath = \"\"",
			)
			contents := replacer.Replace(string(original))
			if preset == "devnet" {
				contents = strings.Replace(contents, "ListenAddr = \":30303\"", "ListenAddr = \"\"\nNoDial = true", 1)
			} else {
				contents = strings.Replace(contents, "HTTPModules = [", "HTTPModules = [\"admin\", ", 1)
				contents = shortIntervals.Replace(contents)
			}
			if err := os.WriteFile(filepath.Join(dest, cfg.file), []byte(contents), 0600); err != nil {
				t.Fatal(err)
			}
		}
	}
	masterPath := filepath.Join(dir, configDir, "master.toml")
	t.Run("dev", func(t *testing.T) {
		stop := func(p *os.Process, _ []int) error { return p.Signal(syscall.SIGTERM) }
		checkCluster(t, executable, dir, endpoints, 0, stop, "--dev")

		devConfigDir := filepath.Join("qkc", "config", "dev")
		for _, cfg := range configs {
			path := filepath.Join(dir, devConfigDir, cfg.file)
			contents, err := os.ReadFile(path)
			if err != nil {
				t.Fatal(err)
			}
			dataDir := filepath.Join("qkc-data", "dev", strings.TrimSuffix(cfg.file, ".toml"))
			updated := strings.Replace(string(contents), `DataDir = ""`, fmt.Sprintf("DataDir = %q", dataDir), 1)
			if err := os.WriteFile(path, []byte(updated), 0600); err != nil {
				t.Fatal(err)
			}
		}
		devMasterPath := filepath.Join(devConfigDir, "master.toml")
		checkCluster(t, executable, dir, endpoints, 0, func(p *os.Process, _ []int) error {
			waitForDevConfirmations(t, endpoints[0])
			return p.Signal(syscall.SIGTERM)
		}, "--config", devMasterPath)
		omitRootGenesis(t, filepath.Join(dir, devMasterPath))
		checkCluster(t, executable, dir, endpoints, 0, stop, "--config", devMasterPath)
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
		for i, node := range []string{"slave-110001", "slave-110002"} {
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
		if isolatedSlave == 110002 {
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
			if rpcConn, err := net.Dial("tcp4", strings.TrimPrefix(endpoints[0], "http://")); err == nil {
				rpcConn.Close()
				t.Fatal("master HTTP RPC opened while the second slave was unavailable")
			} else if !errors.Is(err, syscall.ECONNREFUSED) {
				t.Fatal(err)
			}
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
				if err != nil || chainID != hexutil.Uint64(110001+i) {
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
		shutdownWhileWaiting(t, syscall.SIGTERM, 110001)
	})
	t.Run("interrupt with one connected slave", func(t *testing.T) {
		shutdownWhileWaiting(t, syscall.SIGINT, 110002)
	})
	t.Run("launcher killed before master connects", func(t *testing.T) {
		shutdownWhileWaiting(t, syscall.SIGKILL, 110001)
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
		lines := strings.Split(logOutput(), "\n")
		for i, name := range []string{"ROOT", "110001", "110002"} {
			endpoint := endpoints[i]
			if !slices.ContainsFunc(lines, func(line string) bool {
				return strings.Contains(line, "] ["+name+"] HTTP server started") &&
					strings.Contains(line, "endpoint="+strings.TrimPrefix(endpoint, "http://")+" ")
			}) {
				t.Errorf("missing HTTP startup log labeled [%s] for %s", name, endpoint)
			}
			var info p2p.NodeInfo
			call(endpoint, "admin_nodeInfo", &info)
			if info.ListenAddr != "" || info.Ports.Listener != 0 || info.Ports.Discovery != 0 {
				t.Fatalf("dev node %s has an external P2P endpoint: listen %q, ports %+v", endpoint, info.ListenAddr, info.Ports)
			}
			var got string
			call(endpoint, "admin_datadir", &got)
			if got != "" {
				t.Fatalf("%s data directory = %q, want in-memory storage", name, got)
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
		if network != "110000" {
			t.Fatalf("slave network = %q, want the configured network 110000", network)
		}
		var chainID hexutil.Uint64
		call(endpoint, "eth_chainId", &chainID)
		if want := hexutil.Uint64(110001 + i); chainID != want {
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
	for height := uint64(1); !confirmed["110001"] || !confirmed["110002"]; {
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
	for _, slave := range []string{"shard-110001", "shard-110002"} {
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
