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

package test

import (
	"context"
	"fmt"
	"io"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"

	"github.com/ethereum/go-ethereum/internal/reexec"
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

// Start starts cmd in a group that is cleaned up even if the test
// process dies before its defers can run. Call the returned function to close
// the lifetime pipe and wait for the watchdog.
func Start(t *testing.T, cmd *exec.Cmd) func() {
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
	// Wait for the watchdog to lead its process group before the launcher joins.
	var ack [1]byte
	if _, err := io.ReadFull(ready, ack[:]); err != nil {
		stop()
		t.Fatalf("start cluster watchdog: %v", err)
	}
	group := watchdog.Process.Pid
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true, Pgid: group}
	cmd.Args = append([]string{"cluster-test-launcher", strconv.Itoa(os.Getpid()), cmd.Path}, cmd.Args[1:]...)
	cmd.Path = reexec.Self()
	// Context cancellation must terminate the group, including shard processes.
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

// Build builds cluster and geth into binDir and returns the cluster path.
func Build(ctx context.Context, repoRoot, binDir string, tags ...string) (string, error) {
	args := []string{"build", "-o", binDir + string(os.PathSeparator)}
	if len(tags) > 0 {
		args = append(args, "-tags", strings.Join(tags, ","))
	}
	build := exec.CommandContext(ctx, "go", append(args, "./cmd/cluster", "./cmd/geth")...)
	build.Dir = repoRoot
	if output, err := build.CombinedOutput(); err != nil {
		return "", fmt.Errorf("build cluster and geth: %w\n%s", err, output)
	}
	return filepath.Join(binDir, "cluster"), nil
}

// ReservePorts finds distinct loopback TCP ports and releases them before returning.
func ReservePorts(t *testing.T, count int) []int {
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
