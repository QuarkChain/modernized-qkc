// Copyright 2026 The quarkchain Authors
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

//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/internal/flags"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/urfave/cli/v2"
	"golang.org/x/sync/errgroup"
)

func main() {
	log.SetDefault(log.NewLogger(log.NewTerminalHandlerWithLevel(os.Stderr, log.LevelInfo, false)))
	if err := newApp().Run(os.Args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newApp() *cli.App {
	app := flags.NewApp("Start a local QuarkChain root node and its shards")
	app.Name = "cluster"
	app.Flags = []cli.Flag{
		&cli.PathFlag{Name: "config", Usage: "Root TOML configuration file"},
	}
	app.Action = func(ctx *cli.Context) error {
		path := ctx.Path("config")
		if ctx.NArg() != 0 || path == "" {
			return errors.New("specify --config <root.toml>")
		}
		cfg, err := config.LoadRoot(path)
		if err != nil {
			return fmt.Errorf("load cluster config: %w", err)
		}
		return runCluster(ctx.Context, cfg)
	}
	return app
}

const shutdownGracePeriod = 10 * time.Second

func runCluster(parent context.Context, cfg *config.RootConfig) error {
	rootCtx, stopRoot := context.WithCancel(parent)
	defer stopRoot()
	// Keep shard processes alive while the root closes its shard connections.
	killCtx, killShards := context.WithCancel(context.Background())
	defer killShards()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)

	done := make(chan error, 1)
	go func() { done <- runNodes(rootCtx, killCtx, cfg) }()
	select {
	case err := <-done:
		return err
	case <-signals:
	}
	grace := time.NewTimer(shutdownGracePeriod)
	defer grace.Stop()
	// Stop the root first; runNodes then asks the shards to exit.
	stopRoot()
	log.Info("Shutting down cluster", "grace", shutdownGracePeriod)
	select {
	case err := <-done:
		return err
	case <-grace.C:
	}
	// Discard the signal, if any, buffered during the grace period.
	select {
	case <-signals:
	default:
	}
	log.Warn("Shutdown grace period expired; interrupt again to force remaining shards to exit")
	select {
	case err := <-done:
		return err
	case <-signals:
		// Force the remaining shard processes to exit, then wait for cleanup.
		killShards()
		return <-done
	}
}

func runNodes(parent, killCtx context.Context, cfg *config.RootConfig) error {
	lifetime, stop := context.WithCancel(parent)
	children, ctx := errgroup.WithContext(lifetime)
	processes, err := startShards(ctx, killCtx, cfg.Shards, children)
	if err == nil && ctx.Err() == nil {
		err = runRoot(ctx, cfg)
	}
	// The root has finished closing its shard connections.
	// Mark shutdown before signaling shards so their exits are not treated as unexpected.
	stop()
	// Connected shards may already be shutting down after losing the root.
	// Signal all started shards, including those that never connected.
	for _, p := range processes {
		if sigErr := p.Signal(syscall.SIGTERM); sigErr != nil && !errors.Is(sigErr, os.ErrProcessDone) {
			err = errors.Join(err, fmt.Errorf("stop shard process %d: %w", p.Pid, sigErr))
		}
	}
	childErr := children.Wait()
	if err != nil {
		return err
	}
	return childErr
}

// startShards returns every process it started, even if a later shard fails to start.
func startShards(ctx, killCtx context.Context, shards []config.ShardConfig, children *errgroup.Group) ([]*os.Process, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate cluster executable: %w", err)
	}
	geth, err := exec.LookPath(filepath.Join(filepath.Dir(executable), "geth"))
	if err != nil {
		return nil, fmt.Errorf("locate geth alongside cluster (run make cluster): %w", err)
	}
	if err := checkShardEndpoints(ctx, shards); err != nil && ctx.Err() == nil {
		return nil, err
	}
	// geth applies GETH_* flags after loading TOML. Each shard must use the
	// deployment that LoadRoot validated, including its network and data dir.
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(strings.ToUpper(key), "GETH_")
	})
	env = append(env, "QKC_EXIT_ON_STDIN_CLOSE=1")
	var processes []*os.Process
	for _, shard := range shards {
		if ctx.Err() != nil {
			break
		}
		id := shard.Slave.ChainID.String()
		child := exec.CommandContext(killCtx, geth, "--config", shard.Path)
		// Keep terminal interrupts in the launcher so it can stop the root first.
		child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		child.Env, child.Stdout, child.Stderr = env, os.Stdout, os.Stderr
		// Wait keeps the writer open until geth exits. Earlier EOF means the launcher died.
		if _, err := child.StdinPipe(); err != nil {
			return processes, fmt.Errorf("open stdin for shard %s: %w", id, err)
		}
		if err := child.Start(); err != nil {
			return processes, fmt.Errorf("start shard %s: %w", id, err)
		}
		processes = append(processes, child.Process)
		log.Info("Started shard process", "chain", id, "pid", child.Process.Pid)
		children.Go(func() error {
			if err := child.Wait(); err != nil {
				// During startup SIGTERM can arrive before geth installs its handler.
				var exitErr *exec.ExitError
				if ctx.Err() != nil && errors.As(err, &exitErr) && exitErr.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM {
					return nil
				}
				return fmt.Errorf("shard %s: %w", id, err)
			}
			if ctx.Err() == nil {
				return fmt.Errorf("shard %s stopped unexpectedly", id)
			}
			return nil
		})
	}
	return processes, nil
}

// checkShardEndpoints holds all private addresses until the last bind is checked.
// Dialing an existing shard here would make it treat the launcher as its master.
func checkShardEndpoints(ctx context.Context, shards []config.ShardConfig) error {
	var lc net.ListenConfig
	for _, shard := range shards {
		addr := net.JoinHostPort(shard.Slave.Host, strconv.Itoa(int(shard.Slave.Port)))
		listener, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("check shard %s private endpoint: %w", shard.Slave.ChainID, err)
		}
		defer listener.Close()
	}
	return nil
}

func runRoot(ctx context.Context, cfg *config.RootConfig) (err error) {
	stack, err := node.New(&cfg.Node)
	if err != nil {
		return fmt.Errorf("create root node: %w", err)
	}
	defer func() {
		if closeErr := stack.Close(); closeErr != nil && !errors.Is(closeErr, node.ErrNodeStopped) {
			err = errors.Join(err, closeErr)
		}
	}()
	backend, err := master.New(stack, cfg, node.DatabaseOptions{})
	if err != nil {
		return fmt.Errorf("create root backend: %w", err)
	}
	if err := stack.Start(); err != nil {
		return fmt.Errorf("start root: %w", err)
	}
	if err := backend.WaitReady(ctx); err != nil {
		if err == context.Canceled && ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("initialize root: %w", err)
	}
	if ctx.Err() != nil {
		return nil
	}
	log.Info("Cluster ready")
	stopped := make(chan struct{})
	go func() {
		stack.Wait()
		close(stopped)
	}()
	select {
	case <-ctx.Done():
		return nil
	case <-stopped:
		return errors.New("root node stopped unexpectedly")
	}
}
