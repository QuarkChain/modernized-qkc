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
	app := flags.NewApp("Start a local QuarkChain master node and its slaves")
	app.Name = "cluster"
	app.Flags = []cli.Flag{
		&cli.PathFlag{Name: "config", Usage: "Master TOML configuration file"},
	}
	app.Action = func(ctx *cli.Context) error {
		path := ctx.Path("config")
		if ctx.NArg() != 0 || path == "" {
			return errors.New("specify --config <master.toml>")
		}
		cfg, err := config.LoadMaster(path)
		if err != nil {
			return fmt.Errorf("load cluster config: %w", err)
		}
		return runCluster(ctx.Context, cfg)
	}
	return app
}

const shutdownGracePeriod = 10 * time.Second

func runCluster(parent context.Context, cfg *config.MasterConfig) error {
	masterCtx, stopMaster := context.WithCancel(parent)
	defer stopMaster()
	// Keep slave processes alive while the master closes its slave connections.
	killCtx, killSlaves := context.WithCancel(context.Background())
	defer killSlaves()
	signals := make(chan os.Signal, 1)
	signal.Notify(signals, os.Interrupt, syscall.SIGTERM)
	defer signal.Stop(signals)

	done := make(chan error, 1)
	go func() { done <- runNodes(masterCtx, killCtx, cfg) }()
	select {
	case err := <-done:
		return err
	case <-signals:
	}
	grace := time.NewTimer(shutdownGracePeriod)
	defer grace.Stop()
	// Stop the master first; runNodes then asks the slaves to exit.
	stopMaster()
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
	log.Warn("Shutdown grace period expired; interrupt again to force remaining slaves to exit")
	select {
	case err := <-done:
		return err
	case <-signals:
		// Force the remaining slave processes to exit, then wait for cleanup.
		killSlaves()
		return <-done
	}
}

func runNodes(parent, killCtx context.Context, cfg *config.MasterConfig) error {
	lifetime, stop := context.WithCancel(parent)
	children, ctx := errgroup.WithContext(lifetime)
	processes, err := startSlaves(ctx, killCtx, cfg.Slaves, children)
	if err == nil && ctx.Err() == nil {
		err = runMaster(ctx, cfg)
	}
	// The master has finished closing its slave connections.
	// Mark shutdown before signaling slaves so their exits are not treated as unexpected.
	stop()
	// Connected slaves may already be shutting down after losing the master.
	// Signal all started slaves, including those that never connected.
	for _, p := range processes {
		if sigErr := p.Signal(syscall.SIGTERM); sigErr != nil && !errors.Is(sigErr, os.ErrProcessDone) {
			err = errors.Join(err, fmt.Errorf("stop slave process %d: %w", p.Pid, sigErr))
		}
	}
	childErr := children.Wait()
	if err != nil {
		return err
	}
	return childErr
}

// startSlaves returns every process it started, even if a later slave fails to start.
func startSlaves(ctx, killCtx context.Context, slaves []config.SlaveConfig, children *errgroup.Group) ([]*os.Process, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate cluster executable: %w", err)
	}
	geth, err := exec.LookPath(filepath.Join(filepath.Dir(executable), "geth"))
	if err != nil {
		return nil, fmt.Errorf("locate geth alongside cluster (run make cluster): %w", err)
	}
	if err := checkSlaveEndpoints(ctx, slaves); err != nil && ctx.Err() == nil {
		return nil, err
	}
	// geth applies GETH_* flags after loading TOML. Each slave must use the
	// deployment that LoadMaster validated, including its network and data dir.
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(strings.ToUpper(key), "GETH_")
	})
	env = append(env, "QKC_HANDLE_EARLY_SIGTERM=1")
	var processes []*os.Process
	for _, slave := range slaves {
		if ctx.Err() != nil {
			break
		}
		id := slave.Info.ChainID.String()
		child := exec.CommandContext(killCtx, geth, "--config", slave.Path)
		// Keep terminal interrupts in the launcher so it can stop the master first.
		child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		child.Env, child.Stdout, child.Stderr = env, os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			return processes, fmt.Errorf("start slave %s: %w", id, err)
		}
		processes = append(processes, child.Process)
		log.Info("Started slave process", "chain", id, "pid", child.Process.Pid)
		children.Go(func() error {
			if err := child.Wait(); err != nil {
				// During startup SIGTERM can arrive before geth installs its handler.
				var exitErr *exec.ExitError
				if ctx.Err() != nil && errors.As(err, &exitErr) && exitErr.Sys().(syscall.WaitStatus).Signal() == syscall.SIGTERM {
					return nil
				}
				return fmt.Errorf("slave %s: %w", id, err)
			}
			if ctx.Err() == nil {
				return fmt.Errorf("slave %s stopped unexpectedly", id)
			}
			return nil
		})
	}
	return processes, nil
}

// checkSlaveEndpoints holds all private addresses until the last bind is checked.
// Dialing an existing slave here would make it treat the launcher as its master.
func checkSlaveEndpoints(ctx context.Context, slaves []config.SlaveConfig) error {
	var lc net.ListenConfig
	for _, slave := range slaves {
		addr := net.JoinHostPort(slave.Info.Host, strconv.Itoa(int(slave.Info.Port)))
		listener, err := lc.Listen(ctx, "tcp", addr)
		if err != nil {
			return fmt.Errorf("check slave %s private endpoint: %w", slave.Info.ChainID, err)
		}
		defer listener.Close()
	}
	return nil
}

func runMaster(ctx context.Context, cfg *config.MasterConfig) (err error) {
	stack, err := node.New(&cfg.Node)
	if err != nil {
		return fmt.Errorf("create master node: %w", err)
	}
	defer func() {
		if closeErr := stack.Close(); closeErr != nil && !errors.Is(closeErr, node.ErrNodeStopped) {
			err = errors.Join(err, closeErr)
		}
	}()
	backend, err := master.New(stack, cfg, node.DatabaseOptions{})
	if err != nil {
		return fmt.Errorf("create master backend: %w", err)
	}
	if err := stack.Start(); err != nil {
		return fmt.Errorf("start master: %w", err)
	}
	if err := backend.WaitReady(ctx); err != nil {
		if err == context.Canceled && ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("initialize master: %w", err)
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
		return errors.New("master node stopped unexpectedly")
	}
}
