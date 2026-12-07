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
	"sync"
	"syscall"

	"github.com/ethereum/go-ethereum/internal/flags"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/urfave/cli/v2"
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
		&cli.BoolFlag{Name: "dev", Usage: "Start an isolated, simulated cluster using qkc/config/devnet/master.toml"},
		&cli.PathFlag{Name: "config", Usage: "Master TOML configuration file"},
		&cli.PathFlag{Name: "datadir", Usage: "Store dev chain data under this directory", DefaultText: "in memory"},
	}
	app.Action = func(ctx *cli.Context) error {
		path := ctx.Path("config")
		rawDataDir := ctx.Path("datadir")
		load := config.LoadMaster
		if ctx.Bool("dev") {
			if ctx.IsSet("config") {
				return errors.New("--dev and --config are mutually exclusive")
			}
			path = "qkc/config/devnet/master.toml"
			load = config.LoadDevnet
			if ctx.IsSet("datadir") && os.ExpandEnv(rawDataDir) == "" {
				return errors.New("--datadir must not be empty")
			}
		} else if ctx.IsSet("datadir") {
			return errors.New("--datadir requires --dev")
		}
		if ctx.NArg() != 0 || path == "" {
			return errors.New("specify --dev or --config <master.toml>")
		}
		cfg, err := load(path)
		if err != nil {
			return fmt.Errorf("load cluster config: %w", err)
		}
		var dataDir flags.DirectoryString
		if rawDataDir != "" {
			if err := dataDir.Set(rawDataDir); err != nil {
				return err
			}
			cfg.Node.DataDir = filepath.Join(dataDir.String(), "root")
		}
		signalCtx, stop := signal.NotifyContext(ctx.Context, os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runCluster(signalCtx, cfg, dataDir.String())
	}
	return app
}

func runCluster(parent context.Context, cfg *config.MasterConfig, dataDir string) error {
	ctx, cancel := context.WithCancelCause(parent)
	processes, err := startSlaves(ctx, cfg.Slaves, cfg.Node.QKCDev, dataDir)
	var children sync.WaitGroup
	for _, child := range processes {
		children.Go(func() {
			if err := child.Wait(); err != nil {
				cancel(fmt.Errorf("slave process %d: %w", child.Process.Pid, err))
				return
			}
			cancel(fmt.Errorf("slave process %d stopped unexpectedly", child.Process.Pid))
		})
	}
	if err == nil && ctx.Err() == nil {
		err = runMaster(ctx, cfg)
	}
	// Record shutdown before signaling any slaves that are still running.
	cancel(nil)
	for _, child := range processes {
		if sigErr := child.Process.Signal(syscall.SIGTERM); sigErr != nil && !errors.Is(sigErr, os.ErrProcessDone) {
			err = errors.Join(err, fmt.Errorf("stop slave process %d: %w", child.Process.Pid, sigErr))
		}
	}
	children.Wait()
	// A terminal interrupt can stop a slave before the launcher observes the signal.
	if cause := context.Cause(ctx); parent.Err() == nil && cause != context.Canceled {
		err = errors.Join(err, cause)
	}
	return err
}

// startSlaves returns every process it started, even if a later slave fails to start.
func startSlaves(ctx context.Context, slaves []config.SlaveConfig, dev bool, dataDir string) ([]*exec.Cmd, error) {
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
	if dataDir != "" {
		// geth expands --datadir. An environment reference preserves literal
		// dollar signs and tildes in the directory resolved by the launcher.
		env = append(env, "QKC_CLUSTER_DATADIR="+dataDir)
	}
	var processes []*exec.Cmd
	for _, slave := range slaves {
		if ctx.Err() != nil {
			break
		}
		id := slave.Info.ChainID.String()
		args := []string{"--config", slave.Path}
		if dev {
			args = append(args, "--dev")
			if dataDir != "" {
				args = append(args, "--datadir", "${QKC_CLUSTER_DATADIR}/shard-"+id)
			}
		}
		child := exec.Command(geth, args...)
		child.Env, child.Stdout, child.Stderr = env, os.Stdout, os.Stderr
		if err := child.Start(); err != nil {
			return processes, fmt.Errorf("start slave %s: %w", id, err)
		}
		processes = append(processes, child)
		log.Info("Started slave process", "chain", id, "pid", child.Process.Pid)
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
	case <-stopped:
	}
	if ctx.Err() == nil {
		return errors.New("master node stopped unexpectedly")
	}
	return nil
}
