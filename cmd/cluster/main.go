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
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"os/signal"
	"path/filepath"
	"slices"
	"strings"
	"syscall"

	"github.com/ethereum/go-ethereum/internal/flags"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/urfave/cli/v2"
	"golang.org/x/sync/errgroup"
)

const devnetConfig = "qkc/config/devnet/root.toml"

func main() {
	log.SetDefault(log.NewLogger(log.NewTerminalHandlerWithLevel(os.Stderr, log.LevelInfo, false)))
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := newApp().RunContext(ctx, os.Args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newApp() *cli.App {
	app := flags.NewApp("Start a local QuarkChain root node and its shards")
	app.Name = "cluster"
	app.Flags = []cli.Flag{
		&cli.BoolFlag{Name: "devnet", Usage: "Use " + devnetConfig + " from the working directory"},
		&cli.PathFlag{Name: "config", Usage: "Use the specified root TOML"},
	}
	app.Action = func(ctx *cli.Context) error {
		path := ctx.Path("config")
		if ctx.NArg() != 0 || ctx.Bool("devnet") == (path != "") {
			return errors.New("specify either --devnet or --config <root.toml>")
		}
		if ctx.Bool("devnet") {
			path = devnetConfig
		}
		cfg, err := config.LoadRoot(path)
		if err != nil {
			return fmt.Errorf("load cluster config: %w", err)
		}
		return runCluster(ctx.Context, cfg, ctx.App.Writer)
	}
	return app
}

func runCluster(parent context.Context, cfg *config.RootConfig, writer io.Writer) (err error) {
	ctx, cancel := context.WithCancelCause(parent)
	defer cancel(nil)

	// All shards inherit the read end. Closing the only writer shuts them down,
	// including if the launcher disappears before the master connects.
	lifetime, shutdown, err := os.Pipe()
	if err != nil {
		return err
	}
	defer lifetime.Close()
	var children errgroup.Group
	defer func() {
		shutdown.Close()
		if childErr := children.Wait(); childErr != nil && !errors.Is(err, childErr) {
			err = errors.Join(err, childErr)
		}
	}()

	if err := startShards(ctx, cancel, cfg.Shards, lifetime, &children); err != nil {
		return err
	}
	if ctx.Err() == nil {
		stack, createErr := node.New(&cfg.Node)
		if createErr != nil {
			return fmt.Errorf("create root node: %w", createErr)
		}
		defer func() {
			if closeErr := stack.Close(); closeErr != nil && !errors.Is(closeErr, node.ErrNodeStopped) {
				err = errors.Join(err, closeErr)
			}
		}()
		if err := runRoot(ctx, cancel, stack, cfg, writer); err != nil {
			return err
		}
	}
	if parent.Err() != nil {
		return nil // A terminal signal requests a clean shutdown.
	}
	return context.Cause(ctx)
}

// startShards waits for every child to confirm its private listener, or for cancellation.
func startShards(ctx context.Context, cancel context.CancelCauseFunc, shards []config.ShardConfig, lifetime *os.File, children *errgroup.Group) error {
	executable, err := os.Executable()
	if err != nil {
		return fmt.Errorf("locate cluster executable: %w", err)
	}
	geth, err := exec.LookPath(filepath.Join(filepath.Dir(executable), "geth"))
	if err != nil {
		return fmt.Errorf("locate geth alongside cluster (run make cluster): %w", err)
	}
	// geth applies GETH_* flags after loading TOML. Each shard must use the
	// deployment that LoadRoot validated, including its network and data dir.
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(strings.ToUpper(key), "GETH_")
	})
	ready := make(chan struct{}, len(shards))
	for _, shard := range shards {
		if ctx.Err() != nil {
			return nil
		}
		id := shard.Slave.ChainID.String()
		child := exec.Command(geth, "--config", shard.Path)
		// Keep terminal interrupts in the launcher so it can stop the root first.
		child.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
		child.Env, child.Stdin, child.Stderr = env, lifetime, os.Stderr
		stdout, err := child.StdoutPipe()
		if err != nil {
			return err
		}
		if err := child.Start(); err != nil {
			stdout.Close()
			return fmt.Errorf("start shard %s: %w", id, err)
		}
		log.Info("Started shard process", "chain", id, "pid", child.Process.Pid)
		children.Go(func() error {
			return waitShard(child, stdout, shard, ready, cancel)
		})
	}
	for range shards {
		select {
		case <-ctx.Done():
			return nil
		case <-ready:
		}
	}
	return nil
}

func waitShard(child *exec.Cmd, stdout io.Reader, shard config.ShardConfig, ready chan<- struct{}, cancel context.CancelCauseFunc) error {
	id := shard.Slave.ChainID
	output := bufio.NewReader(stdout)
	line, _ := output.ReadString('\n')
	if line == fmt.Sprintf("%s %d\n", shard.Slave.Host, shard.Slave.Port) {
		ready <- struct{}{}
	} else {
		cancel(fmt.Errorf("shard %s did not confirm its private endpoint: %q", id, strings.TrimSpace(line)))
	}
	io.Copy(os.Stderr, output)
	if err := child.Wait(); err != nil {
		err = fmt.Errorf("shard %s: %w", id, err)
		cancel(err)
		return err
	}
	cancel(fmt.Errorf("shard %s stopped unexpectedly", id))
	return nil
}

func runRoot(ctx context.Context, cancel context.CancelCauseFunc, stack *node.Node, cfg *config.RootConfig, writer io.Writer) error {
	backend, err := master.New(stack, cfg, node.DatabaseOptions{})
	if err != nil {
		return fmt.Errorf("create root backend: %w", err)
	}
	if err := stack.Start(); err != nil {
		return fmt.Errorf("start root: %w", err)
	}
	go func() {
		stack.Wait()
		cancel(errors.New("root node stopped unexpectedly"))
	}()
	if err := backend.WaitReady(ctx); err != nil {
		if err == context.Canceled && ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("initialize root: %w", err)
	}
	if ctx.Err() != nil {
		return nil
	}
	if _, err := fmt.Fprintln(writer, "Cluster ready"); err != nil {
		return err
	}
	<-ctx.Done()
	return nil
}
