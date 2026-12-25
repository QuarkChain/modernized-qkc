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
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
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

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/internal/flags"
	"github.com/ethereum/go-ethereum/log"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/master"
	"github.com/urfave/cli/v2"
)

// releaseTag is set by build/ci.go when building a tagged QKC release.
var releaseTag string

func main() {
	handler := log.NewTerminalHandlerWithLevel(os.Stderr, log.LevelInfo, false)
	log.SetDefault(log.NewLogger(handler.WithLabel("ROOT")))
	if err := newApp().Run(os.Args); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func newApp() *cli.App {
	const devConfig = "qkc/config/dev/master.toml"
	app := flags.NewApp("Start a local QuarkChain master node and its slaves")
	app.Name = "cluster"
	if releaseTag != "" {
		app.Version = releaseTag + " (geth " + app.Version + ")"
	}
	app.Flags = []cli.Flag{
		&cli.BoolFlag{Name: "dev", Usage: "Use " + devConfig},
		&cli.PathFlag{Name: "config", Usage: "Master TOML configuration file"},
	}
	app.Commands = []*cli.Command{
		{
			Name:  "dev-accounts",
			Usage: "Show dev accounts, genesis balances and public test keys without starting the cluster",
			Action: func(ctx *cli.Context) error {
				if ctx.NArg() != 0 || ctx.IsSet("config") {
					return errors.New("usage: cluster dev-accounts")
				}
				cfg, err := config.LoadMaster(devConfig)
				if err != nil {
					return fmt.Errorf("load cluster config: %w", err)
				}
				_, err = fmt.Fprint(ctx.App.Writer, devAccounts(cfg.Slaves))
				return err
			},
		},
		mineCommand,
	}
	app.Action = func(ctx *cli.Context) error {
		path := ctx.Path("config")
		if ctx.Bool("dev") {
			if ctx.IsSet("config") {
				return errors.New("--dev and --config are mutually exclusive")
			}
			path = devConfig
		}
		if ctx.NArg() != 0 || path == "" {
			return errors.New("specify --dev or --config <master.toml>")
		}
		cfg, err := config.LoadMaster(path)
		if err != nil {
			return fmt.Errorf("load cluster config: %w", err)
		}
		signalCtx, stop := signal.NotifyContext(ctx.Context, os.Interrupt, syscall.SIGTERM)
		defer stop()
		return runCluster(signalCtx, cfg)
	}
	return app
}

func runCluster(parent context.Context, cfg *config.MasterConfig) error {
	ctx, cancel := context.WithCancelCause(parent)
	processes, err := startSlaves(ctx, cfg)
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
		err = runMaster(ctx, cancel, cfg)
	}
	// Record shutdown before signaling any slaves that are still running.
	cancel(nil)
	for _, child := range processes {
		if sigErr := child.Process.Signal(syscall.SIGTERM); sigErr != nil && !errors.Is(sigErr, os.ErrProcessDone) {
			err = errors.Join(err, fmt.Errorf("stop slave process %d: %w", child.Process.Pid, sigErr))
		}
	}
	children.Wait()
	// A terminal interrupt can stop a slave and trigger backend.Done before
	// the launcher sees the signal. Only classify the stop after reaping the slaves.
	if cause := context.Cause(ctx); parent.Err() == nil && cause != context.Canceled {
		err = errors.Join(err, cause)
	}
	return err
}

// startSlaves returns every process it started, even if a later slave fails to start.
func startSlaves(ctx context.Context, cfg *config.MasterConfig) ([]*exec.Cmd, error) {
	executable, err := os.Executable()
	if err != nil {
		return nil, fmt.Errorf("locate cluster executable: %w", err)
	}
	geth, err := exec.LookPath(filepath.Join(filepath.Dir(executable), "geth"))
	if err != nil {
		return nil, fmt.Errorf("locate geth alongside cluster (run make cluster): %w", err)
	}
	if err := checkSlaveEndpoints(ctx, cfg.Slaves); err != nil && ctx.Err() == nil {
		return nil, err
	}
	// geth applies GETH_* flags after loading TOML. Each slave must use the
	// deployment that LoadMaster validated, including its network and data dir.
	env := slices.DeleteFunc(os.Environ(), func(entry string) bool {
		key, _, _ := strings.Cut(entry, "=")
		return strings.HasPrefix(strings.ToUpper(key), "GETH_")
	})
	var processes []*exec.Cmd
	for _, slave := range cfg.Slaves {
		if ctx.Err() != nil {
			break
		}
		id := slave.Info.ChainID.String()
		child := exec.Command(geth, "--config", slave.Path, "--log.label", id)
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

func runMaster(ctx context.Context, cancel context.CancelCauseFunc, cfg *config.MasterConfig) (err error) {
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
	started := false
	defer func() {
		// Node.Close stops registered lifecycles only after a successful Start.
		if !started {
			err = errors.Join(err, backend.Stop())
		}
	}()
	if err := backend.InitCluster(ctx); err != nil {
		if errors.Is(err, context.Canceled) && ctx.Err() != nil {
			return nil
		}
		return fmt.Errorf("initialize master: %w", err)
	}
	if ctx.Err() != nil {
		return nil
	}
	if err := stack.Start(); err != nil {
		return fmt.Errorf("start master: %w", err)
	}
	started = true
	log.Info("Cluster ready")
	select {
	case <-ctx.Done():
	case <-backend.Done():
		cancel(errors.New("master node stopped unexpectedly"))
	}
	return nil
}

// devAccounts lists only the public test keys documented in qkc/config/README.md.
func devAccounts(slaves []config.SlaveConfig) string {
	keys := []*ecdsa.PrivateKey{utils.DeveloperKey, crypto.ToECDSAUnsafe([]byte{2})}
	var out strings.Builder
	out.WriteString("\nAvailable Accounts\n==================\n")
	for _, slave := range slaves {
		fmt.Fprintf(&out, "\nShard %s (genesis)\n", slave.Info.ChainID)
		for i, key := range keys {
			addr := crypto.PubkeyToAddress(key.PublicKey)
			var qkc big.Rat
			if balance := slave.Genesis.Alloc[addr].Balance; balance != nil {
				qkc.SetFrac(balance, big.NewInt(params.Ether))
			}
			fmt.Fprintf(&out, "(%d) %s (%s QKC)\n", i, addr, qkc.FloatString(18))
		}
	}
	out.WriteString("\nPrivate Keys\n==================\n\n")
	for i, key := range keys {
		fmt.Fprintf(&out, "(%d) 0x%x\n", i, crypto.FromECDSA(key))
	}
	out.WriteString("\n")
	return out.String()
}
