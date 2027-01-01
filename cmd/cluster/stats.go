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

//go:build unix

package main

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/urfave/cli/v2"
	"golang.org/x/sync/errgroup"
)

const (
	defaultShardPorts = "18545,18546,18547,18548,18549,18550,18551,18552"
	statsRPCTimeout   = 5 * time.Second
	rowFormat         = "%-19s %8s %7s  %s\n"
)

type shardClient struct {
	client  *ethclient.Client
	port    string
	chainID string
}

var statsCommand = &cli.Command{
	Name:  "stats",
	Usage: "Periodically show the master's sync status and the height of each chain over RPC",
	Flags: []cli.Flag{
		&cli.StringFlag{Name: "ip", Value: "127.0.0.1", Usage: "RPC host for the master and shards"},
		&cli.StringFlag{Name: "root-port", Value: "18391", Usage: "Master HTTP RPC port"},
		&cli.StringFlag{Name: "shard-ports", Value: defaultShardPorts, Usage: "Comma-separated shard HTTP RPC ports in display order"},
		&cli.DurationFlag{Name: "interval", Value: 10 * time.Second, Usage: "Time between samples"},
	},
	Action: runStats,
}

func runStats(ctx *cli.Context) error {
	if ctx.NArg() != 0 {
		return errors.New("stats takes no positional arguments")
	}
	if ctx.IsSet("dev") || ctx.IsSet("config") {
		return errors.New("stats does not support --dev or --config; use --ip, --root-port, and --shard-ports to select RPC endpoints")
	}
	signalCtx, stop := signal.NotifyContext(ctx.Context, os.Interrupt, syscall.SIGTERM)
	defer stop()
	shardPorts := strings.Split(ctx.String("shard-ports"), ",")
	return pollStats(signalCtx, ctx.String("ip"), ctx.String("root-port"), shardPorts, ctx.Duration("interval"), ctx.App.Writer)
}

func dialRPC(host, port string) (*rpc.Client, error) {
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return nil, fmt.Errorf("invalid RPC port %q", port)
	}
	return rpc.DialHTTP("http://" + net.JoinHostPort(host, port))
}

func pollStats(ctx context.Context, host, rootPort string, shardPorts []string, interval time.Duration, out io.Writer) error {
	if interval <= 0 {
		return errors.New("--interval must be positive")
	}
	if host == "" || strings.ContainsAny(host, "/?#@") {
		return fmt.Errorf("invalid RPC host %q", host)
	}
	rootClient, err := dialRPC(host, strings.TrimSpace(rootPort))
	if err != nil {
		return err
	}
	defer rootClient.Close()

	shardClients := make([]shardClient, len(shardPorts))
	for i, port := range shardPorts {
		port = strings.TrimSpace(port)
		rpcClient, err := dialRPC(host, port)
		if err != nil {
			return err
		}
		client := ethclient.NewClient(rpcClient)
		defer client.Close()
		idCtx, cancel := context.WithTimeout(ctx, statsRPCTimeout)
		id, err := client.ChainID(idCtx)
		cancel()
		if err != nil {
			if ctx.Err() == context.Canceled {
				return nil
			}
			return fmt.Errorf("shard RPC port %s: eth_chainId: %w", port, err)
		}
		shardClients[i] = shardClient{client: client, port: port, chainID: id.String()}
	}

	if _, err := fmt.Fprintf(out, rowFormat, "Timestamp", "Syncing", "ROOT", "SHARD-HEIGHT"); err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		sampleCtx, cancel := context.WithTimeout(ctx, statsRPCTimeout)
		err := getAndPrintStatus(sampleCtx, rootClient, shardClients, out)
		cancel()
		if err != nil {
			return err
		}
		select {
		case <-ctx.Done():
			return nil
		case <-ticker.C:
		}
	}
}

// getAndPrintStatus queries the root and shards concurrently and prints a complete
// row in port order only after all requests succeed.
func getAndPrintStatus(ctx context.Context, rootClient *rpc.Client, shardClients []shardClient, out io.Writer) error {
	group, queryCtx := errgroup.WithContext(ctx)
	var syncing, rootHeight string
	group.Go(func() error {
		var err error
		syncing, rootHeight, err = rootStatus(queryCtx, rootClient)
		if err != nil {
			return fmt.Errorf("root RPC: %w", err)
		}
		return nil
	})
	heights := make([]string, len(shardClients))
	for i, shard := range shardClients {
		group.Go(func() error {
			height, err := shard.client.BlockNumber(queryCtx)
			if err != nil {
				return fmt.Errorf("shard RPC port %s: chain %s: %w", shard.port, shard.chainID, err)
			}
			heights[i] = fmt.Sprintf("%s-%d", shard.chainID, height)
			return nil
		})
	}
	err := group.Wait()
	if ctx.Err() == context.Canceled {
		return nil
	}
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(out, rowFormat, time.Now().Format(time.DateTime), syncing, rootHeight, strings.Join(heights, " "))
	return err
}

func rootStatus(ctx context.Context, client *rpc.Client) (string, string, error) {
	var syncing *bool
	var header struct{ Number *hexutil.Uint64 }
	batch := []rpc.BatchElem{
		{Method: "root_isSyncing", Result: &syncing},
		{Method: "root_getHeaderByNumber", Args: []any{"latest"}, Result: &header},
	}
	if err := client.BatchCallContext(ctx, batch); err != nil {
		return "", "", err
	}
	for _, elem := range batch {
		if elem.Error != nil {
			return "", "", fmt.Errorf("%s: %w", elem.Method, elem.Error)
		}
	}
	if syncing == nil || header.Number == nil {
		return "", "", errors.New("missing sync status or root height")
	}
	status := "False"
	if *syncing {
		status = "True"
	}
	return status, strconv.FormatUint(uint64(*header.Number), 10), nil
}
