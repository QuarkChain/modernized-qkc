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

// Command nodestatus periodically prints a QuarkChain node's root and shard heads.
package main

import (
	"context"
	"errors"
	"flag"
	"fmt"
	"io"
	"net"
	"os"
	"os/signal"
	"strconv"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

const (
	defaultShardPorts = "18545,18546,18547,18548,18549,18550,18551,18552"
	rowFormat         = "%-19s %8s %7s  %s\n"
)

func main() {
	ip := flag.String("ip", "127.0.0.1", "RPC host for the master and shards")
	rootPort := flag.String("root-port", "18391", "Master HTTP RPC port")
	shardPorts := flag.String("shard-ports", defaultShardPorts, "Comma-separated shard HTTP RPC ports in display order")
	interval := flag.Duration("interval", 10*time.Second, "Time between samples")
	flag.Parse()
	if flag.NArg() != 0 {
		flag.Usage()
		os.Exit(2)
	}
	ctx, stop := signal.NotifyContext(context.Background(), os.Interrupt, syscall.SIGTERM)
	defer stop()
	if err := run(ctx, *ip, *rootPort, strings.Split(*shardPorts, ","), *interval, os.Stdout, os.Stderr); err != nil {
		fmt.Fprintln(os.Stderr, err)
		os.Exit(1)
	}
}

func dialRPC(host, port string) (*rpc.Client, error) {
	port = strings.TrimSpace(port)
	if n, err := strconv.ParseUint(port, 10, 16); err != nil || n == 0 {
		return nil, fmt.Errorf("invalid RPC port %q", port)
	}
	return rpc.DialHTTP("http://" + net.JoinHostPort(host, port))
}

func run(ctx context.Context, host, rootPort string, shardPorts []string, interval time.Duration, out, errOut io.Writer) error {
	if interval <= 0 {
		return errors.New("--interval must be positive")
	}
	if host == "" || strings.ContainsAny(host, "/?#@") {
		return fmt.Errorf("invalid RPC host %q", host)
	}
	rootClient, err := dialRPC(host, rootPort)
	if err != nil {
		return err
	}
	defer rootClient.Close()
	shardClients := make([]*ethclient.Client, len(shardPorts))
	for i, port := range shardPorts {
		client, err := dialRPC(host, port)
		if err != nil {
			return err
		}
		defer client.Close()
		shardClients[i] = ethclient.NewClient(client)
	}

	if _, err := fmt.Fprintf(out, rowFormat, "Timestamp", "Syncing", "ROOT", "SHARD-HEIGHT"); err != nil {
		return err
	}
	ticker := time.NewTicker(interval)
	defer ticker.Stop()
	for {
		sampleCtx, cancel := context.WithTimeout(ctx, min(interval, 5*time.Second))
		err := getAndPrintStatus(sampleCtx, rootClient, shardClients, out, errOut)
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

// getAndPrintStatus queries the root and shards concurrently and prints a row in
// port order, even when a request fails or a later port responds first.
func getAndPrintStatus(ctx context.Context, rootClient *rpc.Client, shardClients []*ethclient.Client, out, errOut io.Writer) error {
	var (
		wg        sync.WaitGroup
		heights   = make([]string, len(shardClients))
		shardErrs = make([]error, len(shardClients))
	)
	for i, shardClient := range shardClients {
		wg.Go(func() {
			heights[i], shardErrs[i] = shardHeight(ctx, shardClient)
		})
	}
	syncing, rootHeight, rootErr := rootStatus(ctx, rootClient)
	wg.Wait()
	if ctx.Err() == context.Canceled {
		return nil
	}
	if rootErr != nil {
		fmt.Fprintf(errOut, "root RPC: %v\n", rootErr)
	}
	for i, err := range shardErrs {
		if err != nil {
			fmt.Fprintf(errOut, "shard RPC #%d: %v\n", i+1, err)
		}
	}
	_, err := fmt.Fprintf(out, rowFormat, time.Now().Format(time.DateTime), syncing, rootHeight, strings.Join(heights, " "))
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
		return "-", "-", err
	}
	// Older masters can still report the height without root_isSyncing.
	status, height := "-", "-"
	if batch[0].Error == nil && syncing != nil {
		status = "False"
		if *syncing {
			status = "True"
		}
	}
	if batch[1].Error == nil && header.Number != nil {
		height = strconv.FormatUint(uint64(*header.Number), 10)
	}
	return status, height, errors.Join(batch[0].Error, batch[1].Error)
}

func shardHeight(ctx context.Context, client *ethclient.Client) (string, error) {
	id, err := client.ChainID(ctx)
	if err != nil {
		return "-", err
	}
	height, err := client.BlockNumber(ctx)
	if err != nil {
		return "-", fmt.Errorf("chain %s: %w", id, err)
	}
	return fmt.Sprintf("%s-%d", id, height), nil
}
