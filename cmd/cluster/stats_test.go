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
	"bytes"
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/rpc"
)

type legacyRoot struct{}

type testRoot struct{ legacyRoot }

func (testRoot) IsSyncing() bool { return true }

type missingRootHeader struct{ testRoot }

func (missingRootHeader) GetHeaderByNumber(string) map[string]string { return nil }

func (legacyRoot) GetHeaderByNumber(number string) (map[string]string, error) {
	if number != "latest" {
		return nil, fmt.Errorf("unexpected root selector %q", number)
	}
	return map[string]string{"number": "0x3e3a"}, nil
}

type testShard struct {
	id, height  hexutil.Uint64
	err         error
	idCalls     atomic.Int32
	heightCalls atomic.Int32
}

func (s *testShard) ChainId() hexutil.Uint64 {
	s.idCalls.Add(1)
	return s.id
}

func (s *testShard) BlockNumber() (hexutil.Uint64, error) {
	s.heightCalls.Add(1)
	return s.height, s.err
}

func testRPCServer(t *testing.T, name string, api any) *rpc.Server {
	t.Helper()
	server := rpc.NewServer()
	t.Cleanup(server.Stop)
	if err := server.RegisterName(name, api); err != nil {
		t.Fatal(err)
	}
	return server
}

func testRPCClient(t *testing.T, name string, api any) *rpc.Client {
	t.Helper()
	client := rpc.DialInProc(testRPCServer(t, name, api))
	t.Cleanup(client.Close)
	return client
}

func testShardClient(t *testing.T, port string, api *testShard) shardClient {
	t.Helper()
	return shardClient{
		client:  ethclient.NewClient(testRPCClient(t, "eth", api)),
		port:    port,
		chainID: fmt.Sprintf("%d", api.id),
	}
}

func testHTTPPort(t *testing.T, handler http.Handler) string {
	t.Helper()
	server := httptest.NewServer(handler)
	t.Cleanup(server.Close)
	_, port, err := net.SplitHostPort(server.Listener.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	return port
}

type writerFunc func([]byte) (int, error)

func (f writerFunc) Write(p []byte) (int, error) { return f(p) }

func TestStatsStopsOnRPCError(t *testing.T) {
	// Serve one complete sample, then fail the next root batch.
	server := testRPCServer(t, "root", testRoot{})
	var requests atomic.Int32
	root := testHTTPPort(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if requests.Add(1) == 1 {
			server.ServeHTTP(w, r)
			return
		}
		http.Error(w, "unavailable", http.StatusServiceUnavailable)
	}))
	shard := testHTTPPort(t, testRPCServer(t, "eth", &testShard{id: 110001, height: 42}))
	ctx, cancel := context.WithTimeout(t.Context(), 2*statsRPCTimeout)
	defer cancel()
	var out, errs bytes.Buffer
	app := newApp()
	app.Writer, app.ErrWriter = &out, &errs
	// Even an interval shorter than a single RPC must allow the first sample to finish.
	args := []string{"cluster", "stats", "--root-port", root, "--shard-ports", shard, "--interval", "1ns"}
	if err := app.RunContext(ctx, args); err == nil || !strings.Contains(err.Error(), "root RPC") || !strings.Contains(err.Error(), "503") {
		t.Fatalf("expected root RPC failure, got %v", err)
	}
	if requests.Load() != 2 || errs.Len() != 0 {
		t.Fatalf("got %d requests and stderr %q", requests.Load(), errs.String())
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 2 || strings.Join(strings.Fields(lines[0]), " ") != "Timestamp Syncing ROOT SHARD-HEIGHT" {
		t.Fatalf("unexpected output %q", out.String())
	}
	if got := strings.Fields(lines[1]); len(got) != 5 || strings.Join(got[2:], " ") != "True 15930 110001-42" {
		t.Fatalf("unexpected sample %q", lines[1])
	}
}

func TestStatsWriteError(t *testing.T) {
	root := testHTTPPort(t, testRPCServer(t, "root", testRoot{}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	// A closed output pipe should stop polling on either the header or the first row.
	for _, failAt := range []int{1, 2} {
		writes := 0
		writer := writerFunc(func(p []byte) (int, error) {
			writes++
			if writes == failAt {
				return 0, io.ErrClosedPipe
			}
			return len(p), nil
		})
		if err := pollStats(ctx, "127.0.0.1", root, nil, time.Second, writer); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("write %d: got %v, want closed pipe", failAt, err)
		}
	}
}

func TestStatsCanceled(t *testing.T) {
	root := testHTTPPort(t, testRPCServer(t, "root", testRoot{}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out bytes.Buffer
	if err := pollStats(ctx, "127.0.0.1", root, nil, time.Second, &out); err != nil {
		t.Fatal(err)
	}
	if got := strings.Join(strings.Fields(out.String()), " "); got != "Timestamp Syncing ROOT SHARD-HEIGHT" {
		t.Fatalf("expected only the header after cancellation, got %q", out.String())
	}
}

func TestStatsShardIDFailure(t *testing.T) {
	// The master port accepts RPC requests but doesn't serve eth_chainId.
	root := testHTTPPort(t, testRPCServer(t, "root", testRoot{}))
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var out bytes.Buffer
	// The first lookup must fail before we even parse the next port.
	err := pollStats(ctx, "127.0.0.1", root, []string{" " + root + " ", "invalid"}, time.Second, &out)
	if err == nil || !strings.Contains(err.Error(), "shard RPC port "+root+": eth_chainId") || out.Len() != 0 {
		t.Fatalf("expected chain ID error before polling, got %v and %q", err, out.String())
	}

	cancel()
	if err := pollStats(ctx, "127.0.0.1", root, []string{root}, time.Second, &out); err != nil || out.Len() != 0 {
		t.Fatalf("canceled initialization returned %v and %q", err, out.String())
	}
}

func TestStatsCachesShardIDs(t *testing.T) {
	root := testHTTPPort(t, testRPCServer(t, "root", testRoot{}))
	var shards []*testShard
	var ports []string
	want := []string{"True", "15930"}
	for i := range 8 {
		// IDs come from the endpoints, even when ports are in reverse chain order.
		id := 110008 - i
		shard := &testShard{id: hexutil.Uint64(id), height: hexutil.Uint64(i)}
		shards = append(shards, shard)
		ports = append(ports, testHTTPPort(t, testRPCServer(t, "eth", shard)))
		want = append(want, fmt.Sprintf("%d-%d", id, i))
	}
	ctx, cancel := context.WithTimeout(t.Context(), 2*statsRPCTimeout)
	defer cancel()
	var out bytes.Buffer
	writer := writerFunc(func(p []byte) (int, error) {
		n, err := out.Write(p)
		if bytes.Count(out.Bytes(), []byte("\n")) == 3 {
			cancel() // Header and two samples.
		}
		return n, err
	})
	if err := pollStats(ctx, "127.0.0.1", root, ports, 10*time.Millisecond, writer); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 {
		t.Fatalf("expected two samples, got %q", out.String())
	}
	for _, line := range lines[1:] {
		if len(line) < len(time.DateTime) {
			t.Fatalf("missing timestamp in %q", line)
		}
		if _, err := time.Parse(time.DateTime, line[:len(time.DateTime)]); err != nil {
			t.Fatal(err)
		}
		if got := strings.Fields(line[len(time.DateTime):]); !slices.Equal(got, want) {
			t.Fatalf("got %v, want %v", got, want)
		}
	}
	for _, shard := range shards {
		if ids, heights := shard.idCalls.Load(), shard.heightCalls.Load(); ids != 1 || heights != 2 {
			t.Fatalf("shard %d: got %d ID and %d height calls, want 1 and 2", shard.id, ids, heights)
		}
	}
}

func TestStatsRejectsIncompleteSamples(t *testing.T) {
	root := testRPCClient(t, "root", testRoot{})
	shards := []shardClient{
		testShardClient(t, "18545", &testShard{id: 110001, height: 42}),
		testShardClient(t, "18546", &testShard{id: 110002, err: errors.New("unavailable")}),
	}
	for _, tc := range []struct {
		root   *rpc.Client
		shards []shardClient
		want   string
	}{
		{testRPCClient(t, "root", legacyRoot{}), nil, "root_isSyncing"},
		{testRPCClient(t, "root", missingRootHeader{}), nil, "missing sync status or root height"},
		{root, shards, "shard RPC port 18546: chain 110002: unavailable"},
	} {
		var out bytes.Buffer
		err := getAndPrintStatus(t.Context(), tc.root, tc.shards, &out)
		if err == nil || !strings.Contains(err.Error(), tc.want) || out.Len() != 0 {
			t.Fatalf("expected error containing %q and no output, got %v and %q", tc.want, err, out.String())
		}
	}
}

func TestStatsInvalidOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // A mistakenly accepted option must not start an endless polling loop.
	for _, args := range [][]string{
		{"unexpected"},
		{"--ip", "http://localhost"},
		{"--interval", "0s"},
		{"--root-port", "0"},
		{"--shard-ports", "65536"},
		{"--shard-ports", ",18545"},
	} {
		if err := newApp().RunContext(ctx, append([]string{"cluster", "stats"}, args...)); err == nil {
			t.Fatalf("accepted invalid arguments: %v", args)
		}
	}
	for _, args := range [][]string{
		{"cluster", "--dev", "stats"},
		{"cluster", "--dev=false", "stats"},
		{"cluster", "--config", "prod.toml", "stats"},
	} {
		err := newApp().RunContext(ctx, args)
		if err == nil || !strings.Contains(err.Error(), "use --ip, --root-port, and --shard-ports") {
			t.Fatalf("%v: expected RPC endpoint guidance, got %v", args, err)
		}
	}
}
