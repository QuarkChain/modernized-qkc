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

func (legacyRoot) GetHeaderByNumber(number string) (map[string]string, error) {
	if number != "latest" {
		return nil, fmt.Errorf("unexpected root selector %q", number)
	}
	return map[string]string{"number": "0x3e3a"}, nil
}

type testShard struct {
	id, height hexutil.Uint64
	err        error
}

func (s testShard) ChainId() hexutil.Uint64              { return s.id }
func (s testShard) BlockNumber() (hexutil.Uint64, error) { return s.height, s.err }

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

func testShardClient(t *testing.T, api testShard) *ethclient.Client {
	t.Helper()
	return ethclient.NewClient(testRPCClient(t, "eth", api))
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

func TestRunRetriesAndStops(t *testing.T) {
	// Fail the first request to each server, then serve normal RPC responses.
	listen := func(name string, api any) string {
		t.Helper()
		server := testRPCServer(t, name, api)
		var failed atomic.Bool
		return testHTTPPort(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if !failed.Swap(true) {
				http.Error(w, "unavailable", http.StatusServiceUnavailable)
				return
			}
			server.ServeHTTP(w, r)
		}))
	}
	root := listen("root", testRoot{})
	shard := listen("eth", testShard{id: 110001, height: 42})
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	var out, errs bytes.Buffer
	writer := writerFunc(func(p []byte) (int, error) {
		n, err := out.Write(p)
		if bytes.Count(out.Bytes(), []byte("\n")) == 3 {
			cancel()
		}
		return n, err
	})
	if err := run(ctx, "127.0.0.1", root, []string{shard}, 500*time.Millisecond, writer, &errs); err != nil {
		t.Fatal(err)
	}
	lines := strings.Split(strings.TrimSpace(out.String()), "\n")
	if len(lines) != 3 || strings.Join(strings.Fields(lines[0]), " ") != "Timestamp Syncing ROOT SHARD-HEIGHT" {
		t.Fatalf("unexpected output %q", out.String())
	}
	for i, want := range []string{"- - -", "True 15930 110001-42"} {
		if got := strings.Fields(lines[i+1]); len(got) != 5 || strings.Join(got[2:], " ") != want {
			t.Fatalf("sample %d: got %q, want %q (stderr: %s)", i, lines[i+1], want, errs.String())
		}
	}
	if !strings.Contains(errs.String(), "root RPC:") || !strings.Contains(errs.String(), "shard RPC #1:") {
		t.Fatalf("missing RPC errors: %q", errs.String())
	}
}

func TestRunWriteError(t *testing.T) {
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
		if err := run(ctx, "127.0.0.1", root, nil, time.Second, writer, io.Discard); !errors.Is(err, io.ErrClosedPipe) {
			t.Fatalf("write %d: got %v, want closed pipe", failAt, err)
		}
	}
}

func TestCanceledSample(t *testing.T) {
	rootClient := testRPCClient(t, "root", testRoot{})
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	var out, errs bytes.Buffer
	if err := getAndPrintStatus(ctx, rootClient, nil, &out, &errs); err != nil {
		t.Fatal(err)
	}
	if out.Len() != 0 || errs.Len() != 0 {
		t.Fatalf("canceled sample wrote output %q, errors %q", out.String(), errs.String())
	}
}

func TestGetAndPrintStatus(t *testing.T) {
	rootClient := testRPCClient(t, "root", testRoot{})
	var shardClients []*ethclient.Client
	want := []string{"True", "15930"}
	for i := range 8 {
		// IDs come from the endpoints, even when ports are in reverse chain order.
		id := 110008 - i
		shardClients = append(shardClients, testShardClient(t, testShard{id: hexutil.Uint64(id), height: hexutil.Uint64(i)}))
		want = append(want, fmt.Sprintf("%d-%d", id, i))
	}
	var out, errs bytes.Buffer
	if err := getAndPrintStatus(t.Context(), rootClient, shardClients, &out, &errs); err != nil {
		t.Fatal(err)
	}
	if errs.Len() != 0 {
		t.Fatal(errs.String())
	}
	line := out.String()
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

func TestPartialStatus(t *testing.T) {
	// An older master can serve the root height but lacks root_isSyncing.
	rootClient := testRPCClient(t, "root", legacyRoot{})
	shardClients := []*ethclient.Client{
		testShardClient(t, testShard{id: 110001, err: errors.New("unavailable")}),
		testShardClient(t, testShard{id: 110002, height: 42}),
	}
	var out, errs bytes.Buffer
	if err := getAndPrintStatus(t.Context(), rootClient, shardClients, &out, &errs); err != nil {
		t.Fatal(err)
	}
	if got := strings.Fields(out.String()); len(got) != 6 || strings.Join(got[2:], " ") != "- 15930 - 110002-42" {
		t.Fatalf("unexpected output %q", out.String())
	}
	if !strings.Contains(errs.String(), "root_isSyncing") || !strings.Contains(errs.String(), "unavailable") {
		t.Fatalf("missing RPC errors: %q", errs.String())
	}
}

func TestInvalidOptions(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel() // A mistakenly accepted option must not start an endless polling loop.
	if err := run(ctx, "http://localhost", "18391", []string{"18545"}, time.Second, io.Discard, io.Discard); err == nil {
		t.Fatal("accepted a URL as the RPC host")
	}
	for _, tc := range []struct {
		interval   time.Duration
		rootPort   string
		shardPorts []string
	}{
		{0, "18391", []string{"18545"}},
		{time.Second, "0", []string{"18545"}},
		{time.Second, "18391", []string{"65536"}},
		{time.Second, "18391", []string{""}},
	} {
		if err := run(ctx, "127.0.0.1", tc.rootPort, tc.shardPorts, tc.interval, io.Discard, io.Discard); err == nil {
			t.Fatalf("accepted invalid options: %v", tc)
		}
	}
}
