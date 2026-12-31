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

// TEST ONLY.
// This CPU miner fetches work and submits Ethash seals over RPC.
// It mines one shard block by default or a root block with --root.
// Use --loop to keep mining on either chain.

import (
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"os/signal"
	"strings"
	"sync"
	"syscall"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/urfave/cli/v2"
)

var mineCommand = &cli.Command{
	Name:  "mine",
	Usage: "Mine a shard or root block over RPC with the CPU Ethash test client",
	Flags: []cli.Flag{
		&cli.StringFlag{Name: "rpc", Required: true, Usage: "Mining RPC endpoint (required)"},
		&cli.StringFlag{Name: "coinbase", Usage: "Reward recipient (defaults to the node's configured coinbase)"},
		&cli.BoolFlag{Name: "root", Usage: "Mine on the root chain"},
		&cli.StringFlag{Name: "privateKey", Usage: "Root PoSW signing key in hex (test only, defaults to the key for the dev preset's first account)"},
		&cli.BoolFlag{Name: "loop", Usage: "Keep mining until stopped"},
	},
	Action: runMine,
}

func runMine(ctx *cli.Context) error {
	if ctx.NArg() != 0 {
		return errors.New("mine takes no positional arguments")
	}
	root, loop := ctx.Bool("root"), ctx.Bool("loop")
	var signer *ecdsa.PrivateKey
	if ctx.IsSet("privateKey") {
		if !root {
			return errors.New("--privateKey requires --root")
		}
		var err error
		signer, err = crypto.HexToECDSA(strings.TrimPrefix(ctx.String("privateKey"), "0x"))
		if err != nil {
			return fmt.Errorf("invalid --privateKey: %w", err)
		}
	} else if root {
		signer = utils.DeveloperKey
	}
	var coinbase *common.Address
	if ctx.IsSet("coinbase") {
		address := ctx.String("coinbase")
		if !common.IsHexAddress(address) {
			return errors.New("invalid coinbase address")
		}
		parsed := common.HexToAddress(address)
		coinbase = &parsed
	}
	namespace := "shard"
	if root {
		namespace = "root"
	}
	signalCtx, stop := signal.NotifyContext(ctx.Context, os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := rpc.DialContext(signalCtx, ctx.String("rpc"))
	if err != nil {
		return err
	}
	defer client.Close()
	// SearchNonce only needs the Ethash cache; mining parameters come from RPC.
	pow := &posw.PoSW{EthashVerifier: posw.NewEthashVerifier()}
	defer pow.Close()
	miner := &rpcMiner{client: client, pow: pow, namespace: namespace, coinbase: coinbase, signer: signer, output: ctx.App.Writer}
	err = miner.mine(signalCtx, loop)
	if loop && signalCtx.Err() == context.Canceled {
		// An interrupted HTTP request can return the signal cause instead of ctx.Err().
		if errors.Is(err, context.Canceled) || errors.Is(err, context.Cause(signalCtx)) {
			return nil
		}
	}
	return err
}

type rpcMiner struct {
	client    *rpc.Client
	pow       *posw.PoSW
	namespace string
	coinbase  *common.Address
	signer    *ecdsa.PrivateKey
	output    io.Writer
}

// Mark failed calls so the loop can distinguish them from local validation
// errors and a successful RPC response that explicitly rejects a seal.
var (
	errGetWork    = errors.New("get work")
	errSubmitWork = errors.New("submit work")
)

func (m *rpcMiner) mine(ctx context.Context, loop bool) error {
	const refreshInterval = 2 * time.Second
	var refresh <-chan time.Time
	if loop {
		ticker := time.NewTicker(refreshInterval)
		defer ticker.Stop()
		refresh = ticker.C
	}
	var work *mining.RPCMiningWork
	var failing bool
	for ctx.Err() == nil {
		var err error
		if work == nil {
			work, err = m.getWork(ctx)
			if failing && (err == nil || isWorkUnavailable(err)) {
				fmt.Fprintln(m.output, "mining RPC recovered")
				failing = false
			}
		}
		if err == nil {
			work, err = m.mineWork(ctx, work, refresh)
			if loop && (err == nil || isWorkUnavailable(err)) {
				continue
			}
		}
		if !loop || !isRetryableRPCError(err) {
			return err
		}
		if ctx.Err() != nil {
			return ctx.Err()
		}
		// A stopping node can return an error even after accepting a seal.
		// Fetch fresh work on the next tick instead of resending the seal.
		if !failing && !isWorkUnavailable(err) {
			fmt.Fprintf(m.output, "mining RPC failed: %v, retrying every %s\n", err, refreshInterval)
			failing = true
		}
		select {
		case <-ctx.Done():
			return ctx.Err()
		case <-refresh:
		}
	}
	return ctx.Err()
}

func (m *rpcMiner) getWork(ctx context.Context) (*mining.RPCMiningWork, error) {
	var work mining.RPCMiningWork
	if err := m.client.CallContext(ctx, &work, m.namespace+"_getWork", m.coinbase); err != nil {
		return nil, fmt.Errorf("%w: %w", errGetWork, err)
	}
	if work.Difficulty == nil || work.Difficulty.ToInt().Sign() <= 0 {
		return nil, errors.New("work has non-positive difficulty")
	}
	return &work, nil
}

// mineWork searches one template, returning its replacement when the RPC
// serves a different seal hash. A poll that returns the same hash keeps the search.
func (m *rpcMiner) mineWork(ctx context.Context, work *mining.RPCMiningWork, refresh <-chan time.Time) (*mining.RPCMiningWork, error) {
	difficulty := work.Difficulty.ToInt()
	sign := m.signer != nil && work.DiffDivider != 0
	if sign {
		difficulty = posw.DiscountDifficulty(uint64(work.DiffDivider), difficulty)
	}
	fmt.Fprintf(m.output, "work: number=%d sealhash=%s difficulty=%s\n", work.Number, work.SealHash.TerminalString(), difficulty)
	type seal struct {
		nonce   types.BlockNonce
		mixHash common.Hash
	}
	searchCtx, cancel := context.WithCancel(ctx)
	found := make(chan seal, 1)
	var search sync.WaitGroup
	search.Go(func() {
		nonce, mixHash, ok := m.pow.SearchNonce(searchCtx, uint64(work.Number), work.SealHash, difficulty, rand.Uint64())
		if !ok {
			return
		}
		// Fast blocks can push parent.Time+1 ahead of the clock. Keep polling
		// for replacement work while the seal waits for its timestamp.
		if delay := time.Until(time.Unix(int64(work.Time), 0)); delay > 0 {
			select {
			case <-searchCtx.Done():
				return
			case <-time.After(delay):
			}
		}
		found <- seal{nonce, mixHash}
	})
	defer func() {
		cancel()
		search.Wait()
	}()
	for {
		select {
		case <-ctx.Done():
			return nil, ctx.Err()
		case result := <-found:
			return nil, m.submitWork(ctx, work, result.nonce, result.mixHash, sign)
		case <-refresh:
			next, err := m.getWork(ctx)
			if isWorkUnavailable(err) {
				continue
			}
			if err != nil || next.SealHash != work.SealHash {
				return next, err
			}
		}
	}
}

func (m *rpcMiner) submitWork(ctx context.Context, work *mining.RPCMiningWork, nonce types.BlockNonce, mixHash common.Hash, sign bool) error {
	fmt.Fprintf(m.output, "seal: nonce=%d mixhash=%s\n", nonce.Uint64(), mixHash.TerminalString())
	args := []any{work.SealHash, nonce, mixHash}
	if sign {
		signature, err := crypto.Sign(work.SealHash[:], m.signer)
		if err != nil {
			return fmt.Errorf("sign work: %w", err)
		}
		args = append(args, hexutil.Bytes(signature))
	}
	var accepted bool
	if err := m.client.CallContext(ctx, &accepted, m.namespace+"_submitWork", args...); err != nil {
		return fmt.Errorf("%w: %w", errSubmitWork, err)
	}
	if !accepted {
		return errors.New("mining work was rejected")
	}
	fmt.Fprintf(m.output, "accepted: number=%d sealhash=%s\n", work.Number, work.SealHash.TerminalString())
	return nil
}

func isWorkUnavailable(err error) bool {
	var rpcErr rpc.Error
	return errors.As(err, &rpcErr) && rpcErr.ErrorCode() == mining.MiningWorkUnavailableCode
}

func isRetryableRPCError(err error) bool {
	// JSON-RPC method not found means the endpoint doesn't serve the mining method.
	var rpcErr rpc.Error
	if errors.As(err, &rpcErr) && rpcErr.ErrorCode() == -32601 {
		return false
	}
	return errors.Is(err, errGetWork) || errors.Is(err, errSubmitWork)
}
