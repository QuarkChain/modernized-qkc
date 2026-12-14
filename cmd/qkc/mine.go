// Copyright 2026 The go-ethereum Authors
// This file is part of go-ethereum.
//
// go-ethereum is free software: you can redistribute it and/or modify
// it under the terms of the GNU General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// go-ethereum is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU General Public License for more details.
//
// You should have received a copy of the GNU General Public License
// along with go-ethereum. If not, see <http://www.gnu.org/licenses/>.

package main

// TEST ONLY.
// This CPU miner fetches work and submits Ethash seals over RPC.
// It mines one shard block by default, one root block with --root,
// or root blocks continuously with --root --loop.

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

	"github.com/ethereum/go-ethereum/accounts/keystore"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/console/prompt"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/urfave/cli/v2"
)

var mineCommand = &cli.Command{
	Name:  "mine",
	Usage: "Mine QKC blocks over RPC with a CPU Ethash client",
	Flags: []cli.Flag{
		&cli.StringFlag{Name: "rpc", Value: "http://127.0.0.1:18545", Usage: "Mining RPC endpoint (default with --root: http://127.0.0.1:18391)"},
		&cli.StringFlag{Name: "coinbase", Value: "0x2222222222222222222222222222222222222222", Usage: "Mining reward recipient"},
		&cli.BoolFlag{Name: "root", Usage: "Mine a root block using the master RPC"},
		&cli.BoolFlag{Name: "loop", Usage: "Keep mining root blocks until stopped (requires --root)"},
		&cli.PathFlag{Name: "signer-keystore", Usage: "Encrypted keystore file for the root PoSW signer"},
		&cli.PathFlag{Name: "signer-password-file", Usage: "Password file for the root PoSW signer"},
	},
	Action: runMine,
}

func runMine(ctx *cli.Context) error {
	if ctx.NArg() != 0 {
		return errors.New("mine takes no positional arguments")
	}
	root, loop := ctx.Bool("root"), ctx.Bool("loop")
	keyFile, passwordFile := ctx.Path("signer-keystore"), ctx.Path("signer-password-file")
	if !root && (loop || keyFile != "" || passwordFile != "") {
		return errors.New("--loop and signer options require --root")
	}
	if keyFile == "" && passwordFile != "" {
		return errors.New("--signer-password-file requires --signer-keystore")
	}
	var coinbase *common.Address
	if !root || ctx.IsSet("coinbase") {
		address := ctx.String("coinbase")
		if !common.IsHexAddress(address) {
			return errors.New("invalid coinbase address")
		}
		parsed := common.HexToAddress(address)
		coinbase = &parsed
	}
	var signer *ecdsa.PrivateKey
	if keyFile != "" {
		var err error
		signer, err = loadMiningSigner(keyFile, passwordFile)
		if err != nil {
			return err
		}
	}
	endpoint, namespace := ctx.String("rpc"), "qkc"
	if root {
		namespace = "root"
		if !ctx.IsSet("rpc") {
			endpoint = "http://127.0.0.1:18391"
		}
	}
	signalCtx, stop := signal.NotifyContext(ctx.Context, os.Interrupt, syscall.SIGTERM)
	defer stop()
	client, err := rpc.DialContext(signalCtx, endpoint)
	if err != nil {
		return err
	}
	defer client.Close()
	// SearchNonce only needs the Ethash cache; mining parameters come from RPC.
	pow := &posw.PoSW{EthashVerifier: posw.NewEthashVerifier()}
	defer pow.Close()
	miner := &rpcMiner{client: client, pow: pow, namespace: namespace, coinbase: coinbase, signer: signer, output: ctx.App.Writer}
	err = miner.mine(signalCtx, loop)
	if loop && signalCtx.Err() == context.Canceled && errors.Is(err, context.Canceled) {
		return nil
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

func (m *rpcMiner) mine(ctx context.Context, loop bool) error {
	var refresh <-chan time.Time
	if loop {
		ticker := time.NewTicker(2 * time.Second)
		defer ticker.Stop()
		refresh = ticker.C
	}
	var work *mining.RPCMiningWork
	for ctx.Err() == nil {
		if work == nil {
			fetched, err := m.getWork(ctx)
			if err != nil {
				if !loop || !isWorkUnavailable(err) {
					return err
				}
				select {
				case <-ctx.Done():
					return ctx.Err()
				case <-refresh:
					continue
				}
			}
			work = fetched
		}
		next, err := m.mineWork(ctx, work, refresh)
		if !loop || (err != nil && !isWorkUnavailable(err)) {
			return err
		}
		work = next
	}
	return ctx.Err()
}

func (m *rpcMiner) getWork(ctx context.Context) (*mining.RPCMiningWork, error) {
	var work mining.RPCMiningWork
	if err := m.client.CallContext(ctx, &work, m.namespace+"_getWork", m.coinbase); err != nil {
		return nil, fmt.Errorf("get work: %w", err)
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
		if nonce, mixHash, ok := m.pow.SearchNonce(searchCtx, uint64(work.Number), work.SealHash, difficulty, rand.Uint64()); ok {
			found <- seal{nonce, mixHash}
		}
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
		return fmt.Errorf("submit work: %w", err)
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

func loadMiningSigner(keyFile, passwordFile string) (*ecdsa.PrivateKey, error) {
	keyJSON, err := os.ReadFile(keyFile)
	if err != nil {
		return nil, fmt.Errorf("read signer keystore: %w", err)
	}
	var password string
	if passwordFile == "" {
		password, err = prompt.Stdin.PromptPassword("Root PoSW signer password: ")
		if err != nil {
			return nil, fmt.Errorf("read signer password: %w", err)
		}
	} else {
		data, err := os.ReadFile(passwordFile)
		if err != nil {
			return nil, fmt.Errorf("read signer password: %w", err)
		}
		password = strings.TrimRight(string(data), "\r\n")
	}
	key, err := keystore.DecryptKey(keyJSON, password)
	if err != nil {
		return nil, fmt.Errorf("decrypt signer keystore: %w", err)
	}
	return key.PrivateKey, nil
}
