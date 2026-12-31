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
	"math/big"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	posw "github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
)

func checkMine(t *testing.T, masterPath, endpoint string) {
	cfg, err := config.LoadMaster(masterPath)
	if err != nil {
		t.Fatal(err)
	}
	qkcConfig := cfg.Slaves[0].Genesis.Config.QuarkChain
	if qkcConfig.ConsensusType != params.ConsensusEthash {
		t.Fatal("mining test requires an Ethash shard")
	}
	coinbase := common.Address{0xaa}
	client, err := rpc.DialHTTP(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	defer client.Close()
	var balanceBefore hexutil.Big
	if err := client.Call(&balanceBefore, "eth_getBalance", coinbase, "0x0"); err != nil {
		t.Fatal(err)
	}
	t.Logf("Coinbase before mining: address=%s balance=%s wei CoinbaseAmount=%s wei rewardTaxRate=%s", coinbase, balanceBefore.ToInt(), qkcConfig.PoSW.CoinbaseAmount, qkcConfig.RewardTaxRate)
	var output bytes.Buffer
	app := newApp()
	app.Writer = &output
	t.Logf("Starting CPU mining client: coinbase=%s", coinbase)
	if err := app.RunContext(t.Context(), []string{"cluster", "mine", "--rpc", endpoint, "--coinbase", coinbase.Hex()}); err != nil {
		t.Fatalf("mine: %v\n%s", err, &output)
	}
	t.Logf("Mining client completed:\n%s", &output)
	var head *types.Header
	if err := client.Call(&head, "eth_getBlockByNumber", "latest", false); err != nil {
		t.Fatal(err)
	}
	if head == nil || head.Number.Uint64() != 1 || head.Coinbase != coinbase || head.QKCDifficulty().Cmp(common.Big1) <= 0 {
		t.Fatalf("client did not mine the expected block: %+v", head)
	}
	t.Logf("Verified imported block: number=%s hash=%s coinbase=%s difficulty=%s", head.Number, head.Hash().TerminalString(), head.Coinbase, head.QKCDifficulty())
	extra, err := head.QKCExtra()
	if err != nil || extra.MixHash == (common.Hash{}) {
		t.Fatalf("missing Ethash seal: %v", err)
	}
	t.Logf("Confirmed imported seal: nonce=%d mixHash=%s", extra.Nonce.Uint64(), extra.MixHash.TerminalString())
	// With no transactions or fees, the balance increase must equal the subsidy
	// after epoch decay and reward tax, each rounded down separately.
	if head.TxHash != types.EmptyTxsHash || head.GasUsed != 0 {
		t.Fatal("reward check requires an empty block without transaction fees")
	}
	var balanceAfter hexutil.Big
	if err := client.Call(&balanceAfter, "eth_getBalance", coinbase, hexutil.EncodeBig(head.Number)); err != nil {
		t.Fatal(err)
	}
	subsidy := qkcConfig.PoSW.BlockRewardAt(head.Number)
	wantReward := qkcConfig.AfterTax(subsidy)
	credited := new(big.Int).Sub(balanceAfter.ToInt(), balanceBefore.ToInt())
	if credited.Cmp(wantReward) != 0 {
		t.Fatalf("coinbase reward mismatch: before=%s after=%s credited=%s want=%s wei", balanceBefore.ToInt(), balanceAfter.ToInt(), credited, wantReward)
	}
	t.Logf("Verified coinbase reward: subsidyAfterDecay=%s expected=%s credited=%s balanceAfter=%s (wei)", subsidy, wantReward, credited, balanceAfter.ToInt())
}

func TestMineRequiresRPC(t *testing.T) {
	for _, args := range [][]string{{"cluster", "mine"}, {"cluster", "mine", "--root"}} {
		err := newApp().Run(args)
		if err == nil || !strings.Contains(err.Error(), "rpc") {
			t.Fatalf("%v: expected missing --rpc error, got %v", args, err)
		}
	}
}

func TestMineInvalidCoinbase(t *testing.T) {
	app := newApp()
	err := app.Run([]string{"cluster", "mine", "--rpc", "http://localhost", "--coinbase", "invalid"})
	if err == nil || !strings.Contains(err.Error(), "invalid coinbase") {
		t.Fatalf("invalid coinbase accepted: %v", err)
	}
}

func TestMineInvalidPrivateKey(t *testing.T) {
	args := []string{"cluster", "mine", "--rpc", "http://localhost", "--privateKey", "0x01"}
	if err := newApp().Run(args); err == nil || !strings.Contains(err.Error(), "--privateKey requires --root") {
		t.Fatalf("expected shard mining to reject --privateKey, got %v", err)
	}
	if err := newApp().Run(append(args, "--root")); err == nil || !strings.Contains(err.Error(), "invalid --privateKey") {
		t.Fatalf("expected root mining to reject a short key, got %v", err)
	}
}

type testMiningAPI struct {
	signer         common.Address
	round          atomic.Uint64
	submissions    atomic.Uint64
	firstSubmitErr error
	stop           context.CancelCauseFunc
}

type unavailableWork struct{}

func (unavailableWork) Error() string  { return "work unavailable" }
func (unavailableWork) ErrorCode() int { return mining.MiningWorkUnavailableCode }

func (api *testMiningAPI) GetWork(coinbase *common.Address) (*mining.RPCMiningWork, error) {
	if coinbase != nil {
		return nil, fmt.Errorf("expected the server to choose the coinbase, got %v", *coinbase)
	}
	round := api.round.Load()
	if round >= 3 {
		// Interrupt the next HTTP request after both blocks have been accepted.
		api.stop(errors.New("interrupt signal received"))
		return nil, unavailableWork{}
	}
	work := &mining.RPCMiningWork{
		SealHash:   common.Hash{byte(round + 1)},
		Number:     hexutil.Uint64(round + 1),
		Difficulty: (*hexutil.Big)(big.NewInt(100)),
	}
	if api.signer != (common.Address{}) && round < 2 { // Only the first two root candidates have a discount.
		work.DiffDivider = 100
	}
	return work, nil
}

func (api *testMiningAPI) SubmitWork(hash common.Hash, _ types.BlockNonce, _ common.Hash, signature *hexutil.Bytes) (bool, error) {
	api.submissions.Add(1)
	round := api.round.Load()
	if hash != (common.Hash{byte(round + 1)}) {
		return false, fmt.Errorf("unexpected work hash %s", hash)
	}
	if api.signer != (common.Address{}) && round < 2 {
		if signature == nil {
			return false, errors.New("missing signature for discounted work")
		}
		key, err := crypto.SigToPub(hash[:], *signature)
		if err != nil || crypto.PubkeyToAddress(*key) != api.signer {
			return false, fmt.Errorf("work was not signed by %s", api.signer)
		}
	} else if signature != nil {
		return false, errors.New("unexpected signature for full-difficulty work")
	}
	api.round.Add(1)
	if round == 0 {
		return false, api.firstSubmitErr
	}
	return true, nil
}

func TestMineShardLoop(t *testing.T) {
	checkMineLoop(t, "shard", common.Address{})
}

func TestMineReconnect(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	api := &testMiningAPI{stop: stop, firstSubmitErr: errors.New("report block to master: connection closed")}
	server := rpc.NewServer()
	defer server.Stop()
	if err := server.RegisterName("shard", api); err != nil {
		t.Fatal(err)
	}
	var requests atomic.Int32
	endpoint := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		// During shutdown the node can remove its RPC handler before closing the port.
		switch requests.Add(1) {
		case 1:
			http.NotFound(w, r)
			return
		case 2:
			panic(http.ErrAbortHandler)
		}
		before := api.round.Load()
		reply := httptest.NewRecorder()
		server.ServeHTTP(reply, r)
		if before == 1 && api.round.Load() == 2 {
			// The node accepted block 2 but the miner never saw the reply.
			panic(http.ErrAbortHandler)
		}
		w.Write(reply.Body.Bytes())
	}))
	defer endpoint.Close()

	var output bytes.Buffer
	app := newApp()
	app.Writer = &output
	if err := app.RunContext(ctx, []string{"cluster", "mine", "--loop", "--rpc", endpoint.URL}); err != nil {
		t.Fatalf("mine: %v\n%s", err, &output)
	}
	// The initial outage, the shard's reporting error and the lost reply are separate failures.
	if strings.Count(output.String(), "mining RPC failed") != 3 || strings.Count(output.String(), "mining RPC recovered") != 3 {
		t.Fatalf("expected one log pair per outage:\n%s", &output)
	}
	if api.submissions.Load() != 3 || !strings.Contains(output.String(), "accepted: number=3 ") {
		t.Fatalf("miner did not resume with fresh work:\n%s", &output)
	}
}

func TestMineRPCFailure(t *testing.T) {
	ctx, stop := context.WithCancelCause(t.Context())
	defer stop(nil)
	server := rpc.NewServer()
	defer server.Stop()
	// Only shard mining is enabled. Its first submission returns false without an RPC error.
	if err := server.RegisterName("shard", &testMiningAPI{stop: stop}); err != nil {
		t.Fatal(err)
	}
	endpoint := httptest.NewServer(server)
	defer endpoint.Close()
	args := []string{"cluster", "mine", "--rpc", endpoint.URL}
	err := newApp().Run(append(args, "--loop", "--root"))
	var rpcErr rpc.Error
	if !errors.As(err, &rpcErr) || rpcErr.ErrorCode() != -32601 {
		t.Fatalf("expected missing mining RPC to stop the loop, got %v", err)
	}
	if err := newApp().RunContext(ctx, append(args, "--loop")); err == nil || !strings.Contains(err.Error(), "mining work was rejected") {
		t.Fatalf("expected a rejected seal to stop the loop, got %v", err)
	}
	endpoint.Close()
	if err := newApp().Run(args); !errors.Is(err, syscall.ECONNREFUSED) {
		t.Fatalf("expected single-block mining to fail on connection refusal, got %v", err)
	}
}

func TestMineFutureWork(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		api := new(testMiningAPI)
		api.round.Store(1) // Skip the simulated stale submission.
		server := rpc.NewServer()
		defer server.Stop()
		if err := server.RegisterName("shard", api); err != nil {
			t.Fatal(err)
		}
		client := rpc.DialInProc(server)
		defer client.Close()
		pow := &posw.PoSW{EthashVerifier: posw.NewEthashVerifier()}
		defer pow.Close()
		miner := rpcMiner{client: client, pow: pow, namespace: "shard", output: io.Discard}

		// A parent at the 15-second limit makes its child too early to import.
		work, err := miner.getWork(t.Context())
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		work.Time = hexutil.Uint64(start.Unix() + 16)
		ctx, cancel := context.WithTimeout(t.Context(), time.Second)
		defer cancel()
		if _, err := miner.mineWork(ctx, work, nil); !errors.Is(err, context.DeadlineExceeded) {
			t.Fatalf("expected deadline before submission, got %v", err)
		}
		if elapsed := time.Since(start); elapsed != time.Second || api.round.Load() != 1 {
			t.Fatalf("interrupted after %v, round=%d", elapsed, api.round.Load())
		}
		if _, err := miner.mineWork(t.Context(), work, nil); err != nil {
			t.Fatal(err)
		}
		if now := time.Now().Unix(); now != int64(work.Time) || api.round.Load() != 2 {
			t.Fatalf("submitted at %d for timestamp %d, round=%d", now, work.Time, api.round.Load())
		}
	})
}

func TestMineRootLoop(t *testing.T) {
	checkMineLoop(t, "root", utils.DeveloperAddr, "--root")
}

func TestMineRootPrivateKey(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	checkMineLoop(t, "root", crypto.PubkeyToAddress(key.PublicKey), "--root", "--privateKey", hexutil.Encode(crypto.FromECDSA(key)))
}

func checkMineLoop(t *testing.T, namespace string, signer common.Address, flags ...string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	api := &testMiningAPI{signer: signer, stop: stop, firstSubmitErr: unavailableWork{}}
	server := rpc.NewServer()
	defer server.Stop()
	if err := server.RegisterName(namespace, api); err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	defer http.Close()
	var output bytes.Buffer
	app := newApp()
	app.Writer = &output
	args := []string{"cluster", "mine", "--loop", "--rpc", http.URL}
	if err := app.RunContext(ctx, append(args, flags...)); err != nil {
		t.Fatalf("mine: %v\n%s", err, &output)
	}
	if api.round.Load() != 3 || strings.Count(output.String(), "accepted:") != 2 {
		t.Fatalf("expected a retry and two accepted blocks:\n%s", &output)
	}
	if strings.Contains(output.String(), " difficulty=1\n") != (namespace == "root") {
		t.Fatalf("unexpected %s mining difficulty:\n%s", namespace, &output)
	}
}
