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

//go:build unix

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math/big"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/cmd/utils"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/config"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/ethereum/go-ethereum/rpc"
)

func TestMine(t *testing.T) {
	cfg, err := config.LoadMaster("../../qkc/config/dev/master.toml")
	if err != nil {
		t.Fatal(err)
	}
	// Use the dev genesis with an external Ethash miner on the first shard.
	shard := ethconfig.Defaults
	shard.Genesis, shard.NetworkId, shard.SyncMode = cfg.Slaves[0].Genesis, cfg.NetworkID, ethconfig.FullSync
	shard.DatabaseCache, shard.TrieCleanCache, shard.TrieDirtyCache, shard.SnapshotCache = 16, 16, 16, 0
	qkcConfig := shard.Genesis.Config.QuarkChain
	qkcConfig.ConsensusType = params.ConsensusEthash
	genesis, err := root.BuildRootGenesis(cfg.Genesis, cfg.ShardGeneses())
	if err != nil {
		t.Fatal(err)
	}
	stack, err := node.New(&node.Config{
		Name: "geth", P2P: cfg.Node.P2P,
		RemoteMining: true,
		HTTPHost:     "127.0.0.1", HTTPModules: []string{"eth", "qkc"},
	})
	if err != nil {
		t.Fatal(err)
	}
	defer stack.Close()
	backend, err := eth.NewQKCBackendWithMockClient(stack, &shard)
	if err != nil {
		t.Fatal(err)
	}
	if err := stack.Start(); err != nil {
		t.Fatal(err)
	}
	if err := backend.Init(genesis); err != nil {
		t.Fatal(err)
	}
	coinbase := common.Address{0xaa}
	client, err := rpc.DialHTTP(stack.HTTPEndpoint())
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
	if err := app.Run([]string{"cluster", "mine", "--rpc", stack.HTTPEndpoint(), "--coinbase", coinbase.Hex()}); err != nil {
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

func TestMineInvalidCoinbase(t *testing.T) {
	app := newApp()
	err := app.Run([]string{"cluster", "mine", "--coinbase", "invalid"})
	if err == nil || !strings.Contains(err.Error(), "invalid coinbase") {
		t.Fatalf("invalid coinbase accepted: %v", err)
	}
}

type testRootMiningAPI struct {
	round atomic.Uint64
	stop  context.CancelCauseFunc
}

type unavailableWork struct{}

func (unavailableWork) Error() string  { return "work unavailable" }
func (unavailableWork) ErrorCode() int { return mining.MiningWorkUnavailableCode }

func (api *testRootMiningAPI) GetWork(coinbase *common.Address) (*mining.RPCMiningWork, error) {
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
	if round < 2 { // The last block has no staking discount.
		work.DiffDivider = 100
	}
	return work, nil
}

func (api *testRootMiningAPI) SubmitWork(hash common.Hash, _ types.BlockNonce, _ common.Hash, signature *hexutil.Bytes) (bool, error) {
	round := api.round.Load()
	if hash != (common.Hash{byte(round + 1)}) {
		return false, fmt.Errorf("unexpected work hash %s", hash)
	}
	if round < 2 {
		if signature == nil {
			return false, errors.New("missing signature for discounted work")
		}
		key, err := crypto.SigToPub(hash[:], *signature)
		if err != nil || crypto.PubkeyToAddress(*key) != utils.DeveloperAddr {
			return false, errors.New("work was not signed by the Geth developer account")
		}
	} else if signature != nil {
		return false, errors.New("unexpected signature for full-difficulty work")
	}
	api.round.Add(1)
	if round == 0 {
		return false, unavailableWork{}
	}
	return true, nil
}

func TestMineRootLoop(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	ctx, stop := context.WithCancelCause(ctx)
	defer stop(nil)
	api := &testRootMiningAPI{stop: stop}
	server := rpc.NewServer()
	defer server.Stop()
	if err := server.RegisterName("root", api); err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	defer http.Close()
	var output bytes.Buffer
	app := newApp()
	app.Writer = &output
	if err := app.RunContext(ctx, []string{"cluster", "mine", "--root", "--loop", "--rpc", http.URL}); err != nil {
		t.Fatalf("mine: %v\n%s", err, &output)
	}
	if api.round.Load() != 3 || strings.Count(output.String(), "accepted:") != 2 || !strings.Contains(output.String(), " difficulty=1\n") {
		t.Fatalf("expected a retry, a discounted block and a full-difficulty block:\n%s", &output)
	}
}
