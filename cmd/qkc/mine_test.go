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

import (
	"bytes"
	"context"
	"fmt"
	"math/big"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/keystore"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/naoina/toml"
	"github.com/urfave/cli/v2"
)

type testRootMiningAPI struct {
	signer   common.Address
	round    atomic.Uint64
	accepted chan common.Hash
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
		return nil, unavailableWork{}
	}
	return &mining.RPCMiningWork{
		SealHash:    common.Hash{byte(round + 1)},
		Number:      hexutil.Uint64(round + 1),
		Difficulty:  (*hexutil.Big)(big.NewInt(100)),
		DiffDivider: 100,
	}, nil
}

func (api *testRootMiningAPI) SubmitWork(hash common.Hash, _ types.BlockNonce, _ common.Hash, signature hexutil.Bytes) (bool, error) {
	round := api.round.Load()
	if hash != (common.Hash{byte(round + 1)}) {
		return false, fmt.Errorf("unexpected work hash %s", hash)
	}
	key, err := crypto.SigToPub(hash[:], signature)
	if err != nil || crypto.PubkeyToAddress(*key) != api.signer {
		return false, fmt.Errorf("work was not signed by the configured signer")
	}
	api.round.Add(1)
	if round == 0 {
		return false, unavailableWork{}
	}
	api.accepted <- hash
	return true, nil
}

func TestMineRootLoop(t *testing.T) {
	dir := t.TempDir()
	keys := keystore.NewKeyStore(dir, keystore.LightScryptN, keystore.LightScryptP)
	signer, err := keys.NewAccount("test-password")
	if err != nil {
		t.Fatal(err)
	}
	passwordFile := filepath.Join(dir, "password")
	if err := os.WriteFile(passwordFile, []byte("test-password\n"), 0600); err != nil {
		t.Fatal(err)
	}
	api := &testRootMiningAPI{signer: signer.Address, accepted: make(chan common.Hash, 2)}
	server := rpc.NewServer()
	defer server.Stop()
	if err := server.RegisterName("root", api); err != nil {
		t.Fatal(err)
	}
	http := httptest.NewServer(server)
	defer http.Close()
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()
	var output bytes.Buffer
	app := &cli.App{Commands: []*cli.Command{mineCommand}, Writer: &output}
	done := make(chan error, 1)
	go func() {
		done <- app.RunContext(ctx, []string{"qkc", "mine", "--root", "--loop", "--rpc", http.URL,
			"--signer-keystore", signer.URL.Path, "--signer-password-file", passwordFile})
	}()
	for _, want := range []common.Hash{{2}, {3}} {
		select {
		case hash := <-api.accepted:
			if hash != want {
				t.Fatalf("accepted work %s, want %s", hash, want)
			}
		case err := <-done:
			t.Fatalf("miner stopped before accepting %s: %v\n%s", want, err, &output)
		case <-ctx.Done():
			t.Fatal("miner did not submit both blocks:", ctx.Err())
		}
	}
	cancel()
	select {
	case err := <-done:
		if err != nil {
			t.Fatalf("stop miner: %v\n%s", err, &output)
		}
	case <-time.After(5 * time.Second):
		t.Fatal("miner did not stop after cancellation")
	}
}

func m1TestConfig(t *testing.T, chainID int) string {
	t.Helper()
	data, err := os.ReadFile(fmt.Sprintf("../../qkc/config/devnet/slave-%d.toml", chainID))
	if err != nil {
		t.Fatal(err)
	}
	dir := t.TempDir()
	text := string(data)
	text = strings.Replace(text, "[Eth]", "[Eth]\nDatabaseCache = 16\nTrieCleanCache = 16\nTrieDirtyCache = 16\nSnapshotCache = 0", 1)
	text = strings.Replace(text, fmt.Sprintf("DataDir = %q", fmt.Sprintf("./qkc-data/devnet/shard-%d", chainID)), fmt.Sprintf("DataDir = %q", dir), 1)
	text = strings.Replace(text, fmt.Sprintf("IPCPath = %q", fmt.Sprintf("qkc-shard-%d.ipc", chainID)), `IPCPath = ""`, 1)
	text = strings.Replace(text, fmt.Sprintf("HTTPPort = %d", 18545+chainID-100001), "HTTPPort = 0", 1)
	path := filepath.Join(dir, "slave.toml")
	if err := os.WriteFile(path, []byte(text), 0600); err != nil {
		t.Fatal(err)
	}
	return path
}

func TestMine(t *testing.T) {
	path := m1TestConfig(t, 100001)
	data, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	var config struct {
		Node node.Config
		Eth  ethconfig.Config
	}
	decoder := toml.Config{NormFieldName: func(_ reflect.Type, key string) string { return key }}
	if err := decoder.Unmarshal(data, &config); err != nil {
		t.Fatal(err)
	}
	qkcConfig := config.Eth.Genesis.Config.QuarkChain
	stack, backend, err := startM1Shard(path)
	if err != nil {
		t.Fatal(err)
	}
	defer stack.Close()
	root, err := initM1Shards([]*eth.Ethereum{backend})
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("Loaded POW_ETHASH fixture: chain=%s genesisDifficulty=%s R0=%s", config.Eth.Genesis.Config.ChainID, config.Eth.Genesis.Mixhash.Big(), root.Hash().TerminalString())
	t.Logf("Initialized shard at R0: rpc=%s", stack.HTTPEndpoint())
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
	app := &cli.App{Commands: []*cli.Command{mineCommand}, Writer: &output}
	t.Logf("Starting CPU mining client: coinbase=%s", coinbase)
	if err := app.Run([]string{"qkc", "mine", "--rpc", stack.HTTPEndpoint(), "--coinbase", coinbase.Hex()}); err != nil {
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
	app := &cli.App{Commands: []*cli.Command{mineCommand}}
	err := app.Run([]string{"qkc", "mine", "--coinbase", "invalid"})
	if err == nil || !strings.Contains(err.Error(), "invalid coinbase") {
		t.Fatalf("invalid coinbase accepted: %v", err)
	}
}

func TestM1RejectsNonGenesisShard(t *testing.T) {
	start := func(t *testing.T, path string) *eth.Ethereum {
		t.Helper()
		stack, backend, err := startM1Shard(path)
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { stack.Close() })
		return backend
	}
	minedPath := m1TestConfig(t, 100002) // Simulated PoW.
	var minedHead common.Hash
	if !t.Run("mine one block", func(t *testing.T) {
		backend := start(t, minedPath)
		if _, err := initM1Shards([]*eth.Ethereum{backend}); err != nil {
			t.Fatal(err)
		}
		miner := backend.PoWMiner()
		work, err := miner.GetWork(t.Context(), common.Address{0xaa})
		if err != nil {
			t.Fatal(err)
		}
		if err := miner.SubmitWork(work.SealHash, types.BlockNonce{}, common.Hash{}); err != nil {
			t.Fatal(err)
		}
		minedHead = backend.BlockChain().CurrentBlock().Hash()
	}) {
		return
	}

	fresh := start(t, m1TestConfig(t, 100001))
	mined := start(t, minedPath)
	_, err := initM1Shards([]*eth.Ethereum{fresh, mined})
	if err == nil || !strings.Contains(err.Error(), "shard 100002 is at block 1") {
		t.Fatalf("expected startup to reject the mined shard, got %v", err)
	}
	if tip := fresh.Shard().RootTip(); tip != (common.Hash{}) {
		t.Fatalf("first shard initialized with root %s", tip)
	}
	if head := mined.BlockChain().CurrentBlock().Hash(); head != minedHead {
		t.Fatalf("mined shard head changed from %s to %s", minedHead, head)
	}
}
