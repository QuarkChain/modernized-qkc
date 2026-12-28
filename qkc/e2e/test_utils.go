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

package e2e

import (
	"bytes"
	"context"
	"crypto/ecdsa"
	"errors"
	"fmt"
	"math/big"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"syscall"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/accounts/abi"
	"github.com/ethereum/go-ethereum/accounts/abi/bind/v2"
	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/core/types"
	"github.com/ethereum/go-ethereum/core/vm"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/ethclient"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	clustertest "github.com/ethereum/go-ethereum/qkc/test"
	"github.com/ethereum/go-ethereum/rlp"
	"github.com/ethereum/go-ethereum/rpc"
	"github.com/naoina/toml"
	"github.com/stretchr/testify/require"
)

// The dev preset has two shards. Chain ID zero denotes the master.
const shardA, shardB = 110001, 110002

// e2eCluster holds one deployment and its RPC endpoints across process restarts.
type e2eCluster struct {
	executable string
	dir        string
	logPath    string // Log of the most recent start.
	rootRPC    string
	shardRPC   map[uint64]string
}

// TestMain owns the build directory and shares the result across fixture calls.
var clusterExecutable func() (string, error)

// nodeOverride edits the genesis and QuarkChain rules before the TOML is written.
type nodeOverride func(chainID uint64, genesis, rules map[string]any)

func useSimulatedMining(_ uint64, _, rules map[string]any) {
	rules["ConsensusType"] = string(params.ConsensusSimulate)
}

// startSingleCluster starts the scenario clock after the shared binaries are built.
func startSingleCluster(t *testing.T, configure ...nodeOverride) (context.Context, *e2eCluster) {
	t.Helper()
	// Apply the single-cluster default first so the PoSW test can select Ethash
	// for the root and shard A while shard B keeps simulated mining.
	configure = append([]nodeOverride{useSimulatedMining}, configure...)
	cluster := newE2EClusters(t, 1, false, configure)[0]
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	t.Cleanup(cancel)
	cluster.start(t)
	return ctx, cluster
}

// newE2EClusters gives each cluster its own ports and data directories.
// Clusters use Ethash by default. Pass useSimulatedMining to simulate mining
// on all nodes, including when the masters need to peer with each other.
func newE2EClusters(t *testing.T, count int, enableP2P bool, configure []nodeOverride, extraChainIDs ...uint64) []*e2eCluster {
	t.Helper()
	executable, err := clusterExecutable()
	if err != nil {
		t.Fatal(err)
	}
	return newE2EClustersWithBinary(t, count, executable, enableP2P, configure, extraChainIDs...)
}

func newE2EClustersWithBinary(t *testing.T, count int, executable string, enableP2P bool, configure []nodeOverride, extraChainIDs ...uint64) []*e2eCluster {
	t.Helper()
	dir := t.TempDir()
	// All clusters in the test use the same shard genesis for each chain ID.
	// Prepare the templates once, before assigning cluster-specific ports and paths.
	templateDir := filepath.Join("..", "..", "qkc", "config", "dev")
	if len(extraChainIDs) > 0 {
		templateDir = prepareExtendedConfigs(t, templateDir, extraChainIDs)
	}
	chainIDs := append([]uint64{0, shardA, shardB}, extraChainIDs...) // chain ID 0 denotes the master
	// Reserve a master P2P port when the test connects another cluster or a test peer.
	portsPerCluster := 2 * len(chainIDs)
	if enableP2P {
		portsPerCluster++
	}
	ports := clustertest.ReservePorts(t, portsPerCluster*count)
	clusters := make([]*e2eCluster, count)
	for i := range clusters {
		var p2pPort int
		if enableP2P {
			p2pPort, ports = ports[0], ports[1:]
		}
		clusterDir := filepath.Join(dir, strconv.Itoa(i))
		if err := os.Mkdir(clusterDir, 0700); err != nil {
			t.Fatal(err)
		}
		cluster := &e2eCluster{
			executable: executable,
			dir:        clusterDir,
			shardRPC:   make(map[uint64]string),
		}
		// Write the master and its shard TOMLs side by side so the master can
		// resolve ShardConfigs relative to its own file in this cluster.
		for _, id := range chainIDs {
			file := e2eConfigFile(id)
			privatePort, httpPort := ports[0], ports[1]
			ports = ports[2:]
			dataDir := filepath.Join(clusterDir, strings.TrimSuffix(file, ".toml"))
			template, err := os.ReadFile(filepath.Join(templateDir, file))
			if err != nil {
				t.Fatal(err)
			}
			contents, err := e2eNodeConfig(template, id, dataDir, privatePort, httpPort, p2pPort, configure...)
			if err != nil {
				t.Fatalf("configure %s: %v", file, err)
			}
			endpoint := fmt.Sprintf("http://127.0.0.1:%d", httpPort)
			if id == 0 {
				cluster.rootRPC = endpoint
			} else {
				cluster.shardRPC[id] = endpoint
			}
			if err := os.WriteFile(filepath.Join(clusterDir, file), contents, 0600); err != nil {
				t.Fatal(err)
			}
		}
		clusters[i] = cluster
	}
	return clusters
}

// startClusterPair starts the configured clusters and connects B to A at root block 1.
func startClusterPair(t *testing.T, a, b *e2eCluster) (context.Context, *poswshard.PoSW) {
	t.Helper()
	a.start(t)
	b.start(t)
	ctx, cancel := context.WithTimeout(t.Context(), 2*time.Minute)
	t.Cleanup(cancel)
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	t.Cleanup(func() { require.NoError(t, pow.Close()) })
	root := a.mineBlock(ctx, t, pow, 0, 1)
	b.setPeer(t, a, true)
	b.waitForRootDelivery(ctx, t, root)
	return ctx, pow
}

// startE2EClusters starts isolated clusters and shares a test miner across them.
func startE2EClusters(t *testing.T, count int, rootPoSW *params.PoSWConfig) (context.Context, []*e2eCluster, *poswshard.PoSW) {
	t.Helper()
	var configure []nodeOverride
	if rootPoSW != nil {
		configure = append(configure, func(chainID uint64, _, rules map[string]any) {
			if chainID == 0 {
				posw, ok := rules["PoSW"].(map[string]any)
				require.True(t, ok, "missing root PoSW config")
				posw["AdjustmentCutoff"] = rootPoSW.AdjustmentCutoff
				posw["AdjustmentFactor"] = rootPoSW.AdjustmentFactor
				posw["MinimumDifficulty"] = rootPoSW.MinimumDifficulty.String()
			}
		})
	}
	return startConfiguredClusters(t, newE2EClusters(t, count, true, configure))
}

func startConfiguredClusters(t *testing.T, clusters []*e2eCluster) (context.Context, []*e2eCluster, *poswshard.PoSW) {
	t.Helper()
	for _, cluster := range clusters {
		cluster.start(t)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 3*time.Minute)
	t.Cleanup(cancel)
	pow := &poswshard.PoSW{EthashVerifier: poswshard.NewEthashVerifier()}
	t.Cleanup(func() {
		if err := pow.Close(); err != nil {
			t.Error(err)
		}
	})
	return ctx, clusters, pow
}

// e2eNodeConfig applies the scenario's overrides to the dev preset before writing TOML.
func e2eNodeConfig(template []byte, chainID uint64, dataDir string, privatePort, httpPort, p2pPort int, configure ...nodeOverride) ([]byte, error) {
	var config map[string]any
	if err := toml.Unmarshal(template, &config); err != nil {
		return nil, err
	}
	node, ok := config["Node"].(map[string]any)
	if !ok {
		return nil, errors.New("missing [Node] table")
	}
	node["DataDir"] = dataDir
	// Test data directories can exceed the Unix socket path limit. Use loopback HTTP for RPC.
	node["IPCPath"] = ""
	node["HTTPHost"] = "127.0.0.1"
	node["PrivatePort"] = privatePort
	node["HTTPPort"] = httpPort
	node["StartLocalMining"] = false

	if chainID == 0 && p2pPort != 0 {
		modules, _ := node["HTTPModules"].([]any)
		node["HTTPModules"] = append(modules, "admin")
		p2pConfig, ok := node["P2P"].(map[string]any)
		if !ok {
			return nil, errors.New("missing [Node.P2P] table")
		}
		p2pConfig["ListenAddr"] = fmt.Sprintf("127.0.0.1:%d", p2pPort)
		p2pConfig["NAT"] = "extip:127.0.0.1"
		p2pConfig["MaxPeers"] = 8
		p2pConfig["NoDial"] = false
	} else if chainID != 0 {
		modules, _ := node["HTTPModules"].([]any)
		if p2pPort != 0 {
			// Multi-cluster transaction tests replay shard blocks and inspect the pool.
			modules = append(modules, "admin", "txpool")
		}
		node["HTTPModules"] = append(modules, "debug")
	}
	section := "Eth"
	if chainID == 0 {
		section = "Root"
	}
	chain, _ := config[section].(map[string]any)
	genesis, _ := chain["Genesis"].(map[string]any)
	rules, _ := genesis["Config"].(map[string]any)
	if chainID != 0 {
		rules, _ = rules["QuarkChain"].(map[string]any)
	}
	if rules == nil {
		return nil, fmt.Errorf("missing QuarkChain rules for chain %d", chainID)
	}
	rules["ConsensusType"] = string(params.ConsensusEthash)
	for _, override := range configure {
		override(chainID, genesis, rules)
	}
	return toml.Marshal(config)
}

// e2eConfigFile returns master.toml for chain ID zero and slave-<chainID>.toml for a shard.
func e2eConfigFile(chainID uint64) string {
	if chainID == 0 {
		return "master.toml"
	}
	return fmt.Sprintf("slave-%d.toml", chainID)
}

// readE2EConfig loads a TOML template as nested tables so tests can edit individual keys.
func readE2EConfig(t *testing.T, path string) map[string]any {
	t.Helper()
	data, err := os.ReadFile(path)
	require.NoError(t, err)
	var config map[string]any
	require.NoError(t, toml.Unmarshal(data, &config), "decode %s", path)
	return config
}

// writeE2EConfig writes the edited TOML tables to the given test configuration file.
func writeE2EConfig(t *testing.T, path string, config map[string]any) {
	t.Helper()
	data, err := toml.Marshal(config)
	require.NoError(t, err, "encode %s", path)
	require.NoError(t, os.WriteFile(path, data, 0600))
}

// prepareExtendedConfigs returns a temporary template directory for the expanded set of shards.
func prepareExtendedConfigs(t *testing.T, templateDir string, extraChainIDs []uint64) string {
	t.Helper()
	// 1. Use dev shard 110002 as the template for each new shard's genesis and consensus settings.
	extendedDir := generateExtraShardConfigs(t, filepath.Join(templateDir, "slave-110002.toml"), extraChainIDs)

	// 2. Copy the existing shards into the same directory. The master checks
	// that every shard's genesis lists the same chain IDs in the same order.
	master := readE2EConfig(t, filepath.Join(templateDir, "master.toml"))
	root := master["Root"].(map[string]any)
	files := root["ShardConfigs"].([]any)
	for _, name := range files {
		file := name.(string)
		shard := readE2EConfig(t, filepath.Join(templateDir, file))
		appendShardChainIDs(shard, extraChainIDs)
		writeE2EConfig(t, filepath.Join(extendedDir, file), shard)
	}

	// 3. Register the new filenames so the cluster starts a slave for each extra chain ID.
	for _, id := range extraChainIDs {
		files = append(files, e2eConfigFile(id))
	}
	root["ShardConfigs"] = files
	writeE2EConfig(t, filepath.Join(extendedDir, "master.toml"), master)
	return extendedDir
}

// appendShardChainIDs appends the IDs in the supplied order to the shard's genesis ChainIDs list.
func appendShardChainIDs(shard map[string]any, extraChainIDs []uint64) {
	genesis := shard["Eth"].(map[string]any)["Genesis"].(map[string]any)
	rules := genesis["Config"].(map[string]any)["QuarkChain"].(map[string]any)
	ids := rules["ChainIDs"].([]any)
	for _, id := range extraChainIDs {
		ids = append(ids, strconv.FormatUint(id, 10))
	}
	rules["ChainIDs"] = ids
}

func decodeGenesisExtra(t *testing.T, rawBytes any) *types.QKCExtra {
	t.Helper()
	// TOML stores ExtraData as an array of integers. Decode the genesis header
	// fields before changing the test configuration.
	raw := rawBytes.([]any)
	data := make([]byte, len(raw))
	for i, value := range raw {
		n := value.(int64)
		require.True(t, n >= 0 && n <= 255, "invalid genesis byte %d", n)
		data[i] = byte(n)
	}
	extra, err := types.DecodeQKCExtra(data)
	require.NoError(t, err)
	return extra
}

// generateExtraShardConfigs clones the slave template once per extra chain ID
// and returns the temporary directory containing the generated files.
func generateExtraShardConfigs(t *testing.T, templateFile string, extraChainIDs []uint64) string {
	t.Helper()
	dir := t.TempDir()
	shard := readE2EConfig(t, templateFile)
	appendShardChainIDs(shard, extraChainIDs)
	genesis := shard["Eth"].(map[string]any)["Genesis"].(map[string]any)
	config := genesis["Config"].(map[string]any)
	extra := decodeGenesisExtra(t, genesis["ExtraData"])

	// The local ChainID must match the one in the genesis header.
	for _, id := range extraChainIDs {
		config["ChainID"] = strconv.FormatUint(id, 10)
		extra.ChainID = new(big.Int).SetUint64(id)
		genesis["ExtraData"] = extra.Encode()
		writeE2EConfig(t, filepath.Join(dir, e2eConfigFile(id)), shard)
	}
	return dir
}

// start launches the master and its shards and waits for root RPC readiness.
// The returned function signals only the master and waits for its exit.
// The watchdog remains active until test cleanup.
func (c *e2eCluster) start(t *testing.T) func(syscall.Signal) error {
	t.Helper()
	logFile, err := os.CreateTemp(c.dir, "cluster-*.log")
	if err != nil {
		t.Fatal(err)
	}
	defer logFile.Close()
	c.logPath = logFile.Name()
	// Cleanup runs in reverse registration order. Stop the processes before
	// collecting their final logs, then remove the deployment directory.
	t.Cleanup(func() {
		if t.Failed() || testing.Verbose() {
			logs, err := os.ReadFile(logFile.Name())
			if err != nil {
				t.Error(err)
			} else {
				t.Logf("cluster %s (%s):\n%s", filepath.Base(c.dir), logFile.Name(), logs)
			}
		}
	})
	cmd := exec.Command(c.executable, "--config", "master.toml")
	cmd.Dir, cmd.Stdout, cmd.Stderr = c.dir, logFile, logFile
	cleanupGroup := clustertest.Start(t, cmd)
	done := make(chan struct{})
	var runErr error
	go func() {
		defer close(done)
		runErr = cmd.Wait()
	}()
	stopRequested := false
	signalMaster := func(sig syscall.Signal) error {
		stopRequested = true
		if err := cmd.Process.Signal(sig); err != nil && !errors.Is(err, os.ErrProcessDone) {
			return err
		}
		select {
		case <-done:
			return runErr
		case <-time.After(15 * time.Second):
			return fmt.Errorf("cluster %s did not exit after %s", c.dir, sig)
		}
	}
	t.Cleanup(func() {
		// Give the master time to stop its shards before ending the process group.
		if !stopRequested {
			if err := signalMaster(syscall.SIGTERM); err != nil {
				t.Errorf("stop cluster %s: %v", c.dir, err)
			}
		}
		cleanupGroup()
		<-done
	})

	// The master opens its HTTP RPC after initializing its shard connections.
	// A successful genesis query confirms that endpoint is ready to use.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		var root struct{ Hash common.Hash }
		err := clusterRPCCall(ctx, c.rootRPC, &root, "root_getHeaderByNumber", "0x0")
		if err == nil && root.Hash != (common.Hash{}) {
			return signalMaster
		}
		select {
		case <-done:
			t.Fatalf("cluster %s exited before readiness: %v", c.dir, runErr)
		case <-ctx.Done():
			t.Fatalf("cluster %s did not become ready: %v (last RPC error: %v)", c.dir, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// clusterRPCCall uses a short-lived HTTP client for one RPC request.
func clusterRPCCall(ctx context.Context, endpoint string, result any, method string, args ...any) error {
	client, err := rpc.DialContext(ctx, endpoint)
	if err != nil {
		return fmt.Errorf("dial %s: %w", endpoint, err)
	}
	defer client.Close()
	if err := client.CallContext(ctx, result, method, args...); err != nil {
		return fmt.Errorf("%s at %s: %w", method, endpoint, err)
	}
	return nil
}

// shardClient opens an Ethereum RPC client for the specified shard and closes it during test cleanup.
func (c *e2eCluster) shardClient(ctx context.Context, t *testing.T, chainID uint64) *ethclient.Client {
	t.Helper()
	client, err := ethclient.DialContext(ctx, c.shardRPC[chainID])
	require.NoError(t, err, "dial shard %d on %s", chainID, c.dir)
	t.Cleanup(client.Close)
	return client
}

// signShardTx signs for the source shard using the given funded test account.
func signShardTx(t *testing.T, key *ecdsa.PrivateKey, chainID uint64, tx types.DynamicFeeTx) *types.Transaction {
	t.Helper()
	tx.ChainID = new(big.Int).SetUint64(chainID)
	signed, err := types.SignNewTx(key, types.LatestSignerForChainID(tx.ChainID), &tx)
	require.NoError(t, err)
	return signed
}

// waitForPendingTx waits until the shard knows the hash and the pool has
// promoted the sender's nonce, so the next mining request can include the tx.
func waitForPendingTx(ctx context.Context, t *testing.T, client *ethclient.Client, tx *types.Transaction) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	sender, err := types.Sender(types.LatestSignerForChainID(tx.ChainId()), tx)
	require.NoError(t, err)
	for {
		got, pending, err := client.TransactionByHash(ctx, tx.Hash())
		if err == nil {
			require.Equal(t, tx.Hash(), got.Hash())
			require.True(t, pending, "transaction %s already mined", tx.Hash())
			nonce, err := client.PendingNonceAt(ctx, sender)
			require.NoError(t, err)
			if nonce > tx.Nonce() {
				return
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for pending transaction %s on shard %s: %v (last lookup: %v)", tx.Hash(), tx.ChainId(), ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// requireOnlyPendingTx checks the sender's entire shard pool via HTTP. Hash
// lookups on a shard still at genesis can report that indexing is in progress.
func (c *e2eCluster) requireOnlyPendingTx(ctx context.Context, t *testing.T, chainID uint64, sender common.Address, want *types.Transaction) {
	t.Helper()
	var pool struct {
		Pending, Queued map[string]struct{ Hash common.Hash }
	}
	err := clusterRPCCall(ctx, c.shardRPC[chainID], &pool, "txpool_contentFrom", sender)
	require.NoError(t, err)
	require.Empty(t, pool.Queued, "shard %d queued transactions", chainID)
	require.Len(t, pool.Pending, 1, "shard %d pending transactions", chainID)
	require.Equal(t, want.Hash(), pool.Pending[strconv.FormatUint(want.Nonce(), 10)].Hash, "shard %d pending hash", chainID)
}

// replayKnownShardBlocks re-imports blocks already stored on this shard via admin_importChain.
// Geth skips the entire known batch, bypassing AddShardBlock. The caller then checks
// that the canonical tip stays the same and the next destination block credits the transfer once.
func (c *e2eCluster) replayKnownShardBlocks(ctx context.Context, t *testing.T, id uint64, hashes ...common.Hash) {
	t.Helper()
	client := c.shardClient(ctx, t, id)
	var stream bytes.Buffer
	for _, hash := range hashes {
		block, err := client.BlockByHash(ctx, hash)
		require.NoError(t, err)
		require.NoError(t, rlp.Encode(&stream, block))
	}
	path := filepath.Join(t.TempDir(), "blocks.rlp")
	require.NoError(t, os.WriteFile(path, stream.Bytes(), 0600))
	var accepted bool
	require.NoError(t, clusterRPCCall(ctx, c.shardRPC[id], &accepted, "admin_importChain", path))
	require.True(t, accepted)
}

// waitForReceipt checks that the transaction succeeded in the expected block.
func waitForReceipt(ctx context.Context, t *testing.T, client *ethclient.Client, txHash, blockHash common.Hash) *types.Receipt {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	receipt, err := bind.WaitMined(ctx, client, txHash)
	require.NoError(t, err, "wait for receipt %s in block %s", txHash, blockHash)
	require.Equal(t, txHash, receipt.TxHash)
	require.Equal(t, blockHash, receipt.BlockHash)
	require.Equal(t, types.ReceiptStatusSuccessful, receipt.Status, "transaction %s reverted", txHash)
	return receipt
}

type crossShardTransfer struct {
	destination uint64
	recipient   common.Address
	amount      uint64
	tipGWei     int64
}

// signedTx signs an outbox transaction with isMove=true for a value-only transfer.
func (transfer crossShardTransfer) signedTx(t *testing.T, key *ecdsa.PrivateKey, source, nonce uint64) *types.Transaction {
	t.Helper()
	outbox, err := abi.JSON(strings.NewReader(`[{"type":"function","name":"send","inputs":[
		{"name":"dstShard","type":"uint256"},{"name":"to","type":"address"},
		{"name":"value","type":"uint256"},{"name":"gasLimit","type":"uint64"},
		{"name":"isMove","type":"bool"},{"name":"data","type":"bytes"}]}]`))
	require.NoError(t, err)
	amount := new(big.Int).SetUint64(transfer.amount)
	data, err := outbox.Pack("send", new(big.Int).SetUint64(transfer.destination), transfer.recipient, amount, params.XShardSendGas, true, []byte{})
	require.NoError(t, err)
	// The source transaction funds both the transfer amount and gas on the destination shard.
	tip := big.NewInt(transfer.tipGWei * params.GWei)
	feeCap := new(big.Int).Add(tip, big.NewInt(2*params.GWei))
	value := new(big.Int).Mul(new(big.Int).SetUint64(params.XShardSendGas), feeCap)
	return signShardTx(t, key, source, types.DynamicFeeTx{
		Nonce: nonce, To: &params.XShardOutboxAddress, Data: data, Value: value.Add(value, amount),
		Gas: 200_000, GasFeeCap: feeCap, GasTipCap: tip,
	})
}

type transferDeposit struct {
	sourceBlock common.Hash
	logIndex    uint64
	sender      common.Address
	recipient   common.Address
	value       *big.Int
	gasPrice    *big.Int
}

// mineBlockWithCrossShardTransfers submits the transfers and mines them in one source block.
// Each SentMessage receipt log identifies a deposit to check on its destination shard.
func (c *e2eCluster) mineBlockWithCrossShardTransfers(ctx context.Context, t *testing.T, pow *poswshard.PoSW, source, height uint64, key *ecdsa.PrivateKey, transfers []crossShardTransfer, coinbase ...common.Address) (*e2eBlock, []transferDeposit) {
	t.Helper()
	src := c.shardClient(ctx, t, source)
	sender := crypto.PubkeyToAddress(key.PublicKey)
	nonce, err := src.PendingNonceAt(ctx, sender)
	require.NoError(t, err)
	var txs []*types.Transaction
	for i, transfer := range transfers {
		tx := transfer.signedTx(t, key, source, nonce+uint64(i))
		require.NoError(t, src.SendTransaction(ctx, tx))
		waitForPendingTx(ctx, t, src, tx)
		txs = append(txs, tx)
	}
	block := c.mineBlock(ctx, t, pow, source, height, coinbase...)
	// Log indices can repeat across source blocks, so the destination identifies
	// each deposit by both the source block hash and the log index.
	var deposits []transferDeposit
	for i, tx := range txs {
		receipt := waitForReceipt(ctx, t, src, tx.Hash(), block.Hash)
		var sent *types.Log
		for _, log := range receipt.Logs {
			if log.Address == params.XShardOutboxAddress && len(log.Topics) > 0 && log.Topics[0] == vm.XShardSentMessageTopic {
				require.Nil(t, sent, "duplicate SentMessage for %s", tx.Hash())
				sent = log
			}
		}
		require.NotNil(t, sent, "missing SentMessage for %s", tx.Hash())
		require.NotNil(t, receipt.EffectiveGasPrice, "missing effective gas price for %s", tx.Hash())
		transfer := transfers[i]
		deposits = append(deposits, transferDeposit{
			sourceBlock: block.Hash,
			logIndex:    uint64(sent.Index),
			sender:      sender,
			recipient:   transfer.recipient,
			value:       new(big.Int).SetUint64(transfer.amount),
			gasPrice:    receipt.EffectiveGasPrice,
		})
	}
	return block, deposits
}

// checkDeliveredDeposits reads the destination's persisted list before a root
// confirms the source. The debug API exposes the qkc/rawdb key by source hash.
func (c *e2eCluster) checkDeliveredDeposits(ctx context.Context, t *testing.T, destination uint64, source common.Hash, want ...transferDeposit) {
	t.Helper()
	key := hexutil.Encode(append([]byte("qkc_xShard"), source[:]...))
	var data hexutil.Bytes
	require.NoError(t, clusterRPCCall(ctx, c.shardRPC[destination], &data, "debug_dbGet", key))
	var list []*types.DepositTx
	require.NoError(t, rlp.DecodeBytes(data, &list))
	var got []transferDeposit
	for _, deposit := range list {
		got = append(got, observedTransferDeposit(t, deposit))
	}
	require.Equal(t, want, got, "shard %d deposits for source block %s", destination, source)
}

// observedTransferDeposit extracts the transfer and its gas price as received on the destination.
func observedTransferDeposit(t *testing.T, deposit *types.DepositTx) transferDeposit {
	t.Helper()
	require.True(t, deposit.IsMove)
	require.NotNil(t, deposit.To)
	return transferDeposit{
		sourceBlock: deposit.SourceBlockHash,
		logIndex:    deposit.SourceLogIndex,
		sender:      deposit.From,
		recipient:   *deposit.To,
		value:       deposit.Value.ToBig(),
		gasPrice:    deposit.GasPrice.ToBig(),
	}
}

// checkBlockDeposits returns the destination block after checking its deposits
// in order and the recipient's total balance increase since genesis.
// The destination shards in these cases do not receive root mining rewards.
func (c *e2eCluster) checkBlockDeposits(ctx context.Context, t *testing.T, destination uint64, block *e2eBlock, recipient common.Address, credit uint64, want ...transferDeposit) *types.Block {
	t.Helper()
	c.waitForBlock(ctx, t, destination, uint64(block.Number), block.Hash)
	dst := c.shardClient(ctx, t, destination)
	mined, err := dst.BlockByHash(ctx, block.Hash)
	require.NoError(t, err)
	var got []transferDeposit
	for _, tx := range mined.Transactions() {
		if deposit := tx.Deposit(); deposit != nil {
			got = append(got, observedTransferDeposit(t, deposit))
		}
	}
	require.Equal(t, want, got, "shard %d block %d deposits", destination, block.Number)
	change := balanceChange(ctx, t, dst, recipient, block.Hash)
	require.Zerof(t, change.Cmp(new(big.Int).SetUint64(credit)), "shard %d block %d recipient credit: got %s, want %d", destination, block.Number, change, credit)
	return mined
}

// balanceChange measures an account's balance change since genesis at an exact block hash.
func balanceChange(ctx context.Context, t *testing.T, client *ethclient.Client, addr common.Address, hash common.Hash) *big.Int {
	t.Helper()
	initial, err := client.BalanceAt(ctx, addr, big.NewInt(0))
	require.NoError(t, err)
	balance, err := client.BalanceAtHash(ctx, addr, hash)
	require.NoError(t, err)
	return balance.Sub(balance, initial)
}

// setPeer waits until both masters report the other peer as QKC-ready after
// adding a static peer, or absent after removing it.
func (c *e2eCluster) setPeer(t *testing.T, remote *e2eCluster, connected bool) {
	t.Helper()
	// Allow for devp2p dial history when reconnecting the same peer.
	ctx, cancel := context.WithTimeout(t.Context(), 45*time.Second)
	defer cancel()
	var localNode, remoteNode p2p.NodeInfo
	require.NoError(t, clusterRPCCall(ctx, c.rootRPC, &localNode, "admin_nodeInfo"))
	require.NoError(t, clusterRPCCall(ctx, remote.rootRPC, &remoteNode, "admin_nodeInfo"))
	method, want := "admin_removePeer", "absent"
	if connected {
		method, want = "admin_addPeer", "ready"
	}
	var ok bool
	if err := clusterRPCCall(ctx, c.rootRPC, &ok, method, remoteNode.Enode); err != nil || !ok {
		t.Fatalf("%s for %s: result %t, error %v", method, remoteNode.Enode, ok, err)
	}

	peerStatus := func(endpoint, id string) string {
		var peers []p2p.PeerInfo
		require.NoError(t, clusterRPCCall(ctx, endpoint, &peers, "admin_peers"))
		for _, peer := range peers {
			if peer.ID == id {
				info, _ := peer.Protocols["qkc"].(map[string]any)
				if status, ok := info["status"].(string); ok {
					return status
				}
				return "handshake"
			}
		}
		return "absent"
	}
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for {
		local := peerStatus(c.rootRPC, remoteNode.ID)
		other := peerStatus(remote.rootRPC, localNode.ID)
		if local == want && other == want {
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("peer status on %s: %s, on %s: %s, want %s: %v", localNode.ID, local, remoteNode.ID, other, want, ctx.Err())
		case <-ticker.C:
		}
	}
}

// e2eBlock holds the RPC fields used to check canonical blocks and confirmations.
type e2eBlock struct {
	Hash              common.Hash
	ParentHash        common.Hash
	Transactions      []common.Hash
	Miner             common.Address
	CoinbaseAmount    *hexutil.Big
	BaseFeePerGas     hexutil.Big
	Number            hexutil.Uint64
	Timestamp         hexutil.Uint64
	Difficulty        *hexutil.Big
	TotalDifficulty   *hexutil.Big
	ShardBlockHeaders []struct{ Hash common.Hash }
}

// blockByNumber queries the canonical chain by height or block tag. Chain ID
// zero selects the root, and a missing block is returned as nil.
func (c *e2eCluster) blockByNumber(ctx context.Context, chainID uint64, number string) (*e2eBlock, error) {
	var block *e2eBlock
	if chainID == 0 {
		err := clusterRPCCall(ctx, c.rootRPC, &block, "root_getBlockByNumber", number)
		if err == nil && block != nil && (block.Difficulty == nil || block.TotalDifficulty == nil) {
			return nil, errors.New("root block RPC omitted difficulty or total difficulty")
		}
		return block, err
	}
	err := clusterRPCCall(ctx, c.shardRPC[chainID], &block, "eth_getBlockByNumber", number, false)
	return block, err
}

// requireTip checks the current head without waiting for it to change.
func (c *e2eCluster) requireTip(ctx context.Context, t *testing.T, chainID, height uint64, want common.Hash) {
	t.Helper()
	tip, err := c.blockByNumber(ctx, chainID, "latest")
	if err != nil || tip == nil || uint64(tip.Number) != height || (want != (common.Hash{}) && tip.Hash != want) {
		t.Fatalf("cluster %s chain %d: want tip at %d (hash %s), got %+v, error %v", c.dir, chainID, height, want, tip, err)
	}
}

// waitForRewind checks the new head and all former canonical heights above it.
func (c *e2eCluster) waitForRewind(ctx context.Context, t *testing.T, chainID, oldHeight uint64, head *e2eBlock) {
	t.Helper()
	c.waitForBlockByNumber(ctx, t, chainID, "latest", head.Hash)
	for height := uint64(head.Number) + 1; height <= oldHeight; height++ {
		block, err := c.blockByNumber(ctx, chainID, hexutil.EncodeUint64(height))
		if err != nil || block != nil {
			t.Fatalf("cluster %s chain %d: want no canonical block at %d after rewind to %d, got %+v, error %v", c.dir, chainID, height, head.Number, block, err)
		}
	}
}

// waitForBlock polls the canonical block at height. A source hash in want
// identifies the expected branch. A zero hash accepts any block at that height.
func (c *e2eCluster) waitForBlock(ctx context.Context, t *testing.T, chainID, height uint64, want common.Hash) *e2eBlock {
	t.Helper()
	return c.waitForBlockByNumber(ctx, t, chainID, hexutil.EncodeUint64(height), want)
}

func (c *e2eCluster) waitForBlockByNumber(ctx context.Context, t *testing.T, chainID uint64, number string, want common.Hash) *e2eBlock {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	var got common.Hash
	for {
		block, err := c.blockByNumber(ctx, chainID, number)
		if err == nil && block != nil {
			got = block.Hash
			if got != (common.Hash{}) && (want == (common.Hash{}) || want == got) {
				return block
			}
		}
		select {
		case <-ctx.Done():
			t.Fatalf("cluster %s chain %d block %s: got %s, want %s: %v (last RPC error: %v)", c.dir, chainID, number, got, want, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// miningRPC routes mining requests to the root (chain ID zero) or a shard.
func (c *e2eCluster) miningRPC(ctx context.Context, chainID uint64, result any, method string, args ...any) error {
	if chainID == 0 {
		return clusterRPCCall(ctx, c.rootRPC, result, "root_"+method, args...)
	}
	return clusterRPCCall(ctx, c.shardRPC[chainID], result, "shard_"+method, args...)
}

func (c *e2eCluster) getWork(ctx context.Context, t *testing.T, chainID uint64, coinbase ...common.Address) mining.RPCMiningWork {
	t.Helper()
	var miner *common.Address
	if len(coinbase) > 0 {
		require.Len(t, coinbase, 1)
		miner = &coinbase[0]
	}
	var work mining.RPCMiningWork
	require.NoError(t, c.miningRPC(ctx, chainID, &work, "getWork", miner))
	return work
}

// getWorkAtHeight checks that the node is ready to mine the expected block.
func (c *e2eCluster) getWorkAtHeight(ctx context.Context, t *testing.T, chainID, height uint64, coinbase ...common.Address) *mining.RPCMiningWork {
	t.Helper()
	work := c.getWork(ctx, t, chainID, coinbase...)
	if uint64(work.Number) != height || work.Difficulty == nil || work.Difficulty.ToInt().Sign() <= 0 {
		t.Fatalf("chain %d work: height %d, difficulty %v, want height %d and positive difficulty", chainID, work.Number, work.Difficulty, height)
	}
	return &work
}

// mineBlock uses a zero seal for POW_SIMULATE when pow is nil. Both modes
// wait for the submitted block to appear on the canonical chain.
func (c *e2eCluster) mineBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, height uint64, coinbase ...common.Address) *e2eBlock {
	t.Helper()
	work := c.getWorkAtHeight(ctx, t, chainID, height, coinbase...)
	var nonce types.BlockNonce
	var mixHash common.Hash
	if pow != nil {
		var ok bool
		nonce, mixHash, ok = pow.SearchNonce(ctx, height, work.SealHash, work.Difficulty.ToInt(), 0)
		if !ok {
			t.Fatalf("chain %d failed to seal block %d: %v", chainID, height, ctx.Err())
		}
	} else {
		// Simulated mining can produce work dated ahead of the wall clock.
		waitForBlockTime(ctx, t, uint64(work.Time))
	}
	var accepted bool
	if err := c.miningRPC(ctx, chainID, &accepted, "submitWork", work.SealHash, nonce, mixHash); err != nil || !accepted {
		t.Fatalf("chain %d submit block %d: accepted %t, error %v", chainID, height, accepted, err)
	}
	return c.waitForBlock(ctx, t, chainID, height, common.Hash{})
}

// mineBlocks returns the canonical blocks mined over the inclusive height range.
func (c *e2eCluster) mineBlocks(ctx context.Context, t *testing.T, pow *poswshard.PoSW, chainID, first, last uint64, coinbase ...common.Address) []*e2eBlock {
	t.Helper()
	var blocks []*e2eBlock
	for height := first; height <= last; height++ {
		blocks = append(blocks, c.mineBlock(ctx, t, pow, chainID, height, coinbase...))
	}
	return blocks
}

// waitForShardTimestamps waits until the clock reaches the latest shard timestamp.
func waitForShardTimestamps(ctx context.Context, t *testing.T, shardBlocks ...*e2eBlock) {
	t.Helper()
	var latest hexutil.Uint64
	for _, block := range shardBlocks {
		latest = max(latest, block.Timestamp)
	}
	timer := time.NewTimer(time.Until(time.Unix(int64(latest), 0)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// mineAndCheckRootBlock waits until the root timestamp can include all expected
// shard headers, mines the root block, and checks that it confirms exactly those blocks.
func (c *e2eCluster) mineAndCheckRootBlock(ctx context.Context, t *testing.T, pow *poswshard.PoSW, height uint64, shardBlocks []*e2eBlock, coinbase ...common.Address) *e2eBlock {
	t.Helper()
	waitForShardTimestamps(ctx, t, shardBlocks...)
	root := c.mineBlock(ctx, t, pow, 0, height, coinbase...)
	if len(root.ShardBlockHeaders) != len(shardBlocks) {
		t.Fatalf("root %d confirmed %d shard blocks, want %d", height, len(root.ShardBlockHeaders), len(shardBlocks))
	}
	confirmed := make(map[common.Hash]bool)
	for _, header := range root.ShardBlockHeaders {
		confirmed[header.Hash] = true
	}
	for _, block := range shardBlocks {
		if !confirmed[block.Hash] {
			t.Fatalf("root %d did not confirm shard block %d (%s)", height, block.Number, block.Hash)
		}
	}
	return root
}

func waitForBlockTime(ctx context.Context, t *testing.T, timestamp uint64) {
	t.Helper()
	timer := time.NewTimer(time.Until(time.Unix(int64(timestamp), 0)))
	defer timer.Stop()
	select {
	case <-timer.C:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
}

// waitForShardBlockCommit waits for the commit marker written after the master
// acknowledges the block's header and coinbase amount.
func (c *e2eCluster) waitForShardBlockCommit(ctx context.Context, t *testing.T, chainID uint64, hash common.Hash) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	key := hexutil.Encode(append([]byte("qkc_shard_commit"), hash.Bytes()...))
	for {
		var marker hexutil.Bytes
		err := clusterRPCCall(ctx, c.shardRPC[chainID], &marker, "debug_dbGet", key)
		if err == nil {
			if len(marker) != 1 || marker[0] != 1 {
				t.Fatalf("unexpected shard commit marker for %s: %x", hash, []byte(marker))
			}
			return
		}
		select {
		case <-ctx.Done():
			t.Fatalf("waiting for shard %d block %s report: %v (last RPC error: %v)", chainID, hash, ctx.Err(), err)
		case <-ticker.C:
		}
	}
}

// waitForRootDelivery waits for the canonical root to reach every shard in this cluster.
// The master's RPC can expose the root before the shards persist it and its confirmations.
func (c *e2eCluster) waitForRootDelivery(ctx context.Context, t *testing.T, root *e2eBlock) {
	t.Helper()
	ctx, cancel := context.WithTimeout(ctx, 30*time.Second)
	defer cancel()
	c.waitForBlock(ctx, t, 0, uint64(root.Number), root.Hash)
	key := hexutil.Encode(append([]byte("qkc_rb"), root.Hash[:]...))
	ticker := time.NewTicker(50 * time.Millisecond)
	defer ticker.Stop()
	for id := range c.shardRPC {
		for {
			var data hexutil.Bytes
			err := clusterRPCCall(ctx, c.shardRPC[id], &data, "debug_dbGet", key)
			if err == nil && len(data) > 0 {
				break
			}
			select {
			case <-ctx.Done():
				t.Fatalf("cluster %s shard %d waiting for root %d (%s): %v (last RPC error: %v)", c.dir, id, root.Number, root.Hash, ctx.Err(), err)
			case <-ticker.C:
			}
		}
	}
}
