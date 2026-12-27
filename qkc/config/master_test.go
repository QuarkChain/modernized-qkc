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

package config

import (
	"bytes"
	"math/big"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/consensus/poswshard"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p/enode"
	"github.com/ethereum/go-ethereum/p2p/enr"
	"github.com/ethereum/go-ethereum/params"
	"github.com/ethereum/go-ethereum/qkc/mining"
	"github.com/ethereum/go-ethereum/qkc/root"
)

func writeMasterDeployment(t *testing.T, filename string, edit func(string) string) string {
	t.Helper()
	dir := t.TempDir()
	for _, name := range []string{"master.toml", "slave-110001.toml", "slave-110002.toml"} {
		data, err := os.ReadFile(filepath.Join("dev", name))
		if err != nil {
			t.Fatal(err)
		}
		if name == filename {
			changed := edit(string(data))
			if changed == string(data) {
				t.Fatalf("fixture edit did not change %s", name)
			}
			data = []byte(changed)
		}
		if err := os.WriteFile(filepath.Join(dir, name), data, 0600); err != nil {
			t.Fatal(err)
		}
	}
	return filepath.Join(dir, "master.toml")
}

func TestLoadMaster(t *testing.T) {
	path := writeMasterDeployment(t, "master.toml", func(s string) string {
		s = strings.Replace(s, `"slave-110001.toml", "slave-110002.toml"`, `"slave-110002.toml", "slave-110001.toml"`, 1)
		s = strings.Replace(s, "EnableMiningRPC = true\n", "", 1)
		s = strings.Replace(s, "SimulatedBlockTime = 10", "SimulatedBlockTime = 17", 1)
		// Loading genesis does not apply platform-specific IPC listener limits.
		return strings.Replace(s, "qkc-master.ipc", strings.Repeat("a", 108)+".ipc", 1)
	})
	cfg, err := LoadMaster(path)
	if err != nil {
		t.Fatal(err)
	}
	if cfg.Node.PrivateHost != "127.0.0.1" || cfg.Node.PrivatePort != 18491 {
		t.Fatalf("unexpected master private JSON-RPC endpoint %s:%d", cfg.Node.PrivateHost, cfg.Node.PrivatePort)
	}
	if endpoint := cfg.Node.HTTPEndpoint(); endpoint != "127.0.0.1:18391" {
		t.Fatalf("unexpected master HTTP endpoint %q", endpoint)
	}
	if cfg.NetworkID != 110000 || cfg.Node.CoinbaseAddress == (common.Address{}) || cfg.Genesis.Coinbase != (common.Address{}) {
		t.Fatal("incorrect network or genesis/runtime coinbase")
	}
	if !cfg.Node.StartLocalMining {
		t.Fatal("local mining disabled on the simulated root")
	}
	if cfg.Node.EnableMiningRPC {
		t.Fatal("root mining RPCs should be disabled when EnableMiningRPC is omitted")
	}
	if got := cfg.Node.SimulatedBlockTimeOrDefault(mining.DefaultSimulatedRootBlockTime); got != 17*time.Second {
		t.Fatalf("root simulated block time = %v, want 17s", got)
	}
	if cfg.Genesis.Timestamp != 0 || cfg.Genesis.Difficulty.Cmp(big.NewInt(1024)) != 0 ||
		cfg.Genesis.Config.ConsensusType != params.ConsensusSimulate || cfg.Genesis.Config.PoSW == nil {
		t.Fatalf("unexpected root genesis: %+v", cfg.Genesis)
	}
	if len(cfg.Slaves) != 2 {
		t.Fatalf("got %d slaves", len(cfg.Slaves))
	}
	for i, id := range []int64{110001, 110002} {
		slave := cfg.Slaves[i]
		wantPath := filepath.Join(filepath.Dir(path), "slave-"+strconv.FormatInt(id, 10)+".toml")
		if slave.Path != wantPath {
			t.Fatalf("slave for shard %d: TOML path = %q, want %q", id, slave.Path, wantPath)
		}
		g, info := slave.Genesis, slave.Info
		if g.Config.ChainID.Cmp(big.NewInt(id)) != 0 || info.ChainID.Cmp(big.NewInt(id)) != 0 ||
			info.Host != "127.0.0.1" || int(info.Port) != 38000+i || !cfg.Genesis.Config.EqualNetworkRules(g.Config.QuarkChain) {
			t.Fatalf("shard %d: got genesis for %v, endpoint %+v", id, g.Config.ChainID, info)
		}
	}
}

func TestDevPreset(t *testing.T) {
	cfg, err := LoadMaster(filepath.Join("dev", "master.toml"))
	if err != nil {
		t.Fatal(err)
	}
	check := func(name string, n node.Config, consensus params.ConsensusType, interval uint32) {
		t.Helper()
		if n.DataDir != "" || n.P2P.ListenAddr != "" || n.P2P.MaxPeers != 0 || !n.P2P.NoDial || !n.P2P.NoDiscovery {
			t.Errorf("%s must run in memory with external P2P disabled", name)
		}
		if !n.StartLocalMining || consensus != params.ConsensusSimulate || n.SimulatedBlockTime != interval {
			t.Errorf("%s must mine locally with POW_SIMULATE and a %ds block interval", name, interval)
		}
		if !n.EnableMiningRPC {
			t.Errorf("%s must enable mining RPCs", name)
		}
	}
	check("master.toml", cfg.Node, cfg.Genesis.Config.ConsensusType, 10)
	for _, slave := range cfg.Slaves {
		var spec struct {
			Node node.Config
			Eth  ethconfig.Config
		}
		spec.Node = node.DefaultConfig
		if err := load(slave.Path, &spec); err != nil {
			t.Fatal(err)
		}
		check(slave.Path, spec.Node, spec.Eth.Genesis.Config.QuarkChain.ConsensusType, 3)
		history := spec.Eth.Genesis.Alloc[params.HistoryStorageAddress]
		if history.Nonce != 1 || !bytes.Equal(history.Code, params.HistoryStorageCode) {
			t.Errorf("%s: missing or invalid EIP-2935 history contract in genesis", slave.Path)
		}
	}
}

func TestTestnetPreset(t *testing.T) {
	cfg, err := LoadMaster(filepath.Join("testnet", "master.toml"))
	if err != nil {
		t.Fatal(err)
	}
	if _, err := root.BuildRootGenesis(cfg.Genesis, cfg.ShardGeneses()); err != nil {
		t.Fatalf("build root genesis: %v", err)
	}
	// pyquarkchain mainnet disables staking on chain 0. Chains 6 and 7 reuse
	// the stakes of chains 2 and 4, so the amounts stop doubling after chain 5.
	stakePerBlockQKC := [...]int64{0, 20_000, 40_000, 80_000, 160_000, 320_000, 40_000, 160_000}
	if cfg.NetworkID != 110000 || len(cfg.Slaves) != len(stakePerBlockQKC) {
		t.Fatalf("want network 110000 with %d shards, have %d with %d", len(stakePerBlockQKC), cfg.NetworkID, len(cfg.Slaves))
	}
	n, rootPoSW := cfg.Node, cfg.Genesis.Config.PoSW
	if n.DataDir == "" || n.P2P.NoDiscovery || n.P2P.NoDial || n.StartLocalMining || !n.EnableMiningRPC {
		t.Error("master must persist data, enable discovery and leave mining to the mining RPCs")
	}
	if cfg.Genesis.Config.ConsensusType != params.ConsensusEthash || !rootPoSW.StakingEnabled || rootPoSW.DiffDivider != 10000 {
		t.Error("root must use POW_ETHASH with mainnet PoSW")
	}
	qkc := new(big.Int).Exp(big.NewInt(10), big.NewInt(18), nil)
	for i, slave := range cfg.Slaves {
		if want := big.NewInt(110001 + int64(i)); slave.Info.ChainID.Cmp(want) != 0 {
			t.Fatalf("slave %d: want chain %v, have %v", i, want, slave.Info.ChainID)
		}
		config := slave.Genesis.Config
		for fork, activation := range map[string]*uint64{
			"Shanghai": config.ShanghaiTime,
			"Cancun":   config.CancunTime,
			"Prague":   config.PragueTime,
			"Osaka":    config.OsakaTime,
		} {
			if activation == nil || *activation != 0 {
				t.Errorf("%s: %s activation time must be set to zero", slave.Path, fork)
			}
		}
		history := slave.Genesis.Alloc[params.HistoryStorageAddress]
		if history.Nonce != 1 || !bytes.Equal(history.Code, params.HistoryStorageCode) {
			t.Errorf("%s: missing or invalid EIP-2935 history contract in genesis", slave.Path)
		}
		shard := config.QuarkChain
		if shard.ConsensusType != params.ConsensusEthash {
			t.Errorf("chain %v must use POW_ETHASH", slave.Info.ChainID)
		}
		minDifficulty := shard.PoSW.MinimumDifficulty
		if got := poswshard.CalcDifficulty(shard.PoSW, 1, 0, minDifficulty); got.Cmp(minDifficulty) <= 0 {
			t.Errorf("chain %v: one-second block at minimum difficulty %v got %v, want an increase", slave.Info.ChainID, minDifficulty, got)
		}
		if stakePerBlockQKC[i] == 0 {
			if shard.PoSW.StakingEnabled {
				t.Errorf("chain %v must not enable staking", slave.Info.ChainID)
			}
			continue
		}
		stake := new(big.Int).Mul(big.NewInt(stakePerBlockQKC[i]), qkc)
		if !shard.PoSW.StakingEnabled || shard.PoSW.StakePerBlock.Cmp(stake) != 0 {
			t.Errorf("chain %v must stake %v per block", slave.Info.ChainID, stake)
		}
		if shard.PoSW.WindowSize != 256 || shard.PoSW.DiffDivider != 20 || !shard.PoSW.PoSWStakingDecayEnabled {
			t.Errorf("chain %v must use a 256-block PoSW window, difficulty divider 20 and staking decay", slave.Info.ChainID)
		}
	}
}

func TestLoadMasterDiscovery(t *testing.T) {
	key, err := crypto.GenerateKey()
	if err != nil {
		t.Fatal(err)
	}
	var record enr.Record
	record.Set(enr.IP(net.IPv4(127, 0, 0, 1)))
	record.Set(enr.TCP(30303))
	record.Set(enr.UDP(30303))
	if err := enode.SignV4(&record, key); err != nil {
		t.Fatal(err)
	}
	seed, err := enode.New(enode.ValidSchemes, &record)
	if err != nil {
		t.Fatal(err)
	}
	for _, test := range []struct {
		name    string
		seed    string
		wantErr bool
	}{
		{name: "signed ENR", seed: seed.String()},
		{name: "malformed ENR", seed: "enr:invalid", wantErr: true},
	} {
		t.Run(test.name, func(t *testing.T) {
			path := writeMasterDeployment(t, "master.toml", func(input string) string {
				input = strings.Replace(input, `ListenAddr = ""`, "ListenAddr = \":30303\"\nDiscAddr = \":30305\"", 1)
				input = strings.Replace(input, "NoDiscovery = true", "NoDiscovery = false", 1)
				return strings.Replace(input, "BootstrapNodesV5 = []", "BootstrapNodesV5 = ["+strconv.Quote(test.seed)+"]", 1)
			})
			cfg, err := LoadMaster(path)
			if test.wantErr {
				if err == nil {
					t.Fatal("accepted a malformed seed ENR")
				}
				return
			}
			if err != nil {
				t.Fatal(err)
			}
			if cfg.Node.P2P.NoDiscovery || cfg.Node.P2P.ListenAddr != ":30303" || cfg.Node.P2P.DiscAddr != ":30305" {
				t.Fatalf("unexpected discovery configuration: %+v", cfg.Node.P2P)
			}
			seeds := cfg.Node.P2P.BootstrapNodesV5
			if len(seeds) != 1 || seeds[0].String() != seed.String() {
				t.Fatalf("unexpected discv5 seed records: %v", seeds)
			}
		})
	}
}

func TestLoadMasterWithoutGenesis(t *testing.T) {
	path := writeMasterDeployment(t, "master.toml", func(s string) string {
		return strings.Split(s, "[Root.Genesis]")[0]
	})
	cfg, err := LoadMaster(path)
	if err != nil || cfg.Genesis != nil || len(cfg.Slaves) != 2 {
		t.Fatalf("got %v, %v", cfg, err)
	}
}

func TestLoadMasterPrivateEndpoint(t *testing.T) {
	for _, host := range []string{"0.0.0.0", "::", ""} {
		path := writeMasterDeployment(t, "master.toml", func(s string) string {
			if host == "" {
				return strings.Replace(s, "PrivateHost = \"127.0.0.1\"\nPrivatePort = 18491\n", "", 1)
			}
			return strings.Replace(s, "PrivateHost = \"127.0.0.1\"", "PrivateHost = "+strconv.Quote(host), 1)
		})
		cfg, err := LoadMaster(path)
		if err != nil || cfg.Node.PrivateHost != host {
			t.Fatalf("loading master with private host %q: got %v, error %v", host, cfg, err)
		}
	}
}

func TestInvalidMasterDeployment(t *testing.T) {
	const slaveFile = "slave-110002.toml"
	const masterFile = "master.toml"
	for _, tc := range []struct {
		name, file, old, new, want string
	}{
		{"zero master network", masterFile, "NetworkID = 110000", "NetworkID = 0", "NetworkID must be positive"},
		{"negative root simulated block time", masterFile, "SimulatedBlockTime = 10", "SimulatedBlockTime = -1", "SimulatedBlockTime"},
		{"oversized shard simulated block time", slaveFile, "SimulatedBlockTime = 3", "SimulatedBlockTime = 4294967296", "SimulatedBlockTime"},
		{"invalid master private host", masterFile, `PrivateHost = "127.0.0.1"`, `PrivateHost = "a b"`, "master private endpoint: PrivateHost"},
		{"invalid master private RPC port", masterFile, "PrivatePort = 18491", "PrivatePort = 65536", "master private endpoint: PrivatePort"},
		{"missing master private RPC port", masterFile, "PrivatePort = 18491", "", "master private endpoint: PrivatePort"},
		{"duplicate master and slave endpoint", masterFile, "PrivatePort = 18491", "PrivatePort = 38000", "duplicate private endpoint 127.0.0.1:38000"},
		{"missing slave file", masterFile, slaveFile, "missing.toml", "missing.toml"},
		{"missing member", masterFile, `, "slave-110002.toml"`, "", "missing slave config for chain ID 110002"},
		{"duplicate member", masterFile, slaveFile, "slave-110001.toml", "duplicate shard chain ID"},
		{"fork override", slaveFile, "[Eth]", "[Eth]\nOverrideOsaka = 0", "local fork overrides"},
		{"network", slaveFile, "NetworkId = 110000", "NetworkId = 1", "differs from Root.NetworkID"},
		{"private host", slaveFile, `PrivateHost = "127.0.0.1"`, `PrivateHost = "0.0.0.0"`, "PrivateHost"},
		{"private port", slaveFile, "PrivatePort = 38001", "PrivatePort = 65536", "PrivatePort"},
		{"duplicate endpoint", slaveFile, "PrivatePort = 38001", "PrivatePort = 38000", "duplicate private endpoint"},
		{"chain IDs", slaveFile, `"110001", "110002"`, `"110001", "110002", "110003"`, "shard network rules differ"},
		{"tax", slaveFile, `RewardTaxRate = "0.5"`, `RewardTaxRate = "0.4"`, "shard network rules differ"},
		{"block limit", slaveFile, "MaxBlocksPerRootBlock = 18", "MaxBlocksPerRootBlock = 19", "shard network rules differ"},
		{"invalid shard genesis", slaveFile, "GasLimit = 12000000", "GasLimit = 10000", "invalid gas limit"},
		{"missing timestamp", masterFile, "Timestamp = 0", "", "Timestamp is required"},
		{"difficulty overflow", masterFile, `Difficulty = "1024"`, `Difficulty = "` + new(big.Int).Lsh(big.NewInt(1), 256).String() + `"`, "positive uint256"},
		{"difficulty below minimum", masterFile, `Difficulty = "1024"`, `Difficulty = "1023"`, "below MinimumDifficulty"},
		{"invalid root consensus", masterFile, `"POW_SIMULATE"`, `"NONE"`, "ConsensusType"},
		{"invalid root PoSW", masterFile, "AdjustmentCutoff = 7", "AdjustmentCutoff = 0", "posw"},
		{"duplicate network rule", masterFile, "[Root.Genesis.Config]", "[Root.Genesis.Config]\nMaxBlocksPerRootBlock = 18", "MaxBlocksPerRootBlock"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			path := writeMasterDeployment(t, tc.file, func(s string) string {
				return strings.Replace(s, tc.old, tc.new, 1)
			})
			if _, err := LoadMaster(path); err == nil || !strings.Contains(err.Error(), tc.want) {
				t.Fatalf("want %q, got %v", tc.want, err)
			}
		})
	}
}
