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

// Package config loads QuarkChain master and slave node configurations.
package config

import (
	"errors"
	"fmt"
	"math"
	"math/big"
	"net"
	"net/netip"
	"os"
	"path/filepath"
	"reflect"
	"strconv"
	"strings"

	"github.com/ethereum/go-ethereum/common"
	"github.com/ethereum/go-ethereum/core"
	"github.com/ethereum/go-ethereum/eth/ethconfig"
	"github.com/ethereum/go-ethereum/metrics"
	"github.com/ethereum/go-ethereum/node"
	"github.com/ethereum/go-ethereum/p2p"
	"github.com/ethereum/go-ethereum/params"
	qkcnet "github.com/ethereum/go-ethereum/qkc/net"
	"github.com/ethereum/go-ethereum/qkc/root"
	"github.com/naoina/toml"
)

const masterNodeName = "qkc-master"

// TOML uses geth's case-sensitive Go field names and rejects unknown fields.
var tomlSettings = toml.Config{
	NormFieldName: func(_ reflect.Type, key string) string { return key },
	FieldToKey:    func(_ reflect.Type, field string) string { return field },
}

// MasterConfig contains the master node settings and the configuration of each slave.
// Slaves follow the consensus ChainIDs order.
type MasterConfig struct {
	Node      node.Config
	NetworkID uint64
	Genesis   *root.RootGenesis
	Slaves    []SlaveConfig
}

// SlaveConfig holds the configuration path, shard genesis and private endpoint of a slave.
type SlaveConfig struct {
	Path    string
	Genesis *core.Genesis
	Info    qkcnet.SlaveInfo
}

// ShardGeneses returns the shard genesis specifications in ChainIDs order.
func (c *MasterConfig) ShardGeneses() []*core.Genesis {
	genesis := make([]*core.Genesis, len(c.Slaves))
	for i, slave := range c.Slaves {
		genesis[i] = slave.Genesis
	}
	return genesis
}

// Shared rules come from the shard genesis in each slave TOML. Keeping the
// root consensus table narrow also catches an accidental duplicate definition.
type rootGenesisTOML struct {
	Timestamp  *uint64
	Difficulty *big.Int
	Coinbase   common.Address
	Config     struct {
		ConsensusType params.ConsensusType
		PoSW          *params.PoSWConfig
	}
}

func (g *rootGenesisTOML) resolve(shared *params.QuarkChainConfig) (*root.RootGenesis, error) {
	if g.Timestamp == nil {
		return nil, errors.New("Timestamp is required")
	}
	cfg := *shared
	cfg.ConsensusType, cfg.PoSW = g.Config.ConsensusType, g.Config.PoSW
	genesis := &root.RootGenesis{Timestamp: *g.Timestamp, Difficulty: g.Difficulty, Coinbase: g.Coinbase, Config: &cfg}
	if err := genesis.Validate(); err != nil {
		return nil, err
	}
	return genesis, nil
}

// LoadMaster loads the master TOML and resolves slave TOML paths relative to it.
// It neither opens databases nor connects to slaves. An omitted
// Root.Genesis is left nil so the caller can reopen an initialized root DB.
func LoadMaster(file string) (*MasterConfig, error) {
	return loadMaster(file, false)
}

// LoadDevnet loads the deployment with simulated root and shard consensus
// and an isolated, in-memory master node.
func LoadDevnet(file string) (*MasterConfig, error) {
	return loadMaster(file, true)
}

func loadMaster(file string, dev bool) (*MasterConfig, error) {
	var spec struct {
		Node node.Config
		Root struct {
			NetworkID    uint64
			ShardConfigs []string
			Genesis      *rootGenesisTOML
		}
	}
	spec.Node = node.DefaultConfig
	spec.Node.HTTPModules = append(spec.Node.HTTPModules, "root")
	spec.Node.WSModules = append(spec.Node.WSModules, "root")
	spec.Node.Name = masterNodeName
	spec.Node.IPCPath = masterNodeName + ".ipc"
	if spec.Node.DataDir != "" {
		spec.Node.DataDir = filepath.Join(spec.Node.DataDir, "qkc", "master")
	}
	if err := load(file, &spec); err != nil {
		return nil, err
	}
	if dev {
		spec.Node.QKCDev = true
		spec.Node.DataDir = ""
		spec.Node.P2P = p2p.Config{NoDial: true, NoDiscovery: true}
		if spec.Root.Genesis != nil {
			spec.Root.Genesis.Config.ConsensusType = params.ConsensusSimulate
		}
	}
	if spec.Root.NetworkID == 0 {
		return nil, fmt.Errorf("%s: Root.NetworkID must be positive", file)
	}
	if len(spec.Root.ShardConfigs) == 0 {
		return nil, fmt.Errorf("%s: Root.ShardConfigs must list at least one slave", file)
	}
	cfg := &MasterConfig{Node: spec.Node, NetworkID: spec.Root.NetworkID}
	var shared *params.QuarkChainConfig
	indices := make(map[string]int)
	endpoints := make(map[string]string)
	if host, port := spec.Node.PrivateHost, spec.Node.PrivatePort; host != "" || port != 0 {
		// The master uses this endpoint as a bind address.
		if err := checkPrivateEndpoint(host, port, true); err != nil {
			return nil, fmt.Errorf("%s: master private endpoint: %w", file, err)
		}
		endpoints[net.JoinHostPort(canonicalHost(host), strconv.Itoa(port))] = file
	}
	for _, ref := range spec.Root.ShardConfigs {
		path := ref
		if !filepath.IsAbs(path) {
			path = filepath.Join(filepath.Dir(file), path)
		}
		slave, err := cfg.loadSlave(path, shared)
		if err != nil {
			return nil, fmt.Errorf("%s: slave %q: %w", file, ref, err)
		}
		info := slave.Info
		q := slave.Genesis.Config.QuarkChain
		if shared == nil {
			shared = q
			cfg.Slaves = make([]SlaveConfig, len(q.ChainIDs))
			for i, id := range q.ChainIDs {
				indices[id.String()] = i
			}
		}
		i := indices[info.ChainID.String()] // ValidateQuarkChain checks local membership.
		if cfg.Slaves[i].Genesis != nil {
			return nil, fmt.Errorf("%s: duplicate shard chain ID %v", path, info.ChainID)
		}
		addr := net.JoinHostPort(canonicalHost(info.Host), strconv.Itoa(int(info.Port)))
		if owner, ok := endpoints[addr]; ok {
			return nil, fmt.Errorf("%s: duplicate private endpoint %s also configured in %s", path, addr, owner)
		}
		endpoints[addr] = path
		cfg.Slaves[i] = slave
	}
	for i, slave := range cfg.Slaves {
		if slave.Genesis == nil {
			return nil, fmt.Errorf("%s: missing slave config for chain ID %v", file, shared.ChainIDs[i])
		}
	}
	if spec.Root.Genesis != nil {
		genesis, err := spec.Root.Genesis.resolve(shared)
		if err != nil {
			return nil, fmt.Errorf("%s: Root.Genesis: %w", file, err)
		}
		cfg.Genesis = genesis
	}
	return cfg, nil
}

// SetDevShardConsensus selects simulated consensus before validation and
// reports whether the supplied genesis configures a QuarkChain shard.
func SetDevShardConsensus(g *core.Genesis) bool {
	if g == nil || g.Config == nil || g.Config.QuarkChain == nil {
		return false
	}
	g.Config.QuarkChain.ConsensusType = params.ConsensusSimulate
	return true
}

func (c *MasterConfig) loadSlave(path string, shared *params.QuarkChainConfig) (SlaveConfig, error) {
	// Decode native geth TOML, including unrelated runtime sections so a slave
	// can use the same file for standalone startup.
	var spec struct {
		Eth      ethconfig.Config
		Node     node.Config
		Metrics  metrics.Config
		Ethstats struct{ URL string }
	}
	if err := load(path, &spec); err != nil {
		return SlaveConfig{}, err
	}
	if spec.Eth.OverrideOsaka != nil || spec.Eth.OverrideAmsterdam != nil || spec.Eth.OverrideBPO1 != nil || spec.Eth.OverrideBPO2 != nil || spec.Eth.OverrideUBT != nil {
		return SlaveConfig{}, errors.New("local fork overrides are not allowed; configure forks in Genesis")
	}
	g := spec.Eth.Genesis
	if c.Node.QKCDev {
		SetDevShardConsensus(g)
	}
	if err := root.ValidateShardGenesis(g, shared); err != nil {
		return SlaveConfig{}, err
	}
	// As in eth.New, an unset/zero NetworkId selects the EVM chain ID.
	id := spec.Eth.NetworkId
	if id == 0 {
		id = g.Config.ChainID.Uint64()
	}
	if id != c.NetworkID {
		return SlaveConfig{}, fmt.Errorf("slave network ID %d differs from master NetworkID %d", id, c.NetworkID)
	}
	if err := checkPrivateEndpoint(spec.Node.PrivateHost, spec.Node.PrivatePort, false); err != nil {
		return SlaveConfig{}, err
	}
	info := qkcnet.SlaveInfo{Host: spec.Node.PrivateHost, Port: uint16(spec.Node.PrivatePort), ChainID: g.Config.ChainID}
	return SlaveConfig{Path: path, Genesis: g, Info: info}, nil
}

func load(file string, cfg interface{}) error {
	f, err := os.Open(file)
	if err != nil {
		return err
	}
	defer f.Close()
	if err := tomlSettings.NewDecoder(f).Decode(cfg); err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	return nil
}

// canonicalHost normalizes IP literals and hostname case without resolving DNS.
func canonicalHost(host string) string {
	if ip, err := netip.ParseAddr(host); err == nil {
		return ip.Unmap().String()
	}
	return strings.ToLower(host)
}

func checkPrivateEndpoint(host string, port int, allowWildcard bool) error {
	ip, err := netip.ParseAddr(host)
	if host == "" || strings.ContainsAny(host, " \t\r\n/[]") ||
		(strings.Contains(host, ":") && err != nil) {
		return fmt.Errorf("PrivateHost must be a host without brackets or a port: %q", host)
	}
	if !allowWildcard && err == nil && ip.Unmap().IsUnspecified() {
		return fmt.Errorf("PrivateHost must be a concrete host: %q", host)
	}
	if port < 1 || port > math.MaxUint16 {
		return errors.New("PrivatePort must be between 1 and 65535")
	}
	return nil
}
