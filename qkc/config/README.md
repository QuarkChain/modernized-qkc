# QKC deployment configuration

Each preset has a master TOML for the root chain and one geth TOML per shard.
For launch commands and RPC checks, see the
[single-node cluster test guide](../docs/single-node-cluster-test-guide.md).

## Presets

| Master TOML | Shard 100001 | Shard 100002 | Automatic local mining | Chain state |
| --- | --- | --- | --- | --- |
| [dev/master.toml](dev/master.toml) | [POW_SIMULATE](dev/slave-100001.toml) | [POW_SIMULATE](dev/slave-100002.toml) | On | In memory |
| [devnet/master.toml](devnet/master.toml) | [POW_ETHASH](devnet/slave-100001.toml) | [POW_SIMULATE](devnet/slave-100002.toml) | Off | Under `./qkc-data/devnet` |

Both presets use `POW_SIMULATE` for the root and fund the same
[test accounts](#test-accounts). `cluster --dev` selects
[dev/master.toml](dev/master.toml). The dev preset disables external P2P
listening, dialing and discovery.

Each node has its own IPC filename. Relative `Node.DataDir` values resolve from
the working directory. An empty value keeps chain state in memory. Set a
distinct path per node to retain its state across restarts. Runtime data
under `qkc-data/` is ignored by Git.

## Simulated mining

Each node reads `StartLocalMining` and `SimulatedBlockTime` from `[Node]` in
its own TOML. `StartLocalMining` defaults to `false`. Set it to `true` to
start mining automatically on a node that uses `POW_SIMULATE`. For example,
the master can mine locally while shard 100001 uses an external Ethash miner.

`SimulatedBlockTime` sets the mean random delay in seconds added to a candidate
block's timestamp. An omitted or zero value defaults to 10 seconds for the root
and 3 seconds for a shard. You can change both settings on restart with the
same data directory.

## External mining

Set `RemoteMining = true` under `[Node]` in each node's TOML where external
miners should be able to request and submit work. The setting defaults to `false`
and is independent of `StartLocalMining`. Both presets enable it on the shards only.

For HTTP or WebSocket access, include the node's namespace in `HTTPModules`
or `WSModules`.

| Node | Namespace | Mining methods |
| --- | --- | --- |
| Master | `root` | `root_getWork`, `root_submitWork` |
| Shard | `qkc` | `qkc_getWork`, `qkc_submitWork` |

Clients that can reach a mining endpoint can choose a reward address and
submit work.

## Master configuration

### Shard connections

`Root.ShardConfigs` lists one slave TOML per chain ID. Relative paths resolve
from the master TOML's directory. Each slave's network ID must match
`Root.NetworkID`. If `Eth.NetworkId` is zero or omitted and the shard's chain ID
fits in a `uint64`, the loader uses that chain ID, following geth's default.
For larger shard chain IDs, set `Eth.NetworkId` explicitly to `Root.NetworkID`.
Both presets set `Eth.NetworkId = 2` explicitly because their shard chain IDs
are `100001` and `100002`.
All shards must agree on the ordered `ChainIDs`, `RewardTaxRate` and
`MaxBlocksPerRootBlock`.

The master dials each slave at its `Node.PrivateHost` and `Node.PrivatePort`.
Slave endpoints must be distinct and use concrete hosts. Both master presets
enable the `root` and `web3` RPC namespaces over HTTP.

### Root genesis

`[Root.Genesis]` defines the root genesis block (R0). R0 contains one full shard
genesis header per chain in ascending numeric chain ID order. Its `Coinbase`
defaults to the zero address. Set `Node.CoinbaseAddress` separately for the local
miner's recipient. See [genesis requirements](#genesis-requirements) for the
sections needed on first start and restart.

Go callers can refer to [config.LoadMaster](master.go),
[root.BuildRootGenesis](../root/genesis_builder.go),
[root.SetupRootGenesisBlock](../root/genesis.go), and
[root.New](../root/rootchain.go).

### External P2P settings

Set external devp2p options under `[Node.P2P]` in the master TOML. The QKC
peer handshake requires matching `Root.NetworkID` and root genesis hashes (R0).

| Setting | Meaning |
| --- | --- |
| `NoDiscovery` | Set to `false` to enable peer discovery or `true` to disable it. |
| `DiscoveryV4`, `DiscoveryV5` | Ignored. The master always uses discv5 when discovery is enabled. |
| `BootstrapNodesV5` | List of bootnode ENRs, for example `["enr:<bootnode-record>"]`. The initial bootnode can use `[]`. |
| `NAT` | `"extip:<bootnode-ip>"` advertises a specific reachable IP address. |

For bootnode setup and the command to retrieve its ENR, see
[External P2P Networking](#external-p2p-networking).

### Root external mining

Enable [external mining](#external-mining) in the master TOML. If your
configuration has `RemoteMining` under `[Root]`, move it to `[Node]`.
The master opens its `root` RPC endpoint after cluster initialization.

```sh
make qkc
build/bin/qkc mine --root --rpc http://127.0.0.1:18391
build/bin/qkc mine --root --rpc http://127.0.0.1:18391 --loop
```

The first command mines one root block. The second polls for new work and
mines until interrupted. Add `--coinbase` to override `Node.CoinbaseAddress`.
For discounted PoSW work, pass the registered signer's encrypted key file with
`--signer-keystore`. The client prompts for its password unless
`--signer-password-file` is provided. The master receives the signature over
the raw `sealHash`. Use a fresh deployment with `POW_ETHASH` for a devnet run
that verifies the seal. The sample master genesis uses `POW_SIMULATE`.

| RPC | Parameters and result |
| --- | --- |
| `root_getWork` | `[coinbase?]` returns `sealHash`, `number`, base `difficulty`, `time`, and `diffDivider` when a PoSW discount is available. Numbers are hex quantities. An omitted or `null` coinbase uses the configured recipient. |
| `root_submitWork` | `[sealHash, nonce, mixHash, signature?]` takes 32-byte hashes, an 8-byte nonce, and an optional 65-byte signature as hex strings. Returns `true` after local import and acknowledgements from all configured shards. |

Mine at the base difficulty for unsigned work. An authorized signer can use
`max(1, difficulty / diffDivider)` when a divider is present. Fetch and submit
work on the same master instance because candidates are cached in memory.
JSON-RPC error `-32020` means the chain is unavailable or the work is stale
or unknown. The continuous client fetches work again on this error. Shard
delivery can fail after the root block was stored locally. In that case the
master reports the error and recovers from the persisted root on restart.

## Slave configuration

Slave TOMLs use geth's native `[Node]`, `[Eth]` and `[Eth.Genesis]` sections.
Field names are case-sensitive Go names. Big integers and rationals are quoted.

### Shard genesis

Each file supplies its shard's genesis allocation and consensus rules. On
first startup, the slave writes its genesis block, state and chain configuration.
Keep the original TOMLs for initializing other nodes because `geth dumpconfig`
omits genesis.

`Eth.Genesis.Alloc` sets the initial account balances. Changing a genesis
balance changes both the shard genesis hash and the R0 hash. Use fresh data directories for a cluster
with the new allocation.

#### Test accounts

Both presets preallocate 1,000,000 QKC (`1000000000000000000000000` base
units) to each account on both shards. These private keys are public and for
local development only.

| Account | Address | Test private key |
| --- | --- | --- |
| Geth developer account | `0x71562b71999873DB5b286dF957af199Ec94617F7` | `b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291` |
| Second test account | `0x2B5AD5c4795c026514f8317c7a215E218DcCD6cF` | `0000000000000000000000000000000000000000000000000000000000000002` |

### Consensus and difficulty

Set `ConsensusType` under `[Eth.Genesis.Config.QuarkChain]` to `"POW_ETHASH"`
or `"POW_SIMULATE"`. Both use PoSW rules, with simulation skipping Ethash seal
verification. Omitting the field selects legacy Ethash. Unknown values,
including `"NONE"`, are rejected. The field is stored with the chain
configuration and must match on restart, even though it does not affect the
genesis hash. An omitted value and an explicit `"POW_ETHASH"` are distinct
stored configurations.

QKC stores shard genesis PoW difficulty in `Mixhash` under `[Eth.Genesis]`
as a 32-byte hex value. The separate `Difficulty` field must be zero. Devnet
shard 100001 starts at its minimum difficulty of 1024, so its initial
adjustment step (`parentDifficulty / 512`) is 2.

## Genesis requirements

| Startup mode | Master TOML `[Root.Genesis]` | Slave TOML `[Eth.Genesis]` |
| --- | --- | --- |
| Initialize a new cluster | Required | Required for every shard |
| Reopen an initialized cluster | Optional | Required for every shard |

When omitting a genesis section, omit its subtables too. If the master reopens
its database without `[Root.Genesis]`, it checks the shared shard rules and
rebuilds the shard genesis headers to verify their combined hash against R0.
A root database with a persisted head must map height zero to the R0 hash.

Every cluster restart requires `[Eth.Genesis]` in each slave TOML. The genesis
block hash, chain ID and QuarkChain rules must match the values in that shard's
database.

**TODO** Make `[Eth.Genesis]` optional in the slave TOML when the cluster
restarts with an initialized shard database.

## External P2P Networking

QuarkChain uses geth's devp2p transport with discv5 for peer discovery. P2P settings are configured under `[Node.P2P]` in the master TOML.

Set `NoDiscovery` to `false` to enable discovery or `true` to disable it.
Do not configure `DiscoveryV4` or `DiscoveryV5`; their values are ignored.
All nodes in the same network must share `Root.NetworkID` and the root genesis hash (R0).

### 1. Start a bootnode

Use a QKC node as the initial discovery contact for a new network:

```toml
[Node.P2P]
NoDiscovery = false
BootstrapNodesV5 = []
NAT = "extip:<bootnode-ip>"
```

Configure `NAT` if necessary to advertise an address reachable by other nodes. Keep the bootnode's identity key and advertised endpoint stable.

Ensure the bootnode's P2P TCP and UDP ports are reachable from other nodes. Configure port forwarding and firewall rules if necessary.

If the bootnode's identity key or advertised endpoint changes, retrieve its updated ENR and update the bootstrap node lists accordingly.

### 2. Retrieve the bootnode ENR

Once the master is running, retrieve its ENR through IPC:

```sh
build/bin/geth attach --exec 'admin.nodeInfo.enr' \
  ./qkc-data/devnet/root/qkc-master.ipc
```

Adjust the IPC path to match the master configuration.

Use the returned `enr:...` record, which contains the QKC network ID and root genesis hash required for peer discovery.

### 3. Configure network bootnodes

Add the bootnode ENR to the master TOML of other nodes:

```toml
[Node.P2P]
NoDiscovery = false
BootstrapNodesV5 = ["enr:<bootnode-record>"]
```

Multiple bootnodes can be configured for redundancy.

To provide default bootnodes for a network release, include their ENRs in the distributed master TOML. Node operators can override the defaults through their local configuration.
