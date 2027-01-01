# QKC deployment configuration

A cluster uses a master TOML for the root chain and one geth TOML per shard.
For launch commands and RPC checks, see the
[single-node cluster test guide](../docs/single-node-cluster-test-guide.md).

## Dev preset

`cluster --dev` loads [the master](dev/master.toml) and shards
[110001](dev/slave-110001.toml) and [110002](dev/slave-110002.toml).
All three nodes mine locally with `POW_SIMULATE`, keep chain state in memory
and disable external P2P listening, dialing and discovery. Both shards fund
the [test accounts](#test-accounts).

To customize the cluster, copy the three TOMLs and run
`cluster --config <path-to-master.toml>`. See the guide for
[persistent storage](../docs/single-node-cluster-test-guide.md#restart-with-persistent-storage)
and [external Ethash mining](../docs/single-node-cluster-test-guide.md#test-external-ethash-mining-on-shard-110001).

Each node has its own IPC filename. Relative `Node.DataDir` values resolve from
the working directory. An empty value keeps chain state in memory. Set a
distinct path per node to retain its state across restarts. Runtime data
under `qkc-data/` is ignored by Git.

## Testnet preset

[testnet/master.toml](testnet/master.toml) and its eight shard TOMLs
(chain IDs 110001 to 110008) define a multi-node testnet with Ethash mining,
mainnet-style PoSW and persistent data under `./qkc-data/testnet`. See the
[testnet guide](../docs/testnet-guide.md) to start the bootnode, join other
nodes, mine and stake.

## Simulated mining

Each node reads `StartLocalMining` and `SimulatedBlockTime` from `[Node]` in
its own TOML. `StartLocalMining` defaults to `false`. Set it to `true` to
start mining automatically on a node that uses `POW_SIMULATE`. For example,
the master can mine locally while shard 110001 uses an external Ethash miner.

`SimulatedBlockTime` sets the mean random delay in seconds added to a candidate
block's timestamp. An omitted or zero value defaults to 10 seconds for the root
and 3 seconds for a shard. You can change both settings on restart with the
same data directory.

## External mining

Mining RPCs are disabled by default. To enable them on the master or a shard,
set `EnableMiningRPC = true` under `[Node]` in that node's TOML. The dev preset
enables them on the master and both shards. This setting is independent of
`StartLocalMining`.

For HTTP access, include `root` in the master's `HTTPModules` or `shard` in
the shard's `HTTPModules` under `[Node]`, as the dev preset does. For WebSocket
access, use the same namespaces in `WSModules`.

Anyone with access to the mining RPCs can choose a reward address and submit work.
Fetch and submit work on the same node because it caches candidates in memory.
Both `getWork` methods use `CoinbaseAddress` under `[Node]` when you omit
`coinbase` or pass `null`. An explicit address overrides it for that request.
The node returns JSON-RPC error `-32020` when the chain is not ready, the
work is stale or unknown, or the candidate timestamp is too far in the future.
Wait briefly, then request fresh work.

### Root mining RPC

The master opens its `root` RPC endpoint after cluster initialization.

| RPC | Parameters and result |
| --- | --- |
| `root_getWork` | `[coinbase?]` returns `sealHash`, `number`, base `difficulty`, `time`, and `diffDivider` when a PoSW discount is available. Numbers are hex quantities. |
| `root_submitWork` | `[sealHash, nonce, mixHash, signature?]` takes 32-byte hashes, an 8-byte nonce, and an optional 65-byte signature as hex strings. Returns `true` after local import and acknowledgements from all configured shards. |

Unsigned work uses the base difficulty. An authorized signer can sign the raw
`sealHash` and use `max(1, difficulty / diffDivider)` when a divider is present.

### Shard mining RPC

When upgrading, switch miners from `qkc_getWork` and `qkc_submitWork` to
`shard_getWork` and `shard_submitWork`. Nodes no longer accept the old method
names. Include `shard` in any custom HTTP or WebSocket module lists used for mining.

| RPC | Parameters and result |
| --- | --- |
| `shard_getWork` | `[coinbase?]` returns `sealHash`, `number`, `difficulty`, and `time`. The difficulty already includes any PoSW discount. |
| `shard_submitWork` | `[sealHash, nonce, mixHash]` returns `true` when the shard imports the block. Check root confirmation separately. |

### CPU test client

The CPU test client `cluster mine` requires `--rpc <url>`. Build the URL
from `HTTPHost` and `HTTPPort` under `[Node]` in the target node's TOML.
Use `--coinbase <address>` to override the node's reward address. Add
`--loop` for continuous mining. If the HTTP endpoint is unavailable, the
loop retries every two seconds, even at startup or on HTTP 404. It stops
on Ctrl-C, a missing method (`-32601`), a local validation error or an
explicit rejection (`false`).

- To [mine a shard block](../docs/single-node-cluster-test-guide.md#test-external-ethash-mining-on-shard-110001),
  use the shard's RPC endpoint.
- To [mine a root block](../docs/single-node-cluster-test-guide.md#test-external-ethash-mining-on-the-root-chain),
  add `--root` and use the master's RPC endpoint.

For staking and signing instructions, see [Test root PoSW mining](../docs/single-node-cluster-test-guide.md#test-root-posw-mining).

## Master configuration

### Shard connections

`Root.ShardConfigs` lists one slave TOML per chain ID. Relative paths resolve
from the master TOML's directory. Each slave's network ID must match
`Root.NetworkID`. If `Eth.NetworkId` is zero or omitted and the shard's chain ID
fits in a `uint64`, the loader uses that chain ID, following geth's default.
For larger shard chain IDs, set `Eth.NetworkId` explicitly to `Root.NetworkID`.
The dev preset sets `Root.NetworkID` and `Eth.NetworkId` to `110000`. The shard
chain IDs are `110001` and `110002`.
All shards must agree on the ordered `ChainIDs`, `RewardTaxRate` and
`MaxBlocksPerRootBlock`.

The master dials each slave at its `Node.PrivateHost` and `Node.PrivatePort`.
Slave endpoints must be distinct and use concrete hosts. The dev master
enables the `root` and `web3` RPC namespaces over HTTP.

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

## Slave configuration

Slave TOMLs use geth's native `[Node]`, `[Eth]` and `[Eth.Genesis]` sections.
Field names are case-sensitive Go names. Big integers and rationals are quoted.

### Shard priority fees

With the default settings, `eth_maxPriorityFeePerGas` recommends at least
1,000,000 wei per gas (0.001 gwei). Shard miners can include transactions
with an effective tip as low as 1 wei per gas.

To change the minimum suggested tip, run `build/bin/geth --config <shard.toml> dumpconfig`
before starting the shard. Copy the full `[Eth.GPO]` section into the shard
TOML so its other settings are preserved, then edit `MinSuggestedPriorityFee`
in wei per gas. A lower `MaxPrice` caps the suggestion. When starting `geth`
directly, use `--gpo.minsuggestedpriorityfee` to set the same value.

### Shard genesis

Each file supplies its shard's genesis allocation and consensus rules. On
first startup, the slave writes its genesis block, state and chain configuration.
Keep the original TOMLs for initializing other nodes because `geth dumpconfig`
omits genesis.

`Eth.Genesis.Alloc` sets the initial account balances and contract code.
All dev and testnet shards activate Osaka at genesis and predeploy the
[EIP-2935 history contract](https://eips.ethereum.org/EIPS/eip-2935).
Starting with block 1, each shard stores its parent block hash in the history
contract before executing transactions.

To do the same on a custom shard, copy the contract's allocation from a dev
TOML and set `PragueTime = 0`.
The fork setting enables the system call but does not deploy the contract.

Changing the allocation changes both the shard genesis hash and the R0 hash.

#### Test accounts

The dev preset preallocates 1,000,000 QKC (`1000000000000000000000000` base
units) to each account on both shards. These private keys are public and for
local development only. Run `build/bin/cluster dev-accounts` from the repository
root to display the dev preset's genesis balances on each shard and the matching
test keys without starting the cluster.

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
as a 32-byte hex value. The separate `Difficulty` field must be zero. In the dev
preset, shard 110001 starts at its minimum difficulty of 1024, so its initial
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

To use a copy of the dev master as a bootnode, update its P2P settings.
Set a persistent `Node.DataDir` such as `"./qkc-data/local/root"` to retain the node key.

```toml
[Node.P2P]
ListenAddr = ":30303"
MaxPeers = 25
NoDial = false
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
  ./qkc-data/local/root/qkc-master.ipc
```

Adjust the IPC path to match the master configuration.

Use the returned `enr:...` record, which contains the QKC network ID and root genesis hash required for peer discovery.

### 3. Configure network bootnodes

Add the bootnode ENR to the master TOML of other nodes:

```toml
[Node.P2P]
ListenAddr = ":30303"
MaxPeers = 25
NoDial = false
NoDiscovery = false
BootstrapNodesV5 = ["enr:<bootnode-record>"]
```

Multiple bootnodes can be configured for redundancy.

To provide default bootnodes for a network release, include their ENRs in the distributed master TOML. Node operators can override the defaults through their local configuration.
