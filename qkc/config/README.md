# QKC deployment configuration

## Start a local devnet cluster

On Unix, run these commands from the repository root.

```sh
make cluster
build/bin/cluster --dev
```

`cluster --dev` selects [dev/master.toml](dev/master.toml), just like
`cluster --config qkc/config/dev/master.toml`. The launcher starts
`geth --config` for each shard listed in `Root.ShardConfigs`. The root and both
shards use `POW_SIMULATE` and disable external P2P listening, dialing and
discovery. The dev preset sets `DataDir = ""` and keeps chain state in memory.

The dev preset sets `StartSimulatedMining = true` at the top level of the
master TOML. Each shard starts mining as soon as it accepts its own root
checkpoint. The master starts the root miner after all shards acknowledge
the checkpoint and any pending root block has been replayed. Both root and
shard miners can produce blocks with empty transaction pools.
`TargetBlockTime` under `[Node]` sets each node's mean simulated
block interval in seconds. An omitted or zero value defaults to 10 seconds
for the root and 3 seconds for a shard. You can change the interval when
restarting with the same data directory.

To resume across restarts, set `DataDir` under `[Node]` in the master and slave
TOMLs. Give each node its own directory, for example `./qkc-data/local/root`,
`./qkc-data/local/shard-100001`, and `./qkc-data/local/shard-100002`.

To run the devnet example with Ethash on shard 100001, use
`build/bin/cluster --config qkc/config/devnet/master.toml`.
Slave config paths resolve relative to the master TOML. Relative data paths
resolve from the working directory.

The master connects to the slaves over their private RPC endpoints. The launcher
logs `Cluster ready` once the master has initialized all shard checkpoints.

After `Cluster ready`, these RPC methods are available on loopback.

| Node | HTTP RPC address |
| --- | --- |
| Master (root chain) | `127.0.0.1:18391` (`web3_clientVersion`) |
| Slave (shard 100001) | `127.0.0.1:18545` (`eth_chainId`) |
| Slave (shard 100002) | `127.0.0.1:18546` (`eth_chainId`) |

Use Foundry's `cast` and `jq` to query the latest root and shard heights in decimal.

```sh
# Root
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq -er '.number' | cast to-dec

# Shard 100001
cast block-number --rpc-url http://127.0.0.1:18545

# Shard 100002
cast block-number --rpc-url http://127.0.0.1:18546
```

To see the root height in hexadecimal alongside its hash, replace the first
command's pipeline with `| jq '{number, hash}'`.

Ctrl-C reaches the launcher and its slaves. Sending SIGTERM to the launcher
also stops the cluster. The launcher closes the master, signals any remaining
slaves with SIGTERM, and waits for them to exit.

## Devnet slave configurations

The [devnet](devnet) directory contains a self-contained geth configuration for
each slave, including its node settings and its shard's genesis allocation and
consensus rules. Startup loads the configuration selected by `--config`. Both
configurations use geth's native `[Node]`, `[Eth]`, and `[Eth.Genesis]` sections.
Each slave initializes its shard database on first startup.

| Configuration | Chain ID | HTTP endpoint | Data directory |
| --- | --- | --- | --- |
| [slave-100001.toml](devnet/slave-100001.toml) | 100001 | `127.0.0.1:18545` | `./qkc-data/devnet/shard-100001` |
| [slave-100002.toml](devnet/slave-100002.toml) | 100002 | `127.0.0.1:18546` | `./qkc-data/devnet/shard-100002` |

Each slave also has its own IPC filename. Runtime data under `qkc-data/` is ignored
by Git. Relative data paths resolve from the working directory.

### Milestone 1: external mining

Build and start the local demo from the repository root:

```sh
make qkc
build/bin/qkc m1
```

By default, the driver starts Ethash shard 100001, constructs R0 from its genesis
header, and initializes the shard with that root. Use repeated `--config` flags
to explicitly select multiple shard configurations.
Ctrl-C closes the nodes. If any selected shard is past genesis, `qkc m1` exits
before initializing R0 on any shard. Use a fresh data directory for that shard.

QKC stores the genesis PoW difficulty in `[Eth.Genesis].Mixhash` as a 32-byte
hex value. Shard 100001 sets both the genesis and minimum difficulty to 1024,
so the adjustment step (`parentDifficulty / 512`) stays at least one.

In a second terminal, run the CPU test client to mine one real Ethash block:

```sh
# Optional endpoint and mining recipient overrides:
build/bin/qkc mine --rpc http://127.0.0.1:18545 --coinbase 0x222222222222222222222222222222222222222A
```

This is a single-block client for a low-difficulty devnet. The client fetches work, searches nonces with the existing light Ethash algorithm,
and submits a valid seal. It prints the work, seal and acceptance, then exits.

Shard 100001 uses `POW_ETHASH`; the optional shard 100002 uses `POW_SIMULATE`.
Local seal search is disabled. Root confirmation is manual:

```sh
build/bin/qkc m1 root --rpc http://127.0.0.1:18545
```

The command relays pending deposits between started shards, confirms their blocks
with one offline root, and returns the current root tip. With no pending blocks,
the tip stays unchanged. It accepts the HTTP endpoint of any shard started by the
same `m1` process. The mock cluster client continues to log calls.

The devnet HTTP configurations enable the `qkc` namespace. An external
miner requests work for its coinbase address:

```sh
curl -s http://127.0.0.1:18545 -H 'Content-Type: application/json' \
  --data '{"jsonrpc":"2.0","method":"qkc_getWork","params":["0x222222222222222222222222222222222222222A"],"id":1}'
```

The result contains `sealHash`, `number`, `difficulty`, and `time`. The three numeric
fields are 0x-prefixed hexadecimal strings. Use the epoch selected by `number`
and the effective PoSW `difficulty` to compute an Ethash seal over `sealHash`.
Submit the work hash, 8-byte hex nonce, and 32-byte hex mix hash, in that order:

```text
qkc_submitWork(["<sealHash>", "<0x-prefixed nonce>", "<0x-prefixed mix hash>"])
```

### Cross-shard transaction test

Start a fresh in-memory dev cluster from the repository root.

```sh
make cluster
build/bin/cluster --dev
```

After `Cluster ready`, use Foundry's `cast` in a second terminal to send 1 QKC
from shard 100001 to shard 100002 using the funded developer test account. The
recipient starts with a balance of zero on a fresh cluster.

```sh
XSHARD_A_RPC=http://127.0.0.1:18545
XSHARD_B_RPC=http://127.0.0.1:18546
XSHARD_TO=0x00000000000000000000000000000000000000be
XSHARD_TEST_KEY=0xb71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291

cast balance "$XSHARD_TO" --rpc-url "$XSHARD_B_RPC"
```

The `send` method on QuarkChain's cross-shard outbox precompile emits a
`SentMessage` event on the source shard for relay to the destination. The first
three arguments specify the destination shard (`100002`), the recipient address
(`$XSHARD_TO`), and the amount (`1000000000000000000` base units, or 1 QKC). The
outbox currently supports balance transfers only and requires the last three
arguments to be a destination gas limit of `9000`, `isMove` set to `true`, and
an empty payload (`0x`).

```sh
XSHARD_TX=$(cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  100002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url "$XSHARD_A_RPC" --chain 100001 \
  --private-key "$XSHARD_TEST_KEY" \
  --gas-price 2000000000 --priority-gas-price 2000000000 --gas-limit 120000 \
  --value 1000018000000000000 --async)
echo "$XSHARD_TX"
```

The call's `--value` covers the 1 QKC transfer and 9,000 units of destination gas
at 2 gwei. Source gas is charged separately. The EIP-1559 fee cap and priority fee
cap are both 2 gwei.

Leave the cluster running. The root miner confirms the source block, and the
destination miner credits the deposit in a subsequent shard block. After that,
check the recipient balance on shard 100002 and read the source receipt.

```sh
cast balance "$XSHARD_TO" --rpc-url "$XSHARD_B_RPC"
cast receipt "$XSHARD_TX" --rpc-url "$XSHARD_A_RPC" --async
```

The expected balance is 1 QKC (`1000000000000000000` base units), and the receipt
should show a `status` of `1 (success)`. To see which root block
confirmed the transfer, match the receipt's `blockNumber` to the heights for
shard 100001 in the root head log's `shardHeights` field.

The `m1` regression test covers balances, fees, and repeated deposit and root
delivery.

```sh
go test ./cmd/qkc -run '^TestM1XShardTransfer$' -count=1 -v
```

### Root coinbase reward test

The dev [master configuration](dev/master.toml) sets `Node.CoinbaseAddress` to
`0x1111111111111111111111111111111111111111` and the root block's base
`CoinbaseAmount` to 123 base units. Root rewards are credited on shard 100001,
the first chain in `ChainIDs`. On a fresh `cluster --dev`, check the configured
recipient's balance:

```sh
ROOT_MINER=0x1111111111111111111111111111111111111111
cast balance "$ROOT_MINER" --rpc-url http://127.0.0.1:18545
```

After a root block is mined and a subsequent shard block applies its reward,
the balance should be at least 123 base units and continue to grow as more
rewards arrive. If it is still zero, wait and query again. The balance is a
cumulative total, and each root reward can also include a share of confirmed
shard rewards and fees, so it need not equal the configured base amount.

### Test accounts

Both shards preallocate 1,000,000 QKC (`1000000000000000000000000` base units) to
each account below. These are public test keys; use them only for local development.

| Account | Address | Test private key |
| --- | --- | --- |
| Geth developer account | `0x71562b71999873DB5b286dF957af199Ec94617F7` | `b71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291` |
| Second test account | `0x2B5AD5c4795c026514f8317c7a215E218DcCD6cF` | `0000000000000000000000000000000000000000000000000000000000000002` |

Genesis allocations fund addresses; they do not import or unlock keys. Sign test
transactions with these keys and the target shard's chain ID. For example, query
the first account's balance on chain 100001:

```sh
curl -s http://127.0.0.1:18545 -H 'Content-Type: application/json' \
  --data '{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x71562b71999873DB5b286dF957af199Ec94617F7","latest"],"id":1}'
```

Adding or changing allocations changes the Genesis hash. If you initialized an
earlier example, start with a new data directory (using `--datadir`) or back up and
recreate the old one; restarting an existing chain does not apply new allocations.

### Configuration and startup

The first start writes Genesis, its state, and the chain configuration to the
database. Subsequent starts parse the TOML again and check its Genesis against the
database. After initialization, omitting `[Eth.Genesis]` and its subtables loads
the existing chain from the same data directory. An incompatible Genesis or
changed QuarkChain configuration fails startup.

This starts the local blockchain with the existing PoSW engine and geth's node
lifecycle and RPC services.

Set `ConsensusType` under `[Eth.Genesis.Config.QuarkChain]` to `"POW_ETHASH"`
(shard 100001) or `"POW_SIMULATE"` (shard 100002). Both use PoSW rules; simulation
skips Ethash seal verification. Omitting the field retains the legacy Ethash
behavior. Unknown values, including `"NONE"`, are rejected.

The consensus type is stored with the chain configuration and must match on
restart, even though changing it does not change the Genesis hash. An omitted
value and an explicit `"POW_ETHASH"` are distinct stored configurations.
For an existing database initialized without this field, keep omitting it or use
a new data directory with the updated examples. A database-only restart uses the
stored consensus type.

TODO: initialize `ShardChain` from a Master root checkpoint and connect
cluster transport. 

TOML uses case-sensitive Go field names, quoted big integers and rationals. `geth dumpconfig`
omits Genesis, so keep the original configuration for initializing other nodes.

## Build the devnet root genesis

[devnet/master.toml](devnet/master.toml) references the two slave TOMLs used
by geth. `Root.ShardConfigs` paths resolve relative to the master TOML. Each shard
supplies its own genesis allocation. All shards must agree on the network ID,
ordered `ChainIDs`, `RewardTaxRate` and `MaxBlocksPerRootBlock`. R0 includes one
full shard genesis header per chain in ascending numeric chain ID order. `Root.Genesis.Coinbase`
defaults to the zero address in the R0 header. `Node.CoinbaseAddress` configures
the local mining recipient.

Load the file with `config.LoadMaster(path)` and call
`root.BuildRootGenesis(cfg.Genesis, cfg.ShardGeneses())` to derive R0 offline.

The master dials each slave at its `Node.PrivateHost` and `Node.PrivatePort`.
Slave endpoints require distinct addresses and concrete hosts for dialing.
The master node serves `web3_clientVersion` over the configured HTTP and IPC endpoints.

## Initialize a local root database

Open the dedicated root database and call
`root.SetupRootGenesisBlock(db, cfg.Genesis, cfg.ShardGeneses())`. On first use,
it writes R0, its canonical mapping, head, shard confirmations and root rules in
one batch. On restart, it verifies R0 and the initial confirmations and returns
the effective rules and R0 hash. If the database has a head, it must also have
a canonical R0 mapping.

An initialized database also accepts a TOML with the entire `[Root.Genesis]`
section and its subtables omitted. The referenced slave TOMLs must still agree
with the persisted rules and G0 headers. Use the returned rules to create the
root consensus engine and call `root.New`, which validates and restores the
persisted head. Initialization is local and can run before a cluster connection
exists.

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
