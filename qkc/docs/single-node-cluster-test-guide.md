# Single-node QuarkChain cluster test guide

Run the commands from the repository root on Unix. With the supplied presets,
the launcher hosts the master and starts two geth child processes, one per
shard. See the [configuration reference](../config/README.md) for the TOML fields
and [External P2P Networking](../config/README.md#external-p2p-networking) for bootnode setup.

## Start the cluster and check block production

```sh
make cluster
build/bin/cluster --dev
```

With this preset, each shard starts mining once it accepts the root checkpoint.
The master starts its miner after all shards acknowledge the checkpoint and
root recovery completes. Wait for `Cluster ready` before issuing the queries
below. The miners can produce blocks with empty transaction pools. The launcher's
logs label the master `[ROOT]` and the shards `[100001]` and `[100002]`.

In a second terminal, query the latest heights with Foundry's `cast` and `jq`.
Repeat the queries to see each chain advance. Simulated block times vary.

```sh
# Root
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq -er '.number' | cast to-dec

# Shard 100001
cast block-number --rpc-url http://127.0.0.1:18545

# Shard 100002
cast block-number --rpc-url http://127.0.0.1:18546
```

## Test a cross-shard transfer

Use a fresh `cluster --dev` instance and wait for `Cluster ready`. Run these
steps in the same shell. The Geth developer account starts with 1,000,000 QKC
on shard 100001 and the recipient with zero on shard 100002.

```sh
XSHARD_A_RPC=http://127.0.0.1:18545
XSHARD_B_RPC=http://127.0.0.1:18546
XSHARD_TO=0x00000000000000000000000000000000000000be
XSHARD_TEST_KEY=0xb71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291
XSHARD_FROM=$(cast wallet address --private-key "$XSHARD_TEST_KEY")

XSHARD_BEFORE=$(cast balance "$XSHARD_FROM" --rpc-url "$XSHARD_A_RPC")
printf 'Sender before = %s wei\n' "$XSHARD_BEFORE"
cast balance "$XSHARD_TO" --rpc-url "$XSHARD_B_RPC"
```

Send 1 QKC from shard 100001 using the funded developer account. The cross-shard
outbox precompile emits a `SentMessage` event for relay to the destination.
The first three arguments specify the destination shard, the recipient and the
amount in base units. The outbox currently supports balance transfers only.
The last three arguments must be a destination gas limit of `9000`,
`isMove` set to `true` and an empty payload.

```sh
XSHARD_VALUE=1000018000000000000
XSHARD_TX=$(cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  100002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url "$XSHARD_A_RPC" --chain 100001 \
  --private-key "$XSHARD_TEST_KEY" \
  --gas-price 2000000000 --priority-gas-price 2000000000 --gas-limit 120000 \
  --value "$XSHARD_VALUE" --async)
echo "$XSHARD_TX"
```

The call's `--value` covers the 1 QKC transfer and 9,000 units of destination gas
at 2 gwei. Source gas is charged separately. The EIP-1559 fee cap and priority
fee cap are both 2 gwei.

Leave the cluster running. The source receipt becomes available after shard
100001 mines and indexes the transaction. Shard 100002 credits the deposit in
a later shard block after the root confirms the source block. If the balance
is still zero or the receipt query reports that indexing is in progress, wait
and repeat the queries.

```sh
cast balance "$XSHARD_TO" --rpc-url "$XSHARD_B_RPC"
cast receipt "$XSHARD_TX" --rpc-url "$XSHARD_A_RPC" --async
```

The recipient should have 1 QKC (`1000000000000000000` base units), and the
source receipt should show `status` as `1 (success)`.

After the source receipt succeeds, check the sender's balance on shard 100001
again. The decrease should equal the transaction's `--value` plus the source
fee (`gasUsed × effectiveGasPrice` from the receipt). The `bc` comparison
prints `1` when the amounts match in wei.

```sh
XSHARD_AFTER=$(cast balance "$XSHARD_FROM" --rpc-url "$XSHARD_A_RPC")
printf 'Sender after = %s wei\n' "$XSHARD_AFTER"
XSHARD_GAS_USED=$(cast receipt "$XSHARD_TX" gasUsed --rpc-url "$XSHARD_A_RPC")
XSHARD_GAS_PRICE=$(cast receipt "$XSHARD_TX" effectiveGasPrice --rpc-url "$XSHARD_A_RPC")
echo "$XSHARD_BEFORE - $XSHARD_AFTER == $XSHARD_VALUE + $XSHARD_GAS_USED * $XSHARD_GAS_PRICE" | bc
```

## Verify root mining rewards

The [dev master preset](../config/dev/master.toml) sets the following root
mining recipient and a base reward of 123 base units. Shard 100001 credits
the reward because it is first in `ChainIDs`.

```sh
ROOT_MINER=0x1111111111111111111111111111111111111111
cast balance "$ROOT_MINER" --rpc-url http://127.0.0.1:18545
```

After a root block is mined and a subsequent shard block applies its reward,
the balance should be at least 123 base units and grow as more rewards arrive.
If the balance is still zero, wait and query again. The balance is cumulative.
Each root reward can also include a share of confirmed shard rewards and fees.

## Stop or restart the cluster

Press Ctrl-C in the launch terminal or send SIGTERM to the launcher. It closes
the master, signals any remaining shards and waits for them to exit.

`build/bin/cluster --dev` reads the dev preset from disk on every launch.
The supplied files set `DataDir = ""` and keep chain state in memory. To
persist it, edit `DataDir` under `[Node]` directly in each file.

| Configuration file (relative to the repository root) | Example `DataDir` |
| --- | --- |
| [qkc/config/dev/master.toml](../config/dev/master.toml) | `"./qkc-data/local/root"` |
| [qkc/config/dev/slave-100001.toml](../config/dev/slave-100001.toml) | `"./qkc-data/local/shard-100001"` |
| [qkc/config/dev/slave-100002.toml](../config/dev/slave-100002.toml) | `"./qkc-data/local/shard-100002"` |

Run `build/bin/cluster --dev` from the repository root each time. The first
launch with empty data directories starts from genesis. Later launches resume
from those directories.

For a separate local configuration, you can copy the three TOMLs to
`qkc-data/local-config/`, edit the copies and launch with
`build/bin/cluster --config qkc-data/local-config/master.toml`.

Once the persistent cluster has initialized, you can omit `[Root.Genesis]`
and its subtables from the master TOML before restarting. Keep
`[Eth.Genesis]` in both slave TOMLs so the master can check their genesis
data against its stored root genesis block (R0).

## Test external Ethash mining with the Milestone 1 driver (legacy workflow)

**TODO** Replace the standalone `m1` workflow with an external Ethash mining
test that runs against a cluster with a real QKC master.

Stop any cluster using the same ports before starting the standalone `m1`
driver. By default it loads `qkc/config/devnet/slave-100001.toml`, uses that
shard's data directory and builds an offline R0 from its genesis header. All
selected shards must be at genesis. To keep an existing devnet database,
pass `build/bin/qkc m1 --config` a copy of the slave TOML with a fresh
`Node.DataDir`. When selecting files explicitly, pass one `--config` per shard.
The optional devnet shard 100002 uses `POW_SIMULATE`. The driver leaves
local seal search disabled.

```sh
make qkc
build/bin/qkc m1
```

In a second terminal, run the CPU test client to mine one low-difficulty Ethash
block. It fetches work, searches for a nonce using light Ethash, and submits the
seal. It prints the work, seal and acceptance, then exits.

```sh
build/bin/qkc mine --rpc http://127.0.0.1:18545 --coinbase 0x222222222222222222222222222222222222222A
```

Advance the offline root manually. One call relays deposits between the
started shards, confirms up to `MaxBlocksPerRootBlock` pending headers per
shard and returns the root tip. If there are no pending headers, it returns
the same tip. The command accepts the HTTP endpoint of any shard in the same
`m1` process.

```sh
build/bin/qkc m1 root --rpc http://127.0.0.1:18545
```

To request work directly from the shard's `qkc` RPC namespace, supply a coinbase
address.

```sh
cast rpc qkc_getWork 0x222222222222222222222222222222222222222A --rpc-url http://127.0.0.1:18545
```

The result contains `sealHash` and three 0x-prefixed hexadecimal fields
`number`, `difficulty` and `time`. Use the epoch selected by `number` and the
effective PoSW `difficulty` to compute an Ethash seal over `sealHash`. Submit
the work hash, 8-byte hex nonce and 32-byte hex mix hash in that order.

```json
{"jsonrpc":"2.0","id":1,"method":"qkc_submitWork","params":["<sealHash>","<0x-prefixed nonce>","<0x-prefixed mix hash>"]}
```

Press Ctrl-C in the `m1` terminal to close the nodes.
