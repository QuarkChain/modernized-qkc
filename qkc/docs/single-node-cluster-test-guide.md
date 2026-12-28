# Single-node QuarkChain cluster test guide

Run the commands from the repository root on Unix. With the dev preset,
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
logs label the master `[ROOT]` and the shards `[110001]` and `[110002]`.

In a second terminal, query the latest heights with Foundry's `cast` and `jq`.
Repeat the queries to see each chain advance. Simulated block times vary.

```sh
# Root
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq -er '.number' | cast to-dec

# Shard 110001
cast block-number --rpc-url http://127.0.0.1:18545

# Shard 110002
cast block-number --rpc-url http://127.0.0.1:18546
```

## Test a cross-shard transfer

Use a fresh `cluster --dev` instance and wait for `Cluster ready`. Run these
steps in the same shell. The Geth developer account starts with 1,000,000 QKC
on shard 110001 and the recipient with zero on shard 110002.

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

Send 1 QKC from shard 110001 using the funded developer account. The cross-shard
outbox precompile emits a `SentMessage` event for relay to the destination.
The first three arguments specify the destination shard, the recipient and the
amount in base units. The outbox currently supports balance transfers only.
The last three arguments must be a destination gas limit of `9000`,
`isMove` set to `true` and an empty payload.

```sh
XSHARD_AMOUNT=1000000000000000000
XSHARD_TX=$(cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  110002 "$XSHARD_TO" "$XSHARD_AMOUNT" 9000 true 0x \
  --rpc-url "$XSHARD_A_RPC" --chain 110001 \
  --private-key "$XSHARD_TEST_KEY" --value 1000018000000000000 --async)
echo "$XSHARD_TX"
```

`cast` estimates the source gas limit and fees. The example's `--value` covers
1 QKC plus 9,000 units of destination gas at up to 2 gwei per unit. The outbox
charges the source transaction's effective gas price and refunds any excess.
If the price exceeds 2 gwei, increase `--value` to cover the difference.

Leave the cluster running. The source receipt becomes available after shard
110001 mines and indexes the transaction. Shard 110002 credits the deposit in
a later shard block after the root confirms the source block. If the balance
is still zero or the receipt query reports that indexing is in progress, wait
and repeat the queries.

```sh
cast balance "$XSHARD_TO" --rpc-url "$XSHARD_B_RPC"
cast receipt "$XSHARD_TX" --rpc-url "$XSHARD_A_RPC" --async
```

The recipient should have 1 QKC (`1000000000000000000` base units), and the
source receipt should show `status` as `1 (success)`.

After the source transaction succeeds, check the sender's balance on shard
110001 again. The sender pays 1 QKC plus gas on both shards. The source
receipt's `gasUsed` excludes the 9,000 units of destination gas, so add them
before multiplying by `effectiveGasPrice`. The `bc` comparison prints `1` when
the amounts match in wei.

```sh
XSHARD_AFTER=$(cast balance "$XSHARD_FROM" --rpc-url "$XSHARD_A_RPC")
printf 'Sender after = %s wei\n' "$XSHARD_AFTER"
XSHARD_GAS_USED=$(cast receipt "$XSHARD_TX" gasUsed --rpc-url "$XSHARD_A_RPC")
XSHARD_GAS_PRICE=$(cast receipt "$XSHARD_TX" effectiveGasPrice --rpc-url "$XSHARD_A_RPC")
echo "$XSHARD_BEFORE - $XSHARD_AFTER == $XSHARD_AMOUNT + ($XSHARD_GAS_USED + 9000) * $XSHARD_GAS_PRICE" | bc
```

## Verify root mining rewards

The [dev master preset](../config/dev/master.toml) sets the following root
mining recipient and a base reward of 123 base units. Shard 110001 credits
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
By default, `DataDir = ""` keeps all chain state in memory.

### Restart with persistent storage

Set a distinct `DataDir` under `[Node]` in each TOML file.

| Configuration file (relative to the repository root) | Example `DataDir` |
| --- | --- |
| [qkc/config/dev/master.toml](../config/dev/master.toml) | `"./qkc-data/local/root"` |
| [qkc/config/dev/slave-110001.toml](../config/dev/slave-110001.toml) | `"./qkc-data/local/shard-110001"` |
| [qkc/config/dev/slave-110002.toml](../config/dev/slave-110002.toml) | `"./qkc-data/local/shard-110002"` |

Run `build/bin/cluster --dev` from the repository root each time.

For a separate local configuration, you can copy the three TOMLs to
`qkc-data/local-config/`, edit the copies and launch with
`build/bin/cluster --config qkc-data/local-config/master.toml`.

The first launch with empty data directories starts from genesis. On restart
with the same directories, each shard resumes at the last block confirmed by
the root chain.

`cluster mine` prints `accepted` when the shard accepts a block. To keep that
block across restarts, wait for the root chain to confirm it before shutting
down.

Once the persistent cluster has initialized, you can omit `[Root.Genesis]`
and its subtables from the master TOML before restarting. Keep
`[Eth.Genesis]` in both slave TOMLs so the master can check their genesis
data against its stored root genesis block (R0).

## Test external Ethash mining on shard 110001

If the cluster is running, stop it first. Use the default in-memory `dev`
preset for this test. Switching from `POW_SIMULATE` to `POW_ETHASH` requires
a fresh shard database.

Change two settings in [qkc/config/dev/slave-110001.toml](../config/dev/slave-110001.toml).
Leave the master and shard 110002 mining locally with `POW_SIMULATE`.

| TOML section | Setting | Default | For this test |
| --- | --- | --- | --- |
| `[Node]` | `StartLocalMining` | `true` | `false` |
| `[Eth.Genesis.Config.QuarkChain]` | `ConsensusType` | `"POW_SIMULATE"` | `"POW_ETHASH"` |

```sh
make cluster
build/bin/cluster --dev
```

Wait for `Cluster ready`. In a second terminal, check the shard height, mine
one block with the CPU test client, then check the height again. The shard
uses `CoinbaseAddress` from `slave-110001.toml` unless you pass `--coinbase <address>`.

```sh
cast block-number --rpc-url http://127.0.0.1:18545
build/bin/cluster mine --rpc http://127.0.0.1:18545
cast block-number --rpc-url http://127.0.0.1:18545
```

The client should print `accepted: number=1` and the shard height should rise
from 0 to 1. In the launch terminal, wait for a `[ROOT]` log entry with
`110001:[1]` in `shardHeights`. This means the root chain has confirmed the
shard block.

To keep mining, add `--loop` to the `cluster mine` command. Press Ctrl-C to
stop the miner. Stop the cluster and restore both settings after the test.

## Test external Ethash mining on the root chain

Stop the cluster. Leave both shards on their default `dev` settings and edit
[qkc/config/dev/master.toml](../config/dev/master.toml).

1. Under `[Node]`, set `StartLocalMining = false`.
2. Under `[Root.Genesis.Config]`, set `ConsensusType = "POW_ETHASH"`.

Start the cluster in the first terminal.

```sh
make cluster
build/bin/cluster --dev
```

Wait for `Cluster ready`, then mine one root block in a second terminal.
Pass the master's HTTP endpoint with `--rpc`. If you omit `--coinbase`,
the master uses `CoinbaseAddress` under `[Node]` in `master.toml`.

```sh
build/bin/cluster mine --root --rpc http://127.0.0.1:18391
```

The client should print `accepted: number=1`. To keep mining, add `--loop`
to the command above. Press Ctrl-C to stop the miner.

Stop the cluster. Keep these settings for the PoSW test below, or restore
`StartLocalMining = true` and `ConsensusType = "POW_SIMULATE"`.

## Test root PoSW mining

Start with the [root Ethash settings above](#test-external-ethash-mining-on-the-root-chain).
In `master.toml`, set `StakingEnabled = true` under `[Root.Genesis.Config.PoSW]`.

To get the PoSW discount, the staking account (`--coinbase`) must have
confirmed stake and unused quota in the current window. Its authorized
signer must sign the `sealHash` returned by the master. Use only test keys
and a trusted master.

### Stake 10 QKC on shard 110001

Run `build/bin/cluster --dev`. Wait for `Cluster ready` and the first
`[110001] Mined block` log entry so the shard can index transactions.

In a second terminal, send 10 QKC (`10ether`) to the root staking contract.
At 1 QKC per block, this covers all 10 blocks in the sliding window.
This example uses the dev preset's [first test account](../config/README.md#test-accounts).
Its private key is public. You can replace `STAKER_KEY` below with the key
for any test account that has enough QKC on shard 110001 for the deposit
and gas.

```sh
STAKER_KEY=0xb71c71a67e1177ad4e901695e1b4b9ee17ae16c6668d313eac2f96dbcda3f291
STAKER=$(cast wallet address --private-key "$STAKER_KEY")
cast send 0x514b430000000000000000000000000000000001 --value 10ether \
  --rpc-url http://127.0.0.1:18545 --private-key "$STAKER_KEY"
```

### Confirm the stake and mine signed root blocks

Wait for `status 1 (success)`. In the same terminal, mine with the dev master's
reward address to confirm the deposit. Repeat these commands until `root_getWork`
returns `"diffDivider":"0xa"` for the staking account.

```sh
ROOT_RPC=http://127.0.0.1:18391
build/bin/cluster mine --root --rpc "$ROOT_RPC"
cast rpc root_getWork "$STAKER" --rpc-url "$ROOT_RPC"
```

Run the command below twice. The client signs with the key for the dev
preset's first account by default. If you staked from another account,
add `--privateKey "$STAKER_KEY"` (32 bytes in hex, with or without `0x`).
If the staking account authorized a separate signer, pass that signer's
key instead and keep `--coinbase "$STAKER"`.

```sh
build/bin/cluster mine --root --rpc "$ROOT_RPC" --coinbase "$STAKER"
```

Both runs should print one tenth of the base difficulty, rounded down
(e.g. `difficulty=102` for 1024), then `accepted: number=...`. Check that
the latest header shows the staking address and a nonzero signature.

```sh
cast rpc root_getHeaderByNumber latest --rpc-url "$ROOT_RPC" \
  | jq '{miner, signature}'
```

After the test, stop the cluster. Restore `StartLocalMining = true`,
`ConsensusType = "POW_SIMULATE"` and `StakingEnabled = false`.
