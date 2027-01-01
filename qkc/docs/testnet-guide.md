# QuarkChain testnet guide

You can [join an existing QuarkChain testnet](#join-an-existing-testnet) or
[start your own](#start-a-new-testnet).

On each node, `cluster` runs the root-chain master and starts one `geth`
process for each of the eight shards. One node serves as the bootnode to
help the others find peers. See the [network reference](#network-reference)
for chain IDs, RPC ports and mining parameters.

## Join an existing testnet

Use the release or commit provided by the testnet operator. Its
[`qkc/config/testnet/`](../config/testnet/) directory includes the bootnode's
Ethereum Node Record (ENR) and the matching genesis settings for every chain.
Peers check the network ID and the hash of the first root block (R0).

### Install the release

Use the exact [release tag](https://github.com/QuarkChain/modernized-qkc/releases)
provided by the operator, including the `qkc-v` prefix.
The example downloads the x86-64 Linux package. On macOS 15 or later, set
`platform` to `darwin-arm64` for Apple silicon or `darwin-amd64` for Intel.
For optional verification, use the release's `SHA256SUMS` or GitHub build attestation.

Extract the archive in a directory with a short path, such as `$HOME`.
Each shard's absolute IPC socket path includes the release directory. If the
full path exceeds 107 bytes on Linux or 103 bytes on macOS, the cluster fails
to start with `bind: invalid argument`.

```sh
tag='<release-tag>'
platform=linux-amd64
bundle="$tag-$platform"
curl -fLO "https://github.com/QuarkChain/modernized-qkc/releases/download/$tag/$bundle.tar.gz"
tar -xzf "$bundle.tar.gz"
cd "$bundle"
```

Run the rest of the guide from this directory. By default, the node stores
its data under `./qkc-data/testnet/` relative to this directory.

### Upgrade an existing node

These commands assume the same genesis and the default data paths.
If the genesis changes, start with a fresh data directory.

[Stop the miners and the cluster](#stop-restart-and-reset) and wait for them
to exit. From the newly extracted directory, set `old` to the previous
release directory and compare the master and shard configurations.

```sh
old=../qkc-v0.1.0-rc.1-linux-amd64
diff -ru "$old/qkc/config/testnet" qkc/config/testnet
```

Reapply local settings to the corresponding files in the new release. Check
`NAT` in `master.toml` and `CoinbaseAddress` and `HTTPHost` in each shard's
`slave-*.toml`. On the bootnode, keep `BootstrapNodesV5 = []` in `master.toml`.

In the same shell, move the databases and node key, then start the cluster.

```sh
test ! -e qkc-data &&
  mv "$old/qkc-data" . &&
  build/bin/cluster --config qkc/config/testnet/master.toml
```

Once the cluster is ready, [verify the node](#verify-the-node).

### Build

To build from source on Unix, check out the operator's tag or commit and run
this command from the repository root:

```sh
make cluster
```

### Launch the cluster

To accept inbound peers, set `NAT = "extip:<public-ip>"` under `[Node.P2P]`
in `qkc/config/testnet/master.toml`.

To run an archive node, set `NoPruning = true` and `StateHistory = 0` under
`[Eth]` in each `qkc/config/testnet/slave-*.toml` file.
To retain the full state history, apply these settings before the first sync.

The root and shard RPCs listen on all network interfaces without authentication.
To use them from other computers, allow TCP 18391 (root) and 18545 to 18552
(shards) in the firewall, preferably only from IP addresses you trust.

```sh
build/bin/cluster --config qkc/config/testnet/master.toml
```

When the launcher logs `Cluster ready`, leave it running. If you're joining
a testnet, [check the node's peers and sync progress](#verify-the-node).
If you're starting a new testnet, [share the bootnode's ENR](#share-the-bootnode-enr).

### Verify the node

Open a second terminal in the directory where you launched the node to check
the master's peers.

```sh
build/bin/geth attach --exec 'admin.peers.map(p => p.protocols.qkc)' \
  ./qkc-data/testnet/root/qkc-master.ipc
```

The master needs at least one peer with status `ready` to sync the root chain
and all eight shards. To monitor sync progress, run the following command
in the second terminal.

```sh
build/bin/cluster stats
```

The command prints a row immediately and every 10 seconds until you press
Ctrl+C. Each row shows the local time, the master's sync status, the root
height and each shard's chain ID and height. `Syncing` is `True` when the
master has queued or active root sync tasks. Compare the root and shard
heights with the bootnode's to check whether all chains have caught up.

By default, `cluster stats` queries the master on `127.0.0.1:18391` and the
eight shards on ports 18545–18552. Use `--ip`, `--root-port`, `--shard-ports`
and `--interval` to override these settings. The command exits on the first
RPC error. List only the shard ports your node serves, in display order.
The command reads each shard's chain ID once at startup. Restart `cluster stats`
if a port starts serving a different shard.

Once your node is in sync, you can [mine blocks](#mine-blocks),
[send transactions](#send-transactions), or [test PoSW staking](#test-posw-staking).

## Start a new testnet

Start with a fresh `./qkc-data/testnet/` directory on every node.
On the bootnode host, [install the release](#install-the-release)
or [build the binaries](#build), then edit
`qkc/config/testnet/master.toml`.

Set `Root.Genesis.Timestamp` to the output of `date +%s` for a distinct R0.
Use the same value on all nodes, no earlier than any shard's genesis.

Set `BootstrapNodesV5 = []` under `[Node.P2P]`. If the bootnode is behind
a firewall or NAT, allow or forward UDP 60606 for peer discovery and
TCP 60606 for peer connections. Then [launch the cluster](#launch-the-cluster)
with inbound peering enabled.

### Share the bootnode ENR

Retrieve the bootnode's ENR in another terminal in the directory where you
launched the node.

```sh
build/bin/geth attach --exec 'admin.nodeInfo.enr' \
  ./qkc-data/testnet/root/qkc-master.ipc
```

In the `qkc/config/testnet/` preset for joining nodes, set `BootstrapNodesV5`
in `master.toml` to include this ENR. Keep the bootnode's `NAT` setting local
to its host. Share the Git tag or commit containing the preset with
[joining operators](#join-an-existing-testnet), then [start miners](#mine-blocks).

## Mine blocks

In a separate shell on the node's host, start one [CPU miner](../config/README.md#cpu-test-client)
per chain. Each uses one thread. Pass `--coinbase <address>` to override the
[default reward address](#accounts).

```sh
mkdir -p qkc-data/testnet/miners
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  < /dev/null > qkc-data/testnet/miners/root.log 2>&1 &
for port in 18545 18546 18547 18548 18549 18550 18551 18552; do
  build/bin/cluster mine --loop --rpc "http://127.0.0.1:$port" \
    < /dev/null > "qkc-data/testnet/miners/$port.log" 2>&1 &
done
tail -F qkc-data/testnet/miners/*.log
```

Each miner logs `accepted: number=...` for every block it mines.
[Check the block heights](#verify-the-node) in another terminal.

### Stop the miners

In the shell that started the miners, press Ctrl-C if `tail -F` is still
showing logs. The miners keep running in the background. To stop all root
and shard miners started by this shell, run the following command.

```sh
pkill -P "$$" -f '(^|/)cluster mine( |$)'
```

To stop one miner, run `jobs` and use its job number, for example
`kill %1` for job 1.

## Send transactions

Both examples send 1 QKC from your wallet on shard 110001.

If your wallet needs test QKC, [mine on shard 110001](#mine-blocks) with your
address as the coinbase before testing transfers.

### Transfer with MetaMask

Add a custom network in MetaMask. Each shard has its own
[chain ID and RPC port](#chain-ids-and-ports). For shard 110001, enter these
settings and select the network.

| Field | Value |
| --- | --- |
| Network name | `QKC testnet 110001` (suggested) |
| RPC URL | `http://<node-ip>:18545` |
| Chain ID | `110001` |
| Currency symbol | `QKC` |

Send 1 QKC to another address with the fees MetaMask suggests, then check that
the recipient's balance on shard 110001 increases by 1 QKC.

### Cross-shard transfer with cast

Call the outbox on shard 110001 to send 1 QKC to a new address on shard 110002.
The example's `--value` covers the transfer and 9,000 units of destination gas
at up to 2 gwei per unit. Increase `--value` if the source transaction's
effective gas price is higher. The outbox refunds any excess.
See the [outbox arguments and fee calculation](single-node-cluster-test-guide.md#test-a-cross-shard-transfer).

```sh
NODE_IP='<node-ip>'
XSHARD_KEY='<your-test-wallet-private-key>'
XSHARD_TO=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  110002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url "http://$NODE_IP:18545" --private-key "$XSHARD_KEY" \
  --value 1000018000000000000
```

Shard 110002 credits the recipient after a root block confirms the source
block, usually within one to two minutes. The balance should then be 1 QKC.

```sh
cast balance "$XSHARD_TO" --ether --rpc-url "http://$NODE_IP:18546"
```

## Test PoSW staking

Stakes are locked in the staking contracts deployed at genesis. The miner's
coinbase must send the stake itself. A coinbase's quota is
`stake / StakePerBlock` blocks, capped at `WindowSize`. A block gets the
discounted difficulty (`difficulty / DiffDivider`) while the coinbase has
mined fewer blocks than its quota among the previous `WindowSize - 1` blocks.
Blocks mined before the stake count too.

On a fresh testnet, use [account 2](#accounts) as the staker for both
examples. Account 1 remains the default miner. On an existing network, use
the key of a fresh account funded with 5,120,000 QKC on shard 110002 for
shard PoSW and 20,000,000 QKC on shard 110001 for root PoSW, plus gas on
each shard.

```sh
STAKER_KEY='<account-2-private-key>'
STAKER=$(cast wallet address --private-key "$STAKER_KEY")
```

### Shard PoSW

Stake 5,120,000 QKC on shard 110002 to cover its full window of 256 blocks at
20,000 QKC each. For another shard, use its [stake per block](#chain-ids-and-ports).

```sh
SHARD_RPC='http://<node-ip>:18546'
cast send 0x514b430000000000000000000000000000000002 --value 5120000ether \
  --rpc-url "$SHARD_RPC" --private-key "$STAKER_KEY"
```

The stake applies from the next block. To see its effect, compare the mining
difficulty of the staking account with that of an unstaked address, such as
account 1 on a fresh testnet.

```sh
# Staking account: discounted difficulty
cast rpc shard_getWork "$STAKER" --rpc-url "$SHARD_RPC" \
  | jq -r '.difficulty' | cast to-dec
# Account 1, no stake: base difficulty
cast rpc shard_getWork 0xea0A5a608751937FfA5371756c6526bbA1d3a203 \
  --rpc-url "$SHARD_RPC" | jq -r '.difficulty' | cast to-dec
```

The first result should be about one twentieth of the second, for example 84
and 1,688. Shard miners use the discounted difficulty automatically.

### Root PoSW

Send 20,000,000 QKC from `$STAKER` (account 2 on a fresh testnet) to the
root staking contract on shard 110001. Leave the shard miners running to
include the deposit, and account 1's root miner running to confirm the shard
block. Since the staker has mined none of the last 511 root blocks, all
20 discounted blocks are available once the deposit is confirmed.

```sh
cast send 0x514b430000000000000000000000000000000001 --value 20000000ether \
  --rpc-url http://127.0.0.1:18545 --private-key "$STAKER_KEY"
```

After a root block confirms the deposit, `root_getWork` should return
`"diffDivider": "0x2710"` (10,000) for the staking account.

```sh
cast rpc root_getWork "$STAKER" --rpc-url http://127.0.0.1:18391 \
  | jq '{number, difficulty, diffDivider}'
```

Once the divider appears, [stop account 1's root miner](#stop-the-miners)
in its original shell. Mine one root block with the staking account.
If the account has already designated a signer with `setSigner`, use that
signer's key for `--privateKey`.

```sh
build/bin/cluster mine --root --rpc http://127.0.0.1:18391 \
  --coinbase "$STAKER" --privateKey "$STAKER_KEY"
```

With a single root miner, check the latest header for the staking address
and a nonzero signature before restarting account 1's [root miner](#mine-blocks).

```sh
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq '{miner, signature}'
```

Stakes remain locked until the staking account calls `unlock()`. It can call
`withdrawAll()` three days later.

## Stop, restart and reset

If you started miners, [stop them](#stop-the-miners) first. Press Ctrl-C in
the cluster terminal. To restart, [launch the cluster](#launch-the-cluster)
with the same data directory. Each shard resumes at its last root-confirmed block.

To reset a node, stop it and delete `./qkc-data/testnet/`. Use fresh data
directories on all nodes when switching to a new genesis. Resetting the
bootnode also removes its node key from `./qkc-data/testnet/root/`.
After restarting the bootnode, [share the new ENR](#share-the-bootnode-enr).

## Network reference

### Chain IDs and ports

| Chain | Chain ID | HTTP RPC | Private port | PoSW stake per block |
| --- | --- | --- | --- | --- |
| Root | - | `http://127.0.0.1:18391` | 18491 | 1,000,000 QKC, staked on shard 110001 |
| Shard 0 | 110001 | `http://127.0.0.1:18545` | 38000 | PoSW disabled |
| Shard 1 | 110002 | `http://127.0.0.1:18546` | 38001 | 20,000 QKC |
| Shard 2 | 110003 | `http://127.0.0.1:18547` | 38002 | 40,000 QKC |
| Shard 3 | 110004 | `http://127.0.0.1:18548` | 38003 | 80,000 QKC |
| Shard 4 | 110005 | `http://127.0.0.1:18549` | 38004 | 160,000 QKC |
| Shard 5 | 110006 | `http://127.0.0.1:18550` | 38005 | 320,000 QKC |
| Shard 6 | 110007 | `http://127.0.0.1:18551` | 38006 | 40,000 QKC |
| Shard 7 | 110008 | `http://127.0.0.1:18552` | 38007 | 160,000 QKC |

The dev preset uses the same network ID and shares chain IDs 110001 and
110002 with the testnet. Their root genesis hashes distinguish them during
peering. When adding either chain ID to a wallet, check the RPC endpoint.

### Consensus parameters

The root chain and all eight shards use Ethash with external CPU miners.
The root chain and shards 110002–110008 also use PoSW.
The staking and reward settings follow the root and chains 0 to 7 in
pyquarkchain's [mainnet configuration](https://github.com/QuarkChain/pyquarkchain/blob/master/mainnet/singularity/cluster_config_template.json).

| Parameter | Root | Shards |
| --- | --- | --- |
| `AdjustmentCutoff` / `AdjustmentFactor` | 40 / 1024 | 7 / 512 |
| Estimated average block time after difficulty adjustment | About 58 s | About 10 s |
| Block subsidy (`CoinbaseAmount`) | 156 QKC | 6.5 QKC |
| `EpochInterval` in blocks / `DecayFactor` | 525,600 / 0.88 | 3,153,600 / 0.88 |
| PoSW `WindowSize` / `DiffDivider` | 512 / 10,000 | 256 / 20 |

For ordinary PoW, the estimated mean block time is `AdjustmentCutoff / ln(2)`.
This assumes steady hash power, exponentially distributed block intervals
and difficulty above the minimum. The root and shards use the same
[difficulty adjustment rule](../../consensus/poswshard/difficulty.go).

All chains share `NetworkID = 110000`, `RewardTaxRate = 0.5` and
`MaxBlocksPerRootBlock = 18`. Each shard has a genesis gas limit of
12,000,000. Shard stake requirements decay with the block subsidy
(`PoSWStakingDecayEnabled = true`). Root rewards are credited on shard 110001.
For the TOML fields, see the [configuration reference](../config/README.md).

### Initial difficulty

| Chain | Genesis difficulty | `MinimumDifficulty` |
| --- | --- | --- |
| Root | 10,000 | 2,500 |
| Each shard | 2,000 | 512 |

pyquarkchain uses the genesis difficulty as its minimum. The testnet uses
lower minimums so difficulty can fall on slower machines.
For block 1, the node adjusts the genesis difficulty using
the time since genesis. After a long pause, the new block's difficulty can
fall by up to 99/1024 of its parent's difficulty on the root chain or
99/512 on a shard.

### Accounts

The genesis funds two accounts with 1,000,000,000 QKC each on every shard.
The testnet operator holds their private keys.

| Account | Address | Use in this guide |
| --- | --- | --- |
| Account 1 | `0xea0A5a608751937FfA5371756c6526bbA1d3a203` | Default mining recipient and unstaked comparison for [shard PoSW](#shard-posw) |
| Account 2 | `0x6BA347c11A7E3499C06f6fDF612e247c2Dab9d61` | Dedicated staker for the operator's [shard and root PoSW tests](#test-posw-staking) |

To change the default reward address, set `CoinbaseAddress` under `[Node]`
in the master and each shard TOML before launch.
