# QuarkChain testnet guide

The [testnet preset](../config/testnet/) runs a root chain and six shards.
All seven chains use Ethash proof of work mined by external CPU miners. The
root chain and shards 110002 to 110006 also use PoSW with pyquarkchain's
mainnet staking parameters. Every node runs the cluster launcher, which hosts
the master and starts one geth child process per shard. One node also serves
as the bootnode for peer discovery.

Run the commands from the repository root on Unix. The checks use Foundry's
`cast` and `jq`. See the [configuration reference](../config/README.md) for
the TOML fields and the [single-node cluster test guide](single-node-cluster-test-guide.md)
for more on the mining and staking RPCs.

## Network parameters

Every node must use the same genesis sections in all seven TOML files. A
change to any of them changes the root genesis hash (R0), and nodes with
different R0 hashes do not peer.

| Chain | Chain ID | HTTP RPC | Private port | PoSW stake per block |
| --- | --- | --- | --- | --- |
| Root | - | `http://127.0.0.1:18391` | 18491 | 1,000,000 QKC, staked on shard 110001 |
| Shard 0 | 110001 | `http://127.0.0.1:18545` | 38000 | PoSW disabled |
| Shard 1 | 110002 | `http://127.0.0.1:18546` | 38001 | 20,000 QKC |
| Shard 2 | 110003 | `http://127.0.0.1:18547` | 38002 | 40,000 QKC |
| Shard 3 | 110004 | `http://127.0.0.1:18548` | 38003 | 80,000 QKC |
| Shard 4 | 110005 | `http://127.0.0.1:18549` | 38004 | 160,000 QKC |
| Shard 5 | 110006 | `http://127.0.0.1:18550` | 38005 | 320,000 QKC |

The other consensus parameters follow the root and chains 0 to 5 of
pyquarkchain's mainnet `cluster_config_template.json`.

| Parameter | Root | Shards |
| --- | --- | --- |
| `AdjustmentCutoff` / `AdjustmentFactor` | 40 / 1024 | 7 / 512 |
| Average block time | About 58 s | About 10 s |
| Block subsidy (`CoinbaseAmount`) | 156 QKC | 6.5 QKC |
| `EpochInterval` in blocks / `DecayFactor` | 525,600 / 0.88 | 3,153,600 / 0.88 |
| PoSW `WindowSize` / `DiffDivider` | 512 / 10,000 | 256 / 20 |

The difficulty adjustment settles at an average block time of about
`AdjustmentCutoff / ln 2`, which matches mainnet's 60-second root and
10-second shard targets. All chains share `NetworkID = 110000`,
`RewardTaxRate = 0.5`, `MaxBlocksPerRootBlock = 18` and a 12,000,000 gas
limit. As on mainnet, shard stake requirements decay with the block subsidy
(`PoSWStakingDecayEnabled = true`). Root rewards are credited on shard 110001.

The dev preset uses the same network ID, and its chain IDs 110001 and 110002
overlap with the testnet's. Dev and testnet nodes never peer because their R0
hashes differ, but wallets cannot tell the two networks apart by chain ID.

### Initial difficulty

The CPU test client `cluster mine` computes light Ethash on one thread. Its
hash rate is limited by memory access rather than by the number of cores. On
a 12-core arm64 machine, one miner alone reached about 1,000 H/s, but seven
miners together reached only about 1,300 H/s, or about 180 H/s each. The
genesis difficulties assume that one machine runs the root miner and all six
shard miners.

| Chain | Genesis difficulty | `MinimumDifficulty` | Block time at 180 H/s |
| --- | --- | --- | --- |
| Root | 10,000 | 2,500 | About 56 s |
| Each shard | 2,000 | 500 | About 11 s |

pyquarkchain uses the genesis difficulty as the minimum. The testnet sets
the minimum to a quarter of the genesis value so the difficulty can also fall
on slower machines. Blocks faster than the cutoff raise the difficulty and
blocks slower than twice the cutoff lower it. The first block after a long
pause, including the first block after genesis, can have a difficulty up to
99/512 lower on a shard or 99/1024 lower on the root.

### Accounts

The genesis funds two accounts with 1,000,000,000 QKC each on every shard.
The testnet operator holds their private keys, which are not in the
repository.

| Account | Address |
| --- | --- |
| Account 1 | `0xea0A5a608751937FfA5371756c6526bbA1d3a203` |
| Account 2 | `0x6BA347c11A7E3499C06f6fDF612e247c2Dab9d61` |

Account 1 is the default `CoinbaseAddress` of the master and every shard. It
receives mining rewards unless a miner passes `--coinbase <address>`. It is
also the staking account in the [PoSW examples](#test-posw-staking).

## Build

```sh
make cluster
```

This builds `build/bin/cluster` and `build/bin/geth`.

## Start the bootnode

On the bootnode host, edit `[Node.P2P]` in
[qkc/config/testnet/master.toml](../config/testnet/master.toml) to advertise
the host's public IP address. Keep `BootstrapNodesV5` empty on the bootnode.

```toml
[Node.P2P]
ListenAddr = ":30303"
MaxPeers = 25
NoDial = false
NoDiscovery = false
BootstrapNodesV5 = []
NAT = "extip:<bootnode-public-ip>"
```

Allow inbound TCP and UDP traffic on port 30303. Without `NAT`, the node
record can advertise a loopback or private address that other hosts cannot
reach.

Start the cluster and wait for `Cluster ready`.

```sh
build/bin/cluster --config qkc/config/testnet/master.toml
```

Chain data is stored under `./qkc-data/testnet/`. Keep
`./qkc-data/testnet/root/`: it holds the bootnode's node key, so its ENR stays
the same across restarts.

In a second terminal, retrieve the bootnode's ENR and share the returned
`enr:...` record with the other node operators.

```sh
build/bin/geth attach --exec 'admin.nodeInfo.enr' \
  ./qkc-data/testnet/root/qkc-master.ipc
```

## Mine blocks

Mining RPCs listen on 127.0.0.1, so run the miners on the node's host. Start
one root miner and one miner per shard.

```sh
mkdir -p qkc-data/testnet/miners
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  < /dev/null > qkc-data/testnet/miners/root.log 2>&1 &
for port in 18545 18546 18547 18548 18549 18550; do
  build/bin/cluster mine --loop --rpc "http://127.0.0.1:$port" \
    < /dev/null > "qkc-data/testnet/miners/$port.log" 2>&1 &
done
tail -F qkc-data/testnet/miners/*.log
```

Each miner logs `accepted: number=...` for every block it mines. To stop the
miners started from this shell, run `kill $(jobs -p)`.

Check the heights. Repeat the commands to see each chain advance. The root
should gain about one block per minute and each shard about six blocks per
root block.

```sh
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq -er '.number' | cast to-dec
for port in 18545 18546 18547 18548 18549 18550; do
  cast block-number --rpc-url "http://127.0.0.1:$port"
done
```

## Join from another node

1. Check out the same commit as the bootnode so the genesis sections match.
2. In `qkc/config/testnet/master.toml`, set `BootstrapNodesV5` to the
   bootnode's ENR. To accept inbound peers, also set `NAT` and open port 30303
   as on the bootnode.

   ```toml
   [Node.P2P]
   ListenAddr = ":30303"
   MaxPeers = 25
   NoDial = false
   NoDiscovery = false
   BootstrapNodesV5 = ["enr:<bootnode-record>"]
   ```

3. To mine to your own address, change `CoinbaseAddress` under `[Node]` in
   all seven TOML files, or pass `--coinbase <address>` to each miner.
4. Start the cluster and wait for `Cluster ready`.

   ```sh
   build/bin/cluster --config qkc/config/testnet/master.toml
   ```

5. Check that the master has at least one peer.

   ```sh
   build/bin/geth attach --exec 'admin.peers.length' \
     ./qkc-data/testnet/root/qkc-master.ipc
   ```

The node syncs the root chain and all six shards through the master's P2P
connection. Compare its heights with the bootnode's using the queries in
[Mine blocks](#mine-blocks). To add hash power, start miners on this node in
the same way.

## Test PoSW staking

Stakes are locked in the staking contracts deployed at genesis. The miner's
coinbase must send the stake itself. A coinbase's quota is
`stake / StakePerBlock` blocks, capped at `WindowSize`. A block gets the
discounted difficulty (`difficulty / DiffDivider`) while the coinbase has
mined fewer blocks than its quota among the previous `WindowSize - 1` blocks.
Blocks mined before the stake count too.

Set the staking account's key in the shell you use for the examples. These
use account 1, the default coinbase.

```sh
STAKER_KEY=<account-1-private-key>
STAKER=$(cast wallet address --private-key "$STAKER_KEY")
```

### Shard PoSW

A coinbase that mines every block of a shard needs a stake covering the whole
window: `256 × StakePerBlock`. On shard 110002 that is 5,120,000 QKC. Send it
to the shard staking contract.

```sh
SHARD_RPC=http://127.0.0.1:18546
cast send 0x514b430000000000000000000000000000000002 --value 5120000ether \
  --rpc-url "$SHARD_RPC" --private-key "$STAKER_KEY" \
  --gas-limit 100000 --gas-price 2gwei --priority-gas-price 2gwei
```

The stake applies from the next block. Check the locked amount, then compare
the work for the staking account with the work for an account without stake.

```sh
cast call 0x514b430000000000000000000000000000000002 \
  'getLockedStakes(address)(uint256,address)' "$STAKER" --rpc-url "$SHARD_RPC"
cast rpc shard_getWork "$STAKER" --rpc-url "$SHARD_RPC" \
  | jq -r '.difficulty' | cast to-dec
cast rpc shard_getWork 0x6BA347c11A7E3499C06f6fDF612e247c2Dab9d61 \
  --rpc-url "$SHARD_RPC" | jq -r '.difficulty' | cast to-dec
```

The first difficulty should be the second divided by 20, for example 84 and
1688. The running shard miner picks up the discounted work automatically.
Blocks on that shard then arrive up to 20 times faster until the difficulty
rises to match. Covering the full window on shards 110003 to 110006 takes
10,240,000, 20,480,000, 40,960,000 and 81,920,000 QKC.

### Root PoSW

Root stakes are held by the root staking contract on shard 110001. A root
candidate reads them from the shard 110001 block confirmed by its parent, so
a stake applies only after a root block confirms the deposit. Root discounts
also require a signature from the staking account or its authorized signer.

`cluster mine --root` signs whenever `root_getWork` returns a `diffDivider`.
Without `--privateKey`, it signs with the dev preset's public test key. The
master then rejects the block with `invalid Ethash proof of work`, and the
miner exits. Before staking, stop the root miner (for example `kill %1` in
the shell that started it) and restart it with the staking key.

```sh
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  --privateKey "$STAKER_KEY" < /dev/null > qkc-data/testnet/miners/root.log 2>&1 &
```

Stake 20,000,000 QKC, which covers 20 root blocks per 512-block window. The
full window takes 512,000,000 QKC.

```sh
cast send 0x514b430000000000000000000000000000000001 --value 20000000ether \
  --rpc-url http://127.0.0.1:18545 --private-key "$STAKER_KEY" \
  --gas-limit 100000 --gas-price 2gwei --priority-gas-price 2gwei
```

After the next root block, `root_getWork` should return
`"diffDivider": "0x2710"` (10,000) for the staking account.

```sh
cast rpc root_getWork "$STAKER" --rpc-url http://127.0.0.1:18391 \
  | jq '{number, difficulty, diffDivider}'
```

The root miner then logs `difficulty=1` and mines signed blocks in quick
succession until it uses the quota. Check that the latest header shows the
staking address and a nonzero signature.

```sh
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq '{miner, signature}'
```

Stakes remain locked until the staking account calls `unlock()`. It can call
`withdrawAll()` three days later.

## Stop, restart and reset

Stop the miners, then press Ctrl-C in the launch terminal. Run the same
launch command to restart with the data in `./qkc-data/testnet/`. Each shard
resumes at the last block confirmed by the root chain, so the network mines or
syncs any later shard blocks again.

To reset a node, stop it and delete `./qkc-data/testnet/`. A change to any
genesis section requires every node to reset. If the bootnode's data is
deleted, it gets a new node key, and other nodes need its new ENR.
