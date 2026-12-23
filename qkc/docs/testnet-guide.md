# QuarkChain testnet guide

The [testnet preset](../config/testnet/) uses Ethash with external CPU miners
on the root chain and all eight shards. The root chain and shards 110002–110008
also use pyquarkchain's mainnet PoSW settings.

On each node, `cluster` hosts the master and launches one `geth` process per
shard. One node also serves as the bootnode for peer discovery.

Run the commands from the repository root on Unix. See the [configuration reference](../config/README.md) for
the TOML fields and the [single-node cluster test guide](single-node-cluster-test-guide.md)
for more on the mining and staking RPCs.

## Network parameters

Every node must use the same genesis sections in all nine TOML files. A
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
| Shard 6 | 110007 | `http://127.0.0.1:18551` | 38006 | 40,000 QKC |
| Shard 7 | 110008 | `http://127.0.0.1:18552` | 38007 | 160,000 QKC |

The staking amounts and the parameters below follow the root and chains 0 to 7
in pyquarkchain's `mainnet/singularity/cluster_config_template.json`.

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
table uses that rate as a reference. Running all nine miners on one machine
may give each miner a lower hash rate.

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
also the staking account in the [PoSW examples](#test-posw-staking). The
[transaction examples](#send-transactions) send from account 2.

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
for port in 18545 18546 18547 18548 18549 18550 18551 18552; do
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
for port in 18545 18546 18547 18548 18549 18550 18551 18552; do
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
   all nine TOML files, or pass `--coinbase <address>` to each miner.
4. Start the cluster and wait for `Cluster ready`.

   ```sh
   build/bin/cluster --config qkc/config/testnet/master.toml
   ```

5. Check that the master has at least one peer.

   ```sh
   build/bin/geth attach --exec 'admin.peers.length' \
     ./qkc-data/testnet/root/qkc-master.ipc
   ```

The node syncs the root chain and all eight shards through the master's P2P
connection. Compare its heights with the bootnode's using the queries in
[Mine blocks](#mine-blocks). To add hash power, start miners on this node in
the same way.

### Serve public RPC

A joined node can serve as a public RPC node, so others can connect wallets,
query the shards, send transactions and mine through it. Before starting the
cluster, change `[Node]` in each of the eight slave TOMLs:

```toml
HTTPHost = "0.0.0.0"
HTTPVirtualHosts = ["*"]
HTTPCors = ["*"]
```

- `HTTPHost = "0.0.0.0"` listens on all interfaces. Open TCP ports 18545 to
  18552 in the firewall.
- `HTTPVirtualHosts = ["*"]` accepts requests addressed to a domain name.
  Requests addressed to an IP address are accepted without it.
- `HTTPCors = ["*"]` lets web pages on any origin call the RPC. Wallets such as
  MetaMask and tools such as `cast` do not need it.

`HTTPModules` keeps its default, `["eth", "net", "web3", "shard"]`, so the
mining RPCs `shard_getWork` and `shard_submitWork` are public too. Anyone can
then mine a shard through this node, paying the rewards to their own address:

```sh
build/bin/cluster mine --loop --rpc http://<public-ip>:18545 --coinbase <address>
```

Keep the root RPC in `master.toml` on 127.0.0.1. Users connect to
`http://<public-ip>:18545` to `http://<public-ip>:18552` with the chain IDs in
[Network parameters](#network-parameters). Miners on this node keep using the
127.0.0.1 endpoints in [Mine blocks](#mine-blocks). The RPC server has no TLS,
authentication or rate limiting, and a `shard_getWork` call with a coinbase
the node has not served recently makes it build a new candidate block. For a
long-running public endpoint, put an HTTPS reverse proxy with rate limiting in
front of it.

## Send transactions

These examples send from account 2, so they do not affect the mining rewards
and stakes of account 1. Each test pays 1 QKC to a new address, which starts
with no balance even if others have run the same test.

### Transfer with MetaMask

MetaMask treats each shard as a separate network with its own RPC endpoint and
chain ID. By default, shard RPC servers listen on 127.0.0.1 only. If the
browser runs on another computer, use a node that
[serves public RPC](#serve-public-rpc) and its address as the RPC URL. Or
forward the port over SSH and keep the session open.

```sh
ssh -N -L 18545:127.0.0.1:18545 <user>@<node-host>
```

In MetaMask, add a network manually with these values. For another shard, use
its port and chain ID from [Network parameters](#network-parameters).

| Field | Value |
| --- | --- |
| Network name | Any name, for example `QKC testnet 110001` |
| RPC URL | `http://127.0.0.1:18545` |
| Chain ID | `110001` |
| Currency symbol | `QKC` |

Import account 2 with its private key. Its balance on the new network should
be 1,000,000,000 QKC. Create a recipient address on the node's host.

```sh
RECIPIENT=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
echo "$RECIPIENT"
```

Send 1 QKC to that address with the fees MetaMask suggests. The transaction
confirms when the shard 110001 miner includes it, usually within 20 seconds.
Then check the balance, which should be `1.000000000000000000`.

```sh
cast balance "$RECIPIENT" --ether --rpc-url http://127.0.0.1:18545
```

After a [reset](#stop-restart-and-reset), MetaMask still holds the account's
activity and nonce from the old chain. Clear the activity and nonce data in
MetaMask's advanced settings before sending again.

### Cross-shard transfer with cast

Run these steps on the node's host, in one shell. They move 1 QKC from account
2 on shard 110001 to a new address on shard 110002. The new address starts
with a balance of 0.

```sh
XSHARD_KEY=<account-2-private-key>
XSHARD_TO=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
cast balance "$XSHARD_TO" --rpc-url http://127.0.0.1:18546
```

Call the cross-shard outbox precompile at
`0x000000000000000000000000000000514b430100` on the source shard. Its
arguments are the destination chain ID, the recipient, the amount in wei, the
destination gas limit, `isMove` and a data payload. The outbox accepts only
plain transfers: the gas limit must be 9000, `isMove` must be `true` and the
payload must be empty.

The call's `--value` must cover the amount plus 9,000 gas at the
transaction's gas price, and the outbox refunds any excess. With the fee cap
and priority fee both at 2 gwei, the gas price is 2 gwei, so `--value` is
1 QKC plus 18,000 gwei.

```sh
XSHARD_TX=$(cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  110002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url http://127.0.0.1:18545 --private-key "$XSHARD_KEY" \
  --gas-limit 120000 --gas-price 2gwei --priority-gas-price 2gwei \
  --value 1000018000000000000 --async)
echo "$XSHARD_TX"
```

`cast send` takes the nonce from the latest block. If an earlier transaction
from the same account is still pending, including one sent from MetaMask, the
new transaction reuses its nonce. The node then either rejects it with
`replacement transaction underpriced` or replaces the pending one. Wait for
each transaction to confirm before sending the next.

Shard 110001 includes the transaction within a few blocks. Shard 110002
credits the recipient after a root block confirms the source block, usually
within one to two minutes. Repeat these queries until the receipt status
reports success (`true` in recent Foundry versions) and the balance is
`1.000000000000000000`. Until shard 110001 mines the transaction, the receipt
query reports an error such as `tx not found`.

```sh
cast receipt "$XSHARD_TX" status --async --rpc-url http://127.0.0.1:18545
cast balance "$XSHARD_TO" --ether --rpc-url http://127.0.0.1:18546
```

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
10,240,000, 20,480,000, 40,960,000 and 81,920,000 QKC. Shard 110007 requires
10,240,000 QKC and shard 110008 requires 40,960,000 QKC before staking decay.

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
