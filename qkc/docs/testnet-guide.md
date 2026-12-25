# QuarkChain testnet guide

You can [join an existing QuarkChain testnet](#join-an-existing-testnet) or
[start your own](#start-a-new-testnet).

On each node, `cluster` runs the root-chain master and starts one `geth`
process for each of the eight shards. One node serves as the bootnode to
help the others find peers. See the [network reference](#network-reference)
for chain IDs, RPC ports and mining parameters.

## Join an existing testnet

Check out the Git tag or commit provided by the testnet operator. Use
[`qkc/config/testnet/`](../config/testnet/) from that revision. It includes the
bootnode's Ethereum Node Record (ENR) and the matching genesis settings for
every chain. Peers check the network ID and the hash of the first root block (R0).

### Build

From the repository root on Unix, build `cluster` and `geth`.

```sh
make cluster
```

### Launch the cluster

To accept inbound peers, set `NAT = "extip:<public-ip>"` under `[Node.P2P]`
in `qkc/config/testnet/master.toml`.

The root and shard RPCs listen on all network interfaces. To limit access, use a
firewall or [make the RPCs local](#serve-public-rpc) before launch.

```sh
build/bin/cluster --config qkc/config/testnet/master.toml
```

When the launcher logs `Cluster ready`, leave it running. If you're joining
a testnet, [check the node's peers and sync progress](#verify-the-node).
If you're starting a new testnet, [share the bootnode's ENR](#share-the-bootnode-enr).

### Verify the node

Open a second terminal in the repository root to check the master's peers.

```sh
build/bin/geth attach --exec 'admin.peers.map(p => p.protocols.qkc)' \
  ./qkc-data/testnet/root/qkc-master.ipc
```

The master needs at least one peer with status `ready` to sync the root chain
and all eight shards.
Use Foundry's `cast` and `jq` to check the root height followed by the shard
heights in chain ID order (110001–110008).

```sh
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq -er '.number' | cast to-dec
for port in 18545 18546 18547 18548 18549 18550 18551 18552; do
  cast block-number --rpc-url "http://127.0.0.1:$port"
done
```

Repeat the queries to see the heights advance as the network produces blocks.
Compare your node's heights with the bootnode's to track sync progress.

Once your node is in sync, you can [mine blocks](#mine-blocks),
[send transactions](#send-transactions), or [test PoSW staking](#test-posw-staking).

## Start a new testnet

Start with a fresh `./qkc-data/testnet/` directory on every node.
On the bootnode host, [build the binaries](#build) and edit
`qkc/config/testnet/master.toml`.

Set `Root.Genesis.Timestamp` to the output of `date +%s` for a distinct R0.
Use the same value on all nodes, no earlier than any shard's genesis.

Set `BootstrapNodesV5 = []` under `[Node.P2P]`. If the bootnode is behind
a firewall or NAT, allow or forward UDP 30303 for peer discovery and
TCP 30303 for peer connections. Then [launch the cluster](#launch-the-cluster)
with inbound peering enabled.

### Share the bootnode ENR

Retrieve the bootnode's ENR in another terminal at the repository root.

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

## Serve public RPC

The preset sets `HTTPHost = "0.0.0.0"` for the root chain and all eight shards,
so other computers can reach the node's RPCs. Allow TCP ports 18391 (root) and
18545 to 18552 (shards) in the host's firewall and any cloud security group.
If only a few computers need access, allow only their IP addresses.

Wallets use the shard's public URL and [chain ID](#chain-ids-and-ports),
for example `http://<public-ip>:18545` and `110001`. Remote miners can pass
the root or shard URL to `--rpc` in the [mining commands](#mine-blocks).

To change who can connect, edit `[Node]` in the master and shard TOMLs before launch.

- `HTTPHost = "127.0.0.1"` accepts connections only from the node's host. With SSH
  access, you can still use the RPC from your own computer through the
  [SSH tunnel in the MetaMask example](#transfer-with-metamask).
- `HTTPVirtualHosts = ["*"]` accepts requests addressed to any domain name.
  Requests sent directly to an IP address pass the virtual host check automatically.
- `HTTPCors = ["*"]` lets web pages on any origin call the RPC. Wallets such as
  MetaMask and tools such as `cast` do not need it.

The RPC server has no built-in TLS, authentication or rate limiting. A `getWork`
call for a new coinbase can trigger block construction, and each chain keeps only
its 128 most recently used candidates. A flood of these calls can make other
miners' submissions fail with `unknown mining work`. For a long-running public
endpoint, use an HTTPS reverse proxy with rate limiting.

Keep `PrivateHost` at `127.0.0.1`, since the private ports carry trusted traffic
within the cluster. Do not add `admin` or `debug` to `HTTPModules`.

## Send transactions

Both examples send 1 QKC from your wallet on shard 110001 to a fresh address.

If your wallet needs test QKC, [mine on shard 110001](#mine-blocks) with your
address as the coinbase before testing transfers.

### Transfer with MetaMask

If MetaMask runs on the node's host, use the local RPC URL below. From
another computer, use the node's [public RPC URL](#serve-public-rpc) or
keep this SSH tunnel open on the computer running MetaMask.

```sh
ssh -N -L 18545:127.0.0.1:18545 <user>@<node-host>
```

Add a custom network in MetaMask. Each shard has its own
[chain ID and RPC URL](#chain-ids-and-ports). For shard 110001, enter these
settings and select the network.

| Field | Value |
| --- | --- |
| Network name | `QKC testnet 110001` (suggested) |
| RPC URL | `http://127.0.0.1:18545` (local or SSH) or the node's public RPC URL |
| Chain ID | `110001` |
| Currency symbol | `QKC` |

Select your funded wallet as the sender. On the node's host, create a
recipient address.

```sh
RECIPIENT=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
echo "$RECIPIENT"
```

Send 1 QKC to that address with the fees MetaMask suggests. The transaction
is usually included in a block on shard 110001 within 20 seconds.
Then check the balance, which should be `1.000000000000000000`.

```sh
cast balance "$RECIPIENT" --ether --rpc-url http://127.0.0.1:18545
```

The balance may revert if you restart the node before a root block confirms
the shard block.

After a [reset](#stop-restart-and-reset), MetaMask still holds the account's
activity and nonce from the old chain. Clear the activity and nonce data in
MetaMask's advanced settings before sending again.

### Cross-shard transfer with cast

In one shell on the node's host, create a recipient on shard 110002 and check
its starting balance.

```sh
XSHARD_KEY='<your-test-wallet-private-key>'
XSHARD_TO=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
cast balance "$XSHARD_TO" --rpc-url http://127.0.0.1:18546
```

Call the outbox on shard 110001. It refunds any `--value` above the transfer
amount and destination gas cost. See the [outbox arguments and fee calculation](single-node-cluster-test-guide.md#test-a-cross-shard-transfer).

```sh
XSHARD_TX=$(cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  110002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url http://127.0.0.1:18545 --private-key "$XSHARD_KEY" \
  --gas-limit 120000 --gas-price 2gwei --priority-gas-price 2gwei \
  --value 1000018000000000000 --async)
echo "$XSHARD_TX"
```

Check the receipt on shard 110001 and the recipient's balance on shard 110002.

```sh
cast receipt "$XSHARD_TX" status --async --rpc-url http://127.0.0.1:18545
cast balance "$XSHARD_TO" --ether --rpc-url http://127.0.0.1:18546
```

Shard 110002 credits the recipient after a root block confirms the source
block, usually within one to two minutes. Repeat the queries until the
receipt shows success and the balance is `1.000000000000000000`.

- If `cast send` reports `replacement transaction underpriced`, your wallet
  already has a pending transaction with that nonce on shard 110001. To avoid
  replacing it, wait for that transaction (such as the MetaMask transfer) to
  confirm before retrying.
- If `cast receipt` reports `tx not found`, the transaction may still be
  pending on shard 110001. Check the receipt again after the next block on
  that shard.

## Test PoSW staking

Stakes are locked in the staking contracts deployed at genesis. The miner's
coinbase must send the stake itself. A coinbase's quota is
`stake / StakePerBlock` blocks, capped at `WindowSize`. A block gets the
discounted difficulty (`difficulty / DiffDivider`) while the coinbase has
mined fewer blocks than its quota among the previous `WindowSize - 1` blocks.
Blocks mined before the stake count too.

Use the key for [account 1](#accounts) in the same shell for both examples.

```sh
STAKER_KEY=<account-1-private-key>
STAKER=$(cast wallet address --private-key "$STAKER_KEY")
```

### Shard PoSW

To cover the full shard window at genesis, multiply the shard's
[stake per block](#chain-ids-and-ports) by 256. On shard 110002, deposit
5,120,000 QKC into the shard staking contract.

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

While the staking account has quota, its miner automatically uses the base
difficulty divided by 20, rounded down. For example, at a base difficulty
of 1,688, `shard_getWork` returns 84 for the staking account and 1,688 for
the unstaked account.

At the same hash rate, finding a valid seal takes about one twentieth as
long on average with the discount. Shard blocks may arrive sooner, and
shorter block intervals can raise the base difficulty.

### Root PoSW

Each root block reads the stakes from the shard 110001 block its parent confirmed.
Sign discounted [root blocks](../config/README.md#root-mining-rpc) with the
staking account's key by default. If the account designates another signer
with `setSigner`, use that signer's key.

Before staking, stop the [root miner](#mine-blocks) in its original shell
(`kill %1` if it is job 1). Restart it with the staking key. Its default dev
key would cause `invalid Ethash proof of work` once the discount applies.

```sh
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  --privateKey "$STAKER_KEY" < /dev/null > qkc-data/testnet/miners/root.log 2>&1 &
```

Stake 20,000,000 QKC to cover 20 root blocks per window.

```sh
cast send 0x514b430000000000000000000000000000000001 --value 20000000ether \
  --rpc-url http://127.0.0.1:18545 --private-key "$STAKER_KEY" \
  --gas-limit 100000 --gas-price 2gwei --priority-gas-price 2gwei
```

After a root block confirms the deposit, `root_getWork` should return
`"diffDivider": "0x2710"` (10,000) for the staking account.

```sh
cast rpc root_getWork "$STAKER" --rpc-url http://127.0.0.1:18391 \
  | jq '{number, difficulty, diffDivider}'
```

While quota remains, the miner logs the discounted difficulty (for example
`difficulty=1`) and signs its blocks. Check the latest header for the
staking address and a nonzero signature.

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
| Each shard | 2,000 | 500 |

pyquarkchain uses the genesis difficulty as its minimum. The testnet sets
the minimum to a quarter of the genesis value so difficulty can fall on
slower machines. For block 1, the node adjusts the genesis difficulty using
the time since genesis. After a long pause, the new block's difficulty can
fall by up to 99/1024 of its parent's difficulty on the root chain or
99/512 on a shard.

### Accounts

The genesis funds two accounts with 1,000,000,000 QKC each on every shard.
The testnet operator holds their private keys.

| Account | Address | Use in this guide |
| --- | --- | --- |
| Account 1 | `0xea0A5a608751937FfA5371756c6526bbA1d3a203` | Default mining recipient and [PoSW staker](#test-posw-staking) |
| Account 2 | `0x6BA347c11A7E3499C06f6fDF612e247c2Dab9d61` | Optional sender for the operator's [transfer tests](#send-transactions) |

To change the default reward address, set `CoinbaseAddress` under `[Node]`
in the master and each shard TOML before launch.
