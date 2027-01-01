# QuarkChain testnet guide

This guide helps you join the QuarkChain testnet and test its features.

- [Join the testnet](#join-the-testnet): [install](#1-install),
  [start](#2-start-the-node), [check the sync](#3-check-the-sync)
- [Test the network](#test-the-network): [mining](#mine-blocks),
  [MetaMask transfer](#transfer-with-metamask),
  [cross-shard transfer](#transfer-across-shards),
  [PoSW staking](#test-posw-staking)
- [Upgrade your node](#upgrade-your-node)
- [Start a new testnet](#start-a-new-testnet)
- [Network reference](#network-reference): [ports](#chain-ids-and-ports),
  [accounts](#accounts), [consensus](#consensus-parameters)

## Join the testnet

### 1. Install

Use the [release tag](https://github.com/QuarkChain/modernized-qkc/releases) or
commit given by the testnet operator.

#### From a release (x86-64 Linux)

```sh
tag='<release-tag>'  # for example, qkc-v0.1.1
curl -fLO "https://github.com/QuarkChain/modernized-qkc/releases/download/$tag/$tag-linux-amd64.tar.gz"
tar -xzf "$tag-linux-amd64.tar.gz"
cd "$tag-linux-amd64"
```

#### From source

This requires Go 1.26 or later.

```sh
git clone https://github.com/QuarkChain/modernized-qkc.git
cd modernized-qkc
git checkout '<tag-or-commit>'
make cluster
```

### 2. Start the node

Run this and all later commands from the release or repository directory:

```sh
build/bin/cluster --config qkc/config/testnet/master.toml
```

This runs the root-chain master and one `geth` process for each of the eight
shards (chain IDs 110001 to 110008). Data is stored in `./qkc-data/testnet/`.

Leave it running and continue in a second terminal.

Optional settings, to apply before starting:

- **Accept inbound peers:** set `NAT = "extip:<public-ip>"` under `[Node.P2P]` in
  `qkc/config/testnet/master.toml`. Allow inbound TCP and UDP 60606 in the
  firewall, and forward both ports if the node is behind a router.
- **Run an archive node:** set `NoPruning = true` and `StateHistory = 0` under
  `[Eth]` in every `qkc/config/testnet/slave-*.toml`. Do this before the first
  sync to keep the full state history.

### 3. Check the sync

```sh
build/bin/cluster stats
```

This prints the root and shard heights every 10 seconds until you press Ctrl-C.
`Syncing` is `True` while the node is catching up. Once it shows `False` and the
heights keep rising, the sync is complete.

## Test the network

Wait until the sync is complete. You need `jq`, `openssl` and `cast` from
[Foundry](https://getfoundry.sh). From another computer, replace `127.0.0.1`
with the node's IP.

Create a test wallet, or set `TEST_KEY` to an existing one. Save the key and set
both variables in each new terminal.

```sh
TEST_KEY="0x$(openssl rand -hex 32)"
TEST_ADDR=$(cast wallet address --private-key "$TEST_KEY")
echo "$TEST_KEY $TEST_ADDR"
```

### Mine blocks

Mine to get test QKC. This starts one
[CPU miner](../config/README.md#cpu-test-client) per chain, each using one thread:

```sh
mkdir -p qkc-data/testnet/miners
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  --coinbase "$TEST_ADDR" < /dev/null > qkc-data/testnet/miners/root.log 2>&1 &
for port in 18545 18546 18547 18548 18549 18550 18551 18552; do
  build/bin/cluster mine --loop --rpc "http://127.0.0.1:$port" \
    --coinbase "$TEST_ADDR" < /dev/null > "qkc-data/testnet/miners/$port.log" 2>&1 &
done
tail -F qkc-data/testnet/miners/*.log
```

Each mined block logs `accepted: number=...`. Shard rewards arrive on the same
shard, root rewards on shard 110001. Without `--coinbase`, they go to the
[default address](#accounts).

Blocks come sooner on shards with a low `difficulty` in the miner logs. Check your
balance on one of them, such as shard 110005 (port 18549):

```sh
cast balance "$TEST_ADDR" --ether --rpc-url http://127.0.0.1:18549
```

#### Stop the miners

Ctrl-C only ends `tail`. To stop all miners started from this shell:

```sh
pkill -P "$$" -f '(^|/)cluster mine( |$)'
```

To stop one, find its number with `jobs`, then run `kill %1` for job 1.

### Transfer with MetaMask

Import your test wallet, which needs QKC on shard 110005, and add a custom
network. Other shards use their own [chain ID and port](#chain-ids-and-ports).

| Field | Value |
| --- | --- |
| Network name | `QKC testnet 110005` (suggested) |
| RPC URL | `http://<node-ip>:18549` |
| Chain ID | `110005` |
| Currency symbol | `QKC` |

Send 1 QKC to another address with the suggested fees. The recipient's balance
on shard 110005 should rise by 1 QKC.

### Transfer across shards

Call the outbox on shard 110005 to send 1 QKC to a new address on shard 110002:

```sh
XSHARD_TO=$(cast wallet address --private-key "0x$(openssl rand -hex 32)")
cast send 0x000000000000000000000000000000514b430100 \
  'send(uint256,address,uint256,uint64,bool,bytes)' \
  110002 "$XSHARD_TO" 1000000000000000000 9000 true 0x \
  --rpc-url http://127.0.0.1:18549 --private-key "$TEST_KEY" \
  --value 1000018000000000000
```

`--value` covers 1 QKC plus 9,000 destination gas at a gas price of up to 2 gwei.
Raise it if the transaction's effective gas price is higher. The outbox refunds
any excess.

The transfer arrives after a root block confirms the source block and shard
110002 then mines a block that includes the deposit, usually within one to two
minutes. The recipient should then have 1 QKC:

```sh
cast balance "$XSHARD_TO" --ether --rpc-url http://127.0.0.1:18546
```

### Test PoSW staking

With Proof of Staked Work (PoSW), locking QKC in a staking contract cuts a
miner's difficulty to 1/20 on a shard or 1/10,000 on the root chain.

- The coinbase must send the stake itself.
- Its quota is `stake / stake per block`, capped at the window of 256 shard or
  512 root blocks. The discount applies while it has mined fewer blocks than its
  quota among the previous 255 or 511.

Ask the testnet operator to fund a staking account with these amounts, plus gas on
each shard. A smaller stake also works, down to the amount for one block.

| Test | Stake | Stake per block | Quota |
| --- | --- | --- | --- |
| Shard PoSW | 5,120,000 QKC on shard 110002 | 20,000 QKC | 256 blocks, the full window |
| Root PoSW | 20,000,000 QKC on shard 110001 | 1,000,000 QKC | 20 blocks of the 512-block window |

```sh
STAKER_KEY='<funded-account-private-key>'
STAKER=$(cast wallet address --private-key "$STAKER_KEY")
```

#### Shard PoSW

Stake on shard 110002:

```sh
cast send 0x514b430000000000000000000000000000000002 --value 5120000ether \
  --rpc-url http://127.0.0.1:18546 --private-key "$STAKER_KEY"
```

The stake applies from the next block. Compare the difficulty for the staker and
an unstaked address:

```sh
for addr in "$STAKER" "$TEST_ADDR"; do
  cast rpc shard_getWork "$addr" --rpc-url http://127.0.0.1:18546 \
    | jq -r '.difficulty' | cast to-dec
done
```

The first should be about 1/20 of the second, for example 84 and 1,688. Shard
miners with `--coinbase "$STAKER"` use the discount automatically.

#### Root PoSW

Stake on shard 110001:

```sh
cast send 0x514b430000000000000000000000000000000001 --value 20000000ether \
  --rpc-url http://127.0.0.1:18545 --private-key "$STAKER_KEY"
```

Shard 110001 and the root chain must keep producing blocks to confirm the
deposit. Repeat this until `diffDivider` is `"0x2710"` (10,000):

```sh
cast rpc root_getWork "$STAKER" --rpc-url http://127.0.0.1:18391 \
  | jq '{number, difficulty, diffDivider}'
```

Then mine signed root blocks. Even with the discount, a block can take a CPU miner
several minutes. `--loop` switches to new work when another miner's block arrives
first. Press Ctrl-C once a block is accepted.

```sh
build/bin/cluster mine --root --loop --rpc http://127.0.0.1:18391 \
  --coinbase "$STAKER" --privateKey "$STAKER_KEY"
```

Without the right `--privateKey`, blocks are rejected with
`invalid Ethash proof of work`. If the account designated a signer with
`setSigner`, use the signer's key.

The block should show the staking address and a nonzero signature. If a newer
block has arrived, replace `latest` with the accepted number in hex
(`cast to-hex <number>`).

```sh
cast rpc root_getHeaderByNumber latest --rpc-url http://127.0.0.1:18391 \
  | jq '{miner, signature}'
```

#### Unstake

From the staking account, call `unlock()` on the staking contract, then
`withdrawAll()` three days later.

## Upgrade your node

If the genesis changed, start with a fresh data directory. Otherwise, with the
default data paths:

1. [Stop the miners](#stop-the-miners), press Ctrl-C in the cluster terminal and
   wait for both to exit.
2. [Install the new release](#1-install) next to the old one. From the new
   directory, compare the configurations:

   ```sh
   old='../<old-release-directory>'
   diff -ru "$old/qkc/config/testnet" qkc/config/testnet
   ```

3. Reapply your local settings. Check `NAT` in `master.toml`, and
   `CoinbaseAddress` and `HTTPHost` in each `slave-*.toml`. On the bootnode, keep
   `BootstrapNodesV5 = []` in `master.toml`.
4. In the same shell, move the databases and node key, then start the node:

   ```sh
   test ! -e qkc-data &&
     mv "$old/qkc-data" . &&
     build/bin/cluster --config qkc/config/testnet/master.toml
   ```

5. [Check the sync](#3-check-the-sync).

## Start a new testnet

This section is for operators launching a separate network. One node is the
bootnode, which helps the others find peers. Every node needs a fresh
`./qkc-data/testnet/`.

1. On the bootnode host, [install the release or build it](#1-install).
2. Set the same new genesis timestamp for the root chain and all shards:

   ```sh
   sed -i "s/^Timestamp = .*/Timestamp = $(date +%s)/" qkc/config/testnet/*.toml
   ```

   All nodes must use the same timestamp.
3. In `qkc/config/testnet/master.toml`, under `[Node.P2P]`, set
   `BootstrapNodesV5 = []` and `NAT = "extip:<public-ip>"`.
4. Behind a firewall or NAT, allow or forward UDP 60606 (discovery) and TCP
   60606 (peer connections).
5. [Start the node](#2-start-the-node), then
   [share its ENR](#share-the-bootnode-enr).
6. [Start the miners](#mine-blocks).

For [staking tests](#test-posw-staking) on a fresh testnet, stake from
[account 2](#accounts) and keep account 1 as the miner.

### Share the bootnode ENR

Get the bootnode's Ethereum Node Record (ENR) in a second terminal in the same
directory:

```sh
build/bin/geth attach --exec 'admin.nodeInfo.enr' \
  ./qkc-data/testnet/root/qkc-master.ipc
```

In the `qkc/config/testnet/` preset for joining nodes, add the ENR to
`BootstrapNodesV5` in `master.toml`, without the bootnode's own `NAT` setting.
Share the Git tag or commit containing the preset with
[joining operators](#join-the-testnet).

## Network reference

### Chain IDs and ports

| Chain | Chain ID | HTTP RPC port | Private port | PoSW stake per block |
| --- | --- | --- | --- | --- |
| Root | - | 18391 | 18491 | 1,000,000 QKC, staked on shard 110001 |
| Shard 0 | 110001 | 18545 | 38000 | PoSW disabled |
| Shard 1 | 110002 | 18546 | 38001 | 20,000 QKC |
| Shard 2 | 110003 | 18547 | 38002 | 40,000 QKC |
| Shard 3 | 110004 | 18548 | 38003 | 80,000 QKC |
| Shard 4 | 110005 | 18549 | 38004 | 160,000 QKC |
| Shard 5 | 110006 | 18550 | 38005 | 320,000 QKC |
| Shard 6 | 110007 | 18551 | 38006 | 40,000 QKC |
| Shard 7 | 110008 | 18552 | 38007 | 160,000 QKC |

### Accounts

The genesis gives two accounts 1,000,000,000 QKC each on every shard. The
testnet operator holds their private keys.

| Account | Address | Use |
| --- | --- | --- |
| Account 1 | `0xea0A5a608751937FfA5371756c6526bbA1d3a203` | Default mining reward address |
| Account 2 | `0x6BA347c11A7E3499C06f6fDF612e247c2Dab9d61` | Staker in the operator's [PoSW tests](#test-posw-staking) |

To change the default reward address, set `CoinbaseAddress` under `[Node]` in
the master and each shard TOML before launch.

### Consensus parameters

All chains use Ethash with external CPU miners. The root chain and shards
110002–110008 also use PoSW. Staking and reward settings follow the root and
chains 0 to 7 in pyquarkchain's
[mainnet configuration](https://github.com/QuarkChain/pyquarkchain/blob/master/mainnet/singularity/cluster_config_template.json).

| Parameter | Root | Shards |
| --- | --- | --- |
| Genesis difficulty | 10,000 | 2,000 |
| `MinimumDifficulty` | 2,500 | 512 |
| `AdjustmentCutoff` / `AdjustmentFactor` | 40 / 1024 | 7 / 512 |
| Estimated average block time | About 58 s | About 10 s |
| Block subsidy (`CoinbaseAmount`) | 156 QKC | 6.5 QKC |
| `EpochInterval` in blocks / `DecayFactor` | 525,600 / 0.88 | 3,153,600 / 0.88 |
| PoSW `WindowSize` / `DiffDivider` | 512 / 10,000 | 256 / 20 |

- All chains share `NetworkID = 110000`, `RewardTaxRate = 0.5` and
  `MaxBlocksPerRootBlock = 18`. Each shard's genesis gas limit is 12,000,000.
- Shard stake requirements decay with the block subsidy
  (`PoSWStakingDecayEnabled = true`).
