# Single-cluster E2E test proposal

## Objectives

Automate the five groups of single-cluster tests in [Issue #81](https://github.com/QuarkChain/modernized-qkc/issues/81).

1. **Root confirmation and rewards** — Verify that both shards apply root confirmations and only the first shard credits the root subsidy plus shard taxes.
2. **Reorgs** — Check that shards follow the root-selected fork and deposits roll back and replay without double credit.
3. **Mining and PoSW** — Verify root and shard mining, staking discounts, signer authorization and quota enforcement.
4. **Cross-shard transfers** — Check that confirmed deposits settle once across restarts, respect each block's gas budget and count toward total supply while in flight.
5. **Same-shard transactions** — Check receipts, nonces and balances for valid transfers and verify that public RPC rejects invalid transactions.

## Scope

Run one local master and two geth shards, A (`110001`) and B (`110002`). Keep internal cluster traffic active and disable external P2P. Exclude multi-cluster sync, load and soak tests.

## Design Principles

- **Isolate scenarios.** Share binaries only. Reuse data directories solely for restarts within a scenario.
- **Control block order.** Nodes retain responsibility for validation, propagation and fork choice.
- **Verify by hash.** Wait for RPC results with deadlines. Match each deposit to its source block hash and log index.

## Test Architecture

The Go test harness builds `cluster` and `geth` once per run. It starts a fresh three-process cluster from the [dev preset](../config/dev) for each scenario and tears it down on exit.

```mermaid
flowchart TB
    subgraph suite["Go test process · qkc/e2e"]
        cases["Scenarios and assertions"]
        cases --> lifecycle["Cluster lifecycle"]
        cases --> clients["Root and shard clients"]
    end

    subgraph network["Local QuarkChain cluster"]
        direction LR
        a["Shard A · geth"] <--> root["Master · cluster"] <--> b["Shard B · geth"]
        a <-->|Cross-shard deposits| b
    end

    lifecycle -->|Start, restart, stop| network
    clients <-->|HTTP JSON-RPC| network
```

Scenarios use the same HTTP clients for transactions, mining, fork control and assertions. The test cluster listens on dynamic ports on `127.0.0.1`. Binaries built with `-tags=e2e` include test RPCs to propose competing blocks that [mining RPCs would reject as stale](../mining/pow_miner.go). The cluster still enforces consensus.

Each shard reports headers to the master and sends deposits directly to the other shard. The master broadcasts root blocks to both shards. A destination can execute a deposit only after the root chain confirms its source block.

## Test Scenarios

Run all scenarios from the repository root on Unix.

```sh
go test -tags=e2e -count=1 -v ./qkc/e2e
```

The proposed Linux amd64 job would run the same suite for non-draft PRs targeting `qkc`, pushes to `qkc`, scheduled runs and manual runs. The target is five minutes including the build. The `e2e` tag keeps the suite out of the [regular CI matrix](../../build/ci.go).

| Scenario | Planned checks |
| --- | --- |
| Lifecycle | The root confirms blocks from both shards. Clean restart restores the confirmed state. Recover from master or shard failure. Restart during delivery and verify one final credit. |
| Transactions | Check receipts, nonces, balances and fees. Reject invalid signatures, wrong chain IDs, low fees, insufficient funds and stale nonces. Deploy a contract, verify events and check state rollback on revert. |
| Cross-shard | No credit before root confirmation. With an 18,000-gas budget per block, B executes three 9,000-gas deposits in order, two then one. Send concurrent transfers both ways. Reconcile balances and in-flight value against genesis allocations, issuance, burns and rounding. |
| Mining and PoSW | Only A credits the root miner's subsidy and share of confirmed shard income. Mine on the root and a shard. Verify staking discounts using real stake reads. Reject work meeting only the discounted difficulty if the signer is wrong or the quota is exhausted. |
| Reorgs | Put the same Outbox transaction in sibling blocks. B stores both [deposit lists](../rawdb/accessors.go). A follows the root-confirmed fork. A root reorg reverses the old credit and replay credits the recipient once. |

### Root confirmation and rewards

Run the [scenario](../e2e/root_test.go) from the repository root on Unix.

```sh
go test -tags=e2e -count=1 -v -run '^TestCluster$/^RootConfirmationAndRewards$' ./qkc/e2e
```

1. Mine A1 and B1, then R1. Match both headers by hash. R1 pays 184 wei, comprising the 123 wei root subsidy and 61 wei in shard taxes.
2. Mine A2 and B2. Both must reference R1. Only A2 may contain the deposit from `(R1 hash, 0)`. The root miner's balance rises from zero to 184 wei on A and stays zero on B.
3. Mine R2 and match its headers to A2 and B2. The scenario sets `MaxBlocksPerRootBlock = 1` so each [shard reports only its oldest unconfirmed header](../shard/shardchain.go). A stale confirmation would keep that shard's second header out of R2.

### Reorgs in one cluster

Run [Scenario 2](../e2e/reorg_test.go) on its own.

```sh
go test -tags=e2e -count=1 -v -run '^TestCluster$/^Reorgs$' ./qkc/e2e
```

1. Mine A1 with a 42 wei Outbox transfer. Change its simulated seal to create sibling A1′. B must store a separate deposit list for each hash while the recipient's balance stays at zero.
2. R1 confirms A1. B1 credits 42 wei from A1 and A advances to A2.
3. R1′ confirms A1′. The tie leaves both shard heads unchanged. When R2′ extends R1′, A switches to A1′ and B rolls back to genesis, removing the credit.
4. The new B1 credits 42 wei from A1′. B2 contains no further deposit and the balance remains 42 wei.
