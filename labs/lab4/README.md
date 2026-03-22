# Lab 4: Sharded Key-Value Store

This lab builds a horizontally-sharded key-value store. Keys are divided into shards, each shard is owned by a replica group running Paxos (from Lab 3), and a `ShardMaster` service tracks which group owns which shards. When the configuration changes, groups transfer shard ownership — including state — to each other.

The lab also adds **cross-shard transactions** via two-phase commit (2PC).

## Introduction

A single Paxos group can only scale so far. Sharding divides the key space across multiple independent Paxos groups so that operations on different keys can proceed in parallel. The `ShardMaster` acts as the configuration authority: it records which replica group owns each shard. When groups join or leave, the ShardMaster assigns shards as evenly as possible and the affected groups transfer their state to the new owners.

The lab is split into three parts:

- **Part 1 — ShardMaster** (~200 lines): Maintain a history of `ShardConfig` objects. Handle `Join`, `Leave`, `Move`, and `Query` commands.
- **Part 2 — ShardStoreServer + reconfiguration** (~400 lines): Each replica group runs an embedded `PaxosServer` sub-node. Groups periodically query the ShardMaster and transfer shard data when the configuration changes.
- **Part 3 — Transactions with 2PC** (~400 lines): Implement `TransactionalKVStore::execute_transaction` and the coordinator logic for cross-shard `MultiGet`, `MultiPut`, and `Swap` operations.

## What to Implement

All stubs are in `labs/lab4/src/lib.rs`.

### Part 1 — `ShardMaster::execute` (~200 lines)

```rust
pub struct ShardMaster {
    pub num_shards: u32,
    // TODO: add Vec<ShardConfig> or similar
}
```

`ShardMaster` implements the `Application` trait. The `execute` method handles four command variants:

| Command | Action | Return |
|---------|--------|--------|
| `ShardMasterCommand::Join(j)` | Add group `j.group_id` with servers `j.servers`. Rebalance shards as evenly as possible. | `ShardMasterResult::Ok` |
| `ShardMasterCommand::Leave(l)` | Remove group `l.group_id`. Rebalance remaining groups. | `ShardMasterResult::Ok` |
| `ShardMasterCommand::Move(m)` | Move shard `m.shard_num` to group `m.group_id`. | `ShardMasterResult::Ok` |
| `ShardMasterCommand::Query(q)` | Return config at `q.config_num`. If `-1` or out of range, return latest. | `ShardMasterResult::Config(config)` |

`ShardConfig` is:
```rust
pub struct ShardConfig {
    pub config_num: u32,
    pub group_info: BTreeMap<u32, (BTreeSet<Address>, BTreeSet<u32>)>,
    // group_id → (servers, set of shard numbers owned)
}
```

Shards are numbered `1..=num_shards`. The initial config (`INITIAL_CONFIG_NUM = 0`) has an empty `group_info` — no groups yet. After `Join`/`Leave`, create a new config (incrementing `config_num`) with shards assigned as evenly as possible across active groups. `Move` also creates a new config.

**Rebalancing**: Assign shards so that the difference between the most-loaded and least-loaded group is at most 1. Break ties deterministically (e.g., by `group_id` order). Do not move shards unnecessarily.

### Part 2 — `ShardStoreServer` and reconfiguration (~400 lines)

```rust
pub struct ShardStoreServer {
    pub address: Address,
    pub shard_masters: Vec<Address>,
    pub num_shards: u32,
    pub group: Vec<Address>,
    pub group_id: u32,
    pub paxos_server: lab3::PaxosServer,
    // TODO: add current config, owned shards, shard data, pending transfers, etc.
}
```

`ShardStoreServer` embeds a `lab3::PaxosServer` as a **sub-node**. The sub-node is initialized by calling `out.send_local(self.paxos_server.address.clone(), ())` in `init` (already provided in the stub). The sub-node's address is `address.sub_address("paxos")`.

**`init`**: After the sub-node line, set a `QueryTimer` to periodically query the ShardMaster. Initialize your config to the empty config.

**`handle`**:
- `Msg::ShardStoreRequest(req)`: If this group owns the shard for `req.command.command`'s key, forward to the embedded Paxos group (via `out.send_local` to the paxos address). If this group does **not** own the shard, return an error so the client can retry with the correct group.
- Shard transfer messages (you define these): When a new config is detected, coordinate shard handoffs with other groups. A group that is losing a shard sends its `AMOApplication` state for that shard to the receiving group. The receiving group installs the state and starts serving the shard.
- Paxos output (via `out.send_local`): When Paxos decides a command, execute it against the appropriate shard's state and reply to the client.

**`on_timer`** (`QueryTimer`): Query one or all shard masters for the latest config. If the config has advanced, begin reconfiguration.

**Reconfiguration rule**: A group must not begin serving a new shard until it has received the shard data from the previous owner (or the shard was previously unowned). A group must not discard a shard it is transferring until the receiver acknowledges receipt.

#### `ShardStoreClient`

```rust
pub struct ShardStoreClient {
    pub address: Address,
    pub shard_masters: Vec<Address>,
    pub num_shards: u32,
    pub result: Option<KvResult>,
    // TODO: add current config, seq_num, pending, etc.
}
```

The client must determine which group owns a key's shard, then send the request to that group. On error (wrong group, unavailable), refresh the config from the ShardMaster and retry.

**`send_command`**: Increment `seq_num`. Build `AMOCommand`. Look up the shard for the key via `key_to_shard(key, self.num_shards)`. Find the group that owns this shard in the current config. Send `Msg::ShardStoreRequest` to one server in that group. Set `ClientTimer`.

**`handle`**: On `Msg::ShardStoreReply(reply)`, if `reply.result.seq_num == self.seq_num`, store the result. On error replies or `ViewReply` with new config, update config and resend.

**`on_timer`** (`ClientTimer`): Retry or query ShardMaster for fresh config.

### Part 3 — `TransactionalKVStore::execute_transaction` (~400 lines)

```rust
pub struct TransactionalKVStore {
    pub store: KVStore,
}

pub fn execute_transaction<T: Transaction>(&mut self, _t: &T) -> TransactionResult
```

`Transaction` types: `MultiGet`, `MultiPut`, `Swap`. Each provides:
- `read_set() -> BTreeSet<String>` — keys to read.
- `write_set() -> BTreeSet<String>` — keys to write.
- `key_set() -> BTreeSet<String>` — union of both.
- `run(&self, db: &mut BTreeMap<String, Option<String>>) -> TransactionResult` — execute against a snapshot.
- `read_only() -> bool` — true if `write_set` is empty.

For transactions that touch only **one shard** (all keys map to the same shard), execute directly without 2PC.

For transactions that touch **multiple shards**, implement 2PC:

1. **Prepare phase**: Send a `Prepare` message to each involved group, locking the keys. Tag the prepare with the current config number.
2. **Commit/abort phase**: If all groups reply `Prepared`, send `Commit` to all. If any replies `Abort` or times out, send `Abort` to all.
3. **Deadlock avoidance**: Acquire locks in sorted key order across all groups to avoid circular wait.
4. **Config change guard**: If a group's config has changed since the prepare was sent, it must abort the transaction. The coordinator retries after refreshing the config.

Execute the transaction against the locked state and return the result. Release all locks after commit or abort.

## Key Types

```rust
pub const INITIAL_CONFIG_NUM: u32 = 0;
pub const CLIENT_RETRY_MS: u64 = 100;
pub const QUERY_RETRY_MS: u64 = 100;

pub struct ShardConfig {
    pub config_num: u32,
    pub group_info: BTreeMap<u32, (BTreeSet<Address>, BTreeSet<u32>)>,
}

// ShardMaster commands
pub struct Join   { pub group_id: u32, pub servers: BTreeSet<Address> }
pub struct Leave  { pub group_id: u32 }
pub struct Move   { pub group_id: u32, pub shard_num: u32 }
pub struct Query  { pub config_num: i64 }  // -1 = latest

pub enum ShardMasterCommand { Join(Join), Leave(Leave), Move(Move), Query(Query) }
pub enum ShardMasterResult  { Ok, Error, Config(ShardConfig) }

// Shard-to-key mapping (already implemented)
pub fn key_to_shard(key: &str, num_shards: u32) -> u32  // returns 1..=num_shards

// Messages (students add reconfiguration / 2PC variants)
pub struct ShardStoreRequest { pub command: AMOCommand }
pub struct ShardStoreReply   { pub result: AMOResult }
pub enum Msg {
    ShardStoreRequest(ShardStoreRequest),
    ShardStoreReply(ShardStoreReply),
    // TODO: add shard transfer, reconfiguration, 2PC messages
}

// Timers (students add more)
pub struct ClientTimer { pub seq_num: u64 };
pub struct QueryTimer;
pub enum TimerMsg { ClientTimer(ClientTimer), QueryTimer(QueryTimer), /* TODO */ }

// Transactions
pub struct MultiGet { pub keys: BTreeSet<String> }
pub struct MultiPut { pub values: BTreeMap<String, String> }
pub struct Swap     { pub key1: String, pub key2: String }
pub enum TransactionResult { MultiGet(MultiGetResult), MultiPutOk, SwapOk }
```

## Sub-Node Pattern

`ShardStoreServer` embeds a `PaxosServer` as a sub-node. Sub-nodes are addressed with `sub_address` and communicated with via `send_local`:

```rust
// In ShardStoreServer::new:
let paxos_address = address.sub_address("paxos");
// → creates address like "server0:paxos"

// In init (already provided):
out.send_local(self.paxos_server.address.clone(), ());
// → initializes the sub-node

// To send a command to Paxos:
out.send_local(self.paxos_server.address.clone(), command);

// Paxos replies arrive via handle() with from == paxos_server.address
```

## How to Run Tests

```bash
cargo test -p lab4 -- --include-ignored
```

Tests include:
- Part 1 unit tests for `ShardMaster`.
- Part 2 BFS tests with shard migration, server failures, and config changes.
- Part 3 BFS tests for cross-shard transactions with concurrent config changes.

## Hints

- **Part 1**: Maintain a `Vec<ShardConfig>`. Config 0 is always the empty config. Each `Join`/`Leave`/`Move` appends a new config. For rebalancing, iterate over shards and reassign to balance the load across active groups. Use `BTreeMap` iteration order (by `group_id`) for determinism.
- **Part 2**: The most common mistake is serving requests for shards you don't own yet. Always check the current config before executing a command.
- **Part 2**: Shard transfer must be atomic from Paxos's perspective: replicate the transfer via the group's own Paxos log so all replicas install the shard data consistently.
- **Part 2**: Handle the case where the previous owner has already moved on (their config is newer). You may need to chain config fetches: `Query { config_num: old_config_num + 1 }` to catch up one step at a time.
- **Part 3**: For single-shard transactions, `execute_transaction` is straightforward — just run against the local `KVStore`.
- **Part 3**: For 2PC, lock keys in sorted order across groups to avoid deadlocks. Always check that the config hasn't changed between `Prepare` and `Commit`.
- `key_to_shard` is already implemented — it maps keys with trailing digits by value, others by a hash. Shards are 1-indexed (`1..=num_shards`).
- The `PaxosServer::status`, `command`, `first_non_cleared`, and `last_non_empty` methods you implemented in Lab 3 are used here — make sure they are correct.
- See the top-level [README](../../README.md) for a description of `Node`, `Out<T>`, sub-nodes, and the `Application` trait.
