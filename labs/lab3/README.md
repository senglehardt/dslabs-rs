# Lab 3: Paxos-Based Replicated Key-Value Store

This lab implements multi-instance Paxos (also known as PMMC — Paxos Made Moderately Complex) to build a fault-tolerant, linearizable key-value store. Unlike primary-backup replication, Paxos tolerates minority server failures without any single point of authority.

## Introduction

Primary-backup replication (Lab 2) has a single point of failure: the ViewServer. Paxos eliminates this by letting a quorum of servers agree on each command without a separate coordinator. Any majority of servers can make progress; the rest can be unavailable.

This lab collapses the traditional Paxos roles — **replica**, **acceptor**, and **leader** — into a single `PaxosServer` node. Leader stability is maintained via heartbeats: a server that believes itself leader periodically sends `Heartbeat` messages. Followers that do not receive a heartbeat within `HEARTBEAT_CHECK_MS` will attempt to elect a new leader by starting Phase 1 with a higher ballot.

There is **one part** in this lab. You implement the entire Paxos protocol in `PaxosServer` and `PaxosClient`.

> **Note**: Lab 4 embeds `PaxosServer` as a sub-node. The four interface methods (`status`, `command`, `first_non_cleared`, `last_non_empty`) must be correct for Lab 4 to work.

## What to Implement

All stubs are in `labs/lab3/src/lib.rs`.

### `PaxosServer` (~450 lines)

```rust
pub struct PaxosServer {
    pub address: Address,
    pub servers: Vec<Address>,
    pub app: AMOApplication,
    // TODO: add fields for ballot, log, leader state, etc.
}
```

> **Implementation note**: `PaxosServer` is a type alias for `GenericPaxosServer<KVStore>`. The types are generic (`GenericPaxosServer<A>`, `GenericPaxosClient<C, R>`, `GenericMsg<C, R>`, etc.) so Lab 4 can reuse them with `ShardMaster`. For Lab 3, you only work with the `KVStore` aliases. Construct with `PaxosServer::new_kv(address, servers)` (two-argument form).

All three `Node` methods are `todo!()`:

**`init`**: Set `HeartbeatCheckTimer` (for followers) and any other initial timers.

**`handle`**: Dispatch on message type:
- `Msg::PaxosRequest(req)`: If leader, start Phase 2 for the command. If not leader, forward to the known leader (or drop — client will retry).
- `Msg::Prepare(p)`: If `p.ballot > self.ballot`, update ballot and reply with `Msg::Promise(Promise { ballot: p.ballot, accepted: <all accepted (ballot, command) pairs> })`. Otherwise ignore.
- `Msg::Promise(p)`: If collecting promises for `p.ballot`, add to count. If a majority received, begin Phase 2: for each slot in `p.accepted`, use the highest-ballot accepted value; for new slots, use pending client commands. Send `Msg::Accept` for each slot.
- `Msg::Accept(a)`: If `a.ballot >= self.ballot`, accept and reply with `Msg::Accepted(Accepted { ballot: a.ballot, slot: a.slot })`.
- `Msg::Accepted(a)`: If collecting accepteds for `a.ballot` and `a.slot`, add to count. If a majority, send `Msg::Decide(Decide { slot: a.slot, command })` to all servers.
- `Msg::Decide(d)`: Mark slot `d.slot` as `Chosen`. Execute all consecutive chosen slots starting from `self.executed_through + 1` through `self.app.execute()`. Reply to clients whose commands have been executed.
- `Msg::Heartbeat(hb)`: If `hb.ballot >= self.ballot`, accept leader. Reset `HeartbeatCheckTimer`. Update `executed_through` from `hb.executed_through` (garbage collect). Catch up on any log entries in `hb.log` that you don't have yet. Reply with `Msg::HeartbeatReply`.
- `Msg::HeartbeatReply(hr)`: Leader updates follower's `executed_through` for garbage collection.

**`on_timer`**:
- `HeartbeatCheckTimer`: If no heartbeat received since last check, increment ballot and broadcast `Msg::Prepare` (Phase 1). Reset timer.
- `HeartbeatTimer`: If leader, send `Msg::Heartbeat` to all servers. Reset timer.
- `PaxosTimer`: Retry any in-progress Phase 1 or Phase 2 operations.
- `ClientTimer` (if you add one for the server side): Retry pending client requests.

#### Interface Methods (implement correctly for Lab 4)

```rust
// Status of a log slot.
pub fn status(&self, log_slot_num: u64) -> PaxosLogSlotStatus

// The KvCommand in a slot (unwrapped from AMOCommand). None if unknown.
// Note: this method is only available on PaxosServer (KVStore alias), not generic.
pub fn command(&self, log_slot_num: u64) -> Option<KvCommand>

// First slot NOT yet garbage-collected (default: 1).
pub fn first_non_cleared(&self) -> u64

// Last non-empty slot (default: 0 meaning no non-empty slots).
pub fn last_non_empty(&self) -> u64
```

These are called by `ShardStoreServer` in Lab 4 to read the Paxos log.

### `PaxosClient` (~80 lines)

```rust
pub struct PaxosClient {
    pub address: Address,
    pub servers: Vec<Address>,
    pub pending: Option<AMOCommand>,
    pub seq_num: u64,
    pub result: Option<KvResult>,
}
```

All handler methods are `todo!()`:

**`send_command`**: Increment `seq_num`. Build `AMOCommand { client: self.address, seq_num, command }`. Store as `self.pending`. Broadcast `Msg::PaxosRequest(PaxosRequest { command })` to all servers (you don't know who is leader). Set `ClientTimer` with `CLIENT_RETRY_MS`.

**`handle`** (`Msg::PaxosReply(reply)`): If `reply.result.seq_num == self.seq_num`, store `reply.result.result` as `self.result`.

**`on_timer`** (`ClientTimer`): If no result yet, rebroadcast the pending request and reset the timer.

## Key Types

```rust
// Ballot: compared by (seq_num, address). Higher seq_num wins; ties broken by address.
#[derive(PartialOrd, Ord)]
pub struct Ballot {
    pub seq_num: u64,
    pub address: Address,
}

// Log slot lifecycle
pub enum PaxosLogSlotStatus { Empty, Accepted, Chosen, Cleared }

pub const CLIENT_RETRY_MS:    u64 = 100;
pub const HEARTBEAT_CHECK_MS: u64 = 100;  // followers check this often
pub const HEARTBEAT_MS:       u64 = 25;   // leader sends this often
pub const PAXOS_RETRY_MS:     u64 = 50;

// Phase 1
pub struct Prepare  { pub ballot: Ballot }
pub struct Promise  { pub ballot: Ballot, pub accepted: BTreeMap<u64, (Ballot, AMOCommand)> }

// Phase 2
pub struct Accept   { pub ballot: Ballot, pub slot: u64, pub command: AMOCommand }
pub struct Accepted { pub ballot: Ballot, pub slot: u64 }
pub struct Decide   { pub slot: u64, pub command: AMOCommand }

// Heartbeat (leader stability + GC)
pub struct Heartbeat      { pub ballot: Ballot, pub executed_through: u64, pub log: BTreeMap<u64, AMOCommand> }
pub struct HeartbeatReply { pub ballot: Ballot, pub executed_through: u64 }

// Client ↔ server
pub struct PaxosRequest { pub command: AMOCommand }
pub struct PaxosReply   { pub result: AMOResult }

// Timers
pub struct ClientTimer;
pub struct HeartbeatCheckTimer;
pub struct HeartbeatTimer;
pub struct PaxosTimer;
```

## Protocol Overview

### Phase 1 — Leader Election

A server starts Phase 1 when it suspects the current leader is dead (no heartbeat received within `HEARTBEAT_CHECK_MS`). It picks a ballot higher than any it has seen and broadcasts `Prepare { ballot }`.

Each server that receives a `Prepare` with a ballot higher than its own:
- Updates its ballot.
- Replies `Promise { ballot, accepted }` where `accepted` is a map of all slots it has accepted (with their ballot and command).
- Promises not to accept any `Accept` with a lower ballot.

When a server collects `Promise` replies from a **majority** (`servers.len() / 2 + 1`), it becomes leader and moves to Phase 2.

### Phase 2 — Consensus

The leader sends `Accept { ballot, slot, command }` for each slot it wants to fill:
- For slots where some server already accepted a value (from the `Promise` replies), the leader **must** use the value with the highest accepted ballot.
- For new slots, the leader may propose any pending client command.

Each acceptor that receives an `Accept` with a ballot ≥ its current ballot:
- Records the `(ballot, command)` for that slot.
- Replies `Accepted { ballot, slot }`.

When the leader receives `Accepted` from a majority for a slot, it broadcasts `Decide { slot, command }`. Every server that receives `Decide` marks the slot as `Chosen` and executes all consecutive chosen slots.

### Leader Stability via Heartbeat

The elected leader periodically broadcasts `Heartbeat { ballot, executed_through, log }`. Followers:
- Reset their `HeartbeatCheckTimer` on receipt.
- Accept the leader if `hb.ballot >= self.ballot`.
- Use `hb.log` to fill in any gaps in their own log.

If a follower's `HeartbeatCheckTimer` fires without receiving a heartbeat, it starts Phase 1 with a fresh ballot.

### Garbage Collection

`executed_through` tracks the highest slot number that **all** servers have executed. The leader learns each follower's `executed_through` from `HeartbeatReply`. Once all servers have executed through slot N, slots ≤ N can be cleared (`PaxosLogSlotStatus::Cleared`) and removed from memory. The `Heartbeat` message propagates the leader's `executed_through` to followers so they can GC their own logs.

```
Slot lifecycle:  Empty → Accepted → Chosen → Cleared
```

## How to Run Tests

```bash
cargo test -p lab3 -- --include-ignored
```

Tests include:
- Basic unit tests (already passing).
- Single-server Paxos (must work — Lab 4 may use a single-server group).
- Multi-server BFS tests with message drops, reorderings, and leader failures.

## Hints

- Start with a **single-server** implementation that always elects itself leader immediately in `init`. Make the basic tests pass before adding multi-server leader election.
- The `Ballot` type already derives `Ord` correctly (compare by `seq_num` first, then `address`). Use `>` and `>=` directly.
- A quorum is `self.servers.len() / 2 + 1`. Store this in a helper or constant.
- In Phase 1, after collecting a quorum of `Promise` replies, you must **reconstruct** the log: for each slot reported in any `Promise`, pick the value with the highest-ballot `accepted` entry. Do not skip slots — gaps are fine (they stay `Empty` until a `Decide` fills them).
- When executing decided commands, only execute slots in order: `executed_through + 1`, then `executed_through + 2`, etc. Stop at the first `Empty` or `Accepted` slot.
- `AMOApplication.execute()` is idempotent for the same `seq_num`: calling it twice with the same command returns the same result without re-executing. Use this to reply to duplicate client requests.
- Log garbage collection is required for the model checker to explore a bounded state space. Implement `first_non_cleared()` correctly.
- The `HeartbeatCheckTimer` should fire at `HEARTBEAT_CHECK_MS` and the `HeartbeatTimer` at `HEARTBEAT_MS`. Since `HEARTBEAT_MS < HEARTBEAT_CHECK_MS`, a live leader will always heartbeat before followers time out.
- See the top-level [README](../../README.md) for a description of `Node`, `Out<T>`, sub-nodes, and the model checker.
