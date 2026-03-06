# Lab 2: Primary-Backup Key-Value Store

This lab builds a fault-tolerant key-value store using primary-backup replication. You will implement a `ViewServer` that tracks which server is primary and which is backup, and a pair of `PBServer`/`PBClient` nodes that use the view to maintain a consistent replicated state.

## Introduction

A single-server key-value store fails if the server crashes. This lab introduces **primary-backup replication**: a second server (the backup) keeps a copy of the state so that if the primary fails, the backup can take over. A separate `ViewServer` acts as the authority on which server is currently primary and which is backup.

The lab is split into two parts:

- **Part 1 — ViewServer** (~100 lines): Track which servers are alive by counting pings. Assign a primary and backup. Advance to a new view when a server appears to have died.
- **Part 2 — PBServer + PBClient** (~200 lines): The primary forwards every write to the backup before replying. The client discovers the primary via the ViewServer and retries on failure.

## What to Implement

All stubs are in `labs/lab2/src/lib.rs`.

### Part 1 — `ViewServer` (~100 lines)

```rust
pub struct ViewServer {
    pub address: Address,
    // TODO: add fields for current view, ping tracking, etc.
}
```

`ViewServer` maintains a `View { view_num, primary, backup }`. It advances the view when a server fails to ping within one `PingCheckTimer` interval.

**`handle`**:
- `Msg::Ping(ping)`: Record that the sender is alive and note their `ping.view_num`. If the sender is acknowledging the current view (i.e., `ping.view_num == current_view.view_num`) and they are the current primary, mark the primary as having acked.
- `Msg::GetView(_)`: Reply with `Msg::ViewReply(ViewReply { view: self.current_view.clone() })`.

**`on_timer`** (`PingCheckTimer`):
- Re-set the timer.
- Check each known server: if it did **not** send a `Ping` since the last `PingCheckTimer` fired, consider it dead.
- Try to advance the view: promote backup to primary if the primary died; add a new server as backup if there's a free slot; remove a dead backup.
- **Critical constraint**: Do **not** advance to a new view unless the current primary has acknowledged (pinged with) the current view number. This prevents split-brain when the primary is slow.

> **⚠️ Determinism rule**: The model checker does not use wall-clock time. Do **not** store timestamps or measure elapsed time. Instead, track a boolean per server: "did this server send a `Ping` since the last `PingCheckTimer` fired?" Reset these flags at the start of each `PingCheckTimer`.

### Part 2 — `PBServer` and `PBClient` (~200 lines)

#### `PBServer`

```rust
pub struct PBServer {
    pub address: Address,
    pub view_server: Address,
    pub app: AMOApplication,
    // TODO: add fields for current view, pending forward requests, etc.
}
```

**`init`**: Sets `PingTimer`. (`PingTimer` is already wired for you.)

**`handle`**:
- `Msg::ViewReply(vr)`: Update `self.current_view`. If this server just became primary with a new backup, initiate a state transfer: send `Msg::StateTransfer(StateTransfer { view_num, app: self.app.clone() })` to the backup and wait for `StateTransferAck` before serving requests.
- `Msg::Request(req)`: If this server is the primary in the current view:
  - If there is a backup and state transfer is complete, forward the command to the backup: `Msg::ForwardRequest(ForwardRequest { from_client: from, command: req.command })`.
  - If there is no backup, execute immediately and reply to the client.
  - If state transfer is pending, drop the request (client will retry).
- `Msg::ForwardRequest(fr)`: If this server is the backup, execute `self.app.execute(fr.command)` and send back `Msg::ForwardReply(ForwardReply { from_client: fr.from_client, result })`.
- `Msg::ForwardReply(fr)`: If this server is the primary and the result is for a pending forward, reply to the original client: `Msg::Reply(Reply { result: fr.result })`.
- `Msg::StateTransfer(st)`: If this server is the backup and `st.view_num` matches the current view, install the transferred app state and reply with `Msg::StateTransferAck(StateTransferAck { view_num: st.view_num })`.
- `Msg::StateTransferAck(sta)`: Primary marks state transfer as complete for this view.

**`on_timer`** (`PingTimer`): Re-set timer. Send `Msg::Ping(Ping { view_num: self.current_view.view_num })` to the ViewServer. Then send `Msg::GetView(GetView {})` to keep the view fresh.

#### `PBClient`

```rust
pub struct PBClient {
    pub address: Address,
    pub view_server: Address,
    pub current_view: View,
    pub pending: Option<AMOCommand>,
    pub result: Option<AMOResult>,
    pub seq_num: u64,
}
```

**`init`**: Send `Msg::GetView(GetView {})` to the ViewServer to get an initial view.

**`send_command`**: Increment `seq_num`. Build `AMOCommand { client: self.address, seq_num, command }`. Store as `self.pending`. If the current view has a primary, send `Msg::Request(Request { command })` to the primary. Set `ClientTimer { seq_num }` with `CLIENT_RETRY_MS`.

**`handle`**:
- `Msg::Reply(reply)`: If `reply.result.seq_num == self.seq_num`, store the result.
- `Msg::ViewReply(vr)`: Update `self.current_view`. If there's a pending command and a primary, resend the request to the new primary.

**`on_timer`** (`ClientTimer { seq_num }`): If `seq_num == self.seq_num` and no result yet, re-send the request (or `GetView` if no primary is known) and reset the timer.

## Key Types

```rust
pub struct View {
    pub view_num: u64,
    pub primary: Option<Address>,
    pub backup: Option<Address>,
}

pub const STARTUP_VIEWNUM: u64 = 0;  // initial (no view yet)
pub const INITIAL_VIEWNUM: u64 = 1;  // first real view

pub const PING_CHECK_MS: u64 = 100;  // ViewServer check interval
pub const PING_MS:       u64 = 25;   // PBServer ping interval
pub const CLIENT_RETRY_MS: u64 = 100;

// Messages
pub struct Ping           { pub view_num: u64 }
pub struct GetView        {}
pub struct ViewReply      { pub view: View }
pub struct Request        { pub command: AMOCommand }
pub struct Reply          { pub result: AMOResult }
pub struct ForwardRequest { pub from_client: Address, pub command: AMOCommand }
pub struct ForwardReply   { pub from_client: Address, pub result: AMOResult }
pub struct StateTransfer  { pub view_num: u64, pub app: AMOApplication }
pub struct StateTransferAck { pub view_num: u64 }

// Timers
pub struct PingCheckTimer {}   // ViewServer only
pub struct PingTimer {}        // PBServer only
pub struct ClientTimer { pub seq_num: u64 }
```

## Protocol Overview

### View progression

```
ViewServer boots: view_num=0 (STARTUP_VIEWNUM), no primary, no backup

Server A pings → ViewServer advances to view 1: primary=A, backup=None
Server B pings → ViewServer advances to view 2: primary=A, backup=B

A acks view 2 (sends Ping with view_num=2) → ViewServer can advance further

A stops pinging → ViewServer advances to view 3: primary=B, backup=None
  (only after B has acked view 2)
```

### Request flow (primary has backup, state transfer complete)

```
Client → Request(cmd) → Primary
Primary → ForwardRequest(cmd) → Backup
Backup  → ForwardReply(result) → Primary
Primary → Reply(result) → Client
```

### State transfer (primary gets a new backup)

```
Primary → StateTransfer { view_num, app } → Backup
Backup  → StateTransferAck { view_num } → Primary
(Primary may now serve requests with backup participation)
```

## How to Run Tests

```bash
cargo test -p lab2 -- --include-ignored
```

Tests include model-checker (BFS) tests that explore all possible message orderings, timer interleavings, and server crash/recovery sequences.

## Hints

- The `STARTUP_VIEWNUM=0` view has no primary and no backup. The first real view is `INITIAL_VIEWNUM=1`. The ViewServer starts in the startup view and waits for the first ping before assigning a primary.
- Track "did this server ping since the last check?" with a `BTreeSet<Address>` (or a `BTreeMap<Address, bool>`). Clear it at the start of each `PingCheckTimer`.
- The "primary must ack before view advance" rule prevents split-brain. A primary that hasn't acked the current view might not know it is primary yet — do not replace it.
- `PBServer` only processes `Msg::Request` if it is the primary in its **current** view. If it receives a request but is the backup, it should drop it (the client will retry and eventually find the real primary).
- State transfer carries a clone of `self.app: AMOApplication`. The backup must install this before serving as backup.
- `ClientTimer` carries `seq_num` so stale timers (from completed commands) can be detected and ignored.
- The `AMOApplication` is already implemented for you — it provides at-most-once semantics on top of `KVStore`. Use `self.app.execute(command)` on both primary and backup.
- See the top-level [README](../../README.md) for a description of the `Node` trait, `Out<T>`, and the `Client` trait.
