# Lab 1: At-Most-Once Key-Value Store

This lab builds a client-server key-value store with at-most-once semantics. You will implement the KVStore application, a retrying client, a simple server, and a deduplication layer that ensures each client command executes exactly once even when messages are retried.

## Introduction

Networks are unreliable: messages can be dropped, duplicated, and reordered. A naive client-server system that retries lost requests may execute the same command multiple times — inserting a value twice, appending to a key multiple times, etc. This lab teaches the standard pattern for building **at-most-once** semantics on top of an at-least-once (retry) transport.

The lab is split into three parts, each building on the previous:

- **Part 1 — KVStore**: Implement the key-value store application itself (`Get`, `Put`, `Append`).
- **Part 2 — At-Least-Once**: Build a client that retries requests and a server that processes them. Commands may execute more than once if messages are retried.
- **Part 3 — At-Most-Once**: Add deduplication via `AMOApplication`. The server caches one result per client and returns the cached result for re-transmitted requests.

## What to Implement

All stubs are in `labs/lab1/src/lib.rs`.

### Part 1 — `KVStore::execute` (~11 lines)

```rust
pub struct KVStore {
    store: BTreeMap<String, String>,
}
```

Handle three command variants:

| Command | Action | Return |
|---------|--------|--------|
| `KvCommand::Get { key }` | Look up `key` in the map | `KvResult::Value(Some(v))` or `KvResult::Value(None)` |
| `KvCommand::Put { key, value }` | Insert/overwrite `key → value` | `KvResult::Ok` |
| `KvCommand::Append { key, value }` | Append `value` to existing entry, or set it if missing | `KvResult::Ok` |

### Part 2 — `SimpleClient` and `SimpleServer` (~40 lines)

#### `SimpleClient`

```rust
pub struct SimpleClient {
    pub address: Address,
    pub server: Address,
    pub pending: Option<AMOCommand>,
    pub result: Option<AMOResult>,
    pub seq_num: u64,
}
```

**`init`**: No initialization necessary — the client starts idle.

**`send_command`**: Build an `AMOCommand { client: self.address, seq_num: self.seq_num, command: cmd }`. Store it as `self.pending`. Send `Msg::Request(Request { command })` to `self.server`. Set a `ClientTimer { seq_num: self.seq_num }` timer with `CLIENT_RETRY_MS`.

**`handle`**:
- `Msg::Reply(reply)`: If `reply.result.seq_num == self.seq_num`, store `reply.result` in `self.result`.
- `Msg::Request(_)`: The client never receives `Request` — ignore.

**`on_timer`** (`ClientTimer { seq_num }`): If `seq_num == self.seq_num` and `self.result` is still `None`, resend `Msg::Request(Request { command: self.pending.clone().unwrap() })` to `self.server` and reset the timer with `CLIENT_RETRY_MS`.

> **⚠️ Stale timer rule**: Always check that the timer's `seq_num` matches `self.seq_num` before acting. A `ClientTimer` left over from a previous command will fire after the new command is issued — ignore it.

#### `SimpleServer`

```rust
pub struct SimpleServer {
    pub address: Address,
    pub app: AMOApplication,
}
```

**`init`**: No initialization necessary — the server starts ready to handle requests.

**`handle`**:
- `Msg::Request(req)`: Execute `self.app.execute(req.command)` and send `Msg::Reply(Reply { result })` back to `from`.
- `Msg::Reply(_)`: The server never receives `Reply` — ignore.

**`on_timer`**: The server has no timers.

### Part 3 — `AMOApplication` (~15 lines)

```rust
pub struct AMOApplication {
    app: KVStore,
    last_results: BTreeMap<Address, AMOResult>,
}
```

**`execute(cmd: AMOCommand) -> AMOResult`**: If `last_results` already has a cached result for `cmd.client` with `seq_num >= cmd.seq_num`, return it. Otherwise, execute via `self.app.execute(cmd.command)`, wrap the result in `AMOResult { seq_num: cmd.seq_num, result }`, cache it under `cmd.client`, and return it.

**`already_executed(cmd: &AMOCommand) -> bool`**: Return `true` if `last_results[cmd.client].seq_num >= cmd.seq_num`.

After Part 3, `SimpleServer` calls `self.app.execute(req.command)` on its `AMOApplication` — the deduplication is fully transparent to the server.

## Key Types

```rust
// The AMO wrapper: carries client identity + sequence number
pub struct AMOCommand {
    pub client: Address,   // set by the client (its own address)
    pub seq_num: u64,
    pub command: KvCommand,
}

pub struct AMOResult {
    pub seq_num: u64,
    pub result: KvResult,
}

// Wire messages
pub struct Request { pub command: AMOCommand }
pub struct Reply   { pub result: AMOResult  }

// Retry timer (carries seq_num so stale timers can be ignored)
pub struct ClientTimer { pub seq_num: u64 }

pub const CLIENT_RETRY_MS: u64 = 100;
```

## Protocol Overview

### Happy path (reliable network)

```
Client → Request(cmd) → Server
Server → Reply(result) → Client
```

### Retry path (dropped request)

```
Client → Request(cmd) → Server   [dropped]
ClientTimer fires
Client → Request(cmd) → Server   [delivered]
Server → Reply(result) → Client
```

### Deduplication path (duplicate delivery)

```
Client → Request(seq_num=5) → Server   [executed, result cached]
Client → Request(seq_num=5) → Server   [duplicate — AMOApp returns cached result]
Server → Reply(result) → Client
```

> **Note on `AMOCommand`**: In the Rust port, the client pre-fills `client: self.address` when constructing `AMOCommand`. This differs from the Java reference where the server injects the `sender` address. See `labs/lab1/src/README.md` for the full explanation.

## How to Run Tests

```bash
cargo test -p lab1 -- --include-ignored
```

The tests include unit tests for `KVStore` and `AMOApplication`, plus model-checker (BFS search) tests that verify the entire client-server system under all possible message orderings.

## Protocol Details

### The Retry Pattern

The client sends a request and sets a `ClientTimer`. If the timer fires before a reply arrives, it resends the request and resets the timer. The timer carries `seq_num` so that old, stale timers (from previous commands) can be recognized and dropped:

```rust
fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
    if let TimerMsg::ClientTimer(ct) = timer {
        if ct.seq_num == self.seq_num && self.result.is_none() {
            // Resend the pending request
            if let Some(ref cmd) = self.pending {
                out.send(self.server, Msg::Request(Request { command: cmd.clone() }));
            }
            out.set_timer(TimerMsg::ClientTimer(ct), CLIENT_RETRY_MS, CLIENT_RETRY_MS);
        }
        // else: stale timer for a previous seq_num — discard
    }
}
```

### Deduplication

The server may receive the same request multiple times (due to retries). Without deduplication, a `Put` could be executed twice. `AMOApplication` caches the last result per client. On re-delivery, it returns the cached result without re-executing:

```
Client seq_num=5 → Request
   ↓ (delivered twice due to network duplication)
Server: AMOApp sees seq_num=5, executes KVStore, caches result
Server: AMOApp sees seq_num=5 again → returns cached result (no re-execution)
   ↓
Client receives Reply with seq_num=5 → stores result
```

### Search Tests and Sequence Numbers

Search tests explore the system's full state space. To keep the state space finite, do **not** increment `seq_num` unless you are actually issuing a new command. Incrementing it on every retry would create infinitely many distinct states.

The correct design: `seq_num` increases by 1 each time `send_command` is called (i.e., each new command). It stays constant during retries of the same command.

## Hints

- For `KvCommand::Append`, use `entry(key).or_default()` on the `BTreeMap` to get a mutable reference to the value (inserting an empty string if missing), then `push_str(value)`.
- The `ClientTimer` carries `seq_num` intentionally — always check that the timer's `seq_num` matches `self.seq_num` before acting on it. This lets you safely ignore timers that arrive after a command has already completed.
- The server does not need a timer in this lab — it replies immediately to every request.
- `AMOApplication` only needs to store the **most recent** result per client. There is no need for a full history. If a new command arrives with `seq_num > cached`, execute it and overwrite the cache.
- See the top-level [README](../../README.md) for a description of the `Node` trait, `Out<T>`, and the `Client` trait.
