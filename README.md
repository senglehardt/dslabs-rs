# DSLabs-RS

A Rust port of the [DSLabs](https://github.com/emichael/dslabs) distributed systems teaching framework
(originally by Ellis Michael, University of Washington).

Students implement distributed protocols by filling in `todo!()` stubs in each lab.
A built-in BFS model checker exhaustively verifies correctness by exploring all
possible message orderings and timer interleavings.

## Prerequisites

- Rust 1.92+ (`rustup toolchain install 1.92.0`)

## Quick Start

```bash
# Build everything
cargo build --workspace

# Run all tests (labs 0–4 + framework unit tests)
cargo test --workspace

# Run a single lab
cargo test -p lab0

# Run a single lab tests, with ignored tests (student tests are ignored unless you're explicit)
cargo test -p lab0 -- --include-ignored
## These are equivalent
cargo test -p lab1 -- --include-ignored
cargo test -p lab1 --test lab1_tests -- --include-ignored
```

## Repository Layout

```
dslabs-rs/
├── framework/          # Core traits: Node, Message, Timer, Application, Client, Out<T>
├── checker/            # BFS/DFS model checker, StatePredicate, Workload, test harness
├── runner/             # Live multi-threaded runner (real network, wall-clock timers)
└── labs/
    ├── lab0/           # Ping-pong          ← start here
    ├── lab1/           # At-most-once KV store
    ├── lab2/           # Primary-backup replication
    ├── lab3/           # Paxos consensus
    └── lab4/           # Sharded KV store + 2PC
```

**Students only touch `labs/lab*/src/lib.rs`.** Everything else is framework code.

## The Node Trait

Every distributed node implements three methods:

```rust
pub trait Node: Clone + Debug + PartialEq + Eq + Hash {
    type Msg: Message;    // define an enum of message variants
    type Timer: Timer;    // define an enum of timer variants

    /// Called once at startup — send initial messages, set initial timers.
    fn init(&mut self, out: &mut Out<Self>);

    /// Called when a message arrives from another node.
    fn handle(&mut self, msg: Self::Msg, from: Address, out: &mut Out<Self>);

    /// Called when a timer fires.
    fn on_timer(&mut self, timer: Self::Timer, out: &mut Out<Self>);
}
```

Inside handlers, `Out<Self>` is the only way to produce side effects:

```rust
out.send(addr, msg)                      // send a message
out.broadcast(addrs, msg)                // send to many
out.set_timer(timer, min_ms, max_ms)     // set a timer
out.send_local(child_addr, local_msg)    // message a sub-node (Lab 4)
```

Handlers must be **synchronous** — no blocking, sleeping, or spawning threads.

## Lab Overview

| Lab | Protocol | Key Concepts |
|-----|----------|-------------|
| [Lab 0](labs/lab0/src/lib.rs) | Ping-pong | `Node`, `Client`, basic BFS |
| [Lab 1](labs/lab1/src/lib.rs) | At-most-once KV store | `AMOApplication`, deduplication |
| [Lab 2](labs/lab2/src/lib.rs) | Primary-backup replication | View server, fault tolerance |
| [Lab 3](labs/lab3/src/lib.rs) | Paxos consensus | Leader election, log replication |
| [Lab 4](labs/lab4/src/lib.rs) | Sharded KV + 2PC | Shard migration, sub-nodes, transactions |

## Lab 0 Walkthrough

Lab 0 is a ping-pong protocol: a client sends `PingRequest`s to a server; the
server replies with `PongReply`s. All types are already defined — students fill
in the logic.

**File:** `labs/lab0/src/lib.rs`

**What to implement (4 `todo!()`s):**

```
PingClient::send_command()  — store the ping, send PingRequest, set a retry timer
PingClient::handle()        — on PongReply, store the result
PingClient::on_timer()      — if no reply yet, resend PingRequest and reset timer
PingServer::handle()        — on PingRequest, reply with PongReply
```

**Run the tests:**

```bash
cargo test -p lab0
```

Tests pass when your implementation is correct. Two key tests validate the
model checker itself (using a reference implementation hidden in the test file):
- `test_reference_correct` — BFS exhausts the state space (correct impl found no bugs)
- `test_reference_broken` — BFS finds a violation in a deliberately broken server

## How the Model Checker Works

Tests use BFS to explore *every* possible execution of your distributed system:
every message delivery order, every timer firing order. This catches bugs that
are hard to find with random testing.

```rust
let result = run_search(SearchConfig {
    initial: SearchState::new(vec![
        (server_addr, NodeBox::new(MyServer::new(server_addr.clone()))),
        (client_addr, NodeBox::new(MyClient::new(client_addr, server_addr))),
    ]),
    invariants: vec![
        StatePredicate::new("replies are correct", |s: &SearchState| {
            // return false if an invariant is violated
            true
        }),
    ],
    max_depth: Some(20),
    strategy: SearchStrategy::Bfs,
    prune: vec![],
    max_time: None,
});

assert_no_violation!(result);
```

When a violation is found, `assert_no_violation!` panics with a step-by-step
trace showing exactly which messages and timers led to the bad state:

```
Invariant violated: replies are correct
Trace (5 steps):
  Step 0: DeliverMessage { from: "client", to: "server", msg: PingRequest(...) }
  Step 1: FireTimer { at: "client", timer: PingTimer(...) }
  Step 2: DeliverMessage { from: "client", to: "server", msg: PingRequest(...) }
  ...
```

## Sub-nodes (Lab 4)

Lab 4's `ShardStoreServer` embeds a `PaxosServer` as a sub-node. Sub-nodes are
addressed using `Address::sub_address()` and communicated with via
`out.send_local()` rather than direct method calls:

```rust
pub struct ShardStoreServer {
    pub address: Address,
    pub paxos_server: lab3::PaxosServer,  // embedded sub-node
    // ...
}

fn init(&mut self, out: &mut Out<Self>) {
    // Route initialization to the sub-node
    out.send_local(self.paxos_server.address.clone(), ());
    todo!()
}
```

The sub-node's address is created with:
```rust
let paxos_addr = address.sub_address("paxos");  // → "server:paxos"
```

## Design Principles

- **Enum dispatch** — `match` on message/timer enums; no reflection or proc-macros
- **Synchronous handlers** — no `async`/`await` anywhere in student-facing code
- **At-least-once delivery** — messages stay in the network until explicitly handled (model checker re-delivers)
- **Causal timer ordering** — timer T2 with `min_ms ≥ T1.max_ms` cannot fire before T1
- **Deep clone for model checking** — all nodes derive `Clone + Hash + Eq` for state-space exploration
- **No `stateright` or `madsim`** — custom BFS engine purpose-built for teaching

## Crate Reference

| Crate | Purpose |
|-------|---------|
| `framework` | `Node`, `Message`, `Timer`, `Application`, `Client`, `Address`, `Out<T>` |
| `checker` | `run_search`, `SearchConfig`, `StatePredicate`, `Workload`, `assert_no_violation!` |
| `runner` | `RunState` live runner (not used directly in labs) |
| `lab3` | Re-exported by `lab4` — `PaxosServer`, `AMOApplication`, `KVStore` |
