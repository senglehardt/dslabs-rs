# dslabs-rs: A Beginner's Manual to the Codebase, PMMC, and the Road to Production

Audience: you — strong CS + math background, textbook distributed-systems knowledge,
comfortable with Kubernetes, but new to *this* codebase. Goal: explain how the system
works, how it maps to "Paxos Made Moderately Complex" (PMMC), where the test harness
ends and the real world begins, how to make it deterministically testable, and exactly
what it takes to ship a real Paxos service on Kubernetes.

---

## 1. The big picture: what this repo is

`dslabs-rs` is a Rust reimplementation of MIT/UW's **DSLabs** teaching framework. The
whole point is to write distributed protocols as **pure state machines** and check them
two ways:

- **Model checker** (`checker/`) — explores *all* interleavings of message/timer
  delivery, deduplicating states by hash. This is the **truth oracle**.
- **Live runner** (`runner/`) — runs nodes on **real OS threads** with a wall clock for
  throughput/sanity. Fast feedback, but **non-deterministic**.

The contract for your code is one trait:

```rust
pub trait Node: Clone + Debug + PartialEq + Eq + Hash {
    type Msg: Message;     // your enum of messages
    type Timer: Timer;     // your enum of timers
    fn init(&mut self, out: &mut Out<Self>);                       // startup
    fn handle(&mut self, msg, from: Address, out: &mut Out<Self>); // got a message
    fn on_timer(&mut self, t, out: &mut Out<Self>);                // a timer fired
}
```

**Three iron rules**: handlers run **sequentially**, must **not block/sleep/spawn**, and
all state lives **in the struct** (no globals). That's what makes a node clonable and
hashable, which is what lets the checker explore millions of states. Everything else in
the design follows from this.

`Out<N>` is the only way to affect the world: `out.send(to, msg)` and
`out.set_timer(timer, min_ms, max_ms)`. Both just push into buffers the runtime drains.
There is **no cancel-timer** — a recurring timer re-arms itself; a stale timer is ignored
via a state guard. Remember this; it bites people.

---

## 2. Repo map

```
framework/   Node/Message/Timer/Command/Result/Application traits, Address, Out
runner/      RunState: thread-per-node live executor, Network (drops/partitions)
checker/     SearchState + bfs/dfs: the model checker (authoritative correctness)
labs/lab3/   the Paxos lab:
  server.rs   GenericPaxosServer  <-- the node you implement
  client.rs   PaxosClient
  messages.rs GenericMsg (Prepare/Promise/Accept/Accepted/Decide/Heartbeat/...)
  amo.rs      at-most-once wrapper + KV application
  kvstore.rs  KvCommand/KvResult + KVStore state machine
  ballot.rs   Ballot { seq_num, address } ordered (seq, addr)
  timers.rs   ClientTimer/HeartbeatTimer/HeartbeatCheckTimer/PaxosTimer
```

The server is **generic over the application** (`GenericPaxosServer<A: PaxosApp>`), so the
same consensus code drives a key-value store now and could drive anything later.

---

## 3. PMMC in this codebase

PMMC colocates four roles in one server. Map to the struct:

| PMMC role | Job | State fields here |
|---|---|---|
| **Replica** | client-facing; assigns commands to slots, executes in order | `slot_in, slot_out, requests, replica_proposals, decisions, app` |
| **Leader** | drives Phase 1/2; stable via heartbeats | `active, ballot_leader, leader_proposals` |
| **Scout** | Phase 1 (Prepare/Promise) → adopt a ballot | `scout_state` |
| **Commander** | Phase 2 (Accept/Accepted) → decide a slot | `commander_state` |
| **Acceptor** | votes; remembers promise + accepted values | `ballot_acceptor, accepted` |

Flow (no failures): client broadcasts `PaxosRequest` → a Replica assigns slot N, sends
`Propose` to the leader → leader's Commander broadcasts `Accept(p2a)` → acceptors reply
`Accepted(p2b)` → on majority, leader broadcasts `Decide` → every Replica executes slot N
**in order** and replies. Leadership via `Heartbeat`/`HeartbeatCheckTimer`. Ballots order
by `(seq_num, address)` so ties break deterministically.

**Deviations from textbook PMMC** (added to survive the concurrent live runner):
- A **failure detector** (`missed_heartbeat_checks` + threshold) elects only after several
  silent windows, not on every preempt — prevents dueling-leader livelock.
- `Preempted` does **not** immediately re-scout (avoids leapfrog cascades).
- `at-most-once` (AMO) cache dedupes client commands; the executed result is cached so a
  retried request can be answered without re-executing.
- A **single timer re-arm site** because the framework has no cancel (duplicate re-arms
  would multiply heap entries).

These are honest engineering responses to the runner's concurrency, not PMMC itself.

---

## 4. The test suite vs. the real world (the crux)

Two execution models, very different trust levels:

- **Search tests (20-27)** — single-threaded, simulated, exhaustive. If they pass, the
  protocol is correct *by construction*. **This is your real oracle.**
- **Live-runner tests (1-19)** — real threads + wall clock. Useful for throughput and
  message-count, but **non-deterministic**: the same seed can pass or fail because OS
  scheduling and `Instant::now()` aren't controlled. Drops are a deterministic counter
  (`counter % 100 < rate`), so 20% loss is bursty, not random — which interacts badly with
  fixed timers and makes the unreliable tests flaky.

Why that matters: the live tests are *not* a reliable pass/fail gate. A correct solution
will pass them *most* of the time, not always — without a correct reference we can't even
prove the ceiling. Treat search tests as correctness; treat live tests as "should usually
pass." Production reality differs again: real partitions, real clocks, crashes that wipe
volatile state, durable storage. The live runner *retains* the timer heap across a
"restart," which real crashes never do.

---

## 5. Porting the harness to deterministic sim (madsim / turmoil / stateright)

You want a testable port. Three options, beginner framing:

- **stateright** — own model checker; nodes split *config* vs *state*; built-in
  linearizability + BFS. Closest to "keep state-machine model, get a checker." Cost: you
  adopt its `Actor` trait. Best if you value *exhaustive* checking.
- **turmoil** (tokio-rs) — deterministic sim over async Rust: virtual clock,
  `rng_seed(42)`, `partition/repair/hold/release`, latency knobs. You write normal
  tokio+TCP code; tests are reproducible. Best stepping-stone toward gRPC/k8s, since it
  *is* async networking with a fake network.
- **madsim** — same idea, more aggressive: swaps std/tokio so even the runtime is
  deterministic; MadRaft proves the model. Best for "async coroutines, fully
  deterministic." Cost: your code becomes `async` end-to-end (away from the state-machine
  mental model).

Practical recommendation: **stateright** to keep verifying the state machine; **turmoil**
as the bridge to production transport. Same node logic, two harnesses. Avoid coding to the
current thread-runner's quirks — they're neither model-faithful nor production-real.

---

## 6. Production-correctness gaps (no test workarounds)

Real Paxos this code still needs:
1. **No-op hole-filling** — a new leader must fill gaps below the highest slot it knows
   (no-ops where pmax has nothing) so in-order execution never stalls. Spec requires it.
2. **Leader step-down** — abdicate on a higher foreign ballot heartbeat.
3. **Durable log + snapshots** — fsync accepted/decided slots; truncate via the GC
   watermark (`executed_through`) already tracked.
4. **Crash = lose volatile state** — rebuild timers from `init()`, not a retained heap.
5. **Reconfiguration** — the `WINDOW`/`leaders` scaffolding hints at it; flesh it out.

---

## 7. Recommended path to a shippable, k8s-ready Paxos service

1. **Lock correctness on the search tests** (20-27). Add no-op hole-filling + step-down.
2. **Make the live runner deterministic** (single-threaded, simulated clock, seeded) —
   so "pass all tests" becomes meaningful. Don't tune timers against a noisy oracle.
3. **Keep the node a pure state machine.** Replace `Out::send` with a transport trait;
   leave protocol logic untouched.
4. **Swap transport to gRPC**; messages become protobufs; timers become tokio timers.
   Test with **turmoil** first (fake net), then real net.
5. **Add durability**: WAL for `accepted`/`decisions`, periodic snapshot of app state,
   restart replays. StatefulSet pod = one node; PVC = the WAL/snapshot.
6. **k8s**: StatefulSet (stable IDs s1..s5), headless Service for peer discovery, one
   client-facing Service; readiness gated on log catch-up; PodDisruptionBudget = quorum.
7. **Extensible app state in the node**: keep `app: A` generic; new services = new
   `Application` impls; the consensus core never changes.

**Bottom line:** the consensus logic is reusable; what changes for production is
transport (→gRPC), time (→real timers), durability (→WAL/snapshots), and testing
(→stateright + turmoil). Fix correctness on the checker, make the runner deterministic,
then port outward — no harness workarounds required.
</content>
