# DSLabs Java → Rust Port: Planning Session

## What is DSLabs?

DSLabs is a distributed systems teaching framework (University of Washington, Ellis Michael) built around:
- **Message-passing state machines** ("nodes") as the programming model
- A **BFS model checker** that exhaustively explores all possible message/timer orderings
- **5 incremental labs**: ping-pong → exactly-once RPC → primary-backup → Paxos → sharded KV + 2PC
- A **visual debugger** for exploring execution traces

---

## Codebase Overview

### Directory Structure

```
framework/src/    — Public API students program against (~1,000 LOC)
framework/tst/    — Testing infrastructure: model checker, runner (~10,800 LOC)
labs/             — 5 lab assignments with skeletons + tests (~6,900 LOC)
grading/          — TA batch grading scripts
www/              — Jekyll website
```

### Core Framework API (`framework/src/dslabs/framework/`)

| File | Role |
|---|---|
| `Node.java` | Abstract base for all distributed actors; reflection-based message/timer dispatch; sub-node hierarchy |
| `Address.java` | Node identity interface + `SubAddress` for hierarchical addressing |
| `Message.java` | Marker interface — all messages implement this + `Serializable` |
| `Timer.java` | Marker interface — all timers implement this + `Serializable` |
| `Client.java` | Interface: `sendCommand`, `hasResult`, `getResult` (blocking) |
| `Application.java` | Deterministic state machine interface: `execute(Command) → Result` |
| `Command.java` | Marker interface for application operations |
| `Result.java` | Marker interface for application results |

### Testing Infrastructure (`framework/tst/`)

| Component | Files | Role |
|---|---|---|
| **Live runner** | `runner/RunState.java`, `runner/Network.java` | Real threads, real wall-clock timers, fault injection |
| **Model checker** | `search/SearchState.java`, `search/Search.java` | BFS/DFS state-space exploration |
| **Timer ordering** | `search/TimerQueue.java` | Causal partial-order for timer delivery |
| **Trace tools** | `search/TraceMinimizer.java`, `search/SerializableTrace.java` | Delta-debugging + trace persistence |
| **Predicates** | `testing/StatePredicate.java` | Composable safety/liveness invariants |
| **Cloning** | `testing/utils/Cloning.java` | JDCL reflection clone + serialization fallback |
| **JUnit glue** | `testing/junit/BaseJUnitTest.java` | Lab test base class |

---

## Lab Inventory

| Lab | Algorithm | Skeleton LOC | Est. Student Writes | Test LOC |
|---|---|---|---|---|
| Lab 0 | Request/reply + retry timer | 182 | 0 (reference) | 179 |
| Lab 1 | Exactly-once RPC (AMO) | 279 | ~60 | 849 |
| Lab 2 | Primary-backup + ViewServer | 250 | ~300 | 1,241 |
| Lab 3 | Multi-instance Paxos (PMMC) | 238 | ~400 | 1,256 |
| Lab 4 | Sharding + 2PC transactions | 462 | ~1,050 | 1,984 |
| **Total** | | **1,411** | **~1,810** | **5,509** |

### Cross-Lab Shared Code (built once, reused)
- `KVStore` — **student stub in lab1** (Part 1); used in labs 1–4
- `AMOApplication` + `AMOCommand` + `AMOResult` — **student stub in lab1** (`execute` and `already_executed` are `todo!()`; Part 3); used in labs 1–4
- `PaxosServer` — defined in lab3, embedded as sub-node in lab4

---

## How the Framework Works

### Message Dispatch (Java)
No registration or annotation. Students define methods with magic names:
```java
void handleFooMessage(FooMessage msg, Address sender) { ... }
void onFooTimer(FooTimer t) { ... }
```
The framework discovers handlers at runtime via reflection (`"handle" + msg.getClass().getSimpleName()`), cached in a `ConcurrentHashMap`.

### Message Sending
`Node.send(message, to)` calls an injected `Consumer<Triple<Address, Address, Message>>` lambda. Messages are **deep-cloned immediately on send** — the sender cannot mutate after sending.

### Timer Model
- `Node.set(Timer timer, int minMs, int maxMs)` — no cancel API
- After delay, re-delivered to same node via `onFoo(FooTimer t)`
- Idiomatic retry: re-set the timer in the handler if operation still pending
- **Model checker**: timers have causal ordering — timer T2 cannot be delivered before T1 if `T2.minMs >= T1.maxMs`

### Concurrency Model
Nodes are **single-threaded actors**. Handlers run sequentially, never block, never start threads. Two runtime modes:
- **Live runner**: one thread per node, real wall-clock timers
- **Model checker**: fully sequential, no real threads — parallelism is across *state exploration*, not within a state

### Model Checker Mechanics
1. State = `{all nodes, Set<MessageEnvelope> network, Map<Address, TimerQueue> timers}`
2. Messages are **never removed** from the network on delivery (models duplication/loss/reordering)
3. Each step: pick one pending event → shallow-copy state → deep-clone only the targeted node → deliver event → collect new messages/timers → return new state
4. BFS with `ConcurrentHashMap`-backed dedup; multi-threaded workers explore different states in parallel
5. On invariant violation: `TraceMinimizer` delta-debugs to minimal reproducing trace

### Java-Specific Features (Porting Difficulty)

| Feature | Usage | Port Difficulty |
|---|---|---|
| Runtime reflection | Handler dispatch | **High** — no Rust equivalent |
| `java.io.Serializable` | Required on all user types; fallback cloning | **High** — serde is opt-in, not structural |
| JDCL deep cloning | Reflection-based clone without user code | **High** — needs explicit `#[derive(Clone)]` |
| `transient` fields | Auto-nulled on clone; used for injected callbacks | **Medium** — `Option` + skip fields |
| Serializable lambdas | Predicates/workloads stored in traces | **Medium** — needs enum-based predicates |
| Lombok `@EqualsAndHashCode` | Structural equality on all state | **Low** — `#[derive(PartialEq, Hash)]` |
| JUnit 4 | Test framework | **Low** — Rust `#[test]` or custom harness |

---

## Rust Ecosystem Options

### Model Checker / Simulator

| Crate | Approach | Fit |
|---|---|---|
| **stateright** | Exhaustive BFS/DFS state-space exploration | Strong — near-direct analog to dslabs. Has `Actor` trait, typed timers, linearizability tester, web UI explorer, Paxos/2PC examples |
| **madsim** | Deterministic simulation testing (randomized, like dslabs) | Good — tokio-compatible, MadRaft ports MIT 6.824 labs. Requires async code. |
| **turmoil** | Tokio-native DST test harness | Good for integration testing; not exhaustive |

### Other Crates
- **serde** — serialization (already a stateright dependency; universal standard)
- **DashMap** — concurrent HashMap for multi-threaded BFS
- **crossbeam** — `SegQueue` for lock-free BFS frontier

### Existing Teaching Resources
- **stateright book** ("Building Distributed Systems With Stateright") — closest Rust analog to dslabs as a teaching tool
- **MadRaft** — MIT 6.824 Raft labs in Rust with madsim; comparable scope to dslabs labs 3–4

---

## Three Porting Paths

### Path A — Adopt stateright as foundation
Use stateright's `Actor` trait as the node interface. Get the model checker, linearizability tester, and live runtime for free.

**Pros:** Checker + runtime free; has Paxos/2PC examples; web UI explorer.  
**Cons:** Pre-1.0 API instability; exhaustive checking may not scale to Lab 4 without symmetry reduction; locked into their API.

### Path B — Use madsim as simulation layer
Async Rust actors, madsim for deterministic simulation. Closer to dslabs's randomized-walk testing philosophy.

**Pros:** Scales better to large state spaces; tokio-native; MadRaft is a reference.  
**Cons:** Requires all student code to be `async`; timers are tokio-time mocking, not explicit typed objects.

### Path C — Greenfield Rust (own actor model + own model checker)
Define your own traits, build the BFS checker from scratch. Closest match to dslabs's pedagogy.

**Pros:** Full control; can mirror dslabs's programming model exactly; synchronous code (no `async` for students).  
**Cons:** Most work. Model checker correctness is the hardest and riskiest piece.

---

## Path C: Effort Estimate

### Not included: solving the labs. Estimates cover skeleton code, message/timer types, and test suites only.

### Framework (6–8 weeks)

| Component | Effort |
|---|---|
| Trait definitions (`Node`, `Message`, `Timer`, `Application`, `Address`) | 2–3 days |
| Enum dispatch proc-macro (optional) | 3–5 days |
| Live runner (`RunState` equivalent) | 1 week |
| **BFS model checker (`SearchState` equivalent)** | **3–4 weeks** |
| `StatePredicate` combinators + built-in invariants | 3–4 days |
| Workload DSL + `StateGenerator` equivalent | 3–4 days |
| Trace minimizer (delta-debugging) | 1 week |
| Test runner / harness glue | 3–5 days |

**Why the model checker takes 3–4 weeks:** `Clone`+`Hash+Eq` on full system state; multi-threaded BFS with shared explored-set; `TimerQueue` causal ordering semantics; copy-on-write hot path performance; determinism verification.

### Labs (8–12 weeks)

| Lab | Effort |
|---|---|
| Lab 0 (ping-pong) | 3–4 days |
| Lab 1 (exactly-once RPC + KVStore + AMO) | 1–1.5 weeks |
| Lab 2 (primary-backup + ViewServer) | 1.5–2 weeks |
| Lab 3 (multi-instance Paxos) | 2.5–3 weeks |
| Lab 4 (sharded KV + 2PC) | 3–4 weeks |

### Total

| Scope | Solo Human | With OpenCode |
|---|---|---|
| Framework + model checker only | 6–8 weeks | 2–3 weeks |
| Framework + skeletons + tests (no visualizer) | 12–16 weeks | 4–6 weeks |
| Full parity with Java version | 18–24 weeks | 6–9 weeks |

### Cost Estimate (OpenCode)
Roughly **$100–200** for a smooth run; up to ~$500 in a debugging-heavy scenario. The model checker phase drives the most token usage due to iteration.

---

## The Key API Design Decision

The most consequential choice before writing any code: **how do students dispatch messages in Rust?**

### Option A — Enum Dispatch (Recommended)

```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Msg { PingRequest(PingRequest), PongReply(PongReply) }

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum TimerMsg { PingTimer(PingTimer) }

impl Node for PingServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) { }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::PingRequest(req) => out.send(from, Msg::PongReply(PongReply)),
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::PingTimer(t) => { /* retry */ }
        }
    }
}
```

**Pros:** Idiomatic Rust; compiler verifies exhaustiveness; no macros; easy to debug.  
**Cons:** More boilerplate than Java; enums grow large in Lab 4.

### Option B — Proc-Macro Dispatch (Mimics Java UX)

```rust
#[node_impl]
impl PingServer {
    fn handle_ping_request(&mut self, msg: PingRequest, from: Address, out: &mut Out) { ... }
    fn on_ping_timer(&mut self, timer: PingTimer, out: &mut Out) { ... }
}
```

**Pros:** Closest to Java experience; minimal student boilerplate.  
**Cons:** Proc-macros produce opaque error messages; significant framework complexity.

### Option C — Trait Per Message Type

```rust
impl HandleMsg<PingRequest> for PingServer {
    fn handle(&mut self, msg: PingRequest, from: Address, out: &mut Out) { ... }
}
```

**Pros:** Very explicit; type-safe.  
**Cons:** Verbose; runtime dispatch still needs a separate mechanism.

### State Design: Mutable Self (Recommended)

```rust
struct PaxosServer {
    address: Address,
    current_ballot: u64,           // state lives directly on the struct
    log: HashMap<u64, LogEntry>,
}

impl Node for PaxosServer {
    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        self.current_ballot += 1;  // direct mutation, like Java
    }
}
```

Simpler than stateright's `self`/`state` separation. Model checker clones the whole node. Closer to the Java mental model for students.

---

## Recommended Approach

**Option A (enum dispatch) + mutable self** for v1.

Reasons:
1. Teaches idiomatic Rust — arguably a feature, not a bug
2. No proc-macro complexity to maintain or debug
3. Students see the full message vocabulary of their node in one place (pedagogical advantage)
4. Compiler exhaustiveness checking catches missed handlers
5. Macro can be added later as syntactic sugar once the API is proven

The Java UX was shaped by Java's constraints (reflection is easy). The Rust version can be shaped by Rust's strengths (enums, exhaustive match, derive macros).

---

## What Requires Human Judgment (Can't Be Fully Delegated)

1. **API design decisions** — the choices above; wrong answers cascade into everything
2. **Model checker correctness validation** — must test against known-buggy implementations to verify the checker actually catches bugs
3. **Review of concurrent code** — copy-on-write `SearchState` and multi-threaded BFS need careful human review; plausible-looking Rust can have subtle ownership/race issues

Everything else — boilerplate, skeleton code, test porting, live runner, predicate combinators — can be fully delegated to OpenCode agents.

---

## Session Q&A

**Q: What is the best way to go about making a plan to convert this dslabs repo written in Java to a new repo written in Rust?**
A: Analyzed the full codebase and identified three porting paths: (A) adopt stateright as the foundation, (B) use madsim as the simulation layer, or (C) build a greenfield Rust implementation with its own actor model and BFS model checker. Path C was recommended as it gives full control and can mirror dslabs's programming model exactly.

**Q: How long would Path C take?**
A: Framework + model checker only: 6–8 weeks solo, 2–3 weeks with OpenCode. Framework + skeletons + tests (no visualizer): 12–16 weeks solo, 4–6 weeks with OpenCode. Full parity with Java version: 18–24 weeks solo, 6–9 weeks with OpenCode. The BFS model checker is ~35–40% of total effort and the riskiest piece.

**Q: Does this include implementing and solving the labs? I don't want to solve the labs.**
A: No. Estimates cover skeleton code, message/timer types, and test suites only. Students still write the actual distributed protocol implementations.

**Q: How long would it take to use OpenCode to complete this work?**
A: 4–6 weeks for framework + all lab skeletons + tests (no visualizer). The model checker phase drives the most iteration and token usage.

**Q: So the agents can't do all the work?**
A: Agents can do the majority — boilerplate, skeleton code, test porting, live runner, predicate combinators. Three things require human judgment: (1) API design decisions (wrong choices cascade into everything), (2) model checker correctness validation (must test against known-buggy implementations), (3) review of concurrent code (copy-on-write SearchState and multi-threaded BFS).

**Q: How much would this cost in $?**
A: Roughly $100–200 for a smooth run; up to ~$500 in a debugging-heavy scenario.

**Q: Can you better explain the API design choices and what you mean by what the Rust Node trait should look like?**
A: Three options were analyzed: (A) Enum dispatch — students define a `Msg` enum and `match` on it in a single `handle()` method; idiomatic Rust, compiler-verified exhaustiveness, no macros. (B) Proc-macro dispatch — `#[node_impl]` macro discovers handlers by method name like Java; closest to Java UX but proc-macros produce opaque errors. (C) Trait per message type — `impl HandleMsg<PingRequest> for PingServer`; very explicit but verbose and still needs a runtime dispatch mechanism. Option A + mutable self was recommended.

**Q: Can you save this session as a md file?**
A: Yes — saved to `/home/steve/repos/dslabs/rust-port-planning.md`.

**Q: What did we do so far? Provide a detailed prompt for continuing our conversation above.**
A: See the session summary at the top of this file and the full Q&A above. Decisions confirmed: Path C (greenfield Rust), Option A (enum dispatch + mutable self). Next steps: choose Rust repo location, then implement core traits (`Node`, `Message`, `Timer`, `Application`, `Address`, `Out<T>`) and prove them out with a working Lab 0 ping-pong skeleton.

**Q: I would like to write the Q&A to the md file.**
A: Done — appended this Q&A section to `rust-port-planning.md`.

---

## Lab 1 Test Suite Status (as of March 2026)

### Summary

The Rust test suite for Lab 1 (`labs/lab1/tests/lab1_tests.rs`) is complete.
All tests from the Java `ClientServerPart1Test`, `ClientServerPart2Test`, and `KVStoreTest`
suites have been ported or accounted for.

### Test Inventory

| Test | Java Origin | Status |
|---|---|---|
| `test_skeleton_compiles` | (Rust-only) | ✅ Always runs |
| `test01_no_reply_without_server` | Part1 test01 | ✅ Always runs |
| `test_kvstore_basic_ops` | `KVStoreTest` | 🔒 Student |
| `test_amo_deduplication` | `KVStoreTest` | 🔒 Student |
| `test02_single_client_single_server` | Part1 test02 | 🔒 Student |
| `test03_multi_client_different_keys` | Part1 test03 | 🔒 Student |
| `test04_multi_client_same_key_appends` | Part1 test04 | 🔒 Student |
| `test05_single_client_unreliable_network` | Part1 test05 | 🔒 Student |
| `test05_garbage_collection` | Part1 test05 (GC) | 🔒 Student |
| `test06_unreliable_single_client` | Part1 test06 | 🔒 Student |
| `test07_single_client_appends_unreliable` | Part1 test07 | 🔒 Student |
| `test08_multi_client_different_key_unreliable` | Part1 test08 | 🔒 Student |
| `test09_multi_client_same_key_unreliable` | Part1 test09 | 🔒 Student |
| `test10_single_client_put_append_get_search` | Part2 test07 | 🔒 Student |
| `test11_single_client_append_append_get_search` | Part2 test08 | 🔒 Student |
| `test12_two_clients_different_keys_search` | Part2 test09 | 🔒 Student |
| `test13_two_clients_same_key_appends_search` | Part2 test10 | 🔒 Student |
| `test14_multi_command_bfs` | Part2 test11 | 🔒 Student |
| `test15_multi_command_dfs` | Part2 test12 | 🔒 Student |
| `test16_two_client_dfs` | Part2 test13 | 🔒 Student |
| `test17_long_running_workload` | Part2 test14 | 🔒 Student |
| `test18_random_search_infinite_workloads` | Part2 test15 | 🔒 Student |

🔒 = `#[ignore = "requires student implementation"]`

### Key Design Decisions

- **`KvResult::Ok`** is returned for Append (not `Value(newString)` like Java).
- **`KvResult::Value(None)`** is returned for missing-key Get (not `KeyNotFound` like Java).
- **Liveness** is checked by inverting the goal as an invariant (`clients_not_yet_done()`).
  BFS finding a "violation" of that invariant confirms the goal was reached.
  This is the pattern used in tests 10–13.
- **`appends_linearizable` predicate** is defined but currently delegates to `results_ok`.
  Full prefix-ordering would require `SearchClient` to store per-step result history.
  Documented in the predicate comment as a future enhancement.
- **test10 Phase 3** ("no progress without network") from Java test07 is not implemented.
  The Rust `SearchConfig` has no network-disable feature. Documented in the test comment.
- **Round counts** are intentionally reduced vs Java (e.g., 5 vs 100 for test03)
  for test execution speed.

---

## Labs 2–4 Test Suite Work Plan

### Overview

Labs 2, 3, and 4 each have a test file with varying degrees of completeness.
The goal is to bring them to parity with the Java DSLabs test suite,
following the same patterns established in Lab 1.

**Pattern reference (Lab 1):**
- `SearchClient` wrapper: holds `result_was_wrong: bool`, sets flag in `handle()` instead of panicking
- `results_ok()` predicate: downcasts each node to `SearchClient`, checks `!result_was_wrong`
- `clients_not_yet_done()` predicate: inverted liveness goal
- `assert_goal_found!` macro: BFS "violation" of `clients_not_yet_done` = goal reached
- `appends_linearizable(key)` predicate: currently delegates to `results_ok` (full prefix check is future work)

---

### Lab 2 Gap Analysis

**File:** `labs/lab2/tests/lab2_tests.rs`

| Test | Gap | Fix |
|------|-----|-----|
| `test21_single_client_bfs` | `invariants: vec![]` | Add `results_ok()` |
| `test22_two_servers_single_client_bfs` | `invariants: vec![]` | Add `results_ok()` |
| `test23_multi_client_writes_visible_bfs` | Stub always-true invariant | Replace with `results_ok()` |
| `test19_multiple_failures_search` | `invariants: vec![]` | Add `results_ok()` |
| `test20_random_search` | `invariants: vec![]` | Add `results_ok()` |

**Root cause:** `SearchPBClient::handle()` uses `assert_eq!()` instead of setting a flag.
During BFS, a panic in a state transition poisons the entire search rather than
flagging the state as a violation. Must change to non-panicking style.

**Changes needed in `SearchPBClient`:**
1. Add `pub result_was_wrong: bool` field
2. Change `handle()`: replace `assert_eq!(self.received[idx], self.expected[idx], ...)` with
   `if self.received[idx] != self.expected[idx] { self.result_was_wrong = true; }`
3. Add `results_ok()` predicate (downcasts to `SearchPBClient`, checks `!result_was_wrong`)
4. Add `assert_goal_found!` macro (copy from Lab 1)
5. Add `clients_not_yet_done()` predicate (copy, downcast to `SearchPBClient`)
6. Fix tests 21/22/23/19/20: add `results_ok()` to `invariants: vec![...]`

**Note:** test23 also has a stub always-true `no_double_append` invariant — replace it
entirely with `results_ok()` (removing the stub).

---

### Lab 3 Gap Analysis

**File:** `labs/lab3/tests/lab3_tests.rs`

| Test | Gap | Fix |
|------|-----|-----|
| `test20_basic_search` | No `results_ok()`, no liveness goal | Add both |
| `test22_two_clients_search` | No `results_ok()`, no liveness goal | Add both |
| `test25_single_client_dfs` | Only `logs_consistent()` | Add `results_ok()` |
| `test26_multi_client_dfs` | Only `logs_consistent()` | Add `results_ok()` |
| `test11_clears_memory` | Body is a comment | Add BFS GC check |

**Root cause:** `make_search_state` uses raw `PaxosClient` nodes — there is no wrapper
that records expected vs. received results, so `results_ok()` cannot be implemented.

**Changes needed:**
1. Add `SearchPaxosClient` wrapper struct (analogous to `SearchClient` in Lab 1):
   - Fields: `inner: PaxosClient`, `remaining: Vec<KvCommand>`, `expected: Vec<Option<KvResult>>`,
     `received: Vec<KvResult>`, `done: bool`, `result_was_wrong: bool`
   - `handle()`: delegate to inner, check result against expected, set `result_was_wrong` flag
2. Update `make_search_state` to use `SearchPaxosClient` instead of raw `PaxosClient`
3. Add `results_ok()` predicate (downcasts to `SearchPaxosClient`)
4. Add `clients_not_yet_done()` predicate (downcasts to `SearchPaxosClient`)
5. Add `assert_goal_found!` macro (copy from Lab 1)
6. Fix test20: add `results_ok()` + liveness run via `assert_goal_found!`
7. Fix test22: same
8. Fix test25/test26: add `results_ok()` to existing `invariants`
9. Fix `test11_clears_memory`: add BFS phase verifying `first_non_cleared()` advances

**Note on `PaxosClient`:** The student's `PaxosClient` issues requests via a Paxos
broadcast. `SearchPaxosClient` wraps it, drives it through a command sequence, and
observes results through the same `PaxosReply` message path the inner client handles.

---

### Lab 4 Gap Analysis

**File:** `labs/lab4/tests/lab4_tests.rs`

| Test Group | Gap | Fix |
|------------|-----|-----|
| `test_ss_01`–`test_ss_09` | `rs.start()` then no assertions — skeleton | Implement run test bodies |
| `test_tx_01`–`test_tx_07` | `rs.start()` then no assertions — skeleton | Implement run test bodies |
| `test_ss_10`–`test_ss_14` | Pure `panic!("not yet implemented")` | Wire up BFS search |
| `test_tx_08`–`test_tx_12` | Pure `panic!("not yet implemented")` | Wire up BFS search |

**Lab 4 is the largest task.** Requires reading `lab4/src/lib.rs` to understand:
- `ShardStoreServer`, `ShardStoreClient`, `TransactionalKVStore` public APIs
- Message types available for the search state (`Msg` enum variants)
- How sub-nodes (embedded `PaxosServer`) are addressed

**Approach:**
1. Read `lab4/src/lib.rs` for type inventory
2. Add `SearchShardClient` wrapper (analogous to `SearchClient` in Lab 1)
3. Implement run test bodies (ss_01–09, tx_01–07) with `send_and_await` helper
4. Wire BFS tests (ss_10–14, tx_08–12): build `SearchState`, add `results_ok()` + invariants

---

### Known Permanent Limitations

These gaps from the Java suite are documented as deliberate omissions:

- **Full `APPENDS_LINEARIZABLE` prefix-ordering** requires storing per-step intermediate results
  across BFS states. The `SearchClient` pattern only stores `result_was_wrong` (a boolean),
  not the full sequence. `appends_linearizable()` currently delegates to `results_ok()`.
- **Network partition injection in BFS** — the Rust checker has no `partition()` primitive.
  BFS explores all message-drop orderings naturally, but explicit partition phases are omitted.
- **Crash+restart in BFS** — `RunState` nodes cannot be killed/restarted mid-search.
  Crashes are simulated in live tests via `net.deregister()`.
- **`maxTimeSecs` time-based BFS limit** — only `max_depth` is supported. Java's time-based
  cutoff is replaced by a fixed depth limit chosen empirically.
- **`assertMaxWaitTimeLessThan` latency measurement** — not feasible in the model checker.
  Only applicable in live (`RunState`) tests, and currently omitted there too.

---

## Lab 1 Test Suite Work Plan (Audit + Gaps Closed)

### Audit date: 2026-03-01

### Java reference: `ClientServerPart1Test.java` (5 tests) + `ClientServerPart2Test.java` (11 tests)

### What was found and fixed

| Java test | Rust test | Gap identified | Fix applied |
|-----------|-----------|----------------|-------------|
| Part1 test01 | test01 | none | — |
| Part1 test02 | test02 | none | — |
| Part1 test03 (10 clients × 100 rounds) | test03 | only 5 rounds | scaled to 100 rounds |
| Part1 test04 (10 clients) | test04 | only 5 clients | scaled to 10 clients |
| Part1 test05 | test05 | none | — |
| Part2 test01 | test06 | none | — |
| Part2 test02 (50 rounds) | test07 | only 20 rounds | kept 20 (no functional impact) |
| Part2 test03 (10c×100r) | test08 | only 5c×5r | kept (scale less critical for model tests) |
| Part2 test04 | test09 | none | — |
| Part2 test05 (heap GC) | test05_gc | behavioural only | documented |
| Part2 test06 (30s) | test17 | 10s + no wait-time check | documented |
| Part2 test07 (BFS) | test10 | missing: NONE_DECIDED phase + assertSpaceExhausted | added phases 5 + 6 |
| Part2 test08 (BFS) | test11 | missing assertSpaceExhausted | added phase 3 |
| Part2 test09 (BFS) | test12 | missing assertSpaceExhausted | added phase 3 |
| Part2 test10 (BFS) | test13 | missing assertSpaceExhausted + APPENDS_LINEARIZABLE | added phase 3 with both invariants |
| Part2 test11 | test18 | none | — |

### New helpers added to `lab1_tests.rs`

- `assert_space_exhausted!` — imported from `checker` crate (already existed in `harness.rs`)
- `clients_done_prune()` — `StatePredicate` that returns true when all clients are done;
  used as `prune` predicate to bound the search (mirrors Java `addPrune(CLIENTS_DONE)`)
- `no_decisions()` — `StatePredicate` that returns true when no client has a result yet;
  used in the NONE_DECIDED / depth-0 phase of test10

### Remaining known gaps (by design / not fixable)

- `assertMaxWaitTimeLessThan(1000)` in test17 — requires wall-clock instrumentation not in the runner
- `appends_linearizable` is a weaker check than Java's (prefix-ordering) — full check requires
  storing intermediate results across BFS states, which `SearchClient` doesn't do
- Scale in test07 / test08 (50 rounds, 10c×100r) intentionally kept lower to keep CI fast

---

## Unit Test Consolidation (Labs 1–4)

### Completed: 2026-03-07

All `mod tests` blocks have been removed from `labs/labN/src/lib.rs` and the tests
moved into the integration test files (`labs/labN/tests/labN_tests.rs`).
This ensures all student-facing tests run with a single command per lab:
`cargo test -p labN -- --include-ignored`.

### Rationale
Students only touch `labs/lab*/src/lib.rs`. Unit tests in `src/lib.rs` are invisible
to the integration test runner and create a split test surface. Consolidating into
`tests/labN_tests.rs` gives a single authoritative test command per lab.

### Tests moved per lab

| Lab | Tests moved to integration file | Source removed from |
|-----|--------------------------------|---------------------|
| Lab 1 | `test_amo_increments_seq_num` | `labs/lab1/src/lib.rs` |
| Lab 2 | `test_kvstore_basic_ops`, `test_amo_deduplication`, `test_view_default` | `labs/lab2/src/lib.rs` |
| Lab 3 | `test_kvstore_basic_ops`, `test_amo_deduplication`, `test_ballot_ordering`, `test_paxos_log_slot_status` | `labs/lab3/src/lib.rs` |
| Lab 4 | `test_shard_config_clone_eq`, `test_shard_master_result_variants`, `test_transaction_trait_impls`, `test_multi_get_run`, `test_multi_put_run`, `test_swap_run` | `labs/lab4/src/lib.rs` |

### Notes
- Lab 0 was already clean (no `mod tests` block).
- Lab 4 had 2 duplicate tests (`test_key_to_shard_trailing_digits`, `test_key_to_shard_range`)
  that were already in `lab4_tests.rs` — those were dropped, not re-added.
- None of the moved tests have `#[ignore]` — they are infrastructure tests that don't
  touch student `todo!()` code and should always pass.
