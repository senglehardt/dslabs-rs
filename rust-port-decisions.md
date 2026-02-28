# DSLabs Java → Rust Port: Design Decisions

---

## The Full Picture: All Choices You Need to Make

---

### Choice 1: Which Path?

**Path A — Use `stateright`**

stateright is a real Rust framework with its own `Actor` trait, a built-in BFS model checker, linearizability tester, and a web UI for trace exploration. It's genuinely close to dslabs conceptually.

The problem: its `Actor` trait separates *behavior* from *state*:
```rust
impl Actor for PingServer {
    type Msg = Msg;
    type State = PingServerState;  // separate struct
    fn on_msg(&self, id, state: &mut PingServerState, src, msg, o) { ... }
}
```
Students have to think about what's "config" vs "state" — a distinction that doesn't exist in the Java version where fields *are* the state. Also pre-1.0, so API can change under you.

**Path B — Use `madsim`**

madsim gives you deterministic simulation testing over async Rust. It works like tokio but with a fake clock and network. MadRaft already ports MIT 6.824 Raft using it.

The problem: all student code must be `async`. Timers become `tokio::time::sleep().await` instead of explicit typed timer objects. This changes the *programming model* fundamentally — students are writing async coroutines, not state machines. That undermines the core pedagogical goal: mirroring the mathematical model (state machines with explicit message/timer events).

**Path C — Greenfield Rust (own traits + own model checker)**

You define the traits, you build the BFS checker. Most work, but complete control.

**Verdict**: Path C is the only one that preserves dslabs's actual pedagogical mission. Paths A and B both require compromising the programming model.

---

### Choice 2: How do students dispatch messages?

This is the single most consequential design decision. Here's what Java actually does under the hood:

```java
// Node.java — runtime reflection, cached per class:
String handlerName = "handle" + message.getClass().getSimpleName();
// finds handlePingRequest(PingRequest msg, Address sender) on the subclass
method.invoke(node, message, sender);
```

There is no interface contract. Students write methods that match a naming convention and the framework finds them at runtime.

**Option A — Enum Dispatch (Recommended)**

```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum Msg { Ping(Ping), Pong(Pong) }

impl Node for PingServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn handle(&mut self, msg: Msg, from: Address, ctx: &mut Ctx<Self>) {
        match msg {
            Msg::Ping(p) => ctx.send(from, Msg::Pong(Pong)),
            Msg::Pong(_) => {}
        }
    }
    fn on_timer(&mut self, t: TimerMsg, ctx: &mut Ctx<Self>) { ... }
}
```

Pros: idiomatic Rust, compiler-enforced exhaustiveness, no macros, clear message vocabulary in one place.  
Cons: students write an enum and a `match`. More boilerplate than Java. Lab 4 enums get large (~10 variants).

**Option B — Proc-Macro Dispatch**

```rust
#[node_impl]
impl PingServer {
    fn handle_ping(&mut self, msg: Ping, from: Address, ctx: &mut Ctx) { ... }
    fn on_ping_timer(&mut self, t: PingTimer, ctx: &mut Ctx) { ... }
}
```

The macro generates the enum and match. Closest to Java UX — students just write handler methods.

Pros: zero-boilerplate for students, directly mirrors Java conventions.  
Cons: proc-macro errors are notoriously confusing for beginners. When a student makes a type error inside a handler, the error message points at macro-generated code they never wrote. Hard to maintain.

**Option C — Trait Per Message**

```rust
impl HandleMsg<Ping> for PingServer {
    fn handle(&mut self, msg: Ping, from: Address, ctx: &mut Ctx) { ... }
}
```

Pros: very explicit, type-system-enforced.  
Cons: verbose, and you still need a runtime mechanism to dispatch through a `dyn Node` — you end up needing a registry or enum anyway.

**Verdict**: **Option A** for a first version. The enum is actually a pedagogical *feature* — students see their entire message vocabulary in one place. The macro can be added later as syntactic sugar once the API is stable.

---

### Choice 3: Where does node state live?

**Option A — State in `self` (Recommended)**
```rust
struct PaxosServer {
    address: Address,
    ballot: u64,
    log: HashMap<u64, LogEntry>,
    // state lives directly on the struct, like Java
}

impl Node for PaxosServer {
    fn handle(&mut self, msg: Msg, from: Address, ctx: &mut Ctx<Self>) {
        self.ballot += 1;  // direct mutation — identical mental model to Java
    }
}
```
The model checker clones the whole node struct. Simple. Matches the Java mental model exactly.

**Option B — State separated from behavior (stateright-style)**
```rust
struct PaxosServer { address: Address }  // just config
struct PaxosServerState { ballot: u64, log: HashMap<u64, LogEntry> }

impl Node for PaxosServer {
    type State = PaxosServerState;
    fn handle(&self, state: &mut PaxosServerState, msg: Msg, ...) { ... }
}
```
The model checker only clones `State`, not `PaxosServer`. Marginally more efficient.

Cons: students must decide what's "config" vs "state." This distinction doesn't exist in the Java version and adds cognitive overhead with no algorithmic benefit.

**Verdict**: **State in `self`**. Simpler, closer to Java, the performance difference is negligible for a teaching framework.

---

### Choice 4: How does the model checker clone state?

This is the hardest technical choice. Here's what Java does:

```java
// Per step: shallow-copy all node maps, then deep-clone exactly ONE node
servers.put(addressToClone, Cloning.clone(servers.get(addressToClone)));
// Cloning.clone() = jdcl reflection clone, fallback to Java serialization
// transient fields are automatically nulled (the injected send/timer callbacks)
```

Only the one node that will *receive* the event is deep-cloned. All others are shared across parent and child states. This is copy-on-write at node granularity.

In Rust, there's no reflection cloning. Your options:

**Option A — `Clone` on everything, clone whole state per step**
```rust
// SearchState derives Clone — every node, message, timer derives Clone too
let mut next = current.clone();  // clone everything
next.nodes.get_mut(&addr).unwrap().handle(msg, from, &mut ctx);
```
Simple. Requires `#[derive(Clone)]` on all user types. Slightly over-clones (clones nodes that won't change), but for a teaching framework this is fine — the state spaces are small enough.

**Option B — `Arc<Node>` with clone-on-write**
```rust
// nodes: HashMap<Address, Arc<dyn Node>>
// On step: clone the Arc (cheap), then clone the node only when mutating
let mut next_nodes = current.nodes.clone();  // clones Arcs, not nodes
let node = Arc::make_mut(next_nodes.get_mut(&addr).unwrap());  // COW: clones node only if shared
node.handle(msg, from, &mut ctx);
```
Matches Java's behavior exactly — only the targeted node is deep-cloned. Requires `Arc<dyn Node>` which needs `dyn Node: Clone`, which requires a workaround (a `clone_box()` method on the trait).

**Option C — `serde` round-trip for cloning**
Serialize to bytes, deserialize a fresh copy. Matches Java's fallback exactly. Works correctly (serde skips `#[serde(skip)]` fields just like Java's `transient`). Slow, but only matters at the model checker level, not in the hot path per se for a teaching framework.

**Verdict**: **Option A (full `Clone`)** for the first version. The simplicity is worth it — the state spaces in a teaching framework are small enough that over-cloning doesn't matter. Add COW optimization later if needed. The `#[derive(Clone)]` requirement on all user types is actually *less* surprising than Java's `Serializable` requirement.

---

### Choice 5: How does `send`/`set` work inside a handler?

In Java, `send()` and `set()` are protected methods on `Node` that call injected lambdas. The lambdas are `transient` — they're nulled when the node is cloned for model checking, then re-injected via `config()`.

In Rust, `&mut self` in a handler can't also hold a reference to an output channel (borrow conflict). The standard solution is a context object:

```rust
// Passed into every handler as a mutable reference
struct Ctx<'a> {
    sender: &'a mut Vec<MessageEnvelope>,
    timers: &'a mut Vec<TimerEnvelope>,
}

impl Ctx<'_> {
    pub fn send(&mut self, to: Address, msg: impl Into<Msg>) { ... }
    pub fn set_timer(&mut self, timer: impl Into<Timer>, min_ms: u32, max_ms: u32) { ... }
}
```

The `Ctx` is *not* stored on the node — it's passed in per-handler-call by the runtime and model checker. This cleanly replaces Java's `transient` callback problem: there's nothing to null because it was never stored.

**This is the cleanest Rust solution and has no real downside.**

---

### Summary: Recommended Choices

| Decision | Recommendation | Why |
|---|---|---|
| Path | **C — Greenfield Rust** | Only path that preserves the state-machine pedagogy |
| Message dispatch | **Enum + single `handle()` method** | Idiomatic, compiler-enforced, debuggable |
| State location | **State in `self`** | Matches Java mental model, simpler |
| Model checker cloning | **`#[derive(Clone)]` + full clone per step** | Simple; COW is premature optimization |
| Output/send mechanism | **`Ctx` object passed into handlers** | Clean Rust; eliminates `transient` problem entirely |
| Dispatch boilerplate | **Macro added later as sugar** | Prove the API first, then add ergonomics |

The only decision you need to make before any code is written is the dispatch choice (enum vs macro) — and the recommendation is to start with enum since you can always add a macro later, but you can't easily change the underlying API once labs are ported.

---

## Paths vs Options: Clearing Up the Naming

The planning session used "Path" and "Option" to mean two different things:

- **Paths A/B/C** = *what existing infrastructure do you build on top of?*
- **Options A/B/C** = *how do students dispatch messages?* (a sub-decision within Path C)

These are two separate axes. "Option C (trait per message)" has nothing to do with "Path C (greenfield)." The naming collision is unfortunate.

### Paths: The Foundation Question

**Path A — Adopt stateright**  
You use an existing Rust crate as your framework. You are *not* building a framework. You are building *on* a framework.

**Path B — Use madsim**  
You use `madsim` as your simulation/test layer. Student code is written as async Rust (tokio). Again, you're building *on* existing infrastructure.

**Path C — Greenfield Rust**  
You build everything from scratch: your own `Node` trait, `Address` type, live runner, BFS model checker, `StatePredicate`, `StateGenerator`, test harness. No dependency on stateright or madsim for the core. You own the full stack.

### Why Path C Is the Recommendation

The fundamental issue with Paths A and B is that they require changing the *programming model* students use:

| | Java dslabs | Path A (stateright) | Path B (madsim) |
|---|---|---|---|
| Student writes | Synchronous state machine | Synchronous, but `self`/`state` split | Async/await coroutines |
| Timers | Explicit typed objects | Explicit typed objects | `tokio::time::sleep().await` |
| State lives on | `self` (fields on the node) | Separate `State` struct | Wherever async tasks put it |
| Mental model | I/O automaton (math matches code) | Close, but split | Coroutine, not automaton |

Path C is the only one where you control those choices and can make them match the Java version's pedagogy exactly.

---

## Enum Dispatch: A Deep Explanation

### The Problem Being Solved

In Java, a node can receive many different message types. The framework needs to call the right handler for each one. Java solves this with reflection — it looks up a method named `"handle" + message.getClass().getSimpleName()` at runtime:

```java
// Framework does this internally:
method = node.getClass().getMethod("handlePing", Ping.class, Address.class);
method.invoke(node, msg, sender);
```

Students just write methods with magic names and it works. There's no interface contract — the framework finds them dynamically.

Rust has no runtime reflection. So you need a different mechanism. **Enum dispatch is the idiomatic Rust solution.**

### What an Enum Dispatch Actually Is

The core idea: instead of the framework discovering handlers dynamically, the *student* declares upfront "these are all the message types my node can receive" by putting them in an enum. Then a single `handle()` method receives that enum and branches on it.

**Step 1 — Student defines their message types (plain structs)**

```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Ping {
    seq: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct Pong {
    seq: u64,
}
```

These are just data. Nothing special about them yet.

**Step 2 — Student wraps them in an enum**

```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
enum PingServerMsg {
    Ping(Ping),
    Pong(Pong),
}
```

This enum is the *complete vocabulary* of messages this node can ever send or receive. The compiler knows all the cases at compile time.

**Step 3 — Student implements the `Node` trait**

```rust
impl Node for PingServer {
    type Msg = PingServerMsg;    // ← tells the framework which enum this node uses
    type Timer = PingServerTimer;

    fn init(&mut self, ctx: &mut Ctx<Self>) {
        // called once at startup
    }

    fn handle(&mut self, msg: PingServerMsg, from: Address, ctx: &mut Ctx<Self>) {
        match msg {
            PingServerMsg::Ping(ping) => {
                ctx.send(from, PingServerMsg::Pong(Pong { seq: ping.seq }));
            }
            PingServerMsg::Pong(_) => {
                // PingServer doesn't expect Pongs, ignore
            }
        }
    }

    fn on_timer(&mut self, timer: PingServerTimer, ctx: &mut Ctx<Self>) {
        match timer {
            PingServerTimer::RetryTimer(t) => {
                // retry logic
            }
        }
    }
}
```

That's it. The `match` *is* the dispatch. The compiler verifies every variant is handled.

### What the Framework's `Node` Trait Looks Like

```rust
trait Node: Clone {
    type Msg: Clone + Debug + PartialEq + Eq + Hash;
    type Timer: Clone + Debug + PartialEq + Eq + Hash;

    fn init(&mut self, ctx: &mut Ctx<Self>);
    fn handle(&mut self, msg: Self::Msg, from: Address, ctx: &mut Ctx<Self>);
    fn on_timer(&mut self, timer: Self::Timer, ctx: &mut Ctx<Self>);
}
```

The `type Msg` associated type is how the framework knows what message type this node uses. The framework never needs to reflect on it — students pass the right type in.

### How Messages Flow End-to-End

Here's the full picture of what happens when a message is sent and received:

```
PingClient sends:
  ctx.send(server_addr, PingServerMsg::Ping(Ping { seq: 1 }))
       │
       ▼
Framework wraps it:
  MessageEnvelope { from: client, to: server, msg: PingServerMsg::Ping(...) }
  (stored in network set / channel)
       │
       ▼
Framework delivers it to PingServer:
  server.handle(PingServerMsg::Ping(Ping { seq: 1 }), client_addr, &mut ctx)
       │
       ▼
Student's match arm fires:
  PingServerMsg::Ping(ping) => { ctx.send(from, PingServerMsg::Pong(...)) }
```

No reflection. No string lookups. No runtime dispatch table. The compiler resolves every type at compile time.

### Contrast With Java

| | Java | Rust (Option A) |
|---|---|---|
| How framework finds the handler | Runtime reflection, string matching | Compiler resolves `handle()` statically |
| Student declares message types | Just write a class | Declare in an enum |
| Dispatch mechanism | `method.invoke(node, msg, sender)` | `match msg { ... }` |
| Missed handler | Silent (no method found = no-op or exception at runtime) | Compile error (non-exhaustive match) |
| Type safety | Lost through reflection | Preserved end-to-end |
| Boilerplate | Zero (just name the method right) | Define enum + write match |

### The One Boilerplate Cost

In Lab 4, a node like `ShardStoreServer` receives messages from clients, other shard servers, Paxos nodes, and the transaction coordinator. The enum grows:

```rust
enum ShardStoreMsg {
    ClientRequest(ClientRequest),
    ClientReply(ClientReply),
    ShardMove(ShardMove),
    ShardMoveAck(ShardMoveAck),
    PaxosPropose(PaxosPropose),
    PaxosPrepare(PaxosPrepare),
    PaxosPromise(PaxosPromise),
    PaxosAccept(PaxosAccept),
    PaxosAccepted(PaxosAccepted),
    TwoPhaseCommit(TwoPhaseCommit),
    // ...
}
```

And the match in `handle()` gets long. This is the main con of Option A — it's verbose for complex nodes. This is exactly why Option B (proc-macro) is tempting: the macro hides the enum and the match, letting students just write individual `handle_client_request()` methods like in Java. But the macro is complexity you have to build and maintain, and its error messages are opaque to students.

The recommended approach is: start with the enum, and if the boilerplate becomes genuinely painful after you've ported the first two labs, *then* add the macro as sugar on top. By then you'll know the exact API shape the macro needs to generate.
