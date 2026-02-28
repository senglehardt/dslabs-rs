# BFS Model Checking: How dslabs Works and How stateright Compares

---

## What is BFS and Why Does dslabs Use It?

### The Core Problem

When you write a distributed system, bugs often only appear in specific orderings of events. For example:

- Node A sends message M1
- Node B sends message M2
- If M2 arrives before M1 → system works fine
- If M1 arrives before M2 → deadlock

A normal test runs one specific ordering. It might never hit the bad case. **Model checking solves this by running *every possible ordering*.**

---

## The Mental Model: A State Graph

Think of your distributed system as a graph where:

- Each **node in the graph** = a snapshot of the entire system at one moment (all node internals + all in-flight messages + all pending timers)
- Each **edge** = one event happening (one message delivered, or one timer fired)
- From any state, there are multiple possible *next* states — one per pending event

```
                    [deliver M1]
         ┌──────────────────────────► State B
         │
State A ─┤
         │
         └──────────────────────────► State C
                    [deliver M2]
```

From State A, two things could happen. Each produces a different state. Each of *those* states has multiple successors. The graph grows exponentially.

**BFS (Breadth-First Search) is the algorithm that systematically visits every node in this graph**, level by level, checking at each state whether any invariant is violated.

---

## How dslabs's BFS Works — Step by Step

### What a "State" Contains

```java
SearchState = {
    all nodes (their internal fields),
    Set<MessageEnvelope> network,    // every in-flight message
    Map<Address, TimerQueue> timers  // every pending timer per node
}
```

This is a complete snapshot of the world. Two states are equal if all three components match.

### What "Events" Are Available

From any state, the checker enumerates everything that *could* happen next:

```java
// SearchState.java — events() method
Collection<Event> events(SearchSettings settings) {
    List<Event> events = new LinkedList<>();

    // Every message currently in the network:
    for (MessageEnvelope message : network) {
        if (hasNode(message.to()) && settings.shouldDeliver(message)) {
            events.add(new Event(message));
        }
    }

    // Every timer that is currently deliverable:
    for (Address address : addresses()) {
        for (TimerEnvelope timer : timers.get(address).deliverable()) {
            events.add(new Event(timer));
        }
    }

    return events;
}
```

If there are 3 messages and 2 timers pending, there are 5 possible next states.

### How a Successor State Is Produced

For each event, the checker creates a new state:

```java
// SearchState.java — stepMessage()
SearchState stepMessage(MessageEnvelope message, ...) {
    // 1. Shallow-copy the whole world (cheap — just copy the maps)
    // 2. Deep-clone ONLY the one node that will receive the message
    SearchState ns = new SearchState(this, message.to().rootAddress(), event);

    // 3. Clone the message itself
    Message nm = Cloning.clone(message.message());

    // 4. Deliver it — the node's handler runs, possibly sending new messages/timers
    ns.node(toAddress).handleMessage(nm, message.from(), message.to());

    // NOTE: message is NOT removed from ns.network
    // (models at-least-once delivery — same message can be delivered again)
    return ns;
}
```

The critical optimization: only the *targeted* node is deep-cloned. All other nodes are shared references between the parent and child state. This is copy-on-write at node granularity.

### The BFS Loop

```java
// Search.java — the core loop
Queue<SearchState> queue = new ConcurrentLinkedQueue<>();  // frontier (FIFO)
Set<...> discovered = new ConcurrentHashMap().keySet();    // visited set

// Seed with initial state
queue.add(initialState);
discovered.add(initialState.wrapped());

// Loop
void exploreNode(SearchState node) {
    for (Event event : node.events(settings)) {
        SearchState successor = node.stepEvent(event, settings);

        // DEDUP: if we've seen this exact state before, skip it
        if (!discovered.add(successor.wrapped())) {
            continue;
        }

        // CHECK: does this state violate any invariant?
        checkState(successor);

        // ENQUEUE: add to frontier for future expansion
        queue.add(successor);
    }
}
```

Visually:

```
Level 0:  [S0]
           │
           ├─[deliver M1]──► S1 ─┐
           ├─[deliver M2]──► S2 ─┤  Level 1: all explored before Level 2
           └─[fire T1]────► S3 ─┘
                                  │
                    ┌─────────────┼──────────────┐
                    ▼             ▼              ▼
                   S4            S5             S6 ...   Level 2
```

The dedup set (`discovered`) is the key to termination — if the system ever loops back to a state it's already seen, it stops. Without dedup, BFS would run forever.

### Why Messages Are Never Removed

```java
// stepMessage — notice: NO line removing the message from ns.network
ns.node(toAddress).handleMessage(nm, message.from(), message.to());
return ns;  // message still in ns.network
```

This models **at-least-once delivery**: on a real network, messages can be duplicated. The model checker considers "what if this message gets delivered again?" as a valid future event. This catches bugs in implementations that assume a message arrives exactly once.

Timers, by contrast, *are* removed when fired — you can only fire a timer once per time it was set.

### The Timer Ordering Rule

Not all timers can fire at any time. dslabs enforces one ordering constraint: if you set timer T1 then timer T2, and T2's *minimum* delay is greater than or equal to T1's *maximum* delay, then T1 must fire before T2.

```
T1: min=100ms, max=200ms  |---100--200---|
T2: min=300ms, max=400ms                   |---300--400---|
                                       ^^^
                               T2.min >= T1.max → T1 must fire first
```

The `TimerQueue.deliverable()` method enforces this when enumerating events:

```java
// TimerQueue.java — deliverable() iterator
Iterable<TimerEnvelope> deliverable() {
    // Tracks the minimum max-time seen so far as we scan insertion order.
    // A timer t2 is NOT deliverable if t2.minTime >= (min maxTime of any earlier timer).
    Integer minMaxTime = null;

    // Skip timers whose minTimerLength >= minMaxTime (they must wait for earlier ones)
    while (i < timers.size() && minMaxTime != null
           && timers.get(i).minTimerLengthMillis() >= minMaxTime) { i++; }
}
```

---

## How Dedup Works

Two states are considered equal if:
- All node internal fields are equal (their structs match)
- The network sets are equal (same messages in flight)
- The timer queues are equal (same pending timers)

This uses structural equality on every field of every node — which is why dslabs requires Lombok `@EqualsAndHashCode` on everything, and why the Rust port requires `#[derive(PartialEq, Eq, Hash)]` on all user types.

The dedup set stores a *hash* of each state (wrapped in `SearchEquivalenceWrappedSearchState`). On each new successor, it checks: "have we seen a state with this exact hash before?" If yes, skip it.

```java
// Search.java — dedup gate (the single most important line in the BFS loop)
if (!discovered.add(successor.wrapped())) {
    continue;  // already seen this exact system state — don't explore it again
}
```

The `wrapped()` call uses a custom `equals`/`hashCode` that compares:
1. All node internals (via Lombok structural equality)
2. The full network set (live + dropped messages)
3. All timer queues
4. Any thrown exception (terminal error states)

---

## The Full BFS Picture

```
initSearch:
  queue    = [S0]
  discovered = {S0}

exploreNode(S0):
  events(S0) = [deliver M1, deliver M2, fire T1]

  step(S0, deliver M1) → S1
    discovered.add(S1) → true (new) → checkState(S1) → queue.add(S1)

  step(S0, deliver M2) → S2
    discovered.add(S2) → true (new) → checkState(S2) → queue.add(S2)

  step(S0, fire T1) → S3
    discovered.add(S3) → true (new) → checkState(S3) → queue.add(S3)

exploreNode(S1):
  step(S1, deliver M1) → S4   (M1 again — at-least-once)
  step(S1, deliver M2) → S5
  ...

  step(S1, deliver M2) → S2?  (same state as before!)
    discovered.add(S2) → false (already seen) → SKIP

... and so on until queue is empty
```

Each `SearchState` also stores a pointer to its parent state and the event that produced it. This means when an invariant violation is found at some state Sk, the full trace back to S0 is always recoverable for error reporting — at zero extra cost during search.

---

## How stateright Does the Same Thing

stateright's model checker is structurally identical in concept, but implemented differently in Rust.

### The `Model` Trait (stateright's equivalent of dslabs's search engine)

```rust
pub trait Model: Sized {
    type State;   // full system snapshot
    type Action;  // what event caused the transition

    fn init_states(&self) -> Vec<Self::State>;
    fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>);
    fn next_state(&self, last_state: &Self::State, action: Self::Action) -> Option<Self::State>;
    fn properties(&self) -> Vec<Property<Self>>;
}
```

Compare to dslabs:
- `actions()` = dslabs's `events()` — enumerate what can happen next
- `next_state()` = dslabs's `stepEvent()` — produce one successor state
- `properties()` = dslabs's `StatePredicate` invariants

### stateright's BFS Loop

```rust
// bfs.rs — core check_block loop
loop {
    let (state, state_fp, ebits, depth, path) = pending.pop_back();

    // Generate successors
    model.actions(&state, &mut actions);
    for action in actions.drain(..) {
        let next_state = model.next_state(&state, action)?;

        // DEDUP: fingerprint-based (hash of state, stored in DashMap)
        let next_fp = fingerprint(&next_state);  // ahash with fixed seeds
        if let Entry::Vacant(entry) = generated.entry(next_fp) {
            entry.insert(Some(state_fp));  // record parent for path reconstruction
        } else {
            continue;  // already seen
        }

        // Enqueue (push_front + pop_back = FIFO = BFS)
        pending.push_front((next_state, next_fp, ...));
    }
}
```

The dedup mechanism is different in an important way: stateright hashes the *entire state value* using `ahash` (a fast hash with fixed seeds for reproducibility). dslabs serializes state to bytes and hashes those. stateright's approach is faster because Rust's `#[derive(Hash)]` is cheaper than Java serialization.

### How stateright Fingerprints States

```rust
// src/lib.rs — fingerprint function
type Fingerprint = std::num::NonZeroU64;

fn fingerprint<T: Hash>(value: &T) -> Fingerprint {
    let mut hasher = stable::hasher();   // AHasher with FIXED seeds
    value.hash(&mut hasher);
    Fingerprint::new(hasher.finish()).expect("hasher returned zero")
}

// Fixed seeds — same hash across runs (reproducibility)
mod stable {
    const KEY1: u64 = 123_456_789_987_654_321;
    const KEY2: u64 = 98_765_432_123_456_789;
    // ...
}
```

The seen-set is a `DashMap<Fingerprint, Option<Fingerprint>>` — a lock-free concurrent hash map. The value is the *parent* fingerprint, enabling path reconstruction when a bug is found. `NoHashHasher` is used as the map's own hasher since the key is already a hash.

Required trait bounds on states:
```rust
M::State: Hash + Clone + PartialEq + Send
```

### stateright's State Generation for Actors

`ActorModel` is the bridge between the `Actor` trait and the `Model` trait. The full system state is:

```rust
pub struct ActorModelState<A: Actor, H = ()> {
    pub actor_states: Vec<Arc<A::State>>,   // one per actor
    pub network: Network<A::Msg>,            // in-flight messages
    pub timers_set: Vec<Timers<A::Timer>>,   // active timers per actor
    pub crashed: Vec<bool>,
    pub history: H,
}
```

**`actions()` — what can happen next:**

```rust
fn actions(&self, state: &Self::State, actions: &mut Vec<Self::Action>) {
    // Option 1: deliver a message from the network
    for env in state.network.iter_deliverable() {
        if self.lossy_network == LossyNetwork::Yes {
            actions.push(ActorModelAction::Drop(env.clone()));      // can lose it
        }
        actions.push(ActorModelAction::Deliver { src, dst, msg });  // can deliver it
    }

    // Option 2: fire a timeout
    for (index, timers) in state.timers_set.iter().enumerate() {
        for timer in timers.iter() {
            actions.push(ActorModelAction::Timeout(Id::from(index), timer.clone()));
        }
    }

    // Option 3: crash an actor (if under max_crashes budget)
    // Option 4: recover a crashed actor

    actions.sort_unstable_by(...); // DETERMINISTIC order — required for path replay
}
```

**`next_state()` for message delivery:**

```rust
// actor/model.rs
ActorModelAction::Deliver { src, dst: id, msg } => {
    // Cow::Borrowed avoids cloning actor state if the handler is a no-op
    let mut state = Cow::Borrowed(last_actor_state);
    let mut out = Out::new();
    self.actors[index].on_msg(id, &mut state, src, msg.clone(), &mut out);

    // If on_msg changed nothing and sent nothing → prune this branch entirely
    if is_no_op(&state, &out) { return None; }

    // Clone the full system state, then apply changes
    let mut next_sys_state = last_sys_state.clone();
    next_sys_state.network.on_deliver(env);      // stateright REMOVES the message
    if let Cow::Owned(next_actor) = state {
        next_sys_state.actor_states[index] = Arc::new(next_actor);
    }
    self.process_commands(id, out, &mut next_sys_state);
    Some(next_sys_state)
}
```

**`next_state()` for timeouts:**

```rust
ActorModelAction::Timeout(id, timer) => {
    let mut state = Cow::Borrowed(&*last_sys_state.actor_states[index]);
    let mut out = Out::new();
    self.actors[index].on_timeout(id, &mut state, &timer, &mut out);

    if is_no_op_with_timer(&state, &out, &timer) { return None; }

    let mut next_sys_state = last_sys_state.clone();
    next_sys_state.timers_set[index].cancel(&timer);  // timer consumed on fire
    if let Cow::Owned(next) = state {
        next_sys_state.actor_states[index] = Arc::new(next);
    }
    self.process_commands(id, out, &mut next_sys_state);
    Some(next_sys_state)
}
```

The `Cow<A::State>` pattern is a key optimization: if `on_msg` doesn't modify state (just reads), it stays as a `Borrowed` reference — no clone. Only when the actor calls `state.to_mut()` does a clone occur. stateright gets this for free from Rust's ownership model; dslabs has no equivalent optimization.

### stateright's Multi-Threading

```rust
// bfs.rs — worker threads
for t in 0..thread_count {
    std::thread::spawn(move || {
        let mut pending = VecDeque::new();
        loop {
            if pending.is_empty() {
                pending = job_broker.pop();      // steal work from shared broker
                if pending.is_empty() { return; } // all done
            }
            Self::check_block(&model, &state_count, &generated, &mut pending, ...);

            // Share excess work back to broker for other threads
            if pending.len() > 1 && thread_count > 1 {
                job_broker.split_and_push(&mut pending);
            }
        }
    });
}
```

Each worker has its own local `VecDeque`. The shared `DashMap` (lock-free) handles dedup races safely — if two threads try to insert the same fingerprint, one wins and the other skips. At most, a state is explored twice; never more.

---

## Side-by-Side Comparison

| Concept | dslabs | stateright |
|---|---|---|
| State representation | Java objects, shallow-copied + one deep-clone per step | Rust value, `.clone()`'d fully |
| Dedup key | Serialized bytes → hash | Typed value → `ahash` fingerprint (`NonZeroU64`) |
| Dedup store | `ConcurrentHashMap<SearchEquivalenceWrappedSearchState>` | `DashMap<Fingerprint, Option<Fingerprint>>` |
| BFS frontier | `ConcurrentLinkedQueue<SearchState>` | `VecDeque<Job>` per thread + `JobBroker` work-stealing |
| Event enumeration | `events()` → messages + timers | `actions()` → Deliver / Timeout / Drop / Crash / Recover |
| Successor generation | Mutate cloned node in place | `next_state()` returns new value |
| Message delivery semantics | **At-least-once** (message stays in network) | **Exactly-once** (message removed on deliver) |
| Timer delivery | Partial order via `TimerQueue` causal cut-off | Simple: any pending timer can fire at any time |
| Actor API | `handleFoo(msg, sender)` via reflection | `on_msg(id, &mut Cow<State>, src, msg, out)` |
| No-op optimization | None (always clones) | `Cow::Borrowed` — no clone if handler is read-only |
| Path reconstruction | Parent pointer stored on each `SearchState` | Action-index `Vec<usize>` + deterministic `actions()` sort |
| Thread safety | Multi-threaded BFS, depth-level synchronized | Work-stealing per-thread deques + shared `DashMap` |

---

## The Deepest Structural Difference

dslabs's `State` **mutates in place** — the framework deep-clones the acting node, fires the handler (which modifies `this`), then the modified node is part of the new state. All other nodes are shared references.

stateright's `State` is an **immutable value** — `next_state()` takes the old state by value and returns a new one. The `Cow` pattern avoids paying for the clone when the actor doesn't actually change anything.

Both ultimately produce a hash for dedup. stateright's is faster (typed `#[derive(Hash)]` vs Java serialization) and more memory-efficient (`Arc<A::State>` per actor enables sharing unchanged actors across states). dslabs's is simpler to implement and requires less discipline from the framework author — Java's reflection handles cloning transparently.

This is exactly why **Path C (greenfield Rust)** is the recommended approach for the dslabs port: you can take stateright's better ideas (typed hashing, `Cow` optimization, `Arc` actor sharing) while keeping dslabs's programming model (mutable `self`, at-least-once delivery, causal timer ordering) that makes the pedagogy work.
