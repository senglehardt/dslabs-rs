# Paxos Implementation Comparison: Java vs Rust

A detailed analysis of the three Paxos implementations to verify correctness and identify language-specific considerations.

## Table of Contents
1. [Architecture Overview](#architecture-overview)
2. [File Structure Differences](#file-structure-differences)
3. [Implementation Status](#implementation-status)
4. [Message Types & Protocol](#message-types--protocol)
5. [Required Components](#required-components)
6. [Java-to-Rust Considerations](#java-to-rust-considerations)
7. [TODOs & Requirements Checklist](#todos--requirements-checklist)

---

## Architecture Overview

### All Three Implementations Use Same Design

All implementations use **Paxos Made Moderately Complex (PMMC)** with **combined roles**:
- One `PaxosServer` node contains: **Replica** + **Acceptor** + **Leader**
- This differs from the separate-role architecture in papers
- Simplifies implementation while maintaining correctness

### Protocol Flow (Same in All 3)

```
Phase 1: Leader Election (if heartbeat timeout)
  HeartbeatCheckTimer → increment ballot → send Prepare to all

Phase 2: Consensus (when leader has command)
  Leader sends Accept to all servers
  
Stability: Leader sends periodic Heartbeat
  (maintains leadership, sync state, garbage collection)
```

---

## File Structure Differences

### Java dslabs (Reference Implementation)
```
labs/lab3-paxos/src/dslabs/paxos/
├── PaxosServer.java           (main stub - ~150 lines, all "Your code here...")
├── PaxosClient.java           (client stub - ~50 lines)
├── Messages.java              (message stubs - mostly empty)
├── Timers.java                (timer stubs - empty)
├── PaxosLogSlotStatus.java    (enum - EMPTY, ACCEPTED, CHOSEN, CLEARED)
├── PaxosRequest.java          (wrapper)
├── PaxosReply.java            (wrapper)
└── Pvalue.java                ((ballot, command) pair)

Key: CLEAN STUBS - "Your code here..." everywhere
```

### Java DC_Project4 (Georgia Tech, Your Solution Base)
```
lab/src/dslabs.paxos/
├── PaxosServer.java           (IMPLEMENTED - shows actual code!)
├── PaxosClient.java           (stub)
├── Ballot.java                (ballot type)
├── Messages.java              (stubs)
├── PaxosRequest.java
├── PaxosReply.java
├── PaxosDecision.java         (decision tracking)
├── PaxosLogSlotStatus.java
├── Timers.java

Key: PARTIALLY IMPLEMENTED - has real logic you can reference!
Includes many fields: ballotLeader, ballotAcceptor, acceptorAccepted, 
leaderProposals, replicaProposals, decisions, scoutPvalues, etc.
```

### Rust dslabs-rs (New Port)
```
labs/lab3/src/lib.rs           (single file, ~700 lines including definitions)
├── PaxosLogSlotStatus enum    (defined)
├── KVStore struct             (simple implementation)
├── GenericAMOCommand<C>       (generic AMO wrapper)
├── GenericAMOResult<R>        (generic AMO result)
├── GenericAMOApplication<A>   (deduplication layer - defined)
├── Ballot struct              (defined)
├── Message types              (all defined, empty handlers)
├── Timer types                (all defined)
├── GenericPaxosServer<A>      (STUB - all todo!()!)
├── GenericPaxosClient<C, R>   (STUB - all todo!()!)
└── Type aliases
    ├── type PaxosServer = GenericPaxosServer<KVStore>
    └── type PaxosClient = GenericPaxosClient<KvCommand, KvResult>

Key: SINGLE FILE, GENERICS EVERYWHERE, CLEAN STUBS with todo!()
```

---

## Implementation Status

### Java dslabs: Reference/Clean Slate
| Component | Details |
|-----------|---------|
| **PaxosServer** | Complete stub - all methods have "Your code here..." |
| **PaxosClient** | Complete stub - all methods have "Your code here..." |  
| **Messages** | Empty definitions only |
| **Timers** | Empty definitions only - ClientTimer, HeartbeatCheckTimer, etc. |
| **Status** | Learning resource, no actual implementation |

### Java DC_Project4: Your Previous Solution Reference
| Component | Details |
|-----------|---------|
| **PaxosServer** | ~350+ lines of ACTUAL IMPLEMENTATION - has real state management |
| **Key Fields** | `ballotLeader`, `ballotAcceptor`, `slot_in`, `slot_out`, `decisions`, `acceptorAccepted`, `scoutPvalues`, `leaderProposals`, `replicaProposals` |
| **init()** | Implementation shown - initializes all fields, starts initial scout |
| **status()** | Implemented - returns slot status from decisions map |
| **command()** | Implemented - unwraps AMOCommand and returns underlying Command |
| **firstNonCleared()** | Implemented - streams decisions to find first non-cleared |
| **lastNonEmpty()** | Implemented - streams decisions to find last non-empty |
| **Status** | ~50% implemented (fields + interface methods), message handlers are stubs |

### Rust dslabs-rs: Port in Progress
| Component | Details |
|-----------|---------|
| **GenericPaxosServer** | All `todo!()` - needs ~450 lines |
| **GenericPaxosClient** | All `todo!()` - needs ~80 lines |
| **Type Definitions** | ✅ Complete - Messages, Timers, domain types all defined |
| **AMOApplication** | ✅ Complete - deduplication already implemented |
| **Status** | ~0% implementation - structure only |

---

## Message Types & Protocol

### All 3 Implementations: Identical Message Structure

**Phase 1: Leader Election**
```
Prepare { ballot }
  → Promise { ballot, accepted: Map<slot, (ballot, command)> }
```

**Phase 2: Consensus**
```
Accept { ballot, slot, command }
  → Accepted { ballot, slot }
  → Decide { slot, command }  (broadcast when majority accepts)
```

**Leadership Stability**
```
Heartbeat { ballot, executed_through, log: Map<slot, command> }
  → HeartbeatReply { ballot, executed_through }
```

**Client-Server**
```
PaxosRequest { amo_command: AMOCommand }
  → PaxosReply { amo_result: AMOResult }
```

### Rust Message Dispatch vs Java

**Java**: Method-per-message
```java
private void handlePaxosRequest(PaxosRequest m, Address sender) { ... }
private void handlePrepare(Prepare m, Address sender) { ... }
```

**Rust**: Enum matching
```rust
match msg {
    Msg::PaxosRequest(req) => { ... }
    Msg::Prepare(prep) => { ... }
    // ...
}
```

---

## Required Components

### PaxosServer Fields (Need to Add in Rust)

Based on DC_Project4 implementation pattern, you'll need:

```rust
// Ballots & Leadership
ballot: Ballot,                    // Current ballot number
leader_active: bool,               // Track if current leader is active
distinguished_proposer: Address,   // Known leader (for initial election)

// Replica State
slot_in: u64,                  // Next slot to propose
slot_out: u64,                 // Next slot to execute
executed_through: u64,         // Last executed slot (for GC)
pending_commands: VecDeque<AMOCommand>,  // Queued client commands

// Log Storage
decisions: BTreeMap<u64, (Ballot, AMOCommand)>,  // Chosen commands
accepted: BTreeMap<u64, (Ballot, AMOCommand)>,   // Accepted (not yet chosen)

// Leader State (Phase 2)
waiting_for_accepted: BTreeMap<u64, HashSet<Address>>,  // Per slot
proposals: BTreeMap<u64, AMOCommand>,                     // Leader's proposals

// Accepting State (Paxos Phase 1-2)
ballot_accepted: Ballot,       // Highest ballot this server accepted
accepted_values: BTreeMap<u64, (Ballot, AMOCommand)>,

// Outstanding Requests (for heartbeat response)
client_requests: BTreeMap<Address, PendingRequest>,  // Track sent replies
```

### Comparison: Java vs Rust Data Structures

| Java (DC_Project4) | Rust Equivalent | Key Difference |
|---|---|---|
| `Map<Integer, Slot>` | `BTreeMap<u64, Slot>` | BTreeMap provides ordering |
| `Set<Address>` | `HashSet<Address>` | Same semantic |
| `Queue<AMOCommand>` | `VecDeque<AMOCommand>` | FIFO order maintained |
| `null` | `Option<T>` | No null; type safety |
| `synchronized` (Java) | Rust ownership | Thread safety compile-time |

---

## Java-to-Rust Considerations

### 1. **No Null Pointers**
**Java Pattern:**
```java
public Slot command(int logSlotNum) {
    Slot s = decisions.get(logSlotNum);
    if (s == null) return PaxosLogSlotStatus.EMPTY;
    return s.command;
}
```

**Rust Pattern:**
```rust
pub fn command(&self, log_slot_num: u64) -> Option<KvCommand> {
    self.decisions.get(&log_slot_num)
        .filter(|(status, _)| status == &PaxosLogSlotStatus::Chosen 
                           || status == &PaxosLogSlotStatus::Accepted)
        .map(|(_, cmd)| cmd.command.clone())
}
```

### 2. **Cloning for Ownership**
**Java:** Automatic reference sharing
```java
GenericAMOCommand<C> cmd = ...;
pending_requests.put(addr, cmd);  // Reference, no copy
```

**Rust:** Explicit when needed
```rust
let cmd = GenericAMOCommand { client, seq_num, command };
self.pending.replace(cmd.clone());  // Clone for storage
```

### 3. **Message Pattern Matching**
**Java:**
```java
if (m instanceof Prepare) {
    handlePrepare((Prepare) m, sender);
} else if (m instanceof Accept) {
    handleAccept((Accept) m, sender);
}
```

**Rust:**
```rust
match msg {
    Msg::Prepare(p) => self.handle_prepare(p, from),
    Msg::Accept(a) => self.handle_accept(a, from),
    _ => {}
}
```

### 4. **Generic Type Bounds**
**Java:**
```java
public class PaxosServer extends Node {
    private final Application app;
    // Concrete type, no generics here
}
```

**Rust:**
```rust
pub struct GenericPaxosServer<A: PaxosApp> {
    pub app: GenericAMOApplication<A>,
    // Generic over application type
}

// Bounds defined via traits
pub trait PaxosApp: framework::Application<...> + Serialize + ... {}
```

### 5. **Serialization**
**Java:** Handles `Serializable` implicitly via framework
**Rust:** Must implement `Serialize`/`Deserialize` or derive with serde

All message types already have:
```rust
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
```

### 6. **Timing & Timers**
**Both:** Set timers with `set_timer(timer_type, milliseconds)`
**Rust:** Uses `Timer` trait - more type-safe with enum dispatch

```rust
// Set a timer
out.set_timer(TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer), 
              HEARTBEAT_CHECK_MS);

// Handle it
match timer {
    TimerMsg::HeartbeatCheckTimer(_) => { ... }
}
```

### 7. **Vector Broadcasting**
**Java:**
```java
for (Address server : servers) {
    if (!server.equals(address)) {
        send(msg, server);
    }
}
```

**Rust:**
```rust
for server in &self.servers {
    if server != &self.address {
        out.send(msg.clone(), server.clone());
    }
}
```

---

## TODOs & Requirements Checklist

### PaxosServer: ~450 Lines

#### ✅ Already Defined in lib.rs
- [x] `PaxosLogSlotStatus` enum
- [x] `Ballot` struct with `Ord`
- [x] Message types (`Prepare`, `Promise`, `Accept`, `Accepted`, `Decide`, `Heartbeat`, etc.)
- [x] Timer types (`ClientTimer`, `HeartbeatCheckTimer`, `HeartbeatTimer`, `PaxosTimer`)
- [x] `GenericAMOApplication<A>` (deduplication)

#### ⏳ Must Implement

**`new_kv()` constructor:**
- [ ] Initialize `address`, `servers`, `app`
- [ ] Initialize fields for ballot, log, timers, leadership

**`init()` method:**
- [ ] Initialize all data structures (maps, sets, queues)
- [ ] Set initial ballot to `Ballot { seq_num: 0, address: self.address }`
- [ ] Start `HeartbeatCheckTimer` with `HEARTBEAT_CHECK_MS`

**Ballot Management:**
- [ ] Increment ballot when no heartbeat received
- [ ] Use correct ballot comparison (by seq_num, then address)

**Phase 1 (Leader Election):**
- [ ] `Prepare` message: Send with new ballot
- [ ] `Promise` message: Reply if ballot > current, send all accepted pairs
- [ ] Collect promises: When majority replies, begin Phase 2

**Phase 2 (Consensus):**
- [ ] `Accept` message: Leader sends (ballot, slot, command) to all
- [ ] `Accepted` message: Reply if ballot >= current
- [ ] Collect accepteds: When majority replies, broadcast `Decide`
- [ ] `Decide` message: Mark slot as Chosen, execute if consecutive

**Leader Stability (Heartbeat):**
- [ ] `Heartbeat` message: Send periodically (leader only)
- [ ] `HeartbeatReply`: Update follower state for GC
- [ ] Sync log entries from heartbeat if behind

**Execution & Garbage Collection:**
- [ ] Execute commands in order: `slot_out` through last consecutive chosen
- [ ] Reply to clients in `PaxosReply`
- [ ] Garbage collect executed slots (mark as `Cleared`)

**Interface Methods (Critical for Lab 4):**
- [ ] `status(log_slot_num)` → Return slot status
- [ ] `command(log_slot_num)` → Return unwrapped command
- [ ] `first_non_cleared()` → Return first non-garbage-collected
- [ ] `last_non_empty()` → Return last chosen/accepted

**Message Handlers (`handle` method):**
- [ ] Route to specific handler method per message type

**Timer Handlers (`on_timer` method):**
- [ ] `HeartbeatCheckTimer`: No heartbeat → Phase 1
- [ ] `HeartbeatTimer`: Leader sends heartbeat
- [ ] `PaxosTimer`: Retry in-progress operations
- [ ] `ClientTimer`: Retry pending client requests (if used)

---

### PaxosClient: ~80 Lines

#### ⏳ Must Implement

**`send_command()` method:**
- [ ] Increment `seq_num`
- [ ] Create `GenericAMOCommand { client: self.address, seq_num, command }`
- [ ] Store as `pending`
- [ ] Broadcast `PaxosRequest` to all servers
- [ ] Set `ClientTimer` with `CLIENT_RETRY_MS`

**`handle()` method (for `PaxosReply`):**
- [ ] If `reply.seq_num == self.seq_num`, store `reply.result`

**`on_timer()` method (for `ClientTimer`):**
- [ ] If no result, rebroadcast pending request
- [ ] Reset timer

**`has_result()` method:**
- [ ] Return `self.result.is_some()`

**`get_result()` method:**
- [ ] Return and clear `self.result`

---

## Verification Checklist: Rust vs Java

### Are All Requirements Present in Rust lib.rs?

| Requirement | Java dslabs | Java DC_Project4 | Rust lib.rs |
|---|---|---|---|
| `PaxosLogSlotStatus` enum | ❌ Stub | ✅ Defined | ✅ Defined (lines 16-22) |
| `Ballot` with proper `Ord` | ❌ Stub | ✅ Defined | ✅ Defined (lines 208-212) |
| `GenericAMOCommand` wrapper | ❌ In separate file | ✅ Yes | ✅ Defined (lines 107-119) |
| Message types (Prepare, etc.) | ❌ Stubs | ✅ Defined | ✅ Defined (lines 262-343) |
| Timer types | ❌ Stubs | ✅ Defined | ✅ Defined (lines 349-378) |
| `PaxosServer` struct | ❌ Stub | ✅ ~350 lines impl | ✅ Skeleton (481-507) |
| `PaxosClient` struct | ❌ Stub | ❌ Stub | ✅ Skeleton (510-527) |
| Generic `Node` trait impl | ✅ Required | ✅ Implemented | ✅ Required, todo!() stubs |

### Keys to Success for Rust Implementation

1. **Reference DC_Project4's `init()`** for state initialization
2. **Use `BTreeMap` for log** (maintains slot order naturally)
3. **Handle `Option<T>` carefully** - leverage pattern matching
4. **Clone only when storing** to avoid ownership issues
5. **Trait bounds on generic types** - ensure `C: PaxosCommand`, `R: PaxosResult`
6. **Test early**: Use the provided test suite (`tests/lab3_tests.rs`)

---

## Quick Reference: Constants

All three implementations use identical timing constants:

```rust
pub const CLIENT_RETRY_MS: u64 = 100;           // Client resend timeout
pub const HEARTBEAT_CHECK_MS: u64 = 100;        // Follower heartbeat check
pub const HEARTBEAT_MS: u64 = 25;               // Leader sends Heartbeat
pub const PAXOS_RETRY_MS: u64 = 50;             // Retry Phase 1/2
```

---

## Summary

✅ **The Rust implementation has ALL the same requirements as Java**

✅ **Message types, timers, and domain objects are already defined**

⏳ **Main work: PaxosServer init/handle/on_timer methods + PaxosClient**

✅ **Type system is stricter in Rust** (better compile-time verification)

✅ **Generic architecture enables Lab 4 to reuse with ShardMaster**

🔑 **Key Java-to-Rust gotchas**:
- No null → use `Option<T>`
- Explicit cloning for ownership
- Pattern matching instead of instanceof
- Traits for generic bounds
- Serde serialization requirements

Start by implementing the `init()` method and interface methods (`status`, `command`, etc.), then tackle message handlers incrementally.
