# Rust Paxos Implementation Checklist

Quick reference for implementing `labs/lab3/src/lib.rs`.

## Pre-Implementation

- [ ] Read the README.md in `labs/lab3/` (already done based on your files)
- [ ] Review `PAXOS_IMPLEMENTATION_COMPARISON.md` for architecture overview
- [ ] Review `JAVA_TO_RUST_TRANSLATION_GUIDE.md` for code patterns
- [ ] Examine DC_Project4's PaxosServer.java for initialization logic
- [ ] Run `cargo test -p lab3 -- --include-ignored` to see available tests (will fail - that's ok)

## Phase 1: Data Structure Setup

### Add Fields to `GenericPaxosServer<A>`

Essential fields (copy-paste-adapt from DC_Project4):

```rust
// Ballot management
ballot: Ballot,
leader_active: bool,
distinguished_proposer: Option<Address>,

// Replica state
slot_in: u64,
slot_out: u64,
executed_through: u64,
pending_commands: VecDeque<GenericAMOCommand<A::Command>>,

// Log storage
decisions: BTreeMap<u64, (Ballot, GenericAMOCommand<A::Command>)>,
accepted_values: BTreeMap<u64, (Ballot, GenericAMOCommand<A::Command>)>,

// Leader state (Phase 2)
leader_proposals: BTreeMap<u64, GenericAMOCommand<A::Command>>,
waiting_for_accepted: BTreeMap<u64, HashSet<Address>>,

// For collecting promises (Phase 1)
waiting_for_promises: BTreeMap<u64, HashSet<Address>>,
promise_values: BTreeMap<u64, Vec<(u64, Ballot, GenericAMOCommand<A::Command>)>>,

// Replying to clients
client_replies: BTreeMap<(Address, u64), GenericAMOResult<A::Result>>,
```

**Checklist:**
- [ ] Add all fields to struct definition
- [ ] Verify no `Option<T>` where definiteness is guaranteed
- [ ] All fields properly typed and cloneable

---

## Phase 2: Implement `init()` Method

### PaxosServer init

```rust
fn init(&mut self, out: &mut Out<Self>) {
    // 1. Initialize tracking variables
    [ ] self.slot_in = 1
    [ ] self.slot_out = 1
    [ ] self.executed_through = 0
    
    // 2. Initialize empty collections
    [ ] self.pending_commands = VecDeque::new()
    [ ] self.decisions = BTreeMap::new()
    [ ] self.accepted_values = BTreeMap::new()
    [ ] self.leader_proposals = BTreeMap::new()
    [ ] self.waiting_for_accepted = BTreeMap::new()
    [ ] self.waiting_for_promises = BTreeMap::new()
    [ ] self.promise_values = BTreeMap::new()
    [ ] self.client_replies = BTreeMap::new()
    
    // 3. Initialize ballot
    [ ] self.ballot = Ballot {
            seq_num: 0,
            address: self.address.clone(),
        }
    
    // 4. Set leader info
    [ ] self.distinguished_proposer = self.servers.get(0).cloned()
    [ ] self.leader_active = true
    
    // 5. Start heartbeat check timer
    [ ] out.set_timer(
        TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer),
        HEARTBEAT_CHECK_MS,
    )
}
```

### PaxosClient init (inside `Node::init`)

```rust
fn init(&mut self, _out: &mut Out<Self>) {
    // No-op for client - it waits for send_command
    [ ] // Left empty intentionally
}
```

**Verification:**
- [ ] Code compiles without warnings
- [ ] All collections initialized to empty (not None)
- [ ] Ballot starts at 0
- [ ] HeartbeatCheckTimer is set

---

## Phase 3: Implement Interface Methods

### Helper: `is_leader()`

```rust
fn is_leader(&self) -> bool {
    [ ] self.ballot.address == self.address
}
```

### Method 1: `status(log_slot_num: u64) -> PaxosLogSlotStatus`

```rust
pub fn status(&self, log_slot_num: u64) -> PaxosLogSlotStatus {
    [ ] // Check decisions map
    [ ] // If Chosen, return Chosen
    [ ] // If Accepted but not Chosen, return Accepted
    [ ] // Otherwise Empty
}
```

**Logic:**
- Check `decisions.get(&log_slot_num)` → ballot + command
- If present in decisions → Chosen
- Check `accepted_values.get(&log_slot_num)` → ballot + command
- If present in accepted → Accepted
- Otherwise → Empty
- (Cleared handled by slot_out/garbage collection)

### Method 2: `command(log_slot_num: u64) -> Option<KvCommand>`

```rust
pub fn command(&self, log_slot_num: u64) -> Option<KvCommand> {
    [ ] // Get status first
    [ ] // If Chosen or Accepted, return the command
    [ ] // Unwrap AMOCommand to get underlying KvCommand
    [ ] // Otherwise None
}
```

**Logic:**
- Match on `self.status(log_slot_num)`
- For `Chosen` or `Accepted`: extract command from map, return `Some(cmd.command)`
- For `Empty` or `Cleared`: return `None`

### Method 3: `first_non_cleared() -> u64`

```rust
pub fn first_non_cleared(&self) -> u64 {
    [ ] // Stream decisions keys
    [ ] // Filter out Cleared slots
    [ ] // Find minimum
    [ ] // Default to 1
}
```

### Method 4: `last_non_empty() -> u64`

```rust
pub fn last_non_empty(&self) -> u64 {
    [ ] // Stream decisions keys
    [ ] // Filter out Empty slots
    [ ] // Find maximum
    [ ] // Default to 0
}
```

**Verification:**
- [ ] All 4 methods compile
- [ ] Test with simple cases: empty log, single entry, multiple entries
- [ ] Try `cargo test -p lab3 test01` (should still fail - logic not implemented)

---

## Phase 4: Message Handler Dispatch

### Implement `fn handle(...)`

```rust
fn handle(&mut self, msg: GenericMsg<A::Command, A::Result>, from: Address, out: &mut Out<Self>) {
    match msg {
        [ ] GenericMsg::PaxosRequest(req) => self.handle_paxos_request(req, from, out),
        [ ] GenericMsg::Prepare(prep) => self.handle_prepare(prep, from, out),
        [ ] GenericMsg::Promise(prom) => self.handle_promise(prom, from, out),
        [ ] GenericMsg::Accept(acc) => self.handle_accept(acc, from, out),
        [ ] GenericMsg::Accepted(acc) => self.handle_accepted(acc, from, out),
        [ ] GenericMsg::Decide(dec) => self.handle_decide(dec, from, out),
        [ ] GenericMsg::Heartbeat(hb) => self.handle_heartbeat(hb, from, out),
        [ ] GenericMsg::HeartbeatReply(hr) => self.handle_heartbeat_reply(hr, from, out),
        [ ] GenericMsg::PaxosReply(_) => {} // Ignore on server side
    }
}
```

### Implement Each Handler (Order Matters - Simplest First)

#### 1. `handle_paxos_request(req: PaxosRequest<A::Command>, from, out)`

**Purpose:** Client sends command to server.

**Logic:**
- [ ] If this server is leader:
  - [ ] Queue command: `self.pending_commands.push_back(req.command)`
  - [ ] TODO: Start Phase 2 when slot available
- [ ] Else (not leader):
  - [ ] Forward to distinguished_proposer, OR
  - [ ] Drop (client will retry)

#### 2. `handle_prepare(prep: Prepare, from, out)`

**Purpose:** Phase 1a - Leader candidate proposes new ballot.

**Logic:**
- [ ] If `prep.ballot > self.ballot`:
  - [ ] Update `self.ballot = prep.ballot`
  - [ ] Collect all accepted pairs: iterate `self.accepted_values`
  - [ ] Send `Promise` with all accepted `(slot, ballot, command)` pairs
- [ ] Else:
  - [ ] Ignore (don't reply)

#### 3. `handle_promise(prom: Promise<A::Command>, from, out)`

**Purpose:** Phase 1b - Collect promises from acceptors.

**Logic:**
- [ ] If `prom.ballot == self.ballot` AND I'm leader:
  - [ ] Add `from` to `waiting_for_promises[ballot]`
  - [ ] Store `prom.accepted` in `promise_values[ballot]`
  - [ ] If majority of promises received:
    - [ ] Move to Phase 2 (start sending Accept messages)
- [ ] Else:
  - [ ] Ignore

#### 4. `handle_accept(acc: Accept<A::Command>, from, out)`

**Purpose:** Phase 2a - Leader proposes command for slot.

**Logic:**
- [ ] If `acc.ballot >= self.ballot`:
  - [ ] Update `self.ballot = max(self.ballot, acc.ballot)`
  - [ ] Accept: `self.accepted_values[acc.slot] = (acc.ballot, acc.command)`
  - [ ] Send `Accepted { ballot: acc.ballot, slot: acc.slot }`
- [ ] Else:
  - [ ] Ignore (ballot too old)

#### 5. `handle_accepted(acc: Accepted, from, out)`

**Purpose:** Phase 2b - Collect acceptances.

**Logic:**
- [ ] Initialize `waiting_for_accepted[acc.slot]` if needed
- [ ] Add `from` to the set
- [ ] If majority accepted:
  - [ ] Send `Decide` with the command stored for that slot
  - [ ] Broadcast to all servers

#### 6. `handle_decide(dec: Decide<A::Command>, from, out)`

**Purpose:** Decide message - slot is chosen.

**Logic:**
- [ ] Mark slot as chosen: `self.decisions[dec.slot] = (ballot, dec.command)`
- [ ] TODO: Execute consecutive slots starting from `self.slot_out`

#### 7. `handle_heartbeat(hb: Heartbeat<A::Command>, from, out)`

**Purpose:** Leader sends periodic heartbeat.

**Logic:**
- [ ] If `hb.ballot >= self.ballot`:
  - [ ] Update `self.ballot = hb.ballot`
  - [ ] Set `self.leader_active = true`
  - [ ] Update `self.executed_through = max(self.executed_through, hb.executed_through)`
  - [ ] Merge log entries from `hb.log`
  - [ ] Send `HeartbeatReply` with this server's `executed_through`
  - [ ] Reset `HeartbeatCheckTimer`
- [ ] Else:
  - [ ] Ignore

#### 8. `handle_heartbeat_reply(hr: HeartbeatReply, from, out)`

**Purpose:** Follower acknowledges heartbeat.

**Logic:**
- [ ] If I'm leader and `hr.ballot == self.ballot`:
  - [ ] Record `from`'s `executed_through` (for garbage collection)
- [ ] Else:
  - [ ] Ignore

**Verification:**
- [ ] All handlers compile
- [ ] No `todo!()` remaining in handle method

---

## Phase 5: Timer Handlers

### Implement `fn on_timer(...)`

```rust
fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
    match timer {
        [ ] TimerMsg::HeartbeatCheckTimer(_) => self.on_heartbeat_check_timer(out),
        [ ] TimerMsg::HeartbeatTimer(_) => self.on_heartbeat_timer(out),
        [ ] TimerMsg::PaxosTimer(_) => self.on_paxos_timer(out),
        [ ] TimerMsg::ClientTimer(_) => {} // Optional for server
    }
}
```

### Timer 1: `on_heartbeat_check_timer(out)`

**Purpose:** Follower detects leader failure.

**Logic:**
- [ ] If `!self.leader_active`:
  - [ ] Increment `self.ballot.seq_num`
  - [ ] Broadcast `Prepare` with new ballot to all servers (Phase 1a)
  - [ ] Set `HeartbeatCheckTimer` again
- [ ] Else:
  - [ ] Set `self.leader_active = false`
  - [ ] Reset `HeartbeatCheckTimer` only

**Why this works:** If heartbeat arrives, set flag true. If not, flag remains false until here, triggering new election.

### Timer 2: `on_heartbeat_timer(out)`

**Purpose:** Leader sends periodic heartbeat.

**Logic:**
- [ ] If I'm leader:
  - [ ] For each server (including self):
    - [ ] Send `Heartbeat { ballot, executed_through, log: ... }`
  - [ ] Reset `HeartbeatTimer`

### Timer 3: `on_paxos_timer(out)`

**Purpose:** Retry in-progress Paxos operations (Phase 1 or Phase 2).

**Logic:**
- [ ] If waiting for promises (Phase 1 in progress):
  - [ ] Resend `Prepare` to servers that haven't replied
- [ ] Else if waiting for accepteds (Phase 2 in progress):
  - [ ] Resend `Accept` to servers that haven't replied
- [ ] Reset `PaxosTimer` if still in progress

**Verification:**
- [ ] All timer handlers compile
- [ ] Timers are properly reset/scheduled

---

## Phase 6: PaxosClient Implementation

### Implement Client Trait Methods

#### `send_command(cmd: KvCommand)`

```rust
fn send_command(&mut self, cmd: KvCommand, out: &mut Out<Self>) {
    [ ] // Increment seq_num
    [ ] // Create AMOCommand with self.address, seq_num, cmd
    [ ] // Store in pending
    [ ] // Broadcast PaxosRequest to all servers
    [ ] // Set ClientTimer
}
```

#### `has_result() -> bool`

```rust
fn has_result(&self) -> bool {
    [ ] self.result.is_some()
}
```

#### `get_result() -> Option<KvResult>`

```rust
fn get_result(&mut self) -> Option<KvResult> {
    [ ] self.result.take()
}
```

### Implement Node Trait Methods

#### `init(_out)`

```rust
fn init(&mut self, _out: &mut Out<Self>) {
    [ ] // No-op (or could start with seq_num = 0, result = None)
}
```

#### `handle(msg, from, out)` - PaxosReply only

```rust
fn handle(&mut self, msg: GenericMsg<KvCommand, KvResult>, _from: Address, _out: &mut Out<Self>) {
    match msg {
        [ ] GenericMsg::PaxosReply(reply) => {
            [ ] if reply.result.seq_num == self.seq_num {
                [ ] self.result = Some(reply.result.result)
            [ ] }
        [ ] }
        [ ] _ => {} // Ignore other messages
    [ ] }
}
```

#### `on_timer(timer, out)` - ClientTimer only

```rust
fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
    match timer {
        [ ] TimerMsg::ClientTimer(_) => {
            [ ] if self.result.is_none() {
                [ ] // Resend pending command to all servers
                [ ] if let Some(ref cmd) = self.pending {
                    [ ] for server in &self.servers {
                        [ ] out.send(
                            [ ] GenericMsg::PaxosRequest(PaxosRequest { command: cmd.clone() }),
                            [ ] server.clone()
                        [ ] )
                    [ ] }
                [ ] }
                [ ] // Reset timer
                [ ] out.set_timer(TimerMsg::ClientTimer(ClientTimer), CLIENT_RETRY_MS)
            [ ] }
        [ ] }
        [ ] _ => {} // Ignore other timers
    [ ] }
}
```

**Verification:**
- [ ] Client compiles
- [ ] All trait methods implemented
- [ ] No `todo!()` remaining

---

## Phase 7: Testing & Validation

### Build Check
```bash
[ ] cargo build -p lab3
```

### Run Individual Tests (Start Simple)
```bash
[ ] cargo test -p lab3 test01 -- --include-ignored --nocapture
[ ] cargo test -p lab3 test02 -- --include-ignored --nocapture
```

### Run Full Test Suite
```bash
[ ] cargo test -p lab3 -- --include-ignored
```

### Expected Test Categories

**test01-11**: Live runner tests (correctness, partitions, throughput)
- [ ] Tests should pass if Paxos logic is correct

**test12-15**: Unreliable network variants
- [ ] Similar to above but with lossy network

**test16-19**: Long-running partition/repartition scenarios
- [ ] Extended stability tests

**test20-22**: BFS model-checker tests
- [ ] Explicit state space verification

**test25-26**: DFS random search
- [ ] Probabilistic verification

**test27**: Singleton Paxos
- [ ] Single-server sanity check

### Debugging Tips

If tests fail:
- [ ] Check ballot comparison (`Ord` impl for Ballot)
- [ ] Verify majority calculation: `count > len / 2`
- [ ] Ensure consecutive slot execution (don't skip chosen slots)
- [ ] Check heartbeat timeout logic
- [ ] Trace Phase 1 and Phase 2 message flows

---

## Final Checklist

### Before Submitting

- [ ] All `todo!()` macros are removed
- [ ] Code compiles without warnings
- [ ] All 27+ tests pass (or reasonable subset)
- [ ] Interface methods return correct types
- [ ] No panics in normal operation
- [ ] Generic implementation works with any `PaxosApp` type

### Code Quality

- [ ] Field names match intent (clear naming)
- [ ] Comments explain non-obvious logic
- [ ] Error handling for edge cases (empty messages, etc.)
- [ ] Code is idiomatic Rust (no excessive cloning)

### Documentation

- [ ] README.md updated with implementation notes (optional)
- [ ] Complex algorithms explained in comments
- [ ] Trait bounds documented

---

## Quick Reference: Paxos State Machine

```
             ┌─────────────────────────────────────────┐
             │   IDLE: heartbeat received, leader OK   │
             └─────────────────────────────────────────┘
                           ↑
                    heartbeat arrives
                           │
        ┌────────────────────────────────────────────┐
        │ HeartbeatCheckTimer: No heartbeat (timeout)│
        └────────────────────────────────────────────┘
                           ↓
        ┌────────────────────────────────────────────┐
        │   PHASE 1: Send Prepare with ++ballot     │
        │   Wait for Promise replies                │
        └────────────────────────────────────────────┘
                           ↓
        ┌────────────────────────────────────────────┐
        │ Majority of Promises → Start PHASE 2      │
        └────────────────────────────────────────────┘
                           ↓
        ┌────────────────────────────────────────────┐
        │   PHASE 2: Send Accept (slot, command)   │
        │   Wait for Accepted replies              │
        └────────────────────────────────────────────┘
                           ↓
        ┌────────────────────────────────────────────┐
        │ Majority of Accepted → Broadcast Decide   │
        │ All servers mark slot as Chosen          │
        └────────────────────────────────────────────┘
                           ↓
        ┌────────────────────────────────────────────┐
        │  EXECUTE: Apply commands in order        │
        │  Reply to clients                        │
        │  Garbage collect executed slots          │
        └────────────────────────────────────────────┘
                           ↓
      ┌───────────────────────────────────────────┐
      │ Leader sends HEARTBEAT (stability)        │
      │ Others reset HeartbeatCheckTimer          │
      └───────────────────────────────────────────┘
                           ↓
                    (return to IDLE)
```

---

Good luck with the implementation! The structure is already in place; focus on:
1. **Initialization** (Phase 1)
2. **Interface methods** (Phase 2)
3. **Message handlers** (Phase 3)
4. **Timer logic** (Phase 4)
5. **Client** (Phase 5)

Test continuously and incrementally!
