# Rust Implementation Guide: Java Examples Translated to Rust

This document shows concrete code examples from DC_Project4 (Java) translated to Rust patterns for the dslabs-rs port.

---

## 1. Initialization Pattern

### Java (DC_Project4)
```java
@Override
public void init() {
    LOGGER.log(Level.FINER, this.address() + " sees servers: " + Arrays.toString(servers));
    this.slot_in = 1;
    this.slot_out = 1;
    this.requests = new LinkedList<>();
    this.replicaProposals = new HashMap<>();
    this.decisions = new HashMap<>();
    this.leaderProposals = new HashMap<>();
    this.acceptorAccepted = new HashMap<>();
    this.scoutPvalues = new HashMap<>();
    this.waitforScout = new HashMap<>();
    this.waitforCommander = new HashMap<>();
    
    this.distinquishedProposer = this.servers[0];
    this.leaderIsActive = true;
    this.ballotLeader = new Ballot(this.address(), 0);
    this.ballotAcceptor = null;
    
    this.broadcastServers = this.serversExcludingThis();
    this.commanderSequenceNum = 0;
    
    // Start heartbeat check timer
    set(new HeartbeatCheckTimer(null), HEART_BEAT_CHECK_RETRY_MILLIS);
}
```

### Rust Pattern (dslabs-rs)
```rust
fn init(&mut self, out: &mut Out<Self>) {
    // Initialize timestamps/trackers
    self.slot_in = 1;
    self.slot_out = 1;
    self.executed_through = 0;
    
    // Initialize collections
    self.pending_commands = VecDeque::new();
    self.decisions = BTreeMap::new();
    self.accepted_values = BTreeMap::new();
    self.leader_proposals = BTreeMap::new();
    self.waiting_for_accepted = BTreeMap::new();
    self.client_replies = BTreeMap::new();
    
    // Initialize ballot
    self.ballot = Ballot {
        seq_num: 0,
        address: self.address.clone(),
    };
    
    // Set leader/role info
    self.distinguished_proposer = self.servers.get(0).cloned();
    self.leader_active = true;
    
    // Start heartbeat check timer
    out.set_timer(
        TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer),
        HEARTBEAT_CHECK_MS,
    );
}
```

**Key Differences:**
- Java uses `null`; Rust uses `Option` via `get(0).cloned()`
- Java arrays; Rust `Vec`
- Java `null` initialization; Rust explicit type construction
- Both use `set_timer` (Java) / `set_timer` (Rust) for timers

---

## 2. Status Checking (Interface Method)

### Java (DC_Project4)
```java
public PaxosLogSlotStatus status(int logSlotNum) {
    Slot slot = this.decisions.get(logSlotNum);
    if (slot == null) {
        return EMPTY;
    } else {
        return slot.status;
    }
}
```

### Rust Pattern
```rust
pub fn status(&self, log_slot_num: u64) -> PaxosLogSlotStatus {
    match self.decisions.get(&log_slot_num) {
        Some((status, _)) => status.clone(),
        None => PaxosLogSlotStatus::Empty,
    }
}
```

**Key Differences:**
- No `null` check; use `Option` with pattern matching
- `BTreeMap::get()` returns `Option<V>`
- Rust is more explicit and type-safe

---

## 3. Finding Min/Max Slots (Streaming Operations)

### Java (DC_Project4)
```java
public int firstNonCleared() {
    return this.decisions.keySet().stream()
                         .filter(logSlotNum -> !this.status(logSlotNum).equals(CLEARED))
                         .min(Integer::compare)
                         .orElse(1);
}

public int lastNonEmpty() {
    return this.decisions.keySet().stream()
                         .filter(logSlotNum -> !this.status(logSlotNum).equals(EMPTY))
                         .max(Integer::compare)
                         .orElse(0);
}
```

### Rust Pattern
```rust
pub fn first_non_cleared(&self) -> u64 {
    self.decisions
        .keys()
        .filter(|&&slot_num| self.status(slot_num) != PaxosLogSlotStatus::Cleared)
        .copied()
        .min()
        .unwrap_or(1)
}

pub fn last_non_empty(&self) -> u64 {
    self.decisions
        .keys()
        .filter(|&&slot_num| self.status(slot_num) != PaxosLogSlotStatus::Empty)
        .copied()
        .max()
        .unwrap_or(0)
}
```

**Key Differences:**
- `BTreeMap::keys()` returns iterator of references; use `.copied()` to get owned values
- `Option::orElse()` → `Option::unwrap_or()` (simpler when value is known)
- `.equals()` → `==` operator (derive `PartialEq`)

---

## 4. Message Handling: Prepare Request

### Java Pattern
```java
private void handlePrepare(Prepare m, Address sender) {
    if (m.ballot.compareTo(this.ballotAcceptor) > 0) {
        this.ballotAcceptor = m.ballot;
        
        Set<Pvalue> accepted = new HashSet<>();
        for (Integer slot : this.acceptorAccepted.keySet()) {
            accepted.add(new Pvalue(
                this.acceptorAccepted.get(slot).ballot,
                slot,
                this.acceptorAccepted.get(slot).command
            ));
        }
        
        send(new Promise(m.ballot, accepted), sender);
    }
}
```

### Rust Pattern
```rust
fn handle_prepare(&mut self, prepare: Prepare, from: Address, out: &mut Out<Self>) {
    if prepare.ballot > self.ballot_acceptor {
        self.ballot_acceptor = prepare.ballot.clone();
        
        let accepted: Vec<(u64, Ballot, GenericAMOCommand<A::Command>)> = 
            self.accepted_values
                .iter()
                .map(|(slot, (ballot, cmd))| (*slot, ballot.clone(), cmd.clone()))
                .collect();
        
        out.send(
            GenericMsg::Promise(Promise {
                ballot: prepare.ballot,
                accepted: self.accepted_values.clone().into_iter().collect(),
            }),
            from,
        );
    }
}
```

**Key Differences:**
- Use `out: &mut Out<Self>` parameter for sending (Rust framework pattern)
- `BTreeMap` iteration returns `(&K, &V)`; need `.clone()` for owned values
- Vote now: Rust's generic structure needs `GenericMsg<C, R>`

---

## 5. Broadcasting to All Servers

### Java Pattern
```java
private void broadcastToAllServers(Message msg) {
    for (Address server : servers) {
        send(msg, server);
    }
}

// Or to all except self
private void broadcastOtherServers(Message msg) {
    for (Address server : servers) {
        if (!server.equals(this.address)) {
            send(msg, server);
        }
    }
}
```

### Rust Pattern
```rust
// Broadcast to all servers
for server in &self.servers {
    out.send(msg.clone(), server.clone());
}

// Broadcast to all except self
for server in &self.servers {
    if server != &self.address {
        out.send(msg.clone(), server.clone());
    }
}
```

**Key Differences:**
- Must call `.clone()` on `msg` for each recipient (or use reference)
- Must call `.clone()` on `Address` when passing as owned value
- No helper methods needed; Rust's ownership makes explicit loop clearer
- Consider: Could optimize with reference passing if framework allows

---

## 6. Message Dispatch in `handle()`

### Java Pattern
```java
@Override
public void onReceive(Message m, Address sender) {
    if (m instanceof PaxosRequest) {
        handlePaxosRequest((PaxosRequest) m, sender);
    } else if (m instanceof Prepare) {
        handlePrepare((Prepare) m, sender);
    } else if (m instanceof Promise) {
        handlePromise((Promise) m, sender);
    } else if (m instanceof Accept) {
        handleAccept((Accept) m, sender);
    }
    // ... etc
}
```

### Rust Pattern
```rust
fn handle(&mut self, msg: GenericMsg<A::Command, A::Result>, from: Address, out: &mut Out<Self>) {
    match msg {
        GenericMsg::PaxosRequest(req) => self.handle_paxos_request(req, from, out),
        GenericMsg::Prepare(prep) => self.handle_prepare(prep, from, out),
        GenericMsg::Promise(prom) => self.handle_promise(prom, from, out),
        GenericMsg::Accept(acc) => self.handle_accept(acc, from, out),
        GenericMsg::Accepted(acc) => self.handle_accepted(acc, from, out),
        GenericMsg::Decide(dec) => self.handle_decide(dec, from, out),
        GenericMsg::Heartbeat(hb) => self.handle_heartbeat(hb, from, out),
        GenericMsg::HeartbeatReply(hr) => self.handle_heartbeat_reply(hr, from, out),
        GenericMsg::PaxosReply(_) => {} // Shouldn't receive on server side
    }
}
```

**Key Differences:**
- Pattern matching is more type-safe than `instanceof` + cast
- Each match arm moves into the handler method
- `out` parameter must be threaded through all calls
- No implicit dispatch; explicit function calls per arm

---

## 7. Collecting Acceptances (Quorum Logic)

### Java Pattern
```java
private Map<Integer, Set<Address>> waitforCommander = new HashMap<>();

private void handleAccepted(Accepted m, Address sender) {
    if (!waitforCommander.containsKey(m.slot)) {
        waitforCommander.put(m.slot, new HashSet<>());
    }
    waitforCommander.get(m.slot).add(sender);
    
    if (hasQuorum(waitforCommander.get(m.slot))) {
        // Have majority - send Decide
        GenericAMOCommand cmd = leaderProposals.get(m.slot);
        send(new Decide(m.slot, cmd), broadcast);
    }
}

private boolean hasQuorum(Set<Address> responses) {
    return responses.size() > servers.length / 2;
}
```

### Rust Pattern
```rust
use std::collections::BTreeMap;

fn handle_accepted(&mut self, accepted: Accepted, from: Address, out: &mut Out<Self>) {
    // Get or create set for this slot
    self.waiting_for_accepted
        .entry(accepted.slot)
        .or_insert_with(HashSet::new)
        .insert(from);
    
    let responses = &self.waiting_for_accepted[&accepted.slot];
    if self.has_quorum(responses.len()) {
        // Have majority - send Decide
        if let Some((_, cmd)) = self.leader_proposals.get(&accepted.slot) {
            let decide = GenericMsg::Decide(Decide {
                slot: accepted.slot,
                command: cmd.clone(),
            });
            
            for server in &self.servers {
                out.send(decide.clone(), server.clone());
            }
        }
    }
}

fn has_quorum(&self, count: usize) -> bool {
    count > self.servers.len() / 2
}
```

**Key Differences:**
- `.entry().or_insert_with()` pattern for "get-or-create"
- No null checks; leverage `Option` with `if let`
- Integer division `>` not `>=` for quorum
- Must explicitly loop to broadcast after quorum reached

---

## 8. Executing Commands (with Deduplication)

### Java Pattern (using AMOApplication wrapper)
```java
// Execute commands through slot_out to beyond
while (slot_out <= lastNonEmpty()) {
    if (status(slot_out) == PaxosLogSlotStatus.CHOSEN) {
        GenericAMOCommand cmd = 
            (GenericAMOCommand) decisions.get(slot_out).command;
        
        GenericAMOResult result = app.execute(cmd);
        
        // Send reply to client
        GenericAMOResult reply = new GenericAMOResult(cmd.seq_num, result.result);
        send(new PaxosReply(reply), cmd.client);
        
        slot_out++;
    } else {
        break;  // Can't execute - not consecutive chosen
    }
}
```

### Rust Pattern
```rust
fn execute_commands(&mut self, out: &mut Out<Self>) {
    while self.slot_out <= self.last_non_empty() {
        match self.status(self.slot_out) {
            PaxosLogSlotStatus::Chosen => {
                if let Some((_, cmd)) = self.decisions.get(&self.slot_out) {
                    let result = self.app.execute(cmd.clone());
                    
                    // Send reply to client
                    out.send(
                        GenericMsg::PaxosReply(PaxosReply { result }),
                        cmd.client.clone(),
                    );
                    
                    self.executed_through = self.slot_out;
                    self.slot_out += 1;
                } else {
                    break;
                }
            }
            _ => break,  // Not chosen, stop here
        }
    }
}
```

**Key Differences:**
- Pattern match on `PaxosLogSlotStatus::Chosen`
- Use `if let` to safely extract values from `BTreeMap`
- Track `executed_through` separately for leader state sharing
- `GenericAMOResult` already includes `seq_num` (no need to rewrap)

---

## 9. Timer Handling Pattern

### Java Pattern
```java
@Override
public void onTimer(Timer t) {
    if (t instanceof HeartbeatCheckTimer) {
        onHeartbeatCheckTimer((HeartbeatCheckTimer) t);
    } else if (t instanceof HeartbeatTimer) {
        onHeartbeatTimer((HeartbeatTimer) t);
    } else if (t instanceof ClientTimer) {
        onClientTimer((ClientTimer) t);
    }
}

private void onHeartbeatCheckTimer(HeartbeatCheckTimer t) {
    if (!leaderIsActive) {
        // No heartbeat received - start Phase 1
        ballotLeader.seq_num++;
        broadcastOtherServers(new Prepare(ballotLeader));
        set(new HeartbeatCheckTimer(null), HEARTBEAT_CHECK_MILLIS);
    }
}

private void onHeartbeatTimer(HeartbeatTimer t) {
    if (ballotLeader.isHighestBallot()) {
        // I'm leader - send heartbeat
        broadcastOtherServers(new Heartbeat(ballotLeader, slot_out - 1, decisions));
        set(new HeartbeatTimer(null), HEARTBEAT_MILLIS);
    }
}
```

### Rust Pattern
```rust
fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
    match timer {
        TimerMsg::HeartbeatCheckTimer(_) => self.on_heartbeat_check_timer(out),
        TimerMsg::HeartbeatTimer(_) => self.on_heartbeat_timer(out),
        TimerMsg::PaxosTimer(_) => self.on_paxos_timer(out),
        TimerMsg::ClientTimer(_) => self.on_client_timer(out),
    }
}

fn on_heartbeat_check_timer(&mut self, out: &mut Out<Self>) {
    if !self.leader_active {
        // Didn't receive heartbeat - start Phase 1
        self.ballot.seq_num += 1;
        
        for server in &self.servers {
            if server != &self.address {
                out.send(
                    GenericMsg::Prepare(Prepare {
                        ballot: self.ballot.clone(),
                    }),
                    server.clone(),
                );
            }
        }
        
        out.set_timer(TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer), HEARTBEAT_CHECK_MS);
    }
}

fn on_heartbeat_timer(&mut self, out: &mut Out<Self>) {
    if self.is_leader() {
        // Send heartbeat to all servers
        let log_subset: BTreeMap<u64, GenericAMOCommand<A::Command>> = 
            self.decisions
                .iter()
                .map(|(slot, (_, cmd))| (*slot, cmd.clone()))
                .collect();
        
        for server in &self.servers {
            out.send(
                GenericMsg::Heartbeat(Heartbeat {
                    ballot: self.ballot.clone(),
                    executed_through: self.executed_through,
                    log: log_subset.clone(),
                }),
                server.clone(),
            );
        }
        
        out.set_timer(TimerMsg::HeartbeatTimer(HeartbeatTimer), HEARTBEAT_MS);
    }
}
```

**Key Differences:**
- Enum pattern matching vs `instanceof`
- Helper methods take `out` parameter for sending/setting timers
- `ballot.seq_num += 1` updates value in-place (Rust allows mut fields)
- Log transmission extracts from `decisions` map on-the-fly

---

## 10. Simple Client Implementation

### Java Pattern (PaxosClient)
```java
@Override
public synchronized void sendCommand(Command operation) {
    this.pending_seq_num++;
    GenericAMOCommand cmd = new GenericAMOCommand(
        this.address,
        this.pending_seq_num,
        operation
    );
    this.pending = cmd;
    
    for (Address server : servers) {
        send(new PaxosRequest(cmd), server);
    }
    
    set(new ClientTimer(null), CLIENT_RETRY_MILLIS);
}

private synchronized void handlePaxosReply(PaxosReply m, Address sender) {
    if (m.result.seq_num == this.pending_seq_num) {
        this.result = m.result.result;
    }
}

private synchronized void onClientTimer(ClientTimer t) {
    if (this.result == null) {
        // Resend
        for (Address server : servers) {
            send(new PaxosRequest(this.pending), server);
        }
        set(new ClientTimer(null), CLIENT_RETRY_MILLIS);
    }
}
```

### Rust Pattern
```rust
impl Client for PaxosClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, cmd: KvCommand, out: &mut Out<Self>) {
        self.seq_num += 1;
        
        let amo_cmd = GenericAMOCommand {
            client: self.address.clone(),
            seq_num: self.seq_num,
            command: cmd,
        };
        
        self.pending = Some(amo_cmd.clone());
        
        for server in &self.servers {
            out.send(
                GenericMsg::PaxosRequest(PaxosRequest {
                    command: amo_cmd.clone(),
                }),
                server.clone(),
            );
        }
        
        out.set_timer(
            TimerMsg::ClientTimer(ClientTimer),
            CLIENT_RETRY_MS,
        );
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.take()
    }
}

impl Node for PaxosClient {
    // ...
    
    fn handle(&mut self, msg: GenericMsg<KvCommand, KvResult>, _from: Address, _out: &mut Out<Self>) {
        match msg {
            GenericMsg::PaxosReply(reply) => {
                if reply.result.seq_num == self.seq_num {
                    self.result = Some(reply.result.result);
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::ClientTimer(_) => {
                if self.result.is_none() {
                    // Resend pending command
                    if let Some(ref cmd) = self.pending {
                        for server in &self.servers {
                            out.send(
                                GenericMsg::PaxosRequest(PaxosRequest {
                                    command: cmd.clone(),
                                }),
                                server.clone(),
                            );
                        }
                    }
                    out.set_timer(
                        TimerMsg::ClientTimer(ClientTimer),
                        CLIENT_RETRY_MS,
                    );
                }
            }
            _ => {}
        }
    }
}
```

**Key Differences:**
- `Option<T>` for `pending` and `result` (no null)
- `.take()` in `get_result()` to consume the value
- `.is_some()` and `.is_none()` for existence checks
- `if let Some(ref cmd)` to borrow inside pattern
- No `synchronized` (Rust has compile-time thread safety)

---

## Summary: Java→Rust Translation Patterns

| Java Pattern | Rust Equivalent | Notes |
|---|---|---|
| `null` | `Option<T>` | Use `.is_none()`, `.is_some()`, pattern matching |
| `if (x instanceof Y)` | `match` enum arm | Type-safe, exhaustive |
| `.equals()` | `==` operator | Derive `PartialEq` |
| `HashMap` | `HashMap` or `BTreeMap` | BTreeMap for ordered iteration |
| `Set<T>` | `HashSet<T>` | Same semantics |
| `Queue<T>` | `VecDeque<T>` | FIFO, efficient push/pop |
| Array loops | `for x in &vec` | Iterator or explicit loop |
| `synchronized` | Rust ownership | Compile-time safety |
| Casting | Pattern matching | Type-safe at compile time |
| `send(msg)` | `out.send(msg)` | Thread explicit via `Out` parameter |
| `set(timer)` | `out.set_timer(timer)` | Same pattern |
| Entry creation | `.entry().or_insert()` | Idiomatic Rust for "get or create" |

---

## Critical Success Points

1. **Ballot Comparison**: Ensure `Ord` implementation is correct (seq_num first, then address)
2. **Majority Calculation**: `count > servers.len() / 2` (not `>=`)
3. **Cloning Policy**: Clone on send; don't clone in loops unless needed
4. **Option Handling**: Leverage pattern matching; avoid `.unwrap()` unless safe
5. **Trait Bounds**: Generic code must specify `A: PaxosApp`, `C: PaxosCommand`, etc.

---

All the test suite logic in `tests/lab3_tests.rs` is framework-agnostic, so passing tests verifies correctness across Java and Rust implementations.
