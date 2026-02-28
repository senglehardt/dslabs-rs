//! Lab 3 test suite: Paxos-based Replicated KV Store.
//!
//! Tests that exercise reference implementations via the model checker,
//! plus basic skeleton compilation checks. Student stubs contain `todo!()`
//! so tests that directly invoke student code will panic — that's expected.

use std::collections::BTreeMap;

use checker::search::SearchResult;
use checker::search_state::{NodeBox, SearchState};
use checker::{
    assert_no_violation, run_search, KvPutGetWorkload, KvResult, SearchConfig,
    StatePredicate, Workload,
};
use framework::{Address, Node, Out};
use lab3::{
    AMOApplication, AMOCommand, AMOResult, Accept, Accepted, Ballot, ClientTimer, Decide,
    Heartbeat, HeartbeatCheckTimer, HeartbeatReply, HeartbeatTimer, KVStore, Msg, PaxosClient,
    PaxosLogSlotStatus, PaxosReply, PaxosRequest, PaxosServer, Prepare, Promise,
    TimerMsg, CLIENT_RETRY_MS, HEARTBEAT_CHECK_MS, HEARTBEAT_MS,
};

// ---------------------------------------------------------------------------
// LogEntry — internal type for RefPaxosServer log
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct LogEntry {
    status: PaxosLogSlotStatus,
    ballot: Ballot,
    command: AMOCommand,
}

// ---------------------------------------------------------------------------
// RefPaxosServer — correct multi-Paxos implementation (for BFS tests only)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RefPaxosServer {
    address: Address,
    servers: Vec<Address>,
    app: AMOApplication,

    // Leader election state
    current_ballot: Ballot,
    leader: Option<Address>,
    is_leader: bool,

    // Log state
    log: BTreeMap<u64, LogEntry>,
    first_non_cleared: u64,
    next_slot: u64,
    executed_through: u64,

    // Phase 1 state (when running as leader candidate)
    promises: BTreeMap<u64, (Ballot, AMOCommand)>,
    promise_count: usize,

    // Phase 2 state
    accepted_counts: BTreeMap<u64, usize>,

    // Heartbeat
    heartbeat_seen: bool,
    follower_exec: BTreeMap<Address, u64>,
}

impl RefPaxosServer {
    fn new(address: Address, servers: Vec<Address>) -> Self {
        RefPaxosServer {
            address,
            servers,
            app: AMOApplication::new(KVStore::new()),
            current_ballot: Ballot {
                num: 0,
                address: Address::new(""),
            },
            leader: None,
            is_leader: false,
            log: BTreeMap::new(),
            first_non_cleared: 1,
            next_slot: 1,
            executed_through: 0,
            promises: BTreeMap::new(),
            promise_count: 0,
            accepted_counts: BTreeMap::new(),
            heartbeat_seen: false,
            follower_exec: BTreeMap::new(),
        }
    }

    fn majority(&self) -> usize {
        self.servers.len() / 2 + 1
    }

    /// Execute all consecutive chosen slots starting from executed_through + 1.
    fn execute_log(&mut self, out: &mut Out<Self>) {
        loop {
            let next = self.executed_through + 1;
            if let Some(entry) = self.log.get(&next) {
                if entry.status == PaxosLogSlotStatus::Chosen {
                    let result = self.app.execute(entry.command.clone());
                    // Send reply to client
                    out.send(
                        entry.command.client.clone(),
                        Msg::PaxosReply(PaxosReply {
                            result,
                        }),
                    );
                    self.executed_through = next;
                } else {
                    break;
                }
            } else {
                break;
            }
        }
    }

    /// Become leader: start phase 1 by sending Prepare to all.
    fn become_leader_candidate(&mut self, out: &mut Out<Self>) {
        let new_num = self.current_ballot.num + 1;
        self.current_ballot = Ballot {
            num: new_num,
            address: self.address.clone(),
        };
        self.is_leader = false;
        self.leader = Some(self.address.clone());
        self.promise_count = 0;
        self.promises = BTreeMap::new();
        self.accepted_counts = BTreeMap::new();

        for server in &self.servers.clone() {
            out.send(
                server.clone(),
                Msg::Prepare(Prepare {
                    ballot: self.current_ballot.clone(),
                }),
            );
        }
    }

    /// Propose a command in the next available slot (Phase 2).
    fn propose(&mut self, cmd: AMOCommand, out: &mut Out<Self>) {
        if !self.is_leader {
            return;
        }

        // Check AMO dedup
        if self.app.already_executed(&cmd) {
            let cached = self.app.last_results.get(&cmd.client).unwrap().clone();
            out.send(
                cmd.client.clone(),
                Msg::PaxosReply(PaxosReply { result: cached }),
            );
            return;
        }

        // Check if this command is already pending in the log
        for entry in self.log.values() {
            if entry.command == cmd
                && (entry.status == PaxosLogSlotStatus::Accepted
                    || entry.status == PaxosLogSlotStatus::Chosen)
            {
                return; // Already in log
            }
        }

        let slot = self.next_slot;
        self.next_slot += 1;

        let entry = LogEntry {
            status: PaxosLogSlotStatus::Accepted,
            ballot: self.current_ballot.clone(),
            command: cmd.clone(),
        };
        self.log.insert(slot, entry);
        self.accepted_counts.insert(slot, 1); // Self-accept

        for server in &self.servers.clone() {
            if server != &self.address {
                out.send(
                    server.clone(),
                    Msg::Accept(Accept {
                        ballot: self.current_ballot.clone(),
                        slot,
                        command: cmd.clone(),
                    }),
                );
            }
        }

        // Check if single-server (majority of 1)
        if self.majority() <= 1 {
            self.decide_slot(slot, cmd, out);
        }
    }

    fn decide_slot(&mut self, slot: u64, command: AMOCommand, out: &mut Out<Self>) {
        if let Some(entry) = self.log.get_mut(&slot) {
            entry.status = PaxosLogSlotStatus::Chosen;
        } else {
            self.log.insert(
                slot,
                LogEntry {
                    status: PaxosLogSlotStatus::Chosen,
                    ballot: self.current_ballot.clone(),
                    command: command.clone(),
                },
            );
        }

        // Notify all servers
        for server in &self.servers.clone() {
            if server != &self.address {
                out.send(
                    server.clone(),
                    Msg::Decide(Decide {
                        slot,
                        command: command.clone(),
                    }),
                );
            }
        }

        self.execute_log(out);
    }

    fn garbage_collect(&mut self) {
        if self.follower_exec.len() < self.servers.len() - 1 {
            return;
        }
        let min_exec = self
            .follower_exec
            .values()
            .copied()
            .min()
            .unwrap_or(0)
            .min(self.executed_through);
        let to_clear: Vec<u64> = self
            .log
            .keys()
            .copied()
            .filter(|&s| s <= min_exec)
            .collect();
        for slot in to_clear {
            if let Some(entry) = self.log.get_mut(&slot) {
                entry.status = PaxosLogSlotStatus::Cleared;
            }
        }
        if min_exec >= self.first_non_cleared {
            self.first_non_cleared = min_exec + 1;
        }
    }
}

impl Node for RefPaxosServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        // Start as leader candidate with ballot (1, self.address).
        self.current_ballot = Ballot {
            num: 1,
            address: self.address.clone(),
        };
        self.leader = None;
        self.is_leader = false;
        self.promise_count = 0;
        self.promises = BTreeMap::new();

        // Send Prepare to all (including self)
        for server in &self.servers.clone() {
            out.send(
                server.clone(),
                Msg::Prepare(Prepare {
                    ballot: self.current_ballot.clone(),
                }),
            );
        }

        // Set heartbeat check timer (for followers)
        out.set_timer(
            TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer),
            HEARTBEAT_CHECK_MS,
            HEARTBEAT_CHECK_MS,
        );
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::PaxosRequest(req) => {
                if self.is_leader {
                    self.propose(req.command, out);
                }
                // If not leader, silently drop — client will retry.
            }

            Msg::Prepare(prepare) => {
                if prepare.ballot >= self.current_ballot {
                    self.current_ballot = prepare.ballot.clone();
                    self.is_leader = false;
                    self.leader = Some(from.clone());

                    // Build accepted map: all non-cleared log entries
                    let mut accepted = BTreeMap::new();
                    for (&slot, entry) in &self.log {
                        if entry.status == PaxosLogSlotStatus::Accepted
                            || entry.status == PaxosLogSlotStatus::Chosen
                        {
                            accepted.insert(slot, (entry.ballot.clone(), entry.command.clone()));
                        }
                    }

                    out.send(
                        from,
                        Msg::Promise(Promise {
                            ballot: self.current_ballot.clone(),
                            accepted,
                        }),
                    );
                }
            }

            Msg::Promise(promise) => {
                if promise.ballot != self.current_ballot
                    || promise.ballot.address != self.address
                    || self.is_leader
                {
                    return;
                }

                self.promise_count += 1;

                // Merge accepted entries — keep highest ballot for each slot
                for (slot, (ballot, cmd)) in &promise.accepted {
                    let dominated = self.promises.get(slot).map_or(true, |(b, _)| ballot > b);
                    if dominated {
                        self.promises.insert(*slot, (ballot.clone(), cmd.clone()));
                    }
                }

                if self.promise_count >= self.majority() {
                    // Become leader!
                    self.is_leader = true;
                    self.leader = Some(self.address.clone());

                    // Re-propose all accepted-but-not-chosen entries from promises
                    let accepted_entries: BTreeMap<u64, (Ballot, AMOCommand)> =
                        std::mem::take(&mut self.promises);

                    // Update next_slot
                    if let Some(&max_slot) = accepted_entries.keys().max() {
                        if max_slot >= self.next_slot {
                            self.next_slot = max_slot + 1;
                        }
                    }

                    for (slot, (_ballot, cmd)) in accepted_entries {
                        // Re-propose in the same slot
                        let entry = LogEntry {
                            status: PaxosLogSlotStatus::Accepted,
                            ballot: self.current_ballot.clone(),
                            command: cmd.clone(),
                        };
                        self.log.insert(slot, entry);
                        self.accepted_counts.insert(slot, 1);

                        for server in &self.servers.clone() {
                            if server != &self.address {
                                out.send(
                                    server.clone(),
                                    Msg::Accept(Accept {
                                        ballot: self.current_ballot.clone(),
                                        slot,
                                        command: cmd.clone(),
                                    }),
                                );
                            }
                        }

                        if self.majority() <= 1 {
                            self.decide_slot(slot, cmd, out);
                        }
                    }

                    // Start heartbeat timer
                    out.set_timer(
                        TimerMsg::HeartbeatTimer(HeartbeatTimer),
                        HEARTBEAT_MS,
                        HEARTBEAT_MS,
                    );
                }
            }

            Msg::Accept(accept) => {
                if accept.ballot >= self.current_ballot {
                    self.current_ballot = accept.ballot.clone();

                    let should_accept = self
                        .log
                        .get(&accept.slot)
                        .map_or(true, |e| e.status != PaxosLogSlotStatus::Chosen);

                    if should_accept {
                        self.log.insert(
                            accept.slot,
                            LogEntry {
                                status: PaxosLogSlotStatus::Accepted,
                                ballot: accept.ballot.clone(),
                                command: accept.command,
                            },
                        );
                        if accept.slot >= self.next_slot {
                            self.next_slot = accept.slot + 1;
                        }
                    }

                    out.send(
                        from,
                        Msg::Accepted(Accepted {
                            ballot: accept.ballot,
                            slot: accept.slot,
                        }),
                    );
                }
            }

            Msg::Accepted(accepted) => {
                if !self.is_leader || accepted.ballot != self.current_ballot {
                    return;
                }

                let count = self.accepted_counts.entry(accepted.slot).or_insert(0);
                *count += 1;

                let count_val = *count;
                if count_val >= self.majority() {
                    // Check not already chosen
                    let already_chosen = self
                        .log
                        .get(&accepted.slot)
                        .map_or(false, |e| e.status == PaxosLogSlotStatus::Chosen);
                    if !already_chosen {
                        if let Some(entry) = self.log.get(&accepted.slot) {
                            let cmd = entry.command.clone();
                            self.decide_slot(accepted.slot, cmd, out);
                        }
                    }
                }
            }

            Msg::Decide(decide) => {
                let entry = LogEntry {
                    status: PaxosLogSlotStatus::Chosen,
                    ballot: self.current_ballot.clone(),
                    command: decide.command,
                };
                self.log.insert(decide.slot, entry);
                if decide.slot >= self.next_slot {
                    self.next_slot = decide.slot + 1;
                }
                self.execute_log(out);
            }

            Msg::Heartbeat(heartbeat) => {
                if heartbeat.ballot >= self.current_ballot {
                    self.current_ballot = heartbeat.ballot.clone();
                    self.leader = Some(from.clone());
                    self.is_leader = false;
                    self.heartbeat_seen = true;

                    // Merge decided entries from leader's log
                    for (slot, cmd) in &heartbeat.log {
                        let dominated = self
                            .log
                            .get(slot)
                            .map_or(true, |e| e.status != PaxosLogSlotStatus::Chosen);
                        if dominated {
                            self.log.insert(
                                *slot,
                                LogEntry {
                                    status: PaxosLogSlotStatus::Chosen,
                                    ballot: heartbeat.ballot.clone(),
                                    command: cmd.clone(),
                                },
                            );
                            if *slot >= self.next_slot {
                                self.next_slot = slot + 1;
                            }
                        }
                    }

                    self.execute_log(out);

                    out.send(
                        from,
                        Msg::HeartbeatReply(HeartbeatReply {
                            ballot: self.current_ballot.clone(),
                            executed_through: self.executed_through,
                        }),
                    );
                }
            }

            Msg::HeartbeatReply(reply) => {
                if self.is_leader && reply.ballot == self.current_ballot {
                    self.follower_exec.insert(from, reply.executed_through);
                    self.garbage_collect();
                }
            }

            Msg::PaxosReply(_) => {
                // Server doesn't handle client replies.
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::HeartbeatTimer(t) => {
                if self.is_leader {
                    // Build log of decided entries for heartbeat
                    let mut decided_log = BTreeMap::new();
                    for (&slot, entry) in &self.log {
                        if entry.status == PaxosLogSlotStatus::Chosen {
                            decided_log.insert(slot, entry.command.clone());
                        }
                    }

                    for server in &self.servers.clone() {
                        if server != &self.address {
                            out.send(
                                server.clone(),
                                Msg::Heartbeat(Heartbeat {
                                    ballot: self.current_ballot.clone(),
                                    executed_through: self.executed_through,
                                    log: decided_log.clone(),
                                }),
                            );
                        }
                    }

                    out.set_timer(TimerMsg::HeartbeatTimer(t), HEARTBEAT_MS, HEARTBEAT_MS);
                }
            }

            TimerMsg::HeartbeatCheckTimer(t) => {
                if !self.is_leader {
                    if !self.heartbeat_seen {
                        // No heartbeat from leader — try to become leader
                        self.become_leader_candidate(out);
                    }
                    self.heartbeat_seen = false;
                }
                out.set_timer(
                    TimerMsg::HeartbeatCheckTimer(t),
                    HEARTBEAT_CHECK_MS,
                    HEARTBEAT_CHECK_MS,
                );
            }

            TimerMsg::PaxosTimer(_) => {
                // Not used in reference implementation.
            }

            TimerMsg::ClientTimer(_) => {
                // Server doesn't use client timers.
            }
        }
    }
}

// ---------------------------------------------------------------------------
// WorkloadPaxosClient — self-driving client that embeds its workload
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WorkloadPaxosClient {
    address: Address,
    servers: Vec<Address>,
    workload: KvPutGetWorkload,
    seq_num: u64,
    pending: Option<AMOCommand>,
    result: Option<KvResult>,
    done: bool,
}

impl WorkloadPaxosClient {
    fn new(address: Address, servers: Vec<Address>, workload: KvPutGetWorkload) -> Self {
        WorkloadPaxosClient {
            address,
            servers,
            workload,
            seq_num: 0,
            pending: None,
            result: None,
            done: false,
        }
    }

    fn send_next_command(&mut self, out: &mut Out<Self>) {
        if let Some(cmd) = self.workload.next_command() {
            self.seq_num += 1;
            let amo_cmd = AMOCommand {
                client: self.address.clone(),
                seq_num: self.seq_num,
                command: cmd,
            };
            self.pending = Some(amo_cmd.clone());
            self.result = None;

            // Broadcast PaxosRequest to all servers.
            for server in &self.servers {
                out.send(
                    server.clone(),
                    Msg::PaxosRequest(PaxosRequest {
                        command: amo_cmd.clone(),
                    }),
                );
            }

            out.set_timer(
                TimerMsg::ClientTimer(ClientTimer),
                CLIENT_RETRY_MS,
                CLIENT_RETRY_MS * 2,
            );
        } else {
            self.done = true;
        }
    }
}

impl Node for WorkloadPaxosClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        self.send_next_command(out);
    }

    fn handle(&mut self, msg: Msg, _from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::PaxosReply(reply) => {
                if let Some(ref p) = self.pending {
                    if reply.result.seq_num == p.seq_num {
                        // Advance workload with the result.
                        self.workload.on_result(reply.result.result.clone());
                        self.result = Some(reply.result.result);
                        self.pending = None;
                        // Send next command.
                        self.send_next_command(out);
                    }
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::ClientTimer(ct) = timer {
            if let Some(ref p) = self.pending {
                // Resend to all servers.
                for server in &self.servers.clone() {
                    out.send(
                        server.clone(),
                        Msg::PaxosRequest(PaxosRequest { command: p.clone() }),
                    );
                }
                out.set_timer(
                    TimerMsg::ClientTimer(ct),
                    CLIENT_RETRY_MS,
                    CLIENT_RETRY_MS * 2,
                );
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helper: build search state with ref Paxos servers + clients
// ---------------------------------------------------------------------------

fn make_search_state(
    num_servers: usize,
    num_clients: usize,
    workload: KvPutGetWorkload,
) -> SearchState {
    let server_addrs: Vec<Address> = (1..=num_servers)
        .map(|i| Address::new(format!("s{}", i)))
        .collect();

    let mut nodes: Vec<(Address, NodeBox)> = Vec::new();

    for addr in &server_addrs {
        nodes.push((
            addr.clone(),
            NodeBox::new(RefPaxosServer::new(addr.clone(), server_addrs.clone())),
        ));
    }

    for i in 1..=num_clients {
        let client_addr = Address::new(format!("c{}", i));
        nodes.push((
            client_addr.clone(),
            NodeBox::new(WorkloadPaxosClient::new(
                client_addr,
                server_addrs.clone(),
                workload.clone(),
            )),
        ));
    }

    SearchState::new(nodes)
}

// ---------------------------------------------------------------------------
// Helper: make search state with partitioned network (subset of servers)
// ---------------------------------------------------------------------------

fn make_partitioned_search_state(
    total_servers: usize,
    reachable_server_indices: &[usize], // 1-indexed
    num_clients: usize,
    workload: KvPutGetWorkload,
) -> SearchState {
    // All server addresses (needed for server config)
    let all_server_addrs: Vec<Address> = (1..=total_servers)
        .map(|i| Address::new(format!("s{}", i)))
        .collect();

    // Only include reachable servers
    let reachable_addrs: Vec<Address> = reachable_server_indices
        .iter()
        .map(|&i| all_server_addrs[i - 1].clone())
        .collect();

    let mut nodes: Vec<(Address, NodeBox)> = Vec::new();

    for addr in &reachable_addrs {
        nodes.push((
            addr.clone(),
            NodeBox::new(RefPaxosServer::new(addr.clone(), all_server_addrs.clone())),
        ));
    }

    for i in 1..=num_clients {
        let client_addr = Address::new(format!("c{}", i));
        nodes.push((
            client_addr.clone(),
            NodeBox::new(WorkloadPaxosClient::new(
                client_addr,
                reachable_addrs.clone(),
                workload.clone(),
            )),
        ));
    }

    SearchState::new(nodes)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Skeleton compiles and basic field access works.
#[test]
fn test_skeleton_compiles() {
    let server = PaxosServer::new(Address::new("s1"), vec![Address::new("s1")]);
    let client = PaxosClient::new(Address::new("c1"), vec![Address::new("s1")]);

    assert_eq!(server.status(1), PaxosLogSlotStatus::Empty);
    assert_eq!(server.command(1), None);
    assert_eq!(server.first_non_cleared(), 1);
    assert_eq!(server.last_non_empty(), 0);

    assert!(client.pending.is_none());
    assert!(client.result.is_none());
    assert_eq!(client.seq_num, 0);
}

/// 1-server Paxos, single client: BFS should exhaust.
#[test]
fn test_ref_single_server_basic() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    let initial = make_search_state(1, 1, workload);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(10),
        use_dfs: false,
    });

    match result {
        SearchResult::Exhausted { states_explored } => {
            assert!(
                states_explored > 1,
                "Expected more than 1 state explored, got {}",
                states_explored
            );
        }
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            panic!("Unexpected violation: {}", violated_invariant);
        }
    }
}

/// 3 servers, 1 client: DFS should explore without violations.
#[test]
fn test_ref_three_servers_basic() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    let initial = make_search_state(3, 1, workload);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(6),
        use_dfs: true,
    });

    match result {
        SearchResult::Exhausted { states_explored } => {
            assert!(
                states_explored > 1,
                "Expected more than 1 state explored, got {}",
                states_explored
            );
        }
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            panic!("Unexpected violation: {}", violated_invariant);
        }
    }
}

/// 3 servers, 1 client: BFS with logs_consistent invariant.
#[test]
fn test_ref_logs_consistent() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    let initial = make_search_state(3, 1, workload);

    let logs_consistent = StatePredicate::new("Logs consistent", |state: &SearchState| {
        // For each slot, check no two servers have different CHOSEN commands.
        let mut chosen: BTreeMap<u64, AMOCommand> = BTreeMap::new();
        for node_box in state.nodes.values() {
            if let Some(server) = node_box.as_any().downcast_ref::<RefPaxosServer>() {
                for (slot, entry) in &server.log {
                    if entry.status == PaxosLogSlotStatus::Chosen {
                        if let Some(prev) = chosen.get(slot) {
                            if prev != &entry.command {
                                return false;
                            }
                        } else {
                            chosen.insert(*slot, entry.command.clone());
                        }
                    }
                }
            }
        }
        true
    });

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![logs_consistent],
        max_depth: Some(6),
        use_dfs: true,
    });

    assert_no_violation!(result);
}

/// 5 servers partitioned to 2: no slot should be CHOSEN.
#[test]
fn test_ref_majority_required() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    // Only servers 1 and 2 are reachable (minority of 5)
    let initial = make_partitioned_search_state(5, &[1, 2], 1, workload);

    let none_decided = StatePredicate::new("None decided", |state: &SearchState| {
        for node_box in state.nodes.values() {
            if let Some(server) = node_box.as_any().downcast_ref::<RefPaxosServer>() {
                for entry in server.log.values() {
                    if entry.status == PaxosLogSlotStatus::Chosen {
                        return false;
                    }
                }
            }
        }
        true
    });

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![none_decided],
        max_depth: Some(6),
        use_dfs: true,
    });

    assert_no_violation!(result);
}

/// 5 servers partitioned to 3 (majority): client should complete.
#[test]
fn test_ref_majority_sufficient() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    // Servers 1, 2, 3 are reachable (majority of 5)
    let initial = make_partitioned_search_state(5, &[1, 2, 3], 1, workload);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(6),
        use_dfs: true,
    });

    // With a majority, the search should find states where the client completes.
    // We just check no violations and it explored more than 1 state.
    match result {
        SearchResult::Exhausted { states_explored } => {
            assert!(
                states_explored > 1,
                "Expected more than 1 state explored, got {}",
                states_explored
            );
        }
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            panic!("Unexpected violation: {}", violated_invariant);
        }
    }
}

/// BrokenPaxosServer that replies with wrong seq_num: invariant violation detected.
#[test]
fn test_broken_server_detected() {
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct BrokenPaxosServer {
        address: Address,
        servers: Vec<Address>,
        counter: u64,
    }

    impl Node for BrokenPaxosServer {
        type Msg = Msg;
        type Timer = TimerMsg;

        fn init(&mut self, _out: &mut Out<Self>) {
            // No init needed.
        }

        fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
            match msg {
                Msg::PaxosRequest(_req) => {
                    // Reply with a unique wrong seq_num each time.
                    self.counter += 1;
                    out.send(
                        from,
                        Msg::PaxosReply(PaxosReply {
                            result: AMOResult {
                                seq_num: 1000 + self.counter,
                                result: KvResult::Ok,
                            },
                        }),
                    );
                }
                Msg::Prepare(prepare) => {
                    // Respond to prepare to participate
                    out.send(
                        from,
                        Msg::Promise(Promise {
                            ballot: prepare.ballot,
                            accepted: BTreeMap::new(),
                        }),
                    );
                }
                _ => {}
            }
        }

        fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {}
    }

    let s1_addr = Address::new("s1");
    let c1_addr = Address::new("c1");
    let workload = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);

    let initial = SearchState::new(vec![
        (
            s1_addr.clone(),
            NodeBox::new(BrokenPaxosServer {
                address: s1_addr.clone(),
                servers: vec![s1_addr.clone()],
                counter: 0,
            }),
        ),
        (
            c1_addr.clone(),
            NodeBox::new(WorkloadPaxosClient::new(c1_addr, vec![s1_addr], workload)),
        ),
    ]);

    // The client will keep retrying, growing the network with unique replies.
    let network_bounded = StatePredicate::new("network stays bounded", |s: &SearchState| {
        s.network.len() <= 10
    });

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![network_bounded],
        max_depth: Some(20),
        use_dfs: true,
    });

    match result {
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            assert_eq!(violated_invariant, "network stays bounded");
        }
        SearchResult::Exhausted { .. } => {
            panic!("Expected invariant violation, but search exhausted");
        }
    }
}
