//! Lab 3 graded test suite: Paxos-based Replicated KV Store.
//!
//! These tests run against the **student's** `PaxosServer` and `PaxosClient`
//! implementations (the `todo!()` stubs in `src/lib.rs`).
//!
//! Tests mirror the Java `PaxosTest.java` graded suite:
//!   - test01–test11: live runner tests (correctness, partitions, throughput)
//!   - test12–test15: unreliable network variants
//!   - test16–test19: long-running partition/repartition tests
//!   - test20–test22: BFS model-checker tests
//!   - test23–test24: directed BFS (simplified)
//!   - test25–test26: DFS random search
//!   - test27: singleton Paxos
//!
//! All tests marked `#[ignore = "requires student implementation"]` will panic
//! until the student fills in the `todo!()` stubs — that is expected.

use framework::Application;
use std::collections::BTreeMap;
use std::time::{Duration, Instant};

use checker::search_state::{NodeBox, SearchState};
use checker::{
    KvCommand, KvResult, SearchConfig, SearchEventPolicy, SearchResult, SearchStrategy,
    StatePredicate, assert_no_violation, run_search,
};
use framework::{Address, Client, Node, Out};
use lab3::{AMOCommand, Msg, PaxosClient, PaxosLogSlotStatus, PaxosServer, TimerMsg};
use runner::{client_bridge::ClientBridge, network::Network, run_state::RunState};
use serde_json;

const SEARCH_SHORT_LIMIT: Duration = Duration::from_secs(15);
const SEARCH_MEDIUM_LIMIT: Duration = Duration::from_secs(30);

// ---------------------------------------------------------------------------
// Helpers
// ---------------------------------------------------------------------------

fn server_addr(i: usize) -> Address {
    Address::new(format!("server{}", i))
}

fn client_addr(i: usize) -> Address {
    Address::new(format!("client{}", i))
}

/// Build a `RunState` with `n` PaxosServers registered (not yet started).
/// Returns (RunState, Network, server addresses).
fn make_run_state(n: usize) -> (RunState, Network, Vec<Address>) {
    let servers: Vec<Address> = (1..=n).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }
    (rs, net, servers)
}

fn with_server<T>(rs: &RunState, addr: &Address, f: impl FnOnce(&PaxosServer) -> T) -> T {
    rs.with_node::<PaxosServer, _>(addr, f)
        .unwrap_or_else(|| panic!("server {:?} missing or wrong type", addr))
}

fn assert_markers_valid_stopped(rs: &RunState, servers: &[Address]) {
    for s in servers {
        let (nc, ne) = with_server(rs, s, |p| (p.first_non_cleared(), p.last_non_empty()));
        assert!(nc >= 1, "{:?} returned invalid first_non_cleared={}", s, nc);
        assert!(nc <= ne + 1, "{:?} returned nc={} > ne+1={}", s, nc, ne + 1);

        let st_nc = with_server(rs, s, |p| p.status(nc));
        assert_ne!(
            st_nc,
            PaxosLogSlotStatus::Cleared,
            "{:?} returned nc={} but slot is Cleared",
            s,
            nc
        );

        if ne > 0 {
            let st_ne = with_server(rs, s, |p| p.status(ne));
            assert_ne!(
                st_ne,
                PaxosLogSlotStatus::Empty,
                "{:?} returned ne={} but slot is Empty",
                s,
                ne
            );
        }

        if nc > 1 {
            let st_prev = with_server(rs, s, |p| p.status(nc - 1));
            assert_eq!(
                st_prev,
                PaxosLogSlotStatus::Cleared,
                "{:?} returned nc={} but previous slot not Cleared",
                s,
                nc
            );
        }

        let st_next = with_server(rs, s, |p| p.status(ne + 1));
        assert_eq!(
            st_next,
            PaxosLogSlotStatus::Empty,
            "{:?} returned ne={} but next slot not Empty",
            s,
            ne
        );
    }
}

fn assert_logs_consistent_all_slots_stopped(rs: &RunState, servers: &[Address]) {
    let max_ne = servers
        .iter()
        .map(|s| with_server(rs, s, |p| p.last_non_empty()))
        .max()
        .unwrap_or(0);

    for slot in 1..=max_ne {
        let mut chosen_cmd: Option<KvCommand> = None;

        for s in servers {
            let (nc, ne, status, cmd) = with_server(rs, s, |p| {
                (
                    p.first_non_cleared(),
                    p.last_non_empty(),
                    p.status(slot),
                    p.command(slot),
                )
            });

            if slot < nc {
                assert_eq!(
                    status,
                    PaxosLogSlotStatus::Cleared,
                    "{:?} slot {} should be Cleared because nc={}",
                    s,
                    slot,
                    nc
                );
            }
            if slot > ne {
                assert_eq!(
                    status,
                    PaxosLogSlotStatus::Empty,
                    "{:?} slot {} should be Empty because ne={}",
                    s,
                    slot,
                    ne
                );
            }

            match status {
                PaxosLogSlotStatus::Empty | PaxosLogSlotStatus::Cleared => {
                    assert!(
                        cmd.is_none(),
                        "{:?} slot {} has {:?} but non-null command {:?}",
                        s,
                        slot,
                        status,
                        cmd
                    );
                }
                PaxosLogSlotStatus::Accepted | PaxosLogSlotStatus::Chosen => {
                    assert!(
                        cmd.is_some(),
                        "{:?} slot {} has {:?} but null command",
                        s,
                        slot,
                        status
                    );
                }
            }

            if status == PaxosLogSlotStatus::Chosen {
                let c = cmd.expect("chosen slot must have command");
                if let Some(prev) = &chosen_cmd {
                    assert_eq!(
                        *prev, c,
                        "Two different commands chosen at slot {}", slot
                    );
                } else {
                    chosen_cmd = Some(c);
                }
            }
        }
    }
}

fn assert_append_tokens_once(actual: &str, tokens: &[String]) {
    for token in tokens {
        let needle = format!("[{}]", token);
        let count = actual.matches(&needle).count();
        assert_eq!(count, 1, "Token {} appears {} times", token, count);
    }
}

/// Serialize a KvCommand into a `Msg::PaxosRequest` JSON with AMO wrapper.
fn make_request_json(client: &Address, seq_num: u64, cmd: KvCommand) -> String {
    let amo_cmd = AMOCommand {
        client: client.clone(),
        seq_num,
        command: cmd,
    };
    let msg = Msg::PaxosRequest(lab3::PaxosRequest { command: amo_cmd });
    serde_json::to_string(&msg).expect("serialize request")
}

/// Send a request to all `servers` and wait up to `timeout` for a matching reply.
/// Retries every 50ms by re-broadcasting to all servers.
fn send_and_await(
    bridge: &ClientBridge,
    servers: &[Address],
    seq_num: u64,
    cmd: KvCommand,
    timeout: Duration,
) -> KvResult {
    let req_json = make_request_json(bridge.addr(), seq_num, cmd.clone());
    // Initial broadcast
    for s in servers {
        bridge.send(s.clone(), req_json.clone());
    }

    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            panic!(
                "Timed out waiting for result of {:?} (seq={})",
                cmd, seq_num
            );
        }
        let poll = remaining.min(Duration::from_millis(50));
        if let Some(json) = bridge.recv_timeout(poll) {
            if let Ok(Msg::PaxosReply(reply)) = serde_json::from_str::<Msg>(&json) {
                if reply.result.seq_num == seq_num {
                    return reply.result.result;
                }
            }
        }
        // Retry broadcast
        for s in servers {
            bridge.send(s.clone(), req_json.clone());
        }
    }
}

/// Build a `SearchState` with `n_servers` PaxosServers + `n_clients` SearchPaxosClients.
/// Each client is given a default Put+Get workload.
fn make_search_state(n_servers: usize, n_clients: usize) -> SearchState {
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let mut nodes: Vec<(Address, NodeBox)> = servers
        .iter()
        .map(|a| {
            (
                a.clone(),
                NodeBox::new(PaxosServer::new_kv(a.clone(), servers.clone())),
            )
        })
        .collect();
    let workload = vec![
        (
            KvCommand::Put {
                key: "key1".into(),
                value: "val1".into(),
            },
            Some(KvResult::Ok),
        ),
        (
            KvCommand::Get { key: "key1".into() },
            Some(KvResult::Value(Some("val1".into()))),
        ),
    ];
    for i in 1..=n_clients {
        let addr = client_addr(i);
        nodes.push((
            addr.clone(),
            NodeBox::new(SearchPaxosClient::new(
                addr,
                servers.clone(),
                workload.clone(),
            )),
        ));
    }
    SearchState::new(nodes)
}

/// Build a `SearchState` with `n_servers` PaxosServers and explicit per-client
/// workloads. `client_workloads[i]` is used for client `i + 1`.
fn make_search_state_with_workloads(
    n_servers: usize,
    client_workloads: Vec<Vec<(KvCommand, Option<KvResult>)>>,
) -> SearchState {
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let mut nodes: Vec<(Address, NodeBox)> = servers
        .iter()
        .map(|a| {
            (
                a.clone(),
                NodeBox::new(PaxosServer::new_kv(a.clone(), servers.clone())),
            )
        })
        .collect();

    for (i, workload) in client_workloads.into_iter().enumerate() {
        let addr = client_addr(i + 1);
        nodes.push((
            addr.clone(),
            NodeBox::new(SearchPaxosClient::new(addr, servers.clone(), workload)),
        ));
    }

    SearchState::new(nodes)
}

// ---------------------------------------------------------------------------
// SearchPaxosClient — self-driving PaxosClient wrapper for BFS model checking
// ---------------------------------------------------------------------------

/// Forward messages and timers from an `Out<PaxosClient>` into an `Out<SearchPaxosClient>`.
fn forward_paxos_out(inner_out: &mut Out<PaxosClient>, out: &mut Out<SearchPaxosClient>) {
    for env in inner_out.drain_messages() {
        out.send(env.to, env.msg);
    }
    for env in inner_out.drain_timers() {
        out.set_timer(env.timer, env.min_ms, env.max_ms);
    }
}

/// A self-driving wrapper around the student's `PaxosClient` for model checking.
///
/// Drives the student's PaxosClient through a sequence of KvCommands.
/// On init, issues the first command. When a result is received, advances
/// to the next command. Sets `result_was_wrong` flag (never panics) so the
/// `results_ok()` predicate can detect violations in BFS.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SearchPaxosClient {
    inner: PaxosClient,
    remaining: Vec<KvCommand>,
    /// Expected result for each command; `None` = skip check.
    expected: Vec<Option<KvResult>>,
    pub done: bool,
    /// Set to `true` if a received result didn't match the expected value.
    pub result_was_wrong: bool,
}

impl SearchPaxosClient {
    fn new(
        address: Address,
        servers: Vec<Address>,
        workload: Vec<(KvCommand, Option<KvResult>)>,
    ) -> Self {
        let (cmds, expected): (Vec<_>, Vec<_>) = workload.into_iter().unzip();
        SearchPaxosClient {
            inner: PaxosClient::new(address, servers),
            remaining: cmds,
            expected,
            done: false,
            result_was_wrong: false,
        }
    }
}

impl Node for SearchPaxosClient {
    type Msg = Msg;
    type Timer = TimerMsg<KvCommand>;

    fn init(&mut self, out: &mut Out<Self>) {
        let mut inner_out = Out::<PaxosClient>::new();
        self.inner.init(&mut inner_out);
        forward_paxos_out(&mut inner_out, out);

        if !self.remaining.is_empty() {
            let cmd = self.remaining[0].clone();
            let mut inner_out2 = Out::<PaxosClient>::new();
            self.inner.send_command(cmd, &mut inner_out2);
            forward_paxos_out(&mut inner_out2, out);
        } else {
            self.done = true;
        }
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        let mut inner_out = Out::<PaxosClient>::new();
        self.inner.handle(msg, from, &mut inner_out);
        forward_paxos_out(&mut inner_out, out);

        if self.inner.has_result() {
            if let Some(result) = self.inner.get_result() {
                // Check against expected, set flag if wrong.
                if let Some(expected_opt) = self.expected.first() {
                    if let Some(expected) = expected_opt {
                        if &result != expected {
                            self.result_was_wrong = true;
                        }
                    }
                }
                // Consume the result from inner client.
                self.inner.result = None;
                self.inner.pending = None;
                // Advance to next command.
                if !self.remaining.is_empty() {
                    self.remaining.remove(0);
                    self.expected.remove(0);
                }
                if self.remaining.is_empty() {
                    self.done = true;
                } else {
                    let cmd = self.remaining[0].clone();
                    let mut inner_out2 = Out::<PaxosClient>::new();
                    self.inner.send_command(cmd, &mut inner_out2);
                    forward_paxos_out(&mut inner_out2, out);
                }
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg<KvCommand>, out: &mut Out<Self>) {
        let mut inner_out = Out::<PaxosClient>::new();
        self.inner.on_timer(timer, &mut inner_out);
        forward_paxos_out(&mut inner_out, out);
    }
}

/// Invariant: every received result matches the expected value.
/// Recorded eagerly in `handle()` so the flag persists across BFS states.
fn results_ok() -> StatePredicate<SearchState> {
    StatePredicate::new("results ok", |s: &SearchState| {
        s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPaxosClient>()
                .map_or(true, |c| !c.result_was_wrong)
        })
    })
}

/// Goal predicate: all SearchPaxosClients have finished their command sequence.
fn clients_not_yet_done() -> StatePredicate<SearchState> {
    StatePredicate::new("clients not yet done", |s: &SearchState| {
        !s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPaxosClient>()
                .map_or(true, |c| c.done)
        })
    })
}

/// Check liveness: BFS must reach a state where all clients are done.
/// Panics if the state space is exhausted without any client finishing.
macro_rules! assert_goal_found {
    ($result:expr) => {
        match $result {
            checker::search::SearchResult::InvariantViolation {
                ref violated_invariant,
                ..
            } if violated_invariant == "clients not yet done" => {}
            checker::search::SearchResult::Exhausted { .. } => {
                panic!("Liveness check failed: state space exhausted but no client ever finished.");
            }
            checker::search::SearchResult::InvariantViolation {
                violated_invariant,
                trace,
            } => {
                let mut msg = format!(
                    "Unexpected invariant violation: {}\nTrace ({} steps):\n",
                    violated_invariant,
                    trace.len()
                );
                for (i, (step, _state)) in trace.iter().enumerate() {
                    msg.push_str(&format!("  Step {}: {:?}\n", i, step));
                }
                panic!("{}", msg);
            }
        }
    };
}

fn violation_state(result: SearchResult, expected_invariant: &str) -> SearchState {
    match result {
        SearchResult::InvariantViolation {
            violated_invariant,
            mut trace,
        } => {
            assert_eq!(
                violated_invariant, expected_invariant,
                "Expected violation of {}, got {}",
                expected_invariant, violated_invariant
            );
            trace
                .pop()
                .map(|(_, s)| s)
                .expect("invariant violation trace should include at least one state")
        }
        SearchResult::Exhausted { states_explored } => {
            panic!(
                "Expected invariant violation of {}, but search exhausted after {} states",
                expected_invariant, states_explored
            );
        }
    }
}

fn violation_or(result: SearchResult, fallback: SearchState) -> SearchState {
    match result {
        SearchResult::InvariantViolation { mut trace, .. } => trace
            .pop()
            .map(|(_, s)| s)
            .expect("invariant violation trace should include at least one state"),
        SearchResult::Exhausted { .. } => fallback,
    }
}

fn clients_done() -> StatePredicate<SearchState> {
    StatePredicate::new("clients done", |s: &SearchState| {
        s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPaxosClient>()
                .map_or(true, |c| c.done)
        })
    })
}

fn any_non_empty_slot(slot: u64) -> StatePredicate<SearchState> {
    StatePredicate::new("any non-empty slot", move |state: &SearchState| {
        state.nodes.values().any(|node_box| {
            node_box
                .as_any()
                .downcast_ref::<PaxosServer>()
                .is_some_and(|server| server.status(slot) != PaxosLogSlotStatus::Empty)
        })
    })
}

fn partition_event_policy(group: &[Address]) -> SearchEventPolicy {
    let mut policy = SearchEventPolicy::new();
    policy.network_active(false);
    for from in group {
        for to in group {
            if from != to {
                policy.link_active(from.clone(), to.clone(), true);
            }
        }
    }
    policy
}

// ---------------------------------------------------------------------------
// Invariants
// ---------------------------------------------------------------------------

/// No two servers have different KvCommands CHOSEN in the same log slot.
fn logs_consistent() -> StatePredicate<SearchState> {
    StatePredicate::new("LOGS_CONSISTENT", |state: &SearchState| {
        let mut chosen: BTreeMap<u64, KvCommand> = BTreeMap::new();
        for node_box in state.nodes.values() {
            if let Some(server) = node_box.as_any().downcast_ref::<PaxosServer>() {
                let last = server.last_non_empty();
                for slot in 1..=last {
                    if server.status(slot) == PaxosLogSlotStatus::Chosen {
                        if let Some(cmd) = server.command(slot) {
                            match chosen.entry(slot) {
                                std::collections::btree_map::Entry::Vacant(e) => {
                                    e.insert(cmd);
                                }
                                std::collections::btree_map::Entry::Occupied(e) => {
                                    if *e.get() != cmd {
                                        return false;
                                    }
                                }
                            }
                        }
                    }
                }
            }
        }
        true
    })
}

/// first_non_cleared / last_non_empty are internally consistent per server.
fn markers_valid() -> StatePredicate<SearchState> {
    StatePredicate::new("MARKERS_VALID", |state: &SearchState| {
        for node_box in state.nodes.values() {
            if let Some(server) = node_box.as_any().downcast_ref::<PaxosServer>() {
                let nc = server.first_non_cleared();
                let ne = server.last_non_empty();
                if nc < 1 {
                    return false;
                }
                // nc > ne + 1 is invalid
                if nc > ne + 1 {
                    return false;
                }
                if server.status(nc) == PaxosLogSlotStatus::Cleared {
                    return false;
                }
                if ne > 0 && server.status(ne) == PaxosLogSlotStatus::Empty {
                    return false;
                }
                if nc > 1 && server.status(nc - 1) != PaxosLogSlotStatus::Cleared {
                    return false;
                }
                if server.status(ne + 1) != PaxosLogSlotStatus::Empty {
                    return false;
                }
            }
        }
        true
    })
}

/// No slot is CHOSEN in any server.
fn none_decided() -> StatePredicate<SearchState> {
    StatePredicate::new("NONE_DECIDED", |state: &SearchState| {
        for node_box in state.nodes.values() {
            if let Some(server) = node_box.as_any().downcast_ref::<PaxosServer>() {
                let last = server.last_non_empty();
                for slot in 1..=last {
                    if server.status(slot) == PaxosLogSlotStatus::Chosen {
                        return false;
                    }
                }
            }
        }
        true
    })
}

// ---------------------------------------------------------------------------
// test01 — client sees no reply when servers are not started
// Points: 5
//
// Java: client.getResult() blocks forever (InterruptedException).
// Rust: We verify no reply arrives within 300ms when RunState is not started.
// ---------------------------------------------------------------------------
fn test01_client_blocks_without_servers() {
    let servers: Vec<Address> = (1..=3).map(server_addr).collect();
    let net = Network::new();
    // RunState created but NOT started
    let _rs = RunState::with_network(net.clone());

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let req = make_request_json(bridge.addr(), 1, KvCommand::Get { key: "foo".into() });
    bridge.send(servers[0].clone(), req);

    let result = bridge.recv_timeout(Duration::from_millis(300));
    assert!(
        result.is_none(),
        "Expected no reply when servers are not started, got: {:?}",
        result
    );
}

// ---------------------------------------------------------------------------
// test02 — single client, simple put/get operations
// Points: 5
// ---------------------------------------------------------------------------
fn test02_basic() {
    let (mut rs, net, servers) = make_run_state(3);

    for s in &servers {
        let (nc, ne) = with_server(&rs, s, |p| (p.first_non_cleared(), p.last_non_empty()));
        assert_eq!(nc, 1, "initial first_non_cleared should be 1 on {:?}", s);
        assert_eq!(ne, 0, "initial last_non_empty should be 0 on {:?}", s);
    }

    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let timeout = Duration::from_secs(4);

    let r1 = send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        timeout,
    );
    assert_eq!(r1, KvResult::Ok, "PUT should return Ok");

    let r2 = send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Get { key: "foo".into() },
        timeout,
    );
    assert_eq!(
        r2,
        KvResult::Value(Some("bar".into())),
        "GET should return 'bar'"
    );

    rs.stop();

    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);

    let majority_threshold = servers.len() / 2 + 1;
    let num_logs_full = servers
        .iter()
        .filter(|s| with_server(&rs, s, |p| p.last_non_empty()) >= 2)
        .count();
    assert!(
        num_logs_full >= majority_threshold,
        "expected >= {} servers with full log, got {}",
        majority_threshold,
        num_logs_full
    );

    for slot in 1..=2 {
        let seen = servers.iter().any(|s| {
            with_server(&rs, s, |p| {
                let st = p.status(slot);
                st == PaxosLogSlotStatus::Chosen || st == PaxosLogSlotStatus::Cleared
            })
        });
        assert!(seen, "expected at least one chosen/cleared entry for slot {}", slot);
    }
}

// ---------------------------------------------------------------------------
// test03 — three sequential clients, 5 servers, no partition
// Points: 5
// ---------------------------------------------------------------------------
fn test03_no_partition() {
    let (mut rs, net, servers) = make_run_state(5);
    rs.start();

    let b1 = ClientBridge::new(net.clone(), client_addr(1));
    let b2 = ClientBridge::new(net.clone(), client_addr(2));
    let b3 = ClientBridge::new(net.clone(), client_addr(3));
    let timeout = Duration::from_secs(4);

    let r = send_and_await(
        &b1,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    let r = send_and_await(
        &b2,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "baz".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    let r = send_and_await(
        &b3,
        &servers,
        1,
        KvCommand::Get { key: "foo".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("baz".into())));

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test04 — progress in majority partition (3 of 5 + client)
// Points: 5
// ---------------------------------------------------------------------------
fn test04_progress_in_majority() {
    let servers: Vec<Address> = (1..=5).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }

    // Partition: majority [s1,s2,s3] ↔ minority [s4,s5]
    net.partition(&servers[0..3], &servers[3..5]);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let r = send_and_await(
        &bridge,
        &servers[0..3],
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        Duration::from_secs(4),
    );
    assert_eq!(r, KvResult::Ok);

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test05 — no progress in minority (2 of 5 servers + client)
// Points: 5
// ---------------------------------------------------------------------------
fn test05_no_progress_in_minority() {
    let servers: Vec<Address> = (1..=5).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }

    // Partition: minority [s1,s2] ↔ majority [s3,s4,s5]
    net.partition(&servers[0..2], &servers[2..5]);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let req = make_request_json(
        bridge.addr(),
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
    );
    bridge.send(servers[0].clone(), req);

    // Must NOT get a reply from the minority
    let result = bridge.recv_timeout(Duration::from_millis(2000));
    assert!(
        result.is_none(),
        "Client in minority partition must not make progress"
    );

    rs.stop();
}

// ---------------------------------------------------------------------------
// test06 — progress after partition healed
// Points: 5
// ---------------------------------------------------------------------------
fn test06_progress_after_heal() {
    let servers: Vec<Address> = (1..=5).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }

    net.partition(&servers[0..2], &servers[2..5]);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let req = make_request_json(
        bridge.addr(),
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
    );
    for s in &servers[0..2] {
        bridge.send(s.clone(), req.clone());
    }

    // No progress in minority
    assert!(
        bridge.recv_timeout(Duration::from_millis(1500)).is_none(),
        "Should not make progress in minority"
    );

    // Heal and retry
    net.heal_partition();
    for s in &servers {
        bridge.send(s.clone(), req.clone());
    }

    let result = bridge.recv_timeout(Duration::from_secs(4));
    assert!(result.is_some(), "Should complete after healing partition");

    let read_back = send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(4),
    );
    assert_eq!(read_back, KvResult::Value(Some("bar".into())));

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test07 — one server switches partitions
// Points: 10
// ---------------------------------------------------------------------------
fn test07_server_switches_partitions() {
    let servers: Vec<Address> = (1..=5).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }

    // Partition 1: [s1,s2,s3] ↔ [s4,s5]
    net.partition(&servers[0..3], &servers[3..5]);
    rs.start();

    let b1 = ClientBridge::new(net.clone(), client_addr(1));
    let r = send_and_await(
        &b1,
        &servers[0..3],
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        Duration::from_secs(4),
    );
    assert_eq!(r, KvResult::Ok);

    // Switch: heal then partition [s3,s4,s5] ↔ [s1,s2]
    rs.stop();
    net.heal_partition();
    net.partition(&servers[2..5], &servers[0..2]);
    rs.start();

    let b2 = ClientBridge::new(net.clone(), client_addr(2));
    let r = send_and_await(
        &b2,
        &servers[2..5],
        1,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(4),
    );
    assert_eq!(r, KvResult::Value(Some("bar".into())));

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test08 — multiple clients, synchronous put/get (5 clients, 5 iters each)
// Points: 10
// ---------------------------------------------------------------------------
fn test08_synchronous_clients() {
    let n_clients = 5;
    let n_iters = 5;
    let (mut rs, net, servers) = make_run_state(3);
    rs.start();

    let mut handles = Vec::new();
    for i in 1..=n_clients {
        let net2 = net.clone();
        let servers2 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net2, client_addr(i + 100));
            let timeout = Duration::from_secs(8);
            for iter in 0..n_iters {
                let seq_put = (iter * 2 + 1) as u64;
                let seq_get = seq_put + 1;
                let val = format!("val_{}_{}", i, iter);
                let r = send_and_await(
                    &bridge,
                    &servers2,
                    seq_put,
                    KvCommand::Put {
                        key: "shared".into(),
                        value: val,
                    },
                    timeout,
                );
                assert_eq!(r, KvResult::Ok, "PUT failed (client {}, iter {})", i, iter);

                let r2 = send_and_await(
                    &bridge,
                    &servers2,
                    seq_get,
                    KvCommand::Get {
                        key: "shared".into(),
                    },
                    timeout,
                );
                assert!(
                    matches!(r2, KvResult::Value(_)),
                    "GET should return a value (client {}, iter {})",
                    i,
                    iter
                );
            }
        });
        handles.push(h);
    }

    for h in handles {
        h.join().expect("client thread panicked");
    }

    let probes: Vec<KvResult> = (1..=3)
        .map(|i| {
            let b = ClientBridge::new(net.clone(), client_addr(10_000 + i));
            send_and_await(
                &b,
                &servers,
                1,
                KvCommand::Get {
                    key: "shared".into(),
                },
                Duration::from_secs(6),
            )
        })
        .collect();
    assert!(
        probes.windows(2).all(|w| w[0] == w[1]),
        "all probe clients should observe the same final value: {:?}",
        probes
    );

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test09 — concurrent appends (10 clients, 3 rounds each)
// Points: 10
// ---------------------------------------------------------------------------
fn test09_concurrent_appends() {
    let n_clients = 10;
    let n_rounds = 3;
    let (mut rs, net, servers) = make_run_state(3);
    rs.start();

    let mut handles = Vec::new();
    for i in 1..=n_clients {
        let net2 = net.clone();
        let servers2 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net2, client_addr(i + 200));
            let timeout = Duration::from_secs(8);
            for round in 0..n_rounds {
                let r = send_and_await(
                    &bridge,
                    &servers2,
                    round as u64 + 1,
                    KvCommand::Append {
                        key: "counter".into(),
                        value: format!("[{}:{}]", i, round),
                    },
                    timeout,
                );
                assert_eq!(
                    r,
                    KvResult::Ok,
                    "Append failed (client {}, round {})",
                    i,
                    round
                );
            }
        });
        handles.push(h);
    }

    for h in handles {
        h.join().expect("client thread panicked");
    }

    let probe = ClientBridge::new(net.clone(), client_addr(20_000));
    let final_counter = send_and_await(
        &probe,
        &servers,
        1,
        KvCommand::Get {
            key: "counter".into(),
        },
        Duration::from_secs(8),
    );
    let payload = match final_counter {
        KvResult::Value(Some(v)) => v,
        other => panic!("Expected counter value, got {:?}", other),
    };
    let expected: Vec<String> = (1..=n_clients)
        .flat_map(|i| (0..n_rounds).map(move |r| format!("{}:{}", i, r)))
        .collect();
    assert_append_tokens_once(&payload, &expected);

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test10 — message count: ≤ 15 * n_servers messages per agreed command
// Points: 10
// ---------------------------------------------------------------------------
fn test10_message_count() {
    let n_rounds: u64 = 100;
    let n_servers: usize = 5;
    let (mut rs, net, servers) = make_run_state(n_servers);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let timeout = Duration::from_secs(8);
    for seq in 1..=n_rounds {
        let r = send_and_await(
            &bridge,
            &servers,
            seq,
            KvCommand::Append {
                key: "x".into(),
                value: "a".into(),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Append seq={} failed", seq);
    }

    rs.stop();

    let total_msgs: u64 = servers.iter().map(|s| net.num_messages_sent_to(s)).sum();
    let per_agreement = total_msgs as f64 / n_rounds as f64;
    let allowed = 15 * n_servers as u64;

    assert!(
        per_agreement <= allowed as f64,
        "Too many messages: {:.1} per command, allowed {} (15 * {})",
        per_agreement,
        allowed,
        n_servers
    );

    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test11 — GC: first_non_cleared advances after many commands
// Points: 15
//
// Java test11 uses heap-size reflection. Rust cannot do that directly in this
// harness, so we assert the observable GC contract instead:
//   1) each server advances first_non_cleared() beyond 1
//   2) slots below first_non_cleared() are marked Cleared
// ---------------------------------------------------------------------------
fn test11_clears_memory() {
    let (mut rs, net, servers) = make_run_state(3);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let timeout = Duration::from_secs(6);

    // Execute 50 commands so GC should trigger
    for seq in 1..=50u64 {
        let r = send_and_await(
            &bridge,
            &servers,
            seq,
            KvCommand::Put {
                key: format!("k{}", seq % 5),
                value: format!("v{}", seq),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put seq={} failed", seq);
    }

    // Wait for GC heartbeats to propagate
    std::thread::sleep(Duration::from_secs(2));

    rs.stop();

    for s in &servers {
        let (nc, ne) = rs
            .with_node::<PaxosServer, _>(s, |server| {
                (server.first_non_cleared(), server.last_non_empty())
            })
            .unwrap_or_else(|| panic!("server {:?} missing or wrong type", s));

        assert!(
            nc > 1,
            "Expected GC progress on {:?}: first_non_cleared={} (last_non_empty={})",
            s,
            nc,
            ne
        );

        let cleared_prefix_ok = rs
            .with_node::<PaxosServer, _>(s, |server| {
                (1..nc).all(|slot| server.status(slot) == PaxosLogSlotStatus::Cleared)
            })
            .unwrap_or(false);

        assert!(
            cleared_prefix_ok,
            "Expected slots [1, {}) to be Cleared on {:?}",
            nc,
            s
        );
    }
}

// ---------------------------------------------------------------------------
// test12 — unreliable (20% drop): single client simple ops
// Points: 10
// ---------------------------------------------------------------------------
fn test12_basic_unreliable() {
    let (mut rs, net, servers) = make_run_state(3);
    net.set_drop_rate(0.2);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    let timeout = Duration::from_secs(8);

    let r1 = send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        timeout,
    );
    assert_eq!(r1, KvResult::Ok);

    let r2 = send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Get { key: "foo".into() },
        timeout,
    );
    assert_eq!(r2, KvResult::Value(Some("bar".into())));

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test13 — unreliable, two sequential clients
// Points: 10
// ---------------------------------------------------------------------------
fn test13_simple_put_get_unreliable() {
    let (mut rs, net, servers) = make_run_state(3);
    net.set_drop_rate(0.2);
    rs.start();

    let b1 = ClientBridge::new(net.clone(), client_addr(1));
    let b2 = ClientBridge::new(net.clone(), client_addr(2));
    let timeout = Duration::from_secs(8);

    let r = send_and_await(
        &b1,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    let r = send_and_await(
        &b2,
        &servers,
        1,
        KvCommand::Get { key: "foo".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("bar".into())));

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test14 — unreliable, synchronous clients
// Points: 15
// ---------------------------------------------------------------------------
fn test14_synchronous_clients_unreliable() {
    let n_clients = 3;
    let n_iters = 3;
    let (mut rs, net, servers) = make_run_state(3);
    net.set_drop_rate(0.2);
    rs.start();

    let mut handles = Vec::new();
    for i in 1..=n_clients {
        let net2 = net.clone();
        let servers2 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net2, client_addr(i + 300));
            let timeout = Duration::from_secs(15);
            for iter in 0..n_iters {
                let seq_put = iter as u64 * 2 + 1;
                let r = send_and_await(
                    &bridge,
                    &servers2,
                    seq_put,
                    KvCommand::Put {
                        key: "shared".into(),
                        value: format!("v{}", iter),
                    },
                    timeout,
                );
                assert_eq!(r, KvResult::Ok);
                let r2 = send_and_await(
                    &bridge,
                    &servers2,
                    seq_put + 1,
                    KvCommand::Get {
                        key: "shared".into(),
                    },
                    timeout,
                );
                assert!(matches!(r2, KvResult::Value(_)));
            }
        });
        handles.push(h);
    }

    for h in handles {
        h.join().expect("client thread panicked");
    }

    let probes: Vec<KvResult> = (1..=3)
        .map(|i| {
            let b = ClientBridge::new(net.clone(), client_addr(30_000 + i));
            send_and_await(
                &b,
                &servers,
                1,
                KvCommand::Get {
                    key: "shared".into(),
                },
                Duration::from_secs(8),
            )
        })
        .collect();
    assert!(
        probes.windows(2).all(|w| w[0] == w[1]),
        "all probe clients should observe the same final value: {:?}",
        probes
    );

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test15 — unreliable, concurrent appends
// Points: 15
// ---------------------------------------------------------------------------
fn test15_concurrent_appends_unreliable() {
    let n_clients = 5;
    let n_rounds = 3;
    let (mut rs, net, servers) = make_run_state(3);
    net.set_drop_rate(0.2);
    rs.start();

    let mut handles = Vec::new();
    for i in 1..=n_clients {
        let net2 = net.clone();
        let servers2 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net2, client_addr(i + 400));
            let timeout = Duration::from_secs(15);
            for round in 0..n_rounds {
                let r = send_and_await(
                    &bridge,
                    &servers2,
                    round as u64 + 1,
                    KvCommand::Append {
                        key: "ctr".into(),
                        value: format!("[{}:{}]", i, round),
                    },
                    timeout,
                );
                assert_eq!(
                    r,
                    KvResult::Ok,
                    "Append failed (client {}, round {})",
                    i,
                    round
                );
            }
        });
        handles.push(h);
    }

    for h in handles {
        h.join().expect("client thread panicked");
    }

    let probe = ClientBridge::new(net.clone(), client_addr(40_000));
    let final_ctr = send_and_await(
        &probe,
        &servers,
        1,
        KvCommand::Get { key: "ctr".into() },
        Duration::from_secs(12),
    );
    let payload = match final_ctr {
        KvResult::Value(Some(v)) => v,
        other => panic!("Expected ctr value, got {:?}", other),
    };
    let expected: Vec<String> = (1..=n_clients)
        .flat_map(|i| (0..n_rounds).map(move |r| format!("{}:{}", i, r)))
        .collect();
    assert_append_tokens_once(&payload, &expected);

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test16 — tolerates holes in Paxos log (5 clients, 5 servers, partition + heal)
// Java: test16ToleratesHoles
// Points: 12
// ---------------------------------------------------------------------------
fn test16_tolerates_holes() {
    let n_servers = 5;
    let n_clients = 5;
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }
    rs.start();

    // Spawn 5 concurrent client threads, each doing sequential appends on
    // distinct keys for the lifetime of the test.
    use std::sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    };
    let stop_flag = Arc::new(AtomicBool::new(false));

    let client_handles: Vec<_> = (1..=n_clients)
        .map(|t| {
            let net_clone = net.clone();
            let servers_clone = servers.clone();
            let stop_clone = stop_flag.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t + 1000));
                let mut seq = 1u64;
                while !stop_clone.load(Ordering::Relaxed) {
                    let key = format!("t{}k{}", t, seq);
                    let val = format!("t{}v{}", t, seq);
                    // Java's worker-driven load here is best-effort during churn;
                    // avoid panicking on per-command timeout.
                    let req = make_request_json(bridge.addr(), seq, KvCommand::Put { key, value: val });
                    for s in &servers_clone {
                        bridge.send(s.clone(), req.clone());
                    }
                    let _ = bridge.recv_timeout(Duration::from_millis(250));
                    seq += 1;
                }
            })
        })
        .collect();

    // Let clients run for 5 seconds.
    std::thread::sleep(Duration::from_secs(5));

    // Partition: servers[0..3] + all clients in one component;
    // servers[3..5] isolated. The majority (3 of 5) can still make progress.
    net.partition(&servers[0..3], &servers[3..5]);
    std::thread::sleep(Duration::from_secs(1));

    // Heal the partition — full cluster resumes.
    net.heal_partition();
    std::thread::sleep(Duration::from_secs(5));

    // Stop clients.
    stop_flag.store(true, Ordering::Relaxed);
    for h in client_handles {
        h.join().expect("client thread panicked");
    }

    // Explicitly verify progress after healing the partition.
    let probe = ClientBridge::new(net.clone(), client_addr(1700));
    let r = send_and_await(
        &probe,
        &servers,
        1,
        KvCommand::Put {
            key: "post_heal".into(),
            value: "ok".into(),
        },
        Duration::from_secs(8),
    );
    assert_eq!(r, KvResult::Ok);

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test17 — constant repartitioning (8s), check progress after heal
// Points: 20
// ---------------------------------------------------------------------------
fn test17_constant_repartition() {
    let n_servers = 5;
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }
    rs.start();

    let test_secs = 8u64;
    let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag2 = stop_flag.clone();
    let net2 = net.clone();
    let servers2 = servers.clone();

    // Background thread: cycle [heal → partition majority → heal → partition different majority]
    let repartition_thread = std::thread::spawn(move || {
        while !stop_flag2.load(std::sync::atomic::Ordering::Relaxed) {
            net2.heal_partition();
            std::thread::sleep(Duration::from_millis(600));
            net2.partition(&servers2[0..3], &servers2[3..5]);
            std::thread::sleep(Duration::from_millis(600));
            net2.heal_partition();
            std::thread::sleep(Duration::from_millis(600));
            net2.partition(&servers2[1..4], &[servers2[0].clone(), servers2[4].clone()]);
            std::thread::sleep(Duration::from_millis(600));
        }
        net2.heal_partition();
    });

    std::thread::sleep(Duration::from_secs(test_secs));
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    repartition_thread.join().ok();

    // After healing, new requests must succeed within 8 seconds
    let bridge = ClientBridge::new(net.clone(), client_addr(700));
    let r = send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "final".into(),
            value: "ok".into(),
        },
        Duration::from_secs(8),
    );
    assert_eq!(
        r,
        KvResult::Ok,
        "Should make progress after repartitions heal"
    );

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test18 — constant repartitioning + 20% drop
// Points: 30
// ---------------------------------------------------------------------------
fn test18_constant_repartition_unreliable() {
    let n_servers = 5;
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let net = Network::new();
    net.set_drop_rate(0.2);
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }
    rs.start();

    let test_secs = 8u64;
    let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag2 = stop_flag.clone();
    let net2 = net.clone();
    let servers2 = servers.clone();

    let rt = std::thread::spawn(move || {
        while !stop_flag2.load(std::sync::atomic::Ordering::Relaxed) {
            net2.heal_partition();
            std::thread::sleep(Duration::from_millis(600));
            net2.partition(&servers2[0..3], &servers2[3..5]);
            std::thread::sleep(Duration::from_millis(600));
        }
        net2.heal_partition();
    });

    std::thread::sleep(Duration::from_secs(test_secs));
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    rt.join().ok();

    let bridge = ClientBridge::new(net.clone(), client_addr(800));
    let r = send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "final".into(),
            value: "ok".into(),
        },
        Duration::from_secs(10),
    );
    assert_eq!(r, KvResult::Ok);

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test19 — constant repartition + full throughput (2 clients, unreliable)
// Points: 30
// ---------------------------------------------------------------------------
fn test19_repartition_full_throughput() {
    let n_servers = 5;
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();
    let net = Network::new();
    net.set_drop_rate(0.2);
    let mut rs = RunState::with_network(net.clone());
    for addr in &servers {
        rs.add_node(
            addr.clone(),
            PaxosServer::new_kv(addr.clone(), servers.clone()),
        );
    }
    rs.start();

    let stop_flag = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let stop_flag2 = stop_flag.clone();
    let net2 = net.clone();
    let servers2 = servers.clone();

    let rt = std::thread::spawn(move || {
        while !stop_flag2.load(std::sync::atomic::Ordering::Relaxed) {
            net2.heal_partition();
            std::thread::sleep(Duration::from_millis(1000));
            net2.partition(&servers2[0..3], &servers2[3..5]);
            std::thread::sleep(Duration::from_millis(500));
        }
        net2.heal_partition();
    });

    std::thread::sleep(Duration::from_secs(5));
    stop_flag.store(true, std::sync::atomic::Ordering::Relaxed);
    rt.join().ok();

    // Both clients should complete a batch after heal
    let mut handles = Vec::new();
    for i in 1..=2usize {
        let net3 = net.clone();
        let servers3 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net3, client_addr(i + 900));
            let r = send_and_await(
                &bridge,
                &servers3,
                1,
                KvCommand::Append {
                    key: format!("k{}", i),
                    value: format!("{}", i),
                },
                Duration::from_secs(10),
            );
            assert_eq!(r, KvResult::Ok);
        });
        handles.push(h);
    }
    for h in handles {
        h.join().expect("client panicked");
    }

    // Java-style post-churn check: run a fresh batch to ensure no deadlock.
    for i in 1..=2usize {
        let bridge = ClientBridge::new(net.clone(), client_addr(i + 910));
        for round in 1..=10u64 {
            let r = send_and_await(
                &bridge,
                &servers,
                round,
                KvCommand::Append {
                    key: format!("extra{}", i),
                    value: format!("[{}:{}]", i, round),
                },
                Duration::from_secs(10),
            );
            assert_eq!(r, KvResult::Ok);
        }
    }

    rs.stop();
    assert_markers_valid_stopped(&rs, &servers);
    assert_logs_consistent_all_slots_stopped(&rs, &servers);
}

// ---------------------------------------------------------------------------
// test20 — BFS: 3 servers, 1 client; logs_consistent + markers_valid
// Points: 20
// ---------------------------------------------------------------------------
fn test20_basic_search() {
    let initial = make_search_state(3, 1);

    // Java-style phase 1: find a state where progress occurs (NONE_DECIDED violated).
    let decided_state = violation_state(
        run_search(SearchConfig {
            initial: initial.clone(),
            invariants: vec![none_decided()],
            max_depth: Some(12),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(SEARCH_SHORT_LIMIT),
            event_policy: None,
        }),
        "NONE_DECIDED",
    );

    // Java-style phase 2: from that state, validate safety with prune-on-done.
    let result = run_search(SearchConfig {
        initial: decided_state.clone(),
        invariants: vec![logs_consistent(), markers_valid(), results_ok()],
        max_depth: Some(12),
        strategy: SearchStrategy::Bfs,
        prune: vec![clients_done()],
        max_time: Some(SEARCH_MEDIUM_LIMIT),
        event_policy: None,
    });
    assert_no_violation!(result);

    // Java-style phase 3: liveness from the progressed state.
    let liveness = run_search(SearchConfig {
        initial: decided_state,
        invariants: vec![clients_not_yet_done()],
        max_depth: Some(12),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        max_time: Some(SEARCH_MEDIUM_LIMIT),
        event_policy: None,
    });
    assert_goal_found!(liveness);
}

// ---------------------------------------------------------------------------
// test21 — BFS: 5 servers but only minority (2) visible; none_decided
// Points: 15
// ---------------------------------------------------------------------------
fn test21_no_progress_in_minority_search() {
    let all_servers: Vec<Address> = (1..=5).map(server_addr).collect();
    let minority: Vec<Address> = all_servers[0..2].to_vec();
    let c1 = client_addr(1);

    // Only minority servers + client in the search state
    let nodes: Vec<(Address, NodeBox)> = {
        let mut v: Vec<_> = minority
            .iter()
            .map(|a| {
                // Server knows about all 5 servers (for quorum calculation) but
                // only minority is in the search state (no messages to majority)
                (
                    a.clone(),
                    NodeBox::new(PaxosServer::new_kv(a.clone(), all_servers.clone())),
                )
            })
            .collect();
        v.push((
            c1.clone(),
            NodeBox::new(PaxosClient::new(c1, minority.clone())),
        ));
        v
    };

    let result = run_search(SearchConfig {
        initial: SearchState::new(nodes),
        invariants: vec![none_decided()],
        max_depth: Some(14),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        max_time: Some(SEARCH_MEDIUM_LIMIT),
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// test22 — BFS: 3 servers, 2 clients, sequential appends visible
// Points: 30
// ---------------------------------------------------------------------------
fn test22_two_clients_search() {
    const TEST22_PHASE_LIMIT: Duration = Duration::from_secs(12);

    // Match Java test22 workload shape more closely: one append command per client.
    let initial = make_search_state_with_workloads(
        3,
        vec![
            vec![(
                KvCommand::Append {
                    key: "foo".into(),
                    value: "X".into(),
                },
                Some(KvResult::Ok),
            )],
            vec![(
                KvCommand::Append {
                    key: "foo".into(),
                    value: "Y".into(),
                },
                Some(KvResult::Ok),
            )],
        ],
    );
    let s1 = server_addr(1);
    let s2 = server_addr(2);
    let s3 = server_addr(3);
    let c1 = client_addr(1);
    let c2 = client_addr(2);

    let phase1_policy = partition_event_policy(&[s1.clone(), s2.clone(), c1.clone()]);

    // Java-style phase 1: find a state where a decision has happened.
    let first_decision_state = violation_or(
        run_search(SearchConfig {
            initial: initial.clone(),
            invariants: vec![none_decided()],
            max_depth: Some(14),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(TEST22_PHASE_LIMIT),
            event_policy: Some(phase1_policy),
        }),
        initial.clone(),
    );

    // Java-style phase 2: in directed partitions, verify we can reach done.
    let phase2_a_policy =
        partition_event_policy(&[s1.clone(), s3.clone(), c1.clone(), c2.clone()]);
    let liveness_a = run_search(SearchConfig {
        initial: first_decision_state.clone(),
        invariants: vec![clients_not_yet_done()],
        max_depth: Some(14),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        max_time: Some(TEST22_PHASE_LIMIT),
        event_policy: Some(phase2_a_policy.clone()),
    });
    assert_goal_found!(liveness_a);

    let phase2_b_policy =
        partition_event_policy(&[s2.clone(), s3.clone(), c1.clone(), c2.clone()]);
    let liveness_b = run_search(SearchConfig {
        initial: first_decision_state.clone(),
        invariants: vec![clients_not_yet_done()],
        max_depth: Some(14),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        max_time: Some(TEST22_PHASE_LIMIT),
        event_policy: Some(phase2_b_policy.clone()),
    });
    assert_goal_found!(liveness_b);

    // Java-style phase 3: safety checks in both directed partitions.
    let result_a = run_search(SearchConfig {
        initial: first_decision_state.clone(),
        invariants: vec![logs_consistent(), markers_valid(), results_ok()],
        max_depth: Some(14),
        strategy: SearchStrategy::Bfs,
        prune: vec![clients_done()],
        max_time: Some(TEST22_PHASE_LIMIT),
        event_policy: Some(phase2_a_policy),
    });
    assert_no_violation!(result_a);

    let result_b = run_search(SearchConfig {
        initial: first_decision_state,
        invariants: vec![logs_consistent(), markers_valid(), results_ok()],
        max_depth: Some(14),
        strategy: SearchStrategy::Bfs,
        prune: vec![clients_done()],
        max_time: Some(TEST22_PHASE_LIMIT),
        event_policy: Some(phase2_b_policy),
    });
    assert_no_violation!(result_b);
}

// ---------------------------------------------------------------------------
// test23 — BFS: 5 servers, 2 clients, quorum checking
// Points: 20
//
// Partially ported from Java's directed quorum-checking search.
// We cannot exactly express node/link/timer controls yet, but we stage the
// search: first reach a meaningful intermediate state, then validate safety.
// ---------------------------------------------------------------------------
fn test23_quorum_checking_search() {
    let initial = make_search_state(5, 2);
    let c1 = client_addr(1);
    let c2 = client_addr(2);
    let s1 = server_addr(1);
    let s2 = server_addr(2);
    let s3 = server_addr(3);
    let s4 = server_addr(4);
    let s5 = server_addr(5);

    // Approximate Java's directed phase by restricting active links/nodes.
    let mut phase1_policy = SearchEventPolicy::new();
    phase1_policy
        .network_active(false)
        .node_active(c1.clone(), false)
        .link_active(c1.clone(), s4.clone(), true)
        .node_active(c2.clone(), false)
        .link_active(c2.clone(), s5.clone(), true)
        .node_active(s1.clone(), false)
        .node_active(s5.clone(), false)
        .deliver_timers_at(s1.clone(), false)
        .deliver_timers_at(s5.clone(), false)
        .deliver_timers_at(client_addr(2), false);

    let c1_directed = violation_or(
        run_search(SearchConfig {
            initial: initial.clone(),
            invariants: vec![any_non_empty_slot(1).negate()],
            max_depth: Some(10),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(SEARCH_MEDIUM_LIMIT),
            event_policy: Some(phase1_policy),
        }),
        initial.clone(),
    );

    // Phase 2 (closer to Java choreography): switch directed links to push
    // alternate leader/client paths and reach another intermediate state.
    let mut phase2_policy = SearchEventPolicy::new();
    phase2_policy
        .network_active(false)
        .node_active(c1.clone(), false)
        .node_active(c2.clone(), false)
        .link_active(c2.clone(), s5.clone(), true)
        .node_active(s4.clone(), false)
        .node_active(s3.clone(), true)
        .node_active(s1.clone(), true)
        .node_active(s5.clone(), true)
        .deliver_timers_at(s4.clone(), false)
        .deliver_timers_at(s3.clone(), false)
        .deliver_timers_at(c1.clone(), false);

    let mut c2_directed = violation_or(
        run_search(SearchConfig {
            initial: c1_directed,
            invariants: vec![any_non_empty_slot(1).negate()],
            max_depth: Some(10),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(SEARCH_MEDIUM_LIMIT),
            event_policy: Some(phase2_policy),
        }),
        initial.clone(),
    );

    // Java-like message choreography: temporarily drop pending messages, then
    // selectively re-enable one sender's backlog.
    c2_directed.drop_pending_messages();

    let mut phase3_policy = SearchEventPolicy::new();
    phase3_policy
        .network_active(false)
        .node_active(s5.clone(), false)
        .node_active(s3.clone(), false)
        .node_active(c2.clone(), false)
        .link_active(s1.clone(), s2.clone(), false)
        .link_active(s2.clone(), s1.clone(), false)
        .deliver_timers_at(s5.clone(), false)
        .deliver_timers_at(s3.clone(), false)
        .deliver_timers_at(c2.clone(), false);

    let mut c1_side = violation_or(
        run_search(SearchConfig {
            initial: c2_directed,
            invariants: vec![any_non_empty_slot(1).negate()],
            max_depth: Some(12),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(SEARCH_MEDIUM_LIMIT),
            event_policy: Some(phase3_policy),
        }),
        initial,
    );

    // Re-add previously dropped messages from server 3, mirroring Java's
    // undropMessagesFrom(server(3)).
    c1_side.undrop_messages_from(&s3);

    let result = run_search(SearchConfig {
        initial: c1_side,
        invariants: vec![logs_consistent(), markers_valid(), results_ok()],
        max_depth: Some(10),
        strategy: SearchStrategy::Bfs,
        prune: vec![clients_done()],
        max_time: Some(SEARCH_MEDIUM_LIMIT),
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// test24 — BFS: logs with holes (3 servers, 2 clients)
// Points: 0 (bonus)
// ---------------------------------------------------------------------------
fn test24_logs_with_holes_search() {
    let initial = make_search_state(3, 2);
    let progressed = violation_or(
        run_search(SearchConfig {
            initial: initial.clone(),
            invariants: vec![any_non_empty_slot(1).negate()],
            max_depth: Some(12),
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: Some(SEARCH_SHORT_LIMIT),
            event_policy: None,
        }),
        initial,
    );

    let result = run_search(SearchConfig {
        initial: progressed,
        invariants: vec![logs_consistent(), markers_valid()],
        max_depth: Some(12),
        strategy: SearchStrategy::Bfs,
        prune: vec![clients_done()],
        max_time: Some(SEARCH_MEDIUM_LIMIT),
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// test25 — DFS random search, 3 servers, 2 clients
// Points: 20
// ---------------------------------------------------------------------------
fn test25_three_server_random_search() {
    let result = run_search(SearchConfig {
        initial: make_search_state(3, 2),
        invariants: vec![logs_consistent(), results_ok()],
        max_depth: Some(1000),
        strategy: SearchStrategy::RandomDfs,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(20)),
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// test26 — DFS random search, 5 servers, 2 clients
// Points: 20
// ---------------------------------------------------------------------------
fn test26_five_server_random_search() {
    let result = run_search(SearchConfig {
        initial: make_search_state(5, 2),
        invariants: vec![logs_consistent(), results_ok()],
        max_depth: Some(1000),
        strategy: SearchStrategy::RandomDfs,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(20)),
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// test27 — singleton Paxos: 1 server run + DFS search
// Points: 0 (bonus)
// ---------------------------------------------------------------------------
fn test27_singleton_paxos() {
    let servers = vec![server_addr(1)];
    let n_clients = 5;
    let n_rounds: u64 = 5;

    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    rs.add_node(
        servers[0].clone(),
        PaxosServer::new_kv(servers[0].clone(), servers.clone()),
    );
    rs.start();

    let mut handles = Vec::new();
    for i in 1..=n_clients {
        let net2 = net.clone();
        let servers2 = servers.clone();
        let h = std::thread::spawn(move || {
            let bridge = ClientBridge::new(net2, client_addr(i + 1000));
            let timeout = Duration::from_secs(8);
            for round in 1..=n_rounds {
                let r = send_and_await(
                    &bridge,
                    &servers2,
                    round,
                    KvCommand::Append {
                        key: "x".into(),
                        value: format!("{}", i),
                    },
                    timeout,
                );
                assert_eq!(
                    r,
                    KvResult::Ok,
                    "Append failed (client {}, round {})",
                    i,
                    round
                );
            }
        });
        handles.push(h);
    }
    for h in handles {
        h.join().expect("client thread panicked");
    }
    rs.stop();

    // DFS search on singleton
    let result = run_search(SearchConfig {
        initial: make_search_state(1, 2),
        invariants: vec![logs_consistent()],
        max_depth: Some(500),
        strategy: SearchStrategy::RandomDfs,
        prune: vec![],
        max_time: None,
        event_policy: None,
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// Infrastructure unit tests (no student todo!() required)
// ---------------------------------------------------------------------------

fn test_kvstore_basic_ops() {
    use lab3::KVStore;
    let mut store = KVStore::new();
    assert_eq!(
        store.execute(KvCommand::Put {
            key: "k".into(),
            value: "v".into()
        }),
        KvResult::Ok
    );
    assert_eq!(
        store.execute(KvCommand::Get { key: "k".into() }),
        KvResult::Value(Some("v".into()))
    );
    assert_eq!(
        store.execute(KvCommand::Append {
            key: "k".into(),
            value: "2".into()
        }),
        KvResult::Ok
    );
    assert_eq!(
        store.execute(KvCommand::Get { key: "k".into() }),
        KvResult::Value(Some("v2".into()))
    );
    assert_eq!(
        store.execute(KvCommand::Get {
            key: "missing".into()
        }),
        KvResult::Value(None)
    );
}

fn test_amo_deduplication() {
    use lab3::{AMOApplication, KVStore};
    let mut amo = AMOApplication::new(KVStore::new());
    let client = Address::new("client1");
    let cmd = AMOCommand {
        client: client.clone(),
        seq_num: 1,
        command: KvCommand::Put {
            key: "k".into(),
            value: "v".into(),
        },
    };
    let result1 = amo.execute(cmd.clone());
    let result2 = amo.execute(cmd.clone());
    assert_eq!(result1, result2);
    assert!(amo.already_executed(&cmd));
    let cmd2 = AMOCommand {
        client: client.clone(),
        seq_num: 2,
        command: KvCommand::Get { key: "k".into() },
    };
    assert!(!amo.already_executed(&cmd2));
}

fn test_ballot_ordering() {
    use lab3::Ballot;
    let a = Address::new("a");
    let b = Address::new("b");
    let b1 = Ballot {
        seq_num: 1,
        address: a.clone(),
    };
    let b2 = Ballot {
        seq_num: 2,
        address: a.clone(),
    };
    assert!(b1 < b2);
    let b3 = Ballot {
        seq_num: 1,
        address: a.clone(),
    };
    let b4 = Ballot {
        seq_num: 1,
        address: b.clone(),
    };
    assert!(b3 < b4); // "a" < "b"
    assert_eq!(
        b1,
        Ballot {
            seq_num: 1,
            address: a.clone()
        }
    );
}

fn test_paxos_log_slot_status() {
    let statuses = vec![
        PaxosLogSlotStatus::Empty,
        PaxosLogSlotStatus::Accepted,
        PaxosLogSlotStatus::Chosen,
        PaxosLogSlotStatus::Cleared,
    ];
    for i in 0..statuses.len() {
        for j in 0..statuses.len() {
            if i == j {
                assert_eq!(statuses[i], statuses[j]);
            } else {
                assert_ne!(statuses[i], statuses[j]);
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Custom test harness
// ---------------------------------------------------------------------------

fn print_run_label(name: &str) {
    eprintln!("\n\x1b[33m[RUN]\x1b[0m {}", name);
}

fn print_search_label(name: &str, strategy: &str) {
    eprintln!("\n\x1b[33m[SEARCH {}]\x1b[0m {}", strategy, name);
}

fn print_pass(name: &str) {
    eprintln!("\x1b[32m[PASS]\x1b[0m {}", name);
}

fn print_fail(name: &str, err: &str) {
    eprintln!("\x1b[31m[FAIL]\x1b[0m {} — {}", name, err);
}

fn print_skip(name: &str) {
    eprintln!(
        "\x1b[36m[SKIP]\x1b[0m {} (requires student implementation)",
        name
    );
}

struct TestEntry {
    name: &'static str,
    func: fn(),
    ignored: bool,
}

fn main() {
    let _ = tracing_subscriber::fmt()
        .with_env_filter(
            tracing_subscriber::EnvFilter::try_from_default_env()
                .unwrap_or_else(|_| tracing_subscriber::EnvFilter::new("info")),
        )
        .with_target(false)
        .try_init();

    let args: Vec<String> = std::env::args().collect();
    let include_ignored = args
        .iter()
        .any(|a| a == "--include-ignored" || a == "--ignored");

    // Filter: any non-flag args after "--" or after the binary name are test name filters
    let filters: Vec<&str> = args
        .iter()
        .skip(1)
        .filter(|a| !a.starts_with('-'))
        .map(|s| s.as_str())
        .collect();

    let tests: Vec<TestEntry> = vec![
        // Infrastructure tests (always run)
        TestEntry {
            name: "test01_client_blocks_without_servers",
            func: test01_client_blocks_without_servers,
            ignored: false,
        },
        TestEntry {
            name: "test_kvstore_basic_ops",
            func: test_kvstore_basic_ops,
            ignored: false,
        },
        TestEntry {
            name: "test_amo_deduplication",
            func: test_amo_deduplication,
            ignored: false,
        },
        TestEntry {
            name: "test_ballot_ordering",
            func: test_ballot_ordering,
            ignored: false,
        },
        TestEntry {
            name: "test_paxos_log_slot_status",
            func: test_paxos_log_slot_status,
            ignored: false,
        },
        // Student tests (ignored by default)
        TestEntry {
            name: "test02_basic",
            func: test02_basic,
            ignored: true,
        },
        TestEntry {
            name: "test03_no_partition",
            func: test03_no_partition,
            ignored: true,
        },
        TestEntry {
            name: "test04_progress_in_majority",
            func: test04_progress_in_majority,
            ignored: true,
        },
        TestEntry {
            name: "test05_no_progress_in_minority",
            func: test05_no_progress_in_minority,
            ignored: true,
        },
        TestEntry {
            name: "test06_progress_after_heal",
            func: test06_progress_after_heal,
            ignored: true,
        },
        TestEntry {
            name: "test07_server_switches_partitions",
            func: test07_server_switches_partitions,
            ignored: true,
        },
        TestEntry {
            name: "test08_synchronous_clients",
            func: test08_synchronous_clients,
            ignored: true,
        },
        TestEntry {
            name: "test09_concurrent_appends",
            func: test09_concurrent_appends,
            ignored: true,
        },
        TestEntry {
            name: "test10_message_count",
            func: test10_message_count,
            ignored: true,
        },
        TestEntry {
            name: "test11_clears_memory",
            func: test11_clears_memory,
            ignored: true,
        },
        TestEntry {
            name: "test12_basic_unreliable",
            func: test12_basic_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test13_simple_put_get_unreliable",
            func: test13_simple_put_get_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test14_synchronous_clients_unreliable",
            func: test14_synchronous_clients_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test15_concurrent_appends_unreliable",
            func: test15_concurrent_appends_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test16_tolerates_holes",
            func: test16_tolerates_holes,
            ignored: true,
        },
        TestEntry {
            name: "test17_constant_repartition",
            func: test17_constant_repartition,
            ignored: true,
        },
        TestEntry {
            name: "test18_constant_repartition_unreliable",
            func: test18_constant_repartition_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test19_repartition_full_throughput",
            func: test19_repartition_full_throughput,
            ignored: true,
        },
        TestEntry {
            name: "test20_basic_search",
            func: test20_basic_search,
            ignored: true,
        },
        TestEntry {
            name: "test21_no_progress_in_minority_search",
            func: test21_no_progress_in_minority_search,
            ignored: true,
        },
        TestEntry {
            name: "test22_two_clients_search",
            func: test22_two_clients_search,
            ignored: true,
        },
        TestEntry {
            name: "test23_quorum_checking_search",
            func: test23_quorum_checking_search,
            ignored: true,
        },
        TestEntry {
            name: "test24_logs_with_holes_search",
            func: test24_logs_with_holes_search,
            ignored: true,
        },
        TestEntry {
            name: "test25_three_server_random_search",
            func: test25_three_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "test26_five_server_random_search",
            func: test26_five_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "test27_singleton_paxos",
            func: test27_singleton_paxos,
            ignored: true,
        },
    ];

    let mut passed = 0u32;
    let mut failed = 0u32;
    let mut skipped = 0u32;

    for test in &tests {
        // Apply name filters
        if !filters.is_empty() && !filters.iter().any(|f| test.name.contains(f)) {
            continue;
        }

        if test.ignored && !include_ignored {
            print_skip(test.name);
            skipped += 1;
            continue;
        }

        print_run_label(test.name);
        match std::panic::catch_unwind(std::panic::AssertUnwindSafe(test.func)) {
            Ok(()) => {
                print_pass(test.name);
                passed += 1;
            }
            Err(e) => {
                let msg = if let Some(s) = e.downcast_ref::<&str>() {
                    s.to_string()
                } else if let Some(s) = e.downcast_ref::<String>() {
                    s.clone()
                } else {
                    "unknown panic".to_string()
                };
                print_fail(test.name, &msg);
                failed += 1;
            }
        }
    }

    eprintln!(
        "\n{} passed, {} failed, {} skipped",
        passed, failed, skipped
    );
    if failed > 0 {
        std::process::exit(1);
    }
}
