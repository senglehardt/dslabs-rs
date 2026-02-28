//! Lab 1 test suite: Client-Server KV Store with At-Most-Once Semantics.
//!
//! Tests that exercise reference implementations via the model checker,
//! plus basic skeleton compilation checks. Student stubs contain `todo!()`
//! so tests that directly invoke student code will panic — that's expected.

use checker::search::SearchResult;
use checker::search_state::{NodeBox, SearchState};
use checker::{
    assert_no_violation, run_search, KvCommand, KvPutGetWorkload, KvResult, SearchConfig,
    StatePredicate, Workload,
};
use framework::Address;
use lab1::{
    AMOApplication, AMOCommand, AMOResult, ClientTimer, KVStore, Msg, Reply, Request, SimpleClient,
    SimpleServer, TimerMsg, CLIENT_RETRY_MS,
};

// ---------------------------------------------------------------------------
// Reference implementation: RefSimpleServer (correct — for BFS tests only)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RefSimpleServer {
    address: Address,
    app: AMOApplication,
}

impl RefSimpleServer {
    fn new(address: Address) -> Self {
        RefSimpleServer {
            address,
            app: AMOApplication::new(KVStore::new()),
        }
    }
}

impl framework::Node for RefSimpleServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut framework::Out<Self>) {}

    fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
        if let Msg::Request(req) = msg {
            let result = self.app.execute(req.command);
            out.send(from, Msg::Reply(Reply { result }));
        }
    }

    fn on_timer(&mut self, _t: TimerMsg, _out: &mut framework::Out<Self>) {}
}

// ---------------------------------------------------------------------------
// WorkloadSimpleClient — self-driving client that embeds its workload
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WorkloadSimpleClient {
    address: Address,
    server: Address,
    pending: Option<AMOCommand>,
    result: Option<AMOResult>,
    seq_num: u64,
    workload: KvPutGetWorkload,
    done: bool,
}

impl WorkloadSimpleClient {
    fn new(address: Address, server: Address, workload: KvPutGetWorkload) -> Self {
        WorkloadSimpleClient {
            address,
            server,
            pending: None,
            result: None,
            seq_num: 0,
            workload,
            done: false,
        }
    }

    /// Pull the next command from the workload and send it.
    fn send_next_command(&mut self, out: &mut framework::Out<Self>) {
        if let Some(cmd) = self.workload.next_command() {
            self.seq_num += 1;
            let amo_cmd = AMOCommand {
                client: self.address.clone(),
                seq_num: self.seq_num,
                command: cmd,
            };
            self.pending = Some(amo_cmd.clone());
            self.result = None;
            out.send(
                self.server.clone(),
                Msg::Request(Request {
                    command: amo_cmd.clone(),
                }),
            );
            out.set_timer(
                TimerMsg::ClientTimer(ClientTimer {
                    seq_num: self.seq_num,
                }),
                CLIENT_RETRY_MS,
                CLIENT_RETRY_MS * 2,
            );
        } else {
            self.done = true;
        }
    }
}

impl framework::Node for WorkloadSimpleClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut framework::Out<Self>) {
        self.send_next_command(out);
    }

    fn handle(&mut self, msg: Msg, _from: Address, out: &mut framework::Out<Self>) {
        if let Msg::Reply(reply) = msg {
            if let Some(ref p) = self.pending {
                if reply.result.seq_num == p.seq_num {
                    // Advance workload with the result
                    self.workload.on_result(reply.result.result.clone());
                    self.result = Some(reply.result);
                    self.pending = None;
                    // Send next command
                    self.send_next_command(out);
                }
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
        let TimerMsg::ClientTimer(ct) = timer;
        if let Some(ref p) = self.pending {
            if ct.seq_num == p.seq_num {
                out.send(
                    self.server.clone(),
                    Msg::Request(Request { command: p.clone() }),
                );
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
// Helper: build search state with reference server + workload clients
// ---------------------------------------------------------------------------

fn make_search_state(num_clients: usize, workload: KvPutGetWorkload) -> SearchState {
    let server_addr = Address::new("server");
    let mut nodes: Vec<(Address, NodeBox)> = vec![(
        server_addr.clone(),
        NodeBox::new(RefSimpleServer::new(server_addr.clone())),
    )];
    for i in 1..=num_clients {
        let client_addr = Address::new(&format!("client{}", i));
        nodes.push((
            client_addr.clone(),
            NodeBox::new(WorkloadSimpleClient::new(
                client_addr,
                server_addr.clone(),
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
    let server = SimpleServer::new(Address::new("server"));
    let client = SimpleClient::new(Address::new("client"), Address::new("server"));
    // Verify default fields are correct
    assert!(client.pending.is_none());
    assert!(client.result.is_none());
    assert_eq!(client.seq_num, 0);
    let _ = server; // suppress unused warning
}

/// KVStore basic operations: put, get, append.
#[test]
fn test_kvstore_basic_ops() {
    let mut store = KVStore::new();

    // Put and get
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

    // Get missing key
    assert_eq!(
        store.execute(KvCommand::Get {
            key: "missing".into()
        }),
        KvResult::Value(None)
    );

    // Append
    store.execute(KvCommand::Append {
        key: "k".into(),
        value: "_appended".into(),
    });
    assert_eq!(
        store.execute(KvCommand::Get { key: "k".into() }),
        KvResult::Value(Some("v_appended".into()))
    );
}

/// AMO deduplication works: same command twice yields same result.
#[test]
fn test_amo_deduplication() {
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

    // A newer command for the same client should execute
    let cmd2 = AMOCommand {
        client: client.clone(),
        seq_num: 2,
        command: KvCommand::Get { key: "k".into() },
    };
    let result3 = amo.execute(cmd2);
    assert_eq!(result3.result, KvResult::Value(Some("v".into())));
}

/// Single client: BFS with put-get workload — should exhaust (all results correct).
#[test]
fn test_single_client_put_get_search() {
    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    let initial = make_search_state(1, workload);
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(20),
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

/// Single client: multiple put-get pairs — BFS exhausts.
#[test]
fn test_single_client_multi_put_get_search() {
    let workload = KvPutGetWorkload::new(vec![
        ("key1".to_string(), "val1".to_string()),
        ("key2".to_string(), "val2".to_string()),
    ]);
    let initial = make_search_state(1, workload);
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(30),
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

/// Two clients put different keys — BFS exhausts.
#[test]
fn test_two_clients_different_keys_search() {
    // Each client puts a different key. No conflict.
    let workload = KvPutGetWorkload::new(vec![("shared_key".to_string(), "val".to_string())]);
    let initial = make_search_state(2, workload);
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(20),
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

/// Broken server (never replies): BFS finds violation via network growth.
#[test]
fn test_broken_server_detected() {
    // BrokenSimpleServer: replies with wrong seq_num each time, causing network growth
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct BrokenSimpleServer {
        address: Address,
        counter: u64,
    }

    impl framework::Node for BrokenSimpleServer {
        type Msg = Msg;
        type Timer = TimerMsg;
        fn init(&mut self, _out: &mut framework::Out<Self>) {}
        fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
            if let Msg::Request(_req) = msg {
                // Reply with a unique wrong seq_num each time, causing network growth
                self.counter += 1;
                out.send(
                    from,
                    Msg::Reply(Reply {
                        result: AMOResult {
                            seq_num: 1000 + self.counter,
                            result: KvResult::Ok,
                        },
                    }),
                );
            }
        }
        fn on_timer(&mut self, _t: TimerMsg, _out: &mut framework::Out<Self>) {}
    }

    let server_addr = Address::new("server");
    let client_addr = Address::new("client1");
    let workload = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);

    let initial = SearchState::new(vec![
        (
            server_addr.clone(),
            NodeBox::new(BrokenSimpleServer {
                address: server_addr.clone(),
                counter: 0,
            }),
        ),
        (
            client_addr.clone(),
            NodeBox::new(WorkloadSimpleClient::new(
                client_addr,
                server_addr,
                workload,
            )),
        ),
    ]);

    // The client will keep retrying, growing the network
    let network_bounded = StatePredicate::new("network stays bounded", |s: &SearchState| {
        s.network.len() <= 5
    });

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![network_bounded],
        max_depth: Some(20),
        use_dfs: false,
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

/// assert_no_violation! macro works with reference impl search.
#[test]
fn test_assert_no_violation_with_ref_impl() {
    let workload = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);
    let initial = make_search_state(1, workload);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(15),
        use_dfs: false,
    });

    // Should not panic
    assert_no_violation!(result);
}

/// BFS with an "always false" invariant catches violation immediately.
#[test]
fn test_bfs_catches_forced_violation() {
    let workload = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);
    let initial = make_search_state(1, workload);

    let always_false = StatePredicate::new("always fails", |_: &SearchState| false);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![always_false],
        max_depth: Some(5),
        use_dfs: false,
    });

    match result {
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            assert_eq!(violated_invariant, "always fails");
        }
        SearchResult::Exhausted { .. } => {
            panic!("Expected violation with always-false invariant");
        }
    }
}
