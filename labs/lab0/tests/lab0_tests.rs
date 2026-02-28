//! Lab 0 test suite: ping-pong skeleton tests.
//!
//! Tests that exercise the reference implementation via the model checker,
//! plus basic skeleton compilation checks. Student stubs contain `todo!()`
//! so tests that directly invoke student code will panic — that's expected.

use checker::search::SearchResult;
use checker::search_state::{NodeBox, SearchState};
use checker::{assert_no_violation, run_search, SearchConfig, StatePredicate};
use framework::{Address, Application};
use lab0::{Msg, PingApplication, PingClient, PingServer, TimerMsg};

// ---------------------------------------------------------------------------
// Reference implementation (correct — for BFS exhaustion test only)
// ---------------------------------------------------------------------------
// The reference impl lives here so it can be used in BFS tests without being
// distributed to students. Students' code is in src/lib.rs with todo!() stubs.

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RefPingServer {
    address: Address,
    app: PingApplication,
}

impl RefPingServer {
    fn new(address: Address) -> Self {
        RefPingServer {
            address,
            app: PingApplication,
        }
    }
}

impl framework::Node for RefPingServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut framework::Out<Self>) {}

    fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
        if let Msg::PingRequest(req) = msg {
            let pong = self.app.execute(req.ping);
            out.send(from, Msg::PongReply(lab0::PongReply { pong }));
        }
    }

    fn on_timer(&mut self, _t: TimerMsg, _out: &mut framework::Out<Self>) {}
}

// ---------------------------------------------------------------------------
// PingClientInit — wrapper that sends a PingRequest + sets timer on init()
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct PingClientInit {
    server: Address,
    pending: Option<lab0::Ping>,
    result: Option<lab0::Pong>,
}

impl PingClientInit {
    fn new(server: Address) -> Self {
        PingClientInit {
            server,
            pending: None,
            result: None,
        }
    }
}

impl framework::Node for PingClientInit {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut framework::Out<Self>) {
        let ping = lab0::Ping("hello".to_string());
        self.pending = Some(ping.clone());
        out.send(
            self.server.clone(),
            Msg::PingRequest(lab0::PingRequest { ping: ping.clone() }),
        );
        out.set_timer(
            TimerMsg::PingTimer(lab0::PingTimer { ping }),
            lab0::PING_RETRY_MS,
            lab0::PING_RETRY_MS * 2,
        );
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut framework::Out<Self>) {
        if let Msg::PongReply(reply) = msg {
            if self
                .pending
                .as_ref()
                .map(|p| p.0 == reply.pong.0)
                .unwrap_or(false)
            {
                self.result = Some(reply.pong);
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
        let TimerMsg::PingTimer(pt) = timer;
        if self.result.is_none() {
            if let Some(ref ping) = self.pending {
                if *ping == pt.ping {
                    out.send(
                        self.server.clone(),
                        Msg::PingRequest(lab0::PingRequest { ping: ping.clone() }),
                    );
                    out.set_timer(
                        TimerMsg::PingTimer(pt),
                        lab0::PING_RETRY_MS,
                        lab0::PING_RETRY_MS * 2,
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helper: build search state with reference server + init client
// ---------------------------------------------------------------------------

fn make_search_state_ref() -> SearchState {
    let server_addr = Address::new("server");
    let client_addr = Address::new("client");
    SearchState::new(vec![
        (
            server_addr.clone(),
            NodeBox::new(RefPingServer::new(server_addr)),
        ),
        (
            client_addr.clone(),
            NodeBox::new(PingClientInit::new(Address::new("server"))),
        ),
    ])
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// The skeleton should compile. This test just verifies struct construction.
#[test]
fn test_skeleton_compiles() {
    let server = PingServer::new(Address::new("server"));
    let client = PingClient::new(Address::new("client"), Address::new("server"));
    // Verify default fields are correct
    assert!(client.result.is_none());
    assert!(client.pending_ping.is_none());
    let _ = server; // suppress unused warning
}

/// BFS on a reference implementation should exhaust the state space
/// for a single client sending one ping (bounded exploration).
#[test]
fn test_bfs_reference_impl_exhausts() {
    let initial = make_search_state_ref();

    // No explicit invariant — just verify correct impl exhausts bounded search
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(10),
        use_dfs: false,
    });

    match result {
        SearchResult::Exhausted { states_explored } => {
            // Correct implementation exhausts bounded search; should explore > 1 state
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

/// BFS with an "always false" invariant catches violation immediately.
#[test]
fn test_bfs_catches_forced_violation() {
    let initial = make_search_state_ref();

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

/// The PingApplication executes correctly (it's not student code — no todo!()).
#[test]
fn test_ping_application_execute() {
    let mut app = PingApplication;
    let result = app.execute(lab0::Ping("hello".to_string()));
    assert_eq!(result, lab0::Pong("hello".to_string()));
}

/// assert_no_violation! macro works with reference impl search.
#[test]
fn test_assert_no_violation_with_ref_impl() {
    let initial = make_search_state_ref();

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(10),
        use_dfs: false,
    });

    // Should not panic
    assert_no_violation!(result);
}

/// BFS on the reference ping-pong impl exhausts the state space and explores > 1 state.
#[test]
fn test_reference_correct() {
    let initial = make_search_state_ref();

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(15),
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
            panic!("Unexpected invariant violation: {}", violated_invariant);
        }
    }
}

/// BFS on a broken server (sends wrong replies) detects a network-growth invariant violation.
#[test]
fn test_reference_broken() {
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct BrokenPingServer {
        #[allow(dead_code)]
        counter: u64,
    }

    impl framework::Node for BrokenPingServer {
        type Msg = Msg;
        type Timer = TimerMsg;
        fn init(&mut self, _out: &mut framework::Out<Self>) {}
        fn handle(&mut self, _msg: Msg, from: Address, out: &mut framework::Out<Self>) {
            // Reply with a unique wrong pong each time, causing network growth
            self.counter += 1;
            let wrong_pong = lab0::Pong(format!("wrong-{}", self.counter));
            out.send(from, Msg::PongReply(lab0::PongReply { pong: wrong_pong }));
        }
        fn on_timer(&mut self, _t: TimerMsg, _out: &mut framework::Out<Self>) {}
    }

    let server_addr = Address::new("server");
    let client_addr = Address::new("client");
    let initial = SearchState::new(vec![
        (server_addr, NodeBox::new(BrokenPingServer { counter: 0 })),
        (
            client_addr,
            NodeBox::new(PingClientInit::new(Address::new("server"))),
        ),
    ]);

    let network_bounded =
        StatePredicate::new("network stays bounded", |s: &SearchState| s.network.len() <= 5);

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
