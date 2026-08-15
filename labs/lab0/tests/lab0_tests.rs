//! Lab 0 graded test suite: Ping-Pong protocol.
//!
//! These tests run against the **student's** `PingServer` and `PingClient`
//! implementations (the `todo!()` stubs in `src/lib.rs`).
//!
//! Tests mirror the Java graded suite (`PingTest.java`):
//!   test01 — single client basic ping
//!   test02 — multiple clients each send one ping
//!   test03 — single client, unreliable (message-dropping) network
//!   test04 — BFS model checker: student PingServer + SearchPingClient
//!
//! Tests marked `#[ignore = "requires student implementation"]` will panic
//! until the student fills in the `todo!()` stubs — that is expected.

use std::time::{Duration, Instant};

use checker::search_state::{NodeBox, SearchState};
use checker::{SearchConfig, SearchStrategy, assert_no_violation, run_search};
use framework::{Address, Application, Client, Node, Out};
use lab0::{Msg, Ping, PingApplication, PingClient, PingRequest, PingServer, Pong, TimerMsg};
use runner::{client_bridge::ClientBridge, network::Network, run_state::RunState};
use serde_json;

// ---------------------------------------------------------------------------
// Search-test label helper (bypasses libtest output capture)
// ---------------------------------------------------------------------------

/// Prints a blue `[ SEARCH ]` label directly to the terminal so it is visible
/// even when the test harness captures stdout/stderr.
#[allow(dead_code)]
fn print_search_label(strategy: &str, test_name: &str) {
    use std::io::Write;
    let msg = format!("\x1b[34m[ SEARCH ]\x1b[0m {test_name} ({strategy})\n");
    #[cfg(unix)]
    {
        if let Ok(mut tty) = std::fs::OpenOptions::new().write(true).open("/dev/tty") {
            let _ = tty.write_all(msg.as_bytes());
            return;
        }
    }
    // Fallback: write directly to stdout fd, which also bypasses libtest capture.
    let _ = std::io::stdout().lock().write_all(msg.as_bytes());
}

/// Prints a blue `[  RUN   ]` label directly to the terminal so it is visible
/// even when the test harness captures stdout/stderr.
#[allow(dead_code)]
fn print_run_label(test_name: &str) {
    use std::io::Write;
    let msg = format!("\x1b[34m[  RUN   ]\x1b[0m {test_name}\n");
    #[cfg(unix)]
    {
        if let Ok(mut tty) = std::fs::OpenOptions::new().write(true).open("/dev/tty") {
            let _ = tty.write_all(msg.as_bytes());
            return;
        }
    }
    let _ = std::io::stdout().lock().write_all(msg.as_bytes());
}

// ---------------------------------------------------------------------------
// Address helpers
// ---------------------------------------------------------------------------

fn server_addr() -> Address {
    Address::new("server")
}

fn client_addr(i: usize) -> Address {
    Address::new(format!("client{}", i))
}

// ---------------------------------------------------------------------------
// Live runner helpers
// ---------------------------------------------------------------------------

/// Build a RunState with the student's PingServer registered.
fn make_run_state() -> (RunState, Network) {
    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());
    rs.add_node(server_addr(), PingServer::new(server_addr()));
    (rs, net)
}

/// Send a PingRequest to the server and wait up to `timeout` for a PongReply.
/// Retries every 50ms if no reply arrives.
fn ping_and_await(bridge: &ClientBridge, ping: Ping, timeout: Duration) -> Pong {
    let req = Msg::PingRequest(PingRequest { ping: ping.clone() });
    let req_json = serde_json::to_string(&req).expect("serialize PingRequest");
    bridge.send(server_addr(), req_json.clone());

    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            panic!("Timed out waiting for Pong({:?})", ping.0);
        }
        let poll = remaining.min(Duration::from_millis(50));
        if let Some(json) = bridge.recv_timeout(poll) {
            if let Ok(Msg::PongReply(reply)) = serde_json::from_str::<Msg>(&json) {
                return reply.pong;
            }
        }
        // Retry
        bridge.send(server_addr(), req_json.clone());
    }
}

// ---------------------------------------------------------------------------
// BFS / search helpers
// ---------------------------------------------------------------------------

/// Forward messages and timers from an `Out<PingClient>` into an `Out<SearchPingClient>`.
fn forward_out_ping(inner_out: &mut Out<PingClient>, out: &mut Out<SearchPingClient>) {
    for env in inner_out.drain_messages() {
        out.send(env.to, env.msg);
    }
    for env in inner_out.drain_timers() {
        out.set_timer(env.timer, env.min_ms, env.max_ms);
    }
}

/// Issue a Ping command through the student's PingClient by calling `send_command`,
/// then emitting the initial PingRequest + PingTimer to kick off the protocol.
/// Returns `true` if the student's `send_command` produced at least one timer.
fn issue_ping(inner: &mut PingClient, ping: Ping, out: &mut Out<SearchPingClient>) -> bool {
    let mut inner_out = Out::<PingClient>::new();
    inner.send_command(ping, &mut inner_out);
    // Drain messages first
    for env in inner_out.drain_messages() {
        out.send(env.to, env.msg);
    }
    // Drain timers — record whether any were set
    let timers = inner_out.drain_timers();
    let has_timer = !timers.is_empty();
    for env in timers {
        out.set_timer(env.timer, env.min_ms, env.max_ms);
    }
    has_timer
}

/// A self-driving wrapper around the student's `PingClient` for model checking.
///
/// Drives the student's PingClient through a sequence of Pings.
/// On init, issues the first ping. When a result is received, verifies it
/// matches the expected Pong and advances to the next command.
/// Sets `done = true` when all pings are complete.
///
/// `timer_armed_after_done` records whether the student's `on_timer` armed a
/// new timer after `done = true`. The Phase 2 invariant checks this flag.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SearchPingClient {
    inner: PingClient,
    remaining: Vec<Ping>,
    expected: Vec<Pong>,
    pub done: bool,
    /// Set to `true` if the student's `on_timer` arms a new timer after `done`.
    pub timer_armed_after_done: bool,
    /// Set to `true` once `send_command` produces at least one timer output.
    pub timer_set_in_send_command: bool,
}

impl SearchPingClient {
    fn new(address: Address, server: Address, pings: Vec<Ping>) -> Self {
        let expected = pings.iter().map(|p| Pong(p.0.clone())).collect();
        SearchPingClient {
            inner: PingClient::new(address, server),
            remaining: pings,
            expected,
            done: false,
            timer_armed_after_done: false,
            timer_set_in_send_command: false,
        }
    }
}

impl Node for SearchPingClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        let mut inner_out = Out::<PingClient>::new();
        self.inner.init(&mut inner_out);
        forward_out_ping(&mut inner_out, out);

        if !self.remaining.is_empty() {
            let ping = self.remaining[0].clone();
            if issue_ping(&mut self.inner, ping, out) {
                self.timer_set_in_send_command = true;
            }
        } else {
            self.done = true;
        }
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        let had_result = self.inner.has_result();
        let mut inner_out = Out::<PingClient>::new();
        self.inner.handle(msg, from, &mut inner_out);
        forward_out_ping(&mut inner_out, out);

        if !had_result && self.inner.has_result() {
            if !self.remaining.is_empty() {
                self.remaining.remove(0);
                self.expected.remove(0);
            }
            // Reset inner result so the next ping can be issued
            self.inner.result = None;
            self.inner.pending_ping = None;

            if self.remaining.is_empty() {
                self.done = true;
            } else {
                let ping = self.remaining[0].clone();
                if issue_ping(&mut self.inner, ping, out) {
                    self.timer_set_in_send_command = true;
                }
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        let was_done = self.done;
        let mut inner_out = Out::<PingClient>::new();
        self.inner.on_timer(timer, &mut inner_out);
        // If already done when this timer fired, check whether the student
        // re-armed a new timer. A correct on_timer guards on pending_ping/result
        // and produces no timer output once done. A buggy unconditional set_timer
        // would re-arm here — record that in the flag for the Phase 2 invariant.
        // Drain any timers to keep BFS finite regardless.
        let new_timers = inner_out.drain_timers();
        if was_done && !new_timers.is_empty() {
            self.timer_armed_after_done = true;
        }
        forward_out_ping(&mut inner_out, out);
    }
}

/// Build a SearchState with 1 student PingServer + 1 SearchPingClient
/// driving the given sequence of pings.
fn make_search_state(pings: Vec<Ping>) -> SearchState {
    let srv = server_addr();
    let cli = client_addr(1);
    SearchState::new(vec![
        (srv.clone(), NodeBox::new(PingServer::new(srv.clone()))),
        (
            cli.clone(),
            NodeBox::new(SearchPingClient::new(cli, srv, pings)),
        ),
    ])
}

// ---------------------------------------------------------------------------
// Unit tests (no student implementation required)
// ---------------------------------------------------------------------------

/// The skeleton should compile and fields be accessible.
fn test_skeleton_compiles() {
    print_run_label("skeleton_compiles");
    let server = PingServer::new(Address::new("server"));
    let client = PingClient::new(Address::new("client"), Address::new("server"));
    assert!(client.result.is_none());
    assert!(client.pending_ping.is_none());
    let _ = server;
}

/// PingApplication executes correctly (not student code — no todo!()).
fn test_ping_application_execute() {
    print_run_label("ping_application_execute");
    let mut app = PingApplication;
    let result = app.execute(Ping("hello".to_string()));
    assert_eq!(result, Pong("hello".to_string()));
}

// ---------------------------------------------------------------------------
// test01 — single client basic ping
// ---------------------------------------------------------------------------

/// test01: A single client sends Ping("Hello, World!") and expects Pong("Hello, World!").
fn test01_basic_ping() {
    print_run_label("01_basic_ping");
    let (mut rs, net) = make_run_state();
    rs.start();
    let bridge = ClientBridge::new(net.clone(), client_addr(1));

    let pong = ping_and_await(
        &bridge,
        Ping("Hello, World!".to_string()),
        Duration::from_secs(5),
    );
    assert_eq!(pong, Pong("Hello, World!".to_string()));

    rs.stop();
}

// ---------------------------------------------------------------------------
// test02 — multiple clients each send one ping
// ---------------------------------------------------------------------------

/// test02: 10 clients each send a distinct ping and expect the matching pong.
fn test02_multiple_clients_ping() {
    print_run_label("02_multiple_clients_ping");
    let (mut rs, net) = make_run_state();
    rs.start();

    let num_clients = 10usize;
    let bridges: Vec<ClientBridge> = (1..=num_clients)
        .map(|i| ClientBridge::new(net.clone(), client_addr(i)))
        .collect();

    for (i, bridge) in bridges.iter().enumerate() {
        let value = format!("hello from client{}", i + 1);
        let pong = ping_and_await(bridge, Ping(value.clone()), Duration::from_secs(5));
        assert_eq!(pong, Pong(value));
    }

    rs.stop();
}

// ---------------------------------------------------------------------------
// test03 — unreliable network, client still gets result via retry
// ---------------------------------------------------------------------------

/// test03: Single client sends 20 pings on a lossy network (50% drop rate).
/// PingClient must retry until it receives each pong.
fn test03_messages_dropped() {
    print_run_label("03_messages_dropped");
    let (mut rs, net) = make_run_state();
    net.set_drop_rate(0.5);
    rs.start();

    let bridge = ClientBridge::new(net.clone(), client_addr(1));
    for i in 1u32..=20 {
        let payload = format!("ping-dropped-{}", i);
        let pong = ping_and_await(&bridge, Ping(payload.clone()), Duration::from_secs(20));
        assert_eq!(pong, Pong(payload));
    }

    rs.stop();
}

// ---------------------------------------------------------------------------
// test04 — BFS model checker
// ---------------------------------------------------------------------------

/// test04: BFS over student PingServer + SearchPingClient.
///
/// Phase 1 (safety): BFS with depth limit. Checks RESULTS_OK holds at every
///   reachable state up to depth 60 — every Pong received must match the Ping sent.
///
/// Phase 2 (timer cleanup): BFS checks that once the client is done (all pings
///   completed), it has no timer remaining in the queue. A correct `on_timer`
///   guards on `result.is_none()` and stops re-arming after receiving a Pong.
///   A buggy unconditional `set_timer` leaves a timer in the queue after done,
///   which this invariant catches directly.
fn test04_ping_search() {
    print_search_label("BFS", "04_ping_search");
    let pings: Vec<Ping> = (1..=5).map(|i| Ping(format!("ping-{}", i))).collect();

    // ---- Phase 1: RESULTS_OK safety check (bounded) -------------------------
    let expected_pongs: Vec<Pong> = pings.iter().map(|p| Pong(p.0.clone())).collect();
    let results_ok = {
        let ep = expected_pongs.clone();
        checker::StatePredicate::new(
            "pong matches ping",
            move |s: &checker::search_state::SearchState| {
                for node in s.nodes.values() {
                    if let Some(c) = node.as_any().downcast_ref::<SearchPingClient>() {
                        if let Some(ref got) = c.inner.result {
                            if !ep.contains(got) {
                                return false;
                            }
                        }
                    }
                }
                true
            },
        )
    };
    let result = run_search(SearchConfig {
        initial: make_search_state(pings.clone()),
        invariants: vec![results_ok],
        max_depth: Some(60),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        event_policy: None,
        max_time: None,
    });
    assert_no_violation!(result);

    // ---- Phase 2: timer-cleanup check (bounded) -----------------------------
    //
    // SearchPingClient.on_timer records `timer_armed_after_done = true` if the
    // student's handler re-arms a timer after the workload is complete.
    // A correct on_timer guards on pending_ping/result and produces no new timer
    // once done. A buggy unconditional `set_timer` fires every time the timer
    // triggers, setting this flag — caught by the invariant below.
    let no_timer_armed_after_done = checker::StatePredicate::new(
        "no timer armed after client done",
        |s: &checker::search_state::SearchState| {
            s.nodes.values().all(|node| {
                node.as_any()
                    .downcast_ref::<SearchPingClient>()
                    .map_or(true, |c| !c.timer_armed_after_done)
            })
        },
    );
    let result2 = run_search(SearchConfig {
        initial: make_search_state(pings.clone()),
        invariants: vec![no_timer_armed_after_done],
        max_depth: Some(60),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        event_policy: None,
        max_time: None,
    });
    assert_no_violation!(result2);

    // ---- Phase 3: send_command sets a timer -----------------------------------
    //
    // SearchPingClient.issue_ping records `timer_set_in_send_command = true` if the
    // student's send_command produces at least one timer. Without this timer the
    // retry path is never exercised and the client would stall on a lossy network.
    let timer_set = checker::StatePredicate::new(
        "send_command sets a retry timer",
        |s: &checker::search_state::SearchState| {
            s.nodes.values().all(|node| {
                node.as_any()
                    .downcast_ref::<SearchPingClient>()
                    // Only check nodes that have already issued at least one ping
                    // (i.e. init has run and remaining < original count, or done).
                    // We detect this by checking whether inner.pending_ping was ever
                    // set: if done==true OR a result has been received, a ping was
                    // issued and the flag must be true.
                    .map_or(true, |c| {
                        let issued_at_least_one =
                            c.done || c.inner.result.is_some() || c.inner.pending_ping.is_some();
                        !issued_at_least_one || c.timer_set_in_send_command
                    })
            })
        },
    );
    let result3 = run_search(SearchConfig {
        initial: make_search_state(pings),
        invariants: vec![timer_set],
        max_depth: Some(10),
        strategy: SearchStrategy::Bfs,
        prune: vec![],
        event_policy: None,
        max_time: None,
    });
    assert_no_violation!(result3);
}

// ---------------------------------------------------------------------------
// Custom test harness main
// ---------------------------------------------------------------------------

/// A single test entry for the custom harness.
struct TestEntry {
    name: &'static str,
    func: fn(),
    ignored: bool,
}

fn main() {
    let args: Vec<String> = std::env::args().collect();
    let include_ignored = args
        .iter()
        .any(|a| a == "--include-ignored" || a == "--ignored");

    // Optional name filter: any positional arg that isn't a flag
    let filter: Option<&str> = args
        .iter()
        .skip(1)
        .find(|a| !a.starts_with('-'))
        .map(|s| s.as_str());

    let tests: Vec<TestEntry> = vec![
        TestEntry {
            name: "skeleton_compiles",
            func: test_skeleton_compiles,
            ignored: false,
        },
        TestEntry {
            name: "ping_application_execute",
            func: test_ping_application_execute,
            ignored: false,
        },
        TestEntry {
            name: "01_basic_ping",
            func: test01_basic_ping,
            ignored: true,
        },
        TestEntry {
            name: "02_multiple_clients_ping",
            func: test02_multiple_clients_ping,
            ignored: true,
        },
        TestEntry {
            name: "03_messages_dropped",
            func: test03_messages_dropped,
            ignored: true,
        },
        TestEntry {
            name: "04_ping_search",
            func: test04_ping_search,
            ignored: true,
        },
    ];

    let mut passed = 0u32;
    let mut failed = 0u32;
    let mut skipped = 0u32;
    let mut failures: Vec<&str> = Vec::new();

    for t in &tests {
        // Apply name filter if provided
        if let Some(f) = filter {
            if !t.name.contains(f) {
                continue;
            }
        }

        if t.ignored && !include_ignored {
            skipped += 1;
            continue;
        }

        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(t.func));
        match result {
            Ok(()) => {
                eprint!("\x1b[32m[  PASS  ]\x1b[0m {}\n", t.name);
                passed += 1;
            }
            Err(_) => {
                eprint!("\x1b[31m[  FAIL  ]\x1b[0m {}\n", t.name);
                failed += 1;
                failures.push(t.name);
            }
        }
    }

    eprintln!();
    eprintln!("{} passed, {} failed, {} skipped", passed, failed, skipped);
    if !failures.is_empty() {
        eprintln!("failures:");
        for name in &failures {
            eprintln!("    {}", name);
        }
        std::process::exit(1);
    }
}
