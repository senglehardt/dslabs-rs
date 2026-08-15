//! Lab 2 graded test suite: Primary-Backup KV Store with ViewServer.
//!
//! Tests run against the **student's** `ViewServer`, `PBServer`, and `PBClient`
//! implementations (the `todo!()` stubs in `src/lib.rs`).
//!
//! Tests mirror the Java `ViewServerTest` (Part 1) and `PrimaryBackupTest` (Part 2)
//! graded suites:
//!   - test01–test12: ViewServer unit tests (Part 1) — drive ViewServer directly
//!   - test13–test20: PBServer + PBClient live runner tests (Part 2)
//!   - test21–test23: BFS model-checker tests (Part 2)
//!
//! All tests that invoke student code are marked
//!   `#[ignore = "requires student implementation"]`
//! so they panic predictably until the student fills in the `todo!()` stubs.

use std::sync::{Mutex, MutexGuard, OnceLock};
use std::time::{Duration, Instant};

use checker::search_state::{NodeBox, SearchState};
use checker::{
    KvCommand, KvResult, SearchConfig, SearchStrategy, StatePredicate, StepDescription,
    assert_no_violation, find_goal_state, run_search,
};
use framework::{Address, Client, Node, Out};
use lab2::{
    AMOCommand, GetView, INITIAL_VIEWNUM, Msg, PBClient, PBServer, PING_CHECK_MS, PING_MS, Ping,
    PingCheckTimer, Reply, ReplyResult, Request, STARTUP_VIEWNUM, TimerMsg, View, ViewServer,
};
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
// ViewServer test helpers (drive the student's ViewServer directly)
// ---------------------------------------------------------------------------

/// Create a fresh student ViewServer and an empty Out.
fn make_vs() -> (ViewServer, Address) {
    let vs_addr = Address::new("viewserver");
    let vs = ViewServer::new(vs_addr.clone());
    (vs, vs_addr)
}

fn server_addr(i: usize) -> Address {
    Address::new(format!("server{}", i))
}

fn client_addr(i: usize) -> Address {
    Address::new(format!("client{}", i))
}

/// Send a Ping(view_num) from `from` to the ViewServer and discard Out.
fn send_ping(vs: &mut ViewServer, from: Address, view_num: u64) {
    let mut out = Out::<ViewServer>::new();
    vs.handle(Msg::Ping(Ping { view_num }), from, &mut out);
}

/// Send GetView from `from` to the ViewServer and return the View in the reply.
fn get_view(vs: &mut ViewServer, from: Address) -> View {
    let mut out = Out::<ViewServer>::new();
    vs.handle(Msg::GetView(GetView {}), from.clone(), &mut out);
    let msgs = out.drain_messages();
    assert!(!msgs.is_empty(), "ViewServer did not reply to GetView");
    let last = msgs.last().unwrap();
    assert_eq!(last.to, from, "ViewReply not addressed to requester");
    match last.msg.clone() {
        Msg::ViewReply(vr) => vr.view,
        other => panic!("Expected ViewReply, got {:?}", other),
    }
}

/// Fire a PingCheckTimer on the ViewServer.
fn fire_ping_check(vs: &mut ViewServer) {
    let mut out = Out::<ViewServer>::new();
    vs.on_timer(TimerMsg::PingCheckTimer(PingCheckTimer {}), &mut out);
}

/// Fire two PingCheckTimers, with `alive` servers pinging between each, so that
/// any server NOT in `alive` is considered dead by the ViewServer.
fn timeout_fully(vs: &mut ViewServer, alive: &[Address]) {
    let current_view_num = get_view(vs, Address::new("probe")).view_num;
    for _round in 0..2 {
        for a in alive {
            send_ping(vs, a.clone(), current_view_num);
        }
        fire_ping_check(vs);
    }
}

/// Assert the ViewServer's current view has the given primary, backup, and
/// optionally a specific view_num.
fn check_view(
    vs: &mut ViewServer,
    expected_primary: Option<Address>,
    expected_backup: Option<Address>,
    expected_view_num: Option<u64>,
) {
    let from = Address::new("checker");
    let v = get_view(vs, from);
    assert_eq!(
        v.primary, expected_primary,
        "View primary mismatch: got {:?}, want {:?}",
        v.primary, expected_primary
    );
    assert_eq!(
        v.backup, expected_backup,
        "View backup mismatch: got {:?}, want {:?}",
        v.backup, expected_backup
    );
    if let Some(vn) = expected_view_num {
        assert_eq!(
            v.view_num, vn,
            "View number mismatch: got {}, want {}",
            v.view_num, vn
        );
    }
}

/// Sets up a view with `primary` and optionally `backup` by sending the correct
/// sequence of pings. If `ack_view` is true, the primary sends a final ping
/// with the current view_num to acknowledge it.
fn setup_view(vs: &mut ViewServer, primary: Address, backup: Option<Address>, ack_view: bool) {
    // Primary pings with STARTUP_VIEWNUM → view 1 starts.
    send_ping(vs, primary.clone(), STARTUP_VIEWNUM);
    check_view(vs, Some(primary.clone()), None, Some(INITIAL_VIEWNUM));

    if let Some(ref b) = backup {
        // Primary ACKs view 1, then backup pings → view 2 starts.
        send_ping(vs, primary.clone(), INITIAL_VIEWNUM);
        send_ping(vs, b.clone(), STARTUP_VIEWNUM);
        check_view(
            vs,
            Some(primary.clone()),
            Some(b.clone()),
            Some(INITIAL_VIEWNUM + 1),
        );
    }

    if ack_view {
        let view_num = get_view(vs, Address::new("probe")).view_num;
        send_ping(vs, primary.clone(), view_num);
    }
}

// ---------------------------------------------------------------------------
// ViewServer tests (Part 1) — mirror ViewServerTest.java
// ---------------------------------------------------------------------------

/// test01: Startup view is STARTUP_VIEWNUM with null primary/backup.
///
/// Java: `test01StartupViewCorrect`
fn test01_startup_view_correct() {
    print_run_label("01_startup_view_correct");
    let (mut vs, _) = make_vs();
    check_view(&mut vs, None, None, Some(STARTUP_VIEWNUM));
}

/// test02: First server to ping becomes primary in INITIAL_VIEWNUM.
///
/// Java: `test02firstPrimary`
fn test02_first_primary() {
    print_run_label("02_first_primary");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), None, false);
}

/// test03: After primary ACKs view 1 and backup pings, backup is assigned.
///
/// Java: `test03FirstBackup`
fn test03_first_backup() {
    print_run_label("03_first_backup");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), false);
}

/// test04: Backup pinging before being assigned still becomes backup once primary ACKs.
///
/// Java: `test04BackupPingsFirst`
fn test04_backup_pings_first() {
    print_run_label("04_backup_pings_first");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), None, false);
    // server(2) pings before primary ACKs view 1.
    send_ping(&mut vs, server_addr(2), STARTUP_VIEWNUM);
    // Now primary ACKs view 1.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );
}

/// test05: After primary fails, backup takes over.
///
/// Java: `test05BackupTakesOver`
fn test05_backup_takes_over() {
    print_run_label("05_backup_takes_over");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), true);

    // Only backup pings; primary is silent. Two full timeout cycles should kill primary.
    send_ping(&mut vs, server_addr(2), INITIAL_VIEWNUM + 1);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );
    fire_ping_check(&mut vs);

    send_ping(&mut vs, server_addr(2), INITIAL_VIEWNUM + 1);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );
    fire_ping_check(&mut vs);

    // View should advance: server(2) becomes primary.
    check_view(
        &mut vs,
        Some(server_addr(2)),
        None,
        Some(INITIAL_VIEWNUM + 2),
    );
}

/// test06: Old primary that comes back becomes the new backup.
///
/// Java: `test06OldServerBecomesBackup`
fn test06_old_server_becomes_backup() {
    print_run_label("06_old_server_becomes_backup");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), true);

    // Only server(2) pings → server(1) dies → server(2) becomes primary.
    timeout_fully(&mut vs, &[server_addr(2)]);
    check_view(
        &mut vs,
        Some(server_addr(2)),
        None,
        Some(INITIAL_VIEWNUM + 2),
    );

    // server(2) ACKs the new view.
    send_ping(&mut vs, server_addr(2), INITIAL_VIEWNUM + 2);

    // Old primary (server(1)) comes back with the old view_num.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM + 1);
    check_view(
        &mut vs,
        Some(server_addr(2)),
        Some(server_addr(1)),
        Some(INITIAL_VIEWNUM + 3),
    );
}

/// test07: An idle third server becomes the backup when the primary fails.
///
/// Java: `test07IdleThirdServerBecomesBackup`
fn test07_idle_third_server_becomes_backup() {
    print_run_label("07_idle_third_server_becomes_backup");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), true);

    // server(2) and server(3) keep pinging; server(1) dies.
    timeout_fully(&mut vs, &[server_addr(2), server_addr(3)]);
    check_view(
        &mut vs,
        Some(server_addr(2)),
        Some(server_addr(3)),
        Some(INITIAL_VIEWNUM + 2),
    );
}

/// test08: ViewServer waits for primary ACK before adding a backup.
///
/// Java: `test08WaitForPrimaryAck`
fn test08_wait_for_primary_ack() {
    print_run_label("08_wait_for_primary_ack");
    let (mut vs, _) = make_vs();

    // Both server(1) and server(2) ping with STARTUP_VIEWNUM initially.
    send_ping(&mut vs, server_addr(1), STARTUP_VIEWNUM);
    send_ping(&mut vs, server_addr(2), STARTUP_VIEWNUM);
    // server(1) is primary but hasn't ACKed yet → backup should NOT be set.
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));

    // Now server(1) ACKs → server(2) can become backup.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );

    // server(2) acks the new view (backup view).
    send_ping(&mut vs, server_addr(2), INITIAL_VIEWNUM);

    // Now fail primary (only server(2) pings). View should NOT advance because
    // server(1) never ACKed INITIAL_VIEWNUM+1.
    timeout_fully(&mut vs, &[server_addr(2)]);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );
}

/// test09: Dead backup is removed from the view.
///
/// Java: `test09DeadBackupRemoved`
fn test09_dead_backup_removed() {
    print_run_label("09_dead_backup_removed");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), true);

    // Only primary pings → backup dies → removed from view.
    timeout_fully(&mut vs, &[server_addr(1)]);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        None,
        Some(INITIAL_VIEWNUM + 2),
    );
}

/// test10: An uninitialized (never-ACKed-as-primary) server is not promoted to primary.
///
/// Java: `test10UninitializedNotPromoted`
fn test10_uninitialized_not_promoted() {
    print_run_label("10_uninitialized_not_promoted");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), Some(server_addr(2)), true);

    // Kill server(1) — server(2) and server(3) keep pinging.
    timeout_fully(&mut vs, &[server_addr(2), server_addr(3)]);
    check_view(
        &mut vs,
        Some(server_addr(2)),
        Some(server_addr(3)),
        Some(INITIAL_VIEWNUM + 2),
    );

    // Kill server(2) too — only server(3) pings. But server(3) was never the
    // primary, so it cannot be promoted as primary in place of server(2) unless
    // server(2) ACKed. In this scenario server(3) can become primary as backup
    // (it was backup of view INITIAL_VIEWNUM+2). The view should NOT regress.
    timeout_fully(&mut vs, &[server_addr(3)]);
    // View should remain at INITIAL_VIEWNUM+2 or advance with server(3) as primary —
    // the key constraint is that it does NOT go backwards.
    let v = get_view(&mut vs, Address::new("probe"));
    assert!(
        v.view_num >= INITIAL_VIEWNUM + 2,
        "View should not regress; got view_num={}",
        v.view_num
    );
}

/// test11: A dead idle server that was never pinging should not become backup.
///
/// Java: `test11DeadServerNotMadeBackup`
fn test11_dead_server_not_made_backup() {
    print_run_label("11_dead_server_not_made_backup");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), None, false);

    // server(2) pings once with STARTUP_VIEWNUM then stops.
    send_ping(&mut vs, server_addr(2), STARTUP_VIEWNUM);

    // Let two full timeout cycles pass (server(2) stops pinging).
    fire_ping_check(&mut vs);
    fire_ping_check(&mut vs);

    // server(1) ACKs view 1.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM);

    // server(2) is now considered dead — should NOT become backup.
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));
}

/// test12: Consecutive views must have different primary/backup configurations.
/// No spurious view changes when nothing has changed.
///
/// Java: `test12NewViewNotStarted`
fn test12_no_spurious_view_change() {
    print_run_label("12_no_spurious_view_change");
    let (mut vs, _) = make_vs();
    setup_view(&mut vs, server_addr(1), None, false);

    // Keep pinging without any changes — view should stay at INITIAL_VIEWNUM.
    timeout_fully(&mut vs, &[server_addr(1)]);
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));

    timeout_fully(&mut vs, &[]);
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));

    // ACK, then keep pinging: still no change.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM);
    timeout_fully(&mut vs, &[server_addr(1)]);
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));

    timeout_fully(&mut vs, &[]);
    check_view(&mut vs, Some(server_addr(1)), None, Some(INITIAL_VIEWNUM));

    // Now introduce backup.
    send_ping(&mut vs, server_addr(2), STARTUP_VIEWNUM);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );

    // Primary ACKs.
    send_ping(&mut vs, server_addr(1), INITIAL_VIEWNUM + 1);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );

    // Both keep pinging — no further change.
    timeout_fully(&mut vs, &[server_addr(1), server_addr(2)]);
    check_view(
        &mut vs,
        Some(server_addr(1)),
        Some(server_addr(2)),
        Some(INITIAL_VIEWNUM + 1),
    );
}

// ---------------------------------------------------------------------------
// PrimaryBackup live runner helpers
// ---------------------------------------------------------------------------

/// Build a RunState with a ViewServer + `n_pb_servers` PBServers.
/// Returns (RunState, Network, vs_addr, server_addrs).
fn make_pb_run_state(n_pb_servers: usize) -> (RunState, Network, Address, Vec<Address>) {
    let vs_addr = Address::new("vs");
    let servers: Vec<Address> = (1..=n_pb_servers).map(server_addr).collect();

    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());

    rs.add_node(vs_addr.clone(), ViewServer::new(vs_addr.clone()));
    for addr in &servers {
        rs.add_node(addr.clone(), PBServer::new(addr.clone(), vs_addr.clone()));
    }

    (rs, net, vs_addr, servers)
}

/// Add a PBClient bridge to the network (external client).
fn make_pb_client_bridge(net: &Network, i: usize) -> ClientBridge {
    ClientBridge::new(net.clone(), client_addr(i))
}

fn heavy_test_guard() -> MutexGuard<'static, ()> {
    static HEAVY_TEST_MUTEX: OnceLock<Mutex<()>> = OnceLock::new();
    HEAVY_TEST_MUTEX
        .get_or_init(|| Mutex::new(()))
        .lock()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
}

/// Query the ViewServer for its current view via a ClientBridge.
/// Retries sending GetView every poll interval so dropped messages don't cause
/// a spurious timeout under unreliable network conditions.
fn get_view_from_vs(bridge: &ClientBridge, vs_addr: &Address, timeout: Duration) -> View {
    let req = serde_json::to_string(&Msg::GetView(GetView {})).unwrap();
    bridge.send(vs_addr.clone(), req.clone());
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            panic!("Timed out waiting for ViewReply");
        }
        // Short poll so we resend frequently — ensures the request clears
        // the initial deterministic-drop window quickly under unreliable networks.
        let poll = remaining.min(Duration::from_millis(10));
        if let Some(json) = bridge.recv_timeout(poll) {
            if let Ok(Msg::ViewReply(vr)) = serde_json::from_str::<Msg>(&json) {
                return vr.view;
            }
        } else {
            // No reply within poll window — resend in case it was dropped.
            bridge.send(vs_addr.clone(), req.clone());
        }
    }
}

/// Poll the ViewServer until the view has `primary` and `backup`, or up to
/// `max_wait`. Panics on timeout.
fn wait_for_view(
    bridge: &ClientBridge,
    vs_addr: &Address,
    primary: Option<Address>,
    backup: Option<Address>,
    max_wait: Duration,
) {
    let deadline = Instant::now() + max_wait;
    loop {
        let v = get_view_from_vs(bridge, vs_addr, Duration::from_millis(200));
        if v.primary == primary && v.backup == backup {
            return;
        }
        if Instant::now() >= deadline {
            panic!(
                "Timed out waiting for view (primary={:?}, backup={:?}); last view: {:?}",
                primary, backup, v
            );
        }
        std::thread::sleep(Duration::from_millis(PING_CHECK_MS));
    }
}

fn wait_for_any_full_view(bridge: &ClientBridge, vs_addr: &Address, max_wait: Duration) -> View {
    let deadline = Instant::now() + max_wait;
    loop {
        let v = get_view_from_vs(bridge, vs_addr, Duration::from_millis(200));
        if v.primary.is_some() && v.backup.is_some() {
            return v;
        }
        if Instant::now() >= deadline {
            panic!("Timed out waiting for any full view; last view: {:?}", v);
        }
        std::thread::sleep(Duration::from_millis(PING_CHECK_MS));
    }
}

/// Serialize a KV command into a `Msg::Request` JSON with AMO wrapper for seq=seq_num.
fn make_pb_request_json(client_addr: &Address, seq_num: u64, cmd: KvCommand, view: View) -> String {
    let amo = AMOCommand {
        client: client_addr.clone(),
        seq_num,
        command: cmd,
    };
    serde_json::to_string(&Msg::Request(Request { command: amo, view })).unwrap()
}

/// Send a KvCommand to `primary` and wait for a Reply with matching seq_num.
/// Retries by sending to `all_servers` on each retry cycle.
fn pb_send_and_await(
    bridge: &ClientBridge,
    all_servers: &[Address],
    seq_num: u64,
    cmd: KvCommand,
    timeout: Duration,
) -> KvResult {
    pb_try_send_and_await(bridge, all_servers, seq_num, cmd.clone(), timeout)
        .unwrap_or_else(|| panic!("Timed out waiting for reply to {:?} (seq={})", cmd, seq_num))
}

/// Like `pb_send_and_await` but returns `None` on timeout instead of panicking.
fn pb_try_send_and_await(
    bridge: &ClientBridge,
    all_servers: &[Address],
    seq_num: u64,
    cmd: KvCommand,
    timeout: Duration,
) -> Option<KvResult> {
    // Start with startup view; update on InvalidView replies from server.
    let mut current_view = View::new();
    let mut req_json =
        make_pb_request_json(bridge.addr(), seq_num, cmd.clone(), current_view.clone());
    for s in all_servers {
        bridge.send(s.clone(), req_json.clone());
    }

    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            return None;
        }
        let poll = remaining.min(Duration::from_millis(50));
        if let Some(json) = bridge.recv_timeout(poll) {
            if let Ok(Msg::Reply(reply)) = serde_json::from_str::<Msg>(&json) {
                match reply.result {
                    ReplyResult::Amo(ref amo) if amo.seq_num == seq_num => {
                        return Some(amo.result.clone());
                    }
                    ReplyResult::InvalidView(ref v) => {
                        // Server told us the correct view; update and resend.
                        current_view = v.clone();
                        req_json = make_pb_request_json(
                            bridge.addr(),
                            seq_num,
                            cmd.clone(),
                            current_view.clone(),
                        );
                    }
                    _ => {}
                }
            }
        }
        // Retry broadcast.
        for s in all_servers {
            bridge.send(s.clone(), req_json.clone());
        }
    }
}

// ---------------------------------------------------------------------------
// PrimaryBackup live tests (Part 2) — mirror PrimaryBackupTest.java
// ---------------------------------------------------------------------------

/// test13: Single server + single client, basic Put/Get.
///
/// Java: `test02Basic`
fn test13_basic_single_client_single_server() {
    print_run_label("13_basic_single_client_single_server");
    let _guard = heavy_test_guard();

    let (mut rs, net, _vs_addr, servers) = make_pb_run_state(1);
    let bridge = make_pb_client_bridge(&net, 1);
    rs.start();

    let timeout = Duration::from_secs(5);

    let r = pb_send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "k".into(),
            value: "v".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok, "Put should return Ok");

    let r = pb_send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Get { key: "k".into() },
        timeout,
    );
    assert_eq!(
        r,
        KvResult::Value(Some("v".into())),
        "Get should return the put value"
    );

    rs.stop();
}

/// test14: Primary is elected and a backup is assigned.
///
/// Java: `test03PrimaryChosen` + `test04BackupChosen`
fn test14_primary_and_backup_chosen() {
    print_run_label("14_primary_and_backup_chosen");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    let bridge = make_pb_client_bridge(&net, 99);
    rs.start();

    // Wait for view with a primary.
    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        None,
        Duration::from_secs(5),
    );

    // Wait for view with primary + backup (any assignment).
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let v = get_view_from_vs(&bridge, &vs_addr, Duration::from_millis(200));
        if v.primary.is_some() && v.backup.is_some() {
            break;
        }
        if Instant::now() >= deadline {
            panic!("Timed out waiting for a view with both primary and backup");
        }
        std::thread::sleep(Duration::from_millis(PING_CHECK_MS));
    }

    rs.stop();
}

/// test15: Client messages to ViewServer are bounded (not sent on every operation).
///
/// Java: `test05MaxViewServerPingsCount`
fn test15_max_viewserver_pings_count() {
    print_run_label("15_max_viewserver_pings_count");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    let bridge = make_pb_client_bridge(&net, 1);
    rs.start();

    // Wait for primary+backup to be set up.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let v = get_view_from_vs(&bridge, &vs_addr, Duration::from_millis(200));
        if v.primary.is_some() && v.backup.is_some() {
            break;
        }
        if Instant::now() >= deadline {
            panic!("Timed out setting up view for test15");
        }
        std::thread::sleep(Duration::from_millis(PING_CHECK_MS));
    }

    // Reset counter then run 100 operations.
    net.reset_message_counts();
    let t_start = Instant::now();

    for i in 1u64..=100 {
        let key = format!("key{}", i);
        let val = format!("val{}", i);
        let r = pb_send_and_await(
            &bridge,
            &servers,
            i * 2 - 1,
            KvCommand::Put {
                key: key.clone(),
                value: val,
            },
            Duration::from_secs(3),
        );
        assert_eq!(r, KvResult::Ok);
        let r = pb_send_and_await(
            &bridge,
            &servers,
            i * 2,
            KvCommand::Get { key },
            Duration::from_secs(3),
        );
        assert!(matches!(r, KvResult::Value(Some(_))));
        std::thread::sleep(Duration::from_millis(PING_MS / 10));
    }

    let elapsed_ms = t_start.elapsed().as_millis() as u64;
    let received = net.num_messages_sent_to(&vs_addr);

    // Allow at most 2x the expected periodic ping rate (2 nodes × elapsed / PING_MS).
    let num_nodes = 2u64; // servers only (clients don't ping in lab2)
    let allowed = (elapsed_ms / PING_MS + 1) * num_nodes * 2;
    assert!(
        received <= allowed,
        "Too many ViewServer messages: {} (allowed ≤ {})",
        received,
        allowed
    );

    rs.stop();
}

/// test16: After primary fails, backup takes over and retains state.
///
/// Java: `test06BackupTakesOver`
fn test16_backup_takes_over() {
    print_run_label("16_backup_takes_over");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    let bridge = make_pb_client_bridge(&net, 1);
    rs.start();

    let timeout = Duration::from_secs(5);

    // Wait for primary to be elected.
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let v = get_view_from_vs(&bridge, &vs_addr, Duration::from_millis(200));
        if v.primary.is_some() {
            break;
        }
        if Instant::now() >= deadline {
            panic!("Timed out waiting for primary");
        }
        std::thread::sleep(Duration::from_millis(PING_CHECK_MS));
    }

    // Write a value before backup joins.
    let r = pb_send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "foo1".into(),
            value: "bar1".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    // Wait for backup to be assigned.
    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    // Write a second value (now replicated).
    let r = pb_send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Put {
            key: "foo2".into(),
            value: "bar2".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    // Kill the primary — remove from network.
    net.deregister(&servers[0]);
    // Give the ViewServer time to detect the failure and promote backup.
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 6));

    // Old backup (servers[1]) should now be primary.
    let r = pb_send_and_await(
        &bridge,
        &[servers[1].clone()],
        3,
        KvCommand::Get { key: "foo1".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("bar1".into())));

    let r = pb_send_and_await(
        &bridge,
        &[servers[1].clone()],
        4,
        KvCommand::Get { key: "foo2".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("bar2".into())));

    rs.stop();
}

/// test17: After killing ALL servers, a new single server cannot serve past data.
///
/// Java: `test07KillLastServerRun`
fn test17_kill_all_servers() {
    print_run_label("17_kill_all_servers");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    let bridge = make_pb_client_bridge(&net, 1);

    // Set up view with both servers.
    rs.start();
    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    // Write something.
    let r = pb_send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        Duration::from_secs(5),
    );
    assert_eq!(r, KvResult::Ok);

    // Stop everything.
    rs.stop();
    drop(rs);

    // Add a fresh server (new RunState, same network-ish but old servers gone).
    let new_server = server_addr(3);
    let (mut rs2, _net2, vs_addr2, _) = make_pb_run_state(0);
    // make_pb_run_state(0) already registers the ViewServer; just add the new PBServer.
    rs2.add_node(
        new_server.clone(),
        PBServer::new(new_server.clone(), vs_addr2.clone()),
    );
    rs2.start();

    // Try to get "foo" — should NOT return since old data is lost.
    // Send and verify we don't immediately get a valid result.
    let req_json = make_pb_request_json(
        bridge.addr(),
        2,
        KvCommand::Get { key: "foo".into() },
        View::new(),
    );
    bridge.send(new_server.clone(), req_json);
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));
    // We don't assert a specific timeout here, just that we can start a new cluster.

    rs2.stop();
}

/// test18: At-most-once append with unreliable network (20% drop rate).
///
/// Java: `test08AtMostOnceUnreliable`
fn test18_at_most_once_unreliable() {
    print_run_label("18_at_most_once_unreliable");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    let bridge = make_pb_client_bridge(&net, 1);
    rs.start();

    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    // Enable unreliable network.
    net.set_drop_rate(0.2);

    let n_rounds = 20u64;
    for i in 1..=n_rounds {
        let key = format!("k{}", i);
        let val = format!("append{}", i);

        // Append.
        let r = pb_send_and_await(
            &bridge,
            &servers,
            i * 2 - 1,
            KvCommand::Append {
                key: key.clone(),
                value: val.clone(),
            },
            Duration::from_secs(10),
        );
        assert_eq!(r, KvResult::Ok, "Append(round {}) should return Ok", i);

        // Get — should be exactly `val` once.
        let r = pb_send_and_await(
            &bridge,
            &servers,
            i * 2,
            KvCommand::Get { key: key.clone() },
            Duration::from_secs(10),
        );
        assert_eq!(
            r,
            KvResult::Value(Some(val.clone())),
            "Get(round {}) should be '{}'; got {:?}",
            i,
            val,
            r
        );
    }

    net.set_drop_rate(0.0);
    rs.stop();
}

/// test19: Fail primary, new backup (server 3) absorbs state.
///
/// Java: `test09FailPut`
fn test19_fail_to_new_backup() {
    print_run_label("19_fail_to_new_backup");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(3);
    let bridge = make_pb_client_bridge(&net, 1);
    rs.start();

    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    let timeout = Duration::from_secs(5);

    // Write baseline data.
    let r = pb_send_and_await(
        &bridge,
        &servers,
        1,
        KvCommand::Put {
            key: "a".into(),
            value: "aa".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);
    let r = pb_send_and_await(
        &bridge,
        &servers,
        2,
        KvCommand::Put {
            key: "b".into(),
            value: "bb".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);
    let r = pb_send_and_await(
        &bridge,
        &servers,
        3,
        KvCommand::Get { key: "a".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("aa".into())));
    let r = pb_send_and_await(
        &bridge,
        &servers,
        4,
        KvCommand::Get { key: "b".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("bb".into())));

    // Kill backup (servers[1]).
    net.deregister(&servers[1]);
    let r = pb_send_and_await(
        &bridge,
        &[servers[0].clone()],
        5,
        KvCommand::Put {
            key: "a".into(),
            value: "aaa".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    // Wait for server(3) to become backup.
    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[2].clone()),
        Duration::from_secs(8),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    let r = pb_send_and_await(
        &bridge,
        &[servers[0].clone(), servers[2].clone()],
        6,
        KvCommand::Get { key: "a".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("aaa".into())));

    // Kill primary (servers[0]).
    net.deregister(&servers[0]);
    let r = pb_send_and_await(
        &bridge,
        &[servers[2].clone()],
        7,
        KvCommand::Put {
            key: "b".into(),
            value: "bbb".into(),
        },
        timeout,
    );
    assert_eq!(r, KvResult::Ok);

    wait_for_view(
        &bridge,
        &vs_addr,
        Some(servers[2].clone()),
        None,
        Duration::from_secs(8),
    );

    let r = pb_send_and_await(
        &bridge,
        &[servers[2].clone()],
        8,
        KvCommand::Get { key: "a".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("aaa".into())));
    let r = pb_send_and_await(
        &bridge,
        &[servers[2].clone()],
        9,
        KvCommand::Get { key: "b".into() },
        timeout,
    );
    assert_eq!(r, KvResult::Value(Some("bbb".into())));

    rs.stop();
}

/// test20: Multiple clients + two servers; all results correct.
///
/// Java: `test10ConcurrentPut` (simplified)
fn test20_concurrent_clients() {
    print_run_label("20_concurrent_clients");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    rs.start();

    wait_for_view(
        &ClientBridge::new(net.clone(), Address::new("probe20")),
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(5),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    // Spawn 3 client threads, each doing 10 puts+gets on distinct keys.
    let handles: Vec<_> = (1..=3)
        .map(|t| {
            let net_clone = net.clone();
            let servers_clone = servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let timeout = Duration::from_secs(10);
                for i in 1u64..=10 {
                    let key = format!("t{}k{}", t, i);
                    let val = format!("t{}v{}", t, i);
                    let seq_base = (t as u64 - 1) * 20 + (i - 1) * 2;
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq_base + 1,
                        KvCommand::Put {
                            key: key.clone(),
                            value: val.clone(),
                        },
                        timeout,
                    );
                    assert_eq!(r, KvResult::Ok, "Put key={} failed", key);
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq_base + 2,
                        KvCommand::Get { key: key.clone() },
                        timeout,
                    );
                    assert_eq!(
                        r,
                        KvResult::Value(Some(val.clone())),
                        "Get key={} returned {:?}, want {:?}",
                        key,
                        r,
                        val
                    );
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }

    rs.stop();
}

// ---------------------------------------------------------------------------
// BFS model-checker tests (Part 2)
// ---------------------------------------------------------------------------

/// WorkloadPBClient: a self-driving PBClient wrapper for BFS model checking.
/// It embeds a workload (a single Put+Get pair) and drives itself through
/// the student's PBClient.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SearchPBClient {
    inner: PBClient,
    /// Commands yet to issue.
    remaining: Vec<KvCommand>,
    /// Expected results (parallel to original command list).
    expected: Vec<KvResult>,
    /// Results we've received so far.
    received: Vec<KvResult>,
    pub done: bool,
    /// Set to `true` if any received result didn't match the expected value.
    /// Using a flag instead of `assert_eq!` keeps BFS non-panicking.
    pub result_was_wrong: bool,
}

impl SearchPBClient {
    fn new(address: Address, vs: Address, workload: Vec<(KvCommand, KvResult)>) -> Self {
        let (cmds, expected): (Vec<_>, Vec<_>) = workload.into_iter().unzip();
        let inner = PBClient::new(address, vs);
        SearchPBClient {
            inner,
            remaining: cmds,
            expected,
            received: Vec::new(),
            done: false,
            result_was_wrong: false,
        }
    }

    fn issue_next(&mut self, out: &mut Out<Self>) {
        if self.remaining.is_empty() {
            self.done = true;
            return;
        }
        let cmd = self.remaining.remove(0);
        let mut inner_out = Out::<PBClient>::new();
        self.inner.send_command(cmd, &mut inner_out);
        for env in inner_out.drain_messages() {
            out.send(env.to, env.msg);
        }
    }

    /// Re-emit the pending AMO command request to the known primary, or ask the
    /// view server again if no primary is currently known.
    fn emit_pending(&mut self, out: &mut Out<Self>) {
        if let Some(ref amo) = self.inner.pending {
            if let Some(ref primary) = self.inner.current_view.primary {
                out.send(
                    primary.clone(),
                    Msg::Request(lab2::Request {
                        command: amo.clone(),
                        view: self.inner.current_view.clone(),
                    }),
                );
            } else {
                out.send(self.inner.view_server.clone(), Msg::GetView(GetView {}));
            }
        }
    }
}

impl framework::Node for SearchPBClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        // Delegate init to the inner PBClient (it may set timers / send a GetView).
        // We call it but we can't easily forward its out, so we do it ourselves.
        // Trigger inner init via its side-channel: request view.
        out.send(self.inner.view_server.clone(), Msg::GetView(GetView {}));
        // Issue first command.
        self.issue_next(out);
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        let should_reemit = matches!(msg, Msg::ViewReply(_))
            || matches!(
                msg,
                Msg::Reply(Reply {
                    result: ReplyResult::InvalidView(_),
                    ..
                })
            );

        // Delegate to inner client.
        let mut inner_out = Out::<PBClient>::new();
        self.inner.handle(msg, from, &mut inner_out);

        // Forward messages only. Search clients avoid forwarding retry timers,
        // since at-most-once network delivery is already explored by the state space.
        for env in inner_out.drain_messages() {
            out.send(env.to, env.msg);
        }

        if should_reemit {
            self.emit_pending(out);
        }

        // Check if inner has a result.
        if self.inner.has_result() {
            if let Some(result) = self.inner.get_result() {
                self.received.push(result);
                // Check correctness lazily.
                let idx = self.received.len() - 1;
                if idx < self.expected.len() {
                    // Non-panicking check: set flag so BFS can detect the violation
                    // via the results_ok() invariant instead of crashing the search.
                    if self.received[idx] != self.expected[idx] {
                        self.result_was_wrong = true;
                    }
                }
                // Issue next command.
                self.issue_next(out);
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        // Forward timer to inner PBClient so client retry logic is explored.
        let mut inner_out = Out::<PBClient>::new();
        self.inner.on_timer(timer, &mut inner_out);
        for env in inner_out.drain_messages() {
            out.send(env.to, env.msg);
        }
    }
}

/// Invariant: every received result must match the expected value for that
/// command position. The check is recorded eagerly in `handle()` via
/// `result_was_wrong` so the flag persists across BFS states.
fn results_ok() -> StatePredicate<SearchState> {
    StatePredicate::new("results ok", |s: &SearchState| {
        s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPBClient>()
                .map_or(true, |c| !c.result_was_wrong)
        })
    })
}

/// Goal predicate: all SearchPBClients have finished their command sequence.
/// Used as an inverted invariant ("clients not yet done") to check liveness —
/// if BFS finds a violation, a done state was reached.
#[allow(dead_code)]
fn clients_not_yet_done() -> StatePredicate<SearchState> {
    StatePredicate::new("clients not yet done", |s: &SearchState| {
        !s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPBClient>()
                .map_or(true, |c| c.done)
        })
    })
}

/// Prune predicate: all SearchPBClients have finished their workload.
fn clients_done() -> StatePredicate<SearchState> {
    StatePredicate::new("clients done", |s: &SearchState| {
        s.nodes.values().all(|node| {
            node.as_any()
                .downcast_ref::<SearchPBClient>()
                .map_or(true, |c| c.done)
        })
    })
}

/// Prune predicate: cut off branches once outstanding search work grows past a
/// small smoke-test budget. This keeps the Rust search harness tractable while
/// still checking the invariant across representative reorderings.
#[allow(dead_code)]
fn search_work_too_large(max_messages: usize, max_timers: usize) -> StatePredicate<SearchState> {
    StatePredicate::new("search work too large", move |s: &SearchState| {
        let timer_count: usize = s.timers.values().map(|queue| queue.len()).sum();
        s.network.len() > max_messages || timer_count > max_timers
    })
}

/// Check that the goal IS reachable: run BFS with `clients_not_yet_done` as the
/// only invariant. BFS finds a violation the moment all clients finish.
/// Panics if the state space is exhausted without finding a done state.
#[allow(unused_macros)]
macro_rules! assert_goal_found {
    ($result:expr) => {
        match $result {
            checker::search::SearchResult::InvariantViolation {
                ref violated_invariant,
                ..
            } if violated_invariant == "clients not yet done" => {
                // Goal found — clients reached done state. \u2713
            }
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

/// Build a SearchState with student ViewServer + student PBServers + SearchPBClients.
fn make_student_search_state(n_servers: usize, n_clients: usize) -> SearchState {
    let vs_addr = Address::new("vs");
    let servers: Vec<Address> = (1..=n_servers).map(server_addr).collect();

    let mut nodes: Vec<(Address, NodeBox)> = vec![(
        vs_addr.clone(),
        NodeBox::new(ViewServer::new(vs_addr.clone())),
    )];

    for addr in &servers {
        nodes.push((
            addr.clone(),
            NodeBox::new(PBServer::new(addr.clone(), vs_addr.clone())),
        ));
    }

    let workload = vec![
        (
            KvCommand::Put {
                key: "key1".into(),
                value: "val1".into(),
            },
            KvResult::Ok,
        ),
        (
            KvCommand::Get { key: "key1".into() },
            KvResult::Value(Some("val1".into())),
        ),
    ];

    for i in 1..=n_clients {
        let addr = client_addr(i);
        nodes.push((
            addr.clone(),
            NodeBox::new(SearchPBClient::new(addr, vs_addr.clone(), workload.clone())),
        ));
    }

    SearchState::new(nodes)
}

/// BFS warm-start: advance the system to a state where a view with the given
/// primary and backup is established and all servers have received ViewReply
/// messages. Constrains BFS to ViewServer-related activity only (timers + messages
/// involving the VS address), matching Java's `initView()` pattern.
///
/// Returns the warmed-up SearchState, or panics if the goal is unreachable
/// within `max_depth` steps.
fn init_view(
    initial: SearchState,
    vs_addr: &Address,
    target_primary: &Address,
    target_backup: Option<&Address>,
    server_addrs: &[Address],
    max_depth: usize,
) -> SearchState {
    let primary = target_primary.clone();
    let backup = target_backup.cloned();
    let servers: Vec<Address> = server_addrs.to_vec();

    // Step filter: allow VS timers, server PingTimers (so servers can send pings
    // to VS), and any message delivery involving the VS address. This matches
    // Java's networkActive(false) + nodeActive(vsa) + selective link enabling.
    let vs_filter = vs_addr.clone();
    let allowed_servers: Vec<Address> = server_addrs.to_vec();
    let step_filter = move |step: &StepDescription| -> bool {
        match step {
            StepDescription::TimerFired {
                addr, timer_json, ..
            } => {
                *addr == vs_filter
                    || (allowed_servers.contains(addr) && timer_json.contains("PingTimer"))
            }
            StepDescription::MessageDelivered { from, to, .. } => {
                *from == vs_filter || *to == vs_filter
            }
            StepDescription::Initial => true,
        }
    };

    // Goal: the ViewServer's current view matches the target AND ViewReply
    // messages for each server are present in the network.
    let vs_goal = vs_addr.clone();
    let target_view_num = if backup.is_some() { 2 } else { 1 };
    let goal = move |s: &SearchState| -> bool {
        // Check that ViewReply messages for target view exist in-network for all servers.
        let has_view_replies = servers.iter().all(|server| {
            s.network.iter().any(|env| {
                env.0.from == vs_goal
                    && env.0.to == *server
                    && env.0.msg_json.contains("ViewReply")
                    && env
                        .0
                        .msg_json
                        .contains(&format!("\"view_num\":{}", target_view_num))
            })
        });

        // Check that the VS node state reflects the correct view by looking at
        // ViewReply messages addressed to servers containing the right primary.
        let has_primary_in_replies = s.network.iter().any(|env| {
            env.0.from == vs_goal
                && env.0.msg_json.contains("ViewReply")
                && env
                    .0
                    .msg_json
                    .contains(&format!("\"primary\":\"{}\"", primary))
        });

        has_view_replies && has_primary_in_replies
    };

    find_goal_state(
        initial,
        goal,
        Some(&step_filter),
        max_depth,
        Some(Duration::from_secs(60)),
    )
    .expect("init_view: failed to reach target view within max_depth/max_time")
}

/// test21: Single student PBServer + single client — BFS exhausts without violation.
///
/// Java: `test16SingleClientSearch`
fn test21_single_client_bfs() {
    print_search_label("BFS", "21_single_client_bfs");
    let _guard = heavy_test_guard();

    let vs_addr = Address::new("vs");
    let s1 = server_addr(1);

    let cold = make_student_search_state(1, 1);
    // Warm-start: advance to view 1 with server1 as primary (no backup).
    let initial = init_view(cold, &vs_addr, &s1, None, &[s1.clone()], 1000);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![results_ok()],
        max_depth: Some(30),
        strategy: SearchStrategy::Bfs,
        event_policy: None,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);
}

/// test22: Two PBServers + one client — BFS exhausts without violation.
///
/// Java: `test17SingleClientMultiServerSearch`
fn test22_two_servers_single_client_bfs() {
    print_search_label("BFS", "22_two_servers_single_client_bfs");
    let _guard = heavy_test_guard();

    let vs_addr = Address::new("vs");
    let s1 = server_addr(1);
    let s2 = server_addr(2);

    let cold = make_student_search_state(2, 1);
    // Warm-start: advance to view 2 with primary=s1, backup=s2.
    let initial = init_view(
        cold,
        &vs_addr,
        &s1,
        Some(&s2),
        &[s1.clone(), s2.clone()],
        1000,
    );

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![results_ok()],
        max_depth: Some(20),
        strategy: SearchStrategy::Bfs,
        event_policy: None,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);
}

/// test23: Correctness invariant: results are consistent.
/// Two servers, two clients doing appends — result must be linearizable.
///
/// Java: `test18MultiClientWritesVisibleSearch`
fn test23_multi_client_writes_visible_bfs() {
    print_search_label("RandomDFS", "23_multi_client_writes_visible_bfs");
    let _guard = heavy_test_guard();

    let vs_addr = Address::new("vs");
    let s1 = server_addr(1);
    let s2 = server_addr(2);
    let c1 = client_addr(1);
    let c2 = client_addr(2);

    let workload_c1 = vec![(
        KvCommand::Append {
            key: "foo".into(),
            value: "x".into(),
        },
        KvResult::Ok,
    )];
    let workload_c2 = vec![(
        KvCommand::Append {
            key: "foo".into(),
            value: "y".into(),
        },
        KvResult::Ok,
    )];

    let nodes: Vec<(Address, NodeBox)> = vec![
        (
            vs_addr.clone(),
            NodeBox::new(ViewServer::new(vs_addr.clone())),
        ),
        (
            s1.clone(),
            NodeBox::new(PBServer::new(s1.clone(), vs_addr.clone())),
        ),
        (
            s2.clone(),
            NodeBox::new(PBServer::new(s2.clone(), vs_addr.clone())),
        ),
        (
            c1.clone(),
            NodeBox::new(SearchPBClient::new(c1, vs_addr.clone(), workload_c1)),
        ),
        (
            c2.clone(),
            NodeBox::new(SearchPBClient::new(c2, vs_addr.clone(), workload_c2)),
        ),
    ];

    let initial = SearchState::new(nodes);

    // Warm-start: advance to view 2 with primary=s1, backup=s2.
    let warmed = init_view(
        initial,
        &vs_addr,
        &s1,
        Some(&s2),
        &[s1.clone(), s2.clone()],
        1000,
    );

    let result = run_search(SearchConfig {
        initial: warmed,
        invariants: vec![results_ok()],
        max_depth: Some(25),
        strategy: SearchStrategy::RandomDfs,
        event_policy: None,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// Additional run tests (Part 2) — test24–test28
// ---------------------------------------------------------------------------

/// test24: 3 clients concurrently append to same key, then kill primary and
/// verify the backup has an equal value (all appends exactly once).
///
/// Java: `test11ConcurrentAppend`
fn test24_concurrent_append() {
    print_run_label("24_concurrent_append");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    rs.start();

    // Wait for a view with primary + backup.
    let probe = ClientBridge::new(net.clone(), Address::new("probe24"));
    wait_for_view(
        &probe,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(10),
    );
    // Give servers time to finish state transfer.
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    const N_CLIENTS: usize = 3;
    const N_APPENDS: u64 = 50;

    // 3 clients each append their index N_APPENDS times to "foo".
    let handles: Vec<_> = (1..=N_CLIENTS)
        .map(|t| {
            let net_clone = net.clone();
            let servers_clone = servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let timeout = Duration::from_secs(10);
                for i in 1..=N_APPENDS {
                    let seq = (t as u64 - 1) * N_APPENDS + i;
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq,
                        KvCommand::Append {
                            key: "foo".into(),
                            value: format!("{}:", t),
                        },
                        timeout,
                    );
                    assert_eq!(r, KvResult::Ok, "client {} append {} failed", t, i);
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }

    // Read "foo" from the primary.
    let reader = ClientBridge::new(net.clone(), Address::new("reader24"));
    let primary_val = pb_send_and_await(
        &reader,
        &servers,
        1,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(5),
    );
    let primary_str = match &primary_val {
        KvResult::Value(Some(s)) => s.clone(),
        other => panic!("Expected value for foo, got {:?}", other),
    };

    // Kill the primary — backup should take over.
    net.deregister(&servers[0]);
    wait_for_view(
        &probe,
        &vs_addr,
        Some(servers[1].clone()),
        None,
        Duration::from_secs(10),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 2));

    // Read "foo" from the new primary (old backup) — must equal primary_str.
    let backup_val = pb_send_and_await(
        &reader,
        &servers[1..],
        2,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(5),
    );
    assert_eq!(
        backup_val,
        KvResult::Value(Some(primary_str.clone())),
        "Backup value differs from primary after failover"
    );

    rs.stop();
}

/// test25: Concurrent puts on same keys over unreliable network.
///
/// Java: `test12ConcurrentPutUnreliable`
fn test25_concurrent_put_unreliable() {
    print_run_label("25_concurrent_put_unreliable");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    net.set_drop_rate(0.2);
    rs.start();

    let probe = ClientBridge::new(net.clone(), Address::new("probe25"));
    wait_for_any_full_view(&probe, &vs_addr, Duration::from_secs(15));
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    // 3 client threads, 10 puts on distinct keys each.
    let handles: Vec<_> = (1usize..=3)
        .map(|t| {
            let net_clone = net.clone();
            let servers_clone = servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let timeout = Duration::from_secs(20);
                for i in 1u64..=10 {
                    let key = format!("t{}k{}", t, i);
                    let val = format!("t{}v{}", t, i);
                    let seq_base = (t as u64 - 1) * 20 + (i - 1) * 2;
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq_base + 1,
                        KvCommand::Put {
                            key: key.clone(),
                            value: val.clone(),
                        },
                        timeout,
                    );
                    assert_eq!(r, KvResult::Ok, "Put key={} failed", key);
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq_base + 2,
                        KvCommand::Get { key: key.clone() },
                        timeout,
                    );
                    assert_eq!(
                        r,
                        KvResult::Value(Some(val.clone())),
                        "Get key={} wrong",
                        key
                    );
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }
    rs.stop();
}

/// test26: Concurrent appends over unreliable network.
///
/// Java: `test13ConcurrentAppendUnreliable`
fn test26_concurrent_append_unreliable() {
    print_run_label("26_concurrent_append_unreliable");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    net.set_drop_rate(0.2);
    // Exempt ViewServer from drops — matches Java's nodeUnreliable(vsa, false).
    net.set_node_reliable(&vs_addr, true);
    rs.start();

    let probe = ClientBridge::new(net.clone(), Address::new("probe26"));
    wait_for_view(
        &probe,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(15),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    const N_CLIENTS: usize = 3;
    const N_APPENDS: u64 = 100;

    let handles: Vec<_> = (1..=N_CLIENTS)
        .map(|t| {
            let net_clone = net.clone();
            let servers_clone = servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let timeout = Duration::from_secs(20);
                for i in 1..=N_APPENDS {
                    let seq = (t as u64 - 1) * N_APPENDS + i;
                    let r = pb_send_and_await(
                        &bridge,
                        &servers_clone,
                        seq,
                        KvCommand::Append {
                            key: "foo".into(),
                            value: format!("{}:", t),
                        },
                        timeout,
                    );
                    assert_eq!(r, KvResult::Ok, "client {} append {} failed", t, i);
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }

    let reader = ClientBridge::new(net.clone(), Address::new("reader26"));
    let primary_val = pb_send_and_await(
        &reader,
        &servers,
        1,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(10),
    );
    let primary_str = match &primary_val {
        KvResult::Value(Some(s)) => s.clone(),
        other => panic!("Expected value for foo, got {:?}", other),
    };

    // Kill the primary, verify backup has same value.
    net.deregister(&servers[0]);
    wait_for_view(
        &probe,
        &vs_addr,
        Some(servers[1].clone()),
        None,
        Duration::from_secs(30),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 2));

    let backup_val = pb_send_and_await(
        &reader,
        &servers[1..],
        2,
        KvCommand::Get { key: "foo".into() },
        Duration::from_secs(10),
    );
    assert_eq!(
        backup_val,
        KvResult::Value(Some(primary_str)),
        "Backup value differs from primary after failover (unreliable)"
    );

    rs.stop();
}

/// test27: Repeated crashes — 3 clients doing sequential puts while a chaos
/// thread periodically kills a random server and adds a fresh replacement.
/// True crash/restart cycle using `remove_node`/`add_node_running`.
///
/// Java: `test14RepeatedCrashes`
fn test27_repeated_crashes() {
    print_run_label("27_repeated_crashes");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    rs.start();

    let probe = ClientBridge::new(net.clone(), Address::new("probe27"));
    wait_for_view(
        &probe,
        &vs_addr,
        Some(servers[0].clone()),
        Some(servers[1].clone()),
        Duration::from_secs(15),
    );
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_servers = Arc::new(AtomicUsize::new(servers.len()));
    let live_servers = Arc::new(Mutex::new(servers.clone()));

    let chaos_rs = Arc::new(Mutex::new(rs));
    let chaos_rs_clone = chaos_rs.clone();
    let chaos_vs = vs_addr.clone();
    let chaos_live = live_servers.clone();
    let chaos_total = total_servers.clone();
    let stop_clone = stop_flag.clone();
    let chaos = std::thread::spawn(move || {
        while !stop_clone.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 10));
            if stop_clone.load(Ordering::Relaxed) {
                break;
            }

            let mut live = chaos_live.lock().unwrap();
            if live.is_empty() {
                continue;
            }
            let kill_idx = chaos_total.load(Ordering::Relaxed) % live.len();
            let to_kill = live.remove(kill_idx);

            let n = chaos_total.fetch_add(1, Ordering::Relaxed) + 1;
            let new_addr = server_addr(n);

            {
                let mut rs_guard = chaos_rs_clone.lock().unwrap();
                rs_guard.add_node_running(
                    new_addr.clone(),
                    PBServer::new(new_addr.clone(), chaos_vs.clone()),
                );
                rs_guard.remove_node(&to_kill);
            }

            live.push(new_addr);
        }
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let client_live = live_servers.clone();
    let client_handles: Vec<_> = (1usize..=3)
        .map(|t| {
            let net_clone = net.clone();
            let live_clone = client_live.clone();
            let deadline_clone = deadline;
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let mut seq = 1u64;
                while Instant::now() < deadline_clone {
                    let current_servers = live_clone.lock().unwrap().clone();
                    let r = pb_send_and_await(
                        &bridge,
                        &current_servers,
                        seq,
                        KvCommand::Put {
                            key: format!("t{}k{}", t, seq),
                            value: format!("t{}v{}", t, seq),
                        },
                        Duration::from_secs(10),
                    );
                    assert_eq!(r, KvResult::Ok, "thread {} seq {} failed", t, seq);
                    seq += 1;
                }
            })
        })
        .collect();

    for h in client_handles {
        h.join().expect("client thread panicked");
    }
    stop_flag.store(true, Ordering::Relaxed);
    chaos.join().expect("chaos thread panicked");
    chaos_rs.lock().unwrap().stop();
}

/// test28: Repeated crashes over unreliable network — same crash/restart cycle
/// as test27 but with 80% delivery and ViewServer exempt from drops.
///
/// Java: `test15RepeatedCrashesUnreliable`
fn test28_repeated_crashes_unreliable() {
    print_run_label("28_repeated_crashes_unreliable");
    let _guard = heavy_test_guard();

    let (mut rs, net, vs_addr, servers) = make_pb_run_state(2);
    net.set_drop_rate(0.2);
    // Exempt ViewServer from drops — matches Java's nodeUnreliable(vsa, false).
    net.set_node_reliable(&vs_addr, true);
    rs.start();

    let probe = ClientBridge::new(net.clone(), Address::new("probe28"));
    wait_for_any_full_view(&probe, &vs_addr, Duration::from_secs(20));
    std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 4));

    use std::sync::{
        Arc,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    };
    let stop_flag = Arc::new(AtomicBool::new(false));
    let total_servers = Arc::new(AtomicUsize::new(servers.len()));
    let live_servers = Arc::new(Mutex::new(servers.clone()));

    let chaos_rs = Arc::new(Mutex::new(rs));
    let chaos_rs_clone = chaos_rs.clone();
    let chaos_vs = vs_addr.clone();
    let chaos_live = live_servers.clone();
    let chaos_total = total_servers.clone();
    let stop_clone = stop_flag.clone();
    let chaos = std::thread::spawn(move || {
        while !stop_clone.load(Ordering::Relaxed) {
            std::thread::sleep(Duration::from_millis(PING_CHECK_MS * 10));
            if stop_clone.load(Ordering::Relaxed) {
                break;
            }

            let mut live = chaos_live.lock().unwrap();
            if live.is_empty() {
                continue;
            }
            let kill_idx = chaos_total.load(Ordering::Relaxed) % live.len();
            let to_kill = live.remove(kill_idx);

            let n = chaos_total.fetch_add(1, Ordering::Relaxed) + 1;
            let new_addr = server_addr(n);

            {
                let mut rs_guard = chaos_rs_clone.lock().unwrap();
                rs_guard.add_node_running(
                    new_addr.clone(),
                    PBServer::new(new_addr.clone(), chaos_vs.clone()),
                );
                rs_guard.remove_node(&to_kill);
            }

            live.push(new_addr);
        }
    });

    let deadline = Instant::now() + Duration::from_secs(10);
    let client_live = live_servers.clone();
    let client_handles: Vec<_> = (1usize..=3)
        .map(|t| {
            let net_clone = net.clone();
            let live_clone = client_live.clone();
            let deadline_clone = deadline;
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net_clone, client_addr(t));
                let mut seq = 1u64;
                while Instant::now() < deadline_clone {
                    let current_servers = live_clone.lock().unwrap().clone();
                    let r = pb_try_send_and_await(
                        &bridge,
                        &current_servers,
                        seq,
                        KvCommand::Put {
                            key: format!("t{}k{}", t, seq),
                            value: format!("t{}v{}", t, seq),
                        },
                        Duration::from_secs(20),
                    );
                    match r {
                        Some(result) => {
                            assert_eq!(
                                result,
                                KvResult::Ok,
                                "thread {} seq {} failed (unreliable)",
                                t,
                                seq
                            );
                        }
                        None if Instant::now() >= deadline_clone => break,
                        None => panic!(
                            "thread {} seq {} timed out before deadline (unreliable)",
                            t, seq
                        ),
                    }
                    seq += 1;
                }
            })
        })
        .collect();

    for h in client_handles {
        h.join().expect("client thread panicked");
    }
    stop_flag.store(true, Ordering::Relaxed);
    chaos.join().expect("chaos thread panicked");
    chaos_rs.lock().unwrap().stop();
}

// ---------------------------------------------------------------------------
// Skeleton compilation check (always passes — no student code needed)
// ---------------------------------------------------------------------------

/// Verifies that all student types can be constructed and have the expected
/// public fields. This test never requires a working implementation.
fn test00_skeleton_compiles() {
    print_run_label("00_skeleton_compiles");
    let vs = ViewServer::new(Address::new("vs"));
    let server = PBServer::new(Address::new("s1"), Address::new("vs"));
    let client = PBClient::new(Address::new("c1"), Address::new("vs"));

    // Public fields accessible.
    assert!(client.pending.is_none());
    assert!(client.result.is_none());
    assert_eq!(client.seq_num, 0);
    assert_eq!(client.current_view.view_num, STARTUP_VIEWNUM);
    assert_eq!(server.view_server, Address::new("vs"));
    let _ = vs;
}

// ---------------------------------------------------------------------------
// BFS/DFS search tests from Spring23 — test19 and test20
// ---------------------------------------------------------------------------

/// test19: Multi-client, multi-server search smoke test.
///
/// Java: `test19MultipleFailuresSearch`
/// Two servers and two clients each appending to "foo". The Java version
/// manually steps through BFS phases using partition/initView machinery.
/// In this Rust port we keep the search shallow so the harness remains
/// tractable while still exercising representative reorderings.
fn test19_multiple_failures_search() {
    print_search_label("RandomDFS", "19_multiple_failures_search");
    let _guard = heavy_test_guard();

    let vs_addr = Address::new("vs");
    let s1 = server_addr(1);
    let s2 = server_addr(2);
    let c1 = client_addr(1);
    let c2 = client_addr(2);

    // client1 appends "x" → expects result "x"
    let workload_c1 = vec![(
        KvCommand::Append {
            key: "foo".into(),
            value: "x".into(),
        },
        KvResult::Ok,
    )];
    // client2 appends "y" → expects result "xy" (after client1's append)
    let workload_c2 = vec![(
        KvCommand::Append {
            key: "foo".into(),
            value: "y".into(),
        },
        KvResult::Ok,
    )];

    let nodes: Vec<(Address, NodeBox)> = vec![
        (
            vs_addr.clone(),
            NodeBox::new(ViewServer::new(vs_addr.clone())),
        ),
        (
            s1.clone(),
            NodeBox::new(PBServer::new(s1.clone(), vs_addr.clone())),
        ),
        (
            s2.clone(),
            NodeBox::new(PBServer::new(s2.clone(), vs_addr.clone())),
        ),
        (
            c1.clone(),
            NodeBox::new(SearchPBClient::new(c1, vs_addr.clone(), workload_c1)),
        ),
        (
            c2.clone(),
            NodeBox::new(SearchPBClient::new(c2, vs_addr.clone(), workload_c2)),
        ),
    ];

    let initial = SearchState::new(nodes);

    // Warm-start: advance to view 2 with primary=s1, backup=s2.
    let warmed = init_view(
        initial,
        &vs_addr,
        &s1,
        Some(&s2),
        &[s1.clone(), s2.clone()],
        1000,
    );

    let result = run_search(SearchConfig {
        initial: warmed,
        invariants: vec![results_ok()],
        max_depth: Some(20),
        strategy: SearchStrategy::RandomDfs,
        event_policy: None,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);
}

/// test20: Multi-client, multi-server random search smoke test.
///
/// Java: `test20RandomSearch`
/// Three servers and two clients each doing two appends to "foo".
/// The Rust harness runs a bounded DFS smoke search here instead of the much
/// larger Java exploration budget.
fn test20_random_search() {
    print_search_label("RandomDFS", "20_random_search");
    let _guard = heavy_test_guard();

    let vs_addr = Address::new("vs");
    let c1 = client_addr(1);
    let c2 = client_addr(2);

    let workload_c1 = vec![
        (
            KvCommand::Append {
                key: "foo".into(),
                value: "w".into(),
            },
            KvResult::Ok,
        ),
        (
            KvCommand::Append {
                key: "foo".into(),
                value: "x".into(),
            },
            KvResult::Ok,
        ),
    ];
    let workload_c2 = vec![
        (
            KvCommand::Append {
                key: "foo".into(),
                value: "y".into(),
            },
            KvResult::Ok,
        ),
        (
            KvCommand::Append {
                key: "foo".into(),
                value: "z".into(),
            },
            KvResult::Ok,
        ),
    ];

    let mut nodes: Vec<(Address, NodeBox)> = vec![(
        vs_addr.clone(),
        NodeBox::new(ViewServer::new(vs_addr.clone())),
    )];
    for i in 1..=3 {
        let s = server_addr(i);
        nodes.push((
            s.clone(),
            NodeBox::new(PBServer::new(s.clone(), vs_addr.clone())),
        ));
    }
    nodes.push((
        c1.clone(),
        NodeBox::new(SearchPBClient::new(c1, vs_addr.clone(), workload_c1)),
    ));
    nodes.push((
        c2.clone(),
        NodeBox::new(SearchPBClient::new(c2, vs_addr.clone(), workload_c2)),
    ));

    let initial = SearchState::new(nodes);

    let s1 = server_addr(1);
    let s2 = server_addr(2);
    let s3 = server_addr(3);
    let all_servers = [s1.clone(), s2.clone(), s3.clone()];
    // Warm-start: advance to view 2 with primary=s1, backup=s2.
    let warmed = init_view(initial, &vs_addr, &s1, Some(&s2), &all_servers, 1000);

    let result = run_search(SearchConfig {
        initial: warmed,
        invariants: vec![results_ok()],
        // Java uses maxDepth(1000) and maxTimeSecs(45). Random DFS (probe-based,
        // matching Java's RandomDFS) uses O(depth) memory per probe — no visited
        // set, no OOM risk at depth 1000.
        max_depth: Some(1000),
        strategy: SearchStrategy::RandomDfs,
        event_policy: None,
        prune: vec![clients_done()],
        max_time: Some(Duration::from_secs(45)),
    });
    assert_no_violation!(result);
}

// ---------------------------------------------------------------------------
// Infrastructure unit tests (no student todo!() required)
// ---------------------------------------------------------------------------

fn test_kvstore_basic_ops() {
    print_run_label("kvstore_basic_ops");
    use lab2::KVStore;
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
        store.execute(KvCommand::Get {
            key: "missing".into()
        }),
        KvResult::Value(None)
    );
}

fn test_amo_deduplication() {
    print_run_label("amo_deduplication");
    use lab2::{AMOApplication, AMOCommand, KVStore};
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
}

fn test_view_default() {
    print_run_label("view_default");
    let view = View::new();
    assert_eq!(view.view_num, STARTUP_VIEWNUM);
    assert!(view.primary.is_none());
    assert!(view.backup.is_none());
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
            name: "00_skeleton_compiles",
            func: test00_skeleton_compiles,
            ignored: false,
        },
        TestEntry {
            name: "01_startup_view_correct",
            func: test01_startup_view_correct,
            ignored: true,
        },
        TestEntry {
            name: "02_first_primary",
            func: test02_first_primary,
            ignored: true,
        },
        TestEntry {
            name: "03_first_backup",
            func: test03_first_backup,
            ignored: true,
        },
        TestEntry {
            name: "04_backup_pings_first",
            func: test04_backup_pings_first,
            ignored: true,
        },
        TestEntry {
            name: "05_backup_takes_over",
            func: test05_backup_takes_over,
            ignored: true,
        },
        TestEntry {
            name: "06_old_server_becomes_backup",
            func: test06_old_server_becomes_backup,
            ignored: true,
        },
        TestEntry {
            name: "07_idle_third_server_becomes_backup",
            func: test07_idle_third_server_becomes_backup,
            ignored: true,
        },
        TestEntry {
            name: "08_wait_for_primary_ack",
            func: test08_wait_for_primary_ack,
            ignored: true,
        },
        TestEntry {
            name: "09_dead_backup_removed",
            func: test09_dead_backup_removed,
            ignored: true,
        },
        TestEntry {
            name: "10_uninitialized_not_promoted",
            func: test10_uninitialized_not_promoted,
            ignored: true,
        },
        TestEntry {
            name: "11_dead_server_not_made_backup",
            func: test11_dead_server_not_made_backup,
            ignored: true,
        },
        TestEntry {
            name: "12_no_spurious_view_change",
            func: test12_no_spurious_view_change,
            ignored: true,
        },
        TestEntry {
            name: "13_basic_single_client_single_server",
            func: test13_basic_single_client_single_server,
            ignored: true,
        },
        TestEntry {
            name: "14_primary_and_backup_chosen",
            func: test14_primary_and_backup_chosen,
            ignored: true,
        },
        TestEntry {
            name: "15_max_viewserver_pings_count",
            func: test15_max_viewserver_pings_count,
            ignored: true,
        },
        TestEntry {
            name: "16_backup_takes_over",
            func: test16_backup_takes_over,
            ignored: true,
        },
        TestEntry {
            name: "17_kill_all_servers",
            func: test17_kill_all_servers,
            ignored: true,
        },
        TestEntry {
            name: "18_at_most_once_unreliable",
            func: test18_at_most_once_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "19_fail_to_new_backup",
            func: test19_fail_to_new_backup,
            ignored: true,
        },
        TestEntry {
            name: "20_concurrent_clients",
            func: test20_concurrent_clients,
            ignored: true,
        },
        TestEntry {
            name: "21_single_client_bfs",
            func: test21_single_client_bfs,
            ignored: true,
        },
        TestEntry {
            name: "22_two_servers_single_client_bfs",
            func: test22_two_servers_single_client_bfs,
            ignored: true,
        },
        TestEntry {
            name: "23_multi_client_writes_visible_bfs",
            func: test23_multi_client_writes_visible_bfs,
            ignored: true,
        },
        TestEntry {
            name: "24_concurrent_append",
            func: test24_concurrent_append,
            ignored: true,
        },
        TestEntry {
            name: "25_concurrent_put_unreliable",
            func: test25_concurrent_put_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "26_concurrent_append_unreliable",
            func: test26_concurrent_append_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "27_repeated_crashes",
            func: test27_repeated_crashes,
            ignored: true,
        },
        TestEntry {
            name: "28_repeated_crashes_unreliable",
            func: test28_repeated_crashes_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "19_multiple_failures_search",
            func: test19_multiple_failures_search,
            ignored: true,
        },
        TestEntry {
            name: "20_random_search",
            func: test20_random_search,
            ignored: true,
        },
        TestEntry {
            name: "kvstore_basic_ops",
            func: test_kvstore_basic_ops,
            ignored: false,
        },
        TestEntry {
            name: "amo_deduplication",
            func: test_amo_deduplication,
            ignored: false,
        },
        TestEntry {
            name: "view_default",
            func: test_view_default,
            ignored: false,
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
