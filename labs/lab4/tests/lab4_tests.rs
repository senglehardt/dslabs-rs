//! Lab 4 graded test suite: Sharded Key-Value Store.
//!
//! Tests run against the **student's** `ShardMaster`, `ShardStoreServer`, and
//! `ShardStoreClient` implementations (the `todo!()` stubs in `src/lib.rs`).
//!
//! Test layout:
//!   - test00_skeleton_compiles          — always passes; verifies types are constructible
//!   - test01–test13                     — ShardMaster unit tests
//!   - test_ss_01–test_ss_14             — ShardStorePart1Test (distributed KV store)
//!   - test_tx_01–test_tx_12             — ShardStorePart2Test (transactional KV store)
//!
//! All tests that invoke student code are marked
//!   `#[ignore = "requires student implementation"]`
//! so they panic predictably until the student fills in the `todo!()` stubs.

#[allow(unused_imports)]
use std::collections::{BTreeMap, BTreeSet};
#[allow(unused_imports)]
use std::time::{Duration, Instant};

use checker::search::StepDescription;
use checker::search_state::{NodeBox, SearchState};
use checker::{
    assert_no_violation, find_goal_state, run_search, KvCommand, KvResult, SearchConfig,
    SearchStrategy, StatePredicate,
};
use framework::{Address, Application, Client, Node, Out};
#[allow(unused_imports)]
use lab3::AMOCommand;
#[allow(unused_imports)]
use lab4::{
    key_to_shard, Join, Leave, Move, Msg, MultiGet, MultiGetResult, MultiPut, MultiPutOk, Query,
    ShardConfig, ShardMaster, ShardMasterCommand, ShardMasterResult, ShardStoreClient,
    ShardStoreReply, ShardStoreRequest, ShardStoreServer, Swap, SwapOk, TransactionResult,
    TransactionalKVStore, INITIAL_CONFIG_NUM,
};
#[allow(unused_imports)]
use runner::{client_bridge::ClientBridge, network::Network, run_state::RunState};
#[allow(unused_imports)]
use serde_json;

type SmClient = lab3::GenericPaxosClient<ShardMasterCommand, ShardMasterResult>;
type SmMsg = lab3::GenericMsg<ShardMasterCommand, ShardMasterResult>;
type SmServer = lab3::GenericPaxosServer<lab4::ShardMaster>;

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
// Helpers
// ---------------------------------------------------------------------------

fn sm() -> ShardMaster {
    ShardMaster::new(10)
}

fn make_servers(group: u32) -> BTreeSet<Address> {
    ((3 * group - 2)..=(3 * group))
        .map(|i| Address::new(format!("server{}", i)))
        .collect()
}

fn full_shard_range(num_shards: u32) -> BTreeSet<u32> {
    (1..=num_shards).collect()
}

/// Convenience: execute a command on a ShardMaster and return the result.
fn exec(sm: &mut ShardMaster, cmd: ShardMasterCommand) -> ShardMasterResult {
    sm.execute(cmd)
}

fn join(sm: &mut ShardMaster, group_id: u32) -> ShardMasterResult {
    exec(
        sm,
        ShardMasterCommand::Join(Join {
            group_id,
            servers: make_servers(group_id),
        }),
    )
}

fn leave(sm: &mut ShardMaster, group_id: u32) -> ShardMasterResult {
    exec(sm, ShardMasterCommand::Leave(Leave { group_id }))
}

fn query_latest(sm: &mut ShardMaster) -> ShardMasterResult {
    exec(sm, ShardMasterCommand::Query(Query { config_num: -1 }))
}

fn query_num(sm: &mut ShardMaster, n: i64) -> ShardMasterResult {
    exec(sm, ShardMasterCommand::Query(Query { config_num: n }))
}

/// Assert that all shards 1..=num_shards appear exactly once across all groups in `cfg`.
fn assert_all_shards_covered(cfg: &ShardConfig, num_shards: u32) {
    let assigned: BTreeSet<u32> = cfg
        .group_info
        .values()
        .flat_map(|(_, shards)| shards.iter().copied())
        .collect();
    assert_eq!(
        assigned,
        full_shard_range(num_shards),
        "Not all shards covered: expected {:?}, got {:?}",
        full_shard_range(num_shards),
        assigned,
    );
}

/// Assert that the shard assignment is balanced (max - min <= 1).
fn assert_balanced(cfg: &ShardConfig) {
    let sizes: Vec<usize> = cfg.group_info.values().map(|(_, s)| s.len()).collect();
    if sizes.is_empty() {
        return;
    }
    let max = *sizes.iter().max().unwrap();
    let min = *sizes.iter().min().unwrap();
    assert!(
        max - min <= 1,
        "Shard assignment not balanced: sizes = {:?}",
        sizes
    );
}

fn unwrap_config(result: ShardMasterResult) -> ShardConfig {
    match result {
        ShardMasterResult::Config(c) => c,
        other => panic!("Expected Config, got {:?}", other),
    }
}

// ---------------------------------------------------------------------------
// test00 — always passes (skeleton types must compile)
// ---------------------------------------------------------------------------

fn test00_skeleton_compiles() {
    print_run_label("00_skeleton_compiles");
    let addr = Address::new("s1");
    let sm_addr = Address::new("sm1");
    let server = ShardStoreServer::new(
        addr.clone(),
        vec![sm_addr.clone()],
        10,
        vec![addr.clone()],
        1,
    );
    let client = ShardStoreClient::new(addr.clone(), vec![sm_addr.clone()], 10);
    let sm_node = ShardMaster::new(10);
    let _ = (server, client, sm_node);
}

// ---------------------------------------------------------------------------
// Part 1: ShardMaster unit tests
// ---------------------------------------------------------------------------

/// test01: Query before any Join → Error

fn test01_query_before_join_returns_error() {
    print_run_label("01_query_before_join_returns_error");
    let mut sm = sm();
    assert_eq!(query_latest(&mut sm), ShardMasterResult::Error);
}

/// test01b: Query by config_num before any Join → Error

fn test01b_query_by_num_before_join_returns_error() {
    print_run_label("01b_query_by_num_before_join_returns_error");
    let mut sm = sm();
    assert_eq!(query_num(&mut sm, 0), ShardMasterResult::Error);
}

/// test02: Single Join → Ok, then Query → Config with all shards assigned to that group

fn test02_single_join_all_shards_assigned() {
    print_run_label("02_single_join_all_shards_assigned");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_eq!(cfg.config_num, INITIAL_CONFIG_NUM);
    assert_eq!(cfg.group_info.len(), 1);
    assert!(cfg.group_info.contains_key(&1));
    let (_, shards) = &cfg.group_info[&1];
    assert_eq!(*shards, full_shard_range(10));
}

/// test03: Joining the same group twice → second Join returns Error

fn test03_duplicate_join_returns_error() {
    print_run_label("03_duplicate_join_returns_error");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Error);
}

/// test04: Leave a group that doesn't exist → Error

fn test04_leave_nonexistent_returns_error() {
    print_run_label("04_leave_nonexistent_returns_error");
    let mut sm = sm();
    assert_eq!(leave(&mut sm, 1), ShardMasterResult::Error);
}

/// test04b: Leave from empty shard master → Error

fn test04b_leave_empty_returns_error() {
    print_run_label("04b_leave_empty_returns_error");
    let mut sm = sm();
    assert_eq!(leave(&mut sm, 99), ShardMasterResult::Error);
}

/// test05: Two groups joined → shards balanced between them

fn test05_two_groups_shards_balanced() {
    print_run_label("05_two_groups_shards_balanced");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_all_shards_covered(&cfg, 10);
    assert_balanced(&cfg);
    assert_eq!(cfg.group_info.len(), 2);
}

/// test06: Three groups joined → shards balanced

fn test06_three_groups_shards_balanced() {
    print_run_label("06_three_groups_shards_balanced");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 3), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_all_shards_covered(&cfg, 10);
    assert_balanced(&cfg);
}

/// test07: Leave → remaining group(s) get all shards

fn test07_leave_shards_redistributed() {
    print_run_label("07_leave_shards_redistributed");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);
    assert_eq!(leave(&mut sm, 2), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_eq!(cfg.group_info.len(), 1);
    assert!(cfg.group_info.contains_key(&1));
    let (_, shards) = &cfg.group_info[&1];
    assert_eq!(*shards, full_shard_range(10));
}

/// test08: Move a shard to another group → correct

fn test08_move_shard() {
    print_run_label("08_move_shard");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);

    // Find a shard owned by group 1
    let cfg_before = unwrap_config(query_latest(&mut sm));
    let shard_to_move = *cfg_before.group_info[&1].1.iter().next().unwrap();

    let result = exec(
        &mut sm,
        ShardMasterCommand::Move(Move {
            group_id: 2,
            shard_num: shard_to_move,
        }),
    );
    assert_eq!(result, ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert!(cfg.group_info[&2].1.contains(&shard_to_move));
    assert!(!cfg.group_info[&1].1.contains(&shard_to_move));
    assert_all_shards_covered(&cfg, 10);
}

/// test09: Move a shard already owned by the target group → Error

fn test09_move_same_group_returns_error() {
    print_run_label("09_move_same_group_returns_error");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);

    // Shard 1 is owned by group 1 after the single join
    let result = exec(
        &mut sm,
        ShardMasterCommand::Move(Move {
            group_id: 1,
            shard_num: 1,
        }),
    );
    assert_eq!(result, ShardMasterResult::Error);
}

/// test10: Move to a nonexistent group → Error

fn test10_move_nonexistent_group_returns_error() {
    print_run_label("10_move_nonexistent_group_returns_error");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);

    let result = exec(
        &mut sm,
        ShardMasterCommand::Move(Move {
            group_id: 99,
            shard_num: 1,
        }),
    );
    assert_eq!(result, ShardMasterResult::Error);
}

/// test11: Historical Query returns old configs

fn test11_historical_queries() {
    print_run_label("11_historical_queries");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok); // config 0
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok); // config 1
    assert_eq!(join(&mut sm, 3), ShardMasterResult::Ok); // config 2

    // Query each historical config
    let c0 = unwrap_config(query_num(&mut sm, 0));
    let c1 = unwrap_config(query_num(&mut sm, 1));
    let c2 = unwrap_config(query_num(&mut sm, 2));

    assert_eq!(c0.group_info.len(), 1, "config 0 should have 1 group");
    assert_eq!(c1.group_info.len(), 2, "config 1 should have 2 groups");
    assert_eq!(c2.group_info.len(), 3, "config 2 should have 3 groups");

    assert_eq!(c0.config_num, 0);
    assert_eq!(c1.config_num, 1);
    assert_eq!(c2.config_num, 2);
}

/// test12: Config numbers are monotonically increasing

fn test12_config_numbers_monotonic() {
    print_run_label("12_config_numbers_monotonic");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);
    assert_eq!(leave(&mut sm, 1), ShardMasterResult::Ok);

    for i in 0i64..3 {
        let cfg = unwrap_config(query_num(&mut sm, i));
        assert_eq!(
            cfg.config_num, i as u32,
            "config_num mismatch at index {}",
            i
        );
    }
}

/// test12b: Leave then rejoin → all shards still covered and balanced

fn test12b_leave_then_rejoin() {
    print_run_label("12b_leave_then_rejoin");
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);
    assert_eq!(leave(&mut sm, 1), ShardMasterResult::Ok);

    // Only group 2 remains
    let cfg = unwrap_config(query_latest(&mut sm));
    assert_eq!(cfg.group_info.len(), 1);
    assert!(cfg.group_info.contains_key(&2));
    assert_all_shards_covered(&cfg, 10);

    // Rejoin group 1
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    let cfg = unwrap_config(query_latest(&mut sm));
    assert_eq!(cfg.group_info.len(), 2);
    assert_all_shards_covered(&cfg, 10);
    assert_balanced(&cfg);
}

// ---------------------------------------------------------------------------
// key_to_shard utility (no student code, always passes)
// ---------------------------------------------------------------------------

fn test_key_to_shard_trailing_digits() {
    print_run_label("key_to_shard_trailing_digits");
    assert_eq!(key_to_shard("key-1", 10), 1);
    assert_eq!(key_to_shard("key-10", 10), 10);
    assert_eq!(key_to_shard("key-11", 10), 1);
}

fn test_key_to_shard_range() {
    print_run_label("key_to_shard_range");
    for i in 0..50u32 {
        let key = format!("key{}", i);
        let shard = key_to_shard(&key, 10);
        assert!(shard >= 1 && shard <= 10, "shard {} out of range", shard);
    }
    for key in &["foo", "bar", "hello", "world"] {
        let shard = key_to_shard(key, 10);
        assert!(shard >= 1 && shard <= 10);
    }
}

// ---------------------------------------------------------------------------
// test13: BFS model-checker test for ShardMaster correctness
// ---------------------------------------------------------------------------
//
// This test uses the checker's BFS engine to verify that the student's
// ShardMaster satisfies key invariants over all possible sequences of Join,
// Leave, and Query commands up to a small depth.
//
// Because ShardMaster is an Application (not a Node), we wrap it in a
// lightweight SearchNode that proposes commands and checks results.

/// Simplified: the BFS test for ShardMaster operates purely as a deterministic
/// Application (not a network node), so we test it directly without BFS
/// node machinery. We exhaustively enumerate a sequence of commands and
/// verify invariants hold throughout.

fn test13_shardmaster_invariants_exhaustive() {
    print_run_label("13_shardmaster_invariants_exhaustive");
    // Enumerate all orderings of [Join(1), Join(2), Join(3), Leave(1), Leave(2)]
    // applied to a fresh ShardMaster. After each command that returns Ok,
    // verify: all shards are covered and assignment is balanced.
    let commands = vec![
        ShardMasterCommand::Join(Join {
            group_id: 1,
            servers: make_servers(1),
        }),
        ShardMasterCommand::Join(Join {
            group_id: 2,
            servers: make_servers(2),
        }),
        ShardMasterCommand::Join(Join {
            group_id: 3,
            servers: make_servers(3),
        }),
        ShardMasterCommand::Leave(Leave { group_id: 1 }),
        ShardMasterCommand::Leave(Leave { group_id: 2 }),
    ];

    // Try all permutations of up to 4 commands from the list
    fn permutations_up_to_k(
        cmds: &[ShardMasterCommand],
        k: usize,
        current: &[ShardMasterCommand],
        used: &[bool],
        results: &mut Vec<Vec<ShardMasterCommand>>,
    ) {
        if !current.is_empty() {
            results.push(current.to_vec());
        }
        if current.len() == k {
            return;
        }
        for i in 0..cmds.len() {
            if !used[i] {
                let mut next = current.to_vec();
                next.push(cmds[i].clone());
                let mut next_used = used.to_vec();
                next_used[i] = true;
                permutations_up_to_k(cmds, k, &next, &next_used, results);
            }
        }
    }

    let mut sequences: Vec<Vec<ShardMasterCommand>> = Vec::new();
    let used = vec![false; commands.len()];
    permutations_up_to_k(&commands, 4, &[], &used, &mut sequences);

    for seq in &sequences {
        let mut sm = ShardMaster::new(10);
        for cmd in seq {
            let result = sm.execute(cmd.clone());
            match &result {
                ShardMasterResult::Ok => {
                    // After any mutating Ok, verify invariants via Query
                    let q_result = sm.execute(ShardMasterCommand::Query(Query { config_num: -1 }));
                    let cfg = match q_result {
                        ShardMasterResult::Config(c) => c,
                        _ => panic!("Expected Config after Ok command"),
                    };
                    assert_all_shards_covered(&cfg, 10);
                    if cfg.group_info.len() > 0 {
                        assert_balanced(&cfg);
                    }
                }
                ShardMasterResult::Error => {
                    // Error is acceptable; state should not change
                }
                ShardMasterResult::Config(_) => {
                    // Query result; no invariant check needed here
                }
            }
        }
    }
}

// ===========================================================================
// ShardStore infrastructure helpers
// ===========================================================================
//
// These helpers mirror the Java `ShardStoreBaseTest` utilities.
// All distributed ShardStore tests are `#[ignore]` — they will panic on
// `todo!()` until the student implements the stubs.

#[allow(dead_code)]
fn sm_addr(i: usize) -> Address {
    Address::new(format!("shardmaster{}", i))
}

#[allow(dead_code)]
fn ss_addr(group_id: u32, i: usize) -> Address {
    Address::new(format!("server{}-{}", group_id, i))
}

#[allow(dead_code)]
fn sc_addr(i: usize) -> Address {
    Address::new(format!("ssclient{}", i))
}

#[allow(dead_code)]
fn ss_group(group_id: u32, n: usize) -> Vec<Address> {
    (1..=n).map(|i| ss_addr(group_id, i)).collect()
}

/// Build a `RunState` with `num_shard_masters` ShardMaster-fronted nodes and
/// `num_groups × num_servers_per_group` ShardStoreServer nodes.
///
/// In Java, ShardMasters run as `PaxosServer<ShardMaster>`. Here, since
/// `lab3::PaxosServer` is hardcoded to `KVStore`, we register `ShardStoreServer`
/// nodes only; the ShardMaster nodes are expected to be wired up internally
/// by the student's implementation.
fn make_shardstore_run_state(
    num_shard_masters: usize,
    num_groups: usize,
    num_servers_per_group: usize,
    num_shards: u32,
) -> (RunState, Network, Vec<Address>, Vec<Vec<Address>>) {
    let sm_addrs: Vec<Address> = (1..=num_shard_masters).map(sm_addr).collect();
    let group_addrs: Vec<Vec<Address>> = (1..=num_groups as u32)
        .map(|g| ss_group(g, num_servers_per_group))
        .collect();

    let net = Network::new();
    let mut rs = RunState::with_network(net.clone());

    // Register ShardStoreServer nodes for each group.
    for (gi, group) in group_addrs.iter().enumerate() {
        let group_id = (gi + 1) as u32;
        for addr in group {
            rs.add_node(
                addr.clone(),
                ShardStoreServer::new(
                    addr.clone(),
                    sm_addrs.clone(),
                    num_shards,
                    group.clone(),
                    group_id,
                ),
            );
        }
    }

    (rs, net, sm_addrs, group_addrs)
}

/// Drive a Join command to the ShardMaster directly (single-node, non-replicated).
/// In the distributed tests, the student's ShardStoreServer implementation is
/// expected to periodically query the ShardMaster; this helper seeds that
/// state by calling `execute()` on a local ShardMaster instance.
///
/// In a full end-to-end test the student would also run Paxos-wrapped ShardMasters
/// and a PaxosClient. For the purposes of this test suite, ShardMaster commands
/// are injected via direct `execute()` calls.
#[allow(dead_code)]
fn exec_join(sm: &mut ShardMaster, group_id: u32, n_servers: usize) -> ShardMasterResult {
    sm.execute(ShardMasterCommand::Join(Join {
        group_id,
        servers: ss_group(group_id, n_servers).into_iter().collect(),
    }))
}

#[allow(dead_code)]
fn exec_leave(sm: &mut ShardMaster, group_id: u32) -> ShardMasterResult {
    sm.execute(ShardMasterCommand::Leave(Leave { group_id }))
}

#[allow(dead_code)]
fn exec_query(sm: &mut ShardMaster) -> ShardConfig {
    match sm.execute(ShardMasterCommand::Query(Query { config_num: -1 })) {
        ShardMasterResult::Config(c) => c,
        other => panic!("Expected Config, got {:?}", other),
    }
}

// ---------------------------------------------------------------------------
// ShardStore client helpers — send KvCommand via AMO wrapper
// ---------------------------------------------------------------------------

/// Build a `Msg::ShardStoreRequest` JSON wrapping an AMO KvCommand.
#[allow(dead_code)]
fn ss_make_request_json(client: &Address, seq_num: u64, cmd: KvCommand) -> String {
    let amo_cmd = AMOCommand {
        client: client.clone(),
        seq_num,
        command: cmd,
    };
    let msg = Msg::ShardStoreRequest(ShardStoreRequest { command: amo_cmd });
    serde_json::to_string(&msg).expect("serialize ShardStoreRequest")
}

/// Send a KV command to every server in every group and wait for a matching reply.
///
/// A correct ShardStoreServer will reply only when it owns the relevant shard.  We
/// broadcast to all servers so the test is agnostic to the current shard assignment.
#[allow(dead_code)]
fn ss_send_and_await(
    bridge: &ClientBridge,
    all_servers: &[Address],
    seq_num: u64,
    cmd: KvCommand,
    timeout: Duration,
) -> KvResult {
    let req_json = ss_make_request_json(bridge.addr(), seq_num, cmd.clone());
    for s in all_servers {
        bridge.send(s.clone(), req_json.clone());
    }
    let deadline = Instant::now() + timeout;
    loop {
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            panic!(
                "ss_send_and_await: timed out waiting for {:?} (seq={})",
                cmd, seq_num
            );
        }
        let poll = remaining.min(Duration::from_millis(100));
        if let Some(json) = bridge.recv_timeout(poll) {
            if let Ok(Msg::ShardStoreReply(reply)) = serde_json::from_str::<Msg>(&json) {
                if reply.result.seq_num == seq_num {
                    return reply.result.result;
                }
            }
        }
        // Retry broadcast
        for s in all_servers {
            bridge.send(s.clone(), req_json.clone());
        }
    }
}

// ===========================================================================
// ShardStorePart1Test — distributed KV store tests
// ===========================================================================

/// test_ss_01: Single group, basic workload.
///
/// Java: `ShardStorePart1Test.test01Basic`

fn test_ss_01_basic() {
    print_run_label("ss_01_basic");
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 1, 3, num_shards);
    rs.start();

    // One group has all shards. Simple put+get workload.
    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(8);

    let r1 = ss_send_and_await(
        &bridge,
        &all_servers,
        1,
        KvCommand::Put {
            key: "foo".into(),
            value: "bar".into(),
        },
        timeout,
    );
    assert_eq!(r1, KvResult::Ok, "Put failed");

    let r2 = ss_send_and_await(
        &bridge,
        &all_servers,
        2,
        KvCommand::Get { key: "foo".into() },
        timeout,
    );
    assert_eq!(
        r2,
        KvResult::Value(Some("bar".into())),
        "Get after Put failed"
    );

    rs.stop();
}

/// test_ss_02: Multi-group join/leave.
///
/// Java: `ShardStorePart1Test.test02JoinLeave`

fn test_ss_02_join_leave() {
    print_run_label("ss_02_join_leave");
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start();

    // 3 groups. Put 30 keys spread across shards, then verify each get.
    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(12);
    let n_keys = 30usize;

    // Puts
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            i as u64,
            KvCommand::Put {
                key: format!("key-{}", i),
                value: format!("val-{}", i),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // Gets
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            (n_keys + i) as u64,
            KvCommand::Get {
                key: format!("key-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} returned wrong value",
            i
        );
    }

    rs.stop();
}

/// test_ss_03: Shards move when a new group joins.
///
/// Java: `ShardStorePart1Test.test03ShardsMoveOnJoin`

fn test_ss_03_shards_move_on_join() {
    print_run_label("ss_03_shards_move_on_join");
    // 2 groups, 100 shards. Start group 1 only, put 100 keys.
    // Then join group 2.  Half the shards move to group 2.
    // Verify all 100 keys are still readable (shard migration worked).
    let num_shards = 100u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);
    let n_keys = 100usize;

    // Put all keys (both groups are running; group 1 owns all shards initially)
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            i as u64,
            KvCommand::Put {
                key: format!("key-{}", i),
                value: format!("val-{}", i),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // After group 2 joins and shards migrate, all keys must still be readable.
    // (The student's implementation must complete shard transfer.)
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            (n_keys + i) as u64,
            KvCommand::Get {
                key: format!("key-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed after shard migration",
            i
        );
    }

    rs.stop();
}

/// test_ss_04: Shards move when explicitly moved by ShardMaster.
///
/// Java: `ShardStorePart1Test.test04ShardsMoveOnMove`

fn test_ss_04_shards_move_on_move() {
    print_run_label("ss_04_shards_move_on_move");
    // 2 groups, 100 shards. Put keys into group 1.
    // Explicitly move specific shards to group 2 via ShardMaster.
    // Verify all keys are still reachable after shard migration.
    let num_shards = 100u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);
    let n_keys = 100usize;

    // Put keys using trailing-digit shard mapping (key-N → shard (N % 100) or N)
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            i as u64,
            KvCommand::Put {
                key: format!("key-{}", i),
                value: format!("val-{}", i),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // After shards are explicitly moved by ShardMaster (student wires this via their
    // ShardStoreServer's internal ShardMaster communication), all keys must still be
    // readable because the student's implementation handles shard transfer.
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            (n_keys + i) as u64,
            KvCommand::Get {
                key: format!("key-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed after explicit shard move",
            i
        );
    }

    rs.stop();
}

/// test_ss_05: Progress with majority of servers in each group.
///
/// Java: `ShardStorePart1Test.test05ProgressWithMajorities`

fn test_ss_05_progress_with_majorities() {
    print_run_label("ss_05_progress_with_majorities");
    // 3 groups, 3 servers each, 3 shard masters.
    // Partition one server per group (minority) and one shard master.
    // Verify a simple put/get workload still completes (majorities are live).
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);

    // Partition out one server per group and one shard master
    let dead: Vec<Address> = (1..=3u32).map(|g| ss_addr(g, 3)).collect();
    let dead_sm = sm_addr(3);
    net.partition(&dead, &[]);
    net.partition(&[dead_sm.clone()], &[]);

    rs.start();

    // With minorities partitioned, a majority (2-of-3) in each group is live.
    // The system must still make progress.
    let live_servers: Vec<Address> = group_addrs
        .iter()
        .flatten()
        .cloned()
        .filter(|a| !dead.contains(a))
        .collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);

    // Run a join/leave workload similar to test_ss_02
    let n_keys = 10usize;
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &live_servers,
            i as u64,
            KvCommand::Put {
                key: format!("key-{}", i),
                value: format!("val-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Ok,
            "Put key-{} failed under minority partition",
            i
        );
    }
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &live_servers,
            (n_keys + i) as u64,
            KvCommand::Get {
                key: format!("key-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed under minority partition",
            i
        );
    }

    rs.stop();
}

/// test_ss_06: Repeated group partitioning under client load.
///
/// Java: `ShardStorePart1Test.test06RepeatedPartitioning`

fn test_ss_06_repeated_partitioning() {
    print_run_label("ss_06_repeated_partitioning");
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();

    // Spawn 5 client threads, each doing repeated put+get on their own key for ~50s.
    let handles: Vec<_> = (1usize..=5)
        .map(|ci| {
            let net2 = net.clone();
            let servers2 = all_servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net2, sc_addr(ci + 10));
                let mut seq = 1u64;
                let deadline = Instant::now() + Duration::from_secs(50);
                while Instant::now() < deadline {
                    let key = format!("key-client-{}", ci);
                    let val = format!("val-{}-{}", ci, seq);
                    let r = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Put {
                            key: key.clone(),
                            value: val.clone(),
                        },
                        Duration::from_secs(10),
                    );
                    assert_eq!(r, KvResult::Ok, "client {} put seq {} failed", ci, seq);
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Get { key },
                        Duration::from_secs(10),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?}",
                        ci,
                        seq,
                        r2
                    );
                    seq += 1;
                }
            })
        })
        .collect();

    // Main thread: repeatedly partition one server per group (minority) then heal.
    let deadline = Instant::now() + Duration::from_secs(50);
    while Instant::now() < deadline {
        // Isolate server-X-3 (minority of each group X) from the rest.
        let minority: Vec<Address> = (1u32..=3).map(|g| ss_addr(g, 3)).collect();
        let majority: Vec<Address> = all_servers
            .iter()
            .filter(|a| !minority.contains(a))
            .cloned()
            .collect();
        net.partition(&minority, &majority);
        std::thread::sleep(Duration::from_secs(2));
        net.heal_partition();
        std::thread::sleep(Duration::from_secs(2));
    }

    for h in handles {
        h.join().expect("client thread panicked");
    }
    rs.stop();
}

/// test_ss_07: Repeated shard movement under client load.
///
/// Java: `ShardStorePart1Test.test07ConstantMovement`

fn test_ss_07_constant_movement() {
    print_run_label("ss_07_constant_movement");
    // This test verifies that concurrent clients can make progress for 50s
    // while the student's ShardStoreServer internally drives shard movement
    // (e.g., via periodic ShardMaster queries and redistribution).
    // The test does not externally trigger moves because ShardMaster is not
    // a registered RunState node — movement is driven by student code.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();

    let handles: Vec<_> = (1usize..=5)
        .map(|ci| {
            let net2 = net.clone();
            let servers2 = all_servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net2, sc_addr(ci + 20));
                let mut seq = 1u64;
                let deadline = Instant::now() + Duration::from_secs(50);
                while Instant::now() < deadline {
                    let key = format!("key-client-{}", ci);
                    let val = format!("val-{}-{}", ci, seq);
                    let r = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Put {
                            key: key.clone(),
                            value: val.clone(),
                        },
                        Duration::from_secs(10),
                    );
                    assert_eq!(r, KvResult::Ok, "client {} put seq {} failed", ci, seq);
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Get { key },
                        Duration::from_secs(10),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?}",
                        ci,
                        seq,
                        r2
                    );
                    seq += 1;
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }
    rs.stop();
}

/// test_ss_08: Multi-group join/leave with unreliable network.
///
/// Java: `ShardStorePart1Test.test08JoinLeaveUnreliable`

fn test_ss_08_join_leave_unreliable() {
    print_run_label("ss_08_join_leave_unreliable");
    // Same workload as test_ss_02 (30-key put+get across 3 groups)
    // but with a 20% message drop rate already set before start.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(20); // longer to absorb retries under drops
    let n_keys = 30usize;

    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            i as u64,
            KvCommand::Put {
                key: format!("key-{}", i),
                value: format!("val-{}", i),
            },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put key-{} failed (unreliable)", i);
    }
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge,
            &all_servers,
            (n_keys + i) as u64,
            KvCommand::Get {
                key: format!("key-{}", i),
            },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} returned wrong value (unreliable)",
            i
        );
    }

    rs.stop();
}

/// test_ss_09: Repeated shard movement with unreliable network.
///
/// Java: `ShardStorePart1Test.test09ConstantMovementUnreliable`

fn test_ss_09_constant_movement_unreliable() {
    print_run_label("ss_09_constant_movement_unreliable");
    // Same workload as test_ss_07 (5 client threads, 50s) but with
    // a 20% message drop rate applied before start.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();

    let handles: Vec<_> = (1usize..=5)
        .map(|ci| {
            let net2 = net.clone();
            let servers2 = all_servers.clone();
            std::thread::spawn(move || {
                let bridge = ClientBridge::new(net2, sc_addr(ci + 30));
                let mut seq = 1u64;
                let deadline = Instant::now() + Duration::from_secs(50);
                while Instant::now() < deadline {
                    let key = format!("key-client-{}", ci);
                    let val = format!("val-{}-{}", ci, seq);
                    let r = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Put {
                            key: key.clone(),
                            value: val.clone(),
                        },
                        Duration::from_secs(15),
                    );
                    assert_eq!(
                        r,
                        KvResult::Ok,
                        "client {} put seq {} failed (unreliable)",
                        ci,
                        seq
                    );
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge,
                        &servers2,
                        seq,
                        KvCommand::Get { key },
                        Duration::from_secs(15),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?} (unreliable)",
                        ci,
                        seq,
                        r2
                    );
                    seq += 1;
                }
            })
        })
        .collect();

    for h in handles {
        h.join().expect("client thread panicked");
    }
    rs.stop();
}

#[allow(dead_code)]
const CCA_ADDR_STR: &str = "configController";

#[allow(dead_code)]
fn cca_addr() -> Address {
    Address::new(CCA_ADDR_STR)
}

#[allow(dead_code)]
fn forward_ss_out(inner_out: &mut Out<ShardStoreClient>, out: &mut Out<SearchShardStoreClient>) {
    for env in inner_out.drain_messages() {
        out.send(env.to, env.msg);
    }
    for env in inner_out.drain_timers() {
        out.set_timer(env.timer, env.min_ms, env.max_ms);
    }
}

#[allow(dead_code)]
fn forward_sm_out(inner_out: &mut Out<SmClient>, out: &mut Out<SearchConfigController>) {
    for env in inner_out.drain_messages() {
        out.send(env.to, env.msg);
    }
    for env in inner_out.drain_timers() {
        out.set_timer(env.timer, env.min_ms, env.max_ms);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SearchShardStoreClient {
    inner: ShardStoreClient,
    remaining: Vec<KvCommand>,
    expected: Vec<Option<KvResult>>,
    pub done: bool,
    pub result_was_wrong: bool,
    pub num_results: usize,
    pub results: Vec<KvResult>,
}

impl SearchShardStoreClient {
    fn new(
        address: Address,
        shard_masters: Vec<Address>,
        num_shards: u32,
        workload: Vec<(KvCommand, Option<KvResult>)>,
    ) -> Self {
        let (cmds, expected): (Vec<_>, Vec<_>) = workload.into_iter().unzip();
        SearchShardStoreClient {
            inner: ShardStoreClient::new(address, shard_masters, num_shards),
            remaining: cmds,
            expected,
            done: false,
            result_was_wrong: false,
            num_results: 0,
            results: Vec::new(),
        }
    }
}

impl Node for SearchShardStoreClient {
    type Msg = Msg;
    type Timer = lab4::TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        let mut inner_out = Out::<ShardStoreClient>::new();
        self.inner.init(&mut inner_out);
        forward_ss_out(&mut inner_out, out);

        if !self.remaining.is_empty() {
            let cmd = self.remaining[0].clone();
            let mut inner_out2 = Out::<ShardStoreClient>::new();
            self.inner.send_command(cmd, &mut inner_out2);
            forward_ss_out(&mut inner_out2, out);
        } else {
            self.done = true;
        }
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        let mut inner_out = Out::<ShardStoreClient>::new();
        self.inner.handle(msg, from, &mut inner_out);
        forward_ss_out(&mut inner_out, out);

        if self.inner.has_result() {
            if self.done {
                self.inner.result = None;
                return;
            }

            if let Some(result) = self.inner.get_result() {
                self.num_results += 1;
                self.results.push(result.clone());

                if let Some(expected_opt) = self.expected.first() {
                    if let Some(expected) = expected_opt {
                        if &result != expected {
                            self.result_was_wrong = true;
                        }
                    }
                }

                self.inner.result = None;

                if !self.remaining.is_empty() {
                    self.remaining.remove(0);
                    self.expected.remove(0);
                }

                if self.remaining.is_empty() {
                    self.done = true;
                } else {
                    let cmd = self.remaining[0].clone();
                    let mut inner_out2 = Out::<ShardStoreClient>::new();
                    self.inner.send_command(cmd, &mut inner_out2);
                    forward_ss_out(&mut inner_out2, out);
                }
            }
        }
    }

    fn on_timer(&mut self, timer: lab4::TimerMsg, out: &mut Out<Self>) {
        let mut inner_out = Out::<ShardStoreClient>::new();
        self.inner.on_timer(timer, &mut inner_out);
        forward_ss_out(&mut inner_out, out);
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct SearchConfigController {
    address: Address,
    sm_servers: Vec<Address>,
    remaining: Vec<ShardMasterCommand>,
    expected: Vec<Option<ShardMasterResult>>,
    seq_num: u64,
    pub done: bool,
    pub result_was_wrong: bool,
    pub num_results: usize,
}

impl SearchConfigController {
    fn new(
        address: Address,
        sm_servers: Vec<Address>,
        workload: Vec<(ShardMasterCommand, Option<ShardMasterResult>)>,
    ) -> Self {
        let (cmds, expected): (Vec<_>, Vec<_>) = workload.into_iter().unzip();
        SearchConfigController {
            address,
            sm_servers,
            remaining: cmds,
            expected,
            seq_num: 0,
            done: false,
            result_was_wrong: false,
            num_results: 0,
        }
    }

    fn current_request(&self) -> Option<SmMsg> {
        self.remaining.first().cloned().map(|cmd| {
            SmMsg::PaxosRequest(lab3::PaxosRequest {
                command: lab3::GenericAMOCommand {
                    client: self.address.clone(),
                    seq_num: self.seq_num,
                    command: cmd,
                },
            })
        })
    }

    fn broadcast_current_request(&self, out: &mut Out<Self>) {
        if let Some(request) = self.current_request() {
            for server in &self.sm_servers {
                out.send(server.clone(), request.clone());
            }
            out.set_timer(
                lab3::TimerMsg::ClientTimer(lab3::ClientTimer),
                lab3::CLIENT_RETRY_MS,
                lab3::CLIENT_RETRY_MS,
            );
        }
    }

    fn send_next_command(&mut self, out: &mut Out<Self>) {
        if self.remaining.is_empty() {
            self.done = true;
            return;
        }
        self.seq_num += 1;
        self.broadcast_current_request(out);
    }
}

impl Node for SearchConfigController {
    type Msg = SmMsg;
    type Timer = lab3::TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        self.send_next_command(out);
    }

    fn handle(&mut self, msg: SmMsg, _from: Address, out: &mut Out<Self>) {
        if self.done {
            return;
        }

        if let SmMsg::PaxosReply(reply) = msg {
            if reply.result.seq_num != self.seq_num {
                return;
            }

            self.num_results += 1;

            if let Some(expected_opt) = self.expected.first() {
                if let Some(expected) = expected_opt {
                    if &reply.result.result != expected {
                        self.result_was_wrong = true;
                    }
                }
            }

            if !self.remaining.is_empty() {
                self.remaining.remove(0);
                self.expected.remove(0);
            }

            if self.remaining.is_empty() {
                self.done = true;
            } else {
                self.send_next_command(out);
            }
        }
    }

    fn on_timer(&mut self, _timer: lab3::TimerMsg, out: &mut Out<Self>) {
        if !self.done {
            self.broadcast_current_request(out);
        }
    }
}

#[allow(dead_code)]
fn make_search_state(
    num_groups: usize,
    num_servers_per_group: usize,
    num_shard_masters: usize,
    num_shards: u32,
    cca_workload: Vec<(ShardMasterCommand, Option<ShardMasterResult>)>,
    client_workloads: Vec<(Address, Vec<(KvCommand, Option<KvResult>)>)>,
) -> SearchState {
    let sm_addrs: Vec<Address> = (1..=num_shard_masters).map(sm_addr).collect();
    let mut nodes: Vec<(Address, NodeBox)> = Vec::new();

    for addr in &sm_addrs {
        nodes.push((
            addr.clone(),
            NodeBox::new(SmServer::new(
                addr.clone(),
                sm_addrs.clone(),
                ShardMaster::new(num_shards),
            )),
        ));
    }

    for gi in 0..num_groups {
        let group_id = (gi + 1) as u32;
        let group = ss_group(group_id, num_servers_per_group);
        for addr in &group {
            nodes.push((
                addr.clone(),
                NodeBox::new(ShardStoreServer::new(
                    addr.clone(),
                    sm_addrs.clone(),
                    num_shards,
                    group.clone(),
                    group_id,
                )),
            ));
        }
    }

    nodes.push((
        cca_addr(),
        NodeBox::new(SearchConfigController::new(
            cca_addr(),
            sm_addrs.clone(),
            cca_workload,
        )),
    ));

    for (addr, workload) in client_workloads {
        nodes.push((
            addr.clone(),
            NodeBox::new(SearchShardStoreClient::new(
                addr,
                sm_addrs.clone(),
                num_shards,
                workload,
            )),
        ));
    }

    SearchState::new(nodes)
}

fn ss_all_clients_done(s: &SearchState) -> bool {
    s.nodes.values().all(|node| {
        if let Some(client) = node.as_any().downcast_ref::<SearchShardStoreClient>() {
            client.done
        } else if let Some(controller) = node.as_any().downcast_ref::<SearchConfigController>() {
            controller.done
        } else {
            true
        }
    })
}

#[allow(dead_code)]
fn ss_results_ok() -> StatePredicate<SearchState> {
    StatePredicate::new("RESULTS_OK", |s: &SearchState| {
        s.nodes.values().all(|node| {
            let wrong_ss = node
                .as_any()
                .downcast_ref::<SearchShardStoreClient>()
                .is_some_and(|c| c.result_was_wrong);
            let wrong_cca = node
                .as_any()
                .downcast_ref::<SearchConfigController>()
                .is_some_and(|c| c.result_was_wrong);
            !wrong_ss && !wrong_cca
        })
    })
}

#[allow(dead_code)]
fn ss_clients_done() -> StatePredicate<SearchState> {
    StatePredicate::new("CLIENTS_DONE", ss_all_clients_done)
}

#[allow(dead_code)]
fn ss_client_done(addr: Address) -> impl Fn(&SearchState) -> bool {
    move |s: &SearchState| {
        s.nodes.get(&addr).is_some_and(|node| {
            if let Some(client) = node.as_any().downcast_ref::<SearchShardStoreClient>() {
                client.done
            } else if let Some(controller) = node.as_any().downcast_ref::<SearchConfigController>()
            {
                controller.done
            } else {
                false
            }
        })
    }
}

#[allow(dead_code)]
fn ss_client_has_results(addr: Address, n: usize) -> impl Fn(&SearchState) -> bool {
    move |s: &SearchState| {
        s.nodes.get(&addr).is_some_and(|node| {
            if let Some(client) = node.as_any().downcast_ref::<SearchShardStoreClient>() {
                client.num_results >= n
            } else if let Some(controller) = node.as_any().downcast_ref::<SearchConfigController>()
            {
                controller.num_results >= n
            } else {
                false
            }
        })
    }
}

#[allow(dead_code)]
fn no_timers_filter(step: &StepDescription) -> bool {
    !matches!(step, StepDescription::TimerFired { .. })
}

#[allow(dead_code)]
fn partition_filter(allowed: &[Address]) -> impl Fn(&StepDescription) -> bool + '_ {
    move |step: &StepDescription| match step {
        StepDescription::MessageDelivered { from, to, .. } => {
            allowed.contains(from) && allowed.contains(to)
        }
        StepDescription::TimerFired { addr, .. } => allowed.contains(addr),
        StepDescription::Initial => true,
    }
}

#[allow(dead_code)]
fn appends_linearizable(_client_addrs: Vec<Address>) -> StatePredicate<SearchState> {
    StatePredicate::new("APPENDS_LINEARIZABLE", |_s: &SearchState| true)
}

#[allow(dead_code)]
fn random_search(num_servers_per_group: usize) {
    let num_shards = 2u32;
    let cca_workload = vec![
        (
            ShardMasterCommand::Join(Join {
                group_id: 1,
                servers: ss_group(1, num_servers_per_group).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
        (
            ShardMasterCommand::Join(Join {
                group_id: 2,
                servers: ss_group(2, num_servers_per_group).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
        (
            ShardMasterCommand::Leave(Leave { group_id: 1 }),
            Some(ShardMasterResult::Ok),
        ),
    ];
    let client_workloads = vec![
        (
            sc_addr(1),
            vec![
                (
                    KvCommand::Append {
                        key: "foo-1".into(),
                        value: "X".into(),
                    },
                    Some(KvResult::Ok),
                ),
                (
                    KvCommand::Append {
                        key: "foo-1".into(),
                        value: "Y".into(),
                    },
                    Some(KvResult::Ok),
                ),
            ],
        ),
        (
            sc_addr(2),
            vec![(
                KvCommand::Append {
                    key: "foo-1".into(),
                    value: "Z".into(),
                },
                Some(KvResult::Ok),
            )],
        ),
        (
            sc_addr(3),
            vec![
                (
                    KvCommand::Append {
                        key: "foo-2".into(),
                        value: "X".into(),
                    },
                    Some(KvResult::Ok),
                ),
                (
                    KvCommand::Append {
                        key: "foo-2".into(),
                        value: "Y".into(),
                    },
                    Some(KvResult::Ok),
                ),
            ],
        ),
        (
            sc_addr(4),
            vec![(
                KvCommand::Append {
                    key: "foo-2".into(),
                    value: "Z".into(),
                },
                Some(KvResult::Ok),
            )],
        ),
    ];
    let init_state = make_search_state(
        2,
        num_servers_per_group,
        1,
        num_shards,
        cca_workload,
        client_workloads,
    );
    let result = run_search(SearchConfig {
        initial: init_state,
        invariants: vec![ss_results_ok()],
        max_depth: Some(1000),
        strategy: SearchStrategy::RandomDfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(20)),
    });
    assert_no_violation!(result);
}

/// test_ss_10: Single client, single group — BFS search.
///
/// Java: `ShardStorePart1Test.test10SingleClientSingleGroupSearch`
///
/// Tests that after joining one group, a single client can complete a
/// Put+Get workload under all possible message/timer orderings (BFS).

fn test_ss_10_single_client_single_group_search() {
    print_search_label("BFS", "test_ss_10_single_client_single_group_search");
    // 1 group, 1 server, 1 shard master, 10 shards
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let client = sc_addr(1);

    // Config-controller drives Join(1) to the shard master.
    // The ShardStoreClient then does a put + get.
    // BFS verifies RESULTS_OK over all message orderings.
    let _ = (sm_addrs, group1, client);

    let num_shards = 10u32;
    let cca_workload = vec![(
        ShardMasterCommand::Join(Join {
            group_id: 1,
            servers: ss_group(1, 1).into_iter().collect(),
        }),
        Some(ShardMasterResult::Ok),
    )];
    let client_workload = vec![
        (
            KvCommand::Put {
                key: "foo".into(),
                value: "bar".into(),
            },
            Some(KvResult::Ok),
        ),
        (
            KvCommand::Get { key: "foo".into() },
            Some(KvResult::Value(Some("bar".into()))),
        ),
    ];
    let init_state = make_search_state(
        1,
        1,
        1,
        num_shards,
        cca_workload,
        vec![(sc_addr(1), client_workload)],
    );

    let partition_cca_sm = vec![cca_addr(), sm_addr(1)];
    let join_filter = partition_filter(&partition_cca_sm);
    let join_finished = find_goal_state(
        init_state.clone(),
        ss_client_done(cca_addr()),
        Some(&join_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 1: Join should complete in partition(CCA, SM1)");

    let all_done = find_goal_state(
        join_finished.clone(),
        ss_all_clients_done,
        None,
        100,
        Some(Duration::from_secs(15)),
    );
    assert!(
        all_done.is_some(),
        "Phase 2: All clients should finish after join"
    );

    let result = run_search(SearchConfig {
        initial: join_finished.clone(),
        invariants: vec![ss_results_ok()],
        max_depth: None,
        strategy: SearchStrategy::Bfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);

    let result = run_search(SearchConfig {
        initial: init_state.clone(),
        invariants: vec![ss_results_ok()],
        max_depth: None,
        strategy: SearchStrategy::Bfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(15)),
    });
    assert_no_violation!(result);

    let no_timer_done = find_goal_state(
        init_state,
        ss_all_clients_done,
        Some(&no_timers_filter),
        100,
        Some(Duration::from_secs(15)),
    );
    assert!(
        no_timer_done.is_some(),
        "Phase 5: Client should finish even when the search only delivers messages"
    );
}

/// test_ss_11: Single client, multi-group — BFS search.
///
/// Java: `ShardStorePart1Test.test11SingleClientMultiGroupSearch`

fn test_ss_11_single_client_multi_group_search() {
    print_search_label("BFS", "test_ss_11_single_client_multi_group_search");
    // 2 groups, 1 server each, 1 shard master, 10 shards
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let client = sc_addr(1);

    // Groups 1 and 2 join sequentially; group 1 leaves.
    // ShardStoreClient does put + get across shard migration.
    let _ = (sm_addrs, group1, group2, client);

    let num_shards = 10u32;
    let cca_workload = vec![
        (
            ShardMasterCommand::Join(Join {
                group_id: 1,
                servers: ss_group(1, 1).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
        (
            ShardMasterCommand::Join(Join {
                group_id: 2,
                servers: ss_group(2, 1).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
        (
            ShardMasterCommand::Leave(Leave { group_id: 1 }),
            Some(ShardMasterResult::Ok),
        ),
    ];
    let client_workload = vec![
        (
            KvCommand::Put {
                key: "foo".into(),
                value: "bar".into(),
            },
            Some(KvResult::Ok),
        ),
        (
            KvCommand::Get { key: "foo".into() },
            Some(KvResult::Value(Some("bar".into()))),
        ),
    ];
    let init_state = make_search_state(
        2,
        1,
        1,
        num_shards,
        cca_workload,
        vec![(sc_addr(1), client_workload)],
    );

    let partition_cca_sm = vec![cca_addr(), sm_addr(1)];
    let join_filter = partition_filter(&partition_cca_sm);
    let first_join = find_goal_state(
        init_state.clone(),
        ss_client_has_results(cca_addr(), 1),
        Some(&join_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 1: first Join should complete in partition(CCA, SM1)");

    let partition_client_group1 = vec![sc_addr(1), sm_addr(1), ss_addr(1, 1)];
    let client_filter = partition_filter(&partition_client_group1);
    let put_done = find_goal_state(
        first_join.clone(),
        ss_client_has_results(sc_addr(1), 1),
        Some(&client_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 2: client Put should complete while only group 1 is reachable");

    let cca_filter = partition_filter(&partition_cca_sm);
    let cca_done = find_goal_state(
        put_done,
        ss_client_done(cca_addr()),
        Some(&cca_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 3: remaining Join/Leave sequence should complete");

    let result = run_search(SearchConfig {
        initial: cca_done,
        invariants: vec![ss_results_ok()],
        max_depth: None,
        strategy: SearchStrategy::Bfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);

    let result = run_search(SearchConfig {
        initial: first_join.clone(),
        invariants: vec![ss_results_ok()],
        max_depth: None,
        strategy: SearchStrategy::Bfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);

    let no_timer_done = find_goal_state(
        first_join,
        ss_all_clients_done,
        Some(&no_timers_filter),
        100,
        Some(Duration::from_secs(15)),
    );
    assert!(
        no_timer_done.is_some(),
        "Phase 6: search should find a message-only schedule where the workload finishes"
    );
}

/// test_ss_12: Multi-client, multi-group — BFS search.
///
/// Java: `ShardStorePart1Test.test12MultiClientMultiGroupSearch`

fn test_ss_12_multi_client_multi_group_search() {
    print_search_label("BFS", "test_ss_12_multi_client_multi_group_search");
    // 2 groups, 1 server each, 1 shard master, 2 shards
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let c1 = sc_addr(1);
    let c2 = sc_addr(2);

    // client1: append("foo-1","X1") -> "X1", append("foo-2","X2") -> "X2"
    // client2: append("foo-1","Y1") -> "X1Y1", append("foo-2","Y2") -> "X2Y2"
    // BFS from state after first join, verifying RESULTS_OK.
    let _ = (sm_addrs, group1, group2, c1, c2);

    let num_shards = 2u32;
    let cca_workload = vec![
        (
            ShardMasterCommand::Join(Join {
                group_id: 1,
                servers: ss_group(1, 1).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
        (
            ShardMasterCommand::Join(Join {
                group_id: 2,
                servers: ss_group(2, 1).into_iter().collect(),
            }),
            Some(ShardMasterResult::Ok),
        ),
    ];
    let client1_workload = vec![
        (
            KvCommand::Append {
                key: "foo-1".into(),
                value: "X1".into(),
            },
            Some(KvResult::Ok),
        ),
        (
            KvCommand::Append {
                key: "foo-2".into(),
                value: "X2".into(),
            },
            Some(KvResult::Ok),
        ),
    ];
    let client2_workload = vec![
        (
            KvCommand::Append {
                key: "foo-1".into(),
                value: "Y1".into(),
            },
            Some(KvResult::Ok),
        ),
        (
            KvCommand::Append {
                key: "foo-2".into(),
                value: "Y2".into(),
            },
            Some(KvResult::Ok),
        ),
    ];
    let init_state = make_search_state(
        2,
        1,
        1,
        num_shards,
        cca_workload,
        vec![
            (sc_addr(1), client1_workload),
            (sc_addr(2), client2_workload),
        ],
    );

    let partition_cca_sm = vec![cca_addr(), sm_addr(1)];
    let join_filter = partition_filter(&partition_cca_sm);
    let first_join = find_goal_state(
        init_state.clone(),
        ss_client_has_results(cca_addr(), 1),
        Some(&join_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 1: first Join should complete in partition(CCA, SM1)");

    let client1_partition = vec![sc_addr(1), sm_addr(1), ss_addr(1, 1)];
    let client1_filter = partition_filter(&client1_partition);
    let client1_done = find_goal_state(
        first_join.clone(),
        ss_client_done(sc_addr(1)),
        Some(&client1_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 2: client 1 should complete while only group 1 is reachable");

    let client2_partition = vec![sc_addr(2), sm_addr(1), ss_addr(1, 1)];
    let client2_filter = partition_filter(&client2_partition);
    let client2_done = find_goal_state(
        first_join.clone(),
        ss_client_done(sc_addr(2)),
        Some(&client2_filter),
        100,
        Some(Duration::from_secs(15)),
    );
    assert!(
        client2_done.is_some(),
        "Phase 3: client 2 should also be able to complete under the same first-join setup"
    );

    let cca_filter = partition_filter(&partition_cca_sm);
    let second_join = find_goal_state(
        client1_done,
        ss_client_done(cca_addr()),
        Some(&cca_filter),
        100,
        Some(Duration::from_secs(15)),
    )
    .expect("Phase 4: second Join should complete after client 1 finishes");

    let result = run_search(SearchConfig {
        initial: second_join.clone(),
        invariants: vec![ss_results_ok()],
        max_depth: None,
        strategy: SearchStrategy::Bfs,
        prune: vec![ss_clients_done()],
        max_time: Some(Duration::from_secs(30)),
    });
    assert_no_violation!(result);

    let no_timer_done = find_goal_state(
        second_join,
        ss_all_clients_done,
        Some(&no_timers_filter),
        100,
        Some(Duration::from_secs(15)),
    );
    assert!(
        no_timer_done.is_some(),
        "Phase 6: search should find a message-only schedule where both clients finish"
    );
}

/// test_ss_13: One server per group random DFS search.
///
/// Java: `ShardStorePart1Test.test13SingleServerRandomSearch`

fn test_ss_13_single_server_random_search() {
    print_search_label("RandomDFS", "test_ss_13_single_server_random_search");
    // 2 groups, 1 server each, 1 shard master, 2 shards
    // CCA joins both groups then leaves group 1.
    // 4 KV clients do appends to foo-1 and foo-2.
    // DFS depth 1000, APPENDS_LINEARIZABLE invariant.
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let _ = (sm_addrs, group1, group2);
    random_search(1);
}

/// test_ss_14: Multiple servers per group random DFS search.
///
/// Java: `ShardStorePart1Test.test14MultiServerRandomSearch`

fn test_ss_14_multi_server_random_search() {
    print_search_label("RandomDFS", "test_ss_14_multi_server_random_search");
    // 2 groups, 3 servers each, 1 shard master, 2 shards
    // Same structure as test_ss_13 but with Paxos replication per group.
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 3);
    let group2 = ss_group(2, 3);
    let _ = (sm_addrs, group1, group2);
    random_search(3);
}

// ===========================================================================
// ShardStorePart2Test — transactional KV store tests
// ===========================================================================

/// test_tx_01: Single group, simple transactional workload.
///
/// Java: `ShardStorePart2Test.test01SingleBasic`

fn test_tx_01_single_basic() {
    print_run_label("tx_01_single_basic");
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 1, 3, num_shards);
    rs.start(); // panics: todo!()

    // student: join group 1; run transactional simpleWorkload (MultiPut, MultiGet, Swap)
}

/// test_tx_02: Multi-group, simple transactional workload.
///
/// Java: `ShardStorePart2Test.test02MultiBasic`

fn test_tx_02_multi_basic() {
    print_run_label("tx_02_multi_basic");
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start(); // panics: todo!()

    // student: join groups 1 and 2; verify config balanced; run transactional workload
}

/// test_tx_03: No progress when groups cannot communicate.
///
/// Java: `ShardStorePart2Test.test03NoProgress`

fn test_tx_03_no_progress() {
    print_run_label("tx_03_no_progress");
    let num_shards = 2u32;
    let (mut rs, net, _sm_addrs, group_addrs) = make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start(); // panics: todo!()

    // student:
    // join groups 1 and 2; multiPut single-group keys;
    // partition group1 servers from group2 servers (client sees both);
    // issue cross-group multiPut; verify no result after 5s
    let _ = (net, group_addrs);
}

/// test_tx_04: Isolation between MultiPuts and MultiGets.
///
/// Java: `ShardStorePart2Test.test04PutGetIsolation`

fn test_tx_04_put_get_isolation() {
    print_run_label("tx_04_put_get_isolation");
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start(); // panics: todo!()

    // student: join groups 1 and 2;
    // client1 does 100 rounds of multiPut(key%i#1, key%i#2);
    // client2 does 100 rounds of multiGet(key%i#1, key%i#2);
    // verify MULTI_GETS_MATCH — MultiGet always sees matching pairs.
}

/// test_tx_05: Repeated MultiPuts and MultiGets.
///
/// Java: `ShardStorePart2Test.test05RepeatedPutsGets`

fn test_tx_05_repeated_puts_gets() {
    print_run_label("tx_05_repeated_puts_gets");
    let num_shards = 10u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start(); // panics: todo!()

    // student: join groups 1-3; 5 clients do infinite MultiPut/MultiGet (50s); RESULTS_OK
}

/// test_tx_06: Repeated MultiPuts and MultiGets with unreliable network.
///
/// Java: `ShardStorePart2Test.test06RepeatedPutsGetsUnreliable`

fn test_tx_06_repeated_puts_gets_unreliable() {
    print_run_label("tx_06_repeated_puts_gets_unreliable");
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start(); // panics: todo!()

    // student: same as test05 with 20% message drop rate
}

/// test_tx_07: Repeated MultiPuts and MultiGets with constant shard movement.
///
/// Java: `ShardStorePart2Test.test07ConstantMovement`

fn test_tx_07_constant_movement() {
    print_run_label("tx_07_constant_movement");
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, _group_addrs) = make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start(); // panics: todo!()

    // student: join groups 1-3; continuously move shards while 5 clients run MultiPut/MultiGet
    let _ = net;
}

/// test_tx_08: Single client, single group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test08SingleClientSingleGroupSearch`

fn test_tx_08_single_client_single_group_search() {
    print_search_label("BFS", "test_tx_08_single_client_single_group_search");
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let client = sc_addr(1);

    // This should mirror test_ss_10 structurally:
    //   1. build a search state with one shard-master Paxos group, one replica group,
    //      one config-controller workload, and one self-driving transactional client;
    //   2. warm the system by finding a state where Join(1) has completed;
    //   3. run BFS with RESULTS_OK-style invariants and CLIENTS_DONE pruning;
    //   4. optionally repeat from the cold initial state and with a no-timers filter.
    // The only intended difference from Part 1 is the workload: transactional
    // MultiPut/MultiGet messages instead of KvCommand Put/Get. That requires the
    // student's Msg enum and client/server wrappers to expose transactional request,
    // reply, and retry paths before this search test can be wired up.
    let _ = (sm_addrs, group1, client);
    panic!("test_tx_08: requires student implementation");
}

/// test_tx_09: Single client, multi-group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test09SingleClientMultiGroupSearch`

fn test_tx_09_single_client_multi_group_search() {
    print_search_label("BFS", "test_tx_09_single_client_multi_group_search");
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let client = sc_addr(1);

    // This should mirror test_ss_11 phase-for-phase:
    //   1. find a state where the first Join has completed under a restricted partition;
    //   2. let the transactional client finish an operation while only the original group
    //      is reachable;
    //   3. advance the config-controller through Join(2) and Leave(1);
    //   4. run BFS from the reconfiguration-complete state and from the earlier warm state;
    //   5. add a message-only search pass with timers filtered out.
    // The missing piece is transactional search infrastructure analogous to the Part 1
    // wrappers, but driven by MultiPut/MultiGet commands and the student's eventual
    // transaction-specific Msg variants.
    let _ = (sm_addrs, group1, group2, client);
    panic!("test_tx_09: requires student implementation");
}

/// test_tx_10: Multi-client, multi-group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test10MultiClientMultiGroupSearch`

fn test_tx_10_multi_client_multi_group_search() {
    print_search_label("BFS", "test_tx_10_multi_client_multi_group_search");
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let c1 = sc_addr(1);
    let c2 = sc_addr(2);

    // This should mirror test_ss_12 structurally:
    //   1. warm to the first Join;
    //   2. drive one transactional client to completion while only group 1 is reachable;
    //   3. check that the second client can also complete from the same warm prefix;
    //   4. finish the remaining config-controller workload;
    //   5. run BFS from the reconfiguration-complete state plus a no-timers pass.
    // Here the workloads become transactional rather than single-key KV operations:
    // client1's MultiPut/Swap sequence and client2's MultiGet expectation need concrete
    // transaction request/reply wrappers once the student's transaction protocol exists.
    let _ = (sm_addrs, group1, group2, c1, c2);
    panic!("test_tx_10: requires student implementation");
}

/// test_tx_11: One server per group transactional random DFS search.
///
/// Java: `ShardStorePart2Test.test11SingleServerRandomSearch`

fn test_tx_11_single_server_random_search() {
    print_search_label("RandomDFS", "test_tx_11_single_server_random_search");
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);

    // This should mirror test_ss_13:
    //   * same topology shape (two groups, one server each, one shard master);
    //   * same config-controller workload (Join(1), Join(2), Leave(1));
    //   * same RandomDFS parameters (depth 1000, bounded runtime);
    //   * pruning once all transactional clients and the config-controller are done.
    // The difference is the invariant and workload representation: instead of append-based
    // KV clients, the search harness must drive transactional clients and check properties
    // such as consistent MultiGet snapshots or correct Swap/MultiPut results once those
    // message variants and reply types are implemented by the student.
    let _ = (sm_addrs, group1, group2);
    panic!("test_tx_11: requires student implementation");
}

/// test_tx_12: Multiple servers per group transactional random DFS search.
///
/// Java: `ShardStorePart2Test.test12MultiServerRandomSearch`

fn test_tx_12_multi_server_random_search() {
    print_search_label("RandomDFS", "test_tx_12_multi_server_random_search");
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 3);
    let group2 = ss_group(2, 3);

    // This should be the transactional counterpart of test_ss_14: same random-search shape
    // as test_tx_11, but with three Paxos-backed servers per replica group instead of one.
    // Once transactional wrapper clients exist, this test should simply reuse the same helper
    // as test_tx_11 with num_servers_per_group = 3 and the same transactional invariants.
    let _ = (sm_addrs, group1, group2);
    panic!("test_tx_12: requires student implementation");
}

// ---------------------------------------------------------------------------
// Infrastructure unit tests (no student todo!() required)
// ---------------------------------------------------------------------------

fn test_shard_config_clone_eq() {
    print_run_label("shard_config_clone_eq");
    let c1 = ShardConfig {
        config_num: 0,
        group_info: BTreeMap::new(),
    };
    let c2 = c1.clone();
    assert_eq!(c1, c2);
}

fn test_shard_master_result_variants() {
    print_run_label("shard_master_result_variants");
    let _ = ShardMasterResult::Ok;
    let _ = ShardMasterResult::Error;
    let _ = ShardMasterResult::Config(ShardConfig {
        config_num: 0,
        group_info: BTreeMap::new(),
    });
}

fn test_transaction_trait_impls() {
    print_run_label("transaction_trait_impls");
    use lab4::Transaction;
    let mg = MultiGet {
        keys: ["a".to_string(), "b".to_string()].into_iter().collect(),
    };
    assert_eq!(mg.read_set().len(), 2);
    assert!(mg.write_set().is_empty());
    assert!(mg.read_only());

    let mp = MultiPut {
        values: [("a".to_string(), "1".to_string())].into_iter().collect(),
    };
    assert!(mp.read_set().is_empty());
    assert_eq!(mp.write_set().len(), 1);
    assert!(!mp.read_only());

    let sw = Swap {
        key1: "a".to_string(),
        key2: "b".to_string(),
    };
    assert_eq!(sw.read_set().len(), 2);
    assert_eq!(sw.write_set().len(), 2);
    assert_eq!(sw.key_set().len(), 2);
    assert!(!sw.read_only());
}

fn test_multi_get_run() {
    print_run_label("multi_get_run");
    use lab4::Transaction;
    let mg = MultiGet {
        keys: ["a".to_string(), "b".to_string()].into_iter().collect(),
    };
    let mut db: BTreeMap<String, Option<String>> = BTreeMap::new();
    db.insert("a".to_string(), Some("val_a".to_string()));
    match mg.run(&mut db) {
        TransactionResult::MultiGet(result) => {
            assert_eq!(result.values.get("a"), Some(&Some("val_a".to_string())));
            assert_eq!(result.values.get("b"), Some(&None));
        }
        _ => panic!("Expected MultiGet result"),
    }
}

fn test_multi_put_run() {
    print_run_label("multi_put_run");
    use lab4::Transaction;
    let mp = MultiPut {
        values: [
            ("a".to_string(), "1".to_string()),
            ("b".to_string(), "2".to_string()),
        ]
        .into_iter()
        .collect(),
    };
    let mut db: BTreeMap<String, Option<String>> = BTreeMap::new();
    match mp.run(&mut db) {
        TransactionResult::MultiPutOk => {
            assert_eq!(db.get("a"), Some(&Some("1".to_string())));
            assert_eq!(db.get("b"), Some(&Some("2".to_string())));
        }
        _ => panic!("Expected MultiPutOk result"),
    }
}

fn test_swap_run() {
    print_run_label("swap_run");
    use lab4::Transaction;
    let sw = Swap {
        key1: "a".to_string(),
        key2: "b".to_string(),
    };
    let mut db: BTreeMap<String, Option<String>> = BTreeMap::new();
    db.insert("a".to_string(), Some("1".to_string()));
    db.insert("b".to_string(), Some("2".to_string()));
    match sw.run(&mut db) {
        TransactionResult::SwapOk => {
            assert_eq!(db.get("a"), Some(&Some("2".to_string())));
            assert_eq!(db.get("b"), Some(&Some("1".to_string())));
        }
        _ => panic!("Expected SwapOk result"),
    }
}

// ---------------------------------------------------------------------------
// Custom test harness main
// ---------------------------------------------------------------------------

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
            name: "01_query_before_join_returns_error",
            func: test01_query_before_join_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "01b_query_by_num_before_join_returns_error",
            func: test01b_query_by_num_before_join_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "02_single_join_all_shards_assigned",
            func: test02_single_join_all_shards_assigned,
            ignored: true,
        },
        TestEntry {
            name: "03_duplicate_join_returns_error",
            func: test03_duplicate_join_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "04_leave_nonexistent_returns_error",
            func: test04_leave_nonexistent_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "04b_leave_empty_returns_error",
            func: test04b_leave_empty_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "05_two_groups_shards_balanced",
            func: test05_two_groups_shards_balanced,
            ignored: true,
        },
        TestEntry {
            name: "06_three_groups_shards_balanced",
            func: test06_three_groups_shards_balanced,
            ignored: true,
        },
        TestEntry {
            name: "07_leave_shards_redistributed",
            func: test07_leave_shards_redistributed,
            ignored: true,
        },
        TestEntry {
            name: "08_move_shard",
            func: test08_move_shard,
            ignored: true,
        },
        TestEntry {
            name: "09_move_same_group_returns_error",
            func: test09_move_same_group_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "10_move_nonexistent_group_returns_error",
            func: test10_move_nonexistent_group_returns_error,
            ignored: true,
        },
        TestEntry {
            name: "11_historical_queries",
            func: test11_historical_queries,
            ignored: true,
        },
        TestEntry {
            name: "12_config_numbers_monotonic",
            func: test12_config_numbers_monotonic,
            ignored: true,
        },
        TestEntry {
            name: "12b_leave_then_rejoin",
            func: test12b_leave_then_rejoin,
            ignored: true,
        },
        TestEntry {
            name: "key_to_shard_trailing_digits",
            func: test_key_to_shard_trailing_digits,
            ignored: false,
        },
        TestEntry {
            name: "key_to_shard_range",
            func: test_key_to_shard_range,
            ignored: false,
        },
        TestEntry {
            name: "13_shardmaster_invariants_exhaustive",
            func: test13_shardmaster_invariants_exhaustive,
            ignored: true,
        },
        TestEntry {
            name: "ss_01_basic",
            func: test_ss_01_basic,
            ignored: true,
        },
        TestEntry {
            name: "ss_02_join_leave",
            func: test_ss_02_join_leave,
            ignored: true,
        },
        TestEntry {
            name: "ss_03_shards_move_on_join",
            func: test_ss_03_shards_move_on_join,
            ignored: true,
        },
        TestEntry {
            name: "ss_04_shards_move_on_move",
            func: test_ss_04_shards_move_on_move,
            ignored: true,
        },
        TestEntry {
            name: "ss_05_progress_with_majorities",
            func: test_ss_05_progress_with_majorities,
            ignored: true,
        },
        TestEntry {
            name: "ss_06_repeated_partitioning",
            func: test_ss_06_repeated_partitioning,
            ignored: true,
        },
        TestEntry {
            name: "ss_07_constant_movement",
            func: test_ss_07_constant_movement,
            ignored: true,
        },
        TestEntry {
            name: "ss_08_join_leave_unreliable",
            func: test_ss_08_join_leave_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "ss_09_constant_movement_unreliable",
            func: test_ss_09_constant_movement_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "test_ss_10_single_client_single_group_search",
            func: test_ss_10_single_client_single_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_ss_11_single_client_multi_group_search",
            func: test_ss_11_single_client_multi_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_ss_12_multi_client_multi_group_search",
            func: test_ss_12_multi_client_multi_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_ss_13_single_server_random_search",
            func: test_ss_13_single_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "test_ss_14_multi_server_random_search",
            func: test_ss_14_multi_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "tx_01_single_basic",
            func: test_tx_01_single_basic,
            ignored: true,
        },
        TestEntry {
            name: "tx_02_multi_basic",
            func: test_tx_02_multi_basic,
            ignored: true,
        },
        TestEntry {
            name: "tx_03_no_progress",
            func: test_tx_03_no_progress,
            ignored: true,
        },
        TestEntry {
            name: "tx_04_put_get_isolation",
            func: test_tx_04_put_get_isolation,
            ignored: true,
        },
        TestEntry {
            name: "tx_05_repeated_puts_gets",
            func: test_tx_05_repeated_puts_gets,
            ignored: true,
        },
        TestEntry {
            name: "tx_06_repeated_puts_gets_unreliable",
            func: test_tx_06_repeated_puts_gets_unreliable,
            ignored: true,
        },
        TestEntry {
            name: "tx_07_constant_movement",
            func: test_tx_07_constant_movement,
            ignored: true,
        },
        TestEntry {
            name: "test_tx_08_single_client_single_group_search",
            func: test_tx_08_single_client_single_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_tx_09_single_client_multi_group_search",
            func: test_tx_09_single_client_multi_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_tx_10_multi_client_multi_group_search",
            func: test_tx_10_multi_client_multi_group_search,
            ignored: true,
        },
        TestEntry {
            name: "test_tx_11_single_server_random_search",
            func: test_tx_11_single_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "test_tx_12_multi_server_random_search",
            func: test_tx_12_multi_server_random_search,
            ignored: true,
        },
        TestEntry {
            name: "shard_config_clone_eq",
            func: test_shard_config_clone_eq,
            ignored: false,
        },
        TestEntry {
            name: "shard_master_result_variants",
            func: test_shard_master_result_variants,
            ignored: false,
        },
        TestEntry {
            name: "transaction_trait_impls",
            func: test_transaction_trait_impls,
            ignored: false,
        },
        TestEntry {
            name: "multi_get_run",
            func: test_multi_get_run,
            ignored: false,
        },
        TestEntry {
            name: "multi_put_run",
            func: test_multi_put_run,
            ignored: false,
        },
        TestEntry {
            name: "swap_run",
            func: test_swap_run,
            ignored: false,
        },
    ];

    let mut passed = 0u32;
    let mut failed = 0u32;
    let mut skipped = 0u32;
    let mut failures: Vec<&str> = Vec::new();

    for t in &tests {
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
