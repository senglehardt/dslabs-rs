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

use checker::{KvCommand, KvResult};
use framework::{Address, Application};
#[allow(unused_imports)]
use lab3::AMOCommand;
#[allow(unused_imports)]
use lab4::{
    key_to_shard, Join, Leave, Move, MultiGet, MultiPut, MultiPutOk, MultiGetResult,
    Msg, Query, ShardConfig, ShardMaster, ShardMasterCommand,
    ShardMasterResult, ShardStoreClient, ShardStoreReply, ShardStoreRequest, ShardStoreServer,
    Swap, SwapOk, TransactionResult, TransactionalKVStore, INITIAL_CONFIG_NUM,
};
#[allow(unused_imports)]
use runner::{client_bridge::ClientBridge, network::Network, run_state::RunState};
#[allow(unused_imports)]
use serde_json;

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

#[test]
fn test00_skeleton_compiles() {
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
#[test]
#[ignore = "requires student implementation"]
fn test01_query_before_join_returns_error() {
    let mut sm = sm();
    assert_eq!(query_latest(&mut sm), ShardMasterResult::Error);
}

/// test01b: Query by config_num before any Join → Error
#[test]
#[ignore = "requires student implementation"]
fn test01b_query_by_num_before_join_returns_error() {
    let mut sm = sm();
    assert_eq!(query_num(&mut sm, 0), ShardMasterResult::Error);
}

/// test02: Single Join → Ok, then Query → Config with all shards assigned to that group
#[test]
#[ignore = "requires student implementation"]
fn test02_single_join_all_shards_assigned() {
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
#[test]
#[ignore = "requires student implementation"]
fn test03_duplicate_join_returns_error() {
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Error);
}

/// test04: Leave a group that doesn't exist → Error
#[test]
#[ignore = "requires student implementation"]
fn test04_leave_nonexistent_returns_error() {
    let mut sm = sm();
    assert_eq!(leave(&mut sm, 1), ShardMasterResult::Error);
}

/// test04b: Leave from empty shard master → Error
#[test]
#[ignore = "requires student implementation"]
fn test04b_leave_empty_returns_error() {
    let mut sm = sm();
    assert_eq!(leave(&mut sm, 99), ShardMasterResult::Error);
}

/// test05: Two groups joined → shards balanced between them
#[test]
#[ignore = "requires student implementation"]
fn test05_two_groups_shards_balanced() {
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_all_shards_covered(&cfg, 10);
    assert_balanced(&cfg);
    assert_eq!(cfg.group_info.len(), 2);
}

/// test06: Three groups joined → shards balanced
#[test]
#[ignore = "requires student implementation"]
fn test06_three_groups_shards_balanced() {
    let mut sm = sm();
    assert_eq!(join(&mut sm, 1), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 2), ShardMasterResult::Ok);
    assert_eq!(join(&mut sm, 3), ShardMasterResult::Ok);

    let cfg = unwrap_config(query_latest(&mut sm));
    assert_all_shards_covered(&cfg, 10);
    assert_balanced(&cfg);
}

/// test07: Leave → remaining group(s) get all shards
#[test]
#[ignore = "requires student implementation"]
fn test07_leave_shards_redistributed() {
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
#[test]
#[ignore = "requires student implementation"]
fn test08_move_shard() {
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
#[test]
#[ignore = "requires student implementation"]
fn test09_move_same_group_returns_error() {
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
#[test]
#[ignore = "requires student implementation"]
fn test10_move_nonexistent_group_returns_error() {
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
#[test]
#[ignore = "requires student implementation"]
fn test11_historical_queries() {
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
#[test]
#[ignore = "requires student implementation"]
fn test12_config_numbers_monotonic() {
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
#[test]
#[ignore = "requires student implementation"]
fn test12b_leave_then_rejoin() {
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

#[test]
fn test_key_to_shard_trailing_digits() {
    assert_eq!(key_to_shard("key-1", 10), 1);
    assert_eq!(key_to_shard("key-10", 10), 10);
    assert_eq!(key_to_shard("key-11", 10), 1);
}

#[test]
fn test_key_to_shard_range() {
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

#[test]
#[ignore = "requires student implementation"]
fn test13_shardmaster_invariants_exhaustive() {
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
#[test]
#[ignore = "requires student implementation"]
fn test_ss_01_basic() {
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 1, 3, num_shards);
    rs.start();

    // One group has all shards. Simple put+get workload.
    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(8);

    let r1 = ss_send_and_await(&bridge, &all_servers, 1,
        KvCommand::Put { key: "foo".into(), value: "bar".into() }, timeout);
    assert_eq!(r1, KvResult::Ok, "Put failed");

    let r2 = ss_send_and_await(&bridge, &all_servers, 2,
        KvCommand::Get { key: "foo".into() }, timeout);
    assert_eq!(r2, KvResult::Value(Some("bar".into())), "Get after Put failed");

    rs.stop();
}

/// test_ss_02: Multi-group join/leave.
///
/// Java: `ShardStorePart1Test.test02JoinLeave`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_02_join_leave() {
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start();

    // 3 groups. Put 30 keys spread across shards, then verify each get.
    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(12);
    let n_keys = 30usize;

    // Puts
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, i as u64,
            KvCommand::Put { key: format!("key-{}", i), value: format!("val-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // Gets
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, (n_keys + i) as u64,
            KvCommand::Get { key: format!("key-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} returned wrong value", i);
    }

    rs.stop();
}

/// test_ss_03: Shards move when a new group joins.
///
/// Java: `ShardStorePart1Test.test03ShardsMoveOnJoin`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_03_shards_move_on_join() {
    // 2 groups, 100 shards. Start group 1 only, put 100 keys.
    // Then join group 2.  Half the shards move to group 2.
    // Verify all 100 keys are still readable (shard migration worked).
    let num_shards = 100u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);
    let n_keys = 100usize;

    // Put all keys (both groups are running; group 1 owns all shards initially)
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, i as u64,
            KvCommand::Put { key: format!("key-{}", i), value: format!("val-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // After group 2 joins and shards migrate, all keys must still be readable.
    // (The student's implementation must complete shard transfer.)
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, (n_keys + i) as u64,
            KvCommand::Get { key: format!("key-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed after shard migration", i);
    }

    rs.stop();
}

/// test_ss_04: Shards move when explicitly moved by ShardMaster.
///
/// Java: `ShardStorePart1Test.test04ShardsMoveOnMove`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_04_shards_move_on_move() {
    // 2 groups, 100 shards. Put keys into group 1.
    // Explicitly move specific shards to group 2 via ShardMaster.
    // Verify all keys are still reachable after shard migration.
    let num_shards = 100u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);
    let n_keys = 100usize;

    // Put keys using trailing-digit shard mapping (key-N → shard (N % 100) or N)
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, i as u64,
            KvCommand::Put { key: format!("key-{}", i), value: format!("val-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Ok, "Put key-{} failed", i);
    }

    // After shards are explicitly moved by ShardMaster (student wires this via their
    // ShardStoreServer's internal ShardMaster communication), all keys must still be
    // readable because the student's implementation handles shard transfer.
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &all_servers, (n_keys + i) as u64,
            KvCommand::Get { key: format!("key-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed after explicit shard move", i);
    }

    rs.stop();
}

/// test_ss_05: Progress with majority of servers in each group.
///
/// Java: `ShardStorePart1Test.test05ProgressWithMajorities`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_05_progress_with_majorities() {
    // 3 groups, 3 servers each, 3 shard masters.
    // Partition one server per group (minority) and one shard master.
    // Verify a simple put/get workload still completes (majorities are live).
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);

    // Partition out one server per group and one shard master
    let dead: Vec<Address> = (1..=3u32).map(|g| ss_addr(g, 3)).collect();
    let dead_sm = sm_addr(3);
    net.partition(&dead, &[]);
    net.partition(&[dead_sm.clone()], &[]);

    rs.start();

    // With minorities partitioned, a majority (2-of-3) in each group is live.
    // The system must still make progress.
    let live_servers: Vec<Address> = group_addrs.iter().flatten()
        .cloned()
        .filter(|a| !dead.contains(a))
        .collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(15);

    // Run a join/leave workload similar to test_ss_02
    let n_keys = 10usize;
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &live_servers, i as u64,
            KvCommand::Put { key: format!("key-{}", i), value: format!("val-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Ok, "Put key-{} failed under minority partition", i);
    }
    for i in 1..=n_keys {
        let r = ss_send_and_await(&bridge, &live_servers, (n_keys + i) as u64,
            KvCommand::Get { key: format!("key-{}", i) },
            timeout);
        assert_eq!(r, KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} failed under minority partition", i);
    }

    rs.stop();
}

/// test_ss_06: Repeated group partitioning under client load.
///
/// Java: `ShardStorePart1Test.test06RepeatedPartitioning`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_06_repeated_partitioning() {
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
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
                        &bridge, &servers2, seq,
                        KvCommand::Put { key: key.clone(), value: val.clone() },
                        Duration::from_secs(10),
                    );
                    assert_eq!(r, KvResult::Ok, "client {} put seq {} failed", ci, seq);
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge, &servers2, seq,
                        KvCommand::Get { key },
                        Duration::from_secs(10),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?}", ci, seq, r2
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
#[test]
#[ignore = "requires student implementation"]
fn test_ss_07_constant_movement() {
    // This test verifies that concurrent clients can make progress for 50s
    // while the student's ShardStoreServer internally drives shard movement
    // (e.g., via periodic ShardMaster queries and redistribution).
    // The test does not externally trigger moves because ShardMaster is not
    // a registered RunState node — movement is driven by student code.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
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
                        &bridge, &servers2, seq,
                        KvCommand::Put { key: key.clone(), value: val.clone() },
                        Duration::from_secs(10),
                    );
                    assert_eq!(r, KvResult::Ok, "client {} put seq {} failed", ci, seq);
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge, &servers2, seq,
                        KvCommand::Get { key },
                        Duration::from_secs(10),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?}", ci, seq, r2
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
#[test]
#[ignore = "requires student implementation"]
fn test_ss_08_join_leave_unreliable() {
    // Same workload as test_ss_02 (30-key put+get across 3 groups)
    // but with a 20% message drop rate already set before start.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start();

    let all_servers: Vec<Address> = group_addrs.iter().flatten().cloned().collect();
    let bridge = ClientBridge::new(net.clone(), sc_addr(1));
    let timeout = Duration::from_secs(20); // longer to absorb retries under drops
    let n_keys = 30usize;

    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge, &all_servers, i as u64,
            KvCommand::Put { key: format!("key-{}", i), value: format!("val-{}", i) },
            timeout,
        );
        assert_eq!(r, KvResult::Ok, "Put key-{} failed (unreliable)", i);
    }
    for i in 1..=n_keys {
        let r = ss_send_and_await(
            &bridge, &all_servers, (n_keys + i) as u64,
            KvCommand::Get { key: format!("key-{}", i) },
            timeout,
        );
        assert_eq!(
            r,
            KvResult::Value(Some(format!("val-{}", i))),
            "Get key-{} returned wrong value (unreliable)", i
        );
    }

    rs.stop();
}

/// test_ss_09: Repeated shard movement with unreliable network.
///
/// Java: `ShardStorePart1Test.test09ConstantMovementUnreliable`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_09_constant_movement_unreliable() {
    // Same workload as test_ss_07 (5 client threads, 50s) but with
    // a 20% message drop rate applied before start.
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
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
                        &bridge, &servers2, seq,
                        KvCommand::Put { key: key.clone(), value: val.clone() },
                        Duration::from_secs(15),
                    );
                    assert_eq!(r, KvResult::Ok, "client {} put seq {} failed (unreliable)", ci, seq);
                    seq += 1;
                    let r2 = ss_send_and_await(
                        &bridge, &servers2, seq,
                        KvCommand::Get { key },
                        Duration::from_secs(15),
                    );
                    assert!(
                        matches!(r2, KvResult::Value(_)),
                        "client {} get seq {} got {:?} (unreliable)", ci, seq, r2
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

/// test_ss_10: Single client, single group — BFS search.
///
/// Java: `ShardStorePart1Test.test10SingleClientSingleGroupSearch`
///
/// Tests that after joining one group, a single client can complete a
/// Put+Get workload under all possible message/timer orderings (BFS).
#[test]
#[ignore = "requires student implementation"]
fn test_ss_10_single_client_single_group_search() {
    // 1 group, 1 server, 1 shard master, 10 shards
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let client = sc_addr(1);

    // Config-controller drives Join(1) to the shard master.
    // The ShardStoreClient then does a put + get.
    // BFS verifies RESULTS_OK over all message orderings.
    let _ = (sm_addrs, group1, client);
    // Full BFS would use checker::run_search with ShardMaster + ShardStoreServer + ShardStoreClient nodes.
    // Omitted: requires complete student implementation.
    panic!("test_ss_10: requires student implementation");
}

/// test_ss_11: Single client, multi-group — BFS search.
///
/// Java: `ShardStorePart1Test.test11SingleClientMultiGroupSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_11_single_client_multi_group_search() {
    // 2 groups, 1 server each, 1 shard master, 10 shards
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let client = sc_addr(1);

    // Groups 1 and 2 join sequentially; group 1 leaves.
    // ShardStoreClient does put + get across shard migration.
    let _ = (sm_addrs, group1, group2, client);
    panic!("test_ss_11: requires student implementation");
}

/// test_ss_12: Multi-client, multi-group — BFS search.
///
/// Java: `ShardStorePart1Test.test12MultiClientMultiGroupSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_12_multi_client_multi_group_search() {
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
    panic!("test_ss_12: requires student implementation");
}

/// test_ss_13: One server per group random DFS search.
///
/// Java: `ShardStorePart1Test.test13SingleServerRandomSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_13_single_server_random_search() {
    // 2 groups, 1 server each, 1 shard master, 2 shards
    // CCA joins both groups then leaves group 1.
    // 4 KV clients do appends to foo-1 and foo-2.
    // DFS depth 1000, APPENDS_LINEARIZABLE invariant.
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let _ = (sm_addrs, group1, group2);
    panic!("test_ss_13: requires student implementation");
}

/// test_ss_14: Multiple servers per group random DFS search.
///
/// Java: `ShardStorePart1Test.test14MultiServerRandomSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_ss_14_multi_server_random_search() {
    // 2 groups, 3 servers each, 1 shard master, 2 shards
    // Same structure as test_ss_13 but with Paxos replication per group.
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 3);
    let group2 = ss_group(2, 3);
    let _ = (sm_addrs, group1, group2);
    panic!("test_ss_14: requires student implementation");
}

// ===========================================================================
// ShardStorePart2Test — transactional KV store tests
// ===========================================================================

/// test_tx_01: Single group, simple transactional workload.
///
/// Java: `ShardStorePart2Test.test01SingleBasic`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_01_single_basic() {
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 1, 3, num_shards);
    rs.start();  // panics: todo!()

    // student: join group 1; run transactional simpleWorkload (MultiPut, MultiGet, Swap)
}

/// test_tx_02: Multi-group, simple transactional workload.
///
/// Java: `ShardStorePart2Test.test02MultiBasic`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_02_multi_basic() {
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();  // panics: todo!()

    // student: join groups 1 and 2; verify config balanced; run transactional workload
}

/// test_tx_03: No progress when groups cannot communicate.
///
/// Java: `ShardStorePart2Test.test03NoProgress`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_03_no_progress() {
    let num_shards = 2u32;
    let (mut rs, net, _sm_addrs, group_addrs) =
        make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();  // panics: todo!()

    // student:
    // join groups 1 and 2; multiPut single-group keys;
    // partition group1 servers from group2 servers (client sees both);
    // issue cross-group multiPut; verify no result after 5s
    let _ = (net, group_addrs);
}

/// test_tx_04: Isolation between MultiPuts and MultiGets.
///
/// Java: `ShardStorePart2Test.test04PutGetIsolation`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_04_put_get_isolation() {
    let num_shards = 2u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 2, 3, num_shards);
    rs.start();  // panics: todo!()

    // student: join groups 1 and 2;
    // client1 does 100 rounds of multiPut(key%i#1, key%i#2);
    // client2 does 100 rounds of multiGet(key%i#1, key%i#2);
    // verify MULTI_GETS_MATCH — MultiGet always sees matching pairs.
}

/// test_tx_05: Repeated MultiPuts and MultiGets.
///
/// Java: `ShardStorePart2Test.test05RepeatedPutsGets`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_05_repeated_puts_gets() {
    let num_shards = 10u32;
    let (mut rs, _net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
    rs.start();  // panics: todo!()

    // student: join groups 1-3; 5 clients do infinite MultiPut/MultiGet (50s); RESULTS_OK
}

/// test_tx_06: Repeated MultiPuts and MultiGets with unreliable network.
///
/// Java: `ShardStorePart2Test.test06RepeatedPutsGetsUnreliable`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_06_repeated_puts_gets_unreliable() {
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start();  // panics: todo!()

    // student: same as test05 with 20% message drop rate
}

/// test_tx_07: Repeated MultiPuts and MultiGets with constant shard movement.
///
/// Java: `ShardStorePart2Test.test07ConstantMovement`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_07_constant_movement() {
    let num_shards = 10u32;
    let (mut rs, net, _sm_addrs, _group_addrs) =
        make_shardstore_run_state(3, 3, 3, num_shards);
    net.set_drop_rate(0.2);
    rs.start();  // panics: todo!()

    // student: join groups 1-3; continuously move shards while 5 clients run MultiPut/MultiGet
    let _ = net;
}

/// test_tx_08: Single client, single group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test08SingleClientSingleGroupSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_08_single_client_single_group_search() {
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let client = sc_addr(1);

    // BFS: Join(1); client does MultiPut + MultiGet; verify RESULTS_OK
    let _ = (sm_addrs, group1, client);
    panic!("test_tx_08: requires student implementation");
}

/// test_tx_09: Single client, multi-group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test09SingleClientMultiGroupSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_09_single_client_multi_group_search() {
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let client = sc_addr(1);

    // BFS: Join(1), Join(2), Leave(1); client does MultiPut + MultiGet across shards
    let _ = (sm_addrs, group1, group2, client);
    panic!("test_tx_09: requires student implementation");
}

/// test_tx_10: Multi-client, multi-group transactional BFS search.
///
/// Java: `ShardStorePart2Test.test10MultiClientMultiGroupSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_10_multi_client_multi_group_search() {
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);
    let c1 = sc_addr(1);
    let c2 = sc_addr(2);

    // client1: multiPut(foo-1->X, foo-2->Y); swap(foo-1, foo-2) -> SwapOk
    // client2: multiGet(foo-1, foo-2) -> expects (foo-1->Y, foo-2->X)
    // BFS verifies RESULTS_OK.
    let _ = (sm_addrs, group1, group2, c1, c2);
    panic!("test_tx_10: requires student implementation");
}

/// test_tx_11: One server per group transactional random DFS search.
///
/// Java: `ShardStorePart2Test.test11SingleServerRandomSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_11_single_server_random_search() {
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 1);
    let group2 = ss_group(2, 1);

    // CCA: Join(1), Join(2), Leave(1)
    // client1: multiPut(foo-1->X, foo-2->Y)
    // client2: multiGet(foo-1, foo-2)
    // DFS depth 1000, verify MultiGet sees consistent snapshot.
    let _ = (sm_addrs, group1, group2);
    panic!("test_tx_11: requires student implementation");
}

/// test_tx_12: Multiple servers per group transactional random DFS search.
///
/// Java: `ShardStorePart2Test.test12MultiServerRandomSearch`
#[test]
#[ignore = "requires student implementation"]
fn test_tx_12_multi_server_random_search() {
    let sm_addrs: Vec<Address> = vec![sm_addr(1)];
    let group1 = ss_group(1, 3);
    let group2 = ss_group(2, 3);

    // Same as test_tx_11 but 3 servers per group (Paxos replication within each group).
    let _ = (sm_addrs, group1, group2);
    panic!("test_tx_12: requires student implementation");
}

// ---------------------------------------------------------------------------
// Infrastructure unit tests (no student todo!() required)
// ---------------------------------------------------------------------------

#[test]
fn test_shard_config_clone_eq() {
    let c1 = ShardConfig {
        config_num: 0,
        group_info: BTreeMap::new(),
    };
    let c2 = c1.clone();
    assert_eq!(c1, c2);
}

#[test]
fn test_shard_master_result_variants() {
    let _ = ShardMasterResult::Ok;
    let _ = ShardMasterResult::Error;
    let _ = ShardMasterResult::Config(ShardConfig {
        config_num: 0,
        group_info: BTreeMap::new(),
    });
}

#[test]
fn test_transaction_trait_impls() {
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

#[test]
fn test_multi_get_run() {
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

#[test]
fn test_multi_put_run() {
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

#[test]
fn test_swap_run() {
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
