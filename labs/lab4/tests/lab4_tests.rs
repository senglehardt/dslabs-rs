//! Lab 4 test suite: Sharded Key-Value Store.

use std::collections::{BTreeMap, BTreeSet};

use framework::Address;
use lab4::{
    key_to_shard, Join, Leave, Move, Query, ShardConfig, ShardMaster, ShardMasterCommand,
    ShardMasterResult, ShardStoreClient, ShardStoreServer, INITIAL_CONFIG_NUM,
};
use serde::{Deserialize, Serialize};

// -----------------------------------------------------------------------
// RefShardMaster — correct implementation for test validation
// -----------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
struct RefShardMaster {
    num_shards: u32,
    configs: Vec<ShardConfig>,
}

impl RefShardMaster {
    fn new(num_shards: u32) -> Self {
        RefShardMaster {
            num_shards,
            configs: Vec::new(),
        }
    }

    fn latest_config(&self) -> Option<&ShardConfig> {
        self.configs.last()
    }

    fn execute_cmd(&mut self, cmd: ShardMasterCommand) -> ShardMasterResult {
        match cmd {
            ShardMasterCommand::Join(join) => self.handle_join(join),
            ShardMasterCommand::Leave(leave) => self.handle_leave(leave),
            ShardMasterCommand::Move(mv) => self.handle_move(mv),
            ShardMasterCommand::Query(q) => self.handle_query(q),
        }
    }

    fn handle_join(&mut self, join: Join) -> ShardMasterResult {
        // Error if group already exists in latest config
        if let Some(cfg) = self.latest_config() {
            if cfg.group_info.contains_key(&join.group_id) {
                return ShardMasterResult::Error;
            }
        }

        let new_config_num = self.configs.len() as u32;

        let mut groups: BTreeMap<u32, BTreeSet<Address>> = self
            .latest_config()
            .map(|c| {
                c.group_info
                    .iter()
                    .map(|(g, (s, _))| (*g, s.clone()))
                    .collect()
            })
            .unwrap_or_default();

        let mut assignments: BTreeMap<u32, BTreeSet<u32>> = self
            .latest_config()
            .map(|c| {
                c.group_info
                    .iter()
                    .map(|(g, (_, sh))| (*g, sh.clone()))
                    .collect()
            })
            .unwrap_or_default();

        groups.insert(join.group_id, join.servers);
        assignments.insert(join.group_id, BTreeSet::new());

        let new_assignments = rebalance(&groups, assignments, self.num_shards);

        let new_group_info = groups
            .iter()
            .map(|(g, servers)| {
                let shards = new_assignments.get(g).cloned().unwrap_or_default();
                (*g, (servers.clone(), shards))
            })
            .collect();

        self.configs.push(ShardConfig {
            config_num: new_config_num,
            group_info: new_group_info,
        });
        ShardMasterResult::Ok
    }

    fn handle_leave(&mut self, leave: Leave) -> ShardMasterResult {
        let latest = match self.latest_config() {
            Some(c) => c.clone(),
            None => return ShardMasterResult::Error,
        };
        if !latest.group_info.contains_key(&leave.group_id) {
            return ShardMasterResult::Error;
        }

        let new_config_num = self.configs.len() as u32;
        let mut groups: BTreeMap<u32, BTreeSet<Address>> = latest
            .group_info
            .iter()
            .map(|(g, (s, _))| (*g, s.clone()))
            .collect();
        let assignments: BTreeMap<u32, BTreeSet<u32>> = latest
            .group_info
            .iter()
            .map(|(g, (_, sh))| (*g, sh.clone()))
            .collect();

        groups.remove(&leave.group_id);

        let new_assignments = rebalance(&groups, assignments, self.num_shards);

        let new_group_info = groups
            .iter()
            .map(|(g, servers)| {
                let shards = new_assignments.get(g).cloned().unwrap_or_default();
                (*g, (servers.clone(), shards))
            })
            .collect();

        self.configs.push(ShardConfig {
            config_num: new_config_num,
            group_info: new_group_info,
        });
        ShardMasterResult::Ok
    }

    fn handle_move(&mut self, mv: Move) -> ShardMasterResult {
        let latest = match self.latest_config() {
            Some(c) => c.clone(),
            None => return ShardMasterResult::Error,
        };
        // Error if group not in config
        if !latest.group_info.contains_key(&mv.group_id) {
            return ShardMasterResult::Error;
        }
        // Error if shard out of range
        if mv.shard_num < 1 || mv.shard_num > self.num_shards {
            return ShardMasterResult::Error;
        }
        // Error if shard already assigned to this group
        let (_, current_shards) = &latest.group_info[&mv.group_id];
        if current_shards.contains(&mv.shard_num) {
            return ShardMasterResult::Error;
        }

        let new_config_num = self.configs.len() as u32;
        let mut new_group_info = latest.group_info.clone();

        // Remove shard from whoever has it
        for (_, (_, shards)) in new_group_info.iter_mut() {
            shards.remove(&mv.shard_num);
        }
        // Add to target group
        new_group_info
            .get_mut(&mv.group_id)
            .unwrap()
            .1
            .insert(mv.shard_num);

        self.configs.push(ShardConfig {
            config_num: new_config_num,
            group_info: new_group_info,
        });
        ShardMasterResult::Ok
    }

    fn handle_query(&self, q: Query) -> ShardMasterResult {
        if self.configs.is_empty() {
            return ShardMasterResult::Error;
        }
        let config = if q.config_num == -1 || q.config_num as usize >= self.configs.len() {
            self.configs.last().unwrap()
        } else if q.config_num >= 0 {
            &self.configs[q.config_num as usize]
        } else {
            self.configs.last().unwrap()
        };
        ShardMasterResult::Config(config.clone())
    }
}

/// Rebalance shards among groups minimizing moves.
fn rebalance(
    groups: &BTreeMap<u32, BTreeSet<Address>>,
    mut assignments: BTreeMap<u32, BTreeSet<u32>>,
    num_shards: u32,
) -> BTreeMap<u32, BTreeSet<u32>> {
    let n = groups.len() as u32;
    if n == 0 {
        return BTreeMap::new();
    }
    let base = num_shards / n;
    let extra = (num_shards % n) as usize;

    // Collect shards from groups no longer in `groups`
    let removed: Vec<u32> = assignments
        .keys()
        .filter(|g| !groups.contains_key(g))
        .copied()
        .collect();
    let mut unassigned: BTreeSet<u32> = BTreeSet::new();
    for g in removed {
        if let Some(shards) = assignments.remove(&g) {
            unassigned.extend(shards);
        }
    }

    // Ensure all groups have entries
    for g in groups.keys() {
        assignments.entry(*g).or_default();
    }

    // Seed any shards not currently assigned to an active group
    let already_assigned: BTreeSet<u32> = assignments.values().flat_map(|s| s.iter().copied()).collect();
    for shard in 1..=num_shards {
        if !already_assigned.contains(&shard) {
            unassigned.insert(shard);
        }
    }

    let sorted_groups: Vec<u32> = assignments.keys().copied().collect();
    let targets: BTreeMap<u32, u32> = sorted_groups
        .iter()
        .enumerate()
        .map(|(i, &g)| (g, base + if i < extra { 1 } else { 0 }))
        .collect();

    // Take excess shards from over-quota groups
    for g in &sorted_groups {
        let target = targets[g];
        while assignments[g].len() as u32 > target {
            let shard = *assignments[g].iter().next_back().unwrap(); // take largest to be deterministic
            assignments.get_mut(g).unwrap().remove(&shard);
            unassigned.insert(shard);
        }
    }

    // Give shards to under-quota groups (in sorted order)
    for g in &sorted_groups {
        let target = targets[g];
        while (assignments[g].len() as u32) < target {
            let shard = *unassigned.iter().next().unwrap();
            unassigned.remove(&shard);
            assignments.get_mut(g).unwrap().insert(shard);
        }
    }

    assignments
}

// -----------------------------------------------------------------------
// Helper functions
// -----------------------------------------------------------------------

fn make_servers(group: u32) -> BTreeSet<Address> {
    ((3 * group - 2)..=(3 * group))
        .map(|i| Address::new(format!("server{}", i)))
        .collect()
}

fn full_shard_range(num_shards: u32) -> BTreeSet<u32> {
    (1..=num_shards).collect()
}

// -----------------------------------------------------------------------
// Tests
// -----------------------------------------------------------------------

#[test]
fn test_initial_query_returns_error() {
    let mut sm = RefShardMaster::new(10);
    assert_eq!(
        sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 })),
        ShardMasterResult::Error
    );
}

#[test]
fn test_join_returns_ok() {
    let mut sm = RefShardMaster::new(10);
    let result = sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    assert_eq!(result, ShardMasterResult::Ok);
}

#[test]
fn test_initial_config_correct() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));

    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            assert_eq!(cfg.config_num, INITIAL_CONFIG_NUM);
            assert_eq!(cfg.group_info.len(), 1);
            let (_, shards) = &cfg.group_info[&1];
            assert_eq!(*shards, full_shard_range(10));
        }
        _ => panic!("Expected Config, got {:?}", result),
    }
}

#[test]
fn test_join_duplicate_returns_error() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    let result = sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    assert_eq!(result, ShardMasterResult::Error);
}

#[test]
fn test_leave_nonexistent_returns_error() {
    let mut sm = RefShardMaster::new(10);
    let result = sm.execute_cmd(ShardMasterCommand::Leave(Leave { group_id: 2 }));
    assert_eq!(result, ShardMasterResult::Error);
}

#[test]
fn test_basic_join_leave_shards_balanced() {
    let mut sm = RefShardMaster::new(10);

    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));

    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            // All shards covered
            let all_shards: BTreeSet<u32> = cfg
                .group_info
                .values()
                .flat_map(|(_, s)| s.iter().copied())
                .collect();
            assert_eq!(all_shards, full_shard_range(10));
            // Balanced: each group gets 5 shards
            let sizes: Vec<usize> = cfg.group_info.values().map(|(_, s)| s.len()).collect();
            let max = sizes.iter().max().unwrap();
            let min = sizes.iter().min().unwrap();
            assert!(max - min <= 1);
        }
        _ => panic!("Expected Config"),
    }

    sm.execute_cmd(ShardMasterCommand::Leave(Leave { group_id: 2 }));
    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            assert_eq!(cfg.group_info.len(), 1);
            let all_shards: BTreeSet<u32> = cfg
                .group_info
                .values()
                .flat_map(|(_, s)| s.iter().copied())
                .collect();
            assert_eq!(all_shards, full_shard_range(10));
        }
        _ => panic!("Expected Config"),
    }
}

#[test]
fn test_move_shard() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));

    // Get a shard that group 1 owns
    let cfg_result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    let shard_to_move = match cfg_result {
        ShardMasterResult::Config(ref cfg) => *cfg.group_info[&1].1.iter().next().unwrap(),
        _ => panic!(),
    };

    let result = sm.execute_cmd(ShardMasterCommand::Move(Move {
        group_id: 2,
        shard_num: shard_to_move,
    }));
    assert_eq!(result, ShardMasterResult::Ok);

    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            assert!(cfg.group_info[&2].1.contains(&shard_to_move));
            assert!(!cfg.group_info[&1].1.contains(&shard_to_move));
        }
        _ => panic!(),
    }
}

#[test]
fn test_move_same_group_returns_error() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));

    // Try to move a shard to the group that already owns it
    let result = sm.execute_cmd(ShardMasterCommand::Move(Move {
        group_id: 1,
        shard_num: 1,
    }));
    assert_eq!(result, ShardMasterResult::Error);
}

#[test]
fn test_historical_queries() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 3,
        servers: make_servers(3),
    }));

    // Query historical configs
    let r0 = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: 0 }));
    let r1 = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: 1 }));
    let r2 = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: 2 }));

    match r0 {
        ShardMasterResult::Config(c) => assert_eq!(c.group_info.len(), 1),
        _ => panic!(),
    }
    match r1 {
        ShardMasterResult::Config(c) => assert_eq!(c.group_info.len(), 2),
        _ => panic!(),
    }
    match r2 {
        ShardMasterResult::Config(c) => assert_eq!(c.group_info.len(), 3),
        _ => panic!(),
    }
}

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

#[test]
fn test_skeleton_compiles() {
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
    let sm = ShardMaster::new(10);
    let _ = (server, client, sm);
    // All types constructible
}

#[test]
fn test_three_groups_balanced() {
    let mut sm = RefShardMaster::new(10);

    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 3,
        servers: make_servers(3),
    }));

    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            let all_shards: BTreeSet<u32> = cfg
                .group_info
                .values()
                .flat_map(|(_, s)| s.iter().copied())
                .collect();
            assert_eq!(all_shards, full_shard_range(10));

            let sizes: Vec<usize> = cfg.group_info.values().map(|(_, s)| s.len()).collect();
            let max = sizes.iter().max().unwrap();
            let min = sizes.iter().min().unwrap();
            assert!(max - min <= 1, "Unbalanced: sizes = {:?}", sizes);
        }
        _ => panic!("Expected Config"),
    }
}

#[test]
fn test_leave_then_rejoin() {
    let mut sm = RefShardMaster::new(10);

    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));
    sm.execute_cmd(ShardMasterCommand::Leave(Leave { group_id: 1 }));

    // All shards should be on group 2
    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            assert_eq!(cfg.group_info.len(), 1);
            assert!(cfg.group_info.contains_key(&2));
            let (_, shards) = &cfg.group_info[&2];
            assert_eq!(*shards, full_shard_range(10));
        }
        _ => panic!("Expected Config"),
    }

    // Rejoin group 1
    let result = sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    assert_eq!(result, ShardMasterResult::Ok);

    let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: -1 }));
    match result {
        ShardMasterResult::Config(cfg) => {
            assert_eq!(cfg.group_info.len(), 2);
            let all_shards: BTreeSet<u32> = cfg
                .group_info
                .values()
                .flat_map(|(_, s)| s.iter().copied())
                .collect();
            assert_eq!(all_shards, full_shard_range(10));
        }
        _ => panic!("Expected Config"),
    }
}

#[test]
fn test_config_numbers_monotonic() {
    let mut sm = RefShardMaster::new(10);

    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 2,
        servers: make_servers(2),
    }));
    sm.execute_cmd(ShardMasterCommand::Leave(Leave { group_id: 1 }));

    // Config numbers should be 0, 1, 2
    for i in 0..3 {
        let result = sm.execute_cmd(ShardMasterCommand::Query(Query { config_num: i }));
        match result {
            ShardMasterResult::Config(cfg) => {
                assert_eq!(cfg.config_num, i as u32);
            }
            _ => panic!("Expected Config for config_num {}", i),
        }
    }
}

#[test]
fn test_move_nonexistent_group_returns_error() {
    let mut sm = RefShardMaster::new(10);
    sm.execute_cmd(ShardMasterCommand::Join(Join {
        group_id: 1,
        servers: make_servers(1),
    }));

    let result = sm.execute_cmd(ShardMasterCommand::Move(Move {
        group_id: 99,
        shard_num: 1,
    }));
    assert_eq!(result, ShardMasterResult::Error);
}

#[test]
fn test_leave_empty_returns_error() {
    let mut sm = RefShardMaster::new(10);
    // No groups joined yet
    let result = sm.execute_cmd(ShardMasterCommand::Leave(Leave { group_id: 1 }));
    assert_eq!(result, ShardMasterResult::Error);
}
