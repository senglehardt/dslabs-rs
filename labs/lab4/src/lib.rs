//! Lab 4: Sharded Key-Value Store.
//!
//! Students implement `ShardMaster`, `ShardStoreServer`, and `ShardStoreClient`
//! by filling in the `todo!()` stubs.

#[allow(unused_imports)]
use lab3::{AMOApplication, AMOCommand, AMOResult, KVStore};
use std::collections::{BTreeMap, BTreeSet};

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Message, Node, Out, Timer};
// (lab3 imports above with allow(unused_imports))
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// ShardMaster — shard configuration manager
// ---------------------------------------------------------------------------

/// The first configuration number.
pub const INITIAL_CONFIG_NUM: u32 = 0;

/// Describes one configuration: maps group_id -> (servers, shards owned).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardConfig {
    pub config_num: u32,
    pub group_info: BTreeMap<u32, (BTreeSet<Address>, BTreeSet<u32>)>,
}

/// Join command: add a replica group to the system.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Join {
    pub group_id: u32,
    pub servers: BTreeSet<Address>,
}

/// Leave command: remove a replica group from the system.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Leave {
    pub group_id: u32,
}

/// Move command: move a specific shard to a specific group.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Move {
    pub group_id: u32,
    pub shard_num: u32,
}

/// Query command: get a configuration by number (-1 = latest).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Query {
    pub config_num: i64,
}

/// Unified command enum for ShardMaster.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ShardMasterCommand {
    Join(Join),
    Leave(Leave),
    Move(Move),
    Query(Query),
}

impl framework::Command for ShardMasterCommand {}

/// Results from ShardMaster operations.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ShardMasterResult {
    Ok,
    Error,
    Config(ShardConfig),
}

impl framework::Result for ShardMasterResult {}

/// ShardMaster manages shard configurations. Students implement execute().
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardMaster {
    pub num_shards: u32,
    // TODO: students add fields here (e.g., Vec<ShardConfig>)
}

impl ShardMaster {
    pub fn new(num_shards: u32) -> Self {
        ShardMaster { num_shards }
    }
}

impl framework::Application for ShardMaster {
    type Command = ShardMasterCommand;
    type Result = ShardMasterResult;

    fn execute(&mut self, _cmd: ShardMasterCommand) -> ShardMasterResult {
        todo!()
    }
}

// ---------------------------------------------------------------------------
// Utility — key-to-shard mapping
// ---------------------------------------------------------------------------

/// Returns the shard number for a key (1-indexed, in range 1..=num_shards).
///
/// Keys ending in digits use those digits mod num_shards.
/// Other keys use a hash of the key mod num_shards.
pub fn key_to_shard(key: &str, num_shards: u32) -> u32 {
    // Parse trailing digits from end of key.
    let trailing: String = key
        .chars()
        .rev()
        .take_while(|c| c.is_ascii_digit())
        .collect::<String>()
        .chars()
        .rev()
        .collect();

    let hash: i64 = if !trailing.is_empty() {
        trailing.parse::<i64>().unwrap_or(0)
    } else {
        // Java String.hashCode() compatible: sum(s[i] * 31^(n-1-i)) with i32 overflow
        let mut h: i32 = 0;
        for c in key.chars() {
            h = h.wrapping_mul(31).wrapping_add(c as i32);
        }
        h as i64
    };

    let n = num_shards as i64;
    let mut m = hash % n;
    if m <= 0 {
        m += n;
    }
    m as u32
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// Client → server request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardStoreRequest {
    pub command: AMOCommand,
}
impl Message for ShardStoreRequest {}

/// Server → client reply.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ShardStoreReply {
    pub result: AMOResult,
}
impl Message for ShardStoreReply {}

/// All messages (students add more variants for shard transfer, reconfiguration, etc.)
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Msg {
    ShardStoreRequest(ShardStoreRequest),
    ShardStoreReply(ShardStoreReply),
    // TODO: students add variants for reconfiguration, shard transfer, etc.
}
impl Message for Msg {}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// How often clients retry (ms).
pub const CLIENT_RETRY_MS: u64 = 100;
/// How often servers query the shard master for new configs (ms).
pub const QUERY_RETRY_MS: u64 = 100;

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

/// Retry timer for clients.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientTimer;

/// Timer for periodic shard master queries.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct QueryTimer;

/// All timers (students add more).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimerMsg {
    ClientTimer(ClientTimer),
    QueryTimer(QueryTimer),
    // TODO: students add more
}
impl Timer for TimerMsg {}

// ---------------------------------------------------------------------------
// ShardStoreServer — student stub
// ---------------------------------------------------------------------------

/// Sharded KV server. Uses Paxos internally (one sub-PaxosServer per replica group).
/// Students implement all handler methods.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShardStoreServer {
    pub address: Address,
    pub shard_masters: Vec<Address>,
    pub num_shards: u32,
    pub group: Vec<Address>,
    pub group_id: u32,
    /// Embedded Paxos sub-node for replicated state machine.
    pub paxos_server: lab3::PaxosServer,
    // TODO: students add fields
}

impl ShardStoreServer {
    pub fn new(
        address: Address,
        shard_masters: Vec<Address>,
        num_shards: u32,
        group: Vec<Address>,
        group_id: u32,
    ) -> Self {
        let paxos_address = address.sub_address("paxos");
        ShardStoreServer {
            address,
            shard_masters,
            num_shards,
            group: group.clone(),
            group_id,
            paxos_server: lab3::PaxosServer::new(paxos_address, group),
        }
    }
}

impl Node for ShardStoreServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        // Sub-node: forward messages to embedded PaxosServer via send_local
        out.send_local(self.paxos_server.address.clone(), ());
        todo!()
    }

    fn handle(&mut self, _msg: Msg, _from: Address, _out: &mut Out<Self>) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        todo!()
    }
}

// ---------------------------------------------------------------------------
// ShardStoreClient — student stub
// ---------------------------------------------------------------------------

/// Sharded KV client.
/// Students implement all handler and client methods.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ShardStoreClient {
    pub address: Address,
    pub shard_masters: Vec<Address>,
    pub num_shards: u32,
    pub result: Option<KvResult>,
    // TODO: students add fields
}

impl ShardStoreClient {
    pub fn new(address: Address, shard_masters: Vec<Address>, num_shards: u32) -> Self {
        ShardStoreClient {
            address,
            shard_masters,
            num_shards,
            result: None,
        }
    }
}

impl Node for ShardStoreClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        todo!()
    }

    fn handle(&mut self, _msg: Msg, _from: Address, _out: &mut Out<Self>) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        todo!()
    }
}

impl Client for ShardStoreClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, _cmd: KvCommand, _out: &mut Out<Self>) {
        todo!()
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone()
    }
}

// ---------------------------------------------------------------------------
// TransactionalKVStore — Part 3 of the lab
// ---------------------------------------------------------------------------

/// Multi-key transaction: reads and writes are known a priori.
pub trait Transaction {
    fn read_set(&self) -> BTreeSet<String>;
    fn write_set(&self) -> BTreeSet<String>;
    fn key_set(&self) -> BTreeSet<String> {
        self.read_set().union(&self.write_set()).cloned().collect()
    }
    fn run(&self, db: &mut BTreeMap<String, Option<String>>) -> TransactionResult;
    fn read_only(&self) -> bool {
        self.write_set().is_empty()
    }
}

/// A multi-key get transaction.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MultiGet {
    pub keys: BTreeSet<String>,
}

/// A multi-key put transaction.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MultiPut {
    pub values: BTreeMap<String, String>,
}

/// A two-key swap transaction.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Swap {
    pub key1: String,
    pub key2: String,
}

/// Result of a multi-key get.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MultiGetResult {
    pub values: BTreeMap<String, Option<String>>,
}

/// Result of a multi-key put.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct MultiPutOk;

/// Result of a swap.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SwapOk;

/// Unified transaction result.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TransactionResult {
    MultiGet(MultiGetResult),
    MultiPutOk,
    SwapOk,
}

impl Transaction for MultiGet {
    fn read_set(&self) -> BTreeSet<String> {
        self.keys.clone()
    }

    fn write_set(&self) -> BTreeSet<String> {
        BTreeSet::new()
    }

    fn run(&self, db: &mut BTreeMap<String, Option<String>>) -> TransactionResult {
        let values = self
            .keys
            .iter()
            .map(|k| (k.clone(), db.get(k).cloned().flatten()))
            .collect();
        TransactionResult::MultiGet(MultiGetResult { values })
    }
}

impl Transaction for MultiPut {
    fn read_set(&self) -> BTreeSet<String> {
        BTreeSet::new()
    }

    fn write_set(&self) -> BTreeSet<String> {
        self.values.keys().cloned().collect()
    }

    fn run(&self, db: &mut BTreeMap<String, Option<String>>) -> TransactionResult {
        for (k, v) in &self.values {
            db.insert(k.clone(), Some(v.clone()));
        }
        TransactionResult::MultiPutOk
    }
}

impl Transaction for Swap {
    fn read_set(&self) -> BTreeSet<String> {
        let mut s = BTreeSet::new();
        s.insert(self.key1.clone());
        s.insert(self.key2.clone());
        s
    }

    fn write_set(&self) -> BTreeSet<String> {
        let mut s = BTreeSet::new();
        s.insert(self.key1.clone());
        s.insert(self.key2.clone());
        s
    }

    fn run(&self, db: &mut BTreeMap<String, Option<String>>) -> TransactionResult {
        let v1 = db.get(&self.key1).cloned().flatten();
        let v2 = db.get(&self.key2).cloned().flatten();
        db.insert(self.key1.clone(), v2);
        db.insert(self.key2.clone(), v1);
        TransactionResult::SwapOk
    }
}

/// Extends KVStore with transactional support.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct TransactionalKVStore {
    pub store: KVStore,
}

impl TransactionalKVStore {
    pub fn new() -> Self {
        TransactionalKVStore {
            store: KVStore::new(),
        }
    }

    /// Execute a transaction. Students implement this.
    pub fn execute_transaction<T: Transaction>(&mut self, _t: &T) -> TransactionResult {
        todo!()
    }
}

impl Default for TransactionalKVStore {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn test_key_to_shard_trailing_digits() {
        assert_eq!(key_to_shard("key-10", 10), 10);
        assert_eq!(key_to_shard("key-1", 10), 1);
        assert_eq!(key_to_shard("key-11", 10), 1); // 11 % 10 = 1
        assert_eq!(key_to_shard("key-0", 10), 10); // 0 % 10 = 0, +10 = 10
        assert_eq!(key_to_shard("key-20", 10), 10); // 20 % 10 = 0, +10 = 10
    }

    #[test]
    fn test_key_to_shard_range() {
        for i in 0..100u32 {
            let key = format!("key{}", i);
            let shard = key_to_shard(&key, 10);
            assert!(
                shard >= 1 && shard <= 10,
                "shard {} out of range for key {}",
                shard,
                key
            );
        }
        // Non-digit keys too
        for &key in &["foo", "bar", "baz", "hello", "world"] {
            let shard = key_to_shard(key, 10);
            assert!(
                shard >= 1 && shard <= 10,
                "shard {} out of range for key {}",
                shard,
                key
            );
        }
    }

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
}
