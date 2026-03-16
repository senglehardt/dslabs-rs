//! Lab 3: Paxos-based Replicated Key-Value Store.
//!
//! Students implement `PaxosServer` and `PaxosClient` by filling in the `todo!()` stubs.

use std::collections::BTreeMap;

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Message, Node, Out, Timer};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// PaxosLogSlotStatus — status of a log slot
// ---------------------------------------------------------------------------

/// Status of a slot in the Paxos log.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum PaxosLogSlotStatus {
    Empty,
    Accepted,
    Chosen,
    Cleared,
}

// ---------------------------------------------------------------------------
// KVStore — working key-value store application
// ---------------------------------------------------------------------------

/// A simple in-memory key-value store.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KVStore {
    store: BTreeMap<String, String>,
}

impl KVStore {
    pub fn new() -> Self {
        KVStore {
            store: BTreeMap::new(),
        }
    }

    /// Execute a KV command and return the result.
    pub fn execute(&mut self, cmd: KvCommand) -> KvResult {
        match cmd {
            KvCommand::Get { key } => {
                let value = self.store.get(&key).cloned();
                KvResult::Value(value)
            }
            KvCommand::Put { key, value } => {
                self.store.insert(key, value);
                KvResult::Ok
            }
            KvCommand::Append { key, value } => {
                let entry = self.store.entry(key).or_default();
                entry.push_str(&value);
                KvResult::Ok
            }
        }
    }
}

impl Default for KVStore {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// AMOCommand / AMOResult — at-most-once wrappers
// ---------------------------------------------------------------------------

/// At-most-once command wrapper. Carries the client identity and a sequence
/// number so the server can deduplicate retransmissions.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AMOCommand {
    pub client: Address,
    pub seq_num: u64,
    pub command: KvCommand,
}
impl Message for AMOCommand {}

/// At-most-once result wrapper.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AMOResult {
    pub seq_num: u64,
    pub result: KvResult,
}

// ---------------------------------------------------------------------------
// AMOApplication — deduplication wrapper around KVStore
// ---------------------------------------------------------------------------

/// Wraps a [`KVStore`] with at-most-once semantics by caching the last result
/// per client. If a command with the same `seq_num` from the same client is
/// received again, the cached result is returned without re-executing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct AMOApplication {
    pub app: KVStore,
    pub last_results: BTreeMap<Address, AMOResult>,
}

impl AMOApplication {
    pub fn new(app: KVStore) -> Self {
        AMOApplication {
            app,
            last_results: BTreeMap::new(),
        }
    }

    /// Execute the command with at-most-once deduplication.
    pub fn execute(&mut self, cmd: AMOCommand) -> AMOResult {
        // If already executed (same seq_num for this client), return cached result.
        if let Some(cached) = self.last_results.get(&cmd.client)
            && cached.seq_num >= cmd.seq_num
        {
            return cached.clone();
        }

        // Execute the underlying command.
        let result = self.app.execute(cmd.command.clone());
        let amo_result = AMOResult {
            seq_num: cmd.seq_num,
            result,
        };

        // Cache and return.
        self.last_results
            .insert(cmd.client.clone(), amo_result.clone());
        amo_result
    }

    /// Returns `true` if a command with this seq_num (or higher) has already
    /// been executed for the given client.
    pub fn already_executed(&self, cmd: &AMOCommand) -> bool {
        if let Some(cached) = self.last_results.get(&cmd.client) {
            cached.seq_num >= cmd.seq_num
        } else {
            false
        }
    }
}

// ---------------------------------------------------------------------------
// Ballot — ordering type for Paxos leader election
// ---------------------------------------------------------------------------

/// A ballot number used for Paxos leader election and ordering.
/// Ballots are compared first by `num`, then by `address` (lexicographic).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Ballot {
    pub seq_num: u64,
    pub address: Address,
}

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// How often clients retry (ms).
pub const CLIENT_RETRY_MS: u64 = 100;
/// How often followers check for heartbeat (ms).
pub const HEARTBEAT_CHECK_MS: u64 = 100;
/// How often leader sends heartbeat (ms).
pub const HEARTBEAT_MS: u64 = 25;
/// How often Paxos retries (ms).
pub const PAXOS_RETRY_MS: u64 = 50;

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

/// Client → server request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PaxosRequest {
    pub command: AMOCommand,
}
impl Message for PaxosRequest {}

/// Server → client reply.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PaxosReply {
    pub result: AMOResult,
}
impl Message for PaxosReply {}

// Phase 1: leader election

/// Leader candidate → all servers: propose new ballot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Prepare {
    pub ballot: Ballot,
}
impl Message for Prepare {}

/// Server → leader candidate: promise to not accept lower ballots.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Promise {
    pub ballot: Ballot,
    pub accepted: BTreeMap<u64, (Ballot, AMOCommand)>,
}
impl Message for Promise {}

// Phase 2: consensus

/// Leader → all servers: propose a command for a slot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Accept {
    pub ballot: Ballot,
    pub slot: u64,
    pub command: AMOCommand,
}
impl Message for Accept {}

/// Server → leader: accepted the proposal.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Accepted {
    pub ballot: Ballot,
    pub slot: u64,
}
impl Message for Accepted {}

/// Leader → all servers: slot is decided.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Decide {
    pub slot: u64,
    pub command: AMOCommand,
}
impl Message for Decide {}

// Leader stability

/// Leader → all servers: heartbeat with log state.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Heartbeat {
    pub ballot: Ballot,
    pub executed_through: u64,
    pub log: BTreeMap<u64, AMOCommand>,
}
impl Message for Heartbeat {}

/// Server → leader: heartbeat acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatReply {
    pub ballot: Ballot,
    pub executed_through: u64,
}
impl Message for HeartbeatReply {}

/// Unified message enum for Paxos.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Msg {
    PaxosRequest(PaxosRequest),
    PaxosReply(PaxosReply),
    Prepare(Prepare),
    Promise(Promise),
    Accept(Accept),
    Accepted(Accepted),
    Decide(Decide),
    Heartbeat(Heartbeat),
    HeartbeatReply(HeartbeatReply),
}
impl Message for Msg {}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientTimer;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatCheckTimer;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatTimer;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PaxosTimer;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimerMsg {
    ClientTimer(ClientTimer),
    HeartbeatCheckTimer(HeartbeatCheckTimer),
    HeartbeatTimer(HeartbeatTimer),
    PaxosTimer(PaxosTimer),
}
impl Timer for TimerMsg {}

// ---------------------------------------------------------------------------
// PaxosServer — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PaxosServer {
    pub address: Address,
    pub servers: Vec<Address>,
    pub app: AMOApplication,
    // TODO: students add fields here for Paxos state (ballot, log, etc.)
}

impl PaxosServer {
    pub fn new(address: Address, servers: Vec<Address>) -> Self {
        PaxosServer {
            address,
            servers,
            app: AMOApplication::new(KVStore::new()),
        }
    }

    /// Status of a log slot. Returns Empty if unknown.
    pub fn status(&self, _log_slot_num: u64) -> PaxosLogSlotStatus {
        PaxosLogSlotStatus::Empty
    }

    /// Command in a log slot (unwraps AMOCommand to KvCommand). Returns None if unknown.
    pub fn command(&self, _log_slot_num: u64) -> Option<KvCommand> {
        None
    }

    /// First slot NOT yet garbage-collected. Default: 1.
    pub fn first_non_cleared(&self) -> u64 {
        1
    }

    /// Last non-empty slot. Default: 0 (no non-empty slots).
    pub fn last_non_empty(&self) -> u64 {
        0
    }
}

impl Node for PaxosServer {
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

// ---------------------------------------------------------------------------
// PaxosClient — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PaxosClient {
    pub address: Address,
    pub servers: Vec<Address>,
    pub pending: Option<AMOCommand>,
    pub seq_num: u64,
    pub result: Option<KvResult>,
}

impl PaxosClient {
    pub fn new(address: Address, servers: Vec<Address>) -> Self {
        PaxosClient {
            address,
            servers,
            pending: None,
            seq_num: 0,
            result: None,
        }
    }
}

impl Node for PaxosClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No-op — client waits for send_command.
    }

    fn handle(&mut self, _msg: Msg, _from: Address, _out: &mut Out<Self>) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        todo!()
    }
}

impl Client for PaxosClient {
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

