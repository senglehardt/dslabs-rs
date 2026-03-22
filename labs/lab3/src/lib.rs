//! Lab 3: Paxos-based Replicated Key-Value Store.
//!
//! Students implement `PaxosServer` and `PaxosClient` by filling in the `todo!()` stubs.
//!
//! ## Generic Paxos Types
//!
//! The core Paxos types (`AMOCommand`, `AMOResult`, `AMOApplication`,
//! `PaxosServer`, `PaxosClient`, and the message/enum types) are generic over
//! the `Application` they replicate.  For Lab 3 the application is `KVStore`;
//! Lab 4 reuses the same Paxos machinery with `ShardMaster`.
//!
//! Convenience type aliases (`AMOCommand`, `AMOResult`, `PaxosServer`, …)
//! default to `KVStore` so existing Lab 3 code is unaffected.

use std::collections::BTreeMap;
use std::hash::Hash;

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Message, Node, Out, Timer};
use serde::{de::DeserializeOwned, Deserialize, Serialize};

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
}

impl Default for KVStore {
    fn default() -> Self {
        Self::new()
    }
}

impl framework::Application for KVStore {
    type Command = KvCommand;
    type Result = KvResult;

    fn execute(&mut self, cmd: KvCommand) -> KvResult {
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

// ---------------------------------------------------------------------------
// GenericAMOCommand / GenericAMOResult — at-most-once wrappers (generic)
// ---------------------------------------------------------------------------

/// Bounds required on a command type for use with Paxos AMO wrappers.
pub trait PaxosCommand: framework::Command + Serialize + DeserializeOwned {}
impl<C: framework::Command + Serialize + DeserializeOwned> PaxosCommand for C {}

/// Bounds required on a result type for use with Paxos AMO wrappers.
pub trait PaxosResult: framework::Result + Serialize + DeserializeOwned + Hash {}
impl<R: framework::Result + Serialize + DeserializeOwned + Hash> PaxosResult for R {}

/// At-most-once command wrapper. Carries the client identity and a sequence
/// number so the server can deduplicate retransmissions.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct GenericAMOCommand<C> {
    pub client: Address,
    pub seq_num: u64,
    pub command: C,
}
impl<C: PaxosCommand> Message for GenericAMOCommand<C> {}

/// At-most-once result wrapper.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "R: Serialize",
    deserialize = "R: DeserializeOwned"
))]
pub struct GenericAMOResult<R> {
    pub seq_num: u64,
    pub result: R,
}

/// Convenience aliases for Lab 3 (KVStore).
pub type AMOCommand = GenericAMOCommand<KvCommand>;
pub type AMOResult = GenericAMOResult<KvResult>;

// ---------------------------------------------------------------------------
// GenericAMOApplication — deduplication wrapper around any Application
// ---------------------------------------------------------------------------

/// Bounds required on an Application for use with Paxos.
pub trait PaxosApp:
    framework::Application<Command: PaxosCommand, Result: PaxosResult>
    + Serialize
    + DeserializeOwned
{
}
impl<A> PaxosApp for A
where
    A: framework::Application + Serialize + DeserializeOwned,
    A::Command: PaxosCommand,
    A::Result: PaxosResult,
{
}

/// Wraps an [`Application`](framework::Application) with at-most-once semantics
/// by caching the last result per client. If a command with the same `seq_num`
/// from the same client is received again, the cached result is returned
/// without re-executing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "A: Serialize, A::Result: Serialize",
    deserialize = "A: DeserializeOwned, A::Result: DeserializeOwned"
))]
pub struct GenericAMOApplication<A: framework::Application> {
    pub app: A,
    pub last_results: BTreeMap<Address, GenericAMOResult<A::Result>>,
}

impl<A: PaxosApp> GenericAMOApplication<A> {
    pub fn new(app: A) -> Self {
        GenericAMOApplication {
            app,
            last_results: BTreeMap::new(),
        }
    }

    /// Execute the command with at-most-once deduplication.
    pub fn execute(
        &mut self,
        cmd: GenericAMOCommand<A::Command>,
    ) -> GenericAMOResult<A::Result> {
        // If already executed (same seq_num for this client), return cached result.
        if let Some(cached) = self.last_results.get(&cmd.client)
            && cached.seq_num >= cmd.seq_num
        {
            return cached.clone();
        }

        // Execute the underlying command.
        let result = self.app.execute(cmd.command.clone());
        let amo_result = GenericAMOResult {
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
    pub fn already_executed(&self, cmd: &GenericAMOCommand<A::Command>) -> bool {
        if let Some(cached) = self.last_results.get(&cmd.client) {
            cached.seq_num >= cmd.seq_num
        } else {
            false
        }
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type AMOApplication = GenericAMOApplication<KVStore>;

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
// Messages (generic over Command/Result types)
// ---------------------------------------------------------------------------

/// Client → server request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct PaxosRequest<C> {
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for PaxosRequest<C> {}

/// Server → client reply.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "R: Serialize",
    deserialize = "R: DeserializeOwned"
))]
pub struct PaxosReply<R> {
    pub result: GenericAMOResult<R>,
}
impl<R: PaxosResult> Message for PaxosReply<R> {}

// Phase 1: leader election

/// Leader candidate → all servers: propose new ballot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Prepare {
    pub ballot: Ballot,
}
impl Message for Prepare {}

/// Server → leader candidate: promise to not accept lower ballots.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct Promise<C> {
    pub ballot: Ballot,
    pub accepted: BTreeMap<u64, (Ballot, GenericAMOCommand<C>)>,
}
impl<C: PaxosCommand> Message for Promise<C> {}

// Phase 2: consensus

/// Leader → all servers: propose a command for a slot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct Accept<C> {
    pub ballot: Ballot,
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Accept<C> {}

/// Server → leader: accepted the proposal.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Accepted {
    pub ballot: Ballot,
    pub slot: u64,
}
impl Message for Accepted {}

/// Leader → all servers: slot is decided.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct Decide<C> {
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Decide<C> {}

// Leader stability

/// Leader → all servers: heartbeat with log state.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize",
    deserialize = "C: DeserializeOwned"
))]
pub struct Heartbeat<C> {
    pub ballot: Ballot,
    pub executed_through: u64,
    pub log: BTreeMap<u64, GenericAMOCommand<C>>,
}
impl<C: PaxosCommand> Message for Heartbeat<C> {}

/// Server → leader: heartbeat acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatReply {
    pub ballot: Ballot,
    pub executed_through: u64,
}
impl Message for HeartbeatReply {}

/// Unified message enum for Paxos (generic over Command/Result types).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize, R: Serialize",
    deserialize = "C: DeserializeOwned, R: DeserializeOwned"
))]
pub enum GenericMsg<C, R> {
    PaxosRequest(PaxosRequest<C>),
    PaxosReply(PaxosReply<R>),
    Prepare(Prepare),
    Promise(Promise<C>),
    Accept(Accept<C>),
    Accepted(Accepted),
    Decide(Decide<C>),
    Heartbeat(Heartbeat<C>),
    HeartbeatReply(HeartbeatReply),
}
impl<C: PaxosCommand, R: PaxosResult> Message for GenericMsg<C, R> {}

/// Convenience alias for Lab 3 (KVStore).
pub type Msg = GenericMsg<KvCommand, KvResult>;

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
// GenericPaxosServer — student stub (generic over Application)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericPaxosServer<A: PaxosApp> {
    pub address: Address,
    pub servers: Vec<Address>,
    pub app: GenericAMOApplication<A>,
    // TODO: students add fields here for Paxos state (ballot, log, etc.)
}

impl<A: PaxosApp> GenericPaxosServer<A> {
    pub fn new(address: Address, servers: Vec<Address>, app: A) -> Self {
        GenericPaxosServer {
            address,
            servers,
            app: GenericAMOApplication::new(app),
        }
    }

    /// Status of a log slot. Returns Empty if unknown.
    pub fn status(&self, _log_slot_num: u64) -> PaxosLogSlotStatus {
        PaxosLogSlotStatus::Empty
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

impl<A: PaxosApp> Node for GenericPaxosServer<A> {
    type Msg = GenericMsg<A::Command, A::Result>;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        todo!()
    }

    fn handle(
        &mut self,
        _msg: GenericMsg<A::Command, A::Result>,
        _from: Address,
        _out: &mut Out<Self>,
    ) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        todo!()
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type PaxosServer = GenericPaxosServer<KVStore>;

impl GenericPaxosServer<KVStore> {
    /// Construct a KVStore-backed PaxosServer (Lab 3 two-argument signature).
    pub fn new_kv(address: Address, servers: Vec<Address>) -> Self {
        GenericPaxosServer::new(address, servers, KVStore::new())
    }

    /// Command in a log slot (unwraps AMOCommand to KvCommand). Returns None if unknown.
    pub fn command(&self, _log_slot_num: u64) -> Option<KvCommand> {
        None
    }
}

// ---------------------------------------------------------------------------
// GenericPaxosClient — student stub (generic over Command/Result)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericPaxosClient<C: PaxosCommand, R: PaxosResult> {
    pub address: Address,
    pub servers: Vec<Address>,
    pub pending: Option<GenericAMOCommand<C>>,
    pub seq_num: u64,
    pub result: Option<R>,
}

impl<C: PaxosCommand, R: PaxosResult> GenericPaxosClient<C, R> {
    pub fn new(address: Address, servers: Vec<Address>) -> Self {
        GenericPaxosClient {
            address,
            servers,
            pending: None,
            seq_num: 0,
            result: None,
        }
    }
}

impl<C: PaxosCommand, R: PaxosResult> Node for GenericPaxosClient<C, R> {
    type Msg = GenericMsg<C, R>;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No-op — client waits for send_command.
    }

    fn handle(&mut self, _msg: GenericMsg<C, R>, _from: Address, _out: &mut Out<Self>) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        todo!()
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type PaxosClient = GenericPaxosClient<KvCommand, KvResult>;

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
