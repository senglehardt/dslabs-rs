//! Lab 2: Primary-Backup Key-Value Store.
//!
//! Students implement `ViewServer`, `PBServer`, and `PBClient` by filling in the `todo!()` stubs.

use std::collections::BTreeMap;

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Message, Node, Out, Timer};
use serde::{Deserialize, Serialize};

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
// View
// ---------------------------------------------------------------------------

/// A view describes the current primary and backup assignment.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct View {
    pub view_num: u64,
    pub primary: Option<Address>,
    pub backup: Option<Address>,
}

impl View {
    pub fn new() -> Self {
        View {
            view_num: STARTUP_VIEWNUM,
            primary: None,
            backup: None,
        }
    }
}

impl Default for View {
    fn default() -> Self {
        Self::new()
    }
}

/// View number before the first real view.
pub const STARTUP_VIEWNUM: u64 = 0;
/// The first real view number.
pub const INITIAL_VIEWNUM: u64 = 1;

// ---------------------------------------------------------------------------
// Constants
// ---------------------------------------------------------------------------

/// How often the ViewServer checks for dead servers (ms).
pub const PING_CHECK_MS: u64 = 100;
/// How often PBServers ping the ViewServer (ms).
pub const PING_MS: u64 = 25;
/// How often clients retry (ms).
pub const CLIENT_RETRY_MS: u64 = 100;

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Msg {
    Ping(Ping),
    GetView(GetView),
    ViewReply(ViewReply),
    Request(Request),
    Reply(Reply),
    ForwardRequest(ForwardRequest),
    ForwardReply(ForwardReply),
    StateTransfer(StateTransfer),
    StateTransferAck(StateTransferAck),
}
impl Message for Msg {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Ping {
    pub view_num: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct GetView {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ViewReply {
    pub view: View,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Request {
    pub command: AMOCommand,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reply {
    pub result: AMOResult,
}

/// Primary → backup: forwarded client request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ForwardRequest {
    pub from_client: Address,
    pub command: AMOCommand,
}

/// Backup → primary: acknowledgement of forwarded request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ForwardReply {
    pub from_client: Address,
    pub result: AMOResult,
}

/// Primary → new backup: full state transfer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StateTransfer {
    pub view_num: u64,
    pub app: AMOApplication,
}

/// New backup → primary: acknowledgement of state transfer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct StateTransferAck {
    pub view_num: u64,
}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimerMsg {
    PingCheckTimer(PingCheckTimer),
    PingTimer(PingTimer),
    ClientTimer(ClientTimer),
}
impl Timer for TimerMsg {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PingCheckTimer {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PingTimer {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientTimer {
    pub seq_num: u64,
}

// ---------------------------------------------------------------------------
// ViewServer — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ViewServer {
    pub address: Address,
    // TODO: students add fields here for tracking views, pings, etc.
}

impl ViewServer {
    pub fn new(address: Address) -> Self {
        ViewServer { address }
    }
}

impl Node for ViewServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        out.set_timer(
            TimerMsg::PingCheckTimer(PingCheckTimer {}),
            PING_CHECK_MS,
            PING_CHECK_MS,
        );
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::Ping(_ping) => {
                todo!()
            }
            Msg::GetView(_) => {
                todo!()
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::PingCheckTimer(t) = timer {
            // Re-set the timer (ViewServer only uses PingCheckTimer)
            out.set_timer(TimerMsg::PingCheckTimer(t), PING_CHECK_MS, PING_CHECK_MS);
            todo!()
        }
    }
}

// ---------------------------------------------------------------------------
// PBServer — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PBServer {
    pub address: Address,
    pub view_server: Address,
    pub app: AMOApplication,
    // TODO: students add fields here for tracking current view, state transfer status, etc.
}

impl PBServer {
    pub fn new(address: Address, view_server: Address) -> Self {
        PBServer {
            address,
            view_server,
            app: AMOApplication::new(KVStore::new()),
        }
    }
}

impl Node for PBServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        out.set_timer(TimerMsg::PingTimer(PingTimer {}), PING_MS, PING_MS);
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::Request(_req) => {
                todo!()
            }
            Msg::ViewReply(_vr) => {
                todo!()
            }
            Msg::ForwardRequest(_fr) => {
                todo!()
            }
            Msg::ForwardReply(_fr) => {
                todo!()
            }
            Msg::StateTransfer(_st) => {
                todo!()
            }
            Msg::StateTransferAck(_sta) => {
                todo!()
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::PingTimer(t) = timer {
            out.set_timer(TimerMsg::PingTimer(t), PING_MS, PING_MS);
            todo!()
        }
    }
}

// ---------------------------------------------------------------------------
// PBClient — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PBClient {
    pub address: Address,
    pub view_server: Address,
    pub current_view: View,
    pub pending: Option<AMOCommand>,
    pub result: Option<AMOResult>,
    pub seq_num: u64,
}

impl PBClient {
    pub fn new(address: Address, view_server: Address) -> Self {
        PBClient {
            address,
            view_server,
            current_view: View::new(),
            pending: None,
            result: None,
            seq_num: 0,
        }
    }
}

impl Node for PBClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        todo!()
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::Reply(_reply) => {
                todo!()
            }
            Msg::ViewReply(_vr) => {
                todo!()
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, _out: &mut Out<Self>) {
        if let TimerMsg::ClientTimer(_ct) = timer {
            todo!()
        }
    }
}

impl Client for PBClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, _cmd: KvCommand, _out: &mut Out<Self>) {
        todo!()
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone().map(|r| r.result)
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kvstore_put_and_get() {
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
    }

    #[test]
    fn kvstore_get_missing_key() {
        let mut store = KVStore::new();
        assert_eq!(
            store.execute(KvCommand::Get {
                key: "missing".into()
            }),
            KvResult::Value(None)
        );
    }

    #[test]
    fn amo_deduplication() {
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

    #[test]
    fn view_default() {
        let view = View::new();
        assert_eq!(view.view_num, STARTUP_VIEWNUM);
        assert!(view.primary.is_none());
        assert!(view.backup.is_none());
    }
}
