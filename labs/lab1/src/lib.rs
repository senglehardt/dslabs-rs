//! Lab 1: Client-Server Key-Value Store with At-Most-Once Semantics.
//!
//! Students implement three components by filling in the `todo!()` stubs:
//!
//! **Part 1 — KVStore:** Implement `KVStore::execute()`. Handle `Get`, `Put`,
//! and `Append` commands against an in-memory map.
//!
//! **Part 2 — At-Least-Once:** Implement `SimpleClient::send_command()`,
//! `SimpleClient::handle()`, and `SimpleClient::on_timer()`, plus
//! `SimpleServer::handle()`. The client retries on timeout; the server
//! replies to every request (commands may execute more than once).
//!
//! **Part 3 — At-Most-Once:** Implement `AMOApplication::execute()` and
//! `AMOApplication::already_executed()`. The server uses `AMOApplication`
//! to deduplicate retried requests, guaranteeing exactly-once execution.

use std::collections::BTreeMap;

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Message, Node, Out, Timer};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// KVStore — working key-value store application
// ---------------------------------------------------------------------------

/// A simple in-memory key-value store.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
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
                // TODO: return KvResult::Value(Some(value)) if the key exists,
                // or KvResult::Value(None) if it does not.
                KvResult::Value(self.store.get(&key).cloned())
            }
            KvCommand::Put { key, value } => {
                // TODO: insert the key-value pair and return KvResult::Ok.
                self.store.insert(key, value);
                KvResult::Ok
            }
            KvCommand::Append { key, value } => {
                // TODO: append `value` to the existing value for `key`
                // (or set it if missing) and return KvResult::Ok.
                self.store
                    .entry(key)
                    .and_modify(|v| v.push_str(&value))
                    .or_insert(value);
                KvResult::Ok
            }
            KvCommand::NoOp => KvResult::Ok,
            KvCommand::Reconfig { .. } => KvResult::Ok,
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
// See README.md for Why AMOCommand is not wrapping Request and Reply like in the Java implementation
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
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AMOApplication {
    app: KVStore,
    last_results: BTreeMap<Address, AMOResult>,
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
        // TODO: If this command has already been executed (same client + seq_num),
        // return the cached result without re-executing.
        // Otherwise, execute it via self.app, cache the result, and return it.
        if let Some(cached) = self
            .last_results
            .get(&cmd.client)
            .filter(|r| r.seq_num >= cmd.seq_num)
        {
            cached.clone()
        } else {
            let result = AMOResult {
                seq_num: cmd.seq_num,
                result: self.app.execute(cmd.command),
            };
            self.last_results.insert(cmd.client, result.clone());
            result
        }
    }

    /// Returns `true` if a command with this seq_num (or higher) has already
    /// been executed for the given client.
    pub fn already_executed(&self, cmd: &AMOCommand) -> bool {
        // TODO: check self.last_results to see if this client's cached seq_num
        // is >= cmd.seq_num.
        self.last_results
            .get(&cmd.client)
            .map_or(false, |x| x.seq_num >= cmd.seq_num)
    }
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Msg {
    Request(Request),
    Reply(Reply),
}
impl Message for Msg {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Request {
    pub command: AMOCommand,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reply {
    pub result: AMOResult,
}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimerMsg {
    ClientTimer(ClientTimer),
}
impl Timer for TimerMsg {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientTimer {
    pub seq_num: u64,
}

pub const CLIENT_RETRY_MS: u64 = 100;

// ---------------------------------------------------------------------------
// SimpleServer — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SimpleServer {
    pub address: Address,
    pub app: AMOApplication,
}

impl SimpleServer {
    pub fn new(address: Address) -> Self {
        SimpleServer {
            address,
            app: AMOApplication::new(KVStore::new()),
        }
    }
}

impl Node for SimpleServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No initialization necessary.
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::Request(req) => {
                let result = self.app.execute(req.command);
                out.send(from, Msg::Reply(Reply { result }));
            }
            Msg::Reply(_) => {
                // Server does not handle Reply messages.
            }
        }
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        // Server has no timers.
    }
}

// ---------------------------------------------------------------------------
// SimpleClient — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SimpleClient {
    pub address: Address,
    pub server: Address,
    pub pending: Option<AMOCommand>,
    pub result: Option<AMOResult>,
    pub seq_num: u64,
}

impl SimpleClient {
    pub fn new(address: Address, server: Address) -> Self {
        SimpleClient {
            address,
            server,
            pending: None,
            result: None,
            seq_num: 0,
        }
    }
}

impl Node for SimpleClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No initialization necessary.
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::Reply(reply) => {
                if reply.result.seq_num == self.seq_num {
                    self.result = Some(reply.result);
                    self.pending = None;
                    self.seq_num += 1;
                }
            }
            Msg::Request(_) => {
                // Client does not handle Request messages.
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::ClientTimer(ct) => {
                if ct.seq_num == self.seq_num && self.result.is_none() {
                    let cmd = self
                        .pending
                        .clone()
                        .expect("pending should be set when timer fires");
                    out.send(self.server.clone(), Msg::Request(Request { command: cmd }));
                    out.set_timer(TimerMsg::ClientTimer(ct), CLIENT_RETRY_MS, CLIENT_RETRY_MS);
                }
            }
        }
    }
}

impl Client for SimpleClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, cmd: KvCommand, out: &mut Out<Self>) {
        let command = AMOCommand {
            client: self.address.clone(),
            seq_num: self.seq_num,
            command: cmd,
        };
        self.pending = Some(command.clone());
        out.send(self.server.clone(), Msg::Request(Request { command }));
        let timer = TimerMsg::ClientTimer(ClientTimer {
            seq_num: self.seq_num,
        });
        out.set_timer(timer, CLIENT_RETRY_MS, CLIENT_RETRY_MS);
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone().map(|r| r.result)
    }
}
