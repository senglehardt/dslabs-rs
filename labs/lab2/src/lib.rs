//! Lab 2: Primary-Backup Key-Value Store.
//!
//! Students implement `ViewServer`, `PBServer`, and `PBClient` by filling in the `todo!()` stubs.

use std::collections::{BTreeMap, BTreeSet};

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
    BackupRequest(BackupRequest),
    BackupReply(BackupReply),
    SyncRequest(SyncRequest),
    SyncReply(SyncReply),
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
    pub view: View,
}

/// Result of a primary-backup reply: either a real AMO result or an invalid-view error.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ReplyResult {
    Amo(AMOResult),
    InvalidView(View),
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Reply {
    pub result: ReplyResult,
    pub view: View,
}

/// Primary → backup: forwarded client request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BackupRequest {
    pub from_client: Address,
    pub command: AMOCommand,
    pub view_num: u64,
}

/// Backup → primary: acknowledgement of forwarded request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BackupReply {
    pub command: AMOCommand,
    pub view: View,
}

/// Primary → new backup: full state transfer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SyncRequest {
    pub view_num: u64,
    pub app: AMOApplication,
}

/// New backup → primary: acknowledgement of state transfer.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SyncReply {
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
    SyncTimer(SyncTimer),
    BackupRequestTimer(BackupRequestTimer),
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

/// How often to retry a pending BackupRequest to the backup (ms).
pub const BACKUP_REQUEST_MILLIS: u64 = 25;
/// How often to retry a pending SyncRequest (state transfer) to the backup (ms).
pub const SYNC_MILLIS: u64 = 25;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct SyncTimer {
    pub sync_request: SyncRequest,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct BackupRequestTimer {
    pub backup_request: BackupRequest,
}

// ---------------------------------------------------------------------------
// ViewServer — student stub
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ViewServer {
    pub address: Address,
    // TODO: students add fields here for tracking views, pings, etc.
    pub current_view: View,
    // which servers have pinged since the most recent PingCheckTimer
    pub pinged_since_last_ping_check: BTreeSet<Address>,
    // most recently acked view for each server; thus the outdated pings can be filtered
    pub latest_pinged_view_num: BTreeMap<Address, u64>,
    // how many ping intervals each server has most recently missed
    pub missed_ping_check_timers: BTreeMap<Address, u32>,
}

impl ViewServer {
    pub fn new(address: Address) -> Self {
        ViewServer {
            address,
            current_view: View::new(),
            pinged_since_last_ping_check: BTreeSet::new(),
            latest_pinged_view_num: BTreeMap::new(),
            missed_ping_check_timers: BTreeMap::new(),
        }
    }

    fn primary_exists(&self) -> bool {
        self.current_view.primary.is_some()
    }

    fn backup_exists(&self) -> bool {
        self.current_view.backup.is_some()
    }

    fn primary_has_current_view(&self) -> bool {
        self.current_view.view_num > STARTUP_VIEWNUM
            && self.primary_exists()
            // The next line ensures we receive an ACK from primary before resetting the current view
            && self.current_view.primary.as_ref().is_some_and(|p| {
                self.latest_pinged_view_num.get(p) == Some(&self.current_view.view_num)
            })
    }

    /// Return last Address in pinged_since_last_ping_check excluding primary or backup
    fn get_idle_server(&self) -> Option<&Address> {
        let primary = self.current_view.primary.as_ref();
        let backup = self.current_view.backup.as_ref();
        self.pinged_since_last_ping_check
            .iter()
            .rev()
            .find(|addr| Some(*addr) != primary && Some(*addr) != backup)
    }

    fn sender_is_primary(&self, sender: &Address) -> bool {
        self.current_view.primary.as_ref() == Some(sender)
    }

    fn update_missed_ping_check_timers(&mut self) {
        let known_servers: Vec<_> = self.latest_pinged_view_num.keys().cloned().collect();
        for addr in known_servers {
            let pinged = self.pinged_since_last_ping_check.contains(&addr);
            let miss_count = self.missed_ping_check_timers.entry(addr).or_insert(0);
            if pinged {
                *miss_count = 0;
            } else {
                *miss_count += 1;
            }
        }
    }

    fn primary_missed_ping_check_timer(&self) -> bool {
        self.current_view
            .primary
            .as_ref()
            .and_then(|addr| self.missed_ping_check_timers.get(addr))
            .copied()
            .unwrap_or(0)
            > 0
    }

    fn backup_missed_ping_check_timer(&self) -> bool {
        self.current_view.backup
            .as_ref()
            .and_then(|addr| self.missed_ping_check_timers.get(addr))
            .copied()
            .unwrap_or(0)
            > 0
    }

    fn advance_view(&mut self, primary: Option<Address>, backup: Option<Address>) {
        self.current_view = View {
            view_num: self.current_view.view_num + 1,
            primary,
            backup,
        };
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

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::Ping(ping) => {
                //todo!()
                
                // Update bookkeeping:
                self.latest_pinged_view_num.insert(from.clone(), ping.view_num);
                self.pinged_since_last_ping_check.insert(from.clone());
                
                if self.current_view.view_num == STARTUP_VIEWNUM {
                    // This is the first ping received by the ViewServer
                    self.current_view = View{
                        view_num: INITIAL_VIEWNUM,
                        primary: Some(from.clone()),
                        backup: None,
                    };
                } else if self.current_view.view_num == INITIAL_VIEWNUM {
                    /* Critical constraint: Do **not** advance to a new view unless the current
                    primary has acknowledged (pinged with) the current view number.
                    This prevents split-brain when the primary is slow. */
                    if self.primary_has_current_view() {
                        if self.sender_is_primary(&from) {
                            if let Some(idle_server) = self.get_idle_server().cloned() {
                                self.current_view = View{
                                    view_num: INITIAL_VIEWNUM + 1,
                                    primary: Some(from.clone()),
                                    backup: Some(idle_server),
                                };
                            }
                        } else if !self.sender_is_primary(&from) {
                            self.current_view = View{
                                view_num: INITIAL_VIEWNUM + 1,
                                primary: self.current_view.primary.clone(),
                                backup: Some(from.clone()),
                            };
                        }
                    }
                }
                out.send(from, Msg::ViewReply(ViewReply{ view: self.current_view.clone() }));  
            }
            Msg::GetView(_) => {
                // todo!()
                // - `Msg::GetView(_)`: Reply with `Msg::ViewReply(ViewReply { view: self.current_view.clone() })`.
                out.send(from, Msg::ViewReply(ViewReply{ view: self.current_view.clone() }));
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::PingCheckTimer(t) = timer {
            // Re-set the timer (ViewServer only uses PingCheckTimer)
            // todo!()
            
            if self.current_view.view_num <= INITIAL_VIEWNUM {
                out.set_timer(TimerMsg::PingCheckTimer(t), PING_CHECK_MS, PING_CHECK_MS);
                return
            }
            
            // Need to advance view if primary has not acked since last timer firing
            // Liveness checks drive the transitions below; primary ACK remains a gate when promoting backup.

            // Update missedPingCheckTimers iteratively for all pings since last pingCheckTimer
            self.update_missed_ping_check_timers();

            /* "the test cases ensure at least one server is available for client requests"
            : this means the tests ensure that both primary and backup cannot
            fail at the same time - also, primary cannot fail without there being
            a backup because servers >= 2 assumed." */

            // Primary is dead
            if self.primary_missed_ping_check_timer() {
                if self.backup_exists() {
                    if self.primary_has_current_view() {
                        self.advance_view(
                            self.current_view.backup.clone(),
                            self.get_idle_server().cloned(),
                        );
                    }
                }
            } else if self.backup_missed_ping_check_timer() {
                self.advance_view(
                    self.current_view.primary.clone(),
                    self.get_idle_server().cloned(),
                );
            }
            self.pinged_since_last_ping_check.clear();
            out.set_timer(TimerMsg::PingCheckTimer(t), PING_CHECK_MS, PING_CHECK_MS);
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
    pub current_view: View,
    pub sync_request: Option<SyncRequest>,
    pub backup_request: Option<BackupRequest>,
    pub backup_reply: Option<BackupReply>,
    pub is_synced: bool,
}

impl PBServer {
    pub fn new(address: Address, view_server: Address) -> Self {
        PBServer {
            address,
            view_server,
            app: AMOApplication::new(KVStore::new()),

            current_view: View::new(),
            sync_request: None,
            backup_request: None,
            backup_reply: None,
            is_synced: true,
        }
    }

    fn iam_primary(&self) -> bool {
        self.current_view.primary.as_ref() == Some(&self.address)
    }

    fn iam_backup(&self) -> bool {
        self.current_view.backup.as_ref() == Some(&self.address)
    }

    fn backup_exists(&self) -> bool {
        self.current_view.backup.is_some()
    }
}

impl Node for PBServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        out.set_timer(TimerMsg::PingTimer(PingTimer {}), PING_MS, PING_MS);
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::Request(req) => {
                // todo!()
                // Only primary can handle requests
                if !self.iam_primary() {
                    return
                }

                if self.sync_request.is_some() || self.backup_request.is_some() {
                    return
                }

                // Do not process command if views are not the same - return InvalidView to client
                if req.view != self.current_view {
                    out.send(from, Msg::Reply(Reply {
                        result: ReplyResult::InvalidView(self.current_view.clone()),
                        view: self.current_view.clone(),
                    }));
                    return
                }

                let amo_command = AMOCommand{
                    client: from.clone(),
                    command: req.command.command,
                    seq_num: req.command.seq_num,
                };

                // With last_results storing only the latest per client:
                // - equal seq_num means retry of latest request -> return cached reply
                // - smaller seq_num means stale request -> ignore

                /*
                In Java
                "already_executed" means amoCommand.sequenceNum() < this.maxSequenceNum.get(sender)
                Meaning strictly less than (already executed)
                Execute checks for equality ==, and returns a cached result for the current in-flight command
                
                In Rust:
                Both execute and already_executed use >= seq_num:
                cached.seq_num >= cmd.seq_num  // returns cached if same or higher
                
                The behavior is equivalent — Java just happens to use two maps to separate "the latest result" from "the highest number seen," while Rust collapses both into one map since AMOResult carries seq_num. The >= check in Rust correctly handles both the "stale duplicate" and "current in-flight retry" cases in one condition.
                So no, the Rust lab2 doesn't need a separate maxSequenceNum field — last_results already encodes all the same information.
                */

                if let Some(cached) = self.app.last_results.get(&amo_command.client) {
                    if cached.seq_num == amo_command.seq_num {
                        out.send(from, Msg::Reply(Reply {
                            result: ReplyResult::Amo(cached.clone()),
                            view: self.current_view.clone(),
                        }));
                    }
                    // Otherwise, older stale request, return
                    return
                }

                // If backup exists, first send backup the request
                if self.backup_exists() {
                    let backup = self
                        .current_view
                        .backup
                        .clone()
                        .expect("backup_exists() was true but current_view.backup was None");
                    let backup_request = BackupRequest { command: amo_command, from_client: from, view_num: self.current_view.view_num };
                    self.backup_request = Some(backup_request.clone());
                    out.send(backup, Msg::BackupRequest(backup_request.clone()));
                    out.set_timer(
                        TimerMsg::BackupRequestTimer(BackupRequestTimer { backup_request }),
                        BACKUP_REQUEST_MILLIS,
                        BACKUP_REQUEST_MILLIS,
                    );
                    return;
                }

                let amo_result = self.app.execute(amo_command);
                let r = Reply{result: ReplyResult::Amo(amo_result), view: self.current_view.clone()};
                out.send(from, Msg::Reply(r));
            }
            Msg::ViewReply(vr) => {
                //todo!()
                if vr.view.view_num == STARTUP_VIEWNUM || vr.view == self.current_view {
                    return
                }
                
                // If view changes, no server has been synced - this is to avoid sync only occurs once per view change
                self.is_synced = false;
                
                // If view change, pending sync requests don't matter anymore
                self.sync_request = None;

                // ONLY if there is a view change, handle the following cases in this order
                // 1. Backup fails - primary must process pending backup request first before proceeding
                // 2. Primary fails - backup must take over as primary AND respond to client on original primary's request before proceeding
                // 3. Backup exists - initiate new sync request

                // 1. Backup failed - primary must process pending backup request first and respond to client before proceeding
                // Pending backup request, I was primary, and I'm still primary - Required for Test 18 to pass
                if self.backup_request.is_some() && self.iam_primary() && vr.view.primary.clone() == Some(self.address.clone()) {
                    let amo_command = self.backup_request.clone().unwrap().command;
                    if self.app.already_executed(&amo_command) {
                        out.send(from, Msg::ViewReply(ViewReply{view: vr.view.clone()}));
                    }
                }

                self.backup_request = None;

                /*
                if (this.backupRequest != null && this.iAmPrimary() && m.view().primary().equals(this.address())) { // Required for Test 9 to pass
                    LOGGER.log(Level.FINER, this.address() + " executing command before syncing to backup and returning to " + this.backupRequest.amoCommand().sender());
                    if (!this.app.alreadyExecuted(this.backupRequest.amoCommand())) { // Required for test 18 to pass (9 requires setting backuprequest to null  as below
                        //System.out.println(this.address() + " backup failed; primary must complete response to client");
                        AMOResult amoResult = (AMOResult) this.app.execute(this.backupRequest.amoCommand());
                        Reply r = new Reply(amoResult.result(), amoResult.sequenceNum(), m.view()); // Notice we use m.view() not this.currentView
                        this.send(r, this.backupRequest.amoCommand().sender());
                    }
                }
                this.backupRequest = null; //this.currentView = m.view(); //return; // Causes test 14 to fail - must proceed
                 */

                if self.backup_reply.is_some() && self.iam_backup() && vr.view.primary == Some(self.address.clone()) {
                    //if !self.app.already_executed(self.backup_reply.clone().unwrap().command)
                    //    let amo_result = self.app.execute(self.backup_reply.clone().unwrap().command);
                    //    self.send(r, self.backup_reply.clone().unwrap().command.client);
                }
                /*
                // 2. Primary fails - backup must take over as primary AND respond to client on original primary's request before proceeding
                // Pending backup request, I was backup, now I'm primary, must respond to client because we executed their command - Required for Test 18 to pass
                if (this.backupReply != null && this.iAmBackup() && m.view().primary().equals(this.address()) ) { //&& this.backupReply.view().viewNum() == this.getViewNum() - 1 // Only if the backuprequest view of the backup is from the latest view
                    if (!this.app.alreadyExecuted(this.backupReply.amoCommand())) {
                        //System.out.println(this.address() + " primary failed; backup must take over and respond to client");
                        AMOResult amoResult = (AMOResult) this.app.execute(this.backupReply.amoCommand());
                        Reply r = new Reply(amoResult.result(), amoResult.sequenceNum(), m.view()); // Notice we use m.view() not this.currentView
                        this.send(r, this.backupReply.amoCommand().sender());
                    }
                }
                this.backupReply = null;

                // Update current view - this is the purpose of handleViewReply - to keep the current view up to date
                this.currentView = m.view();
                 */


            }
            Msg::BackupRequest(_fr) => {
                todo!()
            }
            Msg::BackupReply(_fr) => {
                todo!()
            }
            Msg::SyncRequest(_st) => {
                todo!()
            }
            Msg::SyncReply(_sta) => {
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

