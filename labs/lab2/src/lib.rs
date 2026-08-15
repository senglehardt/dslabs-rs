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

    /// Return the earliest eligible idle server excluding the current primary and backup.
    fn get_idle_server(&self) -> Option<&Address> {
        let primary = self.current_view.primary.as_ref();
        let backup = self.current_view.backup.as_ref();
        self.pinged_since_last_ping_check.iter().find(|addr| {
            let live = self
                .missed_ping_check_timers
                .get(*addr)
                .copied()
                .unwrap_or(0)
                == 0;
            Some(*addr) != primary && Some(*addr) != backup && live
        })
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
        self.current_view
            .backup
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
                self.latest_pinged_view_num
                    .insert(from.clone(), ping.view_num);
                self.pinged_since_last_ping_check.insert(from.clone());

                if self.current_view.view_num == STARTUP_VIEWNUM {
                    // This is the first ping received by the ViewServer
                    self.current_view = View {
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
                                self.current_view = View {
                                    view_num: INITIAL_VIEWNUM + 1,
                                    primary: self.current_view.primary.clone(),
                                    backup: Some(idle_server),
                                };
                            }
                        } else {
                            self.current_view = View {
                                view_num: INITIAL_VIEWNUM + 1,
                                primary: self.current_view.primary.clone(),
                                backup: Some(from.clone()),
                            };
                        }
                    }
                } else if self.primary_has_current_view()
                    && !self.backup_exists()
                    && !self.sender_is_primary(&from)
                {
                    self.advance_view(self.current_view.primary.clone(), Some(from.clone()));
                }
                out.send(
                    from,
                    Msg::ViewReply(ViewReply {
                        view: self.current_view.clone(),
                    }),
                );
            }
            Msg::GetView(_) => {
                // todo!()
                // - `Msg::GetView(_)`: Reply with `Msg::ViewReply(ViewReply { view: self.current_view.clone() })`.
                out.send(
                    from,
                    Msg::ViewReply(ViewReply {
                        view: self.current_view.clone(),
                    }),
                );
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::PingCheckTimer(t) = timer {
            // Re-set the timer (ViewServer only uses PingCheckTimer)
            // todo!()

            self.update_missed_ping_check_timers();

            if self.current_view.view_num <= INITIAL_VIEWNUM {
                self.pinged_since_last_ping_check.clear();
                out.set_timer(TimerMsg::PingCheckTimer(t), PING_CHECK_MS, PING_CHECK_MS);
                return;
            }

            // Need to advance view if primary has not acked since last timer firing
            // Liveness checks drive the transitions below; primary ACK remains a gate when promoting backup.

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
            } else if self.backup_missed_ping_check_timer() && self.primary_has_current_view() {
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
        out.send(
            self.view_server.clone(),
            Msg::Ping(Ping {
                view_num: STARTUP_VIEWNUM,
            }),
        );
        out.set_timer(TimerMsg::PingTimer(PingTimer {}), PING_MS, PING_MS);
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::Request(req) => {
                /* Update the application upon new request
                - `Msg::Request(req)`: If this server is the primary in the current view:
                - If there is a backup and state transfer is complete, forward the command to the backup: `Msg::BackupRequest(BackupRequest { from_client: from, command: req.command })`.
                - If there is no backup, execute immediately and reply to the client.
                - If state transfer (Sync) is pending, drop the request (client will retry). */
                // todo!()

                // Only primary can handle requests
                if !self.iam_primary() {
                    return;
                }

                if self.sync_request.is_some() || self.backup_request.is_some() {
                    return;
                }

                // Do not process command if views are not the same - return InvalidView to client
                if req.view != self.current_view {
                    out.send(
                        from,
                        Msg::Reply(Reply {
                            result: ReplyResult::InvalidView(self.current_view.clone()),
                            view: self.current_view.clone(),
                        }),
                    );
                    return;
                }

                let amo_command = AMOCommand {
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

                The behavior is equivalent — Java just happens to use two maps to separate
                "the latest result" from "the highest number seen," while Rust collapses
                both into one map since AMOResult carries seq_num. The >= check in Rust
                correctly handles both the "stale duplicate" and "current in-flight retry" cases in one condition.
                So no, the Rust lab2 doesn't need a separate maxSequenceNum field — last_results
                already encodes all the same information.
                */

                // Handle all duplicate / stale requests (already executed requests)
                // Last_results is per client - each has a latest result
                if let Some(cached) = self.app.last_results.get(&amo_command.client) {
                    if cached.seq_num == amo_command.seq_num {
                        out.send(
                            from,
                            Msg::Reply(Reply {
                                result: ReplyResult::Amo(cached.clone()),
                                view: self.current_view.clone(),
                            }),
                        );
                        return;
                    }

                    // Older stale request: ignore.
                    if cached.seq_num > amo_command.seq_num {
                        return;
                    }
                }

                // If backup exists, first send backup the request (we don't execute until BackupReply)
                if self.backup_exists() {
                    let backup = self
                        .current_view
                        .backup
                        .clone()
                        .expect("backup_exists() was true but current_view.backup was None");
                    let backup_request = BackupRequest {
                        command: amo_command,
                        from_client: from,
                        view_num: self.current_view.view_num,
                    };
                    self.backup_request = Some(backup_request.clone());
                    out.send(backup, Msg::BackupRequest(backup_request.clone()));
                    out.set_timer(
                        TimerMsg::BackupRequestTimer(BackupRequestTimer { backup_request }),
                        BACKUP_REQUEST_MILLIS,
                        BACKUP_REQUEST_MILLIS,
                    );
                    return;
                }

                // If backup does not exist, execute.
                let amo_result = self.app.execute(amo_command);
                let r = Reply {
                    result: ReplyResult::Amo(amo_result),
                    view: self.current_view.clone(),
                };
                out.send(from, Msg::Reply(r));
            }
            Msg::ViewReply(vr) => {
                // todo!()
                /*
                - `Msg::ViewReply(vr)`: Update `self.current_view`.
                If this server just became primary with a new backup,
                initiate a state transfer: send `Msg::StateTransfer(StateTransfer { view_num, app: self.app.clone() })`
                to the backup and wait for `StateTransferAck` before serving requests.
                 */
                if vr.view.view_num == STARTUP_VIEWNUM || vr.view == self.current_view {
                    return;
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
                if self.iam_primary() && vr.view.primary.as_ref() == Some(&self.address) {
                    if let Some(br) = &self.backup_request {
                        // Execute if not already done, send result to client
                        if !self.app.already_executed(&br.command) {
                            let amo_result = self.app.execute(br.command.clone());
                            out.send(
                                br.command.client.clone(),
                                Msg::Reply(Reply {
                                    result: ReplyResult::Amo(amo_result),
                                    view: vr.view.clone(),
                                }),
                            );
                        }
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

                // 2. Primary fails - backup must take over as primary AND respond to client on original primary's request before proceeding
                // Pending backup request, I was backup, now I'm primary, must respond to client because we executed their command - Required for Test 18 to pass
                if self.iam_backup() && vr.view.primary.as_ref() == Some(&self.address) {
                    if let Some(br) = &self.backup_reply {
                        if !self.app.already_executed(&br.command) {
                            let amo_result = self.app.execute(br.command.clone());
                            out.send(
                                br.command.client.clone(),
                                Msg::Reply(Reply {
                                    result: ReplyResult::Amo(amo_result),
                                    view: vr.view.clone(),
                                }),
                            );
                        }
                    }
                }
                self.backup_reply = None;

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
                */

                // Update current view - this is the purpose of handleViewReply - to keep the current view up to date
                self.current_view = vr.view.clone();

                // 3. Backup exists - initiate new sync request - don't want to acknowledge new view until Sync completes
                // I am primary, either backup did not exist until now or I was backup and the previous primary failed
                if self.iam_primary() && self.backup_exists() {
                    let backup = self
                        .current_view
                        .backup
                        .clone()
                        .expect("backup_exists() was true but current_view.backup was None");
                    let sync_request = SyncRequest {
                        view_num: self.current_view.view_num,
                        app: self.app.clone(),
                    };
                    self.sync_request = Some(sync_request.clone());
                    out.send(backup, Msg::SyncRequest(sync_request.clone()));
                    out.set_timer(
                        TimerMsg::SyncTimer(SyncTimer { sync_request }),
                        SYNC_MILLIS,
                        SYNC_MILLIS,
                    );
                }
                /*
                if (iAmPrimary() && this.backupExists()) {
                    LOGGER.log(Level.FINER, this.address() + " performing SYNC with " + m.view().backup());
                    //System.out.println(this.address() + " performing SYNC with " + m.view().backup());
                    AMOApplication<Application> amoApp = new AMOApplication<>(this.app);
                    this.syncRequest = new SyncRequest(amoApp, m.view()); // This will overwrite any pending sync requests // Notice we use m.view() not this.currentView
                    this.send(this.syncRequest, m.view().backup());
                    this.set(new SyncTimer(this.syncRequest), SYNC_MILLIS);
                } */
            }
            Msg::BackupRequest(br) => {
                // todo!()
                // Do not perform backup until/unless we agree on view
                if br.view_num == self.current_view.view_num {
                    if !self.app.already_executed(&br.command) {
                        let command = br.command.clone();
                        self.app.execute(command);
                    }
                    // Always send BackupReply if views match, even for already-executed commands.
                    // If the primary's BackupRequestTimer retries due to message loss,
                    // we must reply again to avoid the primary hanging forever.
                    let backup_reply = BackupReply {
                        command: br.command.clone(),
                        view: self.current_view.clone(),
                    };
                    self.backup_reply = Some(backup_reply.clone());
                    out.send(from, Msg::BackupReply(backup_reply));
                }
                /*
                       if (request.view().equals(this.currentView)) { // Do not perform backup until/unless we agree on view
                           LOGGER.log(Level.FINER, this.address() + " received BACKUP request from " + sender);
                           if (!this.app.alreadyExecuted(request.amoCommand())) { // Ignore stale requests
                               this.backupReply = new BackupReply(request.amoCommand(), this.currentView); // Turn this on in case primary fails and need to complete request in handleViewChange
                               AMOResult amoResult = (AMOResult) this.app.execute(request.amoCommand()); // AMOApplication requires execution of AMOCommand not Command
                               LOGGER.log(Level.FINER, this.address() + " backup received reply from application for client: " + request.amoCommand().sender() + " with sequence number: " + amoResult.sequenceNum());
                               this.send(this.backupReply, sender);
                           }
                       } else { // Backup is the client of the primary - we don't respond to invalid requests
                           LOGGER.log(Level.FINER, this.address() + " receiving INVALID BACKUP request from " + sender);
                       }
                */
            }
            Msg::BackupReply(br) => {
                //todo!(); // Received by Primary
                // BackupRequest was made onHandleRequest; now need to send the actual result back to client
                /* "To sync up with the backup, the primary must send read operations
                (Get) as well as write operations (Puts/Appends) to the backup (if there
                is one), and must wait for the backup to reply before responding to the
                client. This mechanism prevent two servers from acting as primary (a
                "split brain"). An example: S1 is the primary and S2 is the backup. The
                ViewServer decides that S1 is dead (while S1 remains alive), and promotes
                S2 to be primary. If a client still has the outdated knowledge with S1 as
                the primary and sends it an operation, S1 will forward the operation to
                S2, and S2 will reply with an error indicating that it is no longer
                the backup (assuming S2 obtained the new view from the ViewServer).
                S1 can then return an error to the client indicating that S1 might no
                longer be the primary (reasoning that, since S2 rejected the operation,
                a new view must have been formed); the client can then ask the ViewServer
                for the correct primary (S2) and send it the operation."
                */
                // Backup complete, now execute the command on the local application, and return to client
                if br.view == self.current_view {
                    if !self.app.already_executed(&br.command) {
                        // Ignore stale requests
                        let command = br.command.clone();
                        let amo_result = self.app.execute(command.clone());
                        out.send(
                            command.client,
                            Msg::Reply(Reply {
                                result: ReplyResult::Amo(amo_result),
                                view: self.current_view.clone(),
                            }),
                        );
                    }
                    self.backup_request = None;
                } else if let Some(backup_request) = self.backup_request.clone() {
                    // In case view changed - don't want to send again
                    out.send(from, Msg::BackupRequest(backup_request.clone()));
                    out.set_timer(
                        TimerMsg::BackupRequestTimer(BackupRequestTimer { backup_request }),
                        BACKUP_REQUEST_MILLIS,
                        BACKUP_REQUEST_MILLIS,
                    );
                }
                /*
                           if (reply.view().equals(this.currentView)) {
                               if (!this.app.alreadyExecuted(reply.amoCommand())) { // Ignore stale requests
                                   LOGGER.log(Level.FINER,this.address() + " primary received backup ack and returning reply to " + reply.amoCommand().sender());
                                   AMOResult amoResult = (AMOResult) this.app.execute(reply.amoCommand()); // AMOApplication requires execution of AMOCommand not Command
                                   Reply r = new Reply(amoResult.result(), amoResult.sequenceNum(), this.currentView); // Pass only the Result back to client
                                   this.send(r, reply.amoCommand().sender());
                               }
                               this.backupRequest = null;
                           } else if (this.backupRequest != null) { // In case view changed - don't want to send again
                               this.send(this.backupRequest, sender);
                               this.set(new BackupRequestTimer(this.backupRequest), SYNC_MILLIS);
                           }
                       }
                */
            }
            Msg::SyncRequest(sr) => {
                //todo!()
                // Backup receives a sync request
                if sr.view_num == self.current_view.view_num {
                    // Do not perform backup until/unless we agree on view
                    if !self.is_synced {
                        self.app = sr.app;
                    }
                    self.is_synced = true;
                    out.send(
                        from,
                        Msg::SyncReply(SyncReply {
                            view_num: self.current_view.view_num,
                        }),
                    );
                }
                /*
                       // Backup receives a sync request
                       if (request.view().equals(this.currentView)) { // Do not perform backup until/unless we agree on view
                           LOGGER.log(Level.FINER, this.address() + " receiving SYNC request from " + sender);
                           if (!isSynced) { this.app = request.app(); }
                           this.isSynced = true;
                           this.send(new SyncReply(this.currentView), sender);
                       } else { // Backup is the client of the primary - we don't respond to invalid requests
                           LOGGER.log(Level.FINER, this.address() + " receiving INVALID SYNC request from " + sender);
                       }
                */
            }
            Msg::SyncReply(sr) => {
                // todo!()
                if sr.view_num == self.current_view.view_num {
                    self.sync_request = None; // Stops SyncTimer
                } else if let Some(pending_sync_request) = self.sync_request.clone() {
                    out.send(from, Msg::SyncRequest(pending_sync_request.clone()));
                    out.set_timer(
                        TimerMsg::SyncTimer(SyncTimer {
                            sync_request: pending_sync_request,
                        }),
                        SYNC_MILLIS,
                        SYNC_MILLIS,
                    );
                }
                /*
                       if (reply.view().equals(this.currentView)) {
                           this.syncRequest = null; // Stops SyncTimer
                       } else if (this.syncRequest != null) { // In case view changed and syncRequest expired - don't want to send again
                           this.send(this.syncRequest, sender);
                           this.set(new SyncTimer(syncRequest), SYNC_MILLIS);
                       }
                */
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::PingTimer(t) => {
                out.send(
                    self.view_server.clone(),
                    Msg::Ping(Ping {
                        view_num: self.current_view.view_num,
                    }),
                );
                out.set_timer(TimerMsg::PingTimer(t), PING_MS, PING_MS);
                //todo!()

                /* "A server should not talk to the ViewServer for every operation it
                receives, since that would put the ViewServer on the critical path
                for performance and fault-tolerance. Instead, servers should Ping the
                ViewServer periodically (once every PING_MILLIS) to learn about new views" */
                /* "When servers startup initially, they should Ping the ViewServer with
                ViewServer.STARTUP_VIEWNUM. After that they should Ping with the
                latest view number they've seen, unless they're primary for a view
                that has not yet started." */
                /*
                this.send(new Ping(this.getViewNum()), this.viewServer);
                this.set(new PingTimer(), PING_MILLIS); // Always reset - continuously ping for new views
                */
            }
            TimerMsg::SyncTimer(st) => {
                if self.sync_request.as_ref() == Some(&st.sync_request)
                    && let Some(backup) = self.current_view.backup.clone()
                {
                    out.send(backup, Msg::SyncRequest(st.sync_request.clone()));
                    out.set_timer(TimerMsg::SyncTimer(st), SYNC_MILLIS, SYNC_MILLIS);
                }
            }
            TimerMsg::BackupRequestTimer(bt) => {
                if self.backup_request.as_ref() == Some(&bt.backup_request)
                    && let Some(backup) = self.current_view.backup.clone()
                {
                    out.send(backup, Msg::BackupRequest(bt.backup_request.clone()));
                    out.set_timer(
                        TimerMsg::BackupRequestTimer(bt),
                        BACKUP_REQUEST_MILLIS,
                        BACKUP_REQUEST_MILLIS,
                    );
                }
            }
            _ => {}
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

    fn init(&mut self, out: &mut Out<Self>) {
        // todo!()
        out.send(self.view_server.clone(), Msg::GetView(GetView {}));
    }

    fn handle(&mut self, msg: Msg, _from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::Reply(reply) => {
                // todo!()
                if let Some(pending) = &self.pending {
                    match reply.result {
                        ReplyResult::Amo(amo_result) => {
                            // Only complete the active request for the expected sequence number.
                            if amo_result.seq_num == pending.seq_num {
                                self.pending = None; // No active request
                                self.result = Some(amo_result);
                            }
                        }
                        ReplyResult::InvalidView(_view) => {
                            // Ask ViewServer for the authoritative view.
                            out.send(self.view_server.clone(), Msg::GetView(GetView {}));
                            out.set_timer(
                                TimerMsg::ClientTimer(ClientTimer {
                                    seq_num: self.seq_num,
                                }),
                                CLIENT_RETRY_MS,
                                CLIENT_RETRY_MS,
                            );
                        }
                    }
                }

                /*
                if (this.request != null && this.sequenceNum == m.sequenceNum()) {

                    /* "The client should talk to the ViewServer (by sending a GetView
                    message) when it receives an error indicating outdated views." */

                    // Do not proceed with processing receipt unless view is current
                    // Invalid view
                    if (this.currentViewIsNull() || m.result() instanceof InvalidView) {
                        // TODO: Determine whether to turn this back on:
                        //|| m.view().viewNum() != this.getCurrentViewNum() // Check viewNum on each receive
                        // We don't want to do this in case view changes and primary reply is from a new view despite change in view client may not yet see

                        // Invalid view number
                        LOGGER.log(Level.FINER, this.address() + " handleReply received invalid view number: " + m.view());
                        this.send(new GetView(), this.viewServer);
                        // Need to try command again when we get new view - keep timer going, so we eventually complete request!!!
                        this.set(new ClientTimer(this.request), CLIENT_RETRY_MILLIS);
                        return;
                    }

                    // But now, we can send the request, ONLY after receiving the correct updated view FROM THE VIEWSERVER
                    //LOGGER.log(Level.FINER, this.address() + " handleReply received reply: " + m.result().toString() + ", Sequence number: " + m.sequenceNum() + ", view number: " + m.view().viewNum());
                    this.request = null; // No active request
                    this.reply = m;
                    notify();
                }
                */
            }
            Msg::ViewReply(vr) => {
                // todo!()
                if vr.view.view_num > self.current_view.view_num {
                    self.current_view = vr.view; // ViewServer cannot die - this response is always correct
                }
                /*
                if (!m.view().equals(this.currentView)) {
                    LOGGER.log(Level.FINER,this.address() + " handleViewReply received view number: " + m.view().viewNum());
                    this.currentView = m.view(); // ViewServer cannot die - this response is always correct
                }
                */
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        if let TimerMsg::ClientTimer(ct) = timer {
            // todo!()
            if self.pending.is_some() // Active Request
                && self.seq_num == ct.seq_num
            {
                // Ignore timers for stale requests (requests already served)

                /* "The client should talk to the ViewServer (by sending a GetView
                message) when the current primary seems to be dead (i.e., on ClientTimer)" */
                out.send(self.view_server.clone(), Msg::GetView(GetView {}));

                // Update request with current view in case current view has subsequently changed before resetting timer
                if let Some(pending) = self.pending.clone() {
                    self.pending = Some(AMOCommand {
                        client: self.address.clone(),
                        seq_num: self.seq_num,
                        command: pending.command.clone(),
                    });

                    if self.current_view.view_num > STARTUP_VIEWNUM
                        && let Some(primary) = self.current_view.primary.clone()
                    {
                        out.send(
                            primary,
                            Msg::Request(Request {
                                command: pending,
                                view: self.current_view.clone(),
                            }),
                        );
                    }

                    out.set_timer(
                        TimerMsg::ClientTimer(ClientTimer {
                            seq_num: self.seq_num,
                        }),
                        CLIENT_RETRY_MS,
                        CLIENT_RETRY_MS,
                    );
                }
            }
            /*
            if (this.request != null // Active Request
                    && this.sequenceNum == t.request().sequenceNum()) { // Ignore timers for stale requests (requests already served)

                /* "The client should talk to the ViewServer (by sending a GetView
                message) when the current primary seems to be dead (i.e., on ClientTimer)" */
                this.send(new GetView(), this.viewServer);

                // Update request with current view in case current view has subsequently changed before resetting timer
                this.request = new Request(this.request.command(), this.sequenceNum, this.currentView);

                // Don't keep resending command unless there is an updated valid view
                if (this.currentViewIsNull() || this.getCurrentViewNum() == STARTUP_VIEWNUM) { // SJE modified for part 2
                    this.set(new ClientTimer(this.request), CLIENT_RETRY_MILLIS);
                    return;
                }

                // Resend command and reset timer
                LOGGER.log(Level.FINER, this.address() + " onClientTimer resending: " + this.request.command());
                this.send(this.request, this.currentView.primary()); // Slight change from Project 2
                this.set(new ClientTimer(this.request), CLIENT_RETRY_MILLIS); // Make sure resetting the timer is always done last to avoid infinite loops - see project instructions
            }
            */
        }
    }
}

impl Client for PBClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, cmd: KvCommand, out: &mut Out<Self>) {
        // todo!()

        self.seq_num += 1;
        let amo_command = AMOCommand {
            client: self.address.clone(),
            seq_num: self.seq_num,
            command: cmd,
        };
        self.pending = Some(amo_command.clone());
        self.result = None;

        if self.current_view.view_num > STARTUP_VIEWNUM
            && let Some(primary) = self.current_view.primary.clone()
        {
            let request = Request {
                command: amo_command,
                view: self.current_view.clone(),
            };
            out.send(primary, Msg::Request(request));
        }

        out.set_timer(
            TimerMsg::ClientTimer(ClientTimer {
                seq_num: self.seq_num,
            }),
            CLIENT_RETRY_MS,
            CLIENT_RETRY_MS,
        );

        /*
        // Establish new command sequence
        this.sequenceNum += 1; // Increment sequenceNum only for first send (new command)
        this.request = new Request(command, this.sequenceNum, this.currentView);
        this.reply = null;
        //LOGGER.log(Level.FINER, this.address() + " sendCommand initiated for: " + command + ", sequence number: " + this.sequenceNum);

        // Do not send new command until/unless there is a known view
        if (this.currentViewIsNull() || this.getCurrentViewNum() == STARTUP_VIEWNUM) { // No known View yet on ViewServer
            this.set(new ClientTimer(this.request), CLIENT_RETRY_MILLIS);
            return;
        }

        // Proceed with sending command to primary server
        LOGGER.log(Level.FINER, this.address() + " sendCommand sending: " + command + ", sequence number: " + this.sequenceNum + ", view number: " + this.currentView.viewNum());
        this.send(this.request, this.currentView.primary());
        this.set(new ClientTimer(this.request), CLIENT_RETRY_MILLIS);
         */
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone().map(|r| r.result)
    }
}
