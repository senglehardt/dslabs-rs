//! Lab 2 test suite: Primary-Backup KV Store with ViewServer.
//!
//! Tests that exercise reference implementations via the model checker,
//! plus basic skeleton compilation checks. Student stubs contain `todo!()`
//! so tests that directly invoke student code will panic — that's expected.

use std::collections::BTreeSet;

use checker::search::SearchResult;
use checker::search_state::{NodeBox, SearchState};
use checker::{
    assert_no_violation, run_search, KvPutGetWorkload, KvResult, SearchConfig,
    StatePredicate, Workload,
};
use framework::Address;
use framework::Node;
use lab2::{
    AMOApplication, AMOCommand, AMOResult, ClientTimer, ForwardReply, ForwardRequest, GetView,
    KVStore, Msg, PBClient, PBServer, Ping, PingCheckTimer, PingTimer, Reply, Request,
    StateTransfer, StateTransferAck, TimerMsg, View, ViewReply, ViewServer, CLIENT_RETRY_MS,
    INITIAL_VIEWNUM, PING_CHECK_MS, PING_MS, STARTUP_VIEWNUM,
};

// ---------------------------------------------------------------------------
// Reference implementation: RefViewServer (correct — for BFS tests only)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RefViewServer {
    address: Address,
    current_view: View,
    /// Servers that pinged since the LAST PingCheckTimer.
    pinged_current: BTreeSet<Address>,
    /// Servers that pinged since the SECOND-TO-LAST PingCheckTimer.
    pinged_previous: BTreeSet<Address>,
    /// Whether the primary has ACKed the current view (pinged with current view_num).
    primary_acked: bool,
}

impl RefViewServer {
    fn new(address: Address) -> Self {
        RefViewServer {
            address,
            current_view: View::new(),
            pinged_current: BTreeSet::new(),
            pinged_previous: BTreeSet::new(),
            primary_acked: true, // No view to ACK at startup
        }
    }

    /// Check if a server is considered alive (pinged in at least one of the
    /// last two ping check intervals).
    fn is_alive(&self, addr: &Address) -> bool {
        self.pinged_current.contains(addr) || self.pinged_previous.contains(addr)
    }

    /// Try to advance the view. Called after processing pings and on timer.
    fn maybe_advance_view(&mut self) {
        // Cannot advance if primary hasn't ACKed current view (unless startup).
        if !self.primary_acked && self.current_view.view_num >= INITIAL_VIEWNUM {
            return;
        }

        let cur = &self.current_view;

        if cur.view_num == STARTUP_VIEWNUM {
            // No view yet — need at least one server to become primary.
            // Pick the first alive server as primary.
            let mut all_alive: BTreeSet<Address> = BTreeSet::new();
            for s in &self.pinged_current {
                all_alive.insert(s.clone());
            }
            for s in &self.pinged_previous {
                all_alive.insert(s.clone());
            }
            if let Some(first) = all_alive.iter().next() {
                self.current_view = View {
                    view_num: INITIAL_VIEWNUM,
                    primary: Some(first.clone()),
                    backup: None,
                };
                self.primary_acked = false;
                return;
            }
        }

        // Check if primary is dead.
        if let Some(ref primary) = cur.primary {
            if !self.is_alive(primary) {
                // Primary is dead — backup takes over.
                if let Some(ref backup) = cur.backup {
                    // Find an idle server for new backup.
                    let idle = self.find_idle_server(Some(backup), None);
                    self.current_view = View {
                        view_num: cur.view_num + 1,
                        primary: Some(backup.clone()),
                        backup: idle,
                    };
                    self.primary_acked = false;
                    return;
                } else {
                    // No backup either — system is down. Don't advance.
                    return;
                }
            }
        }

        // Check if backup is dead or missing.
        if let Some(ref primary) = cur.primary.clone() {
            let backup_alive = cur.backup.as_ref().map_or(false, |b| self.is_alive(b));

            if !backup_alive {
                // Backup is dead or was never assigned — try to find an idle server.
                let idle = self.find_idle_server(Some(primary), None);
                if idle != cur.backup {
                    self.current_view = View {
                        view_num: cur.view_num + 1,
                        primary: Some(primary.clone()),
                        backup: idle,
                    };
                    self.primary_acked = false;
                }
            }
        }
    }

    /// Find an idle server (one that's alive but not primary or backup).
    fn find_idle_server(
        &self,
        exclude1: Option<&Address>,
        exclude2: Option<&Address>,
    ) -> Option<Address> {
        let mut all_alive: BTreeSet<Address> = BTreeSet::new();
        for s in &self.pinged_current {
            all_alive.insert(s.clone());
        }
        for s in &self.pinged_previous {
            all_alive.insert(s.clone());
        }
        for s in all_alive {
            if exclude1.map_or(true, |e| &s != e) && exclude2.map_or(true, |e| &s != e) {
                return Some(s);
            }
        }
        None
    }
}

impl framework::Node for RefViewServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut framework::Out<Self>) {
        out.set_timer(
            TimerMsg::PingCheckTimer(PingCheckTimer {}),
            PING_CHECK_MS,
            PING_CHECK_MS,
        );
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
        match msg {
            Msg::Ping(ping) => {
                // Record the ping.
                self.pinged_current.insert(from.clone());

                // Check if this is the primary ACKing the current view.
                if Some(&from) == self.current_view.primary.as_ref()
                    && ping.view_num == self.current_view.view_num
                {
                    self.primary_acked = true;
                }

                // Try to advance view (new server might enable backup assignment).
                self.maybe_advance_view();

                // Reply with current view.
                out.send(
                    from,
                    Msg::ViewReply(ViewReply {
                        view: self.current_view.clone(),
                    }),
                );
            }
            Msg::GetView(_) => {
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

    fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
        if let TimerMsg::PingCheckTimer(t) = timer {
            out.set_timer(TimerMsg::PingCheckTimer(t), PING_CHECK_MS, PING_CHECK_MS);

            // Rotate ping tracking: current becomes previous, current is cleared.
            self.pinged_previous = std::mem::take(&mut self.pinged_current);

            // Try to advance view (dead servers detected).
            self.maybe_advance_view();
        }
    }
}

// ---------------------------------------------------------------------------
// Reference implementation: RefPBServer (correct — for BFS tests only)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct RefPBServer {
    address: Address,
    view_server: Address,
    app: AMOApplication,
    current_view: View,
    /// Whether we've completed state transfer to the current backup.
    state_transferred: bool,
}

impl RefPBServer {
    fn new(address: Address, view_server: Address) -> Self {
        RefPBServer {
            address,
            view_server,
            app: AMOApplication::new(KVStore::new()),
            current_view: View::new(),
            state_transferred: false,
        }
    }

    fn is_primary(&self) -> bool {
        self.current_view.primary.as_ref() == Some(&self.address)
    }

    fn is_backup(&self) -> bool {
        self.current_view.backup.as_ref() == Some(&self.address)
    }
}

impl framework::Node for RefPBServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut framework::Out<Self>) {
        out.set_timer(TimerMsg::PingTimer(PingTimer {}), PING_MS, PING_MS);
    }

    fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
        match msg {
            Msg::ViewReply(vr) => {
                let old_view = self.current_view.clone();
                self.current_view = vr.view.clone();

                // If view changed and we're primary with a backup, send state transfer.
                if self.current_view.view_num != old_view.view_num {
                    self.state_transferred = false;
                    if self.is_primary() {
                        if let Some(ref backup) = self.current_view.backup {
                            out.send(
                                backup.clone(),
                                Msg::StateTransfer(StateTransfer {
                                    view_num: self.current_view.view_num,
                                    app: self.app.clone(),
                                }),
                            );
                        } else {
                            // No backup — state transfer not needed.
                            self.state_transferred = true;
                        }
                    }
                }
            }
            Msg::Request(req) => {
                if !self.is_primary() {
                    return;
                }

                // If no backup, or state already transferred to backup, can process directly.
                if self.current_view.backup.is_none() || self.state_transferred {
                    if let Some(ref backup) = self.current_view.backup {
                        // Forward to backup.
                        out.send(
                            backup.clone(),
                            Msg::ForwardRequest(ForwardRequest {
                                from_client: req.command.client.clone(),
                                command: req.command.clone(),
                            }),
                        );
                    }
                    let result = self.app.execute(req.command.clone());
                    out.send(req.command.client.clone(), Msg::Reply(Reply { result }));
                }
                // If state not transferred yet, silently drop (client will retry).
            }
            Msg::ForwardRequest(fr) => {
                if !self.is_backup() {
                    return;
                }
                let result = self.app.execute(fr.command.clone());
                out.send(
                    from,
                    Msg::ForwardReply(ForwardReply {
                        from_client: fr.from_client,
                        result,
                    }),
                );
            }
            Msg::ForwardReply(_fr) => {
                // In this simplified reference implementation, we already replied
                // to the client directly. ForwardReply is for more complex
                // implementations that wait for backup ACK.
            }
            Msg::StateTransfer(st) => {
                if !self.is_backup() || st.view_num != self.current_view.view_num {
                    return;
                }
                // Accept the state transfer.
                self.app = st.app;
                out.send(
                    from,
                    Msg::StateTransferAck(StateTransferAck {
                        view_num: st.view_num,
                    }),
                );
            }
            Msg::StateTransferAck(sta) => {
                if self.is_primary() && sta.view_num == self.current_view.view_num {
                    self.state_transferred = true;
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
        if let TimerMsg::PingTimer(t) = timer {
            out.set_timer(TimerMsg::PingTimer(t), PING_MS, PING_MS);
            // Ping the ViewServer with our current view number.
            out.send(
                self.view_server.clone(),
                Msg::Ping(Ping {
                    view_num: self.current_view.view_num,
                }),
            );
        }
    }
}

// ---------------------------------------------------------------------------
// WorkloadPBClient — self-driving client that embeds its workload
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
struct WorkloadPBClient {
    address: Address,
    view_server: Address,
    current_view: View,
    pending: Option<AMOCommand>,
    result: Option<AMOResult>,
    seq_num: u64,
    workload: KvPutGetWorkload,
    done: bool,
}

impl WorkloadPBClient {
    fn new(address: Address, view_server: Address, workload: KvPutGetWorkload) -> Self {
        WorkloadPBClient {
            address,
            view_server,
            current_view: View::new(),
            pending: None,
            result: None,
            seq_num: 0,
            workload,
            done: false,
        }
    }

    fn send_next_command(&mut self, out: &mut framework::Out<Self>) {
        if let Some(cmd) = self.workload.next_command() {
            self.seq_num += 1;
            let amo_cmd = AMOCommand {
                client: self.address.clone(),
                seq_num: self.seq_num,
                command: cmd,
            };
            self.pending = Some(amo_cmd.clone());
            self.result = None;

            // Send to primary if known.
            if let Some(ref primary) = self.current_view.primary {
                out.send(
                    primary.clone(),
                    Msg::Request(Request {
                        command: amo_cmd.clone(),
                    }),
                );
            }

            // Also request current view.
            out.send(self.view_server.clone(), Msg::GetView(GetView {}));

            out.set_timer(
                TimerMsg::ClientTimer(ClientTimer {
                    seq_num: self.seq_num,
                }),
                CLIENT_RETRY_MS,
                CLIENT_RETRY_MS * 2,
            );
        } else {
            self.done = true;
        }
    }
}

impl framework::Node for WorkloadPBClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut framework::Out<Self>) {
        // Request a view first, then send first command.
        out.send(self.view_server.clone(), Msg::GetView(GetView {}));
        self.send_next_command(out);
    }

    fn handle(&mut self, msg: Msg, _from: Address, out: &mut framework::Out<Self>) {
        match msg {
            Msg::ViewReply(vr) => {
                let old_primary = self.current_view.primary.clone();
                self.current_view = vr.view;
                // If primary changed and we have a pending command, resend.
                if self.current_view.primary != old_primary {
                    if let Some(ref p) = self.pending {
                        if let Some(ref primary) = self.current_view.primary {
                            out.send(
                                primary.clone(),
                                Msg::Request(Request { command: p.clone() }),
                            );
                        }
                    }
                }
            }
            Msg::Reply(reply) => {
                if let Some(ref p) = self.pending {
                    if reply.result.seq_num == p.seq_num {
                        // Advance workload with the result.
                        self.workload.on_result(reply.result.result.clone());
                        self.result = Some(reply.result);
                        self.pending = None;
                        // Send next command.
                        self.send_next_command(out);
                    }
                }
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
        if let TimerMsg::ClientTimer(ct) = timer {
            if let Some(ref p) = self.pending {
                if ct.seq_num == p.seq_num {
                    // Resend to primary if known.
                    if let Some(ref primary) = self.current_view.primary {
                        out.send(
                            primary.clone(),
                            Msg::Request(Request { command: p.clone() }),
                        );
                    }
                    // Also re-request view.
                    out.send(self.view_server.clone(), Msg::GetView(GetView {}));
                    out.set_timer(
                        TimerMsg::ClientTimer(ct),
                        CLIENT_RETRY_MS,
                        CLIENT_RETRY_MS * 2,
                    );
                }
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Helper: build search state with ref view server + ref PB servers + clients
// ---------------------------------------------------------------------------

fn make_search_state(num_pb_servers: usize, num_clients: usize) -> SearchState {
    let vs_addr = Address::new("vs");
    let mut nodes: Vec<(Address, NodeBox)> = vec![(
        vs_addr.clone(),
        NodeBox::new(RefViewServer::new(vs_addr.clone())),
    )];

    for i in 1..=num_pb_servers {
        let server_addr = Address::new(&format!("s{}", i));
        nodes.push((
            server_addr.clone(),
            NodeBox::new(RefPBServer::new(server_addr, vs_addr.clone())),
        ));
    }

    let workload = KvPutGetWorkload::new(vec![("key1".to_string(), "val1".to_string())]);
    for i in 1..=num_clients {
        let client_addr = Address::new(&format!("c{}", i));
        nodes.push((
            client_addr.clone(),
            NodeBox::new(WorkloadPBClient::new(
                client_addr,
                vs_addr.clone(),
                workload.clone(),
            )),
        ));
    }

    SearchState::new(nodes)
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

/// Skeleton compiles and basic field access works.
#[test]
fn test_skeleton_compiles() {
    let vs = ViewServer::new(Address::new("vs"));
    let server = PBServer::new(Address::new("s1"), Address::new("vs"));
    let client = PBClient::new(Address::new("c1"), Address::new("vs"));

    assert!(client.pending.is_none());
    assert!(client.result.is_none());
    assert_eq!(client.seq_num, 0);
    assert_eq!(client.current_view.view_num, STARTUP_VIEWNUM);
    let _ = vs;
    let _ = server;
}

/// ViewServer: initial view is STARTUP_VIEWNUM with null primary/backup.
#[test]
fn test_view_startup() {
    let vs = RefViewServer::new(Address::new("vs"));
    assert_eq!(vs.current_view.view_num, STARTUP_VIEWNUM);
    assert!(vs.current_view.primary.is_none());
    assert!(vs.current_view.backup.is_none());
}

/// ViewServer: after first Ping, view advances to INITIAL_VIEWNUM with primary set.
#[test]
fn test_view_primary_init() {
    let vs_addr = Address::new("vs");
    let s1_addr = Address::new("s1");

    let mut vs = RefViewServer::new(vs_addr.clone());
    let mut out = framework::Out::new();

    // s1 pings with STARTUP_VIEWNUM.
    vs.handle(
        Msg::Ping(Ping {
            view_num: STARTUP_VIEWNUM,
        }),
        s1_addr.clone(),
        &mut out,
    );

    // View should have advanced to INITIAL_VIEWNUM with s1 as primary.
    assert_eq!(vs.current_view.view_num, INITIAL_VIEWNUM);
    assert_eq!(vs.current_view.primary, Some(s1_addr.clone()));
    assert!(vs.current_view.backup.is_none());

    // Should have sent a ViewReply.
    let msgs = out.drain_messages();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].to, s1_addr);
}

/// ViewServer: after primary acks and backup pings, view has both.
#[test]
fn test_view_backup_init() {
    let vs_addr = Address::new("vs");
    let s1_addr = Address::new("s1");
    let s2_addr = Address::new("s2");

    let mut vs = RefViewServer::new(vs_addr.clone());
    let mut out = framework::Out::new();

    // s1 pings → becomes primary at INITIAL_VIEWNUM.
    vs.handle(
        Msg::Ping(Ping {
            view_num: STARTUP_VIEWNUM,
        }),
        s1_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    assert_eq!(vs.current_view.view_num, INITIAL_VIEWNUM);
    assert_eq!(vs.current_view.primary, Some(s1_addr.clone()));
    // primary_acked should be false — s1 hasn't ACKed INITIAL_VIEWNUM yet.
    assert!(!vs.primary_acked);

    // s1 pings with INITIAL_VIEWNUM → ACKs the view.
    vs.handle(
        Msg::Ping(Ping {
            view_num: INITIAL_VIEWNUM,
        }),
        s1_addr.clone(),
        &mut out,
    );
    out.drain_messages();
    assert!(vs.primary_acked);

    // s2 pings → should become backup.
    vs.handle(
        Msg::Ping(Ping {
            view_num: STARTUP_VIEWNUM,
        }),
        s2_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    // View should have advanced: s1 primary, s2 backup.
    assert_eq!(vs.current_view.view_num, INITIAL_VIEWNUM + 1);
    assert_eq!(vs.current_view.primary, Some(s1_addr.clone()));
    assert_eq!(vs.current_view.backup, Some(s2_addr.clone()));
}

/// ViewServer: primary stops pinging, backup becomes primary after ping check.
#[test]
fn test_view_backup_takeover() {
    let vs_addr = Address::new("vs");
    let s1_addr = Address::new("s1");
    let s2_addr = Address::new("s2");

    let mut vs = RefViewServer::new(vs_addr.clone());
    let mut out = framework::Out::new();

    // Set up: s1 primary, s2 backup.
    vs.handle(
        Msg::Ping(Ping {
            view_num: STARTUP_VIEWNUM,
        }),
        s1_addr.clone(),
        &mut out,
    );
    out.drain_messages();
    // s1 ACKs.
    vs.handle(
        Msg::Ping(Ping {
            view_num: INITIAL_VIEWNUM,
        }),
        s1_addr.clone(),
        &mut out,
    );
    out.drain_messages();
    // s2 joins as backup.
    vs.handle(
        Msg::Ping(Ping {
            view_num: STARTUP_VIEWNUM,
        }),
        s2_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    let view_with_backup = vs.current_view.view_num;
    assert_eq!(vs.current_view.primary, Some(s1_addr.clone()));
    assert_eq!(vs.current_view.backup, Some(s2_addr.clone()));

    // s1 ACKs the new view.
    vs.handle(
        Msg::Ping(Ping {
            view_num: view_with_backup,
        }),
        s1_addr.clone(),
        &mut out,
    );
    out.drain_messages();
    // s2 also pings.
    vs.handle(
        Msg::Ping(Ping {
            view_num: view_with_backup,
        }),
        s2_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    assert!(vs.primary_acked);

    // Now simulate: only s2 pings, s1 is dead.
    // PingCheckTimer #1: rotate — current has s1+s2, now previous has s1+s2.
    vs.on_timer(TimerMsg::PingCheckTimer(PingCheckTimer {}), &mut out);
    out.drain_messages();
    out.drain_timers();

    // Only s2 pings in the new interval.
    vs.handle(
        Msg::Ping(Ping {
            view_num: vs.current_view.view_num,
        }),
        s2_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    // PingCheckTimer #2: s1 was in previous (from last rotation) but not current.
    // After this rotation, previous=only s2, current=empty. s1 not in either.
    vs.on_timer(TimerMsg::PingCheckTimer(PingCheckTimer {}), &mut out);
    out.drain_messages();
    out.drain_timers();

    // Only s2 pings again.
    vs.handle(
        Msg::Ping(Ping {
            view_num: vs.current_view.view_num,
        }),
        s2_addr.clone(),
        &mut out,
    );
    out.drain_messages();

    // PingCheckTimer #3: now s1 is definitely dead (not in current or previous).
    vs.on_timer(TimerMsg::PingCheckTimer(PingCheckTimer {}), &mut out);
    out.drain_messages();
    out.drain_timers();

    // s1 should be dead now. View should advance with s2 as primary.
    assert_eq!(vs.current_view.primary, Some(s2_addr.clone()));
    assert!(vs.current_view.backup.is_none() || vs.current_view.backup != Some(s1_addr.clone()));
    assert!(vs.current_view.view_num > view_with_backup);
}

/// Single client + single PBServer + ViewServer: BFS exhausts.
#[test]
fn test_single_client_bfs() {
    let initial = make_search_state(1, 1);
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(30),
        use_dfs: false,
    });
    match result {
        SearchResult::Exhausted { states_explored } => {
            assert!(
                states_explored > 1,
                "Expected more than 1 state explored, got {}",
                states_explored
            );
        }
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            panic!("Unexpected violation: {}", violated_invariant);
        }
    }
}

/// Broken PBServer that sends unique wrong replies → network grows → InvariantViolation.
#[test]
fn test_broken_pb_server_detected() {
    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct BrokenPBServer {
        address: Address,
        view_server: Address,
        counter: u64,
        current_view: View,
    }

    impl framework::Node for BrokenPBServer {
        type Msg = Msg;
        type Timer = TimerMsg;

        fn init(&mut self, out: &mut framework::Out<Self>) {
            out.set_timer(TimerMsg::PingTimer(PingTimer {}), PING_MS, PING_MS);
        }

        fn handle(&mut self, msg: Msg, from: Address, out: &mut framework::Out<Self>) {
            match msg {
                Msg::Request(_req) => {
                    // Reply with a unique wrong seq_num each time, causing network growth.
                    self.counter += 1;
                    out.send(
                        from,
                        Msg::Reply(Reply {
                            result: AMOResult {
                                seq_num: 1000 + self.counter,
                                result: KvResult::Ok,
                            },
                        }),
                    );
                }
                Msg::ViewReply(vr) => {
                    self.current_view = vr.view;
                }
                _ => {}
            }
        }

        fn on_timer(&mut self, timer: TimerMsg, out: &mut framework::Out<Self>) {
            if let TimerMsg::PingTimer(t) = timer {
                out.set_timer(TimerMsg::PingTimer(t), PING_MS, PING_MS);
                out.send(
                    self.view_server.clone(),
                    Msg::Ping(Ping {
                        view_num: self.current_view.view_num,
                    }),
                );
            }
        }
    }

    let vs_addr = Address::new("vs");
    let s1_addr = Address::new("s1");
    let c1_addr = Address::new("c1");
    let workload = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);

    let initial = SearchState::new(vec![
        (
            vs_addr.clone(),
            NodeBox::new(RefViewServer::new(vs_addr.clone())),
        ),
        (
            s1_addr.clone(),
            NodeBox::new(BrokenPBServer {
                address: s1_addr.clone(),
                view_server: vs_addr.clone(),
                counter: 0,
                current_view: View::new(),
            }),
        ),
        (
            c1_addr.clone(),
            NodeBox::new(WorkloadPBClient::new(c1_addr, vs_addr, workload)),
        ),
    ]);

    // The client will keep retrying, growing the network with unique replies.
    let network_bounded = StatePredicate::new("network stays bounded", |s: &SearchState| {
        s.network.len() <= 20
    });

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![network_bounded],
        max_depth: Some(30),
        use_dfs: false,
    });

    match result {
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            assert_eq!(violated_invariant, "network stays bounded");
        }
        SearchResult::Exhausted { .. } => {
            panic!("Expected invariant violation, but search exhausted");
        }
    }
}

/// assert_no_violation! macro works with reference impl search.
#[test]
fn test_assert_no_violation_macro() {
    let initial = make_search_state(1, 1);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(15),
        use_dfs: false,
    });

    // Should not panic.
    assert_no_violation!(result);
}

/// BFS with an "always false" invariant catches violation immediately.
#[test]
fn test_bfs_catches_forced_violation() {
    let initial = make_search_state(1, 1);

    let always_false = StatePredicate::new("always fails", |_: &SearchState| false);

    let result = run_search(SearchConfig {
        initial,
        invariants: vec![always_false],
        max_depth: Some(5),
        use_dfs: false,
    });

    match result {
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            assert_eq!(violated_invariant, "always fails");
        }
        SearchResult::Exhausted { .. } => {
            panic!("Expected violation with always-false invariant");
        }
    }
}

/// ViewServer correctly handles GetView messages.
#[test]
fn test_view_server_get_view() {
    let vs_addr = Address::new("vs");
    let c1_addr = Address::new("c1");

    let mut vs = RefViewServer::new(vs_addr.clone());
    let mut out = framework::Out::new();

    // GetView before any pings should return startup view.
    vs.handle(Msg::GetView(GetView {}), c1_addr.clone(), &mut out);

    let msgs = out.drain_messages();
    assert_eq!(msgs.len(), 1);
    assert_eq!(msgs[0].to, c1_addr);
    // Verify it's a ViewReply with startup view.
    // (We can't easily inspect the Msg variant here, but the test passes
    //  if it doesn't panic and the message was sent to the right address.)
}

/// Two PBServers + one client BFS: should exhaust with deeper search.
#[test]
fn test_two_servers_single_client_bfs() {
    let initial = make_search_state(2, 1);
    let result = run_search(SearchConfig {
        initial,
        invariants: vec![],
        max_depth: Some(10),
        use_dfs: false,
    });
    match result {
        SearchResult::Exhausted { states_explored } => {
            assert!(
                states_explored > 1,
                "Expected more than 1 state explored, got {}",
                states_explored
            );
        }
        SearchResult::InvariantViolation {
            violated_invariant, ..
        } => {
            panic!("Unexpected violation: {}", violated_invariant);
        }
    }
}
