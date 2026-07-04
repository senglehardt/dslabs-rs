//! PaxosServer — the Paxos consensus node (generic over Application).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;

use checker::KvCommand;
use framework::{Address, Command, Node, Out};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use crate::amo::{GenericAMOApplication, GenericAMOCommand, PaxosApp};
use crate::ballot::{Ballot, INITIAL_BALLOT_NUM};
use crate::kvstore::KVStore;
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;
use crate::{Adopted, Decide, HEARTBEAT_MS, HeartbeatReply, P1a, P1b, P2a, P2b, PAXOS_RETRY_MS, PValue, PaxosReply, PaxosRequest, Preempted, Propose};
use crate::{HeartbeatCheckTimer, PaxosCommand, HEARTBEAT_CHECK_MS, WINDOW};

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
// LogEntry — a single slot in the Paxos log
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct LogEntry<C: PaxosCommand> {
    pub status: PaxosLogSlotStatus,
    pub ballot: Option<Ballot>,
    pub command: Option<GenericAMOCommand<C>>,
}

// ---------------------------------------------------------------------------
// Commander and Scout State
// ---------------------------------------------------------------------------
// TODO: eventually migrate to threads, asynchronous mpsc, or some other isolated state management. For now, we can keep this state in the main server struct and just be careful to update it correctly in the handlers.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct CommanderState<C> {
    leader: Address,
    wait_for: BTreeSet<Address>,
    pvalue: PValue<C>,
    /*
    ballot: Ballot,
    slot: u64,
    command: GenericAMOCommand<C>,
    */
}

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct ScoutState<C> {
    leader: Address,
    ballot: Option<Ballot>,
    wait_for: BTreeSet<Address>,
    pvalues: BTreeSet<PValue<C>>
}

// ---------------------------------------------------------------------------
// GenericPaxosServer — student stub (generic over Application)
// ---------------------------------------------------------------------------
// TODO: Notice that server type must be hashable because of framework::Node trait definition; confirm this is necessary and remove if possile; ideally we would use hashmaps below, which is not currently possible
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericPaxosServer<A: PaxosApp> {
    pub address: Address,
    pub servers: Vec<Address>,

    // Replica state
    pub app: GenericAMOApplication<A>,
    // TODO: students add fields here for Paxos state (ballot, log, etc.)
    pub slot_in: u64,
    pub slot_out: u64,
    pub requests: BTreeSet<PaxosRequest<A::Command>>,
    pub replica_proposals: BTreeMap<u64, GenericAMOCommand<A::Command>>,
    pub decisions: BTreeMap<u64, GenericAMOCommand<A::Command>>,

    // Acceptor state
    pub ballot_acceptor: Option<Ballot>,
    pub accepted: BTreeSet<PValue<A::Command>>,

    // Leader State
    pub active: bool,
    pub leader_proposals: BTreeMap<u64, GenericAMOCommand<A::Command>>,
    pub ballot_leader: Option<Ballot>,
    pub active_leader_ballot: Option<Ballot>, // Ballot of the active leader

    // TODO: Consider creating threads for Commander and Scout
    // Scout state
    pub scout_sequence_num: u64,
    pub scout_state: BTreeMap<u64, ScoutState<A::Command>>, // scout_sequence_num -> scout state (leader, wait_for, pvalues)

    // Commander state
    pub commander_sequence_num: u64,
    pub commander_state: BTreeMap<u64, CommanderState<A::Command>>, // commander_sequence_num -> commander state (leader, wait_for)

    pub leaders: Vec<Address>, // Determine if we need this
    pub log: BTreeMap<u64, LogEntry<A::Command>>,
    pub followers_executed_through: BTreeMap<Address, u64>, // Track each follower's executed_through for GC

    // Leader-liveness failure detector. `heartbeat_seen_since_check` is the edge a
    // HeartbeatCheckTimer tick consumes; `missed_heartbeat_checks` accumulates only
    // across CONSECUTIVE ticks that saw no heartbeat (reset to 0 on any heartbeat).
    // Election fires when it reaches MISSED_HEARTBEAT_THRESHOLD (rationale on the const).
    pub heartbeat_seen_since_check: bool,
    pub missed_heartbeat_checks: u8,
}

// A follower suspects the leader is dead only after this many CONSECUTIVE
// HeartbeatCheckTimer ticks (each HEARTBEAT_CHECK_MS apart) pass with no heartbeat.
//
// Why a threshold instead of electing on the first miss?
//   The leader heartbeats every HEARTBEAT_MS (25ms), i.e. ~4 heartbeats per 100ms
//   check window. Several lab tests inject 20% message loss. Electing on a single
//   missed check means any follower that happens to lose its handful of heartbeats
//   in one window would bump its ballot and preempt a perfectly healthy leader,
//   causing needless leadership churn (and extra Prepare/Promise traffic that the
//   message-count test budgets against). Requiring two consecutive empty windows
//   makes a false positive require losing EVERY heartbeat across ~200ms, whose
//   probability under independent 20% loss is negligible, while still detecting a
//   genuinely dead leader within ~200-300ms — far inside the multi-second test
//   timeouts. This is the standard "phi/φ-accrual style" failure-detector trade-off:
//   detection latency vs. false-positive rate, tuned via a miss threshold.
const MISSED_HEARTBEAT_THRESHOLD: u8 = 2;

impl<A: PaxosApp> GenericPaxosServer<A> {
    pub fn new(address: Address, servers: Vec<Address>, app: A) -> Self {
        GenericPaxosServer {
            address: address.clone(),
            servers: servers.clone(),

            // Replica State
            app: GenericAMOApplication::new(app),
            slot_in: 1, // Relates to proposals
            slot_out: 1, // Relates to decisions
            requests: BTreeSet::new(),
            replica_proposals: BTreeMap::new(),
            decisions: BTreeMap::new(),

            // Acceptor State
            accepted: BTreeSet::new(),
            ballot_acceptor: None,

            // Leader State
            active: false,
            leader_proposals: BTreeMap::new(),
            ballot_leader: Some(Ballot { seq_num: INITIAL_BALLOT_NUM, address: address.clone() }),
            active_leader_ballot: None, // Ballot of the active leader

            // Scout State
            scout_sequence_num: 0,
            scout_state: BTreeMap::new(), // scout_sequence_num -> scout state (leader, wait_for, pvalues)

            // Commander State
            commander_sequence_num: 0,
            commander_state: BTreeMap::new(), // commander_sequence_num -> commander state (leader, wait_for)

            log: BTreeMap::new(),
            leaders: servers,
            followers_executed_through: BTreeMap::new(),
            heartbeat_seen_since_check: false,
            missed_heartbeat_checks: 0,
        }
    }

    /// Status of a log slot. Returns Empty if unknown.``
    pub fn status(&self, log_slot_num: u64) -> PaxosLogSlotStatus {
        self.log
            .get(&log_slot_num)
            .map(|entry| entry.status.clone())
            .unwrap_or(PaxosLogSlotStatus::Empty)
    }

    /// First slot NOT yet garbage-collected. Default: 1.
    /// Returns the lowest slot number that still exists in the log — i.e., the first slot that
    /// hasn't been garbage-collected. In Multi-Paxos, once a slot is executed and all replicas
    /// have confirmed they've learned it, it can be "cleared" (discarded) to reclaim memory.
    /// This is sometimes called the GC frontier. With 1-based slot numbering,
    /// default is 1 because no slots have been cleared.
    pub fn first_non_cleared(&self) -> u64 {
        // Minimum key that has not cleared
        self.log
            .iter()
            .find(|(_, entry)| entry.status != PaxosLogSlotStatus::Cleared)
            .map(|(&slot, _)| slot)
            .unwrap_or(1)
    }

    /// Last non-empty slot. Default: 0.
    /// Returns the highest slot number that has any state — Accepted, Chosen, or Cleared.
    /// Slots beyond this are truly Empty (never touched). The checker uses this to know the
    /// extent of your log. Even with 1-based slots, default is 0 when the log
    /// is empty (i.e., "no non-empty slot yet").
    pub fn last_non_empty(&self) -> u64 {
        self.log.keys().next_back().copied().unwrap_or(0)
    }

    /// Propose a new command from a client request.
    ///
    /// Assigns the command to the next available slot (`slot_in`) and sends
    /// `Accept` messages to initiate Phase 2. Respects the `WINDOW` bound:
    /// no new proposals are made while `slot_in >= slot_out + WINDOW`.
    ///
    /// Called from the `PaxosRequest` handler (and again after each `Decide`)
    /// to drain pending requests into the proposal pipeline.
    pub fn propose(&mut self, out: &mut Out<Self>) {
        // while slot_in < slot_out + WINDOW ∧ ∃c ∈ requests
        while self.slot_in < self.slot_out + WINDOW && !self.requests.is_empty() {
            // Reconfig check: if slot_in-WINDOW was a reconfig, update leaders.
            // `saturating_sub` is safe: slot 0 is never in `decisions`.
            if let Some(decided) = self.decisions.get(&self.slot_in.saturating_sub(WINDOW)) {
                if let Some(new_servers) = decided.command.reconfig_servers() {
                    self.leaders = new_servers.into_iter().collect();
                }
            }

            // if ∄c' : ⟨slot_in, c'⟩ ∈ decisions — only propose if not already decided.
            if !self.decisions.contains_key(&self.slot_in) {
                let request = self.requests.pop_first().unwrap();
                let command = request.command;
                let slot = self.slot_in; // capure value to use in both proposals and send to leader
                self.replica_proposals.insert(slot, command.clone());
                // Send Propose to the known leader only (ballot_leader.address).
                // Broadcasting to all servers causes O(n) Propose messages per command
                // and triggers O(n) redundant commanders. Fall back to full broadcast
                // only if we have no leader hint yet.
                let targets: Vec<Address> = match &self.ballot_leader {
                    Some(b) => vec![b.address.clone()],
                    None => self.leaders.iter().cloned().collect(),
                };
                for leader in targets {
                    out.send(leader, GenericMsg::Propose(Propose { slot, command: command.clone() }));
                }
            }

            // slot_in always increments, whether or not we proposed.
            self.slot_in += 1;
        }
    }

    pub fn perform(&mut self, amo_cmd: GenericAMOCommand<A::Command>, out: &mut Out<Self>) {
        let is_duplicate = self.decisions.iter().any(|(slot, decided)| {
            *slot < self.slot_out
                && decided.client == amo_cmd.client
                && decided.seq_num == amo_cmd.seq_num
        });

        if is_duplicate || amo_cmd.command.reconfig_servers().is_some() {
            self.slot_out += 1;
            return;
        }

        let result = self.app.execute(amo_cmd.clone());
        self.slot_out += 1;
        out.send(amo_cmd.client, GenericMsg::PaxosReply(PaxosReply { result }));
    }

    pub fn broadcast_other_servers(&self, msg: GenericMsg<A::Command, A::Result>, out: &mut Out<Self>) {
        for server in &self.servers {
            if *server != self.address {
                out.send(server.clone(), msg.clone());
            }
        }
    }

    fn heartbeat_check_delay_ms(&self) -> (u64, u64) {
        // Every server uses the SAME jittered check WINDOW: [CHECK, 2*CHECK]. The runner
        // draws a seeded-random delay inside this range, so different servers' check timers
        // fire at different times and the FIRST one to miss becomes the election candidate —
        // i.e. the initial leader is effectively random rather than a fixed highest-address
        // pick. Concurrent dueling elections are still prevented by two mechanisms:
        //   (a) MISSED_HEARTBEAT_THRESHOLD — a follower elects only after consecutive empty
        //       windows, so transient loss can't trigger a needless election; and
        //   (b) Preempted does NOT re-spawn a scout — a preempted candidate adopts the higher
        //       ballot and waits, so even simultaneous elections converge to one winner.
        (HEARTBEAT_CHECK_MS, 2 * HEARTBEAT_CHECK_MS)
    }

    pub fn spawn_scout(&mut self, out: &mut Out<Self>) {
        self.scout_sequence_num += 1;
        self.scout_state.insert(self.scout_sequence_num, ScoutState {
            leader: self.address.clone(),
            wait_for: self.servers.iter().cloned().collect(),
            ballot: self.ballot_leader.clone(),
            pvalues: BTreeSet::new(),
        });
        for server in &self.servers {
            let message = P1a {
                scout_sequence_num: self.scout_sequence_num,
                ballot: self.ballot_leader.clone().unwrap()
            };
            out.send(
                server.clone(),
                GenericMsg::Prepare(message),
            );
        // TODO: fix this send to not send to oneself or consider broadcast
        }
    }
    /*
    private void startPhase1Scout() { // Leader Election
        this.waitforScout.clear(); // Each follower should only have 1 leader election going on at the same time
        this.waitforScout = new HashSet<>(Arrays.asList(this.servers));
        this.scoutPvalues = new HashSet<>();
        BallotRequestP1a request = new BallotRequestP1a(
                this.ballotLeader); // This ballot is used as the original spawning value in the Scout temp environment
        this.broadcastOtherServers(request); // Scout sends P1a request to all acceptors
        set(new P1ARequestTimer(request), P1A_REQUEST_MILLIS);
        this.handleBallotRequestP1a(request, this.address());
    }
    */

    // Convert ballot/slot/command to PValue
    pub fn spawn_commander(&mut self, ballot: &Ballot, slot_num: &u64, command: &GenericAMOCommand<A::Command>, out: &mut Out<Self>) {
        self.commander_sequence_num += 1;
        self.commander_state.insert(
            self.commander_sequence_num,
            CommanderState {
                leader: self.address.clone(),
                wait_for: self.servers.iter().cloned().collect(),
                pvalue: PValue {
                    ballot: ballot.clone(),
                    slot: *slot_num,
                    command: command.clone(),
                },
            }
        );
        let p2a = P2a {
            commander_sequence_num: self.commander_sequence_num,
            pvalue: PValue {
                ballot: ballot.clone(),
                slot: *slot_num,
                command: command.clone(),
            },
        };
        let state 
            = self.commander_state.get_mut(&self.commander_sequence_num).unwrap();
        for server in &self.servers {
            out.send(server.clone(), GenericMsg::Accept(p2a.clone()));
            state.wait_for.insert(server.clone());
        }
        /*
        this.commanderSequenceNum++; // We can replace this with slotNum in this function
        this.waitforCommander.put(this.commanderSequenceNum, new HashSet<>(Arrays.asList(this.servers)));
        BallotRequestP2a request = new BallotRequestP2a(
                this.ballotLeader, slotNum, command, // These are used as the original spawning values in the Commander temp environment
                this.commanderSequenceNum);
        this.broadcastOtherServers(request); // Commander sends P2a request to all acceptors
        set(new P2ARequestTimer(request), P2A_REQUEST_MILLIS);
        this.handleBallotRequestP2a(request, this.address()); // Broadcast before calling own method
        */
    }
}

impl<A: PaxosApp> Node for GenericPaxosServer<A> {
    type Msg = GenericMsg<A::Command, A::Result>;
    type Timer = TimerMsg;

    fn init(&mut self, out: &mut Out<Self>) {
        let (min, max) = self.heartbeat_check_delay_ms();
        out.set_timer(
            TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer {}),
            min,
            max,
        );
        // Random first leader: NO server scouts immediately. Each arms its check timer with
        // a jittered [CHECK, 2*CHECK] window; whichever fires first without having seen a
        // heartbeat elects. The seeded-random delay makes that order vary per run-seed, so the
        // initial leader is not a fixed highest-address pick. Two leaders rarely race, and if
        // they do, ballot tiebreak + no-rescout-on-Preempt converge to one without leapfrog.
    }

    fn handle(
        &mut self,
        msg: GenericMsg<A::Command, A::Result>,
        from: Address,
        out: &mut Out<Self>,
    ) {
        match msg {
            // ---------------------------------------------------------------
            // This server is acting as: Replica
            // ---------------------------------------------------------------
            GenericMsg::PaxosRequest(request) => {
                // Receiver: Replica. Sender: Client.
                // A new client command arrives; add to requests and call propose().
                // Forward client requests - Speeds things up (potentially) for test 16
                if !self.active { // Is Follower
                    if self.active_leader_ballot.is_some() { // Starts as None in init()
                        out.send(self.active_leader_ballot.as_ref().unwrap().address.clone(), GenericMsg::PaxosRequest(request.clone()));
                    }
                    return; // Followers drop client requests
                }
                // The following significantly reduces the number of messages sent
                if self.replica_proposals.values().any(|proposed| proposed.client == request.command.client && proposed.seq_num == request.command.seq_num) {
                    return;
                }
                if self.app.already_executed(&request.command) {
                    return;
                }
                if self.decisions.values().any(|decided| decided.client == request.command.client && decided.seq_num == request.command.seq_num) {
                    return;
                }
                
                info!("[{}] Replica: PaxosRequest from {}", self.address, from);

                self.requests.insert(request);
                self.propose(out);
            }
            GenericMsg::Decide(decide) => {
                // Receiver: Replica. Sender: Leader.
                // A slot is chosen; execute the command and reply to the client.
                info!("[{}] Replica: Decide from {}", self.address, from);
                /*
                // Reconfig commands bypass the AMO application layer — the replica Decide handler (when you implement it)
                // should call cmd.command.reconfig_servers() and update self.leaders instead of calling self.app.execute().
                if decide.command.command.reconfig_servers().is_some() {
                    // TODO: Come back to this and confirm this matches the spirit of the paper PMMC
                    self.leaders = decide.command.command.reconfig_servers().unwrap().into_iter().collect();
                    if !self.leaders.contains(&self.address) {
                        // PMMC: exit() — server is reconfigured out of the cluster.
                        self.active = false;
                        return;
                    }
                }
                */
                self.decisions.insert(decide.slot, decide.command.clone());

                /*
                this.paxosLOG.put(m.slotNum(), CHOSEN);
                */

                while let Some(decided_cmd) = self.decisions.get(&self.slot_out).cloned() {
                    if let Some(proposed_cmd) = self.replica_proposals.remove(&self.slot_out) {
                        if proposed_cmd != decided_cmd {
                            // Displaced by a different leader's decision — re-queue for later proposal.
                            self.requests.insert(PaxosRequest {
                                command: proposed_cmd,
                            });
                        }
                    }
                    self.perform(
                        decided_cmd,
                        out,
                    );
                }
                self.propose(out);
            }

            // ---------------------------------------------------------------
            // This server is acting as: Leader
            // ---------------------------------------------------------------
            GenericMsg::Propose(propose) => {
                // Receiver: Leader. Sender: Replica.
                // A Replica has assigned slot `propose.slot` to a command.
                // Initiate Phase 2 by broadcasting PValue (p2a) to all acceptors.
                
                if !self.active {
                    return;
                }
                info!(
                    "[{}] Leader: Propose (slot {}) from {}",
                    self.address, propose.slot, from
                );

                if !self.leader_proposals.contains_key(&propose.slot) {
                    self.leader_proposals.insert(propose.slot, propose.command.clone());
                    
                    if self.active {
                        // Spawn commander - broadcast Accepted(P2b) to all acceptors
                        self.spawn_commander(
                            &self.ballot_leader.clone().unwrap(),
                            &propose.slot,
                            &propose.command,
                            out,
                        );
                    }
                }
            }
            GenericMsg::Adopted(adopted) => {
                info!("[{}] Leader: Adopted (ballot {}) from {}", self.address, adopted.ballot.seq_num, from);
                if let Some(ballot_leader) = self.ballot_leader.as_ref() {
                    if *ballot_leader == adopted.ballot {
                        self.scout_state.clear();

                        let mut max: HashMap<u64, u64> = HashMap::new();
                        for pvalue in adopted.accepted {
                            let ballot_num = max.get(&pvalue.slot);
                            if ballot_num.is_none() || ballot_num.unwrap() < &pvalue.ballot.seq_num {
                                max.insert(pvalue.slot, pvalue.ballot.seq_num);
                                self.leader_proposals.insert(pvalue.slot, pvalue.command.clone());
                                


                                /*
                                // VERY IMPORTANT: When a new leader is adopted, we need to
                                // ensure we catch up their logs with any ACCEPTED pvalues
                                PaxosLogSlotStatus status = this.status(pv.slot_num());
                                if (!status.equals(CHOSEN)) {
                                    this.decisions.put(pv.slot_num(), pv.amoCommand());
                                    this.paxosLOG.put(pv.slot_num(), ACCEPTED);
                                }
                                */
                            }
                        }
                        let slots: Vec<_> = self.leader_proposals.keys().copied().collect();
                        let ballot = self.ballot_leader.clone().unwrap();
                        let proposals = self.leader_proposals.clone();
                        for sn in slots {
                            self.spawn_commander(
                                &ballot,
                                &sn,
                                proposals.get(&sn).unwrap(),
                                out,
                            );
                        }
                        self.active = true;

                        self.active_leader_ballot = Some(adopted.ballot.clone());

                        // Drain any pending client requests immediately so they enter
                        // Phase 2 under the new ballot without waiting for the client to retry.
                        self.propose(out);
                        out.set_timer(TimerMsg::HeartbeatTimer(crate::HeartbeatTimer), HEARTBEAT_MS, HEARTBEAT_MS);
                        out.set_timer(TimerMsg::PaxosTimer(crate::PaxosTimer), PAXOS_RETRY_MS, PAXOS_RETRY_MS);
                    }
                }
            }
            GenericMsg::Preempted(preempted) => {
                info!("[{}] Leader: Preempted by ballot {} from {}", self.address, preempted.ballot_leader.seq_num, from);
                if let Some(ballot) = self.ballot_leader.as_ref() {
                    if preempted.ballot_leader > *ballot {
                        self.active = false;

                        self.active_leader_ballot = Some(preempted.ballot_leader.clone());

                        // Reclaim orphaned proposals: any slots proposed but not yet
                        // decided are re-queued so the next leader can re-propose them.
                        // Without this, commands are silently dropped on leadership change.
                        self.commander_state.clear();
                        for cmd in self.replica_proposals.values().cloned() {
                            self.requests.insert(PaxosRequest { command: cmd });
                        }
                        self.replica_proposals.clear();
                        self.leader_proposals.clear();

                        // [Change 1] Deviation from PMMC: do not spawn a scout immediately.
                        // PMMC spawns a scout on every Preempted, but in a concurrent system
                        // this causes a leapfrog cascade where each server immediately re-scouts
                        // at a higher ballot, preempting the next, with no convergence. Instead,
                        // we update the ballot and let HeartbeatCheckTimer trigger re-election
                        // only when no heartbeat arrives within the timeout window.
                        self.ballot_leader = Some(Ballot {
                            seq_num: preempted.ballot_leader.seq_num + 1,
                            address: self.address.clone(),
                        });
                    }
                }
            }
            // Scout
            GenericMsg::Promise(mut p1b) => {
                // Receiver: Leader. Sender: Acceptor. (Received p1b)
                // Response to our Prepare (p1a). Carries already-accepted pvalues
                // so we can compute pmax before starting Phase 2.
                info!("[{}] Leader: Promise (p1b) from {}", self.address, from);
                
                if let Some(ballot_leader) = self.ballot_leader.as_ref() {
                    if *ballot_leader == p1b.ballot
                        && self
                            .scout_state
                            .get(&p1b.scout_sequence_num)
                            .map(|state| state.wait_for.contains(&from))
                            .unwrap_or(false)
                    {
                        let state 
                            = self.scout_state.get_mut(&p1b.scout_sequence_num).unwrap();
                        state.pvalues.append(&mut p1b.accepted);
                        state.wait_for.remove(&from);
                        if (state.wait_for.len() as f64) < (self.servers.len() as f64) / 2.0 {
                            // Quorum of promises received — pmax is now in self.scout_pvalues.
                            // TODO: Send adopted message to self to trigger Phase 2 with the pmax information.
                            out.send(
                                state.leader.clone(), //self.address.clone(), // Technically these are the same
                                GenericMsg::Adopted(Adopted {
                                    ballot: state.ballot.clone().unwrap(),
                                    accepted: state.pvalues.clone(),
                                }),
                            );
                            self.scout_state.remove(&p1b.scout_sequence_num);
                        }
                    } else {
                        // state might be None if stale message arrives or scout state was already removed after quorum; in either case, we can ignore the message.
                        if let Some(state) = self.scout_state.get_mut(&p1b.scout_sequence_num) {
                            if p1b.ballot > *ballot_leader {
                                out.send(
                                    state.leader.clone(), //self.address.clone(), // Technically these are the same
                                    GenericMsg::Preempted(Preempted {
                                        ballot_leader: p1b.ballot,
                                    }),
                                );
                            }
                        }
                    }
                }
            }
            // Commander
            GenericMsg::Accepted(p2b) => {
                info!("[{}] Leader: Accepted (p2b) from {}", self.address, from);
                if let Some(state) = self.commander_state.get_mut(&p2b.commander_sequence_num) {
                    if state.pvalue.ballot == p2b.ballot
                        && state.wait_for.contains(&from)
                    {
                        state.wait_for.remove(&from);
                        if (state.wait_for.len() as f64) < (self.servers.len() as f64) / 2.0 {
                            let decide = GenericMsg::Decide(Decide {
                                slot: state.pvalue.slot,
                                command: state.pvalue.command.clone(),
                            });
                            self.commander_state.remove(&p2b.commander_sequence_num);
                            for r in self.servers.clone() {
                                out.send(r, decide.clone());
                            }
                        }
                    } else if p2b.ballot > state.pvalue.ballot {
                        // Remove the commander before sending Preempted so that any subsequent
                        // P2b replies for the same slot don't each generate another Preempted
                        // message, which would cascade-bump ballot_leader on every arrival.
                        self.commander_state.remove(&p2b.commander_sequence_num);
                        out.send(
                            self.address.clone(),
                            GenericMsg::Preempted(Preempted { ballot_leader: p2b.ballot }),
                        );
                    }
                }
            }
            GenericMsg::HeartbeatReply(_heartbeat_reply) => {
                // Receiver: Leader. Sender: Server.
                // Acknowledgement of our Heartbeat ping; confirms liveness.
                info!("[{}] Leader: HeartbeatReply from {} (executed_through: {})", self.address, from, _heartbeat_reply.executed_through);
                if self.active {
                    // Check if the heartbeat reply is for our current ballot
                    if let Some(ballot) = &self.ballot_leader {
                        if _heartbeat_reply.ballot == *ballot {
                            // Track this follower's executed_through for garbage collection
                            self.followers_executed_through.insert(from.clone(), _heartbeat_reply.executed_through);
                        }
                    }
                }
                /* The leader can now use followers_executed_through to compute
                the minimum executed slot across all followers, which is the watermark for garbage collection */
            }

            // ---------------------------------------------------------------
            // This server is acting as: Acceptor
            // ---------------------------------------------------------------
            GenericMsg::Prepare(p1a) => {
                // Receiver: Acceptor. Sender: Leader. (Received p1a)
                // Leader is claiming ballot `prepare.ballot`.
                // Reply with Promise (p1b) if ballot > our current promise.
                
                info!("[{}] Acceptor: Received Prepare (p1a) from {}", self.address, from);
                let should_update = match &self.ballot_acceptor {
                    None => true,
                    Some(current) => p1a.ballot > *current,
                };
                if should_update {
                    self.ballot_acceptor = Some(p1a.ballot.clone());
                }
                if let Some(ballot) = self.ballot_acceptor.clone() {
                    let p1b = P1b {
                        scout_sequence_num: p1a.scout_sequence_num,
                        ballot,
                        accepted: self.accepted.clone(),
                    };
                    out.send(from, GenericMsg::Promise(p1b));
                }
            }
            GenericMsg::Accept(p2a) => {
                // Receiver: Acceptor. Sender: Leader. (Received p2a)
                // Leader proposes a command for a slot under `accept.ballot`.
                // Reply with Accepted (p2b) if ballot >= our current promise.
                info!("[{}] Acceptor: Received PValue (p2a) from {}", self.address, from);
                let current = self.ballot_acceptor.get_or_insert_with(|| p2a.pvalue.ballot.clone());
                if p2a.pvalue.ballot >= *current {
                    self.accepted.insert(p2a.pvalue.clone());

                    /*
                    // VERY IMPORTANT: Can't mark slot as ACCEPTED in paxosLOG if there
                    // is a previous empty slot at the leader; newly elected leaders
                    // must be caught up with any accepted in handleAdopted
                    /* Mark decision as ACCEPTED, PMCC: "When an acceptor adds pv to accepted, we say that acceptor accepts pv */
                    PaxosLogSlotStatus status = this.status(m.slotNum());
                    if (!status.equals(CHOSEN)) {
                        this.decisions.put(m.slotNum(), m.amoCommand());
                        this.paxosLOG.put(m.slotNum(), ACCEPTED);
                    }
                    */
                }
                let p2b = P2b {
                    commander_sequence_num: p2a.commander_sequence_num,
                    ballot: current.clone(),
                    slot: p2a.pvalue.slot,
                };
                out.send(from, GenericMsg::Accepted(p2b));
            }

            // ---------------------------------------------------------------
            // This server is acting as: Server (leader stability)
            // ---------------------------------------------------------------
            GenericMsg::Heartbeat(heartbeat) => {
                // Receiver: Server. Sender: Leader.
                // Periodic liveness ping from the active leader.
                // Reply with HeartbeatReply; detect failure via HeartbeatCheckTimer.
                
                info!("[{}] Server: Heartbeat from {}", self.address, from);
                if let Some(ballot) = self.ballot_leader.as_ref() {
                    if heartbeat.ballot >= *ballot {
                        self.ballot_leader = Some(heartbeat.ballot.clone());
                        self.active_leader_ballot = Some(heartbeat.ballot.clone());
                        // Sync our executed_through with the leader's
                        // If the leader has executed through slot N, next to execute is N+1
                        let leader_next_slot = heartbeat.executed_through.saturating_add(1);
                        self.slot_out = self.slot_out.max(leader_next_slot);
                        for (slot, command) in heartbeat.log {
                            if slot >= self.slot_out {
                                self.log.insert(slot, LogEntry {
                                    status: PaxosLogSlotStatus::Accepted,
                                    ballot: Some(heartbeat.ballot.clone()),
                                    command: Some(command.clone()),
                                });
                            }
                        }
                        out.send(from, GenericMsg::HeartbeatReply(HeartbeatReply {
                            ballot: heartbeat.ballot.clone(),
                            executed_through: self.slot_out.saturating_sub(1),
                        }));
                        // Record that the leader is alive for the current check window and
                        // clear any accumulated misses. The HeartbeatCheckTimer (the only
                        // re-arm site) consumes this edge; we must not re-arm the timer here.
                        self.heartbeat_seen_since_check = true;
                        self.missed_heartbeat_checks = 0;
                    }
                }
            }
            //- `Msg::Heartbeat(hb)`: If `hb.ballot >= self.ballot`,
            // accept leader. Reset `HeartbeatCheckTimer`.
            // Update `executed_through` from `hb.executed_through` (garbage collect).
            // Catch up on any log entries in `hb.log` that you don't have yet.
            // Reply with `Msg::HeartbeatReply`.

            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::HeartbeatCheckTimer(_) => {
                let (min, max) = self.heartbeat_check_delay_ms();
                if self.active {
                    // Leader: do nothing — our own heartbeats keep followers informed.
                    // Keep the detector state clean in case we later step down to follower.
                    self.heartbeat_seen_since_check = false;
                    self.missed_heartbeat_checks = 0;
                } else if self.heartbeat_seen_since_check {
                    // A heartbeat arrived during the window just ending: the leader is alive.
                    // Consume the edge and reset the consecutive-miss counter. We deliberately
                    // do NOT re-arm the check timer from the Heartbeat handler — there is no
                    // cancel/dedup in the runner, so re-arming there would accumulate duplicate
                    // heap entries that fire ever faster and corrupt the detector.
                    self.heartbeat_seen_since_check = false;
                    self.missed_heartbeat_checks = 0;
                } else {
                    // Empty window: no heartbeat seen since the last check. Count it, and only
                    // suspect the leader once we have missed MISSED_HEARTBEAT_THRESHOLD windows
                    // in a row. This tolerates transient heartbeat loss (e.g. the 20%-drop
                    // tests) instead of preempting a healthy leader on a single unlucky window.
                    self.missed_heartbeat_checks = self.missed_heartbeat_checks.saturating_add(1);
                    if self.missed_heartbeat_checks >= MISSED_HEARTBEAT_THRESHOLD {
                        // Declare the leader dead and run Phase 1 at a strictly higher ballot.
                        // Deviation from PMMC: PMMC re-scouts from Preempted; here a fresh
                        // election is driven only by this threshold miss. Because Preempted no
                        // longer re-spawns a scout, even simultaneous elections converge to the
                        // single highest-address winner in one round rather than leapfrogging.
                        self.ballot_leader = Some(Ballot {
                            seq_num: self.ballot_leader.as_ref().unwrap().seq_num + 1,
                            address: self.address.clone(),
                        });
                        // Stop forwarding client requests to the now-dead leader. Until a new
                        // leader announces itself (via Adopted/Heartbeat), followers fall back
                        // to dropping requests and relying on client retransmission, which is
                        // safe and avoids forwarding into a black hole.
                        self.active_leader_ballot = None;
                        self.missed_heartbeat_checks = 0;
                        self.spawn_scout(out);
                    }
                }
                // The timer must always re-set itself — it is the sole recurring driver
                // of leader liveness detection. The Heartbeat handler intentionally does
                // NOT re-set this timer to avoid accumulating duplicate heap entries.
                out.set_timer(
                    TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer),
                    min,
                    max,
                );
            }
            TimerMsg::HeartbeatTimer(_) => {
                // If we are the active leader, send heartbeat to all servers.
                if self.active {
                    let heartbeat = GenericMsg::Heartbeat(crate::Heartbeat {
                        ballot: self.ballot_leader.clone().unwrap(),
                        executed_through: self.slot_out.saturating_sub(1), // We can send slot_out-1 because the followers can infer that we've executed all slots up to slot_out-1, and the followers only need to know the highest slot we've executed for garbage collection purposes.
                        // TODO: consider whether we want to send this on every heart beat (is this large?)
                        log: self.log.iter().filter_map(|(&slot, entry)| {
                            if entry.status != PaxosLogSlotStatus::Empty && entry.command.is_some() {
                                Some((slot, entry.command.clone().unwrap()))
                            } else {
                                None
                            }
                        }).collect(),
                    });
                    self.broadcast_other_servers(heartbeat, out);
                    out.set_timer(TimerMsg::HeartbeatTimer(crate::HeartbeatTimer), HEARTBEAT_MS, HEARTBEAT_MS);
                }
                // - `HeartbeatTimer`: If leader, send `Msg::Heartbeat` to all servers.
                // Reset timer.
            }
            TimerMsg::PaxosTimer(_) => {
                let scouts: Vec<_> = self.scout_state
                    .iter()
                    .map(|(&seq_num, state)| (seq_num, state.ballot.clone().unwrap()))
                    .collect();
                for (seq_num, ballot) in scouts {
                    let p1a = P1a { scout_sequence_num: seq_num, ballot };
                    for server in self.servers.clone() {
                        out.send(server, GenericMsg::Prepare(p1a.clone()));
                    }
                }

                let commanders: Vec<_> = self.commander_state
                    .iter()
                    .map(|(&seq_num, state)| (seq_num, state.pvalue.clone()))
                    .collect();
                for (seq_num, pvalue) in commanders {
                    let p2a = P2a { commander_sequence_num: seq_num, pvalue };
                    for server in self.servers.clone() {
                        out.send(server, GenericMsg::Accept(p2a.clone()));
                    }
                }
            }
            TimerMsg::ClientTimer(_) => {}
        }
    }
}

/*
- `Msg::Heartbeat(hb)`: If `hb.ballot >= self.ballot`, accept leader. Reset `HeartbeatCheckTimer`. Update `executed_through` from `hb.executed_through` (garbage collect). Catch up on any log entries in `hb.log` that you don't have yet. Reply with `Msg::HeartbeatReply`.
- `Msg::HeartbeatReply(hr)`: Leader updates follower's `executed_through` for garbage collection.

**`on_timer`**:
- `HeartbeatCheckTimer`: If no heartbeat received since last check, increment ballot and broadcast `Msg::Prepare` (Phase 1). Reset timer.
- `HeartbeatTimer`: If leader, send `Msg::Heartbeat` to all servers. Reset timer.
- `PaxosTimer`: Retry any in-progress Phase 1 or Phase 2 operations.
- `ClientTimer` (if you add one for the server side): Retry pending client requests.
*/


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


/*
The tests are correct. The failures are in the implementation.
Both tests use net.set_drop_rate(0.2) — 20% of messages are dropped. The send_and_await helper retries every 50ms, and both tests give a generous 15-second timeout. That is more than enough time for a correct Paxos implementation to make progress under 20% message loss.
The specific symptom — seq=1 timing out — means the very first command never completes. This rules out any issue with the tests themselves. A correct implementation should handle 20% loss trivially because:
1. The client retransmits every 50ms to all 3 servers. Even with 20% drop, statistically a message gets through within one or two retries.
2. The PaxosTimer retries in-flight Phase 2 every 50ms.
3. The HeartbeatCheckTimer re-elects if the leader drops its heartbeats.
What's actually broken is that the implementation doesn't handle dropped messages correctly at the Paxos protocol level. Specifically, when messages are dropped:
- A Propose sent to ballot_leader.address may be dropped. The replica has no fallback — it only retries on the next PaxosRequest from the client, but the PaxosRequest itself may also be dropped.
- A P2a may be dropped. The PaxosTimer retries it, but only for commanders still in commander_state. After the Proposed-but-not-yet-quorumed commander is orphaned (e.g. if the server was preempted), the command is gone.
- The reply PaxosReply to the client may be dropped. The client retransmits the PaxosRequest, but the AMO layer returns the cached result — however the PaxosReply then has to travel back to the client again, which may also be dropped.
The critical missing piece is the PaxosClient — the implementation currently uses send_and_await in the tests which manually retransmits, but the underlying issue is that Propose to a single leader is a single point of failure under message loss. If that one message drops and the client doesn't retry fast enough (or the server isn't re-proposing), the command hangs.
The fix belongs in the implementation, not the tests
*/