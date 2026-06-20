//! PaxosServer — the Paxos consensus node (generic over Application).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;

use checker::KvCommand;
use framework::{Address, Command, Node, Out};
use serde::{Deserialize, Serialize};
use tracing::dispatcher::set_default;
use tracing::{info, warn};

use crate::amo::{GenericAMOApplication, GenericAMOCommand, PaxosApp};
use crate::ballot::{Ballot, INITIAL_BALLOT_NUM};
use crate::kvstore::KVStore;
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;
use crate::{Adopted, Decide, HEARTBEAT_MS, HeartbeatReply, P1a, P1b, P2a, P2b, PAXOS_RETRY_MS, PValue, PaxosReply, PaxosRequest, Preempted, Propose};
use crate::{HeartbeatCheckTimer, PaxosCommand, Heartbeat, HEARTBEAT_CHECK_MS, WINDOW};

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

    // TODO: Consider creating threads for Commander and Scout
    // Scout state
    pub scout_sequence_num: u64,
    pub scout_state: BTreeMap<u64, ScoutState<A::Command>>, // scout_sequence_num -> scout state (leader, wait_for, pvalues)
    /*
    pub leader_scout: Option<Address>,
    pub wait_for_scout: BTreeSet<Address>,
    pub scout_pvalues: BTreeSet<PValue<A::Command>>, // Leader (scout)
    */

    // Commander state
    pub commander_sequence_num: u64,
    pub commander_state: BTreeMap<u64, CommanderState<A::Command>>, // commander_sequence_num -> commander state (leader, wait_for)
    /*
    pub leader_commander: Option<Address>,
    pub wait_for_commander: BTreeMap<u64, BTreeSet<Address>>,
    pub commander_sequence_num: u64,
    */
    pub leaders: Vec<Address>, // Determine if we need this
    pub log: BTreeMap<u64, LogEntry<A::Command>>,
}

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
            ballot_acceptor: Some(Ballot { seq_num: INITIAL_BALLOT_NUM, address: address.clone() }),

            // Leader State
            active: true,
            leader_proposals: BTreeMap::new(),
            ballot_leader: Some(Ballot { seq_num: INITIAL_BALLOT_NUM, address: address.clone() }),
            
            // Scout State
            scout_sequence_num: 0,
            scout_state: BTreeMap::new(), // scout_sequence_num -> scout state (leader, wait_for, pvalues)
            /*
            leader_scout: None, // TODO: need this to be part of a scout thread instance
            wait_for_scout: BTreeSet::new(),
            scout_pvalues: BTreeSet::new(),
            */

            // Commander State
            commander_sequence_num: 0,
            commander_state: BTreeMap::new(), // commander_sequence_num -> commander state (leader, wait_for)
            /*
            leader_commander: None, // TODO: need this to be part of a commander thread instance
            wait_for_commander: BTreeMap::new(),
            commander_sequence_num: 0,
            */
            log: BTreeMap::new(),
            leaders: servers,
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
                // ∀λ ∈ leaders : send(λ, ⟨propose, slot_in, c⟩)
                let leaders: Vec<_> = self.leaders.iter().cloned().collect();
                for leader in leaders {
                    out.send(leader, GenericMsg::Propose(Propose { slot, command: command.clone() }));
                }
            }

            // slot_in always increments, whether or not we proposed.
            self.slot_in += 1;
        }
    }

    pub fn perform(&mut self, client: Address, seq_num: u64, command: A::Command, out: &mut Out<Self>) {
        
        // TODO: Fix missing loop here most likely (possibly for garbage collection)

        // Per PMMC: if duplicate or reconfig, just advance slot_out.
        let is_duplicate = self.decisions.iter().any(|(slot, decided_cmd)| {
            *slot < self.slot_out
                && client == decided_cmd.client
                && seq_num == decided_cmd.seq_num
                && command == decided_cmd.command
        });

        if is_duplicate || command.reconfig_servers().is_some() {
            self.slot_out += 1;
            return;
        }

        let amo_command = GenericAMOCommand { client: client.clone(), command, seq_num };
        let result = self.app.execute(amo_command);
        self.slot_out += 1;
        out.send(client, GenericMsg::PaxosReply(PaxosReply { result }));
    }

    pub fn broadcast_other_servers(&self, msg: GenericMsg<A::Command, A::Result>, out: &mut Out<Self>) {
        for server in &self.servers {
            if *server != self.address {
                out.send(server.clone(), msg.clone());
            }
        }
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
        //todo!()
        out.set_timer(
            TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer {}),
            HEARTBEAT_CHECK_MS,
            HEARTBEAT_CHECK_MS,
        );
        info!("Leader {} spawning scout", self.address);

        // Starting phase 1 scout for leader election. Each server starts as a leader candidate.
        // Leader begins by spawning a scout thread to run Phase 1 and send Prepare (p1a) to all acceptors.
        self.spawn_scout(out);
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
                        decided_cmd.client,
                        decided_cmd.seq_num,
                        decided_cmd.command,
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
                // Receiver: Leader. Sender: Scout.
                // A quorum of acceptors adopted our ballot; we are now the leader.
                // Phase 1 is complete; begin Phase 2 with the pmax information from the scout.
                info!("[{}] Leader: Adopted (ballot {}) from {}", self.address, adopted.ballot.seq_num, from);
                if let Some(ballot_leader) = self.ballot_leader.as_ref() {
                    if ballot_leader.seq_num == adopted.ballot.seq_num {
                        let mut max: HashMap<u64, u64> = HashMap::new(); // slot -> ballot number
                        for pvalue in adopted.accepted {
                            let ballot_num = max.get(&pvalue.slot);
                            if ballot_num.is_none() || ballot_num.unwrap() < &pvalue.ballot.seq_num {
                                max.insert(pvalue.slot, pvalue.ballot.seq_num);
                                self.leader_proposals.insert(pvalue.slot, pvalue.command.clone());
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
                    }
                }
            }
            GenericMsg::Preempted(preempted) => {
                // Receiver: Leader. Sender: Scout or Commander.
                // Another leader has a higher ballot; update ballot and re-run leader election (Phase 1).
                warn!("[{}] Leader: Preempted by ballot {} from {}", self.address, preempted.ballot_leader.seq_num, from);
                if let Some(ballot) = self.ballot_leader.as_ref() {
                    if preempted.ballot_leader.seq_num > ballot.seq_num {
                        self.ballot_leader = Some(Ballot {
                            seq_num: preempted.ballot_leader.seq_num + 1,
                            address: self.address.clone(),
                        });
                        self.spawn_scout(out);
                    }
                    self.active = false;
                }
            }
            // Scout
            GenericMsg::Promise(mut p1b) => {
                // Receiver: Leader. Sender: Acceptor. (Received p1b)
                // Response to our Prepare (p1a). Carries already-accepted pvalues
                // so we can compute pmax before starting Phase 2.
                info!("[{}] Leader: Promise (p1b) from {}", self.address, from);
                if let Some(ballot_leader) = self.ballot_leader.as_ref() {
                    if ballot_leader.seq_num == p1b.ballot.seq_num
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
                        if let Some(state) 
                            = self.scout_state.get_mut(&p1b.scout_sequence_num) {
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
            // Commander
            GenericMsg::Accepted(p2b) => {
                // Receiver: Leader. Sender: Acceptor. (Received p2b)
                // Response to our Accept (p2a). Once a quorum reply,
                // the slot is chosen and we broadcast Decide.
                info!("[{}] Leader: Accepted (p2b) from {}", self.address, from);
                let state 
                    = self.commander_state.get_mut(&p2b.commander_sequence_num).unwrap();
                // TODO: check if this comparison makes sense
                if state.pvalue.ballot.seq_num == p2b.ballot.seq_num
                    && state.wait_for.contains(&from)
                {
                    state.wait_for.remove(&from);
                    if (state.wait_for.len() as f64) < (self.servers.len() as f64) / 2.0 {
                        for r in self.servers.clone() {
                            out.send(
                                r,
                                GenericMsg::Decide(Decide {
                                    slot: state.pvalue.slot,
                                    command: state.pvalue.command.clone(),
                                }),
                            );
                        }
                    }
                }
            }
            GenericMsg::HeartbeatReply(heartbeat_reply) => {
                // Receiver: Leader. Sender: Server.
                // Acknowledgement of our Heartbeat ping; confirms liveness.
                info!("[{}] Leader: HeartbeatReply from {}", self.address, from);
                if self.active {
                    unimplemented!()
                }
                // - `Msg::HeartbeatReply(hr)`: Leader updates follower's
                // `executed_through` for garbage collection.

            }

            // ---------------------------------------------------------------
            // This server is acting as: Acceptor
            // ---------------------------------------------------------------
            GenericMsg::Prepare(p1a) => {
                // Receiver: Acceptor. Sender: Leader. (Received p1a)
                // Leader is claiming ballot `prepare.ballot`.
                // Reply with Promise (p1b) if ballot > our current promise.
                info!("[{}] Acceptor: Received Prepare (p1a) from {}", self.address, from);
                if p1a.ballot.seq_num > self.ballot_acceptor.as_ref().unwrap().seq_num {
                    self.ballot_acceptor = Some(p1a.ballot); // acceptor adopts b
                }
                let p1b =
                    P1b {
                        scout_sequence_num: p1a.scout_sequence_num,
                        ballot: self.ballot_acceptor.clone().expect("acceptor ballet should always be some"),
                        accepted: self.accepted.clone(),
                    };
                out.send(from, GenericMsg::Promise(p1b))
            }
            GenericMsg::Accept(p2a) => {
                // Receiver: Acceptor. Sender: Leader. (Received p2a)
                // Leader proposes a command for a slot under `accept.ballot`.
                // Reply with Accepted (p2b) if ballot >= our current promise.
                info!("[{}] Acceptor: Received PValue (p2a) from {}", self.address, from);
                    if p2a.pvalue.ballot.seq_num == self.ballot_acceptor.as_ref().unwrap().seq_num {
                        self.accepted.insert(p2a.pvalue.clone()); // acceptor accepts pvalue
                    }
                    let p2b = P2b { 
                        commander_sequence_num: p2a.commander_sequence_num,
                        ballot: self.ballot_acceptor.clone().unwrap(),
                        slot: p2a.pvalue.slot.clone(),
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
                    if heartbeat.ballot.seq_num >= ballot.seq_num {
                        out.set_timer(
                            TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer),
                            crate::HEARTBEAT_CHECK_MS,
                            crate::HEARTBEAT_CHECK_MS,
                        );
                        self.ballot_leader = Some(heartbeat.ballot.clone());
                        self.slot_out = heartbeat.executed_through;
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
                            executed_through: self.slot_out - 1, // We can reply with slot_out-1 because the leader can infer that we have executed all slots up to slot_out-1, and the leader only needs to know the highest slot we've executed for garbage collection purposes.
                        }));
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
                // If we are not currently active leader, attempt (re-)election.
                if !self.active {
                    self.ballot_leader = Some(Ballot {
                        seq_num: self.ballot_leader.as_ref().unwrap().seq_num + 1,
                        address: self.address.clone(),
                    });
                    self.spawn_scout(out);
                }
                // - `HeartbeatCheckTimer`: If no heartbeat received since last check,
                // increment ballot and broadcast `Msg::Prepare` (Phase 1). Reset timer.

            }
            TimerMsg::HeartbeatTimer(_) => {
                // If we are the active leader, send heartbeat to all servers.
                if self.active {
                    let heartbeat = GenericMsg::Heartbeat(crate::Heartbeat {
                        ballot: self.ballot_leader.clone().unwrap(),
                        executed_through: self.slot_out - 1, // We can send slot_out-1 because the followers can infer that we've executed all slots up to slot_out-1, and the followers only need to know the highest slot we've executed for garbage collection purposes.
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
                let commanders: Vec<_> = self.commander_state.iter().map(|(&seq_num, state)| (seq_num, state.clone())).collect();
                let scouts: Vec<_> = self.scout_state.iter().map(|(&seq_num, state)| (seq_num, state.clone())).collect();
                for (scout_sequence_num, state) in scouts {
                    let ballot = state.ballot.clone().unwrap();
                    self.spawn_scout(out);
                }
                for (commander_sequence_num, state) in commanders {
                    let ballot = state.pvalue.ballot.clone();
                    let slot_num = state.pvalue.slot;
                    let command = state.pvalue.command.clone();
                    self.spawn_commander(&ballot, &slot_num, &command, out);
                }
                out.set_timer(TimerMsg::PaxosTimer(crate::PaxosTimer), PAXOS_RETRY_MS, PAXOS_RETRY_MS);
                //- `PaxosTimer`: Retry any in-progress Phase 1 or Phase 2 operations.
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
