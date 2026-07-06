//! PaxosServer — the Paxos consensus node (generic over Application).

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::hash::Hash;

use checker::KvCommand;
use framework::{Address, Command, Node, Out};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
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
    //pub ballot: Option<Ballot>,
    pub command: Option<GenericAMOCommand<C>>,
}

// ---------------------------------------------------------------------------
// Commander and Scout State
// ---------------------------------------------------------------------------
// TODO: eventually migrate to threads, asynchronous mpsc, or some other isolated state management. For now, we can keep this state in the main server struct and just be careful to update it correctly in the handlers.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned + Ord"))]
pub struct ScoutState<C> {
    leader: Address,
    ballot: Option<Ballot>,
    wait_for: BTreeSet<Address>,
    pvalues: BTreeSet<PValue<C>>
}
impl<C: PaxosCommand> ScoutState<C> {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct CommanderState<C> {
    leader: Address,
    wait_for: BTreeSet<Address>,
    pvalue: PValue<C>,
}
impl<C: PaxosCommand> CommanderState<C> {}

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
    pub distinguished_proposer: Address, // Preferred proposer for leader election and forwarding
    
    pub followers_executed_through: BTreeMap<Address, u64>, // Track each follower's executed_through for GC
    pub leader_heartbeat_received: bool,

    // TODO: Consider creating threads for Commander and Scout
    // Scout state
    pub scout_sequence_num: u64,
    pub scout_state: BTreeMap<u64, ScoutState<A::Command>>, // scout_sequence_num -> scout state (leader, wait_for, pvalues)

    // Commander state
    pub commander_sequence_num: u64,
    pub commander_state: BTreeMap<u64, CommanderState<A::Command>>, // commander_sequence_num -> commander state (leader, wait_for)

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
            ballot_acceptor: None, // Ballot of the acceptor; initially None until first Prepare is received

            // Leader State
            active: false,
            leader_proposals: BTreeMap::new(),
            ballot_leader: Some(Ballot { seq_num: INITIAL_BALLOT_NUM, address: address.clone() }),
            active_leader_ballot: None, // Ballot of the active leader
            distinguished_proposer: servers.iter().max().cloned().unwrap_or(address.clone()),

            followers_executed_through: BTreeMap::new(),
            leader_heartbeat_received: true, // Start with true to avoid immediate heartbeat check timer firing before first heartbeat is received

            // Scout State
            scout_sequence_num: 0,
            scout_state: BTreeMap::new(), // scout_sequence_num -> scout state (leader, wait_for, pvalues)

            // Commander State
            commander_sequence_num: 0,
            commander_state: BTreeMap::new(), // commander_sequence_num -> commander state (leader, wait_for)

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

    pub fn broadcast_other_servers(&self, msg: GenericMsg<A::Command, A::Result>, out: &mut Out<Self>) {
        for server in &self.servers {
            if *server != self.address {
                out.send(server.clone(), msg.clone());
            }
        }
    }

    fn dispatch_local_or_send<M>(
        &mut self,
        to: Address,
        message: M,
        wrap: fn(M) -> GenericMsg<A::Command, A::Result>,
        local_handler: fn(&mut Self, M, Address, &mut Out<Self>),
        out: &mut Out<Self>,
    ) {
        if to == self.address {
            local_handler(self, message, to, out);
        } else {
            out.send(to, wrap(message));
        }
    }

    pub fn is_distinguished_proposer(&self) -> bool {
        self.address == self.distinguished_proposer
    }

    fn arm_heartbeat_check(&self, out: &mut Out<Self>, ballot: Ballot) {
        out.set_timer(
            TimerMsg::HeartbeatCheckTimer(HeartbeatCheckTimer { ballot }),
            HEARTBEAT_CHECK_MS,
            HEARTBEAT_CHECK_MS,
        );
    }

    pub fn spawn_scout(&mut self, out: &mut Out<Self>) {
        self.scout_sequence_num += 1;
        warn!(
            "[{}] T14TRACE spawn_scout scout_seq={} ballot={:?} active={} slot_in={} slot_out={}",
            self.address,
            self.scout_sequence_num,
            self.ballot_leader,
            self.active,
            self.slot_in,
            self.slot_out
        );
        self.scout_state.insert(self.scout_sequence_num, ScoutState {
            leader: self.address.clone(),
            wait_for: self.servers.iter().cloned().collect(),
            ballot: self.ballot_leader.clone(),
            pvalues: BTreeSet::new(),
        });
        let targets = self.servers.clone();
        for server in targets {
            let message = P1a {
                scout_sequence_num: self.scout_sequence_num,
                ballot: self.ballot_leader.clone().unwrap()
            };
            self.dispatch_local_or_send(
                server,
                message,
                GenericMsg::Prepare,
                Self::handle_prepare,
                out,
            );
        }
        if let Some(state) = self.scout_state.get(&self.scout_sequence_num) {
            out.set_timer(
                TimerMsg::PaxosPhase1Timer(crate::PaxosPhase1Timer {
                    scout_sequence_num: self.scout_sequence_num,
                    scout_state: state.clone(),
                }),
                PAXOS_RETRY_MS,
                PAXOS_RETRY_MS,
            );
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
    pub fn spawn_commander(&mut self, slot_num: &u64, command: &GenericAMOCommand<A::Command>, out: &mut Out<Self>) {
        self.commander_sequence_num += 1;
        self.commander_state.insert(
            self.commander_sequence_num,
            CommanderState {
                leader: self.address.clone(),
                wait_for: self.servers.iter().cloned().collect(),
                pvalue: PValue {
                    ballot: self.ballot_leader.clone().unwrap(),
                    slot: *slot_num,
                    command: command.clone(),
                },
            }
        );
        let p2a = P2a {
            commander_sequence_num: self.commander_sequence_num,
            pvalue: PValue {
                ballot: self.ballot_leader.clone().unwrap(),
                slot: *slot_num,
                command: command.clone(),
            },
        };
        let targets = self.servers.clone();
        for server in targets {
            self.dispatch_local_or_send(
                server,
                p2a.clone(),
                GenericMsg::Accept,
                Self::handle_accept,
                out,
            );
        }
        
        if let Some(state) = self.commander_state.get(&self.commander_sequence_num) {
            out.set_timer(
                TimerMsg::PaxosPhase2Timer(
                    crate::PaxosPhase2Timer {
                        commander_sequence_num: self.commander_sequence_num,
                        commander_state: state.clone(),
                    } ), 
                    PAXOS_RETRY_MS,
                    PAXOS_RETRY_MS
            );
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
                warn!(
                    "[{}] T14TRACE propose_assign client={} seq={} slot={} active={} ballot={:?}",
                    self.address,
                    command.client,
                    command.seq_num,
                    slot,
                    self.active,
                    self.ballot_leader
                );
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
                    self.dispatch_local_or_send(
                        leader,
                        Propose { slot, command: command.clone() },
                        GenericMsg::Propose,
                        Self::handle_propose_local,
                        out,
                    );
                }
            }

            // slot_in always increments, whether or not we proposed.
            self.slot_in += 1;
        }
    }

    pub fn perform(&mut self, amo_cmd: GenericAMOCommand<A::Command>, out: &mut Out<Self>) {
        
        for i in 1..self.slot_out {
            if let Some(decided) = self.decisions.get(&i) {
                if decided.client == amo_cmd.client && decided.seq_num == amo_cmd.seq_num {
                    self.slot_out += 1;
                    return;
                }
            }
        }
        
        /*
        For garbage collection add missing from below to above:
        int startSlot;
        //if (GARBAGE_COLLECTION) {
        startSlot = slot_out; //} else { startSlot = 1; } // Test 8... all fail without using startSlot and Garbage Collection
        int temp_slot_out = this.slot_out;
        for (int s = startSlot; s < temp_slot_out; s++) {
            if (this.paxosLOG.get(s).equals(CLEARED) // GARBAGE COLLECTION
                    || this.decisions.get(s).equals(c_prime)) {
                //LOGGER.log(Level.FINER,this.address() + ": perform (replica): incrementing slot_out from " + this.slot_out + " to " + (this.slot_out + 1) + " exiting");
                this.slot_out++;
                return;
            }
        }
        */

        /*
        let is_duplicate = self.decisions.iter().any(|(slot, decided)| {
            *slot < self.slot_out
                && decided.client == amo_cmd.client
                && decided.seq_num == amo_cmd.seq_num
        });

        if is_duplicate || amo_cmd.command.reconfig_servers().is_some() {
            self.slot_out += 1;
            return;
        }
        */
        // This seems to help test 10 pass (reduces # of messages)
        if !self.app.already_executed(&amo_cmd) {
            let result = self.app.execute(amo_cmd.clone());
            self.slot_out += 1;
            warn!(
                "[{}] T14TRACE perform_exec client={} seq={} slot_out_after={} active={}",
                self.address,
                amo_cmd.client,
                amo_cmd.seq_num,
                self.slot_out,
                self.active
            );
            // Important: We're coupling replica state with leader state here
            if self.active {
                warn!(
                    "[{}] T14TRACE reply_send client={} seq={} slot_out={} ballot={:?}",
                    self.address,
                    amo_cmd.client,
                    amo_cmd.seq_num,
                    self.slot_out,
                    self.ballot_leader
                );
                out.send(amo_cmd.client, GenericMsg::PaxosReply(PaxosReply { result }));
            }
        }
        /*
        let result = self.app.execute(amo_cmd.clone());
        self.slot_out += 1;
        out.send(amo_cmd.client, GenericMsg::PaxosReply(PaxosReply { result }));
        */
    }

    pub fn handle_prepare(&mut self, p1a: P1a, from: Address, out: &mut Out<Self>) {
        // Receiver: Acceptor. Sender: Leader. (Received p1a)
        // Leader is claiming ballot `prepare.ballot`.
        // Reply with Promise (p1b) if ballot > our current promise.
        info!("[{}] Acceptor: Received Prepare (p1a) from {}", self.address, from);

        if let Some(ballot) = self.ballot_acceptor.clone() {
            if p1a.ballot > ballot {
                self.ballot_acceptor = Some(p1a.ballot);  // acceptor adopts b as its first ballot
            }
        } else {
            self.ballot_acceptor = Some(p1a.ballot);  // acceptor adopts b as its first ballot
        }

        let p1b = P1b {
            scout_sequence_num: p1a.scout_sequence_num,
            ballot: self.ballot_acceptor.clone().expect("acceptor ballet should always be some"),
            accepted: self.accepted.clone(),
        };
        self.dispatch_local_or_send(
            from,
            p1b,
            GenericMsg::Promise,
            Self::handle_promise_local,
            out,
        )
    }

    pub fn handle_promise_local(&mut self, mut p1b: P1b<A::Command>, from: Address, out: &mut Out<Self>) {
        // Receiver: Leader. Sender: Acceptor. (Received p1b)
        // Response to our Prepare (p1a). Carries already-accepted pvalues
        // so we can compute pmax before starting Phase 2.
        info!("[{}] Leader: Promise (p1b) from {}", self.address, from);
        
        if let Some(ballot_leader) = self.ballot_leader.as_ref() {
            if *ballot_leader > p1b.ballot {
                return; // Ignore stale p1b from an old ballot
            }
            else if *ballot_leader == p1b.ballot
                && self
                    .scout_state
                    .get(&p1b.scout_sequence_num)
                    .map(|state| state.wait_for.contains(&from))
                    .unwrap_or(false)
            {
                let mut adopted_to_handle: Option<Adopted<A::Command>> = None;
                let mut should_remove_scout = false;
                if let Some(state) = self.scout_state.get_mut(&p1b.scout_sequence_num) {
                    state.pvalues.append(&mut p1b.accepted);
                    state.wait_for.remove(&from);
                    if (state.wait_for.len() as f64) < (self.servers.len() as f64) / 2.0 {
                        // Quorum of promises received — pmax is now in self.scout_pvalues.
                        adopted_to_handle = Some(Adopted {
                            ballot: state.ballot.clone().unwrap(),
                            accepted: state.pvalues.clone(),
                        });
                        should_remove_scout = true;
                    }
                }
                if should_remove_scout {
                    self.scout_state.remove(&p1b.scout_sequence_num);
                }
                if let Some(adopted) = adopted_to_handle {
                    // Scout and leader are colocated; handle adoption locally.
                    self.handle_adopted_local(adopted, self.address.clone(), out);
                }
            } else {
                // state might be None if stale message arrives or scout state was already removed after quorum; in either case, we can ignore the message.
                let mut preempted_to_handle: Option<Preempted> = None;
                if self.scout_state.get_mut(&p1b.scout_sequence_num).is_some() {
                    if p1b.ballot > *ballot_leader {
                        preempted_to_handle = Some(Preempted {
                            ballot_leader: p1b.ballot,
                        });
                    }
                }
                if let Some(preempted) = preempted_to_handle {
                    // Scout and leader are colocated; handle preemption locally.
                    self.handle_preempted_local(preempted, self.address.clone(), out);
                }
            }
        }
    }

    // Shared Leader-side handling for Propose so callers can execute it locally
    // without routing through the network stack.
    pub fn handle_propose_local(&mut self, propose: Propose<A::Command>, from: Address, out: &mut Out<Self>) {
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
                    &propose.slot,
                    &propose.command,
                    out,
                );
            }
        }
    }

    pub fn handle_adopted_local(&mut self, adopted: Adopted<A::Command>, from: Address, out: &mut Out<Self>) {
        // Receiver: Leader. Sender: Scout.
        // A quorum of acceptors adopted our ballot; we are now the leader.
        // Phase 1 is complete; begin Phase 2 with the pmax information from the scout.
        info!("[{}] Leader: Adopted (ballot {}) from {}", self.address, adopted.ballot.seq_num, from);
        if let Some(ballot_leader) = self.ballot_leader.as_ref() {
            if *ballot_leader == adopted.ballot {
                self.scout_state.clear();
                self.commander_state.clear();

                let mut max: HashMap<u64, u64> = HashMap::new();
                for pvalue in adopted.accepted {
                    let ballot_num = max.get(&pvalue.slot);
                    if ballot_num.is_none() || ballot_num.unwrap() < &pvalue.ballot.seq_num {
                        max.insert(pvalue.slot, pvalue.ballot.seq_num);
                        self.leader_proposals.insert(pvalue.slot, pvalue.command.clone());

                        // VERY IMPORTANT: When a new leader is adopted, we need to
                        // ensure we catch up their logs with any ACCEPTED pvalues
                        let status = self.log.get(&pvalue.slot).map(|entry| entry.status.clone()).unwrap_or(PaxosLogSlotStatus::Empty);
                        if status != PaxosLogSlotStatus::Chosen {
                            self.decisions.insert(pvalue.slot, pvalue.command.clone());
                            self.log.insert(pvalue.slot, LogEntry {
                                status: PaxosLogSlotStatus::Accepted,
                                command: Some(pvalue.command.clone()),
                            });
                        }
                        
                    }
                }
                let slots: Vec<_> = self.leader_proposals.keys().copied().collect();
                //let ballot = self.ballot_leader.clone().unwrap();
                let proposals = self.leader_proposals.clone();
                for sn in slots {
                    self.spawn_commander(
                        //&ballot,
                        &sn,
                        proposals.get(&sn).unwrap(),
                        out,
                    );
                }
                self.active = true;

                self.active_leader_ballot = Some(adopted.ballot.clone());
                self.distinguished_proposer = adopted.ballot.address.clone();

                // Drain any pending client requests immediately so they enter
                // Phase 2 under the new ballot without waiting for the client to retry.
                self.propose(out);
                out.set_timer(
                    TimerMsg::HeartbeatTimer(crate::HeartbeatTimer {
                        ballot: adopted.ballot.clone(),
                    }),
                    HEARTBEAT_MS,
                    HEARTBEAT_MS,
                );
            }
        }
    }

    pub fn handle_decide(&mut self, decide: Decide<A::Command>, from: Address, out: &mut Out<Self>) {
        // Receiver: Replica. Sender: Leader.
        // A slot is chosen; execute the command and reply to the client.
        info!("[{}] Replica: Decide from {}", self.address, from);
        warn!(
            "[{}] T14TRACE decide_recv slot={} client={} seq={} slot_out_before={}",
            self.address,
            decide.slot,
            decide.command.client,
            decide.command.seq_num,
            self.slot_out
        );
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

        self.log.insert(decide.slot, LogEntry {
            status: PaxosLogSlotStatus::Chosen,
            command: Some(decide.command.clone()),
        });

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

    pub fn handle_accepted(&mut self, p2b: P2b, from: Address, out: &mut Out<Self>) {
        // Receiver: Leader. Sender: Acceptor. (Received p2b)
        // Response to our Accept (p2a). Once a quorum reply,
        // the slot is chosen and we broadcast Decide.
        if !self.active {
            return; // Ignore p2b if not active leader
        }
        info!("[{}] Leader: Accepted (p2b) from {}", self.address, from);
        let mut preempt_ballot: Option<Ballot> = None;
        let mut decided_to_broadcast: Option<Decide<A::Command>> = None;
        if let Some(state) = self.commander_state.get_mut(&p2b.commander_sequence_num) {
            if p2b.ballot < state.pvalue.ballot {
                return; // Ignore stale p2b from an old ballot
            }
            if state.pvalue.ballot == p2b.ballot
                && state.wait_for.contains(&from)
            {
                state.wait_for.remove(&from);
                if (state.wait_for.len() as f64) < (self.servers.len() as f64) / 2.0 {
                    decided_to_broadcast = Some(Decide {
                        slot: state.pvalue.slot,
                        command: state.pvalue.command.clone(),
                    });
                }
            } else if p2b.ballot > state.pvalue.ballot {
                // Remove the commander before sending Preempted so that any subsequent
                // P2b replies for the same slot don't each generate another Preempted
                // message, which would cascade-bump ballot_leader on every arrival.
                preempt_ballot = Some(p2b.ballot.clone());
            }
        }
        // Consider moving this up to above flow control to make cleaner
        if let Some(decide) = decided_to_broadcast {
            self.commander_state.remove(&p2b.commander_sequence_num);
            for replica in self.servers.clone() {
                self.dispatch_local_or_send(
                    replica,
                    decide.clone(),
                    GenericMsg::Decide,
                    Self::handle_decide,
                    out,
                );
            }
        }
        // Consider moving this up to above flow control to make cleaner
        if let Some(ballot) = preempt_ballot {
            self.commander_state.remove(&p2b.commander_sequence_num);
            // Commander and leader are colocated; handle preemption locally.
            self.handle_preempted_local(Preempted { ballot_leader: ballot }, self.address.clone(), out);
        }
    }

    pub fn handle_accept(&mut self, p2a: P2a<A::Command>, from: Address, out: &mut Out<Self>) {
        // Receiver: Acceptor. Sender: Leader. (Received p2a)
        // Leader proposes a command for a slot under `accept.ballot`.
        // Reply with Accepted (p2b) if ballot >= our current promise.
        info!("[{}] Acceptor: Received PValue (p2a) from {}", self.address, from);
        if self.ballot_acceptor.is_none() {
            return; // Why would an acceptor receive a P2a without having received a P1a first? Ignore it.
        }
        // Deviation from PMMC: only accept if the ballot matches our current promise exactly.
        if let Some(ballot_acceptor) = self.ballot_acceptor.clone() {
            // Deviation from PMMC: PMMC uses equality here (b == ballot_num).
            // We allow >= as a liveness tweak under packet loss, but only because
            // we immediately adopt p2a's ballot below before accepting/replying.
            if p2a.pvalue.ballot >= ballot_acceptor {
                self.ballot_acceptor = Some(p2a.pvalue.ballot.clone()); // acceptor adopts b
                self.accepted.insert(p2a.pvalue.clone()); // acceptor accepts pvalue
                let p2b = P2b {
                    commander_sequence_num: p2a.commander_sequence_num,
                    ballot: self.ballot_acceptor.clone().unwrap(),
                    slot: p2a.pvalue.slot,
                };
                /*
                // VERY IMPORTANT: Can't mark slot as ACCEPTED in paxosLOG if there
                // is a previous empty slot at the leader; newly elected leaders
                // must be caught up with any accepted in handleAdopted
                /* Mark decision as ACCEPTED, PMCC: "When an acceptor adds pv to accepted, we say that acceptor accepts pv */
                */
                if self.log.get(&p2a.pvalue.slot).map(|entry| entry.status.clone()).unwrap_or(PaxosLogSlotStatus::Empty) != PaxosLogSlotStatus::Chosen {
                    self.decisions.insert(p2a.pvalue.slot, p2a.pvalue.command.clone());
                    self.log.insert(p2a.pvalue.slot, LogEntry {
                        status: PaxosLogSlotStatus::Accepted,
                        command: Some(p2a.pvalue.command.clone()),
                    });
                }

                self.dispatch_local_or_send(
                    from,
                    p2b,
                    GenericMsg::Accepted,
                    Self::handle_accepted,
                    out,
                );
            }
        }
        /*
        // Protocol-consistent behavior: accepting at ballot b also promises b.
        // This avoids deadlock when p1a is dropped but p2a arrives.
        if self.ballot_acceptor.is_none() || p2a.pvalue.ballot > *self.ballot_acceptor.as_ref().unwrap() {
            self.ballot_acceptor = Some(p2a.pvalue.ballot.clone());
        }
        if p2a.pvalue.ballot >= *self.ballot_acceptor.as_ref().unwrap() {
            self.accepted.insert(p2a.pvalue.clone()); // acceptor accepts pvalue
            let p2b = P2b {
                commander_sequence_num: p2a.commander_sequence_num,
                ballot: self.ballot_acceptor.clone().unwrap(),
                slot: p2a.pvalue.slot,
            };
            out.send(from, GenericMsg::Accepted(p2b));
        }
        */
    }

    pub fn handle_preempted_local(&mut self, preempted: Preempted, from: Address, out: &mut Out<Self>) {
        // Receiver: Leader. Sender: Scout or Commander.
        // Another leader has a higher ballot; update ballot and re-run leader election (Phase 1).
        info!("[{}] Leader: Preempted by ballot {} from {}", self.address, preempted.ballot_leader.seq_num, from);
        if let Some(ballot) = self.ballot_leader.as_ref() {
            if preempted.ballot_leader > *ballot {
                warn!(
                    "[{}] T14TRACE preempted old_ballot={:?} incoming={:?} active_before={} slot_in={} slot_out={}",
                    self.address,
                    ballot,
                    preempted.ballot_leader,
                    self.active,
                    self.slot_in,
                    self.slot_out
                );
                self.active = false;
                
                self.active_leader_ballot = Some(preempted.ballot_leader.clone());
                self.distinguished_proposer = preempted.ballot_leader.address.clone();

                // [Change 2] Reclaim orphaned proposals: any slots this server proposed
                // but that were not yet decided are re-queued as pending requests.
                // Without this, those commands would be silently dropped when the new
                // leader takes over, causing client timeouts even after re-election.
                self.commander_state.clear();

                // Drop stale scouts from old ballots so PaxosTimer does not keep resending
                // obsolete Prepare messages after preemption.
                self.scout_state.clear();
                
                for cmd in self.replica_proposals.values().cloned() {
                    self.requests.insert(PaxosRequest { command: cmd });
                }
                for cmd in self.leader_proposals.values().cloned() {
                    self.requests.insert(PaxosRequest { command: cmd });
                }
                
                // Important: We're coupling replica state with leader state here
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
                warn!(
                    "[{}] T14TRACE preempted_transition new_ballot={:?} active_after={}",
                    self.address,
                    self.ballot_leader,
                    self.active
                );
                self.arm_heartbeat_check(out, self.ballot_leader.clone().unwrap());
                //self.spawn_scout(out);
                // "If you get preempted, don't immediately try for election again!"
            }
        }
    }
}

impl<A: PaxosApp> Node for GenericPaxosServer<A> {
    type Msg = GenericMsg<A::Command, A::Result>;
    type Timer = TimerMsg<A::Command>;

    fn init(&mut self, out: &mut Out<Self>) {
        // Liveness fix (single change): avoid initial split-vote storms by allowing
        // exactly one deterministic starter to run the first scout.
        //if self.address == *self.servers.iter().max().unwrap() {
        info!("Leader {} spawning scout", self.address);
        // This is more consistent with true Paxos than arbitrarily selecting a server to start out as leader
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
                
                // Capture original client address for when forwarding to active leader
                let client_addr = request.command.client.clone();
                warn!(
                    "[{}] T14TRACE request_recv client={} seq={} active={} ballot={:?} active_leader_ballot={:?}",
                    self.address,
                    request.command.client,
                    request.command.seq_num,
                    self.active,
                    self.ballot_leader,
                    self.active_leader_ballot
                );
                //let direct_client = from == client_addr;

                if self.app.already_executed(&request.command) {
                    // Only replay when this exact seq was executed; replying with a newer cached
                    // seq can make the closed-loop client advance incorrectly.
                    if let Some(cached) = self.app.last_results.get(&client_addr)
                        && cached.seq_num == request.command.seq_num
                    {
                        out.send(
                            client_addr.clone(),
                            GenericMsg::PaxosReply(PaxosReply {
                                result: cached.clone(),
                            }),
                        );
                    }
                    return;
                }

                if self.decisions.values().any(|decided| decided.client == request.command.client && decided.seq_num == request.command.seq_num) {
                    // If the decision already executed locally, replay the exact cached reply.
                    if let Some(cached) = self.app.last_results.get(&client_addr)
                        && cached.seq_num == request.command.seq_num
                    {
                        out.send(
                            client_addr.clone(),
                            GenericMsg::PaxosReply(PaxosReply {
                                result: cached.clone(),
                            }),
                        );
                    }
                    return;
                }

                // THINK deeply about whether we should couple a leader and replica as the same active server
                // Important: We're coupling replica state with leader state here
                // Forward client requests - Speeds things up (potentially) for test 16
                if !self.active { // Is Follower
                    // Forwarding results in too many messages failing test 10
                    if let Some(ballot) = &self.active_leader_ballot { // Starts as None in init()
                        out.send(ballot.address.clone(), GenericMsg::PaxosRequest(request.clone()));
                    } else {
                        warn!(
                            "[{}] T14TRACE follower_request action=queue_only_stale_or_unknown_leader client={} seq={} ballot_leader={:?} active_leader_ballot={:?}",
                            self.address,
                            request.command.client,
                            request.command.seq_num,
                            self.ballot_leader,
                            self.active_leader_ballot
                        );
                    }
                    return;
                }

                /*
                if !self.active { // Is Follower
                    // Forwarding results in too many messages failing test 10
                    if let Some(ballot) = self.active_leader_ballot.as_ref() {
                        out.send(ballot.address.clone(), GenericMsg::PaxosRequest(request.clone()));
                    } else if direct_client {
                        // Fallback when no active leader hint exists yet.
                        // Only fan out on client-origin requests to avoid forwarding loops.
                        for leader in self.leaders.iter().cloned() {
                            if leader != self.address {
                                out.send(leader, GenericMsg::PaxosRequest(request.clone()));
                            }
                        }
                    }
                    return; // Followers drop local handling of client requests
                }
                */
                
                // Important: We're coupling replica state with leader state here
                if self.leader_proposals.values().any(|proposed| proposed.client == request.command.client && proposed.seq_num == request.command.seq_num) {
                    return;
                }
                
                // Liveness fix (single change): if this command is already slotted,
                // re-drive Propose to the leader hint when the retry came directly
                // from the client. This recovers when earlier Phase 2 messages drop.
                /*
                if let Some((&slot, _)) = self
                    .replica_proposals
                    .iter()
                    .find(|(_, proposed)| {
                        proposed.client == client_addr
                            && proposed.seq_num == request.command.seq_num
                    })
                {
                    if direct_client {
                        let targets: Vec<Address> = match &self.ballot_leader {
                            Some(b) => vec![b.address.clone()],
                            None => self.leaders.iter().cloned().collect(),
                        };

                        let propose = Propose {
                            slot,
                            command: request.command.clone(),
                        };

                        // Execute local leader logic directly (no self-message).
                        self.handle_propose_local(propose.clone(), self.address.clone(), out);

                        // Forward only to non-self targets.
                        for leader in targets {
                            if leader != self.address {
                                out.send(leader, GenericMsg::Propose(propose.clone()));
                            }
                        }
                    }
                    return;
                }
                */

                // The following significantly reduces the number of messages sent
                // VERY IMPORTANT - DON'T WANT TO PROPOSE THE SAME COMMAND TWICE
                // BUT this is a duplicate of the above slot check most likely
                // Important for test 14 to pass even though this seems duplicated
                if self.replica_proposals.values().any(|proposed| proposed.client == request.command.client && proposed.seq_num == request.command.seq_num) {
                    return;
                }
                
                info!("[{}] Replica: PaxosRequest from {}", self.address, from);

                self.requests.insert(request);
                self.propose(out);
            }
            GenericMsg::Decide(decide) => {
                self.handle_decide(decide, from, out);
            }

            // ---------------------------------------------------------------
            // This server is acting as: Leader
            // ---------------------------------------------------------------
            GenericMsg::Propose(propose) => {
                // Receiver: Leader. Sender: Replica.
                // A Replica has assigned slot `propose.slot` to a command.
                // Initiate Phase 2 by broadcasting PValue (p2a) to all acceptors.
                self.handle_propose_local(propose, from, out);
            }
            GenericMsg::Adopted(adopted) => {
                // Receiver: Leader. Sender: Scout.
                // A quorum of acceptors adopted our ballot; we are now the leader.
                // Phase 1 is complete; begin Phase 2 with the pmax information from the scout.
                self.handle_adopted_local(adopted, from, out);
            }
            GenericMsg::Preempted(preempted) => {
                // Receiver: Leader. Sender: Scout or Commander.
                // Another leader has a higher ballot; update ballot and re-run leader election (Phase 1).
                self.handle_preempted_local(preempted, from, out);
            }
            // Scout
            GenericMsg::Promise(p1b) => {
                // Receiver: Leader. Sender: Acceptor. (Received p1b)
                // Response to our Prepare (p1a). Carries already-accepted pvalues
                // so we can compute pmax before starting Phase 2.
                self.handle_promise_local(p1b, from, out);
            }
            // Commander
            GenericMsg::Accepted(p2b) => {
                // Receiver: Leader. Sender: Acceptor. (Received p2b)
                // Response to our Accept (p2a). Once a quorum reply,
                // the slot is chosen and we broadcast Decide.
                self.handle_accepted(p2b, from, out);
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
                self.handle_prepare(p1a, from, out)
            }
            GenericMsg::Accept(p2a) => {
                self.handle_accept(p2a, from, out);
            }

            // ---------------------------------------------------------------
            // This server is acting as: Server (leader stability)
            // ---------------------------------------------------------------
            /*
            private void handleLeaderHeartBeat(LeaderHeartBeat m, Address sender) { // Leaders to Followers
                if (!this.iAmDistinguishedProposer()) {
                        //&& m.ballotLeader().equals(this.distinguishedProposerBallot)) { // Comparing ballots should control for stale LeaderHeartBeat
                    // TODO: also put the following in the rest of the acceptor methods when the acceptor is not the distingquished proposer (or it is null)
                    this.leaderPingedSinceLastHeartBeatCheckTimer = true;
                    this.send(new FollowerHeartBeat(this.slot_out), sender);
                    this.replicaSlotOutServerMap.put(sender, m.minimumSlotOutAcrossServers()); // This updates the value for the followers - might speed up if elected
                    this.callGarbageCollection(m.minimumSlotOutAcrossServers()); // Follower Garbage Collection
                }
            }
            /*
            Every PaxosServer should have a HeartbeatCheckTimer which ticks, firing
            periodically, exactly like the PingCheckTimer in Project 3. While in
            follower mode, if a node sees two of these timers in a row without receiving
            a message from the node it thinks is the active leader (the one with the
            largest ballot it's seen), it should then attempt to become active and start
            phase 1 of Paxos. */
            private void onFollowerHeartbeatCheckTimer(FollowerHeartbeatCheckTimer t) {
                // Only followers track leader heart beats
                if (!this.iAmDistinguishedProposer()) {
                    if (!this.leaderPingedSinceLastHeartBeatCheckTimer) { // Distinguished Proposer has failed if no receipt of heart beat
                        //System.out.println(this.address() + " follower timeout, did not receive leader heart beat"); // //LOGGER.log(Level.FINER,
                        //set(new RetryLeaderElectionTimer(this.ballotLeader), RETRY_LEADER_ELECTION_TIMER + ((int)(Math.random() * 15)));
                        this.startPhase1Scout(); // Spawn Scout
                        //return; // Don't want to restart FollowerHeartbeatCheckTimer
                    }
                    //this.leaderPingedSinceLastHeartBeatCheckTimer = false; // IMPORTANT: Causes test 14 to fail
                    // Need to keep pinging leader in case I get caught behind a partition
                    set(new FollowerHeartbeatCheckTimer(t.ballotLeader()), FOLLOWER_HEARTBEAT_CHECK_RETRY_MILLIS);// + ((int)(Math.random() * 50))); // 2)...this order is very important to passing test 6
                }
            }
            */
            GenericMsg::Heartbeat(heartbeat) => {
                // Receiver: Server. Sender: Leader.
                // Periodic liveness ping from the active leader.
                // Reply with HeartbeatReply; detect failure via HeartbeatCheckTimer.
                
                info!("[{}] Server: Heartbeat from {}", self.address, from);
                if let Some(ballot) = self.ballot_leader.as_ref() {
                    if heartbeat.ballot >= *ballot {
                        warn!(
                            "[{}] T14TRACE heartbeat_transition old_ballot={:?} hb_ballot={:?} from={} active_before={} slot_in={} slot_out={}",
                            self.address,
                            ballot,
                            heartbeat.ballot,
                            from,
                            self.active,
                            self.slot_in,
                            self.slot_out
                        );
                        // EXPERIMENTAL: aggressively clear local scout/commander state on
                        // demotion to reduce stale retries from old ballots.
                        // Drop stale leader-side in-flight work on demotion; otherwise
                        // PaxosTimer keeps retrying obsolete prepares/accepts.
                        self.commander_state.clear();
                        self.scout_state.clear();
                        
                        // A valid leader heartbeat means this server is a follower for that ballot.
                        self.active = false;
                        self.leader_heartbeat_received = true;
                        self.ballot_leader = Some(heartbeat.ballot.clone());
                        self.active_leader_ballot = Some(heartbeat.ballot.clone());
                        self.distinguished_proposer = heartbeat.ballot.address.clone();
                        
                        // Sync our executed_through with the leader's
                        // If the leader has executed through slot N, next to execute is N+1
                        let leader_next_slot = heartbeat.executed_through.saturating_add(1);
                        self.slot_out = self.slot_out.max(leader_next_slot);
                        for (slot, command) in heartbeat.log {
                            if slot >= self.slot_out {
                                self.log.insert(slot, LogEntry {
                                    status: PaxosLogSlotStatus::Accepted,
                                    //ballot: Some(heartbeat.ballot.clone()),
                                    command: Some(command.clone()),
                                });
                            }
                        }
                        out.send(from, GenericMsg::HeartbeatReply(HeartbeatReply {
                            ballot: heartbeat.ballot.clone(),
                            executed_through: self.slot_out.saturating_sub(1),
                        }));
                        warn!(
                            "[{}] T14TRACE heartbeat_transition_done new_ballot={:?} active_after={} slot_in={} slot_out={} heartbeat_received={}",
                            self.address,
                            self.ballot_leader,
                            self.active,
                            self.slot_in,
                            self.slot_out,
                            self.leader_heartbeat_received
                        );
                        self.arm_heartbeat_check(out, heartbeat.ballot.clone());
                        // HeartbeatCheckTimer is periodic and re-armed only in on_timer.
                        // Re-arming here would accumulate duplicate timers and trigger
                        // unnecessary election churn.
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

    fn on_timer(&mut self, timer: TimerMsg<A::Command>, out: &mut Out<Self>) {
        match timer {
            TimerMsg::HeartbeatTimer(timer) => {
                // If we are the active leader, send heartbeat to all servers.
                if self.active && self.ballot_leader.as_ref() == Some(&timer.ballot) {
                    let heartbeat = GenericMsg::Heartbeat(crate::Heartbeat {
                        ballot: self.ballot_leader.clone().unwrap(),
                        executed_through: self.slot_out.saturating_sub(1), // We can send slot_out-1 because the followers can infer that we've executed all slots up to slot_out-1, and the followers only need to know the highest slot we've executed for garbage collection purposes.
                        log: self.log.iter().filter_map(|(&slot, entry)| {
                            if entry.status != PaxosLogSlotStatus::Empty && entry.command.is_some() {
                                Some((slot, entry.command.clone().unwrap()))
                            } else {
                                None
                            }
                        }).collect(),
                    });
                    self.broadcast_other_servers(heartbeat, out);
                }
                if self.active {
                    out.set_timer(
                        TimerMsg::HeartbeatTimer(crate::HeartbeatTimer {
                            ballot: self.ballot_leader.clone().unwrap(),
                        }),
                        HEARTBEAT_MS,
                        HEARTBEAT_MS,
                    );
                }
                // - `HeartbeatTimer`: If leader, send `Msg::Heartbeat` to all servers.
                // Reset timer.
            }
            TimerMsg::HeartbeatCheckTimer(timer) => {
                let current_ballot = self.ballot_leader.clone().unwrap();
                warn!(
                    "[{}] T14TRACE hb_check_fire timer_ballot={:?} current_ballot={:?} active={} leader_heartbeat_received={} slot_in={} slot_out={}",
                    self.address,
                    timer.ballot,
                    current_ballot,
                    self.active,
                    self.leader_heartbeat_received,
                    self.slot_in,
                    self.slot_out
                );

                // Heartbeat checks are only meaningful while following.
                if self.active {
                    warn!("[{}] T14TRACE hb_check_skip reason=active", self.address);
                    return;
                }

                if timer.ballot != current_ballot {
                    // TODO: Come back to this; can't a leader work on multiple ballots at the same time?
                    //self.arm_heartbeat_check(out, current_ballot);
                    warn!(
                        "[{}] T14TRACE hb_check_skip reason=stale timer_ballot={:?} current_ballot={:?}",
                        self.address,
                        timer.ballot,
                        current_ballot
                    );
                    return;
                }

                let saw_heartbeat = std::mem::replace(&mut self.leader_heartbeat_received, false);
                warn!(
                    "[{}] T14TRACE hb_check_consume saw_heartbeat={} ballot={:?}",
                    self.address,
                    saw_heartbeat,
                    self.ballot_leader
                );

                if !saw_heartbeat {
                    let old_ballot = self.ballot_leader.clone().unwrap();
                    self.ballot_leader = Some(Ballot {
                        seq_num: self.ballot_leader.as_ref().unwrap().seq_num + 1,
                        address: self.address.clone(),
                    });
                    // Entering election mode: clear stale forwarding hint to old leader.
                    self.active_leader_ballot = None;
                    warn!(
                        "[{}] T14TRACE hb_check_timeout transition=increment_ballot old_ballot={:?} new_ballot={:?}",
                        self.address,
                        old_ballot,
                        self.ballot_leader
                    );
                    self.spawn_scout(out);
                }

                self.arm_heartbeat_check(out, self.ballot_leader.clone().unwrap());
            }
            // Scout
            TimerMsg::PaxosPhase1Timer(timer) => {
            
                // TODO: Consider whether we want to only retry if we are the active leader
                // THIS would not make sense because phase 1 is about becoming the active leader if my logic is correct

                // Retry any in-progress Phase 1 operations. This is important for liveness when messages are dropped.
                if let Some(state) = self.scout_state.get(&timer.scout_sequence_num).cloned() {
                    let retry_targets: Vec<Address> = self
                        .servers
                        .iter()
                        .filter(|server| state.wait_for.contains(*server))
                        .cloned()
                        .collect();
                    let ballot = state.ballot.clone().unwrap();
                    for server in retry_targets {
                        let p1a = P1a { scout_sequence_num: timer.scout_sequence_num, ballot: ballot.clone() };
                        self.dispatch_local_or_send(
                            server,
                            p1a,
                            GenericMsg::Prepare,
                            Self::handle_prepare,
                            out,
                        );
                    }
                    out.set_timer(
                        TimerMsg::PaxosPhase1Timer(
                            crate::PaxosPhase1Timer {
                                scout_sequence_num: timer.scout_sequence_num,
                                scout_state: state
                            }),
                        PAXOS_RETRY_MS,
                        PAXOS_RETRY_MS,
                    );
                }
                
                //- `PaxosTimer`: Retry any in-progress Phase 1 or Phase 2 operations.
            }
            // Commander
            TimerMsg::PaxosPhase2Timer(timer) => {
                
                // TODO: Consider whether we want to only retry if we are the active leader
                /*if !self.active {
                    return;
                }*/

                // Retry any in-progress Phase 2 operations. This is important for liveness when messages are dropped.
                if let Some(state) = self.commander_state.get(&timer.commander_sequence_num).cloned() {
                    let retry_targets: Vec<Address> = self
                        .servers
                        .iter()
                        .filter(|server| state.wait_for.contains(*server))
                        .cloned()
                        .collect();
                    let pvalue = state.pvalue.clone();
                    for server in retry_targets {
                        let p2a = P2a { commander_sequence_num: timer.commander_sequence_num, pvalue: pvalue.clone() };
                        self.dispatch_local_or_send(
                            server,
                            p2a,
                            GenericMsg::Accept,
                            Self::handle_accept,
                            out,
                        );
                    }
                    
                    out.set_timer(
                        TimerMsg::PaxosPhase2Timer(
                            crate::PaxosPhase2Timer {
                                commander_sequence_num: timer.commander_sequence_num,
                                commander_state: state
                            }),
                        PAXOS_RETRY_MS,
                        PAXOS_RETRY_MS,
                    );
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
