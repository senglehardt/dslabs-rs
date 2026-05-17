//! PaxosServer — the Paxos consensus node (generic over Application).

use std::collections::{BTreeMap, BTreeSet};

use checker::KvCommand;
use framework::{Address, Node, Out};
use serde::{Deserialize, Serialize};

use crate::PaxosRequest;
use crate::amo::{GenericAMOApplication, GenericAMOCommand, PaxosApp};
use crate::ballot::Ballot;
use crate::kvstore::KVStore;
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;
use crate::{HEARTBEAT_CHECK_MS, HeartbeatCheckTimer, PaxosCommand};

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
// GenericPaxosServer — student stub (generic over Application)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericPaxosServer<A: PaxosApp> {
    pub address: Address,
    pub servers: Vec<Address>,
    pub app: GenericAMOApplication<A>,
    // TODO: students add fields here for Paxos state (ballot, log, etc.)
    pub slot_in: u64,
    pub slot_out: u64,
    pub log: BTreeMap<u64, LogEntry<A::Command>>,
    pub requests: BTreeSet<PaxosRequest<A::Command>>,
    pub proposals: BTreeMap<u64, GenericAMOCommand<A::Command>>,
    pub decisions: BTreeMap<u64, GenericAMOCommand<A::Command>>,
    pub leaders: BTreeSet<Address>,
}

impl<A: PaxosApp> GenericPaxosServer<A> {
    pub fn new(address: Address, servers: Vec<Address>, app: A) -> Self {
        GenericPaxosServer {
            address,
            servers,
            app: GenericAMOApplication::new(app),
            slot_in: 1,
            slot_out: 0,
            log: BTreeMap::new(),
            requests: BTreeSet::new(),
            proposals: BTreeMap::new(),
            decisions: BTreeMap::new(),
            leaders: BTreeSet::new(),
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
    /// Returns the lowest slot number that still exists in
    /// the log — i.e., the first slot that hasn't been
    /// garbage-collected. In Multi-Paxos, once a slot is
    /// executed and all replicas have confirmed they've
    /// learned it, it can be "cleared" (discarded) to reclaim
    /// memory. This is sometimes called slot_out or the GC frontier.
    /// Default is 1 because no slots have been cleared yet.
    pub fn first_non_cleared(&self) -> u64 {
        // Minimum key that has not cleared
        self.log
            .iter()
            .find(|(_, entry)| entry.status != PaxosLogSlotStatus::Cleared)
            .map(|(&slot, _)| slot)
            .unwrap_or(1)
    }

    /// Last non-empty slot. Default: 0 (no non-empty slots).
    /// Returns the highest slot number that has any state —
    /// Accepted, Chosen, or Cleared. Slots beyond this are
    /// truly Empty (never touched). The checker uses this
    /// to know the extent of your log. Default is 0 because
    /// the log is completely empty.
    pub fn last_non_empty(&self) -> u64 {
        self.log.keys().next_back().copied().unwrap_or(0)
    }

    /// Propose a new command from a client request. The server should start the Paxos protocol to get it chosen. The server should reply to the client
    /// with the result once the command is chosen and executed. This is the main entry point for client requests to the PaxosServer. The server should handle this by initiating the Paxos protocol to get the
    /// command chosen, and then executing it and replying to the client with the result once it's chosen and executed. The server should also handle retries if the client resends the same request.
    /// This method is called by the client-facing code when a new client request arrives. The server should check if it has already seen this request (to handle retries), and if not, it should add it to its set of pending requests and start the Paxos protocol to get it chosen. Once the command is chosen and executed, the server should send a reply to the client with the result.
    pub fn propose(&mut self, _command: GenericAMOCommand<A::Command>, _out: &mut Out<Self>) {
        todo!()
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
    }

    fn handle(
        &mut self,
        msg: GenericMsg<A::Command, A::Result>,
        from: Address,
        out: &mut Out<Self>,
    ) {
        match msg {
            // ---------------------------------------------------------------
            // Replica
            // ---------------------------------------------------------------
            GenericMsg::PaxosRequest(request) => {
                // Client -> Replica: incoming client request to be proposed.
                eprintln!("[{}] Replica: PaxosRequest from {}", self.address, from);
                unimplemented!()
            }
            GenericMsg::Decide(decide) => {
                // Leader -> Replica: a slot has been chosen; execute and reply.
                eprintln!("[{}] Replica: Decide from {}", self.address, from);
                unimplemented!()
            }

            // ---------------------------------------------------------------
            // Leader
            // ---------------------------------------------------------------
            GenericMsg::Promise(promise) => {
                // p1b: Acceptor -> Leader. Response to Prepare (p1a).
                // Carries pvalues the acceptor has already accepted so the
                // leader can compute pmax and determine safe commands for Phase 2.
                eprintln!("[{}] Leader: Promise (p1b) from {}", self.address, from);
                unimplemented!()
            }
            GenericMsg::Accepted(accepted) => {
                // p2b: Acceptor -> Leader. Response to Accept (p2a).
                // Once a quorum of Accepted messages arrive for a slot,
                // the value is chosen and the leader broadcasts Decide.
                eprintln!("[{}] Leader: Accepted (p2b) from {}", self.address, from);
                unimplemented!()
            }
            GenericMsg::HeartbeatReply(heartbeat_reply) => {
                // Leader stability: reply to a Heartbeat ping.
                // Used by the active leader to confirm liveness of acceptors.
                eprintln!("[{}] Leader: HeartbeatReply from {}", self.address, from);
                unimplemented!()
            }

            // ---------------------------------------------------------------
            // Acceptor
            // ---------------------------------------------------------------
            GenericMsg::Prepare(prepare) => {
                // p1a: Leader -> Acceptor. Phase 1 request.
                // The leader broadcasts Prepare(ballot) to claim a new ballot.
                // Acceptor replies with Promise (p1b) if ballot > its current promise.
                eprintln!("[{}] Acceptor: Prepare (p1a) from {}", self.address, from);
                unimplemented!()
            }
            GenericMsg::Accept(accept) => {
                // p2a: Leader -> Acceptor. Phase 2 request.
                // The leader sends Accept(ballot, slot, command) after winning Phase 1.
                // Acceptor replies with Accepted (p2b) if ballot >= its current promise.
                eprintln!("[{}] Acceptor: Accept (p2a) from {}", self.address, from);
                unimplemented!()
            }

            // ---------------------------------------------------------------
            // Leader stability
            // ---------------------------------------------------------------
            GenericMsg::Heartbeat(heartbeat) => {
                // Leader stability: periodic ping from the active leader.
                // Servers use this to detect leader failure via HeartbeatCheckTimer.
                eprintln!(
                    "[{}] Leader stability: Heartbeat from {}",
                    self.address, from
                );
                unimplemented!()
            }

            _ => {}
        }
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
