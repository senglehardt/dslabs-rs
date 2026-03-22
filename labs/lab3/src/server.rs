//! PaxosServer — the Paxos consensus node (generic over Application).

use checker::KvCommand;
use framework::{Address, Node, Out};
use serde::{Deserialize, Serialize};

use crate::amo::{GenericAMOApplication, PaxosApp};
use crate::kvstore::KVStore;
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;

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
