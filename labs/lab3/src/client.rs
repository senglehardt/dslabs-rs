//! PaxosClient — the Paxos client node (generic over Command/Result types).

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Node, Out};

use crate::{AMOCommand, CLIENT_RETRY_MS, ClientTimer, PaxosRequest};
use crate::amo::{GenericAMOCommand, PaxosCommand, PaxosResult};
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;

// ---------------------------------------------------------------------------
// GenericPaxosClient — student stub (generic over Command/Result)
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct GenericPaxosClient<C: PaxosCommand, R: PaxosResult> {
    pub address: Address,
    pub servers: Vec<Address>,
    pub pending: Option<GenericAMOCommand<C>>,
    pub seq_num: u64,
    pub result: Option<R>,
}

impl<C: PaxosCommand, R: PaxosResult> GenericPaxosClient<C, R> {
    pub fn new(address: Address, servers: Vec<Address>) -> Self {
        GenericPaxosClient {
            address,
            servers,
            pending: None,
            seq_num: 0,
            result: None,
        }
    }
}

impl<C: PaxosCommand, R: PaxosResult> Node for GenericPaxosClient<C, R> {
    type Msg = GenericMsg<C, R>;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No-op — client waits for send_command.
    }

    fn handle(&mut self, _msg: GenericMsg<C, R>, _from: Address, _out: &mut Out<Self>) {
        todo!()
    }

    fn on_timer(&mut self, _timer: TimerMsg, out: &mut Out<Self>) {
        todo!()
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type PaxosClient = GenericPaxosClient<KvCommand, KvResult>;

impl Client for PaxosClient {
    type Command = KvCommand;
    type Result = KvResult;

    fn send_command(&mut self, cmd: KvCommand, out: &mut Out<Self>) {
        todo!()
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone()
    }
}
