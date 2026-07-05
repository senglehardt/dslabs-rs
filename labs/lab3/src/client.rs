//! PaxosClient — the Paxos client node (generic over Command/Result types).

use checker::{KvCommand, KvResult};
use framework::{Address, Client, Node, Out};

use crate::amo::{GenericAMOCommand, PaxosCommand, PaxosResult};
use crate::messages::GenericMsg;
use crate::timers::TimerMsg;
use crate::{AMOCommand, CLIENT_RETRY_MS, ClientTimer, PaxosRequest};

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
    type Timer = TimerMsg<C>;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No-op — client waits for send_command.
    }

    fn handle(&mut self, msg: GenericMsg<C, R>, _from: Address, _out: &mut Out<Self>) {
        // todo!()
        match msg {
            GenericMsg::PaxosReply(reply) => {
                //if self.pending.is_some() {
                if reply.result.seq_num == self.seq_num {
                    self.result = Some(reply.result.result);
                    self.pending = None;
                }
                //}
            }
            _ => {}
        }
    }

    fn on_timer(&mut self, timer: TimerMsg<C>, out: &mut Out<Self>) {
        if let TimerMsg::ClientTimer(client_timer) = timer
            && let Some(pending) = &self.pending
            && pending.seq_num == client_timer.seq_num
        {
            if !self.servers.is_empty() {
                out.broadcast(
                    self.servers.clone(),
                    GenericMsg::PaxosRequest(PaxosRequest {
                        command: pending.clone(),
                    }),
                );
            }
            out.set_timer(
                TimerMsg::ClientTimer(ClientTimer {
                    seq_num: pending.seq_num,
                }),
                crate::CLIENT_RETRY_MS,
                crate::CLIENT_RETRY_MS,
            );
        }
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type PaxosClient = GenericPaxosClient<KvCommand, KvResult>;

impl Client for PaxosClient {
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
        if self.servers.len() > 0 {
            out.broadcast(
                self.servers.clone(),
                GenericMsg::PaxosRequest(PaxosRequest {
                    command: amo_command,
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

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<KvResult> {
        self.result.clone()
    }
}

/*

**`send_command`**: Increment `seq_num`.
Build `AMOCommand { client: self.address, seq_num, command }`.
Store as `self.pending`. Broadcast `Msg::PaxosRequest(PaxosRequest { command })` to all servers (you don't know who is leader).
Set `ClientTimer` with `CLIENT_RETRY_MS`.

**`handle`** (`Msg::PaxosReply(reply)`):
If `reply.result.seq_num == self.seq_num`, store `reply.result.result` as `self.result`.

**`on_timer`** (`ClientTimer`): If no result yet, rebroadcast the pending request and reset the timer.

*/
