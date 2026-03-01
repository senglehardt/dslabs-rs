//! Lab 0: Ping-Pong protocol.
//!
//! Students implement `PingServer` and `PingClient` by filling in the `todo!()` stubs.

use framework::{Address, Application, Client, Command, Message, Node, Out, Result, Timer};
use serde::{Deserialize, Serialize};

// ---------------------------------------------------------------------------
// Application
// ---------------------------------------------------------------------------

/// Simple echo application: Ping → Pong.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PingApplication;

/// A ping command.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Ping(pub String);
impl Command for Ping {}

/// A pong result.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Pong(pub String);
impl Result for Pong {}

impl Application for PingApplication {
    type Command = Ping;
    type Result = Pong;

    fn execute(&mut self, cmd: Ping) -> Pong {
        Pong(cmd.0.clone())
    }
}

// ---------------------------------------------------------------------------
// Messages
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum Msg {
    PingRequest(PingRequest),
    PongReply(PongReply),
}
impl Message for Msg {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PingRequest {
    pub ping: Ping,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PongReply {
    pub pong: Pong,
}

// ---------------------------------------------------------------------------
// Timers
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum TimerMsg {
    PingTimer(PingTimer),
}
impl Timer for TimerMsg {}

pub const PING_RETRY_MS: u64 = 10;

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct PingTimer {
    pub ping: Ping,
}

// ---------------------------------------------------------------------------
// PingServer
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PingServer {
    pub address: Address,
    pub app: PingApplication,
}

impl PingServer {
    pub fn new(address: Address) -> Self {
        PingServer {
            address,
            app: PingApplication,
        }
    }
}

impl Node for PingServer {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No initialization necessary
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::PingRequest(_req) => {
                todo!()
            }
            Msg::PongReply(_) => {
                // Server does not receive PongReply
            }
        }
    }

    fn on_timer(&mut self, _timer: TimerMsg, _out: &mut Out<Self>) {
        // Server has no timers
    }
}

// ---------------------------------------------------------------------------
// PingClient
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct PingClient {
    pub address: Address,
    pub server: Address,
    pub pending_ping: Option<Ping>,
    pub result: Option<Pong>,
}

impl PingClient {
    pub fn new(address: Address, server: Address) -> Self {
        PingClient {
            address,
            server,
            pending_ping: None,
            result: None,
        }
    }
}

impl Node for PingClient {
    type Msg = Msg;
    type Timer = TimerMsg;

    fn init(&mut self, _out: &mut Out<Self>) {
        // No initialization necessary
    }

    fn handle(&mut self, msg: Msg, _from: Address, _out: &mut Out<Self>) {
        match msg {
            Msg::PongReply(_reply) => {
                todo!()
            }
            Msg::PingRequest(_) => {
                // Client does not receive PingRequest
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, _out: &mut Out<Self>) {
        match timer {
            TimerMsg::PingTimer(_pt) => {
                todo!()
            }
        }
    }
}

impl Client for PingClient {
    type Command = Ping;
    type Result = Pong;

    fn send_command(&mut self, cmd: Ping, out: &mut Out<Self>) {
        todo!()
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<Pong> {
        self.result.clone()
    }
}
