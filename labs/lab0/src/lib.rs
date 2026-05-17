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

    fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>) {
        match msg {
            Msg::PingRequest(req) => {
                //todo!()
                let ping: Ping = req.ping;
                let pong: Pong = self.app.execute(ping);
                out.send(from, Msg::PongReply(PongReply { pong: pong }))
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
            Msg::PongReply(reply) => {
                //todo!()
                self.result = Some(reply.pong);
            }
            Msg::PingRequest(_) => {
                // Client does not receive PingRequest
            }
        }
    }

    fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>) {
        match timer {
            TimerMsg::PingTimer(pt) => {
                if self.pending_ping.as_ref() == Some(&pt.ping) && self.result.is_none() {
                    out.send(
                        self.server.clone(),
                        Msg::PingRequest(PingRequest {
                            ping: pt.ping.clone(),
                        }),
                    );
                    out.set_timer(TimerMsg::PingTimer(pt), PING_RETRY_MS, PING_RETRY_MS);
                }
            }
        }
    }
}

impl Client for PingClient {
    type Command = Ping;
    type Result = Pong;

    fn send_command(&mut self, cmd: Ping, out: &mut Out<Self>) {
        //todo!()
        //store the ping, send PingRequest, set a retry timer
        self.pending_ping = Some(cmd.clone());
        out.send(
            self.server.clone(),
            Msg::PingRequest(PingRequest { ping: cmd.clone() }),
        );
        out.set_timer(
            TimerMsg::PingTimer(PingTimer { ping: cmd }),
            PING_RETRY_MS,
            PING_RETRY_MS,
        );
    }

    fn has_result(&self) -> bool {
        self.result.is_some()
    }

    fn get_result(&mut self) -> Option<Pong> {
        // Original java instruction was: "Check and wait for response from server"
        // We don't have to do this because ClientWorker::issue() blocks on a
        // Condvar until has_result() is true before calling get_result().
        // See below...
        self.result.clone()
    }
}

/*
Let me check how the framework drives the `Client` trait.

Searched codebase for "Client trait has_result get_result ClientWorker", 15 results

Yes, confirmed. The blocking wait happens entirely inside `ClientWorker` in the framework, not in `get_result`. Here's the flow:

1. `ClientWorker::issue()` calls your `send_command()`, then blocks on a `Condvar::wait_timeout_while` until `result_ready` is true.
2. The `ClientWorker`'s background event-loop thread delivers incoming messages/timers to your node's `handle()`/`on_timer()`. After every handler call it checks `has_result()` — if `true`, it sets `result_ready = true` and signals the `Condvar`.
3. `issue()` then unblocks and calls your `get_result()` — at that point the result is **guaranteed to already be set**, so a plain `self.result.clone()` is all that's needed.

This is exactly the same pattern as the Java version, where `getResult()` called `wait()` on a monitor and the message handler called `notifyAll()`. The Rust port just moved that synchronization into `ClientWorker` so the `Client` trait implementation stays simple.

Read [](file:///home/steve/repos/dslabs-rs/runner/src/client_worker.rs#1-1), lines 1 to 30

The `ClientWorker` module itself documents this in its header comments (lines 8–14) — the blocking/waiting responsibility was explicitly moved out of `get_result()` and into `ClientWorker::issue()` + a `Condvar`. Your `get_result()` comment can be completed as:

```rust
// We don't have to do this because ClientWorker::issue() blocks on a
// Condvar until has_result() is true before calling get_result().
```
*/

/*
PingClient::send_command()  — store the ping, send PingRequest, set a retry timer
PingClient::handle()        — on PongReply, store the result
PingClient::on_timer()      — if no reply yet, resend PingRequest and reset timer
PingServer::handle()        — on PingRequest, reply with PongReply

*/
