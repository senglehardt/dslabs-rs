//! Blocking wrapper around a [`Client`] + [`Node`] for use in the live runner.
//!
//! [`ClientWorker`] spawns the client node in its own OS thread (identical to
//! how [`crate::run_state::RunState`] manages server nodes) and exposes a
//! synchronous blocking [`ClientWorker::issue`] method.
//!
//! This fixes two bugs in the original Rust port vs. the Java framework:
//!
//! **Bug 1** — `get_result()` was non-blocking. `issue()` now blocks until
//! the result is available, matching Java's `getResult()` which calls
//! `wait()` on the monitor.
//!
//! **Bug 3** — handlers never signaled the caller. The node thread now
//! checks `has_result()` after every handler invocation and signals the
//! waiting caller via a `Condvar`.

use std::sync::{Arc, Condvar, Mutex};
use std::thread;
use std::time::Duration;

use framework::{Address, Client, Node, Out};

use crate::network::{Delivery, Network};

struct Shared<C: Client> {
    client: C,
    result_ready: bool,
}

/// A blocking wrapper around a [`Client`] + [`Node`] implementation.
///
/// The client runs in a background OS thread. Call [`ClientWorker::issue`]
/// to send a command and block until the result arrives.
pub struct ClientWorker<C>
where
    C: Client + Send + 'static,
{
    pair: Arc<(Mutex<Shared<C>>, Condvar)>,
    network: Network,
    addr: Address,
}

impl<C> ClientWorker<C>
where
    C: Client + Send + 'static,
    C::Msg: Send,
    C::Timer: Send,
{
    /// Create a new `ClientWorker`, register it on the network, and spawn its event-loop thread.
    pub fn new(client: C, net: Network, addr: Address) -> Self {
        let pair = Arc::new((
            Mutex::new(Shared {
                client,
                result_ready: false,
            }),
            Condvar::new(),
        ));

        let rx = net.register(addr.clone());
        let pair_thread = Arc::clone(&pair);
        let net_thread = net.clone();
        let addr_thread = addr.clone();

        thread::Builder::new()
            .name(format!("client-{}", addr))
            .spawn(move || {
                // Initialize.
                {
                    let mut guard = pair_thread.0.lock().unwrap();
                    let mut out = Out::<C>::new();
                    guard.client.init(&mut out);
                    drain_out_to_net(&mut out, &net_thread, &addr_thread);
                }
                // Event loop.
                loop {
                    match rx.recv_timeout(Duration::from_millis(10)) {
                        Ok(Delivery::Message { from, msg_json, .. }) => {
                            let msg: C::Msg = serde_json::from_str(&msg_json)
                                .expect("ClientWorker: failed to deserialize message");
                            let mut guard = pair_thread.0.lock().unwrap();
                            let mut out = Out::<C>::new();
                            guard.client.handle(msg, from, &mut out);
                            drain_out_to_net(&mut out, &net_thread, &addr_thread);
                            if guard.client.has_result() {
                                guard.result_ready = true;
                                pair_thread.1.notify_one();
                            }
                        }
                        Ok(Delivery::Timer { timer_json, .. }) => {
                            let timer: C::Timer = serde_json::from_str(&timer_json)
                                .expect("ClientWorker: failed to deserialize timer");
                            let mut guard = pair_thread.0.lock().unwrap();
                            let mut out = Out::<C>::new();
                            guard.client.on_timer(timer, &mut out);
                            drain_out_to_net(&mut out, &net_thread, &addr_thread);
                            if guard.client.has_result() {
                                guard.result_ready = true;
                                pair_thread.1.notify_one();
                            }
                        }
                        Err(std::sync::mpsc::RecvTimeoutError::Timeout) => continue,
                        Err(std::sync::mpsc::RecvTimeoutError::Disconnected) => break,
                    }
                }
            })
            .expect("ClientWorker: failed to spawn thread");

        ClientWorker {
            pair,
            network: net,
            addr,
        }
    }

    /// Send a command and block until the result is available (or panic after 10 seconds).
    pub fn issue(&self, cmd: C::Command) -> C::Result {
        let pending_sends: Vec<(Address, String)>;
        let pending_timers: Vec<(String, u64, u64)>;
        {
            let mut guard = self.pair.0.lock().unwrap();
            guard.result_ready = false;
            let mut out = Out::<C>::new();
            guard.client.send_command(cmd, &mut out);
            pending_sends = out
                .drain_messages()
                .into_iter()
                .map(|env| {
                    let json =
                        serde_json::to_string(&env.msg).expect("ClientWorker: serialize message");
                    (env.to, json)
                })
                .collect();
            pending_timers = out
                .drain_timers()
                .into_iter()
                .map(|env| {
                    let json =
                        serde_json::to_string(&env.timer).expect("ClientWorker: serialize timer");
                    (json, env.min_ms, env.max_ms)
                })
                .collect();
        }
        for (to, json) in pending_sends {
            self.network.send(self.addr.clone(), to, json);
        }
        for (json, min_ms, max_ms) in pending_timers {
            self.network.deliver_timer(&self.addr, json, min_ms, max_ms);
        }
        let guard = self.pair.0.lock().unwrap();
        let (mut guard, timed_out) = self
            .pair
            .1
            .wait_timeout_while(guard, Duration::from_secs(10), |s| !s.result_ready)
            .unwrap();
        if timed_out.timed_out() {
            panic!(
                "ClientWorker::issue: no result after 10s at {:?}. \
                 Check that send_command and handlers are implemented.",
                self.addr
            );
        }
        guard
            .client
            .get_result()
            .expect("ClientWorker: has_result() true but get_result() returned None")
    }
}

fn drain_out_to_net<C: Node>(out: &mut Out<C>, net: &Network, from: &Address) {
    for env in out.drain_messages() {
        let json =
            serde_json::to_string(&env.msg).expect("ClientWorker: serialize outgoing message");
        net.send(from.clone(), env.to, json);
    }
    for env in out.drain_timers() {
        let json =
            serde_json::to_string(&env.timer).expect("ClientWorker: serialize outgoing timer");
        net.deliver_timer(from, json, env.min_ms, env.max_ms);
    }
}
