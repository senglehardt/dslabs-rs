//! Live runner state: manages heterogeneous nodes in dedicated threads.
//!
//! [`RunState`] owns a [`Network`] and spawns one OS thread per registered node.
//! Each thread runs a loop: receive from inbox → deserialize → call handler → drain
//! outputs → route back through the network. Timers are tracked in a per-thread
//! [`BinaryHeap`] and fire when their deadline passes.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::sync::mpsc;
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use framework::{Address, Node, Out};
use serde_json;

use crate::network::{Delivery, Network};

// Type alias for the timer heap to avoid complex type annotations
type TimerHeap = BinaryHeap<Reverse<(Instant, String, u64, u64)>>;
// ---------------------------------------------------------------------------
// AnyNode trait — type-erased node interface
// ---------------------------------------------------------------------------

/// Type-erased interface for a node that can be run in a thread.
///
/// This trait hides the concrete `N: Node` type so that [`RunState`] can store
/// heterogeneous nodes in a single collection.
pub trait AnyNode: Send {
    /// Initialize the node, returning any outbound deliveries to route.
    fn init_node(&mut self, net: &Network, addr: &Address, timer_heap: &mut TimerHeap);

    /// Process a single delivery (message or timer).
    fn run_one(
        &mut self,
        delivery: Delivery,
        net: &Network,
        addr: &Address,
        timer_heap: &mut TimerHeap,
    );
}

// ---------------------------------------------------------------------------
// NodeRunner<N> — concrete generic wrapper
// ---------------------------------------------------------------------------

/// Wraps a concrete `N: Node` and implements [`AnyNode`] via serde
/// deserialization of the JSON payloads in [`Delivery`].
struct NodeRunner<N: Node> {
    node: N,
}

impl<N: Node> NodeRunner<N> {
    fn new(node: N) -> Self {
        NodeRunner { node }
    }

    /// Drain all outputs from `out` and route them through the network.
    fn drain_outputs(
        &mut self,
        out: &mut Out<N>,
        net: &Network,
        addr: &Address,
        mut timer_heap: Option<&mut TimerHeap>,
    ) {
        // Drain messages: serialize and send through network
        for envelope in out.drain_messages() {
            let msg_json =
                serde_json::to_string(&envelope.msg).expect("failed to serialize outbound message");
            net.send(addr.clone(), envelope.to, msg_json);
        }

        // Drain timers: schedule into the timer heap if provided, otherwise deliver immediately
        for timer_env in out.drain_timers() {
            let timer_json =
                serde_json::to_string(&timer_env.timer).expect("failed to serialize timer");
            if let Some(heap) = timer_heap.as_deref_mut() {
                // Pick a random delay in [min_ms, max_ms]
                let delay_ms = if timer_env.max_ms > timer_env.min_ms {
                    // Simple deterministic midpoint for now (no rand dependency)
                    (timer_env.min_ms + timer_env.max_ms) / 2
                } else {
                    timer_env.min_ms
                };
                let deadline = Instant::now() + Duration::from_millis(delay_ms);
                heap.push(Reverse((
                    deadline,
                    timer_json,
                    timer_env.min_ms,
                    timer_env.max_ms,
                )));
            } else {
                // Fallback: deliver timer directly (used during init)
                net.deliver_timer(addr, timer_json, timer_env.min_ms, timer_env.max_ms);
            }
        }

        // Drain local messages (sub-node communication) — deliver to the
        // same node's handle_local in a loop until quiescence.
        let mut pending_locals = out.drain_local();
        let mut local_rounds = 0usize;
        while !pending_locals.is_empty() {
            local_rounds += 1;
            assert!(
                local_rounds <= 1000,
                "local message dispatch exceeded 1000 rounds — infinite loop?"
            );
            let batch = std::mem::take(&mut pending_locals);
            for local_env in batch {
                let mut local_out = Out::<N>::new();
                self.node
                    .handle_local(local_env.msg, addr.clone(), &mut local_out);
                // Route any network messages / timers produced by the local handler.
                for envelope in local_out.drain_messages() {
                    let msg_json = serde_json::to_string(&envelope.msg)
                        .expect("failed to serialize outbound message");
                    net.send(addr.clone(), envelope.to, msg_json);
                }
                for timer_env in local_out.drain_timers() {
                    let timer_json =
                        serde_json::to_string(&timer_env.timer).expect("failed to serialize timer");
                    if let Some(heap) = timer_heap.as_deref_mut() {
                        let delay_ms = if timer_env.max_ms > timer_env.min_ms {
                            (timer_env.min_ms + timer_env.max_ms) / 2
                        } else {
                            timer_env.min_ms
                        };
                        let deadline = Instant::now() + Duration::from_millis(delay_ms);
                        heap.push(Reverse((
                            deadline,
                            timer_json,
                            timer_env.min_ms,
                            timer_env.max_ms,
                        )));
                    } else {
                        net.deliver_timer(addr, timer_json, timer_env.min_ms, timer_env.max_ms);
                    }
                }
                pending_locals.extend(local_out.drain_local());
            }
        }
    }
}

impl<N: Node + Send + 'static> AnyNode for NodeRunner<N> {
    fn init_node(&mut self, net: &Network, addr: &Address, timer_heap: &mut TimerHeap) {
        let mut out = Out::<N>::new();
        self.node.init(&mut out);
        self.drain_outputs(&mut out, net, addr, Some(timer_heap));
    }

    fn run_one(
        &mut self,
        delivery: Delivery,
        net: &Network,
        addr: &Address,
        timer_heap: &mut TimerHeap,
    ) {
        let mut out = Out::<N>::new();
        match delivery {
            Delivery::Message { from, msg_json, .. } => {
                let msg: N::Msg =
                    serde_json::from_str(&msg_json).expect("failed to deserialize message");
                self.node.handle(msg, from, &mut out);
            }
            Delivery::Timer { timer_json, .. } => {
                let timer: N::Timer =
                    serde_json::from_str(&timer_json).expect("failed to deserialize timer");
                self.node.on_timer(timer, &mut out);
            }
        }
        self.drain_outputs(&mut out, net, addr, Some(timer_heap));
    }
}

// ---------------------------------------------------------------------------
// NodeThread — bookkeeping for a running node thread
// ---------------------------------------------------------------------------

struct RegisteredNode {
    addr: Address,
    node: Box<dyn AnyNode>,
    timer_heap: Option<TimerHeap>,
}

struct RunningThread {
    addr: Address,
    handle: JoinHandle<()>,
    return_rx: mpsc::Receiver<(Box<dyn AnyNode>, TimerHeap)>,
}

// ---------------------------------------------------------------------------
// RunState
// ---------------------------------------------------------------------------

/// Manages a set of heterogeneous nodes, each running in its own OS thread.
///
/// # Lifecycle
/// 1. Create with [`RunState::new`]
/// 2. Register nodes with [`RunState::add_node`]
/// 3. Start all threads with [`RunState::start`]
/// 4. Interact (send messages via the network)
/// 5. Shut down with [`RunState::stop`]
pub struct RunState {
    network: Network,
    registered: Vec<RegisteredNode>,
    threads: Vec<RunningThread>,
    running: bool,
}

impl RunState {
    /// Create a new `RunState` with an empty network.
    pub fn new() -> Self {
        RunState {
            network: Network::new(),
            registered: Vec::new(),
            threads: Vec::new(),
            running: false,
        }
    }

    /// Create a new `RunState` with a pre-existing network.
    pub fn with_network(network: Network) -> Self {
        RunState {
            network,
            registered: Vec::new(),
            threads: Vec::new(),
            running: false,
        }
    }

    /// Get a reference to the underlying network.
    pub fn network(&self) -> &Network {
        &self.network
    }

    /// Register a node at the given address.
    ///
    /// The node is type-erased and stored until [`RunState::start`] is called.
    ///
    /// # Panics
    /// Panics if already running.
    pub fn add_node<N: Node + Send + 'static>(&mut self, addr: Address, node: N) {
        assert!(!self.running, "Cannot add nodes while running");
        self.registered.push(RegisteredNode {
            addr,
            node: Box::new(NodeRunner::new(node)),
            timer_heap: None,
        });
    }

    /// Start all registered nodes in their own threads.
    ///
    /// Node initialization is performed **sequentially on the calling thread**
    /// (in registration order) before any per-node thread is spawned.  This
    /// guarantees deterministic message ordering during init — matching the
    /// single-threaded event-loop semantics of the Java DSLabs runner — so that
    /// the first registered server always becomes primary in primary-backup
    /// tests.
    ///
    /// After all nodes are initialized, each node is handed off to its own
    /// thread which enters the normal event loop (timer checks + message
    /// receive).
    ///
    /// # Panics
    /// Panics if already running.
    pub fn start(&mut self) {
        assert!(!self.running, "RunState is already running");
        self.running = true;

        let nodes = std::mem::take(&mut self.registered);

        let mut prepared: Vec<(Address, Box<dyn AnyNode>, mpsc::Receiver<Delivery>, Option<TimerHeap>)> = Vec::new();
        for registered in nodes {
            let rx = self.network.register(registered.addr.clone());
            prepared.push((registered.addr, registered.node, rx, registered.timer_heap));
        }

        let mut ready: Vec<(
            Address,
            Box<dyn AnyNode>,
            mpsc::Receiver<Delivery>,
            TimerHeap,
        )> = Vec::new();
        for (addr, mut node, rx, saved_heap) in prepared {
            let timer_heap = match saved_heap {
                Some(heap) => heap,
                None => {
                    let mut heap = TimerHeap::new();
                    node.init_node(&self.network, &addr, &mut heap);
                    heap
                }
            };
            ready.push((addr, node, rx, timer_heap));
        }

        for (addr, node, rx, timer_heap) in ready {
            let net = self.network.clone();
            let thread_addr = addr.clone();
            let (return_tx, return_rx) = mpsc::channel();
            let handle = thread::Builder::new()
                .name(format!("node-{}", addr))
                .spawn(move || {
                    node_thread_loop_preinit(node, &net, &thread_addr, rx, timer_heap, return_tx);
                })
                .expect("failed to spawn node thread");

            self.threads.push(RunningThread { addr, handle, return_rx });
        }
    }

    /// Stop all running node threads.
    ///
    /// Clears all network senders (disconnecting inboxes), then joins all threads.
    pub fn stop(&mut self) {
        if !self.running {
            return;
        }
        self.network.clear();

        let threads = std::mem::take(&mut self.threads);
        for t in threads {
            let returned = t.return_rx.recv().ok();
            if let Err(e) = t.handle.join() {
                log::error!("Node thread {:?} panicked: {:?}", t.addr, e);
            }
            if let Some((node, timer_heap)) = returned {
                self.registered.push(RegisteredNode {
                    addr: t.addr,
                    node,
                    timer_heap: Some(timer_heap),
                });
            }
        }
        self.running = false;
    }

    /// Returns `true` if nodes are currently running.
    pub fn is_running(&self) -> bool {
        self.running
    }

    /// Remove a running node: deregister its inbox from the network and join its
    /// thread. The node's thread will exit once its inbox is disconnected.
    ///
    /// This is the Rust equivalent of Java's `runState.removeNode(addr)` used in
    /// crash-restart tests.
    ///
    /// # Panics
    /// Panics if not currently running.
    pub fn remove_node(&mut self, addr: &Address) {
        assert!(self.running, "Cannot remove nodes when not running");
        self.network.deregister(addr);
        let idx = self.threads.iter().position(|t| &t.addr == addr);
        if let Some(i) = idx {
            let t = self.threads.remove(i);
            if let Err(e) = t.handle.join() {
                log::error!("Node thread {:?} panicked during remove: {:?}", addr, e);
            }
        }
    }

    /// Add a new node and immediately start it in its own thread while the
    /// system is already running. The node gets a fresh inbox and is initialized
    /// before entering the event loop.
    ///
    /// This is the Rust equivalent of Java's `runState.addServer(server(n))` used
    /// in crash-restart tests to bring up a fresh replacement server.
    ///
    /// # Panics
    /// Panics if not currently running, or if `addr` is already registered.
    pub fn add_node_running<N: Node + Send + 'static>(&mut self, addr: Address, node: N) {
        assert!(
            self.running,
            "Use add_node() before start() when not running"
        );
        let mut boxed: Box<dyn AnyNode> = Box::new(NodeRunner::new(node));
        let net = self.network.clone();
        let rx = net.register(addr.clone());
        let thread_addr = addr.clone();
        let (return_tx, return_rx) = mpsc::channel();
        let handle = thread::Builder::new()
            .name(format!("node-{}", addr))
            .spawn(move || {
                node_thread_loop(boxed.as_mut(), &net, &thread_addr, rx, return_tx);
            })
            .expect("failed to spawn node thread");
        self.threads.push(RunningThread { addr, handle, return_rx });
    }
}

impl Default for RunState {
    fn default() -> Self {
        Self::new()
    }
}

impl Drop for RunState {
    fn drop(&mut self) {
        self.stop();
    }
}

// ---------------------------------------------------------------------------
// Node thread main loop
// ---------------------------------------------------------------------------

/// Main loop for a node thread.
///
/// Initializes the node, then loops: check for due timers, receive a delivery
/// with a short timeout, process it.
fn node_thread_loop(
    node: &mut dyn AnyNode,
    net: &Network,
    addr: &Address,
    rx: mpsc::Receiver<Delivery>,
    _return_tx: mpsc::Sender<(Box<dyn AnyNode>, TimerHeap)>,
) {
    let mut timer_heap = TimerHeap::new();
    node.init_node(net, addr, &mut timer_heap);
    event_loop(node, net, addr, rx, &mut timer_heap);
}

/// Variant of the node thread loop for nodes that were already initialized on
/// the main thread (used by `start()`).
fn node_thread_loop_preinit(
    mut node: Box<dyn AnyNode>,
    net: &Network,
    addr: &Address,
    rx: mpsc::Receiver<Delivery>,
    mut timer_heap: TimerHeap,
    return_tx: mpsc::Sender<(Box<dyn AnyNode>, TimerHeap)>,
) {
    event_loop(node.as_mut(), net, addr, rx, &mut timer_heap);
    let _ = return_tx.send((node, timer_heap));
}

fn event_loop(
    node: &mut dyn AnyNode,
    net: &Network,
    addr: &Address,
    rx: mpsc::Receiver<Delivery>,
    timer_heap: &mut TimerHeap,
) {
    loop {
        while let Some(Reverse((deadline, _, _, _))) = timer_heap.peek() {
            if *deadline > Instant::now() {
                break;
            }

            let Reverse((_, timer_json, min_ms, max_ms)) = timer_heap.pop().unwrap();
            node.run_one(
                Delivery::Timer {
                    timer_json,
                    min_ms,
                    max_ms,
                },
                net,
                addr,
                timer_heap,
            );
        }

        let recv_timeout = timer_heap
            .peek()
            .map(|Reverse((deadline, _, _, _))| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(10))
            })
            .unwrap_or(Duration::from_millis(10));

        // Block on receiving the next delivery.
        // When the network is cleared (stop), this returns Err and the thread exits.
        match rx.recv_timeout(recv_timeout) {
            Ok(delivery) => {
                node.run_one(delivery, net, addr, timer_heap);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {
                // No message — continue loop so due timers can be processed.
                continue;
            }
            Err(mpsc::RecvTimeoutError::Disconnected) => {
                // Network shut down — exit thread
                break;
            }
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::network::Network;
    use framework::{Message, Timer};

    // -- Minimal test node --------------------------------------------------

    #[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    enum TestMsg {
        Ping,
        Pong,
    }
    impl Message for TestMsg {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
    enum TestTimer {
        Heartbeat,
    }
    impl Timer for TestTimer {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct EchoNode;

    impl Node for EchoNode {
        type Msg = TestMsg;
        type Timer = TestTimer;

        fn init(&mut self, _out: &mut Out<Self>) {}

        fn handle(&mut self, msg: TestMsg, from: Address, out: &mut Out<Self>) {
            match msg {
                TestMsg::Ping => {
                    out.send(from, TestMsg::Pong);
                }
                TestMsg::Pong => {
                    // do nothing
                }
            }
        }

        fn on_timer(&mut self, _timer: TestTimer, _out: &mut Out<Self>) {}
    }

    // -- Tests --------------------------------------------------------------

    #[test]
    fn add_node_and_start_stop() {
        let mut rs = RunState::new();
        let addr = Address::new("echo1");
        rs.add_node(addr, EchoNode);
        rs.start();
        assert!(rs.is_running());

        // Give threads a moment to start
        std::thread::sleep(Duration::from_millis(50));

        rs.stop();
        assert!(!rs.is_running());
    }

    #[test]
    fn send_message_between_nodes() {
        let net = Network::new();
        let mut rs = RunState::with_network(net.clone());

        let a = Address::new("a");
        let b = Address::new("b");

        rs.add_node(a.clone(), EchoNode);
        rs.add_node(b.clone(), EchoNode);

        rs.start();

        // Send Ping from external "client" to node "a"
        // Node "a" will try to reply with Pong to "from", but since "from"
        // is external, it won't be delivered. That's fine — we just verify no panic.
        net.send(Address::new("client"), a.clone(), r#""Ping""#.to_string());

        // Give threads time to process
        std::thread::sleep(Duration::from_millis(100));

        rs.stop();
    }

    #[test]
    fn echo_node_replies_with_pong() {
        // Set up: node "a" is an EchoNode. We'll register a spy inbox for "spy",
        // send a Ping to "a" from "spy", and verify "spy" receives a Pong.
        let net = Network::new();
        let spy_rx = net.register(Address::new("spy"));

        let mut rs = RunState::with_network(net.clone());
        let a = Address::new("a");
        rs.add_node(a.clone(), EchoNode);
        rs.start();

        // Send Ping to "a" from "spy"
        net.send(Address::new("spy"), a.clone(), r#""Ping""#.to_string());

        // Wait for response
        let delivery = spy_rx.recv_timeout(Duration::from_secs(2)).unwrap();
        match delivery {
            Delivery::Message { from, msg_json, .. } => {
                assert_eq!(from, a);
                let msg: TestMsg = serde_json::from_str(&msg_json).unwrap();
                assert_eq!(msg, TestMsg::Pong);
            }
            _ => panic!("Expected Message delivery"),
        }

        rs.stop();
    }

    #[test]
    fn drop_stops_threads() {
        let net = Network::new();
        let mut rs = RunState::with_network(net.clone());
        rs.add_node(Address::new("n1"), EchoNode);
        rs.start();
        assert!(rs.is_running());
        // Drop should call stop
        drop(rs);
        // If we get here without hanging, the test passes
    }

    #[test]
    fn multiple_nodes_no_panic() {
        let mut rs = RunState::new();
        for i in 0..5 {
            rs.add_node(Address::new(format!("node{}", i)), EchoNode);
        }
        rs.start();
        std::thread::sleep(Duration::from_millis(50));
        rs.stop();
    }
}
