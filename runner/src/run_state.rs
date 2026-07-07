//! Live runner state: manages heterogeneous nodes in dedicated threads.
//!
//! [`RunState`] owns a [`Network`] and spawns one OS thread per registered node.
//! Each thread runs a loop: receive from inbox → deserialize → call handler → drain
//! outputs → route back through the network. Timers are tracked in a per-thread
//! [`BinaryHeap`] and fire when their deadline passes.

use std::cmp::Reverse;
use std::collections::BinaryHeap;
use std::any::Any;
use std::hash::{Hash, Hasher};
use std::sync::mpsc;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::thread::{self, JoinHandle};
use std::time::{Duration, Instant};

use framework::{Address, Node, Out};
use rand::Rng;
use rand::rngs::StdRng;
use rand::SeedableRng;
use serde_json;

use crate::network::{Delivery, Network};

// Type alias for the timer heap to avoid complex type annotations
type TimerHeap = BinaryHeap<Reverse<(Instant, String, u64, u64)>>;

/// Derive a reproducible per-node RNG seed from the run seed and the node address.
///
/// Mixing the address in means every node gets an INDEPENDENT timer-jitter stream
/// (so they don't all fire in lockstep), while a fixed run seed still makes the whole
/// execution reproducible. The Java framework draws timer delays uniformly at random
/// in `[min, max]`; replacing the old deterministic midpoint with this matches that
/// behaviour and lets randomized backoff / election timing actually work in the live runner.
fn node_seed(run_seed: u64, addr: &Address) -> u64 {
    let mut hasher = std::collections::hash_map::DefaultHasher::new();
    run_seed.hash(&mut hasher);
    addr.hash(&mut hasher);
    hasher.finish()
}

/// Pick a timer firing delay uniformly at random in `[min_ms, max_ms]`.
///
/// Matches the Java DSLabs `set(timer, min, max)` contract ("chosen uniformly at
/// random"). When `min == max` there is nothing to randomize.
fn pick_delay(rng: &mut StdRng, min_ms: u64, max_ms: u64) -> u64 {
    if max_ms > min_ms {
        rng.gen_range(min_ms..=max_ms)
    } else {
        min_ms
    }
}

/// Resolve the run seed for timer jitter.
///
/// If the `DSLABS_SEED` environment variable is set to a valid `u64`, that seed is
/// used (reproducible run). Otherwise a fresh seed is generated and logged at INFO so
/// a flaky failure can be reproduced by re-running with `DSLABS_SEED=<logged value>`.
fn resolve_seed() -> u64 {
    if let Ok(s) = std::env::var("DSLABS_SEED") {
        if let Ok(seed) = s.parse::<u64>() {
            log::info!("RunState timer seed (from DSLABS_SEED): {}", seed);
            return seed;
        }
    }
    // Non-deterministic fresh seed derived from the wall clock; logged for reproduction.
    let seed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_nanos() as u64)
        .unwrap_or(0);
    log::info!("RunState timer seed (random; set DSLABS_SEED={} to reproduce): {}", seed, seed);
    seed
}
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

    /// Expose the concrete node for read-only downcasting in tests/tools.
    fn as_any(&self) -> &dyn Any;
}

// ---------------------------------------------------------------------------
// NodeRunner<N> — concrete generic wrapper
// ---------------------------------------------------------------------------

/// Wraps a concrete `N: Node` and implements [`AnyNode`] via serde
/// deserialization of the JSON payloads in [`Delivery`].
struct NodeRunner<N: Node> {
    node: N,
    rng: StdRng,
}

impl<N: Node> NodeRunner<N> {
    fn new(node: N, seed: u64) -> Self {
        NodeRunner {
            node,
            rng: StdRng::seed_from_u64(seed),
        }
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
                // Pick a firing delay uniformly at random in [min_ms, max_ms] (seeded RNG).
                let delay_ms = pick_delay(&mut self.rng, timer_env.min_ms, timer_env.max_ms);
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
                        let delay_ms = pick_delay(&mut self.rng, timer_env.min_ms, timer_env.max_ms);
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

    fn as_any(&self) -> &dyn Any {
        &self.node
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
    shutdown: Arc<AtomicBool>,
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
    seed: u64,
}

impl RunState {
    /// Create a new `RunState` with an empty network.
    pub fn new() -> Self {
        RunState {
            network: Network::new(),
            registered: Vec::new(),
            threads: Vec::new(),
            running: false,
            seed: resolve_seed(),
        }
    }

    /// Create a new `RunState` with a pre-existing network.
    pub fn with_network(network: Network) -> Self {
        RunState {
            network,
            registered: Vec::new(),
            threads: Vec::new(),
            running: false,
            seed: resolve_seed(),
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
        let seed = node_seed(self.seed, &addr);
        self.registered.push(RegisteredNode {
            addr,
            node: Box::new(NodeRunner::new(node, seed)),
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
            let shutdown = Arc::new(AtomicBool::new(false));
            let shutdown_thread = Arc::clone(&shutdown);
            let handle = thread::Builder::new()
                .name(format!("node-{}", addr))
                .spawn(move || {
                    node_thread_loop_preinit(node, &net, &thread_addr, rx, timer_heap, return_tx, shutdown_thread);
                })
                .expect("failed to spawn node thread");

            self.threads.push(RunningThread { addr, handle, return_rx, shutdown });
        }
    }

    /// Stop all running node threads.
    ///
    /// Clears all network senders (disconnecting inboxes), then joins all threads.
    pub fn stop(&mut self) {
        if !self.running {
            return;
        }
        let threads = std::mem::take(&mut self.threads);
        for t in &threads {
            t.shutdown.store(true, Ordering::SeqCst);
        }
        self.network.clear();

        for t in threads {
            let returned = t.return_rx.recv().ok();
            if let Err(e) = t.handle.join() {
                log::error!("Node thread {:?} panicked: {:?}", t.addr, e);
            }
            if let Some((node, timer_heap)) = returned {
                // Advance any timer whose deadline has already passed so it fires
                // at the correct delay after resume rather than immediately. This
                // prevents stale timers (e.g. HeartbeatCheckTimer) from firing the
                // instant the next start() runs and corrupting ballot state.
                let now = Instant::now();
                let refreshed = timer_heap
                    .into_iter()
                    .map(|Reverse((deadline, json, min_ms, max_ms))| {
                        let new_deadline = if deadline <= now {
                            now + Duration::from_millis(min_ms)
                        } else {
                            deadline
                        };
                        Reverse((new_deadline, json, min_ms, max_ms))
                    })
                    .collect();
                self.registered.push(RegisteredNode {
                    addr: t.addr,
                    node,
                    timer_heap: Some(refreshed),
                });
            }
        }
        self.running = false;
    }

    /// Returns `true` if nodes are currently running.
    pub fn is_running(&self) -> bool {
        self.running
    }

    /// Inspect a registered node by address and concrete type.
    ///
    /// This method is intended for tests and diagnostics. It requires the run
    /// to be stopped so nodes are resident in `registered` rather than active
    /// on worker threads.
    pub fn with_node<N: 'static, R>(
        &self,
        addr: &Address,
        f: impl FnOnce(&N) -> R,
    ) -> Option<R> {
        assert!(
            !self.running,
            "with_node() requires RunState to be stopped"
        );

        self.registered
            .iter()
            .find(|r| &r.addr == addr)
            .and_then(|r| r.node.as_any().downcast_ref::<N>().map(f))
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
        let seed = node_seed(self.seed, &addr);
        let mut boxed: Box<dyn AnyNode> = Box::new(NodeRunner::new(node, seed));
        let net = self.network.clone();
        let rx = net.register(addr.clone());
        let thread_addr = addr.clone();
        let (return_tx, return_rx) = mpsc::channel();
        let shutdown = Arc::new(AtomicBool::new(false));
        let shutdown_thread = Arc::clone(&shutdown);
        let handle = thread::Builder::new()
            .name(format!("node-{}", addr))
            .spawn(move || {
                node_thread_loop(boxed.as_mut(), &net, &thread_addr, rx, return_tx, shutdown_thread);
            })
            .expect("failed to spawn node thread");
        self.threads.push(RunningThread { addr, handle, return_rx, shutdown });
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
    shutdown: Arc<AtomicBool>,
) {
    let mut timer_heap = TimerHeap::new();
    node.init_node(net, addr, &mut timer_heap);
    event_loop(node, net, addr, rx, &mut timer_heap, &shutdown);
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
    shutdown: Arc<AtomicBool>,
) {
    event_loop(node.as_mut(), net, addr, rx, &mut timer_heap, &shutdown);
    let _ = return_tx.send((node, timer_heap));
}

fn event_loop(
    node: &mut dyn AnyNode,
    net: &Network,
    addr: &Address,
    rx: mpsc::Receiver<Delivery>,
    timer_heap: &mut TimerHeap,
    shutdown: &AtomicBool,
) {
    loop {
        match rx.try_recv() {
            Ok(delivery) => {
                node.run_one(delivery, net, addr, timer_heap);
                continue;
            }
            Err(mpsc::TryRecvError::Disconnected) => break,
            Err(mpsc::TryRecvError::Empty) => {}
        }

        if !shutdown.load(Ordering::SeqCst) {
            // Check shutdown before each individual timer fire, not just once before
            // the loop. A single loop iteration can process many expired timers; if
            // stop() sets the flag mid-loop the remaining timers must not fire because
            // their handlers mutate node state (e.g. ballot_leader++) that persists
            // into the next start() and breaks Paxos ballot ordering.
            while !shutdown.load(Ordering::SeqCst) {
                match timer_heap.peek() {
                    Some(Reverse((deadline, _, _, _))) if *deadline > Instant::now() => break,
                    None => break,
                    _ => {}
                }
                let Reverse((_, timer_json, min_ms, max_ms)) = timer_heap.pop().unwrap();
                node.run_one(
                    Delivery::Timer { timer_json, min_ms, max_ms },
                    net,
                    addr,
                    timer_heap,
                );
            }
        }

        let recv_timeout = timer_heap
            .peek()
            .map(|Reverse((deadline, _, _, _))| {
                deadline
                    .saturating_duration_since(Instant::now())
                    .min(Duration::from_millis(10))
            })
            .unwrap_or(Duration::from_millis(10));

        match rx.recv_timeout(recv_timeout) {
            Ok(delivery) => {
                node.run_one(delivery, net, addr, timer_heap);
            }
            Err(mpsc::RecvTimeoutError::Timeout) => {}
            Err(mpsc::RecvTimeoutError::Disconnected) => break,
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
