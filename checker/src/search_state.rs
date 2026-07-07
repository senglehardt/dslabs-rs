use std::any::Any;
use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Debug;
use std::hash::{Hash, Hasher};

use crate::timer_queue::{TimerEntry, TimerQueue};
use framework::{Address, Node, Out, SerializedEnvelope};

// ---------------------------------------------------------------------------
// SerializedTimerEntry — re-exported from timer_queue
// ---------------------------------------------------------------------------

/// Backwards-compatible alias for `TimerEntry`.
pub type SerializedTimerEntry = TimerEntry;

// ---------------------------------------------------------------------------
// SearchEnvelope
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SearchEnvelope(pub SerializedEnvelope);

impl PartialOrd for SearchEnvelope {
    fn partial_cmp(&self, other: &Self) -> Option<std::cmp::Ordering> {
        Some(self.cmp(other))
    }
}

impl Ord for SearchEnvelope {
    fn cmp(&self, other: &Self) -> std::cmp::Ordering {
        self.0
            .to
            .cmp(&other.0.to)
            .then_with(|| self.0.from.cmp(&other.0.from))
            .then_with(|| self.0.msg_json.cmp(&other.0.msg_json))
    }
}

// ---------------------------------------------------------------------------
// AnyOut
// ---------------------------------------------------------------------------

/// Type-erased local message captured during a handler invocation.
///
/// Unlike `SerializedEnvelope`, local messages are NOT serialized — they remain
/// as `Box<dyn Any>` because they cross type boundaries (parent and child nodes
/// may have different `Msg` types). These are ephemeral: they are drained and
/// delivered to quiescence within the same state transition, never stored in the
/// `SearchState`.
pub struct AnyLocalMsg {
    pub from: Address,
    pub to: Address,
    pub msg: Box<dyn Any + Send>,
}

#[derive(Default)]
pub struct AnyOut {
    pub messages: Vec<SerializedEnvelope>,
    pub timers: Vec<TimerEntry>,
    pub local_messages: Vec<AnyLocalMsg>,
}

impl Clone for AnyOut {
    fn clone(&self) -> Self {
        AnyOut {
            messages: self.messages.clone(),
            timers: self.timers.clone(),
            local_messages: Vec::new(),
        }
    }
}

impl Debug for AnyOut {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("AnyOut")
            .field("messages", &self.messages)
            .field("timers", &self.timers)
            .field("local_messages_count", &self.local_messages.len())
            .finish()
    }
}

impl AnyOut {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn absorb_typed<N: Node>(&mut self, mut typed_out: Out<N>, self_addr: Address) {
        for msg_env in typed_out.drain_messages() {
            let msg_json = serde_json::to_string(&msg_env.msg).expect("serialize msg");
            self.messages.push(SerializedEnvelope {
                from: self_addr.clone(),
                to: msg_env.to,
                msg_json,
            });
        }

        for timer_env in typed_out.drain_timers() {
            let timer_json = serde_json::to_string(&timer_env.timer).expect("serialize timer");
            self.timers.push(TimerEntry {
                min_ms: timer_env.min_ms,
                max_ms: timer_env.max_ms,
                timer_json,
            });
        }

        for local_env in typed_out.drain_local() {
            self.local_messages.push(AnyLocalMsg {
                from: self_addr.clone(),
                to: local_env.to,
                msg: local_env.msg,
            });
        }
    }
}

// ---------------------------------------------------------------------------
// NodeBox + NodeClone
// ---------------------------------------------------------------------------

pub(crate) trait NodeClone: Debug + Send + 'static {
    fn clone_box(&self) -> Box<dyn NodeClone>;
    fn eq_box(&self, other: &dyn NodeClone) -> bool;
    fn hash_box(&self, hasher: &mut dyn Hasher);
    fn as_any(&self) -> &dyn Any;
    fn handle_msg(&mut self, msg_json: &str, from: Address, self_addr: &Address, out: &mut AnyOut);
    fn on_timer(&mut self, timer_json: &str, self_addr: &Address, out: &mut AnyOut);
    fn init(&mut self, self_addr: &Address, out: &mut AnyOut);
    fn handle_local_msg(
        &mut self,
        msg: Box<dyn Any + Send>,
        from: Address,
        self_addr: &Address,
        out: &mut AnyOut,
    );
}

impl<N> NodeClone for N
where
    N: Node + Clone + Debug + PartialEq + Eq + Hash + Send + 'static,
{
    fn clone_box(&self) -> Box<dyn NodeClone> {
        Box::new(self.clone())
    }

    fn eq_box(&self, other: &dyn NodeClone) -> bool {
        other.as_any().downcast_ref::<N>() == Some(self)
    }

    fn hash_box(&self, hasher: &mut dyn Hasher) {
        struct DynHasher<'a>(&'a mut dyn Hasher);
        impl Hasher for DynHasher<'_> {
            fn finish(&self) -> u64 {
                self.0.finish()
            }
            fn write(&mut self, bytes: &[u8]) {
                self.0.write(bytes)
            }
        }
        Hash::hash(self, &mut DynHasher(hasher));
    }

    fn as_any(&self) -> &dyn Any {
        self
    }

    fn handle_msg(&mut self, msg_json: &str, from: Address, self_addr: &Address, out: &mut AnyOut) {
        let msg: N::Msg = serde_json::from_str(msg_json).expect("deserialize msg");
        let mut typed_out = Out::<N>::new();
        self.handle(msg, from, &mut typed_out);
        out.absorb_typed::<N>(typed_out, self_addr.clone());
    }

    fn on_timer(&mut self, timer_json: &str, self_addr: &Address, out: &mut AnyOut) {
        let timer: N::Timer = serde_json::from_str(timer_json).expect("deserialize timer");
        let mut typed_out = Out::<N>::new();
        self.on_timer(timer, &mut typed_out);
        out.absorb_typed::<N>(typed_out, self_addr.clone());
    }

    fn init(&mut self, self_addr: &Address, out: &mut AnyOut) {
        let mut typed_out = Out::<N>::new();
        self.init(&mut typed_out);
        out.absorb_typed::<N>(typed_out, self_addr.clone());
    }

    fn handle_local_msg(
        &mut self,
        msg: Box<dyn Any + Send>,
        from: Address,
        self_addr: &Address,
        out: &mut AnyOut,
    ) {
        let mut typed_out = Out::<N>::new();
        self.handle_local(msg, from, &mut typed_out);
        out.absorb_typed::<N>(typed_out, self_addr.clone());
    }
}

pub struct NodeBox(pub(crate) Box<dyn NodeClone>);

impl NodeBox {
    pub fn new<N>(node: N) -> Self
    where
        N: Node + Clone + Debug + PartialEq + Eq + Hash + Send + 'static,
    {
        NodeBox(Box::new(node))
    }

    /// Returns a reference to the inner node as `&dyn Any` for downcasting.
    pub fn as_any(&self) -> &dyn std::any::Any {
        self.0.as_any()
    }
}

impl Clone for NodeBox {
    fn clone(&self) -> Self {
        NodeBox(self.0.clone_box())
    }
}

impl PartialEq for NodeBox {
    fn eq(&self, other: &Self) -> bool {
        self.0.eq_box(&*other.0)
    }
}

impl Eq for NodeBox {}

impl Hash for NodeBox {
    fn hash<H: Hasher>(&self, state: &mut H) {
        self.0.hash_box(state);
    }
}

impl Debug for NodeBox {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "NodeBox({:?})", self.0)
    }
}

// ---------------------------------------------------------------------------
// SearchState
// ---------------------------------------------------------------------------

#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SearchState {
    pub nodes: BTreeMap<Address, NodeBox>,
    pub network: BTreeSet<SearchEnvelope>,
    pub dropped_network: BTreeSet<SearchEnvelope>,
    pub timers: BTreeMap<Address, TimerQueue>,
}

impl SearchState {
    pub fn new(nodes: impl IntoIterator<Item = (Address, NodeBox)>) -> Self {
        let mut nodes_map = BTreeMap::new();
        let mut network = BTreeSet::new();
        let mut timers = BTreeMap::new();

        for (addr, mut node) in nodes {
            let mut out = AnyOut::new();
            node.0.init(&addr, &mut out);

            // Collect initial outputs
            for msg in out.messages {
                network.insert(SearchEnvelope(msg));
            }
            if !out.timers.is_empty() {
                let node_timers = timers.entry(addr.clone()).or_insert_with(TimerQueue::new);
                for timer in out.timers {
                    node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                }
            }

            nodes_map.insert(addr, node);

            // Drain locals produced by init() within the same transition.
            Self::drain_locals_to_quiescence(
                &mut nodes_map,
                &mut network,
                &mut timers,
                out.local_messages,
            );
        }

        SearchState {
            nodes: nodes_map,
            network,
            dropped_network: BTreeSet::new(),
            timers,
        }
    }

    /// Move all currently pending network messages into `dropped_network`.
    ///
    /// This mirrors Java's `dropPendingMessages()` helper used in directed
    /// search choreography: the messages are ignored by successor generation
    /// until they are explicitly restored with `undrop_messages_from`.
    pub fn drop_pending_messages(&mut self) {
        self.drop_messages_where(|_| true);
    }

    /// Move pending messages that satisfy `predicate` from `network` into
    /// `dropped_network`.
    ///
    /// This allows Java-like selective message suppression during directed
    /// model-checking phases.
    pub fn drop_messages_where<F>(&mut self, mut predicate: F)
    where
        F: FnMut(&SearchEnvelope) -> bool,
    {
        if self.network.is_empty() {
            return;
        }

        let to_drop: Vec<SearchEnvelope> = self
            .network
            .iter()
            .filter(|env| predicate(env))
            .cloned()
            .collect();

        for env in to_drop {
            self.network.remove(&env);
            self.dropped_network.insert(env);
        }
    }

    /// Restore previously dropped messages whose sender is `from` back into
    /// the active network queue.
    ///
    /// Mirrors Java's `undropMessagesFrom(serverX)` helper.
    pub fn undrop_messages_from(&mut self, from: &Address) {
        self.undrop_messages_where(|env| env.0.from == *from);
    }

    /// Restore dropped messages that satisfy `predicate` from
    /// `dropped_network` back into `network`.
    pub fn undrop_messages_where<F>(&mut self, mut predicate: F)
    where
        F: FnMut(&SearchEnvelope) -> bool,
    {
        if self.dropped_network.is_empty() {
            return;
        }

        let restore: Vec<SearchEnvelope> = self
            .dropped_network
            .iter()
            .filter(|env| predicate(env))
            .cloned()
            .collect();

        for env in restore {
            self.dropped_network.remove(&env);
            self.network.insert(env);
        }
    }

    /// Eagerly deliver all local (sub-node) messages to quiescence.
    ///
    /// Local messages are immediate and reliable — they are NOT placed in the
    /// network or BFS frontier. Each local message is routed to the root node
    /// (via `addr.root()`) and delivered via `handle_local_msg`. Any new local
    /// messages produced are delivered in turn, looping until no more remain.
    pub(crate) fn drain_locals_to_quiescence(
        nodes: &mut BTreeMap<Address, NodeBox>,
        network: &mut BTreeSet<SearchEnvelope>,
        timers: &mut BTreeMap<Address, TimerQueue>,
        mut pending_locals: Vec<AnyLocalMsg>,
    ) {
        const MAX_LOCAL_ROUNDS: usize = 1000;
        let mut rounds = 0;

        while !pending_locals.is_empty() {
            rounds += 1;
            assert!(
                rounds <= MAX_LOCAL_ROUNDS,
                "local message dispatch exceeded {} rounds — infinite loop?",
                MAX_LOCAL_ROUNDS
            );

            let batch = std::mem::take(&mut pending_locals);
            for local in batch {
                let root_addr = local.to.root();
                if let Some(target) = nodes.get_mut(&root_addr) {
                    let mut out = AnyOut::new();
                    target
                        .0
                        .handle_local_msg(local.msg, local.from, &root_addr, &mut out);

                    for msg in out.messages {
                        network.insert(SearchEnvelope(msg));
                    }
                    if !out.timers.is_empty() {
                        let node_timers = timers.entry(root_addr.clone()).or_default();
                        for timer in out.timers {
                            node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                        }
                    }
                    pending_locals.extend(out.local_messages);
                }
            }
        }
    }

    pub fn successors(&self) -> Vec<SearchState> {
        let mut succs = Vec::new();

        // 1. Deliver each message in the network
        for env_wrapper in &self.network {
            let env = &env_wrapper.0;
            // Find target node
            if let Some(_node) = self.nodes.get(&env.to) {
                let mut next_state = self.clone();
                // Get mutable reference to the target node in next_state
                let target_node = next_state.nodes.get_mut(&env.to).unwrap();
                let mut out = AnyOut::new();

                // Handle message
                target_node
                    .0
                    .handle_msg(&env.msg_json, env.from.clone(), &env.to, &mut out);

                // Add outputs to next state
                for msg in out.messages {
                    next_state.network.insert(SearchEnvelope(msg));
                }
                // Important: DO NOT remove the delivered message (at-least-once semantics)

                if !out.timers.is_empty() {
                    let node_timers = next_state.timers.entry(env.to.clone()).or_default();
                    for timer in out.timers {
                        node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                    }
                }

                // Drain local (sub-node) messages to quiescence within this transition.
                Self::drain_locals_to_quiescence(
                    &mut next_state.nodes,
                    &mut next_state.network,
                    &mut next_state.timers,
                    out.local_messages,
                );

                succs.push(next_state);
            }
        }

        // 2. Fire each timer
        for (addr, node_timers) in &self.timers {
            for timer_entry in node_timers.fireable() {
                if let Some(_node) = self.nodes.get(addr) {
                    let mut next_state = self.clone();
                    let target_node = next_state.nodes.get_mut(addr).unwrap();
                    let mut out = AnyOut::new();

                    // Handle timer
                    target_node
                        .0
                        .on_timer(&timer_entry.timer_json, addr, &mut out);

                    // Remove the fired timer from next state
                    if let Some(timers_queue) = next_state.timers.get_mut(addr) {
                        timers_queue.remove(timer_entry);
                        if timers_queue.is_empty() {
                            next_state.timers.remove(addr);
                        }
                    }

                    // Add outputs
                    for msg in out.messages {
                        next_state.network.insert(SearchEnvelope(msg));
                    }
                    if !out.timers.is_empty() {
                        let node_timers = next_state.timers.entry(addr.clone()).or_default();
                        for timer in out.timers {
                            node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                        }
                    }

                    // Drain local (sub-node) messages to quiescence within this transition.
                    Self::drain_locals_to_quiescence(
                        &mut next_state.nodes,
                        &mut next_state.network,
                        &mut next_state.timers,
                        out.local_messages,
                    );

                    succs.push(next_state);
                }
            }
        }

        succs
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use framework::{Message, Timer};
    use serde::{Deserialize, Serialize};

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    enum TestMsg {
        Ping,
        Pong,
    }
    impl Message for TestMsg {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    struct TestTimer(u32);
    impl Timer for TestTimer {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct TestNode {
        id: u32,
        pings_received: u32,
    }

    impl Node for TestNode {
        type Msg = TestMsg;
        type Timer = TestTimer;

        fn init(&mut self, _out: &mut Out<Self>) {}

        fn handle(&mut self, msg: TestMsg, _from: Address, out: &mut Out<Self>) {
            match msg {
                TestMsg::Ping => {
                    self.pings_received += 1;
                    out.send(Address::new("other"), TestMsg::Pong);
                    out.set_timer(TestTimer(self.id), 100, 200);
                }
                TestMsg::Pong => {}
            }
        }

        fn on_timer(&mut self, _timer: TestTimer, out: &mut Out<Self>) {
            out.send(Address::new("self"), TestMsg::Ping);
        }
    }

    #[test]
    fn test_search_state_clone() {
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let initial_state = SearchState::new(vec![(addr.clone(), NodeBox::new(node))]);

        let cloned_state = initial_state.clone();
        assert_eq!(initial_state, cloned_state);
    }

    #[test]
    fn test_search_state_hash_deterministic() {
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let s1 = SearchState::new(vec![(addr.clone(), NodeBox::new(node.clone()))]);
        let s2 = SearchState::new(vec![(addr, NodeBox::new(node))]);

        let mut hasher1 = std::collections::hash_map::DefaultHasher::new();
        s1.hash(&mut hasher1);
        let h1 = hasher1.finish();

        let mut hasher2 = std::collections::hash_map::DefaultHasher::new();
        s2.hash(&mut hasher2);
        let h2 = hasher2.finish();

        assert_eq!(h1, h2);
    }

    #[test]
    fn test_messages_not_removed_on_delivery() {
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let mut state = SearchState::new(vec![(addr.clone(), NodeBox::new(node))]);

        // Inject a message into the network manually for testing
        let msg = SerializedEnvelope {
            from: Address::new("other"),
            to: addr.clone(),
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        };
        state.network.insert(SearchEnvelope(msg.clone()));

        let successors = state.successors();
        assert_eq!(successors.len(), 1); // 1 message to deliver

        // Check that the message is still in the successor's network
        let next_state = &successors[0];
        assert!(next_state.network.contains(&SearchEnvelope(msg)));

        // And check that the node processed it (sent a Pong)
        let pong = SerializedEnvelope {
            from: addr.clone(),
            to: Address::new("other"),
            msg_json: serde_json::to_string(&TestMsg::Pong).unwrap(),
        };
        assert!(next_state.network.contains(&SearchEnvelope(pong)));
    }

    #[test]
    fn test_successors_count() {
        // 1 message + 0 timers -> 1 successor
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let mut state = SearchState::new(vec![(addr.clone(), NodeBox::new(node))]);

        let msg = SerializedEnvelope {
            from: Address::new("other"),
            to: addr,
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        };
        state.network.insert(SearchEnvelope(msg));

        let successors = state.successors();
        assert_eq!(successors.len(), 1);
    }

    #[test]
    fn test_drop_and_undrop_pending_messages() {
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let mut state = SearchState::new(vec![(addr.clone(), NodeBox::new(node))]);

        let from_a = Address::new("a");
        let from_b = Address::new("b");
        let msg_a = SearchEnvelope(SerializedEnvelope {
            from: from_a.clone(),
            to: addr.clone(),
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        });
        let msg_b = SearchEnvelope(SerializedEnvelope {
            from: from_b.clone(),
            to: addr,
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        });

        state.network.insert(msg_a.clone());
        state.network.insert(msg_b.clone());
        assert_eq!(state.network.len(), 2);

        state.drop_pending_messages();
        assert!(state.network.is_empty());
        assert_eq!(state.dropped_network.len(), 2);

        state.undrop_messages_from(&from_a);
        assert_eq!(state.network.len(), 1);
        assert!(state.network.contains(&msg_a));
        assert_eq!(state.dropped_network.len(), 1);
        assert!(state.dropped_network.contains(&msg_b));
    }

    #[test]
    fn test_drop_messages_where_selective() {
        let node = TestNode {
            id: 1,
            pings_received: 0,
        };
        let addr = Address::new("n1");
        let mut state = SearchState::new(vec![(addr.clone(), NodeBox::new(node))]);

        let from_a = Address::new("a");
        let from_b = Address::new("b");
        let msg_a = SearchEnvelope(SerializedEnvelope {
            from: from_a.clone(),
            to: addr.clone(),
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        });
        let msg_b = SearchEnvelope(SerializedEnvelope {
            from: from_b,
            to: addr,
            msg_json: serde_json::to_string(&TestMsg::Ping).unwrap(),
        });

        state.network.insert(msg_a.clone());
        state.network.insert(msg_b.clone());

        state.drop_messages_where(|env| env.0.from == from_a);
        assert_eq!(state.network.len(), 1);
        assert!(state.network.contains(&msg_b));
        assert_eq!(state.dropped_network.len(), 1);
        assert!(state.dropped_network.contains(&msg_a));

        state.undrop_messages_where(|env| env.0.from == Address::new("a"));
        assert_eq!(state.network.len(), 2);
        assert!(state.network.contains(&msg_a));
        assert!(state.network.contains(&msg_b));
        assert!(state.dropped_network.is_empty());
    }

    #[test]
    fn test_node_box_clone_eq() {
        let n1 = TestNode {
            id: 1,
            pings_received: 0,
        };
        let n2 = TestNode {
            id: 1,
            pings_received: 0,
        };
        let n3 = TestNode {
            id: 2,
            pings_received: 0,
        };

        let b1 = NodeBox::new(n1);
        let b2 = NodeBox::new(n2);
        let b3 = NodeBox::new(n3);

        assert_eq!(b1, b2);
        assert_ne!(b1, b3);

        let b1_clone = b1.clone();
        assert_eq!(b1, b1_clone);
    }
}
