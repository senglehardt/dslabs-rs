//! Thread-safe message routing network for the live runner.
//!
//! Each registered node gets a bounded `mpsc` inbox. Messages are serialized to
//! JSON before sending and deserialized on delivery, ensuring full isolation
//! between node threads.

use std::collections::{HashMap, HashSet};
use std::sync::{Arc, Mutex, mpsc};

use framework::Address;

/// Channel capacity for each node's inbox.
const INBOX_CAPACITY: usize = 1024;

/// A delivery routed through the [`Network`] to a node's inbox.
#[derive(Debug, Clone)]
pub enum Delivery {
    /// A message from one node to another.
    Message {
        from: Address,
        to: Address,
        msg_json: String,
    },
    /// A timer firing on a node.
    Timer {
        timer_json: String,
        min_ms: u64,
        max_ms: u64,
    },
}

/// Shared inner state protected by a mutex.
struct NetworkInner {
    senders: HashMap<Address, mpsc::SyncSender<Delivery>>,
    /// Drop rate as integer percentage 0..=100. 100 means drop everything.
    drop_rate_pct: u64,
    /// Monotonic counter used for deterministic drop decisions.
    drop_counter: u64,
    /// Active partition rules. Each entry blocks bidirectional traffic between two groups.
    partitions: Vec<(HashSet<Address>, HashSet<Address>)>,
    /// Count of messages successfully delivered to each address (not dropped, not partitioned).
    messages_received: HashMap<Address, u64>,
    /// Addresses exempt from drop-rate fault injection. Traffic to or from a
    /// reliable node bypasses `should_drop()` (but is still subject to partitions).
    /// Mirrors Java's `nodeUnreliable(addr, false)` semantics.
    reliable_nodes: HashSet<Address>,
}

impl NetworkInner {
    /// Check whether a message from `from` to `to` should be dropped due to a partition.
    fn is_partitioned(&self, from: &Address, to: &Address) -> bool {
        for (group_a, group_b) in &self.partitions {
            if (group_a.contains(from) && group_b.contains(to))
                || (group_b.contains(from) && group_a.contains(to))
            {
                return true;
            }
        }
        false
    }

    /// Deterministic drop decision based on the drop rate percentage and a monotonic counter.
    /// Returns `true` if the message should be dropped.
    fn should_drop(&mut self) -> bool {
        if self.drop_rate_pct == 0 {
            return false;
        }
        if self.drop_rate_pct >= 100 {
            return true;
        }
        let counter = self.drop_counter;
        self.drop_counter = counter.wrapping_add(1);
        // Drop if (counter % 100) < drop_rate_pct
        (counter % 100) < self.drop_rate_pct
    }
}

/// A thread-safe, cloneable message routing network.
///
/// All clones share the same underlying sender map via [`Arc`].
/// Nodes register with [`Network::register`] to get a receiver for their inbox.
/// Other nodes (or the network itself) use [`Network::send`] to route messages.
#[derive(Clone)]
pub struct Network {
    inner: Arc<Mutex<NetworkInner>>,
}

impl Network {
    /// Create a new empty network.
    pub fn new() -> Self {
        Network {
            inner: Arc::new(Mutex::new(NetworkInner {
                senders: HashMap::new(),
                drop_rate_pct: 0,
                drop_counter: 0,
                partitions: Vec::new(),
                messages_received: HashMap::new(),
                reliable_nodes: HashSet::new(),
            })),
        }
    }
    /// Register a node address and return the receiving end of its inbox.
    ///
    /// # Panics
    /// Panics if `addr` is already registered.
    pub fn register(&self, addr: Address) -> mpsc::Receiver<Delivery> {
        let (tx, rx) = mpsc::sync_channel(INBOX_CAPACITY);
        let mut inner = self.inner.lock().unwrap();
        if inner.senders.contains_key(&addr) {
            panic!("Address {:?} is already registered in the network", addr);
        }
        inner.senders.insert(addr, tx);
        rx
    }

    /// Route a message to the destination node's inbox.
    ///
    /// If the destination is not registered or the inbox is full/disconnected,
    /// the message is silently dropped (consistent with unreliable network semantics).
    pub fn send(&self, from: Address, to: Address, msg_json: String) {
        let delivery = Delivery::Message {
            from: from.clone(),
            to: to.clone(),
            msg_json,
        };
        let mut inner = self.inner.lock().unwrap();
        // Fault injection: check partition
        if inner.is_partitioned(&from, &to) {
            return;
        }
        // Fault injection: check drop rate (exempt reliable nodes)
        if !inner.reliable_nodes.contains(&from) && !inner.reliable_nodes.contains(&to) {
            if inner.should_drop() {
                return;
            }
        }
        if let Some(tx) = inner.senders.get(&to) {
            // Silently drop on full or disconnected channel
            if tx.try_send(delivery).is_ok() {
                *inner.messages_received.entry(to).or_insert(0) += 1;
            }
        }
    }

    /// Deliver a timer to a specific node's inbox.
    ///
    /// Same drop semantics as [`Network::send`].
    pub fn deliver_timer(&self, addr: &Address, timer_json: String, min_ms: u64, max_ms: u64) {
        let delivery = Delivery::Timer {
            timer_json,
            min_ms,
            max_ms,
        };
        let inner = self.inner.lock().unwrap();
        if let Some(tx) = inner.senders.get(addr) {
            let _ = tx.try_send(delivery);
        }
    }

    /// Remove all senders, causing all receiver ends to eventually disconnect.
    ///
    /// This is used during shutdown to unblock node threads waiting on `recv()`.
    pub fn clear(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.senders.clear();
    }

    /// Remove the sender for a specific address.
    pub fn deregister(&self, addr: &Address) {
        let mut inner = self.inner.lock().unwrap();
        inner.senders.remove(addr);
    }

    /// Set the message drop rate as a value between 0.0 and 1.0.
    ///
    /// - `0.0` means no drops (default).
    /// - `1.0` means drop all messages.
    /// - Values in between drop approximately that fraction of messages
    ///   using a deterministic counter-based approach (no randomness).
    ///
    /// # Panics
    /// Panics if `rate` is not in `[0.0, 1.0]`.
    pub fn set_drop_rate(&self, rate: f64) {
        assert!(
            (0.0..=1.0).contains(&rate),
            "drop rate must be in [0.0, 1.0]"
        );
        let pct = (rate * 100.0).round() as u64;
        let mut inner = self.inner.lock().unwrap();
        inner.drop_rate_pct = pct;
        inner.drop_counter = 0;
    }

    /// Partition two groups of addresses: messages from `group_a` to `group_b`
    /// and from `group_b` to `group_a` are silently dropped.
    ///
    /// Multiple partitions can be active simultaneously.
    pub fn partition(&self, group_a: &[Address], group_b: &[Address]) {
        let a: HashSet<Address> = group_a.iter().cloned().collect();
        let b: HashSet<Address> = group_b.iter().cloned().collect();
        let mut inner = self.inner.lock().unwrap();
        inner.partitions.push((a, b));
    }

    /// Remove all partition rules, restoring full connectivity.
    pub fn heal_partition(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.partitions.clear();
    }

    /// Return the number of messages successfully delivered to `addr` so far.
    ///
    /// Used by message-count tests to verify protocol efficiency.
    pub fn num_messages_sent_to(&self, addr: &Address) -> u64 {
        let inner = self.inner.lock().unwrap();
        inner.messages_received.get(addr).copied().unwrap_or(0)
    }

    /// Reset all message counters to zero.
    pub fn reset_message_counts(&self) {
        let mut inner = self.inner.lock().unwrap();
        inner.messages_received.clear();
    }

    /// Mark a node address as reliable (exempt from drop-rate fault injection).
    ///
    /// Traffic to or from a reliable node will never be dropped by `should_drop()`,
    /// though partitions still apply. This mirrors Java's `nodeUnreliable(addr, false)`.
    pub fn set_node_reliable(&self, addr: &Address, reliable: bool) {
        let mut inner = self.inner.lock().unwrap();
        if reliable {
            inner.reliable_nodes.insert(addr.clone());
        } else {
            inner.reliable_nodes.remove(addr);
        }
    }
}

impl Default for Network {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn register_and_send_message() {
        let net = Network::new();
        let addr1 = Address::new("node1");
        let addr2 = Address::new("node2");

        let _rx1 = net.register(addr1.clone());
        let rx2 = net.register(addr2.clone());

        let msg_json = r#"{"Ping":null}"#.to_string();
        net.send(addr1.clone(), addr2.clone(), msg_json.clone());

        let delivery = rx2.recv().unwrap();
        match delivery {
            Delivery::Message {
                from,
                to,
                msg_json: received,
            } => {
                assert_eq!(from, addr1);
                assert_eq!(to, addr2);
                assert_eq!(received, msg_json);
            }
            _ => panic!("Expected Message delivery"),
        }
    }

    #[test]
    fn send_to_unregistered_is_silent() {
        let net = Network::new();
        let from = Address::new("node1");
        let to = Address::new("node2");
        // Should not panic
        net.send(from, to, r#"{"Ping":null}"#.to_string());
    }

    #[test]
    fn deliver_timer() {
        let net = Network::new();
        let addr = Address::new("node1");
        let rx = net.register(addr.clone());

        net.deliver_timer(&addr, r#""Heartbeat""#.to_string(), 100, 500);

        let delivery = rx.recv().unwrap();
        match delivery {
            Delivery::Timer {
                timer_json,
                min_ms,
                max_ms,
            } => {
                assert_eq!(timer_json, r#""Heartbeat""#);
                assert_eq!(min_ms, 100);
                assert_eq!(max_ms, 500);
            }
            _ => panic!("Expected Timer delivery"),
        }
    }

    #[test]
    fn clone_shares_state() {
        let net1 = Network::new();
        let net2 = net1.clone();

        let addr = Address::new("node1");
        let rx = net1.register(addr.clone());

        // Send via the clone
        net2.send(
            Address::new("node2"),
            addr.clone(),
            r#"{"Hello":null}"#.to_string(),
        );

        let delivery = rx.recv().unwrap();
        assert!(matches!(delivery, Delivery::Message { .. }));
    }

    #[test]
    fn clear_disconnects_receivers() {
        let net = Network::new();
        let addr = Address::new("node1");
        let rx = net.register(addr.clone());

        net.clear();

        // Receiver should get disconnected error
        assert!(rx.try_recv().is_err());
    }

    #[test]
    #[should_panic(expected = "already registered")]
    fn double_register_panics() {
        let net = Network::new();
        let addr = Address::new("node1");
        let _rx1 = net.register(addr.clone());
        let _rx2 = net.register(addr);
    }

    #[test]
    fn two_nodes_bidirectional() {
        let net = Network::new();
        let a = Address::new("a");
        let b = Address::new("b");

        let rx_a = net.register(a.clone());
        let rx_b = net.register(b.clone());

        net.send(a.clone(), b.clone(), r#"{"Ping":null}"#.to_string());
        net.send(b.clone(), a.clone(), r#"{"Pong":null}"#.to_string());

        let d1 = rx_b.recv().unwrap();
        let d2 = rx_a.recv().unwrap();

        match d1 {
            Delivery::Message { msg_json, .. } => assert_eq!(msg_json, r#"{"Ping":null}"#),
            _ => panic!("wrong delivery type"),
        }
        match d2 {
            Delivery::Message { msg_json, .. } => assert_eq!(msg_json, r#"{"Pong":null}"#),
            _ => panic!("wrong delivery type"),
        }
    }

    #[test]
    fn test_drop_rate_drops_some_messages() {
        let net = Network::new();
        let from = Address::new("sender");
        let to = Address::new("receiver");
        let _from_rx = net.register(from.clone());
        let to_rx = net.register(to.clone());

        // Set drop rate to 1.0 — all messages should be dropped
        net.set_drop_rate(1.0);

        for i in 0..10 {
            net.send(from.clone(), to.clone(), format!("msg_{}", i));
        }

        // Nothing should arrive
        let result = to_rx.try_recv();
        assert!(result.is_err(), "Expected no messages with 100% drop rate");
    }

    #[test]
    fn test_drop_rate_zero_delivers_all() {
        let net = Network::new();
        let from = Address::new("sender");
        let to = Address::new("receiver");
        let _from_rx = net.register(from.clone());
        let to_rx = net.register(to.clone());

        // Set drop rate to 0.0 — all messages should be delivered
        net.set_drop_rate(0.0);

        for i in 0..10 {
            net.send(from.clone(), to.clone(), format!("msg_{}", i));
        }

        let mut count = 0;
        while to_rx.try_recv().is_ok() {
            count += 1;
        }
        assert_eq!(count, 10);
    }

    #[test]
    fn test_drop_rate_partial() {
        let net = Network::new();
        let from = Address::new("sender");
        let to = Address::new("receiver");
        let _from_rx = net.register(from.clone());
        let to_rx = net.register(to.clone());

        // Set drop rate to 0.5 — approximately half should be dropped
        net.set_drop_rate(0.5);

        for i in 0..100 {
            net.send(from.clone(), to.clone(), format!("msg_{}", i));
        }

        let mut count = 0;
        while to_rx.try_recv().is_ok() {
            count += 1;
        }
        // With 50% drop rate and counter-based approach, exactly 50 should arrive
        assert_eq!(count, 50);
    }

    #[test]
    fn test_partition_blocks_cross_messages() {
        let net = Network::new();
        let a = Address::new("a");
        let b = Address::new("b");
        let rx_a = net.register(a.clone());
        let rx_b = net.register(b.clone());

        // Partition: a and b cannot communicate
        net.partition(&[a.clone()], &[b.clone()]);

        // Send in both directions — both should be dropped
        net.send(a.clone(), b.clone(), "a_to_b".to_string());
        net.send(b.clone(), a.clone(), "b_to_a".to_string());

        assert!(
            rx_b.try_recv().is_err(),
            "a->b should be blocked by partition"
        );
        assert!(
            rx_a.try_recv().is_err(),
            "b->a should be blocked by partition"
        );
    }

    #[test]
    fn test_partition_allows_same_group() {
        let net = Network::new();
        let a1 = Address::new("a1");
        let a2 = Address::new("a2");
        let b = Address::new("b");
        let _rx_a1 = net.register(a1.clone());
        let rx_a2 = net.register(a2.clone());
        let _rx_b = net.register(b.clone());

        // Partition: {a1, a2} vs {b}
        net.partition(&[a1.clone(), a2.clone()], &[b.clone()]);

        // a1 -> a2 should still work (same group)
        net.send(a1.clone(), a2.clone(), "intra_group".to_string());
        let result = rx_a2.try_recv();
        assert!(result.is_ok(), "Intra-group messages should not be blocked");
    }

    #[test]
    fn test_heal_restores_delivery() {
        let net = Network::new();
        let a = Address::new("a");
        let b = Address::new("b");
        let _rx_a = net.register(a.clone());
        let rx_b = net.register(b.clone());

        // Partition then heal
        net.partition(&[a.clone()], &[b.clone()]);
        net.heal_partition();

        // Messages should flow again
        net.send(a.clone(), b.clone(), "after_heal".to_string());
        let delivery = rx_b.try_recv();
        assert!(delivery.is_ok(), "Messages should flow after heal");
    }

    #[test]
    fn test_partition_heal_cycle_is_safe() {
        let net = Network::new();
        let a = Address::new("a");
        let b = Address::new("b");
        let _rx_a = net.register(a.clone());
        let rx_b = net.register(b.clone());

        // Cycle multiple times — no deadlocks
        for i in 0..10 {
            net.partition(&[a.clone()], &[b.clone()]);
            net.send(a.clone(), b.clone(), format!("blocked_{}", i));
            net.heal_partition();
            net.send(a.clone(), b.clone(), format!("allowed_{}", i));
        }

        // Only the 'allowed' messages should have arrived (10 of them)
        let mut count = 0;
        while rx_b.try_recv().is_ok() {
            count += 1;
        }
        assert_eq!(count, 10, "Only healed messages should arrive");
    }
}
