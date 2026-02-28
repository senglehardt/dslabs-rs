//! Output handle for nodes — buffers messages, timers, and local (sub-node) messages.
//!
//! [`Out<N>`] is the Rust equivalent of the injected `messageAdder` / `timerAdder`
//! consumers in the Java framework's `Node.config()`.  After each handler call, the
//! runner or model checker drains the buffered outputs and routes them.

use std::any::Any;

use crate::{Address, Node};

// ---------------------------------------------------------------------------
// Envelope types
// ---------------------------------------------------------------------------

/// A typed (address, message) pair buffered by [`Out<N>`].
pub struct MessageEnvelope<N: Node> {
    /// Destination address.
    pub to: Address,
    /// The message to deliver.
    pub msg: N::Msg,
}

/// A type-erased message envelope for the runner/checker to store heterogeneous messages.
///
/// Uses `serde_json` serialization for `Hash + Eq` support in the model checker —
/// this is the key technique for making heterogeneous messages hashable.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct SerializedEnvelope {
    /// The sender address.
    pub from: Address,
    /// The destination address.
    pub to: Address,
    /// The message serialized as JSON.
    pub msg_json: String,
}

/// A pending timer buffered by [`Out<N>`].
pub struct TimerEnvelope<N: Node> {
    /// The timer value.
    pub timer: N::Timer,
    /// Minimum delay in milliseconds.
    pub min_ms: u64,
    /// Maximum delay in milliseconds.
    pub max_ms: u64,
}

/// A type-erased local message for sub-node communication.
///
/// `Box<dyn Any + Send>` allows heterogeneous sub-node message types to coexist
/// (parent and child nodes may have different `Msg` types).
pub struct LocalEnvelope {
    /// Destination address.
    pub to: Address,
    /// The type-erased message.
    pub msg: Box<dyn Any + Send>,
}

// ---------------------------------------------------------------------------
// Out<N>
// ---------------------------------------------------------------------------

/// Output handle given to a [`Node`] during handler invocations.
///
/// Through `Out`, a node can send messages to other nodes and set timers.
/// After each handler call, the runner/checker drains this to route outputs.
///
/// `Out<N>` is **not** `Clone` or `Hash` — it is ephemeral per handler invocation.
pub struct Out<N: Node> {
    messages: Vec<MessageEnvelope<N>>,
    timers: Vec<TimerEnvelope<N>>,
    local_messages: Vec<LocalEnvelope>,
}

impl<N: Node> Out<N> {
    /// Create a new empty `Out`.
    pub fn new() -> Self {
        Out {
            messages: Vec::new(),
            timers: Vec::new(),
            local_messages: Vec::new(),
        }
    }

    /// Send a typed message to another node.
    pub fn send(&mut self, to: Address, msg: N::Msg) {
        self.messages.push(MessageEnvelope { to, msg });
    }

    /// Broadcast a message to multiple recipients.
    pub fn broadcast(&mut self, targets: impl IntoIterator<Item = Address>, msg: N::Msg)
    where
        N::Msg: Clone,
    {
        for to in targets {
            self.messages.push(MessageEnvelope {
                to,
                msg: msg.clone(),
            });
        }
    }

    /// Set a timer to fire after a random delay in `[min_ms, max_ms]`.
    pub fn set_timer(&mut self, timer: N::Timer, min_ms: u64, max_ms: u64) {
        self.timers.push(TimerEnvelope {
            timer,
            min_ms,
            max_ms,
        });
    }

    /// Send a local (sub-node) message.
    ///
    /// Used for parent→child or child→parent communication within the same
    /// root node hierarchy.  The message is type-erased via `Box<dyn Any + Send>`
    /// because parent and child nodes may have different `Msg` types.
    pub fn send_local(&mut self, to: Address, msg: impl Any + Send + 'static) {
        self.local_messages.push(LocalEnvelope {
            to,
            msg: Box::new(msg),
        });
    }

    /// Drain all buffered outbound messages.
    ///
    /// Called by the runner/checker after each handler invocation.
    pub fn drain_messages(&mut self) -> Vec<MessageEnvelope<N>> {
        std::mem::take(&mut self.messages)
    }

    /// Drain all buffered timer set operations.
    pub fn drain_timers(&mut self) -> Vec<TimerEnvelope<N>> {
        std::mem::take(&mut self.timers)
    }

    /// Drain all buffered local (sub-node) messages.
    pub fn drain_local(&mut self) -> Vec<LocalEnvelope> {
        std::mem::take(&mut self.local_messages)
    }

    /// Returns `true` if there are no buffered outputs of any kind.
    pub fn is_empty(&self) -> bool {
        self.messages.is_empty() && self.timers.is_empty() && self.local_messages.is_empty()
    }
}

impl<N: Node> Default for Out<N> {
    fn default() -> Self {
        Self::new()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Message, Timer};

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
    struct TestNode;

    impl Node for TestNode {
        type Msg = TestMsg;
        type Timer = TestTimer;

        fn init(&mut self, _out: &mut Out<Self>) {}
        fn handle(&mut self, _msg: TestMsg, _from: Address, _out: &mut Out<Self>) {}
        fn on_timer(&mut self, _timer: TestTimer, _out: &mut Out<Self>) {}
    }

    // -- Tests --------------------------------------------------------------

    #[test]
    fn send_buffers_message() {
        let mut out = Out::<TestNode>::new();
        let addr = Address::new("s1");
        out.send(addr.clone(), TestMsg::Ping);

        let msgs = out.drain_messages();
        assert_eq!(msgs.len(), 1);
        assert_eq!(msgs[0].to, addr);
        assert_eq!(msgs[0].msg, TestMsg::Ping);
    }

    #[test]
    fn set_timer_buffers_timer() {
        let mut out = Out::<TestNode>::new();
        out.set_timer(TestTimer::Heartbeat, 100, 500);

        let timers = out.drain_timers();
        assert_eq!(timers.len(), 1);
        assert_eq!(timers[0].timer, TestTimer::Heartbeat);
        assert_eq!(timers[0].min_ms, 100);
        assert_eq!(timers[0].max_ms, 500);
    }

    #[test]
    fn send_local_buffers_local() {
        let mut out = Out::<TestNode>::new();
        let addr = Address::new("s1:child");
        out.send_local(addr.clone(), 42u32);

        let locals = out.drain_local();
        assert_eq!(locals.len(), 1);
        assert_eq!(locals[0].to, addr);
        let val = locals[0].msg.downcast_ref::<u32>().unwrap();
        assert_eq!(*val, 42);
    }

    #[test]
    fn broadcast_sends_to_all() {
        let mut out = Out::<TestNode>::new();
        let a1 = Address::new("s1");
        let a2 = Address::new("s2");
        let a3 = Address::new("s3");

        out.broadcast(vec![a1.clone(), a2.clone(), a3.clone()], TestMsg::Pong);

        let msgs = out.drain_messages();
        assert_eq!(msgs.len(), 3);
        assert_eq!(msgs[0].to, a1);
        assert_eq!(msgs[1].to, a2);
        assert_eq!(msgs[2].to, a3);
        // All messages should be the same variant
        for m in &msgs {
            assert_eq!(m.msg, TestMsg::Pong);
        }
    }

    #[test]
    fn drain_clears_buffer() {
        let mut out = Out::<TestNode>::new();
        out.send(Address::new("s1"), TestMsg::Ping);
        out.set_timer(TestTimer::Heartbeat, 100, 200);
        out.send_local(Address::new("s1:child"), "hello");

        assert!(!out.is_empty());

        let _ = out.drain_messages();
        let _ = out.drain_timers();
        let _ = out.drain_local();

        assert!(out.is_empty());
    }

    #[test]
    fn default_is_empty() {
        let out = Out::<TestNode>::default();
        assert!(out.is_empty());
    }

    #[test]
    fn multiple_sends_accumulate() {
        let mut out = Out::<TestNode>::new();
        out.send(Address::new("s1"), TestMsg::Ping);
        out.send(Address::new("s2"), TestMsg::Pong);
        out.send(Address::new("s3"), TestMsg::Ping);

        let msgs = out.drain_messages();
        assert_eq!(msgs.len(), 3);
    }

    #[test]
    fn multiple_timers_accumulate() {
        let mut out = Out::<TestNode>::new();
        out.set_timer(TestTimer::Heartbeat, 100, 200);
        out.set_timer(TestTimer::Heartbeat, 300, 600);

        let timers = out.drain_timers();
        assert_eq!(timers.len(), 2);
        assert_eq!(timers[0].min_ms, 100);
        assert_eq!(timers[1].min_ms, 300);
    }

    #[test]
    fn serialized_envelope_hash_eq() {
        use std::collections::HashSet;

        let env1 = SerializedEnvelope {
            from: Address::new("s1"),
            to: Address::new("s2"),
            msg_json: r#"{"Ping":null}"#.to_string(),
        };
        let env2 = env1.clone();

        let mut set = HashSet::new();
        set.insert(env1);
        set.insert(env2);
        assert_eq!(set.len(), 1);
    }

    #[test]
    fn serialized_envelope_different_msgs_differ() {
        let env1 = SerializedEnvelope {
            from: Address::new("s1"),
            to: Address::new("s2"),
            msg_json: r#"{"Ping":null}"#.to_string(),
        };
        let env2 = SerializedEnvelope {
            from: Address::new("s1"),
            to: Address::new("s2"),
            msg_json: r#"{"Pong":null}"#.to_string(),
        };
        assert_ne!(env1, env2);
    }
}
