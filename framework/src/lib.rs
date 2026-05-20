//! Core framework traits for the DSLabs distributed systems teaching framework.
//!
//! This crate defines the fundamental abstractions that students program against:
//! [`Message`], [`Timer`], [`Command`], [`Result`], [`Application`], [`Client`], and [`Node`].
//!
//! All handler methods are **synchronous** — nodes must not block, sleep, or spawn threads.
//! Dispatch is enum-based: students define `enum Msg { ... }` and `match` on it in `handle()`.

pub mod prelude;

use std::fmt;
use std::hash::Hash;

// ---------------------------------------------------------------------------
// Modules
// ---------------------------------------------------------------------------

pub mod address;
pub use address::Address;

pub mod out;
pub use out::{LocalEnvelope, MessageEnvelope, Out, SerializedEnvelope, TimerEnvelope};

// ---------------------------------------------------------------------------
// Marker traits
// ---------------------------------------------------------------------------

/// Base trait for all messages exchanged between [`Node`]s.
///
/// In the Java framework, `Message` is a marker interface extending
/// `Serializable`.  In Rust we require `Clone`, `Debug`, `PartialEq`, `Eq`,
/// `Hash`, plus serde `Serialize`/`DeserializeOwned` so that messages can be
/// cloned for model-checking and serialized for the network.
///
/// Students implement this by defining an `enum` of message variants and
/// deriving the required traits.
pub trait Message:
    Clone
    + fmt::Debug
    + PartialEq
    + Eq
    + Hash
    + serde::Serialize
    + serde::de::DeserializeOwned
    + 'static
{
}

/// Base trait for all timers in the system.
///
/// After being set (via [`Out::set`]), a timer sleeps for an interval and is
/// then re-delivered to the [`Node`] that set it.  Once set, re-delivery will
/// always happen (timers are never silently dropped).
///
/// Like [`Message`], timers must be cloneable, hashable, and serializable.
pub trait Timer:
    Clone
    + fmt::Debug
    + PartialEq
    + Eq
    + Hash
    + serde::Serialize
    + serde::de::DeserializeOwned
    + 'static
{
}

/// An operation on an [`Application`].
///
/// Commands are sent by [`Client`]s and executed against the [`Application`]
/// state machine.  Students define their own command enum(s) for each lab.
pub trait Command: Clone + fmt::Debug + PartialEq + Eq + Hash + 'static {
    /// Returns `true` if the command does **not** modify application state.
    ///
    /// The default implementation returns `false` (i.e., commands are assumed
    /// to be writes unless overridden).  Read-only commands may be optimized
    /// in some protocols (e.g., served by any replica without full consensus).
    fn read_only(&self) -> bool {
        false
    }

    /// If this command is a reconfiguration, returns the new set of server
    /// addresses that should form the next Paxos group.  Returns `None` for
    /// ordinary (non-reconfiguration) commands.
    ///
    /// The default implementation returns `None`.  Implementations that
    /// support reconfiguration (e.g., `KvCommand::Reconfig`) override this.
    fn reconfig_servers(&self) -> Option<Vec<Address>> {
        None
    }
}

/// The value returned by executing a [`Command`] on an [`Application`].
pub trait Result: Clone + fmt::Debug + PartialEq + Eq + 'static {}

// ---------------------------------------------------------------------------
// Higher-level traits
// ---------------------------------------------------------------------------

/// A deterministic state machine that executes [`Command`]s and produces
/// [`Result`]s.
///
/// Applications are simple data structures used by [`Node`]s.  They need not
/// support concurrent access but **must** be deterministic — the same sequence
/// of commands must always produce the same sequence of results.
pub trait Application: Clone + fmt::Debug + PartialEq + Eq + Hash {
    /// The command type this application accepts.
    type Command: Command;
    /// The result type this application produces.
    type Result: Result;

    /// Execute the given command and return the result.
    ///
    /// If the application cannot handle the command, implementations should
    /// panic (the Rust equivalent of Java's `IllegalArgumentException`).
    fn execute(&mut self, cmd: Self::Command) -> Self::Result;
}

/// A closed-loop client that sends [`Command`]s and receives [`Result`]s.
///
/// Clients are a special case of [`Node`].  They have message/timer handlers
/// like all nodes but also provide an interactive interface for sending
/// commands and polling for results.
///
/// Clients are "closed-loop": they will only ever have **one** outstanding
/// command at a time.  The testing infrastructure always waits for the
/// previous result before issuing the next command.
pub trait Client: Node {
    /// The command type this client sends.
    type Command: Command;
    /// The result type this client receives.
    type Result: Result;

    /// Send a command to the system.
    ///
    /// Use `out` to emit the initial message(s) and set any retry timer(s).
    /// This should return **immediately** — no blocking, sleeping, or thread spawning.
    fn send_command(&mut self, cmd: Self::Command, out: &mut Out<Self>);

    /// Returns `true` if a result has been received for the most recently
    /// sent command.
    ///
    /// Must return immediately without blocking.
    fn has_result(&self) -> bool;

    /// Returns the result for the most recently sent command, or `None` if
    /// no result is available yet.
    ///
    /// Successive calls without an intervening `send_command` should return
    /// the same value.
    fn get_result(&mut self) -> Option<Self::Result>;
}

/// The fundamental unit of computation in the distributed system.
///
/// Nodes are message-passing state machines.  They consist of a set of
/// message handlers and timer handlers that define how the node updates its
/// internal state, sends messages, and sets timers in response to incoming
/// events.
///
/// All handlers are invoked **sequentially** and must run to completion
/// **without blocking, sleeping, or starting other threads**.
///
/// In the Java framework, message dispatch uses reflection
/// (`"handle" + msgClass`).  In Rust, students define an `enum Msg { ... }`
/// and use `match` in `handle()` to dispatch by variant.
pub trait Node: Clone + fmt::Debug + PartialEq + Eq + Hash {
    /// The message type this node sends and receives.
    type Msg: Message;
    /// The timer type this node uses.
    type Timer: Timer;

    /// Called once on node startup, before any messages or timers are
    /// delivered.
    ///
    /// Nodes should send any initial messages and set any initial timers
    /// here (not in constructors / `new()`).
    fn init(&mut self, out: &mut Out<Self>);

    /// Called when a message is received from another node.
    ///
    /// * `msg` — the incoming message
    /// * `from` — the address of the sender
    /// * `out` — handle for sending messages and setting timers
    fn handle(&mut self, msg: Self::Msg, from: Address, out: &mut Out<Self>);

    /// Called when a previously set timer fires.
    ///
    /// * `timer` — the timer that expired
    /// * `out` — handle for sending messages and setting timers
    fn on_timer(&mut self, timer: Self::Timer, out: &mut Out<Self>);

    /// Called when a local (sub-node) message is delivered to this node.
    ///
    /// Override this in nodes that embed sub-nodes (e.g., `ShardStoreServer`
    /// embedding a `PaxosServer`).  The `msg` is type-erased; use
    /// `msg.downcast::<T>()` to recover the concrete message type.
    ///
    /// The default implementation does nothing (no sub-nodes).
    fn handle_local(
        &mut self,
        _msg: Box<dyn std::any::Any + Send>,
        _from: Address,
        _out: &mut Out<Self>,
    ) {
    }
}
