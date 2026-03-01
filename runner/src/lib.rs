//! Live runner for the DSLabs distributed systems framework.
//!
//! This crate provides the infrastructure for running nodes in real threads
//! with message passing over bounded channels. Each node runs in its own OS
//! thread and communicates via JSON-serialized messages routed through a shared
//! [`Network`].
//!
//! # Architecture
//! - [`Network`]: Thread-safe message routing with per-node bounded inboxes
//! - [`RunState`]: Manages heterogeneous nodes in dedicated threads
//! - [`Delivery`]: Enum representing a message or timer delivered to a node
//! - [`ClientBridge`]: Synchronous bridge for external send/receive
//!
//! # No async
//! This crate uses `std::thread` and `std::sync::mpsc` only — no async runtime.

pub mod client_bridge;
pub mod client_worker;
pub mod network;
pub mod run_state;

pub use client_bridge::ClientBridge;
pub use network::{Delivery, Network};
pub use run_state::{AnyNode, RunState};
