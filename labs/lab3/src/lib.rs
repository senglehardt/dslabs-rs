//! Lab 3: Paxos-based Replicated Key-Value Store.
//!
//! Students implement `PaxosServer` and `PaxosClient` by filling in the `todo!()` stubs.
//!
//! ## Generic Paxos Types
//!
//! The core Paxos types (`AMOCommand`, `AMOResult`, `AMOApplication`,
//! `PaxosServer`, `PaxosClient`, and the message/enum types) are generic over
//! the `Application` they replicate.  For Lab 3 the application is `KVStore`;
//! Lab 4 reuses the same Paxos machinery with `ShardMaster`.
//!
//! Convenience type aliases (`AMOCommand`, `AMOResult`, `PaxosServer`, …)
//! default to `KVStore` so existing Lab 3 code is unaffected.

pub mod amo;
pub mod ballot;
pub mod client;
pub mod kvstore;
pub mod messages;
pub mod server;
pub mod timers;

// ---------------------------------------------------------------------------
// Re-exports — preserve the original flat public API
// ---------------------------------------------------------------------------

// Constants
pub const CLIENT_RETRY_MS: u64 = 100;
pub const HEARTBEAT_CHECK_MS: u64 = 100;
pub const HEARTBEAT_MS: u64 = 25;
pub const PAXOS_RETRY_MS: u64 = 50;

// Ballot
pub use ballot::Ballot;

// KVStore
pub use kvstore::KVStore;

// AMO layer
pub use amo::{
    AMOApplication, AMOCommand, AMOResult, GenericAMOApplication, GenericAMOCommand,
    GenericAMOResult, PaxosApp, PaxosCommand, PaxosResult,
};

// Messages
pub use messages::{
    Accept, Accepted, Decide, GenericMsg, Heartbeat, HeartbeatReply, Msg, PaxosReply, PaxosRequest,
    Prepare, Promise,
};

// Timers
pub use timers::{ClientTimer, HeartbeatCheckTimer, HeartbeatTimer, PaxosTimer, TimerMsg};

// Server
pub use server::{GenericPaxosServer, PaxosLogSlotStatus, PaxosServer};

// Client
pub use client::{GenericPaxosClient, PaxosClient};
