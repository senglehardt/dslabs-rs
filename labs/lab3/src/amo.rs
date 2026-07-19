//! At-most-once (AMO) command/result wrappers and the AMO application layer.
//!
//! These types are generic so that Lab 4 can reuse them with `ShardMaster`.

use std::collections::BTreeMap;
use std::hash::Hash;

use checker::{KvCommand, KvResult};
use framework::{Address, Message};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::kvstore::KVStore;

// ---------------------------------------------------------------------------
// Trait bounds for Paxos-compatible commands, results, and applications
// ---------------------------------------------------------------------------

/// Bounds required on a command type for use with Paxos AMO wrappers.
pub trait PaxosCommand:
    framework::Command
    + Serialize
    + DeserializeOwned
    + Ord
    + Default // constraint used for NoOps
{
}
impl<C: framework::Command + Serialize + DeserializeOwned + Ord + Default> PaxosCommand for C {}

/// Bounds required on a result type for use with Paxos AMO wrappers.
pub trait PaxosResult: framework::Result + Serialize + DeserializeOwned + Hash {}
impl<R: framework::Result + Serialize + DeserializeOwned + Hash> PaxosResult for R {}

/// Bounds required on an Application for use with Paxos.
pub trait PaxosApp:
    framework::Application<Command: PaxosCommand, Result: PaxosResult> + Serialize + DeserializeOwned
{
}
impl<A> PaxosApp for A
where
    A: framework::Application + Serialize + DeserializeOwned,
    A::Command: PaxosCommand,
    A::Result: PaxosResult,
{
}

// ---------------------------------------------------------------------------
// GenericAMOCommand / GenericAMOResult — at-most-once wrappers (generic)
// ---------------------------------------------------------------------------

/// At-most-once command wrapper. Carries the client identity and a sequence
/// number so the server can deduplicate retransmissions.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct GenericAMOCommand<C> {
    pub client: Address,
    pub seq_num: u64,
    pub command: C,
}
impl<C: PaxosCommand> Message for GenericAMOCommand<C> {}

/// At-most-once result wrapper.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "R: Serialize", deserialize = "R: DeserializeOwned"))]
pub struct GenericAMOResult<R> {
    pub seq_num: u64,
    pub result: R,
}

/// Convenience aliases for Lab 3 (KVStore).
pub type AMOCommand = GenericAMOCommand<KvCommand>;
pub type AMOResult = GenericAMOResult<KvResult>;

// ---------------------------------------------------------------------------
// GenericAMOApplication — deduplication wrapper around any Application
// ---------------------------------------------------------------------------

/// Wraps an [`Application`](framework::Application) with at-most-once semantics
/// by caching the last result per client. If a command with the same `seq_num`
/// from the same client is received again, the cached result is returned
/// without re-executing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "A: Serialize, A::Result: Serialize",
    deserialize = "A: DeserializeOwned, A::Result: DeserializeOwned"
))]
pub struct GenericAMOApplication<A: framework::Application> {
    pub app: A,
    pub last_results: BTreeMap<Address, GenericAMOResult<A::Result>>,
}

impl<A: PaxosApp> GenericAMOApplication<A> {
    pub fn new(app: A) -> Self {
        GenericAMOApplication {
            app,
            last_results: BTreeMap::new(),
        }
    }

    /// Execute the command with at-most-once deduplication.
    pub fn execute(&mut self, cmd: GenericAMOCommand<A::Command>) -> GenericAMOResult<A::Result> {
        // If already executed (same seq_num for this client), return cached result.
        if let Some(cached) = self.last_results.get(&cmd.client)
            && cached.seq_num >= cmd.seq_num
        {
            return cached.clone();
        }

        // Execute the underlying command.
        let result = self.app.execute(cmd.command.clone());
        let amo_result = GenericAMOResult {
            seq_num: cmd.seq_num,
            result,
        };

        // Cache and return.
        self.last_results
            .insert(cmd.client.clone(), amo_result.clone());
        amo_result
    }

    /// Returns `true` if a command with this seq_num (or higher) has already
    /// been executed for the given client.
    pub fn already_executed(&self, cmd: &GenericAMOCommand<A::Command>) -> bool {
        if let Some(cached) = self.last_results.get(&cmd.client) {
            cached.seq_num >= cmd.seq_num
        } else {
            false
        }
    }
}

/// Convenience alias for Lab 3 (KVStore).
pub type AMOApplication = GenericAMOApplication<KVStore>;
