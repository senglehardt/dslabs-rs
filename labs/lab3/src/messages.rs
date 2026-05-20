//! Paxos protocol messages (generic over Command/Result types).

use std::collections::BTreeMap;

use checker::{KvCommand, KvResult};
use framework::Message;
use serde::{Deserialize, Serialize, de::DeserializeOwned};

use crate::amo::{GenericAMOCommand, GenericAMOResult, PaxosCommand, PaxosResult};
use crate::ballot::Ballot;

// ---------------------------------------------------------------------------
// Client ↔ Server messages
// ---------------------------------------------------------------------------

/// Client → server request.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct PaxosRequest<C> {
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for PaxosRequest<C> {}

/// Server → client reply.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "R: Serialize", deserialize = "R: DeserializeOwned"))]
pub struct PaxosReply<R> {
    pub result: GenericAMOResult<R>,
}
impl<R: PaxosResult> Message for PaxosReply<R> {}

// ---------------------------------------------------------------------------
// Phase 1: Leader election
// ---------------------------------------------------------------------------

/// Leader candidate → all servers: propose new ballot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Prepare {
    pub ballot: Ballot,
}
impl Message for Prepare {}

/// Server → leader candidate: promise to not accept lower ballots.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Promise<C> {
    pub ballot: Ballot,
    pub accepted: BTreeMap<u64, (Ballot, GenericAMOCommand<C>)>,
}
impl<C: PaxosCommand> Message for Promise<C> {}

// ---------------------------------------------------------------------------
// Replica → Leader
// ---------------------------------------------------------------------------

/// Replica → all leaders: propose a command for a slot.
/// Sent by the Replica role after assigning a slot in `propose()`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Propose<C> {
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Propose<C> {}

// ---------------------------------------------------------------------------
// Phase 2: Consensus
// ---------------------------------------------------------------------------

/// Leader → all servers: propose a command for a slot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Accept<C> {
    pub ballot: Ballot,
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Accept<C> {}

/// Server → leader: accepted the proposal.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Accepted {
    pub ballot: Ballot,
    pub slot: u64,
}
impl Message for Accepted {}

/// Leader → all servers: slot is decided.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Decide<C> {
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Decide<C> {}

// ---------------------------------------------------------------------------
// Leader stability
// ---------------------------------------------------------------------------

/// Leader → all servers: heartbeat with log state.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Heartbeat<C> {
    pub ballot: Ballot,
    pub executed_through: u64,
    pub log: BTreeMap<u64, GenericAMOCommand<C>>,
}
impl<C: PaxosCommand> Message for Heartbeat<C> {}

/// Server → leader: heartbeat acknowledgement.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatReply {
    pub ballot: Ballot,
    pub executed_through: u64,
}
impl Message for HeartbeatReply {}

// ---------------------------------------------------------------------------
// Unified message enum
// ---------------------------------------------------------------------------

/// Unified message enum for Paxos (generic over Command/Result types).
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize, R: Serialize",
    deserialize = "C: DeserializeOwned, R: DeserializeOwned"
))]
pub enum GenericMsg<C, R> {
    PaxosRequest(PaxosRequest<C>),
    PaxosReply(PaxosReply<R>),
    Propose(Propose<C>),
    Prepare(Prepare),
    Promise(Promise<C>),
    Accept(Accept<C>),
    Accepted(Accepted),
    Decide(Decide<C>),
    Heartbeat(Heartbeat<C>),
    HeartbeatReply(HeartbeatReply),
}
impl<C: PaxosCommand, R: PaxosResult> Message for GenericMsg<C, R> {}

/// Convenience alias for Lab 3 (KVStore).
pub type Msg = GenericMsg<KvCommand, KvResult>;
