//! Paxos protocol messages (generic over Command/Result types).

use std::collections::{BTreeMap, BTreeSet};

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
pub struct P1a {
    pub scout_sequence_num: u64,
    pub ballot: Ballot,
}
impl Message for P1a {}

/// Server → leader candidate: promise (P1b) to not accept lower ballots.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize + Ord",
    deserialize = "C: DeserializeOwned + Ord"
))]
// TODO: Consider whether to use a vec instead of a BTreeSet here and elsewhere.
pub struct P1b<C> {
    pub scout_sequence_num: u64,
    pub ballot: Ballot,
    pub accepted: BTreeSet<PValue<C>>,//BTreeMap<u64, (Ballot, GenericAMOCommand<C>)>,
}
impl<C: PaxosCommand> Message for P1b<C> {}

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

#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct PValue<C> {
    pub ballot: Ballot,
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for PValue<C> {}

/// Leader → all servers: propose a command for a slot.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct P2a<C> {
    pub commander_sequence_num: u64,
    pub pvalue: PValue<C>,
}
impl<C: PaxosCommand> Message for P2a<C> {}

/// Server → leader: accepted (P2b) the proposal.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct P2b {
    pub commander_sequence_num: u64,
    pub ballot: Ballot,
    pub slot: u64,
}
impl Message for P2b {}

/// Leader → all servers: slot is decided.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct Decision<C> {
    pub slot: u64,
    pub command: GenericAMOCommand<C>,
}
impl<C: PaxosCommand> Message for Decision<C> {}

/// adopted the ballot
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(
    serialize = "C: Serialize + Ord",
    deserialize = "C: DeserializeOwned + Ord"
))]
pub struct Adopted<C> {
    pub ballot: Ballot,
    pub accepted: BTreeSet<PValue<C>>,
}
impl<C: PaxosCommand> Message for Adopted<C> {}

// preempted by a higher ballot
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct Preempted {
    pub ballot_leader: Ballot,
}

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
    serialize = "C: Serialize + Ord, R: Serialize",
    deserialize = "C: DeserializeOwned + Ord, R: DeserializeOwned"
))]
pub enum GenericMsg<C, R> {
    PaxosRequest(PaxosRequest<C>),
    PaxosReply(PaxosReply<R>),
    Propose(Propose<C>),
    Prepare(P1a), // p1a // Prepare
    Promise(P1b<C>), // p1b // Promise
    Accept(P2a<C>), // p2a // Accept
    Accepted(P2b), // p2b // Accepted
    Adopted(Adopted<C>),
    Preempted(Preempted),
    Decision(Decision<C>),
    Heartbeat(Heartbeat<C>),
    HeartbeatReply(HeartbeatReply),
}
impl<C: PaxosCommand, R: PaxosResult> Message for GenericMsg<C, R> {}

/// Convenience alias for Lab 3 (KVStore).
pub type Msg = GenericMsg<KvCommand, KvResult>;
