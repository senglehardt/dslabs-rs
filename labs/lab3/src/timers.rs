//! Timer types for Paxos protocol.

use framework::Timer;
use crate::{CommanderState, PaxosCommand, ScoutState};
use serde::{Deserialize, Serialize, de::DeserializeOwned};

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ClientTimer {
    pub seq_num: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatCheckTimer {
    pub ballot: crate::Ballot,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct HeartbeatTimer {
    pub ballot: crate::Ballot,
}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned + Ord"))]
pub struct PaxosPhase1Timer<C>{
    pub scout_sequence_num: u64,
    pub scout_state: ScoutState<C>,
}
impl <C: PaxosCommand> Timer for PaxosPhase1Timer<C> {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned"))]
pub struct PaxosPhase2Timer<C>{
    pub commander_sequence_num: u64,
    pub commander_state: CommanderState<C>,
}
impl <C: PaxosCommand> Timer for PaxosPhase2Timer<C> {}

#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(bound(serialize = "C: Serialize", deserialize = "C: DeserializeOwned + Ord"))]
pub enum TimerMsg<C> {
    ClientTimer(ClientTimer),
    HeartbeatCheckTimer(HeartbeatCheckTimer),
    HeartbeatTimer(HeartbeatTimer),
    PaxosPhase1Timer(PaxosPhase1Timer<C>),
    PaxosPhase2Timer(PaxosPhase2Timer<C>),
}
impl<C: PaxosCommand> Timer for TimerMsg<C> {}
