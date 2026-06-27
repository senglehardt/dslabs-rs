//! Ballot type for Paxos leader election ordering.

use framework::Address;
use serde::{Deserialize, Serialize};

// Constants
pub const INITIAL_BALLOT_NUM: u64 = 0;

/// A ballot number used for Paxos leader election and ordering.
/// Ballots are compared first by `num`, then by `address` (lexicographic).
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
pub struct Ballot {
    pub seq_num: u64,
    pub address: Address,
}
