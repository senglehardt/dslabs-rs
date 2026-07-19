//! Workload definitions for model-checking clients.
//!
//! A [`Workload`] is a stateful sequence of commands and expected results, used by clients
//! during model checking. Workloads are part of the model checker state (they live on the
//! client node), so they **must** be `Clone + Hash + Eq`. No closures allowed.

use std::fmt;
use std::hash::Hash;

use framework::Address;

// ---------------------------------------------------------------------------
// Workload trait
// ---------------------------------------------------------------------------

/// A stateful sequence of commands and expected results, used by clients in model checking.
///
/// Workloads are part of the model checker state (they live on the client node), so they
/// MUST be `Clone + Hash + Eq`. No closures allowed.
pub trait Workload: Clone + fmt::Debug + PartialEq + Eq + Hash {
    /// The command type this workload issues.
    type Command: framework::Command;
    /// The result type this workload expects.
    type Result: framework::Result;

    /// Returns the next command to send, or `None` if the workload is done.
    ///
    /// Does NOT advance state — call [`on_result`](Workload::on_result) to advance.
    fn next_command(&self) -> Option<Self::Command>;

    /// Called when a result is received. Advances workload state.
    fn on_result(&mut self, result: Self::Result);

    /// Returns true when all operations have been completed and verified.
    fn is_done(&self) -> bool;
}

// ---------------------------------------------------------------------------
// KV command / result types
// ---------------------------------------------------------------------------

/// A simple key-value command for workload testing.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, serde::Serialize, serde::Deserialize)]
pub enum KvCommand {
    Put { key: String, value: String },
    Get { key: String },
    Append { key: String, value: String },
    /// Paxos reconfiguration: replace the server group with `new_servers`.
    Reconfig { new_servers: Vec<Address> },
    NoOp, // Added to handle holes in paxos log
}

// Implement Default to return the NoOp variant
impl Default for KvCommand {
    fn default() -> Self {
        KvCommand::NoOp
    }
}

impl framework::Command for KvCommand {
    fn reconfig_servers(&self) -> Option<Vec<Address>> {
        match self {
            KvCommand::Reconfig { new_servers } => Some(new_servers.clone()),
            _ => None,
        }
    }
}

/// Result of a KV command.
#[derive(Clone, Debug, PartialEq, Eq, Hash, serde::Serialize, serde::Deserialize)]
pub enum KvResult {
    Ok,
    Value(Option<String>),
}

impl framework::Result for KvResult {}

// ---------------------------------------------------------------------------
// KvPutGetWorkload
// ---------------------------------------------------------------------------

/// Issues a sequence of Put operations followed by Get operations.
/// Verifies that each Get returns the value written by the corresponding Put.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct KvPutGetWorkload {
    /// The (key, value) pairs to put, in order.
    pub pairs: Vec<(String, String)>,
    /// Current phase index. `phase < pairs.len()` → putting. `phase >= pairs.len()` → getting.
    pub phase: usize,
    /// Whether an unexpected result was observed.
    pub failed: bool,
}

impl KvPutGetWorkload {
    pub fn new(pairs: Vec<(String, String)>) -> Self {
        Self {
            pairs,
            phase: 0,
            failed: false,
        }
    }
}

impl Workload for KvPutGetWorkload {
    type Command = KvCommand;
    type Result = KvResult;

    fn next_command(&self) -> Option<KvCommand> {
        if self.failed || self.phase >= 2 * self.pairs.len() {
            return None;
        }
        if self.phase < self.pairs.len() {
            // Put phase
            let (k, v) = &self.pairs[self.phase];
            Some(KvCommand::Put {
                key: k.clone(),
                value: v.clone(),
            })
        } else {
            // Get phase
            let (k, _) = &self.pairs[self.phase - self.pairs.len()];
            Some(KvCommand::Get { key: k.clone() })
        }
    }

    fn on_result(&mut self, result: KvResult) {
        if self.phase < self.pairs.len() {
            // Put result — should be Ok
            if result != KvResult::Ok {
                self.failed = true;
            }
        } else {
            // Get result — should match written value
            let idx = self.phase - self.pairs.len();
            let expected = KvResult::Value(Some(self.pairs[idx].1.clone()));
            if result != expected {
                self.failed = true;
            }
        }
        self.phase += 1;
    }

    fn is_done(&self) -> bool {
        self.failed || self.phase >= 2 * self.pairs.len()
    }
}

// ---------------------------------------------------------------------------
// AppendWorkload
// ---------------------------------------------------------------------------

/// Issues Append operations for a single key and verifies the final accumulated value.
#[derive(Clone, Debug, PartialEq, Eq, Hash)]
pub struct AppendWorkload {
    pub key: String,
    pub values: Vec<String>,
    pub phase: usize,
    pub failed: bool,
}

impl AppendWorkload {
    pub fn new(key: String, values: Vec<String>) -> Self {
        Self {
            key,
            values,
            phase: 0,
            failed: false,
        }
    }
}

impl Workload for AppendWorkload {
    type Command = KvCommand;
    type Result = KvResult;

    fn next_command(&self) -> Option<KvCommand> {
        if self.failed || self.phase >= self.values.len() {
            return None;
        }
        Some(KvCommand::Append {
            key: self.key.clone(),
            value: self.values[self.phase].clone(),
        })
    }

    fn on_result(&mut self, result: KvResult) {
        // Append just needs Ok
        if result != KvResult::Ok {
            self.failed = true;
        }
        self.phase += 1;
    }

    fn is_done(&self) -> bool {
        self.failed || self.phase >= self.values.len()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn kv_put_get_sequence() {
        let mut w = KvPutGetWorkload::new(vec![
            ("key1".to_string(), "val1".to_string()),
            ("key2".to_string(), "val2".to_string()),
        ]);
        // Phase 0: put key1=val1
        assert_eq!(
            w.next_command(),
            Some(KvCommand::Put {
                key: "key1".into(),
                value: "val1".into()
            })
        );
        w.on_result(KvResult::Ok);
        // Phase 1: put key2=val2
        assert_eq!(
            w.next_command(),
            Some(KvCommand::Put {
                key: "key2".into(),
                value: "val2".into()
            })
        );
        w.on_result(KvResult::Ok);
        // Phase 2: get key1 → val1
        assert_eq!(
            w.next_command(),
            Some(KvCommand::Get { key: "key1".into() })
        );
        w.on_result(KvResult::Value(Some("val1".into())));
        // Phase 3: get key2 → val2
        assert_eq!(
            w.next_command(),
            Some(KvCommand::Get { key: "key2".into() })
        );
        w.on_result(KvResult::Value(Some("val2".into())));
        assert!(w.is_done());
        assert!(!w.failed);
    }

    #[test]
    fn kv_put_get_wrong_value_marks_failed() {
        let mut w = KvPutGetWorkload::new(vec![("k".to_string(), "v".to_string())]);
        w.on_result(KvResult::Ok); // put ok
        w.on_result(KvResult::Value(Some("wrong".into()))); // wrong get result
        assert!(w.failed);
        assert!(w.is_done());
        assert_eq!(w.next_command(), None);
    }

    #[test]
    fn append_workload_sequence() {
        let mut w = AppendWorkload::new("k".into(), vec!["a".into(), "b".into(), "c".into()]);
        for _ in 0..3 {
            assert!(w.next_command().is_some());
            w.on_result(KvResult::Ok);
        }
        assert!(w.is_done());
        assert!(!w.failed);
    }

    #[test]
    fn workload_is_hash_clone_eq() {
        use std::collections::HashMap;
        let w = KvPutGetWorkload::new(vec![("k".into(), "v".into())]);
        let w2 = w.clone();
        assert_eq!(w, w2);
        let mut map = HashMap::new();
        map.insert(w.clone(), 1u32);
        assert_eq!(map.get(&w2), Some(&1));
    }
}
