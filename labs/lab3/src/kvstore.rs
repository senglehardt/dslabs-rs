//! KVStore — a simple in-memory key-value store application.

use std::collections::BTreeMap;

use checker::{KvCommand, KvResult};
use serde::{Deserialize, Serialize};

/// A simple in-memory key-value store.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct KVStore {
    store: BTreeMap<String, String>,
}

impl KVStore {
    pub fn new() -> Self {
        KVStore {
            store: BTreeMap::new(),
        }
    }
}

impl Default for KVStore {
    fn default() -> Self {
        Self::new()
    }
}

impl framework::Application for KVStore {
    type Command = KvCommand;
    type Result = KvResult;

    fn execute(&mut self, cmd: KvCommand) -> KvResult {
        match cmd {
            KvCommand::Get { key } => {
                let value = self.store.get(&key).cloned();
                KvResult::Value(value)
            }
            KvCommand::Put { key, value } => {
                self.store.insert(key, value);
                KvResult::Ok
            }
            KvCommand::Append { key, value } => {
                let entry = self.store.entry(key).or_default();
                entry.push_str(&value);
                KvResult::Ok
            }
            // Reconfig is handled by the replica layer; if it reaches the
            // application this is a no-op.
            KvCommand::Reconfig { .. } => KvResult::Ok,
            KvCommand::NoOp => KvResult::Ok,
        }
    }
}
