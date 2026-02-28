## Lab 1 Implementation Learnings

### Checker KvCommand/KvResult — ACTUAL signatures (not what task description says)
- `KvCommand::Get { key }`, `KvCommand::Put { key, value }`, `KvCommand::Append { key, value }` — struct variants
- `KvResult::Ok`, `KvResult::Value(Option<String>)` — NOT `GetResult`/`KeyNotFound`/`PutOk`/`AppendResult`
- Both in `checker::workload`, re-exported from `checker` crate root

### HashMap vs BTreeMap for Node structs
- `Node` trait requires `Hash` (from `Clone + Debug + PartialEq + Eq + Hash`)
- `HashMap` does NOT implement `Hash`
- Solution: use `BTreeMap` instead (implements `Hash` when K,V do)
- Applies to both `KVStore::store` and `AMOApplication::last_results`

### Cargo.toml pattern
- Lab1 uses `{ workspace = true }` for all deps, matching lab0
- Need `serde` and `serde_json` in addition to `framework` and `checker`

### Student stub pattern
- Prefix unused variables with `_` to avoid warnings (e.g., `_req`, `_from`, `_out`)
- But variables used in `match` arms with `todo!()` still need careful naming
- `_timer` pattern: if you use `match _timer`, it works; but better to keep `timer` name and suppress differently

## Lab 2 Implementation Learnings

### Out::set_timer takes 3 args, not 2
- `out.set_timer(timer, min_ms, max_ms)` — the task spec mentioned 2-arg form which doesn't exist
- For fixed-interval timers, use same value for min and max: `out.set_timer(PingTimer, 25, 25)`

### Serde derives needed on KVStore and AMOApplication in Lab 2
- Unlike lab1, lab2's `StateTransfer` message variant contains `KVStore` + `AMOApplication`
- Since `Msg` enum must implement `Message` (which requires `Serialize + Deserialize`), all nested types must too
- Both `KVStore` and `AMOApplication` need `#[derive(Serialize, Deserialize)]`

### BTreeSet for ViewServer ping tracking
- ViewServer tracks which servers pinged using `BTreeSet<Address>` (not `HashSet`)
- `BTreeSet` implements `Hash` (required by `Node` trait), `HashSet` does not
- Pattern: `pinged_current` and `pinged_previous` sets, rotate on PingCheckTimer

### BFS state explosion with Primary-Backup
- 2 PBServers + 1 ViewServer + 1 client at depth 20 causes massive state explosion
- Depth 10 is practical (~0.8s), depth 15+ may timeout
- For tests, keep max_depth conservative (10-12) with multiple servers

### View advancement protocol
- ViewServer requires primary to ACK current view before advancing to next
- `acked_view` field tracks last view the primary acknowledged
- New view only created when `acked_view == current_view.view_num` AND membership changes needed

### framework::Node trait import in tests
- Must explicitly `use framework::Node;` in integration test files
- Not re-exported through lab2 crate — needed to call `.init()`, `.handle()`, `.on_timer()`
