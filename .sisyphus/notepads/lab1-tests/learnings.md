# Lab 1 Tests - Learnings

## Key Patterns
- Lab1 test structure mirrors lab0: reference implementations in test file, not in student `src/lib.rs`
- `WorkloadSimpleClient` is a self-driving client that embeds `KvPutGetWorkload` and pulls commands from it during `init()` and after each reply
- The model checker's `SearchState::new()` calls `init()` on all nodes, so the client must send its first command in `init()`
- Network is a `BTreeSet<SearchEnvelope>`, so identical messages are deduplicated — broken server tests need to produce *unique* wrong replies (like unique seq_nums) to cause network growth

## Gotchas
- `TimerMsg` has only one variant (`ClientTimer`), so `if let TimerMsg::ClientTimer(ct) = timer` triggers `irrefutable_let_patterns` warning — use `let TimerMsg::ClientTimer(ct) = timer;` instead
- Broken server that simply ignores messages won't cause network growth because client retries send identical messages that get deduped by the BTreeSet. Need to make the server reply with unique wrong data instead.
- `checker` is already in `[dependencies]` for lab1, no need for separate `[dev-dependencies]`

## Test Coverage (9 tests)
1. `test_skeleton_compiles` - struct construction, default fields
2. `test_kvstore_basic_ops` - put/get/append operations
3. `test_amo_deduplication` - AMO dedup with seq_num matching
4. `test_single_client_put_get_search` - BFS with 1 key-value pair
5. `test_single_client_multi_put_get_search` - BFS with 2 key-value pairs
6. `test_two_clients_different_keys_search` - BFS with 2 clients, same workload
7. `test_broken_server_detected` - broken server replies with wrong seq_nums → network growth violation
8. `test_assert_no_violation_with_ref_impl` - macro test
9. `test_bfs_catches_forced_violation` - always-false invariant


## SearchClient Design (implemented)
- `SearchClient` wraps `SimpleClient` for BFS model checking
- Fields: `remaining: Vec<KvCommand>`, `expected_results: Vec<Option<KvResult>>`, `done`, `result_was_wrong`, `timer_armed_after_done`, `timer_set_in_send_command`
- `result_was_wrong` is set eagerly in `handle()` when a wrong result is received — persists as a BFS state flag
- `expected_results[0]` is the expected result for the currently-pending command; popped when result arrives
- `inner.result` and `inner.pending` are cleared after each command to allow next command to start fresh
- `issue_command()` returns `bool` (whether a timer was set) — mirrors lab0's `issue_ping()`

## 3-Phase Test Structure (test10)
- **Phase 1**: `results_ok()` — checks `!c.result_was_wrong` at every BFS state
- **Phase 2**: `no_timer_armed_after_done` — checks `!c.timer_armed_after_done`
- **Phase 3**: `timer_set_in_send_command` — checks that `send_command` set a timer

## BFS State Invariant Check Timing
- Invariants run on the BFS state *after* each action completes
- `inner.result` is cleared in `handle()` before returning — so checking `inner.result` directly in an invariant would see `None`
- Solution: eagerly record `result_was_wrong = true` during `handle()` so it persists across BFS states