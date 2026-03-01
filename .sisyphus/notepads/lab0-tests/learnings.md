# Lab0 Tests Learnings

## BTreeSet network deduplication
- `SearchState.network` is a `BTreeSet<SearchEnvelope>`, so identical messages are deduplicated
- A "broken server that never replies" won't cause network growth because the client resends the exact same PingRequest (same from/to/content) → BTreeSet dedup prevents growth
- To observe network growth, the broken server must produce **unique** messages (e.g., incrementing counter in reply content)
- The `BrokenPingServer` was adapted to have a `counter: u64` field that increments on each `handle()`, producing unique wrong PongReply messages like `"wrong-1"`, `"wrong-2"`, etc.

## Messages never removed
- Per at-least-once semantics in `search_state.rs`, messages are NOT removed from the network on delivery
- This means both the original PingRequest and all wrong PongReplies accumulate

## test04_ping_search — three BFS phases
The test is structured in three phases, each checking a distinct correctness property:

### Phase 1 — safety (RESULTS_OK)
- BFS up to depth 60 checks every received Pong matches a valid expected Pong
- Catches wrong-value bugs in `PingServer::handle`

### Phase 2 — timer cleanup (no timer armed after done)
- `SearchPingClient` wraps the student `PingClient` and records `timer_armed_after_done = true`
  if `on_timer` produces any timer output after `done = true`
- Catches the bug: `set_timer` placed **outside** the `pending_ping/result` guard
- Key insight: BFS dedup (hash equality) means unconditional `set_timer` with same content
  does NOT cause state explosion — the flag approach is required to detect it

### Phase 3 — send_command sets a timer
- `issue_ping` returns `true` if `send_command` produced at least one timer
- `SearchPingClient` records `timer_set_in_send_command = true` at the first `issue_ping` call
- BFS invariant: any client that has issued at least one ping must have `timer_set_in_send_command = true`
- Catches the bug: omitting `out.set_timer(...)` from `send_command` entirely
- Fires at Step 0 (initial state) because `init` calls `issue_ping` immediately — very fast

## Subtle bug: two errors that cancel each other out
- A student may write `set_timer` **outside** the guard in `on_timer` (Phase 2 bug)
  AND omit `set_timer` from `send_command` (Phase 3 bug)
- These two bugs cancel: no initial timer is set, so `on_timer` is never called,
  so the unconditional re-arm is never reached, and all tests pass incorrectly
- Lesson: test each contract independently — Phase 2 and Phase 3 are both required

## SearchPingClient design
- `issue_ping` helper calls `send_command` on the inner client, drains messages and timers,
  forwards them to the outer `Out<SearchPingClient>`, and returns `bool` (timer was set)
- `forward_out_ping` forwards messages AND timers from `Out<PingClient>` → `Out<SearchPingClient>`
- `on_timer` wrapper drains timers from inner output to keep BFS finite (prevents infinite state growth)
  but records `timer_armed_after_done` before discarding them
