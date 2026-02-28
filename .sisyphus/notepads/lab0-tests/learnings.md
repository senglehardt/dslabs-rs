# Lab0 Tests Learnings

## BTreeSet network deduplication
- `SearchState.network` is a `BTreeSet<SearchEnvelope>`, so identical messages are deduplicated
- A "broken server that never replies" won't cause network growth because the client resends the exact same PingRequest (same from/to/content) → BTreeSet dedup prevents growth
- To observe network growth, the broken server must produce **unique** messages (e.g., incrementing counter in reply content)
- The `BrokenPingServer` was adapted to have a `counter: u64` field that increments on each `handle()`, producing unique wrong PongReply messages like `"wrong-1"`, `"wrong-2"`, etc.

## Messages never removed
- Per at-least-once semantics in `search_state.rs`, messages are NOT removed from the network on delivery
- This means both the original PingRequest and all wrong PongReplies accumulate
