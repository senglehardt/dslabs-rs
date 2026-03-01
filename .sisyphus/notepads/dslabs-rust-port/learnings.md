
## B4: client_worker.rs

- `Out::drain_messages()` and `drain_timers()` return `Vec<...>`, NOT iterators. Must use `.into_iter()` before `.map()`.
- `Client::get_result(&mut self)` takes `&mut self`, so the `MutexGuard` from `wait_timeout_while` must be declared `mut`.
- `Client: Node` supertrait is confirmed. `C: Client + Send + 'static` is sufficient (no need for explicit `+ Node`).
- `drain_out_to_net` helper uses `C: Node` bound (not `C: Client`) since it only needs `drain_messages`/`drain_timers`.
- Template from plan had two bugs: (1) missing `.into_iter()` on Vec drain results, (2) missing `mut` on guard in `wait_timeout_while` destructuring.
- Compilation verified: adding `pub mod client_worker;` to lib.rs produces clean `cargo check -p runner`.
