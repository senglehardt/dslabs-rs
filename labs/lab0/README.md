# Lab 0: Ping-Pong

This lab introduces you to the DSLabs-RS framework by implementing a simple ping-pong protocol. You'll build a client that sends pings to a server and a server that replies with pongs.

## Introduction
The goal of this lab is to familiarize you with the core concepts of the framework:
- **Nodes**: The basic unit of distribution (Servers and Clients).
- **Messages**: How nodes communicate over a potentially unreliable network.
- **Timers**: How nodes handle timeouts and retries.
- **The Model Checker**: How we verify that your distributed system works correctly under all possible message orderings and failures.

## The Protocol
The protocol consists of two nodes: `PingServer` and `PingClient`.

1. The `PingClient` receives a command to send a `Ping`.
2. The client sends a `PingRequest` message to the `PingServer` and sets a retry timer.
3. The `PingServer` receives the `PingRequest`, processes it using its internal `PingApplication`, and replies with a `PongReply`.
4. The client receives the `PongReply`. If the reply matches its pending ping, it stores the result.
5. If the timer fires and the client hasn't received a valid reply yet, it resends the request and resets the timer.

## What to Implement
You'll find four `todo!()` stubs in `labs/lab0/src/lib.rs`:

1.  **`PingServer::handle`**: When a `PingRequest` arrives, use `self.app.execute(ping)` to get a `Pong`, then send a `PongReply` back to the sender.
2.  **`PingClient::send_command`**: Store the `Ping` in `self.pending_ping`, send a `PingRequest` to the server, and set a retry timer using `out.set_timer`.
3.  **`PingClient::handle`**: When a `PongReply` arrives, check if it matches the `pending_ping`. If it does, store it in `self.result`.
4.  **`PingClient::on_timer`**: If the `PingTimer` matches the current `pending_ping` and no result has been received yet, resend the `PingRequest` and reset the timer.

## Framework Basics
Nodes in DSLabs-RS implement the `Node` trait. This trait has two primary methods you'll use:

- `fn handle(&mut self, msg: Msg, from: Address, out: &mut Out<Self>)`
- `fn on_timer(&mut self, timer: TimerMsg, out: &mut Out<Self>)`

The `Out` object is your interface to the outside world. Use it to send messages and set timers:

```rust
// Send a message
out.send(recipient_address, Msg::PongReply(PongReply { pong }));

// Set a timer (retry in PING_RETRY_MS)
out.set_timer(TimerMsg::PingTimer(PingTimer { ping: cmd }), PING_RETRY_MS, PING_RETRY_MS);
```

### The Client Trait
`PingClient` also implements the `Client` trait, which allows the framework's test harness to issue commands and check for results. 

- `send_command`: Called by the framework to start a new ping.
- `has_result`: Returns true if the client has received a valid pong.
- `get_result`: Returns the stored pong. The framework handles the blocking wait for you; by the time this is called, `has_result` is guaranteed to be true.

## Running Tests
To run the tests for this lab:

```bash
cargo test -p lab0 -- --include-ignored
```

Tests include:
- Basic functional tests on a reliable network.
- Tests on an unreliable network (dropping and delaying messages).
- **Model checker tests**: These use Breadth-First Search (BFS) to explore every possible execution path to ensure your implementation is robust against all race conditions.

## Understanding the Model Checker
The model checker is the heart of DSLabs. It doesn't just run your code; it explores the entire state space of your system. 

In the model checker's world:
- The network is a **set** of messages. 
- Messages can be delivered in any order.
- Messages can be delivered multiple times (duplicates).
- Timers can fire in any order (within causal constraints).

### When Things Go Wrong
If the model checker finds a bug, it will print a "trace"—a sequence of steps (message deliveries and timer firings) that leads to an invariant violation.

Two common bugs to look out for:
1.  **Liveness Bug**: If you forget to reset the timer in `on_timer`, the client might stop retrying if the network drops a message. The test will eventually time out.
2.  **Safety Bug**: If you don't check that the incoming `PongReply` matches your `pending_ping`, the client might accept a duplicate "old" pong from a previous request. The model checker will catch this and show you a trace where the client returns the wrong result.

## Tips
- All necessary types (`PingRequest`, `PongReply`, `PingTimer`, etc.) are already defined in `lib.rs`.
- Use the `PING_RETRY_MS` constant for your timers.
- The `Ping` and `Pong` types are simple tuple structs: `Ping(String)` and `Pong(String)`. Access the inner string with `.0`.
- Use `#[derive(Clone, Debug, PartialEq, Eq, Hash)]` on your structs to ensure they work with the model checker (the stubs already have these).
