# DSLabs: Messages and Timers Explained

Sure. Let me ground both in a concrete example from the actual labs.

---

## Message

A message is something one node sends to another node over the network.

In the ping-pong lab (Lab 0), the client sends a ping to the server:

```java
// The message type — just data
class PingRequest implements Message {
    int sequenceNum;
}

// The client sends it:
send(new PingRequest(seqNum), serverAddress);

// The server receives it and sends back:
void handlePingRequest(PingRequest msg, Address sender) {
    send(new PongReply(msg.sequenceNum), sender);
}
```

From the model checker's perspective, the moment `send()` is called, a `MessageEnvelope` is added to the network set:

```
network = {
    MessageEnvelope(from=client, to=server, msg=PingRequest(seq=1))
}
```

That envelope sits in the network until the checker decides to deliver it. Deciding when to deliver it is the whole point of the model checker — it tries every possible delivery ordering across all possible states.

---

## Timer

A timer is something a node sets on itself — a delayed callback to its own handler.

The practical use case is retries. In a distributed system, messages can be lost or delayed. A node needs a way to say "if I haven't heard back in 200ms, resend the request."

In Lab 0, the client sets a retry timer after sending its ping:

```java
// The timer type — just data, often empty
class PingTimer implements Timer {}

// Client sends ping, then arms a retry timer:
void init() {
    send(new PingRequest(seqNum), serverAddress);
    set(new PingTimer(), 100, 200);  // fire between 100ms and 200ms from now
}

// If the timer fires before a pong arrives, resend:
void onPingTimer(PingTimer timer) {
    if (!receivedPong) {
        send(new PingRequest(seqNum), serverAddress);
        set(new PingTimer(), 100, 200);  // re-arm for next retry
    }
}
```

From the model checker's perspective, the moment `set()` is called, a `TimerEnvelope` is added to the node's timer queue:

```
timers = {
    client: [TimerEnvelope(timer=PingTimer, min=100ms, max=200ms)]
}
```

---

## The Key Difference

|  | Message | Timer |
|---|---|---|
| Sent by | One node | A node to itself |
| Received by | A different node | The same node that set it |
| Purpose | Communication | Retry / timeout / periodic work |
| After delivery | Stays in network (at-least-once) | Removed (fires once) |
| Handler name | `handleFoo(Foo msg, Address sender)` | `onFoo(Foo timer)` |

---

## Back to the "5 Possible Next States" Example

Say the system is in this state:

```
network = {
    MessageEnvelope(client → server, PingRequest(seq=1)),
    MessageEnvelope(client → server, PingRequest(seq=1)),  // duplicate — network can duplicate
    MessageEnvelope(server → client, PongReply(seq=1))
}

timers = {
    client: [PingTimer, PingTimer]  // two retry timers set at different times
}
```

The model checker's `events()` returns:

```
1. Deliver PingRequest(seq=1) to server       ← first copy
2. Deliver PingRequest(seq=1) to server       ← second copy (same message, still a separate event)
3. Deliver PongReply(seq=1) to client
4. Fire PingTimer on client                   ← first timer (if deliverable)
5. Fire PingTimer on client                   ← second timer (if deliverable per ordering rules)
```

Each one produces a different successor state — in some branches the server gets pinged twice before the client gets a pong, in others the client's timer fires and it retries before the pong arrives, and so on. The model checker explores all of them, checking at each state whether any invariant (like "the client should eventually get a response") is violated.

That's the whole mechanism — messages and timers are just the two kinds of events that can happen to a node, and BFS exhaustively tries every ordering of those events across the entire reachable state space.
