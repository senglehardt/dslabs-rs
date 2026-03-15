# Lab 1: Design Notes — Why Two Layers (`Request`/`Reply` wrapping `AMOCommand`/`AMOResult`)

The Java reference solution (CS7210 / DC_Project2_Spring23) uses a two-layer message structure:

```java
class Request { Command command; int sequenceNum; }  // outer envelope
class Reply   { Result result;  int sequenceNum; }

class AMOCommand { Command command; int sequenceNum; Address sender; }  // inner AMO wrapper
class AMOResult  { Result result;  int sequenceNum; }
```

This looks redundant — `sequenceNum` appears in both layers. It is intentional. Here is why.

---

## Pedagogical scaffolding (three-part lab)

The project is built in three parts, and the two-layer design is the intended *final state* after incremental construction.

**Part 2 (At-Least-Once):** Students start with flat messages. `sequenceNum` lives directly in `Request`/`Reply`. There is no `AMOCommand` yet. The client constructs the sequence number; the server reads it from the message.

**Part 3 (Exactly-Once):** Students add an AMO shim layer. The README instructs:
> *"we recommend you adding a shim layer to an application that ensures that each unique command is executed at most once and **hide that from server for future simplicity**."*
> *"Your modifications to `Request`, `Reply`, and `ClientTimer` should only take a couple lines each; the **metadata you added in Part 2 can probably be removed** (it should have been subsumed by metadata kept in `AMOCommand` and `AMOResult`)."*

So the student replaces the flat fields in `Request`/`Reply` with `AMOCommand`/`AMOResult`. The outer `Request`/`Reply` envelope stays — it is a named, typed message at the client-server protocol layer.

---

## Why keep the outer `Request`/`Reply` envelope at all?

**1. Future labs reuse `Request`/`Reply` as a stable named type.**
Labs 3, 4, and 5 build on this code. The `Request`/`Reply` names are stable protocol concepts that primary-backup, Paxos, and sharding layers pass around. Collapsing everything into a bare `AMOCommand` on the wire would lose that named boundary.

**2. The server should not know it is talking to an AMO client.**
The README says the shim is to *"hide that from server for future simplicity."* `SimpleServer` calls `app.execute(amoCommand)` — it extracts `AMOCommand` from the `Request` envelope and delegates to `AMOApplication`. The server does not need to understand AMO. The envelope keeps the layers clean.

**3. In Java, `AMOCommand` carries the `sender` address, which only the server knows.**
`sender` is not in the original `Command` — it is injected by the server at handle time:
```java
AMOCommand amoCommand = new AMOCommand(m.command(), m.sequenceNum(), sender);
```
The client cannot construct a complete `AMOCommand` before sending because it does not have the `sender` field — that comes from the handler argument on the server side. So `Request` cannot *be* `AMOCommand`. The two-layer structure is structurally required in Java.

---

## Why the Rust port collapses this correctly

In `dslabs-rs`, `AMOCommand` embeds `client: Address`, which is set by the client at construction time (the client's own address is known upfront). So the Rust `Request { command: AMOCommand }` is fully constructible on the client side. There is no missing field.

The Rust `Reply { result: AMOResult }` similarly wraps the AMO result directly.

This means the Rust port has one fewer layer of field duplication than the Java version, while preserving the same semantic contract: `Request`/`Reply` are the wire messages; `AMOCommand`/`AMOResult` carry the deduplication metadata.

---

## Summary

| Layer | Java | Rust |
|---|---|---|
| Wire message | `Request(Command, seqNum)` → server injects `sender` into `AMOCommand` | `Request(AMOCommand)` — client pre-fills `client` address |
| AMO wrapper | `AMOCommand(Command, seqNum, Address sender)` | `AMOCommand { client: Address, seq_num, command }` |
| Reply wire | `Reply(Result, seqNum)` | `Reply(AMOResult)` |
| AMO result | `AMOResult(Result, seqNum)` | `AMOResult { seq_num, result }` |

The Java two-layer split exists because Java's `sender` is a server-side runtime value. The Rust version pre-embeds it in `AMOCommand`, making the outer `Request` a thin but still semantically correct envelope.
