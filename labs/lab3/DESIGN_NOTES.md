# Lab 3 Paxos — Design Notes, Decisions, and Honest Findings

A working log of the analysis, fixes, and dead-ends from a debugging session on the
Rust port of the DSLabs Multi-Paxos lab (`dslabs-rs`). Written to teach the *why*
behind the decisions, not just the *what*. It includes the things that worked, the
things that did **not**, and the reasoning for both.

---

## 1. The lineage and the mental model

`dslabs-rs` is a **greenfield Rust reimplementation** of the Java
[DSLabs](https://github.com/emichael/dslabs) teaching framework (the predecessors
on this machine — `/home/steve/repos/dslabs` and `DC_Project4_Spring23` — are both
**Java/Gradle**, not Rust). The protocol follows *Paxos Made Moderately Complex*
(PMMC): every server colocates the **Replica**, **Leader** (with **Scout** for
Phase 1 and **Commander** for Phase 2), and **Acceptor** roles in one node.

The single most important framework fact (from the port's own `rust-port-decisions.md`
and the Java `Node` Javadoc):

> Node handlers are invoked **sequentially**, run to completion **without blocking,
> sleeping, or starting threads**, and the model checker **clones the whole node
> struct**. A node is a pure, deterministic, `Clone + Hash` state machine.

There are **two execution engines**:

| Engine | Where | Determinism | Role |
|---|---|---|---|
| **Search / model-checker** (`checker/`) | BFS/DFS over interleavings | deterministic, single-threaded, dedups by `Hash` | **authoritative correctness oracle** (tests 20–27) |
| **Live runner** (`runner/run_state.rs`) | one **real OS thread per node** + wall-clock timer heap | **non-deterministic** | throughput / message-count / liveness sanity (tests 1–19) |

Keep this split in your head — it explains most of what follows.

---

## 2. The timing constants (the "rates")

From `labs/lab3/src/lib.rs`:

| Constant | Value | Meaning |
|---|---|---|
| `HEARTBEAT_MS` | **25 ms** | leader → followers heartbeat interval |
| `HEARTBEAT_CHECK_MS` | **100 ms** | how often a follower checks "did I hear the leader?" |
| `PAXOS_RETRY_MS` | **50 ms** | leader re-sends in-flight `Prepare`/`Accept` (Scout/Commander retry) |
| `CLIENT_RETRY_MS` | **100 ms** | client re-broadcasts an unanswered request |
| `WINDOW` | **5** | flow-control: leader may have ≤5 slots in flight ahead of `slot_out` |
| `INITIAL_BALLOT_NUM` | **0** | starting ballot sequence number |

### Why these ratios matter

- **Heartbeat (25 ms) ≪ check (100 ms):** a follower sees ~4 heartbeats per check
  window. That headroom is deliberate — it lets the failure detector tolerate
  occasional dropped heartbeats without falsely declaring the leader dead.
- **Failure detection latency ≈ `HEARTBEAT_CHECK_MS` (100 ms)** in the simplest
  design (elect on first missed window), but that's *too twitchy* under loss (see
  §4.1). A "miss threshold" trades a little latency (~200–300 ms) for far fewer
  false elections.
- **Ballot ordering** is `(seq_num, address)` — higher sequence wins, ties broken by
  higher address. This tiebreak is what makes concurrent same-sequence elections
  **converge to a deterministic winner** (the highest address) instead of looping.

---

## 3. The bug that was real, isolated, and **kept**

### Commander not removed on preemption → `PaxosTimer` re-sends forever

**Symptom:** under message loss + leadership churn, the message count exploded
(test10 measured **4,600+ messages/command** against a budget of 75) and commands
sometimes hung.

**Root cause** (`Accepted`/p2b handler): when a Commander received a `p2b` carrying a
*higher* ballot (i.e. it has been preempted), the code sent a `Preempted` message to
itself **but did not remove the commander from `commander_state`**:

```rust
} else if p2b.ballot > state.pvalue.ballot {
    // BUG: commander stays in commander_state
    out.send(self.address.clone(), Preempted { ballot_leader: p2b.ballot });
}
```

`PaxosTimer` (every 50 ms) re-broadcasts an `Accept` for **every** commander still in
`commander_state`. A preempted-but-not-removed commander therefore re-sent its
`Accept` forever, which generated more `p2b`s, more `Preempted`s, and never let the
slot settle. The fix is one line — remove the commander *before* signalling:

```rust
} else if p2b.ballot > state.pvalue.ballot {
    self.commander_state.remove(&p2b.commander_sequence_num);
    out.send(self.address.clone(), Preempted { ballot_leader: p2b.ballot });
}
```

**Result (each test ×5, vs untouched baseline):**

| test | baseline | after fix |
|---|---|---|
| test10 (msg budget) | flaky 3/3→ unstable | **5/5** |
| test11 (GC) | 2/3 | **5/5** |
| test12 (unreliable) | 1/3 | **5/5** |
| test16 (holes) | 3/3 | **5/5** |
| all of 01–09, 17 | pass | **5/5** |

This is strictly better than baseline and was kept.

---

## 4. The fixes that were **tried and reverted** (and why)

This is the honest part. Several plausible, Oracle-vetted fixes each **traded one
test for another** and were ultimately reverted. They're documented here because the
*reasoning* is the lesson.

### 4.1 Missed-heartbeat threshold + rank-staggered election (reverted)

**Idea:** elect only after *N* consecutive missed check windows (not the first), and
stagger each server's check interval by rank to avoid simultaneous elections.

**Why it looked right:** a single missed window under 20% loss can falsely preempt a
healthy leader; a threshold of 2 makes a false positive require losing *every*
heartbeat across ~200 ms (negligible).

**Why it was dropped:** the rank stagger assumed timer phases the framework doesn't
guarantee, and — critically — **the live runner used a deterministic *midpoint*
delay, so a randomized/widened window did not actually jitter.** The "right" anti-
dueling tool (randomized backoff) was inert against this harness. This directly
motivated the harness fix in §6.

### 4.2 Leader step-down on a foreign heartbeat (reverted as net-neutral)

**Idea:** when an active leader hears an at-least-as-current heartbeat from a
*different* leader, it should `active = false` and abdicate. Without this, two
leaders elected in separate partitions both stay active forever after a heal — a
**dueling-leaders livelock** (confirmed in logs: 4 servers all logging `Leader:`
simultaneously, zero client progress).

**Why it was dropped:** correct in isolation, but it interacted with the other
changes and didn't move the suite net-positive once the commander-remove fix (§3)
already broke the worst livelock.

### 4.3 Acceptor "advance ballot on accept + echo adopted ballot" (reverted)

**Idea (genuinely a real Paxos invariant):** when an acceptor accepts a pvalue at
ballot `b ≥ promised`, accepting *implies promising* `b`. So it must set
`ballot_acceptor = b` and **echo `b`** in its `p2b`. The original code used strict
`==` and a silent drop, so a commander could never tally acks from acceptors that
hadn't independently adopted its ballot via Phase 1 — leaving it stuck at < quorum.

**A/B result (this single change on clean baseline, ×3 each):**

| test | before | after |
|---|---|---|
| test12 (unreliable) | 1/3 | **3/3** ✅ |
| test18 (repartition) | 1/3 | **3/3** ✅ |
| **test10** (msg budget) | 3/3 | **0/3** ❌ (liveness hang at seq=50) |
| **test16** (holes) | 3/3 | flaky ❌ |

**Why it broke test10:** "always reply with a p2b" *exposed* the §3 commander-remove
bug far more often (every Accept now produced a p2b, so stale commanders constantly
got higher-ballot p2bs). Once §3 was fixed the hang went away — but the combination
still didn't beat baseline across **all** tests, so the broad acceptor rewrite was
reverted and only the **minimal** §3 fix kept.

### 4.4 Orphan-proposal re-drive on `Adopted` (reverted — caused a regression)

**Idea:** a re-elected leader should re-spawn commanders for undecided slots so a
command stranded mid-flight gets driven to completion.

**Why it backfired:** combined with the existing `requests`-requeue path, the *same
command ended up proposed at two slots* (e.g. slot 1 **and** slot 2). Slot 2 decided;
slot 1 became an **undecided hole**; in-order execution blocked behind the hole →
no reply → timeout. And re-spawning on **every** election (with 20+ elections during
churn) re-exploded the message count. Reverted.

---

## 5. The hard tail we did **not** fully solve: holes under churn

**test13** (`simple_put_get_unreliable`) and **test18**
(`constant_repartition_unreliable`) remain flaky (~2–3/5). They are flaky **on
untouched baseline too** (1/3 and 1/3) — this is a real implementation gap, not
regression.

**The deepest root cause:** during violent repartition (logs showed ~23 elections /
53 preemptions in 8 s), a slot can be left **accepted-but-not-decided** by a leader
that then dies. The next leader's Phase-1 quorum may **not** include the acceptors
that saw that value, so it has an **empty lower slot** while the real client command
ends up decided at a **higher** slot. Because replicas execute **in order**
(`while let Some(cmd) = decisions.get(&slot_out) { … }`), the decided command can
never execute behind the hole, and the client never gets a reply.

**The canonical fix is no-op hole-filling**, which the Java spec **explicitly
requires**:

> *"Your implementation needs to be able to handle 'holes' in the Paxos log… when
> completing the first phase of Paxos, a server might see previously accepted values
> for a slot but not previous slots. Your implementation should still make
> progress."* — `dslabs/labs/lab3-paxos/README.md`

A leader, on adoption (or on a timer), should propose a **no-op** for every
undecided slot below its highest-known slot that has **no** accepted value in `pmax`
(safety: a slot that *was* chosen will appear in the quorum-intersecting Promises and
must be re-proposed with its real value, never overwritten). This is a real,
non-trivial feature (it touches the command type to add a no-op variant) and was
**deliberately deferred** rather than bolted on reactively after the earlier churn of
changes. **This is the recommended next step to make test13/18 solid.**

---

## 6. The harness fix: deterministic midpoint → seeded jitter

### What was wrong

The live runner picked the **midpoint** of a `[min, max]` timer:

```rust
// OLD — runner/src/run_state.rs (two sites)
let delay_ms = if max_ms > min_ms { (min_ms + max_ms) / 2 } else { min_ms };
```

But the Java `set(timer, min, max)` contract says the delay is **"chosen uniformly at
random"**. The midpoint meant:

1. **No jitter** — randomized election backoff (the standard anti-dueling mechanism)
   was impossible; every node picked the same delay every time.
2. **Falsely stable** unreliable tests — timing races resolved identically each run,
   so the harness *hid* real implementation bugs.

The search/model-checker (`checker/`) is unaffected — it already explores the `[min,
max]` range as discrete choices and remains the authoritative oracle. **It was left
untouched.**

### What was changed (`runner/src/run_state.rs`)

- Added `rand` to the runner; each node thread gets its **own seeded `StdRng`**:
  `node_seed(run_seed, addr) = hash(run_seed, addr)`. A fixed run seed makes the
  *intended* timing reproducible, while mixing the address in gives each node an
  **independent** jitter stream (so they don't fire in lockstep).
- `pick_delay(rng, min, max)` draws `gen_range(min..=max)`.
- The run seed comes from `DSLABS_SEED` (env) if set, else a fresh wall-clock seed,
  and is **always logged** at INFO so a flaky failure can be retried:
  `DSLABS_SEED=<logged value> cargo test …`.

### Honest result — and a limitation you must know

Verified: builds clean, all 23 runner unit tests pass, lab0/lab1 pass, and the lab3
stable tests (01–11, 16, 17) stay **5/5**.

Two findings worth internalizing:

1. **The jitter made the unreliable tests fail *more* (12/13/18).** That's not a
   regression — it's the harness doing its job. Real randomization exercises more
   interleavings under loss and **exposes the genuine implementation gap** (§5) that
   the midpoint was masking. The harness is now a **more honest oracle**, which is
   exactly what you asked for.

2. **Seeding the timer jitter does *not* give full reproducibility.** Same
   `DSLABS_SEED` still produced different pass/fail outcomes. The reason: the live
   runner is **multi-threaded with a real wall clock** — OS thread scheduling,
   `Instant::now()`, and the test's `thread::sleep`-based repartition are
   nondeterminism sources the seed can't control. **True reproducibility requires a
   single-threaded deterministic scheduler** (run one event at a time, ordered, with
   simulated time) — the same model the Java runner offers via its
   `takeSingleThreadedStep()` path. That is the recommended next harness step.

### Other harness items still recommended (not yet done)

- **Drop the timer heap on `stop()`/restart** instead of "refreshing" stale
  deadlines. A real process crash wipes volatile timers and rebuilds them from
  `init()`; the current "refresh" masks that. (The `shutdown` AtomicBool + deadline-
  refresh in `run_state.rs` predates this session.)
- **Single-threaded deterministic live scheduler** (per the reproducibility finding
  above) — the highest-value harness change for trustworthy debugging.

---

## 7. Takeaways

- **Verify the *whole* suite after *every* change.** The biggest process mistake here
  was hyper-focusing on one flaky test's pass rate and stacking fixes; several
  "improvements" silently regressed test10/test16. The one fix that survived (§3) was
  the one validated against the full suite in isolation.
- **A flaky test is data.** test12/13/18 being flaky *on baseline* pointed straight at
  a real loss-handling gap, not at the harness alone.
- **Match the reference model, don't out-clever it.** The acceptor `==`→`>=` change
  was "correct Paxos," but the minimal commander-lifecycle fix delivered the gains
  without the collateral damage.
- **The harness shapes what you can even write.** Deterministic-midpoint timers made
  a standard technique (randomized backoff) inert and hid bugs. Seeded jitter is
  strictly more honest; full determinism needs a single-threaded scheduler.

### Status at end of session

- **Kept:** the commander-remove fix (§3) and the seeded-jitter harness change (§6).
- **Solid:** tests 01–11, 16, 17 at 5/5.
- **Open:** tests 13 and 18 (need no-op hole-filling, §5) and full-reproducibility
  (needs a single-threaded deterministic runner, §6).
</content>
</invoke>
