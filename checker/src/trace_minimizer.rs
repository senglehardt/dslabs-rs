//! Trace minimizer: reduces an invariant-violating trace to a minimal
//! subsequence that still triggers the violation.
//!
//! Uses a greedy linear approach (matching the Java `TraceMinimizer`): iterate
//! over steps, try skipping each one, and keep the shorter trace if the
//! invariant is still violated after replay.

use crate::predicate::StatePredicate;
use crate::search::StepDescription;
use crate::search_state::SearchState;

/// A single step in a trace: the event description and the resulting state.
pub type Step = (StepDescription, SearchState);

/// Attempt to replay a sequence of `StepDescription`s starting from
/// `initial_state`. Returns the resulting trace (including the initial step)
/// if replay succeeds, or `None` if any step cannot be replayed (no matching
/// successor found).
fn try_replay(initial_state: &SearchState, steps: &[StepDescription]) -> Option<Vec<Step>> {
    let mut trace = Vec::with_capacity(steps.len() + 1);
    trace.push((StepDescription::Initial, initial_state.clone()));

    let mut current = initial_state.clone();
    for step_desc in steps {
        let successors = current.successors_with_steps();
        let found = successors.into_iter().find(|(desc, _)| desc == step_desc);
        match found {
            Some((desc, next_state)) => {
                current = next_state.clone();
                trace.push((desc, next_state));
            }
            None => return None,
        }
    }

    Some(trace)
}

/// Minimize a violation trace by greedily removing steps that are not needed
/// to reproduce the invariant violation.
///
/// # Algorithm
///
/// 1. `trace[0]` is always `(StepDescription::Initial, initial_state)` — never
///    removed.
/// 2. Loop until no further reduction:
///    - For each step index `i` from `1..trace.len()`:
///      - Build a candidate by skipping step `i`
///      - Replay from the initial state using only the remaining `StepDescription`s
///      - If replay succeeds and the invariant is violated on the final state,
///        accept the shorter trace and restart the outer loop
/// 3. Return the minimized trace.
///
/// The `invariant` predicate returns `true` when the invariant **holds** and
/// `false` when violated. We are looking for traces where it returns `false`.
pub fn minimize(trace: Vec<Step>, invariant: &StatePredicate<SearchState>) -> Vec<Step> {
    if trace.len() <= 1 {
        return trace;
    }

    let initial_state = trace[0].1.clone();
    let mut current_trace = trace;

    loop {
        let mut shortened = false;

        for i in 1..current_trace.len() {
            // Build candidate step descriptions by skipping index i
            let candidate_steps: Vec<StepDescription> = current_trace
                .iter()
                .enumerate()
                .filter(|&(idx, _)| idx != 0 && idx != i)
                .map(|(_, (desc, _))| desc.clone())
                .collect();

            if let Some(replayed) = try_replay(&initial_state, &candidate_steps) {
                // Check if invariant is still violated on the final state
                let final_state = &replayed.last().unwrap().1;
                if !invariant.check(final_state) {
                    current_trace = replayed;
                    shortened = true;
                    break;
                }
            }
        }

        if !shortened {
            break;
        }
    }

    current_trace
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search_state::NodeBox;
    use framework::{Address, Message, Node, Out, Timer};
    use serde::{Deserialize, Serialize};

    // -- Inert node: does nothing on any event -----------------------------------

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    enum InertMsg {
        Noop,
    }
    impl Message for InertMsg {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    struct InertTimer;
    impl Timer for InertTimer {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct InertNode;

    impl Node for InertNode {
        type Msg = InertMsg;
        type Timer = InertTimer;

        fn init(&mut self, _out: &mut Out<Self>) {}
        fn handle(&mut self, _msg: InertMsg, _from: Address, _out: &mut Out<Self>) {}
        fn on_timer(&mut self, _timer: InertTimer, _out: &mut Out<Self>) {}
    }

    // -- Bad node: always sends a message on init --------------------------------

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    enum BadMsg {
        Bad,
    }
    impl Message for BadMsg {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    struct BadTimer;
    impl Timer for BadTimer {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct BadNode;

    impl Node for BadNode {
        type Msg = BadMsg;
        type Timer = BadTimer;

        fn init(&mut self, out: &mut Out<Self>) {
            out.send(Address::new("bad"), BadMsg::Bad);
        }
        fn handle(&mut self, _msg: BadMsg, _from: Address, _out: &mut Out<Self>) {}
        fn on_timer(&mut self, _timer: BadTimer, _out: &mut Out<Self>) {}
    }

    // -- Counter node: counts messages received, sends messages on each handle ---

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    enum CountMsg {
        Ping,
        Pong,
    }
    impl Message for CountMsg {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
    struct CountTimer;
    impl Timer for CountTimer {}

    #[derive(Clone, Debug, PartialEq, Eq, Hash)]
    struct CounterNode {
        count: u32,
    }

    impl Node for CounterNode {
        type Msg = CountMsg;
        type Timer = CountTimer;

        fn init(&mut self, out: &mut Out<Self>) {
            // Send initial Ping to self to get things started
            out.send(Address::new("counter"), CountMsg::Ping);
        }

        fn handle(&mut self, msg: CountMsg, _from: Address, out: &mut Out<Self>) {
            match msg {
                CountMsg::Ping => {
                    self.count += 1;
                    // Send Pong (which does nothing when delivered)
                    out.send(Address::new("counter"), CountMsg::Pong);
                    // Also send another Ping to keep the chain going
                    out.send(Address::new("counter"), CountMsg::Ping);
                }
                CountMsg::Pong => {
                    // Pong does nothing — this is the "redundant" step
                }
            }
        }

        fn on_timer(&mut self, _timer: CountTimer, _out: &mut Out<Self>) {}
    }

    // -- Tests -------------------------------------------------------------------

    #[test]
    fn test_minimize_single_step_trace() {
        // A trace with only the Initial step is already minimal.
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);

        let trace: Vec<Step> = vec![(StepDescription::Initial, initial.clone())];

        let invariant = StatePredicate::new("always true", |_: &SearchState| true);
        let minimized = minimize(trace.clone(), &invariant);

        assert_eq!(minimized.len(), 1);
        assert_eq!(minimized[0].0, StepDescription::Initial);
    }

    #[test]
    fn test_minimize_already_minimal() {
        // BadNode sends a message on init. The initial state already violates
        // "network is empty". A 1-step trace (just Initial) that violates
        // the invariant is already minimal.
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);

        // Verify the initial state has messages in network
        assert!(!initial.network.is_empty());

        let trace: Vec<Step> = vec![(StepDescription::Initial, initial.clone())];

        let invariant =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());
        let minimized = minimize(trace.clone(), &invariant);

        // Already minimal: can't remove the Initial step
        assert_eq!(minimized.len(), 1);
    }

    #[test]
    fn test_minimize_removes_redundant_step() {
        // CounterNode sends Ping on init. Delivering Ping increments count
        // and sends Pong + another Ping. Delivering Pong does nothing.
        //
        // Build a 3-step trace:
        //   [0] Initial  -> state with 1 Ping in network, count=0
        //   [1] Deliver Ping -> count=1, network has {Ping, Pong, Ping(new)}
        //   [2] Deliver Pong -> count=1 (unchanged), network same
        //
        // Invariant: count == 0 (violated when count >= 1)
        // Step [2] (Pong delivery) is redundant — removing it still yields
        // a trace where the final state has count >= 1.

        let initial = SearchState::new(vec![(
            Address::new("counter"),
            NodeBox::new(CounterNode { count: 0 }),
        )]);

        // Get successors of initial state — find the Ping delivery
        let succs = initial.successors_with_steps();
        assert!(
            !succs.is_empty(),
            "Initial state should have at least one successor (Ping delivery)"
        );

        // Find the Ping delivery successor
        let (ping_step, ping_state) = succs
            .into_iter()
            .find(|(desc, _)| {
                matches!(desc, StepDescription::MessageDelivered { msg_json, .. }
                    if msg_json.contains("Ping"))
            })
            .expect("Should find a Ping delivery step");

        // Now from ping_state, find the Pong delivery
        let succs2 = ping_state.successors_with_steps();
        let (pong_step, pong_state) = succs2
            .into_iter()
            .find(|(desc, _)| {
                matches!(desc, StepDescription::MessageDelivered { msg_json, .. }
                    if msg_json.contains("Pong"))
            })
            .expect("Should find a Pong delivery step");

        // Build a 3-step trace
        let trace: Vec<Step> = vec![
            (StepDescription::Initial, initial.clone()),
            (ping_step, ping_state),
            (pong_step, pong_state),
        ];

        assert_eq!(trace.len(), 3);

        // Invariant: count == 0 (violated when count != 0)
        let count_is_zero = StatePredicate::new("count is zero", |s: &SearchState| {
            // We can't directly inspect CounterNode's count field through NodeBox,
            // but we can check network size as a proxy — after Ping delivery,
            // there are more messages than after init.
            // Actually, let's use a different approach: the invariant is that
            // the network has exactly the same messages as the initial state
            // (i.e., only the initial Ping). After delivering Ping, there are
            // more messages.
            s.network.len() <= 1
        });

        let minimized = minimize(trace, &count_is_zero);

        // The Pong delivery (step 2) should be removed since it doesn't change
        // the network — but the Ping delivery (step 1) must remain since it
        // adds messages and violates our "network.len() <= 1" invariant.
        assert_eq!(
            minimized.len(),
            2,
            "Should remove the redundant Pong step, leaving Initial + Ping delivery"
        );

        // Verify the invariant is still violated on the final state
        let final_state = &minimized.last().unwrap().1;
        assert!(
            !count_is_zero.check(final_state),
            "Invariant should still be violated after minimization"
        );
    }

    #[test]
    fn test_minimize_noop() {
        // All steps are needed: removing any one causes the invariant to hold.
        //
        // BadNode sends Bad on init. Delivering Bad does nothing but the message
        // stays (at-least-once). The initial state already violates "network empty".
        // So the trace [Initial] is already minimal — there's nothing to remove.
        //
        // But let's also test a 2-step trace where both steps are needed.
        // We use CounterNode: invariant is network.len() <= 1.
        // After init: 1 Ping in network (invariant holds: len=1).
        // After delivering Ping: network has Ping+Pong+Ping (len=3, violates).
        // We can't skip the Ping delivery — without it, we're at the initial state
        // which has len=1 (invariant holds).

        let initial = SearchState::new(vec![(
            Address::new("counter"),
            NodeBox::new(CounterNode { count: 0 }),
        )]);

        let succs = initial.successors_with_steps();
        let (ping_step, ping_state) = succs
            .into_iter()
            .find(|(desc, _)| {
                matches!(desc, StepDescription::MessageDelivered { msg_json, .. }
                    if msg_json.contains("Ping"))
            })
            .expect("Should find Ping delivery");

        let trace: Vec<Step> = vec![
            (StepDescription::Initial, initial.clone()),
            (ping_step, ping_state),
        ];

        // Invariant: network has at most 1 message
        let small_network =
            StatePredicate::new("network <= 1", |s: &SearchState| s.network.len() <= 1);

        // Verify: initial state has 1 msg (invariant holds), after Ping it has 3 (violated)
        assert!(small_network.check(&initial));
        assert!(!small_network.check(&trace[1].1));

        let minimized = minimize(trace.clone(), &small_network);

        // Cannot remove the only non-initial step, so trace length stays 2
        assert_eq!(
            minimized.len(),
            2,
            "All steps are needed, minimize should return same length"
        );
    }

    #[test]
    fn test_minimize_empty_trace() {
        // Edge case: empty trace should be returned as-is.
        let invariant = StatePredicate::new("always true", |_: &SearchState| true);
        let minimized = minimize(vec![], &invariant);
        assert!(minimized.is_empty());
    }
}
