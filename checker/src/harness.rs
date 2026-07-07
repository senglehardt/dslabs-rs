//! High-level test harness helpers for lab test suites.
//!
//! Provides [`SearchConfig`] and [`run_search`] as a convenient entry point for
//! model-checking tests, plus the [`assert_no_violation!`] macro that panics
//! with a human-readable trace on invariant violations.

use crate::predicate::StatePredicate;
use crate::search::{
    SearchEventPolicy, SearchResult, StepDescription, bfs_with_policy, dfs_with_policy,
    random_dfs_with_policy,
};
use crate::search_state::SearchState;
use std::collections::hash_map::DefaultHasher;
use std::collections::{HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

/// Strategy for model-checking search.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum SearchStrategy {
    /// Breadth-first search — exhaustive, shortest traces.
    Bfs,
    /// Deterministic depth-first search with visited-set deduplication.
    Dfs,
    /// Random probe-based DFS matching Java's `RandomDFS` — no visited set,
    /// random successor selection, time-bounded. Best for "random search" tests
    /// with large state spaces.
    RandomDfs,
}

/// Configuration for a model-checking search run.
pub struct SearchConfig {
    /// The initial state to explore from.
    pub initial: SearchState,
    /// Invariants that must hold at every reachable state.
    pub invariants: Vec<StatePredicate<SearchState>>,
    /// Optional bound on trace length (number of steps from initial).
    pub max_depth: Option<usize>,
    /// Search strategy to use.
    pub strategy: SearchStrategy,
    /// Prune predicates: when any of these holds on a state, that state's
    /// successors are not explored (but the state itself is still checked
    /// against invariants and counted). This lets you bound an otherwise-
    /// infinite state space — e.g., stop exploring once a workload is done.
    pub prune: Vec<StatePredicate<SearchState>>,
    /// Optional wall-clock time limit for the search (like Java's `maxTimeSecs`).
    /// When the deadline is reached, the search returns `Exhausted` with
    /// however many states were explored so far.
    pub max_time: Option<Duration>,
    /// Optional event delivery policy for directed search.
    pub event_policy: Option<SearchEventPolicy>,
}

/// Run a model-checking search with the given configuration.
pub fn run_search(config: SearchConfig) -> SearchResult {
    match config.strategy {
        SearchStrategy::Bfs => bfs_with_policy(
            config.initial,
            &config.invariants,
            &config.prune,
            config.max_depth,
            config.max_time,
            config.event_policy.as_ref(),
        ),
        SearchStrategy::Dfs => dfs_with_policy(
            config.initial,
            &config.invariants,
            &config.prune,
            config.max_depth,
            config.max_time,
            config.event_policy.as_ref(),
        ),
        SearchStrategy::RandomDfs => random_dfs_with_policy(
            config.initial,
            &config.invariants,
            &config.prune,
            config.max_depth,
            config.max_time,
            config.event_policy.as_ref(),
        ),
    }
}

/// BFS to find a state satisfying `goal`, optionally filtering which steps to
/// explore. Returns the first goal state found, or `None` if the search
/// exhausts within `max_depth` or `max_time`.
///
/// `step_filter`, when provided, restricts which successor transitions are
/// explored — only steps where `step_filter(step) == true` are taken. This is
/// used to constrain BFS to e.g. only ViewServer activity during warm-up.
pub fn find_goal_state(
    initial: SearchState,
    goal: impl Fn(&SearchState) -> bool,
    step_filter: Option<&dyn Fn(&StepDescription) -> bool>,
    max_depth: usize,
    max_time: Option<Duration>,
) -> Option<SearchState> {
    let deadline = max_time.map(|d| Instant::now() + d);

    if goal(&initial) {
        return Some(initial);
    }

    let mut visited: HashSet<u64> = HashSet::new();
    let mut frontier: VecDeque<(SearchState, usize)> = VecDeque::new();

    let h = {
        let mut hasher = DefaultHasher::new();
        initial.hash(&mut hasher);
        hasher.finish()
    };
    visited.insert(h);
    frontier.push_back((initial, 0));

    while let Some((state, depth)) = frontier.pop_front() {
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return None;
            }
        }

        if depth >= max_depth {
            continue;
        }

        for (step, next_state) in state.successors_with_steps() {
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return None;
                }
            }

            if let Some(filter) = &step_filter {
                if !filter(&step) {
                    continue;
                }
            }

            let h = {
                let mut hasher = DefaultHasher::new();
                next_state.hash(&mut hasher);
                hasher.finish()
            };
            if !visited.insert(h) {
                continue;
            }

            if goal(&next_state) {
                return Some(next_state);
            }
            frontier.push_back((next_state, depth + 1));
        }
    }

    None
}

/// Assert that a [`SearchResult`] contains no invariant violation.
///
/// If the result is [`SearchResult::Exhausted`], this does nothing.
/// If the result is [`SearchResult::InvariantViolation`], this panics with a
/// human-readable message including the violated invariant name and the trace.
///
/// # Examples
///
/// ```no_run
/// use checker::{assert_no_violation, run_search, SearchConfig};
///
/// // let result = run_search(config);
/// // assert_no_violation!(result);
/// ```
#[macro_export]
macro_rules! assert_no_violation {
    ($result:expr) => {
        match $result {
            $crate::search::SearchResult::Exhausted { .. } => {}
            $crate::search::SearchResult::InvariantViolation {
                violated_invariant,
                trace,
            } => {
                let mut msg = format!(
                    "Invariant violated: {}\nTrace ({} steps):\n",
                    violated_invariant,
                    trace.len()
                );
                for (i, (step, _state)) in trace.iter().enumerate() {
                    msg.push_str(&format!("  Step {}: {:?}\n", i, step));
                }
                panic!("{}", msg);
            }
        }
    };
}

/// Assert that a [`SearchResult`] is [`SearchResult::Exhausted`].
///
/// Panics if the search hit a depth limit (returned `Exhausted` is fine) but
/// panics with a trace if an invariant was violated. More importantly, use this
/// after pruning done states to verify the state space is truly finite — a
/// runaway timer loop (e.g. unconditional `set_timer` with no result guard) will
/// cause BFS to never exhaust, and this assertion will not be reached (the test
/// will time out or require `max_depth`).
///
/// # Examples
///
/// ```no_run
/// use checker::{assert_space_exhausted, run_search, SearchConfig};
///
/// // let result = run_search(config);
/// // assert_space_exhausted!(result);
/// ```
#[macro_export]
macro_rules! assert_space_exhausted {
    ($result:expr) => {
        match $result {
            $crate::search::SearchResult::Exhausted { .. } => {}
            $crate::search::SearchResult::InvariantViolation {
                violated_invariant,
                trace,
            } => {
                let mut msg = format!(
                    "Expected state space to be exhausted, but found invariant violation: {}\nTrace ({} steps):\n",
                    violated_invariant,
                    trace.len()
                );
                for (i, (step, _state)) in trace.iter().enumerate() {
                    msg.push_str(&format!("  Step {}: {:?}\n", i, step));
                }
                panic!("{}", msg);
            }
        }
    };
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search_state::NodeBox;
    use framework::{Address, Message, Node, Out, Timer};
    use serde::{Deserialize, Serialize};

    // -- Inert node: does nothing on any event ---------------------------------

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

    // -- Bad node: always sends a message on init ------------------------------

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

    // -- Tests -----------------------------------------------------------------

    #[test]
    fn test_run_search_exhausted() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let config = SearchConfig {
            initial,
            invariants: vec![],
            max_depth: None,
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: None,
            event_policy: None,
        };
        let result = run_search(config);
        match result {
            SearchResult::Exhausted { states_explored } => {
                assert_eq!(states_explored, 1);
            }
            SearchResult::InvariantViolation { .. } => {
                panic!("Expected Exhausted, got InvariantViolation");
            }
        }
    }

    #[test]
    fn test_run_search_violation() {
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);
        let network_empty =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());
        let config = SearchConfig {
            initial,
            invariants: vec![network_empty],
            max_depth: None,
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: None,
            event_policy: None,
        };
        let result = run_search(config);
        match result {
            SearchResult::InvariantViolation {
                violated_invariant,
                trace,
            } => {
                assert_eq!(violated_invariant, "network is empty");
                assert_eq!(trace.len(), 1);
            }
            SearchResult::Exhausted { .. } => {
                panic!("Expected InvariantViolation, got Exhausted");
            }
        }
    }

    #[test]
    fn test_run_search_dfs_exhausted() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let config = SearchConfig {
            initial,
            invariants: vec![],
            max_depth: None,
            strategy: SearchStrategy::Dfs,
            prune: vec![],
            max_time: None,
            event_policy: None,
        };
        let result = run_search(config);
        match result {
            SearchResult::Exhausted { states_explored } => {
                assert_eq!(states_explored, 1);
            }
            SearchResult::InvariantViolation { .. } => {
                panic!("Expected Exhausted, got InvariantViolation");
            }
        }
    }

    #[test]
    fn test_assert_no_violation_passes() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let config = SearchConfig {
            initial,
            invariants: vec![],
            max_depth: None,
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: None,
            event_policy: None,
        };
        let result = run_search(config);
        // Should not panic
        assert_no_violation!(result);
    }

    #[test]
    #[should_panic(expected = "Invariant violated: network is empty")]
    fn test_assert_no_violation_panics() {
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);
        let network_empty =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());
        let config = SearchConfig {
            initial,
            invariants: vec![network_empty],
            max_depth: None,
            strategy: SearchStrategy::Bfs,
            prune: vec![],
            max_time: None,
            event_policy: None,
        };
        let result = run_search(config);
        assert_no_violation!(result);
    }
}
