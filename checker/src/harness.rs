//! High-level test harness helpers for lab test suites.
//!
//! Provides [`SearchConfig`] and [`run_search`] as a convenient entry point for
//! model-checking tests, plus the [`assert_no_violation!`] macro that panics
//! with a human-readable trace on invariant violations.

use crate::predicate::StatePredicate;
use crate::search::{bfs, dfs, SearchResult};
use crate::search_state::SearchState;

/// Configuration for a model-checking search run.
pub struct SearchConfig {
    /// The initial state to explore from.
    pub initial: SearchState,
    /// Invariants that must hold at every reachable state.
    pub invariants: Vec<StatePredicate<SearchState>>,
    /// Optional bound on trace length (number of steps from initial).
    pub max_depth: Option<usize>,
    /// If `true`, use DFS; otherwise use BFS.
    pub use_dfs: bool,
}

/// Run a model-checking search with the given configuration.
pub fn run_search(config: SearchConfig) -> SearchResult {
    if config.use_dfs {
        dfs(config.initial, &config.invariants, config.max_depth)
    } else {
        bfs(config.initial, &config.invariants, config.max_depth)
    }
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
            use_dfs: false,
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
            use_dfs: false,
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
            use_dfs: true,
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
            use_dfs: false,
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
            use_dfs: false,
        };
        let result = run_search(config);
        assert_no_violation!(result);
    }
}
