//! Model-checking search engines: BFS and DFS.
//!
//! These functions explore the reachable state space of a distributed system
//! starting from an initial [`SearchState`], checking [`StatePredicate`] invariants
//! at each visited state.

use std::collections::hash_map::DefaultHasher;
use std::collections::{BTreeMap, HashMap, HashSet, VecDeque};
use std::hash::{Hash, Hasher};
use std::time::{Duration, Instant};

use rand::seq::SliceRandom;
use rand::thread_rng;

use framework::Address;

use crate::predicate::StatePredicate;
use crate::search_state::SearchState;

// ---------------------------------------------------------------------------
// StepDescription
// ---------------------------------------------------------------------------

/// What event caused the transition to this state.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum StepDescription {
    /// A message was delivered from `from` to `to`.
    MessageDelivered {
        from: Address,
        to: Address,
        msg_json: String,
    },
    /// A timer fired at `addr`.
    TimerFired { addr: Address, timer_json: String },
    /// Initial state (no preceding event).
    Initial,
}

/// Search-time event delivery policy.
///
/// Mirrors the Java harness controls used by directed searches:
/// - global network on/off
/// - per-link / per-sender / per-receiver message delivery
/// - global/per-node timer delivery
#[derive(Clone, Debug)]
pub struct SearchEventPolicy {
    network_active: bool,
    default_deliver_timers: bool,
    link_active: BTreeMap<(Address, Address), bool>,
    sender_active: BTreeMap<Address, bool>,
    receiver_active: BTreeMap<Address, bool>,
    timers_active: BTreeMap<Address, bool>,
}

impl Default for SearchEventPolicy {
    fn default() -> Self {
        Self {
            network_active: true,
            default_deliver_timers: true,
            link_active: BTreeMap::new(),
            sender_active: BTreeMap::new(),
            receiver_active: BTreeMap::new(),
            timers_active: BTreeMap::new(),
        }
    }
}

impl SearchEventPolicy {
    pub fn new() -> Self {
        Self::default()
    }

    pub fn network_active(&mut self, active: bool) -> &mut Self {
        self.network_active = active;
        self
    }

    pub fn link_active(&mut self, from: Address, to: Address, active: bool) -> &mut Self {
        self.link_active.insert((from, to), active);
        self
    }

    pub fn sender_active(&mut self, from: Address, active: bool) -> &mut Self {
        self.sender_active.insert(from, active);
        self
    }

    pub fn receiver_active(&mut self, to: Address, active: bool) -> &mut Self {
        self.receiver_active.insert(to, active);
        self
    }

    pub fn node_active(&mut self, node: Address, active: bool) -> &mut Self {
        self.sender_active.insert(node.clone(), active);
        self.receiver_active.insert(node, active);
        self
    }

    pub fn deliver_timers(&mut self, active: bool) -> &mut Self {
        self.default_deliver_timers = active;
        self
    }

    pub fn deliver_timers_at(&mut self, node: Address, active: bool) -> &mut Self {
        self.timers_active.insert(node, active);
        self
    }

    pub fn reset_network(&mut self) -> &mut Self {
        self.network_active = true;
        self.link_active.clear();
        self.sender_active.clear();
        self.receiver_active.clear();
        self
    }

    pub fn clear_deliver_timers(&mut self) -> &mut Self {
        self.default_deliver_timers = true;
        self.timers_active.clear();
        self
    }

    pub fn should_deliver_message(&self, from: &Address, to: &Address) -> bool {
        if from == to {
            return true;
        }
        if let Some(active) = self.link_active.get(&(from.clone(), to.clone())) {
            return *active;
        }
        if let Some(active) = self.sender_active.get(from) {
            return *active;
        }
        if let Some(active) = self.receiver_active.get(to) {
            return *active;
        }
        self.network_active
    }

    pub fn should_fire_timer(&self, node: &Address) -> bool {
        self.timers_active
            .get(node)
            .copied()
            .unwrap_or(self.default_deliver_timers)
    }
}

// ---------------------------------------------------------------------------
// SearchResult
// ---------------------------------------------------------------------------

/// The outcome of a model checking run.
#[derive(Clone, Debug)]
pub enum SearchResult {
    /// Search exhausted the entire reachable state space without finding a violation.
    Exhausted { states_explored: usize },
    /// An invariant violation was found.
    InvariantViolation {
        /// The predicate name that was violated.
        violated_invariant: String,
        /// Path from the initial state to the violating state.
        trace: Vec<(StepDescription, SearchState)>,
    },
}

// ---------------------------------------------------------------------------
// SearchState extension: successors_with_steps()
// ---------------------------------------------------------------------------

impl SearchState {
    /// Like [`successors()`](SearchState::successors), but also returns a
    /// [`StepDescription`] for each successor describing what event caused
    /// the transition.
    pub fn successors_with_steps(&self) -> Vec<(StepDescription, SearchState)> {
        self.successors_with_steps_with_policy(None)
    }

    pub fn successors_with_steps_with_policy(
        &self,
        policy: Option<&SearchEventPolicy>,
    ) -> Vec<(StepDescription, SearchState)> {
        use crate::search_state::AnyOut;

        let mut succs = Vec::new();

        // 1. Deliver each message in the network
        for env_wrapper in &self.network {
            let env = &env_wrapper.0;
            if let Some(pol) = policy {
                if !pol.should_deliver_message(&env.from, &env.to) {
                    continue;
                }
            }
            if self.nodes.contains_key(&env.to) {
                let mut next_state = self.clone();
                let target_node = next_state.nodes.get_mut(&env.to).unwrap();
                let mut out = AnyOut::new();

                target_node
                    .0
                    .handle_msg(&env.msg_json, env.from.clone(), &env.to, &mut out);

                // Add outputs to next state
                for msg in out.messages {
                    next_state
                        .network
                        .insert(crate::search_state::SearchEnvelope(msg));
                }
                // DO NOT remove the delivered message (at-least-once semantics)

                if !out.timers.is_empty() {
                    let node_timers = next_state.timers.entry(env.to.clone()).or_default();
                    for timer in out.timers {
                        node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                    }
                }

                SearchState::drain_locals_to_quiescence(
                    &mut next_state.nodes,
                    &mut next_state.network,
                    &mut next_state.timers,
                    out.local_messages,
                );

                let step = StepDescription::MessageDelivered {
                    from: env.from.clone(),
                    to: env.to.clone(),
                    msg_json: env.msg_json.clone(),
                };
                succs.push((step, next_state));
            }
        }

        // 2. Fire each timer
        for (addr, node_timers) in &self.timers {
            if let Some(pol) = policy {
                if !pol.should_fire_timer(addr) {
                    continue;
                }
            }
            for timer_entry in node_timers.fireable() {
                if self.nodes.contains_key(addr) {
                    let mut next_state = self.clone();
                    let target_node = next_state.nodes.get_mut(addr).unwrap();
                    let mut out = AnyOut::new();

                    target_node
                        .0
                        .on_timer(&timer_entry.timer_json, addr, &mut out);

                    // Remove the fired timer from next state
                    if let Some(timers_queue) = next_state.timers.get_mut(addr) {
                        timers_queue.remove(timer_entry);
                        if timers_queue.is_empty() {
                            next_state.timers.remove(addr);
                        }
                    }

                    // Add outputs
                    for msg in out.messages {
                        next_state
                            .network
                            .insert(crate::search_state::SearchEnvelope(msg));
                    }
                    if !out.timers.is_empty() {
                        let node_timers = next_state.timers.entry(addr.clone()).or_default();
                        for timer in out.timers {
                            node_timers.add(timer.timer_json, timer.min_ms, timer.max_ms);
                        }
                    }

                    SearchState::drain_locals_to_quiescence(
                        &mut next_state.nodes,
                        &mut next_state.network,
                        &mut next_state.timers,
                        out.local_messages,
                    );

                    let step = StepDescription::TimerFired {
                        addr: addr.clone(),
                        timer_json: timer_entry.timer_json.clone(),
                    };
                    succs.push((step, next_state));
                }
            }
        }

        succs
    }
}

// ---------------------------------------------------------------------------
// hash_state helper
// ---------------------------------------------------------------------------

fn hash_state(state: &SearchState) -> u64 {
    let mut hasher = DefaultHasher::new();
    state.hash(&mut hasher);
    hasher.finish()
}

// ---------------------------------------------------------------------------
// BFS
// ---------------------------------------------------------------------------

/// Breadth-first search model checker.
///
/// Explores the reachable state space of `initial`, checking all `invariants`
/// at every visited state. Uses a `VecDeque` frontier and `HashSet<u64>` for
/// visited-state deduplication (by hash).
///
/// # Arguments
/// * `initial` — the starting state (after `init()` has been called on all nodes)
/// * `invariants` — predicates that must hold at every reachable state
/// * `max_depth` — optional bound on the trace length (number of steps from initial)
/// * `max_time` — optional wall-clock time limit (like Java's `maxTimeSecs`)
///
/// # Returns
/// * `SearchResult::Exhausted` if the entire reachable space was explored without violations
///   (or the time limit was reached)
/// * `SearchResult::InvariantViolation` with a trace from the initial state to the violation
pub fn bfs(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
) -> SearchResult {
    bfs_with_policy(initial, invariants, prune, max_depth, max_time, None)
}

pub fn bfs_with_policy(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
    event_policy: Option<&SearchEventPolicy>,
) -> SearchResult {
    let deadline = max_time.map(|d| Instant::now() + d);
    let initial_for_replay = initial.clone();
    let mut visited: HashSet<u64> = HashSet::new();

    // Parent map stores only lineage metadata, not full SearchState payloads.
    let mut parents: HashMap<u64, (u64, StepDescription)> = HashMap::new();

    // BFS frontier keeps states that still need expansion.
    let mut frontier: VecDeque<(SearchState, u64, usize)> = VecDeque::new();

    // Check initial state against invariants
    for inv in invariants {
        if !inv.check(&initial) {
            return SearchResult::InvariantViolation {
                violated_invariant: inv.name().to_string(),
                trace: vec![(StepDescription::Initial, initial)],
            };
        }
    }

    let h = hash_state(&initial);
    visited.insert(h);
    parents.insert(h, (h, StepDescription::Initial));
    frontier.push_back((initial, h, 0));

    let mut states_explored: usize = 1;

    while let Some((state, state_hash, depth)) = frontier.pop_front() {
        // Check wall-clock time limit.
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return SearchResult::Exhausted { states_explored };
            }
        }

        // depth = number of steps taken from initial = trace.len() - 1
        // (trace includes the initial state as element 0)
        if let Some(max) = max_depth
            && depth >= max
        {
            continue;
        }

        // Prune: do not expand successors of pruned states.
        if prune.iter().any(|p| p.check(&state)) {
            continue;
        }

        let successors = state.successors_with_steps_with_policy(event_policy);

        for (step, next_state) in successors {
            // Check wall-clock time limit inside the successor loop as well,
            // because a single state can have thousands of successors when the
            // network contains many pending messages/timers.
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return SearchResult::Exhausted { states_explored };
                }
            }

            // Check invariants on successor
            for inv in invariants {
                if !inv.check(&next_state) {
                    let mut steps = reconstruct_steps(&parents, state_hash);
                    steps.push(step.clone());
                    let new_trace = replay_trace(&initial_for_replay, &steps)
                        .expect("BFS replay failed while reconstructing violation trace");
                    return SearchResult::InvariantViolation {
                        violated_invariant: inv.name().to_string(),
                        trace: new_trace,
                    };
                }
            }

            let h = hash_state(&next_state);
            if visited.insert(h) {
                states_explored += 1;
                parents.insert(h, (state_hash, step));
                frontier.push_back((next_state, h, depth + 1));
            }
        }
    }

    SearchResult::Exhausted { states_explored }
}

// ---------------------------------------------------------------------------
// DFS
// ---------------------------------------------------------------------------

/// Depth-first search model checker.
///
/// Same semantics as [`bfs`] but uses a stack (LIFO) frontier, which tends to
/// find deep violations faster at the cost of not guaranteeing shortest traces.
///
/// # Memory optimization
///
/// Unlike BFS (which stores full traces per frontier entry), DFS uses a
/// parent-pointer map to reconstruct traces on demand. Each visited state
/// records only its parent's hash and the step that led to it. This reduces
/// per-stack-entry memory from O(depth) to O(1), enabling much deeper
/// exploration without OOM — matching the Java framework's approach where
/// `SearchState.previous` links form an implicit trace.
pub fn dfs(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
) -> SearchResult {
    dfs_with_policy(initial, invariants, prune, max_depth, max_time, None)
}

pub fn dfs_with_policy(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
    event_policy: Option<&SearchEventPolicy>,
) -> SearchResult {
    let deadline = max_time.map(|d| Instant::now() + d);
    let initial_for_replay = initial.clone();

    // Parent map stores only lineage metadata, not full SearchState payloads.
    let mut parents: HashMap<u64, (u64, StepDescription)> = HashMap::new();

    // DFS stack keeps only states that still need expansion.
    let mut stack: Vec<(SearchState, u64, usize)> = Vec::new();

    // Check initial state against invariants
    for inv in invariants {
        if !inv.check(&initial) {
            return SearchResult::InvariantViolation {
                violated_invariant: inv.name().to_string(),
                trace: vec![(StepDescription::Initial, initial)],
            };
        }
    }

    let h = hash_state(&initial);
    // Sentinel: initial state is its own parent (depth 0).
    parents.insert(h, (h, StepDescription::Initial));
    stack.push((initial, h, 0));

    let mut states_explored: usize = 1;

    while let Some((state, state_hash, depth)) = stack.pop() {
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return SearchResult::Exhausted { states_explored };
            }
        }

        if let Some(max) = max_depth {
            if depth >= max {
                continue;
            }
        }

        // Prune: do not expand successors of pruned states.
        if prune.iter().any(|p| p.check(&state)) {
            continue;
        }

        let successors = state.successors_with_steps_with_policy(event_policy);

        for (step, next_state) in successors {
            // Check wall-clock time limit inside the successor loop as well,
            // because a single state can have thousands of successors when the
            // network contains many pending messages/timers.
            if let Some(dl) = deadline {
                if Instant::now() >= dl {
                    return SearchResult::Exhausted { states_explored };
                }
            }

            // Check invariants on successor
            for inv in invariants {
                if !inv.check(&next_state) {
                    // Reconstruct trace from parent pointers, then append the
                    // violating state.
                    let mut steps = reconstruct_steps(&parents, state_hash);
                    steps.push(step.clone());
                    let trace = replay_trace(&initial_for_replay, &steps)
                        .expect("DFS replay failed while reconstructing violation trace");
                    return SearchResult::InvariantViolation {
                        violated_invariant: inv.name().to_string(),
                        trace,
                    };
                }
            }

            let next_h = hash_state(&next_state);
            if !parents.contains_key(&next_h) {
                states_explored += 1;
                parents.insert(next_h, (state_hash, step));
                stack.push((next_state, next_h, depth + 1));
            }
        }
    }

    SearchResult::Exhausted { states_explored }
}

/// Reconstruct a trace from the initial state to the state identified by
/// `target_hash` by walking the parent-pointer map backward.
fn reconstruct_steps(
    parents: &HashMap<u64, (u64, StepDescription)>,
    target_hash: u64,
) -> Vec<StepDescription> {
    let mut chain: Vec<StepDescription> = Vec::new();
    let mut current = target_hash;
    loop {
        let (parent_hash, step) = parents
            .get(&current)
            .expect("reconstruct_steps: hash not found in parent map");
        chain.push(step.clone());
        if *parent_hash == current {
            // Reached the initial state (self-referential sentinel).
            break;
        }
        current = *parent_hash;
    }
    chain.reverse();
    chain
}

fn replay_trace(initial: &SearchState, steps: &[StepDescription]) -> Option<Vec<(StepDescription, SearchState)>> {
    let mut trace: Vec<(StepDescription, SearchState)> = Vec::with_capacity(steps.len());
    let mut current = initial.clone();

    for (idx, step_desc) in steps.iter().enumerate() {
        if idx == 0 {
            if *step_desc != StepDescription::Initial {
                return None;
            }
            trace.push((StepDescription::Initial, current.clone()));
            continue;
        }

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

// ---------------------------------------------------------------------------
// Random DFS (probe-based)
// ---------------------------------------------------------------------------

/// Random depth-first search model checker.
///
/// Matches the Java framework's `RandomDFS` strategy: runs independent random
/// probes from the initial state. Each probe starts at the root, shuffles the
/// available successor events, picks the first non-pruned successor, and
/// continues to `max_depth`. If no valid successor exists the probe ends.
/// Probes repeat until `max_time` expires.
///
/// Unlike systematic [`dfs`], this function:
/// - Uses **no visited set** — each probe is independent.
/// - Uses **O(depth)** memory per probe — only the current path is stored.
/// - Provides **diverse coverage** — random sampling across the state space.
///
/// `max_time` is effectively required (without it, the search would run
/// forever since there is no visited set to exhaust). If `max_time` is `None`,
/// a single probe is executed.
pub fn random_dfs(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
) -> SearchResult {
    random_dfs_with_policy(initial, invariants, prune, max_depth, max_time, None)
}

pub fn random_dfs_with_policy(
    initial: SearchState,
    invariants: &[StatePredicate<SearchState>],
    prune: &[StatePredicate<SearchState>],
    max_depth: Option<usize>,
    max_time: Option<Duration>,
    event_policy: Option<&SearchEventPolicy>,
) -> SearchResult {
    let deadline = max_time.map(|d| Instant::now() + d);
    let mut rng = thread_rng();
    let mut states_explored: usize = 0;

    // Check initial state against invariants
    for inv in invariants {
        if !inv.check(&initial) {
            return SearchResult::InvariantViolation {
                violated_invariant: inv.name().to_string(),
                trace: vec![(StepDescription::Initial, initial)],
            };
        }
    }

    loop {
        // Check time limit before starting a new probe.
        if let Some(dl) = deadline {
            if Instant::now() >= dl {
                return SearchResult::Exhausted { states_explored };
            }
        }

        // --- Run one probe from root to leaf ---
        // The trace stores the path taken so far (for violation reporting).
        let mut trace: Vec<(StepDescription, SearchState)> =
            vec![(StepDescription::Initial, initial.clone())];
        states_explored += 1;

        let mut current = initial.clone();
        let mut depth: usize = 0;

        loop {
            // Depth limit reached — end this probe.
            if let Some(max) = max_depth {
                if depth >= max {
                    break;
                }
            }

            // Prune: do not expand successors of pruned states.
            if prune.iter().any(|p| p.check(&current)) {
                break;
            }

            // Generate and shuffle successors.
            let mut successors = current.successors_with_steps_with_policy(event_policy);
            successors.shuffle(&mut rng);

            let mut advanced = false;
            for (step, next_state) in successors {
                // Check time limit inside the successor loop.
                if let Some(dl) = deadline {
                    if Instant::now() >= dl {
                        return SearchResult::Exhausted { states_explored };
                    }
                }

                states_explored += 1;

                // Check invariants on successor.
                for inv in invariants {
                    if !inv.check(&next_state) {
                        trace.push((step.clone(), next_state.clone()));
                        return SearchResult::InvariantViolation {
                            violated_invariant: inv.name().to_string(),
                            trace,
                        };
                    }
                }

                // Check if this successor is pruned — if so, skip it and
                // try the next shuffled successor (matches Java behavior
                // where PRUNED means "continue" to the next event).
                if prune.iter().any(|p| p.check(&next_state)) {
                    continue;
                }

                // Take this successor and continue the probe.
                trace.push((step, next_state.clone()));
                current = next_state;
                depth += 1;
                advanced = true;
                break;
            }

            if !advanced {
                // No non-pruned successor found — probe ends.
                break;
            }
        }

        // If no time limit was set, run only a single probe.
        if deadline.is_none() {
            return SearchResult::Exhausted { states_explored };
        }
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;
    use crate::search_state::NodeBox;
    use framework::{Message, Node, Out, Timer};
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
    fn test_bfs_exhausts_simple_system() {
        // An inert node does nothing; BFS should exhaust with 1 state explored.
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let result = bfs(initial, &[], &[], None, None);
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
    fn test_bfs_catches_invariant_violation() {
        // BadNode sends a "bad" message on init. Invariant: network must be empty.
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);

        let network_empty =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());

        let result = bfs(initial, &[network_empty], &[], None, None);
        match result {
            SearchResult::InvariantViolation {
                violated_invariant,
                trace,
            } => {
                assert_eq!(violated_invariant, "network is empty");
                // Violation at the initial state (init sends a message)
                assert_eq!(trace.len(), 1);
                assert_eq!(trace[0].0, StepDescription::Initial);
            }
            SearchResult::Exhausted { .. } => {
                panic!("Expected InvariantViolation, got Exhausted");
            }
        }
    }

    #[test]
    fn test_bfs_at_least_once_semantics() {
        // A message sent in init stays in network across successors.
        // BadNode sends "Bad" on init. Deliver that message to "bad" node.
        // The message should remain in network after delivery.
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);

        // The initial state has 1 message in network
        assert_eq!(initial.network.len(), 1);

        // All successors should still contain that message (at-least-once)
        let succs = initial.successors_with_steps();
        for (_step, next) in &succs {
            assert!(
                next.network.len() >= 1,
                "Message should remain in network after delivery (at-least-once semantics)"
            );
        }
    }

    #[test]
    fn test_dfs_depth_limit() {
        // DFS with max_depth=0 explores only the initial state.
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);

        let result = dfs(initial, &[], &[], Some(0), None);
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
    fn test_dfs_exhausts_simple_system() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let result = dfs(initial, &[], &[], None, None);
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
    fn test_dfs_catches_invariant_violation() {
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);

        let network_empty =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());

        let result = dfs(initial, &[network_empty], &[], None, None);
        match result {
            SearchResult::InvariantViolation {
                violated_invariant, ..
            } => {
                assert_eq!(violated_invariant, "network is empty");
            }
            SearchResult::Exhausted { .. } => {
                panic!("Expected InvariantViolation, got Exhausted");
            }
        }
    }

    #[test]
    fn test_bfs_depth_limit_prevents_expansion() {
        // BadNode sends a message on init. With max_depth=0, BFS should not
        // expand successors. If there's no invariant checking, it exhausts.
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);

        // No invariants — just check depth limiting works
        let result = bfs(initial, &[], &[], Some(0), None);
        match result {
            SearchResult::Exhausted { states_explored } => {
                // Only the initial state is "explored" (counted), successors are not expanded
                assert_eq!(states_explored, 1);
            }
            SearchResult::InvariantViolation { .. } => {
                panic!("Expected Exhausted with depth limit");
            }
        }
    }

    #[test]
    fn test_step_description_variants() {
        let step_msg = StepDescription::MessageDelivered {
            from: Address::new("a"),
            to: Address::new("b"),
            msg_json: "\"hello\"".to_string(),
        };
        let step_timer = StepDescription::TimerFired {
            addr: Address::new("a"),
            timer_json: "\"tick\"".to_string(),
        };
        let step_init = StepDescription::Initial;

        // Just verify Debug/Clone/Eq work
        assert_eq!(step_init.clone(), StepDescription::Initial);
        assert_ne!(step_msg, step_timer);
        assert_ne!(step_msg, step_init);
        let _ = format!("{:?}", step_msg);
        let _ = format!("{:?}", step_timer);
    }

    #[test]
    fn test_random_dfs_exhausts_simple_system() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let result = random_dfs(initial, &[], &[], None, None);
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
    fn test_random_dfs_catches_invariant_violation() {
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);
        let network_empty =
            StatePredicate::new("network is empty", |s: &SearchState| s.network.is_empty());

        let result = random_dfs(initial, &[network_empty], &[], None, None);
        match result {
            SearchResult::InvariantViolation {
                violated_invariant, ..
            } => {
                assert_eq!(violated_invariant, "network is empty");
            }
            SearchResult::Exhausted { .. } => {
                panic!("Expected InvariantViolation, got Exhausted");
            }
        }
    }

    #[test]
    fn test_random_dfs_depth_limit() {
        let initial = SearchState::new(vec![(Address::new("n1"), NodeBox::new(InertNode))]);
        let result = random_dfs(initial, &[], &[], Some(0), None);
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
    fn test_random_dfs_time_bounded() {
        // BadNode sends a message on init, which creates an infinite successor
        // chain (deliver → state with message → deliver again → ...).
        // Without a time limit, random_dfs with no max_depth would run one
        // infinite probe. With a time limit, it should terminate.
        let initial = SearchState::new(vec![(Address::new("bad"), NodeBox::new(BadNode))]);
        let result = random_dfs(initial, &[], &[], None, Some(Duration::from_millis(100)));
        match result {
            SearchResult::Exhausted { states_explored } => {
                assert!(states_explored > 1, "Should have explored multiple states");
            }
            SearchResult::InvariantViolation { .. } => {
                panic!("Expected Exhausted (time-bounded), got InvariantViolation");
            }
        }
    }
}
