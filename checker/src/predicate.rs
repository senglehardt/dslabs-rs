use std::sync::Arc;

/// A named predicate over states of type `S`.
///
/// Predicates are **not** part of the explored state — they do not need to be
/// `Hash` or `Eq`. They are read-only checks passed externally to the search
/// engine and evaluated on each visited state.
///
/// When an invariant fails during model checking, [`StatePredicate::name`] is
/// used in the error output to identify which invariant was violated.
///
/// # Combinators
///
/// Predicates support boolean combinators:
/// - [`and`](StatePredicate::and) — conjunction
/// - [`or`](StatePredicate::or) — disjunction
/// - [`negate`](StatePredicate::negate) — negation
/// - [`implies`](StatePredicate::implies) — logical implication (`!self || other`)
///
/// # Examples
///
/// ```
/// use checker::StatePredicate;
///
/// let positive = StatePredicate::new("positive", |n: &i32| *n > 0);
/// let even = StatePredicate::new("even", |n: &i32| n % 2 == 0);
///
/// let positive_even = positive.and(even);
/// assert!(positive_even.check(&4));
/// assert!(!positive_even.check(&3));
/// assert!(!positive_even.check(&-2));
/// ```
pub struct StatePredicate<S> {
    name: String,
    check: Arc<dyn Fn(&S) -> bool + Send + Sync>,
}

impl<S> StatePredicate<S> {
    /// Create a new named predicate.
    pub fn new(name: impl Into<String>, f: impl Fn(&S) -> bool + Send + Sync + 'static) -> Self {
        StatePredicate {
            name: name.into(),
            check: Arc::new(f),
        }
    }

    /// Evaluate the predicate on a state.
    pub fn check(&self, state: &S) -> bool {
        (self.check)(state)
    }

    /// Returns the predicate's name (for error messages).
    pub fn name(&self) -> &str {
        &self.name
    }

    fn with_name(mut self, name: String) -> Self {
        self.name = name;
        self
    }
}

impl<S: 'static> StatePredicate<S> {
    /// Returns a predicate that is true iff both `self` AND `other` are true.
    pub fn and(self, other: Self) -> Self {
        let name = format!("({} AND {})", self.name, other.name);
        let a = self.check.clone();
        let b = other.check.clone();
        StatePredicate::new(name, move |s| a(s) && b(s))
    }

    /// Returns a predicate that is true iff `self` OR `other` is true.
    pub fn or(self, other: Self) -> Self {
        let name = format!("({} OR {})", self.name, other.name);
        let a = self.check.clone();
        let b = other.check.clone();
        StatePredicate::new(name, move |s| a(s) || b(s))
    }

    /// Returns a predicate that is true iff `self` is false.
    pub fn negate(self) -> Self {
        let name = format!("NOT ({})", self.name);
        let f = self.check.clone();
        StatePredicate::new(name, move |s| !f(s))
    }

    /// Returns a predicate equivalent to `!self || other` (logical implication).
    ///
    /// Truth table:
    /// - `false → anything` = `true`
    /// - `true → true` = `true`
    /// - `true → false` = `false`
    pub fn implies(self, other: Self) -> Self {
        let name = format!("({} IMPLIES {})", self.name, other.name);
        self.negate().or(other).with_name(name)
    }
}

impl<S> Clone for StatePredicate<S> {
    fn clone(&self) -> Self {
        StatePredicate {
            name: self.name.clone(),
            check: self.check.clone(),
        }
    }
}

impl<S> std::fmt::Debug for StatePredicate<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("StatePredicate")
            .field("name", &self.name)
            .finish_non_exhaustive()
    }
}

impl<S> std::fmt::Display for StatePredicate<S> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{}", self.name)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn always_true() -> StatePredicate<()> {
        StatePredicate::new("always true", |_| true)
    }

    fn always_false() -> StatePredicate<()> {
        StatePredicate::new("always false", |_| false)
    }

    #[test]
    fn always_true_check() {
        assert!(always_true().check(&()));
    }

    #[test]
    fn always_false_check() {
        assert!(!always_false().check(&()));
    }

    #[test]
    fn negate_true_is_false() {
        let p = always_true().negate();
        assert!(!p.check(&()));
    }

    #[test]
    fn negate_false_is_true() {
        let p = always_false().negate();
        assert!(p.check(&()));
    }

    #[test]
    fn double_negate() {
        let p = always_true().negate().negate();
        assert!(p.check(&()));
    }

    #[test]
    fn and_both_true() {
        let p = always_true().and(always_true());
        assert!(p.check(&()));
    }

    #[test]
    fn and_one_false() {
        let p1 = always_true().and(always_false());
        assert!(!p1.check(&()));

        let p2 = always_false().and(always_true());
        assert!(!p2.check(&()));
    }

    #[test]
    fn and_both_false() {
        let p = always_false().and(always_false());
        assert!(!p.check(&()));
    }

    #[test]
    fn or_one_true() {
        let p1 = always_true().or(always_false());
        assert!(p1.check(&()));

        let p2 = always_false().or(always_true());
        assert!(p2.check(&()));
    }

    #[test]
    fn or_both_true() {
        let p = always_true().or(always_true());
        assert!(p.check(&()));
    }

    #[test]
    fn or_both_false() {
        let p = always_false().or(always_false());
        assert!(!p.check(&()));
    }

    #[test]
    fn implies_false_implies_anything() {
        // false → true = true
        assert!(always_false().implies(always_true()).check(&()));
        // false → false = true
        assert!(always_false().implies(always_false()).check(&()));
    }

    #[test]
    fn implies_true_requires_consequent() {
        // true → false = false
        assert!(!always_true().implies(always_false()).check(&()));
    }

    #[test]
    fn implies_true_and_true() {
        // true → true = true
        assert!(always_true().implies(always_true()).check(&()));
    }

    #[test]
    fn implies_logic() {
        // Exhaustive check: p.implies(q) == (!p || q)
        for &p_val in &[true, false] {
            for &q_val in &[true, false] {
                let p = StatePredicate::new("p", move |_: &()| p_val);
                let q = StatePredicate::new("q", move |_: &()| q_val);
                let expected = !p_val || q_val;
                assert_eq!(
                    p.implies(q).check(&()),
                    expected,
                    "p={}, q={}: expected {}",
                    p_val,
                    q_val,
                    expected
                );
            }
        }
    }

    #[test]
    fn name_propagation() {
        let p = StatePredicate::new("P", |_: &()| true);
        let q = StatePredicate::new("Q", |_: &()| false);

        assert_eq!(p.name(), "P");

        let neg = StatePredicate::new("P", |_: &()| true).negate();
        assert_eq!(neg.name(), "NOT (P)");

        let and = StatePredicate::new("P", |_: &()| true).and(q.clone());
        assert_eq!(and.name(), "(P AND Q)");

        let or = StatePredicate::new("P", |_: &()| true).or(q.clone());
        assert_eq!(or.name(), "(P OR Q)");

        let imp = StatePredicate::new("P", |_: &()| true).implies(q.clone());
        assert_eq!(imp.name(), "(P IMPLIES Q)");
    }

    #[test]
    fn clone_preserves_behavior() {
        let p = StatePredicate::new("positive", |n: &i32| *n > 0);
        let p2 = p.clone();
        assert!(p.check(&5));
        assert!(p2.check(&5));
        assert!(!p.check(&-1));
        assert!(!p2.check(&-1));
    }

    #[test]
    fn generic_over_custom_state() {
        #[derive(Debug)]
        struct MyState {
            count: usize,
            flag: bool,
        }

        let count_positive = StatePredicate::new("count > 0", |s: &MyState| s.count > 0);
        let flag_set = StatePredicate::new("flag is set", |s: &MyState| s.flag);

        let both = count_positive.and(flag_set);

        let s1 = MyState {
            count: 5,
            flag: true,
        };
        assert!(both.check(&s1));

        let s2 = MyState {
            count: 0,
            flag: true,
        };
        assert!(!both.check(&s2));
    }

    #[test]
    fn display_and_debug() {
        let p = StatePredicate::new("test pred", |_: &()| true);
        assert_eq!(format!("{}", p), "test pred");
        assert!(format!("{:?}", p).contains("test pred"));
    }

    #[test]
    fn complex_combinator_chain() {
        // (a AND b) OR (NOT c)
        let a = StatePredicate::new("a", |n: &i32| *n > 0);
        let b = StatePredicate::new("b", |n: &i32| *n < 10);
        let c = StatePredicate::new("c", |n: &i32| *n % 2 == 0);

        let pred = a.and(b).or(c.negate());

        // n=5: a=true, b=true, c=false → (true AND true) OR NOT(false) = true OR true = true
        assert!(pred.check(&5));

        // n=15: a=true, b=false, c=false → (true AND false) OR NOT(false) = false OR true = true
        let pred2 = StatePredicate::new("a", |n: &i32| *n > 0)
            .and(StatePredicate::new("b", |n: &i32| *n < 10))
            .or(StatePredicate::new("c", |n: &i32| *n % 2 == 0).negate());
        assert!(pred2.check(&15));

        // n=12: a=true, b=false, c=true → (true AND false) OR NOT(true) = false OR false = false
        let pred3 = StatePredicate::new("a", |n: &i32| *n > 0)
            .and(StatePredicate::new("b", |n: &i32| *n < 10))
            .or(StatePredicate::new("c", |n: &i32| *n % 2 == 0).negate());
        assert!(!pred3.check(&12));
    }

    #[test]
    fn send_sync() {
        fn assert_send_sync<T: Send + Sync>() {}
        assert_send_sync::<StatePredicate<()>>();
        assert_send_sync::<StatePredicate<i32>>();
        assert_send_sync::<StatePredicate<String>>();
    }

    #[test]
    fn task_example_negate() {
        // From the task spec: StatePredicate::new("always true", |_| true).negate().check(&state) == false
        let state = ();
        assert!(
            !StatePredicate::new("always true", |_: &()| true)
                .negate()
                .check(&state)
        );
    }
}
