// ---------------------------------------------------------------------------
// TimerQueue — causal partial-order semantics
// ---------------------------------------------------------------------------
//
// Timers are stored in insertion order (a Vec). A timer T is "fireable" if no
// earlier-registered timer T' satisfies `T.min_ms >= T'.max_ms`.
//
// The algorithm mirrors the Java reference: maintain a running `min_max_time`
// tracking the minimum `max_ms` seen so far among fireable timers. A later
// timer whose `min_ms >= min_max_time` is blocked (it cannot fire until an
// earlier timer has expired).

/// A timer entry stored in the queue.
#[derive(Clone, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct TimerEntry {
    pub min_ms: u64,
    pub max_ms: u64,
    pub timer_json: String,
}

/// Per-node timer queue with causal partial-order semantics.
///
/// Timers are stored in insertion order (a `Vec`). A timer T is "fireable" if
/// no earlier-registered timer T' satisfies `T.min_ms >= T'.max_ms`.
#[derive(Clone, Debug, PartialEq, Eq, Hash, Default)]
pub struct TimerQueue {
    timers: Vec<TimerEntry>,
}

impl TimerQueue {
    pub fn new() -> Self {
        Self::default()
    }

    /// Add a timer at the back of the queue.
    pub fn add(&mut self, timer_json: String, min_ms: u64, max_ms: u64) {
        self.timers.push(TimerEntry {
            min_ms,
            max_ms,
            timer_json,
        });
    }

    /// Returns all currently fireable timers (those not causally blocked).
    ///
    /// Algorithm (mirrors Java):
    /// - Maintain a running `min_max_time: Option<u64>` (initially `None`)
    /// - Iterate timers in insertion order:
    ///   - If `min_max_time.is_some() && timer.min_ms >= min_max_time` → blocked
    ///   - Otherwise: fireable → update `min_max_time = min(min_max_time, timer.max_ms)`
    pub fn fireable(&self) -> Vec<&TimerEntry> {
        let mut min_max_time: Option<u64> = None;
        let mut result = Vec::new();

        for timer in &self.timers {
            if let Some(mmt) = min_max_time {
                if timer.min_ms >= mmt {
                    // Blocked by an earlier timer
                    continue;
                }
            }
            // This timer is fireable
            result.push(timer);
            min_max_time = Some(match min_max_time {
                Some(mmt) => mmt.min(timer.max_ms),
                None => timer.max_ms,
            });
        }

        result
    }

    /// Check if a specific timer entry is fireable.
    pub fn is_fireable(&self, entry: &TimerEntry) -> bool {
        self.fireable().contains(&entry)
    }

    /// Remove a timer entry (first match by equality).
    pub fn remove(&mut self, entry: &TimerEntry) {
        if let Some(pos) = self.timers.iter().position(|t| t == entry) {
            self.timers.remove(pos);
        }
    }

    /// Number of timers in the queue.
    pub fn len(&self) -> usize {
        self.timers.len()
    }

    pub fn is_empty(&self) -> bool {
        self.timers.is_empty()
    }

    /// Iterator over ALL timers (not just fireable ones).
    pub fn iter(&self) -> impl Iterator<Item = &TimerEntry> {
        self.timers.iter()
    }
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

#[cfg(test)]
mod tests {
    use super::*;

    fn entry(min: u64, max: u64, name: &str) -> TimerEntry {
        TimerEntry {
            min_ms: min,
            max_ms: max,
            timer_json: name.to_string(),
        }
    }

    #[test]
    fn test_single_timer_always_fireable() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 1);
        assert_eq!(fireable[0].timer_json, "t1");
    }

    #[test]
    fn test_causal_order_blocks_t2() {
        // T1(min=0, max=100), T2(min=100, max=200)
        // T2.min_ms(100) >= T1.max_ms(100) → blocked
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 100, 200);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 1);
        assert_eq!(fireable[0].timer_json, "t1");
    }

    #[test]
    fn test_causal_order_unblocks_after_remove() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 100, 200);

        // Before removal: only t1 fireable
        assert_eq!(q.fireable().len(), 1);

        // Remove t1
        let t1 = entry(0, 100, "t1");
        q.remove(&t1);

        // Now t2 is the only timer and is fireable
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 1);
        assert_eq!(fireable[0].timer_json, "t2");
    }

    #[test]
    fn test_boundary_blocked_when_min_eq_max() {
        // T1(min=0, max=50), T2(min=50, max=200)
        // T2.min_ms(50) >= T1.max_ms(50) → blocked
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 50);
        q.add("t2".into(), 50, 200);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 1);
        assert_eq!(fireable[0].timer_json, "t1");
    }

    #[test]
    fn test_boundary_not_blocked_when_min_lt_max() {
        // T1(min=0, max=50), T2(min=49, max=200)
        // T2.min_ms(49) < T1.max_ms(50) → NOT blocked
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 50);
        q.add("t2".into(), 49, 200);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 2);
    }

    #[test]
    fn test_multiple_timers_no_conflict() {
        // T1(min=0, max=50), T2(min=30, max=80)
        // T2.min_ms(30) < T1.max_ms(50) → both fireable
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 50);
        q.add("t2".into(), 30, 80);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 2);
        assert_eq!(fireable[0].timer_json, "t1");
        assert_eq!(fireable[1].timer_json, "t2");
    }

    #[test]
    fn test_remove_decreases_len() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 100, 200);
        assert_eq!(q.len(), 2);

        let t1 = entry(0, 100, "t1");
        q.remove(&t1);
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn test_empty_fireable() {
        let q = TimerQueue::new();
        assert!(q.fireable().is_empty());
        assert!(q.is_empty());
    }

    #[test]
    fn test_is_fireable() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 100, 200);

        let t1 = entry(0, 100, "t1");
        let t2 = entry(100, 200, "t2");
        assert!(q.is_fireable(&t1));
        assert!(!q.is_fireable(&t2));
    }

    #[test]
    fn test_min_max_time_tracks_minimum() {
        // T1(min=0, max=200), T2(min=50, max=80), T3(min=80, max=300)
        // After T1: min_max_time = 200
        // T2.min=50 < 200 → fireable, min_max_time = min(200, 80) = 80
        // T3.min=80 >= 80 → blocked
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 200);
        q.add("t2".into(), 50, 80);
        q.add("t3".into(), 80, 300);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 2);
        assert_eq!(fireable[0].timer_json, "t1");
        assert_eq!(fireable[1].timer_json, "t2");
    }

    #[test]
    fn test_three_all_fireable() {
        // T1(min=0, max=100), T2(min=10, max=90), T3(min=50, max=200)
        // After T1: min_max_time = 100
        // T2.min=10 < 100 → fireable, min_max_time = min(100, 90) = 90
        // T3.min=50 < 90 → fireable
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 10, 90);
        q.add("t3".into(), 50, 200);
        let fireable = q.fireable();
        assert_eq!(fireable.len(), 3);
    }

    #[test]
    fn test_remove_nonexistent_is_noop() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        let bogus = entry(999, 999, "bogus");
        q.remove(&bogus);
        assert_eq!(q.len(), 1);
    }

    #[test]
    fn test_iter_returns_all() {
        let mut q = TimerQueue::new();
        q.add("t1".into(), 0, 100);
        q.add("t2".into(), 100, 200);
        let all: Vec<_> = q.iter().collect();
        assert_eq!(all.len(), 2);
    }
}
