use std::sync::atomic::{AtomicU64, Ordering};

/// Lock-free health metrics.
///
/// Every counter is a plain relaxed atomic, so the matchmaking workers update
/// them with a single uncontended `fetch_add` on the hot path. A monitoring
/// task reads them with [`Metrics::snapshot`] without ever taking a lock, so
/// observability never throttles throughput.
#[derive(Debug, Default)]
pub struct Metrics {
    pub enqueued: AtomicU64,
    pub matches_formed: AtomicU64,
    pub players_matched: AtomicU64,
    /// Sum of every matched player's wait, in milliseconds.
    pub total_wait_ms: AtomicU64,
    /// Sum of per-match skill spread (max-min MMR of the 10 players).
    pub total_spread: AtomicU64,
    /// Sum of per-match team skill difference (|sumA - sumB|).
    pub total_team_diff: AtomicU64,
    /// Largest single-player wait observed, in milliseconds.
    pub max_wait_ms: AtomicU64,
    /// Failed CAS reservations — a direct measure of worker contention.
    pub claim_contention: AtomicU64,
}

impl Metrics {
    #[inline]
    pub fn inc_enqueued(&self) {
        self.enqueued.fetch_add(1, Ordering::Relaxed);
    }

    #[inline]
    pub fn inc_contention(&self) {
        self.claim_contention.fetch_add(1, Ordering::Relaxed);
    }

    /// Record a freshly-formed match. Called once per match, off the scan path.
    pub fn record_match(
        &self,
        players: u64,
        spread: u32,
        team_diff: u32,
        wait_sum_ms: u64,
        max_wait_ms: u64,
    ) {
        self.matches_formed.fetch_add(1, Ordering::Relaxed);
        self.players_matched.fetch_add(players, Ordering::Relaxed);
        self.total_wait_ms.fetch_add(wait_sum_ms, Ordering::Relaxed);
        self.total_spread
            .fetch_add(spread as u64, Ordering::Relaxed);
        self.total_team_diff
            .fetch_add(team_diff as u64, Ordering::Relaxed);
        // Lock-free running max.
        let mut cur = self.max_wait_ms.load(Ordering::Relaxed);
        while max_wait_ms > cur {
            match self.max_wait_ms.compare_exchange_weak(
                cur,
                max_wait_ms,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => break,
                Err(actual) => cur = actual,
            }
        }
    }

    pub fn snapshot(&self, pool_size: usize) -> MetricsSnapshot {
        let matches = self.matches_formed.load(Ordering::Relaxed);
        let players = self.players_matched.load(Ordering::Relaxed);
        let wait = self.total_wait_ms.load(Ordering::Relaxed);
        let spread = self.total_spread.load(Ordering::Relaxed);
        let team_diff = self.total_team_diff.load(Ordering::Relaxed);
        MetricsSnapshot {
            enqueued: self.enqueued.load(Ordering::Relaxed),
            matches_formed: matches,
            players_matched: players,
            waiting_in_pool: pool_size as u64,
            claim_contention: self.claim_contention.load(Ordering::Relaxed),
            max_wait_ms: self.max_wait_ms.load(Ordering::Relaxed),
            avg_wait_ms: safe_div(wait, players),
            avg_skill_spread: safe_div(spread, matches),
            avg_team_skill_diff: safe_div(team_diff, matches),
        }
    }
}

fn safe_div(num: u64, den: u64) -> f64 {
    if den == 0 {
        0.0
    } else {
        num as f64 / den as f64
    }
}

/// A point-in-time, serializable view of the engine's health.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MetricsSnapshot {
    pub enqueued: u64,
    pub matches_formed: u64,
    pub players_matched: u64,
    pub waiting_in_pool: u64,
    pub claim_contention: u64,
    pub max_wait_ms: u64,
    pub avg_wait_ms: f64,
    pub avg_skill_spread: f64,
    pub avg_team_skill_diff: f64,
}
