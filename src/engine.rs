use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use crossbeam_skiplist::SkipMap;

use crate::metrics::{Metrics, MetricsSnapshot};
use crate::player::Player;

/// Tunable knobs that trade latency against match quality.
#[derive(Debug, Clone)]
pub struct Config {
    /// Players that make up a full match (2 teams * team_size).
    pub players_per_match: usize,
    /// Players per team.
    pub team_size: usize,
    /// Skill spread (max-min MMR) tolerated for a fresh group, before any wait.
    pub base_window: u32,
    /// How much the tolerated spread grows per second a player has waited.
    pub widen_per_sec: f64,
    /// Hard cap on the tolerated spread, no matter how long the wait.
    pub max_window: u32,
}

impl Default for Config {
    fn default() -> Self {
        Self {
            players_per_match: 10,
            team_size: 5,
            base_window: 100,
            widen_per_sec: 250.0,
            max_window: 2500,
        }
    }
}

/// The result of a successfully formed match.
#[derive(Debug, Clone, serde::Serialize)]
pub struct MatchResult {
    pub match_id: u64,
    pub team_a: Vec<u64>,
    pub team_b: Vec<u64>,
    /// max-min MMR across all 10 players (lower = tighter lobby).
    pub skill_spread: u32,
    /// |sum(team_a) - sum(team_b)| (lower = fairer teams).
    pub team_skill_diff: u32,
    pub avg_wait_ms: u64,
    pub max_wait_ms: u64,
}

/// Key for the ordered concurrent pool. Ordering by `(skill, id)` keeps the map
/// sorted by MMR, which is exactly the order the sliding-window scan needs, and
/// `id` makes the key unique so two players with identical MMR can coexist.
type Key = (u32, u64);

/// The matchmaking engine.
///
/// State lives in a [`SkipMap`], a lock-free ordered map. Many worker threads
/// scan it concurrently; producers insert into it concurrently; eviction is made
/// atomic by a per-player CAS flag (see [`Player::try_claim`]).
pub struct Matchmaker {
    pool: SkipMap<Key, Arc<Player>>,
    cfg: Config,
    metrics: Metrics,
    next_player_id: AtomicU64,
    next_match_id: AtomicU64,
    running: AtomicBool,
}

impl Matchmaker {
    pub fn new(cfg: Config) -> Arc<Self> {
        Arc::new(Self {
            pool: SkipMap::new(),
            cfg,
            metrics: Metrics::default(),
            next_player_id: AtomicU64::new(1),
            next_match_id: AtomicU64::new(1),
            running: AtomicBool::new(true),
        })
    }

    pub fn config(&self) -> &Config {
        &self.cfg
    }

    pub fn metrics(&self) -> MetricsSnapshot {
        self.metrics.snapshot(self.pool.len())
    }

    pub fn pool_size(&self) -> usize {
        self.pool.len()
    }

    pub fn is_running(&self) -> bool {
        self.running.load(Ordering::Relaxed)
    }

    /// Signal all workers to drain and stop.
    pub fn shutdown(&self) {
        self.running.store(false, Ordering::Relaxed);
    }

    /// Enqueue a player with the given skill. Returns the assigned player id.
    /// Thread-safe and lock-free; callable from any number of producer threads.
    pub fn enqueue(&self, skill: u32) -> u64 {
        let id = self.next_player_id.fetch_add(1, Ordering::Relaxed);
        let player = Arc::new(Player::new(id, skill));
        self.pool.insert((skill, id), player);
        self.metrics.inc_enqueued();
        id
    }

    /// One scan pass. Returns a match if 10 compatible players were atomically
    /// reserved and evicted, otherwise `None`. Safe to call from many threads at
    /// once — at most one will win the CAS race for any given player.
    pub fn try_form_match(&self) -> Option<MatchResult> {
        let need = self.cfg.players_per_match;

        // Snapshot the currently-free players in ascending MMR order. The pool is
        // already skill-sorted, so this preserves the order the window needs.
        let candidates: Vec<Arc<Player>> = self
            .pool
            .iter()
            .map(|e| e.value().clone())
            .filter(|p| !p.is_claimed())
            .collect();

        if candidates.len() < need {
            return None;
        }

        let now = Instant::now();

        // Slide a fixed window of `need` consecutive players across the sorted
        // snapshot. Consecutive-in-sorted-order is the tightest possible group of
        // that size, so this picks the highest-quality lobby available. The skill
        // tolerance for each window grows with the longest wait inside it
        // (time-based relaxation), so patient outliers eventually match.
        let mut i = 0;
        while i + need <= candidates.len() {
            let window = &candidates[i..i + need];
            let spread = window[need - 1].skill - window[0].skill;
            let max_wait = window
                .iter()
                .map(|p| now.duration_since(p.enqueued_at))
                .max()
                .unwrap_or_default();

            if spread <= self.allowance(max_wait) {
                match self.claim_group(window) {
                    ClaimOutcome::Won => {
                        return Some(self.finalize(window, now));
                    }
                    ClaimOutcome::Lost => {
                        // Another worker grabbed someone in this window; the
                        // snapshot is stale here. Advance and keep scanning.
                        self.metrics.inc_contention();
                    }
                }
            }
            i += 1;
        }
        None
    }

    /// Tolerated skill spread for a group whose longest wait is `max_wait`.
    #[inline]
    fn allowance(&self, max_wait: Duration) -> u32 {
        let extra = (self.cfg.widen_per_sec * max_wait.as_secs_f64()) as u32;
        self.cfg
            .base_window
            .saturating_add(extra)
            .min(self.cfg.max_window)
    }

    /// Atomically reserve every player in the group. All-or-nothing: if any CAS
    /// fails, every reservation already won is rolled back so those players stay
    /// available to other workers.
    fn claim_group(&self, group: &[Arc<Player>]) -> ClaimOutcome {
        let mut won = 0;
        for p in group {
            if p.try_claim() {
                won += 1;
            } else {
                for q in &group[..won] {
                    q.release();
                }
                return ClaimOutcome::Lost;
            }
        }
        ClaimOutcome::Won
    }

    /// Turn a fully-reserved group into a match: evict from the pool, balance the
    /// teams, record metrics. Only ever called by the worker that won the claims.
    fn finalize(&self, group: &[Arc<Player>], now: Instant) -> MatchResult {
        for p in group {
            self.pool.remove(&(p.skill, p.id));
        }

        let (team_a, team_b, team_diff) = balance_teams(group, self.cfg.team_size);

        let spread = group[self.cfg.players_per_match - 1].skill - group[0].skill;

        let waits_ms: Vec<u64> = group
            .iter()
            .map(|p| now.duration_since(p.enqueued_at).as_millis() as u64)
            .collect();
        let wait_sum: u64 = waits_ms.iter().sum();
        let max_wait = waits_ms.iter().copied().max().unwrap_or(0);
        let avg_wait = wait_sum / group.len() as u64;

        self.metrics.record_match(
            group.len() as u64,
            spread,
            team_diff,
            wait_sum,
            max_wait,
        );

        MatchResult {
            match_id: self.next_match_id.fetch_add(1, Ordering::Relaxed),
            team_a,
            team_b,
            skill_spread: spread,
            team_skill_diff: team_diff,
            avg_wait_ms: avg_wait,
            max_wait_ms: max_wait,
        }
    }
}

enum ClaimOutcome {
    Won,
    Lost,
}

/// Split `players` (length 2*team_size) into two skill-balanced teams.
///
/// For the canonical 5v5 case there are only C(10,5)=252 ways to choose team A,
/// so we exhaustively check every split and keep the one with the smallest skill
/// difference. This is optimal, not a heuristic, and runs in microseconds.
/// Returns `(team_a_ids, team_b_ids, |sumA - sumB|)`.
pub fn balance_teams(players: &[Arc<Player>], team_size: usize) -> (Vec<u64>, Vec<u64>, u32) {
    let n = players.len();
    debug_assert_eq!(n, team_size * 2);

    let skills: Vec<i64> = players.iter().map(|p| p.skill as i64).collect();
    let total: i64 = skills.iter().sum();

    let mut best_mask: u32 = 0;
    let mut best_diff = i64::MAX;

    // Enumerate all bitmasks with exactly `team_size` bits set among `n` bits.
    for mask in 0u32..(1u32 << n) {
        if mask.count_ones() as usize != team_size {
            continue;
        }
        let mut sum_a = 0i64;
        for (idx, &s) in skills.iter().enumerate() {
            if mask & (1 << idx) != 0 {
                sum_a += s;
            }
        }
        let diff = (2 * sum_a - total).abs();
        if diff < best_diff {
            best_diff = diff;
            best_mask = mask;
            if diff == 0 {
                break; // perfect split, cannot do better
            }
        }
    }

    let mut team_a = Vec::with_capacity(team_size);
    let mut team_b = Vec::with_capacity(team_size);
    for (idx, p) in players.iter().enumerate() {
        if best_mask & (1 << idx) != 0 {
            team_a.push(p.id);
        } else {
            team_b.push(p.id);
        }
    }
    (team_a, team_b, best_diff as u32)
}

/// Run the worker scan loop until shutdown. Spawn one per worker thread.
///
/// On a successful match the worker immediately retries (there may be more ready
/// lobbies); on a miss it parks briefly to avoid burning a core spinning on an
/// under-full pool. `on_match` receives every formed match (e.g. to log or ship
/// to a downstream queue).
pub fn run_worker<F>(mm: Arc<Matchmaker>, idle_park: Duration, on_match: F)
where
    F: Fn(MatchResult),
{
    while mm.is_running() {
        match mm.try_form_match() {
            Some(m) => on_match(m),
            None => std::thread::sleep(idle_park),
        }
    }
    // Drain any matches still formable after shutdown so queued players aren't
    // stranded.
    while let Some(m) = mm.try_form_match() {
        on_match(m);
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn mk(players: &[(u64, u32)]) -> Vec<Arc<Player>> {
        players
            .iter()
            .map(|&(id, skill)| Arc::new(Player::new(id, skill)))
            .collect()
    }

    #[test]
    fn balancer_finds_perfect_split() {
        // Mirror-image skills => a perfect 0-diff partition exists (each team
        // gets one of every value: 1+2+3+4+5 per side).
        let players = mk(&[
            (1, 100),
            (2, 200),
            (3, 300),
            (4, 400),
            (5, 500),
            (6, 100),
            (7, 200),
            (8, 300),
            (9, 400),
            (10, 500),
        ]);
        let (a, b, diff) = balance_teams(&players, 5);
        assert_eq!(a.len(), 5);
        assert_eq!(b.len(), 5);
        assert_eq!(diff, 0);
    }

    #[test]
    fn balancer_minimizes_unavoidable_diff() {
        // 5x1000 + 5x2000 cannot split evenly: best teams are 8000 vs 7000.
        let players = mk(&[
            (1, 1000),
            (2, 1000),
            (3, 1000),
            (4, 1000),
            (5, 1000),
            (6, 2000),
            (7, 2000),
            (8, 2000),
            (9, 2000),
            (10, 2000),
        ]);
        let (_, _, diff) = balance_teams(&players, 5);
        assert_eq!(diff, 1000);
    }

    #[test]
    fn forms_match_within_window() {
        let mm = Matchmaker::new(Config::default());
        for s in [1000, 1010, 1020, 1030, 1040, 1050, 1060, 1070, 1080, 1090] {
            mm.enqueue(s);
        }
        let m = mm.try_form_match().expect("should form a match");
        assert_eq!(m.team_a.len() + m.team_b.len(), 10);
        assert_eq!(mm.pool_size(), 0);
    }

    #[test]
    fn rejects_when_too_few() {
        let mm = Matchmaker::new(Config::default());
        for _ in 0..9 {
            mm.enqueue(1000);
        }
        assert!(mm.try_form_match().is_none());
        assert_eq!(mm.pool_size(), 9);
    }

    #[test]
    fn spread_too_wide_blocks_match() {
        let cfg = Config {
            base_window: 50,
            widen_per_sec: 0.0,
            max_window: 50,
            ..Config::default()
        };
        let mm = Matchmaker::new(cfg);
        for s in [0, 100, 200, 300, 400, 500, 600, 700, 800, 900] {
            mm.enqueue(s);
        }
        // Spread far exceeds the (non-relaxing) 50-point window.
        assert!(mm.try_form_match().is_none());
        assert_eq!(mm.pool_size(), 10);
    }

    #[test]
    fn no_double_booking_under_contention() {
        use std::sync::atomic::AtomicUsize;
        let mm = Matchmaker::new(Config::default());
        // Exactly enough for one match, all identical skill -> max contention.
        for _ in 0..10 {
            mm.enqueue(1500);
        }
        let matched = Arc::new(AtomicUsize::new(0));
        let mut handles = vec![];
        for _ in 0..8 {
            let mm = mm.clone();
            let matched = matched.clone();
            handles.push(std::thread::spawn(move || {
                if let Some(m) = mm.try_form_match() {
                    matched.fetch_add(m.team_a.len() + m.team_b.len(), Ordering::Relaxed);
                }
            }));
        }
        for h in handles {
            h.join().unwrap();
        }
        // Exactly one match's worth of players, never more.
        assert_eq!(matched.load(Ordering::Relaxed), 10);
        assert_eq!(mm.pool_size(), 0);
    }
}
