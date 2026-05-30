use std::sync::atomic::{AtomicBool, Ordering};
use std::time::Instant;

/// A player waiting in the matchmaking pool.
///
/// Players are immutable once enqueued except for the `claimed` flag, which is
/// the linchpin of atomic eviction: a worker must win a CAS on this flag before
/// it is allowed to pull the player into a forming match. This lets many worker
/// threads scan the shared pool concurrently without ever double-booking a
/// player into two matches.
#[derive(Debug)]
pub struct Player {
    pub id: u64,
    /// Matchmaking rating (MMR), e.g. 0..=5000.
    pub skill: u32,
    /// When the player entered the queue; used for time-based relaxation.
    pub enqueued_at: Instant,
    /// `false` while free, flipped to `true` by the worker that reserves it.
    pub claimed: AtomicBool,
}

impl Player {
    pub fn new(id: u64, skill: u32) -> Self {
        Self {
            id,
            skill,
            enqueued_at: Instant::now(),
            claimed: AtomicBool::new(false),
        }
    }

    #[inline]
    pub fn is_claimed(&self) -> bool {
        self.claimed.load(Ordering::Acquire)
    }

    /// Attempt to atomically reserve this player. Returns `true` on success.
    #[inline]
    pub fn try_claim(&self) -> bool {
        self.claimed
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .is_ok()
    }

    /// Release a previously-won claim (used to roll back a partial reservation).
    #[inline]
    pub fn release(&self) {
        self.claimed.store(false, Ordering::Release);
    }
}
