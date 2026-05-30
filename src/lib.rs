//! High-performance, thread-safe 5v5 matchmaking engine.
//!
//! The crate is split into small, focused modules:
//! - [`player`]   – the in-memory player representation and atomic claim flag.
//! - [`metrics`]  – lock-free health counters sampled off the hot path.
//! - [`engine`]   – the concurrent player pool, scan/claim logic and team balancer.
//!
//! See the README for the design write-up.

pub mod engine;
pub mod metrics;
pub mod player;

pub use engine::{Config, MatchResult, Matchmaker};
pub use metrics::MetricsSnapshot;
pub use player::Player;
