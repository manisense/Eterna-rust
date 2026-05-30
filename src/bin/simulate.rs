//! Load simulator: hammers the engine with thousands of concurrent player
//! requests and reports throughput, latency and match-quality under load.
//!
//! Usage:
//!   cargo run --release --bin simulate -- [players] [producers] [workers]
//!
//! Defaults: 50_000 players, 8 producer threads, (cores-1) matching workers.

use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use rand::Rng;

use matchmaker::engine::run_worker;
use matchmaker::{Config, Matchmaker};

fn main() {
    let mut args = std::env::args().skip(1);
    let total_players: usize = args
        .next()
        .and_then(|s| s.parse().ok())
        .unwrap_or(50_000);
    let producers: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or(8);
    let workers: usize = args.next().and_then(|s| s.parse().ok()).unwrap_or_else(|| {
        std::thread::available_parallelism()
            .map(|n| n.get().saturating_sub(1))
            .unwrap_or(4)
            .max(2)
    });

    println!("=== 5v5 Matchmaker load simulation ===");
    println!(
        "players={total_players}  producers={producers}  matching_workers={workers}\n"
    );

    let mm = Matchmaker::new(Config::default());

    // ---- Matching workers ----
    let matches_logged = Arc::new(AtomicU64::new(0));
    let mut worker_handles = Vec::new();
    for _ in 0..workers {
        let mm = mm.clone();
        let counter = matches_logged.clone();
        worker_handles.push(std::thread::spawn(move || {
            run_worker(mm, Duration::from_micros(100), move |_m| {
                counter.fetch_add(1, Ordering::Relaxed);
            });
        }));
    }

    // ---- Producers: inject players concurrently, measuring enqueue latency ----
    let enqueue_ns_total = Arc::new(AtomicU64::new(0));
    let enqueue_ns_max = Arc::new(AtomicU64::new(0));
    let per_producer = total_players / producers;
    let remainder = total_players % producers;

    let inject_start = Instant::now();
    let mut producer_handles = Vec::new();
    for p in 0..producers {
        let mm = mm.clone();
        let ns_total = enqueue_ns_total.clone();
        let ns_max = enqueue_ns_max.clone();
        let count = per_producer + if p < remainder { 1 } else { 0 };
        producer_handles.push(std::thread::spawn(move || {
            let mut rng = rand::thread_rng();
            for _ in 0..count {
                let skill = sample_skill(&mut rng);
                let t = Instant::now();
                mm.enqueue(skill);
                let ns = t.elapsed().as_nanos() as u64;
                ns_total.fetch_add(ns, Ordering::Relaxed);
                bump_max(&ns_max, ns);
            }
        }));
    }
    for h in producer_handles {
        h.join().unwrap();
    }
    let inject_elapsed = inject_start.elapsed();

    println!("--- Injection phase ---");
    let inject_secs = inject_elapsed.as_secs_f64();
    println!(
        "injected {total_players} players in {:.3}s  =>  {:.0} enqueues/sec",
        inject_secs,
        total_players as f64 / inject_secs
    );
    println!(
        "enqueue latency: avg {:.2}us  max {:.2}us",
        enqueue_ns_total.load(Ordering::Relaxed) as f64 / total_players as f64 / 1000.0,
        enqueue_ns_max.load(Ordering::Relaxed) as f64 / 1000.0
    );

    // ---- Drain: let workers chew through the backlog ----
    println!("\n--- Draining (matching) phase ---");
    let drain_start = Instant::now();
    let mut last = 0u64;
    loop {
        std::thread::sleep(Duration::from_millis(200));
        let snap = mm.metrics();
        let formed = snap.matches_formed;
        if formed != last {
            print!(
                "\r  waiting={:>6}  matches={:>6}  avg_wait={:>6.1}ms  avg_spread={:>6.1}  avg_team_diff={:>5.1}  contention={}   ",
                snap.waiting_in_pool,
                formed,
                snap.avg_wait_ms,
                snap.avg_skill_spread,
                snap.avg_team_skill_diff,
                snap.claim_contention,
            );
            use std::io::Write;
            std::io::stdout().flush().ok();
            last = formed;
        }
        // Stop when the pool can no longer assemble a full match.
        if mm.pool_size() < mm.config().players_per_match {
            break;
        }
        if drain_start.elapsed() > Duration::from_secs(60) {
            println!("\n  (drain timeout)");
            break;
        }
    }
    let drain_elapsed = drain_start.elapsed();

    mm.shutdown();
    for h in worker_handles {
        let _ = h.join();
    }

    // ---- Final report ----
    let snap = mm.metrics();
    let drain_secs = drain_elapsed.as_secs_f64();
    println!("\n\n--- Final report ---");
    println!("matches formed         : {}", snap.matches_formed);
    println!("players matched        : {}", snap.players_matched);
    println!("players left in pool   : {}", snap.waiting_in_pool);
    println!(
        "match throughput       : {:.0} matches/sec ({:.0} players/sec)",
        snap.matches_formed as f64 / drain_secs,
        snap.players_matched as f64 / drain_secs
    );
    println!("avg wait per player    : {:.1} ms", snap.avg_wait_ms);
    println!("max wait (any player)  : {} ms", snap.max_wait_ms);
    println!(
        "avg skill spread/lobby : {:.1} MMR",
        snap.avg_skill_spread
    );
    println!(
        "avg team skill diff    : {:.1} MMR (lower = fairer)",
        snap.avg_team_skill_diff
    );
    println!("claim contention events: {}", snap.claim_contention);
}

/// Approximate a realistic MMR distribution: a bell curve around 2500 (via the
/// central-limit trick of averaging uniforms) plus a sprinkling of extreme
/// outliers to exercise time-based relaxation.
fn sample_skill(rng: &mut impl Rng) -> u32 {
    let roll: f64 = rng.gen();
    if roll < 0.01 {
        rng.gen_range(0..150) // ultra low — needs relaxation to ever match
    } else if roll > 0.99 {
        rng.gen_range(4850..5000) // ultra high
    } else {
        let avg = (rng.gen::<f64>() + rng.gen::<f64>() + rng.gen::<f64>()) / 3.0;
        (avg * 5000.0) as u32
    }
}

fn bump_max(slot: &AtomicU64, val: u64) {
    let mut cur = slot.load(Ordering::Relaxed);
    while val > cur {
        match slot.compare_exchange_weak(cur, val, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(_) => break,
            Err(a) => cur = a,
        }
    }
}
