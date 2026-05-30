//! REST service exposing the matchmaking engine.
//!
//! Endpoints:
//!   POST /enqueue   {"skill": 1500}        -> {"player_id": 42}
//!   GET  /metrics                          -> MetricsSnapshot (JSON)
//!   GET  /health                           -> {"status":"ok","waiting":N}
//!
//! The CPU-bound scan workers run on dedicated OS threads (std::thread), fully
//! decoupled from Tokio's async runtime that serves HTTP. They share the engine
//! through an `Arc<Matchmaker>`; no locks are involved on either side.

use std::sync::Arc;
use std::time::Duration;

use axum::{
    extract::State,
    http::StatusCode,
    routing::{get, post},
    Json, Router,
};
use serde::Deserialize;
use serde_json::json;

use matchmaker::engine::run_worker;
use matchmaker::{Config, Matchmaker};

#[derive(Deserialize)]
struct EnqueueReq {
    skill: u32,
}

#[tokio::main]
async fn main() {
    let cfg = Config::default();
    let mm = Matchmaker::new(cfg);

    // Spawn CPU-bound matching workers on dedicated threads.
    let worker_count = std::thread::available_parallelism()
        .map(|n| n.get())
        .unwrap_or(4)
        .max(2);
    let mut workers = Vec::new();
    for w in 0..worker_count {
        let mm = mm.clone();
        workers.push(std::thread::spawn(move || {
            run_worker(mm, Duration::from_micros(200), move |m| {
                // In a real system this would publish to Kafka / notify clients.
                println!(
                    "[worker {w}] match #{} spread={} team_diff={} avg_wait={}ms",
                    m.match_id, m.skill_spread, m.team_skill_diff, m.avg_wait_ms
                );
            });
        }));
    }

    let app = Router::new()
        .route("/enqueue", post(enqueue))
        .route("/metrics", get(metrics))
        .route("/health", get(health))
        .with_state(mm.clone());

    let addr = "0.0.0.0:8080";
    let listener = tokio::net::TcpListener::bind(addr).await.unwrap();
    println!("matchmaker listening on http://{addr} ({worker_count} workers)");

    // Serve until Ctrl-C, then drain workers.
    axum::serve(listener, app)
        .with_graceful_shutdown(async {
            let _ = tokio::signal::ctrl_c().await;
            println!("\nshutting down, draining workers...");
        })
        .await
        .unwrap();

    mm.shutdown();
    for w in workers {
        let _ = w.join();
    }
}

async fn enqueue(
    State(mm): State<Arc<Matchmaker>>,
    Json(req): Json<EnqueueReq>,
) -> (StatusCode, Json<serde_json::Value>) {
    let id = mm.enqueue(req.skill);
    (StatusCode::ACCEPTED, Json(json!({ "player_id": id })))
}

async fn metrics(State(mm): State<Arc<Matchmaker>>) -> Json<serde_json::Value> {
    Json(serde_json::to_value(mm.metrics()).unwrap())
}

async fn health(State(mm): State<Arc<Matchmaker>>) -> Json<serde_json::Value> {
    Json(json!({ "status": "ok", "waiting": mm.pool_size() }))
}
