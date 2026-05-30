# 5v5 Real-Time Competitive Matchmaker

A high-performance, thread-safe matchmaking engine in Rust. It holds waiting
players in memory and groups them into balanced teams of 5-vs-5, optimizing the
tension between **latency** (match fast) and **match quality** (fair lobbies),
while many worker threads scan the shared pool concurrently.

```
src/
  player.rs    Player + atomic claim flag (the unit of atomic eviction)
  metrics.rs   Lock-free health counters + serializable snapshot
  engine.rs    Concurrent pool, scan/claim, relaxation, team balancer, worker loop
  main.rs      Axum REST service (enqueue / metrics / health)
  bin/simulate.rs  Concurrent load generator + performance report
```

## Quick start

```bash
# Run the test suite (concurrency + correctness)
cargo test --release

# Load simulation: 50k players, 8 producers, (cores-1) workers
cargo run --release --bin simulate
# custom: <players> <producers> <workers>
cargo run --release --bin simulate -- 200000 12 6

# REST service on :8080
cargo run --release --bin server
curl -XPOST localhost:8080/enqueue -d '{"skill":1500}' -H 'content-type: application/json'
curl localhost:8080/metrics
curl localhost:8080/health
```

---

## How each engineering challenge was tackled

### 1. The core algorithm — latency vs. match quality

Players live in a **skill-sorted** concurrent map keyed by `(skill, id)`. A
match is the **tightest possible window of 10 consecutive players** in that
sorted order — consecutive-in-sorted-order is provably the minimum-spread group
of that size, so we never settle for a looser lobby when a tighter one exists.

The latency/quality dial is a single tolerance, the *allowance*: the maximum
skill spread a lobby may have. Small allowance ⇒ tighter (higher quality) lobbies
but players may wait; large allowance ⇒ instant matches but mismatched skill. We
don't pick one globally — we let it **grow per player over time** (next section),
so fresh players get strict quality and stragglers get speed.

### 2. Thread-safe state & atomic eviction

The pool is a [`crossbeam_skiplist::SkipMap`] — a lock-free ordered map.
Producers `insert` and workers `iter`/`remove` concurrently with no global lock.

The hard part is **atomic eviction**: many workers scan the same players, and a
player must end up in *exactly one* match. Each `Player` carries an
`AtomicBool claimed`. To form a match a worker must win a `compare_exchange`
(false→true) on **all 10** players. This is all-or-nothing — if any CAS fails
(another worker grabbed that player), every claim already won is rolled back and
the worker moves on. Only after winning all 10 claims does it `remove` them from
the map. So:

- No player is ever double-booked (CAS is the serialization point).
- No locks; contention shows up as a cheap failed-CAS retry, counted in metrics.
- A claimed-but-not-yet-removed player is skipped by other scans (`is_claimed`),
  so there's no wasted work racing over it.

`no_double_booking_under_contention` in the test suite asserts this directly: 8
threads fight over exactly one match's worth of identical-skill players; exactly
10 players get matched, never more.

### 3. Time-based constraint relaxation

The allowance for a candidate window is:

```
allowance = min(base_window + widen_per_sec * longest_wait_in_window, max_window)
```

Defaults: `base_window=100`, `widen_per_sec=250 MMR/s`, `max_window=2500`.

Because the term uses the **longest wait inside the window**, a patient outlier
(say an MMR-30 player with nobody nearby) progressively widens the net around
itself until neighbors fall inside, guaranteeing it eventually matches instead of
starving — while a window of all-fresh players stays strict. The cap prevents the
relaxation from ever producing an absurdly lopsided lobby. The simulator
deliberately injects ~1% ultra-low and ~1% ultra-high players to exercise this.

### 4. Team balance optimization

Given the 10 chosen players, splitting into two fair teams of 5 is a number-
partition problem. For fixed 5-of-10 there are only **C(10,5) = 252** ways to
choose team A, so `balance_teams` **exhaustively enumerates all splits** and
keeps the one minimizing `|sum(A) − sum(B)|`. This is **optimal, not a
heuristic**, and runs in microseconds (it early-exits on a perfect 0 split). The
result reports `team_skill_diff` so quality is observable per match.

### 5. Low-latency health metrics

All counters are plain **relaxed atomics** updated with a single `fetch_add` on
the hot path (running max uses a small CAS loop). Reading them
(`Metrics::snapshot`) takes **no lock**, so the `/metrics` endpoint and the
simulator's live dashboard never contend with or slow the matching workers. We
track enqueues, matches, players matched, avg/max wait, avg skill spread, avg
team diff, and **claim-contention events** (a direct read on how hard workers are
racing).

---

## Algorithmic trade-offs

- **Snapshot-then-slide vs. lock-and-scan.** Each pass snapshots the free
  players (`O(n)` Arc-clones) and slides a window over them. The snapshot can go
  stale mid-pass (someone else claims a player), but the all-or-nothing claim
  makes that *safe* — a stale window simply loses the CAS and advances. We trade
  a little redundant scanning for zero locking and simple, obviously-correct
  eviction. With sharding (below) the `O(n)` becomes `O(n/shards)`.
- **Consecutive-window selection.** Restricting lobbies to consecutive runs in
  sorted order gives optimal *spread* and an `O(n)` scan, at the cost of not
  globally optimizing the *combination* of (spread + team balance + wait)
  jointly. In practice tight spread is the dominant quality lever and team
  balance is then solved optimally within the chosen 10.
- **Exhaustive team balance.** Optimal because the problem is tiny (252 cases).
  If `team_size` grew large this would need a DP / greedy approximation, but for
  5v5 exact is free.
- **Eager matching.** Workers match as soon as a window qualifies rather than
  waiting to globally optimize the whole pool — favoring latency, which is the
  product requirement. Relaxation is what protects quality for the tail.

## Time & space complexity

Let `n` = players currently waiting, `k` = `players_per_match` (10), `t` =
`team_size` (5).

| Operation | Time | Space |
|---|---|---|
| `enqueue` | `O(log n)` skiplist insert | `O(1)` |
| `try_form_match` (one pass) | `O(n)` snapshot + `O(n·k)` window scan = **`O(n·k)`**, `k` constant ⇒ `O(n)` | `O(n)` snapshot |
| claim group | `O(k)` CAS | `O(1)` |
| evict group | `O(k·log n)` removes | `O(1)` |
| `balance_teams` | `O(C(2t, t)·t)` = **`O(1)`** for 5v5 (252·5) | `O(t)` |
| `metrics snapshot` | `O(1)` | `O(1)` |
| Pool storage | — | **`O(n)`** |

A full pass is effectively `O(n)`; with `W` workers and the relaxation cap, the
system sustains a steady **match throughput proportional to the arrival rate**
until the pool drains (the simulator prints the measured matches/sec and
players/sec).

## Scaling challenges & how this design addresses them

1. **Single-pool scan is `O(n)` per pass.** Fine to tens of thousands; beyond
   that, **shard the pool by skill band** (e.g. 50 bands of 100 MMR). Workers own
   a band (plus its neighbor for cross-band lobbies), turning each scan into
   `O(n/shards)` and removing nearly all cross-worker contention. The
   `(skill, id)` key already makes range-sharding trivial.
2. **Snapshot allocation churn.** The per-pass `Vec<Arc<Player>>` is the main
   allocation. Reuse a thread-local scratch buffer, or scan the skiplist range
   directly without materializing, to cut it. Range-based scanning around the
   oldest player is the natural next optimization.
3. **Horizontal scale / durability.** In-memory state is per-node. To scale out,
   put each shard on its own node and front them with a router that hashes by
   skill band; persist the queue to **Redis / Kafka** (as in Eterna's stack) so a
   crashed node's waiting players are recoverable. Formed matches publish to a
   **Kafka** topic (`on_match` is the seam — currently it just logs/counts) for
   settlement and client notification.
4. **Geo / latency-aware matching.** Real matchmaking also constrains by region
   /ping. That's a second dimension on the key (`(region, skill, id)`) or a
   per-region pool, with the same relaxation idea applied to ping radius.
5. **Backpressure & fairness.** Metrics already expose `waiting_in_pool` and
   `max_wait_ms`; an autoscaler can add workers/shards when waits climb, and the
   relaxation cap guarantees bounded worst-case wait per player.

## Testing

`cargo test --release` covers: optimal team balancing, match formation within
the window, refusal when too few players, refusal when spread exceeds a
non-relaxing window, and — most importantly — **no double-booking under 8-thread
contention**.
