# SIS #4 — Scale-out and resilience: measurement report

Backend for Highloaded Environment · Fall 2026 · Week 14

All numbers come from the author's runs on 5 December 2026 (`results/`). Every run is kept: the history of
the bottleneck moving from one component to the next *is* the bottleneck analysis.

## 1. Set-up

| | |
|---|---|
| Machine | MacBook Air, Apple M-series, 8 cores, 8 GB RAM, macOS 27 |
| Docker Desktop VM | 8 CPUs, 3.8 GiB memory (`results/docker-info.txt`); Kubernetes v1.32 (kubeadm) inside it |
| In the cluster (namespace `sis4`) | api 1–4 pods, worker 1–4 pods (request 250m CPU / 256 Mi, limit 1 CPU / 512 Mi), Kafka 3.8 KRaft single broker (4 partitions), Redis 7 |
| Outside the cluster | PostgreSQL 16 primary + streaming replica (docker compose, SIS #3 data: 1 M users, 1.5 M devices, 1.95 M preference rows) |
| Load | k6 in a container on the same laptop, open model (`ramping-arrival-rate`): 50 rps warm-up → ramp to 400 rps → hold 90 s → stop; 80 % of requests for 20 k "hot" users, 70 % LOW (preference check), 2 channels each |
| Measured | API latency and errors (k6), end-to-end delivery time `updated_at − created_at` from PostgreSQL (`*-drain.txt`), pod CPU and HPA decisions every 5 s, PostgreSQL CPU, wait events and commit rate (`*-timeline.txt`), per-pod counters and percentiles (`*-metrics.txt`) |

## 2. Bottleneck analysis: four iterations of experiment 1 (1 api pod + 1 worker, no HPA, 400 rps)

| Run (folder) | API errors | API p99 | Delivery p50 / p99 | What limited the system | Evidence | Change made |
|---|---:|---:|---:|---|---|---|
| 1 `sis4-run1-before-fix` | 0 % | 29 ms | **60 s / 103 s** | **Worker: head-of-line blocking** | worker processed ~85 notifications/s while 273/s arrived; consumer lag up to 2 166; worker CPU only 80–140m | one attempt per channel, transient failures to a **retry topic** |
| 2 `sis4-run2-lost-messages` | 3.9 % | 2.8 s | — (2 stuck forever) | **PostgreSQL connection pool** of the worker; error path lost messages | `Connection is not available … active=10, idle=0, waiting=74`; 2 notifications left `QUEUED` | on a processing error the id goes to the retry topic, never dropped |
| 3 `sis4-run3-fix2` | 15.6 % | 6.6 s | 0.67 s / 9.2 s | **PostgreSQL primary shared by API and worker** | worker now keeps up (0 stuck), API waits for DB connections: 2 764 × 503, others time out at 10 s | worker writes all channel statuses in **one transaction** (was one per channel) |
| 4 `sis4-run4-liveness-kill` | 81 % | 3.3 s | — (69 stuck) | **CPU starvation of the whole Docker VM → API pod killed by its liveness probe** | `Liveness probe failed … context deadline exceeded` → restart; even `redis-cli ping` timed out; PostgreSQL almost idle (`on-CPU=1`); k6 grew to 600 VUs | probes on dedicated threads, liveness timeout 3 s × 6, 4 virtual-thread carriers, k6 ≤ 300 VUs |
| **5** `sis4` | **0 %** | **82 ms** | **0.30 s / 0.49 s** | nothing saturated at 400 rps | 54 539/54 539 accepted and delivered; PostgreSQL ~1 500–1 870 commits/s at 30–45 % CPU; api ~300m, worker ~300m CPU | — |

### Run 1 — the worker: head-of-line blocking
The worker takes up to 100 records, processes them in parallel and commits the Kafka offset only when the
whole batch is done (at-least-once). Providers fail 2 % of calls; the retry waits 0–1 s (exponential backoff
with jitter). With ~126 sends per batch, P(at least one retry) = 1 − 0.98¹²⁶ ≈ 92 %, so almost every batch
waited for a backoff: ~0.74 s per batch for work that takes 50 ms. One slow message held 99 finished ones.
CPU was low (the worker was *waiting*), so the CPU-based HPA saw no reason to add workers.
**Fix:** the main consumer makes one attempt; a transient failure publishes the id to `notifications.retry`,
consumed by a second consumer group that runs the full retry policy. Only ~3.5 % of notifications take the
slow path (1 938 of 54 539 in run 5), and their backoff no longer blocks the rest.

### Run 2 — lost messages under load
When the worker could not get a PostgreSQL connection within the pool timeout, it logged the error **and still
committed the offset**: 2 notifications stayed `QUEUED` forever. A violation of at-least-once found only by
the load test. **Fix:** on any processing error the id is published to the retry topic before the commit
(`requeued_after_error`, 125 times in experiment 3 of run 5); if Kafka is down too, the batch is not committed
and Kafka redelivers it.

### Run 3 — the shared database
Now fast, the worker wrote much more: per notification one `SELECT` + one locked read-modify-write
transaction **per channel**, while the API does its own `INSERT` + `UPDATE`. Both tiers share one primary and
one connection budget, so the API — unchanged — started waiting for connections. **Fix:** collect the results
of all channels and write them in one transaction (half the worker's commits).

### Run 4 — the probe that killed a busy pod
`/health/live` does nothing but answer, yet it timed out. With a CPU limit of 1 core the JVM sees one processor,
so all virtual threads — API requests *and* the health endpoint — run on one carrier thread; a thread pinned in
a blocking library call stalls everything. Meanwhile k6, on the same laptop, added virtual users (up to 600)
to keep the arrival rate, taking CPU from the system it measured. Kubernetes restarted the "dead" pod, and
while it started the Service had no endpoint: 81 % of requests failed in milliseconds. Liveness probes must
detect hangs, not slowness. **Fix:** health endpoints on their own 2 platform threads (a bulkhead), liveness
timeout 3 s with 6 failures (60 s) before a restart, 4 virtual-thread carriers, k6 capped at 300 VUs.

### Run 5 — result
At 400 rps one API pod and one worker handle the load: API p99 82 ms, 0 errors, every notification delivered,
end-to-end p99 0.49 s (200× better than run 1). The API pod used ~300m CPU — under a third of its limit.

## 3. Experiment 2 — HPA: scaling out made it worse

| | Exp 1: 1 + 1 pods fixed | Exp 2: HPA (1→4 api, 1→4 workers) |
|---|---:|---:|
| Requests completed | 54 539 | 47 972 (6 577 could not be started) |
| API errors | 0 % | 0.56 % (271 × 503) |
| API p95 / p99 | 23 ms / 82 ms | 1.63 s / 2.55 s |
| Delivery p50 / p95 / p99 | 0.30 / 0.39 / 0.49 s | 0.33 / 2.34 / 3.50 s |

Timeline (`2-hpa-timeline.txt`): the HPA added a second api pod already during the warm-up (~50 rps): the fresh
JVM, still JIT-compiling, used 173m = 69 % of its 250m request. At 12:31:19–12:31:29, at the 400 rps peak, it went
to **4 api + 4 worker pods**. In the same 10 s:

* PostgreSQL commits fell from ~1 600–1 900/s to **630–1 040/s**;
* active backends waiting on `LWLock:WALInsert` jumped to **14** (`on-CPU=7`), PostgreSQL CPU to **100–130 %**;
* API p99 went from tens of milliseconds to seconds.

**Bottleneck: the PostgreSQL primary's write path (WAL insertion / commit).** Each new pod brings 10–20 more
connections; more concurrent writers do not add WAL throughput, they contend for the same WAL locks, so the
database completes *fewer* commits. Scaling out the stateless tiers relocated the bottleneck to the shared
stateful one (lecture 1: "scaling out does not remove the bottleneck, it relocates it"). Two HPA lessons:

* **Requests set the trigger.** 60 % of a 250m request = 150m, so start-up CPU alone triggered a scale-out, although
  one warmed-up pod handled 400 rps at ~300m (30 % of its limit). Requests should reflect real usage (~400–500m
  here), and a scale-up stabilisation window would ignore the JIT warm-up.
* **maxReplicas must respect downstream capacity.** Here it should be capped by what PostgreSQL absorbs
  (~1 600 commits/s ≈ 400 notifications/s at 4 commits each), not by laptop memory.

How to move this bottleneck (not measured here): fewer commits per notification (the API still writes twice:
`INSERT` ACCEPTED, then `UPDATE` QUEUED — one write would do; workers could write a whole Kafka batch of statuses
in one transaction); a fixed connection budget towards the primary (PgBouncer in transaction mode, already in
`docker-compose.yml`); `synchronous_commit = off` for status updates (trades a few ms of possible loss on a crash,
covered by at-least-once redelivery); and, as designed in SIS #1, notification history in a write-optimised
store (Cassandra), keeping PostgreSQL for reference data.

## 4. Experiment 3 — cache off (compare with experiment 2, both with HPA)

| | Exp 2: cache on | Exp 3: cache off |
|---|---:|---:|
| Requests completed / could not start | 47 972 / 6 577 | **30 608 / 23 941** |
| API errors | 0.56 % | **8.61 %** (2 171 × 503) |
| API p50 / p99 | 12 ms / 2.55 s | **480 ms / 3.56 s** |
| Delivery p50 / p99 | 0.33 / 3.50 s | **0.97 / 8.95 s** |
| Preference reads that hit PostgreSQL | 34 176 of 68 108 (50 %) | 40 068 of 40 068 (100 %) |
| Preference look-up p50, per worker pod | 2.6–23 ms | 10–20 ms |

Without the cache every preference check reads the replica. The replica runs on the same 8 CPUs as the primary,
so the extra reads slowed the primary's writes as well: the API (which never reads preferences) failed 15×
more often. The cache does not just make one query faster, it removes load from the shared machine.

Hit ratio was 41 % in experiment 1 and 50 % in experiment 2: each run starts with an empty Redis (fresh pods)
and lasts ~3 minutes, so the first look-up of each of ~40 k hot keys is a miss. In a long-running system with a
300 s TTL the ratio would be higher. With an unstressed database a look-up took 0.6 ms at p50 and 7.3 ms at p99
(experiment 1).

Caveat: experiment 3 started with 3 api + 3 worker pods (left by the HPA of experiment 2), experiment 2 with
1 + 1; with more pods from the start, experiment 3 also had more database contention from the start.

## 5. Experiment 4 — provider outage: circuit breaker (100 rps, all provider calls fail)

| | |
|---|---|
| API | 0 % errors, p99 54 ms — unaffected |
| Breakers opened | push 54×, email 55× (all worker pods) |
| Calls rejected without calling the provider | 16 026 |
| Notifications finished (`FAILED`, in the dead-letter queue) | 9 491, p50 **0.01 s**, p99 1.1 s after acceptance |
| Backlog after the load | 0 |

With the breaker open a call fails in microseconds instead of 5 attempts × (2 s timeout + backoff). The worker
keeps draining Kafka (no backlog) and dead-letters the notifications for a later replay. Without it, every
notification would have tied up a worker thread for seconds and the backlog would have grown exactly as in run 1.
The breaker half-opens every 5 s to test the provider (`HALF_OPEN` states in `4-provider-outage-metrics.txt`).

## 6. Resilience mechanisms seen in the data

| Mechanism | Where it showed up |
|---|---|
| Load shedding (503 + Retry-After) | runs 2–3, experiments 2–3: requests refused when Kafka/PostgreSQL could not take them, instead of accepting work that might be lost |
| At-least-once + idempotent consumer | 0 notifications lost or stuck in run 5 and experiments 2–4 after the run-2 fix; `consumer_duplicate_skipped` guards redeliveries |
| Retry topic | 1 938 notifications (3.6 %) retried off the hot path in experiment 1 |
| Circuit breaker | experiment 4 |
| Probes / graceful shutdown | run 4 showed what a wrong liveness probe does; rolling restarts between experiments lost no accepted notification |

## 7. Conclusions

1. On this machine the service handles **400 notifications/s with one API pod and one worker**: API p99 82 ms,
   delivery p99 0.49 s, no losses.
2. The bottleneck moved four times — worker batch blocking → worker connection pool → shared primary →
   CPU starvation/probes — and each move was found by the load test and confirmed by a metric, not guessed.
3. Beyond 400 rps the limit is the **PostgreSQL primary's write path**. Adding pods made it worse (WAL lock
   contention), so the next scaling steps are on the data side (fewer commits, a connection budget,
   a write-optimised history store), not more replicas.
4. CPU is the wrong autoscaling signal for both tiers here: the worker is I/O-bound (consumer lag is the right
   signal, e.g. KEDA), and the API scaled out long before it was busy because its CPU request was low.

## 8. Threats to validity

* One laptop runs everything: Kubernetes, Kafka, Redis, both PostgreSQL servers, the pods **and** k6; total CPU
  (8 cores, shared) and Docker's 3.8 GiB memory are themselves the outer limit. Absolute numbers are laptop
  numbers; the *shape* (where it breaks and why) is the result.
* Single Kafka broker, no replication; Redis without persistence; PostgreSQL in Docker on macOS (slower fsync
  than a server disk).
* Each experiment lasts ~3.5 minutes, so caches are cold and HPA reaction time (15–60 s) is a large share of it.
* Experiments 2 and 3 did not start from the same number of pods (see §4).
* Per-pod counters reset when a pod restarts; delivery latency is therefore taken from PostgreSQL
  (`updated_at − created_at`), which survives pod restarts.
