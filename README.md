# SIS #4 — Notification Service: scale-out and resilience

Backend for Highloaded Environment · Fall 2026 · Week 14

> **Task:** extend the service with caching, asynchronous processing (Kafka) and resilience patterns,
> deploy it to Kubernetes with horizontal pod autoscaling, run a load test and submit a bottleneck analysis.

| | |
|---|---|
| Report (measurements, bottleneck analysis) | [`docs/SIS4-report.md`](docs/SIS4-report.md) |
| Previous stages | SIS #3 database tuning: [`docs/README_SIS3.md`](docs/README_SIS3.md) · SIS #2 protocol: [`docs/README_SIS2.md`](docs/README_SIS2.md) |
| Stack | Java 21, Kubernetes (Docker Desktop), Kafka 3.8 (KRaft), Redis 7, PostgreSQL 16 (SIS #3), k6 |

## 1. What changed since SIS #3

SIS #2/#3 ran as **one JVM** with an in-memory queue, in-memory idempotency keys and in-memory notifications.
That cannot be scaled out: a second copy would have its own keys and its own queue. SIS #4 splits the
service into two **stateless** tiers and moves all shared state out of the JVM:

```
                       k6 (load)                                    Kubernetes namespace sis4
                          │  POST /v1/notifications
                          ▼
              Service notification-api (NodePort 30080)
                          │  balances over READY pods
          ┌───────────────┼───────────────┐
          ▼               ▼               ▼
      api pod         api pod   ...   api pod        ← HPA: 1..4 pods by CPU
          │ 1. idempotency key  SET NX ─────────────► Redis
          │ 2. notification row INSERT ─────────────► PostgreSQL primary   (outside the cluster, SIS #3)
          │ 3. publish id, wait for ack ────────────► Kafka topic "notifications" (4 partitions)
          │ 4. 202 Accepted                                     │
                                                                │ consumer group "dispatcher"
                                      ┌─────────────────────────┼─────────────┐
                                      ▼                         ▼             ▼
                                 worker pod                worker pod   ...           ← HPA: 1..4 pods
                                      │ preferences: Redis cache ──miss──► PostgreSQL replica
                                      │ send: retry( circuit breaker( timeout( provider ) ) )
                                      │ statuses ─────────────────────────► PostgreSQL primary
                                      │ commit Kafka offset AFTER the work (at-least-once)
```

| Requirement | Where |
|---|---|
| **Caching** | `cache/CachedPreferenceStore`: Redis cache-aside in front of the SIS #3 preference query, TTL with jitter, single-flight stampede protection, circuit breaker → falls back to PostgreSQL |
| **Asynchronous processing (Kafka)** | `kafka/KafkaNotificationQueue` (API publishes, waits for `acks=all`), `kafka/KafkaDispatcher` (worker consumer group, manual commit after processing, idempotent consumer, one attempt per channel + **retry topic** `notifications.retry` with its own consumer group, one status transaction per notification, requeue on processing errors), `kafka/DelayedReleaser` (future `send_at` via PostgreSQL + `FOR UPDATE SKIP LOCKED`) |
| **Resilience patterns** | `resilience/CircuitBreaker` (new) around every provider and around Redis; from SIS #2: timeouts, retries with backoff + jitter, bulkhead per channel, dead-letter queue; load shedding: 503 + `Retry-After` when Kafka/Redis/PostgreSQL is unavailable; probes on dedicated threads (bulkhead for health checks) + graceful shutdown |
| **Shared state for scale-out** | `cache/RedisIdempotencyStore` (keys shared by all API pods), `db/PgNotificationRepository` (notifications shared by API and workers, atomic update with `SELECT … FOR UPDATE`) |
| **Kubernetes + HPA** | `k8s/`: Deployments with requests/limits, startup/readiness/liveness probes, `preStop` + graceful shutdown, ConfigMap + Secret, HPA (`autoscaling/v2`, CPU 60 %, scale-up/scale-down behaviour) |
| **Load test** | `k6/load.js`: open-model ramp (`ramping-arrival-rate`), skewed users (80 % of requests to 20 k "hot" users) |
| **Bottleneck analysis** | `docs/SIS4-report.md`, raw data in `results/sis4/` |

Unchanged: `NotificationService`, the REST contract, validation, retries/timeouts. They depend only on the
ports (`IdempotencyStore`, `NotificationRepository`, `NotificationQueue`, `PreferenceStore`), so the new
Redis/PostgreSQL/Kafka adapters plug in without touching them. Running without `APP_MODE` still starts the
SIS #2/#3 single-JVM version.

## 2. Key results (details: [`docs/SIS4-report.md`](docs/SIS4-report.md))

| | Value |
|---|---|
| 400 rps, 1 api pod + 1 worker | API p99 **82 ms**, 0 % errors; delivery (accepted → sent) p99 **0.49 s**; 0 lost |
| Bottleneck history (experiment 1, 5 runs) | worker head-of-line blocking (delivery p50 60 s) → worker DB pool + lost messages → shared PostgreSQL primary → CPU starvation / liveness kill → fixed |
| HPA at 400 rps | 4 + 4 pods made it **worse** (API p99 2.55 s): PostgreSQL commits fell 1 600 → 630–1 040/s, `LWLock:WALInsert` contention — the limit is the primary's write path |
| Cache off vs on (both HPA) | API errors 8.6 % vs 0.56 %, delivery p50 0.97 s vs 0.33 s; 100 % vs 50 % of preference checks hit PostgreSQL |
| Provider outage | breakers opened ~55× per channel, 16 026 calls rejected instantly, all 9 491 notifications dead-lettered at p50 0.01 s, API unaffected |

## 3. Run it (Docker Desktop with Kubernetes enabled; measured with 8 CPUs and 3.8 GiB for Docker)

```bash
./sis4.sh check            # docker, kubectl, mvn, node "docker-desktop Ready"
./sis4.sh db               # PostgreSQL :5432/:5433 (reuses the SIS #3 data) + SIS #4 tables
./sis4.sh build            # compile + image sis4-notification:1.0
./sis4.sh metrics-server   # CPU metrics for HPA / kubectl top
./sis4.sh deploy           # redis, kafka, api, worker, HPA
./sis4.sh status
curl -s -X POST localhost:30080/v1/notifications -H 'Content-Type: application/json' -H 'Idempotency-Key: demo-1' \
  -d '{"user_id":"u-42","category":"promo","template_id":"tpl_1","channels":["push","email"],"priority":"low"}'
```

## 4. Experiments (each one command; results in `results/sis4/`)

| # | Question | Commands |
|---|---|---|
| 1 | Where does ONE api pod + ONE worker saturate? | `./sis4.sh fixed 1` → `./sis4.sh load 1-fixed 400` |
| 2 | Does HPA scale out, and does p99 recover? | `./sis4.sh hpa` → `./sis4.sh load 2-hpa 400` |
| 3 | What does the cache buy? | `./sis4.sh cache off` → `./sis4.sh load 3-cache-off 400`, then `./sis4.sh cache on` (compare with 2) |
| 4 | Provider outage: does the circuit breaker fail fast? | `./sis4.sh provider-fail 1.0` → `./sis4.sh load 4-provider-outage 100 30s` → `./sis4.sh provider-fail 0.02` |
| 5 | Redis outage during load *(optional, not part of the submitted measurements)* | `./sis4.sh load 5-redis-outage 150 60s`, during the hold in a 2nd terminal: `kubectl -n sis4 scale deploy redis --replicas=0`, 20 s later `--replicas=1` |

Every experiment starts with a fresh Kafka (no backlog from the previous run). Every `load` run writes the k6
summary (`k6-NAME.txt/.json`), a 5-second timeline of HPA decisions, pod CPU/memory and PostgreSQL CPU, wait
events and commits (`NAME-timeline.txt`), the `/metrics` of every pod (`NAME-metrics.txt`) and, after waiting
for the workers to finish, the end-to-end delivery time per status from PostgreSQL (`NAME-drain.txt`).
Earlier runs are kept in `results/sis4-run1…run4-*` (see the report, §2).

## 5. Project layout (new in SIS #4)

```
Dockerfile, .dockerignore       image from classes compiled on the host (no Maven inside Docker)
sis4.sh                         deployment + experiments
k8s/00..40-*.yaml               namespace, config+secret, redis, kafka, api (+NodePort), worker, HPA
k6/load.js                      load test
db/06_sis4_schema.sql           notification + delayed_notification tables
src/main/java/kz/highload/notification/
  scale/ScaleOutNode, ScaleOutConfig    composition root for APP_MODE=api|worker, env configuration
  kafka/KafkaNotificationQueue, KafkaDispatcher, DelayedReleaser
  cache/CachedPreferenceStore, RedisIdempotencyStore
  db/PgNotificationRepository, PgDelayedStore
  resilience/CircuitBreaker, CircuitOpenException
  ops/OpsServer (/health/live, /health/ready, /metrics on :8081), Metrics
  delivery/ChannelSender               + circuit breaker, synchronous deliver() for the Kafka worker
  core/DependencyUnavailableException  -> 503 + Retry-After
```

## 6. Use of AI

Generative AI (Claude) was used, as allowed by the course policy (Level D), to generate and review code,
Kubernetes manifests, the k6 script and drafts of the documentation, and to explain concepts while working.
Every design decision, the experiments and the measured numbers were run, checked and analysed by the author,
who can explain each part of the solution.
