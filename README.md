# SIS #3 — Notification Service: database tuning

Backend for Highloaded Environment · Fall 2026 · Week 13

| | |
|---|---|
| Measured on | MacBook Air, Apple M-series, 8 cores, 8 GB RAM, macOS 27 — 27 Nov 2026 |
| Stack | PostgreSQL 16 (primary + asynchronous streaming replica, Docker Desktop), Java 27 (compiled with `release 21`), HikariCP 6.2, pgJDBC 42.7 |
| Full report | [`docs/SIS3-report.md`](docs/SIS3-report.md) |
| Previous stage | SIS #2, protocol implementation: [`docs/README_SIS2.md`](docs/README_SIS2.md) |

SIS #1 put **users, devices, preferences, templates and scheduled notifications** in PostgreSQL
(*primary + 2 read replicas, no sharding*; "on cache miss: read replica"; Scheduler with
`FOR UPDATE SKIP LOCKED`). SIS #2 implemented the service with every store mocked in memory behind
interfaces. **SIS #3 builds that PostgreSQL part for real and tunes it**:

* schema and indexes designed for the actual workload (queries Q1–Q8);
* query plans analysed with `EXPLAIN (ANALYZE, BUFFERS)` at every schema change
  (baseline, after indexes, before and after partitioning);
* `scheduled_notification` partitioned by day;
* Dispatcher look-ups routed to a read replica, writes kept on the primary;
* HikariCP connection pool, size measured (4 / 10 / 32);
* before/after benchmark with p50/p95/p99, **one change per step**, and an explanation of every gain.

---

## 1. Results

Benchmark (`DbBenchmark`): 16 Dispatcher threads + 1 Scheduler thread, 10 s warm-up, 30 s measured.
Data: 1 M users, 1.5 M devices, ~2 M preference rows, ~5 M scheduled notifications.
"Delivery" = the four look-ups (Q1–Q4) the Dispatcher needs to send one notification. Latency in ms.
Raw output: [`results/sis3/benchmark.md`](results/sis3/benchmark.md).

| Step | Change | deliveries/s | p50 | p95 | p99 |
|---|---|---:|---:|---:|---:|
| 0 | naive schema (PK only), new connection per query, all on primary | 20 | 807 | 1 153 | 1 251 |
| 1 | + indexes | 116 | 53.9 | 101.5 | 148.2 |
| 2 | + HikariCP pool 4 | 4 462 | 0.80 | 18.63 | 41.36 |
| 2 | + HikariCP pool 10 | 6 464 | 1.38 | 7.77 | 20.60 |
| 2 | + HikariCP pool 32 | **7 826** | 1.72 | **2.55** | **3.95** |
| 3 | + Dispatcher reads on replica (pool 10) | 6 071 | 1.55 | 7.03 | 13.05 |
| 4 | + `scheduled_notification` partitioned by day (pool 10, replica) | 5 005 | 1.78 | 8.43 | 15.57 |

**Overall: 20 → 7 826 deliveries/s, p99 1 251 → 3.95 ms.**

Single queries, `EXPLAIN ANALYZE` ([`results/sis3/explain-*.txt`](results/sis3/)):

| Query | Before | After | Why |
|---|---:|---:|---|
| Q3 preference check | 1 237 ms | 0.031 ms | Seq Scan → Index Only Scan |
| Q2 push tokens | 94.6 ms | 0.057 ms | Seq Scan → Index Only Scan |
| Q5 scheduler claim 50 | 1 653 ms | 2.75 ms | Seq Scan + Sort → partial index, already sorted |
| Q8 one past day | 611–1 980 ms | 167 ms | partition pruning |
| Q7 delete > 29 days | 10–17 s | 0.34 s | only old partitions touched |
| delete one day | 252 ms (`DELETE`) | ≈ 28 ms (`DETACH` + `DROP`) | whole partition dropped |

What each step did (details in the [report](docs/SIS3-report.md#6-explanation-of-every-gain-and-every-loss)):

1. **Indexes.** Benchmark p50: Q2 push tokens 467 → 13 ms, Q3 preference 264 → 12.6 ms, Scheduler
   5.2 s → 19 ms. A full table scan over millions of rows becomes a B-tree lookup; the indexes are
   covering (`INCLUDE`) and partial (`WHERE`), so PostgreSQL answers from the index alone. The ~13 ms left
   per query is the cost of opening a connection (the queries themselves now take < 0.5 ms).
2. **Connection pool.** No TCP handshake + backend process fork + authentication per query:
   116 → 7 826 deliveries/s (×67). Best size here was 32: the benchmark has 16 worker threads + 1 scheduler,
   so with 32 connections no thread ever waits for one (pool 4: p99 41 ms, mostly waiting).
   HikariCP's rule of thumb (cores × 2 = 16 here) is a starting point; the right size has to be measured.
3. **Read replica.** Primary freed from reads: delivery p99 20.6 → 13.1 ms, Scheduler p50 9.4 → 3.8 ms
   (both with pool 10). No throughput gain, because primary, replica and benchmark share one laptop.
   Replication is asynchronous ⇒ lag ⇒ read-your-own-writes and all writes stay on the primary.
4. **Partitioning.** No gain on the hot path (the Scheduler now checks one small index per partition:
   p50 3.8 → 7.2 ms), but a one-day query reads one partition instead of the whole table, and 30-day
   retention becomes `DROP` of a partition instead of a large `DELETE` that leaves dead rows for VACUUM.

Order followed, as in lecture 7: indexes → pool → replicas → partitions. Sharding is not needed
(SIS #1: ~50 GB fits one primary).

## 2. Workload

| # | Query | Kind | Index |
|---|---|---|---|
| Q1 | user contact by `user_id` | read, every delivery | primary key |
| Q2 | active push tokens of a user | read, every delivery | `device (user_id) INCLUDE (platform, push_token) WHERE active` |
| Q3 | is `(user, category, channel)` enabled | read, every delivery | `UNIQUE preference (user_id, category, channel) INCLUDE (enabled)` |
| Q4 | template by `(template_id, channel, locale)` | read, every delivery | `UNIQUE template (template_id, channel, locale)` (natural key; 450 rows) |
| Q5 | Scheduler: claim ≤ 50 due notifications (`FOR UPDATE SKIP LOCKED`) | write, every 100 ms | `scheduled_notification (send_at) WHERE status = 'PENDING'` |
| Q6 | insert scheduled notification | write, 1 per 10 deliveries | — |
| Q7 | delete older than 30 days | write, daily | partitions (`DROP`) |
| Q8 | notifications of one day | read, rare | partitions (pruning) |

## 3. Run it

Requirements: Docker Desktop (≥ 4 GB memory), Maven, Java 21+.

```bash
docker compose up -d pg-primary pg-replica   # primary localhost:5432, replica localhost:5433
./sis3.sh lag                                # replica must show "streaming"
./sis3.sh all                                # whole experiment, ~10 min -> results/sis3/
```

Single steps: `./sis3.sh schema | seed | indexes | partition | retention | explain <name> | bench <name> [--pooled=true|false --pool-size=N --reads=primary|replica]`.
Smaller data set: `USERS=500000 ./sis3.sh all`.

The service itself with the PostgreSQL adapter:

```bash
mvn compile exec:java -Dstorage=postgres     # REST :8080, gRPC :9090
```

With `-Dstorage=postgres`, `PgPreferenceStore` replaces `InMemoryPreferenceStore` behind the same
`PreferenceStore` port, so the Dispatcher reads opt-outs from PostgreSQL. The other SIS #2 stores
(notification repository, idempotency keys, queue) stay in memory: in SIS #1 they belong to Cassandra,
Redis and Kafka, not to PostgreSQL.

`docker-compose.yml` also defines a PgBouncer service (port 6432, transaction mode). It is optional and
was **not** part of the measured runs; the measured pool is HikariCP.

## 4. What was added for SIS #3

```
docker-compose.yml              PostgreSQL primary + streaming replica (+ optional PgBouncer)
sis3.sh                         one command per experiment step
db/
  01_schema.sql                 naive schema (the BEFORE state)
  02_seed.sql                   ~10 M rows generated in SQL (generate_series)
  03_indexes.sql                indexes, one per query that needs one, with reasons
  04_partitioning.sql           scheduled_notification -> daily RANGE partitions
  05_retention.sql              DELETE vs DETACH + DROP PARTITION
  explain.sql                   EXPLAIN (ANALYZE, BUFFERS) of Q1–Q8
  docker/primary-init.sh        allows replication connections
src/main/java/kz/highload/notification/db/
  DbConfig.java                 URLs, pooled or not, pool size, reads on replica or primary
  Databases.java                writer() = primary, reader() = replica or primary; HikariCP or no pool
  PgPreferenceStore.java        PostgreSQL adapter for the PreferenceStore port (Q3)
  PgRecipientDirectory.java     Q1, Q2, Q4
  PgScheduleStore.java          Q5 (FOR UPDATE SKIP LOCKED), Q6
  DbBenchmark.java              the workload replay, p50/p95/p99 per query
NotificationNode.java           -Dstorage=postgres switches the adapter (one place, composition root)
pom.xml                         + postgresql, HikariCP, slf4j-nop
results/sis3/                   benchmark.md, explain-*.txt, retention.txt
docs/SIS3-report.md             full report: method, results, explanation of every gain and loss
```

Unchanged from SIS #2: REST/gRPC transport, `NotificationService`, `Dispatcher`, resilience. They only
know the interfaces, which is why the database could be added without touching them.

## 5. Limits of this measurement

* Primary, replica and benchmark share one laptop: the replica can only move load, not add capacity.
* Docker Desktop on macOS runs PostgreSQL in a VM; every query also crosses its port forwarding.
* 30-second runs have noise, so p95/p99 are compared rather than max values.
* Step 1 (no pool) logged failed connection attempts (`errors` in `benchmark.md`): opening and closing
  ~500 connections/s exhausts macOS's ephemeral ports (closed sockets stay in TIME_WAIT). Only successful
  queries are in the latencies; a 12 s re-run without a pool had no errors. One more argument for pooling.

Full list in the [report](docs/SIS3-report.md#8-threats-to-validity).