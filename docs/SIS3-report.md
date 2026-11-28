# SIS #3 — Database tuning of the Notification Service

> **Numbers.** Benchmark results (section 5) are from the defence machine: MacBook Air, Apple M-series
> (8 cores), 8 GB RAM, macOS 27, PostgreSQL 16 primary + replica in Docker Desktop, Java 27 (compiled with
> `release 21`), `./sis3.sh all` on 27 Nov 2026 (`results/sis3/benchmark.md`). Single-query plan timings are in `results/sis3/explain-*.txt`.

## 1. What is tuned and why (link to SIS #1 and SIS #2)

SIS #1 split storage by access pattern: Redis (cache, idempotency keys), Cassandra (notification history),
Kafka (queues), and **PostgreSQL — users, devices, preferences, templates, scheduled notifications**
(~50 GB, *primary + 2 read replicas, no sharding*; "on cache miss: read replica"; Scheduler uses
`FOR UPDATE SKIP LOCKED`). SIS #2 implemented the service with every store mocked in memory behind
interfaces (ports & adapters).

SIS #3 builds that PostgreSQL part for real and tunes it. In the running service the change is one new adapter:
`PgPreferenceStore implements PreferenceStore`, switched on with `-Dstorage=postgres` in
`NotificationNode`; `Dispatcher` is unchanged because it only knows the interface. The other SIS #2 stores
(notification history, idempotency keys, queue) stay in memory: in SIS #1 they belong to Cassandra, Redis
and Kafka. The remaining workload queries (Q1, Q2, Q4–Q6) are implemented in `PgRecipientDirectory` and
`PgScheduleStore` and exercised by the benchmark.

### Workload

For every delivery the Dispatcher needs four look-ups; at the SIS #1 design peak of 35,000 deliveries/s
that is up to **140,000 reads/s** before the Redis cache (cache misses go to a replica).

| # | Query | Who | Kind | Frequency |
|---|---|---|---|---|
| Q1 | `app_user` by `user_id` (email, phone, locale) | Dispatcher | read | every delivery |
| Q2 | active push tokens of the user (`device`) | Dispatcher | read | every delivery |
| Q3 | is `(user, category, channel)` enabled (`preference`) | Dispatcher → `PreferenceStore` | read | every delivery |
| Q4 | template body by `(template_id, channel, locale)` | Dispatcher | read | every delivery |
| Q5 | claim ≤ 50 due scheduled notifications, mark QUEUED | Scheduler | write | every 100 ms |
| Q6 | insert a scheduled notification | API (`send_at` in future) | write | 1 per 10 deliveries |
| Q7 | delete notifications older than 30 days | retention job | write | daily |
| Q8 | count notifications of one past day | support / analytics | read | rare |

## 2. Setup

* `docker-compose.yml`: `pg-primary` (:5432), `pg-replica` (:5433, created with `pg_basebackup -R`,
  asynchronous streaming replication), optional `pgbouncer` (:6432, transaction mode; defined but not used in the measured runs).
* Data (`db/02_seed.sql`, generated in SQL, random): 1 M users, 1.5 M devices, ~2 M preference rows,
  450 templates, ~5 M scheduled notifications (30 days back, 2 days ahead, 50 k due now), ≈ 1.3 GB.
* Benchmark `kz.highload.notification.db.DbBenchmark`: 16 Dispatcher threads + 1 Scheduler thread,
  10 s warm-up (discarded), 30 s measured, nearest-rank p50/p95/p99, every query timed separately
  including `getConnection()` (what the application really waits for).
* Method: **one change per step**, the same benchmark after each, plans saved with
  `EXPLAIN (ANALYZE, BUFFERS)` (`results/sis3/explain-*.txt`).

## 3. Schema

The BEFORE schema (`db/01_schema.sql`) is the first version a developer would write: a primary key on
every table, nothing else. Notable choices:

* `preference` stores only deviations from the default (opt-outs) → no row = enabled; 13 % of the
  15 M possible combinations are stored.
* `device` is a separate table (1..N per user), `params` is `jsonb` (read whole, never filtered).
* `scheduled_notification.status` drives the Scheduler (`PENDING → QUEUED → SENT`).

## 4. Changes

| Step | Change | Files |
|---|---|---|
| 0 | baseline: naive schema, new connection per query, all on primary | `01_schema.sql` |
| 1 | indexes (below) | `03_indexes.sql` |
| 2 | HikariCP pool, sizes 4 / 10 / 32 | `Databases.java` |
| 3 | Dispatcher reads (Q1–Q4) → replica, writes stay on primary | `DbConfig.readsOnReplica` |
| 4 | `scheduled_notification` partitioned by day on `send_at` | `04_partitioning.sql` |

Indexes:

| Index | For | Why this shape |
|---|---|---|
| `device (user_id) INCLUDE (platform, push_token) WHERE active` | Q2 | equality column; **partial** (inactive phones excluded); **covering** → Index Only Scan |
| `UNIQUE preference (user_id, category, channel) INCLUDE (enabled)` | Q3 | exact lookup, covering; UNIQUE also forbids duplicate settings |
| `UNIQUE template (template_id, channel, locale)` | Q4 | natural key; speed gain is negligible (450 rows) |
| `scheduled_notification (send_at) WHERE status = 'PENDING'` | Q5 | **partial**: only PENDING rows (~7 % of the table); already sorted → `ORDER BY send_at LIMIT 50` reads 50 entries |
| (none) | Q1 | primary key already serves it |

## 5. Results

`results/sis3/benchmark.md`, latency in ms. "Delivery" = Q1+Q2+Q3+Q4 for one notification, end to end.

| Step | deliveries/s | delivery p50 | p95 | p99 | Q5 scheduler p50 | Q5 p95 | Q5 p99 |
|---|---:|---:|---:|---:|---:|---:|---:|
| 0 baseline | 20 | 807 | 1 153 | 1 251 | 5 198 | 9 381 | 9 381 |
| 1 + indexes (still no pool) | 116 | 53.9 | 101.5 | 148.2 | 19.1 | 84.9 | 167.9 |
| 2 + HikariCP pool 4 | 4 462 | 0.80 | 18.63 | 41.36 | 10.6 | 50.8 | 87.3 |
| 2 + HikariCP pool 10 | 6 464 | 1.38 | 7.77 | 20.60 | 9.35 | 29.1 | 45.9 |
| 2 + HikariCP pool 32 | **7 826** | 1.72 | **2.55** | **3.95** | 4.57 | 12.7 | 27.4 |
| 3 + reads on replica (pool 10) | 6 071 | 1.55 | 7.03 | 13.05 | **3.77** | 12.9 | 136.8 |
| 4 + partitioning (pool 10, replica) | 5 005 | 1.78 | 8.43 | 15.57 | 7.22 | 27.1 | 138.6 |

Per query, step 0 → step 1 (p50): Q2 push tokens 466.9 → 13.1 ms, Q3 preference 263.9 → 12.6 ms,
Q1 (already indexed by PK) 30.0 → 13.5 ms, Q4 (450-row table) 25.7 → 11.5 ms.

Single-query plans, `EXPLAIN (ANALYZE, BUFFERS)` on the defence machine (`results/sis3/explain-*.txt`).
"Indexed" is measured right before partitioning (warm cache); right after creating the indexes the same
queries took 0.1–0.5 ms (cold cache).

| Query | Before (step 0) | Indexed | Partitioned | Plan change |
|---|---:|---:|---:|---|
| Q2 push tokens | 94.6 ms | 0.057 ms | 1.6 ms | Seq Scan → **Index Only Scan** |
| Q3 preference | 1 237.1 ms | 0.031 ms | 0.46 ms | Seq Scan → **Index Only Scan** |
| Q4 template (450 rows) | 3.7 ms | 0.040 ms | 0.81 ms | Seq Scan → Index Scan (gain is mostly cache) |
| Q5 scheduler claim 50 | 1 653.4 ms | 2.75 ms | 9.37 ms | Seq Scan + Sort → Index Scan on partial index; partitioned: Merge Append over all partitions |
| Q8 one past day | 611–1 980 ms | — | **167 ms** | full scan → **partition pruning** (1 partition read) |
| Q7 delete > 29 days | 10–17 s | — | **0.34 s** | whole-table scan → only the old partitions |

Q1–Q4 "Partitioned" values are higher only because copying 5 M rows into the partitions evicted the
cache right before that measurement (same Index Scan plans); the benchmark in the table above is the
fair comparison for the hot path.

Retention, one day of data (`results/sis3/retention.txt`): `DELETE` 37 793 rows **252 ms** (plus WAL for
every row and dead tuples for VACUUM) vs `DETACH PARTITION` 16.5 ms + `DROP TABLE` 11.4 ms = **≈ 28 ms**,
nothing left for VACUUM.

## 6. Explanation of every gain (and every loss)

**Step 1 — indexes: delivery p50 807 → 54 ms, 20 → 116 deliveries/s.** Without an index, "devices of
user u-42" must read every page of `device` and throw away 1.5 M rows to find ~1 (Seq Scan).
A B-tree on `user_id` goes root → leaf in 3–4 page reads: O(log n) instead of O(n). The indexes are
*covering* (`INCLUDE`), so the heap is not visited at all (Index Only Scan; possible because VACUUM keeps
the visibility map up to date). Q5 also loses its Sort: the partial index is already ordered by `send_at`
(5.2 s → 19 ms). After this step every query costs ~12–13 ms no matter which table it reads — that is no
longer the query, it is **opening a connection**.
**Cost:** every INSERT/UPDATE now also updates the indexes (write amplification); the four indexes
take ≈ 0.2 GB (sizes printed by `03_indexes.sql`). Accepted: the workload is read-heavy.
**Side effect seen in this step:** the run logged errors (58 k failed attempts) while the successful
queries were measured. The likely cause: without a pool every query opens and closes a TCP connection (~500/s here); each
closed client socket stays in TIME_WAIT for ~30 s on macOS and keeps its ephemeral port, so the OS runs
out of local ports and new connections are refused. Failed attempts return immediately, which is why the
error count is high. Consistent with this, a short 12-second no-pool re-run (≈ 6 k connections, below the
~16 k ephemeral ports) produced no errors: the failures appear only once closed connections accumulate. This is one more reason for pooling: connection churn exhausts OS resources,
not only database CPU.

**Step 2 — connection pool: p50 54 → 0.8–1.7 ms, 116 → 7 826 deliveries/s (×67).** Without a pool each
query opens a TCP connection, PostgreSQL **forks a new backend process**, runs authentication, the query,
then tears it all down — ~12 ms, while the query itself takes ~0.03 ms. HikariCP keeps connections open
and lends them (`close()` returns the connection to the pool instead of closing it).
**Pool size sweep (4 / 10 / 32):** 4 under-utilises the database (threads queue for a connection: p99
41 ms); 10 is better; 32 is best here (7 826/s, p99 3.95 ms). The benchmark has 16 worker threads + 1
scheduler, so with 32 connections no thread ever waits for one, and each query is so short (< 1 ms) that
the 8 cores are not saturated. HikariCP's rule of thumb `connections ≈ cores × 2 + effective spindles`
(≈ 16 here) is a starting point, not an answer: **the right pool size depends on the workload and the
hardware and must be measured.** Little's law: in-flight requests = throughput × latency; a pool smaller
than the in-flight demand makes threads wait for a connection, while a pool far larger than the cores can
serve only moves the waiting into the database (context switches, lock contention).

**Step 3 — reads on the replica: delivery p99 20.6 → 13.1 ms, Scheduler p50 9.4 → 3.8 ms (pool 10 vs pool 10).**
Q1–Q4 now go to the replica, so the primary's CPU serves only writes, and the write path (Q5/Q6) gets
faster in the median. Throughput did **not** grow (6 464 → 6 071/s) because primary, replica and the
benchmark share one laptop (the Docker Desktop VM): total capacity is unchanged, the replica
also has to replay every write (WAL), and there are now two pools (20 connections). On separate machines
a replica *adds* CPU and memory — the reason SIS #1 plans two replicas. The Q5 p99 outlier (137 ms) is most likely
a few slow claims while both servers competed for the same CPUs.
**Trade-off: replication lag.** Replication is asynchronous; a preference changed a few ms ago may not be
visible yet on the replica. Acceptable for Q1–Q4 (SIS #1 already accepts staleness through the Redis
cache), but **not** for read-your-own-writes: Q5/Q6 and anything a client reads right after writing stay
on the primary (`Databases.writer()`). Lag is checked with `./sis3.sh lag` (`pg_stat_replication`).

**Step 4 — partitioning: no gain on the hot path, large gain on whole-table operations.**
* Hot path slightly slower (6 071 → 5 005/s; Q5 p50 3.8 → 7.2 ms): the Scheduler query now probes one
  small partial index per partition (Merge Append over ~40 daily partitions; planning cost grows with the number of partitions), and every
  INSERT is routed to its partition. Fix if needed: bound the search
  (`send_at > now() - interval '1 day'`) so old partitions are pruned, or use fewer, larger partitions.
* Q8 (one day): the planner reads only the matching partition (**partition pruning**): 611–1 980 ms → 167 ms.
* Q7 (30-day retention): on the plain table the `DELETE` scanned all 5 M rows (10–17 s), wrote WAL
  for every deleted row and left dead tuples for VACUUM; on the partitioned table it touches only the old
  partitions (0.34 s), and dropping a whole day is `DETACH PARTITION` + `DROP TABLE` ≈ 28 ms instead of a
  252 ms `DELETE`, with nothing left behind (`results/sis3/retention.txt`).
* The PRIMARY KEY had to become `(id, send_at)`: every unique constraint must include the partition key.
* Lecture 7 order of escalation was followed: indexes → pool → replicas → partitions. Sharding is not
  needed (SIS #1: ~50 GB fits one primary).

## 7. PgBouncer (optional, not benchmarked)

`pgbouncer` in transaction mode lets many application instances (SIS #1: 12 API pods and 14 sender pods, each
with its own pool) share a small number of real PostgreSQL backends. In transaction mode a server connection
may change between transactions, so session state (server-side prepared statements, `SET`, advisory
locks) is not kept: with pgjdbc use `?prepareThreshold=0` when connecting through port 6432.

## 8. Threats to validity

* Primary, replica and the benchmark share one machine: the replica cannot add capacity here, only
  move load; absolute numbers are laptop numbers.
* On macOS, Docker Desktop runs PostgreSQL inside a Linux VM: every query also crosses the VM's
  port forwarding, and the VM gets only the CPU/RAM set in Docker Desktop.
* Uniformly random users: no hot keys, a cold-ish cache (1.3 GB of data vs 256 MB `shared_buffers`; the
  OS page cache holds the rest).
* 30-second runs on a shared machine have noise: compare p95/p99 across steps, not single max values.
* In the pooled steps Q6 inserts due rows (~500–780/s) faster than the Scheduler claims them
  (≤ 50 per 100 ms), so the backlog grows during a run, as it would with an under-provisioned Scheduler.

## 9. Reproduce

```bash
docker compose up -d pg-primary pg-replica   # primary + replica
./sis3.sh all                  # schema, seed, every step with plans and benchmark (~10 min)
# or step by step: ./sis3.sh schema | seed | explain <name> | bench <name> [--pooled=..] | indexes | partition | retention
mvn compile exec:java -Dstorage=postgres     # the service itself with PgPreferenceStore
```