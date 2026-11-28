# SIS #2 — Notification Service: protocol implementation

Backend for Highloaded Environment · Fall 2026

Implementation of the **Notification Service** designed in SIS #1, in **Java 21**.

* **Chosen protocol (from SIS #1): REST/JSON over HTTP/1.1.**
* **Comparison baseline: gRPC/protobuf over HTTP/2** — the same service exposed a second time.
* Both protocols have **idempotency, timeouts and retries**, implemented once and shared.
* Measurements of **latency and payload size**: [`results/benchmark.md`](../results/benchmark.md).
* Redis, Kafka, Cassandra and the external providers (APNs/FCM, SES, Twilio) are **mocked in memory**
  behind interfaces, so each can be swapped for the real thing without touching the logic.

> Note on the task wording: the task says "measure against a REST/JSON baseline". In SIS #1 REST *was* the
> justified protocol, so here the roles are swapped (agreed with the instructor): REST is the implementation,
> gRPC is the baseline, and this README argues with numbers why REST stays the right choice.

---

## 1. Quick start

```bash
mvn test                       # 34 tests: idempotency, retries, timeouts, both protocols
mvn compile exec:java          # starts the node: REST :8080, gRPC :9090
mvn compile exec:java -Dexec.mainClass=kz.highload.notification.bench.ProtocolBenchmark
                               # benchmark -> results/benchmark.md (~2 min)
```

Benchmark options: `-Dexec.args="--warmup=5000 --requests=5000 --concurrency=32 --rounds=3"`.

Try it by hand:

```bash
# 1st call -> 202, new notification
curl -i -X POST localhost:8080/v1/notifications \
  -H 'Content-Type: application/json' -H 'Idempotency-Key: order-9812-delivered' \
  -d '{"user_id":"u-42","category":"order_status","template_id":"order_delivered",
       "params":{"order_id":"9812"},"channels":["push","email"],"priority":"high"}'
# HTTP/1.1 202 Accepted
# {"notification_id":"3cc87d64-...","status":"QUEUED","replayed":false}

# same call again (a client retry) -> SAME id, replayed=true, nothing sent twice
# same key with a different body  -> 409 idempotency_conflict
# missing key / bad enum          -> 400 validation_failed with the list of problems

curl localhost:8080/v1/notifications/3cc87d64-...
# {"notification_id":"3cc87d64-...","status":"SENT","deliveries":{"email":"SENT","push":"SENT"}}

# the same through gRPC
grpcurl -plaintext -proto src/main/proto/notification.proto \
  -H 'idempotency-key: order-9812-delivered' \
  -d '{"user_id":"u-42","category":"order_status","template_id":"order_delivered","channels":["CHANNEL_PUSH"],"priority":"PRIORITY_HIGH"}' \
  localhost:9090 notification.v1.NotificationService/SendNotification
```

---

## 2. How it works

### 2.1 Components

One business core, two protocol adapters (ports & adapters). Because both protocols call the **same**
`NotificationService`, the benchmark compares only transport + serialization, not two different programs.

```mermaid
flowchart LR
    subgraph callers[Internal services: Auth, Order, Payment, Marketing]
        RC[RestNotificationClient<br/>timeout + retry + Idempotency-Key]
        GC[GrpcNotificationClient<br/>deadline + retry + idempotency-key metadata]
    end

    RC -- "HTTP/1.1 + JSON<br/>POST /v1/notifications" --> RS[RestServer<br/>JDK HttpServer, virtual threads]
    GC -- "HTTP/2 + protobuf<br/>SendNotification" --> GS[GrpcServer<br/>Netty, virtual threads]

    RS --> SVC
    GS --> SVC

    subgraph core[core - protocol independent]
        SVC[NotificationService<br/>validate → dedupe → save → enqueue → 202]
        IDS[(IdempotencyStore<br/>mock of Redis SET NX, TTL 24h)]
        REPO[(NotificationRepository<br/>mock of Cassandra)]
        Q[[NotificationQueue<br/>mock of Kafka notif.high / notif.low]]
        SVC --> IDS
        SVC --> REPO
        SVC --> Q
    end

    Q --> D[Dispatcher<br/>HIGH first, preferences]
    D --> SP[ChannelSender push]
    D --> SE[ChannelSender email]
    D --> SS[ChannelSender sms]
    SP -- "timeout 2 s + retry" --> P1[APNs / FCM mock]
    SE -- "timeout 2 s + retry" --> P2[SES mock]
    SS -- "timeout 2 s + retry" --> P3[Twilio mock]
    SP & SE & SS -. "after last retry" .-> DLQ[(Dead letter queue)]
    SP & SE & SS -- "SENT / FAILED" --> REPO
```

| SIS #1 component | Here | Class |
|---|---|---|
| Redis `idem:{key}` SET NX, TTL 24 h | `ConcurrentHashMap.compute` with expiry | `InMemoryIdempotencyStore` |
| Kafka `notif.high` / `notif.low` | two `DelayQueue`s, HIGH drained first, bounded | `InMemoryNotificationQueue` |
| Cassandra notification history | `ConcurrentHashMap` | `InMemoryNotificationRepository` |
| Scheduler (`send_at`) | `DelayQueue` holds the item until `send_at` | `QueuedNotification` |
| Channel topics + sender pools (bulkhead) | one queue + semaphore per channel | `ChannelSender` |
| APNs/FCM, SES, Twilio | configurable latency / failure rate | `SimulatedProvider` |
| Kafka DLQ | in-memory list | `DeadLetterQueue` |

### 2.2 Accept path (happy path)

```mermaid
sequenceDiagram
    autonumber
    participant C as Order service (client)
    participant API as REST / gRPC adapter
    participant S as NotificationService
    participant I as IdempotencyStore
    participant R as Repository
    participant Q as Queue

    C->>API: POST /v1/notifications<br/>Idempotency-Key: order-9812-delivered
    API->>S: accept(key, request)
    S->>S: validate (all errors at once)
    S->>I: putIfAbsent(key, {newId, request})
    I-->>S: empty → key was free, we own it
    S->>R: save(ACCEPTED)
    S->>Q: offer(id, priority, readyAt)
    Q-->>S: true
    S->>R: ACCEPTED → QUEUED
    S-->>API: {id, QUEUED, replayed=false}
    API-->>C: 202 Accepted (≈0.3 ms on localhost)
    Note over Q: Dispatcher sends asynchronously,<br/>the caller never waits for providers
```

### 2.3 Why idempotency is needed: timeout → retry → no duplicate

This is exactly what `ProtocolContractTest.timeoutThenRetryDoesNotCreateDuplicate` reproduces for both protocols.

```mermaid
sequenceDiagram
    autonumber
    participant C as Client (timeout 200 ms in test, 1 s in prod)
    participant S as Server
    participant I as IdempotencyStore

    C->>S: attempt 1, key=payment-77-ok
    S->>I: putIfAbsent → stored (id=A)
    Note over S: server is slow (500 ms)…
    C--xC: timeout! Did it arrive? Client cannot know
    C->>C: backoff with jitter
    C->>S: attempt 2, SAME key, SAME body
    S->>I: putIfAbsent → already has id=A
    S-->>C: 202 {id=A, replayed=true}
    Note over C,S: user gets ONE notification, not two
```

Edge cases handled in `NotificationService`:

| Situation | Result |
|---|---|
| New key | create, enqueue, `202 replayed=false` |
| Same key, same body | same `notification_id`, `202 replayed=true`, not enqueued again |
| Same key, different body | `409 Conflict` / `ALREADY_EXISTS` (client bug) |
| Two identical requests at the same moment | atomic `compute`: exactly one wins (test with 50 threads) |
| Queue full | key and record **rolled back**, `503 + Retry-After: 1` / `UNAVAILABLE` — so the retry is processed as new, not "replayed" into nothing |

### 2.4 Timeouts and retries

```mermaid
flowchart TD
    A[send attempt n] --> B{result}
    B -- 2xx --> OK[return result + attempts]
    B -- "400 / 404 / 409<br/>INVALID_ARGUMENT, ALREADY_EXISTS, NOT_FOUND" --> P[ApiException<br/>permanent: never retried]
    B -- "timeout, connection refused/reset,<br/>5xx, 429 / UNAVAILABLE,<br/>DEADLINE_EXCEEDED, RESOURCE_EXHAUSTED" --> T{n < maxAttempts?}
    T -- no --> E[RetriesExhaustedException]
    T -- yes --> W["sleep max(Retry-After, random(0, min(cap, base·2^(n-1))))"]
    W --> A2[attempt n+1 with the SAME Idempotency-Key] --> B
```

| Where | Setting | Why |
|---|---|---|
| Client connect timeout | 500 ms | unreachable server is detected fast |
| Client per-attempt timeout (REST `HttpRequest.timeout`, gRPC deadline) | 1 s | API target is p99 < 100 ms; 1 s = clearly broken |
| Client retries | 3 attempts, base 50 ms, cap 1 s, full jitter | worst case ~3–4 s, fine for a caller serving a user |
| Provider call timeout (`TimeLimiter`) | 2 s | SIS #1; a hanging provider must not pile up threads (Little's law) |
| Provider retries | 5 attempts, 1-2-4-8-16 s + jitter, then DLQ | SIS #1 |
| Server Retry-After on overload | 1 s | the client waits at least this long |

gRPC's built-in retry is turned off (`disableRetry()`): both clients go through the same `RetryExecutor`,
otherwise the comparison would not be fair.

### 2.5 Notification lifecycle

```mermaid
stateDiagram-v2
    [*] --> ACCEPTED: saved, key reserved
    ACCEPTED --> QUEUED: put into notif.high / notif.low
    ACCEPTED --> [*]: queue full → rolled back, 503
    QUEUED --> SENT: provider accepted (≥1 channel)
    QUEUED --> SKIPPED: user opted out (LOW only, OTP ignores opt-outs)
    QUEUED --> FAILED: all retries failed → DLQ
    SENT --> DELIVERED: provider receipt (webhook, out of scope)
```

---

## 3. Measurements: REST/JSON vs gRPC

Full report: [`results/benchmark.md`](../results/benchmark.md). Setup: client and server in one JVM over
localhost, 2 CPUs, Java 21; warm-up 5 000 requests per protocol, 3 rounds × 5 000 sequential requests per
payload + 10 000 requests at concurrency 32; protocol order alternates every round; GC before every phase.

```mermaid
flowchart LR
    B[ProtocolBenchmark] -->|RestNotificationClient| R[RestServer]
    B -->|GrpcNotificationClient| G[GrpcServer]
    B -->|"same clients through<br/>ByteCountingProxy (TCP relay that counts bytes)"| X[proxy] --> R & G
    R & G --> S[one NotificationService]
```

### 3.1 Payload size (serialized body)

| Message | JSON | protobuf | protobuf / JSON |
|---|---:|---:|---:|
| Request, typical (order status push, 3 params) | 189 B | 106 B | 56% |
| Request, large (promo, 3 channels, 15 params) | 910 B | 816 B | 90% |
| Response 202 | 93 B | 40 B | 43% |

### 3.2 Bytes on the wire per request (body + headers + framing)

| Protocol | request | response | total |
|---|---:|---:|---:|
| REST/JSON, HTTP/1.1 | 370 B | 207 B | **577 B** |
| gRPC, HTTP/2 | 200 B | 111 B | **311 B** |

### 3.3 Latency, one request in flight (µs)

| Protocol | Payload | p50 | p90 | p99 | p99.9 |
|---|---|---:|---:|---:|---:|
| REST | typical | 297 | 558 | 3 213 | 8 105 |
| gRPC | typical | 236 | 429 | 1 873 | 6 394 |
| REST | large | 250 | 416 | 1 561 | 5 234 |
| gRPC | large | 222 | 341 | 914 | 5 798 |

### 3.4 Concurrency 32 (typical payload)

| Protocol | throughput | p50 | p99 | p99.9 | CPU / request (client+server) |
|---|---:|---:|---:|---:|---:|
| REST | **9 205 req/s** | 3.2 ms | **10.8 ms** | **26 ms** | **221 µs** |
| gRPC | 6 731 req/s | 2.6 ms | 58.4 ms | 266 ms | 283 µs |

### 3.5 What the numbers say

1. **Size:** protobuf halves a *small* message (no field names, varints), but on a large one the gain
   is only 10% — there the bytes are string values, which protobuf does not compress.
2. **Wire:** gRPC sends ~46% fewer bytes, mostly thanks to **HPACK** header compression of HTTP/2
   (HTTP/1.1 repeats `Content-Type`, `Idempotency-Key`, `Host`… as text on every request).
3. **One request in flight:** gRPC is faster by **~60 µs at p50**. Our NFR budget is **100 ms at p99**,
   so the difference is **0.06%** of the budget. A real network hop inside a data centre (~0.5 ms RTT) and the
   Kafka write with `acks=all` (milliseconds) dominate it completely.
4. **Under concurrency** the default gRPC setup did *worse* here: one `ManagedChannel` = one HTTP/2
   connection, so all 32 in-flight calls are multiplexed through one TCP connection and one Netty event
   loop, while the HTTP/1.1 client spreads them over a pool of connections. On 2 CPUs this shows as a heavy
   tail (p99.9 266 ms). It can be fixed (a pool of channels, tuning flow-control windows), but that is extra
   engineering that REST does not need.
5. **Measurement lesson:** the first REST runs showed **48 ms per request**. Cause: the JDK `HttpServer`
   keeps Nagle's algorithm on; it writes headers and body in two TCP segments, Nagle waits for the ACK of
   the first, and the client delays that ACK by ~40 ms. Setting `sun.net.httpserver.nodelay=true`
   (`RestServer`) brought it to ~0.3 ms. Netty sets `TCP_NODELAY` itself.

### 3.6 Scaled to the SIS #1 peak (17 500 req/s)

| | REST/JSON | gRPC |
|---|---:|---:|
| Network, ingest | 17 500 × 577 B ≈ **10 MB/s (81 Mbit/s)** | 17 500 × 311 B ≈ 5.4 MB/s (44 Mbit/s) |
| Share of one 10 Gbit/s NIC | 0.8% | 0.4% |
| Added latency vs budget (p99 < 100 ms) | — | −0.06 ms |

Both are negligible. The protocol is **not** the bottleneck of this service; Kafka, Cassandra and the
external providers are.

---

## 4. Why REST stays the choice (justification)

| Criterion | REST/JSON | gRPC | Matters here because |
|---|---|---|---|
| Latency | +0.06 ms p50 | best | API answers 202 after enqueue; budget is 100 ms |
| Payload / bandwidth | 577 B/req | 311 B/req | 81 vs 44 Mbit/s at peak — both tiny |
| Throughput under load (default setup) | better | single HTTP/2 connection bottleneck | no tuning needed |
| API Gateway / load balancing | any L4/L7 LB, per-request balancing | needs HTTP/2-aware L7 LB (Envoy) or client-side LB; with L4, one long connection pins a client to **one** of 12 pods | SIS #1 puts every call behind an API Gateway |
| Retry semantics | standard: `503 + Retry-After`, `429`, `409`, IETF `Idempotency-Key` header | status codes + metadata, conventions only | correct retries are a core NFR |
| Debugging / ops | `curl`, readable logs | `grpcurl` + `.proto` | on-call engineers, other teams |
| Clients | any language, no codegen | needs generated stubs per language | Auth, Order, Payment, Marketing are different teams |
| Streaming | not needed | strong point of gRPC | in-app inbox is out of scope; nothing is pushed to callers |
| Server push (WebSocket / SSE) | not needed | — | callers send, they never subscribe |

**Conclusion:** gRPC wins on bytes and on microseconds, but this API is asynchronous, low-volume per call
and sits behind an API Gateway, so those wins are invisible to users, while REST's operational simplicity is
not. gRPC would be the right call for chatty synchronous service-to-service paths (many calls per user
request), streaming, or bandwidth-constrained mobile clients.

### Threats to validity (honest limits)

* Client and server share one JVM and 2 CPUs: no real network, client CPU competes with server CPU.
* Different server stacks: JDK `HttpServer` (REST) vs Netty (gRPC) — a real deployment would use
  Spring/Netty for REST too. The comparison is "two common default stacks", not "pure wire formats".
* Default gRPC client (one channel). A tuned channel pool would improve gRPC's concurrent numbers.
* "typical" and "large" rows should be compared **between protocols**, not with each other
  (they run at different points of a round).
* The measured run used the libraries available offline in the build sandbox (gRPC 1.41, protobuf 3.21,
  Jackson 2.14); `pom.xml` pins current versions. The API used is the same in both.

---

## 5. Project layout

```
src/main/proto/notification.proto          gRPC contract (mirrors the REST API 1:1)
src/main/java/kz/highload/notification/
├── NotificationApplication.java           main: REST :8080 + gRPC :9090
├── NotificationNode.java / NodeConfig     composition root, explicit wiring (no DI framework)
├── domain/        NotificationRequest, Notification, statuses — know nothing about protocols
├── core/          NotificationService + ports (IdempotencyStore, Repository, Queue) + in-memory mocks
├── resilience/    RetryPolicy, RetryExecutor, TimeLimiter, TransientFailureException
├── delivery/      Dispatcher, ChannelSender (bulkhead), SimulatedProvider, DeadLetterQueue
├── transport/rest JDK HttpServer adapter, DTOs, JsonCodec, RestMapper
├── transport/grpc gRPC adapter, idempotency-key interceptor, ProtoMapper
├── client/        RestNotificationClient, GrpcNotificationClient (one NotificationClient interface)
└── bench/         ProtocolBenchmark, ByteCountingProxy, LatencyStats, BenchmarkReport
src/test/java/...  34 tests (results/tests.txt)
```

### Tests

| Test | Proves |
|---|---|
| `ProtocolContractTest` (×2: REST and gRPC) | replay on repeated key; 409 on reused key; retry after 503/UNAVAILABLE with same key; **timeout → retry → no duplicate**; 400 not retried; gives up after 3 attempts when server is down |
| `NotificationServiceTest` | idempotency rules, rollback when queue is full, 50 concurrent identical requests → 1 notification |
| `RetryPolicyTest`, `RetryExecutorTest` | backoff bounds, jitter range, only transient errors retried, Retry-After honoured |
| `DispatcherTest` | provider recovers after 503s; hanging provider → timeout → FAILED + DLQ; slow push does not block email (bulkhead); opt-out skips promo but not transactional |
| `InMemoryNotificationQueueTest` | HIGH overtakes LOW; `send_at` delays; bounded capacity |

### Design choices worth knowing

* **Virtual threads** (Java 21) for both servers and the senders: blocking, readable code without tuning thread pools.
* **JDK `HttpServer` + `HttpClient`** instead of Spring: every step of the request path is visible and explainable.
* **Records** for all data; immutable `Notification` updated via `repository.update(id, fn)` (atomic).
* **Explicit `@JsonProperty`** names: renaming a Java field cannot silently break the wire contract.
* Null JSON fields are omitted and unknown fields ignored — the same compatibility rules protobuf has.