# Benchmark: REST/JSON vs gRPC/protobuf

Generated 2026-10-31T12:52:22.051522Z  
Java 22.0.2, Mac OS X aarch64, 8 CPUs  
Client and server in one JVM over localhost (no network latency): the numbers isolate protocol + serialization overhead.  
Warm-up 5000 req/protocol; 3 rounds x 5000 sequential req per payload, plus 10000 req at concurrency 32 per round; protocol order alternates every round.  
Notifications accepted during the run: 134200

## 1. Serialized payload size (body only)

| Message | JSON, bytes | protobuf, bytes | protobuf / JSON |
|---|---:|---:|---:|
| Request, typical (order status push) | 189 | 106 | 56% |
| Request, large (promo, 3 channels, 15 params) | 910 | 816 | 90% |
| Response 202 / SendNotificationResponse | 93 | 40 | 43% |

Typical JSON request:

```json
{"user_id":"user-1","category":"order_status","template_id":"order_delivered","params":{"eta_minutes":"12","courier_name":"Aidar","order_id":"100001"},"channels":["push"],"priority":"high"}
```

## 2. Bytes on the wire per request (body + headers + framing, typical payload)

Measured with a byte-counting TCP proxy over 1000 requests on a warm connection.

| Protocol | client -> server | server -> client | total |
|---|---:|---:|---:|
| REST | 367 | 207 | 574 |
| GRPC | 162 | 77 | 239 |

## 3. Latency, one request in flight (microseconds, client-side, end to end)

| Protocol | Payload | samples | p50 | p90 | p99 | p99.9 | max | mean |
|---|---|---:|---:|---:|---:|---:|---:|---:|
| REST | typical | 15000 | 111 | 134 | 184 | 685 | 7562 | 118 |
| REST | large | 15000 | 109 | 129 | 167 | 305 | 4382 | 113 |
| GRPC | typical | 15000 | 103 | 121 | 151 | 234 | 3409 | 103 |
| GRPC | large | 15000 | 99 | 111 | 130 | 200 | 3800 | 100 |

## 4. Concurrency 32 (typical payload)

CPU = process CPU time (client + server, same JVM) divided by requests.

| Protocol | throughput, req/s | p50, us | p99, us | p99.9, us | CPU per request, us |
|---|---:|---:|---:|---:|---:|
| REST | 33378 | 890 | 3763 | 6788 | 221.3 |
| GRPC | 53933 | 552 | 1688 | 19316 | 125.2 |

