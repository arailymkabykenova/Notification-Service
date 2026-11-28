
### 0-baseline
2026-11-27T23:16:56, pool=none (new connection per query), reads=primary, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 596 | 20 | 30.03 | 70.79 | 92.60 | 125.16 |
| Q2 push tokens of user | 596 | 20 | 466.87 | 701.82 | 824.52 | 894.24 |
| Q3 preference check | 596 | 20 | 263.90 | 491.23 | 536.56 | 619.94 |
| Q4 template | 596 | 20 | 25.71 | 64.77 | 83.56 | 105.70 |
| Q5 scheduler claim 50 (write) | 4 | 0 | 5197.99 | 9381.48 | 9381.48 | 9381.48 |
| Q6 insert scheduled (write) | 64 | 2 | 29.72 | 78.45 | 100.70 | 100.70 |
| = one delivery (Q1+Q2+Q3+Q4) | 596 | 20 | 807.18 | 1152.53 | 1250.63 | 1305.76 |

### 1-indexes
2026-11-27T23:18:02, pool=none (new connection per query), reads=primary, 16 threads + 1 scheduler, 30 s, errors: 58234

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 3507 | 117 | 13.46 | 39.65 | 74.42 | 1306.06 |
| Q2 push tokens of user | 3493 | 116 | 13.07 | 33.57 | 51.30 | 1076.01 |
| Q3 preference check | 3482 | 116 | 12.60 | 29.91 | 46.22 | 830.84 |
| Q4 template | 3475 | 116 | 11.53 | 24.17 | 37.63 | 1309.23 |
| Q5 scheduler claim 50 (write) | 105 | 4 | 19.11 | 84.91 | 167.86 | 199.91 |
| Q6 insert scheduled (write) | 347 | 12 | 14.23 | 69.58 | 139.03 | 355.24 |
| = one delivery (Q1+Q2+Q3+Q4) | 3475 | 116 | 53.93 | 101.47 | 148.22 | 1356.50 |

### 2-pool-4
2026-11-27T23:18:48, pool=HikariCP(4), reads=primary, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 133857 | 4462 | 0.20 | 8.64 | 29.63 | 208.25 |
| Q2 push tokens of user | 133857 | 4462 | 0.19 | 0.52 | 15.74 | 135.42 |
| Q3 preference check | 133857 | 4462 | 0.19 | 0.48 | 15.18 | 232.90 |
| Q4 template | 133857 | 4462 | 0.18 | 0.35 | 15.38 | 170.53 |
| Q5 scheduler claim 50 (write) | 257 | 9 | 10.62 | 50.79 | 87.27 | 165.58 |
| Q6 insert scheduled (write) | 13386 | 446 | 0.46 | 10.48 | 34.22 | 150.20 |
| = one delivery (Q1+Q2+Q3+Q4) | 133857 | 4462 | 0.80 | 18.63 | 41.36 | 233.48 |

### 2-pool-10
2026-11-27T23:19:31, pool=HikariCP(10), reads=primary, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 193911 | 6464 | 0.35 | 1.69 | 13.15 | 89.28 |
| Q2 push tokens of user | 193911 | 6464 | 0.34 | 0.57 | 5.76 | 79.12 |
| Q3 preference check | 193911 | 6464 | 0.34 | 0.57 | 5.55 | 77.76 |
| Q4 template | 193911 | 6464 | 0.33 | 0.54 | 6.03 | 76.42 |
| Q5 scheduler claim 50 (write) | 266 | 9 | 9.35 | 29.13 | 45.94 | 60.01 |
| Q6 insert scheduled (write) | 19393 | 646 | 1.05 | 3.24 | 12.81 | 68.07 |
| = one delivery (Q1+Q2+Q3+Q4) | 193911 | 6464 | 1.38 | 7.77 | 20.60 | 108.40 |

### 2-pool-32
2026-11-27T23:20:14, pool=HikariCP(32), reads=primary, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 234787 | 7826 | 0.43 | 0.69 | 1.16 | 16.10 |
| Q2 push tokens of user | 234787 | 7826 | 0.43 | 0.68 | 1.10 | 27.36 |
| Q3 preference check | 234787 | 7826 | 0.43 | 0.68 | 1.09 | 27.22 |
| Q4 template | 234787 | 7826 | 0.42 | 0.66 | 1.01 | 27.32 |
| Q5 scheduler claim 50 (write) | 283 | 9 | 4.57 | 12.72 | 27.37 | 29.49 |
| Q6 insert scheduled (write) | 23477 | 783 | 1.72 | 5.33 | 8.42 | 22.11 |
| = one delivery (Q1+Q2+Q3+Q4) | 234787 | 7826 | 1.72 | 2.55 | 3.95 | 33.39 |

### 3-replica
2026-11-27T23:20:58, pool=HikariCP(10), reads=replica, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 182144 | 6071 | 0.39 | 4.28 | 9.70 | 48.21 |
| Q2 push tokens of user | 182144 | 6071 | 0.37 | 0.79 | 3.64 | 49.34 |
| Q3 preference check | 182144 | 6071 | 0.37 | 0.80 | 3.75 | 44.75 |
| Q4 template | 182144 | 6071 | 0.35 | 0.62 | 3.39 | 28.61 |
| Q5 scheduler claim 50 (write) | 279 | 9 | 3.77 | 12.91 | 136.80 | 227.40 |
| Q6 insert scheduled (write) | 18216 | 607 | 1.30 | 5.13 | 10.08 | 256.12 |
| = one delivery (Q1+Q2+Q3+Q4) | 182144 | 6071 | 1.55 | 7.03 | 13.05 | 93.77 |

### 4-partitioned
2026-11-27T23:24:03, pool=HikariCP(10), reads=replica, 16 threads + 1 scheduler, 30 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 150164 | 5005 | 0.44 | 4.93 | 11.36 | 47.96 |
| Q2 push tokens of user | 150164 | 5005 | 0.41 | 1.14 | 4.79 | 31.65 |
| Q3 preference check | 150164 | 5005 | 0.41 | 1.22 | 4.76 | 246.53 |
| Q4 template | 150164 | 5005 | 0.39 | 0.93 | 4.35 | 35.13 |
| Q5 scheduler claim 50 (write) | 264 | 9 | 7.22 | 27.05 | 138.63 | 287.12 |
| Q6 insert scheduled (write) | 15018 | 501 | 1.77 | 7.94 | 24.42 | 474.42 |
| = one delivery (Q1+Q2+Q3+Q4) | 150164 | 5005 | 1.78 | 8.43 | 15.57 | 251.15 |

### check-nopool
2026-11-28T08:12:25, pool=none (new connection per query), reads=primary, 16 threads + 1 scheduler, 10 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 2146 | 215 | 16.34 | 38.43 | 81.41 | 294.05 |
| Q2 push tokens of user | 2146 | 215 | 14.89 | 36.00 | 67.50 | 251.03 |
| Q3 preference check | 2146 | 215 | 14.89 | 35.92 | 69.68 | 221.36 |
| Q4 template | 2146 | 215 | 13.20 | 33.55 | 62.29 | 187.38 |
| Q5 scheduler claim 50 (write) | 68 | 7 | 36.11 | 97.92 | 364.11 | 364.11 |
| Q6 insert scheduled (write) | 208 | 21 | 16.24 | 34.98 | 45.02 | 52.97 |
| = one delivery (Q1+Q2+Q3+Q4) | 2146 | 215 | 61.94 | 128.36 | 310.42 | 556.07 |

### check-nopool
2026-11-28T08:13:00, pool=none (new connection per query), reads=primary, 16 threads + 1 scheduler, 10 s, errors: 0

| Query | count | per s | p50 ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| Q1 user contact (PK) | 2510 | 251 | 14.03 | 30.28 | 50.51 | 279.94 |
| Q2 push tokens of user | 2510 | 251 | 13.55 | 29.60 | 48.93 | 238.72 |
| Q3 preference check | 2510 | 251 | 13.49 | 29.08 | 48.56 | 257.48 |
| Q4 template | 2510 | 251 | 12.41 | 25.66 | 42.09 | 171.22 |
| Q5 scheduler claim 50 (write) | 73 | 7 | 30.29 | 64.83 | 187.08 | 187.08 |
| Q6 insert scheduled (write) | 249 | 25 | 16.19 | 33.94 | 59.00 | 82.89 |
| = one delivery (Q1+Q2+Q3+Q4) | 2510 | 251 | 56.34 | 93.79 | 147.03 | 444.73 |
