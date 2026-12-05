# SIS #4 — Scale-out and resilience: measurement report

> Draft. The numbers are filled in from `results/sis4/` after the experiments of README §3 are run.

## 1. Set-up
TBD: machine, Docker Desktop resources, pod requests/limits, data size, k6 profile.

## 2. Experiment 1 — one API pod, one worker (no autoscaling)
TBD: throughput, p95/p99, errors, CPU of the API pod, where it saturates.

## 3. Experiment 2 — HPA
TBD: timeline of replicas vs CPU, p99 before/after scale-out, time to scale.

## 4. Experiment 3 — cache on vs off
TBD: hit ratio, database reads, worker delivery latency.

## 5. Experiment 4 — provider outage and the circuit breaker
TBD.

## 6. Experiment 5 — Redis outage
TBD.

## 7. Bottleneck analysis
TBD.

## 8. Threats to validity
TBD.
