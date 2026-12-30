# Benchmark experiments: parallel fetch loops

Why a worker process runs a single fetch loop, and why scaling goes through more worker
processes instead. This was measured with a `--fetchers N` flag on both benchmark scripts
(`redis_load_benchmark.py`, `sql_load_benchmark.py`), since removed. The current
benchmark results and recommendations are in
[docs/benchmarking-and-performance.md](../../docs/benchmarking-and-performance.md).

## The question

One worker process tops out at roughly 470–490 tasks/s on Redis and 150 on SQL (loopback,
zero-work tasks). The limit is the single sequential fetch loop: each pop is a few round
trips in a row. The natural next question was whether several concurrent fetch loops in
one process would raise that ceiling.

## A correctness hazard, found first

The naive version, `N` independent `TaskGenerator`s each calling `.queues()` every
iteration as `worker_proc.main()` does, crashed:

```text
RuntimeError: readuntil() called while another coroutine is already waiting for incoming data
```

`TaskGenerator.queues()` calls `StateManager.poll_refresh_signal(role)`, which reads from
`RedisRoutingNotifications`' **single cached pub/sub connection per role**. Two fetch loops
for one role read that socket concurrently. It cannot happen while each worker process
runs one `TaskGenerator`, but anyone adding concurrent fetchers would hit it at once.
Routing notifications are always Redis-backed, so this applies to a SQL deployment too.

## Redis results

After working around the hazard (resolving the queue set once and sharing it read-only
across the loops), at concurrency 25, zero-work tasks, 1,500 tasks a level:

| fetchers | tasks/s | redis ops/s | p50 / p95 / p99 latency (ms) |
| ---: | ---: | ---: | --- |
| 1 | 470.9 | 8,490 | 3.3 / 4.7 / 5.5 |
| 2 | 558.6 | 9,509 | 9.1 / 11.2 / 12.2 |
| 4 | 580.9 | 9,890 | 18.1 / 21.6 / 27.0 |
| 8 | 572.5 | 9,754 | 29.1 / 39.1 / 47.0 |

- **Throughput:** about +19% going from 1 to 2 fetchers, another +4% at 4, then flat.
- **Latency:** p99 grew roughly linearly, about 6–9 ms per extra fetcher.
- **Redis:** server load barely moved, so the extra fetchers bought local scheduling
  parallelism, not more Redis capacity.

## SQL results

At concurrency 25, zero-work tasks, on Postgres:

| fetchers | pool_size / max_overflow | tasks/s | pg xact/s | p50 / p95 / p99 latency (ms) |
| ---: | --- | ---: | ---: | --- |
| 1 | 5 / 10 (default) | 148.1 | 656 | 16.4 / 22.0 / 28.4 |
| 8 | 20 / 20 | 178.2 | 828 | 88.1 / 123.3 / 204.7 |

+20% throughput for about 5.4× the p50 and 7.2× the p99 latency, a worse trade than on
Redis. Concurrent fetchers contend on `SELECT ... FOR UPDATE SKIP LOCKED` against the same
small `task_queue` table, which costs more than Redis's lock-free sorted-set pop.

## Decision

Parallel fetch loops were not built, and the flag was removed from both scripts.
**Add worker processes to scale past one process's ceiling**: that scales throughput
linearly, needs no code change, and has neither the shared-connection hazard nor the
latency growth. Revisit only if a single process's ceiling has to rise, and fix the
per-role pub/sub hazard first.
