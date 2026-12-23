# dj_queue PostgreSQL Benchmark Report

> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.

Generated: 2026-12-23T15:34:49.485828+00:00

## Environment

- backend: `postgres`
- database: `postgresql` `dj_queue_benchmark`
- database version: `PostgreSQL 19.0 (Debian 19.0-2.pgdg13+1) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit`
- Python: `3.15.2`
- Django: `6.1.3`
- psycopg implementation: `binary`
- dj_queue: `0.20.0`
- platform: `macOS-27.2.1-arm64-arm-64bit-Mach-O`
- machine: `arm64`
- revision: `2ffa78947ab3`
- benchmark worker count: `4`
- benchmark worker threads: `8`
- preserve finished jobs: `True`
- database CONN_MAX_AGE: `60`
- added network round trip: `1 ms`

## Results

### `single-enqueue`: one-by-one immediate enqueue latency and throughput

- key metric: **`latency_p95_ms`** - enqueue tail latency for individual task submissions; lower is better
- healthy local baseline: `<= 15 ms` p95 for request-path enqueue on the 10k local benchmark
- use case: web requests, admin actions, and small fan-out paths that submit tasks one at a time
- mechanics: calls the public `Task.enqueue()` path once per job, including validation, job insert, ready-row insert, result mapping, and ready wakeup registration

| size | run | duration_seconds | jobs_per_second | query_count_sample | **latency_p95_ms** | ready_count | job_count | latency_mean_ms | latency_p50_ms | latency_p99_ms |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 3.916 | 255.333 | 1 | **5.019** | 1000 | 1000 | 3.914 | 3.944 | 5.602 |
| 1000 | 1 | 3.815 | 262.114 | 1 | **4.940** | 1000 | 1000 | 3.813 | 3.768 | 5.632 |
| 1000 | 2 | 3.828 | 261.254 | 1 | **4.927** | 1000 | 1000 | 3.826 | 3.896 | 5.565 |

### `bulk-enqueue`: bulk immediate enqueue throughput and SQL statement count

- key metric: **`jobs_per_second`** - bulk enqueue throughput; `query_count` should stay nearly fixed as size grows
- healthy local baseline: `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds
- use case: imports, backfills, and fan-out jobs that enqueue many independent tasks
- mechanics: calls `DjQueueBackend.enqueue_all()` for immediate unconstrained jobs, including bulk job and ready-row inserts plus batched result creation

| size | run | duration_seconds | **jobs_per_second** | query_count | ready_count | job_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.092 | **10914.379** | 4 | 1000 | 1000 |
| 1000 | 1 | 0.074 | **13426.558** | 4 | 1000 | 1000 |
| 1000 | 2 | 0.077 | **13008.997** | 4 | 1000 | 1000 |

### `scheduled-promotion`: due scheduled-row promotion from a mixed due/future backlog

- key metric: **`rows_per_second`** - due scheduled-row promotion throughput; higher is better
- healthy local baseline: `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds
- use case: delayed-job bursts where the dispatcher must move due work into ready state
- mechanics: seeds equal due and future scheduled backlogs, then calls `promote_scheduled_jobs()` in batches until no due rows remain

| size | run | duration_seconds | **rows_per_second** | ready_count | promoted_count | future_scheduled_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.059 | **16840.203** | 1000 | 1000 | 1000 |
| 1000 | 1 | 0.059 | **16871.752** | 1000 | 1000 | 1000 |
| 1000 | 2 | 0.065 | **15269.565** | 1000 | 1000 | 1000 |

### `recurring-scale`: scheduler poll cost for persisted not-due recurring rows

- key metric: **`duration_seconds`** - scheduler no-op poll duration over persisted not-due recurring rows; lower is better
- healthy local baseline: `<= 0.025 seconds` for a no-op poll over 10k not-due schedules
- use case: large recurring-task catalogs where most scheduler ticks should be cheap no-ops
- mechanics: seeds dynamic recurring definitions with future `next_run_at` values, then runs one `Scheduler.poll_once()` without firing jobs

| size | run | **duration_seconds** | rows_per_second | query_count | fired_count | recurring_task_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **0.003** | 383368.046 | 1 | 0 | 1000 |
| 1000 | 1 | **0.003** | 338734.351 | 1 | 0 | 1000 |
| 1000 | 2 | **0.003** | 353877.963 | 1 | 0 | 1000 |

### `worker-drain`: async supervisor drain throughput for no-op ready jobs

- key metric: **`jobs_per_second`** - end-to-end ready-job drain throughput through the async runtime; higher is better
- healthy local baseline: `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds
- use case: steady ready-queue processing by embedded or standalone async workers
- mechanics: seeds ready rows directly, starts `AsyncSupervisor`, and drains no-op jobs through worker claim, execution, completion, and finished-job retention

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | claimed_count | completed_count | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.482 | **2073.189** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 1 | 0.535 | **1870.823** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 2 | 0.525 | **1904.238** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |

### `default-worker-drain`: `manage.py dj_queue` drain throughput with every option at its default

- key metric: **`jobs_per_second`** - no-op job throughput of an unconfigured project; higher is better
- healthy local baseline: `>= 200 jobs/sec` with three worker threads that reconnect for each job
- use case: what a project gets before anyone tunes it
- mechanics: runs the command in fork mode with empty `OPTIONS` and `CONN_MAX_AGE = 0`, and measures from the first finished job to the last

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 9.533 | **104.902** | 1000 |
| 1000 | 1 | 9.544 | **104.779** | 1000 |
| 1000 | 2 | 9.399 | **106.391** | 1000 |

### `default-pickup-latency`: time from enqueue to start on an idle runtime with default options

- key metric: **`latency_p95_ms`** - wait before a worker claims a job; lower is better
- healthy local baseline: `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone
- use case: jobs that a person waits for, such as an export or a confirmation email
- mechanics: enqueues up to 100 jobs, one every 130 ms, and compares each job's `started_at` with its `created_at`

| size | run | **latency_p95_ms** | latency_mean_ms | latency_p50_ms | latency_p99_ms | sample_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **28.206** | 24.655 | 24.964 | 31.149 | 100 |
| 1000 | 1 | **27.516** | 24.646 | 24.765 | 29.106 | 100 |
| 1000 | 2 | **29.563** | 25.532 | 25.954 | 30.530 | 100 |

### `coroutine-drain`: one coroutine worker with tasks that wait 100 ms for I/O

- key metric: **`jobs_per_second`** - throughput of 200 coroutines in one process; higher is better
- healthy local baseline: `>= 300 jobs/sec`, where 8 threads reach at most 80
- use case: webhooks, API calls, and other work that mostly waits
- mechanics: runs the command with `coroutines` set to 200 and drains `async def` tasks

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 0.966 | **1034.983** | 1000 |
| 1000 | 1 | 1.069 | **935.144** | 1000 |
| 1000 | 2 | 1.017 | **982.990** | 1000 |

### `held-xmin-worker-drain`: PostgreSQL worker drain under a held repeatable-read snapshot

- key metric: **`jobs_per_second`** - end-to-end worker-drain throughput while a second connection pins xmin; higher is better
- healthy local baseline: compare with `worker-drain` and watch dead tuples and relation bytes during the hold
- use case: PostgreSQL operations where long transactions, replication slots, or prepared transactions can delay vacuum cleanup of queue churn
- mechanics: opens a second PostgreSQL connection, begins a repeatable-read transaction to pin xmin, drains ready jobs through `worker-drain`, then samples queue-table dead tuples and relation bytes before, during, and after releasing the snapshot

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | dead_tuples_before | dead_tuples_during | dead_tuples_after_release | relation_bytes_before | relation_bytes_during | relation_bytes_after_release | claimed_count | completed_count | held_xmin | job_count | live_tuples_after_release | live_tuples_before | live_tuples_during | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.480 | **2085.110** | 1000 | 0 | 10204 | 11204 | 11204 | 442368 | 2097152 | 2097152 | 0 | 1000 | True | 1000 | 8105 | 6100 | 8105 | True | 4 |
| 1000 | 1 | 0.503 | **1988.169** | 1000 | 0 | 11204 | 15212 | 15212 | 442368 | 2097152 | 2097152 | 0 | 1000 | True | 1000 | 7099 | 8105 | 7099 | True | 4 |
| 1000 | 2 | 0.505 | **1979.427** | 1000 | 0 | 15212 | 15212 | 15212 | 442368 | 2072576 | 2072576 | 0 | 1000 | True | 1000 | 8104 | 7099 | 8104 | True | 4 |

### `concurrency-contention`: one hot concurrency key through enqueue, block, release, and unblock

- key metric: **`drain_jobs_per_second`** - serialized hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k serialized hot-key drain in under 6 minutes
- use case: per-tenant, per-account, or external API limits where one hot key must serialize work
- mechanics: enqueues jobs sharing one concurrency key so all but one block, then drains with `claim_ready_jobs()` and `execute_claimed_job()` to cover semaphore handoff and unblock

| size | run | enqueue_jobs_per_second | enqueue_query_count | **drain_jobs_per_second** | drain_query_count | claim_query_count | execute_query_count | finished_count | drain_duration_seconds | enqueue_duration_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 73.833 | 3000 | **28.345** | 8001 | 5000 | 3001 | 1000 | 35.279 | 13.544 |
| 1000 | 1 | 74.700 | 3000 | **28.426** | 8001 | 5000 | 3001 | 1000 | 35.179 | 13.387 |
| 1000 | 2 | 73.980 | 3000 | **28.390** | 8001 | 5000 | 3001 | 1000 | 35.223 | 13.517 |

### `runtime-hot-key-contention`: async runtime drain throughput for one hot concurrency key

- key metric: **`drain_jobs_per_second`** - real worker-runtime hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k hot-key runtime drain in under 6 minutes
- use case: runtime behavior for per-tenant, per-account, or external API limits under worker polling
- mechanics: enqueues jobs sharing one concurrency key, starts `AsyncSupervisor`, and waits for workers to drain through claim, execution, completion, semaphore handoff, and polling

| size | run | enqueue_jobs_per_second | **drain_jobs_per_second** | finished_count | ready_count | blocked_count | claimed_count | completed_count | drain_duration_seconds | enqueue_duration_seconds | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 73.840 | **34.257** | 1000 | 0 | 0 | 0 | 1000 | 29.191 | 13.543 | 1000 | True | 4 |
| 1000 | 1 | 74.333 | **34.460** | 1000 | 0 | 0 | 0 | 1000 | 29.019 | 13.453 | 1000 | True | 4 |
| 1000 | 2 | 73.817 | **33.587** | 1000 | 0 | 0 | 0 | 1000 | 29.774 | 13.547 | 1000 | True | 4 |

### `ordered-selector-claim`: ordered exact-queue claiming and drain throughput

- key metric: **`jobs_per_second`** - selector-heavy claim and drain throughput; higher is better
- healthy local baseline: `>= 60 jobs/sec` for a 10k exact-selector drain in under 3 minutes
- use case: workers with ordered queue preferences, priority lanes, or queue-isolated tenants
- mechanics: seeds three queues and drains with exact ordered selectors to cover selector ordering, claim locking, query shape, and completion

| size | run | duration_seconds | **jobs_per_second** | claim_duration_seconds | claim_query_count | execute_duration_seconds | execute_query_count | finished_count |
|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 12.330 | **81.103** | 7.123 | 1670 | 5.190 | 1000 | 1000 |
| 1000 | 1 | 12.140 | **82.369** | 6.981 | 1670 | 5.143 | 1000 | 1000 |
| 1000 | 2 | 12.554 | **79.655** | 7.153 | 1670 | 5.384 | 1000 | 1000 |

## Reproduce

```bash
docker compose up postgres -d
bin/benchmark.py all --backend postgres --sizes 1000 --warmups 1 --runs 3 --output benchmark-results/postgres-network-20261223.jsonl --conn-max-age 60 --network-delay-ms 1
bin/benchmark.py report benchmark-results/postgres-network-20261223.jsonl --output docs/benchmarks/postgres-network.md
```
