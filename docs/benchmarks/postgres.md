# dj_queue PostgreSQL Benchmark Report

> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.

Generated: 2026-12-23T13:32:08.255496+00:00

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
- revision: `c61d286999c9`
- benchmark worker count: `4`
- benchmark worker threads: `8`
- preserve finished jobs: `True`
- database CONN_MAX_AGE: `60`

## Results

### `single-enqueue`: one-by-one immediate enqueue latency and throughput

- key metric: **`latency_p95_ms`** - enqueue tail latency for individual task submissions; lower is better
- healthy local baseline: `<= 15 ms` p95 for request-path enqueue on the 10k local benchmark
- use case: web requests, admin actions, and small fan-out paths that submit tasks one at a time
- mechanics: calls the public `Task.enqueue()` path once per job, including validation, job insert, ready-row insert, result mapping, and ready wakeup registration

| size | run | duration_seconds | jobs_per_second | query_count_sample | **latency_p95_ms** | ready_count | job_count | latency_mean_ms | latency_p50_ms | latency_p99_ms |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 1.144 | 874.216 | 1 | **1.374** | 1000 | 1000 | 1.143 | 1.128 | 1.593 |
| 1000 | 1 | 1.019 | 980.994 | 1 | **1.231** | 1000 | 1000 | 1.018 | 1.025 | 1.370 |
| 1000 | 2 | 1.035 | 966.394 | 1 | **1.243** | 1000 | 1000 | 1.034 | 1.044 | 1.498 |
| 10000 | 0 | 12.869 | 777.070 | 1 | **2.223** | 10000 | 10000 | 1.286 | 1.133 | 2.400 |
| 10000 | 1 | 17.321 | 577.333 | 1 | **2.440** | 10000 | 10000 | 1.731 | 1.517 | 3.046 |
| 10000 | 2 | 16.408 | 609.455 | 1 | **2.387** | 10000 | 10000 | 1.639 | 1.419 | 3.002 |

### `bulk-enqueue`: bulk immediate enqueue throughput and SQL statement count

- key metric: **`jobs_per_second`** - bulk enqueue throughput; `query_count` should stay nearly fixed as size grows
- healthy local baseline: `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds
- use case: imports, backfills, and fan-out jobs that enqueue many independent tasks
- mechanics: calls `DjQueueBackend.enqueue_all()` for immediate unconstrained jobs, including bulk job and ready-row inserts plus batched result creation

| size | run | duration_seconds | **jobs_per_second** | query_count | ready_count | job_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.069 | **14526.605** | 4 | 1000 | 1000 |
| 1000 | 1 | 0.060 | **16535.098** | 4 | 1000 | 1000 |
| 1000 | 2 | 0.073 | **13726.169** | 4 | 1000 | 1000 |
| 10000 | 0 | 0.596 | **16780.311** | 4 | 10000 | 10000 |
| 10000 | 1 | 0.588 | **17003.943** | 4 | 10000 | 10000 |
| 10000 | 2 | 0.585 | **17103.610** | 4 | 10000 | 10000 |

### `scheduled-promotion`: due scheduled-row promotion from a mixed due/future backlog

- key metric: **`rows_per_second`** - due scheduled-row promotion throughput; higher is better
- healthy local baseline: `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds
- use case: delayed-job bursts where the dispatcher must move due work into ready state
- mechanics: seeds equal due and future scheduled backlogs, then calls `promote_scheduled_jobs()` in batches until no due rows remain

| size | run | duration_seconds | **rows_per_second** | ready_count | promoted_count | future_scheduled_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.045 | **22471.068** | 1000 | 1000 | 1000 |
| 1000 | 1 | 0.044 | **22600.743** | 1000 | 1000 | 1000 |
| 1000 | 2 | 0.040 | **25208.469** | 1000 | 1000 | 1000 |
| 10000 | 0 | 0.523 | **19128.719** | 10000 | 10000 | 10000 |
| 10000 | 1 | 0.557 | **17963.156** | 10000 | 10000 | 10000 |
| 10000 | 2 | 0.583 | **17159.196** | 10000 | 10000 | 10000 |

### `recurring-scale`: scheduler poll cost for persisted not-due recurring rows

- key metric: **`duration_seconds`** - scheduler no-op poll duration over persisted not-due recurring rows; lower is better
- healthy local baseline: `<= 0.025 seconds` for a no-op poll over 10k not-due schedules
- use case: large recurring-task catalogs where most scheduler ticks should be cheap no-ops
- mechanics: seeds dynamic recurring definitions with future `next_run_at` values, then runs one `Scheduler.poll_once()` without firing jobs

| size | run | **duration_seconds** | rows_per_second | query_count | fired_count | recurring_task_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **0.001** | 1142912.001 | 1 | 0 | 1000 |
| 1000 | 1 | **0.001** | 1251760.287 | 1 | 0 | 1000 |
| 1000 | 2 | **0.001** | 1242686.983 | 1 | 0 | 1000 |
| 10000 | 0 | **0.002** | 5694897.169 | 1 | 0 | 10000 |
| 10000 | 1 | **0.001** | 7592778.083 | 1 | 0 | 10000 |
| 10000 | 2 | **0.002** | 6427421.063 | 1 | 0 | 10000 |

### `worker-drain`: async supervisor drain throughput for no-op ready jobs

- key metric: **`jobs_per_second`** - end-to-end ready-job drain throughput through the async runtime; higher is better
- healthy local baseline: `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds
- use case: steady ready-queue processing by embedded or standalone async workers
- mechanics: seeds ready rows directly, starts `AsyncSupervisor`, and drains no-op jobs through worker claim, execution, completion, and finished-job retention

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | claimed_count | completed_count | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.322 | **3102.360** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 1 | 0.351 | **2849.798** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 2 | 0.358 | **2793.208** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 10000 | 0 | 2.795 | **3577.874** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 1 | 2.789 | **3585.743** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 2 | 2.791 | **3582.816** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |

### `default-worker-drain`: `manage.py dj_queue` drain throughput with every option at its default

- key metric: **`jobs_per_second`** - no-op job throughput of an unconfigured project; higher is better
- healthy local baseline: `>= 200 jobs/sec` with three worker threads that reconnect for each job
- use case: what a project gets before anyone tunes it
- mechanics: runs the command in fork mode with empty `OPTIONS` and `CONN_MAX_AGE = 0`, and measures from the first finished job to the last

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 2.913 | **343.336** | 1000 |
| 1000 | 1 | 2.956 | **338.315** | 1000 |
| 1000 | 2 | 2.923 | **342.105** | 1000 |
| 10000 | 0 | 29.798 | **335.588** | 10000 |
| 10000 | 1 | 30.500 | **327.864** | 10000 |
| 10000 | 2 | 30.084 | **332.402** | 10000 |

### `default-pickup-latency`: time from enqueue to start on an idle runtime with default options

- key metric: **`latency_p95_ms`** - wait before a worker claims a job; lower is better
- healthy local baseline: `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone
- use case: jobs that a person waits for, such as an export or a confirmation email
- mechanics: enqueues up to 100 jobs, one every 130 ms, and compares each job's `started_at` with its `created_at`

| size | run | **latency_p95_ms** | latency_mean_ms | latency_p50_ms | latency_p99_ms | sample_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **15.733** | 12.294 | 12.498 | 19.466 | 100 |
| 1000 | 1 | **15.050** | 12.125 | 12.682 | 16.847 | 100 |
| 1000 | 2 | **14.240** | 12.310 | 12.669 | 17.091 | 100 |
| 10000 | 0 | **14.418** | 12.237 | 12.545 | 15.640 | 100 |
| 10000 | 1 | **14.611** | 12.255 | 12.803 | 16.619 | 100 |
| 10000 | 2 | **15.060** | 12.093 | 12.393 | 17.485 | 100 |

### `coroutine-drain`: one coroutine worker with tasks that wait 100 ms for I/O

- key metric: **`jobs_per_second`** - throughput of 200 coroutines in one process; higher is better
- healthy local baseline: `>= 300 jobs/sec`, where 8 threads reach at most 80
- use case: webhooks, API calls, and other work that mostly waits
- mechanics: runs the command with `coroutines` set to 200 and drains `async def` tasks

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 0.847 | **1181.287** | 1000 |
| 1000 | 1 | 0.790 | **1266.167** | 1000 |
| 1000 | 2 | 0.766 | **1305.706** | 1000 |
| 10000 | 0 | 8.303 | **1204.343** | 10000 |
| 10000 | 1 | 8.494 | **1177.294** | 10000 |
| 10000 | 2 | 8.366 | **1195.253** | 10000 |

### `held-xmin-worker-drain`: PostgreSQL worker drain under a held repeatable-read snapshot

- key metric: **`jobs_per_second`** - end-to-end worker-drain throughput while a second connection pins xmin; higher is better
- healthy local baseline: compare with `worker-drain` and watch dead tuples and relation bytes during the hold
- use case: PostgreSQL operations where long transactions, replication slots, or prepared transactions can delay vacuum cleanup of queue churn
- mechanics: opens a second PostgreSQL connection, begins a repeatable-read transaction to pin xmin, drains ready jobs through `worker-drain`, then samples queue-table dead tuples and relation bytes before, during, and after releasing the snapshot

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | dead_tuples_before | dead_tuples_during | dead_tuples_after_release | relation_bytes_before | relation_bytes_during | relation_bytes_after_release | claimed_count | completed_count | held_xmin | job_count | live_tuples_after_release | live_tuples_before | live_tuples_during | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.337 | **2969.164** | 1000 | 0 | 44970 | 46970 | 46970 | 442368 | 2105344 | 2105344 | 0 | 1000 | True | 1000 | 32001 | 32001 | 32001 | True | 4 |
| 1000 | 1 | 0.388 | **2576.207** | 1000 | 0 | 46970 | 48978 | 48978 | 442368 | 2088960 | 2088960 | 0 | 1000 | True | 1000 | 33000 | 32001 | 33000 | True | 4 |
| 1000 | 2 | 0.355 | **2820.232** | 1000 | 0 | 48978 | 50978 | 50978 | 442368 | 2097152 | 2097152 | 0 | 1000 | True | 1000 | 32000 | 33000 | 32000 | True | 4 |
| 10000 | 0 | 2.801 | **3570.135** | 10000 | 0 | 55311 | 74668 | 74668 | 442368 | 13918208 | 13918208 | 0 | 10000 | True | 10000 | 54736 | 44727 | 54736 | True | 4 |
| 10000 | 1 | 2.800 | **3571.604** | 10000 | 0 | 74668 | 72555 | 72555 | 442368 | 13877248 | 13877248 | 0 | 10000 | True | 10000 | 64845 | 54736 | 64845 | True | 4 |
| 10000 | 2 | 2.782 | **3594.292** | 10000 | 0 | 72555 | 92649 | 92649 | 442368 | 13811712 | 13811712 | 0 | 10000 | True | 10000 | 74756 | 64845 | 74756 | True | 4 |

### `concurrency-contention`: one hot concurrency key through enqueue, block, release, and unblock

- key metric: **`drain_jobs_per_second`** - serialized hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k serialized hot-key drain in under 6 minutes
- use case: per-tenant, per-account, or external API limits where one hot key must serialize work
- mechanics: enqueues jobs sharing one concurrency key so all but one block, then drains with `claim_ready_jobs()` and `execute_claimed_job()` to cover semaphore handoff and unblock

| size | run | enqueue_jobs_per_second | enqueue_query_count | **drain_jobs_per_second** | drain_query_count | claim_query_count | execute_query_count | finished_count | drain_duration_seconds | enqueue_duration_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 286.557 | 3000 | **119.488** | 8001 | 5000 | 3001 | 1000 | 8.369 | 3.490 |
| 1000 | 1 | 283.246 | 3000 | **131.269** | 8001 | 5000 | 3001 | 1000 | 7.618 | 3.531 |
| 1000 | 2 | 306.221 | 3000 | **124.247** | 8001 | 5000 | 3001 | 1000 | 8.049 | 3.266 |
| 10000 | 0 | 271.939 | 30000 | **118.521** | 80001 | 50000 | 30001 | 10000 | 84.374 | 36.773 |
| 10000 | 1 | 260.177 | 30000 | **119.847** | 80001 | 50000 | 30001 | 10000 | 83.440 | 38.435 |
| 10000 | 2 | 286.269 | 30000 | **116.172** | 80001 | 50000 | 30001 | 10000 | 86.080 | 34.932 |

### `runtime-hot-key-contention`: async runtime drain throughput for one hot concurrency key

- key metric: **`drain_jobs_per_second`** - real worker-runtime hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k hot-key runtime drain in under 6 minutes
- use case: runtime behavior for per-tenant, per-account, or external API limits under worker polling
- mechanics: enqueues jobs sharing one concurrency key, starts `AsyncSupervisor`, and waits for workers to drain through claim, execution, completion, semaphore handoff, and polling

| size | run | enqueue_jobs_per_second | **drain_jobs_per_second** | finished_count | ready_count | blocked_count | claimed_count | completed_count | drain_duration_seconds | enqueue_duration_seconds | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 334.286 | **109.853** | 1000 | 0 | 0 | 0 | 1000 | 9.103 | 2.991 | 1000 | True | 4 |
| 1000 | 1 | 273.312 | **109.819** | 1000 | 0 | 0 | 0 | 1000 | 9.106 | 3.659 | 1000 | True | 4 |
| 1000 | 2 | 283.185 | **112.417** | 1000 | 0 | 0 | 0 | 1000 | 8.895 | 3.531 | 1000 | True | 4 |
| 10000 | 0 | 259.205 | **95.565** | 10000 | 0 | 0 | 0 | 10000 | 104.641 | 38.580 | 10000 | True | 4 |
| 10000 | 1 | 265.451 | **98.048** | 10000 | 0 | 0 | 0 | 10000 | 101.990 | 37.672 | 10000 | True | 4 |
| 10000 | 2 | 288.282 | **102.472** | 10000 | 0 | 0 | 0 | 10000 | 97.588 | 34.688 | 10000 | True | 4 |

### `ordered-selector-claim`: ordered exact-queue claiming and drain throughput

- key metric: **`jobs_per_second`** - selector-heavy claim and drain throughput; higher is better
- healthy local baseline: `>= 60 jobs/sec` for a 10k exact-selector drain in under 3 minutes
- use case: workers with ordered queue preferences, priority lanes, or queue-isolated tenants
- mechanics: seeds three queues and drains with exact ordered selectors to cover selector ordering, claim locking, query shape, and completion

| size | run | duration_seconds | **jobs_per_second** | claim_duration_seconds | claim_query_count | execute_duration_seconds | execute_query_count | finished_count |
|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 5.413 | **184.743** | 2.492 | 1670 | 2.909 | 1000 | 1000 |
| 1000 | 1 | 5.103 | **195.979** | 2.352 | 1670 | 2.738 | 1000 | 1000 |
| 1000 | 2 | 5.151 | **194.129** | 2.332 | 1670 | 2.807 | 1000 | 1000 |
| 10000 | 0 | 55.219 | **181.096** | 25.949 | 16670 | 29.138 | 10000 | 10000 |
| 10000 | 1 | 58.034 | **172.312** | 26.372 | 16670 | 31.531 | 10000 | 10000 |
| 10000 | 2 | 56.074 | **178.337** | 25.195 | 16670 | 30.750 | 10000 | 10000 |

## Reproduce

```bash
docker compose up postgres -d
bin/benchmark.py all --backend postgres --sizes 1000,10000 --warmups 1 --runs 3 --output benchmark-results/postgres-20261223T130226Z.jsonl --conn-max-age 60
bin/benchmark.py report benchmark-results/postgres-20261223T130226Z.jsonl --output docs/benchmarks/postgres.md
```
