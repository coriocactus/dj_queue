# dj_queue sqlite Benchmark Report

> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.

Generated: 2026-12-23T15:08:24.435907+00:00

## Environment

- backend: `sqlite`
- database: `sqlite` `benchmark-results/dj_queue_benchmark.sqlite3`
- database version: `3.54.1`
- Python: `3.15.2`
- Django: `6.1.3`
- psycopg implementation: `None`
- dj_queue: `0.20.0`
- platform: `macOS-27.2.1-arm64-arm-64bit-Mach-O`
- machine: `arm64`
- revision: `21b384b5a589`
- benchmark worker count: `1`
- benchmark worker threads: `1`
- preserve finished jobs: `True`
- database CONN_MAX_AGE: `0`

## Results

### `single-enqueue`: one-by-one immediate enqueue latency and throughput

- key metric: **`latency_p95_ms`** - enqueue tail latency for individual task submissions; lower is better
- healthy local baseline: `<= 15 ms` p95 for request-path enqueue on the 10k local benchmark
- use case: web requests, admin actions, and small fan-out paths that submit tasks one at a time
- mechanics: calls the public `Task.enqueue()` path once per job, including validation, job insert, ready-row insert, result mapping, and ready wakeup registration

| size | run | duration_seconds | jobs_per_second | query_count_sample | **latency_p95_ms** | ready_count | job_count | latency_mean_ms | latency_p50_ms | latency_p99_ms |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.675 | 1480.423 | 4 | **0.975** | 1000 | 1000 | 0.675 | 0.626 | 1.368 |
| 1000 | 1 | 0.736 | 1358.961 | 4 | **0.800** | 1000 | 1000 | 0.735 | 0.620 | 0.964 |
| 1000 | 2 | 0.665 | 1504.668 | 4 | **0.862** | 1000 | 1000 | 0.664 | 0.645 | 0.996 |
| 10000 | 0 | 11.068 | 903.469 | 4 | **0.928** | 10000 | 10000 | 1.106 | 0.611 | 7.960 |
| 10000 | 1 | 6.133 | 1630.409 | 4 | **0.738** | 10000 | 10000 | 0.613 | 0.601 | 0.836 |
| 10000 | 2 | 6.190 | 1615.620 | 4 | **0.743** | 10000 | 10000 | 0.619 | 0.601 | 0.841 |

### `bulk-enqueue`: bulk immediate enqueue throughput and SQL statement count

- key metric: **`jobs_per_second`** - bulk enqueue throughput; `query_count` should stay nearly fixed as size grows
- healthy local baseline: `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds
- use case: imports, backfills, and fan-out jobs that enqueue many independent tasks
- mechanics: calls `DjQueueBackend.enqueue_all()` for immediate unconstrained jobs, including bulk job and ready-row inserts plus batched result creation

| size | run | duration_seconds | **jobs_per_second** | query_count | ready_count | job_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.053 | **19029.450** | 4 | 1000 | 1000 |
| 1000 | 1 | 0.053 | **18970.248** | 4 | 1000 | 1000 |
| 1000 | 2 | 0.052 | **19057.738** | 4 | 1000 | 1000 |
| 10000 | 0 | 0.571 | **17501.029** | 10 | 10000 | 10000 |
| 10000 | 1 | 0.568 | **17594.431** | 10 | 10000 | 10000 |
| 10000 | 2 | 0.560 | **17841.232** | 10 | 10000 | 10000 |

### `scheduled-promotion`: due scheduled-row promotion from a mixed due/future backlog

- key metric: **`rows_per_second`** - due scheduled-row promotion throughput; higher is better
- healthy local baseline: `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds
- use case: delayed-job bursts where the dispatcher must move due work into ready state
- mechanics: seeds equal due and future scheduled backlogs, then calls `promote_scheduled_jobs()` in batches until no due rows remain

| size | run | duration_seconds | **rows_per_second** | ready_count | promoted_count | future_scheduled_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.060 | **16576.887** | 1000 | 1000 | 1000 |
| 1000 | 1 | 0.072 | **13896.344** | 1000 | 1000 | 1000 |
| 1000 | 2 | 0.060 | **16635.371** | 1000 | 1000 | 1000 |
| 10000 | 0 | 0.677 | **14778.754** | 10000 | 10000 | 10000 |
| 10000 | 1 | 0.679 | **14718.037** | 10000 | 10000 | 10000 |
| 10000 | 2 | 0.712 | **14047.644** | 10000 | 10000 | 10000 |

### `recurring-scale`: scheduler poll cost for persisted not-due recurring rows

- key metric: **`duration_seconds`** - scheduler no-op poll duration over persisted not-due recurring rows; lower is better
- healthy local baseline: `<= 0.025 seconds` for a no-op poll over 10k not-due schedules
- use case: large recurring-task catalogs where most scheduler ticks should be cheap no-ops
- mechanics: seeds dynamic recurring definitions with future `next_run_at` values, then runs one `Scheduler.poll_once()` without firing jobs

| size | run | **duration_seconds** | rows_per_second | query_count | fired_count | recurring_task_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **0.001** | 1360006.110 | 1 | 0 | 1000 |
| 1000 | 1 | **0.001** | 1413510.065 | 1 | 0 | 1000 |
| 1000 | 2 | **0.001** | 1451116.201 | 1 | 0 | 1000 |
| 10000 | 0 | **0.001** | 6777744.615 | 1 | 0 | 10000 |
| 10000 | 1 | **0.002** | 6636251.384 | 1 | 0 | 10000 |
| 10000 | 2 | **0.001** | 6794054.115 | 1 | 0 | 10000 |

### `worker-drain`: async supervisor drain throughput for no-op ready jobs

- key metric: **`jobs_per_second`** - end-to-end ready-job drain throughput through the async runtime; higher is better
- healthy local baseline: `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds
- use case: steady ready-queue processing by embedded or standalone async workers
- mechanics: seeds ready rows directly, starts `AsyncSupervisor`, and drains no-op jobs through worker claim, execution, completion, and finished-job retention

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | claimed_count | completed_count | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 1.517 | **659.083** | 1000 | 0 | 0 | 1000 | 1000 | True | 1 |
| 1000 | 1 | 1.532 | **652.583** | 1000 | 0 | 0 | 1000 | 1000 | True | 1 |
| 1000 | 2 | 1.571 | **636.408** | 1000 | 0 | 0 | 1000 | 1000 | True | 1 |
| 10000 | 0 | 15.263 | **655.192** | 10000 | 0 | 0 | 10000 | 10000 | True | 1 |
| 10000 | 1 | 15.277 | **654.594** | 10000 | 0 | 0 | 10000 | 10000 | True | 1 |
| 10000 | 2 | 15.157 | **659.777** | 10000 | 0 | 0 | 10000 | 10000 | True | 1 |

### `default-worker-drain`: `manage.py dj_queue` drain throughput with every option at its default

- key metric: **`jobs_per_second`** - no-op job throughput of an unconfigured project; higher is better
- healthy local baseline: `>= 200 jobs/sec` with three worker threads that reconnect for each job
- use case: what a project gets before anyone tunes it
- mechanics: runs the command in fork mode with empty `OPTIONS` and `CONN_MAX_AGE = 0`, and measures from the first finished job to the last

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 1.212 | **825.354** | 1000 |
| 1000 | 1 | 1.204 | **830.421** | 1000 |
| 1000 | 2 | 1.187 | **842.126** | 1000 |
| 10000 | 0 | 14.409 | **694.032** | 10000 |
| 10000 | 1 | 20.396 | **490.298** | 10000 |
| 10000 | 2 | 20.766 | **481.560** | 10000 |

### `default-pickup-latency`: time from enqueue to start on an idle runtime with default options

- key metric: **`latency_p95_ms`** - wait before a worker claims a job; lower is better
- healthy local baseline: `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone
- use case: jobs that a person waits for, such as an export or a confirmation email
- mechanics: enqueues up to 100 jobs, one every 130 ms, and compares each job's `started_at` with its `created_at`

| size | run | **latency_p95_ms** | latency_mean_ms | latency_p50_ms | latency_p99_ms | sample_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **103.802** | 58.022 | 59.865 | 109.004 | 100 |
| 1000 | 1 | **103.689** | 56.327 | 57.747 | 108.264 | 100 |
| 1000 | 2 | **100.445** | 55.816 | 57.271 | 104.882 | 100 |
| 10000 | 0 | **98.444** | 54.439 | 54.966 | 104.982 | 100 |
| 10000 | 1 | **101.190** | 56.037 | 57.554 | 106.026 | 100 |
| 10000 | 2 | **101.342** | 54.923 | 58.337 | 109.725 | 100 |

### `coroutine-drain`: one coroutine worker with tasks that wait 100 ms for I/O

- key metric: **`jobs_per_second`** - throughput of 200 coroutines in one process; higher is better
- healthy local baseline: `>= 300 jobs/sec`, where 8 threads reach at most 80
- use case: webhooks, API calls, and other work that mostly waits
- mechanics: runs the command with `coroutines` set to 200 and drains `async def` tasks

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 1.408 | **710.329** | 1000 |
| 1000 | 1 | 1.402 | **713.314** | 1000 |
| 1000 | 2 | 1.408 | **710.460** | 1000 |
| 10000 | 0 | 15.081 | **663.073** | 10000 |
| 10000 | 1 | 15.202 | **657.794** | 10000 |
| 10000 | 2 | 15.258 | **655.409** | 10000 |

## Reproduce

```bash
bin/benchmark.py all --backend sqlite --sizes 1000,10000 --warmups 1 --runs 3 --output benchmark-results/sqlite-20261223T150157Z.jsonl
bin/benchmark.py report benchmark-results/sqlite-20261223T150157Z.jsonl --output docs/benchmarks/sqlite.md
```
