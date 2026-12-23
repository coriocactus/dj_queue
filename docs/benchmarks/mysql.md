# dj_queue mysql Benchmark Report

> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.

Generated: 2026-12-23T15:01:57.934687+00:00

## Environment

- backend: `mysql`
- database: `mysql` `dj_queue_benchmark`
- database version: `9.7.4`
- Python: `3.15.2`
- Django: `6.1.3`
- psycopg implementation: `None`
- dj_queue: `0.20.0`
- platform: `macOS-27.2.1-arm64-arm-64bit-Mach-O`
- machine: `arm64`
- revision: `a8fb52c166d1`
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
| 1000 | 0 | 2.642 | 378.568 | 4 | **3.236** | 1000 | 1000 | 2.640 | 2.630 | 4.798 |
| 1000 | 1 | 2.608 | 383.431 | 4 | **3.317** | 1000 | 1000 | 2.606 | 2.604 | 4.848 |
| 1000 | 2 | 2.685 | 372.503 | 4 | **3.287** | 1000 | 1000 | 2.683 | 2.672 | 4.346 |
| 10000 | 0 | 28.296 | 353.409 | 4 | **3.842** | 10000 | 10000 | 2.828 | 2.680 | 6.323 |
| 10000 | 1 | 31.971 | 312.787 | 4 | **5.420** | 10000 | 10000 | 3.196 | 2.738 | 7.795 |
| 10000 | 2 | 26.660 | 375.094 | 4 | **3.257** | 10000 | 10000 | 2.664 | 2.611 | 5.918 |

### `bulk-enqueue`: bulk immediate enqueue throughput and SQL statement count

- key metric: **`jobs_per_second`** - bulk enqueue throughput; `query_count` should stay nearly fixed as size grows
- healthy local baseline: `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds
- use case: imports, backfills, and fan-out jobs that enqueue many independent tasks
- mechanics: calls `DjQueueBackend.enqueue_all()` for immediate unconstrained jobs, including bulk job and ready-row inserts plus batched result creation

| size | run | duration_seconds | **jobs_per_second** | query_count | ready_count | job_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.196 | **5092.925** | 4 | 1000 | 1000 |
| 1000 | 1 | 0.174 | **5738.786** | 4 | 1000 | 1000 |
| 1000 | 2 | 0.231 | **4333.111** | 4 | 1000 | 1000 |
| 10000 | 0 | 1.170 | **8543.859** | 4 | 10000 | 10000 |
| 10000 | 1 | 1.241 | **8060.324** | 4 | 10000 | 10000 |
| 10000 | 2 | 1.160 | **8618.532** | 4 | 10000 | 10000 |

### `scheduled-promotion`: due scheduled-row promotion from a mixed due/future backlog

- key metric: **`rows_per_second`** - due scheduled-row promotion throughput; higher is better
- healthy local baseline: `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds
- use case: delayed-job bursts where the dispatcher must move due work into ready state
- mechanics: seeds equal due and future scheduled backlogs, then calls `promote_scheduled_jobs()` in batches until no due rows remain

| size | run | duration_seconds | **rows_per_second** | ready_count | promoted_count | future_scheduled_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.098 | **10159.453** | 1000 | 1000 | 1000 |
| 1000 | 1 | 0.087 | **11501.017** | 1000 | 1000 | 1000 |
| 1000 | 2 | 0.121 | **8253.538** | 1000 | 1000 | 1000 |
| 10000 | 0 | 0.736 | **13582.640** | 10000 | 10000 | 10000 |
| 10000 | 1 | 0.786 | **12729.545** | 10000 | 10000 | 10000 |
| 10000 | 2 | 0.856 | **11681.784** | 10000 | 10000 | 10000 |

### `recurring-scale`: scheduler poll cost for persisted not-due recurring rows

- key metric: **`duration_seconds`** - scheduler no-op poll duration over persisted not-due recurring rows; lower is better
- healthy local baseline: `<= 0.025 seconds` for a no-op poll over 10k not-due schedules
- use case: large recurring-task catalogs where most scheduler ticks should be cheap no-ops
- mechanics: seeds dynamic recurring definitions with future `next_run_at` values, then runs one `Scheduler.poll_once()` without firing jobs

| size | run | **duration_seconds** | rows_per_second | query_count | fired_count | recurring_task_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **0.002** | 618031.416 | 1 | 0 | 1000 |
| 1000 | 1 | **0.001** | 680831.552 | 1 | 0 | 1000 |
| 1000 | 2 | **0.002** | 659539.688 | 1 | 0 | 1000 |
| 10000 | 0 | **0.009** | 1156381.220 | 1 | 0 | 10000 |
| 10000 | 1 | **0.007** | 1469741.671 | 1 | 0 | 10000 |
| 10000 | 2 | **0.008** | 1294275.107 | 1 | 0 | 10000 |

### `worker-drain`: async supervisor drain throughput for no-op ready jobs

- key metric: **`jobs_per_second`** - end-to-end ready-job drain throughput through the async runtime; higher is better
- healthy local baseline: `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds
- use case: steady ready-queue processing by embedded or standalone async workers
- mechanics: seeds ready rows directly, starts `AsyncSupervisor`, and drains no-op jobs through worker claim, execution, completion, and finished-job retention

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | claimed_count | completed_count | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.595 | **1679.281** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 1 | 0.618 | **1617.229** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 2 | 0.602 | **1661.719** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 10000 | 0 | 5.574 | **1794.145** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 1 | 5.753 | **1738.176** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 2 | 5.765 | **1734.476** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |

### `default-worker-drain`: `manage.py dj_queue` drain throughput with every option at its default

- key metric: **`jobs_per_second`** - no-op job throughput of an unconfigured project; higher is better
- healthy local baseline: `>= 200 jobs/sec` with three worker threads that reconnect for each job
- use case: what a project gets before anyone tunes it
- mechanics: runs the command in fork mode with empty `OPTIONS` and `CONN_MAX_AGE = 0`, and measures from the first finished job to the last

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 3.963 | **252.355** | 1000 |
| 1000 | 1 | 4.782 | **209.138** | 1000 |
| 1000 | 2 | 5.786 | **172.825** | 1000 |
| 10000 | 0 | 42.146 | **237.268** | 10000 |
| 10000 | 1 | 38.182 | **261.903** | 10000 |
| 10000 | 2 | 40.748 | **245.412** | 10000 |

### `default-pickup-latency`: time from enqueue to start on an idle runtime with default options

- key metric: **`latency_p95_ms`** - wait before a worker claims a job; lower is better
- healthy local baseline: `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone
- use case: jobs that a person waits for, such as an export or a confirmation email
- mechanics: enqueues up to 100 jobs, one every 130 ms, and compares each job's `started_at` with its `created_at`

| size | run | **latency_p95_ms** | latency_mean_ms | latency_p50_ms | latency_p99_ms | sample_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **101.264** | 57.415 | 56.200 | 117.398 | 100 |
| 1000 | 1 | **111.037** | 67.702 | 69.303 | 115.018 | 100 |
| 1000 | 2 | **108.099** | 53.657 | 50.975 | 116.905 | 100 |
| 10000 | 0 | **114.886** | 51.140 | 41.009 | 118.996 | 100 |
| 10000 | 1 | **113.464** | 63.794 | 60.926 | 115.653 | 100 |
| 10000 | 2 | **105.969** | 55.807 | 54.551 | 117.677 | 100 |

### `coroutine-drain`: one coroutine worker with tasks that wait 100 ms for I/O

- key metric: **`jobs_per_second`** - throughput of 200 coroutines in one process; higher is better
- healthy local baseline: `>= 300 jobs/sec`, where 8 threads reach at most 80
- use case: webhooks, API calls, and other work that mostly waits
- mechanics: runs the command with `coroutines` set to 200 and drains `async def` tasks

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 1.223 | **817.440** | 1000 |
| 1000 | 1 | 1.178 | **849.237** | 1000 |
| 1000 | 2 | 1.214 | **823.775** | 1000 |
| 10000 | 0 | 14.908 | **670.763** | 10000 |
| 10000 | 1 | 12.673 | **789.098** | 10000 |
| 10000 | 2 | 12.997 | **769.394** | 10000 |

### `concurrency-contention`: one hot concurrency key through enqueue, block, release, and unblock

- key metric: **`drain_jobs_per_second`** - serialized hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k serialized hot-key drain in under 6 minutes
- use case: per-tenant, per-account, or external API limits where one hot key must serialize work
- mechanics: enqueues jobs sharing one concurrency key so all but one block, then drains with `claim_ready_jobs()` and `execute_claimed_job()` to cover semaphore handoff and unblock

| size | run | enqueue_jobs_per_second | enqueue_query_count | **drain_jobs_per_second** | drain_query_count | claim_query_count | execute_query_count | finished_count | drain_duration_seconds | enqueue_duration_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 200.985 | 3000 | **57.826** | 11999 | 6000 | 5999 | 1000 | 17.293 | 4.975 |
| 1000 | 1 | 347.222 | 3000 | **57.124** | 11999 | 6000 | 5999 | 1000 | 17.506 | 2.880 |
| 1000 | 2 | 299.346 | 3000 | **57.539** | 11999 | 6000 | 5999 | 1000 | 17.379 | 3.341 |
| 10000 | 0 | 334.038 | 30000 | **50.642** | 119999 | 60000 | 59999 | 10000 | 197.465 | 29.937 |
| 10000 | 1 | 329.670 | 30000 | **49.192** | 119999 | 60000 | 59999 | 10000 | 203.284 | 30.333 |
| 10000 | 2 | 300.407 | 30000 | **49.844** | 119999 | 60000 | 59999 | 10000 | 200.626 | 33.288 |

### `runtime-hot-key-contention`: async runtime drain throughput for one hot concurrency key

- key metric: **`drain_jobs_per_second`** - real worker-runtime hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k hot-key runtime drain in under 6 minutes
- use case: runtime behavior for per-tenant, per-account, or external API limits under worker polling
- mechanics: enqueues jobs sharing one concurrency key, starts `AsyncSupervisor`, and waits for workers to drain through claim, execution, completion, semaphore handoff, and polling

| size | run | enqueue_jobs_per_second | **drain_jobs_per_second** | finished_count | ready_count | blocked_count | claimed_count | completed_count | drain_duration_seconds | enqueue_duration_seconds | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 310.356 | **54.950** | 1000 | 0 | 0 | 0 | 1000 | 18.198 | 3.222 | 1000 | True | 4 |
| 1000 | 1 | 337.429 | **64.558** | 1000 | 0 | 0 | 0 | 1000 | 15.490 | 2.964 | 1000 | True | 4 |
| 1000 | 2 | 411.710 | **69.864** | 1000 | 0 | 0 | 0 | 1000 | 14.314 | 2.429 | 1000 | True | 4 |
| 10000 | 0 | 322.520 | **58.000** | 10000 | 0 | 0 | 0 | 10000 | 172.414 | 31.006 | 10000 | True | 4 |
| 10000 | 1 | 317.883 | **59.661** | 10000 | 0 | 0 | 0 | 10000 | 167.614 | 31.458 | 10000 | True | 4 |
| 10000 | 2 | 286.548 | **59.754** | 10000 | 0 | 0 | 0 | 10000 | 167.352 | 34.898 | 10000 | True | 4 |

### `ordered-selector-claim`: ordered exact-queue claiming and drain throughput

- key metric: **`jobs_per_second`** - selector-heavy claim and drain throughput; higher is better
- healthy local baseline: `>= 60 jobs/sec` for a 10k exact-selector drain in under 3 minutes
- use case: workers with ordered queue preferences, priority lanes, or queue-isolated tenants
- mechanics: seeds three queues and drains with exact ordered selectors to cover selector ordering, claim locking, query shape, and completion

| size | run | duration_seconds | **jobs_per_second** | claim_duration_seconds | claim_query_count | execute_duration_seconds | execute_query_count | finished_count |
|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 8.257 | **121.106** | 3.526 | 2005 | 4.719 | 2000 | 1000 |
| 1000 | 1 | 8.814 | **113.457** | 3.674 | 2005 | 5.126 | 2000 | 1000 |
| 1000 | 2 | 8.810 | **113.508** | 3.751 | 2005 | 5.045 | 2000 | 1000 |
| 10000 | 0 | 80.870 | **123.656** | 33.633 | 20005 | 47.115 | 20000 | 10000 |
| 10000 | 1 | 85.945 | **116.353** | 36.241 | 20005 | 49.577 | 20000 | 10000 |
| 10000 | 2 | 83.257 | **120.110** | 34.813 | 20005 | 48.316 | 20000 | 10000 |

## Reproduce

```bash
docker compose up mysql -d
bin/benchmark.py all --backend mysql --sizes 1000,10000 --warmups 1 --runs 3 --output benchmark-results/mysql-20261223T141448Z.jsonl --conn-max-age 60
bin/benchmark.py report benchmark-results/mysql-20261223T141448Z.jsonl --output docs/benchmarks/mysql.md
```
