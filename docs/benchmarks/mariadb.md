# dj_queue mariadb Benchmark Report

> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.

Generated: 2026-12-23T14:14:48.181646+00:00

## Environment

- backend: `mariadb`
- database: `mysql` `dj_queue_benchmark`
- database version: `12.3.4-MariaDB-ubu2404`
- Python: `3.15.2`
- Django: `6.1.3`
- psycopg implementation: `None`
- dj_queue: `0.20.0`
- platform: `macOS-27.2.1-arm64-arm-64bit-Mach-O`
- machine: `arm64`
- revision: `3aa689bcaf39`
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
| 1000 | 0 | 2.471 | 404.758 | 4 | **2.914** | 1000 | 1000 | 2.469 | 2.463 | 3.640 |
| 1000 | 1 | 2.363 | 423.182 | 4 | **3.011** | 1000 | 1000 | 2.361 | 2.321 | 3.894 |
| 1000 | 2 | 4.062 | 246.203 | 4 | **5.770** | 1000 | 1000 | 4.060 | 2.762 | 7.961 |
| 10000 | 0 | 24.236 | 412.616 | 4 | **2.994** | 10000 | 10000 | 2.422 | 2.442 | 3.617 |
| 10000 | 1 | 25.679 | 389.417 | 4 | **2.933** | 10000 | 10000 | 2.566 | 2.401 | 3.444 |
| 10000 | 2 | 29.489 | 339.112 | 4 | **4.132** | 10000 | 10000 | 2.947 | 2.779 | 5.465 |

### `bulk-enqueue`: bulk immediate enqueue throughput and SQL statement count

- key metric: **`jobs_per_second`** - bulk enqueue throughput; `query_count` should stay nearly fixed as size grows
- healthy local baseline: `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds
- use case: imports, backfills, and fan-out jobs that enqueue many independent tasks
- mechanics: calls `DjQueueBackend.enqueue_all()` for immediate unconstrained jobs, including bulk job and ready-row inserts plus batched result creation

| size | run | duration_seconds | **jobs_per_second** | query_count | ready_count | job_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.144 | **6924.187** | 4 | 1000 | 1000 |
| 1000 | 1 | 0.131 | **7642.701** | 4 | 1000 | 1000 |
| 1000 | 2 | 0.147 | **6824.749** | 4 | 1000 | 1000 |
| 10000 | 0 | 0.966 | **10355.640** | 4 | 10000 | 10000 |
| 10000 | 1 | 0.939 | **10650.299** | 4 | 10000 | 10000 |
| 10000 | 2 | 0.878 | **11394.126** | 4 | 10000 | 10000 |

### `scheduled-promotion`: due scheduled-row promotion from a mixed due/future backlog

- key metric: **`rows_per_second`** - due scheduled-row promotion throughput; higher is better
- healthy local baseline: `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds
- use case: delayed-job bursts where the dispatcher must move due work into ready state
- mechanics: seeds equal due and future scheduled backlogs, then calls `promote_scheduled_jobs()` in batches until no due rows remain

| size | run | duration_seconds | **rows_per_second** | ready_count | promoted_count | future_scheduled_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | 0.066 | **15175.975** | 1000 | 1000 | 1000 |
| 1000 | 1 | 0.073 | **13761.862** | 1000 | 1000 | 1000 |
| 1000 | 2 | 0.064 | **15657.201** | 1000 | 1000 | 1000 |
| 10000 | 0 | 0.745 | **13422.100** | 10000 | 10000 | 10000 |
| 10000 | 1 | 0.674 | **14840.961** | 10000 | 10000 | 10000 |
| 10000 | 2 | 0.717 | **13947.452** | 10000 | 10000 | 10000 |

### `recurring-scale`: scheduler poll cost for persisted not-due recurring rows

- key metric: **`duration_seconds`** - scheduler no-op poll duration over persisted not-due recurring rows; lower is better
- healthy local baseline: `<= 0.025 seconds` for a no-op poll over 10k not-due schedules
- use case: large recurring-task catalogs where most scheduler ticks should be cheap no-ops
- mechanics: seeds dynamic recurring definitions with future `next_run_at` values, then runs one `Scheduler.poll_once()` without firing jobs

| size | run | **duration_seconds** | rows_per_second | query_count | fired_count | recurring_task_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **0.002** | 650530.060 | 1 | 0 | 1000 |
| 1000 | 1 | **0.001** | 792837.804 | 1 | 0 | 1000 |
| 1000 | 2 | **0.001** | 804181.720 | 1 | 0 | 1000 |
| 10000 | 0 | **0.010** | 960418.750 | 1 | 0 | 10000 |
| 10000 | 1 | **0.012** | 814976.513 | 1 | 0 | 10000 |
| 10000 | 2 | **0.007** | 1462451.484 | 1 | 0 | 10000 |

### `worker-drain`: async supervisor drain throughput for no-op ready jobs

- key metric: **`jobs_per_second`** - end-to-end ready-job drain throughput through the async runtime; higher is better
- healthy local baseline: `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds
- use case: steady ready-queue processing by embedded or standalone async workers
- mechanics: seeds ready rows directly, starts `AsyncSupervisor`, and drains no-op jobs through worker claim, execution, completion, and finished-job retention

| size | run | duration_seconds | **jobs_per_second** | finished_count | ready_count | claimed_count | completed_count | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 0.549 | **1821.594** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 1 | 0.556 | **1797.204** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 1000 | 2 | 0.541 | **1848.438** | 1000 | 0 | 0 | 1000 | 1000 | True | 4 |
| 10000 | 0 | 5.123 | **1951.873** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 1 | 5.161 | **1937.634** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |
| 10000 | 2 | 5.068 | **1973.085** | 10000 | 0 | 0 | 10000 | 10000 | True | 4 |

### `default-worker-drain`: `manage.py dj_queue` drain throughput with every option at its default

- key metric: **`jobs_per_second`** - no-op job throughput of an unconfigured project; higher is better
- healthy local baseline: `>= 200 jobs/sec` with three worker threads that reconnect for each job
- use case: what a project gets before anyone tunes it
- mechanics: runs the command in fork mode with empty `OPTIONS` and `CONN_MAX_AGE = 0`, and measures from the first finished job to the last

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 3.861 | **259.019** | 1000 |
| 1000 | 1 | 3.906 | **256.029** | 1000 |
| 1000 | 2 | 4.033 | **247.984** | 1000 |
| 10000 | 0 | 42.545 | **235.048** | 10000 |
| 10000 | 1 | 38.244 | **261.481** | 10000 |
| 10000 | 2 | 38.392 | **260.470** | 10000 |

### `default-pickup-latency`: time from enqueue to start on an idle runtime with default options

- key metric: **`latency_p95_ms`** - wait before a worker claims a job; lower is better
- healthy local baseline: `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone
- use case: jobs that a person waits for, such as an export or a confirmation email
- mechanics: enqueues up to 100 jobs, one every 130 ms, and compares each job's `started_at` with its `created_at`

| size | run | **latency_p95_ms** | latency_mean_ms | latency_p50_ms | latency_p99_ms | sample_count |
|---|---|---|---|---|---|---|
| 1000 | 0 | **106.929** | 53.390 | 51.738 | 114.776 | 100 |
| 1000 | 1 | **108.661** | 55.339 | 52.561 | 113.534 | 100 |
| 1000 | 2 | **111.633** | 54.029 | 49.283 | 114.917 | 100 |
| 10000 | 0 | **109.001** | 53.563 | 47.655 | 114.432 | 100 |
| 10000 | 1 | **107.056** | 54.321 | 52.001 | 111.912 | 100 |
| 10000 | 2 | **107.982** | 50.954 | 49.094 | 114.399 | 100 |

### `coroutine-drain`: one coroutine worker with tasks that wait 100 ms for I/O

- key metric: **`jobs_per_second`** - throughput of 200 coroutines in one process; higher is better
- healthy local baseline: `>= 300 jobs/sec`, where 8 threads reach at most 80
- use case: webhooks, API calls, and other work that mostly waits
- mechanics: runs the command with `coroutines` set to 200 and drains `async def` tasks

| size | run | duration_seconds | **jobs_per_second** | finished_count |
|---|---|---|---|---|
| 1000 | 0 | 1.015 | **985.388** | 1000 |
| 1000 | 1 | 1.001 | **999.479** | 1000 |
| 1000 | 2 | 0.975 | **1025.525** | 1000 |
| 10000 | 0 | 11.066 | **903.708** | 10000 |
| 10000 | 1 | 10.101 | **989.973** | 10000 |
| 10000 | 2 | 9.957 | **1004.285** | 10000 |

### `concurrency-contention`: one hot concurrency key through enqueue, block, release, and unblock

- key metric: **`drain_jobs_per_second`** - serialized hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k serialized hot-key drain in under 6 minutes
- use case: per-tenant, per-account, or external API limits where one hot key must serialize work
- mechanics: enqueues jobs sharing one concurrency key so all but one block, then drains with `claim_ready_jobs()` and `execute_claimed_job()` to cover semaphore handoff and unblock

| size | run | enqueue_jobs_per_second | enqueue_query_count | **drain_jobs_per_second** | drain_query_count | claim_query_count | execute_query_count | finished_count | drain_duration_seconds | enqueue_duration_seconds |
|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 260.852 | 3000 | **58.658** | 11999 | 6000 | 5999 | 1000 | 17.048 | 3.834 |
| 1000 | 1 | 420.049 | 3000 | **67.325** | 11999 | 6000 | 5999 | 1000 | 14.853 | 2.381 |
| 1000 | 2 | 335.343 | 3000 | **59.761** | 11999 | 6000 | 5999 | 1000 | 16.733 | 2.982 |
| 10000 | 0 | 290.958 | 30000 | **52.195** | 119999 | 60000 | 59999 | 10000 | 191.588 | 34.369 |
| 10000 | 1 | 369.181 | 30000 | **50.313** | 119999 | 60000 | 59999 | 10000 | 198.757 | 27.087 |
| 10000 | 2 | 347.852 | 30000 | **50.337** | 119999 | 60000 | 59999 | 10000 | 198.661 | 28.748 |

### `runtime-hot-key-contention`: async runtime drain throughput for one hot concurrency key

- key metric: **`drain_jobs_per_second`** - real worker-runtime hot-key drain throughput after enqueue; higher is better
- healthy local baseline: `>= 30 jobs/sec` for a 10k hot-key runtime drain in under 6 minutes
- use case: runtime behavior for per-tenant, per-account, or external API limits under worker polling
- mechanics: enqueues jobs sharing one concurrency key, starts `AsyncSupervisor`, and waits for workers to drain through claim, execution, completion, semaphore handoff, and polling

| size | run | enqueue_jobs_per_second | **drain_jobs_per_second** | finished_count | ready_count | blocked_count | claimed_count | completed_count | drain_duration_seconds | enqueue_duration_seconds | job_count | preserve_finished_jobs | runner_count |
|---|---|---|---|---|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 369.087 | **74.075** | 1000 | 0 | 0 | 0 | 1000 | 13.500 | 2.709 | 1000 | True | 4 |
| 1000 | 1 | 360.761 | **72.363** | 1000 | 0 | 0 | 0 | 1000 | 13.819 | 2.772 | 1000 | True | 4 |
| 1000 | 2 | 362.113 | **70.719** | 1000 | 0 | 0 | 0 | 1000 | 14.140 | 2.762 | 1000 | True | 4 |
| 10000 | 0 | 346.398 | **76.843** | 10000 | 0 | 0 | 0 | 10000 | 130.135 | 28.869 | 10000 | True | 4 |
| 10000 | 1 | 308.111 | **76.489** | 10000 | 0 | 0 | 0 | 10000 | 130.737 | 32.456 | 10000 | True | 4 |
| 10000 | 2 | 344.803 | **77.426** | 10000 | 0 | 0 | 0 | 10000 | 129.156 | 29.002 | 10000 | True | 4 |

### `ordered-selector-claim`: ordered exact-queue claiming and drain throughput

- key metric: **`jobs_per_second`** - selector-heavy claim and drain throughput; higher is better
- healthy local baseline: `>= 60 jobs/sec` for a 10k exact-selector drain in under 3 minutes
- use case: workers with ordered queue preferences, priority lanes, or queue-isolated tenants
- mechanics: seeds three queues and drains with exact ordered selectors to cover selector ordering, claim locking, query shape, and completion

| size | run | duration_seconds | **jobs_per_second** | claim_duration_seconds | claim_query_count | execute_duration_seconds | execute_query_count | finished_count |
|---|---|---|---|---|---|---|---|---|
| 1000 | 0 | 6.811 | **146.818** | 3.187 | 2005 | 3.612 | 2000 | 1000 |
| 1000 | 1 | 7.614 | **131.340** | 3.538 | 2005 | 4.062 | 2000 | 1000 |
| 1000 | 2 | 8.774 | **113.967** | 3.980 | 2005 | 4.779 | 2000 | 1000 |
| 10000 | 0 | 82.485 | **121.235** | 38.254 | 20005 | 44.084 | 20000 | 10000 |
| 10000 | 1 | 82.576 | **121.101** | 38.295 | 20005 | 44.136 | 20000 | 10000 |
| 10000 | 2 | 71.984 | **138.920** | 33.217 | 20005 | 38.642 | 20000 | 10000 |

## Reproduce

```bash
docker compose up mariadb -d
bin/benchmark.py all --backend mariadb --sizes 1000,10000 --warmups 1 --runs 3 --output benchmark-results/mariadb-20261223T133208Z.jsonl --conn-max-age 60
bin/benchmark.py report benchmark-results/mariadb-20261223T133208Z.jsonl --output docs/benchmarks/mariadb.md
```
