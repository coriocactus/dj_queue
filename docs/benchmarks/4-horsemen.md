# dj_queue Four Horsemen Benchmark Report

> Median key metric on the 10k workload across PostgreSQL, MariaDB, MySQL, and SQLite.

Generated: 2026-12-23T15:08:24.439235+00:00

## Metadata

| metadata | postgres | mariadb | mysql | sqlite |
|---|---|---|---|---|
| database | `postgresql` | `mysql` | `mysql` | `sqlite` |
| database name | `dj_queue_benchmark` | `dj_queue_benchmark` | `dj_queue_benchmark` | `benchmark-results/dj_queue_benchmark.sqlite3` |
| database version | `PostgreSQL 19.0 (Debian 19.0-2.pgdg13+1) on aarch64-unknown-linux-gnu, compiled by gcc (Debian 14.2.0-19) 14.2.0, 64-bit` | `12.3.4-MariaDB-ubu2404` | `9.7.4` | `3.54.1` |
| Python | `3.15.2` | `3.15.2` | `3.15.2` | `3.15.2` |
| Django | `6.1.3` | `6.1.3` | `6.1.3` | `6.1.3` |
| dj_queue | `0.20.0` | `0.20.0` | `0.20.0` | `0.20.0` |
| platform | `macOS-27.2.1-arm64-arm-64bit-Mach-O` | `macOS-27.2.1-arm64-arm-64bit-Mach-O` | `macOS-27.2.1-arm64-arm-64bit-Mach-O` | `macOS-27.2.1-arm64-arm-64bit-Mach-O` |
| machine | `arm64` | `arm64` | `arm64` | `arm64` |
| revision | `c61d286999c9` | `3aa689bcaf39` | `a8fb52c166d1` | `21b384b5a589` |
| workers | `4` | `4` | `4` | `1` |
| worker threads | `8` | `8` | `8` | `1` |
| preserve finished jobs | `True` | `True` | `True` | `True` |
| CONN_MAX_AGE | `60` | `60` | `60` | `0` |

## Scenario keys

| scenario | key metric | meaning | healthy local baseline |
|---|---|---|---|
| `single-enqueue` | `latency_p95_ms` | enqueue tail latency for individual task submissions; lower is better | `<= 15 ms` p95 for request-path enqueue on the 10k local benchmark |
| `bulk-enqueue` | `jobs_per_second` | bulk enqueue throughput; `query_count` should stay nearly fixed as size grows | `>= 6,000 jobs/sec` for 10k independent immediate jobs in under 2 seconds |
| `scheduled-promotion` | `rows_per_second` | due scheduled-row promotion throughput; higher is better | `>= 6,000 rows/sec` for a 10k due-row promotion burst in under 2 seconds |
| `recurring-scale` | `duration_seconds` | scheduler no-op poll duration over persisted not-due recurring rows; lower is better | `<= 0.025 seconds` for a no-op poll over 10k not-due schedules |
| `worker-drain` | `jobs_per_second` | end-to-end ready-job drain throughput through the async runtime; higher is better | `>= 300 jobs/sec` for draining 10k no-op ready jobs in under 35 seconds |
| `default-worker-drain` | `jobs_per_second` | no-op job throughput of an unconfigured project; higher is better | `>= 200 jobs/sec` with three worker threads that reconnect for each job |
| `default-pickup-latency` | `latency_p95_ms` | wait before a worker claims a job; lower is better | `<= 50 ms` p95 with notifications, `<= 150 ms` with polling alone |
| `coroutine-drain` | `jobs_per_second` | throughput of 200 coroutines in one process; higher is better | `>= 300 jobs/sec`, where 8 threads reach at most 80 |
| `held-xmin-worker-drain` | `jobs_per_second` | end-to-end worker-drain throughput while a second connection pins xmin; higher is better | compare with `worker-drain` and watch dead tuples and relation bytes during the hold |
| `concurrency-contention` | `drain_jobs_per_second` | serialized hot-key drain throughput after enqueue; higher is better | `>= 30 jobs/sec` for a 10k serialized hot-key drain in under 6 minutes |
| `runtime-hot-key-contention` | `drain_jobs_per_second` | real worker-runtime hot-key drain throughput after enqueue; higher is better | `>= 30 jobs/sec` for a 10k hot-key runtime drain in under 6 minutes |
| `ordered-selector-claim` | `jobs_per_second` | selector-heavy claim and drain throughput; higher is better | `>= 60 jobs/sec` for a 10k exact-selector drain in under 3 minutes |

## 10k median key metric comparison

| scenario | key metric | postgres | mariadb | mysql | sqlite |
|---|---|---|---|---|---|
| `single-enqueue` | `latency_p95_ms` | 2.387 | 2.994 | 3.842 | 0.743 |
| `bulk-enqueue` | `jobs_per_second` | 17003.943 | 10650.299 | 8543.859 | 17594.431 |
| `scheduled-promotion` | `rows_per_second` | 17963.156 | 13947.452 | 12729.545 | 14718.037 |
| `recurring-scale` | `duration_seconds` | 0.002 | 0.010 | 0.008 | 0.001 |
| `worker-drain` | `jobs_per_second` | 3582.816 | 1951.873 | 1738.176 | 655.192 |
| `default-worker-drain` | `jobs_per_second` | 332.402 | 260.470 | 245.412 | 490.298 |
| `default-pickup-latency` | `latency_p95_ms` | 14.611 | 107.982 | 113.464 | 101.190 |
| `coroutine-drain` | `jobs_per_second` | 1195.253 | 989.973 | 769.394 | 657.794 |
| `held-xmin-worker-drain` | `jobs_per_second` | 3571.604 | not supported | not supported | not supported |
| `concurrency-contention` | `drain_jobs_per_second` | 118.521 | 50.337 | 49.844 | not supported |
| `runtime-hot-key-contention` | `drain_jobs_per_second` | 98.048 | 76.843 | 59.661 | not supported |
| `ordered-selector-claim` | `jobs_per_second` | 178.337 | 121.235 | 120.110 | not supported |