# How to deploy to production

This guide takes a project that works in development and prepares its queue for production. It assumes PostgreSQL.

## Install the PostgreSQL driver

```bash
pip install "dj-queue[postgres]" "psycopg[binary]"
```

## Reuse database connections

By default Django closes a connection after each use, so a worker would connect again for every job. Keep connections open for a minute, and check them before use:

```python
DATABASES = {
  "default": {
    "ENGINE": "django.db.backends.postgresql",
    # your connection settings
    "CONN_MAX_AGE": 60,
    "CONN_HEALTH_CHECKS": True,
  },
}
```

If your tasks change session settings, such as the search path or a role, make each task restore them. Otherwise the next job on the same connection inherits them.

Run the deployment checks. They report connection settings that slow the queue down:

```bash
python manage.py check --deploy
```

## Choose the number of workers

Start with one process for each CPU core and a few threads in each:

```python
TASKS = {
  "default": {
    "BACKEND": "dj_queue.backend.DjQueueBackend",
    "OPTIONS": {
      "workers": [{"queues": "*", "processes": 4, "threads": 5}],
      "shutdown_timeout": 30,
    },
  },
}
```

Then adjust it to your tasks:

- **Tasks that wait for other services:** write them as `async def`, and give them a queue with a [coroutine worker](../README.md#coroutine-workers).
- **Tasks that take minutes:** give them a worker of their own with `"prefetch_multiplier": 1`.
- **Tasks that take milliseconds:** raise `prefetch_multiplier` to `8`.

Each worker thread can hold one connection. Make sure that PostgreSQL's `max_connections` covers your web processes and all worker threads.

## Give running jobs time to finish

On a deploy, your process manager stops the worker with `SIGTERM`. The worker returns jobs that it has not started to the queue. Running jobs get `shutdown_timeout` seconds. A job that is still running after that is stopped and fails.

1. Set `shutdown_timeout` longer than your longest normal task.
2. Set the stop timeout of your process manager a few seconds longer than that.

Add [`@retry`](../README.md#automatic-retries) to tasks that are safe to run twice. A job that a deploy or a crash interrupts then runs again by itself.

## Run the queue as a service

With systemd:

```ini
[Unit]
Description=dj_queue
After=network.target postgresql.service

[Service]
User=app
WorkingDirectory=/srv/app
ExecStart=/srv/app/.venv/bin/python manage.py dj_queue
Restart=on-failure
TimeoutStopSec=40

[Install]
WantedBy=multi-user.target
```

With Docker Compose:

```yaml
services:
  queue:
    image: your-app
    command: python manage.py dj_queue
    init: true
    restart: unless-stopped
    stop_grace_period: 40s
    healthcheck:
      test: ["CMD", "python", "manage.py", "dj_queue_health"]
      interval: 60s
      timeout: 20s
```

You can run the command on several hosts. They share the work and never run the same schedule twice.

## Migrate before you restart

Run `python manage.py migrate` once in each deploy, before the new workers start. A new worker waits up to 60 seconds for the queue's migrations.

## Watch the queue

- **Errors:** connect your error tracker to the [`task_finished` signal](../README.md#django-task-signals). If you set `ADMINS`, Django also emails each failed job. The same section shows how to turn that off.
- **Metrics:** add the [metrics endpoint](../README.md#http-observability-endpoints). Alert on `dj_queue_queue_latency_seconds`, and on `dj_queue_failed_jobs` minus `dj_queue_failed_jobs_awaiting_retry`.
- **Health:** run `python manage.py dj_queue_health` as the health check of the service.

## Keep the tables small

Finished jobs are deleted after one day. Change `clear_finished_jobs_after` if you need their results for longer. Failed jobs stay until you act on them, unless you set `clear_failed_jobs_after`.

PostgreSQL cleans busy tables too rarely by default. Print the recommended settings, review them, and run them once:

```bash
python manage.py dj_queue_postgres_autovacuum
```
