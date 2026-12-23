"""The worker runner, which claims ready jobs and executes them in a thread pool."""

import threading
import time
import traceback

from django.utils import timezone

from dj_queue.db import serialized_write
from dj_queue.exceptions import ProcessExitError
from dj_queue.models import Process
from dj_queue.operations.claiming import claim_ready_jobs, release_claimed_jobs
from dj_queue.operations.execution import execute_claimed_job, fail_claimed_job
from dj_queue.runtime.base import BaseRunner, app_executor, sqlite_retry
from dj_queue.runtime.errors import handle_thread_error
from dj_queue.runtime.notify import build_wakeup_backend
from dj_queue.runtime.pool import WorkerPool

NOTIFIED_IDLE_INTERVAL = 1.0


class Worker(BaseRunner):
  process_kind = "Worker"
  hook_prefix = "worker"

  def __init__(self, config, *, pool=None, wakeup_backend=None, **kwargs):
    super().__init__(config, **kwargs)
    self.pool = pool or self._build_pool()
    self._submitted_jobs = {}
    self._idle = False
    self.wakeup_backend = wakeup_backend or build_wakeup_backend(
      queues=config.queues,
      wake_up=self.sleeper.wake_up,
      config=self.backend_config,
    )

  def start(self):
    process = super().start()
    self.wakeup_backend.start()
    return process

  def _build_pool(self):
    return WorkerPool(self.config.threads, wake_up=self.sleeper.wake_up)

  @property
  def polling_interval(self):
    if self._idle and self.wakeup_backend.receives_notifications:
      return max(self.config.polling_interval, NOTIFIED_IDLE_INTERVAL)
    return self.config.polling_interval

  def poll_once(self):
    if self.stop_requested():
      return []

    idle_capacity = self.pool.idle_capacity
    if idle_capacity <= 0:
      return []
    claim_limit = self._claim_limit(idle_capacity)
    if claim_limit <= 0:
      return []

    with app_executor():
      claimed_jobs = claim_ready_jobs(
        limit=claim_limit,
        queues=self.config.queues,
        process=self.process,
        backend_alias=self.backend_alias,
        config=self.backend_config,
      )

    self._idle = not claimed_jobs

    submitted_jobs = []
    for claimed_job in claimed_jobs:
      try:
        future = self.pool.submit(self._execute_job, claimed_job)
      except Exception as exc:
        self._handle_submit_error(claimed_job, exc)
        continue
      self._submitted_jobs[future] = claimed_job
      future.add_done_callback(self._handle_future)
      submitted_jobs.append(claimed_job)
    return submitted_jobs

  def stop(self, *, timeout=None):
    if timeout is None:
      timeout = self.shutdown_timeout
    deadline = time.monotonic() + timeout

    process = self._begin_stop(stop_heartbeat=False)
    if process is None:
      return True

    finish_lock = threading.Lock()

    def finish():
      with finish_lock:
        if self.process is None:
          return
        self._stop_heartbeat_thread()
        try:
          with app_executor():
            self._finish_stop(process)
        except Exception as error:
          handle_thread_error(
            error, context=f"{self.hook_prefix}.stop", config=self.backend_config
          )
          # the row is left to supervisor replacement or stale-process pruning
          self.process = None
      return

    self.wakeup_backend.stop(timeout=timeout)
    self._release_unstarted_jobs(process)
    drained = self.pool.shutdown(max(deadline - time.monotonic(), 0), on_drained=finish)
    if drained:
      finish()
    else:
      self._mark_shutdown_draining(process, timeout=timeout)
    return drained

  def process_metadata(self):
    return {
      "queues": list(self.config.queues),
      "threads": self.config.threads,
      "prefetch_multiplier": self.config.prefetch_multiplier,
      "polling_interval": self.config.polling_interval,
    }

  def _claim_limit(self, idle_capacity):
    prefetch_limit = self.config.threads * self.config.prefetch_multiplier
    return max(0, prefetch_limit - self.pool.in_flight)

  def _release_unstarted_jobs(self, process):
    # the executor never runs a future that it let us cancel
    unstarted_jobs = [
      claimed_job for future, claimed_job in self._submitted_jobs.copy().items() if future.cancel()
    ]
    if not unstarted_jobs:
      return
    try:
      with app_executor():
        release_claimed_jobs(unstarted_jobs, process=process, config=self.backend_config)
    except Exception as error:
      # recovery fails the claims once the process row is gone
      handle_thread_error(error, context=f"{self.hook_prefix}.release", config=self.backend_config)

  def _mark_shutdown_draining(self, process, *, timeout):
    metadata = dict(process.metadata or {})
    metadata.update(
      {
        "shutdown_state": "draining",
        "shutdown_started_at": timezone.now().isoformat(),
        "shutdown_timeout": timeout,
        "active_jobs": self.pool.in_flight,
      }
    )
    process.metadata = metadata
    alias = self.backend_config.database_alias
    with app_executor(), serialized_write(alias):
      sqlite_retry(
        lambda: Process.objects.using(alias).filter(pk=process.pk).update(metadata=metadata),
        alias=alias,
      )

  def _execute_job(self, claimed_job):
    with app_executor():
      return execute_claimed_job(
        claimed_job, backend_alias=self.backend_alias, config=self.backend_config
      )

  def _handle_future(self, future):
    claimed_job = self._submitted_jobs.pop(future, None)
    if future.cancelled():
      return
    try:
      future.result()
    except Exception as exc:
      with app_executor():
        if claimed_job is not None:
          self._fail_claimed_job_after_worker_error(claimed_job, exc)
        handle_thread_error(
          exc,
          context="worker.execute",
          config=self.backend_config,
        )
      self._abort()

  def _handle_submit_error(self, claimed_job, error):
    with app_executor():
      self._fail_claimed_job_after_worker_error(
        claimed_job,
        ProcessExitError("worker stopped before job submission"),
      )
      handle_thread_error(
        error,
        context="worker.submit",
        config=self.backend_config,
      )
    self._abort()

  def _fail_claimed_job_after_worker_error(self, claimed_job, error):
    try:
      fail_claimed_job(
        claimed_job,
        error,
        traceback_text="".join(
          traceback.format_exception(type(error), error, error.__traceback__)
        ),
        config=self.backend_config,
      )
    except Exception as cleanup_error:
      handle_thread_error(
        cleanup_error,
        context="worker.execute.cleanup",
        config=self.backend_config,
      )
