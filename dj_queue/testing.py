"""Runs queued jobs inside a test, without a worker."""

import sys
import threading
from collections.abc import Sequence
from contextlib import contextmanager

from django.tasks import TaskResult, TaskResultStatus
from django.tasks.signals import task_finished

from dj_queue.config import load_backend_config
from dj_queue.operations.claiming import claim_ready_jobs, release_claimed_jobs
from dj_queue.operations.execution import execute_claimed_job
from dj_queue.operations.jobs import promote_failed_job_retries, promote_scheduled_jobs

PROMOTION_BATCH_SIZE = 500


def run_pending_jobs(
  *,
  queues: str | Sequence[str] | None = None,
  backend_alias: str = "default",
  raise_errors: bool = True,
  max_jobs: int = 1000,
) -> list[TaskResult]:
  """Run ready jobs in this thread until none are left, and return one result per attempt.

  Jobs that these jobs enqueue run too. Scheduled jobs and retries run only when they are due.
  The exception of a job that fails for good is raised, unless raise_errors is false.
  """
  config = load_backend_config(backend_alias)
  attempts = []
  with _finished_attempts(attempts):
    while True:
      promote_scheduled_jobs(batch_size=PROMOTION_BATCH_SIZE, config=config)
      promote_failed_job_retries(batch_size=PROMOTION_BATCH_SIZE, config=config)
      claimed_jobs = claim_ready_jobs(
        limit=1, queues=queues, backend_alias=backend_alias, config=config
      )
      if not claimed_jobs:
        return [result for result, _error in attempts]
      if len(attempts) >= max_jobs:
        release_claimed_jobs(claimed_jobs, process=None, config=config)
        raise RuntimeError(f"more than {max_jobs} jobs ran, do these jobs enqueue each other?")

      execute_claimed_job(claimed_jobs[0], backend_alias=backend_alias, config=config)
      result, error = attempts[-1]
      if raise_errors and error is not None and result.status == TaskResultStatus.FAILED:
        raise error


@contextmanager
def _finished_attempts(attempts):
  thread_id = threading.get_ident()

  def receive(task_result, **_kwargs):
    if threading.get_ident() == thread_id:
      attempts.append((task_result, sys.exc_info()[1]))

  task_finished.connect(receive)
  try:
    yield
  finally:
    task_finished.disconnect(receive)
