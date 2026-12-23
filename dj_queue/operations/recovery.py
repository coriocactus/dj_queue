"""Fails the claims of workers that crashed, stopped responding, or disappeared."""

from django.db import transaction
from django.utils import timezone

from dj_queue.db import locked_queryset, retry_transient_database_errors, run_on_commit
from dj_queue.log import log_failed_attempt
from dj_queue.models import (
  ClaimedExecution,
  FailedExecution,
  Job,
  Process,
)
from dj_queue.operations.concurrency import (
  release_concurrency_slot,
  release_recovered_concurrency_slots,
)
from dj_queue.operations.retries import next_retry_at, task_with_policy
from dj_queue.operations.state_rows import (
  _ensure_job_ids_have_no_other_execution_state,
  _failed_execution_row,
)
from dj_queue.task_results import attempt_worker_ids
from dj_queue.task_signals import send_tasks_failed_on_commit


def fail_orphaned_claimed_jobs(error, *, config, traceback_text="", batch_size=500):
  alias = config.database_alias

  def fail_transition():
    with transaction.atomic(using=alias):
      claimed_rows = list(
        locked_queryset(
          ClaimedExecution.objects.using(alias)
          .select_related("job")
          .filter(process__isnull=True, job__backend_alias=config.backend_alias)
          .order_by("id"),
          use_skip_locked=config.use_skip_locked,
        )[:batch_size]
      )
      return _fail_claimed_jobs(
        _jobs_with_attempt(claimed_rows, None),
        error,
        traceback_text=traceback_text,
        config=config,
      )

  return retry_transient_database_errors(fail_transition, using=alias)


def fail_claimed_jobs_for_process(
  process,
  error,
  *,
  config,
  traceback_text="",
  delete_process=False,
):
  if process is None:
    return []

  alias = config.database_alias

  def fail_transition():
    with transaction.atomic(using=alias):
      claimed_rows = (
        ClaimedExecution.objects.using(alias).select_related("job").filter(process_id=process.id)
      )
      jobs = _jobs_with_attempt(claimed_rows, process)
      failed_jobs = _fail_claimed_jobs(jobs, error, traceback_text=traceback_text, config=config)
      if delete_process:
        Process.objects.using(alias).filter(pk=process.pk).delete()
      return failed_jobs

  return retry_transient_database_errors(fail_transition, using=alias)


def fail_claimed_jobs_for_child(*, pid, name, supervisor_id, error, config, traceback_text=""):
  process = (
    Process.objects.using(config.database_alias)
    .filter(
      pid=pid,
      name=name,
      supervisor_id=supervisor_id,
      backend_alias=config.backend_alias,
    )
    .first()
  )
  return fail_claimed_jobs_for_process(
    process,
    error,
    traceback_text=traceback_text,
    delete_process=True,
    config=config,
  )


def prune_stale_processes(
  *,
  cutoff,
  error,
  config,
  traceback_text="",
  exclude_process=None,
  batch_size=500,
):
  alias = config.database_alias
  backend_alias = config.backend_alias

  def prune_transition():
    pruned_processes = []
    with transaction.atomic(using=alias):
      queryset = Process.objects.using(alias).filter(
        backend_alias=backend_alias,
        last_heartbeat_at__lt=cutoff,
      )
      if exclude_process is not None:
        queryset = queryset.exclude(pk=exclude_process.pk)

      stale_processes = list(
        locked_queryset(
          queryset.order_by("last_heartbeat_at", "id"),
          use_skip_locked=config.use_skip_locked,
        )[:batch_size]
      )
      if not stale_processes:
        return []

      remaining = batch_size
      for process in stale_processes:
        claimed_rows = list(
          ClaimedExecution.objects.using(alias)
          .select_related("job")
          .filter(process_id=process.id)
          .order_by("id")[:remaining]
        )
        jobs = _jobs_with_attempt(claimed_rows, process)
        deleted, _ = (
          Process.objects.using(alias)
          .filter(
            pk=process.pk,
            backend_alias=backend_alias,
            last_heartbeat_at__lt=cutoff,
          )
          .delete()
        )
        if not deleted:
          continue

        _fail_claimed_jobs(jobs, error, traceback_text=traceback_text, config=config)
        pruned_processes.append(process)
        remaining -= len(jobs)
        if remaining == 0:
          break
      return pruned_processes

  return retry_transient_database_errors(prune_transition, using=alias)


def _jobs_with_attempt(claimed_rows, process):
  now = timezone.now()
  jobs = []
  for claimed in claimed_rows:
    job = claimed.job
    job.worker_ids = list(attempt_worker_ids(job, process))
    job.started_at = claimed.created_at
    job.updated_at = now
    jobs.append(job)
  return jobs


def _fail_claimed_jobs(jobs, error, *, traceback_text, config):
  jobs = list(jobs)
  if not jobs:
    return []
  backend_alias = config.backend_alias
  for job in jobs:
    if job.backend_alias != backend_alias:
      raise ClaimedExecution.DoesNotExist

  alias = config.database_alias
  job_ids = [job.id for job in jobs]
  now = timezone.now()
  failures = [
    (
      job,
      error,
      next_retry_at(task_with_policy(job), error, attempts=len(job.worker_ids), now=now),
    )
    for job in jobs
  ]

  with transaction.atomic(using=alias):
    deleted, _ = ClaimedExecution.objects.using(alias).filter(job_id__in=job_ids).delete()
    if deleted != len(job_ids):
      raise ClaimedExecution.DoesNotExist
    _ensure_job_ids_have_no_other_execution_state(
      alias,
      job_ids,
      ignored_models=(ClaimedExecution,),
    )
    Job.objects.using(alias).bulk_update(jobs, ["worker_ids", "started_at", "updated_at"])
    FailedExecution.objects.using(alias).bulk_create(
      [
        _failed_execution_row(job, error, traceback_text=traceback_text, retry_at=retry_at)
        for job, error, retry_at in failures
      ]
    )

    for job in release_recovered_concurrency_slots(jobs, config=config):
      release_concurrency_slot(job, config=config)

  def log_failures():
    for job, _error, retry_at in failures:
      log_failed_attempt(job, error, retry_at=retry_at, backend_alias=backend_alias)

  run_on_commit(log_failures, using=alias)
  send_tasks_failed_on_commit(failures, traceback_text=traceback_text, config=config)
  return jobs
