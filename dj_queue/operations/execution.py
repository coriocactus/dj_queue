"""Runs claimed jobs and stores their finished or failed outcome."""

import traceback
from copy import copy
from uuid import UUID

from django.db import transaction
from django.db.models import Q
from django.tasks import TaskContext
from django.utils import timezone
from django.utils.module_loading import import_string

from dj_queue.config import resolve_backend_config
from dj_queue.db import (
  database_capabilities,
  owns_transaction,
  retry_transient_database_errors,
)
from dj_queue.exceptions import EnqueueError
from dj_queue.log import event_logging_enabled, log_event, log_failed_attempt
from dj_queue.models import (
  ClaimedExecution,
  Job,
  RecurringExecution,
)
from dj_queue.operations.claiming import ClaimedJob
from dj_queue.operations.concurrency import release_concurrency_slot
from dj_queue.operations.enqueue import _normalize_json_round_trip
from dj_queue.operations.retries import next_retry_at
from dj_queue.operations.state_rows import (
  _ensure_no_other_execution_state,
  _failed_execution_row,
)
from dj_queue.sql import backend_sql
from dj_queue.sql import common as sql_common
from dj_queue.task_results import attempt_worker_ids, task_result_for_claimed_job
from dj_queue.task_signals import send_task_failed, send_task_started, send_task_succeeded


def execute_claimed_job(
  job: ClaimedJob | Job | UUID | str,
  *,
  backend_alias: str = "default",
  config=None,
) -> Job:
  if isinstance(job, ClaimedJob):
    claimed_job = job
  else:
    job_id = job
    if isinstance(job, Job):
      job_id, backend_alias = job.pk, job.backend_alias
    claimed_job = _load_claimed_job(job_id, config=resolve_backend_config(backend_alias, config))
  job = claimed_job.job
  config = resolve_backend_config(job.backend_alias, config)
  task = None
  try:
    task = import_string(job.task_path)
    args = list(job.payload.get("args", []))
    kwargs = dict(job.payload.get("kwargs", {}))
  except KeyboardInterrupt:
    raise
  except BaseException as exc:
    return _execution_failure_outcome(
      claimed_job, exc, task=task, failure_kind="task_import", config=config
    )

  try:
    return_value = _call_task(task, claimed_job, job, args, kwargs, config=config)
  except KeyboardInterrupt:
    raise
  except BaseException as exc:
    # a task that exits or cancels itself has failed, and must not take its worker with it
    return _execution_failure_outcome(
      claimed_job, exc, task=task, failure_kind="task_execution", config=config
    )

  return _store_return_value(claimed_job, return_value, task=task, config=config)


async def aexecute_claimed_job(claimed_job, *, config, call_task, run_sync):
  """Execute a claimed job from an event loop.

  call_task runs the task. Everything around it may use the database and goes through run_sync,
  which runs a function in a thread.
  """
  call = await run_sync(_begin_attempt, claimed_job, config)
  if call is None:
    return
  task, args, kwargs = call
  try:
    return_value = await call_task(task, args, kwargs)
  except KeyboardInterrupt:
    raise
  except BaseException as error:
    await run_sync(_fail_attempt, claimed_job, error, task, config)
  else:
    await run_sync(_finish_attempt, claimed_job, return_value, task, config)


def _begin_attempt(claimed_job, config):
  job = claimed_job.job
  task = None
  failure_kind = "task_import"
  try:
    task = import_string(job.task_path)
    args = list(job.payload.get("args", []))
    kwargs = dict(job.payload.get("kwargs", {}))
    failure_kind = "task_execution"
    args = _begin_call(task, claimed_job, job, args, config=config)
  except KeyboardInterrupt:
    raise
  except BaseException as exc:
    _execution_failure_outcome(
      claimed_job, exc, task=task, failure_kind=failure_kind, config=config
    )
    return None
  return task, args, kwargs


def _finish_attempt(claimed_job, return_value, task, config):
  return _store_return_value(claimed_job, return_value, task=task, config=config)


def _fail_attempt(claimed_job, error, task, config):
  try:
    # raised again in this thread, because django's receiver logs the exception being handled
    raise error
  except BaseException:
    return _execution_failure_outcome(
      claimed_job, error, task=task, failure_kind="task_execution", config=config
    )


def _store_return_value(claim, return_value, *, task, config):
  try:
    return_value = _normalize_return_value(return_value)
  except ValueError as exc:
    return _execution_failure_outcome(
      claim,
      exc,
      task=task,
      failure_kind="result_serialization",
      config=config,
    )

  return complete_claimed_job(claim, return_value, task=task, config=config)


def _call_task(task, claimed_job, job, args, kwargs, *, config):
  args = _begin_call(task, claimed_job, job, args, config=config)
  return task.call(*args, **kwargs)


def _begin_call(task, claimed_job, job, args, *, config):
  if task.takes_context:
    if claimed_job is None:
      claimed_job = _load_claimed_job(job.id, config=config)
    if not isinstance(claimed_job, ClaimedJob):
      raise RuntimeError("ClaimedJob is required for task context execution")
    context = TaskContext(task_result=task_result_for_claimed_job(task, claimed_job))
    args = [context, *args]
  send_task_started(job, task=task, claimed_job=claimed_job, config=config)
  return args


def _execution_failure_outcome(job, error, *, task, failure_kind, config):
  return fail_claimed_job(
    job,
    error,
    traceback_text=traceback.format_exc(),
    task=task,
    failure_kind=failure_kind,
    config=config,
  )


def complete_claimed_job(job, return_value, *, config, task=None):
  alias = config.database_alias
  claimed_job, job = _split_claim(job, config=config)
  job = _with_attempt(job, claimed_job)
  statement_is_transaction = (
    config.preserve_finished_jobs
    and not job.concurrency_key
    and database_capabilities(alias).backend_family == "postgresql"
    and owns_transaction(alias)
  )

  def complete_transition():
    completed = copy(job)
    if statement_is_transaction:
      _delete_claimed_and_finish_job_if_no_execution_state(
        alias,
        completed,
        return_value,
        claimed_job=claimed_job,
        finished_at=timezone.now(),
      )
      return completed

    with transaction.atomic(using=alias):
      now = timezone.now()

      if config.preserve_finished_jobs:
        if database_capabilities(alias).backend_family == "postgresql":
          _delete_claimed_and_finish_job_if_no_execution_state(
            alias,
            completed,
            return_value,
            claimed_job=claimed_job,
            finished_at=now,
          )
        else:
          _delete_claimed_execution(alias, job, claimed_job)
          _finish_job_if_no_execution_state(alias, completed, return_value, finished_at=now)
      else:
        _delete_claimed_execution(alias, job, claimed_job)
        _delete_job_if_no_execution_state(alias, job)
        completed.finished_at = now
        completed.return_value = return_value

      release_concurrency_slot(job, task=task, config=config)
    return completed

  completed = retry_transient_database_errors(complete_transition, using=alias)
  if event_logging_enabled():
    log_event(
      "job.executed",
      backend_alias=config.backend_alias,
      job_id=str(job.id),
      status="success",
    )
  send_task_succeeded(completed, task=task, claimed_job=claimed_job, config=config)
  return completed


def fail_claimed_job(
  job,
  error,
  *,
  config,
  traceback_text="",
  task=None,
  failure_kind="runtime",
):
  alias = config.database_alias
  claimed_job, job = _split_claim(job, config=config)
  job = _with_attempt(job, claimed_job)
  now = timezone.now()
  retry_at = None
  # any other failure repeats itself, or comes after the task has already completed
  if failure_kind == "task_execution":
    retry_at = next_retry_at(task, error, attempts=len(job.worker_ids), now=now)

  def fail_transition():
    with transaction.atomic(using=alias):
      _delete_claimed_execution(alias, job, claimed_job)
      Job.objects.using(alias).filter(pk=job.pk).update(
        worker_ids=job.worker_ids, started_at=job.started_at, updated_at=now
      )
      _ensure_no_other_execution_state(alias, job, ignored_models=(ClaimedExecution,))
      _failed_execution_row(job, error, traceback_text=traceback_text, retry_at=retry_at).save(
        using=alias
      )

      release_concurrency_slot(job, task=task, config=config)

  retry_transient_database_errors(fail_transition, using=alias)
  log_failed_attempt(
    job,
    error,
    retry_at=retry_at,
    backend_alias=config.backend_alias,
    failure_kind=failure_kind,
  )
  # callers fail a job while handling its error, which django's receiver logs
  send_task_failed(
    job,
    error,
    traceback_text=traceback_text,
    task=task,
    claimed_job=claimed_job,
    retry_at=retry_at,
    config=config,
  )
  return job


def _normalize_return_value(return_value):
  return _normalize_json_round_trip(
    return_value,
    exception_class=ValueError,
    message="return value must be JSON round-trippable",
  )


def _load_claimed_job(job_id, *, config):
  claimed = (
    ClaimedExecution.objects.using(config.database_alias)
    .select_related("job", "process")
    .get(job_id=job_id, job__backend_alias=config.backend_alias)
  )
  return ClaimedJob(
    job=claimed.job,
    claimed_at=claimed.created_at,
    worker_ids=attempt_worker_ids(claimed.job, claimed.process),
    process_id=claimed.process_id,
  )


def _split_claim(job, *, config):
  if isinstance(job, ClaimedJob):
    return job, _resolve_claimed_job(job.job, config=config)
  return None, _resolve_claimed_job(job, config=config)


def _with_attempt(job, claimed_job):
  attempted = copy(job)
  if claimed_job is None:
    attempted.worker_ids = list(attempt_worker_ids(job, None))
    attempted.started_at = None
  else:
    attempted.worker_ids = list(claimed_job.worker_ids)
    attempted.started_at = claimed_job.claimed_at
  return attempted


def _resolve_claimed_job(job, *, config):
  if isinstance(job, Job):
    if job.backend_alias != config.backend_alias:
      raise ClaimedExecution.DoesNotExist
    return job

  try:
    return Job.objects.using(config.database_alias).get(pk=job, backend_alias=config.backend_alias)
  except Job.DoesNotExist as exc:
    raise ClaimedExecution.DoesNotExist from exc


def _delete_claimed_execution(alias, job, claimed_job):
  claims = ClaimedExecution.objects.using(alias).filter(job_id=job.id)
  if claimed_job is not None:
    # recovery can have failed this claim and a retry can have given the job to another worker,
    # while a claim without a process is this one after its process row was deleted
    claims = claims.filter(Q(process_id=claimed_job.process_id) | Q(process_id=None))
  deleted, _ = claims.delete()
  if not deleted:
    raise ClaimedExecution.DoesNotExist


def _finish_job_if_no_execution_state(alias, job, return_value, *, finished_at):
  updated = sql_common.finish_job_if_no_execution_state(
    alias, job, return_value, finished_at=finished_at
  )
  if updated != 1:
    raise EnqueueError(f"job {job.id} already has an execution-state row")
  job.finished_at = finished_at
  job.return_value = return_value
  job.updated_at = finished_at


def _delete_job_if_no_execution_state(alias, job):
  # the collector would also delete from every state table the guard proves empty
  RecurringExecution.objects.using(alias).filter(job_id=job.id).delete()
  if sql_common.delete_job_if_no_execution_state(alias, job) != 1:
    raise EnqueueError(f"job {job.id} already has an execution-state row")


def _delete_claimed_and_finish_job_if_no_execution_state(
  alias, job, return_value, *, claimed_job, finished_at
):
  finished, conflicted = backend_sql(alias).delete_claimed_and_finish_job_if_no_execution_state(
    alias,
    job,
    return_value,
    finished_at=finished_at,
    held_by_any_process=claimed_job is None,
    process_id=None if claimed_job is None else claimed_job.process_id,
  )
  if conflicted:
    raise EnqueueError(f"job {job.id} already has an execution-state row")
  if not finished:
    raise ClaimedExecution.DoesNotExist
  job.finished_at = finished_at
  job.return_value = return_value
  job.updated_at = finished_at
