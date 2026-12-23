"""Moves ready jobs to claimed for a worker, and unstarted claims back to ready."""

from collections.abc import Sequence
from dataclasses import dataclass
from datetime import datetime

from django.db import transaction
from django.db.models import Case, IntegerField, Value, When
from django.utils import timezone

from dj_queue.config import resolve_backend_config
from dj_queue.db import (
  database_capabilities,
  locked_queryset,
  owns_transaction,
  retry_transient_database_errors,
)
from dj_queue.exceptions import EnqueueError
from dj_queue.log import event_logging_enabled, log_event
from dj_queue.models import ClaimedExecution, Job, Pause, Process, ReadyExecution
from dj_queue.operations.state_rows import (
  _bulk_create_ready_executions,
  _consume_selected_rows,
  _job_ids_with_other_execution_state,
  _ready_execution_row,
)
from dj_queue.queue_selectors import (
  filter_by_queue_selectors,
  normalize_queue_selectors,
  queue_selector_condition,
  selectors_match_all,
)
from dj_queue.sql import backend_sql
from dj_queue.task_results import attempt_worker_ids
from dj_queue.wakeup import notify_ready_queues_on_commit


@dataclass(frozen=True)
class ClaimedJob:
  job: Job
  claimed_at: datetime
  worker_ids: tuple[str, ...]
  process_id: int | None = None


def claim_ready_jobs(
  *,
  limit: int,
  queues: str | Sequence[str] | None = None,
  process: Process | None = None,
  backend_alias: str = "default",
  config=None,
) -> list[ClaimedJob]:
  if limit <= 0:
    return []

  config = resolve_backend_config(backend_alias, config)
  alias = config.database_alias
  claimed_jobs = retry_transient_database_errors(
    lambda: _claim_ready_jobs_once(
      limit=limit,
      queues=queues,
      process=process,
      backend_alias=backend_alias,
      use_skip_locked=config.use_skip_locked,
      alias=alias,
    ),
    using=alias,
  )

  if event_logging_enabled():
    for claimed_job in claimed_jobs:
      log_event(
        "job.claimed",
        backend_alias=backend_alias,
        job_id=str(claimed_job.job.id),
        queue_name=claimed_job.job.queue_name,
        priority=claimed_job.job.priority,
      )
  return claimed_jobs


def release_claimed_jobs(claimed_jobs, *, process, config):
  """Return claims that the process still holds to ready, keeping their concurrency slots.

  Only call this for jobs whose task code has not started.
  """
  alias = config.database_alias
  backend_alias = config.backend_alias
  # a worker can hold a job twice when it claimed it again after a recovery
  job_ids = list(dict.fromkeys(claimed_job.job.id for claimed_job in claimed_jobs))

  def release_transition():
    now = timezone.now()
    with transaction.atomic(using=alias):
      # wait for a recovery that holds these claims instead of skipping its locks
      held_rows = locked_queryset(
        ClaimedExecution.objects.using(alias)
        .select_related("job")
        .filter(job_id__in=job_ids, process=process),
        use_skip_locked=False,
      )
      released_rows = _consume_selected_rows(alias, ClaimedExecution, list(held_rows))
      released_by_id = {row.job_id: row.job for row in released_rows}
      jobs = [released_by_id[job_id] for job_id in job_ids if job_id in released_by_id]
      _bulk_create_ready_executions(
        alias,
        [
          _ready_execution_row(job, backend_alias=backend_alias, ready_at=now, created_at=now)
          for job in jobs
        ],
        check_conflicts=True,
      )
      return jobs

  jobs = retry_transient_database_errors(release_transition, using=alias)
  notify_ready_queues_on_commit((job.queue_name for job in jobs), config=config)
  if event_logging_enabled():
    for job in jobs:
      log_event(
        "job.released",
        backend_alias=backend_alias,
        job_id=str(job.id),
        queue_name=job.queue_name,
        priority=job.priority,
      )
  return jobs


def _claim_ready_jobs_once(
  *,
  limit,
  queues,
  process,
  backend_alias,
  use_skip_locked,
  alias,
):
  pin_index_plans = _selects_ready_rows_without_jobs(alias, queues) and owns_transaction(alias)
  with transaction.atomic(using=alias):
    if process is not None and process.backend_alias != backend_alias:
      raise EnqueueError(f"process {process.name!r} belongs to backend {process.backend_alias!r}")

    if pin_index_plans:
      backend_sql(alias).disable_sort_and_seqscan_for_transaction(alias)
    claimed_insert_checks_conflicts = _claimed_insert_checks_conflicts(alias)
    queryset = (
      ReadyExecution.objects.using(alias).select_related("job").filter(backend_alias=backend_alias)
    )
    queryset = _exclude_active_pauses(queryset, alias, backend_alias)
    ready_rows = _select_ready_rows(
      queryset,
      limit=limit,
      queues=queues,
      use_skip_locked=use_skip_locked,
      alias=alias,
      backend_alias=backend_alias,
    )
    if not ready_rows:
      return []

    mismatched_row = next(
      (row for row in ready_rows if row.job.backend_alias != backend_alias), None
    )
    if mismatched_row is not None:
      raise EnqueueError(
        f"job {mismatched_row.job_id} belongs to backend {mismatched_row.job.backend_alias!r}"
      )

    if not claimed_insert_checks_conflicts:
      conflicting_job_ids = _job_ids_with_other_execution_state(
        alias,
        [row.job_id for row in ready_rows],
        ignored_models=(ReadyExecution,),
      )
      if conflicting_job_ids:
        conflicting_job_id = next(iter(conflicting_job_ids))
        raise EnqueueError(f"job {conflicting_job_id} already has an execution-state row")

    paused_queue_names = _lock_active_pauses(
      alias,
      backend_alias,
      {row.queue_name for row in ready_rows},
    )
    if paused_queue_names:
      ready_rows = [row for row in ready_rows if row.queue_name not in paused_queue_names]
      if not ready_rows:
        return []

    jobs = [row.job for row in ready_rows]

    claimed_at = timezone.now()
    if claimed_insert_checks_conflicts:
      created_job_ids = backend_sql(alias).consume_ready_and_create_claimed_executions(
        alias,
        ready_rows,
        process=process,
        claimed_at=claimed_at,
      )
      if len(created_job_ids) != len(ready_rows):
        job_ids = [row.job_id for row in ready_rows]
        conflicting_job_ids = _job_ids_with_other_execution_state(alias, job_ids)
        if conflicting_job_ids:
          conflicting_job_id = next(iter(conflicting_job_ids))
          raise EnqueueError(f"job {conflicting_job_id} already has an execution-state row")
        raise EnqueueError("could not claim selected jobs")
    else:
      ready_rows = _consume_selected_rows(alias, ReadyExecution, ready_rows)
      if not ready_rows:
        return []
      jobs = [row.job for row in ready_rows]
      _create_claimed_executions(
        alias,
        jobs,
        process=process,
        claimed_at=claimed_at,
      )

  process_id = process.pk if process is not None else None
  return [
    ClaimedJob(
      job=job,
      claimed_at=claimed_at,
      worker_ids=attempt_worker_ids(job, process),
      process_id=process_id,
    )
    for job in jobs
  ]


def _exclude_active_pauses(queryset, alias, backend_alias):
  paused_queue_names = (
    Pause.objects.using(alias).filter(backend_alias=backend_alias).values("queue_name")
  )
  return queryset.exclude(queue_name__in=paused_queue_names)


def _lock_active_pauses(alias, backend_alias, queue_names=None):
  queryset = Pause.objects.using(alias).select_for_update().filter(backend_alias=backend_alias)
  if queue_names is not None:
    active_queue_names = tuple(queue_name for queue_name in queue_names if queue_name)
    if not active_queue_names:
      return set()
    queryset = queryset.filter(queue_name__in=active_queue_names)
  return set(queryset.values_list("queue_name", flat=True))


def _select_ready_rows(queryset, *, limit, queues, use_skip_locked, alias, backend_alias):
  if _selects_ready_rows_without_jobs(alias, queues):
    return _select_ready_rows_then_jobs(
      limit=limit,
      queues=queues,
      use_skip_locked=use_skip_locked,
      alias=alias,
      backend_alias=backend_alias,
    )

  if selectors_match_all(queues):
    select_ready_row_ids = getattr(backend_sql(alias), "select_ready_row_ids", None)
    if select_ready_row_ids is not None:
      row_ids = select_ready_row_ids(
        alias,
        backend_alias=backend_alias,
        limit=limit,
        use_skip_locked=use_skip_locked,
      )
      rows_by_id = queryset.in_bulk(row_ids)
      return [rows_by_id[row_id] for row_id in row_ids if row_id in rows_by_id]
    ordered = queryset.order_by("-priority", "id")
    return list(locked_queryset(ordered, use_skip_locked=use_skip_locked)[:limit])

  selectors = normalize_queue_selectors(queues)
  selected_rows = []

  star_index = selectors.index("*") if "*" in selectors else None
  ordered_selectors = selectors if star_index is None else selectors[:star_index]

  if ordered_selectors:
    if _selectors_are_exact_queues(ordered_selectors):
      selected_rows = _select_exact_queue_rows(
        queryset,
        ordered_selectors,
        limit=limit,
        use_skip_locked=use_skip_locked,
      )
    else:
      ordered = _ordered_selector_rows_queryset(queryset, ordered_selectors)
      selected_rows = list(locked_queryset(ordered, use_skip_locked=use_skip_locked)[:limit])

  remaining = limit - len(selected_rows)
  if remaining <= 0 or star_index is None:
    return selected_rows

  ordered = queryset.exclude(pk__in=[row.pk for row in selected_rows]).order_by("-priority", "id")
  rows = list(locked_queryset(ordered, use_skip_locked=use_skip_locked)[:remaining])
  selected_rows.extend(rows)
  return selected_rows


def _selects_ready_rows_without_jobs(alias, queues):
  selectors = normalize_queue_selectors(queues)
  ordered_selectors = selectors[: selectors.index("*")] if "*" in selectors else selectors
  is_postgresql = database_capabilities(alias).backend_family == "postgresql"
  return is_postgresql and _selectors_are_exact_queues(ordered_selectors)


def _select_ready_rows_then_jobs(*, limit, queues, use_skip_locked, alias, backend_alias):
  sql = backend_sql(alias)
  selectors = ("*",) if selectors_match_all(queues) else normalize_queue_selectors(queues)
  exact_selectors = selectors[: selectors.index("*")] if "*" in selectors else selectors
  rows = sql.select_ready_rows_by_exact_queues(
    alias,
    backend_alias=backend_alias,
    selectors=exact_selectors,
    limit=limit,
    use_skip_locked=use_skip_locked,
  )
  rows.sort(key=lambda row: (exact_selectors.index(row.queue_name), -row.priority, row.pk))
  if "*" in selectors and len(rows) < limit:
    rows += sql.select_ready_rows(
      alias,
      backend_alias=backend_alias,
      limit=limit - len(rows),
      use_skip_locked=use_skip_locked,
      excluded_ids=[row.pk for row in rows],
    )

  jobs_by_id = Job.objects.using(alias).in_bulk([row.job_id for row in rows])
  for row in rows:
    if row.job_id not in jobs_by_id:
      raise EnqueueError(f"job {row.job_id} does not exist")
    row.job = jobs_by_id[row.job_id]
  return rows


def _selectors_are_exact_queues(selectors):
  return all(not selector.endswith("*") for selector in selectors)


def _select_exact_queue_rows(queryset, selectors, *, limit, use_skip_locked):
  selected_rows = []
  selected_ids = set()
  for selector in selectors:
    remaining = limit - len(selected_rows)
    if remaining <= 0:
      break
    ordered = (
      queryset.exclude(pk__in=selected_ids).filter(queue_name=selector).order_by("-priority", "id")
    )
    rows = list(locked_queryset(ordered, use_skip_locked=use_skip_locked)[:remaining])
    selected_rows.extend(rows)
    selected_ids.update(row.pk for row in rows)
  return selected_rows


def _claimed_insert_checks_conflicts(alias):
  return database_capabilities(alias).backend_family == "postgresql"


def _create_claimed_executions(alias, jobs, *, process, claimed_at):
  process_id = process.id if process is not None else None
  ClaimedExecution.objects.using(alias).bulk_create(
    [ClaimedExecution(job_id=job.id, process_id=process_id, created_at=claimed_at) for job in jobs]
  )


def _ordered_selector_rows_queryset(queryset, selectors):
  filtered = filter_by_queue_selectors(queryset, selectors)
  selector_rank = Case(
    *[
      When(queue_selector_condition((selector,)), then=Value(index))
      for index, selector in enumerate(selectors)
    ],
    default=Value(len(selectors)),
    output_field=IntegerField(),
  )
  return filtered.annotate(selector_rank=selector_rank).order_by(
    "selector_rank", "-priority", "id"
  )
