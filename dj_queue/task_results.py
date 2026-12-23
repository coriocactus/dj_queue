"""Builds Django task results from stored jobs and running claims."""

from django.tasks import TaskResult, TaskResultStatus
from django.tasks.base import Task, TaskError
from django.utils.module_loading import import_string

from dj_queue.exceptions import DjQueueError, exception_path

UNREGISTERED_WORKER_ID = "unregistered"


def task_result_from_job(job):
  task = task_for_job(job)

  status = TaskResultStatus.READY
  started_at = job.started_at
  finished_at = job.finished_at
  last_attempted_at = job.started_at
  errors = []
  worker_ids = job.worker_ids or ()

  if job.has_invalid_execution_state:
    status = TaskResultStatus.FAILED
    finished_at = job.updated_at
    errors = [
      TaskError(
        exception_class_path=exception_path(DjQueueError()),
        traceback=f"job has invalid execution state: {', '.join(job.execution_state_names)}",
      )
    ]
  elif job.failed:
    if job.failed_execution.retry_at is None:
      status = TaskResultStatus.FAILED
      finished_at = job.failed_execution.created_at
    last_attempted_at = job.started_at or job.failed_execution.created_at
    errors = [
      TaskError(
        exception_class_path=job.failed_execution.exception_class,
        traceback=job.failed_execution.traceback,
      )
    ]
  elif job.claimed:
    status = TaskResultStatus.RUNNING
    started_at = job.claimed_execution.created_at
    last_attempted_at = job.claimed_execution.created_at
    worker_ids = attempt_worker_ids(job, job.claimed_execution.process)
  elif job.finished:
    status = TaskResultStatus.SUCCESSFUL

  return build_task_result(
    task=task,
    job=job,
    status=status,
    started_at=started_at,
    finished_at=finished_at,
    last_attempted_at=last_attempted_at,
    errors=errors,
    worker_ids=worker_ids,
  )


def attempt_worker_ids(job, process):
  """Name the worker of every ended attempt, then the worker of the current one."""
  name = UNREGISTERED_WORKER_ID if process is None else process.name
  return (*(job.worker_ids or ()), name)


def task_result_from_enqueued_job(job, task, *, successful=False):
  task = bind_task_to_job(task, job)
  status = TaskResultStatus.SUCCESSFUL if successful else TaskResultStatus.READY
  finished_at = job.finished_at if successful else None
  return build_task_result(task=task, job=job, status=status, finished_at=finished_at)


def task_result_for_claimed_job(task, claimed_job):
  return build_task_result(
    task=task,
    job=claimed_job.job,
    status=TaskResultStatus.RUNNING,
    started_at=claimed_job.claimed_at,
    last_attempted_at=claimed_job.claimed_at,
    worker_ids=claimed_job.worker_ids,
  )


def task_result_for_execution(
  job,
  *,
  status,
  task=None,
  claimed_job=None,
  finished_at=None,
  error=None,
  traceback_text="",
):
  """Describe an attempt from what its process knows, without reading the stored state."""
  attempt = {"started_at": job.started_at, "worker_ids": job.worker_ids or ()}
  if claimed_job is not None:
    attempt = {"started_at": claimed_job.claimed_at, "worker_ids": claimed_job.worker_ids}
  errors = []
  if error is not None:
    errors = [TaskError(exception_class_path=exception_path(error), traceback=traceback_text)]
  return build_task_result(
    task=bind_task_to_job(task, job) if isinstance(task, Task) else task_for_job(job),
    job=job,
    status=status,
    finished_at=finished_at,
    errors=errors,
    last_attempted_at=attempt["started_at"],
    **attempt,
  )


def task_for_job(job):
  try:
    task = import_string(job.task_path)
  except KeyboardInterrupt:
    raise
  except BaseException:
    # a task module can fail to import with any error, or exit
    return _unavailable_task_for_job(job)
  if not isinstance(task, Task):
    return _unavailable_task_for_job(job)
  return bind_task_to_job(task, job)


def bind_task_to_job(task, job):
  if (
    task.queue_name == job.queue_name
    and task.priority == job.priority
    and task.run_after == job.scheduled_at
    and task.backend == job.backend_alias
  ):
    # using() copies and revalidates the task, which costs more than the rest of a result
    return task
  return task.using(
    priority=job.priority,
    queue_name=job.queue_name,
    run_after=job.scheduled_at,
    backend=job.backend_alias,
  )


def _unavailable_task_for_job(job):
  module, _separator, name = job.task_path.rpartition(".")

  def unavailable_task(*_args, **_kwargs):
    raise ImportError(f"task {job.task_path!r} is not importable")

  unavailable_task.__module__ = module or job.task_path
  unavailable_task.__qualname__ = name or "unavailable_task"
  return Task(
    priority=job.priority,
    func=unavailable_task,
    backend=job.backend_alias,
    queue_name=job.queue_name,
    run_after=job.scheduled_at,
  )


def build_task_result(
  *,
  task,
  job,
  status,
  started_at=None,
  finished_at=None,
  last_attempted_at=None,
  errors=(),
  worker_ids=(),
):
  result = TaskResult(
    task=task,
    id=str(job.id),
    status=status,
    enqueued_at=job.created_at,
    started_at=started_at,
    finished_at=finished_at,
    last_attempted_at=last_attempted_at,
    args=job.payload.get("args", []),
    kwargs=job.payload.get("kwargs", {}),
    backend=job.backend_alias,
    errors=list(errors),
    worker_ids=list(worker_ids),
  )
  if status == TaskResultStatus.SUCCESSFUL:
    object.__setattr__(result, "_return_value", job.return_value)
  return result
