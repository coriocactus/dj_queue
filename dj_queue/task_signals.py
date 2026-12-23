"""Sends Django's task signals when jobs are enqueued, started, and finished."""

from django.db import connections, transaction
from django.tasks import TaskResultStatus
from django.tasks.signals import task_enqueued, task_finished, task_started
from django.utils import timezone

from dj_queue.runtime.errors import handle_thread_error
from dj_queue.task_results import task_result_for_execution, task_result_from_enqueued_job


def send_task_enqueued_on_commit(enqueued, *, config):
  """Announce (job, task, successful) entries once their transaction commits."""

  def send():
    for job, task, successful in enqueued:
      _send(
        task_enqueued,
        task_result_from_enqueued_job,
        job,
        task,
        successful=successful,
        config=config,
      )

  _on_commit(send, using=config.database_alias)


def send_task_started(job, *, task, claimed_job, config):
  _send(
    task_started,
    task_result_for_execution,
    job,
    status=TaskResultStatus.RUNNING,
    task=task,
    claimed_job=claimed_job,
    config=config,
  )


def send_task_succeeded(job, *, task, claimed_job, config):
  _send(
    task_finished,
    task_result_for_execution,
    job,
    status=TaskResultStatus.SUCCESSFUL,
    task=task,
    claimed_job=claimed_job,
    finished_at=job.finished_at,
    config=config,
  )


def send_task_failed(job, error, *, config, traceback_text="", task=None, claimed_job=None):
  _send(
    task_finished,
    task_result_for_execution,
    job,
    status=TaskResultStatus.FAILED,
    task=task,
    claimed_job=claimed_job,
    finished_at=timezone.now(),
    error=error,
    traceback_text=traceback_text,
    config=config,
  )


def send_tasks_failed_on_commit(failures, *, config, traceback_text=""):
  """Announce (job, error) entries once the transaction that failed them commits."""

  def send():
    for job, error in failures:
      send_task_failed(job, error, traceback_text=traceback_text, config=config)

  _on_commit(send, using=config.database_alias)


def _send(signal, build_result, *args, config, **kwargs):
  try:
    task_result = build_result(*args, **kwargs)
    sender = type(task_result.task.get_backend())
  except Exception as error:
    handle_thread_error(error, context="task.signal", config=config)
    return
  # the queue state is already stored, so a receiver error must not change the outcome
  signal.send_robust(sender, task_result=task_result)


def _on_commit(send, *, using):
  connection = connections[using]
  if connection.in_atomic_block or connection.get_autocommit():
    transaction.on_commit(send, using=using)
  else:
    # django refuses commit callbacks when the caller manages the transaction by hand
    send()
