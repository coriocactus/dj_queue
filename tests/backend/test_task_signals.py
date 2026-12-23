"""Tests for the Django task signals that dj_queue sends."""

import logging
from datetime import timedelta

import pytest
from django.db import DatabaseError, connection, transaction
from django.tasks import TaskResultStatus
from django.tasks.signals import task_enqueued, task_finished, task_started
from django.utils import timezone

from dj_queue.backend import DjQueueBackend
from dj_queue.config import load_backend_config
from dj_queue.exceptions import ProcessExitError
from dj_queue.models import FailedExecution, Job, RecurringTask
from dj_queue.operations.claiming import claim_ready_jobs
from dj_queue.operations.concurrency import promote_expired_blocked_jobs
from dj_queue.operations.execution import execute_claimed_job
from dj_queue.operations.jobs import enqueue_job_again, promote_scheduled_jobs
from dj_queue.operations.recovery import fail_claimed_jobs_for_process
from dj_queue.operations.recurring import fire_due_recurring_tasks
from tests.factories import make_process, make_raw_ready_job
from tests.tasks import add, echo, fail, limited, limited_discard, nan_result, with_context

pytestmark = pytest.mark.django_db(transaction=True)


@pytest.fixture
def sent():
  """Record each signal as (name, status, result), in order."""
  records = []
  receivers = []
  for name, signal in (
    ("enqueued", task_enqueued),
    ("started", task_started),
    ("finished", task_finished),
  ):

    def receive(sender, task_result, name=name, **_kwargs):
      assert sender is DjQueueBackend
      records.append((name, task_result.status, task_result))

    signal.connect(receive)
    receivers.append((signal, receive))
  yield records
  for signal, receive in receivers:
    signal.disconnect(receive)


def names(records):
  return [name for name, _status, _result in records]


def run_next_job():
  (claimed,) = claim_ready_jobs(limit=1, process=make_process())
  execute_claimed_job(claimed)
  return claimed


def test_successful_job_sends_all_three_signals(sent):
  enqueued = add.enqueue(2, 3)
  claimed = run_next_job()

  assert [(name, status) for name, status, _result in sent] == [
    ("enqueued", TaskResultStatus.READY),
    ("started", TaskResultStatus.RUNNING),
    ("finished", TaskResultStatus.SUCCESSFUL),
  ]
  assert {result.id for _name, _status, result in sent} == {enqueued.id}
  finished = sent[-1][2]
  assert finished.return_value == 5
  assert finished.started_at == claimed.claimed_at
  assert finished.last_attempted_at == claimed.claimed_at
  assert finished.finished_at is not None
  assert finished.worker_ids == ["worker-1"]
  assert finished.task.func is add.func


def test_failing_task_logs_its_traceback_through_django(sent, caplog):
  fail.enqueue("no such account")

  with caplog.at_level(logging.INFO, logger="django.tasks"):
    run_next_job()

  name, status, result = sent[-1]
  assert (name, status) == ("finished", TaskResultStatus.FAILED)
  (error,) = result.errors
  assert error.exception_class is ValueError
  assert "no such account" in error.traceback
  record = caplog.records[-1]
  assert record.levelno == logging.ERROR
  assert "no such account" in caplog.text
  assert record.exc_info[0] is ValueError


@pytest.mark.parametrize(
  ("task_path", "started"),
  [("tests.tasks.missing", False), ("tests.tasks.time", False), (nan_result.module_path, True)],
  ids=["missing task", "not a task", "result not json"],
)
def test_job_that_cannot_run_or_store_its_result_is_finished_as_failed(sent, task_path, started):
  job = make_raw_ready_job(task_path=task_path)

  run_next_job()

  assert names(sent) == (["started", "finished"] if started else ["finished"])
  _name, status, result = sent[-1]
  assert status == TaskResultStatus.FAILED
  assert result.id == str(job.id)
  assert result.task.module_path == task_path


def test_task_module_that_breaks_on_import_still_has_a_result(sent, tmp_path, monkeypatch):
  (tmp_path / "broken_tasks.py").write_text("raise RuntimeError('missing setting')\n")
  monkeypatch.syspath_prepend(tmp_path)
  job = make_raw_ready_job(task_path="broken_tasks.sync")

  run_next_job()

  stored = echo.get_backend().get_result(job.id)
  assert names(sent) == ["finished"]
  for result in (sent[-1][2], stored):
    assert result.status == TaskResultStatus.FAILED
    assert result.task.module_path == "broken_tasks.sync"
    assert "missing setting" in result.errors[0].traceback


def test_context_and_started_signal_describe_the_same_attempt(sent):
  with_context.enqueue("value")

  run_next_job()

  started = next(result for name, _status, result in sent if name == "started")
  assert started.worker_ids == ["worker-1"]
  assert started.attempts == Job.objects.get().return_value["attempt"] == 1


def test_enqueued_waits_for_commit(sent):
  with transaction.atomic():
    echo.enqueue(1)
    assert sent == []
  assert names(sent) == ["enqueued"]

  with pytest.raises(RuntimeError), transaction.atomic():
    echo.enqueue(2)
    raise RuntimeError("roll back")
  assert names(sent) == ["enqueued"]


def test_enqueued_is_sent_when_the_caller_manages_transactions(sent, settings):
  settings.TASKS = {
    "default": {
      "BACKEND": "dj_queue.backend.DjQueueBackend",
      "OPTIONS": {"listen_notify": False},
    }
  }
  connection.set_autocommit(False)
  try:
    echo.enqueue(1)
    connection.commit()
  finally:
    connection.set_autocommit(True)

  assert names(sent) == ["enqueued"]


def test_every_enqueue_path_sends_enqueued(sent):
  echo.get_backend().enqueue_all([(echo, [1], {}), (echo, [2], {})])
  assert names(sent) == ["enqueued", "enqueued"]
  sent.clear()

  enqueue_job_again(Job.objects.first().id)
  assert names(sent) == ["enqueued"]
  sent.clear()

  RecurringTask.objects.create(
    key="nightly", task_path=echo.module_path, schedule="* * * * *", payload={}, static=True
  )
  (job,) = fire_due_recurring_tasks(timezone.now(), config=load_backend_config())
  assert [(name, result.id) for name, _status, result in sent] == [("enqueued", str(job.id))]


def test_job_discarded_on_conflict_is_only_enqueued(sent):
  limited_discard.enqueue(1)
  limited_discard.enqueue(1)

  assert [(name, status) for name, status, _result in sent] == [
    ("enqueued", TaskResultStatus.READY),
    ("enqueued", TaskResultStatus.SUCCESSFUL),
  ]


def test_job_lost_with_its_worker_is_finished_as_failed_after_commit(sent):
  process = make_process()
  echo.enqueue(1)
  claim_ready_jobs(limit=1, process=process)
  sent.clear()

  with transaction.atomic():
    fail_claimed_jobs_for_process(
      process, ProcessExitError("worker died"), config=load_backend_config()
    )
    assert sent == []

  ((name, status, result),) = sent
  assert (name, status) == ("finished", TaskResultStatus.FAILED)
  assert result.errors[0].exception_class is ProcessExitError


def test_unresolvable_concurrency_policy_is_finished_as_failed(sent):
  now = timezone.now()
  limited.using(run_after=now + timedelta(hours=1)).enqueue(1)
  limited.enqueue(2)
  limited.enqueue(2)
  # a partial stored policy cannot be resolved
  Job.objects.update(concurrency_limit=None, scheduled_at=now)
  scheduled = Job.objects.get(scheduled_execution__isnull=False)
  scheduled.scheduled_execution.scheduled_at = now
  scheduled.scheduled_execution.save()
  blocked = Job.objects.get(blocked_execution__isnull=False)
  blocked.blocked_execution.expires_at = now
  blocked.blocked_execution.save()
  sent.clear()

  promote_scheduled_jobs(batch_size=10, config=load_backend_config())
  promote_expired_blocked_jobs(config=load_backend_config())

  assert [(name, status) for name, status, _result in sent] == [
    ("finished", TaskResultStatus.FAILED)
  ] * 2
  assert {result.id for _name, _status, result in sent} == {str(scheduled.id), str(blocked.id)}


@pytest.mark.parametrize("signal", [task_enqueued, task_started, task_finished])
def test_receiver_errors_do_not_change_the_outcome(signal):
  def broken(**_kwargs):
    raise DatabaseError("receiver failed")

  signal.connect(broken)
  try:
    result = echo.enqueue("done")
    run_next_job()
  finally:
    signal.disconnect(broken)

  result.refresh()
  assert result.return_value == "done"
  assert FailedExecution.objects.exists() is False


def test_signal_without_a_valid_result_is_reported_and_skipped(sent, settings, monkeypatch):
  handled = []
  monkeypatch.setattr(
    "dj_queue.task_signals.handle_thread_error",
    lambda error, **kwargs: handled.append(kwargs["context"]),
  )
  echo.using(queue_name="retired").enqueue("done")
  sent.clear()
  # the queue left the allow-list while a job was still waiting in it
  settings.TASKS = {
    "default": {"BACKEND": "dj_queue.backend.DjQueueBackend", "QUEUES": ["default"]}
  }

  run_next_job()

  assert Job.objects.get().status == "finished"
  assert sent == []
  assert handled == ["task.signal", "task.signal"]
