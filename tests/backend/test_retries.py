"""Tests for the automatic retry policy of a task."""

from datetime import timedelta

import pytest
from django.tasks import TaskResultStatus, task
from django.tasks.signals import task_finished
from django.utils import timezone

from dj_queue.api import concurrency, retry, retry_failed_job
from dj_queue.config import load_backend_config
from dj_queue.exceptions import ProcessExitError
from dj_queue.models import FailedExecution, Job, Semaphore
from dj_queue.operations.claiming import claim_ready_jobs
from dj_queue.operations.cleanup import clear_failed_jobs
from dj_queue.operations.execution import execute_claimed_job, fail_claimed_job
from dj_queue.operations.jobs import promote_failed_job_retries
from dj_queue.operations.recovery import fail_claimed_jobs_for_process
from dj_queue.operations.retries import RetryPolicy, retry_policy
from tests.factories import make_process
from tests.tasks import fail

pytestmark = pytest.mark.django_db(transaction=True)


@task(takes_context=True)
@retry(max_attempts=3, backoff=60)
def flaky(context, succeed_on=99):
  if context.attempt < succeed_on:
    raise TimeoutError(f"attempt {context.attempt}")
  return context.attempt


@task
@retry(max_attempts=3, on=(TimeoutError,))
def picky(error):
  raise {"timeout": TimeoutError, "value": ValueError}[error](error)


@task
@retry(max_attempts=3)
def bad_result():
  return object()


@task
@retry(max_attempts=2)
@concurrency(key="account:{account}", limit=1)
def limited_flaky(account):
  raise TimeoutError


def run_next_job():
  (claimed,) = claim_ready_jobs(limit=1, process=make_process())
  execute_claimed_job(claimed)


def promote_retries():
  FailedExecution.objects.filter(retry_at__isnull=False).update(retry_at=timezone.now())
  return promote_failed_job_retries(batch_size=10, config=load_backend_config())


def test_job_retries_until_it_succeeds():
  result = flaky.enqueue(succeed_on=3)

  for attempt in (1, 2):
    run_next_job()
    result.refresh()
    assert (result.status, result.attempts) == (TaskResultStatus.READY, attempt)
    assert result.is_finished is False
    assert result.finished_at is None
    assert f"attempt {attempt}" in result.errors[0].traceback
    assert len(promote_retries()) == 1
  run_next_job()

  result.refresh()
  assert (result.status, result.return_value, result.attempts) == ("SUCCESSFUL", 3, 3)
  assert result.errors == []


def test_job_fails_for_good_when_its_attempts_are_used():
  result = flaky.enqueue()
  for _attempt in range(3):
    run_next_job()
    promote_retries()

  result.refresh()

  assert (result.status, result.attempts) == ("FAILED", 3)
  assert result.is_finished is True
  assert FailedExecution.objects.get().retry_at is None


def test_operator_retry_after_the_last_attempt_runs_once_more():
  result = flaky.enqueue()
  for _attempt in range(3):
    run_next_job()
    promote_retries()

  retry_failed_job(result.id)
  run_next_job()

  result.refresh()
  assert (result.status, result.attempts) == ("FAILED", 4)


@pytest.mark.parametrize(("error", "retried"), [("timeout", True), ("value", False)])
def test_only_matching_exceptions_are_retried(error, retried):
  picky.enqueue(error)

  run_next_job()

  assert (FailedExecution.objects.get().retry_at is not None) is retried


def test_task_without_a_policy_is_not_retried():
  fail.enqueue()

  run_next_job()

  assert FailedExecution.objects.get().retry_at is None


def test_result_that_cannot_be_stored_is_not_retried():
  bad_result.enqueue()

  run_next_job()

  assert FailedExecution.objects.get().retry_at is None


def test_error_while_storing_a_completed_job_is_not_retried():
  flaky.enqueue()
  (claimed,) = claim_ready_jobs(limit=1)

  fail_claimed_job(claimed, RuntimeError("database"), task=flaky, config=load_backend_config())

  assert FailedExecution.objects.get().retry_at is None


@pytest.mark.parametrize(("lost_task", "retried"), [(flaky, True), (picky, False), (fail, False)])
def test_job_lost_with_its_worker_follows_the_same_policy(lost_task, retried):
  process = make_process()
  result = lost_task.enqueue(*(["timeout"] if lost_task is picky else []))
  claim_ready_jobs(limit=1, process=process)

  fail_claimed_jobs_for_process(process, ProcessExitError("killed"), config=load_backend_config())

  result.refresh()
  assert (FailedExecution.objects.get().retry_at is not None) is retried
  assert result.status == ("READY" if retried else "FAILED")
  assert result.attempts == 1


def test_waiting_job_gives_up_its_concurrency_slot():
  limited_flaky.enqueue("one")

  run_next_job()

  assert FailedExecution.objects.get().retry_at is not None
  assert Semaphore.objects.get().value == 1


def test_every_attempt_sends_finished_and_logs_the_outcome(caplog):
  statuses = []

  def receive(task_result, **_kwargs):
    statuses.append(task_result.status)

  task_finished.connect(receive)
  try:
    flaky.enqueue()
    with caplog.at_level("INFO"):
      for _attempt in range(3):
        run_next_job()
        promote_retries()
  finally:
    task_finished.disconnect(receive)

  assert statuses == ["READY", "READY", "FAILED"]
  records = [
    record for record in caplog.records if record.name == "django.tasks" and record.exc_info
  ]
  assert [record.levelname for record in records] == ["INFO", "INFO", "ERROR"]
  events = [record for record in caplog.records if record.name == "dj_queue"]
  names = [record.getMessage() for record in events]
  assert names.count("job.retry_scheduled") == 2
  assert names.count("job.failed") == 1
  scheduled = events[names.index("job.retry_scheduled")].dj_queue
  assert scheduled["attempt"] == 1
  assert scheduled["exception_class"] == "builtins.TimeoutError"
  assert scheduled["retry_at"] > timezone.now().isoformat()


def test_retention_cleanup_keeps_jobs_that_wait_for_a_retry():
  flaky.enqueue()
  fail.enqueue()
  run_next_job()
  run_next_job()
  FailedExecution.objects.update(created_at=timezone.now() - timedelta(days=2))

  assert clear_failed_jobs(older_than=60, config=load_backend_config()) == 1

  assert Job.objects.get().task_path == flaky.module_path


def test_delay_doubles_up_to_the_maximum(monkeypatch):
  monkeypatch.setattr("dj_queue.operations.retries.random.uniform", lambda low, high: high)
  policy = RetryPolicy(max_attempts=10, backoff=2, max_delay=30, on=(Exception,))

  assert [policy.delay(attempt) for attempt in (1, 2, 3, 4, 5, 5000)] == [2, 4, 8, 16, 30, 30]


def test_delay_is_spread_between_half_and_all_of_the_step():
  policy = RetryPolicy(max_attempts=10, backoff=100, max_delay=1000, on=(Exception,))

  delays = [policy.delay(1) for _index in range(200)]

  assert 50 <= min(delays) < 70
  assert 80 < max(delays) <= 100


def plain():
  return None


def test_decorator_accepts_a_function_or_a_task_and_a_single_exception():
  expected = RetryPolicy(max_attempts=4, backoff=5, max_delay=3600, on=(OSError,))
  decorate = retry(max_attempts=4, on=OSError)
  assert retry_policy(task(decorate(plain))) == expected
  assert retry_policy(decorate(task(plain))) == expected
  assert retry(max_attempts=4, on=[OSError])(plain).retry_policy == expected


@pytest.mark.parametrize(
  "options",
  [
    {"max_attempts": 0},
    {"max_attempts": True},
    {"max_attempts": 2.5},
    {"max_attempts": 2, "backoff": -1},
    {"max_attempts": 2, "backoff": float("nan")},
    {"max_attempts": 2, "max_delay": 0},
    {"max_attempts": 2, "on": ()},
    {"max_attempts": 2, "on": ("TimeoutError",)},
    {"max_attempts": 2, "on": KeyboardInterrupt},
    {"max_attempts": 2, "on": 5},
    {"max_attempts": 2, "max_delay": 10**12},
  ],
)
def test_decorator_rejects_invalid_policies(options):
  with pytest.raises((TypeError, ValueError), match="retry"):
    retry(**options)
