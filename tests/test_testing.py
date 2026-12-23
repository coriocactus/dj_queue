"""Tests for the helper that runs queued jobs inside a test."""

from datetime import timedelta

import pytest
from django.tasks import TaskResultStatus, task
from django.test import TestCase
from django.utils import timezone

from dj_queue.api import QueueInfo, retry
from dj_queue.models import FailedExecution, Job, ReadyExecution
from dj_queue.testing import run_pending_jobs
from tests.tasks import echo, fail


@task
def fan_out(depth):
  if depth:
    fan_out.enqueue(depth - 1)
    fan_out.enqueue(depth - 1)
  return depth


@task
def forever():
  forever.enqueue()


@task(takes_context=True)
@retry(max_attempts=3, backoff=0)
def second_time_lucky(context):
  if context.attempt == 1:
    raise TimeoutError
  return context.attempt


class RunPendingJobsTests(TestCase):
  """Uses TestCase, because most projects run their tests inside a transaction."""

  def test_runs_jobs_and_the_jobs_they_enqueue(self):
    fan_out.enqueue(2)

    results = run_pending_jobs()

    self.assertEqual([result.return_value for result in results], [2, 1, 1, 0, 0, 0, 0])
    self.assertFalse(ReadyExecution.objects.exists())

  def test_returns_nothing_without_jobs(self):
    self.assertEqual(run_pending_jobs(), [])

  def test_raises_the_exception_of_a_failed_job(self):
    fail.enqueue("broken")
    echo.enqueue("not reached")

    with self.assertRaisesMessage(ValueError, "broken"):
      run_pending_jobs()

    self.assertEqual(FailedExecution.objects.get().message, "broken")
    self.assertEqual(ReadyExecution.objects.count(), 1)

  def test_can_return_failures_instead(self):
    fail.enqueue("broken")
    echo.enqueue("reached")

    failed, succeeded = run_pending_jobs(raise_errors=False)

    self.assertEqual(failed.status, TaskResultStatus.FAILED)
    self.assertIn("broken", failed.errors[0].traceback)
    self.assertEqual(succeeded.return_value, "reached")

  def test_follows_due_retries(self):
    second_time_lucky.enqueue()

    first, second = run_pending_jobs()

    self.assertEqual(first.status, TaskResultStatus.READY)
    self.assertEqual((second.return_value, second.attempts), (2, 2))

  def test_leaves_jobs_that_are_not_due(self):
    echo.using(run_after=timezone.now() + timedelta(hours=1)).enqueue("later")
    echo.using(run_after=timezone.now() - timedelta(hours=1)).enqueue("due")

    self.assertEqual([result.return_value for result in run_pending_jobs()], ["due"])

  def test_respects_queues_and_pauses(self):
    echo.using(queue_name="mail").enqueue("mail")
    echo.using(queue_name="reports").enqueue("report")
    echo.using(queue_name="paused").enqueue("paused")
    QueueInfo("paused").pause()

    self.assertEqual(
      [result.return_value for result in run_pending_jobs(queues=["mail"])], ["mail"]
    )
    self.assertEqual([result.return_value for result in run_pending_jobs()], ["report"])

  def test_stops_jobs_that_enqueue_each_other_forever(self):
    forever.enqueue()

    with self.assertRaisesMessage(RuntimeError, "more than 5 jobs ran"):
      run_pending_jobs(max_jobs=5)

    self.assertEqual(Job.objects.filter(finished_at__isnull=False).count(), 5)
    self.assertEqual(ReadyExecution.objects.count(), 1)


@pytest.mark.django_db(transaction=True)
def test_returns_results_that_the_queue_does_not_keep(settings):
  settings.TASKS = {
    "default": {
      "BACKEND": "dj_queue.backend.DjQueueBackend",
      "OPTIONS": {"preserve_finished_jobs": False},
    }
  }
  echo.enqueue("gone")

  (result,) = run_pending_jobs()

  assert result.return_value == "gone"
  assert Job.objects.exists() is False
