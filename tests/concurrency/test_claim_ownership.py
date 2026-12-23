"""Tests that a worker can only end the claim that it holds itself."""

import pytest

from dj_queue.config import load_backend_config
from dj_queue.exceptions import ProcessPrunedError
from dj_queue.models import ClaimedExecution, FailedExecution, Job, Process, Semaphore
from dj_queue.operations.claiming import claim_ready_jobs
from dj_queue.operations.execution import (
  complete_claimed_job,
  execute_claimed_job,
  fail_claimed_job,
)
from dj_queue.operations.jobs import retry_failed_job
from dj_queue.operations.recovery import fail_claimed_jobs_for_process
from tests.factories import make_process
from tests.tasks import echo, limited

pytestmark = pytest.mark.django_db(transaction=True)


def claim_twice(task, *args):
  """Return the claim of a stalled worker and the claim that replaced it."""
  task.enqueue(*args)
  stalled = make_process(name="stalled")
  (lost_claim,) = claim_ready_jobs(limit=1, process=stalled)
  fail_claimed_jobs_for_process(
    stalled, ProcessPrunedError("stale"), delete_process=True, config=load_backend_config()
  )
  retry_failed_job(lost_claim.job.id)
  (claim,) = claim_ready_jobs(limit=1, process=make_process(name="healthy"))
  return lost_claim, claim


@pytest.mark.parametrize("task", [echo, limited])
@pytest.mark.parametrize("preserve", [True, False])
@pytest.mark.parametrize("late_outcome", ["success", "failure"])
def test_late_worker_does_not_end_the_claim_that_replaced_its_own(
  settings, task, preserve, late_outcome
):
  settings.TASKS = {
    "default": {
      "BACKEND": "dj_queue.backend.DjQueueBackend",
      "OPTIONS": {"preserve_finished_jobs": preserve},
    }
  }
  config = load_backend_config()
  lost_claim, claim = claim_twice(task, 1)

  with pytest.raises(ClaimedExecution.DoesNotExist):
    if late_outcome == "success":
      complete_claimed_job(lost_claim, "late", config=config)
    else:
      fail_claimed_job(lost_claim, RuntimeError("late"), config=config)

  job = Job.objects.get()
  assert job.claimed_execution.process.name == "healthy"
  assert job.worker_ids == ["stalled"]
  if task is limited:
    assert Semaphore.objects.get().value == 0

  complete_claimed_job(claim, "done", config=config)
  assert ClaimedExecution.objects.exists() is False
  assert FailedExecution.objects.exists() is False
  if preserve:
    job.refresh_from_db()
    assert (job.return_value, job.worker_ids) == ("done", ["stalled", "healthy"])


def test_worker_whose_process_row_is_gone_still_stores_its_result():
  echo.enqueue("done")
  (claim,) = claim_ready_jobs(limit=1, process=make_process())
  Process.objects.all().delete()

  execute_claimed_job(claim)

  assert Job.objects.get().return_value == "done"


def test_claim_without_a_process_does_not_end_the_claim_of_a_worker():
  echo.enqueue("done")
  (claim,) = claim_ready_jobs(limit=1)
  ClaimedExecution.objects.update(process=make_process())

  with pytest.raises(ClaimedExecution.DoesNotExist):
    complete_claimed_job(claim, "late", config=load_backend_config())


def test_job_object_records_the_worker_that_claimed_it():
  echo.enqueue("done")
  (claim,) = claim_ready_jobs(limit=1, process=make_process(name="worker-1"))

  execute_claimed_job(claim.job)

  job = Job.objects.get()
  assert job.worker_ids == ["worker-1"]
  assert job.started_at is not None
