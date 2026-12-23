"""Tests for the attempts that jobs and task results report."""

import pytest
from django.db import connection

from dj_queue.config import load_backend_config
from dj_queue.exceptions import ProcessExitError
from dj_queue.models import ClaimedExecution, Job
from dj_queue.operations.claiming import claim_ready_jobs, release_claimed_jobs
from dj_queue.operations.execution import complete_claimed_job, execute_claimed_job
from dj_queue.operations.jobs import retry_failed_job
from dj_queue.operations.recovery import fail_claimed_jobs_for_process, fail_orphaned_claimed_jobs
from tests.factories import make_process
from tests.tasks import echo, fail, with_context

pytestmark = pytest.mark.django_db(transaction=True)


def run_next_job(process):
  (claimed,) = claim_ready_jobs(limit=1, process=process)
  execute_claimed_job(claimed)
  return claimed


def test_finished_job_reports_its_attempt():
  result = echo.enqueue("done")
  claimed = run_next_job(make_process(name="worker-1"))

  result.refresh()

  assert result.attempts == 1
  assert result.worker_ids == ["worker-1"]
  assert result.started_at == claimed.claimed_at
  assert result.last_attempted_at == claimed.claimed_at


def test_attempts_accumulate_over_retries():
  result = fail.enqueue()
  run_next_job(make_process(name="worker-1"))
  retry_failed_job(result.id)
  result.refresh()
  assert (result.status, result.attempts) == ("READY", 1)

  claimed = run_next_job(make_process(name="worker-2"))
  result.refresh()

  assert result.status == "FAILED"
  assert result.worker_ids == ["worker-1", "worker-2"]
  assert result.last_attempted_at == claimed.claimed_at


def test_running_attempt_is_counted_in_the_result_and_the_context():
  result = with_context.enqueue()
  process = make_process(name="worker-1")
  Job.objects.update(worker_ids=["worker-0"])
  (claimed,) = claim_ready_jobs(limit=1, process=process)

  result.refresh()
  execute_claimed_job(claimed)

  assert (result.status, result.worker_ids) == ("RUNNING", ["worker-0", "worker-1"])
  assert Job.objects.get().return_value["attempt"] == 2


@pytest.mark.parametrize("claim_as", ["claim", "job", "id"])
def test_attempt_without_a_worker_process_is_counted(claim_as):
  result = echo.enqueue("done")
  (claimed,) = claim_ready_jobs(limit=1)
  execute_claimed_job({"claim": claimed, "job": claimed.job, "id": claimed.job.id}[claim_as])

  result.refresh()

  assert result.worker_ids == ["unregistered"]


@pytest.mark.parametrize("orphaned", [False, True])
def test_job_lost_with_its_worker_counts_an_attempt(orphaned):
  process = make_process(name="worker-1")
  result = echo.enqueue("lost")
  claim_ready_jobs(limit=1, process=process)
  claimed_at = ClaimedExecution.objects.get().created_at
  config = load_backend_config()

  if orphaned:
    ClaimedExecution.objects.update(process=None)
    fail_orphaned_claimed_jobs(ProcessExitError("gone"), config=config)
  else:
    fail_claimed_jobs_for_process(process, ProcessExitError("gone"), config=config)

  result.refresh()
  assert result.worker_ids == ["unregistered" if orphaned else "worker-1"]
  assert result.started_at == claimed_at


def test_released_job_does_not_count_an_attempt():
  process = make_process()
  result = echo.enqueue("later")
  claimed = claim_ready_jobs(limit=1, process=process)

  release_claimed_jobs(claimed, process=process, config=load_backend_config())

  result.refresh()
  assert (result.status, result.attempts, result.started_at) == ("READY", 0, None)


def test_job_stored_before_attempts_were_recorded_still_has_a_result():
  result = echo.enqueue("old")
  (claimed,) = claim_ready_jobs(limit=1)
  complete_claimed_job(claimed, "old", config=load_backend_config())
  # a release before 0.20 leaves both columns empty
  Job.objects.update(worker_ids=None, started_at=None)

  result.refresh()

  assert (result.return_value, result.attempts, result.started_at) == ("old", 0, None)


def test_columns_accept_rows_from_a_release_that_does_not_know_them():
  columns = {
    column.name: column
    for column in connection.introspection.get_table_description(
      connection.cursor(), Job._meta.db_table
    )
  }

  assert columns["worker_ids"].null_ok
  assert columns["started_at"].null_ok
