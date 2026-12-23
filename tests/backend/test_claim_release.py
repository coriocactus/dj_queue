"""Tests for returning claimed jobs to ready when their task never started."""

import pytest

from dj_queue.config import load_backend_config
from dj_queue.models import (
  BlockedExecution,
  ClaimedExecution,
  FailedExecution,
  Job,
  ReadyExecution,
  Semaphore,
)
from dj_queue.operations.claiming import claim_ready_jobs, release_claimed_jobs
from tests.factories import make_process
from tests.tasks import echo, limited

pytestmark = pytest.mark.django_db(transaction=True)


def test_released_jobs_can_be_claimed_again_in_their_original_order():
  process = make_process()
  results = [
    echo.using(queue_name="alpha", priority=5).enqueue(1),
    echo.using(queue_name="beta", priority=5).enqueue(2),
  ]
  claimed = claim_ready_jobs(limit=2, process=process)

  released = release_claimed_jobs(claimed, process=process, config=load_backend_config())

  expected_ids = [result.id for result in results]
  assert [str(job.id) for job in released] == expected_ids
  assert ClaimedExecution.objects.exists() is False
  assert list(ReadyExecution.objects.order_by("id").values_list("queue_name", "priority")) == [
    ("alpha", 5),
    ("beta", 5),
  ]
  assert [str(claim.job.id) for claim in claim_ready_jobs(limit=2)] == expected_ids


def test_released_job_keeps_its_concurrency_slot():
  process = make_process()
  limited.enqueue(1, value="first")
  limited.enqueue(1, value="second")
  claimed = claim_ready_jobs(limit=1, process=process)

  release_claimed_jobs(claimed, process=process, config=load_backend_config())

  assert Semaphore.objects.get().value == 0
  assert ReadyExecution.objects.get().job_id == claimed[0].job.id
  assert BlockedExecution.objects.count() == 1


def test_release_skips_jobs_that_recovery_already_failed():
  process = make_process()
  echo.enqueue(1)
  echo.enqueue(2)
  claimed = claim_ready_jobs(limit=2, process=process)
  recovered = claimed[0].job
  ClaimedExecution.objects.filter(job=recovered).delete()
  FailedExecution.objects.create(job=recovered, exception_class="builtins.RuntimeError")

  released = release_claimed_jobs(claimed, process=process, config=load_backend_config())

  assert [job.id for job in released] == [claimed[1].job.id]
  assert Job.objects.get(pk=recovered.pk).status == "failed"


def test_job_held_twice_is_released_once():
  process = make_process()
  echo.enqueue(1)
  claimed = claim_ready_jobs(limit=1, process=process)

  released = release_claimed_jobs(claimed * 2, process=process, config=load_backend_config())

  assert [job.id for job in released] == [claimed[0].job.id]
  assert ReadyExecution.objects.count() == 1


def test_release_wakes_other_workers(monkeypatch):
  notified = []
  monkeypatch.setattr(
    "dj_queue.operations.claiming.notify_ready_queues_on_commit",
    lambda queue_names, *, config: notified.append(tuple(queue_names)),
  )
  process = make_process()
  echo.using(queue_name="alpha").enqueue(1)
  claimed = claim_ready_jobs(limit=1, process=process)

  release_claimed_jobs(claimed, process=process, config=load_backend_config())

  assert notified == [("alpha",)]
