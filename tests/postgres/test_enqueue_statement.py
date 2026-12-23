"""Tests for the single statement that enqueues an immediate job on PostgreSQL."""

from datetime import timedelta

import pytest
from django.db import IntegrityError, OperationalError, connection, transaction
from django.test.utils import CaptureQueriesContext
from django.utils import timezone

from dj_queue.config import load_backend_config
from dj_queue.models import Job, ReadyExecution
from dj_queue.operations.enqueue import enqueue_job
from dj_queue.sql import postgres as postgres_sql
from tests.tasks import echo, limited

pytestmark = [pytest.mark.postgres, pytest.mark.django_db(transaction=True)]


def statements(call):
  with CaptureQueriesContext(connection) as captured:
    call()
  return [query["sql"].split()[0] for query in captured if "pg_notify" not in query["sql"]]


def test_immediate_enqueue_is_one_statement_without_a_transaction_block():
  assert statements(lambda: echo.enqueue("value")) == ["WITH"]


def test_enqueue_inside_a_transaction_keeps_its_savepoint():
  with transaction.atomic():
    assert statements(lambda: echo.enqueue("value")) == ["SAVEPOINT", "WITH", "RELEASE"]


@pytest.mark.parametrize(
  "enqueue",
  [
    lambda: echo.using(run_after=timezone.now() + timedelta(hours=1)).enqueue(1),
    lambda: limited.enqueue(1),
  ],
  ids=["scheduled", "keyed"],
)
def test_other_outcomes_keep_their_transaction(enqueue):
  sent = statements(enqueue)

  assert (sent[0], sent[-1]) == ("BEGIN", "COMMIT")


def test_stored_rows_match_the_other_enqueue_path():
  task = echo.using(queue_name="reports", priority=7)
  single = Job.objects.get(
    pk=task.enqueue(
      "value",
    ).id
  )
  (result,) = echo.get_backend().enqueue_all([(task, ["value"], {})])
  bulk = Job.objects.get(pk=result.id)

  def fields(row, *ignored):
    return {
      field.name: getattr(row, field.attname)
      for field in row._meta.concrete_fields
      if field.name not in ignored
    }

  job_ignored = ("id", "created_at", "updated_at")
  assert fields(single, *job_ignored) == fields(bulk, *job_ignored)
  ready_ignored = ("id", "job", "created_at", "latency_started_at")
  assert fields(single.ready_execution, *ready_ignored) == fields(
    bulk.ready_execution, *ready_ignored
  )
  assert single.ready_execution.created_at == single.ready_execution.latency_started_at
  assert single.created_at == single.updated_at == single.ready_execution.created_at


def test_due_job_is_enqueued_as_ready():
  result = echo.using(run_after=timezone.now() - timedelta(minutes=1)).enqueue(1)

  assert ReadyExecution.objects.get().job_id == Job.objects.get(pk=result.id).pk
  assert Job.objects.get().scheduled_at is not None


def test_transient_conflict_is_retried(monkeypatch):
  insert = postgres_sql.insert_job_and_ready_execution
  calls = []

  def conflict_once(*args):
    calls.append(args)
    if len(calls) == 1:
      raise OperationalError("deadlock detected")
    insert(*args)

  monkeypatch.setattr(postgres_sql, "insert_job_and_ready_execution", conflict_once)

  result = echo.enqueue("retried")

  assert len(calls) == 2
  assert str(ReadyExecution.objects.get().job_id) == result.id


def test_error_leaves_the_callers_transaction_usable():
  config = load_backend_config()
  job = enqueue_job(echo, (1,), {}, config=config)

  with transaction.atomic():
    with pytest.raises(IntegrityError):
      enqueue_job(echo, (2,), {}, job_id=job.id, config=config)
    enqueue_job(echo, (3,), {}, config=config)

  assert sorted(job.payload["args"][0] for job in Job.objects.all()) == [1, 3]
