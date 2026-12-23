"""Tests for the worker that runs jobs as coroutines on one event loop."""

import asyncio
import threading
import time

import pytest
from asgiref.sync import sync_to_async
from django.core.exceptions import ImproperlyConfigured
from django.db import connection
from django.tasks import task

from dj_queue.api import retry
from dj_queue.config import WorkerConfig, load_backend_config
from dj_queue.models import ClaimedExecution, FailedExecution, Job, Process, ReadyExecution
from dj_queue.runtime.connection_budget import estimate_persistent_connections
from dj_queue.runtime.coroutines import CoroutineWorker
from dj_queue.runtime.supervisor import AsyncSupervisor
from dj_queue.runtime.topology import runner_definitions
from dj_queue.runtime.worker import Worker
from tests.factories import make_raw_ready_job, wait_until
from tests.settings import DB_BACKEND

pytestmark = pytest.mark.django_db(transaction=True)
needs_concurrent_access = pytest.mark.skipif(
  DB_BACKEND == "sqlite", reason="the in-memory test database locks out concurrent access"
)

running = set()
peak = []
release = threading.Event()
connections_used = []


@pytest.fixture(autouse=True)
def reset_probes():
  running.clear()
  peak.clear()
  release.clear()
  connections_used.clear()
  yield
  release.set()


@task
async def pause(value):
  running.add(value)
  peak.append(len(running))
  await asyncio.sleep(0.05)
  running.discard(value)
  return value


@task
async def wait_for_release(value):
  running.add(value)
  while not release.is_set():
    await asyncio.sleep(0.01)
  return value


@task(takes_context=True)
@retry(max_attempts=2, backoff=0)
async def flaky(context):
  if context.attempt == 1:
    raise TimeoutError("no answer")
  return context.attempt


@task
async def count_jobs():
  @sync_to_async
  def remember():
    connections_used.append((connection.connection, threading.get_ident()))

  count = await Job.objects.acount()
  await remember()
  return count


@task
def blocking(value):
  time.sleep(0.05)
  return value


@task
async def give_up(error):
  raise {"cancel": asyncio.CancelledError, "exit": SystemExit}[error]


@task
async def child_exits():
  async def child():
    raise SystemExit(3)

  await asyncio.gather(child())


@task
async def leaves_a_child(value):
  async def late():
    await asyncio.sleep(0.2)
    running.add("child ran on")

  async def child():
    try:
      await late()
    finally:
      asyncio.create_task(late())

  asyncio.create_task(child())
  await asyncio.sleep(0)
  if value == "fail":
    raise ValueError(value)
  return value


def make_worker(coroutines=10, name="coroutines"):
  return CoroutineWorker(
    WorkerConfig(queues=("*",), polling_interval=0.01, coroutines=coroutines),
    name=name,
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )


@pytest.fixture
def worker():
  worker = make_worker()
  thread = threading.Thread(target=worker.run)
  thread.start()
  yield worker
  release.set()
  worker.request_stop()
  thread.join(timeout=10)
  assert not thread.is_alive()
  assert worker.pool.in_flight == 0


def finished_values():
  return sorted(
    Job.objects.filter(finished_at__isnull=False).values_list("return_value", flat=True)
  )


@needs_concurrent_access
def test_jobs_overlap_on_one_event_loop(worker):
  pause.get_backend().enqueue_all([(pause, [index], {}) for index in range(30)])

  wait_until(lambda: finished_values() == list(range(30)))

  # up to the configured number at once, and far more than there are database threads
  assert 5 <= max(peak) <= 10
  assert Job.objects.first().worker_ids == ["coroutines"]


def test_failure_keeps_its_traceback_and_is_retried(worker, caplog):
  with caplog.at_level("INFO", logger="django.tasks"):
    result = flaky.enqueue()
    # the signal follows the stored failure
    wait_until(lambda: any(record.exc_info for record in caplog.records))

  failed = FailedExecution.objects.get()
  assert failed.retry_at is not None
  assert "no answer" in failed.traceback
  assert "in flaky" in failed.traceback
  record = next(record for record in caplog.records if record.exc_info)
  assert record.exc_info[0] is TimeoutError
  result.refresh()
  assert (result.status, result.attempts) == ("READY", 1)


@needs_concurrent_access
def test_task_uses_the_orm_on_a_connection_of_its_own(worker):
  count_jobs.enqueue()
  count_jobs.enqueue()

  wait_until(lambda: len(finished_values()) == 2)

  assert finished_values() == [2, 2]
  assert len({thread for _connection, thread in connections_used}) == 2


def test_synchronous_task_still_runs(worker):
  for index in range(4):
    blocking.enqueue(index)

  wait_until(lambda: finished_values() == [0, 1, 2, 3])


@pytest.mark.parametrize(
  ("error", "stored"),
  [("cancel", "asyncio.exceptions.CancelledError"), ("exit", "builtins.SystemExit")],
)
def test_task_that_ends_itself_fails_only_its_job(worker, error, stored):
  give_up.enqueue(error)
  wait_until(lambda: FailedExecution.objects.exists())
  assert FailedExecution.objects.get().exception_class == stored

  pause.enqueue("next")
  wait_until(lambda: finished_values() == ["next"])


def test_child_that_exits_fails_only_its_job(worker):
  wait_for_release.enqueue("neighbor")
  wait_until(lambda: running)
  child_exits.enqueue()
  wait_until(lambda: FailedExecution.objects.exists())
  assert FailedExecution.objects.get().exception_class == "builtins.SystemExit"

  release.set()
  pause.enqueue("next")
  wait_until(lambda: finished_values() == ["neighbor", "next"])


@pytest.mark.parametrize("value", ["return", "fail"])
def test_children_end_before_the_outcome_is_stored(worker, value):
  leaves_a_child.enqueue(value)
  wait_until(lambda: Job.objects.filter(worker_ids__isnull=False).exists())

  time.sleep(0.3)
  assert running == set()


def test_task_that_cannot_be_imported_fails_its_job():
  job = make_raw_ready_job(task_path="tests.tasks.missing")
  worker = make_worker()
  worker.start()

  worker.poll_once()
  wait_until(lambda: FailedExecution.objects.exists())
  assert worker.stop(timeout=5) is True

  assert "missing" in FailedExecution.objects.get(job=job).message


def test_worker_claims_only_what_it_can_start():
  wait_for_release.get_backend().enqueue_all([(wait_for_release, [i], {}) for i in range(5)])
  worker = make_worker(coroutines=2)
  worker.start()

  claimed = worker.poll_once()
  wait_until(lambda: len(running) == 2)

  assert len(claimed) == 2
  assert worker.poll_once() == []
  release.set()
  assert worker.stop(timeout=5) is True
  assert finished_values() == [0, 1]
  assert ReadyExecution.objects.count() == 3


def test_stop_never_returns_a_started_job_to_ready():
  wait_for_release.enqueue("running")
  worker = make_worker()
  worker.start()
  worker.poll_once()
  wait_until(lambda: running)

  assert worker.stop(timeout=0.05) is False

  # the job runs on and keeps its claim, and the process row stays until it ends
  assert ClaimedExecution.objects.count() == 1
  assert Process.objects.get().metadata["shutdown_state"] == "draining"
  release.set()
  wait_until(lambda: Process.objects.exists() is False)
  assert finished_values() == ["running"]
  wait_until(lambda: not worker.pool._loop_thread.is_alive())


def test_stop_returns_a_job_that_has_not_started(monkeypatch):
  pause.enqueue("early")
  worker = make_worker()
  worker.start()
  # the event loop has not reached the job yet
  monkeypatch.setattr(worker.pool, "_start", lambda *_args: None)
  worker.poll_once()

  assert worker.stop(timeout=5) is True

  assert ReadyExecution.objects.count() == 1
  assert ClaimedExecution.objects.exists() is False


def test_stop_without_any_job():
  worker = make_worker()
  worker.start()

  assert worker.stop(timeout=5) is True
  assert Process.objects.exists() is False


def load_workers(*workers, mode="fork"):
  return load_backend_config(
    tasks_settings={
      "default": {
        "BACKEND": "dj_queue.backend.DjQueueBackend",
        "OPTIONS": {"mode": mode, "workers": list(workers)},
      }
    }
  )


def test_configuration_selects_the_kind_of_worker():
  config = load_workers({"threads": 2}, {"queues": "io", "coroutines": 200, "processes": 2})

  workers = [
    (definition.name, definition.runner_class)
    for definition in runner_definitions(config)
    if definition.kind == "worker"
  ]

  assert workers == [
    ("worker-1", Worker),
    ("worker-2-1", CoroutineWorker),
    ("worker-2-2", CoroutineWorker),
  ]
  # two per runner, the threads of each worker, and two for the supervisor
  assert estimate_persistent_connections(config) >= 2 * 5 + 2 + 2 * 4 + 2


@pytest.mark.parametrize(
  ("worker", "message"),
  [
    ({"coroutines": 0}, r"workers\[0\].coroutines must be a positive integer"),
    ({"coroutines": True}, r"workers\[0\].coroutines must be a positive integer"),
    ({"coroutines": 5, "threads": 2}, "cannot combine coroutines with threads"),
    ({"coroutines": 5, "prefetch_multiplier": 2}, "coroutines with prefetch_multiplier"),
  ],
)
def test_configuration_rejects_invalid_coroutines(worker, message):
  with pytest.raises(ImproperlyConfigured, match=message):
    load_workers(worker)


def test_stopped_supervisor_can_wait_for_coroutines_that_outlive_the_shutdown_timeout():
  supervisor = AsyncSupervisor.from_backend_config(
    tasks_settings={
      "default": {
        "BACKEND": "dj_queue.backend.DjQueueBackend",
        "OPTIONS": {
          "mode": "async",
          "workers": [{"coroutines": 5, "polling_interval": 0.01}],
          "shutdown_timeout": 0.05,
        },
      }
    },
    standalone=False,
  )
  wait_for_release.enqueue("late")
  thread = threading.Thread(target=supervisor.run)
  thread.start()
  wait_until(lambda: running)

  supervisor.request_stop()
  # an embedded host goes on after the shutdown timeout
  thread.join(timeout=5)
  assert not thread.is_alive()
  threading.Timer(0.2, release.set).start()

  # leaving without this would end the process, and the event loop with it
  supervisor.wait_for_coroutines()

  assert finished_values() == ["late"]
  assert Process.objects.exists() is False
