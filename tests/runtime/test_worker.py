"""Tests for the worker runner: claiming, execution, and shutdown."""

import asyncio
import threading
import time
from concurrent.futures import Future
from contextlib import contextmanager
from types import SimpleNamespace
from uuid import uuid4

import pytest
from django.db import connection, connections, transaction
from django.db.utils import OperationalError
from django.tasks import task
from django.utils import timezone

import dj_queue.operations.enqueue as enqueue_operations
from dj_queue.config import WorkerConfig, load_backend_config
from dj_queue.exceptions import ProcessExitError
from dj_queue.models import (
  BlockedExecution,
  ClaimedExecution,
  FailedExecution,
  Job,
  Process,
  ReadyExecution,
)
from dj_queue.operations.claiming import ClaimedJob, claim_ready_jobs
from dj_queue.operations.execution import complete_claimed_job, execute_claimed_job
from dj_queue.runtime.base import DJ_QUEUE_VERSION, ROLLOUT_PROTOCOL_VERSION
from dj_queue.runtime.worker import Worker
from tests.factories import wait_until
from tests.tasks import echo, fail, limited, nan_result, non_json_result, with_context

pytestmark = pytest.mark.django_db(transaction=True)


class InlinePool:
  def __init__(self, max_workers):
    self.idle_capacity = max_workers
    self.in_flight = 0
    self.shutdown_timeout = None

  def submit(self, fn, *args, **kwargs):
    future = Future()
    try:
      future.set_result(fn(*args, **kwargs))
    except Exception as exc:
      future.set_exception(exc)
    return future

  def shutdown(self, timeout, *, on_drained=None):
    self.shutdown_timeout = timeout
    if on_drained is not None:
      on_drained()
    return True


class FakeSleeper:
  def __init__(self):
    self.wake_count = 0

  def wake_up(self):
    self.wake_count += 1


class FakeWakeupBackend:
  def __init__(self):
    self.started = 0
    self.stopped = 0
    self.stop_timeout = None

  def start(self):
    self.started += 1

  def stop(self, *, timeout=None):
    self.stopped += 1
    self.stop_timeout = timeout


class FailingSubmitPool:
  idle_capacity = 1
  in_flight = 0

  def submit(self, *_args, **_kwargs):
    raise RuntimeError("pool closed")

  def shutdown(self, timeout, *, on_drained=None):
    if on_drained is not None:
      on_drained()
    return True


def make_ready_job(task=echo, **overrides):
  payload = {
    "args": list(overrides.pop("args", [])),
    "kwargs": dict(overrides.pop("kwargs", {})),
  }
  payload.update(overrides.pop("payload", {}))

  job = Job.objects.create(
    task_path=overrides.pop("task_path", task.module_path),
    queue_name=overrides.pop("queue_name", task.queue_name),
    priority=overrides.pop("priority", task.priority),
    payload=payload,
    backend_alias=overrides.pop("backend_alias", task.backend),
    scheduled_at=overrides.pop("scheduled_at", None),
    concurrency_key=overrides.pop("concurrency_key", None),
    finished_at=overrides.pop("finished_at", None),
    return_value=overrides.pop("return_value", None),
    **overrides,
  )
  ReadyExecution.objects.create(
    job=job,
    backend_alias=job.backend_alias,
    queue_name=job.queue_name,
    priority=job.priority,
  )
  return job


def make_worker(config=None, **overrides):
  if config is None:
    config = WorkerConfig(
      queues=("*",),
      threads=1,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=1,
    )
  return Worker(
    config,
    name=overrides.pop("name", f"worker-{uuid4()}"),
    pid=overrides.pop("pid", 12345),
    hostname=overrides.pop("hostname", "localhost"),
    sleeper=overrides.pop("sleeper", FakeSleeper()),
    pool=overrides.pop("pool", InlinePool(config.threads)),
    wakeup_backend=overrides.pop("wakeup_backend", FakeWakeupBackend()),
    backend_config=load_backend_config(overrides.pop("backend_alias", "default")),
  )


def test_worker_future_handler_uses_app_executor_only_for_errors(monkeypatch):
  events = []

  @contextmanager
  def executor():
    events.append("enter")
    yield
    events.append("exit")

  monkeypatch.setattr("dj_queue.runtime.worker.app_executor", executor)
  monkeypatch.setattr(
    "dj_queue.runtime.worker.handle_thread_error",
    lambda error, **kwargs: events.append(str(error)),
  )
  future = Future()
  future.set_exception(RuntimeError("boom"))

  make_worker()._handle_future(future)

  assert events == ["enter", "boom", "exit"]


def test_worker_future_handler_skips_app_executor_on_success(monkeypatch):
  events = []

  @contextmanager
  def executor():
    events.append("enter")
    yield
    events.append("exit")

  monkeypatch.setattr("dj_queue.runtime.worker.app_executor", executor)
  future = Future()
  future.set_result(None)

  make_worker()._handle_future(future)

  assert events == []


def test_worker_registers_process_with_metadata():
  config = WorkerConfig(queues=("alpha", "beta*"), threads=2, processes=1, polling_interval=0.25)
  worker = make_worker(config=config, name="worker-1", pid=101, hostname="host")

  process = worker.start()

  assert process.backend_alias == "default"
  assert process.kind == "Worker"
  assert process.name == "worker-1"
  assert process.pid == 101
  assert process.hostname == "host"
  assert process.metadata == {
    "dj_queue_version": DJ_QUEUE_VERSION,
    "queues": ["alpha", "beta*"],
    "rollout_protocol": ROLLOUT_PROTOCOL_VERSION,
    "threads": 2,
    "prefetch_multiplier": 2,
    "polling_interval": 0.25,
  }

  worker.stop()
  assert Process.objects.filter(pk=process.pk).exists() is False


def test_worker_claims_highest_priority_first():
  low = make_ready_job(args=["low"], priority=0)
  high = make_ready_job(args=["high"], priority=10)
  worker = make_worker()
  worker.start()

  claimed_jobs = worker.poll_once()

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [high.id]
  assert ClaimedExecution.objects.filter(job=high).exists() is False
  assert ReadyExecution.objects.filter(job=low).exists() is True
  worker.stop()


def test_worker_respects_ordered_queue_list():
  alpha = make_ready_job(queue_name="alpha", priority=0)
  make_ready_job(queue_name="beta", priority=10)
  worker = make_worker(
    config=WorkerConfig(
      queues=("alpha", "beta"),
      threads=1,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=1,
    )
  )
  worker.start()

  claimed_jobs = worker.poll_once()

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [alpha.id]
  worker.stop()


def test_worker_allows_bounded_queued_prefetch():
  first = make_ready_job(args=["first"])
  second = make_ready_job(args=["second"])
  worker = make_worker(
    config=WorkerConfig(
      queues=("*",),
      threads=1,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=2,
    )
  )
  worker.start()

  claimed_jobs = worker.poll_once()

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [first.id, second.id]
  assert ReadyExecution.objects.filter(job=first).exists() is False
  assert ReadyExecution.objects.filter(job=second).exists() is False
  worker.stop()


def test_worker_prefetch_stays_within_claimed_work_limit():
  jobs = [make_ready_job(args=[index]) for index in range(5)]
  worker = make_worker(
    config=WorkerConfig(
      queues=("*",),
      threads=2,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=2,
    )
  )
  worker.start()

  claimed_jobs = worker.poll_once()

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [job.id for job in jobs[:4]]
  assert ReadyExecution.objects.filter(job__in=jobs[:4]).exists() is False
  assert ReadyExecution.objects.filter(job=jobs[4]).exists() is True
  worker.stop()


def test_worker_prefetch_limit_accounts_for_in_flight_work():
  jobs = [make_ready_job(args=[index]) for index in range(3)]
  worker = make_worker(
    config=WorkerConfig(
      queues=("*",),
      threads=2,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=2,
    )
  )
  worker.start()
  worker.pool.idle_capacity = 1
  worker.pool.in_flight = 3

  claimed_jobs = worker.poll_once()

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [jobs[0].id]
  assert ReadyExecution.objects.filter(job__in=jobs[1:]).count() == 2
  worker.stop()


def test_worker_does_not_claim_without_idle_capacity():
  jobs = [make_ready_job(args=[index]) for index in range(2)]
  worker = make_worker(
    config=WorkerConfig(
      queues=("*",),
      threads=2,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=2,
    )
  )
  worker.start()
  worker.pool.idle_capacity = 0
  worker.pool.in_flight = 2

  assert worker.poll_once() == []
  assert ReadyExecution.objects.filter(job__in=jobs).count() == 2
  worker.stop()


def test_worker_does_not_claim_after_stop_requested():
  job = make_ready_job(args=["stopping"])
  worker = make_worker()
  worker.start()
  worker.request_stop()

  assert worker.poll_once() == []
  assert ReadyExecution.objects.filter(job=job).exists() is True
  worker.stop()


def test_worker_promotes_next_blocked_job_for_next_poll():
  first = limited.enqueue(1, value="first")
  second = limited.enqueue(1, value="second")
  worker = make_worker(
    config=WorkerConfig(
      queues=("*",),
      threads=1,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=1,
    )
  )
  worker.start()

  try:
    submitted_jobs = worker.poll_once()

    assert [str(claimed_job.job.id) for claimed_job in submitted_jobs] == [first.id]
    assert Job.objects.get(pk=first.id).return_value == "first"
    assert Job.objects.get(pk=second.id).finished_at is None
    assert ReadyExecution.objects.filter(job_id=second.id).exists() is True
    assert BlockedExecution.objects.filter(job_id=second.id).exists() is False
    assert ClaimedExecution.objects.filter(job_id=second.id).exists() is False

    submitted_jobs = worker.poll_once()

    assert [str(claimed_job.job.id) for claimed_job in submitted_jobs] == [second.id]
    assert Job.objects.get(pk=second.id).return_value == "second"
  finally:
    worker.stop()


def test_worker_does_not_execute_waiter_outside_queue_selectors():
  first = limited.using(queue_name="emails").enqueue(1, value="first")
  second = limited.using(queue_name="reports").enqueue(1, value="second")
  worker = make_worker(
    config=WorkerConfig(
      queues=("emails",),
      threads=1,
      processes=1,
      polling_interval=0.1,
      prefetch_multiplier=1,
    )
  )

  try:
    submitted_jobs = worker.poll_once()

    assert [str(claimed_job.job.id) for claimed_job in submitted_jobs] == [first.id]
    assert Job.objects.get(pk=first.id).return_value == "first"
    assert Job.objects.get(pk=second.id).finished_at is None
    assert ReadyExecution.objects.filter(job_id=second.id).exists() is True
    assert worker.poll_once() == []
  finally:
    worker.stop()


def test_worker_does_not_execute_blocked_waiter_after_stop_request(monkeypatch):
  first = limited.enqueue(1, value="first")
  second = limited.enqueue(1, value="second")
  worker = make_worker()
  from dj_queue.operations import execution

  original_call_task = execution._call_task

  def call_and_stop(*args, **kwargs):
    result = original_call_task(*args, **kwargs)
    worker.request_stop()
    return result

  monkeypatch.setattr(execution, "_call_task", call_and_stop)

  try:
    submitted_jobs = worker.poll_once()

    assert [str(claimed_job.job.id) for claimed_job in submitted_jobs] == [first.id]
    assert worker.stop_requested()
    assert Job.objects.get(pk=first.id).return_value == "first"
    assert Job.objects.get(pk=second.id).finished_at is None
    assert ReadyExecution.objects.filter(job_id=second.id).exists() is True
    assert worker.poll_once() == []
  finally:
    worker.stop()


def test_worker_executes_success_path():
  job = make_ready_job(args=["done"])
  worker = make_worker()
  worker.start()

  worker.poll_once()

  fresh_job = Job.objects.get(pk=job.pk)
  assert fresh_job.finished_at is not None
  assert fresh_job.return_value == "done"
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  worker.stop()


def test_worker_fails_claimed_job_when_submit_fails():
  job = make_ready_job(args=["submit-fails"])
  worker = make_worker(pool=FailingSubmitPool())
  worker.start()

  submitted = worker.poll_once()

  assert submitted == []
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  failed_execution = FailedExecution.objects.get(job=job)
  assert failed_execution.exception_class == (
    f"{ProcessExitError.__module__}.{ProcessExitError.__qualname__}"
  )
  worker.stop()


def test_worker_fails_claimed_job_when_execution_future_raises():
  job = make_ready_job(args=["future-fails"])
  worker = make_worker()
  worker.start()
  claimed_job = claim_ready_jobs(limit=1, process=worker.process)[0]
  future = Future()
  future.set_exception(RuntimeError("persist failed"))
  worker._submitted_jobs[future] = claimed_job

  worker._handle_future(future)

  assert ClaimedExecution.objects.filter(job=job).exists() is False
  failed_execution = FailedExecution.objects.get(job=job)
  assert failed_execution.message == "persist failed"
  worker.stop()


def test_worker_executes_already_claimed_job_object(monkeypatch):
  job = make_ready_job(args=["claimed-object"])
  seen = []
  worker = make_worker()
  worker.start()

  def execute_job(claimed_job, *, backend_alias, config=None):
    assert config is worker.backend_config
    seen.append((claimed_job, backend_alias))

  monkeypatch.setattr("dj_queue.runtime.worker.execute_claimed_job", execute_job)

  worker.poll_once()

  assert [(claimed_job.job.id, backend_alias) for claimed_job, backend_alias in seen] == [
    (job.id, "default")
  ]
  assert isinstance(seen[0][0], ClaimedJob)
  worker.stop()


def test_claim_ready_jobs_returns_claim_metadata():
  process = Process.objects.create(
    backend_alias="default",
    kind="Worker",
    pid=12345,
    hostname="localhost",
    name="worker-claim-metadata",
    metadata={},
    last_heartbeat_at=timezone.now(),
  )
  job = make_ready_job(args=["claim-metadata"])

  claimed_jobs = claim_ready_jobs(limit=1, process=process)

  assert [claimed_job.job.id for claimed_job in claimed_jobs] == [job.id]
  assert claimed_jobs[0].claimed_at is not None
  assert claimed_jobs[0].worker_ids == (process.name,)


def test_execute_claimed_job_completes_already_loaded_job_object(monkeypatch):
  job = make_ready_job(args=["complete-object"])
  process = Process.objects.create(
    backend_alias="default",
    kind="Worker",
    pid=12345,
    hostname="localhost",
    name="worker-complete-object",
    metadata={},
    last_heartbeat_at=timezone.now(),
  )
  ReadyExecution.objects.filter(job=job).delete()
  ClaimedExecution.objects.create(job=job, process=process)
  seen = []

  def complete_job(claimed_job, return_value, *, config, task=None):
    seen.append((claimed_job, return_value, config.backend_alias))

  monkeypatch.setattr("dj_queue.operations.execution.complete_claimed_job", complete_job)

  execute_claimed_job(ClaimedJob(job=job, claimed_at=timezone.now(), worker_ids=(process.name,)))

  assert [
    (claimed_job.job, return_value, backend_alias)
    for claimed_job, return_value, backend_alias in seen
  ] == [(job, "complete-object", "default")]


def test_complete_claimed_job_uses_loaded_job_without_select_related(monkeypatch):
  job = make_ready_job(args=["done"])
  process = Process.objects.create(
    backend_alias="default",
    kind="Worker",
    pid=12345,
    hostname="localhost",
    name="worker-no-reread-complete",
    metadata={},
    last_heartbeat_at=timezone.now(),
  )
  ReadyExecution.objects.filter(job=job).delete()
  ClaimedExecution.objects.create(job=job, process=process)

  def fail_select_related(self, *args, **kwargs):
    raise AssertionError("loaded-job completion should not select_related the job")

  monkeypatch.setattr("django.db.models.query.QuerySet.select_related", fail_select_related)

  complete_claimed_job(job, "done", config=load_backend_config())

  fresh_job = Job.objects.get(pk=job.pk)
  assert fresh_job.return_value == "done"
  assert ClaimedExecution.objects.filter(job=job).exists() is False


def test_worker_executes_failure_path():
  job = make_ready_job(task=fail, args=["boom"])
  worker = make_worker()
  worker.start()

  worker.poll_once()

  failed_execution = FailedExecution.objects.get(job=job)
  assert failed_execution.message == "boom"
  assert "ValueError" in failed_execution.traceback
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  worker.stop()


@task
def leave(error):
  raise {"cancel": asyncio.CancelledError, "exit": SystemExit}[error]


@pytest.mark.parametrize(
  ("error", "stored"),
  [("cancel", "asyncio.exceptions.CancelledError"), ("exit", "builtins.SystemExit")],
)
def test_task_that_ends_itself_fails_only_its_job(error, stored):
  leave.enqueue(error)
  worker = make_worker()
  worker.start()

  worker.poll_once()

  assert FailedExecution.objects.get().exception_class == stored
  assert worker.stop_requested() is False
  worker.stop()


def test_worker_fails_non_json_result_instead_of_stranding_claim():
  job = make_ready_job(task=non_json_result)
  worker = make_worker()
  worker.start()

  worker.poll_once()

  failed_execution = FailedExecution.objects.get(job=job)
  assert failed_execution.message == "return value must be JSON round-trippable"
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  assert Job.objects.get(pk=job.pk).finished_at is None
  worker.stop()


def test_execute_claimed_job_logs_task_failure_kind(caplog):
  make_ready_job(task=fail, args=["boom"])
  claimed_job = claim_ready_jobs(limit=1)[0]

  with caplog.at_level("INFO", logger="dj_queue"):
    execute_claimed_job(claimed_job)

  failed_event = next(
    record.dj_queue for record in caplog.records if record.getMessage() == "job.failed"
  )
  assert failed_event["failure_kind"] == "task_execution"


def test_execute_claimed_job_logs_result_serialization_failure_kind(caplog):
  make_ready_job(task=non_json_result)
  claimed_job = claim_ready_jobs(limit=1)[0]

  with caplog.at_level("INFO", logger="dj_queue"):
    execute_claimed_job(claimed_job)

  failed_event = next(
    record.dj_queue for record in caplog.records if record.getMessage() == "job.failed"
  )
  assert failed_event["failure_kind"] == "result_serialization"


def test_worker_fails_non_standard_json_number_result_instead_of_persisting_nan():
  job = make_ready_job(task=nan_result)
  worker = make_worker()
  worker.start()

  worker.poll_once()

  failed_execution = FailedExecution.objects.get(job=job)
  assert failed_execution.message == "return value must be JSON round-trippable"
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  assert Job.objects.get(pk=job.pk).finished_at is None
  worker.stop()


def test_complete_claimed_job_json_result_primitives_use_fast_validation(monkeypatch):
  job = make_ready_job(args=["json"])
  claimed_job = claim_ready_jobs(limit=1)[0]

  def dumps(*args, **kwargs):
    raise AssertionError("json round trip used")

  monkeypatch.setattr(
    enqueue_operations,
    "json",
    SimpleNamespace(dumps=dumps, loads=enqueue_operations.json.loads),
  )

  complete_claimed_job(
    claimed_job, {"items": [1, "two", None, True]}, config=load_backend_config()
  )

  job.refresh_from_db()
  assert job.return_value == {"items": [1, "two", None, True]}


def test_worker_provides_task_context():
  job = make_ready_job(task=with_context, args=["ctx"])
  worker = make_worker()
  worker.start()

  worker.poll_once()

  fresh_job = Job.objects.get(pk=job.pk)
  assert fresh_job.return_value == {
    "job_id": str(job.id),
    "attempt": 1,
    "value": "ctx",
  }
  worker.stop()


def test_worker_preserves_finished_job_when_enabled():
  job = make_ready_job(args=["keep"])
  worker = make_worker()
  worker.start()

  worker.poll_once()

  assert Job.objects.filter(pk=job.pk).exists() is True
  assert Job.objects.get(pk=job.pk).finished_at is not None
  worker.stop()


def test_worker_deletes_finished_job_when_preserve_disabled(settings):
  settings.TASKS = {
    **settings.TASKS,
    "default": {
      **settings.TASKS["default"],
      "OPTIONS": {
        **settings.TASKS["default"]["OPTIONS"],
        "preserve_finished_jobs": False,
      },
    },
  }
  job = make_ready_job(args=["gone"])
  worker = make_worker()
  worker.start()

  worker.poll_once()

  assert Job.objects.filter(pk=job.pk).exists() is False
  worker.stop()


def test_worker_repolls_immediately_when_pool_frees_capacity():
  sleeper = FakeSleeper()
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-repoll",
    pid=12345,
    hostname="localhost",
    sleeper=sleeper,
    backend_config=load_backend_config(),
  )
  make_ready_job(args=["wake"])
  worker.start()
  worker._execute_job = lambda job_id: time.sleep(0.05)

  worker.poll_once()
  wait_until(lambda: sleeper.wake_count > 0)

  worker.stop()


def test_worker_uses_wakeup_backend_without_changing_correctness():
  job = make_ready_job(args=["wakeup"])
  wakeup_backend = FakeWakeupBackend()
  worker = make_worker(wakeup_backend=wakeup_backend)

  worker.start()
  worker.poll_once()
  worker.stop()

  assert wakeup_backend.started == 1
  assert wakeup_backend.stopped == 1
  assert Job.objects.get(pk=job.pk).return_value == "wakeup"


def test_worker_graceful_shutdown_drains_pool():
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-shutdown",
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )
  make_ready_job(args=["slow"])
  worker.start()
  worker._execute_job = lambda job_id: time.sleep(0.05)

  worker.poll_once()
  started_at = time.monotonic()
  drained = worker.stop(timeout=1)
  elapsed = time.monotonic() - started_at

  assert drained is True
  assert elapsed >= 0.04
  assert Process.objects.filter(name="worker-shutdown").exists() is False


def make_prefetching_worker(name):
  return Worker(
    WorkerConfig(
      queues=("*",), threads=1, processes=1, polling_interval=0.1, prefetch_multiplier=3
    ),
    name=name,
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )


def test_worker_stop_returns_unstarted_jobs_to_ready(caplog):
  started = threading.Event()
  release = threading.Event()
  jobs = [make_ready_job(args=[index]) for index in range(3)]
  worker = make_prefetching_worker("worker-releases")
  worker.start()

  def execute(claimed_job):
    started.set()
    release.wait(timeout=5)
    execute_claimed_job(claimed_job)
    connections.close_all()

  worker._execute_job = execute
  worker.poll_once()
  assert started.wait(timeout=5)
  try:
    with caplog.at_level("INFO", logger="dj_queue"):
      assert worker.stop(timeout=0.01) is False

    assert [job.status for job in Job.objects.order_by("created_at")] == [
      "claimed",
      "ready",
      "ready",
    ]
    released = [
      record.dj_queue for record in caplog.records if record.getMessage() == "job.released"
    ]
    assert [event["job_id"] for event in released] == [str(job.id) for job in jobs[1:]]
    # the running job keeps the process row until it finishes
    assert Process.objects.get(name="worker-releases").metadata["active_jobs"] == 1
  finally:
    release.set()
  wait_until(lambda: Process.objects.filter(name="worker-releases").exists() is False)
  assert Job.objects.get(pk=jobs[0].pk).status == "finished"
  assert FailedExecution.objects.exists() is False


def test_worker_stop_leaves_claims_it_no_longer_owns():
  started = threading.Event()
  release = threading.Event()
  jobs = [make_ready_job(args=[index]) for index in range(2)]
  worker = make_prefetching_worker("worker-lost-claims")
  other = make_worker(name="worker-new-owner")
  worker.start()
  other.start()
  worker._execute_job = lambda _claimed_job: started.set() or release.wait(timeout=5)
  worker.poll_once()
  assert started.wait(timeout=5)
  # recovery failed the job, and after a retry another worker claimed it
  ClaimedExecution.objects.filter(job=jobs[1]).update(process=other.process)

  try:
    worker.stop(timeout=0.01)

    assert ClaimedExecution.objects.get(job=jobs[1]).process == other.process
    assert ReadyExecution.objects.exists() is False
  finally:
    release.set()
  wait_until(lambda: worker.process is None)
  other.stop()


def test_worker_stop_reports_a_release_error_and_finishes(monkeypatch):
  started = threading.Event()
  release = threading.Event()
  handled = []
  monkeypatch.setattr(
    "dj_queue.runtime.worker.handle_thread_error",
    lambda error, **kwargs: handled.append((str(error), kwargs["context"])),
  )

  def database_unavailable(*_args, **_kwargs):
    # the running job may only finish once the queued one is cancelled
    release.set()
    raise OperationalError("database unavailable")

  monkeypatch.setattr("dj_queue.runtime.worker.release_claimed_jobs", database_unavailable)
  for index in range(2):
    make_ready_job(args=[index])
  worker = make_prefetching_worker("worker-release-fails")
  worker.start()
  worker._execute_job = lambda _claimed_job: started.set() or release.wait(timeout=5)
  worker.poll_once()
  assert started.wait(timeout=5)

  assert worker.stop(timeout=5) is True

  assert handled == [("database unavailable", "worker.release")]
  assert Process.objects.filter(name="worker-release-fails").exists() is False


def test_worker_timeout_shutdown_keeps_process_until_work_finishes():
  release = threading.Event()
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-timeout-shutdown",
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )
  make_ready_job(args=["slow-timeout"])
  worker.start()
  worker._execute_job = lambda job_id: release.wait(timeout=1)

  worker.poll_once()

  drained = worker.stop(timeout=0.01)

  assert drained is False
  process = Process.objects.get(name="worker-timeout-shutdown")
  assert process.metadata["shutdown_state"] == "draining"
  assert process.metadata["shutdown_timeout"] == 0.01
  assert process.metadata["active_jobs"] == 1
  assert "shutdown_started_at" in process.metadata

  release.set()
  wait_until(lambda: Process.objects.filter(name="worker-timeout-shutdown").exists() is False)


def test_worker_timeout_shutdown_retries_sqlite_process_table_lock(monkeypatch):
  if connection.vendor != "sqlite":
    pytest.skip("requires SQLite shared-cache table locks")
  release = threading.Event()
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-draining-lock",
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )
  worker.start()
  process_pk = worker.process.pk
  worker._execute_job = lambda _job: release.wait(timeout=5)
  worker.pool.submit(worker._execute_job, "slow-job")
  writing = threading.Event()
  commit = threading.Event()

  def hold_process_table_write():
    try:
      with transaction.atomic():
        Process.objects.filter(pk=process_pk).update(hostname="other")
        writing.set()
        commit.wait(timeout=5)
    finally:
      connections.close_all()

  writer = threading.Thread(target=hold_process_table_write)
  writer.start()

  def commit_writer(seconds):
    commit.set()
    writer.join(timeout=5)

  # the retry sleeps after a locked attempt, which is when the writer commits
  monkeypatch.setattr("dj_queue.runtime.base.time.sleep", commit_writer)
  try:
    assert writing.wait(timeout=5)
    assert worker.stop(timeout=0.01) is False
    assert Process.objects.get(pk=process_pk).metadata["shutdown_state"] == "draining"
  finally:
    commit.set()
    writer.join(timeout=5)
    release.set()
  wait_until(lambda: worker.process is None)
  assert Process.objects.filter(pk=process_pk).exists() is False


def test_worker_finishes_draining_when_deregistration_fails(monkeypatch):
  handled = []
  monkeypatch.setattr(
    "dj_queue.runtime.worker.handle_thread_error",
    lambda error, **kwargs: handled.append((str(error), kwargs["context"])),
  )
  release = threading.Event()
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-deregistration-fails",
    pid=12345,
    hostname="localhost",
    backend_config=load_backend_config(),
  )
  worker.start()
  process_pk = worker.process.pk
  worker._execute_job = lambda _job: release.wait(timeout=5)
  worker.pool.submit(worker._execute_job, "slow-job")

  def database_unavailable():
    raise OperationalError("database unavailable")

  worker._deregister_process = database_unavailable
  try:
    assert worker.stop(timeout=0.01) is False
  finally:
    release.set()

  wait_until(lambda: worker.process is None)
  assert handled == [("database unavailable", "worker.stop")]
  # the row is left to supervisor replacement or stale-process pruning
  assert Process.objects.filter(pk=process_pk).exists() is True


def test_worker_timeout_shutdown_keeps_heartbeat_until_work_finishes():
  release = threading.Event()
  worker = Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.1),
    name="worker-timeout-heartbeat",
    pid=12345,
    hostname="localhost",
    heartbeat_interval=0.01,
    backend_config=load_backend_config(),
  )
  make_ready_job(args=["slow-timeout-heartbeat"])
  worker.start()
  worker._execute_job = lambda job_id: release.wait(timeout=5)

  worker.poll_once()
  process_pk = worker.process.pk
  initial_heartbeat = Process.objects.get(pk=process_pk).last_heartbeat_at

  try:
    drained = worker.stop(timeout=0.01)

    assert drained is False
    wait_until(
      lambda: (
        Process.objects.filter(pk=process_pk).first() is not None
        and Process.objects.get(pk=process_pk).last_heartbeat_at > initial_heartbeat
      )
    )
  finally:
    release.set()
    wait_until(lambda: Process.objects.filter(pk=process_pk).exists() is False)


def test_worker_missing_task_path_fails_job_cleanly():
  job = make_ready_job(task_path="tests.tasks.missing")
  worker = make_worker()
  worker.start()

  worker.poll_once()

  failed_execution = FailedExecution.objects.get(job=job)
  assert (
    "No module named" in failed_execution.traceback
    or "has no attribute" in failed_execution.traceback
  )
  assert ClaimedExecution.objects.filter(job=job).exists() is False
  worker.stop()
