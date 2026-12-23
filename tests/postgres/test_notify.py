"""Tests for PostgreSQL LISTEN/NOTIFY worker wakeups."""

import json
import threading
import time
from dataclasses import replace
from types import SimpleNamespace

import pytest
from django.db import connections

from dj_queue.config import WorkerConfig, load_backend_config
from dj_queue.models import Job
from dj_queue.operations.queues import pause_queue, resume_queue
from dj_queue.runtime.notify import (
  NoopWakeupBackend,
  NotifyWakeupBackend,
  build_wakeup_backend,
  notify_ready_queues,
)
from dj_queue.runtime.worker import Worker
from tests.factories import wait_until
from tests.tasks import echo

pytestmark = pytest.mark.postgres


class InlinePool:
  in_flight = 0

  def __init__(self, max_workers):
    self.idle_capacity = max_workers

  def submit(self, fn, *args, **kwargs):
    from concurrent.futures import Future

    future = Future()
    try:
      future.set_result(fn(*args, **kwargs))
    except Exception as exc:
      future.set_exception(exc)
    return future

  def shutdown(self, timeout, *, on_drained=None):
    if on_drained is not None:
      on_drained()
    return True


def make_worker(**overrides):
  return Worker(
    WorkerConfig(queues=("*",), threads=1, processes=1, polling_interval=0.5),
    name=overrides.pop("name", "notify-worker"),
    pid=overrides.pop("pid", 12345),
    hostname=overrides.pop("hostname", "localhost"),
    pool=overrides.pop("pool", InlinePool(1)),
    wakeup_backend=overrides.pop("wakeup_backend", None),
    sleeper=overrides.pop("sleeper", None),
    backend_config=load_backend_config(),
  )


@pytest.mark.django_db(transaction=True)
def test_notify_watcher_starts_only_on_postgres():
  backend = build_wakeup_backend(queues=("*",), wake_up=lambda: None, config=load_backend_config())

  assert isinstance(backend, NotifyWakeupBackend)


@pytest.mark.django_db(transaction=True)
def test_enqueue_ready_job_sends_ready_notify(monkeypatch):
  seen = []

  monkeypatch.setattr(
    "dj_queue.runtime.notify._notify",
    lambda channel, payload, *, config: seen.append((channel, payload, config.backend_alias)),
  )

  echo.enqueue("notify")

  assert len(seen) == 1
  channel, payload, backend_alias = seen[0]
  assert channel == "dj_queue_ready"
  assert json.loads(payload) == ["default"]
  assert backend_alias == "default"


@pytest.mark.django_db(transaction=True)
def test_resuming_a_queue_sends_ready_notify(monkeypatch):
  seen = []
  monkeypatch.setattr(
    "dj_queue.runtime.notify._notify",
    lambda channel, payload, *, config: seen.append(json.loads(payload)),
  )
  pause_queue("reports")

  resume_queue("reports")

  assert seen == [["reports"]]


@pytest.mark.django_db(transaction=True)
def test_enqueue_notifies_when_the_caller_manages_the_transaction():
  config = load_backend_config()
  received = threading.Event()
  backend = NotifyWakeupBackend(queues=("*",), wake_up=received.set, config=config)
  backend.start()
  connection = connections["default"]
  connection.set_autocommit(False)
  try:
    echo.enqueue("by hand")
    assert received.wait(timeout=0.3) is False
    connection.commit()
    assert received.wait(timeout=5) is True
  finally:
    connection.set_autocommit(True)
    backend.stop()


@pytest.mark.django_db(transaction=True)
def test_dispatcher_ready_promotion_sends_ready_notify(monkeypatch):
  seen = []

  monkeypatch.setattr(
    "dj_queue.runtime.notify._notify",
    lambda channel, payload, *, config: seen.append((channel, payload, config.backend_alias)),
  )

  notify_ready_queues(("default",), config=load_backend_config())

  assert len(seen) == 1
  channel, payload, backend_alias = seen[0]
  assert channel == "dj_queue_ready"
  assert json.loads(payload) == ["default"]
  assert backend_alias == "default"


@pytest.mark.django_db(transaction=True)
def test_worker_wakes_on_notify():
  worker = make_worker()
  worker.start()
  thread = threading.Thread(target=worker.run, daemon=True)
  thread.start()

  started_at = time.monotonic()
  result = echo.enqueue("wake")

  wait_until(lambda: Job.objects.get(pk=result.id).finished_at is not None)

  elapsed = time.monotonic() - started_at
  worker.request_stop()
  thread.join(timeout=1)
  worker.stop()

  assert thread.is_alive() is False
  assert elapsed < 0.3


@pytest.mark.django_db(transaction=True)
def test_idle_worker_polls_slowly_once_notifications_arrive():
  worker = make_worker()
  worker.wakeup_backend = NotifyWakeupBackend(
    queues=("*",), wake_up=worker.sleeper.wake_up, config=load_backend_config()
  )
  worker.start()
  try:
    worker.poll_once()
    assert worker.polling_interval == worker.config.polling_interval

    # a queue that this worker does not serve proves delivery just as well
    notify_ready_queues(("elsewhere",), config=load_backend_config())
    wait_until(lambda: worker.wakeup_backend.receives_notifications)
    assert worker.polling_interval == 1

    echo.enqueue("work")
    assert len(worker.poll_once()) == 1
    assert worker.polling_interval == worker.config.polling_interval

    worker.wakeup_backend._close_connection()
    assert worker.wakeup_backend.receives_notifications is False
  finally:
    worker.stop()


@pytest.mark.django_db(transaction=True)
def test_slow_idle_polling_never_shortens_a_longer_interval():
  worker = make_worker()
  worker.config = replace(worker.config, polling_interval=5)
  worker.wakeup_backend = SimpleNamespace(receives_notifications=True)
  worker._idle = True

  assert worker.polling_interval == 5


@pytest.mark.django_db(transaction=True)
def test_notify_connection_failure_falls_back_to_polling(monkeypatch):
  monkeypatch.setattr(
    "dj_queue.runtime.notify.NotifyWakeupBackend._start_watcher",
    lambda self: (_ for _ in ()).throw(RuntimeError("boom")),
  )

  backend = build_wakeup_backend(queues=("*",), wake_up=lambda: None, config=load_backend_config())
  backend.start()

  assert isinstance(backend, NotifyWakeupBackend)
  assert backend._watcher is None


@pytest.mark.django_db(transaction=True)
def test_notify_raw_connection_does_not_open_django_wrapper(monkeypatch):
  wrapper = connections["default"]
  wrapper.close()
  monkeypatch.setattr(
    wrapper,
    "ensure_connection",
    lambda: (_ for _ in ()).throw(AssertionError("wrapper connection opened")),
  )
  backend = NotifyWakeupBackend(queues=("*",), wake_up=lambda: None, config=load_backend_config())

  connection = backend._open_connection()

  try:
    assert connection.closed is False
  finally:
    connection.close()


@pytest.mark.django_db(transaction=True)
def test_listen_notify_false_disables_watcher(settings):
  settings.TASKS = {
    **settings.TASKS,
    "default": {
      **settings.TASKS["default"],
      "OPTIONS": {
        **settings.TASKS["default"]["OPTIONS"],
        "listen_notify": False,
      },
    },
  }

  backend = build_wakeup_backend(queues=("*",), wake_up=lambda: None, config=load_backend_config())

  assert isinstance(backend, NoopWakeupBackend)
