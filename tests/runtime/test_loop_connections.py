"""Tests for which runtime threads keep their queue connection between uses."""

import threading

import pytest
from django.db import connection, connections

from dj_queue.db import connection_kept_open
from dj_queue.models import Process
from dj_queue.runtime.supervisor import AsyncSupervisor
from tests.factories import wait_until
from tests.settings import DB_BACKEND
from tests.tasks import echo

pytestmark = pytest.mark.django_db(transaction=True)


def connection_settings():
  settings = connections["default"].settings_dict
  return settings["CONN_MAX_AGE"], settings["CONN_HEALTH_CHECKS"]


def test_only_the_calling_thread_keeps_its_connection_and_only_for_the_loop():
  if DB_BACKEND == "sqlite":
    pytest.skip("SQLite connections are cheap to open")
  configured = connection_settings()
  other_thread = []

  with connection_kept_open("default"):
    kept = connection_settings()
    thread = threading.Thread(target=lambda: other_thread.append(connection_settings()))
    thread.start()
    thread.join()

  assert kept == (60, True)
  assert other_thread == [configured]
  assert connection_settings() == configured == (0, False)
  assert connection.connection is None


@pytest.mark.parametrize(
  ("name", "value"),
  [
    ("CONN_MAX_AGE", 5),
    ("CONN_MAX_AGE", None),
    pytest.param("OPTIONS", {"pool": True}, marks=pytest.mark.postgres),
  ],
)
def test_project_connection_settings_win(monkeypatch, name, value):
  monkeypatch.setitem(connection.settings_dict, name, value)
  configured = connection_settings()

  with connection_kept_open("default"):
    assert connection_settings() == configured


@pytest.mark.postgres
def test_idle_runtime_does_not_reconnect_for_every_poll():
  def sessions():
    with connection.cursor() as cursor:
      cursor.execute(
        "SELECT pid FROM pg_stat_activity WHERE datname = current_database() "
        "AND pid <> pg_backend_pid() AND backend_type = 'client backend'"
      )
      return {row[0] for row in cursor.fetchall()}

  def unchanged_sessions(*, samples):
    first = sessions()
    for _sample in range(samples):
      threading.Event().wait(0.02)
      if sessions() != first:
        return None
    return len(first - before)

  supervisor = AsyncSupervisor.from_backend_config(
    tasks_settings={
      "default": {
        "BACKEND": "dj_queue.backend.DjQueueBackend",
        "OPTIONS": {
          "mode": "async",
          "workers": [{"threads": 1, "polling_interval": 0.02}],
          "listen_notify": False,
        },
      }
    },
    standalone=False,
  )
  before = sessions()
  thread = threading.Thread(target=supervisor.run)
  thread.start()
  try:
    wait_until(lambda: Process.objects.count() == 4)
    # startup connections come and go, then only the worker, dispatcher, and scheduler loops
    # hold one, and a loop that reconnects for its polls never shows the same sessions for long
    wait_until(lambda: unchanged_sessions(samples=25) == 3)
    echo.enqueue("still works")
  finally:
    supervisor.request_stop()
    thread.join()
