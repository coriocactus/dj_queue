"""Checks that forked runners never share the supervisor's pooled connections."""

import os

import pytest
from django.db import connection

from dj_queue.runtime.supervisor import ForkSupervisor

pytestmark = [pytest.mark.postgres, pytest.mark.django_db(transaction=True)]


def postgres_session():
  with connection.cursor() as cursor:
    cursor.execute("SELECT pg_backend_pid()")
    return cursor.fetchone()[0]


class SessionRunner:
  """Stands in for a runner and records which PostgreSQL session its process uses."""

  def __init__(self, *, path):
    self.path = path

  def run(self):
    self.path.write_text(str(postgres_session()))
    return True


@pytest.fixture
def pooled_connection(monkeypatch):
  connection.close()
  options = {**connection.settings_dict["OPTIONS"], "pool": {"min_size": 1, "max_size": 2}}
  monkeypatch.setitem(connection.settings_dict, "OPTIONS", options)
  yield connection
  connection.close()
  connection.close_pool()


def test_forked_runner_opens_its_own_pool(pooled_connection, tmp_path):
  supervisor = ForkSupervisor.from_backend_config(standalone=False)
  supervisor_session = postgres_session()
  path = tmp_path / "session"

  pid = supervisor._default_launcher({"runner_class": SessionRunner, "kwargs": {"path": path}})
  _pid, status = os.waitpid(pid, 0)

  assert os.waitstatus_to_exitcode(status) == 0
  assert int(path.read_text()) != supervisor_session
  # the supervisor keeps working on a pool of its own
  assert postgres_session() != int(path.read_text())
