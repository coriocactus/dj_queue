"""Tests that transactions of one process take turns on SQLite."""

import os
import threading

import pytest
from django.db import OperationalError, connections, transaction

from dj_queue.db import retry_transient_database_errors, run_on_commit, serialized_write
from dj_queue.models import Semaphore
from tests.settings import DB_BACKEND

pytestmark = [
  pytest.mark.skipif(DB_BACKEND != "sqlite", reason="other databases lock rows"),
  pytest.mark.django_db(transaction=True),
]


def test_owned_transactions_do_not_overlap():
  active = []
  overlaps = []

  def transition():
    with transaction.atomic():
      active.append(1)
      overlaps.append(len(active) > 1)
      list(Semaphore.objects.all())
      threading.Event().wait(0.005)
      active.pop()

  def run():
    try:
      for _index in range(5):
        retry_transient_database_errors(transition)
    finally:
      connections.close_all()

  threads = [threading.Thread(target=run) for _index in range(4)]
  for thread in threads:
    thread.start()
  for thread in threads:
    thread.join()

  assert len(overlaps) == 20
  assert not any(overlaps)


def test_commit_callbacks_run_after_the_turn_ends():
  """A callback may wait for another thread that needs a turn, as async signal receivers do."""
  done = []

  def write_in_another_thread():
    def write():
      retry_transient_database_errors(lambda: done.append("other thread"))
      connections.close_all()

    thread = threading.Thread(target=write, daemon=True)
    thread.start()
    thread.join(timeout=2)
    done.append("callback")

  def transition():
    with transaction.atomic():
      run_on_commit(write_in_another_thread, using="default")
    done.append("committed")

  retry_transient_database_errors(transition)

  assert done == ["committed", "other thread", "callback"]


def test_failing_callback_does_not_repeat_the_committed_transaction():
  runs = []

  def fail():
    raise OperationalError("database is locked")

  def transition():
    runs.append(1)
    with transaction.atomic():
      run_on_commit(fail, using="default")

  with pytest.raises(OperationalError):
    retry_transient_database_errors(transition)

  assert len(runs) == 1


def test_rolled_back_turn_runs_no_callbacks():
  done = []

  def transition():
    with transaction.atomic():
      run_on_commit(lambda: done.append("callback"), using="default")
      raise ValueError("roll back")

  with pytest.raises(ValueError, match="roll back"):
    retry_transient_database_errors(transition)

  retry_transient_database_errors(lambda: None)
  assert done == []


@pytest.mark.filterwarnings("ignore:This process .* is multi-threaded:DeprecationWarning")
def test_forked_child_does_not_inherit_a_held_lock():
  held = threading.Event()
  release = threading.Event()

  def hold():
    with serialized_write("default"):
      held.set()
      release.wait(5)

  thread = threading.Thread(target=hold)
  thread.start()
  held.wait(5)
  pid = os.fork()
  if pid == 0:
    # a deadlock here would hang, so the parent gives up after a while
    with serialized_write("default"):
      os._exit(0)
  release.set()
  thread.join()
  for _attempt in range(200):
    done, status = os.waitpid(pid, os.WNOHANG)
    if done:
      assert status == 0
      return
    threading.Event().wait(0.01)
  os.kill(pid, 9)
  os.waitpid(pid, 0)
  pytest.fail("the child waits for a lock that no thread of it holds")
