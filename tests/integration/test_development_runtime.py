"""Runs `dj_queue --dev` as a developer would and edits a task while it runs."""

import os
import signal
import subprocess
import sys
import time
from pathlib import Path
from textwrap import dedent

import pytest

from tests.settings import DB_BACKEND

pytestmark = pytest.mark.skipif(
  DB_BACKEND != "sqlite", reason="the project under test brings its own SQLite database"
)

SETTINGS = """
from pathlib import Path
SECRET_KEY = "dev"
USE_TZ = True
DEBUG = True
ROOT_URLCONF = "urls"
INSTALLED_APPS = ["django.contrib.contenttypes", "dj_queue"]
DATABASES = {
  "default": {
    "ENGINE": "django.db.backends.sqlite3", "NAME": Path(__file__).parent / "db.sqlite3"
  }
}
TASKS = {
  "default": {
    "BACKEND": "dj_queue.backend.DjQueueBackend", "OPTIONS": {"shutdown_timeout": TIMEOUT}
  }
}
"""

TASKS = """
import time
from django.tasks import task

@task
def answer():
  return "{answer}"

@task
def hang():
  time.sleep(60)

@task
def brief():
  time.sleep(1.5)
  return "finished"
"""


class Project:
  def __init__(self, path, shutdown_timeout=0.5):
    self.path = path
    self.log = path / "worker.log"
    settings = SETTINGS.replace("TIMEOUT", str(shutdown_timeout))
    (path / "settings.py").write_text(settings)
    (path / "urls.py").write_text("urlpatterns = []\n")
    self.write_tasks("old")
    self.env = {
      **os.environ,
      "DJANGO_SETTINGS_MODULE": "settings",
      "PYTHONPATH": os.pathsep.join([str(path), str(Path(__file__).parents[2])]),
      "PYTHONDONTWRITEBYTECODE": "1",
    }
    self.django("migrate", "-v0")

  def write_tasks(self, answer):
    (self.path / "tasks.py").write_text(TASKS.format(answer=answer))

  def django(self, *args):
    command = [sys.executable, "-m", "django", *args]
    return subprocess.run(
      command, env=self.env, cwd=self.path, check=True, capture_output=True, text=True, timeout=60
    ).stdout

  def shell(self, code):
    code = "from dj_queue.models import *\nimport tasks\n" + dedent(code)
    return self.django("shell", "-v0", "-c", code).strip()

  def start_worker(self):
    return subprocess.Popen(
      [sys.executable, "-u", "-m", "django", "dj_queue", "--dev"],
      env=self.env,
      cwd=self.path,
      stdout=self.log.open("a"),
      stderr=subprocess.STDOUT,
      start_new_session=True,
    )

  def stop_worker(self, worker, signal_number, *, only_parent=False):
    assert worker.poll() is None, self.log.read_text()
    try:
      if only_parent:
        worker.send_signal(signal_number)
      else:
        os.killpg(worker.pid, signal_number)
      worker.wait(timeout=20)
    finally:
      # nothing survives a failed test
      if worker.poll() is None:
        os.killpg(worker.pid, signal.SIGKILL)
        worker.wait()

  def wait_for_log(self, text, count=1, timeout=20):
    deadline = time.monotonic() + timeout
    while self.log.read_text().count(text) < count:
      assert time.monotonic() < deadline, self.log.read_text()
      time.sleep(0.05)


def test_edited_task_runs_without_a_restart_by_hand(tmp_path):
  project = Project(tmp_path)
  worker = project.start_worker()
  try:
    project.wait_for_log("1 worker, 1 dispatcher, 1 scheduler")
    project.shell("tasks.answer.enqueue()")
    project.wait_for_log("state=SUCCESSFUL")
    project.shell("tasks.hang.enqueue()")
    project.wait_for_log("path=tasks.hang state=RUNNING")

    # file times can be as coarse as a second
    time.sleep(1.1)
    project.write_tasks("new")
    project.wait_for_log("1 worker, 1 dispatcher, 1 scheduler", count=2)
    project.shell("tasks.answer.enqueue()")
    project.wait_for_log("state=SUCCESSFUL", count=2)

    answers = project.shell(
      "print(*Job.objects.filter(finished_at__isnull=False)"
      '.order_by("finished_at").values_list("return_value", flat=True))'
    )
    # the job that the reload interrupted is reported at once, not when its heartbeat expires
    failure = project.shell("print(FailedExecution.objects.get().message)")
  finally:
    project.stop_worker(worker, signal.SIGINT)

  assert answers == "old new"
  assert failure == "worker stopped before the task finished"
  assert worker.returncode == 0
  assert project.shell("print(Process.objects.count())") == "0"


@pytest.mark.parametrize(
  ("target", "signal_number"),
  [("group", signal.SIGINT), ("group", signal.SIGTERM), ("parent", signal.SIGINT)],
  ids=["terminal interrupt", "process manager", "parent only"],
)
def test_stop_lets_a_running_job_finish(tmp_path, target, signal_number):
  project = Project(tmp_path, shutdown_timeout=10)
  worker = project.start_worker()
  try:
    project.wait_for_log("1 worker, 1 dispatcher, 1 scheduler")
    project.shell("tasks.brief.enqueue()")
    project.wait_for_log("path=tasks.brief state=RUNNING")
  finally:
    project.stop_worker(worker, signal_number, only_parent=target == "parent")

  assert worker.returncode == 0
  assert project.shell("print(Job.objects.get().return_value)") == "finished"
  assert project.shell("print(Process.objects.count())") == "0"


def test_stop_during_a_slow_start_does_not_hang(tmp_path):
  project = Project(tmp_path)
  (tmp_path / "urls.py").write_text(
    "import time\nfrom dj_queue.hooks import on_start\n"
    "on_start(lambda process: time.sleep(3))\nurlpatterns = []\n"
  )
  (tmp_path / "tasks.py").write_text("import urls\n" + TASKS.format(answer="old"))
  # a job that is ready the moment the late runners start
  project.shell("tasks.hang.enqueue()")
  worker = project.start_worker()
  project.wait_for_log("1 worker, 1 dispatcher, 1 scheduler")

  started_at = time.monotonic()
  project.stop_worker(worker, signal.SIGINT)

  assert time.monotonic() - started_at < 8


def test_second_interrupt_stops_at_once(tmp_path):
  project = Project(tmp_path, shutdown_timeout=30)
  worker = project.start_worker()
  project.wait_for_log("1 worker, 1 dispatcher, 1 scheduler")
  project.shell("tasks.hang.enqueue()")
  project.wait_for_log("path=tasks.hang state=RUNNING")

  os.killpg(worker.pid, signal.SIGINT)
  time.sleep(0.5)
  started_at = time.monotonic()
  project.stop_worker(worker, signal.SIGINT)

  assert time.monotonic() - started_at < 5
