"""Runs the whole runtime in one process that restarts when code changes."""

import os
import signal
import socket
import subprocess
import sys
import threading

from django.utils import autoreload

from dj_queue.exceptions import ProcessExitError
from dj_queue.models import Process
from dj_queue.operations.recovery import fail_claimed_jobs_for_process
from dj_queue.runtime.supervisor import AsyncSupervisor

RELOAD_EXIT_CODE = 3


class DevelopmentRuntime:
  """Django's reloader ends its process on a change, so a parent process starts it again."""

  def __init__(self, load_config):
    self._load_config = load_config
    self._supervisor = None
    self._finished = threading.Event()
    self._child = None
    self._stopping = False

  def run(self):
    if os.environ.get(autoreload.DJANGO_AUTORELOAD_ENV) == "true":
      self._run_child()
    else:
      sys.exit(self._run_parent())

  def _run_parent(self):
    # not Django's own loop, which kills the child instead of letting it stop its runners
    signal.signal(signal.SIGTERM, self._stop_child)
    signal.signal(signal.SIGINT, self._stop_child)
    environment = {**os.environ, autoreload.DJANGO_AUTORELOAD_ENV: "true"}
    # the child does not get python's own options, such as -u
    if getattr(sys.stdout, "write_through", False):
      environment["PYTHONUNBUFFERED"] = "1"
    while True:
      self._child = subprocess.Popen(autoreload.get_child_arguments(), env=environment)
      if self._stopping:
        self._child.terminate()
      exit_code = self._child.wait()
      if self._stopping:
        # a child that was still starting has no handler yet and ends by the signal
        return max(exit_code, 0)
      if exit_code != RELOAD_EXIT_CODE:
        return exit_code

  def _stop_child(self, *_args):
    repeated, self._stopping = self._stopping, True
    if self._child is None or self._child.poll() is not None:
      return
    if repeated:
      self._child.kill()
    else:
      self._child.terminate()

  def _run_child(self):
    # a terminal interrupts both processes and the parent then asks again, which counts once
    signal.signal(signal.SIGTERM, self._exit_once)
    signal.signal(signal.SIGINT, self._exit_once)
    exit_code = 0
    try:
      autoreload.start_django(autoreload.get_reloader(), self._run_supervisor)
    except SystemExit as stop:
      exit_code = stop.code or 0
    self._stopping = True
    if not self._stop_supervisor():
      # a thread cannot be interrupted, and python would wait for it before it exits
      sys.stdout.flush()
      sys.stderr.flush()
      os._exit(exit_code)
    sys.exit(exit_code)

  def _exit_once(self, *_args):
    if not self._stopping:
      self._stopping = True
      sys.exit(0)

  def _run_supervisor(self):
    try:
      config = self._load_config()
      recover_dead_local_processes(config)
      self._supervisor = AsyncSupervisor(config, standalone=False)
      self._supervisor.run()
    finally:
      self._finished.set()

  def _stop_supervisor(self):
    supervisor = self._supervisor
    if supervisor is None:
      return self._finished.is_set()
    supervisor.request_stop()
    finished = self._finished.wait(timeout=supervisor.shutdown_timeout + 1)
    return finished and not any(pool.in_flight for pool in supervisor.undrained_pools)


def recover_dead_local_processes(config):
  """Fail what a killed run left behind now, instead of when its heartbeat expires.

  Only safe in development: elsewhere, containers can share a hostname and not their pids.
  """
  processes = Process.objects.using(config.database_alias).filter(
    backend_alias=config.backend_alias, hostname=socket.gethostname()
  )
  for process in processes:
    if not _is_running(process.pid):
      fail_claimed_jobs_for_process(
        process,
        ProcessExitError("worker stopped before the task finished"),
        delete_process=True,
        config=config,
      )


def _is_running(pid):
  try:
    os.kill(pid, 0)
  except ProcessLookupError:
    return False
  except PermissionError:
    return True
  return True
