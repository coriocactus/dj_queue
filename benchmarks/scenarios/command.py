"""Scenarios that measure `manage.py dj_queue` as a process of its own."""

import os
import signal
import subprocess
import sys
import time
from contextlib import contextmanager
from dataclasses import replace

from django.db.models import Max, Min

from benchmarks.harness import PROJECT_ROOT, latency_summary, throughput
from benchmarks.tasks import noop, wait_for_io
from dj_queue.config import load_backend_config
from dj_queue.models import FailedExecution, Job, Process
from dj_queue.operations.enqueue import enqueue_job

PICKUP_SAMPLES = 100
PICKUP_INTERVAL = 0.13


def default_worker_drain(size):
  return _drain(noop, size, runtime="default")


def coroutine_drain(size):
  return _drain(wait_for_io, size, runtime="coroutines")


def default_pickup_latency(size):
  samples = min(size, PICKUP_SAMPLES)
  # the other scenarios enqueue without notifications, an unconfigured project sends them
  config = replace(load_backend_config(), listen_notify=True)
  with _running_command("default"):
    for index in range(samples):
      enqueue_job(noop, (index,), {}, config=config)
      # a pause that never lines up with a polling interval
      time.sleep(PICKUP_INTERVAL)
    _wait_for_finished(samples, timeout=30)
  waits = [
    (started_at - created_at).total_seconds()
    for created_at, started_at in Job.objects.values_list("created_at", "started_at")
  ]
  return {"sample_count": samples, **latency_summary(waits)}


def _drain(task, size, *, runtime):
  backend = task.get_backend()
  for start in range(0, size, 1000):
    backend.enqueue_all([(task, [index], {}) for index in range(start, min(start + 1000, size))])
  with _running_command(runtime):
    _wait_for_finished(size, timeout=max(60, size / 20))
  # process startup is not part of the drain
  finished = Job.objects.aggregate(first=Min("finished_at"), last=Max("finished_at"))
  duration = (finished["last"] - finished["first"]).total_seconds()
  return {
    "duration_seconds": duration,
    "jobs_per_second": throughput(size, duration),
    "finished_count": size,
  }


@contextmanager
def _running_command(runtime):
  process = subprocess.Popen(
    [sys.executable, "-m", "django", "dj_queue", "--verbosity", "0"],
    cwd=PROJECT_ROOT,
    env={**os.environ, "BENCHMARK_RUNTIME": runtime, "PYTHONPATH": str(PROJECT_ROOT)},
  )
  try:
    deadline = time.monotonic() + 30
    while not Process.objects.filter(kind="Worker").exists():
      if process.poll() is not None or time.monotonic() > deadline:
        raise RuntimeError("dj_queue did not start")
      time.sleep(0.05)
    yield
  finally:
    process.send_signal(signal.SIGTERM)
    process.wait(timeout=30)


def _wait_for_finished(count, *, timeout):
  deadline = time.monotonic() + timeout
  while Job.objects.filter(finished_at__isnull=False).count() < count:
    if FailedExecution.objects.exists():
      raise AssertionError(FailedExecution.objects.first().traceback)
    if time.monotonic() > deadline:
      raise AssertionError("timed out waiting for the jobs to finish")
    time.sleep(0.05)
