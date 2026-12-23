"""Tasks that the tests enqueue."""

import os
import time
from pathlib import Path

from django.tasks import task

from dj_queue.api import retry


@task
def echo(value=None):
  return value


@task
def non_json_result():
  return object()


@task
def nan_result():
  return float("nan")


@task
def add(left, right):
  return left + right


@task
def fail(value=None):
  raise ValueError(value or "boom")


@task(takes_context=True)
@retry(max_attempts=3, backoff=30)
def flaky(context, value=None):
  if context.attempt < 2:
    raise TimeoutError(value)
  return value


@task(queue_name="other")
def other_queue(value):
  return value


@task
def limited(account_id, value=None):
  return value


limited.func.concurrency_key = "account:{account_id}"
limited.func.concurrency_limit = 1
limited.func.concurrency_duration = 60


@task
def limited_discard(account_id, value=None):
  return value


limited_discard.func.concurrency_key = "account:{account_id}"
limited_discard.func.concurrency_limit = 1
limited_discard.func.concurrency_duration = 60
limited_discard.func.on_conflict = "discard"


@task
async def async_echo(value=None):
  return value


@task(takes_context=True)
def with_context(context, value=None):
  return {
    "job_id": context.task_result.id,
    "attempt": context.attempt,
    "value": value,
  }


@task
def sleep_for(seconds):
  time.sleep(seconds)
  return seconds


@task
def record_once(directory, value):
  path = Path(directory) / f"{value}.txt"
  descriptor = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL)
  with os.fdopen(descriptor, "w") as handle:
    handle.write(value)
  return value


@task
def signal_and_wait(directory, value):
  control_dir = Path(directory)
  (control_dir / "started").write_text(value)
  while (control_dir / "release").exists() is False:
    time.sleep(0.01)
  return value
