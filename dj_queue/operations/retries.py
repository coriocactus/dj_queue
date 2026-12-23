"""Decides whether and when a failed attempt runs again."""

import math
import random
from dataclasses import dataclass
from datetime import datetime, timedelta

from django.utils.module_loading import import_string

MAX_RETRY_DELAY = 365 * 86400


@dataclass(frozen=True, slots=True)
class RetryPolicy:
  max_attempts: int
  backoff: float
  max_delay: float
  on: tuple[type[Exception], ...]

  def __post_init__(self):
    if type(self.max_attempts) is not int or self.max_attempts < 1:
      raise ValueError("retry max_attempts must be a positive integer")
    for name, minimum in (("backoff", 0), ("max_delay", math.ulp(0))):
      value = getattr(self, name)
      if type(value) not in (int, float) or not math.isfinite(value) or value < minimum:
        expectation = "a positive" if minimum else "a non-negative"
        raise ValueError(f"retry {name} must be {expectation} number of seconds")
    if self.max_delay > MAX_RETRY_DELAY:
      raise ValueError(f"retry max_delay must be at most {MAX_RETRY_DELAY} seconds")
    if (
      not isinstance(self.on, tuple)
      or not self.on
      or not all(isinstance(error, type) and issubclass(error, Exception) for error in self.on)
    ):
      raise TypeError("retry on must be an exception class or a tuple of exception classes")

  def delay(self, attempts: int) -> float:
    """Return the seconds to wait after this many attempts, spread to avoid retry bursts."""
    # the exponent is capped only to stay inside float range
    step = min(self.backoff * 2 ** min(attempts - 1, 60), self.max_delay)
    return step * random.uniform(0.5, 1)


def retry_policy(task) -> RetryPolicy | None:
  return getattr(getattr(task, "func", None), "retry_policy", None)


def next_retry_at(task, error, *, attempts: int, now: datetime) -> datetime | None:
  policy = retry_policy(task)
  if policy is None or attempts >= policy.max_attempts or not isinstance(error, policy.on):
    return None
  return now + timedelta(seconds=policy.delay(attempts))


def task_with_policy(job):
  """Import a lost job's task, or return None when it can no longer be imported."""
  try:
    return import_string(job.task_path)
  except KeyboardInterrupt:
    raise
  except BaseException:
    # a module that exits while it is imported must not end recovery
    return None
