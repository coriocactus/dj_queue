"""Structured events on the dj_queue logger."""

import logging
from typing import Any

from dj_queue.exceptions import exception_path

logger = logging.getLogger("dj_queue")


def event_logging_enabled(level: int = logging.INFO):
  return logger.isEnabledFor(level)


def log_event(
  event: str,
  *,
  level: int = logging.INFO,
  backend_alias: str = "default",
  **fields: Any,
):
  if not event_logging_enabled(level):
    return

  logger.log(
    level,
    event,
    extra={
      "event": event,
      "dj_queue": {"backend_alias": backend_alias, **fields},
    },
  )


def log_failed_attempt(job, error, *, retry_at, backend_alias, **fields):
  if not event_logging_enabled():
    return
  if retry_at is not None:
    fields = {**fields, "attempt": len(job.worker_ids), "retry_at": retry_at.isoformat()}
  log_event(
    "job.failed" if retry_at is None else "job.retry_scheduled",
    backend_alias=backend_alias,
    job_id=str(job.id),
    exception_class=exception_path(error),
    message=str(error),
    **fields,
  )
