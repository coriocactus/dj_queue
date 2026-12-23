"""Wakes workers through PostgreSQL notifications when jobs become ready."""

from functools import partial

from dj_queue.db import run_on_commit, supports_listen_notify
from dj_queue.runtime import notify as runtime_notify


def notify_ready_queues_on_commit(queue_names, *, config):
  ready_queue_names = tuple(dict.fromkeys(queue_names))
  if not ready_queue_names:
    return

  alias = config.database_alias
  if not config.listen_notify or not supports_listen_notify(alias):
    return

  # sent by hand inside an open transaction, postgresql itself holds a notification until commit
  run_on_commit(
    partial(
      runtime_notify.notify_ready_queues,
      ready_queue_names,
      config=config,
    ),
    using=alias,
  )
