"""Sends PostgreSQL notifications and wakes workers that listen for them."""

import json
import threading

from django.db import connections

from dj_queue.db import supports_listen_notify
from dj_queue.log import log_event
from dj_queue.queue_selectors import any_queue_matches_selectors
from dj_queue.runtime.errors import handle_thread_error
from dj_queue.sql import postgres as postgres_sql

READY_CHANNEL = "dj_queue_ready"
READY_PAYLOAD = "ready"
NOTIFY_RECONNECT_BASE_DELAY = 0.5
NOTIFY_RECONNECT_MAX_DELAY = 5.0


class NoopWakeupBackend:
  receives_notifications = False

  def start(self):
    return None

  def stop(self, *, timeout=None):
    return None


class NotifyWakeupBackend:
  def __init__(
    self,
    *,
    wake_up,
    config,
    queues=("*",),
    reconnect_base_delay=NOTIFY_RECONNECT_BASE_DELAY,
    reconnect_max_delay=NOTIFY_RECONNECT_MAX_DELAY,
  ):
    self.config = config
    self.wake_up = wake_up
    self.queues = tuple(queues or ("*",))
    self.reconnect_base_delay = reconnect_base_delay
    self.reconnect_max_delay = reconnect_max_delay
    self._connection = None
    self._watcher = None
    self._stop_event = threading.Event()
    # true once the current connection has delivered one, since LISTEN also succeeds through
    # proxies that never deliver any
    self.receives_notifications = False

  def start(self):
    if self._watcher is not None:
      return

    self._stop_event.clear()
    try:
      self._connection = self._open_connection()
    except Exception as error:
      self._close_connection()
      handle_thread_error(error, context="worker.notify", config=self.config)
    try:
      self._start_watcher()
    except Exception as error:
      self._watcher = None
      self._close_connection()
      handle_thread_error(error, context="worker.notify", config=self.config)
    return

  def stop(self, *, timeout=1):
    self._stop_event.set()
    self._close_connection()
    if self._watcher is not None:
      self._watcher.join(timeout=timeout)
      if not self._watcher.is_alive():
        self._watcher = None

  def _start_watcher(self):
    self._watcher = threading.Thread(target=self._watch, daemon=True, name="dj-queue-notify")
    self._watcher.start()

  def _watch(self):
    failures = 0
    while not self._stop_event.is_set():
      connection = self._connection
      if connection is None:
        if self._stop_event.wait(self._reconnect_delay(failures)):
          return
        if self._reconnect():
          failures = 0
        else:
          failures += 1
        continue

      try:
        notifications = connection.notifies(timeout=0.5, stop_after=1)
        for notification in notifications:
          self.receives_notifications = True
          if any_queue_matches_selectors(
            _queue_names_from_payload(notification.payload), self.queues
          ):
            self.wake_up()
      except Exception as error:
        if self._stop_event.is_set():
          return
        failures += 1
        self._close_connection()
        handle_thread_error(error, context="worker.notify", config=self.config)

  def _reconnect(self):
    try:
      self._connection = self._open_connection()
    except Exception as error:
      self._close_connection()
      handle_thread_error(error, context="worker.notify", config=self.config)
      return False

    log_event("notify.restored", backend_alias=self.config.backend_alias)
    return True

  def _reconnect_delay(self, failures):
    delay = self.reconnect_base_delay * (2 ** max(failures - 1, 0))
    return min(delay, self.reconnect_max_delay)

  def _open_connection(self):
    wrapper = connections[self.config.database_alias]
    connection = wrapper.Database.connect(**wrapper.get_connection_params())
    connection.autocommit = True
    postgres_sql.listen_channel(connection, READY_CHANNEL)
    return connection

  def _close_connection(self):
    self.receives_notifications = False
    connection = self._connection
    if connection is None:
      return
    self._connection = None
    try:
      connection.close()
    except Exception:
      return


def notify_ready_queues(queue_names, *, config):
  payload = json.dumps(list(dict.fromkeys(queue_names)), separators=(",", ":"))
  _notify(READY_CHANNEL, payload, config=config)


def build_wakeup_backend(*, queues, wake_up, config):
  if not config.listen_notify or not supports_listen_notify(config.database_alias):
    return NoopWakeupBackend()
  return NotifyWakeupBackend(queues=queues, wake_up=wake_up, config=config)


def _notify(channel, payload, *, config):
  try:
    postgres_sql.notify_channel(connections[config.database_alias], channel, payload)
  except Exception as error:
    handle_thread_error(error, context="producer.notify", config=config)
    return
  return


def _queue_names_from_payload(payload):
  if payload == READY_PAYLOAD:
    return None
  try:
    queue_names = json.loads(payload)
  except (TypeError, ValueError):
    return None
  if not isinstance(queue_names, list):
    return None
  return tuple(str(queue_name) for queue_name in queue_names)
