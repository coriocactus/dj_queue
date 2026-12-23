"""Database helpers shared by operations and the runtime."""

import os
import threading
import time
from collections.abc import Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from typing import Literal

from django.core.exceptions import ImproperlyConfigured
from django.db import DEFAULT_DB_ALIAS, connections, transaction
from django.db.utils import OperationalError

from dj_queue.config import load_backend_config

RUNNER_CONNECTION_MAX_AGE = 60
TRANSIENT_DATABASE_RETRY_ATTEMPTS = 3
TRANSIENT_DATABASE_RETRY_SLEEP_BASE = 0.01
TRANSIENT_DATABASE_ERROR_SQLSTATES = {
  "40001",  # serialization failure
  "40P01",  # deadlock detected
  "55P03",  # lock not available
}
TRANSIENT_DATABASE_ERROR_ERRNOS = {
  1205,  # mysql lock wait timeout
  1213,  # mysql deadlock
}
TRANSIENT_DATABASE_SQLITE_CODES = {
  5,  # SQLITE_BUSY
  6,  # SQLITE_LOCKED
  261,  # SQLITE_BUSY_RECOVERY
  262,  # SQLITE_LOCKED_SHAREDCACHE
  517,  # SQLITE_BUSY_SNAPSHOT
}
TRANSIENT_DATABASE_ERROR_MESSAGES = (
  "deadlock",
  "lock wait timeout",
  "try restarting transaction",
  "could not serialize access",
  "database is locked",
)


@dataclass(frozen=True, slots=True)
class DatabaseCapabilities:
  backend_family: Literal["postgresql", "mysql", "mariadb", "sqlite"]
  supports_skip_locked: bool
  supports_listen_notify: bool
  uses_serialized_writes: bool


def get_database_alias(backend_alias: str = "default") -> str:
  return load_backend_config(backend_alias).database_alias


def locked_queryset(qs, use_skip_locked: bool = True):
  alias = getattr(qs, "db", DEFAULT_DB_ALIAS)
  connection = connections[alias]
  select_for_update_kwargs = {}
  if use_skip_locked and supports_skip_locked(alias):
    select_for_update_kwargs["skip_locked"] = True
  if getattr(connection.features, "has_select_for_update_of", False):
    select_for_update_kwargs["of"] = ("self",)
  return qs.select_for_update(**select_for_update_kwargs)


_CAPABILITIES_CACHE: dict[str, DatabaseCapabilities] = {}


def database_capabilities(alias: str) -> DatabaseCapabilities:
  cached = _CAPABILITIES_CACHE.get(alias)
  if cached is not None:
    return cached

  connection = connections[alias]
  backend_family = _backend_family(connection)
  supports_skip_locked_flag = bool(connection.features.has_select_for_update_skip_locked)

  capabilities = DatabaseCapabilities(
    backend_family=backend_family,
    supports_skip_locked=supports_skip_locked_flag,
    supports_listen_notify=backend_family == "postgresql",
    uses_serialized_writes=backend_family == "sqlite",
  )
  _CAPABILITIES_CACHE[alias] = capabilities
  return capabilities


def supports_skip_locked(alias: str) -> bool:
  return database_capabilities(alias).supports_skip_locked


def supports_listen_notify(alias: str) -> bool:
  return database_capabilities(alias).supports_listen_notify


def psycopg_implementation(alias: str) -> str | None:
  if database_capabilities(alias).backend_family != "postgresql":
    return None

  # psycopg_any fails to import when no PostgreSQL driver is installed
  from django.db.backends.postgresql.psycopg_any import is_psycopg3

  if not is_psycopg3:
    return None

  import psycopg

  return psycopg.pq.__impl__


def get_queue_connection(backend_alias: str = "default"):
  return connections[get_database_alias(backend_alias)]


@contextmanager
def queue_cursor(backend_alias: str = "default") -> Iterator:
  with get_queue_connection(backend_alias).cursor() as cursor:
    yield cursor


def close_connections_before_fork():
  """Close every connection and pool, because a forked child would share their sockets."""
  connections.close_all()
  for connection in connections.all(initialized_only=True):
    # closing a pooled connection only returns it to its pool, which stays open
    if connection.vendor == "postgresql":
      connection.close_pool()


def keep_connection_open(alias):
  """Let this thread reuse its connection where Django would close it after every use.

  Only for threads that run no tasks, whose session state would otherwise outlive a job. Returns
  the replaced settings, or None when the configured ones stay.
  """
  connection = connections[alias]
  settings = connection.settings_dict
  if (
    settings["CONN_MAX_AGE"] != 0
    or settings["OPTIONS"].get("pool")
    or database_capabilities(alias).uses_serialized_writes
  ):
    return None

  # connection wrappers belong to one thread, so the copy leaves every other thread as configured
  connection.settings_dict = {
    **settings,
    "CONN_MAX_AGE": RUNNER_CONNECTION_MAX_AGE,
    "CONN_HEALTH_CHECKS": True,
  }
  return settings


@contextmanager
def connection_kept_open(alias):
  """Keep this thread's connection open for the length of a loop."""
  replaced = keep_connection_open(alias)
  try:
    yield
  finally:
    if replaced is not None:
      connections[alias].settings_dict = replaced
      connections[alias].close()


def owns_transaction(using=DEFAULT_DB_ALIAS):
  """Whether an atomic block opened now is a complete transaction, not part of a caller's."""
  connection = connections[using]
  return not connection.in_atomic_block and connection.get_autocommit()


_sqlite_write_lock = threading.RLock()


def _renew_sqlite_write_lock():
  global _sqlite_write_lock
  _sqlite_write_lock = threading.RLock()


# another thread can hold the lock during a fork, and nothing would release it in the child
if hasattr(os, "register_at_fork"):
  os.register_at_fork(after_in_child=_renew_sqlite_write_lock)


class _WriteTurn(threading.local):
  depth = 0

  def __init__(self):
    self.callbacks = []


_write_turn = _WriteTurn()


@contextmanager
def _callbacks_deferred():
  """Hold back commit callbacks, whose errors and waits belong to nobody's transaction."""
  _write_turn.depth += 1
  try:
    yield
  finally:
    _write_turn.depth -= 1
    if _write_turn.depth == 0:
      callbacks, _write_turn.callbacks = _write_turn.callbacks, []
      for callback in callbacks:
        callback()


@contextmanager
def serialized_write(alias):
  """Let writers of one process take turns where the database takes one writer at a time.

  SQLite refuses a transaction that turns from reading to writing while another one writes,
  without waiting for it.
  """
  if not database_capabilities(alias).uses_serialized_writes:
    yield
    return
  # a callback can wait for another thread that needs the next turn
  with _callbacks_deferred(), _sqlite_write_lock:
    yield


def run_on_commit(callback, *, using):
  """Run a callback once the current transaction commits, or now when that cannot be known."""

  def committed():
    if _write_turn.depth:
      _write_turn.callbacks.append(callback)
    else:
      callback()

  connection = connections[using]
  if connection.in_atomic_block or connection.get_autocommit():
    transaction.on_commit(committed, using=using)
  else:
    # django refuses commit callbacks when the caller manages the transaction by hand
    callback()


def retry_transient_database_errors(operation, *, using=DEFAULT_DB_ALIAS):
  """Retry complete transactions, never work inside a caller-owned one."""
  if not owns_transaction(using):
    return operation()
  # a failing callback must not repeat the transaction that has committed before it
  with _callbacks_deferred():
    for attempt in range(TRANSIENT_DATABASE_RETRY_ATTEMPTS):
      try:
        with serialized_write(using):
          return operation()
      except OperationalError as error:
        if attempt == TRANSIENT_DATABASE_RETRY_ATTEMPTS - 1 or not is_transient_database_error(
          error
        ):
          raise
        time.sleep(TRANSIENT_DATABASE_RETRY_SLEEP_BASE * (attempt + 1))


def is_transient_database_error(error):
  for candidate in _exception_chain(error):
    if _transient_sqlstate(candidate) or _transient_errno(candidate):
      return True
  message = str(error).lower()
  return any(marker in message for marker in TRANSIENT_DATABASE_ERROR_MESSAGES)


def _exception_chain(error):
  seen = set()
  while error is not None and id(error) not in seen:
    seen.add(id(error))
    yield error
    error = error.__cause__ or error.__context__


def _transient_sqlstate(error):
  for name in ("pgcode", "sqlstate"):
    value = getattr(error, name, None)
    if value in TRANSIENT_DATABASE_ERROR_SQLSTATES:
      return True
  return False


def _transient_errno(error):
  sqlite_code = getattr(error, "sqlite_errorcode", None)
  if sqlite_code in TRANSIENT_DATABASE_SQLITE_CODES:
    return True
  errno = getattr(error, "errno", None)
  if errno in TRANSIENT_DATABASE_ERROR_ERRNOS:
    return True
  return bool(error.args and error.args[0] in TRANSIENT_DATABASE_ERROR_ERRNOS)


def _backend_family(connection) -> Literal["postgresql", "mysql", "mariadb", "sqlite"]:
  if connection.vendor == "postgresql":
    return "postgresql"
  if connection.vendor == "sqlite":
    return "sqlite"
  if connection.vendor == "mysql" and getattr(connection, "mysql_is_mariadb", False):
    return "mariadb"
  if connection.vendor == "mysql":
    return "mysql"
  raise ImproperlyConfigured(
    f"dj_queue unsupported database vendor {connection.vendor!r}; "
    "supported vendors are 'postgresql', 'mysql', and 'sqlite'"
  )
