"""Starts the queue runtime."""

import math
import sys
import time

from django.core.exceptions import ImproperlyConfigured
from django.core.management.base import BaseCommand, CommandError
from django.db import connections
from django.db.migrations.executor import MigrationExecutor

from dj_queue.config import load_backend_config
from dj_queue.runtime.base import DJ_QUEUE_VERSION
from dj_queue.runtime.development import DevelopmentRuntime
from dj_queue.runtime.supervisor import AsyncSupervisor, ForkSupervisor

MIGRATION_WAIT_TIMEOUT = 60
MIGRATION_WAIT_INTERVAL = 0.5


def build_supervisor(config):
  supervisor_class = AsyncSupervisor if config.mode == "async" else ForkSupervisor
  return supervisor_class(config)


def startup_line(config):
  processes = sum(worker.processes for worker in config.workers)
  topology = ", ".join(
    f"{count} {kind}" if count == 1 else f"{count} {kind}s"
    for count, kind in (
      (processes, "worker"),
      (len(config.dispatchers), "dispatcher"),
      (int(config.scheduler is not None), "scheduler"),
    )
    if count
  )
  vendor = connections[config.database_alias].display_name
  return (
    f"dj_queue {DJ_QUEUE_VERSION} | backend {config.backend_alias} | "
    f"database {config.database_alias} ({vendor}) | {config.mode} | {topology}"
  )


def wait_for_dj_queue_migrations(
  database_alias,
  *,
  timeout=MIGRATION_WAIT_TIMEOUT,
  interval=MIGRATION_WAIT_INTERVAL,
  stdout=None,
):
  if not math.isfinite(timeout) or timeout < 0:
    raise CommandError("dj_queue migration wait timeout must be non-negative")

  deadline = time.monotonic() + timeout
  announced = False
  while True:
    pending = pending_dj_queue_migrations(database_alias)
    if not pending:
      return

    migration_names = ", ".join(
      f"{migration.app_label}.{migration.name}" for migration, _backwards in pending
    )
    if stdout is not None and not announced:
      stdout.write(
        f"waiting for dj_queue migrations on database {database_alias!r}: {migration_names}"
      )
      announced = True

    if time.monotonic() >= deadline:
      raise CommandError(
        f"dj_queue migrations are pending on database {database_alias!r}: {migration_names}; "
        f"run manage.py migrate dj_queue --database {database_alias} before starting dj_queue"
      )
    time.sleep(min(interval, max(deadline - time.monotonic(), 0)))


def pending_dj_queue_migrations(database_alias):
  executor = MigrationExecutor(connections[database_alias])
  targets = [node for node in executor.loader.graph.leaf_nodes() if node[0] == "dj_queue"]
  return [
    (migration, backwards)
    for migration, backwards in executor.migration_plan(targets)
    if migration.app_label == "dj_queue"
  ]


class Command(BaseCommand):
  help = "Start the dj_queue supervisor"

  def add_arguments(self, parser):
    parser.add_argument(
      "--backend",
      default="default",
      help="TASKS backend alias (default: default)",
    )
    parser.add_argument("--config", help="TOML configuration overlay path")
    parser.add_argument(
      "--mode",
      choices=("fork", "async"),
      help="standalone supervisor mode",
    )
    parser.add_argument(
      "--only-work",
      action="store_true",
      help="start workers without dispatchers or scheduler",
    )
    parser.add_argument(
      "--only-dispatch",
      action="store_true",
      help="start dispatchers without workers or scheduler",
    )
    parser.add_argument(
      "--skip-recurring",
      action="store_true",
      default=None,
      help="start without the scheduler",
    )
    parser.add_argument(
      "--dev",
      action="store_true",
      help="run everything in one process and restart it when code changes",
    )
    parser.add_argument(
      "--migration-wait-timeout",
      type=float,
      default=MIGRATION_WAIT_TIMEOUT,
      help="seconds to wait for pending queue migrations (default: 60)",
    )

  def handle(self, *args, **options):
    cli_overrides = {
      "config": options["config"],
      "mode": options["mode"],
      "only_work": options["only_work"],
      "only_dispatch": options["only_dispatch"],
    }
    if options["skip_recurring"] is not None:
      cli_overrides["skip_recurring"] = options["skip_recurring"]
    if options["dev"]:
      if options["mode"] == "fork":
        raise CommandError("--dev runs in one process and cannot be combined with --mode fork")
      cli_overrides["mode"] = "async"
      DevelopmentRuntime(lambda: self._prepare(options, cli_overrides)).run()
      return
    supervisor = build_supervisor(self._prepare(options, cli_overrides))
    stopped_on_request = supervisor.run()
    if isinstance(supervisor, AsyncSupervisor):
      supervisor.wait_for_coroutines()
    if not stopped_on_request:
      sys.exit(1)

  def _prepare(self, options, cli_overrides):
    try:
      config = load_backend_config(
        options["backend"],
        cli_overrides=cli_overrides,
      )
      wait_for_dj_queue_migrations(
        config.database_alias,
        timeout=options["migration_wait_timeout"],
        stdout=self.stdout,
      )
    except ImproperlyConfigured as exc:
      raise CommandError(str(exc)) from exc
    if options["verbosity"] > 0:
      self.stdout.write(startup_line(config))
      self.stdout.flush()
    return config
