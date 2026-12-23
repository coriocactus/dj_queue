"""System checks for the dj_queue configuration."""

from django.core import checks
from django.core.exceptions import ImproperlyConfigured
from django.db import DEFAULT_DB_ALIAS, connections, router

from dj_queue.config import configured_backend_aliases, load_backend_config
from dj_queue.models import Job


def check_configuration(app_configs, **_kwargs):
  _configs, errors = _load_configs()
  return errors


def check_router(app_configs, **_kwargs):
  configs, _errors = _load_configs()
  aliases = {config.database_alias for config in configs}
  # with several queue databases every operation names its own, and nothing routes the models
  if len(aliases) != 1 or aliases == {DEFAULT_DB_ALIAS}:
    return []
  (alias,) = aliases
  if router.db_for_write(Job) == alias:
    return []
  return [
    checks.Warning(
      f"The queue uses database {alias!r}, but Django routes its models to another one.",
      hint="Add 'dj_queue.routers.DjQueueRouter' to DATABASE_ROUTERS.",
      id="dj_queue.W002",
    )
  ]


def check_connection_reuse(app_configs, **_kwargs):
  configs, _errors = _load_configs()
  warnings = []
  for alias in sorted({config.database_alias for config in configs}):
    connection = connections[alias]
    settings = connection.settings_dict
    if (
      connection.vendor == "sqlite"
      or settings["CONN_MAX_AGE"] != 0
      or settings["OPTIONS"].get("pool")
    ):
      continue
    warnings.append(
      checks.Warning(
        f"Workers open a new connection to queue database {alias!r} for every job.",
        hint=(
          "Set CONN_MAX_AGE, for example to 60, and CONN_HEALTH_CHECKS to True, "
          "or configure a connection pool."
        ),
        id="dj_queue.W001",
      )
    )
  return warnings


def _load_configs():
  try:
    aliases = configured_backend_aliases()
  except ImproperlyConfigured as error:
    return [], [checks.Error(str(error), id="dj_queue.E001")]

  configs = []
  errors = []
  for alias in aliases:
    try:
      config = load_backend_config(alias)
      if config.database_alias not in connections:
        raise ImproperlyConfigured(
          f"dj_queue database_alias {config.database_alias!r} is not in DATABASES"
        )
    except ImproperlyConfigured as error:
      errors.append(checks.Error(str(error), hint=f"See TASKS[{alias!r}].", id="dj_queue.E001"))
    else:
      configs.append(config)
  return configs, errors
