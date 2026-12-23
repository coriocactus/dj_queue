"""Routes the dj_queue models to the configured queue database."""

from django.core.exceptions import ImproperlyConfigured

from dj_queue.config import (
  configured_backend_aliases,
  database_alias_of_invalid_config,
  load_backend_config,
)


class DjQueueRouter:
  app_label = "dj_queue"

  def db_for_read(self, model, **hints):
    if model._meta.app_label == self.app_label:
      return self._single_database_alias()
    return None

  def db_for_write(self, model, **hints):
    if model._meta.app_label == self.app_label:
      return self._single_database_alias()
    return None

  def allow_relation(self, obj1, obj2, **hints):
    labels = {obj1._meta.app_label, obj2._meta.app_label}
    if self.app_label in labels:
      return labels == {self.app_label}
    return None

  def allow_migrate(self, db, app_label, **hints):
    if app_label == self.app_label:
      return db in self._database_aliases()
    return None

  def _single_database_alias(self):
    aliases = self._database_aliases()
    if len(aliases) == 1:
      return aliases.pop()
    return None

  def _database_aliases(self):
    try:
      aliases = configured_backend_aliases()
    except ImproperlyConfigured:
      # nothing names a queue database, which the system check reports
      return set()
    return {_database_alias(alias) for alias in aliases}


def _database_alias(backend_alias):
  try:
    return load_backend_config(backend_alias).database_alias
  except ImproperlyConfigured:
    # the system check reports the error, and it can only run while the router answers
    return database_alias_of_invalid_config(backend_alias)
