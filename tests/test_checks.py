"""Tests for the system checks."""

import pytest
from django.core.checks import Tags
from django.core.checks.registry import registry
from django.core.management import call_command
from django.core.management.base import SystemCheckError
from django.db import connection

from dj_queue.checks import check_configuration, check_connection_reuse, check_router
from dj_queue.models import Job
from dj_queue.routers import DjQueueRouter
from tests.settings import DB_BACKEND

pytestmark = pytest.mark.filterwarnings("ignore:Overriding setting DATABASES:UserWarning")


def tasks(**options):
  return {"default": {"BACKEND": "dj_queue.backend.DjQueueBackend", "OPTIONS": options}}


@pytest.fixture
def dedicated_database(settings, queue_test_settings):
  databases = {**settings.DATABASES, "queue": settings.DATABASES["default"]}
  queue_test_settings(databases=databases, tasks=tasks(database_alias="queue"))
  return settings


def ids(messages):
  return [message.id for message in messages]


def test_valid_configuration_has_no_messages():
  assert check_configuration(None) == []
  assert check_router(None) == []


@pytest.mark.django_db
def test_check_command_reports_an_invalid_option_without_a_traceback(settings):
  settings.TASKS = tasks(workers=[{"thread": 3}])

  with pytest.raises(SystemCheckError) as error:
    call_command("check")

  assert "(dj_queue.E001) dj_queue workers[0] contains unknown options: 'thread'" in str(
    error.value
  )
  assert "TASKS['default']" in str(error.value)


def test_router_still_answers_with_the_configured_database(settings):
  settings.TASKS = tasks(database_alias="queue", workers=[{"thread": 3}])

  assert DjQueueRouter().db_for_write(Job) == "queue"
  assert DjQueueRouter().allow_migrate("queue", "dj_queue") is True
  assert DjQueueRouter().allow_migrate("default", "dj_queue") is False


def test_checks_run_without_naming_a_database():
  # django runs a check with the database tag only for the databases that the command names
  assert check_router in registry.get_checks()
  assert check_connection_reuse in registry.get_checks(include_deployment_checks=True)
  for check in (check_configuration, check_router, check_connection_reuse):
    assert Tags.database not in check.tags


@pytest.mark.parametrize("malformed", [{"default": "oops"}, ["oops"]])
def test_malformed_backend_is_reported(settings, malformed):
  settings.TASKS = malformed

  assert DjQueueRouter().allow_migrate("default", "dj_queue") is False
  assert ids(check_configuration(None)) == ["dj_queue.E001"]
  assert check_router(None) == check_connection_reuse(None) == []


def test_unknown_database_is_reported(settings):
  settings.TASKS = tasks(database_alias="missing")

  (error,) = check_configuration(None)

  assert error.id == "dj_queue.E001"
  assert "'missing'" in error.msg
  assert check_connection_reuse(None) == []


@pytest.mark.parametrize("mistake", ["", "unknown = 1"])
def test_router_reads_the_database_from_the_toml_overlay(settings, monkeypatch, tmp_path, mistake):
  overlay = tmp_path / "queue.toml"
  overlay.write_text(f'database_alias = "queue"\n{mistake}')
  monkeypatch.setenv("DJ_QUEUE_CONFIG", str(overlay))
  settings.TASKS = tasks(workers=[{"thread": 3}])

  assert DjQueueRouter().db_for_write(Job) == "queue"


@pytest.mark.parametrize(
  ("routers", "expected"),
  [([], ["dj_queue.W002"]), (["dj_queue.routers.DjQueueRouter"], [])],
)
def test_dedicated_database_needs_a_router(dedicated_database, routers, expected):
  dedicated_database.DATABASE_ROUTERS = routers

  assert ids(check_router(None)) == expected


@pytest.mark.parametrize(
  ("name", "value", "warns"),
  [
    ("CONN_MAX_AGE", 0, True),
    ("CONN_MAX_AGE", 60, False),
    ("CONN_MAX_AGE", None, False),
    ("OPTIONS", {"pool": True}, False),
  ],
)
def test_reconnecting_for_every_job_is_reported(monkeypatch, name, value, warns):
  monkeypatch.setitem(connection.settings_dict, name, value)
  expected = ["dj_queue.W001"] if warns and DB_BACKEND != "sqlite" else []

  assert ids(check_connection_reuse(None)) == expected
