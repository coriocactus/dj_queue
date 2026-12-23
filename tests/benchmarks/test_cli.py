"""Tests for the benchmark command line."""

import importlib.util
import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[2]
SPEC = importlib.util.spec_from_file_location(
  "benchmark_cli", PROJECT_ROOT / "bin" / "benchmark.py"
)
benchmark_cli = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(benchmark_cli)


def test_all_backends_runs_benchmarks_and_reports_with_default_outputs(monkeypatch):
  commands = []
  reports = []
  four_horsemen_reports = []
  outputs = {
    backend: Path(f"benchmark-results/{backend}-timestamp.jsonl")
    for backend in ("postgres", "mariadb", "mysql", "sqlite")
  }

  def fake_run(command, *, check):
    commands.append(command)
    assert check is True

  monkeypatch.setattr(benchmark_cli, "default_output_path", lambda backend: outputs[backend])
  monkeypatch.setattr(benchmark_cli.subprocess, "run", fake_run)
  monkeypatch.setattr(
    benchmark_cli,
    "render_markdown_report",
    lambda input_path, output_path: reports.append((input_path, output_path)),
  )
  monkeypatch.setattr(
    benchmark_cli,
    "render_four_horsemen_report",
    lambda input_paths, output_path: four_horsemen_reports.append((input_paths, output_path)),
  )

  args = benchmark_cli.parse_args(["all-backends"])

  assert benchmark_cli.run_all_backend_benchmarks(args) == 0
  assert [command[:2] for command in commands] == [
    [sys.executable, str(benchmark_cli.SCRIPT_PATH)],
    [sys.executable, str(benchmark_cli.SCRIPT_PATH)],
    [sys.executable, str(benchmark_cli.SCRIPT_PATH)],
    [sys.executable, str(benchmark_cli.SCRIPT_PATH)],
  ]
  assert [command[2:] for command in commands] == [
    [
      "all",
      "--backend",
      "postgres",
      "--sizes",
      "1000,10000",
      "--warmups",
      "1",
      "--runs",
      "3",
      "--output",
      "benchmark-results/postgres-timestamp.jsonl",
      "--conn-max-age",
      "60",
    ],
    [
      "all",
      "--backend",
      "mariadb",
      "--sizes",
      "1000,10000",
      "--warmups",
      "1",
      "--runs",
      "3",
      "--output",
      "benchmark-results/mariadb-timestamp.jsonl",
      "--conn-max-age",
      "60",
    ],
    [
      "all",
      "--backend",
      "mysql",
      "--sizes",
      "1000,10000",
      "--warmups",
      "1",
      "--runs",
      "3",
      "--output",
      "benchmark-results/mysql-timestamp.jsonl",
      "--conn-max-age",
      "60",
    ],
    [
      "all",
      "--backend",
      "sqlite",
      "--sizes",
      "1000,10000",
      "--warmups",
      "1",
      "--runs",
      "3",
      "--output",
      "benchmark-results/sqlite-timestamp.jsonl",
    ],
  ]
  assert reports == [
    (outputs["postgres"], Path("docs/benchmarks/postgres.md")),
    (outputs["mariadb"], Path("docs/benchmarks/mariadb.md")),
    (outputs["mysql"], Path("docs/benchmarks/mysql.md")),
    (outputs["sqlite"], Path("docs/benchmarks/sqlite.md")),
  ]
  assert four_horsemen_reports == [
    (
      [outputs["postgres"], outputs["mariadb"], outputs["mysql"], outputs["sqlite"]],
      Path("docs/benchmarks/4-horsemen.md"),
    )
  ]


@pytest.mark.parametrize(
  ("environ", "expected"),
  (({}, "binary"), ({"PSYCOPG_IMPL": "python"}, "python")),
)
def test_configure_environment_defaults_psycopg_to_binary(monkeypatch, environ, expected):
  monkeypatch.setattr(benchmark_cli.os, "environ", environ)

  benchmark_cli.configure_environment(benchmark_cli.parse_args(["quick"]))

  assert environ["PSYCOPG_IMPL"] == expected


def test_sqlite_all_and_quick_skip_locking_scenarios():
  names = (
    "single-enqueue",
    "bulk-enqueue",
    "held-xmin-worker-drain",
    "concurrency-contention",
    "runtime-hot-key-contention",
    "ordered-selector-claim",
  )

  all_args = benchmark_cli.parse_args(["all", "--backend", "sqlite"])
  quick_args = benchmark_cli.parse_args(["quick", "--backend", "sqlite"])

  assert benchmark_cli.selected_scenarios(all_args, all_names=names, quick_names=names) == (
    "single-enqueue",
    "bulk-enqueue",
  )
  assert benchmark_cli.selected_scenarios(quick_args, all_names=names, quick_names=names) == (
    "single-enqueue",
    "bulk-enqueue",
  )


def test_postgres_all_includes_held_xmin_scenario():
  names = (
    "single-enqueue",
    "bulk-enqueue",
    "held-xmin-worker-drain",
    "worker-drain",
  )
  args = benchmark_cli.parse_args(["all", "--backend", "postgres"])

  assert benchmark_cli.selected_scenarios(args, all_names=names, quick_names=names) == names


def test_sqlite_rejects_unsupported_scenario():
  args = benchmark_cli.parse_args(["scenario", "concurrency-contention", "--backend", "sqlite"])

  with pytest.raises(ValueError, match="not supported for backend 'sqlite'"):
    benchmark_cli.selected_scenarios(
      args,
      all_names=("single-enqueue", "concurrency-contention"),
      quick_names=("single-enqueue", "concurrency-contention"),
    )


def test_mysql_rejects_held_xmin_scenario():
  args = benchmark_cli.parse_args(["scenario", "held-xmin-worker-drain", "--backend", "mysql"])

  with pytest.raises(ValueError, match="not supported for backend 'mysql'"):
    benchmark_cli.selected_scenarios(
      args,
      all_names=("single-enqueue", "held-xmin-worker-drain"),
      quick_names=("single-enqueue",),
    )


@pytest.mark.skipif(os.environ.get("DB_BACKEND", "sqlite") != "sqlite", reason="needs SQLite only")
def test_command_measures_an_unconfigured_runtime(tmp_path):
  output = tmp_path / "results.jsonl"
  command = [sys.executable, "bin/benchmark.py", "scenario", "default-worker-drain"]
  options = ["--backend", "sqlite", "--sizes", "20", "--output", str(output)]
  database = ["--database-name", str(tmp_path / "benchmark.sqlite3")]
  env = {name: value for name, value in os.environ.items() if name != "DJANGO_SETTINGS_MODULE"}

  subprocess.run([*command, *options, *database], cwd=PROJECT_ROOT, env=env, check=True)

  result = json.loads(output.read_text())
  assert result["metrics"]["finished_count"] == 20
