"""Renders Markdown reports from recorded benchmark results."""

import json
import os
import shlex
from collections import defaultdict
from datetime import UTC, datetime
from pathlib import Path
from statistics import median

from benchmarks.catalog import (
  SCENARIO_CONTEXT,
  scenario_supported_by_backend,
)

PROJECT_ROOT = Path(__file__).resolve().parent.parent


def render_markdown_report(input_path, output_path, *, run_command=None):
  rows = read_jsonl(input_path)
  if not rows:
    raise ValueError(f"no benchmark rows found in {input_path}")

  output = Path(output_path)
  output.parent.mkdir(parents=True, exist_ok=True)
  output.write_text(
    render_markdown(rows, input_path=input_path, output_path=output_path, run_command=run_command),
    encoding="utf-8",
  )
  return output


def render_four_horsemen_report(input_paths, output_path):
  rows_by_backend = {}
  for input_path in input_paths:
    rows = read_jsonl(input_path)
    if not rows:
      raise ValueError(f"no benchmark rows found in {input_path}")
    backend = rows[0]["metadata"]["backend"]
    rows_by_backend[backend] = rows

  output = Path(output_path)
  output.parent.mkdir(parents=True, exist_ok=True)
  output.write_text(render_four_horsemen_markdown(rows_by_backend), encoding="utf-8")
  return output


def read_jsonl(input_path):
  path = Path(input_path)
  with path.open(encoding="utf-8") as handle:
    return [json.loads(line) for line in handle if line.strip()]


def render_four_horsemen_markdown(rows_by_backend):
  backends = tuple(rows_by_backend)
  if not backends:
    raise ValueError("no benchmark rows found")

  metadata_by_backend = {
    backend: rows[0]["metadata"] for backend, rows in rows_by_backend.items() if rows
  }
  scenario_names = tuple(
    scenario
    for scenario in SCENARIO_CONTEXT
    if any(
      scenario_supported_by_backend(backend, scenario)
      and any(row["scenario"] == scenario and row["size"] == 10000 for row in rows)
      for backend, rows in rows_by_backend.items()
    )
  )

  lines = [
    "# dj_queue Four Horsemen Benchmark Report",
    "",
    "> Median key metric on the 10k workload across PostgreSQL, MariaDB, MySQL, and SQLite.",
    "",
    f"Generated: {datetime.now(UTC).isoformat()}",
    "",
    "## Metadata",
    "",
  ]
  lines.extend(render_four_horsemen_metadata_table(backends, metadata_by_backend))
  lines.extend(["", "## Scenario keys", ""])
  lines.extend(render_four_horsemen_scenario_keys(scenario_names))
  lines.extend(
    [
      "",
      "## 10k median key metric comparison",
      "",
      "| scenario | key metric | " + " | ".join(backends) + " |",
      "|" + "---|" * (2 + len(backends)),
    ]
  )

  for scenario in scenario_names:
    context = SCENARIO_CONTEXT[scenario]
    key_metric = context["key_metric"]
    values = [
      four_horsemen_metric_cell(rows_by_backend[backend], scenario, key_metric, backend=backend)
      for backend in backends
    ]
    lines.append(f"| `{scenario}` | `{key_metric}` | " + " | ".join(values) + " |")
  return "\n".join(lines)


def four_horsemen_metric_cell(rows, scenario, key_metric, *, backend):
  if not scenario_supported_by_backend(backend, scenario):
    return "not supported"

  values = [
    row["metrics"][key_metric]
    for row in rows
    if row["scenario"] == scenario and row["size"] == 10000 and key_metric in row["metrics"]
  ]
  if not values:
    return ""
  return format_value(median(values))


def render_four_horsemen_metadata_table(backends, metadata_by_backend):
  lines = [
    "| metadata | " + " | ".join(backends) + " |",
    "|" + "---|" * (1 + len(backends)),
  ]
  rows = [
    ("database", lambda metadata: metadata["database"]["vendor"]),
    ("database name", lambda metadata: display_path(metadata["database"]["name"])),
    ("database version", lambda metadata: metadata["database"]["version"]),
    ("Python", lambda metadata: metadata.get("python", "")),
    ("Django", lambda metadata: metadata.get("django", "")),
    ("dj_queue", lambda metadata: metadata.get("dj_queue", "")),
    ("platform", lambda metadata: metadata.get("platform", "")),
    ("machine", lambda metadata: metadata.get("machine", "")),
    ("revision", lambda metadata: metadata.get("git_revision", "")),
    (
      "workers",
      lambda metadata: metadata.get("benchmark", {}).get("worker_count", ""),
    ),
    (
      "worker threads",
      lambda metadata: metadata.get("benchmark", {}).get("worker_threads", ""),
    ),
    (
      "preserve finished jobs",
      lambda metadata: metadata.get("benchmark", {}).get("preserve_finished_jobs", ""),
    ),
    (
      "CONN_MAX_AGE",
      lambda metadata: metadata.get("benchmark", {}).get("conn_max_age", 0),
    ),
  ]
  for label, value in rows:
    values = [format_metadata_value(value(metadata_by_backend[backend])) for backend in backends]
    lines.append(f"| {label} | " + " | ".join(values) + " |")
  return lines


def render_four_horsemen_scenario_keys(scenario_names):
  lines = [
    "| scenario | key metric | meaning | healthy local baseline |",
    "|---|---|---|---|",
  ]
  for scenario in scenario_names:
    context = SCENARIO_CONTEXT[scenario]
    lines.append(
      f"| `{scenario}` | `{context['key_metric']}` | "
      f"{context['key_metric_note']} | {context['healthy_local_baseline']} |"
    )
  return lines


def format_metadata_value(value):
  if value is None:
    value = ""
  return f"`{value}`"


def render_markdown(rows, *, input_path=None, output_path=None, run_command=None):
  metadata = rows[0]["metadata"]
  rows = reportable_rows(rows, backend=metadata["backend"])
  if not rows:
    raise ValueError(f"no reportable benchmark rows found for backend {metadata['backend']!r}")

  database = metadata["database"]
  benchmark = metadata.get("benchmark")
  backend_label = {"postgres": "PostgreSQL"}.get(metadata["backend"], metadata["backend"])
  lines = [
    f"# dj_queue {backend_label} Benchmark Report",
    "",
    "> Local development benchmark. Treat these numbers as reproducibility evidence, not a portable capacity guarantee.",
    "",
    f"Generated: {datetime.now(UTC).isoformat()}",
    "",
    "## Environment",
    "",
    f"- backend: `{metadata['backend']}`",
    f"- database: `{database['vendor']}` `{display_path(database['name'])}`",
    f"- database version: `{database['version']}`",
    f"- Python: `{metadata['python']}`",
    f"- Django: `{metadata['django']}`",
    f"- psycopg implementation: `{metadata.get('psycopg_implementation')}`",
    f"- dj_queue: `{metadata['dj_queue']}`",
    f"- platform: `{metadata['platform']}`",
    f"- machine: `{metadata['machine']}`",
    f"- revision: `{metadata['git_revision']}`",
  ]
  if benchmark:
    lines.extend(
      [
        f"- benchmark worker count: `{benchmark['worker_count']}`",
        f"- benchmark worker threads: `{benchmark['worker_threads']}`",
        f"- preserve finished jobs: `{benchmark['preserve_finished_jobs']}`",
        f"- database CONN_MAX_AGE: `{benchmark.get('conn_max_age', 0)}`",
      ]
    )
  network_delay_ms = metadata.get("run", {}).get("network_delay_ms")
  if network_delay_ms:
    lines.append(f"- added network round trip: `{network_delay_ms:g} ms`")
  lines.extend(["", "## Results", ""])

  grouped = defaultdict(list)
  for row in rows:
    grouped[row["scenario"]].append(row)

  for scenario, scenario_rows in grouped.items():
    lines.extend(render_scenario_table(scenario, scenario_rows))

  lines.extend(
    render_reproduce_commands(
      rows, input_path=input_path, output_path=output_path, run_command=run_command
    )
  )
  return "\n".join(lines)


def reportable_rows(rows, *, backend):
  return [row for row in rows if scenario_supported_by_backend(backend, row["scenario"])]


def render_reproduce_commands(rows, *, input_path=None, output_path=None, run_command=None):
  metadata = rows[0]["metadata"]
  backend = metadata["backend"]
  commands = []
  service_command = docker_compose_command(backend)
  if service_command:
    commands.append(service_command)

  command = run_command or command_from_metadata(metadata)
  if command:
    commands.append(command)
  else:
    commands.append("# rerun the benchmark command that produced this JSONL file")

  if input_path and output_path:
    commands.append(report_command(input_path, output_path, run_command=run_command))

  return ["## Reproduce", "", "```bash", *commands, "```", ""]


def docker_compose_command(backend):
  if backend in {"postgres", "mysql", "mariadb"}:
    return f"docker compose up {backend} -d"
  return None


def command_from_metadata(metadata):
  run = metadata.get("run")
  if not run:
    return None

  parts = ["bin/benchmark.py", run["command"]]
  if run["command"] == "scenario":
    parts.append(run["scenario"])
  parts.extend(
    [
      "--backend",
      metadata["backend"],
      "--sizes",
      ",".join(str(size) for size in run["sizes"]),
      "--warmups",
      str(run["warmups"]),
      "--runs",
      str(run["runs"]),
      "--output",
      display_path(run["output"]),
    ]
  )
  if run.get("worker_count") is not None:
    parts.extend(["--worker-count", run["worker_count"]])
  if run.get("worker_threads") is not None:
    parts.extend(["--worker-threads", run["worker_threads"]])
  if run.get("preserve_finished_jobs") is False:
    parts.append("--no-preserve-finished-jobs")
  elif run.get("preserve_finished_jobs") is True:
    parts.append("--preserve-finished-jobs")
  if run.get("conn_max_age") is not None:
    parts.extend(["--conn-max-age", run["conn_max_age"]])
  if run.get("network_delay_ms"):
    parts.extend(["--network-delay-ms", f"{run['network_delay_ms']:g}"])
  if not run.get("create_db", True):
    parts.append("--no-create-db")
  if not run.get("migrate", True):
    parts.append("--no-migrate")
  if not run.get("reset_db", True):
    parts.append("--no-reset-db")
  return shell_join(parts)


def report_command(input_path, output_path, *, run_command=None):
  parts = [
    "bin/benchmark.py",
    "report",
    display_path(input_path),
    "--output",
    display_path(output_path),
  ]
  if run_command:
    parts.extend(["--run-command", run_command])
  return shell_join(parts)


def display_path(path):
  path = Path(path)
  if not path.is_absolute():
    return path.as_posix()

  return os.path.relpath(path, PROJECT_ROOT)


def shell_join(parts):
  return " ".join(shlex.quote(str(part)) for part in parts)


def render_scenario_table(scenario, rows):
  metric_names = sorted({metric for row in rows for metric in row["metrics"]})
  preferred = [
    "duration_seconds",
    "jobs_per_second",
    "rows_per_second",
    "query_count",
    "query_count_sample",
    "latency_p95_ms",
    "enqueue_jobs_per_second",
    "enqueue_query_count",
    "drain_jobs_per_second",
    "drain_query_count",
    "claim_duration_seconds",
    "claim_query_count",
    "execute_duration_seconds",
    "execute_query_count",
    "finished_count",
    "ready_count",
    "promoted_count",
    "fired_count",
    "dead_tuples_before",
    "dead_tuples_during",
    "dead_tuples_after_release",
    "relation_bytes_before",
    "relation_bytes_during",
    "relation_bytes_after_release",
  ]
  columns = [metric for metric in preferred if metric in metric_names]
  columns.extend(metric for metric in metric_names if metric not in columns)

  context = SCENARIO_CONTEXT.get(scenario, {})
  description = context.get("description")
  heading = f"### `{scenario}`"
  if description:
    heading = f"{heading}: {description}"
  lines = [heading, ""]
  if context:
    lines.extend(
      [
        f"- key metric: **`{context['key_metric']}`** - {context['key_metric_note']}",
        f"- healthy local baseline: {context['healthy_local_baseline']}",
        f"- use case: {context['use_case']}",
        f"- mechanics: {context['mechanics']}",
        "",
      ]
    )
  key_metric = context.get("key_metric")
  header = ["size", "run", *columns]
  lines.append("| " + " | ".join(format_header(column, key_metric) for column in header) + " |")
  lines.append("|" + "---|" * len(header))
  for row in rows:
    values = [row["size"], row["run_index"]]
    values.extend(
      format_cell(column, row["metrics"].get(column), key_metric) for column in columns
    )
    lines.append("| " + " | ".join(str(value) for value in values) + " |")
  lines.append("")
  return lines


def format_header(column, key_metric):
  if column == key_metric:
    return f"**{column}**"
  return column


def format_cell(column, value, key_metric):
  formatted = format_value(value)
  if column == key_metric and formatted != "":
    return f"**{formatted}**"
  return formatted


def format_value(value):
  if isinstance(value, float):
    return f"{value:.3f}"
  if value is None:
    return ""
  return value
