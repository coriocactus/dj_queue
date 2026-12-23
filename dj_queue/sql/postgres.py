"""SQL statements that need PostgreSQL features."""

from datetime import timedelta
from functools import cache

from django.db import connections
from django.db.models import NOT_PROVIDED

from dj_queue.exceptions import EnqueueError
from dj_queue.models import (
  BlockedExecution,
  ClaimedExecution,
  Job,
  Pause,
  ReadyExecution,
  Semaphore,
)
from dj_queue.sql.state import state_absence_checks_sql, state_models_except


def semaphore_acquire(alias, key, *, limit, expires_at, now):
  connection = connections[alias]
  quote = connection.ops.quote_name
  table = quote(Semaphore._meta.db_table)
  key_column = quote("key")
  value_column = quote("value")
  limit_column = quote("limit")
  expires_at_column = quote("expires_at")
  created_at_column = quote("created_at")
  updated_at_column = quote("updated_at")

  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      INSERT INTO {table} (
        {key_column},
        {value_column},
        {limit_column},
        {expires_at_column},
        {created_at_column},
        {updated_at_column}
      )
      VALUES (%s, %s, %s, %s, %s, %s)
      ON CONFLICT ({key_column}) DO UPDATE
      SET
        {value_column} = {table}.{value_column} + EXCLUDED.{limit_column} - {table}.{limit_column} - 1,
        {limit_column} = EXCLUDED.{limit_column},
        {expires_at_column} = EXCLUDED.{expires_at_column},
        {updated_at_column} = EXCLUDED.{updated_at_column}
      WHERE {table}.{value_column} > {table}.{limit_column} - EXCLUDED.{limit_column}
      RETURNING TRUE
      """,
      [key, limit - 1, limit, expires_at, now, now],
    )
    return cursor.fetchone() is not None


def consume_next_blocked_job_with_released_slot(
  alias,
  *,
  backend_alias,
  key,
  duration_seconds,
  now,
  use_skip_locked,
):
  connection = connections[alias]
  quote = connection.ops.quote_name
  blocked_table = quote(BlockedExecution._meta.db_table)
  blocked_pk_column = quote(BlockedExecution._meta.pk.column)
  blocked_job_id_column = quote(BlockedExecution._meta.get_field("job").column)
  blocked_backend_alias_column = quote(BlockedExecution._meta.get_field("backend_alias").column)
  blocked_queue_name_column = quote(BlockedExecution._meta.get_field("queue_name").column)
  blocked_priority_column = quote(BlockedExecution._meta.get_field("priority").column)
  blocked_concurrency_key_column = quote(
    BlockedExecution._meta.get_field("concurrency_key").column
  )
  jobs_table = quote(Job._meta.db_table)
  jobs_id_column = quote(Job._meta.get_field("id").column)
  jobs_backend_alias_column = quote(Job._meta.get_field("backend_alias").column)
  jobs_concurrency_limit_column = quote(Job._meta.get_field("concurrency_limit").column)
  semaphore_table = quote(Semaphore._meta.db_table)
  semaphore_key_column = quote(Semaphore._meta.get_field("key").column)
  semaphore_value_column = quote(Semaphore._meta.get_field("value").column)
  semaphore_limit_column = quote(Semaphore._meta.get_field("limit").column)
  semaphore_expires_at_column = quote(Semaphore._meta.get_field("expires_at").column)
  semaphore_updated_at_column = quote(Semaphore._meta.get_field("updated_at").column)
  skip_locked_sql = " SKIP LOCKED" if use_skip_locked else ""
  expires_at = now + timedelta(seconds=duration_seconds)
  semaphore_value = f"{semaphore_table}.{semaphore_value_column}"
  semaphore_limit = f"{semaphore_table}.{semaphore_limit_column}"
  waiter_limit = f"COALESCE(selected.{jobs_concurrency_limit_column}, {semaphore_limit})"

  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      WITH selected AS (
        SELECT
          {blocked_table}.{blocked_pk_column},
          {blocked_table}.{blocked_job_id_column},
          {blocked_table}.{blocked_queue_name_column},
          {blocked_table}.{blocked_priority_column},
          {blocked_table}.{blocked_concurrency_key_column},
          {jobs_table}.{jobs_backend_alias_column} AS job_backend_alias,
          {jobs_table}.{jobs_concurrency_limit_column}
        FROM {blocked_table}
        JOIN {jobs_table}
          ON {jobs_table}.{jobs_id_column} = {blocked_table}.{blocked_job_id_column}
        WHERE {blocked_table}.{blocked_backend_alias_column} = %s
          AND {blocked_table}.{blocked_concurrency_key_column} = %s
        ORDER BY {blocked_table}.{blocked_priority_column} DESC, {blocked_table}.{blocked_pk_column} ASC
        LIMIT 1
        FOR UPDATE OF {blocked_table}{skip_locked_sql}
      ), slot AS (
        UPDATE {semaphore_table}
        SET
          {semaphore_value_column} = LEAST(
            {semaphore_value} + {waiter_limit} - {semaphore_limit},
            {waiter_limit} - 1
          ),
          {semaphore_limit_column} = {waiter_limit},
          {semaphore_expires_at_column} = %s,
          {semaphore_updated_at_column} = %s
        FROM selected
        WHERE {semaphore_table}.{semaphore_key_column} = %s
          AND {semaphore_value} > {semaphore_limit} - {waiter_limit} - 1
        RETURNING TRUE AS acquired
      ), deleted AS (
        DELETE FROM {blocked_table}
        USING selected, slot
        WHERE {blocked_table}.{blocked_pk_column} = selected.{blocked_pk_column}
        RETURNING {blocked_table}.{blocked_pk_column}
      )
      SELECT
        selected.{blocked_job_id_column},
        selected.{blocked_queue_name_column},
        selected.{blocked_priority_column},
        selected.{blocked_concurrency_key_column},
        selected.job_backend_alias,
        EXISTS (SELECT 1 FROM slot) AS slot_acquired,
        EXISTS (SELECT 1 FROM deleted) AS deleted
      FROM selected
      """,
      [backend_alias, key, expires_at, now, key],
    )
    row = cursor.fetchone()

  if row is None:
    return None
  if row[5] and not row[6]:
    raise EnqueueError("could not consume selected blocked job")
  return {
    "job_id": row[0],
    "queue_name": row[1],
    "priority": row[2],
    "concurrency_key": row[3],
    "job_backend_alias": row[4],
    "slot_acquired": row[5],
  }


def disable_sort_and_seqscan_for_transaction(alias):
  with connections[alias].cursor() as cursor:
    # psycopg sends a query without parameters over the simple protocol, so one round trip sets both
    cursor.execute("SET LOCAL enable_sort = off; SET LOCAL enable_seqscan = off")


def select_ready_rows(alias, *, backend_alias, limit, use_skip_locked, excluded_ids):
  connection = connections[alias]
  quote = connection.ops.quote_name
  ready_table = quote(ReadyExecution._meta.db_table)
  pause_table = quote(Pause._meta.db_table)
  ready_pk_column = quote(ReadyExecution._meta.pk.column)
  ready_backend_column = quote(ReadyExecution._meta.get_field("backend_alias").column)
  ready_queue_column = quote(ReadyExecution._meta.get_field("queue_name").column)
  ready_priority_column = quote(ReadyExecution._meta.get_field("priority").column)
  pause_backend_column = quote(Pause._meta.get_field("backend_alias").column)
  pause_queue_column = quote(Pause._meta.get_field("queue_name").column)
  ready_columns = _model_columns_sql(ReadyExecution, quote=quote, table_alias="ready")
  skip_locked_sql = " SKIP LOCKED" if use_skip_locked else ""

  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      SELECT
          {ready_columns}
      FROM {ready_table} ready
      WHERE ready.{ready_backend_column} = %s
        AND ready.{ready_pk_column} <> ALL(%s::bigint[])
        AND ready.{ready_queue_column} NOT IN (
          SELECT pause.{pause_queue_column}
          FROM {pause_table} pause
          WHERE pause.{pause_backend_column} = %s
        )
      ORDER BY ready.{ready_priority_column} DESC, ready.{ready_pk_column} ASC
      LIMIT %s
      FOR UPDATE OF ready{skip_locked_sql}
      """,
      [backend_alias, list(excluded_ids), backend_alias, limit],
    )
    return _ready_rows_from_cursor(alias, cursor)


def select_ready_rows_by_exact_queues(
  alias,
  *,
  backend_alias,
  selectors,
  limit,
  use_skip_locked,
):
  selectors = tuple(dict.fromkeys(selectors))
  if not selectors or limit <= 0:
    return []

  connection = connections[alias]
  quote = connection.ops.quote_name
  ready_table = quote(ReadyExecution._meta.db_table)
  pause_table = quote(Pause._meta.db_table)
  ready_pk_column = quote(ReadyExecution._meta.pk.column)
  ready_backend_column = quote(ReadyExecution._meta.get_field("backend_alias").column)
  ready_queue_column = quote(ReadyExecution._meta.get_field("queue_name").column)
  ready_priority_column = quote(ReadyExecution._meta.get_field("priority").column)
  pause_backend_column = quote(Pause._meta.get_field("backend_alias").column)
  pause_queue_column = quote(Pause._meta.get_field("queue_name").column)
  columns = _model_columns_sql(ReadyExecution, quote=quote, table_alias="ready")
  skip_locked_sql = " SKIP LOCKED" if use_skip_locked else ""

  ctes = []
  params = []
  for index, selector in enumerate(selectors):
    prior_counts = " + ".join(
      f"(SELECT COUNT(*) FROM selector_{prior_index})" for prior_index in range(index)
    )
    remaining_sql = "%s" if not prior_counts else f"GREATEST(0, %s - ({prior_counts}))"
    ctes.append(
      f"""
      selector_{index} AS (
        SELECT
          {columns}
        FROM {ready_table} ready
        WHERE ready.{ready_backend_column} = %s
          AND ready.{ready_queue_column} = %s
          AND NOT EXISTS (
            SELECT 1
            FROM {pause_table} pause
            WHERE pause.{pause_backend_column} = %s
              AND pause.{pause_queue_column} = ready.{ready_queue_column}
          )
        ORDER BY ready.{ready_priority_column} DESC, ready.{ready_pk_column} ASC
        LIMIT {remaining_sql}
        FOR UPDATE OF ready{skip_locked_sql}
      )
      """
    )
    params.extend([backend_alias, selector, backend_alias, limit])

  selectors_sql = " UNION ALL ".join(
    f"SELECT * FROM selector_{index}" for index in range(len(selectors))
  )
  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      WITH {", ".join(ctes)}
      SELECT *
      FROM ({selectors_sql}) selected_ready
      """,
      params,
    )
    return _ready_rows_from_cursor(alias, cursor)


def consume_ready_and_create_claimed_executions(alias, ready_rows, *, process, claimed_at):
  connection = connections[alias]
  quote = connection.ops.quote_name
  ready_table = quote(ReadyExecution._meta.db_table)
  ready_pk_column = quote(ReadyExecution._meta.pk.column)
  ready_job_id_column = quote(ReadyExecution._meta.get_field("job").column)
  claimed_table = quote(ClaimedExecution._meta.db_table)
  claimed_job_id_column = quote(ClaimedExecution._meta.get_field("job").column)
  process_id_column = quote(ClaimedExecution._meta.get_field("process").column)
  created_at_column = quote(ClaimedExecution._meta.get_field("created_at").column)
  state_checks = state_absence_checks_sql(
    state_models_except(ReadyExecution),
    quote=quote,
    job_id_expression="claimed_input.job_id",
  )
  process_id = process.pk if process is not None else None

  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      WITH deleted_ready AS (
        DELETE FROM {ready_table}
        WHERE {ready_table}.{ready_pk_column} = ANY(%s::bigint[])
        RETURNING {ready_table}.{ready_job_id_column}
      ), claimed_input AS (
        SELECT
          deleted_ready.{ready_job_id_column} AS job_id,
          %s::bigint AS process_id,
          %s::timestamptz AS created_at
        FROM deleted_ready
      )
      INSERT INTO {claimed_table} (
        {claimed_job_id_column},
        {process_id_column},
        {created_at_column}
      )
      SELECT
        claimed_input.job_id,
        claimed_input.process_id,
        claimed_input.created_at
      FROM claimed_input
      WHERE {state_checks}
      RETURNING {claimed_job_id_column}
      """,
      [[row.pk for row in ready_rows], process_id, claimed_at],
    )
    return [row[0] for row in cursor.fetchall()]


def delete_claimed_and_finish_job_if_no_execution_state(
  alias, job, return_value, *, finished_at, held_by_any_process, process_id
):
  connection = connections[alias]
  quote = connection.ops.quote_name
  claimed_table = quote(ClaimedExecution._meta.db_table)
  claimed_job_id_column = quote(ClaimedExecution._meta.get_field("job").column)
  process_id_column = quote(ClaimedExecution._meta.get_field("process").column)
  # a claim without a process belongs to a caller whose process row was deleted
  held_claim = (
    f"{claimed_table}.{claimed_job_id_column} = %(job_id)s AND (%(held_by_any_process)s "
    f"OR {claimed_table}.{process_id_column} IS NULL "
    f"OR {claimed_table}.{process_id_column} = %(process_id)s::bigint)"
  )
  jobs_table = quote(Job._meta.db_table)
  job_id_column = quote(Job._meta.get_field("id").column)
  backend_alias_column = quote(Job._meta.get_field("backend_alias").column)
  finished_at_column = quote(Job._meta.get_field("finished_at").column)
  return_value_column = quote(Job._meta.get_field("return_value").column)
  updated_at_column = quote(Job._meta.get_field("updated_at").column)
  worker_ids_column = quote(Job._meta.get_field("worker_ids").column)
  started_at_column = quote(Job._meta.get_field("started_at").column)
  # every table is read by the job id as a constant, so no plan depends on join order
  state_checks = state_absence_checks_sql(
    state_models_except(ClaimedExecution),
    quote=quote,
    job_id_expression="%(job_id)s",
  )
  job_id = Job._meta.get_field("id").get_db_prep_value(
    job.pk,
    connection=connection,
    prepared=False,
  )
  prepared_return_value = Job._meta.get_field("return_value").get_db_prep_save(
    return_value,
    connection=connection,
  )
  prepared_worker_ids = Job._meta.get_field("worker_ids").get_db_prep_save(
    job.worker_ids,
    connection=connection,
  )

  with connection.cursor() as cursor:
    cursor.execute(
      f"""
      WITH claim AS (
        SELECT
          EXISTS (
            SELECT 1 FROM {jobs_table}
            WHERE {jobs_table}.{job_id_column} = %(job_id)s
              AND {jobs_table}.{backend_alias_column} = %(backend_alias)s
          ) AND {state_checks} AS completable
        FROM {claimed_table}
        WHERE {held_claim}
      ),
      deleted_claim AS (
        DELETE FROM {claimed_table}
        WHERE {held_claim}
          AND (SELECT claim.completable FROM claim)
        RETURNING {claimed_table}.{claimed_job_id_column}
      ),
      updated_job AS (
        UPDATE {jobs_table}
        SET
          {finished_at_column} = %(finished_at)s,
          {return_value_column} = %(return_value)s,
          {updated_at_column} = %(finished_at)s,
          {worker_ids_column} = %(worker_ids)s,
          {started_at_column} = %(started_at)s
        WHERE {jobs_table}.{job_id_column} = %(job_id)s
          AND EXISTS (SELECT 1 FROM deleted_claim)
        RETURNING {jobs_table}.{job_id_column}
      )
      SELECT
        EXISTS (SELECT 1 FROM updated_job),
        EXISTS (SELECT 1 FROM claim WHERE NOT claim.completable)
      """,
      {
        "job_id": job_id,
        "backend_alias": job.backend_alias,
        "finished_at": finished_at,
        "return_value": prepared_return_value,
        "worker_ids": prepared_worker_ids,
        "started_at": job.started_at,
        "held_by_any_process": held_by_any_process,
        "process_id": process_id,
      },
    )
    return cursor.fetchone()


def insert_job_and_ready_execution(alias, job, ready_row):
  connection = connections[alias]
  params = [
    field.get_db_prep_save(getattr(row, field.attname), connection=connection)
    for row in (job, ready_row)
    for field in _inserted_fields(type(row))
  ]
  with connection.cursor() as cursor:
    cursor.execute(_insert_job_and_ready_execution_sql(), params)


@cache
def _insert_job_and_ready_execution_sql():
  # the foreign key between the two rows is deferred, so their order does not matter
  return f"WITH inserted_job AS ({_insert_sql(Job)} RETURNING 1) {_insert_sql(ReadyExecution)}"


def _insert_sql(model):
  fields = _inserted_fields(model)
  columns = ", ".join(f'"{field.column}"' for field in fields)
  placeholders = ", ".join(["%s"] * len(fields))
  return f'INSERT INTO "{model._meta.db_table}" ({columns}) VALUES ({placeholders})'


@cache
def _inserted_fields(model):
  return tuple(
    field
    for field in model._meta.concrete_fields
    if not field.primary_key or field.default is not NOT_PROVIDED
  )


def connection_capacity(alias):
  with connections[alias].cursor() as cursor:
    cursor.execute(
      "select current_setting('max_connections')::int, "
      "current_setting('superuser_reserved_connections')::int"
    )
    return cursor.fetchone()


def listen_channel(connection, channel):
  with connection.cursor() as cursor:
    cursor.execute(f"LISTEN {channel}")


def notify_channel(connection, channel, payload):
  with connection.cursor() as cursor:
    cursor.execute("SELECT pg_notify(%s, %s)", [channel, payload])


def _model_columns_sql(model, *, quote, table_alias):
  return ",\n          ".join(
    f"{table_alias}.{quote(field.column)} AS {quote(f'{table_alias}_{field.attname}')}"
    for field in model._meta.concrete_fields
  )


def _ready_rows_from_cursor(alias, cursor):
  connection = connections[alias]
  columns = [column[0] for column in cursor.description]
  rows = []
  for values in cursor.fetchall():
    record = dict(zip(columns, values, strict=True))
    rows.append(_model_from_record(ReadyExecution, alias, connection, record, prefix="ready"))
  return rows


def _model_from_record(model, alias, connection, record, *, prefix):
  obj = model(
    **{
      field.attname: _field_value_from_record(
        field,
        record[f"{prefix}_{field.attname}"],
        connection,
      )
      for field in model._meta.concrete_fields
    }
  )
  obj._state.adding = False
  obj._state.db = alias
  return obj


def _field_value_from_record(field, value, connection):
  converter = getattr(field, "from_db_value", None)
  if converter is None:
    return value
  return converter(value, None, connection)
