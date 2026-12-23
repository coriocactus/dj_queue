"""Pauses and resumes queues."""

from django.db import transaction
from django.db.models import Case, DateTimeField, DurationField, ExpressionWrapper, F, Value, When
from django.utils import timezone

from dj_queue.config import resolve_backend_config
from dj_queue.log import log_event
from dj_queue.models import Pause, ReadyExecution
from dj_queue.wakeup import notify_ready_queues_on_commit


def pause_queue(queue_name, *, backend_alias="default", config=None):
  alias = resolve_backend_config(backend_alias, config).database_alias
  with transaction.atomic(using=alias):
    Pause.objects.using(alias).get_or_create(
      backend_alias=backend_alias,
      queue_name=queue_name,
    )

  with transaction.atomic(using=alias):
    list(
      ReadyExecution.objects.using(alias)
      .select_for_update()
      .filter(backend_alias=backend_alias, queue_name=queue_name)
      .values_list("pk", flat=True)
    )
  log_event("queue.paused", backend_alias=backend_alias, queue_name=queue_name)


def resume_queue(queue_name, *, backend_alias="default", resumed_at=None, config=None):
  config = resolve_backend_config(backend_alias, config)
  alias = config.database_alias
  with transaction.atomic(using=alias):
    pause = (
      Pause.objects.using(alias)
      .select_for_update()
      .filter(backend_alias=backend_alias, queue_name=queue_name)
      .first()
    )
    if pause is None:
      return False

    if resumed_at is None:
      resumed_at = timezone.now()
    paused_at = pause.created_at
    pause_duration = Value(resumed_at - paused_at, output_field=DurationField())
    ReadyExecution.objects.using(alias).filter(
      backend_alias=backend_alias,
      queue_name=queue_name,
    ).update(
      latency_started_at=Case(
        When(
          latency_started_at__isnull=True,
          created_at__lt=paused_at,
          then=ExpressionWrapper(F("created_at") + pause_duration, output_field=DateTimeField()),
        ),
        When(
          latency_started_at__lt=paused_at,
          then=ExpressionWrapper(
            F("latency_started_at") + pause_duration, output_field=DateTimeField()
          ),
        ),
        default=Value(resumed_at, output_field=DateTimeField()),
        output_field=DateTimeField(),
      ),
    )
    pause.delete(using=alias)
  notify_ready_queues_on_commit((queue_name,), config=config)
  log_event("queue.resumed", backend_alias=backend_alias, queue_name=queue_name)
  return True
