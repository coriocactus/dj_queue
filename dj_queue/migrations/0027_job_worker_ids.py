from django.db import migrations, models


class Migration(migrations.Migration):
  dependencies = [
    ("dj_queue", "0026_job_started_at"),
  ]

  operations = [
    migrations.AddField(
      model_name="job",
      name="worker_ids",
      field=models.JSONField(blank=True, null=True),
    ),
  ]
