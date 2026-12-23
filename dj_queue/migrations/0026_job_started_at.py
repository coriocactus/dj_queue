from django.db import migrations, models


class Migration(migrations.Migration):
  dependencies = [
    ("dj_queue", "0025_alter_recurringexecution_intended_job_id"),
  ]

  operations = [
    migrations.AddField(
      model_name="job",
      name="started_at",
      field=models.DateTimeField(blank=True, null=True),
    ),
  ]
