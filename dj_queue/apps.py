"""The Django app configuration."""

from django.apps import AppConfig, apps
from django.core import checks


class DjQueueConfig(AppConfig):
  name = "dj_queue"
  verbose_name = "dj_queue"

  def ready(self):
    from dj_queue.checks import check_configuration, check_connection_reuse, check_router

    checks.register(check_configuration)
    # these read settings only, and django skips database checks unless a database is named
    checks.register(check_router)
    checks.register(check_connection_reuse, deploy=True)

    if not apps.is_installed("django.contrib.admin"):
      return

    from django.contrib import admin

    from dj_queue.admin import _install_dj_queue_admin_site

    _install_dj_queue_admin_site(admin.site)
