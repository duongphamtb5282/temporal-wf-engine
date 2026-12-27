from django.apps import AppConfig, apps

from flow_common import conf
from flow_integrations.registry import load_action_modules


class RuleEngineConfig(AppConfig):
    name = "flow_core"
    # The label names the tables, the migrations and the models in other apps. It stays.
    label = "rule_engine"
    verbose_name = "Rule engine"
    default_auto_field = "django.db.models.BigAutoField"

    def ready(self) -> None:
        conf.build_id()
        conf.runtimes()
        load_action_modules()
        # Django looks for ``<app>.admin``. The admin of this app lives with the other endpoints.
        if apps.is_installed("django.contrib.admin"):
            from flow_api import admin  # noqa: F401
