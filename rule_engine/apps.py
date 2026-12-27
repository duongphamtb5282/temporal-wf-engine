from django.apps import AppConfig

from . import conf
from .registry import load_action_modules


class RuleEngineConfig(AppConfig):
    name = "rule_engine"
    verbose_name = "Rule engine"
    default_auto_field = "django.db.models.BigAutoField"

    def ready(self) -> None:
        conf.build_id()
        conf.runtimes()
        load_action_modules()
