"""The smallest Django project that can host the engine, for docker-compose on a developer's
machine. A real host has its own settings, its own actions and TLS to Temporal."""

import os

SECRET_KEY = os.environ.get("SECRET_KEY", "local-only")
USE_TZ = True
INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "django.contrib.auth",
    "flow_core",
    "flow_temporal",
]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "HOST": os.environ["FLOW_DB_HOST"],
        "PORT": os.environ["FLOW_DB_PORT"],
        "NAME": os.environ["FLOW_DB_NAME"],
        "USER": os.environ["FLOW_DB_USER"],
        "PASSWORD": os.environ["FLOW_DB_PASSWORD"],
    }
}
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
LOGGING = {
    "version": 1,
    "disable_existing_loggers": False,
    "handlers": {"console": {"class": "logging.StreamHandler"}},
    "root": {"handlers": ["console"], "level": "INFO"},
}

FLOW_SECRET_KEYS = [key for key in [os.environ.get("FLOW_FERNET_KEY")] if key]
FLOW_TEMPORAL_CODEC_KEYS = [key for key in [os.environ.get("FLOW_CODEC_KEY")] if key]
FLOW_RUNTIMES = {
    "temporal:local": {
        "CLASS": "flow_temporal.client.TemporalRuntime",
        "ADDRESS": os.environ.get("FLOW_TEMPORAL_ADDRESS", "temporal:7233"),
        "NAMESPACE": "default",
        "TLS": False,
    }
}
