import os

from cryptography.fernet import Fernet

SECRET_KEY = "test"
DEBUG = True
USE_TZ = True
INSTALLED_APPS = [
    "django.contrib.contenttypes",
    "django.contrib.auth",
    "django.contrib.sessions",
    "django.contrib.messages",
    "django.contrib.admin",
    "flow_core",
]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.environ.get("RULE_ENGINE_TEST_DB_NAME", "rule_engine"),
        "USER": os.environ.get("RULE_ENGINE_TEST_DB_USER", "rule_engine"),
        "PASSWORD": os.environ.get("RULE_ENGINE_TEST_DB_PASSWORD", "rule_engine"),
        "HOST": os.environ.get("RULE_ENGINE_TEST_DB_HOST", "localhost"),
        "PORT": os.environ.get("RULE_ENGINE_TEST_DB_PORT", "5433"),
    }
}
CACHES = {"default": {"BACKEND": "django.core.cache.backends.locmem.LocMemCache"}}
ROOT_URLCONF = "tests.urls"
STATIC_URL = "/static/"  # the live server of the end-to-end test needs one
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
MIDDLEWARE = [  # for the admin
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
    "django.contrib.messages.middleware.MessageMiddleware",
]
TEMPLATES = [
    {
        "BACKEND": "django.template.backends.django.DjangoTemplates",
        "APP_DIRS": True,
        "OPTIONS": {
            "context_processors": [
                "django.template.context_processors.request",
                "django.contrib.auth.context_processors.auth",
                "django.contrib.messages.context_processors.messages",
            ]
        },
    }
]

# A stable key keeps secrets readable across restarts. Unset, each process gets a throwaway key.
_fernet_key = os.environ.get("RULE_ENGINE_FERNET_KEY")
RULE_ENGINE_SECRET_KEYS = [_fernet_key] if _fernet_key else [Fernet.generate_key().decode()]
RULE_ENGINE_ALLOW_INSECURE_HTTP = True
RULE_ENGINE_ALLOW_PRIVATE_NETWORKS = True
# Default stays the fake sender so pytest never calls the network. Point a local server at
# flow_integrations.http.sender.RequestsSender to reach Saleor.
RULE_ENGINE_HTTP_SENDER = os.environ.get("RULE_ENGINE_HTTP_SENDER", "tests.fakes.FakeSender")
_saleor_token = os.environ.get("SALEOR_TOKEN")
RULE_ENGINE_ENV_SECRETS = {"SALEOR_TOKEN": _saleor_token} if _saleor_token else {}
RULE_ENGINE_ACTION_MODULES = ["tests.actions"]
RULE_ENGINE_AUTHENTICATOR = "tests.hooks.authenticator"
RULE_ENGINE_SCOPE_RESOLVER = "tests.hooks.acme_scope"
RULE_ENGINE_SCOPE_RESOLVER = "tests.hooks.acme_scope"
RULE_ENGINE_PUBLISH_TOPICS = ["orders.events"]
RULE_ENGINE_MESSAGE_PUBLISHER = "tests.hooks.message_publisher"
