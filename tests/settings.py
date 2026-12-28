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
    "flow_temporal",
]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.postgresql",
        "NAME": os.environ.get("FLOW_TEST_DB_NAME", "postgres"),
        "USER": os.environ.get("FLOW_TEST_DB_USER", "postgres"),
        "PASSWORD": os.environ.get("FLOW_TEST_DB_PASSWORD", "postgres"),
        "HOST": os.environ.get("FLOW_TEST_DB_HOST", "localhost"),
        "PORT": os.environ.get("FLOW_TEST_DB_PORT", "5434"),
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
_fernet_key = os.environ.get("FLOW_FERNET_KEY")
FLOW_SECRET_KEYS = [_fernet_key] if _fernet_key else [Fernet.generate_key().decode()]
FLOW_ALLOW_INSECURE_HTTP = True
FLOW_ALLOW_PRIVATE_NETWORKS = True
# Default stays the fake sender so pytest never calls the network. Point a local server at
# flow_integrations.http.sender.RequestsSender to reach Saleor.
FLOW_HTTP_SENDER = os.environ.get("FLOW_HTTP_SENDER", "tests.fakes.FakeSender")
_saleor_token = os.environ.get("SALEOR_TOKEN")
FLOW_ENV_SECRETS = {"SALEOR_TOKEN": _saleor_token} if _saleor_token else {}
FLOW_ACTION_MODULES = ["tests.actions"]
FLOW_AUTHENTICATOR = "tests.hooks.authenticator"
FLOW_SCOPE_RESOLVER = "tests.hooks.acme_scope"
FLOW_PUBLISH_TOPICS = ["orders.events"]
FLOW_MESSAGE_PUBLISHER = "tests.hooks.message_publisher"
