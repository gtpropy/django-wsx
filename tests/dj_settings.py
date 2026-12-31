"""Settings for the multi-process Django end-to-end test (separate worker processes import this)."""

import os

SECRET_KEY = "e2e-secret-key-" + "x" * 40
USE_TZ = True
DEBUG = False
INSTALLED_APPS = [
    "django.contrib.auth", "django.contrib.contenttypes", "django.contrib.sessions",
    "django_chat", "wsx.contrib.django",
]
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": os.environ.get("WSX_TEST_DB", ":memory:"),
        "OPTIONS": {"timeout": 30},
    }
}
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"
WSX = {
    "RESOURCES": ["django_chat.ws"],
    "AUTH": [{"class": "wsx.contrib.django.DjangoJWT", "kwargs": {"secret": "e2e-jwt-secret-e2e-jwt-secret"}}],
    "ORIGINS": ["https://app.example"],
    "DB_LANES": 4,
}
