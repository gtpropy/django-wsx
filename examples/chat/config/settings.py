"""Settings for the chat example. Everything deployment-specific comes from the environment."""

import os
from pathlib import Path

BASE_DIR = Path(__file__).resolve().parent.parent

SECRET_KEY = os.environ.get("DJANGO_SECRET_KEY", "dev-only-secret-key-change-me-" + "x" * 30)
DEBUG = os.environ.get("DJANGO_DEBUG", "1") == "1"
ALLOWED_HOSTS = ["localhost", "127.0.0.1"]

INSTALLED_APPS = [
    "django.contrib.auth",
    "django.contrib.contenttypes",
    "django.contrib.sessions",
    "rest_framework",
    "wsx.contrib.django",  # registers `manage.py wsx`
    "chat",
]

MIDDLEWARE = [
    "django.middleware.security.SecurityMiddleware",
    "django.contrib.sessions.middleware.SessionMiddleware",
    "django.middleware.common.CommonMiddleware",
    "django.middleware.csrf.CsrfViewMiddleware",
    "django.contrib.auth.middleware.AuthenticationMiddleware",
]

ROOT_URLCONF = "config.urls"
TEMPLATES = [{"BACKEND": "django.template.backends.django.DjangoTemplates", "APP_DIRS": True}]
USE_TZ = True
DEFAULT_AUTO_FIELD = "django.db.models.BigAutoField"

# SQLite is enough for the demo even with several worker processes (a generous busy timeout).
DATABASES = {
    "default": {
        "ENGINE": "django.db.backends.sqlite3",
        "NAME": os.environ.get("CHAT_DB", BASE_DIR / "db.sqlite3"),
        "OPTIONS": {"timeout": 30},
    }
}

# ---- DRF: the plain HTTP API. Same session cookie as the WebSocket. ----
REST_FRAMEWORK = {
    "DEFAULT_AUTHENTICATION_CLASSES": ["rest_framework.authentication.SessionAuthentication"],
    "DEFAULT_PERMISSION_CLASSES": ["rest_framework.permissions.IsAuthenticated"],
    "DEFAULT_PAGINATION_CLASS": "rest_framework.pagination.LimitOffsetPagination",
    "PAGE_SIZE": 50,
}

# ---- wsx: the realtime half ----
APP_ORIGINS = os.environ.get("CHAT_ORIGINS", "http://localhost:8000,http://127.0.0.1:8000").split(",")
WSX_PUBLIC_URL = os.environ.get("WSX_PUBLIC_URL", "ws://localhost:8001/")  # where the browser connects

WSX = {
    # Browsers may only connect from our own pages; mandatory with cookie auth.
    "ORIGINS": APP_ORIGINS,
    "REQUIRE_ORIGIN": True,
    # The login session Django already gave the browser authenticates the socket, too.
    "AUTH": ["wsx.contrib.django.SessionAuth"],
    "RESOURCES": ["chat.ws"],
    "DB_LANES": 4,
    # Lets Django views (and the DRF signal forwarder) publish into the running gateway.
    "GATEWAY_SOCKET": os.environ.get("WSX_GATEWAY_SOCKET", "/tmp/wsx-chat.sock"),
    "LINK_TOKEN": os.environ.get("WSX_LINK_TOKEN", "dev-link-token-change-me-0123456789"),
}
