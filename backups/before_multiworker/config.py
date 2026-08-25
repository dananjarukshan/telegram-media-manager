from __future__ import annotations

import os
from pathlib import Path

from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent

load_dotenv(BASE_DIR / ".env")


def require_env(name: str) -> str:
    value = os.getenv(name)

    if value is None or not value.strip():
        raise RuntimeError(
            f"Missing required environment variable: {name}"
        )

    return value.strip()


TELEGRAM_API_ID = int(require_env("TELEGRAM_API_ID"))
TELEGRAM_API_HASH = require_env("TELEGRAM_API_HASH")
BOT_TOKEN = require_env("BOT_TOKEN")
TELEGRAM_PHONE = require_env("TELEGRAM_PHONE")

ADMIN_USER_ID = int(os.getenv("ADMIN_USER_ID", "0"))

DOWNLOAD_PATH = BASE_DIR / os.getenv(
    "DOWNLOAD_PATH",
    "downloads",
)

SESSION_PATH = BASE_DIR / os.getenv(
    "SESSION_PATH",
    "sessions/user_account",
)

DATABASE_PATH = BASE_DIR / os.getenv(
    "DATABASE_PATH",
    "data/media_manager.db",
)

MAX_CONCURRENT_DOWNLOADS = int(
    os.getenv("MAX_CONCURRENT_DOWNLOADS", "1")
)

DOWNLOAD_PATH.mkdir(parents=True, exist_ok=True)
SESSION_PATH.parent.mkdir(parents=True, exist_ok=True)
DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)


B2_KEY_ID = require_env("B2_KEY_ID")
B2_APPLICATION_KEY = require_env("B2_APPLICATION_KEY")
B2_BUCKET_NAME = require_env("B2_BUCKET_NAME")
B2_ENDPOINT_URL = require_env("B2_ENDPOINT_URL")
B2_REGION = require_env("B2_REGION")

TEMP_DOWNLOAD_PATH = BASE_DIR / os.getenv(
    "TEMP_DOWNLOAD_PATH",
    "temp_downloads",
)

DELETE_LOCAL_AFTER_UPLOAD = (
    os.getenv("DELETE_LOCAL_AFTER_UPLOAD", "true")
    .strip()
    .lower()
    in {"true", "1", "yes"}
)

TEMP_DOWNLOAD_PATH.mkdir(
    parents=True,
    exist_ok=True,
)