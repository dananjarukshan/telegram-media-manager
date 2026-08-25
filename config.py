from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path

from dotenv import load_dotenv


BASE_DIR = Path(__file__).resolve().parent

load_dotenv(BASE_DIR / ".env")


class ConfigurationError(RuntimeError):
    """Raised when a required application setting is invalid or missing."""


@dataclass(frozen=True)
class AccountProfile:
    """Resolved settings for the single Telegram user account."""

    name: str
    phone_number: str | None
    api_id: int
    api_hash: str
    session_path: Path
    temporary_directory: Path


def require_env(name: str) -> str:
    value = os.getenv(name)

    if value is None or not value.strip():
        raise ConfigurationError(
            f"Missing required environment variable: {name}"
        )

    return value.strip()


def optional_env(name: str) -> str | None:
    value = os.getenv(name)
    if value is None or not value.strip():
        return None
    return value.strip()


def _resolve_project_path(value: str) -> Path:
    path = Path(value)
    return path if path.is_absolute() else BASE_DIR / path


def optional_int_env(name: str, default: int) -> int:
    value = optional_env(name)
    if value is None:
        return default
    try:
        return int(value)
    except ValueError as error:
        raise ConfigurationError(
            f"Environment variable {name} must be an integer."
        ) from error


def optional_float_env(name: str, default: float) -> float:
    value = optional_env(name)
    if value is None:
        return default
    try:
        return float(value)
    except ValueError as error:
        raise ConfigurationError(
            f"Environment variable {name} must be a number."
        ) from error


def optional_bool_env(name: str, default: bool) -> bool:
    value = optional_env(name)
    if value is None:
        return default
    normalized = value.casefold()
    if normalized in {"true", "1", "yes", "on"}:
        return True
    if normalized in {"false", "0", "no", "off"}:
        return False
    raise ConfigurationError(
        f"Environment variable {name} must be true or false."
    )


TELEGRAM_API_ID = int(require_env("TELEGRAM_API_ID"))
TELEGRAM_API_HASH = require_env("TELEGRAM_API_HASH")

# Legacy settings remain importable, but are not required by this CLI project.
BOT_TOKEN = optional_env("BOT_TOKEN")
TELEGRAM_PHONE = optional_env("TELEGRAM_PHONE")

ADMIN_USER_ID = optional_int_env("ADMIN_USER_ID", 0)

DATA_DIR = _resolve_project_path(optional_env("DATA_DIR") or "data")
SESSION_DIR = _resolve_project_path(optional_env("SESSION_DIR") or "sessions")
TEMP_DIR = _resolve_project_path(
    optional_env("TEMP_DIR")
    or optional_env("TEMP_DOWNLOAD_PATH")
    or "temp_downloads"
)
EXPORT_DIR = _resolve_project_path(optional_env("EXPORT_DIR") or "exports")
LOG_DIR = _resolve_project_path(optional_env("LOG_DIR") or "logs")
INPUT_DIR = _resolve_project_path(optional_env("INPUT_DIR") or ".")
CHANNELS_INPUT_PATH = INPUT_DIR / "channels_to_scrape.txt"

DOWNLOAD_PATH = _resolve_project_path(
    optional_env("DOWNLOAD_PATH") or "downloads"
)

SESSION_PATH = _resolve_project_path(
    optional_env("ACCOUNT1_SESSION_PATH")
    or optional_env("SESSION_PATH")
    or (
        str(SESSION_DIR / "account1.session")
        if optional_env("SESSION_DIR") is not None
        else "sessions/user_account"
    )
)

DATABASE_PATH = _resolve_project_path(
    optional_env("DATABASE_PATH") or str(DATA_DIR / "media_manager.db")
)

MAX_CONCURRENT_DOWNLOADS = optional_int_env("MAX_CONCURRENT_DOWNLOADS", 1)
MAX_CHANNEL_HOURS = optional_float_env("MAX_CHANNEL_HOURS", 6.0)
MIN_FREE_DISK_GB = optional_float_env("MIN_FREE_DISK_GB", 20.0)
UPLOAD_GRACE_MINUTES = optional_float_env("UPLOAD_GRACE_MINUTES", 30.0)
TIMEOUT_COOLDOWN_MINUTES = optional_float_env(
    "TIMEOUT_COOLDOWN_MINUTES", 30.0
)
AUTO_JOIN_DISCOVERED = optional_bool_env("AUTO_JOIN_DISCOVERED", True)
JOIN_REQUEST_RECHECK_HOURS = optional_float_env(
    "JOIN_REQUEST_RECHECK_HOURS", 6.0
)
JOIN_COOLDOWN_SECONDS = optional_float_env("JOIN_COOLDOWN_SECONDS", 90.0)

if MIN_FREE_DISK_GB <= 0:
    raise ConfigurationError(
        "Environment variable MIN_FREE_DISK_GB must be greater than zero."
    )
if JOIN_REQUEST_RECHECK_HOURS <= 0:
    raise ConfigurationError(
        "Environment variable JOIN_REQUEST_RECHECK_HOURS must be greater "
        "than zero."
    )
if JOIN_COOLDOWN_SECONDS < 0:
    raise ConfigurationError(
        "Environment variable JOIN_COOLDOWN_SECONDS cannot be negative."
    )

B2_KEY_ID = require_env("B2_KEY_ID")
B2_APPLICATION_KEY = require_env("B2_APPLICATION_KEY")
B2_BUCKET_NAME = require_env("B2_BUCKET_NAME")
B2_ENDPOINT_URL = require_env("B2_ENDPOINT_URL")
B2_REGION = require_env("B2_REGION")

TEMP_DOWNLOAD_PATH = TEMP_DIR

DELETE_LOCAL_AFTER_UPLOAD = (
    os.getenv("DELETE_LOCAL_AFTER_UPLOAD", "true")
    .strip()
    .lower()
    in {"true", "1", "yes"}
)

for persistent_directory in (
    DATA_DIR,
    SESSION_DIR,
    TEMP_DIR,
    EXPORT_DIR,
    LOG_DIR,
    INPUT_DIR,
    DOWNLOAD_PATH,
    DATABASE_PATH.parent,
):
    persistent_directory.mkdir(parents=True, exist_ok=True)


def _profile_api_id(profile_name: str) -> int:
    variable_name = f"{profile_name.upper()}_API_ID"
    override = optional_env(variable_name)
    if override is None:
        return TELEGRAM_API_ID
    try:
        return int(override)
    except ValueError as error:
        raise ConfigurationError(
            f"Environment variable {variable_name} must be an integer."
        ) from error


def get_account_profile(profile_name: str) -> AccountProfile:
    """Resolve account1 without reading or changing its session."""
    normalized_name = profile_name.strip().lower()
    if normalized_name != "account1":
        raise ConfigurationError(
            "Unknown Telegram account profile. Only account1 is supported."
        )

    phone_number = optional_env("ACCOUNT1_PHONE") or optional_env(
        "TELEGRAM_PHONE"
    )

    api_hash = (
        optional_env(f"{normalized_name.upper()}_API_HASH")
        or TELEGRAM_API_HASH
    )
    return AccountProfile(
        name=normalized_name,
        phone_number=phone_number,
        api_id=_profile_api_id(normalized_name),
        api_hash=api_hash,
        session_path=SESSION_PATH,
        temporary_directory=TEMP_DOWNLOAD_PATH / "account1",
    )
