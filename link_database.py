from __future__ import annotations

import sqlite3
import time
from functools import wraps
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from urllib.parse import urlsplit

from config import DATA_DIR


LINK_DATABASE_PATH = DATA_DIR / "telegram_links.db"
LINK_DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)


TELEGRAM_HOSTS = {"t.me", "www.t.me", "telegram.me", "www.telegram.me"}
TELEGRAM_SERVICE_PATHS = {
    "addlist",
    "addemoji",
    "addstickers",
    "addtheme",
    "bg",
    "boost",
    "business",
    "c",
    "call",
    "confirmphone",
    "contact",
    "giftcode",
    "invoice",
    "iv",
    "join",
    "livestream",
    "login",
    "m",
    "msg",
    "nft",
    "passport",
    "privatepost",
    "premium_offer",
    "proxy",
    "resolve",
    "setlanguage",
    "share",
    "socks",
    "stars_topup",
    "stories",
    "story",
    "theme",
    "themes",
    "videochat",
    "voicechat",
}
SQLITE_BUSY_RETRY_ATTEMPTS = 5
SQLITE_BUSY_RETRY_BASE_SECONDS = 0.05


def retry_sqlite_busy(function):
    """Retry a short, rolled-back SQLite operation after BUSY/LOCKED."""

    @wraps(function)
    def wrapped(*args: Any, **kwargs: Any):
        for attempt in range(SQLITE_BUSY_RETRY_ATTEMPTS):
            try:
                return function(*args, **kwargs)
            except sqlite3.OperationalError as error:
                message = str(error).lower()
                is_busy = "locked" in message or "busy" in message
                if not is_busy or attempt == SQLITE_BUSY_RETRY_ATTEMPTS - 1:
                    raise
                time.sleep(
                    SQLITE_BUSY_RETRY_BASE_SECONDS * (2**attempt)
                )
        raise AssertionError("SQLite retry loop exited unexpectedly")

    return wrapped


def utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_telegram_link(value: str) -> str | None:
    """
    Return one canonical Telegram target candidate.

    Individual public post links such as:
        https://t.me/channel_name/123

    become:
        https://t.me/channel_name
    """
    cleaned = value.strip().strip(".,;:!?)]}>\"'")

    if not cleaned:
        return None

    if "://" not in cleaned:
        cleaned = "https://" + cleaned

    try:
        parsed = urlsplit(cleaned)
    except ValueError:
        return None
    if parsed.scheme.lower() not in {"http", "https"}:
        return None
    if parsed.username is not None or parsed.password is not None:
        return None
    try:
        port = parsed.port
    except ValueError:
        return None
    if port is not None or (parsed.hostname or "").lower() not in TELEGRAM_HOSTS:
        return None

    parts = [part for part in parsed.path.split("/") if part]
    if not parts:
        return None

    first = parts[0]
    if first.startswith("+"):
        invite_code = first[1:]
        if len(parts) != 1 or not _valid_invite_code(invite_code):
            return None
        return f"https://t.me/+{invite_code}"

    if first.lower() == "joinchat":
        if len(parts) != 2 or not _valid_invite_code(parts[1]):
            return None
        return f"https://t.me/joinchat/{parts[1]}"

    if first.lower() in TELEGRAM_SERVICE_PATHS:
        return None
    if not _valid_public_username(first):
        return None
    if len(parts) > 2 or (len(parts) == 2 and not parts[1].isdigit()):
        return None
    return f"https://t.me/{first.lower()}"


def _valid_public_username(value: str) -> bool:
    return (
        len(value) >= 5
        and all(character.isascii() and (character.isalnum() or character == "_")
                for character in value)
    )


def _valid_invite_code(value: str) -> bool:
    return bool(value) and all(
        character.isascii()
        and (character.isalnum() or character in {"_", "-"})
        for character in value
    )


def configure_database_connection(
    connection: sqlite3.Connection,
) -> sqlite3.Connection:
    """Apply the concurrency and integrity settings used by every connection."""
    connection.row_factory = sqlite3.Row
    connection.execute("PRAGMA journal_mode = WAL")
    connection.execute("PRAGMA busy_timeout = 30000")
    connection.execute("PRAGMA foreign_keys = ON")
    connection.execute("PRAGMA synchronous = NORMAL")
    return connection


def connect_database() -> sqlite3.Connection:
    LINK_DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)
    connection = sqlite3.connect(
        LINK_DATABASE_PATH,
        timeout=30,
    )
    return configure_database_connection(connection)


@retry_sqlite_busy
def initialize_database() -> None:
    with connect_database() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS telegram_links (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                normalized_link TEXT NOT NULL UNIQUE,
                original_link TEXT NOT NULL,
                status TEXT NOT NULL
                    CHECK (
                        status IN (
                            'pending',
                            'processing',
                            'completed',
                            'failed'
                        )
                    ),
                source_channel_link TEXT,
                source_message_id INTEGER,
                channel_title TEXT,
                discovered_at TEXT NOT NULL,
                processed_at TEXT,
                last_error TEXT
            )
            """
        )

        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS
            idx_telegram_links_status
            ON telegram_links(status)
            """
        )

        connection.commit()


@retry_sqlite_busy
def add_discovered_link(
    link: str,
    source_channel_link: str | None = None,
    source_message_id: int | None = None,
) -> bool:
    """
    Add a Telegram link as pending.

    Return True only when it is newly inserted.
    """
    normalized_link = normalize_telegram_link(
        link
    )

    if normalized_link is None:
        return False

    with connect_database() as connection:
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO telegram_links (
                normalized_link,
                original_link,
                status,
                source_channel_link,
                source_message_id,
                discovered_at
            )
            VALUES (?, ?, 'pending', ?, ?, ?)
            """,
            (
                normalized_link,
                link.strip(),
                source_channel_link,
                source_message_id,
                utc_now_text(),
            ),
        )

        connection.commit()

        return cursor.rowcount > 0


@retry_sqlite_busy
def mark_link_processing(
    link: str,
    channel_title: str | None = None,
) -> str:
    """
    Insert the entered link when necessary and mark it processing.

    This automatically removes it from the logical pending list
    because its status changes from pending to processing.
    """
    normalized_link = normalize_telegram_link(
        link
    )

    if normalized_link is None:
        raise ValueError(
            "The entered value is not a supported "
            "Telegram link."
        )

    with connect_database() as connection:
        connection.execute(
            """
            INSERT INTO telegram_links (
                normalized_link,
                original_link,
                status,
                channel_title,
                discovered_at
            )
            VALUES (?, ?, 'processing', ?, ?)
            ON CONFLICT(normalized_link)
            DO UPDATE SET
                status = 'processing',
                channel_title = excluded.channel_title,
                last_error = NULL
            """,
            (
                normalized_link,
                link.strip(),
                channel_title,
                utc_now_text(),
            ),
        )

        connection.commit()

    return normalized_link


@retry_sqlite_busy
def mark_link_completed(
    link: str,
    channel_title: str | None = None,
) -> None:
    normalized_link = normalize_telegram_link(
        link
    )

    if normalized_link is None:
        return

    with connect_database() as connection:
        connection.execute(
            """
            UPDATE telegram_links
            SET
                status = 'completed',
                channel_title = COALESCE(
                    ?,
                    channel_title
                ),
                processed_at = ?,
                last_error = NULL
            WHERE normalized_link = ?
            """,
            (
                channel_title,
                utc_now_text(),
                normalized_link,
            ),
        )

        connection.commit()


@retry_sqlite_busy
def mark_link_failed(
    link: str,
    error_message: str,
) -> None:
    normalized_link = normalize_telegram_link(
        link
    )

    if normalized_link is None:
        return

    with connect_database() as connection:
        connection.execute(
            """
            UPDATE telegram_links
            SET
                status = 'failed',
                processed_at = ?,
                last_error = ?
            WHERE normalized_link = ?
            """,
            (
                utc_now_text(),
                error_message[:1000],
                normalized_link,
            ),
        )

        connection.commit()


def get_link_counts() -> dict[str, int]:
    with connect_database() as connection:
        rows = connection.execute(
            """
            SELECT
                status,
                COUNT(*) AS total
            FROM telegram_links
            GROUP BY status
            """
        ).fetchall()

    counts = {
        "pending": 0,
        "processing": 0,
        "completed": 0,
        "failed": 0,
    }

    for row in rows:
        counts[row["status"]] = row["total"]

    counts["all"] = sum(
        counts.values()
    )

    return counts


def get_link_status(link: str) -> str | None:
    """Return the current status for one normalized channel link."""
    normalized_link = normalize_telegram_link(link)
    if normalized_link is None:
        return None

    with connect_database() as connection:
        row = connection.execute(
            """
            SELECT status
            FROM telegram_links
            WHERE normalized_link = ?
            """,
            (normalized_link,),
        ).fetchone()

    return str(row["status"]) if row is not None else None


def get_pending_links(
    limit: int | None = None,
) -> list[str]:
    query = """
        SELECT normalized_link
        FROM telegram_links
        WHERE status = 'pending'
        ORDER BY discovered_at ASC
    """

    parameters: tuple[object, ...] = ()

    if limit is not None:
        query += " LIMIT ?"
        parameters = (limit,)

    with connect_database() as connection:
        rows = connection.execute(
            query,
            parameters,
        ).fetchall()

    return [
        row["normalized_link"]
        for row in rows
    ]
