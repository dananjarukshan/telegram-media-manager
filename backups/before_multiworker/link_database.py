from __future__ import annotations

import re
import sqlite3
from datetime import datetime, timezone
from pathlib import Path
from urllib.parse import urlsplit

from config import BASE_DIR


LINK_DATABASE_PATH = BASE_DIR / "data" / "telegram_links.db"
LINK_DATABASE_PATH.parent.mkdir(parents=True, exist_ok=True)


PUBLIC_TELEGRAM_PATTERN = re.compile(
    r"^(?:https?://)?(?:www\.)?"
    r"(?:t\.me|telegram\.me)/"
    r"([A-Za-z0-9_]{5,})"
    r"(?:/\d+)?"
    r"(?:[/?#].*)?$",
    re.IGNORECASE,
)

PRIVATE_INVITE_PATTERN = re.compile(
    r"^(?:https?://)?(?:www\.)?"
    r"(?:t\.me|telegram\.me)/"
    r"(?:\+|joinchat/)"
    r"([A-Za-z0-9_-]+)"
    r"(?:[/?#].*)?$",
    re.IGNORECASE,
)


def utc_now_text() -> str:
    return datetime.now(timezone.utc).isoformat()


def normalize_telegram_link(value: str) -> str | None:
    """
    Return one canonical Telegram channel/group link.

    Individual public post links such as:
        https://t.me/channel_name/123

    become:
        https://t.me/channel_name
    """
    cleaned = value.strip().strip(
        ".,;:!?)]}>\"'"
    )

    if not cleaned:
        return None

    if not re.match(
        r"^https?://",
        cleaned,
        flags=re.IGNORECASE,
    ):
        cleaned = "https://" + cleaned

    private_match = PRIVATE_INVITE_PATTERN.match(
        cleaned
    )

    if private_match:
        invite_code = private_match.group(1)

        if "/joinchat/" in cleaned.lower():
            return (
                "https://t.me/joinchat/"
                f"{invite_code}"
            )

        return f"https://t.me/+{invite_code}"

    public_match = PUBLIC_TELEGRAM_PATTERN.match(
        cleaned
    )

    if public_match:
        username = public_match.group(1)

        # Telegram service paths are not channels.
        if username.lower() in {
            "share",
            "iv",
            "login",
            "proxy",
            "socks",
            "addstickers",
            "addemoji",
            "setlanguage",
        }:
            return None

        return f"https://t.me/{username}"

    return None


def connect_database() -> sqlite3.Connection:
    connection = sqlite3.connect(
        LINK_DATABASE_PATH
    )

    connection.row_factory = sqlite3.Row

    return connection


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
            "Telegram channel/group link."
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
