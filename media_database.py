from __future__ import annotations

import sqlite3
from pathlib import Path
from typing import Any

import link_database
from link_database import retry_sqlite_busy, utc_now_text


MEDIA_STATUSES = (
    "queued",
    "downloading",
    "downloaded",
    "uploading",
    "completed",
    "failed",
)


def connect_media_database() -> sqlite3.Connection:
    """Open the shared link/media SQLite database."""
    return link_database.connect_database()


@retry_sqlite_busy
def initialize_media_database() -> None:
    """Create the additive media checkpoint schema when needed."""
    with connect_media_database() as connection:
        connection.execute(
            """
            CREATE TABLE IF NOT EXISTS media_files (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                channel_key TEXT NOT NULL,
                channel_title TEXT,
                channel_link TEXT NOT NULL,
                telegram_message_id INTEGER NOT NULL,
                media_type TEXT NOT NULL
                    CHECK (media_type IN ('photo', 'video')),
                telegram_file_size INTEGER,
                local_filename TEXT,
                local_path TEXT,
                local_size INTEGER,
                file_extension TEXT,
                cloud_key TEXT NOT NULL,
                status TEXT NOT NULL
                    CHECK (
                        status IN (
                            'queued',
                            'downloading',
                            'downloaded',
                            'uploading',
                            'completed',
                            'failed'
                        )
                    ),
                uploaded_size INTEGER,
                etag TEXT,
                discovered_at TEXT NOT NULL,
                updated_at TEXT NOT NULL,
                completed_at TEXT,
                last_error TEXT,
                UNIQUE (
                    channel_key,
                    telegram_message_id,
                    media_type
                )
            )
            """
        )
        existing_columns = {
            str(row["name"])
            for row in connection.execute(
                "PRAGMA table_info(media_files)"
            ).fetchall()
        }
        # SQLite cannot add several constrained columns in one statement.
        # These additive migrations preserve all existing checkpoint rows.
        additive_columns = {
            "local_path": "TEXT",
            "local_size": "INTEGER",
            "file_extension": "TEXT",
            "updated_at": "TEXT",
        }
        for column_name, column_type in additive_columns.items():
            if column_name not in existing_columns:
                connection.execute(
                    f"ALTER TABLE media_files "
                    f"ADD COLUMN {column_name} {column_type}"
                )

        now = utc_now_text()
        connection.execute(
            """
            UPDATE media_files
            SET local_path = COALESCE(local_path, local_filename),
                updated_at = COALESCE(updated_at, discovered_at, ?)
            WHERE local_path IS NULL
               OR updated_at IS NULL
            """,
            (now,),
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_media_files_channel_status
            ON media_files(channel_key, status)
            """
        )
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_media_files_channel_link
            ON media_files(channel_link)
            """
        )
        connection.commit()


def get_media_record(
    channel_key: str,
    message_id: int,
    media_type: str,
) -> dict[str, Any] | None:
    with connect_media_database() as connection:
        row = connection.execute(
            """
            SELECT *
            FROM media_files
            WHERE channel_key = ?
              AND telegram_message_id = ?
              AND media_type = ?
            """,
            (channel_key, message_id, media_type),
        ).fetchone()

    return dict(row) if row is not None else None


def media_is_completed(
    channel_key: str,
    message_id: int,
    media_type: str,
) -> bool:
    with connect_media_database() as connection:
        row = connection.execute(
            """
            SELECT 1
            FROM media_files
            WHERE channel_key = ?
              AND telegram_message_id = ?
              AND media_type = ?
              AND status = 'completed'
            """,
            (channel_key, message_id, media_type),
        ).fetchone()

    return row is not None


@retry_sqlite_busy
def register_media(
    *,
    channel_key: str,
    channel_title: str | None,
    channel_link: str,
    message_id: int,
    media_type: str,
    telegram_file_size: int | None,
    local_filename: str | None,
    cloud_key: str,
    local_path: str | None = None,
    local_size: int | None = None,
    file_extension: str | None = None,
) -> bool:
    """Register one checkpoint, returning True only for a new row."""
    with connect_media_database() as connection:
        cursor = connection.execute(
            """
            INSERT OR IGNORE INTO media_files (
                channel_key,
                channel_title,
                channel_link,
                telegram_message_id,
                media_type,
                telegram_file_size,
                local_filename,
                local_path,
                local_size,
                file_extension,
                cloud_key,
                status,
                discovered_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 'queued', ?, ?)
            """,
            (
                channel_key,
                channel_title,
                channel_link,
                message_id,
                media_type,
                telegram_file_size,
                local_filename,
                local_path,
                local_size,
                file_extension,
                cloud_key,
                utc_now_text(),
                utc_now_text(),
            ),
        )
        was_inserted = cursor.rowcount > 0

        # Refresh mutable metadata without changing a completed/failed state.
        connection.execute(
            """
            UPDATE media_files
            SET channel_title = COALESCE(?, channel_title),
                channel_link = ?,
                telegram_file_size = COALESCE(?, telegram_file_size),
                local_filename = COALESCE(local_filename, ?),
                local_path = COALESCE(local_path, ?),
                local_size = COALESCE(?, local_size),
                file_extension = COALESCE(?, file_extension),
                cloud_key = ?,
                updated_at = ?
            WHERE channel_key = ?
              AND telegram_message_id = ?
              AND media_type = ?
            """,
            (
                channel_title,
                channel_link,
                telegram_file_size,
                local_filename,
                local_path,
                local_size,
                file_extension,
                cloud_key,
                utc_now_text(),
                channel_key,
                message_id,
                media_type,
            ),
        )
        connection.commit()

    return was_inserted


@retry_sqlite_busy
def _update_media_status(
    channel_key: str,
    message_id: int,
    media_type: str,
    status: str,
    *,
    local_filename: str | None = None,
    local_path: str | None = None,
    local_size: int | None = None,
    file_extension: str | None = None,
    uploaded_size: int | None = None,
    etag: str | None = None,
    last_error: str | None = None,
    completed: bool = False,
) -> None:
    if status not in MEDIA_STATUSES:
        raise ValueError(f"Unsupported media status: {status}")

    with connect_media_database() as connection:
        connection.execute(
            """
            UPDATE media_files
            SET status = ?,
                local_filename = COALESCE(?, local_filename),
                local_path = COALESCE(?, local_path),
                local_size = COALESCE(?, local_size),
                file_extension = COALESCE(?, file_extension),
                uploaded_size = COALESCE(?, uploaded_size),
                etag = COALESCE(?, etag),
                last_error = ?,
                updated_at = ?,
                completed_at = CASE WHEN ? THEN ? ELSE completed_at END
            WHERE channel_key = ?
              AND telegram_message_id = ?
              AND media_type = ?
            """,
            (
                status,
                local_filename,
                local_path,
                local_size,
                file_extension,
                uploaded_size,
                etag,
                last_error[:1000] if last_error else None,
                utc_now_text(),
                int(completed),
                utc_now_text() if completed else None,
                channel_key,
                message_id,
                media_type,
            ),
        )
        connection.commit()


def mark_media_downloading(
    channel_key: str,
    message_id: int,
    media_type: str,
) -> None:
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "downloading",
    )


def mark_media_queued(
    channel_key: str,
    message_id: int,
    media_type: str,
) -> None:
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "queued",
    )


def mark_media_downloaded(
    channel_key: str,
    message_id: int,
    media_type: str,
    local_path: str,
    local_size: int | None = None,
    file_extension: str | None = None,
) -> None:
    path = Path(local_path)
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "downloaded",
        local_filename=path.name,
        local_path=str(path),
        local_size=local_size,
        file_extension=file_extension,
    )


def mark_media_uploading(
    channel_key: str,
    message_id: int,
    media_type: str,
) -> None:
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "uploading",
    )


def mark_media_completed(
    channel_key: str,
    message_id: int,
    media_type: str,
    uploaded_size: int,
    etag: str | None,
) -> None:
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "completed",
        uploaded_size=uploaded_size,
        etag=etag,
        completed=True,
    )


def mark_media_failed(
    channel_key: str,
    message_id: int,
    media_type: str,
    error_message: str,
) -> None:
    _update_media_status(
        channel_key,
        message_id,
        media_type,
        "failed",
        last_error=error_message,
    )


@retry_sqlite_busy
def reset_incomplete_media_for_channel(
    channel_key: str,
    *,
    retry_failed: bool = False,
) -> int:
    """Make interrupted states resumable and optionally retry failures."""
    statuses = ["downloading", "downloaded", "uploading"]
    if retry_failed:
        statuses.append("failed")

    placeholders = ", ".join("?" for _ in statuses)
    with connect_media_database() as connection:
        cursor = connection.execute(
            f"""
            UPDATE media_files
            SET status = 'queued',
                completed_at = NULL,
                last_error = NULL,
                updated_at = ?
            WHERE channel_key = ?
              AND status IN ({placeholders})
            """,
            (utc_now_text(), channel_key, *statuses),
        )
        connection.commit()
        return cursor.rowcount


def get_media_counts_for_channel(channel_key: str) -> dict[str, int]:
    counts = {status: 0 for status in MEDIA_STATUSES}
    with connect_media_database() as connection:
        rows = connection.execute(
            """
            SELECT status, COUNT(*) AS total
            FROM media_files
            WHERE channel_key = ?
            GROUP BY status
            """,
            (channel_key,),
        ).fetchall()

    for row in rows:
        counts[str(row["status"])] = int(row["total"])
    counts["all"] = sum(counts.values())
    return counts


def get_all_media_counts() -> dict[str, int]:
    """Return aggregate checkpoint counts without exposing media metadata."""
    counts = {status: 0 for status in MEDIA_STATUSES}
    with connect_media_database() as connection:
        rows = connection.execute(
            """
            SELECT status, COUNT(*) AS total
            FROM media_files
            GROUP BY status
            """
        ).fetchall()

    for row in rows:
        counts[str(row["status"])] = int(row["total"])
    counts["all"] = sum(counts.values())
    return counts
