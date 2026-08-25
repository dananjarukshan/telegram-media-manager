from __future__ import annotations

import re
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

import link_database
from channel_validator import (
    BROADCAST_CLASSIFICATION,
    DISCOVERED_ACCEPTED_CLASSIFICATIONS,
    MANUAL_ATTEMPT_SOURCE_TYPES,
)
from link_database import (
    normalize_telegram_link,
    retry_sqlite_busy,
    utc_now_text,
)


SCHEMA_VERSION = 9
SCHEMA_NAME = "channel_jobs"
BATCH_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}\Z")

JOB_STATUSES = (
    "pending_new",
    "pending_verification",
    "discovered_pending",
    "processing",
    "timeout_incomplete",
    "fully_completed",
    "verified_completed",
    "failed",
    "inaccessible",
    "excluded_non_channel",
)

SOURCE_TYPES = (
    "new_file",
    "scraped_file",
    "message_discovery",
    "manual",
    "legacy_database",
)

CLAIMABLE_STATUSES = (
    "pending_new",
    "timeout_incomplete",
    "pending_verification",
    "discovered_pending",
)

COMPLETE_STATUSES = ("fully_completed", "verified_completed")
IMPORT_PROTECTED_STATUSES = (
    "fully_completed",
    "verified_completed",
    "processing",
    "timeout_incomplete",
    "inaccessible",
    "excluded_non_channel",
)

CONFIGURED_ACCOUNTS = ("account1",)
WORKER_STALE_SECONDS = 120.0
CONFIRMED_NON_CHANNEL_CLASSIFICATIONS = (
    # Kept for backward-compatible repair/migration commands. The live
    # discovery policy no longer routes groups through these exclusion APIs.
    "supergroup",
    "basic_group",
    "bot",
    "user",
)
DISCOVERY_STATISTICS = (
    "telegram_candidates_found",
    "already_known_links_skipped",
    "broadcast_channels_accepted",
    "supergroups_accepted",
    "basic_groups_accepted",
    "supergroups_rejected",
    "basic_groups_rejected",
    "bots_rejected",
    "users_rejected",
    "service_deep_links_rejected",
    "unresolved_invalid_candidates",
    "entity_duplicate_channels_skipped",
    "previously_discovered_non_channels_cleaned",
    "remote_resolution_attempted",
    "invalid_candidates_rejected",
    "transient_resolution_failures",
    "permanently_unresolved_candidates",
)

WORKER_OPERATION_STATES = (
    "claiming_job",
    "connecting_telegram",
    "resolving_target",
    "iterating_messages",
    "checking_media_checkpoint",
    "downloading_media",
    "waiting_for_download_retry",
    "waiting_for_telegram_network",
    "waiting_for_flood_wait",
    "discovering_links",
    "resolving_discovered_link",
    "waiting_for_discovery_resolution",
    "queueing_media",
    "waiting_for_upload_queue",
    "uploading_b2",
    "waiting_for_b2_network",
    "verifying_b2",
    "waiting_for_disk_space",
    "finishing_channel",
    "idle",
)


@dataclass(frozen=True)
class MigrationResult:
    schema_version: int
    version_applied: bool
    backup_path: Path | None
    jobs_imported: int


@dataclass(frozen=True)
class JobImportResult:
    action: str
    job_id: int | None
    normalized_link: str | None


@dataclass(frozen=True)
class DiscoveryEnqueueResult:
    inserted: int
    already_known: int
    entity_duplicates: int


@dataclass(frozen=True)
class NonChannelCleanupResult:
    action: str
    job_id: int


@dataclass(frozen=True)
class InputFilterRepairResult:
    manual_batch_jobs_examined: int
    manual_excluded_jobs_restored: int
    discovered_excluded_jobs_unchanged: int
    completed_jobs_unchanged: int
    timeout_jobs_unchanged: int
    media_checkpoint_rows_preserved: int


def source_allows_any_telegram_target(source_type: str | None) -> bool:
    return source_type in MANUAL_ATTEMPT_SOURCE_TYPES


def job_is_attempt_eligible(job: dict[str, Any] | sqlite3.Row) -> bool:
    if source_allows_any_telegram_target(str(job["source_type"])):
        return True
    return (
        str(job["source_type"]) == "message_discovery"
        and str(job["target_classification"])
        in DISCOVERED_ACCEPTED_CLASSIFICATIONS
    )


@dataclass(frozen=True)
class BatchAssociationResult:
    batch_id: int
    job_id: int
    input_order: int
    inserted: bool


@dataclass(frozen=True)
class EntityBindingResult:
    job_id: int
    merged: bool
    should_process: bool
    status: str
    cloud_folder_name: str | None = None


@dataclass(frozen=True)
class JobCompletionResult:
    completed: bool
    status: str
    reason: str | None
    media_counts: dict[str, int]


@dataclass(frozen=True)
class AccountAccessResult:
    released: bool
    status: str
    accounts_tried: int
    terminal: bool


@dataclass(frozen=True)
class StaleRecoveryResult:
    recovered_job_ids: tuple[int, ...]
    stale_worker_ids: tuple[str, ...]


def sanitize_cloud_folder_name(value: str) -> str:
    cleaned = re.sub(r'[<>:"/\\|?*]', "_", value)
    cleaned = re.sub(r"\s+", " ", cleaned).strip().rstrip(". ")
    return cleaned[:120] or "unknown-channel"


def validate_batch_name(value: str) -> str:
    batch_name = value.strip()
    if not BATCH_NAME_PATTERN.fullmatch(batch_name):
        raise ValueError(
            "Batch names must be 1-100 characters using only letters, "
            "numbers, dots, underscores, and hyphens, and must begin "
            "with a letter or number."
        )
    return batch_name


def _table_exists(connection: sqlite3.Connection, table_name: str) -> bool:
    row = connection.execute(
        """
        SELECT 1
        FROM sqlite_master
        WHERE type = 'table' AND name = ?
        """,
        (table_name,),
    ).fetchone()
    return row is not None


def _version_is_applied(connection: sqlite3.Connection) -> bool:
    if not _table_exists(connection, "schema_versions"):
        return False
    row = connection.execute(
        """
        SELECT 1
        FROM schema_versions
        WHERE version = ? AND name = ?
        """,
        (SCHEMA_VERSION, SCHEMA_NAME),
    ).fetchone()
    return row is not None


def _backup_database() -> Path:
    database_path = link_database.LINK_DATABASE_PATH
    backup_directory = database_path.parent / "backups"
    backup_directory.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S%fZ")
    backup_path = backup_directory / (
        f"{database_path.stem}-before-{SCHEMA_NAME}-v{SCHEMA_VERSION}-"
        f"{timestamp}.db"
    )

    source = link_database.connect_database()
    destination = sqlite3.connect(backup_path, timeout=30)
    # A backup artifact is intentionally a portable, single-file snapshot,
    # not an application connection. Application connections remain WAL.
    destination.row_factory = sqlite3.Row
    destination.execute("PRAGMA journal_mode = DELETE")
    destination.execute("PRAGMA busy_timeout = 30000")
    destination.execute("PRAGMA foreign_keys = ON")
    destination.execute("PRAGMA synchronous = NORMAL")
    try:
        source.backup(destination)
        destination.commit()
    finally:
        destination.close()
        source.close()
    return backup_path


def _create_schema(connection: sqlite3.Connection) -> None:
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS schema_versions (
            version INTEGER NOT NULL,
            name TEXT NOT NULL,
            applied_at TEXT NOT NULL,
            PRIMARY KEY (version, name)
        )
        """
    )
    connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS channel_jobs (
            id INTEGER PRIMARY KEY,
            normalized_link TEXT NOT NULL UNIQUE,
            original_link TEXT NOT NULL,
            source_type TEXT NOT NULL
                CHECK (source_type IN {SOURCE_TYPES}),
            status TEXT NOT NULL
                CHECK (status IN {JOB_STATUSES}),
            priority INTEGER NOT NULL,
            entity_type TEXT,
            entity_id INTEGER,
            channel_title TEXT,
            cloud_folder_name TEXT,
            assigned_worker TEXT,
            assigned_account TEXT,
            preferred_account TEXT,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            timeout_count INTEGER NOT NULL DEFAULT 0,
            started_at TEXT,
            heartbeat_at TEXT,
            completed_at TEXT,
            history_scan_complete INTEGER NOT NULL DEFAULT 0
                CHECK (history_scan_complete IN (0, 1)),
            resume_offset_message_id INTEGER,
            source_channel_link TEXT,
            source_message_id INTEGER,
            discovered_at TEXT,
            discovery_classification TEXT,
            target_classification TEXT,
            validation_reason TEXT,
            validated_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    _add_missing_channel_job_columns(connection)
    _rebuild_channel_jobs_for_excluded_status(connection)
    _preserve_existing_cloud_folder_names(connection)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS channel_job_aliases (
            normalized_link TEXT PRIMARY KEY,
            original_link TEXT NOT NULL,
            job_id INTEGER NOT NULL,
            created_at TEXT NOT NULL,
            FOREIGN KEY (job_id) REFERENCES channel_jobs(id)
                ON DELETE CASCADE
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS channel_job_account_access (
            job_id INTEGER NOT NULL,
            account_name TEXT NOT NULL,
            attempted_at TEXT NOT NULL,
            last_error TEXT,
            PRIMARY KEY (job_id, account_name),
            FOREIGN KEY (job_id) REFERENCES channel_jobs(id)
                ON DELETE CASCADE
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS queue_workers (
            worker_id TEXT PRIMARY KEY,
            account_profile TEXT NOT NULL,
            batch_name TEXT,
            process_id INTEGER,
            state TEXT NOT NULL,
            started_at TEXT NOT NULL,
            heartbeat_at TEXT NOT NULL,
            current_job_id INTEGER,
            completed_count INTEGER NOT NULL DEFAULT 0,
            timeout_count INTEGER NOT NULL DEFAULT 0,
            failed_count INTEGER NOT NULL DEFAULT 0,
            inaccessible_count INTEGER NOT NULL DEFAULT 0,
            network_wait_started_at TEXT,
            network_service TEXT,
            operation_state TEXT,
            operation_started_at TEXT,
            current_message_id INTEGER,
            last_telegram_activity_at TEXT,
            last_media_download_at TEXT,
            last_b2_upload_at TEXT,
            last_message_examined_at TEXT,
            stopped_at TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (current_job_id) REFERENCES channel_jobs(id)
                ON DELETE SET NULL
        )
        """
    )
    _add_missing_queue_worker_columns(connection)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS channel_batches (
            id INTEGER PRIMARY KEY,
            batch_name TEXT NOT NULL UNIQUE,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS channel_batch_runs (
            batch_id INTEGER PRIMARY KEY,
            state TEXT NOT NULL CHECK (
                state IN (
                    'running', 'stopped', 'complete',
                    'complete_with_exceptions'
                )
            ),
            started_at TEXT NOT NULL,
            finished_at TEXT,
            updated_at TEXT NOT NULL,
            FOREIGN KEY (batch_id) REFERENCES channel_batches(id)
                ON DELETE CASCADE
        )
        """
    )
    connection.execute(
        f"""
        CREATE TABLE IF NOT EXISTS channel_batch_jobs (
            batch_id INTEGER NOT NULL,
            job_id INTEGER NOT NULL,
            input_order INTEGER NOT NULL CHECK (input_order > 0),
            status_at_import TEXT NOT NULL
                CHECK (status_at_import IN {JOB_STATUSES}),
            associated_at TEXT NOT NULL,
            PRIMARY KEY (batch_id, job_id),
            UNIQUE (batch_id, input_order),
            FOREIGN KEY (batch_id) REFERENCES channel_batches(id)
                ON DELETE CASCADE,
            FOREIGN KEY (job_id) REFERENCES channel_jobs(id)
                ON DELETE CASCADE
        )
        """
    )
    _rebuild_batch_jobs_for_excluded_status(connection)
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS discovery_statistics (
            statistic_name TEXT PRIMARY KEY,
            total INTEGER NOT NULL DEFAULT 0 CHECK (total >= 0),
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS discovery_resolution_backlog (
            normalized_link TEXT PRIMARY KEY,
            source_channel_link TEXT NOT NULL,
            source_message_id INTEGER NOT NULL,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            last_error TEXT,
            next_attempt_at TEXT NOT NULL,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS discovered_targets (
            id INTEGER PRIMARY KEY,
            normalized_link TEXT NOT NULL UNIQUE,
            resolved_entity_id INTEGER,
            entity_type TEXT,
            target_classification TEXT NOT NULL,
            accepted INTEGER NOT NULL DEFAULT 1
                CHECK (accepted IN (0, 1)),
            discovered_from_job INTEGER,
            discovered_from_message_id INTEGER,
            first_discovered_at TEXT NOT NULL,
            last_checked_at TEXT,
            join_status TEXT NOT NULL,
            join_attempt_count INTEGER NOT NULL DEFAULT 0,
            last_join_error TEXT,
            requested_at TEXT,
            joined_at TEXT,
            next_check_at TEXT,
            next_join_attempt_at TEXT,
            scrape_job_id INTEGER,
            auto_joined INTEGER NOT NULL DEFAULT 0
                CHECK (auto_joined IN (0, 1)),
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        CREATE TABLE IF NOT EXISTS discovery_join_rate_limit (
            singleton INTEGER PRIMARY KEY CHECK (singleton = 1),
            next_attempt_at TEXT,
            updated_at TEXT NOT NULL
        )
        """
    )
    connection.execute(
        """
        INSERT OR IGNORE INTO discovery_join_rate_limit (
            singleton, next_attempt_at, updated_at
        ) VALUES (1, NULL, ?)
        """,
        (utc_now_text(),),
    )
    _backfill_discovered_targets(connection)
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_channel_jobs_normalized_link
        ON channel_jobs(normalized_link)
        """
    )
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS
        idx_channel_jobs_entity_identity
        ON channel_jobs(entity_type, entity_id)
        WHERE entity_type IS NOT NULL AND entity_id IS NOT NULL
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_channel_jobs_claim_order
        ON channel_jobs(status, priority, created_at, id)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_channel_jobs_assignment
        ON channel_jobs(status, assigned_account, assigned_worker)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_channel_job_account_access_account
        ON channel_job_account_access(account_name, job_id)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_queue_workers_heartbeat
        ON queue_workers(state, heartbeat_at)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_queue_workers_batch
        ON queue_workers(batch_name, state, worker_id)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_channel_batch_jobs_order
        ON channel_batch_jobs(batch_id, input_order)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_channel_batch_jobs_job
        ON channel_batch_jobs(job_id, batch_id)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_discovery_backlog_due
        ON discovery_resolution_backlog(next_attempt_at, updated_at)
        """
    )
    connection.execute(
        """
        CREATE UNIQUE INDEX IF NOT EXISTS idx_discovered_targets_entity
        ON discovered_targets(entity_type, resolved_entity_id)
        WHERE entity_type IS NOT NULL AND resolved_entity_id IS NOT NULL
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_discovered_targets_join_due
        ON discovered_targets(join_status, next_join_attempt_at, next_check_at, id)
        """
    )
    connection.execute(
        """
        CREATE INDEX IF NOT EXISTS idx_discovered_targets_scrape_job
        ON discovered_targets(scrape_job_id)
        """
    )
    if _table_exists(connection, "media_files"):
        connection.execute(
            """
            CREATE INDEX IF NOT EXISTS idx_media_files_channel_link
            ON media_files(channel_link)
            """
        )


def _backfill_discovered_targets(connection: sqlite3.Connection) -> None:
    """Represent legacy discovery rows without changing their scrape state."""
    rows = connection.execute(
        """
        SELECT jobs.*,
               source.id AS discovered_from_job_id
        FROM channel_jobs AS jobs
        LEFT JOIN channel_jobs AS source
          ON source.normalized_link = jobs.source_channel_link
        WHERE jobs.source_type = 'message_discovery'
        ORDER BY COALESCE(jobs.discovered_at, jobs.created_at) ASC, jobs.id ASC
        """
    ).fetchall()
    now = utc_now_text()
    for row in rows:
        classification = str(
            row["discovery_classification"]
            or row["target_classification"]
            or "unresolved"
        )
        if classification == "bot":
            join_status = "excluded_bot"
            accepted = 0
        elif classification == "user":
            join_status = "excluded_user"
            accepted = 0
        elif classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS:
            accepted = 1
            join_status = (
                "readable_without_join"
                if str(row["status"]) in COMPLETE_STATUSES
                else "discovered_new"
            )
        else:
            accepted = 0
            join_status = "inaccessible"
        try:
            connection.execute(
                """
                INSERT OR IGNORE INTO discovered_targets (
                    normalized_link, resolved_entity_id, entity_type,
                    target_classification, accepted, discovered_from_job,
                    discovered_from_message_id, first_discovered_at,
                    last_checked_at, join_status, scrape_job_id,
                    created_at, updated_at
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    str(row["normalized_link"]),
                    row["entity_id"],
                    row["entity_type"],
                    classification,
                    accepted,
                    row["discovered_from_job_id"],
                    row["source_message_id"],
                    str(row["discovered_at"] or row["created_at"] or now),
                    row["validated_at"],
                    join_status,
                    int(row["id"]),
                    str(row["created_at"] or now),
                    now,
                ),
            )
        except sqlite3.IntegrityError:
            # A later link resolving to the same entity is intentionally not
            # exported; the first-discovered link remains authoritative.
            continue


def _table_sql(connection: sqlite3.Connection, table_name: str) -> str:
    row = connection.execute(
        "SELECT sql FROM sqlite_master WHERE type = 'table' AND name = ?",
        (table_name,),
    ).fetchone()
    return str(row["sql"] or "") if row is not None else ""


def _rebuild_channel_jobs_for_excluded_status(
    connection: sqlite3.Connection,
) -> None:
    """Expand the SQLite status CHECK while preserving every existing row."""
    if "excluded_non_channel" in _table_sql(connection, "channel_jobs"):
        return
    connection.execute("DROP TABLE IF EXISTS channel_jobs_rebuild")
    connection.execute(
        f"""
        CREATE TABLE channel_jobs_rebuild (
            id INTEGER PRIMARY KEY,
            normalized_link TEXT NOT NULL UNIQUE,
            original_link TEXT NOT NULL,
            source_type TEXT NOT NULL CHECK (source_type IN {SOURCE_TYPES}),
            status TEXT NOT NULL CHECK (status IN {JOB_STATUSES}),
            priority INTEGER NOT NULL,
            entity_type TEXT,
            entity_id INTEGER,
            channel_title TEXT,
            cloud_folder_name TEXT,
            assigned_worker TEXT,
            assigned_account TEXT,
            preferred_account TEXT,
            attempt_count INTEGER NOT NULL DEFAULT 0,
            timeout_count INTEGER NOT NULL DEFAULT 0,
            started_at TEXT,
            heartbeat_at TEXT,
            completed_at TEXT,
            history_scan_complete INTEGER NOT NULL DEFAULT 0
                CHECK (history_scan_complete IN (0, 1)),
            resume_offset_message_id INTEGER,
            source_channel_link TEXT,
            source_message_id INTEGER,
            discovered_at TEXT,
            discovery_classification TEXT,
            target_classification TEXT,
            validation_reason TEXT,
            validated_at TEXT,
            last_error TEXT,
            created_at TEXT NOT NULL,
            updated_at TEXT NOT NULL
        )
        """
    )
    columns = tuple(
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(channel_jobs)")
    )
    column_list = ", ".join(columns)
    connection.execute(
        f"""
        INSERT INTO channel_jobs_rebuild ({column_list})
        SELECT {column_list} FROM channel_jobs
        """
    )
    connection.execute("DROP TABLE channel_jobs")
    connection.execute(
        "ALTER TABLE channel_jobs_rebuild RENAME TO channel_jobs"
    )


def _rebuild_batch_jobs_for_excluded_status(
    connection: sqlite3.Connection,
) -> None:
    if "excluded_non_channel" in _table_sql(
        connection,
        "channel_batch_jobs",
    ):
        return
    connection.execute("DROP TABLE IF EXISTS channel_batch_jobs_rebuild")
    connection.execute(
        f"""
        CREATE TABLE channel_batch_jobs_rebuild (
            batch_id INTEGER NOT NULL,
            job_id INTEGER NOT NULL,
            input_order INTEGER NOT NULL CHECK (input_order > 0),
            status_at_import TEXT NOT NULL
                CHECK (status_at_import IN {JOB_STATUSES}),
            associated_at TEXT NOT NULL,
            PRIMARY KEY (batch_id, job_id),
            UNIQUE (batch_id, input_order),
            FOREIGN KEY (batch_id) REFERENCES channel_batches(id)
                ON DELETE CASCADE,
            FOREIGN KEY (job_id) REFERENCES channel_jobs(id)
                ON DELETE CASCADE
        )
        """
    )
    connection.execute(
        """
        INSERT INTO channel_batch_jobs_rebuild (
            batch_id, job_id, input_order, status_at_import, associated_at
        )
        SELECT batch_id, job_id, input_order, status_at_import, associated_at
        FROM channel_batch_jobs
        """
    )
    connection.execute("DROP TABLE channel_batch_jobs")
    connection.execute(
        "ALTER TABLE channel_batch_jobs_rebuild RENAME TO channel_batch_jobs"
    )


def _add_missing_channel_job_columns(connection: sqlite3.Connection) -> None:
    """Complete an earlier additive queue table without replacing its rows."""
    existing_columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(channel_jobs)")
    }
    definitions = {
        "normalized_link": "TEXT",
        "original_link": "TEXT",
        "source_type": "TEXT NOT NULL DEFAULT 'legacy_database'",
        "status": "TEXT NOT NULL DEFAULT 'discovered_pending'",
        "priority": "INTEGER NOT NULL DEFAULT 20",
        "entity_type": "TEXT",
        "entity_id": "INTEGER",
        "channel_title": "TEXT",
        "cloud_folder_name": "TEXT",
        "assigned_worker": "TEXT",
        "assigned_account": "TEXT",
        "preferred_account": "TEXT",
        "attempt_count": "INTEGER NOT NULL DEFAULT 0",
        "timeout_count": "INTEGER NOT NULL DEFAULT 0",
        "started_at": "TEXT",
        "heartbeat_at": "TEXT",
        "completed_at": "TEXT",
        "history_scan_complete": "INTEGER NOT NULL DEFAULT 0",
        "resume_offset_message_id": "INTEGER",
        "source_channel_link": "TEXT",
        "source_message_id": "INTEGER",
        "discovered_at": "TEXT",
        "discovery_classification": "TEXT",
        "target_classification": "TEXT",
        "validation_reason": "TEXT",
        "validated_at": "TEXT",
        "last_error": "TEXT",
        "created_at": "TEXT",
        "updated_at": "TEXT",
    }
    for column_name, definition in definitions.items():
        if column_name not in existing_columns:
            connection.execute(
                f"ALTER TABLE channel_jobs ADD COLUMN {column_name} {definition}"
            )

    now = utc_now_text()
    connection.execute(
        """
        UPDATE channel_jobs
        SET original_link = COALESCE(NULLIF(original_link, ''), normalized_link),
            source_type = COALESCE(source_type, 'legacy_database'),
            status = COALESCE(status, 'discovered_pending'),
            priority = COALESCE(priority, 20),
            attempt_count = COALESCE(attempt_count, 0),
            timeout_count = COALESCE(timeout_count, 0),
            history_scan_complete = COALESCE(history_scan_complete, 0),
            created_at = COALESCE(created_at, discovered_at, ?),
            updated_at = COALESCE(updated_at, created_at, discovered_at, ?)
        """,
        (now, now),
    )


def _add_missing_queue_worker_columns(
    connection: sqlite3.Connection,
) -> None:
    existing_columns = {
        str(row["name"])
        for row in connection.execute("PRAGMA table_info(queue_workers)")
    }
    definitions = {
        "batch_name": "TEXT",
        "network_wait_started_at": "TEXT",
        "network_service": "TEXT",
        "operation_state": "TEXT",
        "operation_started_at": "TEXT",
        "current_message_id": "INTEGER",
        "last_telegram_activity_at": "TEXT",
        "last_media_download_at": "TEXT",
        "last_b2_upload_at": "TEXT",
        "last_message_examined_at": "TEXT",
    }
    for column_name, definition in definitions.items():
        if column_name not in existing_columns:
            connection.execute(
                f"ALTER TABLE queue_workers ADD COLUMN "
                f"{column_name} {definition}"
            )


def _preserve_existing_cloud_folder_names(
    connection: sqlite3.Connection,
) -> None:
    media_folders: dict[str, str] = {}
    if _table_exists(connection, "media_files"):
        media_rows = connection.execute(
            """
            SELECT channel_link, cloud_key
            FROM media_files
            WHERE cloud_key LIKE 'telegram-media/%/%'
            ORDER BY id ASC
            """
        ).fetchall()
        for media_row in media_rows:
            parts = str(media_row["cloud_key"]).replace("\\", "/").split("/")
            if len(parts) >= 3 and parts[0] == "telegram-media" and parts[1]:
                media_folders.setdefault(
                    str(media_row["channel_link"]), parts[1]
                )

    rows = connection.execute(
        """
        SELECT id, normalized_link, original_link, channel_title
        FROM channel_jobs
        WHERE cloud_folder_name IS NULL
        """
    ).fetchall()
    for row in rows:
        folder_name = media_folders.get(
            str(row["normalized_link"])
        ) or media_folders.get(
            str(row["original_link"])
        )
        if folder_name is None and row["channel_title"]:
            folder_name = sanitize_cloud_folder_name(str(row["channel_title"]))
        if folder_name is None:
            continue
        connection.execute(
            """
            UPDATE channel_jobs
            SET cloud_folder_name = ?, updated_at = ?
            WHERE id = ? AND cloud_folder_name IS NULL
            """,
            (
                folder_name,
                utc_now_text(),
                int(row["id"]),
            ),
        )


def _media_cloud_folder_for_links(
    connection: sqlite3.Connection,
    normalized_link: str,
    original_link: str,
) -> str | None:
    if not _table_exists(connection, "media_files"):
        return None
    row = connection.execute(
        """
        SELECT cloud_key
        FROM media_files
        WHERE channel_link IN (?, ?)
          AND cloud_key LIKE 'telegram-media/%/%'
        ORDER BY id ASC
        LIMIT 1
        """,
        (normalized_link, original_link),
    ).fetchone()
    if row is None:
        return None
    parts = str(row["cloud_key"]).replace("\\", "/").split("/")
    if len(parts) >= 3 and parts[0] == "telegram-media" and parts[1]:
        return parts[1]
    return None


def _import_legacy_rows(connection: sqlite3.Connection) -> int:
    if not _table_exists(connection, "telegram_links"):
        return 0
    imported = 0
    now = utc_now_text()
    legacy_rows = connection.execute(
        """
        SELECT *
        FROM telegram_links
        ORDER BY id ASC
        """
    ).fetchall()
    for legacy in legacy_rows:
        original_link = str(legacy["original_link"] or legacy["normalized_link"])
        normalized_link = normalize_telegram_link(original_link)
        if normalized_link is None:
            normalized_link = normalize_telegram_link(str(legacy["normalized_link"]))
        if normalized_link is None:
            continue

        existing = _get_job_for_normalized_link(connection, normalized_link)
        legacy_status = str(legacy["status"])
        if existing is not None:
            if (
                legacy_status == "completed"
                and str(existing["status"]) not in IMPORT_PROTECTED_STATUSES
            ):
                connection.execute(
                    """
                    UPDATE channel_jobs
                    SET source_type = 'legacy_database',
                        status = 'fully_completed',
                        priority = 100,
                        channel_title = COALESCE(channel_title, ?),
                        completed_at = COALESCE(completed_at, ?, ?),
                        history_scan_complete = 1,
                        last_error = NULL,
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (
                        legacy["channel_title"],
                        legacy["processed_at"],
                        now,
                        now,
                        int(existing["id"]),
                    ),
                )
            continue

        status = {
            "completed": "fully_completed",
            "failed": "failed",
        }.get(legacy_status, "discovered_pending")
        priority = {"completed": 100, "failed": 50}.get(legacy_status, 20)
        completed_at = (
            legacy["processed_at"] if legacy_status == "completed" else None
        )
        connection.execute(
            """
            INSERT INTO channel_jobs (
                normalized_link, original_link, source_type, status, priority,
                channel_title, cloud_folder_name,
                source_channel_link, source_message_id,
                discovered_at, completed_at, history_scan_complete, last_error,
                created_at, updated_at
            )
            VALUES (
                ?, ?, 'legacy_database', ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                normalized_link,
                original_link.strip(),
                status,
                priority,
                legacy["channel_title"],
                (
                    sanitize_cloud_folder_name(str(legacy["channel_title"]))
                    if legacy["channel_title"]
                    else None
                ),
                legacy["source_channel_link"],
                legacy["source_message_id"],
                legacy["discovered_at"],
                completed_at,
                int(legacy_status == "completed"),
                legacy["last_error"],
                legacy["discovered_at"] or now,
                now,
            ),
        )
        imported += 1
    return imported


def migrate_channel_jobs_database(
    *,
    backup_existing: bool | None = None,
) -> MigrationResult:
    """Add the queue schema, backing up once before the first migration."""
    database_path = link_database.LINK_DATABASE_PATH
    if backup_existing is None:
        backup_existing = database_path.exists() and database_path.stat().st_size > 0

    inspection_connection = link_database.connect_database()
    try:
        already_applied = _version_is_applied(inspection_connection)
    finally:
        inspection_connection.close()

    backup_path = None
    if not already_applied and backup_existing:
        backup_path = _backup_database()

    connection = link_database.connect_database()
    try:
        connection.execute("PRAGMA foreign_keys = OFF")
        connection.execute("BEGIN IMMEDIATE")
        _create_schema(connection)
        jobs_imported = _import_legacy_rows(connection)
        version_applied = not _version_is_applied(connection)
        connection.execute(
            """
            INSERT OR IGNORE INTO schema_versions (version, name, applied_at)
            VALUES (?, ?, ?)
            """,
            (SCHEMA_VERSION, SCHEMA_NAME, utc_now_text()),
        )
        connection.commit()
        connection.execute("PRAGMA foreign_keys = ON")
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()

    return MigrationResult(
        schema_version=SCHEMA_VERSION,
        version_applied=version_applied,
        backup_path=backup_path,
        jobs_imported=jobs_imported,
    )


def _get_job_for_normalized_link(
    connection: sqlite3.Connection,
    normalized_link: str,
) -> sqlite3.Row | None:
    row = connection.execute(
        "SELECT * FROM channel_jobs WHERE normalized_link = ?",
        (normalized_link,),
    ).fetchone()
    if row is not None:
        return row
    return connection.execute(
        """
        SELECT jobs.*
        FROM channel_job_aliases AS aliases
        JOIN channel_jobs AS jobs ON jobs.id = aliases.job_id
        WHERE aliases.normalized_link = ?
        """,
        (normalized_link,),
    ).fetchone()


def _has_legacy_completion_evidence(
    connection: sqlite3.Connection,
    normalized_link: str,
    original_link: str,
) -> bool:
    del original_link
    if _table_exists(connection, "telegram_links"):
        row = connection.execute(
            """
            SELECT 1
            FROM telegram_links
            WHERE normalized_link = ? AND status = 'completed'
            LIMIT 1
            """,
            (normalized_link,),
        ).fetchone()
        if row is not None:
            return True
    return False


@retry_sqlite_busy
def import_channel_link(link: str, source: str) -> JobImportResult:
    source_settings = {
        "new": ("new_file", "pending_new", 10),
        "scraped": ("scraped_file", "pending_verification", 30),
    }
    if source not in source_settings:
        raise ValueError("Source must be new or scraped.")
    normalized_link = normalize_telegram_link(link)
    if normalized_link is None:
        return JobImportResult("rejected", None, None)

    source_type, desired_status, desired_priority = source_settings[source]
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        existing = _get_job_for_normalized_link(connection, normalized_link)
        completion_evidence = _has_legacy_completion_evidence(
            connection,
            normalized_link,
            link,
        )
        now = utc_now_text()

        if existing is None:
            if completion_evidence:
                source_type = "legacy_database"
                desired_status = "fully_completed"
                desired_priority = 100
            cursor = connection.execute(
                """
                INSERT INTO channel_jobs (
                    normalized_link,
                    original_link,
                    source_type,
                    status,
                    priority,
                    completed_at,
                    history_scan_complete,
                    discovered_at,
                    created_at,
                    updated_at
                )
                VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    normalized_link,
                    link.strip(),
                    source_type,
                    desired_status,
                    desired_priority,
                    now if desired_status in COMPLETE_STATUSES else None,
                    int(desired_status in COMPLETE_STATUSES),
                    now,
                    now,
                    now,
                ),
            )
            job_id = int(cursor.lastrowid)
            connection.commit()
            return JobImportResult("inserted", job_id, normalized_link)

        job_id = int(existing["id"])
        current_status = str(existing["status"])
        if current_status == "excluded_non_channel":
            connection.execute(
                """
                UPDATE channel_jobs
                SET source_type = ?, status = ?, priority = ?,
                    assigned_worker = NULL, assigned_account = NULL,
                    preferred_account = NULL, updated_at = ?
                WHERE id = ?
                """,
                (
                    source_type,
                    desired_status,
                    desired_priority,
                    now,
                    job_id,
                ),
            )
            connection.commit()
            return JobImportResult("updated", job_id, normalized_link)
        if current_status in IMPORT_PROTECTED_STATUSES:
            connection.commit()
            return JobImportResult("protected", job_id, normalized_link)

        if completion_evidence:
            target_source = "legacy_database"
            target_status = "fully_completed"
            target_priority = 100
        elif str(existing["source_type"]) == "new_file" or source == "new":
            target_source = "new_file"
            target_status = "pending_new"
            target_priority = 10
        else:
            target_source = "scraped_file"
            target_status = "pending_verification"
            target_priority = 30

        if (
            str(existing["source_type"]) == target_source
            and current_status == target_status
            and int(existing["priority"]) == target_priority
        ):
            connection.commit()
            return JobImportResult("duplicate", job_id, normalized_link)

        connection.execute(
            """
            UPDATE channel_jobs
            SET source_type = ?,
                status = ?,
                priority = ?,
                resume_offset_message_id = CASE
                    WHEN status IN ('failed', 'inaccessible') THEN NULL
                    ELSE resume_offset_message_id
                END,
                completed_at = CASE
                    WHEN ? IN ('fully_completed', 'verified_completed')
                    THEN COALESCE(completed_at, ?)
                    ELSE completed_at
                END,
                history_scan_complete = CASE
                    WHEN ? IN ('fully_completed', 'verified_completed') THEN 1
                    ELSE 0
                END,
                last_error = CASE
                    WHEN ? IN (
                        'pending_new',
                        'pending_verification',
                        'discovered_pending'
                    ) THEN NULL
                    ELSE last_error
                END,
                updated_at = ?
            WHERE id = ?
            """,
            (
                target_source,
                target_status,
                target_priority,
                target_status,
                now,
                target_status,
                target_status,
                now,
                job_id,
            ),
        )
        connection.commit()
        return JobImportResult("updated", job_id, normalized_link)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def enqueue_channel_job(
    link: str,
    *,
    source_type: str = "manual",
    status: str = "discovered_pending",
    priority: int = 20,
    source_channel_link: str | None = None,
    source_message_id: int | None = None,
) -> JobImportResult:
    if source_type not in SOURCE_TYPES:
        raise ValueError(f"Unsupported channel-job source: {source_type}")
    if status not in JOB_STATUSES:
        raise ValueError(f"Unsupported channel-job status: {status}")
    normalized_link = normalize_telegram_link(link)
    if normalized_link is None:
        return JobImportResult("rejected", None, None)

    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        existing = _get_job_for_normalized_link(connection, normalized_link)
        if existing is not None:
            connection.commit()
            return JobImportResult(
                "duplicate",
                int(existing["id"]),
                normalized_link,
            )
        now = utc_now_text()
        cursor = connection.execute(
            """
            INSERT INTO channel_jobs (
                normalized_link,
                original_link,
                source_type,
                status,
                priority,
                source_channel_link,
                source_message_id,
                discovered_at,
                created_at,
                updated_at
            )
            VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                normalized_link,
                link.strip(),
                source_type,
                status,
                priority,
                source_channel_link,
                source_message_id,
                now,
                now,
                now,
            ),
        )
        connection.commit()
        return JobImportResult("inserted", int(cursor.lastrowid), normalized_link)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def claim_next_job(
    worker_name: str,
    account_name: str,
    *,
    timeout_cooldown_seconds: float = 0,
    retry_failed: bool = False,
    batch_name: str | None = None,
    discovered_only: bool = False,
) -> dict[str, Any] | None:
    """Atomically claim one eligible job, optionally in batch input order."""
    normalized_batch_name = (
        validate_batch_name(batch_name) if batch_name is not None else None
    )
    now = utc_now_text()
    cooldown_before = (
        datetime.now(timezone.utc)
        - timedelta(seconds=max(0.0, timeout_cooldown_seconds))
    ).isoformat()
    active_worker_after = (
        datetime.now(timezone.utc)
        - timedelta(seconds=WORKER_STALE_SECONDS)
    ).isoformat()
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        if normalized_batch_name is None:
            batch_select = ""
            batch_joins = ""
            batch_filter = ""
            order_clause = """
                CASE
                    WHEN status = 'timeout_incomplete'
                         AND preferred_account = ? THEN 0
                    WHEN status = 'timeout_incomplete'
                         AND preferred_account IS NOT NULL THEN 2
                    ELSE 1
                END ASC,
                CASE status
                    WHEN 'pending_new' THEN 1
                    WHEN 'timeout_incomplete' THEN 2
                    WHEN 'pending_verification' THEN 3
                    WHEN 'discovered_pending' THEN 4
                    WHEN 'failed' THEN 5
                    ELSE 99
                END ASC,
                priority ASC,
                created_at ASC,
                id ASC
            """
            query_parameters: list[Any] = [
                cooldown_before,
                int(retry_failed),
                account_name,
                account_name,
                active_worker_after,
                account_name,
            ]
        else:
            batch_select = ", batch_jobs.input_order AS batch_input_order"
            batch_joins = """
                JOIN channel_batch_jobs AS batch_jobs
                  ON batch_jobs.job_id = channel_jobs.id
                JOIN channel_batches AS batches
                  ON batches.id = batch_jobs.batch_id
            """
            batch_filter = "AND batches.batch_name = ?"
            order_clause = """
                CASE status
                    WHEN 'pending_new' THEN 1
                    WHEN 'discovered_pending' THEN 1
                    WHEN 'pending_verification' THEN 2
                    WHEN 'timeout_incomplete' THEN 3
                    WHEN 'failed' THEN 4
                    ELSE 99
                END ASC,
                batch_jobs.input_order ASC,
                channel_jobs.id ASC
            """
            query_parameters = [
                cooldown_before,
                int(retry_failed),
                account_name,
                account_name,
                active_worker_after,
                normalized_batch_name,
            ]
        source_filter = (
            "AND channel_jobs.source_type = 'message_discovery'"
            if discovered_only
            else ""
        )
        row = connection.execute(
            f"""
            SELECT channel_jobs.*{batch_select}
            FROM channel_jobs
            {batch_joins}
            WHERE (
                   status = 'pending_new'
               OR (
                    status = 'timeout_incomplete'
                    AND COALESCE(
                        channel_jobs.updated_at,
                        channel_jobs.heartbeat_at,
                        channel_jobs.created_at
                    ) <= ?
               )
               OR status = 'pending_verification'
               OR status = 'discovered_pending'
               OR (status = 'failed' AND ?)
            )
              AND (
                  channel_jobs.source_type != 'message_discovery'
                  OR channel_jobs.target_classification IN (
                      'broadcast_channel', 'supergroup', 'basic_group'
                  )
              )
              AND (
                  channel_jobs.source_type != 'message_discovery'
                  OR EXISTS (
                      SELECT 1 FROM discovered_targets AS target
                      WHERE target.scrape_job_id = channel_jobs.id
                        AND target.join_status IN (
                            'already_member', 'readable_without_join',
                            'joined', 'joined_after_approval'
                        )
                  )
              )
              AND NOT EXISTS (
                  SELECT 1
                  FROM channel_job_account_access AS access
                  WHERE access.job_id = channel_jobs.id
                    AND access.account_name = ?
              )
              AND (
                  status != 'timeout_incomplete'
                  OR preferred_account IS NULL
                  OR preferred_account = ?
                  OR EXISTS (
                      SELECT 1
                      FROM channel_job_account_access AS preferred_access
                      WHERE preferred_access.job_id = channel_jobs.id
                        AND preferred_access.account_name = preferred_account
                  )
                  OR NOT EXISTS (
                      SELECT 1 FROM queue_workers AS preferred_worker
                      WHERE preferred_worker.account_profile = preferred_account
                        AND preferred_worker.state IN (
                            'running', 'waiting_for_network'
                        )
                        AND preferred_worker.heartbeat_at > ?
                  )
              )
              {source_filter}
              {batch_filter}
            ORDER BY {order_clause}
            LIMIT 1
            """,
            query_parameters,
        ).fetchone()
        if row is None:
            connection.commit()
            return None
        previous_status = str(row["status"])
        connection.execute(
            """
            UPDATE channel_jobs
            SET status = 'processing',
                assigned_worker = ?,
                assigned_account = ?,
                started_at = ?,
                heartbeat_at = ?,
                attempt_count = attempt_count + 1,
                history_scan_complete = 0,
                resume_offset_message_id = CASE
                    WHEN status = 'failed' THEN NULL
                    ELSE resume_offset_message_id
                END,
                last_error = NULL,
                updated_at = ?
            WHERE id = ?
            """,
            (
                worker_name,
                account_name,
                now,
                now,
                now,
                int(row["id"]),
            ),
        )
        claimed = connection.execute(
            "SELECT * FROM channel_jobs WHERE id = ?",
            (int(row["id"]),),
        ).fetchone()
        connection.commit()
        result = dict(claimed)
        result["claimed_from_status"] = previous_status
        result["batch_input_order"] = (
            int(row["batch_input_order"])
            if normalized_batch_name is not None
            else None
        )
        return result
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_eligible_jobs_for_dry_run(
    *,
    timeout_cooldown_seconds: float = 0,
    retry_failed: bool = False,
) -> list[dict[str, Any]]:
    """Read an ordered queue snapshot without claiming or modifying jobs."""
    cooldown_before = (
        datetime.now(timezone.utc)
        - timedelta(seconds=max(0.0, timeout_cooldown_seconds))
    ).isoformat()
    with link_database.connect_database() as connection:
        rows = connection.execute(
            """
            SELECT *
            FROM channel_jobs
            WHERE (
                  status = 'pending_new'
               OR (
                    status = 'timeout_incomplete'
                    AND COALESCE(updated_at, heartbeat_at, created_at) <= ?
               )
               OR status = 'pending_verification'
               OR status = 'discovered_pending'
               OR (status = 'failed' AND ?)
            )
              AND (
                  source_type != 'message_discovery'
                  OR target_classification IN (
                      'broadcast_channel', 'supergroup', 'basic_group'
                  )
              )
            ORDER BY CASE status
                WHEN 'pending_new' THEN 1
                WHEN 'timeout_incomplete' THEN 2
                WHEN 'pending_verification' THEN 3
                WHEN 'discovered_pending' THEN 4
                WHEN 'failed' THEN 5
                ELSE 99
            END ASC,
            priority ASC,
            created_at ASC,
            id ASC
            """,
            (cooldown_before, int(retry_failed)),
        ).fetchall()
    return [dict(row) for row in rows]


def _allocate_cloud_folder_name(
    connection: sqlite3.Connection,
    *,
    preferred_name: str,
    entity_type: str,
    entity_id: int,
    excluded_job_ids: tuple[int, ...],
) -> str:
    preferred = sanitize_cloud_folder_name(preferred_name)
    placeholders = ", ".join("?" for _ in excluded_job_ids)
    exclusion = f"AND id NOT IN ({placeholders})" if excluded_job_ids else ""

    def assigned_to_other(folder_name: str) -> bool:
        row = connection.execute(
            f"""
            SELECT entity_type, entity_id
            FROM channel_jobs
            WHERE cloud_folder_name = ? COLLATE NOCASE
              {exclusion}
            LIMIT 1
            """,
            (folder_name, *excluded_job_ids),
        ).fetchone()
        if row is None:
            return False
        return not (
            row["entity_type"] == entity_type
            and row["entity_id"] == entity_id
        )

    if not assigned_to_other(preferred):
        return preferred
    suffix = f" [{entity_type}-{entity_id}]"
    candidate = f"{preferred[: max(1, 120 - len(suffix))]}{suffix}"
    if not assigned_to_other(candidate):
        return candidate
    fallback_suffix = f" [{entity_type}-{entity_id}-job-{excluded_job_ids[0]}]"
    return f"{preferred[: max(1, 120 - len(fallback_suffix))]}{fallback_suffix}"


def _merge_batch_associations(
    connection: sqlite3.Connection,
    canonical_job_id: int,
    duplicate_job_id: int,
) -> None:
    """Move batch membership to the surviving entity-level job."""
    if not _table_exists(connection, "channel_batch_jobs"):
        return
    duplicate_rows = connection.execute(
        """
        SELECT * FROM channel_batch_jobs
        WHERE job_id = ?
        ORDER BY batch_id ASC
        """,
        (duplicate_job_id,),
    ).fetchall()
    for duplicate in duplicate_rows:
        batch_id = int(duplicate["batch_id"])
        canonical = connection.execute(
            """
            SELECT * FROM channel_batch_jobs
            WHERE batch_id = ? AND job_id = ?
            """,
            (batch_id, canonical_job_id),
        ).fetchone()
        if canonical is None:
            connection.execute(
                """
                UPDATE channel_batch_jobs SET job_id = ?
                WHERE batch_id = ? AND job_id = ?
                """,
                (canonical_job_id, batch_id, duplicate_job_id),
            )
            continue

        duplicate_is_earlier = int(duplicate["input_order"]) < int(
            canonical["input_order"]
        )
        connection.execute(
            """
            DELETE FROM channel_batch_jobs
            WHERE batch_id = ? AND job_id = ?
            """,
            (batch_id, duplicate_job_id),
        )
        if duplicate_is_earlier:
            connection.execute(
                """
                UPDATE channel_batch_jobs
                SET input_order = ?, status_at_import = ?, associated_at = ?
                WHERE batch_id = ? AND job_id = ?
                """,
                (
                    int(duplicate["input_order"]),
                    str(duplicate["status_at_import"]),
                    str(duplicate["associated_at"]),
                    batch_id,
                    canonical_job_id,
                ),
            )


def _bind_discovered_target_entity(
    connection: sqlite3.Connection,
    *,
    scrape_job_id: int,
    entity_type: str,
    entity_id: int,
    now: str,
) -> None:
    """Keep first-discovered entity identity authoritative after job binding."""
    if not _table_exists(connection, "discovered_targets"):
        return
    targets = connection.execute(
        """
        SELECT * FROM discovered_targets
        WHERE scrape_job_id = ?
        ORDER BY id ASC
        """,
        (scrape_job_id,),
    ).fetchall()
    for target in targets:
        owner = connection.execute(
            """
            SELECT * FROM discovered_targets
            WHERE entity_type = ? AND resolved_entity_id = ? AND id <> ?
            ORDER BY id ASC LIMIT 1
            """,
            (entity_type, entity_id, int(target["id"])),
        ).fetchone()
        if owner is not None and int(owner["id"]) < int(target["id"]):
            connection.execute(
                """
                UPDATE discovered_targets
                SET scrape_job_id = COALESCE(scrape_job_id, ?), updated_at = ?
                WHERE id = ?
                """,
                (scrape_job_id, now, int(owner["id"])),
            )
            connection.execute(
                "DELETE FROM discovered_targets WHERE id = ?",
                (int(target["id"]),),
            )
            continue
        if owner is not None:
            connection.execute(
                "DELETE FROM discovered_targets WHERE id = ?",
                (int(owner["id"]),),
            )
        connection.execute(
            """
            UPDATE discovered_targets
            SET entity_type = ?, resolved_entity_id = ?, updated_at = ?
            WHERE id = ?
            """,
            (entity_type, entity_id, now, int(target["id"])),
        )


@retry_sqlite_busy
def bind_job_entity(
    job_id: int,
    entity_type: str,
    entity_id: int,
    *,
    classification: str = BROADCAST_CLASSIFICATION,
    channel_title: str | None = None,
    cloud_folder_name: str | None = None,
    validation_reason: str | None = None,
) -> EntityBindingResult:
    """Bind a Telegram identity and merge link aliases under one job."""
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        current = connection.execute(
            "SELECT * FROM channel_jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
        if current is None:
            raise ValueError(f"Channel job {job_id} does not exist.")
        existing = connection.execute(
            """
            SELECT *
            FROM channel_jobs
            WHERE entity_type = ? AND entity_id = ? AND id <> ?
            """,
            (entity_type, entity_id, job_id),
        ).fetchone()
        now = utc_now_text()

        if existing is None:
            archived_folder = _media_cloud_folder_for_links(
                connection,
                str(current["normalized_link"]),
                str(current["original_link"]),
            )
            resolved_folder = (
                str(current["cloud_folder_name"])
                if current["cloud_folder_name"]
                else (
                    archived_folder
                    or _allocate_cloud_folder_name(
                        connection,
                        preferred_name=(
                            cloud_folder_name
                            or channel_title
                            or str(current["normalized_link"])
                        ),
                        entity_type=entity_type,
                        entity_id=entity_id,
                        excluded_job_ids=(job_id,),
                    )
                )
            )
            connection.execute(
                """
                UPDATE channel_jobs
                SET entity_type = ?,
                    entity_id = ?,
                    target_classification = ?,
                    discovery_classification = CASE
                        WHEN source_type = 'message_discovery'
                        THEN ?
                        ELSE discovery_classification
                    END,
                    validation_reason = ?,
                    validated_at = ?,
                    channel_title = COALESCE(?, channel_title),
                    cloud_folder_name = ?,
                    updated_at = ?
                WHERE id = ?
                """,
                (
                    entity_type,
                    entity_id,
                    classification,
                    classification,
                    validation_reason[:1000] if validation_reason else None,
                    now,
                    channel_title,
                    resolved_folder,
                    now,
                    job_id,
                ),
            )
            _bind_discovered_target_entity(
                connection,
                scrape_job_id=job_id,
                entity_type=entity_type,
                entity_id=entity_id,
                now=now,
            )
            connection.commit()
            return EntityBindingResult(
                job_id=job_id,
                merged=False,
                should_process=str(current["status"]) == "processing",
                status=str(current["status"]),
                cloud_folder_name=resolved_folder,
            )

        canonical_id = int(existing["id"])
        connection.execute(
            """
            UPDATE channel_job_aliases
            SET job_id = ?
            WHERE job_id = ?
            """,
            (canonical_id, job_id),
        )
        connection.execute(
            """
            INSERT OR IGNORE INTO channel_job_aliases (
                normalized_link, original_link, job_id, created_at
            )
            VALUES (?, ?, ?, ?)
            """,
            (
                str(current["normalized_link"]),
                str(current["original_link"]),
                canonical_id,
                now,
            ),
        )
        _merge_batch_associations(connection, canonical_id, job_id)

        existing_status = str(existing["status"])
        existing_source_type = str(existing["source_type"])
        current_source_type = str(current["source_type"])
        merged_source_type = (
            current_source_type
            if source_allows_any_telegram_target(current_source_type)
            and not source_allows_any_telegram_target(existing_source_type)
            else existing_source_type
        )
        current_worker = current["assigned_worker"]
        current_account = current["assigned_account"]
        should_process = False
        merged_status = existing_status
        if existing_status in COMPLETE_STATUSES:
            merged_status = existing_status
        elif str(current["status"]) in COMPLETE_STATUSES:
            merged_status = str(current["status"])
        elif existing_status == "processing":
            should_process = (
                existing["assigned_worker"] == current_worker
                and existing["assigned_account"] == current_account
            )
        elif str(current["status"]) == "processing":
            merged_status = "processing"
            should_process = True

        archived_folder = _media_cloud_folder_for_links(
            connection,
            str(existing["normalized_link"]),
            str(existing["original_link"]),
        ) or _media_cloud_folder_for_links(
            connection,
            str(current["normalized_link"]),
            str(current["original_link"]),
        )
        resolved_folder = (
            str(existing["cloud_folder_name"])
            if existing["cloud_folder_name"]
            else (
                str(current["cloud_folder_name"])
                if current["cloud_folder_name"]
                else (
                    archived_folder
                    or _allocate_cloud_folder_name(
                        connection,
                        preferred_name=(
                            cloud_folder_name
                            or channel_title
                            or str(existing["normalized_link"])
                        ),
                        entity_type=entity_type,
                        entity_id=entity_id,
                        excluded_job_ids=(canonical_id, job_id),
                    )
                )
            )
        )

        connection.execute(
            """
            UPDATE channel_jobs
            SET status = ?,
                source_type = ?,
                priority = MIN(priority, ?),
                target_classification = ?,
                discovery_classification = CASE
                    WHEN source_type = 'message_discovery'
                    THEN ?
                    ELSE discovery_classification
                END,
                validation_reason = ?,
                validated_at = ?,
                channel_title = COALESCE(?, channel_title),
                cloud_folder_name = ?,
                assigned_worker = CASE WHEN ? = 'processing'
                    THEN ? ELSE assigned_worker END,
                assigned_account = CASE WHEN ? = 'processing'
                    THEN ? ELSE assigned_account END,
                started_at = CASE WHEN ? = 'processing'
                    THEN COALESCE(?, started_at) ELSE started_at END,
                heartbeat_at = CASE WHEN ? = 'processing'
                    THEN COALESCE(?, heartbeat_at) ELSE heartbeat_at END,
                attempt_count = attempt_count + ?,
                timeout_count = timeout_count + ?,
                completed_at = CASE
                    WHEN ? IN ('fully_completed', 'verified_completed')
                    THEN COALESCE(completed_at, ?, ?)
                    ELSE completed_at
                END,
                history_scan_complete = CASE
                    WHEN ? IN ('fully_completed', 'verified_completed')
                    THEN MAX(history_scan_complete, ?)
                    ELSE history_scan_complete
                END,
                updated_at = ?
            WHERE id = ?
            """,
            (
                merged_status,
                merged_source_type,
                int(current["priority"]),
                classification,
                classification,
                validation_reason[:1000] if validation_reason else None,
                now,
                channel_title,
                resolved_folder,
                merged_status,
                current_worker,
                merged_status,
                current_account,
                merged_status,
                current["started_at"],
                merged_status,
                current["heartbeat_at"],
                int(current["attempt_count"]),
                int(current["timeout_count"]),
                merged_status,
                current["completed_at"],
                now,
                merged_status,
                int(current["history_scan_complete"]),
                now,
                canonical_id,
            ),
        )
        if _table_exists(connection, "discovered_targets"):
            connection.execute(
                """
                UPDATE discovered_targets
                SET scrape_job_id = ?, updated_at = ?
                WHERE scrape_job_id = ?
                """,
                (canonical_id, now, job_id),
            )
            _bind_discovered_target_entity(
                connection,
                scrape_job_id=canonical_id,
                entity_type=entity_type,
                entity_id=entity_id,
                now=now,
            )
        connection.execute("DELETE FROM channel_jobs WHERE id = ?", (job_id,))
        connection.commit()
        return EntityBindingResult(
            job_id=canonical_id,
            merged=True,
            should_process=should_process,
            status=merged_status,
            cloud_folder_name=resolved_folder,
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def heartbeat_job(job_id: int, worker_name: str) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET heartbeat_at = ?, updated_at = ?
            WHERE id = ? AND status = 'processing' AND assigned_worker = ?
            """,
            (now, now, job_id, worker_name),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def update_job_resume_offset(
    job_id: int,
    worker_name: str,
    message_id: int,
) -> bool:
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET resume_offset_message_id = ?, updated_at = ?
            WHERE id = ? AND status = 'processing' AND assigned_worker = ?
            """,
            (message_id, utc_now_text(), job_id, worker_name),
        )
        connection.commit()
        return cursor.rowcount == 1


def _safe_resume_offset_for_job(
    connection: sqlite3.Connection,
    job_id: int,
    proposed_offset: int | None,
) -> int | None:
    """Backtrack enough to revisit every incomplete media checkpoint."""
    if not _table_exists(connection, "media_files"):
        return proposed_offset
    job = connection.execute(
        "SELECT entity_type, entity_id FROM channel_jobs WHERE id = ?",
        (job_id,),
    ).fetchone()
    if job is None or not job["entity_type"] or job["entity_id"] is None:
        return proposed_offset
    channel_key = f"{job['entity_type']}:{int(job['entity_id'])}"
    row = connection.execute(
        """
        SELECT MAX(telegram_message_id) AS newest_incomplete_id
        FROM media_files
        WHERE channel_key = ? AND status != 'completed'
        """,
        (channel_key,),
    ).fetchone()
    incomplete_id = row["newest_incomplete_id"] if row is not None else None
    if incomplete_id is None:
        return proposed_offset
    revisit_boundary = int(incomplete_id) + 1
    if proposed_offset is None:
        return revisit_boundary
    return max(int(proposed_offset), revisit_boundary)


@retry_sqlite_busy
def record_job_scan_state(
    job_id: int,
    worker_name: str,
    *,
    history_scan_complete: bool,
    resume_offset_message_id: int | None,
) -> bool:
    """Persist a scan checkpoint in its own short transaction."""
    with link_database.connect_database() as connection:
        current = connection.execute(
            """
            SELECT resume_offset_message_id FROM channel_jobs
            WHERE id = ? AND status = 'processing'
              AND assigned_worker = ?
            """,
            (job_id, worker_name),
        ).fetchone()
        proposed_offset = (
            resume_offset_message_id
            if resume_offset_message_id is not None
            else (
                int(current["resume_offset_message_id"])
                if current is not None
                and current["resume_offset_message_id"] is not None
                else None
            )
        )
        safe_offset = _safe_resume_offset_for_job(
            connection, job_id, proposed_offset
        )
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET history_scan_complete = ?,
                resume_offset_message_id = COALESCE(?, resume_offset_message_id),
                updated_at = ?
            WHERE id = ?
              AND status = 'processing'
              AND assigned_worker = ?
            """,
            (
                int(history_scan_complete),
                safe_offset,
                utc_now_text(),
                job_id,
                worker_name,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def complete_job_if_ready(
    job_id: int,
    worker_name: str,
) -> JobCompletionResult:
    """Atomically enforce strict history and media completion invariants."""
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        job = connection.execute(
            """
            SELECT *
            FROM channel_jobs
            WHERE id = ?
              AND status = 'processing'
              AND assigned_worker = ?
            """,
            (job_id, worker_name),
        ).fetchone()
        empty_counts = {
            status: 0
            for status in (
                "queued",
                "downloading",
                "downloaded",
                "uploading",
                "completed",
                "failed",
            )
        }
        if job is None:
            connection.commit()
            return JobCompletionResult(
                False,
                "unknown",
                "The worker no longer owns this processing job.",
                empty_counts,
            )
        if not job["entity_type"] or job["entity_id"] is None:
            connection.commit()
            return JobCompletionResult(
                False,
                str(job["status"]),
                "The Telegram entity identity is not recorded.",
                empty_counts,
            )
        if int(job["history_scan_complete"] or 0) != 1:
            connection.commit()
            return JobCompletionResult(
                False,
                str(job["status"]),
                "The complete accessible Telegram history was not reached.",
                empty_counts,
            )
        if not _table_exists(connection, "media_files"):
            connection.commit()
            return JobCompletionResult(
                False,
                str(job["status"]),
                "The media checkpoint table is unavailable.",
                empty_counts,
            )

        channel_key = f"{job['entity_type']}:{int(job['entity_id'])}"
        rows = connection.execute(
            """
            SELECT status, COUNT(*) AS total
            FROM media_files
            WHERE channel_key = ?
            GROUP BY status
            """,
            (channel_key,),
        ).fetchall()
        media_counts = dict(empty_counts)
        for row in rows:
            media_counts[str(row["status"])] = int(row["total"])
        incomplete_count = sum(
            media_counts[status]
            for status in (
                "queued",
                "downloading",
                "downloaded",
                "uploading",
                "failed",
            )
        )
        if incomplete_count:
            connection.commit()
            return JobCompletionResult(
                False,
                str(job["status"]),
                f"{incomplete_count} eligible media checkpoint(s) are incomplete.",
                media_counts,
            )

        if str(job["source_type"]) == "scraped_file":
            unverified_count = int(
                connection.execute(
                    """
                    SELECT COUNT(*)
                    FROM media_files
                    WHERE channel_key = ? AND status = 'completed'
                      AND (
                          uploaded_size IS NULL
                          OR uploaded_size <= 0
                          OR COALESCE(telegram_file_size, local_size) IS NULL
                          OR uploaded_size != COALESCE(
                              telegram_file_size, local_size
                          )
                      )
                    """,
                    (channel_key,),
                ).fetchone()[0]
            )
            if unverified_count:
                connection.commit()
                return JobCompletionResult(
                    False,
                    str(job["status"]),
                    f"{unverified_count} completed media checkpoint(s) "
                    "lack matching size-verification evidence.",
                    media_counts,
                )

        final_status = (
            "verified_completed"
            if str(job["source_type"]) == "scraped_file"
            else "fully_completed"
        )
        now = utc_now_text()
        connection.execute(
            """
            UPDATE channel_jobs
            SET status = ?,
                completed_at = ?,
                history_scan_complete = 1,
                assigned_worker = NULL,
                assigned_account = NULL,
                preferred_account = NULL,
                heartbeat_at = ?,
                last_error = NULL,
                updated_at = ?
            WHERE id = ?
              AND status = 'processing'
              AND assigned_worker = ?
            """,
            (final_status, now, now, now, job_id, worker_name),
        )
        connection.commit()
        return JobCompletionResult(
            True,
            final_status,
            None,
            media_counts,
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def finish_job(
    job_id: int,
    worker_name: str,
    status: str,
    *,
    error_message: str | None = None,
    history_scan_complete: bool = False,
) -> bool:
    if status not in {
        "fully_completed",
        "verified_completed",
        "timeout_incomplete",
        "failed",
        "inaccessible",
    }:
        raise ValueError(f"Unsupported final job status: {status}")
    if status in COMPLETE_STATUSES:
        if history_scan_complete:
            record_job_scan_state(
                job_id,
                worker_name,
                history_scan_complete=True,
                resume_offset_message_id=None,
            )
        completion = complete_job_if_ready(job_id, worker_name)
        return completion.completed and completion.status == status
    now = utc_now_text()
    with link_database.connect_database() as connection:
        safe_timeout_offset: int | None = None
        if status == "timeout_incomplete":
            current = connection.execute(
                """
                SELECT resume_offset_message_id FROM channel_jobs
                WHERE id = ? AND status = 'processing'
                  AND assigned_worker = ?
                """,
                (job_id, worker_name),
            ).fetchone()
            current_offset = (
                int(current["resume_offset_message_id"])
                if current is not None
                and current["resume_offset_message_id"] is not None
                else None
            )
            safe_timeout_offset = _safe_resume_offset_for_job(
                connection, job_id, current_offset
            )
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET status = ?,
                timeout_count = timeout_count + CASE
                    WHEN ? = 'timeout_incomplete' THEN 1 ELSE 0 END,
                completed_at = completed_at,
                history_scan_complete = CASE
                    WHEN ? = 'timeout_incomplete' THEN 0
                    WHEN ? THEN 1
                    ELSE history_scan_complete
                END,
                resume_offset_message_id = CASE
                    WHEN ? = 'timeout_incomplete'
                    THEN COALESCE(?, resume_offset_message_id)
                    ELSE resume_offset_message_id
                END,
                assigned_worker = NULL,
                assigned_account = NULL,
                preferred_account = CASE
                    WHEN ? = 'timeout_incomplete'
                    THEN COALESCE(preferred_account, assigned_account)
                    ELSE preferred_account
                END,
                heartbeat_at = ?,
                last_error = ?,
                updated_at = ?
            WHERE id = ? AND status = 'processing' AND assigned_worker = ?
            """,
            (
                status,
                status,
                status,
                int(history_scan_complete),
                status,
                safe_timeout_offset,
                status,
                now,
                error_message[:1000] if error_message else None,
                now,
                job_id,
                worker_name,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


def _pending_status_for_source(source_type: str) -> str:
    if source_type == "scraped_file":
        return "pending_verification"
    if source_type == "message_discovery":
        return "discovered_pending"
    return "pending_new"


@retry_sqlite_busy
def record_account_inaccessible(
    job_id: int,
    worker_name: str,
    account_name: str,
    error_message: str | None,
) -> AccountAccessResult:
    """Close an inaccessible claim after the configured account tried it."""
    if account_name not in CONFIGURED_ACCOUNTS:
        raise ValueError(f"Unsupported account profile: {account_name}")
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        job = connection.execute(
            """
            SELECT * FROM channel_jobs
            WHERE id = ? AND status = 'processing'
              AND assigned_worker = ? AND assigned_account = ?
            """,
            (job_id, worker_name, account_name),
        ).fetchone()
        if job is None:
            connection.commit()
            return AccountAccessResult(False, "unknown", 0, False)

        now = utc_now_text()
        connection.execute(
            """
            INSERT INTO channel_job_account_access (
                job_id, account_name, attempted_at, last_error
            ) VALUES (?, ?, ?, ?)
            ON CONFLICT(job_id, account_name) DO UPDATE SET
                attempted_at = excluded.attempted_at,
                last_error = excluded.last_error
            """,
            (
                job_id,
                account_name,
                now,
                error_message[:1000] if error_message else None,
            ),
        )
        placeholders = ", ".join("?" for _ in CONFIGURED_ACCOUNTS)
        accounts_tried = int(
            connection.execute(
                f"""
                SELECT COUNT(*) FROM channel_job_account_access
                WHERE job_id = ? AND account_name IN ({placeholders})
                """,
                (job_id, *CONFIGURED_ACCOUNTS),
            ).fetchone()[0]
        )
        terminal = accounts_tried >= len(CONFIGURED_ACCOUNTS)
        if terminal:
            next_status = "inaccessible"
        elif (
            int(job["timeout_count"] or 0) > 0
            or job["resume_offset_message_id"] is not None
        ):
            next_status = "timeout_incomplete"
        else:
            next_status = _pending_status_for_source(str(job["source_type"]))
        connection.execute(
            """
            UPDATE channel_jobs
            SET status = ?, assigned_worker = NULL,
                assigned_account = NULL,
                preferred_account = CASE WHEN ? THEN NULL
                    ELSE preferred_account END,
                heartbeat_at = ?, last_error = ?, updated_at = ?
            WHERE id = ? AND status = 'processing'
              AND assigned_worker = ? AND assigned_account = ?
            """,
            (
                next_status,
                int(terminal),
                now,
                error_message[:1000] if error_message else None,
                now,
                job_id,
                worker_name,
                account_name,
            ),
        )
        connection.commit()
        return AccountAccessResult(
            True, next_status, accounts_tried, terminal
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def register_worker(
    worker_id: str,
    account_profile: str,
    process_id: int | None = None,
    batch_name: str | None = None,
) -> None:
    normalized_batch_name = (
        validate_batch_name(batch_name) if batch_name is not None else None
    )
    now = utc_now_text()
    with link_database.connect_database() as connection:
        connection.execute(
            """
            INSERT INTO queue_workers (
                worker_id, account_profile, batch_name, process_id, state,
                started_at, heartbeat_at, current_job_id,
                completed_count, timeout_count, failed_count,
                inaccessible_count, operation_state,
                operation_started_at, stopped_at, updated_at
            ) VALUES (
                ?, ?, ?, ?, 'running', ?, ?, NULL, 0, 0, 0, 0,
                'idle', ?, NULL, ?
            )
            ON CONFLICT(worker_id) DO UPDATE SET
                account_profile = excluded.account_profile,
                batch_name = excluded.batch_name,
                process_id = excluded.process_id,
                state = 'running',
                started_at = excluded.started_at,
                heartbeat_at = excluded.heartbeat_at,
                current_job_id = NULL,
                completed_count = 0,
                timeout_count = 0,
                failed_count = 0,
                inaccessible_count = 0,
                network_wait_started_at = NULL,
                network_service = NULL,
                operation_state = 'idle',
                operation_started_at = excluded.operation_started_at,
                current_message_id = NULL,
                last_telegram_activity_at = NULL,
                last_media_download_at = NULL,
                last_b2_upload_at = NULL,
                last_message_examined_at = NULL,
                stopped_at = NULL,
                updated_at = excluded.updated_at
            """,
            (
                worker_id,
                account_profile,
                normalized_batch_name,
                process_id,
                now,
                now,
                now,
                now,
            ),
        )
        connection.commit()


@retry_sqlite_busy
def heartbeat_worker(worker_id: str) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (now, now, worker_id),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def set_worker_operation_state(worker_id: str, operation_state: str) -> bool:
    if operation_state not in WORKER_OPERATION_STATES:
        raise ValueError(f"Unsupported worker operation: {operation_state}")
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET operation_state = ?, operation_started_at = ?,
                current_message_id = CASE
                    WHEN ? = 'idle' THEN NULL ELSE current_message_id END,
                heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (
                operation_state,
                now,
                operation_state,
                now,
                now,
                worker_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def update_worker_diagnostics(
    worker_id: str,
    *,
    operation_state: str,
    operation_started_at: str,
    current_message_id: int | None,
    last_telegram_activity_at: str | None,
    last_media_download_at: str | None,
    last_b2_upload_at: str | None,
    last_message_examined_at: str | None,
) -> bool:
    if operation_state not in WORKER_OPERATION_STATES:
        raise ValueError(f"Unsupported worker operation: {operation_state}")
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET operation_state = ?, operation_started_at = ?,
                current_message_id = ?, last_telegram_activity_at = ?,
                last_media_download_at = ?, last_b2_upload_at = ?,
                last_message_examined_at = ?, heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (
                operation_state,
                operation_started_at,
                current_message_id,
                last_telegram_activity_at,
                last_media_download_at,
                last_b2_upload_at,
                last_message_examined_at,
                now,
                now,
                worker_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def set_worker_current_job(worker_id: str, job_id: int | None) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET current_job_id = ?,
                operation_state = ?, operation_started_at = ?,
                current_message_id = NULL,
                heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (
                job_id,
                "connecting_telegram" if job_id is not None else "idle",
                now,
                now,
                now,
                worker_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def record_worker_outcome(worker_id: str, status: str) -> bool:
    completed = int(status in COMPLETE_STATUSES)
    timed_out = int(status == "timeout_incomplete")
    failed = int(status == "failed")
    inaccessible = int(status == "inaccessible")
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET current_job_id = NULL,
                operation_state = 'idle',
                operation_started_at = ?,
                current_message_id = NULL,
                completed_count = completed_count + ?,
                timeout_count = timeout_count + ?,
                failed_count = failed_count + ?,
                inaccessible_count = inaccessible_count + ?,
                heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (
                now,
                completed,
                timed_out,
                failed,
                inaccessible,
                now,
                now,
                worker_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def set_worker_waiting_for_network(
    worker_id: str,
    service: str,
) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET state = 'waiting_for_network',
                network_wait_started_at = COALESCE(
                    network_wait_started_at, ?
                ),
                network_service = ?,
                heartbeat_at = ?,
                updated_at = ?
            WHERE worker_id = ?
              AND state IN ('running', 'waiting_for_network')
            """,
            (now, service, now, now, worker_id),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def clear_worker_network_wait(worker_id: str) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET state = 'running',
                network_wait_started_at = NULL,
                network_service = NULL,
                heartbeat_at = ?,
                updated_at = ?
            WHERE worker_id = ? AND state = 'waiting_for_network'
            """,
            (now, now, worker_id),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def stop_worker(worker_id: str) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE queue_workers
            SET state = 'stopped', current_job_id = NULL,
                operation_state = 'idle', operation_started_at = ?,
                current_message_id = NULL,
                network_wait_started_at = NULL,
                network_service = NULL,
                stopped_at = ?, heartbeat_at = ?, updated_at = ?
            WHERE worker_id = ?
            """,
            (now, now, now, now, worker_id),
        )
        connection.commit()
        return cursor.rowcount == 1


def get_worker_statuses() -> list[dict[str, Any]]:
    with link_database.connect_database() as connection:
        rows = connection.execute(
            """
            SELECT workers.worker_id, workers.account_profile,
                   workers.batch_name, workers.process_id, workers.state,
                   workers.started_at, workers.heartbeat_at,
                   workers.current_job_id, workers.completed_count,
                   workers.timeout_count, workers.failed_count,
                   workers.inaccessible_count,
                   workers.network_wait_started_at,
                   workers.network_service,
                   workers.operation_state,
                   workers.operation_started_at,
                   workers.current_message_id,
                   workers.last_telegram_activity_at,
                   workers.last_media_download_at,
                   workers.last_b2_upload_at,
                   workers.last_message_examined_at,
                   batch_jobs.input_order AS current_batch_input_order
            FROM queue_workers AS workers
            LEFT JOIN channel_batches AS batches
              ON batches.batch_name = workers.batch_name
            LEFT JOIN channel_batch_jobs AS batch_jobs
              ON batch_jobs.batch_id = batches.id
             AND batch_jobs.job_id = workers.current_job_id
            ORDER BY workers.worker_id COLLATE NOCASE, workers.worker_id
            """
        ).fetchall()
    now = datetime.now(timezone.utc)
    results: list[dict[str, Any]] = []
    for row in rows:
        item = dict(row)
        try:
            started = datetime.fromisoformat(str(row["started_at"]))
            item["elapsed_seconds"] = max(
                0.0, (now - started).total_seconds()
            )
        except ValueError:
            item["elapsed_seconds"] = 0.0
        network_wait_started_at = row["network_wait_started_at"]
        if network_wait_started_at:
            try:
                wait_started = datetime.fromisoformat(
                    str(network_wait_started_at)
                )
                item["offline_seconds"] = max(
                    0.0, (now - wait_started).total_seconds()
                )
            except ValueError:
                item["offline_seconds"] = 0.0
        else:
            item["offline_seconds"] = 0.0
        results.append(item)
    return results


@retry_sqlite_busy
def recover_stale_ownership(
    stale_after_seconds: float = 120.0,
) -> StaleRecoveryResult:
    """Release jobs whose owner heartbeat stopped, preserving checkpoints."""
    cutoff = (
        datetime.now(timezone.utc)
        - timedelta(seconds=max(0.0, stale_after_seconds))
    ).isoformat()
    now = utc_now_text()
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        jobs = connection.execute(
            """
            SELECT id, assigned_account FROM channel_jobs
            WHERE status = 'processing'
              AND (heartbeat_at IS NULL OR heartbeat_at <= ?)
            ORDER BY id
            """,
            (cutoff,),
        ).fetchall()
        job_ids = tuple(int(row["id"]) for row in jobs)
        for row in jobs:
            job_id = int(row["id"])
            current_offset_row = connection.execute(
                """
                SELECT resume_offset_message_id FROM channel_jobs
                WHERE id = ?
                """,
                (job_id,),
            ).fetchone()
            current_offset = (
                int(current_offset_row["resume_offset_message_id"])
                if current_offset_row is not None
                and current_offset_row["resume_offset_message_id"] is not None
                else None
            )
            safe_offset = _safe_resume_offset_for_job(
                connection, job_id, current_offset
            )
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'timeout_incomplete',
                    timeout_count = timeout_count + 1,
                    history_scan_complete = 0,
                    preferred_account = COALESCE(
                        preferred_account, assigned_account
                    ),
                    resume_offset_message_id = COALESCE(
                        ?, resume_offset_message_id
                    ),
                    assigned_worker = NULL, assigned_account = NULL,
                    heartbeat_at = ?,
                    last_error = 'Recovered stale worker ownership.',
                    updated_at = ?
                WHERE id = ? AND status = 'processing'
                """,
                (safe_offset, now, now, job_id),
            )
        stale_workers = connection.execute(
            """
            SELECT worker_id FROM queue_workers
            WHERE state IN ('running', 'waiting_for_network')
              AND heartbeat_at <= ?
            ORDER BY worker_id
            """,
            (cutoff,),
        ).fetchall()
        worker_ids = tuple(str(row["worker_id"]) for row in stale_workers)
        connection.execute(
            """
            UPDATE queue_workers
            SET state = 'stale', current_job_id = NULL,
                network_wait_started_at = NULL,
                network_service = NULL,
                stopped_at = ?, updated_at = ?
            WHERE state IN ('running', 'waiting_for_network')
              AND heartbeat_at <= ?
            """,
            (now, now, cutoff),
        )
        connection.commit()
        return StaleRecoveryResult(job_ids, worker_ids)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def enqueue_discovered_links_batch(
    discoveries: list[tuple[str, int]],
    *,
    source_channel_link: str,
) -> int:
    """Insert a bounded discovery batch without modifying existing jobs."""
    normalized_source = normalize_telegram_link(source_channel_link)
    if normalized_source is None or not discoveries:
        return 0
    unique: dict[str, tuple[str, int]] = {}
    for original_link, message_id in discoveries:
        normalized_link = normalize_telegram_link(original_link)
        if normalized_link is None or normalized_link == normalized_source:
            continue
        unique.setdefault(normalized_link, (original_link.strip(), int(message_id)))
    if not unique:
        return 0

    inserted = 0
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        now = utc_now_text()
        for normalized_link, (original_link, message_id) in unique.items():
            if _get_job_for_normalized_link(connection, normalized_link) is not None:
                continue
            cursor = connection.execute(
                """
                INSERT INTO channel_jobs (
                    normalized_link, original_link, source_type, status,
                    priority, source_channel_link, source_message_id,
                    discovered_at, created_at, updated_at
                )
                VALUES (
                    ?, ?, 'message_discovery', 'discovered_pending',
                    40, ?, ?, ?, ?, ?
                )
                """,
                (
                    normalized_link,
                    original_link,
                    normalized_source,
                    message_id,
                    now,
                    now,
                    now,
                ),
            )
            inserted += int(cursor.rowcount == 1)
        connection.commit()
        return inserted
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_known_channel_links(links: list[str]) -> set[str]:
    """Return normalized links already represented by a job or alias."""
    normalized_links = list(
        dict.fromkeys(
            normalized
            for link in links
            if (normalized := normalize_telegram_link(link)) is not None
        )
    )
    if not normalized_links:
        return set()
    known: set[str] = set()
    with link_database.connect_database() as connection:
        for start in range(0, len(normalized_links), 500):
            chunk = normalized_links[start : start + 500]
            placeholders = ", ".join("?" for _ in chunk)
            for table_name in ("channel_jobs", "channel_job_aliases"):
                rows = connection.execute(
                    f"""
                    SELECT normalized_link
                    FROM {table_name}
                    WHERE normalized_link IN ({placeholders})
                    """,
                    chunk,
                ).fetchall()
                known.update(str(row["normalized_link"]) for row in rows)
    return known


@retry_sqlite_busy
def enqueue_validated_discovered_links_batch(
    discoveries: list[
        tuple[str, int, str, int | None, str | None]
    ],
    *,
    source_channel_link: str,
) -> DiscoveryEnqueueResult:
    """Insert only targets already confirmed as Telegram broadcasts."""
    normalized_source = normalize_telegram_link(source_channel_link)
    if normalized_source is None or not discoveries:
        return DiscoveryEnqueueResult(0, 0, 0)

    unique: dict[
        str,
        tuple[int, str, int | None, str | None],
    ] = {}
    for link, message_id, entity_type, entity_id, channel_title in discoveries:
        normalized_link = normalize_telegram_link(link)
        if (
            normalized_link is None
            or normalized_link == normalized_source
            or entity_type != "channel"
        ):
            continue
        unique.setdefault(
            normalized_link,
            (
                int(message_id),
                entity_type,
                int(entity_id) if entity_id is not None else None,
                channel_title,
            ),
        )
    if not unique:
        return DiscoveryEnqueueResult(0, 0, 0)

    inserted = 0
    already_known = 0
    entity_duplicates = 0
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        now = utc_now_text()
        for normalized_link, discovery in unique.items():
            message_id, entity_type, entity_id, channel_title = discovery
            if _get_job_for_normalized_link(connection, normalized_link) is not None:
                already_known += 1
                continue

            existing_entity = None
            if entity_id is not None:
                existing_entity = connection.execute(
                    """
                    SELECT id
                    FROM channel_jobs
                    WHERE entity_type = ? AND entity_id = ?
                    LIMIT 1
                    """,
                    (entity_type, entity_id),
                ).fetchone()
            if existing_entity is not None:
                connection.execute(
                    """
                    INSERT OR IGNORE INTO channel_job_aliases (
                        normalized_link, original_link, job_id, created_at
                    )
                    VALUES (?, ?, ?, ?)
                    """,
                    (
                        normalized_link,
                        normalized_link,
                        int(existing_entity["id"]),
                        now,
                    ),
                )
                entity_duplicates += 1
                continue

            cursor = connection.execute(
                """
                INSERT INTO channel_jobs (
                    normalized_link, original_link, source_type, status,
                    priority, entity_type, entity_id, channel_title,
                    source_channel_link, source_message_id, discovered_at,
                    discovery_classification, target_classification,
                    validated_at, created_at, updated_at
                )
                VALUES (
                    ?, ?, 'message_discovery', 'discovered_pending',
                    40, ?, ?, ?, ?, ?, ?, 'broadcast_channel',
                    'broadcast_channel', ?, ?, ?
                )
                """,
                (
                    normalized_link,
                    normalized_link,
                    entity_type,
                    entity_id,
                    channel_title,
                    normalized_source,
                    message_id,
                    now,
                    now,
                    now,
                    now,
                ),
            )
            job_id = int(cursor.lastrowid)
            connection.execute(
                """
                INSERT OR IGNORE INTO discovered_targets (
                    normalized_link, resolved_entity_id, entity_type,
                    target_classification, accepted,
                    discovered_from_message_id, first_discovered_at,
                    last_checked_at, join_status, scrape_job_id,
                    created_at, updated_at
                ) VALUES (
                    ?, ?, ?, 'broadcast_channel', 1, ?, ?, ?,
                    'readable_without_join', ?, ?, ?
                )
                """,
                (
                    normalized_link,
                    entity_id,
                    entity_type,
                    message_id,
                    now,
                    now,
                    job_id,
                    now,
                    now,
                ),
            )
            inserted += int(cursor.rowcount == 1)
        connection.commit()
        return DiscoveryEnqueueResult(
            inserted,
            already_known,
            entity_duplicates,
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def record_job_validation_result(
    job_id: int,
    classification: str,
    reason: str | None = None,
) -> bool:
    """Store a validation outcome without changing queue eligibility."""
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET target_classification = ?, validation_reason = ?,
                validated_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                classification,
                reason[:1000] if reason else None,
                now,
                now,
                job_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def record_unclaimed_validation_inaccessible(
    job_id: int,
    account_name: str,
    reason: str | None = None,
) -> AccountAccessResult:
    """Close unclaimed validation after account1 cannot access the target."""
    if account_name not in CONFIGURED_ACCOUNTS:
        raise ValueError(f"Unsupported account profile: {account_name}")
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        job = connection.execute(
            """
            SELECT status FROM channel_jobs
            WHERE id = ? AND status NOT IN (
                'processing', 'excluded_non_channel',
                'fully_completed', 'verified_completed'
            )
            """,
            (job_id,),
        ).fetchone()
        if job is None:
            connection.commit()
            return AccountAccessResult(False, "unknown", 0, False)
        now = utc_now_text()
        connection.execute(
            """
            INSERT INTO channel_job_account_access (
                job_id, account_name, attempted_at, last_error
            ) VALUES (?, ?, ?, ?)
            ON CONFLICT(job_id, account_name) DO UPDATE SET
                attempted_at = excluded.attempted_at,
                last_error = excluded.last_error
            """,
            (
                job_id,
                account_name,
                now,
                reason[:1000] if reason else None,
            ),
        )
        placeholders = ", ".join("?" for _ in CONFIGURED_ACCOUNTS)
        accounts_tried = int(
            connection.execute(
                f"""
                SELECT COUNT(*) FROM channel_job_account_access
                WHERE job_id = ? AND account_name IN ({placeholders})
                """,
                (job_id, *CONFIGURED_ACCOUNTS),
            ).fetchone()[0]
        )
        terminal = accounts_tried >= len(CONFIGURED_ACCOUNTS)
        next_status = "inaccessible" if terminal else str(job["status"])
        if terminal:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'inaccessible', last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (reason[:1000] if reason else None, now, job_id),
            )
        connection.commit()
        return AccountAccessResult(
            True,
            next_status,
            accounts_tried,
            terminal,
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def mark_job_validated_broadcast(
    job_id: int,
    *,
    entity_type: str = "channel",
    entity_id: int | None = None,
    channel_title: str | None = None,
    reason: str | None = None,
) -> bool:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_jobs
            SET target_classification = 'broadcast_channel',
                discovery_classification = CASE
                    WHEN source_type = 'message_discovery'
                    THEN 'broadcast_channel'
                    ELSE discovery_classification
                END,
                entity_type = COALESCE(?, entity_type),
                entity_id = COALESCE(?, entity_id),
                channel_title = COALESCE(?, channel_title),
                validation_reason = ?, validated_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                entity_type,
                entity_id,
                channel_title,
                reason[:1000] if reason else None,
                now,
                now,
                job_id,
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def exclude_non_channel_job(
    job_id: int,
    classification: str,
    *,
    reason: str | None = None,
    worker_name: str | None = None,
) -> bool:
    """Terminally exclude a positively confirmed non-channel job."""
    if classification not in CONFIRMED_NON_CHANNEL_CLASSIFICATIONS:
        raise ValueError(
            "Only a confirmed group, bot, or user may be excluded."
        )
    now = utc_now_text()
    ownership_clause = ""
    if worker_name is not None:
        ownership_clause = (
            " AND status = 'processing' AND assigned_worker = ?"
        )
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            f"""
            UPDATE channel_jobs
            SET status = 'excluded_non_channel',
                target_classification = ?, validation_reason = ?,
                validated_at = ?, assigned_worker = NULL,
                assigned_account = NULL, preferred_account = NULL,
                heartbeat_at = ?, last_error = ?, updated_at = ?
            WHERE id = ?{ownership_clause}
            """,
            (
                classification,
                reason[:1000] if reason else None,
                now,
                now,
                reason[:1000] if reason else None,
                now,
                job_id,
                *([worker_name] if worker_name is not None else []),
            ),
        )
        connection.commit()
        return cursor.rowcount == 1


def get_jobs_for_validation(
    *,
    batch_name: str | None = None,
    source_type: str | None = None,
) -> list[dict[str, Any]]:
    if source_type is not None and source_type not in SOURCE_TYPES:
        raise ValueError(f"Unsupported source type: {source_type}")
    parameters: list[object] = []
    joins = ""
    clauses = ["jobs.status != 'processing'"]
    if batch_name is not None:
        joins = """
            JOIN channel_batch_jobs AS batch_jobs ON batch_jobs.job_id = jobs.id
            JOIN channel_batches AS batches ON batches.id = batch_jobs.batch_id
        """
        clauses.append("batches.batch_name = ?")
        parameters.append(validate_batch_name(batch_name))
    if source_type is not None:
        clauses.append("jobs.source_type = ?")
        parameters.append(source_type)
    where_clause = " AND ".join(clauses)
    with link_database.connect_database() as connection:
        rows = connection.execute(
            f"""
            SELECT jobs.*
            FROM channel_jobs AS jobs
            {joins}
            WHERE {where_clause}
            ORDER BY jobs.priority ASC, jobs.created_at ASC, jobs.id ASC
            """,
            parameters,
        ).fetchall()
    return [dict(row) for row in rows]


def _job_has_preserved_history(
    connection: sqlite3.Connection,
    job: sqlite3.Row,
) -> bool:
    if str(job["status"]) not in {
        "pending_new",
        "pending_verification",
        "discovered_pending",
    }:
        return True
    historical_fields = (
        "started_at",
        "heartbeat_at",
        "completed_at",
        "resume_offset_message_id",
        "assigned_worker",
        "assigned_account",
    )
    if (
        int(job["attempt_count"] or 0) > 0
        or int(job["timeout_count"] or 0) > 0
        or int(job["history_scan_complete"] or 0) > 0
        or any(job[field] is not None for field in historical_fields)
    ):
        return True
    for table_name in (
        "channel_job_account_access",
        "channel_batch_jobs",
        "queue_workers",
    ):
        key = "current_job_id" if table_name == "queue_workers" else "job_id"
        row = connection.execute(
            f"SELECT 1 FROM {table_name} WHERE {key} = ? LIMIT 1",
            (int(job["id"]),),
        ).fetchone()
        if row is not None:
            return True
    if not _table_exists(connection, "media_files"):
        return False
    links = {
        str(job["normalized_link"]),
        str(job["original_link"]),
    }
    links.update(
        str(row["normalized_link"])
        for row in connection.execute(
            "SELECT normalized_link FROM channel_job_aliases WHERE job_id = ?",
            (int(job["id"]),),
        )
    )
    placeholders = ", ".join("?" for _ in links)
    media_query = f"channel_link IN ({placeholders})"
    media_parameters: list[object] = list(links)
    if job["entity_type"] is not None and job["entity_id"] is not None:
        media_query += " OR channel_key = ?"
        media_parameters.append(
            f"{job['entity_type']}:{int(job['entity_id'])}"
        )
    return connection.execute(
        f"SELECT 1 FROM media_files WHERE {media_query} LIMIT 1",
        media_parameters,
    ).fetchone() is not None


@retry_sqlite_busy
def cleanup_discovered_non_channel_job(
    job_id: int,
    classification: str,
    *,
    reason: str | None = None,
    allow_all_sources: bool = False,
) -> NonChannelCleanupResult:
    """Delete an untouched discovery row or preserve history by excluding it."""
    if classification not in CONFIRMED_NON_CHANNEL_CLASSIFICATIONS:
        raise ValueError(
            "Only a confirmed group, bot, or user may be cleaned."
        )
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        job = connection.execute(
            "SELECT * FROM channel_jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
        if job is None:
            connection.commit()
            return NonChannelCleanupResult("missing", job_id)
        if not allow_all_sources and str(job["source_type"]) != "message_discovery":
            connection.commit()
            return NonChannelCleanupResult("out_of_scope", job_id)
        if str(job["status"]) == "excluded_non_channel":
            connection.commit()
            return NonChannelCleanupResult("already_excluded", job_id)

        now = utc_now_text()
        has_history = _job_has_preserved_history(connection, job)
        if not has_history:
            connection.execute("DELETE FROM channel_jobs WHERE id = ?", (job_id,))
            action = "deleted"
        else:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'excluded_non_channel',
                    target_classification = ?, validation_reason = ?,
                    validated_at = ?, assigned_worker = NULL,
                    assigned_account = NULL, preferred_account = NULL,
                    heartbeat_at = ?, last_error = ?, updated_at = ?
                WHERE id = ?
                """,
                (
                    classification,
                    reason[:1000] if reason else None,
                    now,
                    now,
                    reason[:1000] if reason else None,
                    now,
                    job_id,
                ),
            )
            action = "excluded"
        connection.execute(
            """
            INSERT INTO discovery_statistics (
                statistic_name, total, updated_at
            ) VALUES ('previously_discovered_non_channels_cleaned', 1, ?)
            ON CONFLICT(statistic_name) DO UPDATE SET
                total = total + 1, updated_at = excluded.updated_at
            """,
            (now,),
        )
        connection.commit()
        return NonChannelCleanupResult(action, job_id)
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def _media_checkpoint_count_for_jobs(
    connection: sqlite3.Connection,
    jobs: list[sqlite3.Row],
) -> int:
    if not jobs or not _table_exists(connection, "media_files"):
        return 0
    links: set[str] = set()
    channel_keys: set[str] = set()
    for job in jobs:
        links.add(str(job["normalized_link"]))
        links.add(str(job["original_link"]))
        if job["entity_type"] is not None and job["entity_id"] is not None:
            channel_keys.add(
                f"{job['entity_type']}:{int(job['entity_id'])}"
            )
        links.update(
            str(row["normalized_link"])
            for row in connection.execute(
                """
                SELECT normalized_link FROM channel_job_aliases
                WHERE job_id = ?
                """,
                (int(job["id"]),),
            )
        )
    return sum(
        1
        for row in connection.execute(
            "SELECT channel_key, channel_link FROM media_files"
        )
        if str(row["channel_key"]) in channel_keys
        or str(row["channel_link"]) in links
    )


@retry_sqlite_busy
def repair_manual_input_filter_scope(
    batch_name: str,
) -> InputFilterRepairResult:
    """Restore only manually supplied jobs excluded by the old policy."""
    normalized_batch_name = validate_batch_name(batch_name)
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        batch = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        if batch is None:
            raise ValueError(f"Unknown batch: {normalized_batch_name}")
        rows = connection.execute(
            """
            SELECT jobs.*
            FROM channel_batch_jobs AS batch_jobs
            JOIN channel_jobs AS jobs ON jobs.id = batch_jobs.job_id
            WHERE batch_jobs.batch_id = ?
            ORDER BY batch_jobs.input_order, jobs.id
            """,
            (int(batch["id"]),),
        ).fetchall()
        manual_rows = [
            row
            for row in rows
            if source_allows_any_telegram_target(str(row["source_type"]))
        ]
        restorable = [
            row
            for row in manual_rows
            if str(row["status"]) == "excluded_non_channel"
        ]
        discovered_excluded = sum(
            1
            for row in rows
            if str(row["source_type"]) == "message_discovery"
            and str(row["status"]) == "excluded_non_channel"
        )
        completed_unchanged = sum(
            1
            for row in manual_rows
            if str(row["status"]) in COMPLETE_STATUSES
        )
        timeout_unchanged = sum(
            1
            for row in manual_rows
            if str(row["status"]) == "timeout_incomplete"
        )
        media_before = _media_checkpoint_count_for_jobs(
            connection,
            restorable,
        )
        now = utc_now_text()
        restored = 0
        for row in restorable:
            restored_status = (
                "pending_verification"
                if str(row["source_type"]) == "scraped_file"
                else "pending_new"
            )
            cursor = connection.execute(
                """
                UPDATE channel_jobs
                SET status = ?, updated_at = ?
                WHERE id = ? AND status = 'excluded_non_channel'
                """,
                (restored_status, now, int(row["id"])),
            )
            restored += int(cursor.rowcount == 1)
        media_after = _media_checkpoint_count_for_jobs(
            connection,
            restorable,
        )
        if media_after != media_before:
            raise RuntimeError(
                "Media checkpoint preservation check failed; repair rolled back."
            )
        connection.commit()
        return InputFilterRepairResult(
            manual_batch_jobs_examined=len(manual_rows),
            manual_excluded_jobs_restored=restored,
            discovered_excluded_jobs_unchanged=discovered_excluded,
            completed_jobs_unchanged=completed_unchanged,
            timeout_jobs_unchanged=timeout_unchanged,
            media_checkpoint_rows_preserved=media_after,
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_job(job_id: int) -> dict[str, Any] | None:
    with link_database.connect_database() as connection:
        row = connection.execute(
            "SELECT * FROM channel_jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
    return dict(row) if row is not None else None


def get_job_for_link(link: str) -> dict[str, Any] | None:
    normalized_link = normalize_telegram_link(link)
    if normalized_link is None:
        return None
    with link_database.connect_database() as connection:
        row = _get_job_for_normalized_link(connection, normalized_link)
    return dict(row) if row is not None else None


@retry_sqlite_busy
def ensure_batch(batch_name: str) -> int:
    normalized_batch_name = validate_batch_name(batch_name)
    now = utc_now_text()
    with link_database.connect_database() as connection:
        connection.execute(
            """
            INSERT INTO channel_batches (
                batch_name, created_at, updated_at
            ) VALUES (?, ?, ?)
            ON CONFLICT(batch_name) DO UPDATE SET updated_at = excluded.updated_at
            """,
            (normalized_batch_name, now, now),
        )
        row = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        connection.commit()
    assert row is not None
    return int(row["id"])


@retry_sqlite_busy
def associate_job_with_batch(
    batch_name: str,
    job_id: int,
    input_order: int,
    *,
    status_at_import: str | None = None,
) -> BatchAssociationResult:
    normalized_batch_name = validate_batch_name(batch_name)
    if input_order <= 0:
        raise ValueError("Batch input_order must be greater than zero.")
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        job = connection.execute(
            "SELECT status FROM channel_jobs WHERE id = ?",
            (job_id,),
        ).fetchone()
        if job is None:
            raise ValueError(f"Channel job {job_id} does not exist.")
        import_status = status_at_import or str(job["status"])
        if import_status not in JOB_STATUSES:
            raise ValueError(f"Unsupported batch import status: {import_status}")
        now = utc_now_text()
        connection.execute(
            """
            INSERT INTO channel_batches (
                batch_name, created_at, updated_at
            ) VALUES (?, ?, ?)
            ON CONFLICT(batch_name) DO UPDATE SET updated_at = excluded.updated_at
            """,
            (normalized_batch_name, now, now),
        )
        batch = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        assert batch is not None
        batch_id = int(batch["id"])
        existing = connection.execute(
            """
            SELECT input_order FROM channel_batch_jobs
            WHERE batch_id = ? AND job_id = ?
            """,
            (batch_id, job_id),
        ).fetchone()
        if existing is not None:
            connection.commit()
            return BatchAssociationResult(
                batch_id,
                job_id,
                int(existing["input_order"]),
                False,
            )
        order_owner = connection.execute(
            """
            SELECT job_id FROM channel_batch_jobs
            WHERE batch_id = ? AND input_order = ?
            """,
            (batch_id, input_order),
        ).fetchone()
        if order_owner is not None:
            raise ValueError(
                f"Batch {normalized_batch_name!r} input_order {input_order} "
                "is already associated with another job."
            )
        connection.execute(
            """
            INSERT INTO channel_batch_jobs (
                batch_id, job_id, input_order, status_at_import, associated_at
            ) VALUES (?, ?, ?, ?, ?)
            """,
            (batch_id, job_id, input_order, import_status, now),
        )
        connection.commit()
        return BatchAssociationResult(
            batch_id, job_id, input_order, True
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_batch_jobs(batch_name: str) -> list[dict[str, Any]]:
    normalized_batch_name = validate_batch_name(batch_name)
    with link_database.connect_database() as connection:
        batch = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        if batch is None:
            raise ValueError(f"Unknown batch: {normalized_batch_name}")
        rows = connection.execute(
            """
            SELECT batch_jobs.input_order,
                   batch_jobs.status_at_import,
                   batch_jobs.associated_at,
                   jobs.*
            FROM channel_batch_jobs AS batch_jobs
            JOIN channel_jobs AS jobs ON jobs.id = batch_jobs.job_id
            WHERE batch_jobs.batch_id = ?
            ORDER BY batch_jobs.input_order ASC, jobs.id ASC
            """,
            (int(batch["id"]),),
        ).fetchall()
    return [dict(row) for row in rows]


def get_batch_job_count(batch_name: str) -> int:
    return len(get_batch_jobs(batch_name))


def get_batch_statistics(batch_name: str) -> dict[str, Any]:
    rows = get_batch_jobs(batch_name)
    status_counts = {status: 0 for status in JOB_STATUSES}
    already_completed = 0
    for row in rows:
        status_counts[str(row["status"])] += 1
        already_completed += int(
            str(row["status_at_import"]) in COMPLETE_STATUSES
        )
    total = len(rows)
    excluded = status_counts["excluded_non_channel"]
    manual_rows = [
        row
        for row in rows
        if source_allows_any_telegram_target(str(row["source_type"]))
    ]
    eligible_rows = [row for row in rows if job_is_attempt_eligible(row)]
    broadcast_channels = sum(
        1
        for row in rows
        if str(row["target_classification"]) == "broadcast_channel"
    )
    eligible_pending = sum(
        1
        for row in eligible_rows
        if str(row["status"])
        in {"pending_new", "pending_verification", "discovered_pending"}
    )
    validation_pending = sum(
        1
        for row in rows
        if str(row["source_type"]) == "message_discovery"
        and str(row["target_classification"])
        not in DISCOVERED_ACCEPTED_CLASSIFICATIONS
        and str(row["status"]) in CLAIMABLE_STATUSES
    )
    eligible_completed = sum(
        1
        for row in eligible_rows
        if str(row["status"]) in COMPLETE_STATUSES
    )
    attempted_jobs = sum(
        1
        for row in manual_rows
        if int(row["attempt_count"] or 0) > 0
        or str(row["status"])
        in {
            "processing",
            "timeout_incomplete",
            "fully_completed",
            "verified_completed",
            "failed",
            "inaccessible",
        }
    )
    return {
        "batch_name": validate_batch_name(batch_name),
        "total": total,
        "total_imported": total,
        "input_jobs": len(manual_rows),
        "attempted_jobs": attempted_jobs,
        "completed_jobs": eligible_completed,
        "broadcast_channels": broadcast_channels,
        "excluded_non_channels": excluded,
        "manual_excluded_jobs": sum(
            1
            for row in manual_rows
            if str(row["status"]) == "excluded_non_channel"
        ),
        "discovery_excluded_jobs": sum(
            1
            for row in rows
            if str(row["source_type"]) == "message_discovery"
            and str(row["status"]) == "excluded_non_channel"
        ),
        "eligible_channels": len(eligible_rows),
        "eligible_channels_pending": eligible_pending,
        "validation_pending": validation_pending,
        "pending": sum(
            1
            for row in eligible_rows
            if str(row["status"])
            in {"pending_new", "pending_verification", "discovered_pending"}
        ),
        "processing": sum(
            str(row["status"]) == "processing" for row in eligible_rows
        ),
        "fully_completed": eligible_completed,
        "timeout_incomplete": sum(
            str(row["status"]) == "timeout_incomplete"
            for row in eligible_rows
        ),
        "failed": sum(
            str(row["status"]) == "failed" for row in eligible_rows
        ),
        "inaccessible": sum(
            str(row["status"]) == "inaccessible" for row in eligible_rows
        ),
        "already_completed_before_import": already_completed,
        "percentage_complete": (
            (eligible_completed / len(eligible_rows)) * 100.0
            if eligible_rows
            else (0.0 if validation_pending else 100.0)
        ),
    }


@retry_sqlite_busy
def begin_batch_run(batch_name: str) -> None:
    """Start or resume one batch wall-clock run without resetting its jobs."""
    normalized_batch_name = validate_batch_name(batch_name)
    now = utc_now_text()
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        batch = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        if batch is None:
            raise ValueError(f"Unknown batch: {normalized_batch_name}")
        connection.execute(
            """
            INSERT INTO channel_batch_runs (
                batch_id, state, started_at, finished_at, updated_at
            ) VALUES (?, 'running', ?, NULL, ?)
            ON CONFLICT(batch_id) DO UPDATE SET
                state = CASE
                    WHEN channel_batch_runs.state IN (
                        'complete', 'complete_with_exceptions'
                    ) THEN channel_batch_runs.state
                    ELSE 'running'
                END,
                finished_at = CASE
                    WHEN channel_batch_runs.state IN (
                        'complete', 'complete_with_exceptions'
                    ) THEN channel_batch_runs.finished_at
                    ELSE NULL
                END,
                updated_at = excluded.updated_at
            """,
            (int(batch["id"]), now, now),
        )
        connection.commit()
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def stop_batch_run(batch_name: str) -> bool:
    """Record an operator stop while retaining the original start time."""
    normalized_batch_name = validate_batch_name(batch_name)
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_batch_runs
            SET state = 'stopped', updated_at = ?
            WHERE batch_id = (
                SELECT id FROM channel_batches WHERE batch_name = ?
            )
              AND state NOT IN ('complete', 'complete_with_exceptions')
            """,
            (now, normalized_batch_name),
        )
        connection.commit()
        return cursor.rowcount == 1


@retry_sqlite_busy
def finalize_batch_run(batch_name: str, state: str) -> bool:
    """Atomically let only one worker finalize and announce a terminal batch."""
    if state not in {"complete", "complete_with_exceptions"}:
        raise ValueError("Batch final state must be terminal.")
    normalized_batch_name = validate_batch_name(batch_name)
    now = utc_now_text()
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            """
            UPDATE channel_batch_runs
            SET state = ?, finished_at = COALESCE(finished_at, ?),
                updated_at = ?
            WHERE batch_id = (
                SELECT id FROM channel_batches WHERE batch_name = ?
            )
              AND state NOT IN ('complete', 'complete_with_exceptions')
            """,
            (state, now, now, normalized_batch_name),
        )
        connection.commit()
        return cursor.rowcount == 1


def get_batch_lifecycle(
    batch_name: str,
    *,
    retry_failed: bool = False,
) -> dict[str, Any]:
    """Return a link-free authoritative running/terminal batch snapshot."""
    normalized_batch_name = validate_batch_name(batch_name)
    with link_database.connect_database() as connection:
        batch = connection.execute(
            "SELECT id FROM channel_batches WHERE batch_name = ?",
            (normalized_batch_name,),
        ).fetchone()
        if batch is None:
            raise ValueError(f"Unknown batch: {normalized_batch_name}")
        rows = connection.execute(
            """
            SELECT jobs.status, jobs.source_type,
                   jobs.target_classification,
                   SUM(CASE WHEN jobs.attempt_count > 0 THEN 1 ELSE 0 END)
                       AS attempted,
                   COUNT(*) AS total
            FROM channel_batch_jobs AS batch_jobs
            JOIN channel_jobs AS jobs ON jobs.id = batch_jobs.job_id
            WHERE batch_jobs.batch_id = ?
            GROUP BY jobs.status, jobs.source_type,
                     jobs.target_classification
            """,
            (int(batch["id"]),),
        ).fetchall()
        run = connection.execute(
            """
            SELECT state, started_at, finished_at
            FROM channel_batch_runs WHERE batch_id = ?
            """,
            (int(batch["id"]),),
        ).fetchone()

    counts = {status: 0 for status in JOB_STATUSES}
    broadcast_channels = 0
    eligible_completed = 0
    eligible_channels_pending = 0
    validation_pending = 0
    eligible_jobs = 0
    manual_input_jobs = 0
    attempted_jobs = 0
    eligible_status_counts = {status: 0 for status in JOB_STATUSES}
    for row in rows:
        status = str(row["status"])
        total_for_row = int(row["total"])
        classification = row["target_classification"]
        source_type = str(row["source_type"])
        counts[status] += total_for_row
        if classification == "broadcast_channel":
            broadcast_channels += total_for_row
        if source_allows_any_telegram_target(source_type):
            manual_input_jobs += total_for_row
            attempted_jobs += int(row["attempted"] or 0)
        eligible = source_allows_any_telegram_target(source_type) or (
            source_type == "message_discovery"
            and classification == "broadcast_channel"
        )
        if eligible:
            eligible_jobs += total_for_row
            eligible_status_counts[status] += total_for_row
            if status in {
                "pending_new",
                "pending_verification",
                "discovered_pending",
            }:
                eligible_channels_pending += total_for_row
            if status in COMPLETE_STATUSES:
                eligible_completed += total_for_row
        elif source_type == "message_discovery":
            if status in CLAIMABLE_STATUSES:
                validation_pending += total_for_row
    total = sum(counts.values())
    excluded = counts["excluded_non_channel"]
    pending = sum(
        eligible_status_counts[status]
        for status in (
            "pending_new",
            "pending_verification",
            "discovered_pending",
        )
    )
    retryable_remaining = (
        eligible_status_counts["failed"] if retry_failed else 0
    )
    permanent_failed = (
        0 if retry_failed else eligible_status_counts["failed"]
    )
    automatic_work_remaining = (
        pending
        + eligible_status_counts["processing"]
        + eligible_status_counts["timeout_incomplete"]
        + retryable_remaining
    )
    if automatic_work_remaining:
        state = "running"
    elif (
        eligible_completed == eligible_jobs
        and validation_pending == 0
    ):
        state = "complete"
    else:
        state = "complete_with_exceptions"

    started_at = str(run["started_at"]) if run is not None else None
    finished_at = (
        str(run["finished_at"])
        if run is not None and run["finished_at"] is not None
        else None
    )
    elapsed_seconds = 0.0
    if started_at is not None:
        try:
            started = datetime.fromisoformat(started_at)
            ended = (
                datetime.fromisoformat(finished_at)
                if finished_at is not None
                else datetime.now(timezone.utc)
            )
            elapsed_seconds = max(0.0, (ended - started).total_seconds())
        except ValueError:
            elapsed_seconds = 0.0

    return {
        "batch_name": normalized_batch_name,
        "state": state,
        "recorded_run_state": str(run["state"]) if run is not None else None,
        "total": total,
        "total_imported": total,
        "input_jobs": manual_input_jobs,
        "attempted_jobs": attempted_jobs,
        "completed_jobs": eligible_completed,
        "eligible_channels": eligible_jobs,
        "excluded_non_channels": excluded,
        "broadcast_channels": broadcast_channels,
        "eligible_channels_pending": eligible_channels_pending,
        "validation_pending": validation_pending,
        "pending": pending,
        "pending_new": counts["pending_new"],
        "pending_verification": counts["pending_verification"],
        "processing": eligible_status_counts["processing"],
        "fully_completed": eligible_status_counts["fully_completed"],
        "verified_completed": eligible_status_counts["verified_completed"],
        "complete_count": eligible_completed,
        "timeout_incomplete": eligible_status_counts["timeout_incomplete"],
        "failed": eligible_status_counts["failed"],
        "permanent_failed": permanent_failed,
        "retryable_remaining": retryable_remaining,
        "inaccessible": eligible_status_counts["inaccessible"],
        "percentage_complete": (
            (eligible_completed / eligible_jobs) * 100.0
            if eligible_jobs
            else (0.0 if validation_pending else 100.0)
        ),
        "started_at": started_at,
        "finished_at": finished_at,
        "elapsed_seconds": elapsed_seconds,
    }


def get_batch_worker_statuses(batch_name: str) -> list[dict[str, Any]]:
    normalized_batch_name = validate_batch_name(batch_name)
    return [
        worker
        for worker in get_worker_statuses()
        if worker["batch_name"] == normalized_batch_name
    ]


def get_batch_links_for_export(
    batch_name: str,
    *,
    statuses: tuple[str, ...],
) -> list[str]:
    if any(status not in JOB_STATUSES for status in statuses):
        raise ValueError("Unsupported batch export status.")
    rows = get_batch_jobs(batch_name)
    allowed = set(statuses)
    if "excluded_non_channel" in allowed:
        return [
            f"{row['normalized_link']}\t{row['target_classification']}"
            for row in rows
            if str(row["status"]) == "excluded_non_channel"
            and not str(row["normalized_link"]).removeprefix(
                "https://t.me/"
            ).startswith("+")
            and not str(row["normalized_link"]).casefold().startswith(
                "https://t.me/joinchat/"
            )
        ]
    return [
        str(row["normalized_link"])
        for row in rows
        if str(row["status"]) in allowed
        and job_is_attempt_eligible(row)
    ]


def get_channel_job_statistics() -> dict[str, Any]:
    counts = {status: 0 for status in JOB_STATUSES}
    with link_database.connect_database() as connection:
        rows = connection.execute(
            """
            SELECT status, COUNT(*) AS total
            FROM channel_jobs
            GROUP BY status
            """
        ).fetchall()
        account_rows = connection.execute(
            """
            SELECT assigned_account, COUNT(*) AS total
            FROM channel_jobs
            WHERE status = 'processing'
            GROUP BY assigned_account
            """
        ).fetchall()
        classification_rows = connection.execute(
            """
            SELECT source_type, target_classification, status,
                   SUM(CASE WHEN attempt_count > 0 THEN 1 ELSE 0 END)
                       AS attempted,
                   COUNT(*) AS total
            FROM channel_jobs
            GROUP BY source_type, target_classification, status
            """
        ).fetchall()

    for row in rows:
        counts[str(row["status"])] = int(row["total"])
    total = sum(counts.values())
    complete = sum(counts[status] for status in COMPLETE_STATUSES)
    excluded = counts["excluded_non_channel"]
    validation = {
        "broadcast_channels_accepted": 0,
        "groups_supergroups_excluded": 0,
        "bots_excluded": 0,
        "users_excluded": 0,
        "invalid_unresolved_targets": 0,
        "eligible_channels_pending": 0,
        "eligible_channels_completed": 0,
    }
    manual = {
        "input_jobs": 0,
        "attempted_jobs": 0,
        "completed_jobs": 0,
        "pending_jobs": 0,
        "processing_jobs": 0,
        "inaccessible_jobs": 0,
        "failed_jobs": 0,
        "timeout_resumable_jobs": 0,
    }
    for row in classification_rows:
        classification = row["target_classification"]
        status = str(row["status"])
        source_type = str(row["source_type"])
        row_total = int(row["total"])
        if source_allows_any_telegram_target(source_type):
            manual["input_jobs"] += row_total
            manual["attempted_jobs"] += int(row["attempted"] or 0)
            if status in COMPLETE_STATUSES:
                manual["completed_jobs"] += row_total
            elif status in {
                "pending_new",
                "pending_verification",
                "discovered_pending",
            }:
                manual["pending_jobs"] += row_total
            elif status == "processing":
                manual["processing_jobs"] += row_total
            elif status == "timeout_incomplete":
                manual["timeout_resumable_jobs"] += row_total
            elif status == "inaccessible":
                manual["inaccessible_jobs"] += row_total
            elif status == "failed":
                manual["failed_jobs"] += row_total
        if classification == "broadcast_channel":
            validation["broadcast_channels_accepted"] += row_total
        if (
            source_allows_any_telegram_target(source_type)
            or (
                source_type == "message_discovery"
                and classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS
            )
        ):
            if status in {
                "pending_new",
                "pending_verification",
                "discovered_pending",
            }:
                validation["eligible_channels_pending"] += row_total
            elif status in COMPLETE_STATUSES:
                validation["eligible_channels_completed"] += row_total
        if (
            source_type == "message_discovery"
            and classification in {"supergroup", "basic_group"}
        ):
            validation["groups_supergroups_excluded"] += row_total
        elif source_type == "message_discovery" and classification == "bot":
            validation["bots_excluded"] += row_total
        elif source_type == "message_discovery" and classification == "user":
            validation["users_excluded"] += row_total
        elif classification in {"invalid", "unresolved", "inaccessible"}:
            validation["invalid_unresolved_targets"] += row_total
    account_counts = {account: 0 for account in CONFIGURED_ACCOUNTS}
    for row in account_rows:
        account = row["assigned_account"]
        if account in account_counts:
            account_counts[str(account)] = int(row["total"])
    return {
        "statuses": counts,
        "total": total,
        "complete": complete,
        "excluded": excluded,
        "unfinished": total - complete - excluded,
        "processing_by_account": account_counts,
        "manual": manual,
        "validation": validation,
    }


@retry_sqlite_busy
def record_discovery_statistics(counts: dict[str, int]) -> None:
    """Atomically add non-sensitive discovery diagnostic counters."""
    updates = {
        name: int(counts.get(name, 0))
        for name in DISCOVERY_STATISTICS
        if int(counts.get(name, 0)) > 0
    }
    if not updates:
        return
    now = utc_now_text()
    with link_database.connect_database() as connection:
        for name, increment in updates.items():
            connection.execute(
                """
                INSERT INTO discovery_statistics (
                    statistic_name, total, updated_at
                )
                VALUES (?, ?, ?)
                ON CONFLICT(statistic_name) DO UPDATE SET
                    total = total + excluded.total,
                    updated_at = excluded.updated_at
                """,
                (name, increment, now),
            )
        connection.commit()


def get_discovery_statistics() -> dict[str, int]:
    counts = {name: 0 for name in DISCOVERY_STATISTICS}
    with link_database.connect_database() as connection:
        rows = connection.execute(
            """
            SELECT statistic_name, total
            FROM discovery_statistics
            """
        ).fetchall()
    for row in rows:
        name = str(row["statistic_name"])
        if name in counts:
            counts[name] = int(row["total"])
    return counts


@retry_sqlite_busy
def defer_discovery_resolution_candidate(
    link: str,
    *,
    source_channel_link: str,
    source_message_id: int,
    error_message: str | None = None,
    retry_after_seconds: float = 300.0,
) -> bool:
    normalized_link = normalize_telegram_link(link)
    normalized_source = normalize_telegram_link(source_channel_link)
    if normalized_link is None or normalized_source is None:
        return False
    now_datetime = datetime.now(timezone.utc)
    now = now_datetime.isoformat()
    next_attempt_at = (
        now_datetime
        + timedelta(seconds=max(0.0, retry_after_seconds))
    ).isoformat()
    with link_database.connect_database() as connection:
        connection.execute(
            """
            INSERT INTO discovery_resolution_backlog (
                normalized_link, source_channel_link, source_message_id,
                attempt_count, last_error, next_attempt_at,
                created_at, updated_at
            ) VALUES (?, ?, ?, 1, ?, ?, ?, ?)
            ON CONFLICT(normalized_link) DO UPDATE SET
                source_channel_link = excluded.source_channel_link,
                source_message_id = excluded.source_message_id,
                attempt_count = attempt_count + 1,
                last_error = excluded.last_error,
                next_attempt_at = excluded.next_attempt_at,
                updated_at = excluded.updated_at
            """,
            (
                normalized_link,
                normalized_source,
                int(source_message_id),
                error_message[:1000] if error_message else None,
                next_attempt_at,
                now,
                now,
            ),
        )
        connection.commit()
    return True


def get_due_discovery_resolution_candidates(
    limit: int = 100,
) -> list[dict[str, Any]]:
    safe_limit = max(1, min(int(limit), 1000))
    connection = link_database.connect_database()
    try:
        rows = connection.execute(
            """
            SELECT normalized_link, source_channel_link, source_message_id,
                   attempt_count
            FROM discovery_resolution_backlog
            WHERE next_attempt_at <= ?
            ORDER BY next_attempt_at, updated_at, normalized_link
            LIMIT ?
            """,
            (utc_now_text(), safe_limit),
        ).fetchall()
    except sqlite3.OperationalError as error:
        if "no such table" not in str(error).casefold():
            raise
        return []
    finally:
        connection.close()
    return [dict(row) for row in rows]


@retry_sqlite_busy
def remove_discovery_resolution_candidates(links: list[str]) -> int:
    normalized_links = list(
        dict.fromkeys(
            normalized
            for link in links
            if (normalized := normalize_telegram_link(link)) is not None
        )
    )
    if not normalized_links:
        return 0
    placeholders = ", ".join("?" for _ in normalized_links)
    with link_database.connect_database() as connection:
        cursor = connection.execute(
            f"""
            DELETE FROM discovery_resolution_backlog
            WHERE normalized_link IN ({placeholders})
            """,
            normalized_links,
        )
        connection.commit()
        return int(cursor.rowcount)


def get_links_for_export(
    *,
    statuses: tuple[str, ...] = (),
    source_types: tuple[str, ...] = (),
    discovered_only: bool = False,
    excluded_only: bool = False,
) -> list[str]:
    if discovered_only and excluded_only:
        raise ValueError("Discovery and exclusion exports are mutually exclusive.")
    clauses: list[str] = []
    parameters: list[object] = []
    if statuses:
        clauses.append(
            f"status IN ({', '.join('?' for _ in statuses)})"
        )
        parameters.extend(statuses)
    if source_types:
        clauses.append(
            f"source_type IN ({', '.join('?' for _ in source_types)})"
        )
        parameters.extend(source_types)
    if discovered_only:
        clauses.append(
            "source_type = 'message_discovery' "
            "AND discovery_classification IN ("
            "'broadcast_channel', 'supergroup', 'basic_group')"
        )
    elif excluded_only:
        clauses.append("status = 'excluded_non_channel'")
    elif statuses or source_types:
        clauses.append(
            "(source_type != 'message_discovery' "
            "OR target_classification IN ("
            "'broadcast_channel', 'supergroup', 'basic_group'))"
        )
    where_clause = " AND ".join(clauses) if clauses else "1 = 1"
    with link_database.connect_database() as connection:
        rows = connection.execute(
            f"""
            SELECT normalized_link, target_classification
            FROM channel_jobs
            WHERE {where_clause}
            ORDER BY normalized_link COLLATE NOCASE ASC, id ASC
            """,
            tuple(parameters),
        ).fetchall()
    if excluded_only:
        values = []
        for row in rows:
            normalized_link = str(row["normalized_link"])
            path = normalized_link.removeprefix("https://t.me/")
            if path.startswith("+") or path.casefold().startswith("joinchat/"):
                continue
            values.append(
                f"{normalized_link}\t{row['target_classification'] or 'unknown'}"
            )
        return list(dict.fromkeys(values))
    return list(dict.fromkeys(str(row["normalized_link"]) for row in rows))
