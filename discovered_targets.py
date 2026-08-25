from __future__ import annotations

import asyncio
import sqlite3
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any

from telethon.errors import (
    ChannelBannedError,
    ChannelPrivateError,
    ChannelsTooMuchError,
    ChatAdminInviteRequiredError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    InviteRequestSentError,
    UserAlreadyParticipantError,
    UserBannedInChannelError,
    UserChannelsTooMuchError,
)
from telethon.tl.functions.channels import JoinChannelRequest
from telethon.tl.functions.messages import (
    CheckChatInviteRequest,
    ImportChatInviteRequest,
)

import link_database
from channel_jobs import COMPLETE_STATUSES, migrate_channel_jobs_database
from channel_validator import (
    DISCOVERED_ACCEPTED_CLASSIFICATIONS,
    ChannelValidationResult,
    private_invite_hash,
    validate_channel_target,
    validate_invite_result,
    validate_resolved_entity,
)
from link_database import normalize_telegram_link, retry_sqlite_busy, utc_now_text


ACCESSIBLE_JOIN_STATUSES = frozenset(
    {
        "already_member",
        "readable_without_join",
        "joined",
        "joined_after_approval",
    }
)
TERMINAL_JOIN_FAILURE_STATUSES = frozenset(
    {
        "join_failed",
        "invite_expired",
        "invite_invalid",
        "private_no_invite",
        "user_banned",
        "membership_limit",
        "payment_required",
        "inaccessible",
    }
)
EXCLUDED_JOIN_STATUSES = frozenset(
    {"excluded_bot", "excluded_user", "excluded_service_link"}
)


@dataclass(frozen=True)
class DiscoveryRecordResult:
    target_id: int
    inserted: bool
    accepted: bool
    entity_duplicate: bool
    scrape_job_id: int | None


@dataclass(frozen=True)
class JoinProcessResult:
    target_id: int | None
    status: str | None
    scrape_job_id: int | None = None
    worked: bool = False


_JOIN_LOCK = asyncio.Lock()


def _now(value: datetime | None = None) -> datetime:
    return value or datetime.now(timezone.utc)


def _time_text(value: datetime) -> str:
    return value.astimezone(timezone.utc).isoformat()


def _is_type(value: Any, *names: str) -> bool:
    return type(value).__name__.casefold() in {name.casefold() for name in names}


def _safe_error_code(error: BaseException | str | None) -> str | None:
    if error is None:
        return None
    if isinstance(error, BaseException):
        return type(error).__name__[:200]
    return str(error).replace("\t", " ").replace("\r", " ").replace("\n", " ")[:200]


def _find_job_for_target(
    connection: sqlite3.Connection,
    normalized_link: str,
    entity_type: str | None,
    entity_id: int | None,
) -> sqlite3.Row | None:
    if entity_type is not None and entity_id is not None:
        row = connection.execute(
            """
            SELECT * FROM channel_jobs
            WHERE entity_type = ? AND entity_id = ?
            LIMIT 1
            """,
            (entity_type, entity_id),
        ).fetchone()
        if row is not None:
            return row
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


def _ensure_scrape_job(
    connection: sqlite3.Connection,
    target: sqlite3.Row,
    *,
    entity_type: str | None,
    entity_id: int | None,
    title: str | None,
) -> int:
    normalized_link = str(target["normalized_link"])
    classification = str(target["target_classification"])
    job = _find_job_for_target(
        connection,
        normalized_link,
        entity_type,
        entity_id,
    )
    now = utc_now_text()
    if job is None:
        source_link = None
        source_job_id = target["discovered_from_job"]
        if source_job_id is not None:
            source = connection.execute(
                "SELECT normalized_link FROM channel_jobs WHERE id = ?",
                (int(source_job_id),),
            ).fetchone()
            source_link = str(source[0]) if source is not None else None
        cursor = connection.execute(
            """
            INSERT INTO channel_jobs (
                normalized_link, original_link, source_type, status,
                priority, entity_type, entity_id, channel_title,
                source_channel_link, source_message_id, discovered_at,
                discovery_classification, target_classification,
                validated_at, created_at, updated_at
            ) VALUES (
                ?, ?, 'message_discovery', 'discovered_pending',
                40, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?
            )
            """,
            (
                normalized_link,
                normalized_link,
                entity_type,
                entity_id,
                title,
                source_link,
                target["discovered_from_message_id"],
                target["first_discovered_at"],
                classification,
                classification,
                now,
                now,
                now,
            ),
        )
        return int(cursor.lastrowid)

    job_id = int(job["id"])
    if str(job["normalized_link"]) != normalized_link:
        connection.execute(
            """
            INSERT OR IGNORE INTO channel_job_aliases (
                normalized_link, original_link, job_id, created_at
            ) VALUES (?, ?, ?, ?)
            """,
            (normalized_link, normalized_link, job_id, now),
        )
    next_status = str(job["status"])
    if (
        str(job["source_type"]) == "message_discovery"
        and next_status in {"excluded_non_channel", "inaccessible"}
    ):
        next_status = "discovered_pending"
    connection.execute(
        """
        UPDATE channel_jobs
        SET status = ?,
            entity_type = COALESCE(entity_type, ?),
            entity_id = COALESCE(entity_id, ?),
            channel_title = COALESCE(channel_title, ?),
            discovery_classification = CASE
                WHEN source_type = 'message_discovery' THEN ?
                ELSE discovery_classification
            END,
            target_classification = CASE
                WHEN source_type = 'message_discovery' THEN ?
                ELSE target_classification
            END,
            validation_reason = NULL,
            validated_at = ?, updated_at = ?
        WHERE id = ?
        """,
        (
            next_status,
            entity_type,
            entity_id,
            title,
            classification,
            classification,
            now,
            now,
            job_id,
        ),
    )
    return job_id


@retry_sqlite_busy
def record_discovered_target(
    link: str,
    classification: str,
    *,
    entity_type: str | None = None,
    entity_id: int | None = None,
    discovered_from_job: int | None = None,
    discovered_from_message_id: int | None = None,
    join_status: str = "discovered_new",
    accepted: bool | None = None,
    first_discovered_at: str | None = None,
) -> DiscoveryRecordResult | None:
    """Persist first discovery order and deduplicate by link and entity."""
    migrate_channel_jobs_database()
    normalized_link = normalize_telegram_link(link)
    if normalized_link is None:
        return None
    is_accepted = (
        classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS
        if accepted is None
        else bool(accepted)
    )
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        existing = connection.execute(
            "SELECT * FROM discovered_targets WHERE normalized_link = ?",
            (normalized_link,),
        ).fetchone()
        if existing is not None:
            connection.commit()
            return DiscoveryRecordResult(
                int(existing["id"]),
                False,
                bool(existing["accepted"]),
                False,
                int(existing["scrape_job_id"])
                if existing["scrape_job_id"] is not None
                else None,
            )
        if entity_type is not None and entity_id is not None:
            duplicate = connection.execute(
                """
                SELECT * FROM discovered_targets
                WHERE entity_type = ? AND resolved_entity_id = ?
                LIMIT 1
                """,
                (entity_type, int(entity_id)),
            ).fetchone()
            if duplicate is not None:
                connection.commit()
                return DiscoveryRecordResult(
                    int(duplicate["id"]),
                    False,
                    bool(duplicate["accepted"]),
                    True,
                    int(duplicate["scrape_job_id"])
                    if duplicate["scrape_job_id"] is not None
                    else None,
                )
        now = utc_now_text()
        existing_job = _find_job_for_target(
            connection,
            normalized_link,
            entity_type,
            int(entity_id) if entity_id is not None else None,
        )
        scrape_job_id = (
            int(existing_job["id"]) if existing_job is not None else None
        )
        effective_join_status = join_status
        if (
            existing_job is not None
            and str(existing_job["source_type"]) != "message_discovery"
            and join_status == "join_queued"
        ):
            # A link already supplied manually remains outside the auto-join
            # queue even if it is encountered later in message discovery.
            effective_join_status = "discovered_new"
        cursor = connection.execute(
            """
            INSERT INTO discovered_targets (
                normalized_link, resolved_entity_id, entity_type,
                target_classification, accepted, discovered_from_job,
                discovered_from_message_id, first_discovered_at,
                join_status, scrape_job_id, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                normalized_link,
                int(entity_id) if entity_id is not None else None,
                entity_type,
                classification,
                int(is_accepted),
                discovered_from_job,
                discovered_from_message_id,
                first_discovered_at or now,
                effective_join_status,
                scrape_job_id,
                now,
                now,
            ),
        )
        connection.commit()
        return DiscoveryRecordResult(
            int(cursor.lastrowid), True, is_accepted, False, scrape_job_id
        )
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def get_known_discovered_links(links: list[str]) -> set[str]:
    normalized = list(
        dict.fromkeys(
            value
            for link in links
            if (value := normalize_telegram_link(link)) is not None
        )
    )
    if not normalized:
        return set()
    known: set[str] = set()
    with link_database.connect_database() as connection:
        for start in range(0, len(normalized), 500):
            chunk = normalized[start : start + 500]
            placeholders = ", ".join("?" for _ in chunk)
            rows = connection.execute(
                f"""
                SELECT normalized_link FROM discovered_targets
                WHERE normalized_link IN ({placeholders})
                """,
                chunk,
            ).fetchall()
            known.update(str(row[0]) for row in rows)
    return known


@retry_sqlite_busy
def mark_target_accessible(
    target_id: int,
    join_status: str,
    *,
    entity_type: str | None = None,
    entity_id: int | None = None,
    title: str | None = None,
    joined_at: str | None = None,
    auto_joined: bool = False,
) -> int:
    if join_status not in ACCESSIBLE_JOIN_STATUSES:
        raise ValueError(f"Not an accessible join status: {join_status}")
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        target = connection.execute(
            "SELECT * FROM discovered_targets WHERE id = ?", (target_id,)
        ).fetchone()
        if target is None:
            raise ValueError(f"Discovered target {target_id} does not exist.")
        resolved_type = entity_type or target["entity_type"]
        resolved_id = (
            entity_id
            if entity_id is not None
            else target["resolved_entity_id"]
        )
        if resolved_type is not None and resolved_id is not None:
            owner = connection.execute(
                """
                SELECT * FROM discovered_targets
                WHERE entity_type = ? AND resolved_entity_id = ? AND id <> ?
                ORDER BY id ASC LIMIT 1
                """,
                (resolved_type, int(resolved_id), target_id),
            ).fetchone()
            if owner is not None and int(owner["id"]) < target_id:
                job_id = _ensure_scrape_job(
                    connection,
                    owner,
                    entity_type=str(resolved_type),
                    entity_id=int(resolved_id),
                    title=title,
                )
                connection.execute(
                    "DELETE FROM discovered_targets WHERE id = ?",
                    (target_id,),
                )
                connection.commit()
                return job_id
            if owner is not None:
                connection.execute(
                    "DELETE FROM discovered_targets WHERE id = ?",
                    (int(owner["id"]),),
                )
        job_id = _ensure_scrape_job(
            connection,
            target,
            entity_type=resolved_type,
            entity_id=resolved_id,
            title=title,
        )
        now = utc_now_text()
        connection.execute(
            """
            UPDATE discovered_targets
            SET resolved_entity_id = COALESCE(?, resolved_entity_id),
                entity_type = COALESCE(?, entity_type),
                join_status = ?, last_checked_at = ?, last_join_error = NULL,
                requested_at = CASE WHEN ? = 'join_request_pending'
                    THEN requested_at ELSE requested_at END,
                joined_at = COALESCE(?, joined_at), scrape_job_id = ?,
                auto_joined = MAX(auto_joined, ?),
                next_check_at = NULL, next_join_attempt_at = NULL,
                updated_at = ?
            WHERE id = ?
            """,
            (
                entity_id,
                entity_type,
                join_status,
                now,
                join_status,
                joined_at,
                job_id,
                int(auto_joined),
                now,
                target_id,
            ),
        )
        connection.commit()
        return job_id
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


@retry_sqlite_busy
def update_join_status(
    target_id: int,
    join_status: str,
    *,
    error: BaseException | str | None = None,
    requested_at: str | None = None,
    next_check_at: str | None = None,
    next_join_attempt_at: str | None = None,
) -> None:
    now = utc_now_text()
    with link_database.connect_database() as connection:
        connection.execute(
            """
            UPDATE discovered_targets
            SET join_status = ?, last_checked_at = ?, last_join_error = ?,
                requested_at = COALESCE(?, requested_at),
                next_check_at = ?, next_join_attempt_at = ?, updated_at = ?
            WHERE id = ?
            """,
            (
                join_status,
                now,
                _safe_error_code(error),
                requested_at,
                next_check_at,
                next_join_attempt_at,
                now,
                target_id,
            ),
        )
        connection.commit()


@retry_sqlite_busy
def recover_interrupted_join_attempts() -> int:
    """Never blindly repeat a mutating join whose remote outcome is unknown."""
    now = utc_now_text()
    connection = link_database.connect_database()
    try:
        cursor = connection.execute(
            """
            UPDATE discovered_targets
            SET join_status = 'inaccessible',
                last_join_error = 'interrupted_join_outcome_unknown',
                next_join_attempt_at = NULL, updated_at = ?
            WHERE join_status = 'joining'
            """,
            (now,),
        )
        connection.commit()
        return int(cursor.rowcount)
    finally:
        connection.close()


async def _history_is_readable(client: Any, entity: Any) -> bool:
    try:
        await client.get_messages(entity, limit=1)
        return True
    except (ChannelPrivateError, ChatAdminInviteRequiredError, ValueError):
        return False
    except Exception:
        return False


async def persist_discovery_validation(
    client: Any,
    result: ChannelValidationResult,
    *,
    discovered_from_job: int | None,
    discovered_from_message_id: int,
    auto_join: bool,
) -> DiscoveryRecordResult | None:
    """Store a validation outcome; readable targets become scrape jobs now."""
    classification = result.classification
    if classification == "bot":
        status, accepted = "excluded_bot", False
    elif classification == "user":
        status, accepted = "excluded_user", False
    elif classification in DISCOVERED_ACCEPTED_CLASSIFICATIONS:
        status = "join_queued" if auto_join else "discovered_new"
        accepted = True
    elif classification == "invalid":
        reason = result.reason or ""
        status = (
            "invite_expired"
            if "InviteHashExpiredError" in reason
            else "invite_invalid"
            if "InviteHashInvalidError" in reason
            else "inaccessible"
        )
        accepted = False
    else:
        status, accepted = "inaccessible", False
    record = await asyncio.to_thread(
        record_discovered_target,
        result.normalized_link,
        classification,
        entity_type=result.entity_type,
        entity_id=result.entity_id,
        discovered_from_job=discovered_from_job,
        discovered_from_message_id=discovered_from_message_id,
        join_status=status,
        accepted=accepted,
    )
    if record is None or not record.accepted or record.entity_duplicate:
        return record
    if result.entity is not None and await _history_is_readable(client, result.entity):
        member = getattr(result.entity, "left", None) is False
        accessible_status = "already_member" if member else "readable_without_join"
        scrape_job_id = await asyncio.to_thread(
            mark_target_accessible,
            record.target_id,
            accessible_status,
            entity_type=result.entity_type,
            entity_id=result.entity_id,
            title=result.title,
        )
        return DiscoveryRecordResult(
            record.target_id,
            record.inserted,
            True,
            False,
            scrape_job_id,
        )
    return record


@retry_sqlite_busy
def _claim_due_target(
    *,
    auto_join: bool,
    cooldown_seconds: float,
    now: datetime | None = None,
) -> dict[str, Any] | None:
    moment = _now(now)
    now_text = _time_text(moment)
    connection = link_database.connect_database()
    try:
        connection.execute("BEGIN IMMEDIATE")
        row = connection.execute(
            """
            SELECT targets.*, rate.next_attempt_at AS global_next_attempt_at
            FROM discovered_targets AS targets
            CROSS JOIN discovery_join_rate_limit AS rate
            WHERE targets.accepted = 1
              AND (
                    (
                        targets.join_status = 'join_request_pending'
                        AND COALESCE(targets.next_check_at, '') <= ?
                    )
                 OR (
                        ?
                        AND targets.join_status IN (
                            'discovered_new', 'join_queued'
                        )
                        AND (
                            targets.scrape_job_id IS NULL
                            OR EXISTS (
                                SELECT 1 FROM channel_jobs AS queued_job
                                WHERE queued_job.id = targets.scrape_job_id
                                  AND queued_job.source_type = 'message_discovery'
                            )
                        )
                        AND COALESCE(targets.next_join_attempt_at, '') <= ?
                        AND COALESCE(rate.next_attempt_at, '') <= ?
                    )
              )
            ORDER BY CASE targets.join_status
                WHEN 'join_request_pending' THEN 0 ELSE 1 END,
                targets.id ASC
            LIMIT 1
            """,
            (now_text, int(auto_join), now_text, now_text),
        ).fetchone()
        if row is None:
            connection.commit()
            return None
        result = dict(row)
        if str(row["join_status"]) != "join_request_pending":
            next_attempt = _time_text(
                moment + timedelta(seconds=max(0.0, cooldown_seconds))
            )
            changed = connection.execute(
                """
                UPDATE discovered_targets
                SET join_status = 'joining',
                    join_attempt_count = join_attempt_count + 1,
                    last_checked_at = ?, updated_at = ?
                WHERE id = ? AND join_status IN (
                    'discovered_new', 'join_queued'
                )
                """,
                (now_text, now_text, int(row["id"])),
            )
            if changed.rowcount != 1:
                connection.rollback()
                return None
            connection.execute(
                """
                UPDATE discovery_join_rate_limit
                SET next_attempt_at = ?, updated_at = ?
                WHERE singleton = 1
                """,
                (next_attempt, now_text),
            )
            result["join_status"] = "joining"
        connection.commit()
        return result
    except BaseException:
        connection.rollback()
        raise
    finally:
        connection.close()


def _entity_from_update(update: Any) -> Any | None:
    chats = getattr(update, "chats", None) or ()
    return chats[0] if chats else None


async def _finish_pending(
    target: dict[str, Any],
    *,
    recheck_hours: float,
) -> JoinProcessResult:
    next_check = _time_text(
        datetime.now(timezone.utc) + timedelta(hours=recheck_hours)
    )
    await asyncio.to_thread(
        update_join_status,
        int(target["id"]),
        "join_request_pending",
        next_check_at=next_check,
    )
    return JoinProcessResult(int(target["id"]), "join_request_pending", worked=True)


async def _handle_join_error(
    target: dict[str, Any],
    error: BaseException,
    *,
    recheck_hours: float,
) -> JoinProcessResult:
    target_id = int(target["id"])
    error_name = type(error).__name__
    if isinstance(error, InviteRequestSentError) or error_name == "InviteRequestSentError":
        now = utc_now_text()
        next_check = _time_text(
            datetime.now(timezone.utc) + timedelta(hours=recheck_hours)
        )
        await asyncio.to_thread(
            update_join_status,
            target_id,
            "join_request_pending",
            requested_at=now,
            next_check_at=next_check,
        )
        return JoinProcessResult(target_id, "join_request_pending", worked=True)
    if isinstance(error, FloodWaitError) or error_name == "FloodWaitError":
        seconds = max(0, int(getattr(error, "seconds", 0)))
        next_attempt = _time_text(
            datetime.now(timezone.utc) + timedelta(seconds=seconds)
        )
        await asyncio.to_thread(
            update_join_status,
            target_id,
            "join_queued",
            error=error,
            next_join_attempt_at=next_attempt,
        )
        return JoinProcessResult(target_id, "join_queued", worked=True)
    status = "join_failed"
    if isinstance(error, InviteHashExpiredError) or error_name == "InviteHashExpiredError":
        status = "invite_expired"
    elif isinstance(error, InviteHashInvalidError) or error_name == "InviteHashInvalidError":
        status = "invite_invalid"
    elif isinstance(error, (ChannelsTooMuchError, UserChannelsTooMuchError)) or error_name in {
        "ChannelsTooMuchError", "UserChannelsTooMuchError"
    }:
        status = "membership_limit"
    elif isinstance(error, (UserBannedInChannelError, ChannelBannedError)) or error_name in {
        "UserBannedInChannelError", "ChannelBannedError"
    }:
        status = "user_banned"
    elif isinstance(error, (ChannelPrivateError, ChatAdminInviteRequiredError)) or error_name in {
        "ChannelPrivateError", "ChatAdminInviteRequiredError"
    }:
        status = "inaccessible"
    await asyncio.to_thread(update_join_status, target_id, status, error=error)
    return JoinProcessResult(target_id, status, worked=True)


async def _process_private_target(
    client: Any,
    target: dict[str, Any],
    invite_hash: str,
    *,
    recheck_hours: float,
) -> JoinProcessResult:
    target_id = int(target["id"])
    pending = str(target["join_status"]) == "join_request_pending"
    invite = await client(CheckChatInviteRequest(invite_hash))
    result = validate_invite_result(str(target["normalized_link"]), invite)
    if _is_type(invite, "ChatInviteAlready"):
        entity = getattr(invite, "chat", None)
        status = "joined_after_approval" if pending else "already_member"
        job_id = await asyncio.to_thread(
            mark_target_accessible,
            target_id,
            status,
            entity_type=result.entity_type,
            entity_id=result.entity_id,
            title=result.title,
            joined_at=utc_now_text() if pending else None,
            auto_joined=pending,
        )
        return JoinProcessResult(target_id, status, job_id, True)
    if pending:
        entity = getattr(invite, "chat", None)
        if entity is not None and await _history_is_readable(client, entity):
            details = validate_resolved_entity(str(target["normalized_link"]), entity)
            job_id = await asyncio.to_thread(
                mark_target_accessible,
                target_id,
                "joined_after_approval",
                entity_type=details.entity_type,
                entity_id=details.entity_id,
                title=details.title,
                joined_at=utc_now_text(),
                auto_joined=True,
            )
            return JoinProcessResult(
                target_id, "joined_after_approval", job_id, True
            )
        return await _finish_pending(target, recheck_hours=recheck_hours)
    if result.classification not in DISCOVERED_ACCEPTED_CLASSIFICATIONS:
        status = "excluded_bot" if result.classification == "bot" else "inaccessible"
        await asyncio.to_thread(update_join_status, target_id, status)
        return JoinProcessResult(target_id, status, worked=True)
    if getattr(invite, "subscription_pricing", None) is not None:
        await asyncio.to_thread(update_join_status, target_id, "payment_required")
        return JoinProcessResult(target_id, "payment_required", worked=True)
    entity = getattr(invite, "chat", None)
    if entity is not None and await _history_is_readable(client, entity):
        details = validate_resolved_entity(str(target["normalized_link"]), entity)
        job_id = await asyncio.to_thread(
            mark_target_accessible,
            target_id,
            "already_member",
            entity_type=details.entity_type,
            entity_id=details.entity_id,
            title=details.title,
        )
        return JoinProcessResult(target_id, "already_member", job_id, True)
    update = await client(ImportChatInviteRequest(invite_hash))
    joined_entity = _entity_from_update(update)
    details = (
        validate_resolved_entity(str(target["normalized_link"]), joined_entity)
        if joined_entity is not None
        else result
    )
    job_id = await asyncio.to_thread(
        mark_target_accessible,
        target_id,
        "joined",
        entity_type=details.entity_type,
        entity_id=details.entity_id,
        title=details.title,
        joined_at=utc_now_text(),
        auto_joined=True,
    )
    return JoinProcessResult(target_id, "joined", job_id, True)


async def _process_public_target(
    client: Any,
    target: dict[str, Any],
    *,
    recheck_hours: float,
) -> JoinProcessResult:
    target_id = int(target["id"])
    pending = str(target["join_status"]) == "join_request_pending"
    result = await validate_channel_target(
        client,
        str(target["normalized_link"]),
        use_cache=False,
        is_transient_error=lambda error: isinstance(error, FloodWaitError),
    )
    if result.classification == "bot":
        await asyncio.to_thread(update_join_status, target_id, "excluded_bot")
        return JoinProcessResult(target_id, "excluded_bot", worked=True)
    if result.classification == "user":
        await asyncio.to_thread(update_join_status, target_id, "excluded_user")
        return JoinProcessResult(target_id, "excluded_user", worked=True)
    if result.classification not in DISCOVERED_ACCEPTED_CLASSIFICATIONS or result.entity is None:
        if pending:
            return await _finish_pending(target, recheck_hours=recheck_hours)
        await asyncio.to_thread(update_join_status, target_id, "inaccessible")
        return JoinProcessResult(target_id, "inaccessible", worked=True)
    if await _history_is_readable(client, result.entity):
        if pending:
            status = "joined_after_approval"
        else:
            status = (
                "already_member"
                if getattr(result.entity, "left", None) is False
                else "readable_without_join"
            )
        job_id = await asyncio.to_thread(
            mark_target_accessible,
            target_id,
            status,
            entity_type=result.entity_type,
            entity_id=result.entity_id,
            title=result.title,
            joined_at=utc_now_text() if pending else None,
            auto_joined=pending,
        )
        return JoinProcessResult(target_id, status, job_id, True)
    if pending:
        return await _finish_pending(target, recheck_hours=recheck_hours)
    if result.entity_type != "channel":
        await asyncio.to_thread(
            update_join_status, target_id, "private_no_invite"
        )
        return JoinProcessResult(target_id, "private_no_invite", worked=True)
    await client(JoinChannelRequest(result.entity))
    job_id = await asyncio.to_thread(
        mark_target_accessible,
        target_id,
        "joined",
        entity_type=result.entity_type,
        entity_id=result.entity_id,
        title=result.title,
        joined_at=utc_now_text(),
        auto_joined=True,
    )
    return JoinProcessResult(target_id, "joined", job_id, True)


async def process_next_join_target(
    client: Any,
    *,
    auto_join: bool,
    cooldown_seconds: float,
    recheck_hours: float,
    now: datetime | None = None,
) -> JoinProcessResult:
    """Process at most one due join/recheck under a process-wide lock."""
    async with _JOIN_LOCK:
        target = await asyncio.to_thread(
            _claim_due_target,
            auto_join=auto_join,
            cooldown_seconds=cooldown_seconds,
            now=now,
        )
        if target is None:
            return JoinProcessResult(None, None)
        try:
            invite_hash = private_invite_hash(str(target["normalized_link"]))
            if invite_hash is not None:
                return await _process_private_target(
                    client,
                    target,
                    invite_hash,
                    recheck_hours=recheck_hours,
                )
            return await _process_public_target(
                client, target, recheck_hours=recheck_hours
            )
        except asyncio.CancelledError:
            if str(target["join_status"]) == "join_request_pending":
                await _finish_pending(target, recheck_hours=recheck_hours)
            else:
                # A cancelled mutating request has an unknowable remote
                # outcome. Do not resubmit it automatically after restart.
                await asyncio.to_thread(
                    update_join_status,
                    int(target["id"]),
                    "inaccessible",
                    error="interrupted_join_outcome_unknown",
                )
            raise
        except UserAlreadyParticipantError:
            job_id = await asyncio.to_thread(
                mark_target_accessible,
                int(target["id"]),
                "already_member",
                entity_type=target.get("entity_type"),
                entity_id=target.get("resolved_entity_id"),
            )
            return JoinProcessResult(
                int(target["id"]), "already_member", job_id, True
            )
        except BaseException as error:
            return await _handle_join_error(
                target, error, recheck_hours=recheck_hours
            )


@retry_sqlite_busy
def seconds_until_next_join_action(
    *,
    auto_join: bool,
    now: datetime | None = None,
    maximum_seconds: float = 3600.0,
) -> float:
    moment = _now(now)
    candidates: list[datetime] = []
    with link_database.connect_database() as connection:
        pending = connection.execute(
            """
            SELECT MIN(next_check_at) FROM discovered_targets
            WHERE accepted = 1 AND join_status = 'join_request_pending'
            """
        ).fetchone()[0]
        if pending:
            candidates.append(datetime.fromisoformat(str(pending)))
        if auto_join:
            queued = connection.execute(
                """
                SELECT MIN(CASE
                    WHEN COALESCE(targets.next_join_attempt_at, '') >
                         COALESCE(rate.next_attempt_at, '')
                    THEN targets.next_join_attempt_at
                    ELSE rate.next_attempt_at END)
                FROM discovered_targets AS targets
                CROSS JOIN discovery_join_rate_limit AS rate
                WHERE targets.accepted = 1
                  AND targets.join_status IN ('discovered_new', 'join_queued')
                  AND (
                      targets.scrape_job_id IS NULL
                      OR EXISTS (
                          SELECT 1 FROM channel_jobs AS queued_job
                          WHERE queued_job.id = targets.scrape_job_id
                            AND queued_job.source_type = 'message_discovery'
                      )
                  )
                """
            ).fetchone()[0]
            if queued:
                candidates.append(datetime.fromisoformat(str(queued)))
            elif connection.execute(
                """
                SELECT 1 FROM discovered_targets
                WHERE accepted = 1
                  AND join_status IN ('discovered_new', 'join_queued')
                  AND (
                      scrape_job_id IS NULL
                      OR EXISTS (
                          SELECT 1 FROM channel_jobs AS queued_job
                          WHERE queued_job.id = discovered_targets.scrape_job_id
                            AND queued_job.source_type = 'message_discovery'
                      )
                  )
                LIMIT 1
                """
            ).fetchone() is not None:
                return 0.0
    if not candidates:
        return max(1.0, maximum_seconds)
    return min(
        max(0.0, (min(candidates) - moment).total_seconds()),
        max(1.0, maximum_seconds),
    )


@retry_sqlite_busy
def get_discovery_export_lines(kind: str) -> list[str]:
    migrate_channel_jobs_database()
    terminal = tuple(sorted(TERMINAL_JOIN_FAILURE_STATUSES))
    connection = link_database.connect_database()
    try:
        if kind == "newly_find":
            query = "accepted = 1"
            parameters: tuple[Any, ...] = ()
            reason = False
        elif kind == "newly_scraped":
            query = "accepted = 1 AND jobs.status IN (?, ?)"
            parameters = COMPLETE_STATUSES
            reason = False
        elif kind == "joined_and_scraped":
            query = (
                "accepted = 1 AND auto_joined = 1 "
                "AND join_status IN ('joined', 'joined_after_approval') "
                "AND jobs.status IN (?, ?)"
            )
            parameters = COMPLETE_STATUSES
            reason = False
        elif kind == "pending_join_request":
            query = "accepted = 1 AND join_status = 'join_request_pending'"
            parameters = ()
            reason = False
        elif kind == "could_not_join":
            placeholders = ", ".join("?" for _ in terminal)
            query = f"join_status IN ({placeholders})"
            parameters = terminal
            reason = True
        elif kind == "inaccessible":
            query = "join_status IN ('inaccessible', 'private_no_invite')"
            parameters = ()
            reason = False
        else:
            raise ValueError(f"Unknown discovery export: {kind}")
        rows = connection.execute(
            f"""
            SELECT targets.normalized_link, targets.join_status,
                   targets.last_join_error
            FROM discovered_targets AS targets
            LEFT JOIN channel_jobs AS jobs ON jobs.id = targets.scrape_job_id
            WHERE {query}
            ORDER BY targets.id ASC
            """,
            parameters,
        ).fetchall()
    finally:
        connection.close()
    if reason:
        return [
            f"{row['normalized_link']}\t{row['last_join_error'] or row['join_status']}"
            for row in rows
        ]
    return [str(row["normalized_link"]) for row in rows]


@retry_sqlite_busy
def get_discovered_target_statistics() -> dict[str, int]:
    migrate_channel_jobs_database()
    connection = link_database.connect_database()
    try:
        row = connection.execute(
            """
            SELECT
                SUM(targets.accepted) AS discovered_total,
                SUM(targets.accepted AND targets.entity_type = 'channel'
                    AND targets.normalized_link NOT LIKE 'https://t.me/+%'
                    AND targets.normalized_link NOT LIKE 'https://t.me/joinchat/%') AS public_channels,
                SUM(targets.accepted AND targets.target_classification = 'broadcast_channel') AS broadcast_channels,
                SUM(targets.accepted AND targets.target_classification IN ('supergroup', 'basic_group')) AS supergroups_groups,
                SUM(targets.accepted AND targets.join_status = 'already_member') AS already_members,
                SUM(targets.accepted AND targets.join_status = 'readable_without_join') AS readable_without_join,
                SUM(targets.accepted AND targets.auto_joined = 1) AS auto_joined,
                SUM(targets.accepted AND targets.join_status = 'join_request_pending') AS join_requests_pending,
                SUM(targets.accepted AND targets.join_status IN (
                    'join_failed', 'invite_expired', 'invite_invalid',
                    'private_no_invite', 'user_banned', 'membership_limit',
                    'payment_required', 'inaccessible'
                )) AS join_failures,
                SUM(targets.accepted AND jobs.status IN ('fully_completed', 'verified_completed')) AS scraped_discovered_targets,
                SUM(targets.accepted AND (jobs.id IS NULL OR jobs.status NOT IN (
                    'fully_completed', 'verified_completed'
                ))) AS pending_discovered_targets
            FROM discovered_targets AS targets
            LEFT JOIN channel_jobs AS jobs ON jobs.id = targets.scrape_job_id
            """
        ).fetchone()
    finally:
        connection.close()
    return {name: int(row[name] or 0) for name in row.keys()}


@retry_sqlite_busy
def get_missing_legacy_discovery_count() -> int:
    """Return deleted legacy discoveries whose original links cannot be restored."""
    connection = link_database.connect_database()
    try:
        row = connection.execute(
            """
            SELECT total FROM discovery_statistics
            WHERE statistic_name = 'previously_discovered_non_channels_cleaned'
            """
        ).fetchone()
    finally:
        connection.close()
    return int(row[0]) if row is not None else 0
