from __future__ import annotations

import argparse
import asyncio
import contextlib
import errno
import random
import re
import shutil
import socket
import time
from collections.abc import Awaitable, Callable
from contextvars import ContextVar, Token
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterable, AsyncIterator
from urllib.parse import urlsplit

from telethon import TelegramClient
from telethon.errors import (
    ChannelPrivateError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    RpcCallFailError,
    ServerError,
    TimedOutError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)
from botocore.exceptions import (
    ClientError,
    ConnectTimeoutError,
    ConnectionClosedError,
    EndpointConnectionError,
    HTTPClientError,
    ReadTimeoutError,
)

from cloud_storage import get_object_metadata, upload_file, upload_text
from channel_validator import (
    BROADCAST_CLASSIFICATION,
    CHANNEL_VALIDATION_CACHE,
    DISCOVERED_ACCEPTED_CLASSIFICATIONS,
    ChannelValidationResult,
    InputPolicy,
    input_policy_for_source,
    is_confirmed_non_channel,
    telegram_service_path,
    validate_channel_target,
    validation_allows_history_attempt,
)
from channel_jobs import (
    bind_job_entity,
    claim_next_job,
    clear_worker_network_wait,
    complete_job_if_ready,
    defer_discovery_resolution_candidate,
    exclude_non_channel_job,
    finish_job,
    get_due_discovery_resolution_candidates,
    get_eligible_jobs_for_dry_run,
    heartbeat_job,
    migrate_channel_jobs_database,
    record_account_inaccessible,
    record_discovery_statistics,
    record_job_validation_result,
    record_job_scan_state,
    remove_discovery_resolution_candidates,
    sanitize_cloud_folder_name,
    set_worker_waiting_for_network,
    update_worker_diagnostics,
    update_job_resume_offset,
)
from discovered_targets import (
    get_known_discovered_links,
    persist_discovery_validation,
)
from export_lists import export_all_lists
from config import (
    AUTO_JOIN_DISCOVERED,
    ConfigurationError,
    DELETE_LOCAL_AFTER_UPLOAD,
    MAX_CHANNEL_HOURS,
    MIN_FREE_DISK_GB,
    TEMP_DOWNLOAD_PATH,
    TIMEOUT_COOLDOWN_MINUTES,
    UPLOAD_GRACE_MINUTES,
    get_account_profile,
)
from link_database import (
    TELEGRAM_HOSTS,
    get_link_counts,
    get_link_status,
    initialize_database,
    mark_link_completed,
    mark_link_failed,
    mark_link_processing,
    normalize_telegram_link,
)
from media_database import (
    get_media_counts_for_channel,
    get_media_record,
    initialize_media_database,
    mark_media_completed,
    mark_media_downloaded,
    mark_media_downloading,
    mark_media_failed,
    mark_media_queued,
    mark_media_uploading,
    register_media,
    reset_incomplete_media_for_channel,
)
from session_lock import SessionInUseError, SessionProfileLock


PROGRESS_INTERVAL_SECONDS = 30
PROGRESS_UPLOAD_INTERVAL = 25
STALL_WARNING_SECONDS = 120.0
STALL_WARNING_REPEAT_SECONDS = 120.0
STALL_CHECK_SECONDS = 15.0
DISK_SPACE_RECHECK_SECONDS = 15.0
QUEUE_SENTINEL = object()
MAX_TELEGRAM_LINKS = 10
JOB_HEARTBEAT_SECONDS = 30
MAX_CHANNEL_RUNTIME_SECONDS = 21600
DEFAULT_MAX_CHANNEL_HOURS = MAX_CHANNEL_HOURS
DEFAULT_UPLOAD_GRACE_MINUTES = UPLOAD_GRACE_MINUTES
DEFAULT_TIMEOUT_COOLDOWN_MINUTES = TIMEOUT_COOLDOWN_MINUTES
DISCOVERY_BATCH_SIZE = 100
DISCOVERY_RESOLVE_CONCURRENCY = 4
DISCOVERY_RESOLVE_TIMEOUT_SECONDS = 45.0
DISCOVERY_RETRY_AFTER_SECONDS = 300.0
DISCOVERY_RETRY_BATCH_SIZE = 100
NETWORK_RETRY_DELAYS_SECONDS = (5.0, 15.0, 30.0, 60.0)
NETWORK_RETRY_JITTER_RATIO = 0.10
TELEGRAM_LINK_PATTERN = re.compile(
    r"(?i)(?:https?://)?(?:www\.)?(?:t\.me|telegram\.me)/[^\s<>()\[\]{}]+"
)
DISCOVERY_STAT_FIELDS = (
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
    "remote_resolution_attempted",
    "invalid_candidates_rejected",
    "transient_resolution_failures",
    "permanently_unresolved_candidates",
)


class ProcessingInterrupted(Exception):
    """Raised after an orderly Ctrl+C pipeline shutdown."""


class EntityJobAlreadyHandled(Exception):
    """Stop a duplicate alias after its entity was merged into another job."""


class ChannelDeadlineReached(Exception):
    """Stop producing work when a channel session reaches its deadline."""


class ChannelTargetRejected(Exception):
    """Stop before scraping a target disallowed by its source policy."""

    def __init__(self, result: ChannelValidationResult) -> None:
        self.result = result
        super().__init__(result.reason or result.classification)


TRANSIENT_NETWORK_ERRNOS = {
    errno.ECONNABORTED,
    errno.ECONNRESET,
    errno.EHOSTUNREACH,
    errno.ENETDOWN,
    errno.ENETUNREACH,
    errno.ENOTCONN,
    errno.EPIPE,
    errno.ETIMEDOUT,
    10050,
    10051,
    10052,
    10053,
    10054,
    10057,
    10060,
    10061,
    10065,
}
TRANSIENT_B2_STATUS_CODES = {408, 429, 500, 502, 503, 504}
TRANSIENT_B2_ERROR_CODES = {
    "InternalError",
    "InternalServerError",
    "PriorRequestNotComplete",
    "RequestTimeout",
    "RequestTimeoutException",
    "ServiceUnavailable",
    "SlowDown",
    "Throttling",
    "ThrottlingException",
}
TRANSIENT_OS_ERROR_TEXT = (
    "connection aborted",
    "connection reset",
    "connection refused",
    "getaddrinfo failed",
    "name or service not known",
    "network is down",
    "network is unreachable",
    "network unreachable",
    "temporary failure in name resolution",
    "timed out",
)


@dataclass
class ActiveProcessingTimer:
    limit_seconds: float
    started_at: float = field(default_factory=time.monotonic)
    paused_seconds: float = 0.0
    pause_started_at: float | None = None
    pause_depth: int = 0
    active_credit_during_pause: float = 0.0

    def pause(self) -> None:
        if self.pause_depth == 0:
            self.pause_started_at = time.monotonic()
        self.pause_depth += 1

    def resume(self, active_seconds: float = 0.0) -> None:
        if self.pause_depth <= 0:
            return
        self.active_credit_during_pause += max(0.0, active_seconds)
        self.pause_depth -= 1
        if self.pause_depth == 0 and self.pause_started_at is not None:
            pause_duration = max(
                0.0, time.monotonic() - self.pause_started_at
            )
            self.paused_seconds += max(
                0.0,
                pause_duration - self.active_credit_during_pause,
            )
            self.pause_started_at = None
            self.active_credit_during_pause = 0.0

    def remaining(self, extra_seconds: float = 0.0) -> float:
        now = time.monotonic()
        current_pause = (
            max(0.0, now - self.pause_started_at)
            if self.pause_started_at is not None
            else 0.0
        )
        active_elapsed = max(
            0.0,
            now - self.started_at - self.paused_seconds - current_pause,
        )
        return max(
            0.0,
            self.limit_seconds + max(0.0, extra_seconds) - active_elapsed,
        )


@dataclass(frozen=True)
class ActiveDeadline:
    timer: ActiveProcessingTimer
    extra_seconds: float = 0.0

    def remaining(self) -> float:
        return self.timer.remaining(self.extra_seconds)


Deadline = float | ActiveDeadline | None


OPERATION_PRIORITIES = {
    "idle": 0,
    "claiming_job": 10,
    "finishing_channel": 20,
    "uploading_b2": 50,
    "verifying_b2": 55,
    "iterating_messages": 60,
    "checking_media_checkpoint": 65,
    "discovering_links": 70,
    "queueing_media": 70,
    "resolving_target": 75,
    "connecting_telegram": 75,
    "waiting_for_upload_queue": 80,
    "downloading_media": 85,
    "resolving_discovered_link": 85,
    "waiting_for_discovery_resolution": 90,
    "waiting_for_disk_space": 90,
    "waiting_for_download_retry": 95,
    "waiting_for_telegram_network": 100,
    "waiting_for_b2_network": 100,
    "waiting_for_flood_wait": 100,
}


@dataclass
class WorkerOperationTracker:
    worker_id: str | None
    clock: Callable[[], float] = field(default=time.monotonic, repr=False)
    stats: Any = field(default=None, repr=False)
    queue_size: int = 0
    current_state: str = "connecting_telegram"
    current_message_id: int | None = None
    state_started_at: str = field(init=False)
    state_started_monotonic: float = field(init=False)
    last_meaningful_progress_at: float = field(init=False)
    last_warning_at: float | None = None
    last_telegram_activity_monotonic: float | None = None
    last_telegram_activity_at: str | None = None
    last_media_download_at: str | None = None
    last_b2_upload_at: str | None = None
    last_message_examined_at: str | None = None
    component_states: dict[str, tuple[str, float, str]] = field(
        default_factory=dict,
        repr=False,
    )

    def __post_init__(self) -> None:
        now = self.clock()
        wall_now = datetime.now(timezone.utc).isoformat()
        self.state_started_monotonic = now
        self.state_started_at = wall_now
        self.last_meaningful_progress_at = now
        self.component_states["main"] = (
            self.current_state,
            now,
            wall_now,
        )

    def set_state(self, component: str, state: str) -> None:
        if state not in OPERATION_PRIORITIES:
            raise ValueError(f"Unsupported worker operation state: {state}")
        now = self.clock()
        wall_now = datetime.now(timezone.utc).isoformat()
        self.component_states[component] = (state, now, wall_now)
        selected_state, selected_started, selected_wall = max(
            self.component_states.values(),
            key=lambda value: (OPERATION_PRIORITIES[value[0]], value[1]),
        )
        if selected_state != self.current_state:
            self.current_state = selected_state
            self.state_started_monotonic = selected_started
            self.state_started_at = selected_wall

    def mark_progress(
        self,
        activity: str,
        *,
        message_id: int | None = None,
    ) -> None:
        now = self.clock()
        wall_now = datetime.now(timezone.utc).isoformat()
        self.last_meaningful_progress_at = now
        if message_id is not None:
            self.current_message_id = int(message_id)
        if activity in {"telegram", "message", "download"}:
            self.last_telegram_activity_monotonic = now
            self.last_telegram_activity_at = wall_now
        if activity == "message":
            self.last_message_examined_at = wall_now
        elif activity == "download":
            self.last_media_download_at = wall_now
        elif activity == "b2":
            self.last_b2_upload_at = wall_now

    def snapshot(self) -> dict[str, Any]:
        return {
            "operation_state": self.current_state,
            "operation_started_at": self.state_started_at,
            "current_message_id": self.current_message_id,
            "last_telegram_activity_at": self.last_telegram_activity_at,
            "last_media_download_at": self.last_media_download_at,
            "last_b2_upload_at": self.last_b2_upload_at,
            "last_message_examined_at": self.last_message_examined_at,
        }

    def stall_warning_lines(
        self,
        *,
        threshold_seconds: float = STALL_WARNING_SECONDS,
        repeat_seconds: float = STALL_WARNING_REPEAT_SECONDS,
        now: float | None = None,
    ) -> list[str] | None:
        checked_at = self.clock() if now is None else float(now)
        stalled_for = checked_at - self.last_meaningful_progress_at
        if stalled_for < threshold_seconds:
            return None
        if (
            self.last_warning_at is not None
            and checked_at - self.last_warning_at < repeat_seconds
        ):
            return None
        self.last_warning_at = checked_at
        stats = self.stats
        messages = int(getattr(stats, "messages_examined", 0))
        uploads = int(getattr(stats, "files_uploaded", 0))
        telegram_age = (
            checked_at - self.last_telegram_activity_monotonic
            if self.last_telegram_activity_monotonic is not None
            else None
        )
        worker_label = self.worker_id or "manual-run"
        lines = [
            (
                f"WARNING: {worker_label} has made no progress for "
                f"{stalled_for:.0f} seconds"
            ),
            f"State: {self.current_state}",
            f"Messages examined: {messages}",
            f"Uploads completed: {uploads}",
            f"Queue size: {self.queue_size}",
            (
                "Last Telegram activity: never recorded"
                if telegram_age is None
                else f"Last Telegram activity: {telegram_age:.0f} seconds ago"
            ),
        ]
        if self.current_message_id is not None:
            lines.append(f"Current message ID: {self.current_message_id}")
        return lines


OPERATION_TRACKER: ContextVar[WorkerOperationTracker | None] = ContextVar(
    "telegram_media_operation_tracker",
    default=None,
)


def _set_operation(component: str, state: str) -> None:
    tracker = OPERATION_TRACKER.get()
    if tracker is not None:
        tracker.set_state(component, state)


def _mark_operation_progress(
    activity: str,
    *,
    message_id: int | None = None,
) -> None:
    tracker = OPERATION_TRACKER.get()
    if tracker is not None:
        tracker.mark_progress(activity, message_id=message_id)


@dataclass
class NetworkRuntimeContext:
    worker_id: str | None
    timer: ActiveProcessingTimer
    services: dict[str, int] = field(default_factory=dict)
    service_wait_started: dict[str, float] = field(default_factory=dict)
    stats: Any = field(default=None, repr=False)
    tracker: WorkerOperationTracker | None = field(default=None, repr=False)
    lock: asyncio.Lock = field(default_factory=asyncio.Lock)

    async def begin_wait(self, service: str) -> None:
        async with self.lock:
            self.timer.pause()
            if self.services.get(service, 0) == 0:
                self.service_wait_started[service] = time.monotonic()
            self.services[service] = self.services.get(service, 0) + 1
            if self.tracker is not None:
                self.tracker.set_state(
                    "network",
                    (
                        "waiting_for_telegram_network"
                        if service == "Telegram"
                        else "waiting_for_b2_network"
                    ),
                )
            if self.worker_id is not None:
                await _call_database_cancellation_safe(
                    set_worker_waiting_for_network,
                    self.worker_id,
                    ", ".join(sorted(self.services)),
                )

    async def end_wait(
        self,
        service: str,
        *,
        active_seconds: float = 0.0,
    ) -> None:
        async with self.lock:
            count = self.services.get(service, 0)
            if count <= 1:
                self.services.pop(service, None)
                wait_started = self.service_wait_started.pop(service, None)
                if wait_started is not None and self.stats is not None:
                    elapsed = max(
                        0.0,
                        time.monotonic() - wait_started - active_seconds,
                    )
                    field_name = (
                        "telegram_network_wait_seconds"
                        if service == "Telegram"
                        else "b2_network_wait_seconds"
                    )
                    setattr(
                        self.stats,
                        field_name,
                        float(getattr(self.stats, field_name)) + elapsed,
                    )
            else:
                self.services[service] = count - 1
            self.timer.resume(active_seconds)
            if self.tracker is not None:
                if "Telegram" in self.services:
                    self.tracker.set_state(
                        "network",
                        "waiting_for_telegram_network",
                    )
                elif "Backblaze" in self.services:
                    self.tracker.set_state(
                        "network",
                        "waiting_for_b2_network",
                    )
                else:
                    self.tracker.set_state("network", "idle")
            if self.worker_id is None:
                return
            if self.services:
                await _call_database_cancellation_safe(
                    set_worker_waiting_for_network,
                    self.worker_id,
                    ", ".join(sorted(self.services)),
                )
            else:
                await _call_database_cancellation_safe(
                    clear_worker_network_wait,
                    self.worker_id,
                )


NETWORK_RUNTIME: ContextVar[NetworkRuntimeContext | None] = ContextVar(
    "telegram_media_network_runtime",
    default=None,
)


def _deadline_remaining(deadline: Deadline) -> float | None:
    if deadline is None:
        return None
    if isinstance(deadline, ActiveDeadline):
        return deadline.remaining()
    return float(deadline) - time.monotonic()


def _deadline_reached(deadline: Deadline) -> bool:
    remaining = _deadline_remaining(deadline)
    return remaining is not None and remaining <= 0


def _client_error_is_transient(error: ClientError) -> bool:
    response = error.response or {}
    metadata = response.get("ResponseMetadata", {})
    error_details = response.get("Error", {})
    status_code = metadata.get("HTTPStatusCode")
    error_code = str(error_details.get("Code") or "")
    try:
        normalized_status = int(status_code)
    except (TypeError, ValueError):
        normalized_status = 0
    return (
        normalized_status in TRANSIENT_B2_STATUS_CODES
        or error_code in TRANSIENT_B2_ERROR_CODES
    )


def is_transient_network_error(error: BaseException) -> bool:
    """Recognize temporary Telegram, socket, DNS, and B2 failures."""
    current: BaseException | None = error
    visited: set[int] = set()
    while current is not None and id(current) not in visited:
        visited.add(id(current))
        if isinstance(
            current,
            (
                asyncio.TimeoutError,
                ConnectionError,
                RpcCallFailError,
                ServerError,
                TimedOutError,
                ConnectTimeoutError,
                ConnectionClosedError,
                EndpointConnectionError,
                HTTPClientError,
                ReadTimeoutError,
                socket.gaierror,
            ),
        ):
            return True
        if isinstance(current, ClientError) and _client_error_is_transient(
            current
        ):
            return True
        if isinstance(current, OSError) and (
            current.errno in TRANSIENT_NETWORK_ERRNOS
            or getattr(current, "winerror", None) in TRANSIENT_NETWORK_ERRNOS
            or any(
                marker in str(current).casefold()
                for marker in TRANSIENT_OS_ERROR_TEXT
            )
        ):
            return True
        current = current.__cause__ or current.__context__
    return False


def _network_retry_delay(retry_index: int) -> float:
    base_delay = NETWORK_RETRY_DELAYS_SECONDS[
        min(max(0, retry_index), len(NETWORK_RETRY_DELAYS_SECONDS) - 1)
    ]
    jitter = random.uniform(
        -base_delay * NETWORK_RETRY_JITTER_RATIO,
        base_delay * NETWORK_RETRY_JITTER_RATIO,
    )
    return max(0.1, base_delay + jitter)


async def _wait_for_network_retry(
    delay_seconds: float,
    *,
    deadline: Deadline,
    stop_event: asyncio.Event | None = None,
) -> bool:
    remaining = _deadline_remaining(deadline)
    if remaining is not None and remaining <= 0:
        raise ChannelDeadlineReached
    wait_seconds = delay_seconds
    if remaining is not None and not isinstance(deadline, ActiveDeadline):
        wait_seconds = min(wait_seconds, remaining)
    if stop_event is None:
        await asyncio.sleep(wait_seconds)
    else:
        try:
            await asyncio.wait_for(
                stop_event.wait(), timeout=wait_seconds
            )
        except asyncio.TimeoutError:
            pass
        if stop_event.is_set():
            return False
    if _deadline_reached(deadline):
        raise ChannelDeadlineReached
    return True


async def _retry_transient_network_call(
    operation: Callable[[], Awaitable[Any]],
    operation_name: str,
    *,
    deadline: Deadline,
    service: str,
    retry_timeout_seconds: float | None = None,
) -> Any:
    retry_index = 0
    retry_started = time.monotonic()
    runtime = NETWORK_RUNTIME.get()
    waiting_for_network = False
    try:
        while True:
            remaining = _deadline_remaining(deadline)
            if remaining is not None and remaining <= 0:
                raise ChannelDeadlineReached
            retry_remaining = (
                max(
                    0.0,
                    retry_timeout_seconds
                    - (time.monotonic() - retry_started),
                )
                if retry_timeout_seconds is not None
                else None
            )
            if retry_remaining is not None and retry_remaining <= 0:
                raise asyncio.TimeoutError(
                    f"{operation_name} exceeded its retry window."
                )
            try:
                attempt_started = time.monotonic()
                operation_awaitable = operation()
                attempt_timeout = remaining
                if retry_remaining is not None:
                    attempt_timeout = (
                        retry_remaining
                        if attempt_timeout is None
                        else min(attempt_timeout, retry_remaining)
                    )
                if attempt_timeout is None:
                    result = await operation_awaitable
                else:
                    result = await asyncio.wait_for(
                        operation_awaitable,
                        timeout=attempt_timeout,
                    )
            except asyncio.CancelledError:
                raise
            except asyncio.TimeoutError as error:
                if _deadline_reached(deadline):
                    raise ChannelDeadlineReached from error
                if retry_timeout_seconds is not None and (
                    time.monotonic() - retry_started
                    >= retry_timeout_seconds
                ):
                    raise asyncio.TimeoutError(
                        f"{operation_name} exceeded its retry window."
                    ) from error
                transient_error: BaseException = error
            except FloodWaitError as error:
                wait_seconds = max(0.0, float(error.seconds))
                remaining = _deadline_remaining(deadline)
                if remaining is not None:
                    wait_seconds = min(wait_seconds, max(0.0, remaining))
                if wait_seconds <= 0:
                    raise ChannelDeadlineReached from error
                print(
                    "Telegram requested a pause of "
                    f"{error.seconds} seconds during {operation_name}."
                )
                _set_operation("network", "waiting_for_flood_wait")
                wait_started = time.monotonic()
                try:
                    await asyncio.sleep(wait_seconds)
                finally:
                    elapsed = max(0.0, time.monotonic() - wait_started)
                    if runtime is not None and runtime.stats is not None:
                        runtime.stats.telegram_flood_wait_seconds += elapsed
                    _set_operation("network", "idle")
                if _deadline_reached(deadline):
                    raise ChannelDeadlineReached from error
                if retry_timeout_seconds is not None and (
                    time.monotonic() - retry_started
                    >= retry_timeout_seconds
                ):
                    raise asyncio.TimeoutError(
                        f"{operation_name} exceeded its retry window."
                    ) from error
                continue
            except Exception as error:
                if not is_transient_network_error(error):
                    raise
                transient_error = error
            else:
                if waiting_for_network:
                    if runtime is not None:
                        await runtime.end_wait(
                            service,
                            active_seconds=max(
                                0.0,
                                time.monotonic() - attempt_started,
                            ),
                        )
                    waiting_for_network = False
                    print(
                        f"Connectivity restored for {service}; "
                        f"resuming {operation_name}."
                    )
                if service == "Telegram":
                    _mark_operation_progress("telegram")
                return result

            if not waiting_for_network:
                waiting_for_network = True
                if runtime is not None:
                    await runtime.begin_wait(service)
            delay_seconds = _network_retry_delay(retry_index)
            if retry_timeout_seconds is not None:
                retry_remaining = max(
                    0.0,
                    retry_timeout_seconds
                    - (time.monotonic() - retry_started),
                )
                if retry_remaining <= 0:
                    raise asyncio.TimeoutError(
                        f"{operation_name} exceeded its retry window."
                    ) from transient_error
                delay_seconds = min(delay_seconds, retry_remaining)
            retry_index += 1
            print(
                f"Network loss detected for {service} during "
                f"{operation_name}: {type(transient_error).__name__}. "
                f"Retry {retry_index}; next retry in "
                f"{delay_seconds:.1f} seconds. Checkpoints and local "
                "files are preserved."
            )
            await _wait_for_network_retry(
                delay_seconds,
                deadline=deadline,
            )
    finally:
        if waiting_for_network and runtime is not None:
            await runtime.end_wait(service)


async def _ensure_telegram_connected(owner: Any) -> None:
    client = getattr(owner, "_client", None)
    if client is None:
        client = getattr(owner, "client", None)
    if client is None:
        return
    is_connected = getattr(client, "is_connected", None)
    connect = getattr(client, "connect", None)
    reconnected = False
    if callable(is_connected) and callable(connect) and not is_connected():
        runtime = NETWORK_RUNTIME.get()
        if runtime is not None:
            await runtime.begin_wait("Telegram")
        else:
            _set_operation("network", "waiting_for_telegram_network")
        try:
            await connect()
        finally:
            if runtime is not None:
                await runtime.end_wait("Telegram")
            else:
                _set_operation("network", "idle")
        reconnected = True
    is_authorized = getattr(client, "is_user_authorized", None)
    if reconnected and callable(is_authorized):
        if not await is_authorized():
            raise RuntimeError(
                "Telegram session became unauthorized while reconnecting."
            )


@dataclass(frozen=True)
class ChannelContext:
    channel_key: str
    channel_title: str
    channel_link: str
    safe_channel_name: str
    photos_folder: Path
    videos_folder: Path
    temporary_directory: Path | None = None


@dataclass(frozen=True)
class UploadItem:
    channel_key: str
    channel_title: str
    channel_link: str
    message_id: int
    media_type: str
    local_path: Path
    cloud_key: str
    expected_telegram_size: int | None
    local_size: int
    file_extension: str


@dataclass(frozen=True)
class ChannelRunResult:
    telegram_link: str
    succeeded: bool
    error: str | None = None
    queue_job_id: int | None = None
    queue_should_finish: bool = True
    queue_failure_status: str = "failed"
    history_scan_complete: bool = False
    timed_out: bool = False
    skipped_non_channel: bool = False
    validation_classification: str | None = None


@dataclass
class HistoryScanState:
    reached_end: bool = False
    timed_out: bool = False
    last_completed_message_id: int | None = None


class ExtractedTelegramLinks(list[str]):
    """List-compatible stage-one result with non-sensitive counters."""

    def __init__(
        self,
        links: list[str],
        *,
        candidates_found: int,
        service_links_rejected: int,
        invalid_candidates: int,
    ) -> None:
        super().__init__(links)
        self.candidates_found = candidates_found
        self.service_links_rejected = service_links_rejected
        self.invalid_candidates = invalid_candidates


_DISCOVERY_CLASSIFICATION_CACHE = CHANNEL_VALIDATION_CACHE
_DISCOVERY_RESOLUTION_ATTEMPTED: set[str] = set()


@dataclass
class RunStats:
    started_at: float = field(default_factory=time.monotonic)
    messages_examined: int = 0
    photos_queued: int = 0
    videos_queued: int = 0
    completed_skipped: int = 0
    files_downloaded: int = 0
    files_uploaded: int = 0
    temporary_files_deleted: int = 0
    failed_downloads: int = 0
    failed_uploads: int = 0
    skipped_by_date: int = 0
    skipped_by_size: int = 0
    disk_wait_events: int = 0
    disk_wait_seconds: float = 0.0
    non_media_skipped: int = 0
    uploaded_bytes: int = 0
    upload_seconds: float = 0.0
    b2_verification_seconds: float = 0.0
    b2_network_wait_seconds: float = 0.0
    telegram_message_retrieval_seconds: float = 0.0
    telegram_media_download_seconds: float = 0.0
    telegram_network_wait_seconds: float = 0.0
    telegram_flood_wait_seconds: float = 0.0
    discovery_resolution_seconds: float = 0.0
    producer_queue_wait_seconds: float = 0.0
    uploader_idle_seconds: float = 0.0
    queued_local_bytes: int = 0
    peak_queued_local_bytes: int = 0
    last_progress_at: float = 0.0
    discovered_links_inserted: int = 0
    telegram_candidates_found: int = 0
    already_known_links_skipped: int = 0
    broadcast_channels_accepted: int = 0
    supergroups_accepted: int = 0
    basic_groups_accepted: int = 0
    supergroups_rejected: int = 0
    basic_groups_rejected: int = 0
    bots_rejected: int = 0
    users_rejected: int = 0
    service_deep_links_rejected: int = 0
    unresolved_invalid_candidates: int = 0
    entity_duplicate_channels_skipped: int = 0
    remote_resolution_attempted: int = 0
    invalid_candidates_rejected: int = 0
    transient_resolution_failures: int = 0
    permanently_unresolved_candidates: int = 0
    session_timed_out: bool = False

    @property
    def files_queued(self) -> int:
        return self.photos_queued + self.videos_queued

    @property
    def failed_items(self) -> int:
        return self.failed_downloads + self.failed_uploads

    @property
    def elapsed_seconds(self) -> float:
        return time.monotonic() - self.started_at

    @property
    def average_upload_bytes_per_second(self) -> float:
        if self.upload_seconds <= 0:
            return 0.0
        return self.uploaded_bytes / self.upload_seconds


def parse_date(value: str) -> datetime:
    """Parse YYYY-MM-DD into a UTC datetime."""
    try:
        parsed = datetime.strptime(value, "%Y-%m-%d")
        return parsed.replace(tzinfo=timezone.utc)
    except ValueError as error:
        raise argparse.ArgumentTypeError(
            "Date must use YYYY-MM-DD format."
        ) from error


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Download photos and videos from up to ten accessible Telegram "
            "channels/groups and upload them to Backblaze B2."
        )
    )
    parser.add_argument(
        "telegram_links",
        nargs="*",
        metavar="telegram_link",
        help=(
            "One to ten Telegram public usernames, public links, or private "
            "broadcast-channel links accessible to your account. Links "
            "are processed sequentially in the entered order. Omit them from "
            "the command to enter links interactively."
        ),
    )
    parser.add_argument(
        "--account",
        choices=("account1",),
        default="account1",
        help="Telegram account profile to use. Default: account1.",
    )
    parser.add_argument(
        "--job-queue",
        action="store_true",
        help=(
            "Run as an autonomous shared-queue worker. This mode claims jobs "
            "atomically and scans complete channel histories."
        ),
    )
    parser.add_argument(
        "--worker-name",
        help="Stable worker label. Defaults to <account>-worker.",
    )
    parser.add_argument(
        "--max-channel-hours",
        "--job-timeout-hours",
        dest="max_channel_hours",
        type=float,
        default=DEFAULT_MAX_CHANNEL_HOURS,
        help="Maximum monotonic processing session per channel. Default: 6 hours.",
    )
    parser.add_argument(
        "--upload-grace-minutes",
        type=float,
        default=DEFAULT_UPLOAD_GRACE_MINUTES,
        help="Grace period for current and queued uploads after timeout.",
    )
    parser.add_argument(
        "--timeout-cooldown-minutes",
        type=float,
        default=DEFAULT_TIMEOUT_COOLDOWN_MINUTES,
        help="Delay before a timed-out job becomes claimable again.",
    )
    parser.add_argument(
        "--retry-failed-jobs",
        action="store_true",
        help="Allow failed channel jobs to be claimed after other work.",
    )
    parser.add_argument(
        "--poll-seconds",
        type=float,
        default=30.0,
        help="Seconds to wait when the shared queue is empty. Default: 30.",
    )
    parser.add_argument(
        "--exit-when-idle",
        action="store_true",
        help="Exit instead of polling when no eligible job remains.",
    )

    message_group = parser.add_mutually_exclusive_group()
    message_group.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Number of latest messages to examine. Default: 100.",
    )
    message_group.add_argument(
        "--all",
        action="store_true",
        help="Examine the complete accessible message history.",
    )
    parser.add_argument(
        "--after",
        type=parse_date,
        help="Download only messages on or after YYYY-MM-DD.",
    )
    parser.add_argument(
        "--before",
        type=parse_date,
        help="Download only messages before YYYY-MM-DD.",
    )
    parser.add_argument(
        "--max-file-mb",
        type=int,
        default=None,
        help="Skip files larger than this many MB.",
    )
    parser.add_argument(
        "--keep-local",
        action="store_true",
        help="Keep temporary local files after verified cloud upload.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Inspect messages without downloading or uploading.",
    )
    parser.add_argument(
        "--queue-size",
        type=int,
        choices=(1, 2, 3),
        default=2,
        help="Pipeline queue capacity (1-3). Default: 2.",
    )
    parser.add_argument(
        "--retry-failed",
        action="store_true",
        help="Retry failed media checkpoints encountered in this run.",
    )
    parser.add_argument(
        "--no-pipeline",
        action="store_true",
        help="Wait for each upload before downloading the next file.",
    )
    return parser


def safe_folder_name(value: str) -> str:
    return sanitize_cloud_folder_name(value)


def bytes_to_mb(value: int) -> float:
    return value / (1024**2)


def get_free_disk_bytes(path: Path) -> int:
    return shutil.disk_usage(path).free


def get_media_size(message: Any) -> int | None:
    if message.file and message.file.size:
        return int(message.file.size)
    return None


def get_media_extension(message: Any) -> str:
    if message.file and message.file.ext:
        return str(message.file.ext)
    if message.photo:
        return ".jpg"
    if message.video:
        return ".mp4"
    return ".bin"


def enough_space_for_file(
    free_bytes: int,
    file_size: int | None,
    queued_local_bytes: int = 0,
) -> bool:
    """Check live free space while explicitly accounting for queued files.

    ``disk_usage().free`` already reflects bytes occupied by downloaded queue
    items. Reconstructing the pre-queue amount and subtracting those items
    again makes that accounting explicit without double-counting them.
    """
    reserve_bytes = int(MIN_FREE_DISK_GB * 1024**3)
    queued_local_bytes = max(0, queued_local_bytes)
    free_before_queue = free_bytes + queued_local_bytes
    effective_free = free_before_queue - queued_local_bytes
    if effective_free <= reserve_bytes:
        return False
    if file_size is None:
        return True
    return file_size <= effective_free - reserve_bytes


async def wait_for_download_space(
    file_size: int | None,
    stop_event: asyncio.Event,
    stats: RunStats,
    *,
    deadline: Deadline = None,
    recheck_seconds: float | None = None,
) -> bool:
    """Wait for the shared temp volume to have room for one download."""
    waiting = False
    while not stop_event.is_set():
        free_bytes = await asyncio.to_thread(
            get_free_disk_bytes,
            TEMP_DOWNLOAD_PATH,
        )
        if enough_space_for_file(free_bytes, file_size):
            if waiting:
                print("Global disk space recovered; resuming downloads.")
                _set_operation("disk", "idle")
            return True

        if not waiting:
            waiting = True
            _set_operation("disk", "waiting_for_disk_space")
            stats.disk_wait_events += 1
            print(
                "Global free disk is below the configured download "
                f"threshold ({MIN_FREE_DISK_GB:g} GB); waiting while "
                "existing uploads finish."
            )

        remaining = _deadline_remaining(deadline)
        if remaining is not None and remaining <= 0:
            stats.session_timed_out = True
            stop_event.set()
            _set_operation("disk", "idle")
            return False
        wait_seconds = max(
            0.01,
            float(
                DISK_SPACE_RECHECK_SECONDS
                if recheck_seconds is None
                else recheck_seconds
            ),
        )
        if remaining is not None:
            wait_seconds = min(wait_seconds, remaining)
        wait_started = time.monotonic()
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=wait_seconds)
        except asyncio.TimeoutError:
            pass
        finally:
            stats.disk_wait_seconds += time.monotonic() - wait_started
    if waiting:
        _set_operation("disk", "idle")
    return False


def message_matches_date_filters(
    message_date: datetime | None,
    after_date: datetime | None,
    before_date: datetime | None,
) -> bool:
    if message_date is None:
        return False
    if message_date.tzinfo is None:
        message_date = message_date.replace(tzinfo=timezone.utc)
    if after_date and message_date < after_date:
        return False
    if before_date and message_date >= before_date:
        return False
    return True


def _slice_telegram_entity_text(
    text: str,
    offset: int,
    length: int,
) -> str:
    """Slice Telegram's UTF-16 entity offsets without corrupting Unicode."""
    encoded = text.encode("utf-16-le")
    start = max(0, int(offset)) * 2
    end = start + max(0, int(length)) * 2
    return encoded[start:end].decode("utf-16-le", errors="ignore")


def _iter_button_urls(value: Any) -> list[str]:
    urls: list[str] = []
    if value is None:
        return urls
    if isinstance(value, (list, tuple)):
        for item in value:
            urls.extend(_iter_button_urls(item))
        return urls
    url = getattr(value, "url", None)
    if url:
        urls.append(str(url))
    nested_button = getattr(value, "button", None)
    if nested_button is not None and nested_button is not value:
        urls.extend(_iter_button_urls(nested_button))
    rows = getattr(value, "rows", None)
    if rows is not None:
        urls.extend(_iter_button_urls(rows))
    buttons = getattr(value, "buttons", None)
    if buttons is not None and buttons is not value:
        urls.extend(_iter_button_urls(buttons))
    return urls


def _telegram_candidate_service_path(value: str) -> str | None:
    return telegram_service_path(value)


def _is_telegram_candidate_url(value: str) -> bool:
    cleaned = value.strip()
    if not cleaned:
        return False
    if "://" not in cleaned:
        cleaned = "https://" + cleaned
    try:
        return (urlsplit(cleaned).hostname or "").lower() in TELEGRAM_HOSTS
    except ValueError:
        return False


def extract_telegram_links_from_message(message: Any) -> ExtractedTelegramLinks:
    """Stage one: extract and normalize possible Telegram targets."""
    visible_text = str(
        getattr(message, "message", None)
        or getattr(message, "raw_text", None)
        or getattr(message, "text", None)
        or ""
    )
    candidates: list[str] = TELEGRAM_LINK_PATTERN.findall(visible_text)
    for entity in getattr(message, "entities", None) or ():
        explicit_url = getattr(entity, "url", None)
        if explicit_url:
            candidates.append(str(explicit_url))
            continue
        entity_name = type(entity).__name__.lower()
        if "entityurl" in entity_name or entity_name.endswith("url"):
            candidates.append(
                _slice_telegram_entity_text(
                    visible_text,
                    int(getattr(entity, "offset", 0)),
                    int(getattr(entity, "length", 0)),
                )
            )
    candidates.extend(_iter_button_urls(getattr(message, "buttons", None)))
    candidates.extend(
        _iter_button_urls(getattr(message, "reply_markup", None))
    )

    normalized_links: list[str] = []
    seen: set[str] = set()
    rejected_seen: set[str] = set()
    candidates_found = 0
    service_links_rejected = 0
    invalid_candidates = 0
    for candidate in candidates:
        if not _is_telegram_candidate_url(candidate):
            continue
        normalized = normalize_telegram_link(candidate)
        if normalized is not None:
            if normalized in seen:
                continue
            seen.add(normalized)
            normalized_links.append(normalized)
            candidates_found += 1
            continue
        rejection_key = candidate.strip().casefold()
        if rejection_key in rejected_seen:
            continue
        rejected_seen.add(rejection_key)
        candidates_found += 1
        if _telegram_candidate_service_path(candidate) is not None:
            service_links_rejected += 1
        else:
            invalid_candidates += 1
    return ExtractedTelegramLinks(
        normalized_links,
        candidates_found=candidates_found,
        service_links_rejected=service_links_rejected,
        invalid_candidates=invalid_candidates,
    )


def get_channel_key(entity: Any) -> str:
    """Build a stable per-entity key without using the display title."""
    entity_id = getattr(entity, "id", None)
    if entity_id is None:
        raise ValueError("The Telegram entity has no stable ID.")
    access_type = type(entity).__name__.lower()
    return f"{access_type}:{int(entity_id)}"


def _local_file_is_reusable(
    local_path: Path,
    expected_size: int | None,
) -> bool:
    try:
        if not local_path.is_file():
            return False
        actual_size = local_path.stat().st_size
    except OSError:
        return False
    if actual_size <= 0:
        return False
    return expected_size is None or actual_size == expected_size


def _completed_record_has_size_verification(
    record: dict[str, Any],
    telegram_size: int | None,
) -> bool:
    """Accept a completed checkpoint only when its size evidence agrees."""
    if record.get("status") != "completed":
        return False
    uploaded_size = record.get("uploaded_size")
    expected_size = (
        telegram_size
        if telegram_size is not None
        else (
            record.get("telegram_file_size")
            if record.get("telegram_file_size") is not None
            else record.get("local_size")
        )
    )
    if uploaded_size is None or expected_size is None:
        return False
    return int(uploaded_size) > 0 and int(uploaded_size) == int(expected_size)


def _remove_temp_file_if_safe(local_path: Path, channel_root: Path) -> bool:
    """Remove a known temporary partial file, never a path outside the channel."""
    try:
        resolved_path = local_path.resolve()
        resolved_root = channel_root.resolve()
        resolved_path.relative_to(resolved_root)
        if resolved_path.is_file():
            resolved_path.unlink()
            return True
    except (OSError, ValueError):
        pass
    return False


async def _call_database(function: Any, *args: Any, **kwargs: Any) -> Any:
    return await asyncio.to_thread(function, *args, **kwargs)


async def _call_database_cancellation_safe(
    function: Any,
    *args: Any,
    **kwargs: Any,
) -> Any:
    """Let a critical SQLite thread finish before propagating cancellation."""
    database_task = asyncio.create_task(
        _call_database(function, *args, **kwargs)
    )
    try:
        return await asyncio.shield(database_task)
    except asyncio.CancelledError:
        await database_task
        raise


async def _messages_with_job_progress(
    messages: AsyncIterable[Any],
    state: HistoryScanState,
    *,
    job_id: int | None,
    worker_name: str | None,
    deadline: Deadline,
    write_checkpoints: bool,
) -> AsyncIterator[Any]:
    """Enforce the monotonic deadline and checkpoint only handled messages.

    Telethon's default newest-to-oldest iterator treats ``offset_id`` as an
    exclusive upper bound. Saving the last handled ID therefore resumes with
    older messages and does not repeat the handled message.
    """
    iterator = messages.__aiter__()
    previous_message_id: int | None = None
    tracker = OPERATION_TRACKER.get()
    stats = tracker.stats if tracker is not None else None

    async def next_message() -> Any:
        await _ensure_telegram_connected(iterator)
        return await iterator.__anext__()

    while True:
        if previous_message_id is not None:
            state.last_completed_message_id = previous_message_id
            if write_checkpoints and job_id is not None and worker_name:
                await _call_database(
                    update_job_resume_offset,
                    job_id,
                    worker_name,
                    previous_message_id,
                )
            previous_message_id = None

        try:
            _set_operation("producer", "iterating_messages")
            retrieval_started = time.monotonic()
            network_before = float(
                getattr(stats, "telegram_network_wait_seconds", 0.0)
            )
            flood_before = float(
                getattr(stats, "telegram_flood_wait_seconds", 0.0)
            )
            try:
                message = await _retry_transient_network_call(
                    next_message,
                    "Telegram message retrieval",
                    deadline=deadline,
                    service="Telegram",
                )
            finally:
                if stats is not None:
                    elapsed = max(0.0, time.monotonic() - retrieval_started)
                    network_delta = max(
                        0.0,
                        float(stats.telegram_network_wait_seconds)
                        - network_before,
                    )
                    flood_delta = max(
                        0.0,
                        float(stats.telegram_flood_wait_seconds)
                        - flood_before,
                    )
                    stats.telegram_message_retrieval_seconds += max(
                        0.0,
                        elapsed - network_delta - flood_delta,
                    )
        except StopAsyncIteration:
            state.reached_end = True
            _mark_operation_progress("telegram")
            return
        except ChannelDeadlineReached:
            state.timed_out = True
            return
        previous_message_id = int(message.id)
        _mark_operation_progress("telegram", message_id=previous_message_id)
        yield message


async def _download_media(
    message: Any,
    local_path: Path,
    stop_event: asyncio.Event,
    deadline: Deadline = None,
    stats: RunStats | None = None,
) -> Path | None:
    retry_index = 0
    runtime = NETWORK_RUNTIME.get()
    waiting_for_network = False
    try:
        while not stop_event.is_set():
            remaining = _deadline_remaining(deadline)
            if remaining is not None and remaining <= 0:
                raise ChannelDeadlineReached
            try:
                _set_operation("producer", "downloading_media")
                attempt_started = time.monotonic()
                try:
                    await _ensure_telegram_connected(message)
                    download = message.download_media(file=str(local_path))
                    if remaining is None:
                        saved_path = await download
                    else:
                        saved_path = await asyncio.wait_for(
                            download,
                            timeout=remaining,
                        )
                finally:
                    if stats is not None:
                        stats.telegram_media_download_seconds += max(
                            0.0,
                            time.monotonic() - attempt_started,
                        )
                if waiting_for_network:
                    if runtime is not None:
                        await runtime.end_wait(
                            "Telegram",
                            active_seconds=max(
                                0.0,
                                time.monotonic() - attempt_started,
                            ),
                        )
                    waiting_for_network = False
                    print(
                        "Connectivity restored for Telegram; resuming "
                        "the current media download."
                    )
                return Path(saved_path) if saved_path else None
            except asyncio.TimeoutError as error:
                if _deadline_reached(deadline):
                    raise ChannelDeadlineReached from error
                transient_error: BaseException = error
            except FloodWaitError as error:
                print(
                    "Telegram requested a pause of "
                    f"{error.seconds} seconds."
                )
                wait_seconds = float(error.seconds)
                remaining = _deadline_remaining(deadline)
                if remaining is not None:
                    wait_seconds = min(
                        wait_seconds,
                        max(0.0, remaining),
                    )
                if wait_seconds <= 0:
                    raise ChannelDeadlineReached
                _set_operation("network", "waiting_for_flood_wait")
                wait_started = time.monotonic()
                try:
                    await asyncio.wait_for(
                        stop_event.wait(),
                        timeout=wait_seconds,
                    )
                except asyncio.TimeoutError:
                    if _deadline_reached(deadline):
                        raise ChannelDeadlineReached
                    continue
                finally:
                    if stats is not None:
                        stats.telegram_flood_wait_seconds += max(
                            0.0,
                            time.monotonic() - wait_started,
                        )
                    _set_operation("network", "idle")
                if stop_event.is_set():
                    return None
                continue
            except Exception as error:
                if not is_transient_network_error(error):
                    raise
                transient_error = error

            if not waiting_for_network:
                waiting_for_network = True
                if runtime is not None:
                    await runtime.begin_wait("Telegram")
            delay_seconds = _network_retry_delay(retry_index)
            retry_index += 1
            print(
                "Network loss detected for Telegram during the current "
                f"media download: {type(transient_error).__name__}. "
                f"Retry {retry_index}; next retry in "
                f"{delay_seconds:.1f} seconds. The media checkpoint and "
                "local data are preserved."
            )
            _set_operation("producer", "waiting_for_download_retry")
            should_retry = await _wait_for_network_retry(
                delay_seconds,
                deadline=deadline,
                stop_event=stop_event,
            )
            if not should_retry:
                return None
        return None
    finally:
        if waiting_for_network and runtime is not None:
            await runtime.end_wait("Telegram")


def _print_progress(stats: RunStats, queue_size: int) -> None:
    stats.last_progress_at = time.monotonic()
    throughput = bytes_to_mb(
        int(stats.average_upload_bytes_per_second)
    )
    tracker = OPERATION_TRACKER.get()
    state_text = (
        f", state {tracker.current_state}"
        if tracker is not None
        else ""
    )
    print(
        "Progress: "
        f"{stats.messages_examined} messages examined, "
        f"{stats.files_queued} files queued, "
        f"{stats.files_uploaded} uploads completed, "
        f"{queue_size} file(s) waiting, "
        f"{stats.failed_items} failed, "
        f"{stats.elapsed_seconds:.1f}s elapsed{state_text}, "
        f"{throughput:.2f} MB/s average upload."
    )


async def _progress_reporter(
    finished: asyncio.Event,
    stats: RunStats,
    queue: asyncio.Queue[object],
) -> None:
    while not finished.is_set():
        try:
            await asyncio.wait_for(
                finished.wait(),
                timeout=PROGRESS_INTERVAL_SECONDS,
            )
        except asyncio.TimeoutError:
            _print_progress(stats, queue.qsize())


async def _stall_reporter(
    finished: asyncio.Event,
    tracker: WorkerOperationTracker,
    *,
    check_seconds: float = STALL_CHECK_SECONDS,
    threshold_seconds: float = STALL_WARNING_SECONDS,
    repeat_seconds: float = STALL_WARNING_REPEAT_SECONDS,
) -> None:
    while not finished.is_set():
        try:
            await asyncio.wait_for(
                finished.wait(),
                timeout=max(0.01, check_seconds),
            )
            return
        except asyncio.TimeoutError:
            lines = tracker.stall_warning_lines(
                threshold_seconds=threshold_seconds,
                repeat_seconds=repeat_seconds,
            )
            if lines:
                print()
                for line in lines:
                    print(line)


async def _resolve_discovery_candidate(
    client: Any,
    normalized_link: str,
    *,
    deadline: Deadline,
) -> ChannelValidationResult:
    async def network_call(
        operation: Callable[[], Awaitable[Any]],
        operation_name: str,
    ) -> Any:
        return await _retry_transient_network_call(
            operation,
            operation_name,
            deadline=deadline,
            service="Telegram",
            retry_timeout_seconds=DISCOVERY_RESOLVE_TIMEOUT_SECONDS,
        )

    return await validate_channel_target(
        client,
        normalized_link,
        network_call=network_call,
        is_transient_error=is_transient_network_error,
    )


def _add_classification_stat(stats: RunStats, classification: str) -> None:
    field_name = {
        "supergroup": "supergroups_rejected",
        "basic_group": "basic_groups_rejected",
        "bot": "bots_rejected",
        "user": "users_rejected",
        "invalid": "unresolved_invalid_candidates",
        "unresolved": "unresolved_invalid_candidates",
        "inaccessible": "unresolved_invalid_candidates",
    }.get(classification)
    if field_name is not None:
        setattr(stats, field_name, int(getattr(stats, field_name)) + 1)


async def _persist_discovery_statistics(
    args: argparse.Namespace,
    stats: RunStats,
) -> None:
    current = {
        name: int(getattr(stats, name))
        for name in DISCOVERY_STAT_FIELDS
    }
    previous: dict[str, int] = getattr(
        args,
        "_persisted_discovery_statistics",
        {},
    )
    delta = {
        name: current[name] - int(previous.get(name, 0))
        for name in DISCOVERY_STAT_FIELDS
        if current[name] > int(previous.get(name, 0))
    }
    if delta:
        await _call_database(record_discovery_statistics, delta)
        args._persisted_discovery_statistics = current


async def _flush_discovered_links(
    args: argparse.Namespace,
    context: ChannelContext,
    stats: RunStats,
) -> None:
    buffer: list[tuple[str, int]] = getattr(args, "_discovered_link_buffer", [])
    if args.dry_run:
        return
    candidates: dict[str, tuple[int, str]] = {}
    for link, message_id in buffer:
        normalized = normalize_telegram_link(link)
        if normalized is not None:
            candidates.setdefault(
                normalized,
                (int(message_id), context.channel_link),
            )
    buffer.clear()

    due_backlog = await _call_database(
        get_due_discovery_resolution_candidates,
        DISCOVERY_RETRY_BATCH_SIZE,
    )
    for deferred in due_backlog:
        candidates.setdefault(
            str(deferred["normalized_link"]),
            (
                int(deferred["source_message_id"]),
                str(deferred["source_channel_link"]),
            ),
        )

    if candidates:
        _set_operation("producer", "discovering_links")
        known = await _call_database(
            get_known_discovered_links, list(candidates)
        )
        stats.already_known_links_skipped += len(known)
        if known:
            await _call_database(
                remove_discovery_resolution_candidates,
                list(known),
            )
        for normalized in known:
            candidates.pop(normalized, None)

        candidates = {
            link: source
            for link, source in candidates.items()
            if (
                link not in _DISCOVERY_RESOLUTION_ATTEMPTED
                or link in _DISCOVERY_CLASSIFICATION_CACHE
            )
        }

        resolved: list[
            tuple[str, int, str, ChannelValidationResult]
        ] = []
        deferred_failures: list[tuple[str, int, str, str]] = []
        permanently_unresolved: list[str] = []
        client = getattr(args, "_telegram_client", None)
        if client is None:
            for normalized_link, (message_id, source_link) in candidates.items():
                _DISCOVERY_RESOLUTION_ATTEMPTED.add(normalized_link)
                deferred_failures.append(
                    (normalized_link, message_id, source_link, "client_unavailable")
                )
        elif candidates:
            semaphore = asyncio.Semaphore(DISCOVERY_RESOLVE_CONCURRENCY)

            async def resolve_one(
                normalized_link: str,
                message_id: int,
                source_link: str,
            ) -> tuple[
                str,
                int,
                str,
                ChannelValidationResult | None,
                BaseException | None,
            ]:
                cached = normalized_link in _DISCOVERY_CLASSIFICATION_CACHE
                _DISCOVERY_RESOLUTION_ATTEMPTED.add(normalized_link)
                if not cached:
                    stats.remote_resolution_attempted += 1
                try:
                    _set_operation("discovery", "waiting_for_discovery_resolution")
                    async with semaphore:
                        _set_operation("discovery", "resolving_discovered_link")
                        target = await _resolve_discovery_candidate(
                            client,
                            normalized_link,
                            deadline=getattr(args, "channel_deadline", None),
                        )
                    return normalized_link, message_id, source_link, target, None
                except asyncio.CancelledError:
                    raise
                except BaseException as error:
                    return normalized_link, message_id, source_link, None, error
                finally:
                    _set_operation("discovery", "idle")

            resolution_started = time.monotonic()
            outcomes = await asyncio.gather(
                *(
                    resolve_one(link, message_id, source_link)
                    for link, (message_id, source_link) in candidates.items()
                )
            )
            stats.discovery_resolution_seconds += max(
                0.0,
                time.monotonic() - resolution_started,
            )
            for link, message_id, source_link, target, error in outcomes:
                if target is not None:
                    resolved.append((link, message_id, source_link, target))
                elif isinstance(error, (asyncio.TimeoutError, ChannelDeadlineReached)):
                    deferred_failures.append(
                        (link, message_id, source_link, type(error).__name__)
                    )
                elif error is not None and is_transient_network_error(error):
                    deferred_failures.append(
                        (link, message_id, source_link, type(error).__name__)
                    )
                else:
                    stats.unresolved_invalid_candidates += 1
                    stats.permanently_unresolved_candidates += 1
                    permanently_unresolved.append(link)

        for link, message_id, source_link, error_name in deferred_failures:
            stats.transient_resolution_failures += 1
            await _call_database(
                defer_discovery_resolution_candidate,
                link,
                source_channel_link=source_link,
                source_message_id=message_id,
                error_message=error_name,
                retry_after_seconds=DISCOVERY_RETRY_AFTER_SECONDS,
            )

        completed_resolution_links = list(permanently_unresolved)
        for normalized_link, message_id, source_link, target in resolved:
            classification = target.classification
            if classification == BROADCAST_CLASSIFICATION:
                stats.broadcast_channels_accepted += 1
            elif classification == "supergroup":
                stats.supergroups_accepted += 1
            elif classification == "basic_group":
                stats.basic_groups_accepted += 1
            else:
                _add_classification_stat(stats, classification)
                if classification == "invalid":
                    stats.invalid_candidates_rejected += 1
                if classification in {"unresolved", "inaccessible"}:
                    stats.permanently_unresolved_candidates += 1
            record = await persist_discovery_validation(
                getattr(args, "_telegram_client", None),
                target,
                discovered_from_job=getattr(args, "channel_job_id", None),
                discovered_from_message_id=message_id,
                auto_join=bool(
                    getattr(args, "auto_join_discovered", AUTO_JOIN_DISCOVERED)
                ),
            )
            if record is not None:
                stats.discovered_links_inserted += int(record.inserted)
                stats.already_known_links_skipped += int(not record.inserted)
                stats.entity_duplicate_channels_skipped += int(
                    record.entity_duplicate
                )
            completed_resolution_links.append(normalized_link)

        if completed_resolution_links:
            await _call_database(
                remove_discovery_resolution_candidates,
                completed_resolution_links,
            )
        _set_operation("producer", "iterating_messages")
    await _persist_discovery_statistics(args, stats)


async def _get_cloud_metadata_before_deadline(
    cloud_key: str,
    deadline: Deadline,
) -> dict[str, object] | None:
    return await _retry_transient_network_call(
        lambda: get_object_metadata(cloud_key),
        "Backblaze object verification",
        deadline=deadline,
        service="Backblaze",
    )


async def media_producer(
    messages: AsyncIterable[Any],
    context: ChannelContext,
    args: argparse.Namespace,
    queue: asyncio.Queue[object],
    stats: RunStats,
    stop_event: asyncio.Event,
    *,
    sequential: bool = False,
) -> None:
    """Download eligible Telegram media and enqueue verified local files."""
    seen_media: set[tuple[str, int, str]] = set()
    deadline: Deadline = getattr(args, "channel_deadline", None)
    discovery_buffer: list[tuple[str, int]] = getattr(
        args, "_discovered_link_buffer", []
    )
    args._discovered_link_buffer = discovery_buffer
    async for message in messages:
        if stop_event.is_set():
            break
        if _deadline_reached(deadline):
            stats.session_timed_out = True
            stop_event.set()
            break

        stats.messages_examined += 1
        message_id = int(message.id)
        _mark_operation_progress("message", message_id=message_id)

        self_links: set[str] = getattr(
            args,
            "current_channel_normalized_links",
            {normalize_telegram_link(context.channel_link)},
        )
        _set_operation("producer", "discovering_links")
        extracted_links = extract_telegram_links_from_message(message)
        if isinstance(extracted_links, ExtractedTelegramLinks):
            stats.telegram_candidates_found += (
                extracted_links.candidates_found
            )
            stats.service_deep_links_rejected += (
                extracted_links.service_links_rejected
            )
            stats.unresolved_invalid_candidates += (
                extracted_links.invalid_candidates
            )
            stats.invalid_candidates_rejected += (
                extracted_links.invalid_candidates
            )
        for discovered_link in extracted_links:
            if discovered_link not in self_links:
                discovery_buffer.append((discovered_link, int(message.id)))
        if len(discovery_buffer) >= DISCOVERY_BATCH_SIZE:
            await _flush_discovered_links(args, context, stats)
        _set_operation("producer", "checking_media_checkpoint")

        if not message_matches_date_filters(
            message.date,
            args.after,
            args.before,
        ):
            stats.skipped_by_date += 1
            continue

        if message.photo:
            media_type = "photo"
            media_folder_name = "photos"
            local_folder = context.photos_folder
        elif message.video:
            media_type = "video"
            media_folder_name = "videos"
            local_folder = context.videos_folder
        else:
            stats.non_media_skipped += 1
            continue

        media_identity = (
            context.channel_key,
            int(message.id),
            media_type,
        )
        if media_identity in seen_media:
            continue
        seen_media.add(media_identity)

        media_size = get_media_size(message)
        if (
            args.max_file_mb is not None
            and media_size is not None
            and bytes_to_mb(media_size) > args.max_file_mb
        ):
            stats.skipped_by_size += 1
            continue

        extension = get_media_extension(message)
        filename = f"message_{message.id}{extension}"
        default_local_path = local_folder / filename
        cloud_key = (
            f"telegram-media/{context.safe_channel_name}/"
            f"{media_folder_name}/{filename}"
        )

        record = await _call_database(
            get_media_record,
            context.channel_key,
            message.id,
            media_type,
        )
        verification_mode = bool(
            getattr(args, "verify_existing_cloud", False)
        )
        if (
            record
            and record["status"] == "completed"
            and (
                not verification_mode
                or _completed_record_has_size_verification(record, media_size)
            )
        ):
            stats.completed_skipped += 1
            continue

        if args.dry_run:
            size_text = (
                f"{bytes_to_mb(media_size):.2f} MB"
                if media_size is not None
                else "unknown size"
            )
            print(
                f"Would process message {message.id}: "
                f"{media_folder_name}, {size_text}"
            )
            continue

        verification_cloud_key = (
            str(record["cloud_key"])
            if record is not None and record.get("cloud_key")
            else cloud_key
        )
        if verification_mode:
            try:
                cloud_metadata = await _get_cloud_metadata_before_deadline(
                    verification_cloud_key,
                    deadline,
                )
            except ChannelDeadlineReached:
                stats.session_timed_out = True
                stop_event.set()
                break
            cloud_size = (
                int(cloud_metadata["cloud_size"])
                if cloud_metadata is not None
                else None
            )
            size_matches = (
                cloud_size is not None
                and media_size is not None
                and cloud_size == media_size
            )
            if cloud_metadata is not None and size_matches:
                await _call_database(
                    register_media,
                    channel_key=context.channel_key,
                    channel_title=context.channel_title,
                    channel_link=context.channel_link,
                    message_id=message.id,
                    media_type=media_type,
                    telegram_file_size=media_size,
                    local_filename=filename,
                    local_path=str(default_local_path),
                    file_extension=extension,
                    cloud_key=verification_cloud_key,
                )
                await _call_database(
                    mark_media_completed,
                    context.channel_key,
                    message.id,
                    media_type,
                    cloud_size,
                    str(cloud_metadata.get("etag") or ""),
                )
                stats.completed_skipped += 1
                continue

        if record and record["status"] == "failed" and not args.retry_failed:
            continue

        await _call_database(
            register_media,
            channel_key=context.channel_key,
            channel_title=context.channel_title,
            channel_link=context.channel_link,
            message_id=message.id,
            media_type=media_type,
            telegram_file_size=media_size,
            local_filename=filename,
            local_path=str(default_local_path),
            file_extension=extension,
            cloud_key=cloud_key,
        )
        record = await _call_database(
            get_media_record,
            context.channel_key,
            message.id,
            media_type,
        )
        if record is None:
            raise RuntimeError("Media checkpoint registration failed.")

        stored_path = record.get("local_path") or record.get("local_filename")
        local_path = Path(str(stored_path)) if stored_path else default_local_path
        if not local_path.is_absolute():
            local_path = local_folder / local_path
        recorded_local_size = record.get("local_size")
        expected_reuse_size = (
            media_size
            if media_size is not None
            else (
                int(recorded_local_size)
                if recorded_local_size is not None
                else None
            )
        )
        reusable_local_file = await asyncio.to_thread(
            _local_file_is_reusable,
            local_path,
            expected_reuse_size,
        )

        if reusable_local_file:
            actual_local_size = await asyncio.to_thread(
                lambda: local_path.stat().st_size
            )
            await _call_database(
                mark_media_downloaded,
                context.channel_key,
                message.id,
                media_type,
                str(local_path),
                actual_local_size,
                extension,
            )
        else:
            space_available = await wait_for_download_space(
                media_size,
                stop_event,
                stats,
                deadline=deadline,
            )
            if not space_available:
                break

            await asyncio.to_thread(
                _remove_temp_file_if_safe,
                local_path,
                context.photos_folder.parent,
            )

            await _call_database(
                mark_media_downloading,
                context.channel_key,
                message.id,
                media_type,
            )
            download_verified = False
            try:
                actual_local_path = await _download_media(
                    message,
                    default_local_path,
                    stop_event,
                    deadline,
                    stats,
                )
                if actual_local_path is None:
                    raise RuntimeError("Telegram returned no local file.")
                if not await asyncio.to_thread(actual_local_path.is_file):
                    raise RuntimeError("Telegram download file is missing.")
                local_path = actual_local_path
                actual_local_size = await asyncio.to_thread(
                    lambda: local_path.stat().st_size
                )
                if actual_local_size <= 0:
                    raise RuntimeError("Telegram download file is empty.")
                if (
                    media_size is not None
                    and actual_local_size != media_size
                ):
                    raise RuntimeError(
                        "Telegram download size does not match the "
                        "reported media size."
                    )
                download_verified = True
                await _call_database(
                    mark_media_downloaded,
                    context.channel_key,
                    message.id,
                    media_type,
                    str(local_path),
                    actual_local_size,
                    extension,
                )
                stats.files_downloaded += 1
                _mark_operation_progress(
                    "download",
                    message_id=message_id,
                )
            except asyncio.CancelledError:
                raise
            except ChannelDeadlineReached:
                stats.session_timed_out = True
                stop_event.set()
                await _call_database(
                    mark_media_queued,
                    context.channel_key,
                    message.id,
                    media_type,
                )
                break
            except Exception as error:
                stats.failed_downloads += 1
                if not download_verified:
                    await asyncio.to_thread(
                        _remove_temp_file_if_safe,
                        default_local_path,
                        context.photos_folder.parent,
                    )
                await _call_database(
                    mark_media_failed,
                    context.channel_key,
                    message.id,
                    media_type,
                    f"{type(error).__name__}: {error}",
                )
                print(
                    f"Download failed for message {message.id}: "
                    f"{type(error).__name__}: {error}"
                )
                continue

        item = UploadItem(
            local_path=local_path,
            cloud_key=cloud_key,
            message_id=message.id,
            media_type=media_type,
            expected_telegram_size=media_size,
            channel_key=context.channel_key,
            channel_title=context.channel_title,
            channel_link=context.channel_link,
            local_size=actual_local_size,
            file_extension=extension,
        )
        queue_was_full = queue.full()
        _set_operation(
            "producer",
            "waiting_for_upload_queue" if queue_was_full else "queueing_media",
        )
        queue_wait_started = time.monotonic()
        try:
            await queue.put(item)
        finally:
            if queue_was_full:
                stats.producer_queue_wait_seconds += (
                    time.monotonic() - queue_wait_started
                )
        tracker = OPERATION_TRACKER.get()
        if tracker is not None:
            tracker.queue_size = queue.qsize()
        stats.queued_local_bytes += actual_local_size
        stats.peak_queued_local_bytes = max(
            stats.peak_queued_local_bytes,
            stats.queued_local_bytes,
        )
        if media_type == "photo":
            stats.photos_queued += 1
        else:
            stats.videos_queued += 1

        if sequential:
            _set_operation("producer", "waiting_for_upload_queue")
            await queue.join()
        _set_operation("producer", "iterating_messages")

    await _flush_discovered_links(args, context, stats)
    _set_operation("producer", "idle")


async def _upload_file_with_transient_retry(
    item: UploadItem,
    *,
    deadline: Deadline,
    stats: RunStats | None = None,
) -> dict[str, object]:
    retry_index = 0
    runtime = NETWORK_RUNTIME.get()
    waiting_for_network = False
    try:
        while True:
            if _deadline_reached(deadline):
                raise ChannelDeadlineReached
            try:
                _set_operation("uploader", "uploading_b2")
                attempt_started = time.monotonic()
                try:
                    result = await upload_file(
                        local_path=item.local_path,
                        cloud_key=item.cloud_key,
                    )
                finally:
                    if stats is not None:
                        stats.upload_seconds += max(
                            0.0,
                            time.monotonic() - attempt_started,
                        )
            except asyncio.CancelledError:
                raise
            except Exception as error:
                if not is_transient_network_error(error):
                    raise
                if not waiting_for_network:
                    waiting_for_network = True
                    if runtime is not None:
                        await runtime.begin_wait("Backblaze")
                delay_seconds = _network_retry_delay(retry_index)
                retry_index += 1
                print(
                    "Network loss detected for Backblaze during upload "
                    f"of message {item.message_id}: "
                    f"{type(error).__name__}. Retry {retry_index}; next "
                    f"retry in {delay_seconds:.1f} seconds. The verified "
                    "local file is preserved."
                )
                await _wait_for_network_retry(
                    delay_seconds,
                    deadline=deadline,
                )
                continue
            if waiting_for_network:
                if runtime is not None:
                    await runtime.end_wait(
                        "Backblaze",
                        active_seconds=max(
                            0.0,
                            time.monotonic() - attempt_started,
                        ),
                    )
                waiting_for_network = False
                print(
                    "Connectivity restored for Backblaze; the current "
                    "upload was verified and processing will continue."
                )
            return result
    finally:
        if waiting_for_network and runtime is not None:
            await runtime.end_wait("Backblaze")


async def uploader_consumer(
    queue: asyncio.Queue[object],
    args: argparse.Namespace,
    stats: RunStats,
) -> None:
    """Upload queued files one at a time and persist each outcome."""
    while True:
        _set_operation("uploader", "idle")
        idle_started = time.monotonic()
        queued_value = await queue.get()
        stats.uploader_idle_seconds += time.monotonic() - idle_started
        tracker = OPERATION_TRACKER.get()
        if tracker is not None:
            tracker.queue_size = queue.qsize()
        try:
            if queued_value is QUEUE_SENTINEL:
                return
            if not isinstance(queued_value, UploadItem):
                raise TypeError("Unexpected upload queue item.")
            item = queued_value
            stats.queued_local_bytes = max(
                0,
                stats.queued_local_bytes - item.local_size,
            )

            upload_grace_deadline: Deadline = getattr(
                args, "upload_grace_deadline", None
            )
            if _deadline_reached(upload_grace_deadline):
                print(
                    f"Upload grace period ended before message "
                    f"{item.message_id}; the verified local file remains "
                    "resumable."
                )
                continue

            try:
                await _call_database(
                    mark_media_uploading,
                    item.channel_key,
                    item.message_id,
                    item.media_type,
                )
                upload_result = await _upload_file_with_transient_retry(
                    item,
                    deadline=upload_grace_deadline,
                    stats=stats,
                )
                _set_operation("uploader", "verifying_b2")
                verification_started = time.monotonic()
                try:
                    current_local_size = await asyncio.to_thread(
                        lambda: item.local_path.stat().st_size
                    )
                    cloud_size = int(upload_result["cloud_size"])
                    if current_local_size != item.local_size:
                        raise RuntimeError(
                            "Local file size changed after it was queued."
                        )
                    if cloud_size != item.local_size:
                        raise RuntimeError(
                            "Upload verification failed because local and "
                            "cloud file sizes do not match."
                        )

                    await _call_database(
                        mark_media_completed,
                        item.channel_key,
                        item.message_id,
                        item.media_type,
                        cloud_size,
                        str(upload_result.get("etag", "")),
                    )
                finally:
                    stats.b2_verification_seconds += max(
                        0.0,
                        time.monotonic() - verification_started,
                    )
            except asyncio.CancelledError:
                raise
            except ChannelDeadlineReached:
                await _call_database(
                    mark_media_downloaded,
                    item.channel_key,
                    item.message_id,
                    item.media_type,
                    str(item.local_path),
                    item.local_size,
                    item.file_extension,
                )
                print(
                    f"Upload grace period ended while message "
                    f"{item.message_id} was waiting for the network; "
                    "the verified local file and checkpoint remain resumable."
                )
                continue
            except Exception as error:
                stats.failed_uploads += 1
                with contextlib.suppress(Exception):
                    await _call_database(
                        mark_media_failed,
                        item.channel_key,
                        item.message_id,
                        item.media_type,
                        f"{type(error).__name__}: {error}",
                    )
                print(
                    f"Upload failed for message {item.message_id}; "
                    f"local file kept: {type(error).__name__}: {error}"
                )
                continue

            stats.files_uploaded += 1
            stats.uploaded_bytes += cloud_size
            _mark_operation_progress("b2", message_id=item.message_id)

            should_delete = (
                DELETE_LOCAL_AFTER_UPLOAD and not args.keep_local
            )
            if should_delete:
                try:
                    await asyncio.to_thread(
                        item.local_path.unlink,
                        missing_ok=True,
                    )
                    stats.temporary_files_deleted += 1
                except OSError as error:
                    print(
                        f"Uploaded message {item.message_id}, but could "
                        f"not delete its local file: {error}"
                    )

            if stats.files_uploaded % PROGRESS_UPLOAD_INTERVAL == 0:
                _print_progress(stats, queue.qsize())
        finally:
            queue.task_done()


async def run_media_pipeline(
    messages: AsyncIterable[Any],
    context: ChannelContext,
    args: argparse.Namespace,
    stats: RunStats,
) -> None:
    """Run one producer and one consumer with bounded backpressure."""
    queue: asyncio.Queue[object] = asyncio.Queue(
        maxsize=args.queue_size
    )
    stop_event = asyncio.Event()
    progress_finished = asyncio.Event()
    stats.last_progress_at = time.monotonic()

    consumer_task = asyncio.create_task(
        uploader_consumer(queue, args, stats)
    )
    progress_task = asyncio.create_task(
        _progress_reporter(progress_finished, stats, queue)
    )
    producer_task = asyncio.create_task(
        media_producer(
            messages,
            context,
            args,
            queue,
            stats,
            stop_event,
            sequential=args.no_pipeline,
        )
    )

    async def cancel_producer() -> None:
        stop_event.set()
        if not producer_task.done():
            producer_task.cancel()
        with contextlib.suppress(BaseException):
            await producer_task

    async def drain_abandoned_queue() -> None:
        """Acknowledge abandoned queue values without deleting local files."""
        while True:
            try:
                queue.get_nowait()
            except asyncio.QueueEmpty:
                return
            else:
                queue.task_done()

    def consumer_failure() -> RuntimeError:
        if consumer_task.cancelled():
            return RuntimeError("Upload consumer was unexpectedly cancelled.")
        error = consumer_task.exception()
        if error is None:
            return RuntimeError(
                "Upload consumer stopped before receiving its sentinel."
            )
        return RuntimeError(
            f"Upload consumer stopped unexpectedly: "
            f"{type(error).__name__}: {error}"
        )

    async def finish_current_uploads() -> None:
        """Send the sentinel and monitor both join and consumer completion."""
        if consumer_task.done():
            await drain_abandoned_queue()
            await queue.join()
            raise consumer_failure()

        sentinel_task = asyncio.create_task(queue.put(QUEUE_SENTINEL))
        sentinel_done, _ = await asyncio.wait(
            {sentinel_task, consumer_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if consumer_task in sentinel_done and not sentinel_task.done():
            sentinel_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await sentinel_task
            await drain_abandoned_queue()
            await queue.join()
            raise consumer_failure()
        await sentinel_task

        join_task = asyncio.create_task(queue.join())
        join_done, _ = await asyncio.wait(
            {join_task, consumer_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if consumer_task in join_done:
            if consumer_task.cancelled() or consumer_task.exception() is not None:
                await drain_abandoned_queue()
                await join_task
                raise consumer_failure()
        await join_task
        await consumer_task

    interrupted = False
    producer_error: BaseException | None = None
    shutdown_error: BaseException | None = None
    try:
        first_done, _ = await asyncio.wait(
            {producer_task, consumer_task},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if consumer_task in first_done:
            raise consumer_failure()
        await producer_task
    except asyncio.CancelledError:
        interrupted = True
        await cancel_producer()
    except BaseException as error:
        producer_error = error
        await cancel_producer()
    finally:
        shutdown_task = asyncio.create_task(finish_current_uploads())
        try:
            try:
                # Shield the consumer so Ctrl+C does not interrupt a boto3
                # upload that is already in progress.
                await asyncio.shield(shutdown_task)
            except asyncio.CancelledError:
                interrupted = True
                await cancel_producer()
                await asyncio.shield(shutdown_task)
        except BaseException as error:
            shutdown_error = error
        finally:
            progress_finished.set()
            with contextlib.suppress(asyncio.CancelledError, Exception):
                await progress_task

    if producer_error is not None:
        raise producer_error
    if shutdown_error is not None:
        raise shutdown_error
    if interrupted:
        raise ProcessingInterrupted("Stopped by user.")


def _create_channel_context(
    entity: Any,
    channel_title: str,
    channel_link: str,
    temporary_directory: Path,
    cloud_folder_name: str | None = None,
) -> ChannelContext:
    safe_channel_name = cloud_folder_name or safe_folder_name(channel_title)
    channel_folder = temporary_directory / safe_channel_name
    return ChannelContext(
        channel_key=get_channel_key(entity),
        channel_title=channel_title,
        channel_link=channel_link,
        safe_channel_name=safe_channel_name,
        photos_folder=channel_folder / "photos",
        videos_folder=channel_folder / "videos",
        temporary_directory=temporary_directory,
    )


def _remove_empty_temp_folders(context: ChannelContext) -> None:
    channel_folder = context.photos_folder.parent
    for folder in (
        context.photos_folder,
        context.videos_folder,
        channel_folder,
    ):
        try:
            if folder.exists() and not any(folder.iterdir()):
                folder.rmdir()
        except OSError:
            pass


def _friendly_channel_error(error: BaseException) -> str:
    if isinstance(error, ChannelPrivateError):
        return (
            "This channel is private or the Telegram account "
            "cannot access it."
        )
    if isinstance(error, (InviteHashExpiredError, InviteHashInvalidError)):
        return "The private invitation link is invalid or expired."
    if isinstance(error, (UsernameInvalidError, UsernameNotOccupiedError)):
        return "The Telegram username or link is invalid."
    if isinstance(error, ProcessingInterrupted):
        return "Stopped by user; incomplete media remains resumable."
    if isinstance(error, asyncio.CancelledError):
        return "Stopped by user; incomplete media remains resumable."
    return f"{type(error).__name__}: {error}"


def _safe_link_for_log(value: str) -> str:
    normalized = normalize_telegram_link(value)
    if normalized is None:
        return "[invalid Telegram link]"
    path = normalized.removeprefix("https://t.me/")
    if path.startswith("+") or path.lower().startswith("joinchat/"):
        return "[private Telegram invite]"
    return normalized


def _print_configuration(
    args: argparse.Namespace,
    context: ChannelContext,
) -> None:
    message_scope = (
        "complete accessible history"
        if args.all
        else f"latest {args.limit} messages"
    )
    print()
    print(f"Telegram profile: {args.account}")
    print(f"Broadcast channel: {context.channel_title}")
    print(f"Input link: {_safe_link_for_log(args.telegram_link)}")
    print(f"Message scope: {message_scope}")
    if args.after:
        print(f"After date: {args.after.date()}")
    if args.before:
        print(f"Before date: {args.before.date()}")
    size_limit = (
        "none" if args.max_file_mb is None else f"{args.max_file_mb} MB"
    )
    print(f"File-size limit: {size_limit}")
    print(f"Local safety reserve: {MIN_FREE_DISK_GB} GB")
    print(f"Dry run: {'yes' if args.dry_run else 'no'}")
    mode = "sequential" if args.no_pipeline else "pipeline"
    print(f"Processing mode: {mode} (queue size {args.queue_size})")
    print()


def _print_summary(
    stats: RunStats,
    elapsed_seconds: float,
    link_status: str | None,
    link_counts: dict[str, int],
    media_counts: dict[str, int] | None,
) -> None:
    throughput = stats.average_upload_bytes_per_second
    print()
    print("Run summary")
    print(f"Messages examined: {stats.messages_examined}")
    print(f"Photos queued: {stats.photos_queued}")
    print(f"Videos queued: {stats.videos_queued}")
    print(
        "SQLite-completed media skipped: "
        f"{stats.completed_skipped}"
    )
    print(f"Files downloaded: {stats.files_downloaded}")
    print(f"Files uploaded: {stats.files_uploaded}")
    print(
        "Temporary files deleted: "
        f"{stats.temporary_files_deleted}"
    )
    print(f"Failed downloads: {stats.failed_downloads}")
    print(f"Failed uploads: {stats.failed_uploads}")
    print(f"Files skipped by date: {stats.skipped_by_date}")
    print(f"Files skipped by size: {stats.skipped_by_size}")
    print(f"Disk-space wait events: {stats.disk_wait_events}")
    print(f"Time waiting for disk space: {stats.disk_wait_seconds:.1f} seconds")
    print(f"Elapsed time: {elapsed_seconds:.1f} seconds")
    print(
        "Average upload throughput: "
        f"{bytes_to_mb(int(throughput)):.2f} MB/s"
    )
    print(
        "Producer waiting on full queue: "
        f"{stats.producer_queue_wait_seconds:.3f} seconds"
    )
    print(
        "Uploader idle time: "
        f"{stats.uploader_idle_seconds:.3f} seconds"
    )
    print(
        "Peak queued local data: "
        f"{bytes_to_mb(stats.peak_queued_local_bytes):.2f} MB"
    )
    producer_lane_seconds = sum(
        (
            stats.telegram_message_retrieval_seconds,
            stats.telegram_media_download_seconds,
            stats.telegram_network_wait_seconds,
            stats.telegram_flood_wait_seconds,
            stats.discovery_resolution_seconds,
            stats.producer_queue_wait_seconds,
            stats.disk_wait_seconds,
        )
    )
    uploader_lane_seconds = sum(
        (
            stats.upload_seconds,
            stats.b2_network_wait_seconds,
            stats.b2_verification_seconds,
            stats.uploader_idle_seconds,
        )
    )
    other_seconds = max(
        0.0,
        elapsed_seconds - max(producer_lane_seconds, uploader_lane_seconds),
    )

    def print_timing(label: str, seconds: float) -> None:
        percentage = (
            (max(0.0, seconds) / elapsed_seconds) * 100.0
            if elapsed_seconds > 0
            else 0.0
        )
        print(f"  {label}: {seconds:.3f} seconds ({percentage:.1f}%)")

    print("Performance breakdown (pipeline components may overlap):")
    print_timing(
        "Telegram message retrieval",
        stats.telegram_message_retrieval_seconds,
    )
    print_timing(
        "Telegram media downloading",
        stats.telegram_media_download_seconds,
    )
    print_timing(
        "Telegram reconnect/network waits",
        stats.telegram_network_wait_seconds,
    )
    print_timing("Telegram FloodWait", stats.telegram_flood_wait_seconds)
    print_timing(
        "Discovered-link resolution",
        stats.discovery_resolution_seconds,
    )
    print_timing(
        "Waiting for upload queue",
        stats.producer_queue_wait_seconds,
    )
    print_timing("Backblaze uploading", stats.upload_seconds)
    print_timing(
        "Backblaze retries/network waits",
        stats.b2_network_wait_seconds,
    )
    print_timing("Backblaze verification", stats.b2_verification_seconds)
    print_timing("Uploader idle", stats.uploader_idle_seconds)
    print_timing("Disk-space wait", stats.disk_wait_seconds)
    print_timing("Other processing", other_seconds)
    print(f"Current channel link status: {link_status or 'unknown'}")
    print(f"Total completed channel links: {link_counts['completed']}")
    print(f"Total pending channel links: {link_counts['pending']}")
    print(f"Total failed channel links: {link_counts['failed']}")
    print(f"Telegram candidates found: {stats.telegram_candidates_found}")
    print(
        "Already-known links skipped: "
        f"{stats.already_known_links_skipped}"
    )
    print(
        "Remote resolution attempted: "
        f"{stats.remote_resolution_attempted}"
    )
    print(
        "Broadcast channels accepted: "
        f"{stats.broadcast_channels_accepted}"
    )
    print(f"Supergroups accepted: {stats.supergroups_accepted}")
    print(f"Basic groups accepted: {stats.basic_groups_accepted}")
    print(f"Bots rejected: {stats.bots_rejected}")
    print(f"Users rejected: {stats.users_rejected}")
    print(
        "Service/deep links rejected: "
        f"{stats.service_deep_links_rejected}"
    )
    print(
        "Unresolved/invalid candidates: "
        f"{stats.unresolved_invalid_candidates}"
    )
    print(
        "Invalid candidates rejected: "
        f"{stats.invalid_candidates_rejected}"
    )
    print(
        "Transient resolution failures: "
        f"{stats.transient_resolution_failures}"
    )
    print(
        "Permanently unresolved candidates: "
        f"{stats.permanently_unresolved_candidates}"
    )
    print(
        "Entity-duplicate channels skipped: "
        f"{stats.entity_duplicate_channels_skipped}"
    )
    if media_counts is not None:
        status_order = (
            "queued",
            "downloading",
            "downloaded",
            "uploading",
            "completed",
            "failed",
        )
        count_text = ", ".join(
            f"{status}={media_counts[status]}" for status in status_order
        )
        print(f"Current channel media counts: {count_text}")


async def process_channel(args: argparse.Namespace) -> ChannelRunResult:
    started_at = time.monotonic()
    stats = RunStats(started_at=started_at)
    tracker = getattr(args, "_operation_tracker", OPERATION_TRACKER.get())
    if tracker is not None:
        tracker.stats = stats
    runtime = NETWORK_RUNTIME.get()
    if runtime is not None:
        runtime.stats = stats
        runtime.tracker = tracker
    _set_operation("main", "connecting_telegram")
    profile = get_account_profile(args.account)
    context: ChannelContext | None = None
    link_tracking_started = False
    run_succeeded = False
    failure_message: str | None = None
    failure_status = "failed"
    validation_result: ChannelValidationResult | None = None
    skipped_non_channel = False
    cancellation_requested = False
    queue_job_id: int | None = getattr(args, "channel_job_id", None)
    queue_should_finish = True
    scan_state = HistoryScanState()
    is_dry_run = bool(args.dry_run)
    input_policy = input_policy_for_source(
        getattr(args, "source_type", None)
    )

    if not is_dry_run:
        await _call_database(initialize_database)
        await _call_database(initialize_media_database)
        await _call_database(migrate_channel_jobs_database)
    client: TelegramClient | None = None

    try:
        await asyncio.to_thread(
            profile.session_path.parent.mkdir,
            parents=True,
            exist_ok=True,
        )
        client = TelegramClient(
            str(profile.session_path),
            profile.api_id,
            profile.api_hash,
        )
        print(f"Connecting Telegram profile: {profile.name}")
        channel_deadline: Deadline = getattr(
            args, "channel_deadline", None
        )
        await _retry_transient_network_call(
            client.connect,
            "Telegram connection",
            deadline=channel_deadline,
            service="Telegram",
        )
        is_authorized = await _retry_transient_network_call(
            client.is_user_authorized,
            "Telegram authorization verification",
            deadline=channel_deadline,
            service="Telegram",
        )
        if not is_authorized:
            raise RuntimeError(
                "Telegram session is not authorized. Run "
                f"python login.py --account {profile.name} first."
            )

        if input_policy is InputPolicy.MESSAGE_DISCOVERY:
            print("Validating discovered Telegram channel or group...")
        else:
            print("Resolving manually supplied Telegram target...")
        _set_operation("main", "resolving_target")

        async def validation_network_call(
            operation: Callable[[], Awaitable[Any]],
            operation_name: str,
        ) -> Any:
            return await _retry_transient_network_call(
                operation,
                operation_name,
                deadline=channel_deadline,
                service="Telegram",
            )

        stored_classification = getattr(
            args,
            "target_classification",
            None,
        )
        if (
            input_policy is InputPolicy.MESSAGE_DISCOVERY
            and stored_classification
            not in DISCOVERED_ACCEPTED_CLASSIFICATIONS
        ):
            validation_result = ChannelValidationResult(
                is_broadcast_channel=False,
                classification=str(stored_classification or "unresolved"),
                entity_type=getattr(args, "entity_type", None),
                entity_id=getattr(args, "entity_id", None),
                title=None,
                normalized_link=(
                    normalize_telegram_link(args.telegram_link) or ""
                ),
                reason=(
                    "Defensive worker preflight rejected a discovered job "
                    "that was not stored as an accepted channel or group."
                ),
            )
        else:
            validation_result = await validate_channel_target(
                client,
                args.telegram_link,
                network_call=validation_network_call,
                is_transient_error=is_transient_network_error,
            )
        entity = validation_result.entity
        if not validation_allows_history_attempt(
            validation_result,
            input_policy,
        ):
            raise ChannelTargetRejected(validation_result)
        channel_title = str(
            getattr(
                entity,
                "title",
                getattr(entity, "username", "unknown-channel"),
            )
        )
        current_channel_links = {
            normalized
            for normalized in (
                normalize_telegram_link(args.telegram_link),
                normalize_telegram_link(
                    f"https://t.me/{getattr(entity, 'username', '')}"
                ),
            )
            if normalized is not None
        }
        args.current_channel_normalized_links = current_channel_links
        args._telegram_client = client
        context = _create_channel_context(
            entity,
            channel_title,
            args.telegram_link,
            profile.temporary_directory,
            getattr(args, "cloud_folder_name", None),
        )
        if queue_job_id is not None and not is_dry_run:
            binding = await _call_database_cancellation_safe(
                bind_job_entity,
                queue_job_id,
                validation_result.entity_type
                or type(entity).__name__.casefold(),
                int(getattr(entity, "id")),
                classification=validation_result.classification,
                channel_title=channel_title,
                cloud_folder_name=context.safe_channel_name,
                validation_reason=validation_result.reason,
            )
            queue_job_id = binding.job_id
            queue_should_finish = binding.should_process
            args.channel_job_id = binding.job_id
            args.queue_should_finish = binding.should_process
            context = _create_channel_context(
                entity,
                channel_title,
                args.telegram_link,
                profile.temporary_directory,
                binding.cloud_folder_name,
            )
            if not binding.should_process:
                raise EntityJobAlreadyHandled(
                    "This Telegram entity is already queued or completed."
                )
        if not is_dry_run:
            # Start legacy tracking only after the source-aware preflight.
            link_tracking_started = True
            await _call_database_cancellation_safe(
                mark_link_processing,
                args.telegram_link,
                channel_title,
            )
            recovered_count = await _call_database(
                reset_incomplete_media_for_channel,
                context.channel_key,
                retry_failed=args.retry_failed,
            )
            await asyncio.to_thread(
                context.photos_folder.mkdir,
                parents=True,
                exist_ok=True,
            )
            await asyncio.to_thread(
                context.videos_folder.mkdir,
                parents=True,
                exist_ok=True,
            )
        else:
            recovered_count = 0

        _print_configuration(args, context)
        if recovered_count:
            print(f"Recoverable media checkpoints reset: {recovered_count}")

        link_cloud_key = (
            f"telegram-media/{context.safe_channel_name}/link.txt"
        )
        if is_dry_run:
            print(f"Dry run: would upload {link_cloud_key}")
        elif (
            _deadline_reached(getattr(args, "channel_deadline", None))
        ):
            scan_state.timed_out = True
        else:
            await _retry_transient_network_call(
                lambda: upload_text(
                    text_content=args.telegram_link.strip() + "\n",
                    cloud_key=link_cloud_key,
                ),
                "Backblaze channel metadata upload",
                deadline=channel_deadline,
                service="Backblaze",
            )
            print("link.txt upload verified.")

        message_limit = None if args.all else args.limit
        resume_offset = getattr(args, "resume_offset_message_id", None)
        raw_messages: AsyncIterable[Any] = client.iter_messages(
            entity,
            limit=message_limit,
            offset_id=resume_offset or 0,
        )
        messages = _messages_with_job_progress(
            raw_messages,
            scan_state,
            job_id=queue_job_id,
            worker_name=getattr(args, "worker_name", None),
            deadline=getattr(args, "channel_deadline", None),
            write_checkpoints=(queue_job_id is not None and not is_dry_run),
        )
        _set_operation("main", "iterating_messages")
        await run_media_pipeline(messages, context, args, stats)
        stats.session_timed_out = (
            stats.session_timed_out or scan_state.timed_out
        )
        if queue_job_id is not None and not is_dry_run:
            await _call_database_cancellation_safe(
                record_job_scan_state,
                queue_job_id,
                str(getattr(args, "worker_name")),
                history_scan_complete=(
                    scan_state.reached_end and not stats.session_timed_out
                ),
                resume_offset_message_id=scan_state.last_completed_message_id,
            )
        run_succeeded = True
    except ChannelTargetRejected as error:
        validation_result = error.result
        skipped_non_channel = (
            input_policy is InputPolicy.MESSAGE_DISCOVERY
            and not validation_result.is_broadcast_channel
        )
        if input_policy is InputPolicy.MANUAL_OR_BATCH:
            classification = validation_result.classification.replace("_", " ")
            failure_message = (
                "The manually supplied Telegram target could not be resolved "
                "to an accessible message-history entity for this account "
                f"(classification: {classification})."
            )
            failure_status = "inaccessible"
        elif validation_result.is_broadcast_channel:
            failure_message = (
                "The target is a broadcast channel, but this Telegram "
                "account does not expose an accessible entity for scraping."
            )
            failure_status = "inaccessible"
        else:
            classification = validation_result.classification.replace("_", " ")
            failure_message = (
                f"Skipped discovered Telegram {classification}; only newly "
                "discovered broadcast channels are eligible."
            )
            failure_status = (
                "excluded_non_channel"
                if is_confirmed_non_channel(validation_result.classification)
                else "inaccessible"
            )
        print(failure_message)
    except EntityJobAlreadyHandled as error:
        run_succeeded = True
        print(str(error))
    except ChannelDeadlineReached:
        stats.session_timed_out = True
        run_succeeded = True
        failure_message = (
            "The channel active-processing session reached its deadline."
        )
    except asyncio.CancelledError as error:
        cancellation_requested = True
        failure_message = _friendly_channel_error(error)
        print(failure_message)
    except BaseException as error:
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        if isinstance(
            error,
            (
                ChannelPrivateError,
                InviteHashExpiredError,
                InviteHashInvalidError,
                UsernameInvalidError,
                UsernameNotOccupiedError,
            ),
        ):
            failure_status = "inaccessible"
        failure_message = _friendly_channel_error(error)
        print(failure_message)
    finally:
        _set_operation("main", "finishing_channel")
        if context is not None:
            with contextlib.suppress(Exception):
                await _flush_discovered_links(args, context, stats)
        if client is not None:
            with contextlib.suppress(Exception):
                await client.disconnect()
        if context is not None:
            await asyncio.to_thread(_remove_empty_temp_folders, context)

    if cancellation_requested:
        if link_tracking_started:
            await _call_database_cancellation_safe(
                mark_link_failed,
                args.telegram_link,
                failure_message or "Channel processing was interrupted.",
            )
        raise asyncio.CancelledError

    media_counts = (
        await _call_database(
            get_media_counts_for_channel,
            context.channel_key,
        )
        if context is not None
        else None
    )
    if (
        queue_job_id is not None
        and queue_should_finish
        and run_succeeded
        and media_counts is not None
    ):
        unfinished_media = sum(
            media_counts[status]
            for status in (
                "queued",
                "downloading",
                "downloaded",
                "uploading",
                "failed",
            )
        )
        if unfinished_media:
            run_succeeded = False
            failure_message = (
                f"Channel scan ended with {unfinished_media} unfinished "
                "media checkpoint(s)."
            )

    history_scan_complete = (
        scan_state.reached_end and not stats.session_timed_out
    )
    if stats.session_timed_out and run_succeeded:
        run_succeeded = False
        failure_message = "The channel processing session reached its deadline."
    if (
        queue_job_id is not None
        and queue_should_finish
        and run_succeeded
        and not history_scan_complete
        and not stats.session_timed_out
    ):
        run_succeeded = False
        failure_message = "The complete accessible Telegram history was not reached."

    if link_tracking_started and not is_dry_run:
        if run_succeeded:
            await _call_database_cancellation_safe(
                mark_link_completed,
                args.telegram_link,
                context.channel_title if context else None,
            )
        else:
            await _call_database_cancellation_safe(
                mark_link_failed,
                args.telegram_link,
                failure_message or "Channel processing failed.",
            )

    link_status = await _call_database(get_link_status, args.telegram_link)
    link_counts = await _call_database(get_link_counts)
    _print_summary(
        stats,
        time.monotonic() - started_at,
        link_status,
        link_counts,
        media_counts,
    )
    _set_operation("main", "idle")
    return ChannelRunResult(
        telegram_link=args.telegram_link,
        succeeded=run_succeeded,
        error=None if run_succeeded else failure_message,
        queue_job_id=queue_job_id,
        queue_should_finish=queue_should_finish,
        queue_failure_status=failure_status,
        history_scan_complete=history_scan_complete,
        timed_out=stats.session_timed_out,
        skipped_non_channel=skipped_non_channel,
        validation_classification=(
            validation_result.classification
            if validation_result is not None
            else None
        ),
    )


def collect_telegram_links(
    max_links: int = MAX_TELEGRAM_LINKS,
) -> list[str]:
    links: list[str] = []

    print(f"Enter up to {max_links} Telegram links.")
    print(
        "After entering at least one link, press Enter on an empty "
        "prompt to start processing."
    )
    print()

    while len(links) < max_links:
        position = len(links) + 1
        prompt = f"Telegram link {position}"
        if links:
            prompt += " (Enter to start)"

        telegram_link = input(f"{prompt}: ").strip()

        if telegram_link:
            links.append(telegram_link)
        elif links:
            break
        else:
            print("Please enter at least one Telegram link.")

    return links


async def _job_heartbeat_loop(
    channel_args: argparse.Namespace,
    worker_name: str,
    finished: asyncio.Event,
) -> None:
    while not finished.is_set():
        try:
            await asyncio.wait_for(
                finished.wait(),
                timeout=JOB_HEARTBEAT_SECONDS,
            )
            return
        except asyncio.TimeoutError:
            job_id = int(channel_args.channel_job_id)
            still_owned = await _call_database_cancellation_safe(
                heartbeat_job,
                job_id,
                worker_name,
            )
            if not still_owned:
                return
            tracker = getattr(channel_args, "_operation_tracker", None)
            if tracker is not None:
                with contextlib.suppress(Exception):
                    await _call_database_cancellation_safe(
                        update_worker_diagnostics,
                        worker_name,
                        **tracker.snapshot(),
                    )


async def _await_with_active_deadline(
    operation: Awaitable[Any],
    deadline: ActiveDeadline,
) -> Any:
    task = asyncio.create_task(operation)
    try:
        while True:
            remaining = deadline.remaining()
            if remaining <= 0:
                task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await task
                raise asyncio.TimeoutError
            done, _ = await asyncio.wait(
                {task},
                timeout=remaining,
                return_when=asyncio.FIRST_COMPLETED,
            )
            if task in done:
                return await task
    except asyncio.CancelledError:
        task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await task
        raise


async def process_claimed_channel_job(
    args: argparse.Namespace,
    job: dict[str, Any],
    worker_name: str,
) -> ChannelRunResult | None:
    """Process one already-committed claim without holding a DB transaction."""
    channel_args = argparse.Namespace(**vars(args))
    channel_args.telegram_link = str(job["normalized_link"])
    channel_args.telegram_links = [channel_args.telegram_link]
    channel_args.channel_job_id = int(job["id"])
    channel_args.source_type = str(job["source_type"])
    channel_args.target_classification = job.get("target_classification")
    channel_args.entity_type = job.get("entity_type")
    channel_args.entity_id = job.get("entity_id")
    channel_args.queue_should_finish = True
    channel_args.worker_name = worker_name
    channel_args.resume_offset_message_id = job["resume_offset_message_id"]
    channel_args.all = True
    channel_args.limit = None
    channel_args.retry_failed = True
    channel_args.verify_existing_cloud = (
        str(job["source_type"]) == "scraped_file"
    )
    channel_args.cloud_folder_name = job["cloud_folder_name"]
    timeout_seconds = float(args.max_channel_hours) * 60 * 60
    grace_seconds = float(args.upload_grace_minutes) * 60
    active_timer = ActiveProcessingTimer(timeout_seconds)
    channel_args.channel_deadline = ActiveDeadline(active_timer)
    channel_args.upload_grace_deadline = ActiveDeadline(
        active_timer,
        grace_seconds,
    )
    operation_tracker = WorkerOperationTracker(worker_name)
    channel_args._operation_tracker = operation_tracker
    network_runtime = NetworkRuntimeContext(
        worker_name,
        active_timer,
        tracker=operation_tracker,
    )
    runtime_token: Token[NetworkRuntimeContext | None] = NETWORK_RUNTIME.set(
        network_runtime
    )
    operation_token: Token[WorkerOperationTracker | None] = OPERATION_TRACKER.set(
        operation_tracker
    )

    heartbeat_finished = asyncio.Event()
    heartbeat_task = asyncio.create_task(
        _job_heartbeat_loop(channel_args, worker_name, heartbeat_finished)
    )
    stall_finished = asyncio.Event()
    stall_task = asyncio.create_task(
        _stall_reporter(stall_finished, operation_tracker)
    )
    with contextlib.suppress(Exception):
        await _call_database_cancellation_safe(
            update_worker_diagnostics,
            worker_name,
            **operation_tracker.snapshot(),
        )
    try:
        result = await _await_with_active_deadline(
            process_channel(channel_args),
            channel_args.upload_grace_deadline,
        )
    except asyncio.TimeoutError:
        if channel_args.queue_should_finish:
            await _call_database_cancellation_safe(
                record_job_scan_state,
                int(channel_args.channel_job_id),
                worker_name,
                history_scan_complete=False,
                resume_offset_message_id=None,
            )
            await _call_database_cancellation_safe(
                finish_job,
                int(channel_args.channel_job_id),
                worker_name,
                "timeout_incomplete",
                error_message=(
                    f"Stopped after {args.max_channel_hours:g} hours; "
                    "the message offset is resumable."
                ),
            )
            await _call_database(export_all_lists)
        print(f"Channel job {job['id']} reached its worker timeout.")
        return None
    except asyncio.CancelledError:
        if channel_args.queue_should_finish:
            await _call_database_cancellation_safe(
                finish_job,
                int(channel_args.channel_job_id),
                worker_name,
                "timeout_incomplete",
                error_message="Worker stopped; the message offset is resumable.",
            )
            await _call_database_cancellation_safe(export_all_lists)
        raise
    finally:
        operation_tracker.component_states.clear()
        operation_tracker.set_state("main", "idle")
        with contextlib.suppress(Exception):
            await _call_database_cancellation_safe(
                update_worker_diagnostics,
                worker_name,
                **operation_tracker.snapshot(),
            )
        stall_finished.set()
        stall_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await stall_task
        heartbeat_finished.set()
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task
        OPERATION_TRACKER.reset(operation_token)
        NETWORK_RUNTIME.reset(runtime_token)

    if result.queue_should_finish:
        result_job_id = int(
            result.queue_job_id or channel_args.channel_job_id
        )
        if result.timed_out:
            await _call_database_cancellation_safe(
                finish_job,
                result_job_id,
                worker_name,
                "timeout_incomplete",
                error_message=(
                    f"Stopped after {args.max_channel_hours:g} hours; "
                    "the message offset is resumable."
                ),
            )
            await _call_database(export_all_lists)
        elif (
            not result.succeeded
            and result.queue_failure_status == "excluded_non_channel"
            and result.validation_classification is not None
        ):
            await _call_database_cancellation_safe(
                exclude_non_channel_job,
                result_job_id,
                result.validation_classification,
                reason=result.error,
                worker_name=worker_name,
            )
            await _call_database_cancellation_safe(export_all_lists)
        elif (
            not result.succeeded
            and result.queue_failure_status == "inaccessible"
        ):
            if result.validation_classification is not None:
                await _call_database_cancellation_safe(
                    record_job_validation_result,
                    result_job_id,
                    result.validation_classification,
                    result.error,
                )
            access = await _call_database_cancellation_safe(
                record_account_inaccessible,
                result_job_id,
                worker_name,
                str(args.account),
                result.error,
            )
            if access.released:
                if access.terminal:
                    print(
                        f"Channel job {result_job_id} is inaccessible "
                        "to the configured account."
                    )
                else:
                    print(
                        f"Channel job {result_job_id} was released for "
                        "another configured account."
                    )
            await _call_database_cancellation_safe(export_all_lists)
        elif not result.succeeded:
            await _call_database_cancellation_safe(
                finish_job,
                result_job_id,
                worker_name,
                result.queue_failure_status,
                error_message=result.error,
                history_scan_complete=result.history_scan_complete,
            )
            await _call_database_cancellation_safe(export_all_lists)
        else:
            completion = await _call_database(
                complete_job_if_ready,
                result_job_id,
                worker_name,
            )
            if not completion.completed:
                await _call_database_cancellation_safe(
                    finish_job,
                    result_job_id,
                    worker_name,
                    "failed",
                    error_message=(
                        completion.reason
                        or "Strict channel completeness checks failed."
                    ),
                    history_scan_complete=result.history_scan_complete,
                )
            await _call_database_cancellation_safe(export_all_lists)
    else:
        await _call_database_cancellation_safe(export_all_lists)
    return result


async def process_dry_run_channel_job(
    args: argparse.Namespace,
    job: dict[str, Any],
) -> ChannelRunResult:
    """Inspect one queued job without claiming or mutating any DB row."""
    channel_args = argparse.Namespace(**vars(args))
    channel_args.telegram_link = str(job["normalized_link"])
    channel_args.telegram_links = [channel_args.telegram_link]
    channel_args.channel_job_id = None
    channel_args.worker_name = None
    channel_args.resume_offset_message_id = job["resume_offset_message_id"]
    channel_args.cloud_folder_name = job["cloud_folder_name"]
    channel_args.verify_existing_cloud = False
    channel_args.all = True
    channel_args.limit = None
    channel_args.channel_deadline = (
        time.monotonic() + float(args.max_channel_hours) * 60 * 60
    )
    channel_args.upload_grace_deadline = None
    return await process_channel(channel_args)


async def process_shared_job_queue(args: argparse.Namespace) -> None:
    """Continuously claim shared SQLite jobs for one Telegram account."""
    cooldown_seconds = float(args.timeout_cooldown_minutes) * 60
    if args.dry_run:
        jobs = await _call_database(
            get_eligible_jobs_for_dry_run,
            timeout_cooldown_seconds=cooldown_seconds,
            retry_failed=args.retry_failed_jobs,
        )
        for job in jobs:
            await process_dry_run_channel_job(args, job)
        print(f"Dry-run queue inspection finished: {len(jobs)} job(s).")
        return

    await _call_database(initialize_database)
    await _call_database(initialize_media_database)
    migration = await _call_database(migrate_channel_jobs_database)
    if migration.backup_path is not None:
        print(f"Pre-migration database backup: {migration.backup_path}")

    worker_name = args.worker_name or f"{args.account}-worker"
    print(f"Shared queue worker started: {worker_name} ({args.account})")
    while True:
        job = await _call_database(
            claim_next_job,
            worker_name,
            args.account,
            timeout_cooldown_seconds=cooldown_seconds,
            retry_failed=args.retry_failed_jobs,
        )
        if job is None:
            if args.exit_when_idle:
                print("No eligible channel jobs remain.")
                return
            await asyncio.sleep(args.poll_seconds)
            continue
        print(f"Claimed channel job {job['id']} (attempt {job['attempt_count']}).")
        await process_claimed_channel_job(args, job, worker_name)


async def process_link_queue(
    args: argparse.Namespace,
) -> tuple[int, list[ChannelRunResult]]:
    links = args.telegram_links
    total_links = len(links)
    completed_links = 0
    skipped_links = 0
    failed_results: list[ChannelRunResult] = []

    if total_links > 1:
        print(f"Starting Telegram link queue: {total_links} links.")

    for position, telegram_link in enumerate(links, start=1):
        if total_links > 1:
            print()
            print("=" * 72)
            print(
                f"Queue item {position} of {total_links}: "
                f"{_safe_link_for_log(telegram_link)}"
            )
            print("=" * 72)

        channel_args = argparse.Namespace(**vars(args))
        channel_args.telegram_link = telegram_link
        channel_args.channel_deadline = (
            time.monotonic()
            + float(
                getattr(args, "max_channel_hours", DEFAULT_MAX_CHANNEL_HOURS)
            )
            * 60
            * 60
        )
        channel_args.upload_grace_deadline = (
            channel_args.channel_deadline
            + float(
                getattr(
                    args,
                    "upload_grace_minutes",
                    DEFAULT_UPLOAD_GRACE_MINUTES,
                )
            )
            * 60
        )

        try:
            result = await process_channel(channel_args)
        except Exception as error:
            result = ChannelRunResult(
                telegram_link=telegram_link,
                succeeded=False,
                error=_friendly_channel_error(error),
            )

        if result.skipped_non_channel:
            skipped_links += 1
        elif result.succeeded:
            completed_links += 1
        else:
            failed_results.append(result)

    print()
    print("Telegram link queue finished.")
    print(f"Successful links: {completed_links}")
    print(f"Skipped non-channel links: {skipped_links}")
    print(f"Failed links: {len(failed_results)}")

    if failed_results:
        print()
        print("Failed link report:")
        for position, result in enumerate(failed_results, start=1):
            print(f"{position}. {_safe_link_for_log(result.telegram_link)}")
            print(f"   Error: {result.error or 'Unknown error.'}")

    return completed_links, failed_results


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    try:
        profile = get_account_profile(args.account)
    except ConfigurationError as error:
        parser.error(str(error))
    if len(args.telegram_links) > MAX_TELEGRAM_LINKS:
        parser.error(
            f"Enter no more than {MAX_TELEGRAM_LINKS} Telegram links at a time."
        )
    if args.job_queue and args.telegram_links:
        parser.error("Do not pass Telegram links together with --job-queue.")
    if args.job_queue and (args.after or args.before or args.max_file_mb):
        parser.error(
            "--job-queue requires an unfiltered full-history scan; do not "
            "use --after, --before, or --max-file-mb."
        )
    if args.max_channel_hours <= 0:
        parser.error("--max-channel-hours must be greater than zero.")
    if args.upload_grace_minutes < 0:
        parser.error("--upload-grace-minutes cannot be negative.")
    if args.timeout_cooldown_minutes < 0:
        parser.error("--timeout-cooldown-minutes cannot be negative.")
    if args.poll_seconds <= 0:
        parser.error("--poll-seconds must be greater than zero.")
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero.")
    if args.max_file_mb is not None and args.max_file_mb <= 0:
        parser.error("--max-file-mb must be greater than zero.")
    if args.after and args.before and args.after >= args.before:
        parser.error("--after must be earlier than --before.")

    if not args.job_queue and not args.telegram_links:
        args.telegram_links = collect_telegram_links()
    try:
        with SessionProfileLock(
            profile.session_path, f"downloader-{profile.name}"
        ):
            if args.job_queue:
                asyncio.run(process_shared_job_queue(args))
            else:
                asyncio.run(process_link_queue(args))
    except SessionInUseError as error:
        parser.exit(2, f"telegram_cloud_downloader.py: error: {error}\n")
    except KeyboardInterrupt:
        print("Stopped by user.")


if __name__ == "__main__":
    main()
