from __future__ import annotations

import argparse
import asyncio
import contextlib
import re
import shutil
import time
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, AsyncIterable

from telethon import TelegramClient
from telethon.errors import (
    ChannelPrivateError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)

from cloud_storage import upload_file, upload_text
from config import (
    DELETE_LOCAL_AFTER_UPLOAD,
    SESSION_PATH,
    TELEGRAM_API_HASH,
    TELEGRAM_API_ID,
    TEMP_DOWNLOAD_PATH,
)
from link_database import (
    get_link_counts,
    get_link_status,
    initialize_database,
    mark_link_completed,
    mark_link_failed,
    mark_link_processing,
)
from media_database import (
    get_media_counts_for_channel,
    get_media_record,
    initialize_media_database,
    mark_media_completed,
    mark_media_downloaded,
    mark_media_downloading,
    mark_media_failed,
    mark_media_uploading,
    register_media,
    reset_incomplete_media_for_channel,
)


MIN_FREE_DISK_GB = 5
PROGRESS_INTERVAL_SECONDS = 30
PROGRESS_UPLOAD_INTERVAL = 25
QUEUE_SENTINEL = object()
MAX_TELEGRAM_LINKS = 10


class ProcessingInterrupted(Exception):
    """Raised after an orderly Ctrl+C pipeline shutdown."""


@dataclass(frozen=True)
class ChannelContext:
    channel_key: str
    channel_title: str
    channel_link: str
    safe_channel_name: str
    photos_folder: Path
    videos_folder: Path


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
    skipped_for_disk_space: int = 0
    non_media_skipped: int = 0
    uploaded_bytes: int = 0
    upload_seconds: float = 0.0
    producer_queue_wait_seconds: float = 0.0
    uploader_idle_seconds: float = 0.0
    queued_local_bytes: int = 0
    peak_queued_local_bytes: int = 0
    last_progress_at: float = 0.0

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
            "channel/group links already accessible to your account. Links "
            "are processed sequentially in the entered order. Omit them from "
            "the command to enter links interactively."
        ),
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
    cleaned = re.sub(r'[<>:"/\\|?*]', "_", value)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()
    cleaned = cleaned.rstrip(". ")
    return cleaned[:120] or "unknown-channel"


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


async def _download_media(
    message: Any,
    local_path: Path,
    stop_event: asyncio.Event,
) -> Path | None:
    while not stop_event.is_set():
        try:
            saved_path = await message.download_media(file=str(local_path))
            return Path(saved_path) if saved_path else None
        except FloodWaitError as error:
            print(
                "Telegram requested a pause of "
                f"{error.seconds} seconds."
            )
            try:
                await asyncio.wait_for(
                    stop_event.wait(),
                    timeout=error.seconds,
                )
            except asyncio.TimeoutError:
                continue
    return None


def _print_progress(stats: RunStats, queue_size: int) -> None:
    stats.last_progress_at = time.monotonic()
    throughput = bytes_to_mb(
        int(stats.average_upload_bytes_per_second)
    )
    print(
        "Progress: "
        f"{stats.messages_examined} messages examined, "
        f"{stats.files_queued} files queued, "
        f"{stats.files_uploaded} uploads completed, "
        f"{queue_size} file(s) waiting, "
        f"{stats.failed_items} failed, "
        f"{stats.elapsed_seconds:.1f}s elapsed, "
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
    async for message in messages:
        if stop_event.is_set():
            break

        stats.messages_examined += 1

        # Runtime link discovery is deliberately disabled. Do not inspect text,
        # captions, entities, or buttons here.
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
        if record and record["status"] == "completed":
            stats.completed_skipped += 1
            continue
        if record and record["status"] == "failed" and not args.retry_failed:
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
            free_bytes = await asyncio.to_thread(
                get_free_disk_bytes,
                TEMP_DOWNLOAD_PATH,
            )
            if not enough_space_for_file(
                free_bytes,
                media_size,
                stats.queued_local_bytes,
            ):
                stats.skipped_for_disk_space += 1
                continue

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
            except asyncio.CancelledError:
                raise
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
        queue_wait_started = time.monotonic()
        try:
            await queue.put(item)
        finally:
            if queue_was_full:
                stats.producer_queue_wait_seconds += (
                    time.monotonic() - queue_wait_started
                )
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
            await queue.join()


async def uploader_consumer(
    queue: asyncio.Queue[object],
    args: argparse.Namespace,
    stats: RunStats,
) -> None:
    """Upload queued files one at a time and persist each outcome."""
    while True:
        idle_started = time.monotonic()
        queued_value = await queue.get()
        stats.uploader_idle_seconds += time.monotonic() - idle_started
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

            try:
                await _call_database(
                    mark_media_uploading,
                    item.channel_key,
                    item.message_id,
                    item.media_type,
                )
                upload_started = time.monotonic()
                upload_result = await upload_file(
                    local_path=item.local_path,
                    cloud_key=item.cloud_key,
                )
                upload_elapsed = time.monotonic() - upload_started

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
            except asyncio.CancelledError:
                raise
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
            stats.upload_seconds += upload_elapsed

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
) -> ChannelContext:
    safe_channel_name = safe_folder_name(channel_title)
    channel_folder = TEMP_DOWNLOAD_PATH / safe_channel_name
    return ChannelContext(
        channel_key=get_channel_key(entity),
        channel_title=channel_title,
        channel_link=channel_link,
        safe_channel_name=safe_channel_name,
        photos_folder=channel_folder / "photos",
        videos_folder=channel_folder / "videos",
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
            "This channel/group is private or the Telegram account "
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
    print(f"Channel/group: {context.channel_title}")
    print(f"Input link: {args.telegram_link}")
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
    print(
        "Files skipped for disk space: "
        f"{stats.skipped_for_disk_space}"
    )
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
    print(f"Current channel link status: {link_status or 'unknown'}")
    print(f"Total completed channel links: {link_counts['completed']}")
    print(f"Total pending channel links: {link_counts['pending']}")
    print(f"Total failed channel links: {link_counts['failed']}")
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
    context: ChannelContext | None = None
    link_tracking_started = False
    run_succeeded = False
    failure_message: str | None = None

    await _call_database(initialize_database)
    await _call_database(initialize_media_database)
    client: TelegramClient | None = None

    try:
        # Set this before awaiting the threaded write so cancellation cannot
        # leave a successfully-written row permanently stuck as processing.
        link_tracking_started = True
        await _call_database_cancellation_safe(
            mark_link_processing,
            args.telegram_link,
        )
        client = TelegramClient(
            str(SESSION_PATH),
            TELEGRAM_API_ID,
            TELEGRAM_API_HASH,
        )
        print("Connecting to Telegram...")
        await client.connect()
        if not await client.is_user_authorized():
            raise RuntimeError(
                "Telegram session is not authorized. Run python login.py first."
            )

        print("Opening Telegram channel/group...")
        entity = await client.get_entity(args.telegram_link)
        channel_title = str(
            getattr(
                entity,
                "title",
                getattr(entity, "username", "unknown-channel"),
            )
        )
        context = _create_channel_context(
            entity,
            channel_title,
            args.telegram_link,
        )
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

        _print_configuration(args, context)
        if recovered_count:
            print(f"Recoverable media checkpoints reset: {recovered_count}")

        link_cloud_key = (
            f"telegram-media/{context.safe_channel_name}/link.txt"
        )
        if args.dry_run:
            print(f"Dry run: would upload {link_cloud_key}")
        else:
            await upload_text(
                text_content=args.telegram_link.strip() + "\n",
                cloud_key=link_cloud_key,
            )
            print("link.txt upload verified.")

        message_limit = None if args.all else args.limit
        messages = client.iter_messages(entity, limit=message_limit)
        await run_media_pipeline(messages, context, args, stats)
        run_succeeded = True
    except BaseException as error:
        if isinstance(error, (KeyboardInterrupt, SystemExit)):
            raise
        failure_message = _friendly_channel_error(error)
        print(failure_message)
    finally:
        if client is not None:
            with contextlib.suppress(Exception):
                await client.disconnect()
        if context is not None:
            await asyncio.to_thread(_remove_empty_temp_folders, context)

    if link_tracking_started:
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
    media_counts = (
        await _call_database(
            get_media_counts_for_channel,
            context.channel_key,
        )
        if context is not None
        else None
    )
    _print_summary(
        stats,
        time.monotonic() - started_at,
        link_status,
        link_counts,
        media_counts,
    )
    return ChannelRunResult(
        telegram_link=args.telegram_link,
        succeeded=run_succeeded,
        error=None if run_succeeded else failure_message,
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


async def process_link_queue(
    args: argparse.Namespace,
) -> tuple[int, list[ChannelRunResult]]:
    links = args.telegram_links
    total_links = len(links)
    completed_links = 0
    failed_results: list[ChannelRunResult] = []

    if total_links > 1:
        print(f"Starting Telegram link queue: {total_links} links.")

    for position, telegram_link in enumerate(links, start=1):
        if total_links > 1:
            print()
            print("=" * 72)
            print(f"Queue item {position} of {total_links}: {telegram_link}")
            print("=" * 72)

        channel_args = argparse.Namespace(**vars(args))
        channel_args.telegram_link = telegram_link

        try:
            result = await process_channel(channel_args)
        except Exception as error:
            result = ChannelRunResult(
                telegram_link=telegram_link,
                succeeded=False,
                error=_friendly_channel_error(error),
            )

        if result.succeeded:
            completed_links += 1
        else:
            failed_results.append(result)

    print()
    print("Telegram link queue finished.")
    print(f"Successful links: {completed_links}")
    print(f"Failed links: {len(failed_results)}")

    if failed_results:
        print()
        print("Failed link report:")
        for position, result in enumerate(failed_results, start=1):
            print(f"{position}. {result.telegram_link}")
            print(f"   Error: {result.error or 'Unknown error.'}")

    return completed_links, failed_results


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    if len(args.telegram_links) > MAX_TELEGRAM_LINKS:
        parser.error(
            f"Enter no more than {MAX_TELEGRAM_LINKS} Telegram links at a time."
        )
    if args.limit is not None and args.limit <= 0:
        parser.error("--limit must be greater than zero.")
    if args.max_file_mb is not None and args.max_file_mb <= 0:
        parser.error("--max-file-mb must be greater than zero.")
    if args.after and args.before and args.after >= args.before:
        parser.error("--after must be earlier than --before.")

    try:
        if not args.telegram_links:
            args.telegram_links = collect_telegram_links()
        asyncio.run(process_link_queue(args))
    except KeyboardInterrupt:
        print("Stopped by user.")


if __name__ == "__main__":
    main()
