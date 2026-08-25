from __future__ import annotations

import argparse
import asyncio
import contextlib
import os
import random
import signal
from pathlib import Path
from typing import Any, Awaitable, Callable

import telegram_cloud_downloader as downloader
from channel_jobs import (
    begin_batch_run,
    claim_next_job,
    finalize_batch_run,
    finish_job,
    get_batch_job_count,
    get_batch_lifecycle,
    get_job,
    heartbeat_worker,
    migrate_channel_jobs_database,
    record_worker_outcome,
    recover_stale_ownership,
    register_worker,
    set_worker_current_job,
    set_worker_operation_state,
    stop_worker,
    validate_batch_name,
)
from config import (
    ConfigurationError,
    MAX_CHANNEL_HOURS,
    TIMEOUT_COOLDOWN_MINUTES,
    UPLOAD_GRACE_MINUTES,
    AccountProfile,
    get_account_profile,
)
from export_lists import export_all_lists, export_batch_lists
from link_database import initialize_database
from media_database import initialize_media_database
from session_lock import SessionInUseError, SessionProfileLock


WORKER_HEARTBEAT_SECONDS = 30.0
DEFAULT_IDLE_MIN_SECONDS = 30.0
DEFAULT_IDLE_MAX_SECONDS = 60.0
CANONICAL_WORKER_ACCOUNTS = {
    "worker-1": "account1",
}


def _duration(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def _print_batch_completion_summary(lifecycle: dict[str, Any]) -> None:
    print(f"Batch: {lifecycle['batch_name']}")
    print(f"Total links: {lifecycle['total']}")
    print(f"Manual input jobs: {lifecycle['input_jobs']}")
    print(f"Attempted jobs: {lifecycle['attempted_jobs']}")
    print(f"Broadcast channels: {lifecycle['broadcast_channels']}")
    print(f"Excluded non-channels: {lifecycle['excluded_non_channels']}")
    print(f"Fully completed: {lifecycle['fully_completed']}")
    print(f"Verified completed: {lifecycle['verified_completed']}")
    print(f"Inaccessible: {lifecycle['inaccessible']}")
    print(f"Permanent failed: {lifecycle['permanent_failed']}")
    print(f"Timeout remaining: {lifecycle['timeout_incomplete']}")
    print(f"Retryable remaining: {lifecycle['retryable_remaining']}")
    print(
        "Elapsed wall time: "
        f"{_duration(float(lifecycle['elapsed_seconds']))}"
    )


async def _database(function: Callable[..., Any], *args: Any, **kwargs: Any):
    return await asyncio.to_thread(function, *args, **kwargs)


async def _database_cancellation_safe(
    function: Callable[..., Any],
    *args: Any,
    **kwargs: Any,
) -> Any:
    """Wait for an in-flight SQLite thread before propagating cancellation."""
    database_task = asyncio.create_task(
        _database(function, *args, **kwargs)
    )
    try:
        return await asyncio.shield(database_task)
    except asyncio.CancelledError:
        await database_task
        raise


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Run one account-isolated autonomous Telegram channel worker."
        )
    )
    parser.add_argument("--worker-id", required=True)
    parser.add_argument(
        "--account", required=True, choices=("account1",)
    )
    parser.add_argument(
        "--max-channel-hours", type=float, default=MAX_CHANNEL_HOURS
    )
    parser.add_argument(
        "--upload-grace-minutes", type=float, default=UPLOAD_GRACE_MINUTES
    )
    parser.add_argument(
        "--timeout-cooldown-minutes",
        type=float,
        default=TIMEOUT_COOLDOWN_MINUTES,
    )
    parser.add_argument(
        "--retry-failed-jobs",
        action="store_true",
        help="Claim failed jobs only after the normal queue is exhausted.",
    )
    parser.add_argument(
        "--idle-min-seconds", type=float, default=DEFAULT_IDLE_MIN_SECONDS
    )
    parser.add_argument(
        "--idle-max-seconds", type=float, default=DEFAULT_IDLE_MAX_SECONDS
    )
    parser.add_argument(
        "--exit-when-idle",
        action="store_true",
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--max-jobs",
        type=int,
        help="Exit cleanly after processing this many claimed jobs.",
    )
    parser.add_argument(
        "--batch",
        help=(
            "Claim only jobs in this manual batch, in ascending input order."
        ),
    )
    parser.add_argument(
        "--stop-file",
        type=Path,
        help=(
            "Stop gracefully when this worker-specific file appears. "
            "Used by the local Windows stop script."
        ),
    )
    return parser


def validate_arguments(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    worker_id = args.worker_id.strip()
    if not worker_id:
        parser.error("--worker-id cannot be blank.")
    if worker_id.casefold() != "worker-1":
        parser.error("--worker-id must be worker-1 in single-account mode.")
    expected_account = CANONICAL_WORKER_ACCOUNTS.get(worker_id.casefold())
    if expected_account is not None and args.account != expected_account:
        parser.error(
            f"--worker-id {worker_id} must use --account {expected_account}."
        )
    if args.max_channel_hours <= 0:
        parser.error("--max-channel-hours must be greater than zero.")
    if args.upload_grace_minutes < 0:
        parser.error("--upload-grace-minutes cannot be negative.")
    if args.timeout_cooldown_minutes < 0:
        parser.error("--timeout-cooldown-minutes cannot be negative.")
    if args.idle_min_seconds <= 0 or args.idle_max_seconds <= 0:
        parser.error("Idle sleep bounds must be greater than zero.")
    if args.idle_min_seconds > args.idle_max_seconds:
        parser.error("--idle-min-seconds cannot exceed --idle-max-seconds.")
    if args.max_jobs is not None and args.max_jobs <= 0:
        parser.error("--max-jobs must be greater than zero.")
    if args.batch is not None:
        try:
            args.batch = validate_batch_name(args.batch)
        except ValueError as error:
            parser.error(str(error))


def make_downloader_arguments(args: argparse.Namespace) -> argparse.Namespace:
    result = downloader.build_argument_parser().parse_args(
        [
            "--account",
            args.account,
            "--job-queue",
            "--worker-name",
            args.worker_id,
        ]
    )
    result.max_channel_hours = args.max_channel_hours
    result.upload_grace_minutes = args.upload_grace_minutes
    result.timeout_cooldown_minutes = args.timeout_cooldown_minutes
    result.retry_failed_jobs = args.retry_failed_jobs
    return result


async def _worker_heartbeat_loop(
    worker_id: str,
    stop_event: asyncio.Event,
    interval_seconds: float = WORKER_HEARTBEAT_SECONDS,
) -> None:
    while not stop_event.is_set():
        try:
            await asyncio.wait_for(stop_event.wait(), timeout=interval_seconds)
        except asyncio.TimeoutError:
            if not await _database_cancellation_safe(
                heartbeat_worker, worker_id
            ):
                return


async def _wait_for_stop_or_timeout(
    stop_event: asyncio.Event, timeout_seconds: float
) -> None:
    with contextlib.suppress(asyncio.TimeoutError):
        await asyncio.wait_for(stop_event.wait(), timeout=timeout_seconds)


async def _stop_file_monitor(
    stop_event: asyncio.Event,
    stop_file: Path,
    poll_seconds: float = 1.0,
) -> None:
    """Translate one worker-specific Windows stop file into graceful stop."""
    while not stop_event.is_set():
        if await asyncio.to_thread(stop_file.is_file):
            stop_event.set()
            return
        await _wait_for_stop_or_timeout(stop_event, poll_seconds)


async def run_worker_loop(
    args: argparse.Namespace,
    stop_event: asyncio.Event,
    *,
    process_job: Callable[
        [argparse.Namespace, dict[str, Any], str], Awaitable[Any]
    ] = downloader.process_claimed_channel_job,
    heartbeat_interval_seconds: float = WORKER_HEARTBEAT_SECONDS,
) -> None:
    """Claim and await one channel at a time until shutdown is requested."""
    await _database(initialize_database)
    await _database(initialize_media_database)
    await _database(migrate_channel_jobs_database)
    batch_name = getattr(args, "batch", None)
    batch_job_count = (
        await _database(get_batch_job_count, batch_name)
        if batch_name is not None
        else None
    )
    if batch_name is not None:
        await _database(begin_batch_run, batch_name)
    await _database(
        register_worker,
        args.worker_id,
        args.account,
        os.getpid(),
        batch_name,
    )
    downloader_args = make_downloader_arguments(args)
    cooldown_seconds = float(args.timeout_cooldown_minutes) * 60
    current_job_id: int | None = None
    jobs_processed = 0
    heartbeat_task = asyncio.create_task(
        _worker_heartbeat_loop(
            args.worker_id, stop_event, heartbeat_interval_seconds
        )
    )
    if batch_name is None:
        print(f"Worker {args.worker_id} started with profile {args.account}.")
    else:
        print(
            f"Worker {args.worker_id} started with profile {args.account} "
            f"for batch {batch_name} ({batch_job_count} jobs)."
        )
    try:
        while not stop_event.is_set():
            await _database(
                set_worker_operation_state,
                args.worker_id,
                "claiming_job",
            )
            job = await _database(
                claim_next_job,
                args.worker_id,
                args.account,
                timeout_cooldown_seconds=cooldown_seconds,
                retry_failed=args.retry_failed_jobs,
                batch_name=batch_name,
                discovered_only=bool(
                    getattr(args, "discovered_only", False)
                ),
            )
            if job is None:
                await _database(
                    set_worker_operation_state,
                    args.worker_id,
                    "idle",
                )
                if args.exit_when_idle:
                    return
                if batch_name is not None:
                    # A restarted worker stays alive while another owner is
                    # healthy, and automatically releases only ownership
                    # whose heartbeat has actually gone stale.
                    await _database(
                        recover_stale_ownership,
                        max(WORKER_HEARTBEAT_SECONDS * 4, 120.0),
                    )
                    lifecycle = await _database(
                        get_batch_lifecycle,
                        batch_name,
                        retry_failed=args.retry_failed_jobs,
                    )
                    if lifecycle["state"] != "running":
                        announced = await _database(
                            finalize_batch_run,
                            batch_name,
                            str(lifecycle["state"]),
                        )
                        if announced:
                            await _database(export_batch_lists, batch_name)
                            _print_batch_completion_summary(lifecycle)
                        return
                idle_seconds = random.uniform(
                    args.idle_min_seconds, args.idle_max_seconds
                )
                await _wait_for_stop_or_timeout(stop_event, idle_seconds)
                continue

            current_job_id = int(job["id"])
            await _database(
                set_worker_current_job, args.worker_id, current_job_id
            )
            batch_order = job.get("batch_input_order")
            order_text = (
                f" (batch input #{batch_order})"
                if batch_order is not None
                else ""
            )
            print(
                f"Worker {args.worker_id} claimed channel job "
                f"{current_job_id}{order_text}."
            )
            processing_task = asyncio.create_task(
                process_job(downloader_args, job, args.worker_id)
            )
            stop_task = asyncio.create_task(stop_event.wait())
            done, _ = await asyncio.wait(
                {processing_task, stop_task},
                return_when=asyncio.FIRST_COMPLETED,
            )
            if stop_task in done and stop_event.is_set():
                processing_task.cancel()
            stop_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stop_task

            try:
                await processing_task
            except asyncio.CancelledError:
                if not stop_event.is_set():
                    raise
            except BaseException as error:
                await _database(
                    finish_job,
                    current_job_id,
                    args.worker_id,
                    "failed",
                    error_message=(
                        f"Worker processing error: {type(error).__name__}"
                    ),
                )
                await _database(export_all_lists)
                print(
                    f"Worker {args.worker_id} failed channel job "
                    f"{current_job_id}: {type(error).__name__}."
                )
            finally:
                # The downloader normally releases the row. This fallback
                # covers shutdown or an unexpected mocked/third-party exit.
                if stop_event.is_set():
                    released = await _database(
                        finish_job,
                        current_job_id,
                        args.worker_id,
                        "timeout_incomplete",
                        error_message=(
                            "Worker stopped; the message offset is resumable."
                        ),
                    )
                    if released:
                        await _database(export_all_lists)
                final_job = await _database(get_job, current_job_id)
                final_status = (
                    str(final_job["status"])
                    if final_job is not None
                    else "fully_completed"
                )
                await _database(
                    record_worker_outcome, args.worker_id, final_status
                )
                current_job_id = None
            jobs_processed += 1
            max_jobs = getattr(args, "max_jobs", None)
            if max_jobs is not None and jobs_processed >= int(max_jobs):
                return
    finally:
        if current_job_id is not None:
            released = await _database(
                finish_job,
                current_job_id,
                args.worker_id,
                "timeout_incomplete",
                error_message="Worker shutdown released the job.",
            )
            if released:
                await _database(export_all_lists)
        heartbeat_task.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await heartbeat_task
        await _database(stop_worker, args.worker_id)
        print(f"Worker {args.worker_id} stopped cleanly.")


def _install_signal_handlers(stop_event: asyncio.Event) -> None:
    loop = asyncio.get_running_loop()
    for signal_name in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(signal_name, stop_event.set)
        except (NotImplementedError, RuntimeError):
            signal.signal(
                signal_name,
                lambda *_ignored: loop.call_soon_threadsafe(stop_event.set),
            )


async def _async_main(args: argparse.Namespace) -> None:
    stop_event = asyncio.Event()
    _install_signal_handlers(stop_event)
    stop_file = getattr(args, "stop_file", None)
    stop_monitor = (
        asyncio.create_task(_stop_file_monitor(stop_event, stop_file))
        if stop_file is not None
        else None
    )
    try:
        await run_worker_loop(args, stop_event)
    finally:
        if stop_monitor is not None:
            stop_monitor.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await stop_monitor


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    validate_arguments(parser, args)
    try:
        profile: AccountProfile = get_account_profile(args.account)
    except ConfigurationError as error:
        parser.error(str(error))
    session_lock = SessionProfileLock(profile.session_path, args.worker_id)
    try:
        with session_lock:
            asyncio.run(_async_main(args))
    except SessionInUseError as error:
        parser.exit(2, f"worker.py: error: {error}\n")
    except KeyboardInterrupt:
        # The signal handler normally performs the orderly path; this protects
        # platforms where the interpreter raises before the handler runs.
        print(f"Worker {args.worker_id} interrupted.")


if __name__ == "__main__":
    main()
