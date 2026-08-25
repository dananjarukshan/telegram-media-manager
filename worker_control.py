from __future__ import annotations

import argparse
import json
import shutil
import sqlite3
from contextlib import ExitStack
from datetime import datetime, timezone
from pathlib import Path

import link_database
from channel_jobs import (
    begin_batch_run,
    get_batch_lifecycle,
    get_batch_job_count,
    get_batch_worker_statuses,
    get_channel_job_statistics,
    get_worker_statuses,
    migrate_channel_jobs_database,
    recover_stale_ownership,
    stop_batch_run,
)
from config import MIN_FREE_DISK_GB, TEMP_DOWNLOAD_PATH, get_account_profile
from export_lists import export_all_lists
from link_database import connect_database
from session_lock import SessionInUseError, SessionProfileLock


DEFAULT_STALE_AFTER_SECONDS = 120.0
ACTIVE_WORKER_STATES = {"running", "waiting_for_network"}


def _duration(seconds: float) -> str:
    total = max(0, int(seconds))
    hours, remainder = divmod(total, 3600)
    minutes, secs = divmod(remainder, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


def _heartbeat_age(value: str) -> float:
    try:
        heartbeat = datetime.fromisoformat(value)
        return max(
            0.0, (datetime.now(timezone.utc) - heartbeat).total_seconds()
        )
    except ValueError:
        return 0.0


def print_status() -> None:
    workers = get_worker_statuses()
    statistics = get_channel_job_statistics()
    print("Workers")
    if not workers:
        print("  none registered")
    for worker in workers:
        current_job = worker["current_job_id"] or "idle"
        heartbeat_age = _heartbeat_age(str(worker["heartbeat_at"]))
        print(f"  {worker['worker_id']}")
        print(f"    state: {worker['state']}")
        print(f"    account profile: {worker['account_profile']}")
        print(f"    PID: {worker['process_id'] or 'unknown'}")
        print(f"    current job: {current_job}")
        print(f"    operation: {worker['operation_state'] or 'unknown'}")
        if worker["operation_started_at"]:
            print(
                "    operation age: "
                f"{_duration(_heartbeat_age(str(worker['operation_started_at'])))}"
            )
        if worker["current_message_id"] is not None:
            print(f"    current message ID: {worker['current_message_id']}")
        for label, field_name in (
            ("last Telegram activity", "last_telegram_activity_at"),
            ("last media download", "last_media_download_at"),
            ("last B2 upload", "last_b2_upload_at"),
            ("last message examined", "last_message_examined_at"),
        ):
            if worker[field_name]:
                print(
                    f"    {label}: "
                    f"{_duration(_heartbeat_age(str(worker[field_name])))} ago"
                )
        print(f"    heartbeat: {heartbeat_age:.0f}s ago")
        print(f"    elapsed time: {_duration(worker['elapsed_seconds'])}")
        if worker["state"] == "waiting_for_network":
            print(
                "    affected service: "
                f"{worker['network_service'] or 'network'}"
            )
            print(
                "    offline duration: "
                f"{_duration(worker['offline_seconds'])}"
            )
        print(f"    completed: {worker['completed_count']}")
        print(f"    timeouts: {worker['timeout_count']}")
        print(f"    failed: {worker['failed_count']}")
        print(f"    inaccessible: {worker['inaccessible_count']}")
    print("Queue")
    for status, count in statistics["statuses"].items():
        print(f"  {status}: {count}")
    print(f"  total: {statistics['total']}")
    print(f"  complete: {statistics['complete']}")
    print(f"  unfinished: {statistics['unfinished']}")


def _directory_size(path: Path) -> int:
    total = 0
    if not path.is_dir():
        return total
    try:
        for item in path.rglob("*"):
            if item.is_file():
                try:
                    total += item.stat().st_size
                except OSError:
                    continue
    except OSError:
        return total
    return total


def get_batch_status_snapshot(
    batch_name: str,
    *,
    retry_failed: bool = False,
) -> dict[str, object]:
    lifecycle = get_batch_lifecycle(
        batch_name, retry_failed=retry_failed
    )
    workers = get_batch_worker_statuses(batch_name)
    account1 = get_account_profile("account1")
    disk = shutil.disk_usage(TEMP_DOWNLOAD_PATH)
    account1_temp_bytes = _directory_size(account1.temporary_directory)
    return {
        "batch": lifecycle,
        "workers": workers,
        "free_disk_bytes": int(disk.free),
        "free_disk_gb": disk.free / 1024**3,
        "minimum_free_disk_gb": MIN_FREE_DISK_GB,
        "temporary_directories": {
            "account1": {
                "bytes": account1_temp_bytes,
                "gb": account1_temp_bytes / 1024**3,
            },
        },
    }


def print_batch_status(snapshot: dict[str, object]) -> None:
    lifecycle = snapshot["batch"]
    assert isinstance(lifecycle, dict)
    workers = snapshot["workers"]
    assert isinstance(workers, list)
    workers_by_id = {str(row["worker_id"]): row for row in workers}
    print(f"Batch: {lifecycle['batch_name']}")
    print(f"Batch state: {lifecycle['state']}")
    for worker_id, account in (("worker-1", "account1"),):
        row = workers_by_id.get(worker_id)
        if row is None:
            print(f"{worker_id}: not registered | {account} | job: idle")
            continue
        job_number = row["current_batch_input_order"] or "idle"
        print(
            f"{worker_id}: {row['state']} | {row['account_profile']} | "
            f"job: {job_number} | operation: "
            f"{row['operation_state'] or 'unknown'} | "
            f"message: {row['current_message_id'] or '-'} | "
            f"PID: {row['process_id'] or 'unknown'}"
        )
    print(f"Total batch count: {lifecycle['total']}")
    print(f"Manual input jobs: {lifecycle['input_jobs']}")
    print(f"Attempted jobs: {lifecycle['attempted_jobs']}")
    print(f"Broadcast channels: {lifecycle['broadcast_channels']}")
    print(f"Eligible targets: {lifecycle['eligible_channels']}")
    print(f"Excluded non-channels: {lifecycle['excluded_non_channels']}")
    print(
        "Eligible targets pending: "
        f"{lifecycle['eligible_channels_pending']}"
    )
    print(f"Validation pending: {lifecycle['validation_pending']}")
    print(f"Complete count: {lifecycle['complete_count']}")
    print(f"Pending count: {lifecycle['pending']}")
    print(f"Processing count: {lifecycle['processing']}")
    print(f"Timeout count: {lifecycle['timeout_incomplete']}")
    print(f"Failed count: {lifecycle['failed']}")
    print(f"Inaccessible count: {lifecycle['inaccessible']}")
    print(f"Completion: {lifecycle['percentage_complete']:.1f}%")
    print(
        "Elapsed batch time: "
        f"{_duration(float(lifecycle['elapsed_seconds']))}"
    )
    print(f"Free disk: {float(snapshot['free_disk_gb']):.1f} GB")
    temporary = snapshot["temporary_directories"]
    assert isinstance(temporary, dict)
    for account in ("account1",):
        entry = temporary[account]
        print(f"{account} temporary data: {float(entry['gb']):.2f} GB")


def print_batch_completion_summary(lifecycle: dict[str, object]) -> None:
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


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Inspect workers or recover stale SQLite queue ownership without "
            "printing Telegram links."
        )
    )
    subparsers = parser.add_subparsers(dest="command", required=True)
    subparsers.add_parser("status", help="Print safe aggregate worker status.")
    preflight_parser = subparsers.add_parser(
        "preflight-local",
        help=(
            "Verify the local account1 profile, session lock, shared "
            "database access, and free disk without contacting Telegram."
        ),
    )
    preflight_parser.add_argument(
        "--batch",
        help="Also verify that this manual batch exists in SQLite.",
    )
    for command, help_text in (
        ("batch-status", "Print safe status for one manual batch."),
        ("batch-workers", "Return workers registered for one batch."),
        ("batch-start", "Start or resume batch elapsed-time tracking."),
        ("batch-stop", "Record an operator-requested batch stop."),
        ("batch-summary", "Print the terminal-style batch summary."),
    ):
        batch_parser = subparsers.add_parser(command, help=help_text)
        batch_parser.add_argument("--batch", required=True)
        batch_parser.add_argument("--json", action="store_true")
        batch_parser.add_argument(
            "--retry-failed-jobs",
            action="store_true",
            help=(
                "Treat failed rows as automatically retryable when deciding "
                "whether the batch is terminal."
            ),
        )
    reset_parser = subparsers.add_parser(
        "reset-stale", help="Release processing jobs with expired heartbeats."
    )
    reset_parser.add_argument(
        "--stale-after-seconds",
        type=float,
        default=DEFAULT_STALE_AFTER_SECONDS,
    )
    return parser


def run_local_preflight(batch_name: str | None = None) -> None:
    if not link_database.LINK_DATABASE_PATH.is_file():
        raise RuntimeError(
            "Shared SQLite database does not exist: "
            f"{link_database.LINK_DATABASE_PATH}"
        )
    account1 = get_account_profile("account1")

    with ExitStack() as locks:
        locks.enter_context(
            SessionProfileLock(account1.session_path, "local-preflight-account1")
        )
        with connect_database() as connection:
            connection.execute("SELECT 1").fetchone()

    free_bytes = shutil.disk_usage(TEMP_DOWNLOAD_PATH).free
    required_bytes = int(MIN_FREE_DISK_GB * 1024**3)
    if free_bytes <= required_bytes:
        raise RuntimeError(
            "Global free disk is below the configured minimum of "
            f"{MIN_FREE_DISK_GB:g} GB; current free disk is "
            f"{free_bytes / 1024**3:.1f} GB."
        )
    batch_job_count = (
        get_batch_job_count(batch_name) if batch_name is not None else None
    )
    print("Local single-worker preflight passed.")
    print("  profile: account1")
    print("  effective session file: unlocked")
    print("  temporary directory: available")
    print("  shared SQLite database: accessible")
    print(f"  minimum free disk: {MIN_FREE_DISK_GB:g} GB")
    print(f"  current free disk: {free_bytes / 1024**3:.1f} GB")
    if batch_name is not None:
        print(f"  selected batch: {batch_name} ({batch_job_count} jobs)")


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    if args.command == "preflight-local":
        try:
            run_local_preflight(args.batch)
        except (
            RuntimeError,
            OSError,
            SessionInUseError,
            sqlite3.Error,
        ) as error:
            parser.exit(2, f"worker_control.py: preflight failed: {error}\n")
        return
    migrate_channel_jobs_database()
    if args.command == "status":
        print_status()
        return
    if args.command.startswith("batch-"):
        try:
            if args.command == "batch-start":
                begin_batch_run(args.batch)
            elif args.command == "batch-stop":
                stop_batch_run(args.batch)
            if args.command == "batch-workers":
                result: object = get_batch_worker_statuses(args.batch)
            elif args.command == "batch-status":
                result = get_batch_status_snapshot(
                    args.batch,
                    retry_failed=args.retry_failed_jobs,
                )
            else:
                result = get_batch_lifecycle(
                    args.batch,
                    retry_failed=args.retry_failed_jobs,
                )
        except (RuntimeError, OSError, sqlite3.Error, ValueError) as error:
            parser.exit(2, f"worker_control.py: batch command failed: {error}\n")
        if args.json:
            print(json.dumps(result, sort_keys=True))
        elif args.command == "batch-status":
            assert isinstance(result, dict)
            print_batch_status(result)
        elif args.command == "batch-workers":
            print(json.dumps(result, sort_keys=True))
        else:
            assert isinstance(result, dict)
            print_batch_completion_summary(result)
        return
    if args.stale_after_seconds <= 0:
        parser.error("--stale-after-seconds must be greater than zero.")
    result = recover_stale_ownership(args.stale_after_seconds)
    if result.recovered_job_ids:
        export_all_lists()
    print(f"Recovered channel jobs: {len(result.recovered_job_ids)}")
    print(f"Workers marked stale: {len(result.stale_worker_ids)}")


if __name__ == "__main__":
    main()
