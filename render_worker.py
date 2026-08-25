from __future__ import annotations

import asyncio
import argparse
import contextlib
import os
import re
import signal
import sys
import threading
import time
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, Iterator, Mapping, TextIO


BASE_DIR = Path(__file__).resolve().parent
WORKER_ID = "worker-1"
ACCOUNT_NAME = "account1"
DEFAULT_BATCH_NAME = "main_batch"
DEFAULT_RESTART_ATTEMPTS = 3
DEFAULT_RESTART_BASE_SECONDS = 5.0
MAX_RESTART_DELAY_SECONDS = 60.0
BATCH_NAME_PATTERN = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]{0,99}\Z")
FULL_MODE_REQUIRED_ENV = (
    "TELEGRAM_API_ID",
    "TELEGRAM_API_HASH",
    "B2_KEY_ID",
    "B2_APPLICATION_KEY",
    "B2_BUCKET_NAME",
    "B2_ENDPOINT_URL",
    "B2_REGION",
)


class DeploymentError(RuntimeError):
    """Raised when Render startup cannot safely begin work."""


class SessionAuthorizationError(DeploymentError):
    """Raised when the existing Telethon session is not authorized."""


@dataclass(frozen=True)
class PersistentPaths:
    data_dir: Path
    session_dir: Path
    temp_dir: Path
    export_dir: Path
    log_dir: Path
    input_dir: Path

    @property
    def database_path(self) -> Path:
        return self.data_dir / "telegram_links.db"

    @property
    def input_path(self) -> Path:
        return self.input_dir / "channels_to_scrape.txt"


def _resolved_path(value: str, base_dir: Path) -> Path:
    path = Path(value)
    return path if path.is_absolute() else base_dir / path


def resolve_persistent_paths(
    environment: Mapping[str, str] | None = None,
    *,
    base_dir: Path = BASE_DIR,
) -> PersistentPaths:
    env = os.environ if environment is None else environment
    return PersistentPaths(
        data_dir=_resolved_path(env.get("DATA_DIR", "data"), base_dir),
        session_dir=_resolved_path(env.get("SESSION_DIR", "sessions"), base_dir),
        temp_dir=_resolved_path(
            env.get("TEMP_DIR", env.get("TEMP_DOWNLOAD_PATH", "temp_downloads")),
            base_dir,
        ),
        export_dir=_resolved_path(env.get("EXPORT_DIR", "exports"), base_dir),
        log_dir=_resolved_path(env.get("LOG_DIR", "logs"), base_dir),
        input_dir=_resolved_path(env.get("INPUT_DIR", "."), base_dir),
    )


def effective_session_file(session_path: Path) -> Path:
    value = str(session_path)
    if not value.lower().endswith(".session"):
        value += ".session"
    return Path(value).resolve(strict=False)


def configured_session_file(
    paths: PersistentPaths,
    environment: Mapping[str, str] | None = None,
    *,
    base_dir: Path = BASE_DIR,
) -> Path:
    env = os.environ if environment is None else environment
    configured = env.get("ACCOUNT1_SESSION_PATH") or env.get("SESSION_PATH")
    if configured:
        session_path = _resolved_path(configured, base_dir)
    elif env.get("SESSION_DIR"):
        session_path = paths.session_dir / "account1.session"
    else:
        # Preserve the existing Windows default when Render path variables
        # are absent.
        session_path = base_dir / "sessions" / "user_account"
    return effective_session_file(session_path)


def prepare_persistent_directories(paths: PersistentPaths) -> None:
    for directory in (
        paths.data_dir,
        paths.session_dir,
        paths.temp_dir,
        paths.export_dir,
        paths.log_dir,
        paths.input_dir,
        paths.temp_dir / ACCOUNT_NAME,
    ):
        directory.mkdir(parents=True, exist_ok=True)
        if not directory.is_dir():
            raise DeploymentError(f"Persistent path is not a directory: {directory}")


def validate_local_configuration(
    environment: Mapping[str, str] | None = None,
) -> tuple[str, str]:
    env = os.environ if environment is None else environment
    run_mode = env.get("RUN_MODE", "idle").strip().lower()
    if run_mode not in {"idle", "full"}:
        raise DeploymentError("RUN_MODE must be either idle or full.")
    batch_name = env.get("BATCH_NAME", DEFAULT_BATCH_NAME).strip()
    if not BATCH_NAME_PATTERN.fullmatch(batch_name):
        raise DeploymentError(
            "BATCH_NAME must be 1-100 characters using letters, numbers, "
            "dots, underscores, and hyphens."
        )
    raw_minimum = env.get("MIN_FREE_DISK_GB", "20")
    try:
        minimum_free_disk_gb = float(raw_minimum)
    except ValueError as error:
        raise DeploymentError("MIN_FREE_DISK_GB must be a number.") from error
    if minimum_free_disk_gb <= 0:
        raise DeploymentError("MIN_FREE_DISK_GB must be greater than zero.")
    auto_join = env.get("AUTO_JOIN_DISCOVERED", "true").strip().casefold()
    if auto_join not in {"true", "false", "1", "0", "yes", "no", "on", "off"}:
        raise DeploymentError("AUTO_JOIN_DISCOVERED must be true or false.")
    for name, default, allow_zero in (
        ("JOIN_REQUEST_RECHECK_HOURS", "6", False),
        ("JOIN_COOLDOWN_SECONDS", "90", True),
    ):
        try:
            value = float(env.get(name, default))
        except ValueError as error:
            raise DeploymentError(f"{name} must be a number.") from error
        if value < 0 or (not allow_zero and value == 0):
            requirement = "non-negative" if allow_zero else "greater than zero"
            raise DeploymentError(f"{name} must be {requirement}.")
    return run_mode, batch_name


def validate_full_environment(
    environment: Mapping[str, str] | None = None,
) -> None:
    env = os.environ if environment is None else environment
    missing = [name for name in FULL_MODE_REQUIRED_ENV if not env.get(name, "").strip()]
    if missing:
        raise DeploymentError(
            "Missing required full-mode environment variables: "
            + ", ".join(missing)
        )
    try:
        api_id = int(env["TELEGRAM_API_ID"])
    except ValueError as error:
        raise DeploymentError("TELEGRAM_API_ID must be an integer.") from error
    if api_id <= 0:
        raise DeploymentError("TELEGRAM_API_ID must be greater than zero.")
    endpoint = env["B2_ENDPOINT_URL"].strip().lower()
    if not endpoint.startswith(("https://", "http://")):
        raise DeploymentError("B2_ENDPOINT_URL must be an HTTP(S) URL.")


def deployment_log(message: str) -> None:
    timestamp = datetime.now(timezone.utc).isoformat(timespec="seconds")
    print(f"{timestamp} {message}", flush=True)


class _TeeStream:
    def __init__(self, console: TextIO, log_file: TextIO, lock: threading.Lock) -> None:
        self.console = console
        self.log_file = log_file
        self.lock = lock

    def write(self, value: str) -> int:
        with self.lock:
            self.console.write(value)
            self.log_file.write(value)
        return len(value)

    def flush(self) -> None:
        with self.lock:
            self.console.flush()
            self.log_file.flush()

    def isatty(self) -> bool:
        return self.console.isatty()

    @property
    def encoding(self) -> str | None:
        return self.console.encoding


@contextmanager
def tee_render_output(log_dir: Path) -> Iterator[None]:
    log_dir.mkdir(parents=True, exist_ok=True)
    log_path = log_dir / "render-worker.log"
    lock = threading.Lock()
    with log_path.open("a", encoding="utf-8", buffering=1) as log_file:
        stdout = _TeeStream(sys.stdout, log_file, lock)
        stderr = _TeeStream(sys.stderr, log_file, lock)
        with contextlib.redirect_stdout(stdout), contextlib.redirect_stderr(stderr):
            yield


def install_signal_handlers(shutdown_event: threading.Event) -> None:
    def request_shutdown(signum: int, _frame: Any) -> None:
        deployment_log(f"Shutdown requested by signal {signum}.")
        shutdown_event.set()

    for signal_name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signal_name, request_shutdown)


def safe_idle(
    shutdown_event: threading.Event,
    *,
    wait_seconds: float = 3600.0,
) -> None:
    while not shutdown_event.is_set():
        shutdown_event.wait(wait_seconds)


def import_or_resume_batch(paths: PersistentPaths, batch_name: str) -> int:
    from channel_jobs import get_batch_job_count, migrate_channel_jobs_database
    from import_links import import_links_file

    migrate_channel_jobs_database()
    if paths.input_path.is_file():
        statistics = import_links_file(
            paths.input_path,
            source="new",
            batch_name=batch_name,
        )
        deployment_log(
            "Batch import complete - "
            f"batch={batch_name} lines={statistics.lines_read} "
            f"inserted={statistics.inserted} protected={statistics.protected} "
            f"known_unfinished={statistics.already_known_unfinished}"
        )
        return statistics.total_batch_jobs
    try:
        job_count = get_batch_job_count(batch_name)
    except ValueError as error:
        raise DeploymentError(
            f"Input file is missing and batch {batch_name!r} is not present "
            f"in {paths.database_path}."
        ) from error
    deployment_log(
        "Input file not present; resuming existing SQLite batch - "
        f"batch={batch_name} jobs={job_count}"
    )
    return job_count


async def validate_session_authorized(profile: Any) -> None:
    from telethon import TelegramClient

    client = TelegramClient(
        str(profile.session_path),
        profile.api_id,
        profile.api_hash,
    )
    try:
        await client.connect()
        if not await client.is_user_authorized():
            raise SessionAuthorizationError(
                "account1.session is not authorized. Create it before "
                "RUN_MODE=full; interactive login is disabled on Render."
            )
    finally:
        await client.disconnect()


async def _wait_for_thread_shutdown(
    shutdown_event: threading.Event,
    async_stop_event: asyncio.Event,
) -> None:
    while not shutdown_event.is_set():
        await asyncio.sleep(0.25)
    async_stop_event.set()


async def _run_authorized_worker(
    worker_args: Any,
    profile: Any,
    shutdown_event: threading.Event,
) -> None:
    import worker

    authorization_task = asyncio.create_task(validate_session_authorized(profile))
    async_stop_event = asyncio.Event()
    shutdown_bridge = asyncio.create_task(
        _wait_for_thread_shutdown(shutdown_event, async_stop_event)
    )
    try:
        done, _ = await asyncio.wait(
            {authorization_task, shutdown_bridge},
            return_when=asyncio.FIRST_COMPLETED,
        )
        if shutdown_bridge in done and shutdown_event.is_set():
            authorization_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await authorization_task
            return
        await authorization_task
        deployment_log("Existing account1.session authorization verified.")
        if shutdown_event.is_set():
            return
        await worker.run_worker_loop(worker_args, async_stop_event)
        if (
            not shutdown_event.is_set()
            and bool(getattr(worker_args, "enable_discovery_service", False))
        ):
            await _run_discovery_service(
                worker_args, profile, async_stop_event
            )
    finally:
        async_stop_event.set()
        shutdown_bridge.cancel()
        with contextlib.suppress(asyncio.CancelledError):
            await shutdown_bridge


def build_worker_arguments(batch_name: str) -> Any:
    import worker

    parser = worker.build_argument_parser()
    args = parser.parse_args(
        [
            "--worker-id",
            WORKER_ID,
            "--account",
            ACCOUNT_NAME,
            "--batch",
            batch_name,
        ]
    )
    worker.validate_arguments(parser, args)
    args.enable_discovery_service = True
    return args


async def _run_discovery_service(
    worker_args: Any,
    profile: Any,
    stop_event: asyncio.Event,
) -> None:
    """Alternate one safe join/recheck with sequential discovered scraping."""
    from telethon import TelegramClient

    import worker
    from config import (
        AUTO_JOIN_DISCOVERED,
        EXPORT_DIR,
        JOIN_COOLDOWN_SECONDS,
        JOIN_REQUEST_RECHECK_HOURS,
    )
    from discovered_targets import (
        get_discovered_target_statistics,
        process_next_join_target,
        recover_interrupted_join_attempts,
        seconds_until_next_join_action,
    )
    from export_lists import export_all_lists

    discovered_args = argparse.Namespace(**vars(worker_args))
    discovered_args.batch = None
    discovered_args.discovered_only = True
    discovered_args.exit_when_idle = True
    discovered_args.max_jobs = None

    recovered = await asyncio.to_thread(recover_interrupted_join_attempts)
    if recovered:
        deployment_log(
            "Recovered interrupted discovered join state without resubmitting - "
            f"targets={recovered}"
        )
    await asyncio.to_thread(export_all_lists, EXPORT_DIR)
    while not stop_event.is_set():
        due_in = await asyncio.to_thread(
            seconds_until_next_join_action,
            auto_join=AUTO_JOIN_DISCOVERED,
        )
        if due_in <= 0:
            client = TelegramClient(
                str(profile.session_path), profile.api_id, profile.api_hash
            )
            try:
                await client.connect()
                try:
                    result = await asyncio.wait_for(
                        process_next_join_target(
                            client,
                            auto_join=AUTO_JOIN_DISCOVERED,
                            cooldown_seconds=JOIN_COOLDOWN_SECONDS,
                            recheck_hours=JOIN_REQUEST_RECHECK_HOURS,
                        ),
                        timeout=60.0,
                    )
                except asyncio.TimeoutError:
                    deployment_log(
                        "Discovered target access check timed out; "
                        "safe scrape work will continue."
                    )
                    result = None
                if result is not None and result.worked:
                    deployment_log(
                        "Discovered target access updated - "
                        f"target_id={result.target_id} status={result.status}"
                    )
            finally:
                await client.disconnect()

        if stop_event.is_set():
            break
        await worker.run_worker_loop(discovered_args, stop_event)
        await asyncio.to_thread(export_all_lists, EXPORT_DIR)
        statistics = await asyncio.to_thread(
            get_discovered_target_statistics
        )
        due_in = await asyncio.to_thread(
            seconds_until_next_join_action,
            auto_join=AUTO_JOIN_DISCOVERED,
        )
        deployment_log(
            "Discovery cycle complete - "
            f"discovered={statistics['discovered_total']} "
            f"scraped={statistics['scraped_discovered_targets']} "
            f"pending_approval={statistics['join_requests_pending']} "
            f"join_failures={statistics['join_failures']} "
            f"next_check_seconds={max(0, int(due_in))}"
        )
        if due_in <= 0:
            continue
        with contextlib.suppress(asyncio.TimeoutError):
            await asyncio.wait_for(stop_event.wait(), timeout=max(1.0, due_in))
    await asyncio.to_thread(export_all_lists, EXPORT_DIR)


def run_full_mode(
    paths: PersistentPaths,
    batch_name: str,
    shutdown_event: threading.Event,
    *,
    restart_attempts: int = DEFAULT_RESTART_ATTEMPTS,
    restart_base_seconds: float = DEFAULT_RESTART_BASE_SECONDS,
) -> str:
    validate_full_environment()
    session_file = configured_session_file(paths)
    if not session_file.is_file():
        raise DeploymentError(
            f"Required authenticated Telegram session is missing: {session_file}"
        )

    from channel_jobs import get_batch_lifecycle
    from config import EXPORT_DIR, get_account_profile
    from export_lists import export_all_lists, export_batch_lists
    from session_lock import SessionInUseError, SessionProfileLock

    profile = get_account_profile(ACCOUNT_NAME)
    resolved_profile_file = effective_session_file(profile.session_path)
    if resolved_profile_file != session_file:
        raise DeploymentError(
            "The configured account1 session path does not match the validated "
            "persistent session path."
        )
    job_count = import_or_resume_batch(paths, batch_name)
    deployment_log(
        f"Starting exactly one Telegram worker - worker={WORKER_ID} "
        f"account={ACCOUNT_NAME} batch={batch_name} jobs={job_count}"
    )
    worker_args = build_worker_arguments(batch_name)
    attempts = max(1, int(restart_attempts))
    for attempt in range(1, attempts + 1):
        if shutdown_event.is_set():
            return "stopped"
        try:
            with SessionProfileLock(profile.session_path, WORKER_ID):
                asyncio.run(
                    _run_authorized_worker(worker_args, profile, shutdown_event)
                )
            break
        except SessionAuthorizationError:
            raise
        except SessionInUseError as error:
            raise DeploymentError(str(error)) from error
        except BaseException as error:
            if isinstance(error, (KeyboardInterrupt, SystemExit)):
                raise
            if attempt >= attempts:
                raise DeploymentError(
                    "The Telegram worker exited unexpectedly after bounded "
                    f"restart attempts ({type(error).__name__})."
                ) from error
            delay = min(
                MAX_RESTART_DELAY_SECONDS,
                max(0.0, restart_base_seconds) * (2 ** (attempt - 1)),
            )
            deployment_log(
                "Worker exited unexpectedly; preserving SQLite ownership and "
                f"retrying in {delay:g}s - attempt={attempt}/{attempts} "
                f"error={type(error).__name__}"
            )
            if shutdown_event.wait(delay):
                return "stopped"

    if shutdown_event.is_set():
        return "stopped"
    export_all_lists(EXPORT_DIR)
    export_batch_lists(batch_name, EXPORT_DIR)
    lifecycle = get_batch_lifecycle(batch_name)
    deployment_log(
        "COMPLETED - "
        f"batch={batch_name} state={lifecycle['state']} "
        f"completed={lifecycle['complete_count']} pending={lifecycle['pending']} "
        f"timeout_resumable={lifecycle['timeout_incomplete']} "
        f"failed={lifecycle['failed']} inaccessible={lifecycle['inaccessible']}"
    )
    return "completed"


def main() -> None:
    paths = resolve_persistent_paths()
    prepare_persistent_directories(paths)
    shutdown_event = threading.Event()
    with tee_render_output(paths.log_dir):
        install_signal_handlers(shutdown_event)
        try:
            run_mode, batch_name = validate_local_configuration()
            if run_mode == "idle":
                deployment_log(
                    "Worker ready - RUN_MODE=idle - Telegram scraping not started"
                )
                safe_idle(shutdown_event)
                return
            try:
                result = run_full_mode(paths, batch_name, shutdown_event)
            except (DeploymentError, SessionAuthorizationError) as error:
                deployment_log(f"FAILED - {error}")
                deployment_log("Entering idle-safe state; persistent data is unchanged.")
                safe_idle(shutdown_event)
                return
            if result == "completed":
                deployment_log("Full run finished; entering safe idle state.")
            else:
                deployment_log("Full run stopped; checkpoints are preserved.")
            safe_idle(shutdown_event)
        except DeploymentError as error:
            deployment_log(f"FAILED - {error}")
            safe_idle(shutdown_event)
        finally:
            deployment_log("Render worker stopped cleanly.")


if __name__ == "__main__":
    main()
