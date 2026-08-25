from __future__ import annotations

import argparse
import contextlib
import os
import tempfile
from pathlib import Path

from channel_jobs import (
    get_batch_links_for_export,
    get_links_for_export,
    migrate_channel_jobs_database,
    validate_batch_name,
)
from config import EXPORT_DIR
from discovered_targets import get_discovery_export_lines


EXPORT_DEFINITIONS = {
    "fully_scraped_links.txt": {
        "statuses": ("fully_completed",),
    },
    "verified_previous_links.txt": {
        "statuses": ("verified_completed",),
    },
    "stopped_after_6_hours.txt": {
        "statuses": ("timeout_incomplete",),
    },
    "discovered_telegram_links.txt": {
        "discovered_only": True,
    },
    "pending_links.txt": {
        "statuses": (
            "pending_new",
            "pending_verification",
            "discovered_pending",
            "timeout_incomplete",
        ),
    },
    "failed_links.txt": {
        "statuses": ("failed", "inaccessible"),
    },
    "processing_links.txt": {
        "statuses": ("processing",),
    },
    "excluded_non_channels.txt": {
        "excluded_only": True,
    },
}

DISCOVERY_EXPORT_DEFINITIONS = {
    "newly_find_links.txt": "newly_find",
    "newly_scraped_links.txt": "newly_scraped",
    "joined_and_scraped_links.txt": "joined_and_scraped",
    "pending_join_request_links.txt": "pending_join_request",
    "could_not_join_links.txt": "could_not_join",
    "inaccessible_links.txt": "inaccessible",
}

BATCH_EXPORT_DEFINITIONS = {
    "completed.txt": ("fully_completed", "verified_completed"),
    "pending.txt": (
        "pending_new",
        "pending_verification",
        "discovered_pending",
    ),
    "processing.txt": ("processing",),
    "timeout_incomplete.txt": ("timeout_incomplete",),
    "failed.txt": ("failed",),
    "inaccessible.txt": ("inaccessible",),
    "excluded_non_channels.txt": ("excluded_non_channel",),
}


def _fsync_directory(directory: Path) -> None:
    """Persist a completed rename on Unix filesystems used in production."""
    if os.name == "nt":
        return
    flags = os.O_RDONLY | getattr(os, "O_DIRECTORY", 0)
    descriptor = os.open(directory, flags)
    try:
        os.fsync(descriptor)
    finally:
        os.close(descriptor)


@contextlib.contextmanager
def _exclusive_export_lock(output_directory: Path):
    """Serialize whole export sets against overlapping utility commands."""
    output_directory.mkdir(parents=True, exist_ok=True)
    lock_path = output_directory / ".export-lists.lock"
    lock_file = lock_path.open("a+b")
    try:
        lock_file.seek(0, os.SEEK_END)
        if lock_file.tell() == 0:
            lock_file.write(b"\0")
            lock_file.flush()
        lock_file.seek(0)
        if os.name == "nt":
            import msvcrt

            msvcrt.locking(lock_file.fileno(), msvcrt.LK_LOCK, 1)
        else:
            import fcntl

            fcntl.flock(lock_file.fileno(), fcntl.LOCK_EX)
        yield
    finally:
        try:
            lock_file.seek(0)
            if os.name == "nt":
                import msvcrt

                msvcrt.locking(lock_file.fileno(), msvcrt.LK_UNLCK, 1)
            else:
                import fcntl

                fcntl.flock(lock_file.fileno(), fcntl.LOCK_UN)
        finally:
            lock_file.close()


def atomic_write_lines(destination: Path | str, lines: list[str]) -> None:
    """Flush a same-directory temporary file before atomically replacing it."""
    destination_path = Path(destination)
    destination_path.parent.mkdir(parents=True, exist_ok=True)
    unique_lines = list(dict.fromkeys(lines))
    temporary_path: Path | None = None
    try:
        with tempfile.NamedTemporaryFile(
            mode="w",
            encoding="utf-8",
            newline="\n",
            prefix=f".{destination_path.name}.",
            suffix=".tmp",
            dir=destination_path.parent,
            delete=False,
        ) as temporary_file:
            temporary_path = Path(temporary_file.name)
            for line in unique_lines:
                temporary_file.write(line)
                temporary_file.write("\n")
            temporary_file.flush()
            os.fsync(temporary_file.fileno())
        os.replace(temporary_path, destination_path)
        temporary_path = None
        _fsync_directory(destination_path.parent)
    finally:
        if temporary_path is not None:
            temporary_path.unlink(missing_ok=True)


def export_all_lists(
    output_directory: Path | str = EXPORT_DIR,
) -> dict[str, int]:
    migrate_channel_jobs_database()
    output_path = Path(output_directory)
    counts: dict[str, int] = {}
    with _exclusive_export_lock(output_path):
        for filename, filters in EXPORT_DEFINITIONS.items():
            links = (
                get_discovery_export_lines("newly_find")
                if filename == "discovered_telegram_links.txt"
                else get_links_for_export(**filters)
            )
            atomic_write_lines(output_path / filename, links)
            counts[filename] = len(links)
        for filename, export_kind in DISCOVERY_EXPORT_DEFINITIONS.items():
            links = get_discovery_export_lines(export_kind)
            atomic_write_lines(output_path / filename, links)
            counts[filename] = len(links)
    return counts


def export_batch_lists(
    batch_name: str,
    output_directory: Path | str = EXPORT_DIR,
) -> dict[str, int]:
    migrate_channel_jobs_database()
    normalized_batch_name = validate_batch_name(batch_name)
    output_path = Path(output_directory) / normalized_batch_name
    counts: dict[str, int] = {}
    with _exclusive_export_lock(output_path):
        for filename, statuses in BATCH_EXPORT_DEFINITIONS.items():
            links = get_batch_links_for_export(
                normalized_batch_name,
                statuses=statuses,
            )
            atomic_write_lines(output_path / filename, links)
            counts[filename] = len(links)
    return counts


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Atomically export stable, deduplicated channel-job lists."
    )
    parser.add_argument(
        "--output-directory",
        type=Path,
        default=EXPORT_DIR,
    )
    parser.add_argument(
        "--batch",
        help="Export ordered status files for one named manual batch.",
    )
    return parser


def main() -> None:
    args = build_argument_parser().parse_args()
    counts = (
        export_batch_lists(args.batch, args.output_directory)
        if args.batch
        else export_all_lists(args.output_directory)
    )
    for filename, count in counts.items():
        print(f"{filename}: {count}")


if __name__ == "__main__":
    main()
