from __future__ import annotations

import argparse
from dataclasses import asdict, dataclass
from pathlib import Path

from channel_jobs import (
    COMPLETE_STATUSES,
    associate_job_with_batch,
    ensure_batch,
    get_batch_job_count,
    get_job_for_link,
    import_channel_link,
    migrate_channel_jobs_database,
    validate_batch_name,
)
from link_database import normalize_telegram_link


@dataclass
class ImportStatistics:
    lines_read: int = 0
    blank_lines: int = 0
    comments: int = 0
    rejected: int = 0
    duplicates_in_file: int = 0
    inserted: int = 0
    updated: int = 0
    duplicates_in_database: int = 0
    protected: int = 0
    valid_telegram_links: int = 0
    already_completed: int = 0
    already_known_unfinished: int = 0
    total_batch_jobs: int = 0

    def as_dict(self) -> dict[str, int]:
        return asdict(self)


def import_links_file(
    path: Path | str,
    source: str,
    batch_name: str | None = None,
) -> ImportStatistics:
    """Import one UTF-8 link list into the shared channel-job queue."""
    if source not in {"new", "scraped"}:
        raise ValueError("Source must be new or scraped.")

    migrate_channel_jobs_database()
    normalized_batch_name = (
        validate_batch_name(batch_name) if batch_name is not None else None
    )
    if normalized_batch_name is not None:
        ensure_batch(normalized_batch_name)
    input_path = Path(path)
    statistics = ImportStatistics()
    seen_in_file: set[str] = set()

    with input_path.open("r", encoding="utf-8-sig") as input_file:
        for raw_line in input_file:
            statistics.lines_read += 1
            candidate = raw_line.strip()
            if not candidate:
                statistics.blank_lines += 1
                continue
            if candidate.startswith("#"):
                statistics.comments += 1
                continue

            normalized_link = normalize_telegram_link(candidate)
            if normalized_link is None:
                statistics.rejected += 1
                continue
            if normalized_link in seen_in_file:
                statistics.duplicates_in_file += 1
                continue
            seen_in_file.add(normalized_link)
            statistics.valid_telegram_links += 1

            if normalized_batch_name is not None:
                existing = get_job_for_link(normalized_link)
                status_at_import = (
                    str(existing["status"]) if existing is not None else None
                )
                if existing is None:
                    result = import_channel_link(candidate, source)
                    if result.job_id is None:
                        statistics.rejected += 1
                        statistics.valid_telegram_links -= 1
                        continue
                    job = get_job_for_link(normalized_link)
                    assert job is not None
                    if result.action == "inserted":
                        statistics.inserted += 1
                    else:
                        status_at_import = str(job["status"])
                        if status_at_import in COMPLETE_STATUSES:
                            statistics.already_completed += 1
                        else:
                            statistics.already_known_unfinished += 1
                elif (
                    str(existing["status"]) == "excluded_non_channel"
                    or (
                        str(existing["source_type"]) == "message_discovery"
                        and str(existing["status"])
                        not in {
                            *COMPLETE_STATUSES,
                            "processing",
                            "timeout_incomplete",
                        }
                    )
                ):
                    result = import_channel_link(candidate, source)
                    job = get_job_for_link(normalized_link)
                    assert job is not None
                    if result.action == "updated":
                        statistics.updated += 1
                    else:
                        statistics.protected += 1
                else:
                    job = existing
                    if status_at_import in COMPLETE_STATUSES:
                        statistics.already_completed += 1
                        statistics.protected += 1
                    else:
                        statistics.already_known_unfinished += 1
                        statistics.duplicates_in_database += 1

                associate_job_with_batch(
                    normalized_batch_name,
                    int(job["id"]),
                    statistics.valid_telegram_links,
                    status_at_import=status_at_import,
                )
                continue

            result = import_channel_link(candidate, source)
            if result.action == "inserted":
                statistics.inserted += 1
            elif result.action == "updated":
                statistics.updated += 1
            elif result.action == "protected":
                statistics.protected += 1
            elif result.action == "duplicate":
                statistics.duplicates_in_database += 1
            else:
                statistics.rejected += 1

    if normalized_batch_name is not None:
        statistics.total_batch_jobs = get_batch_job_count(
            normalized_batch_name
        )
    return statistics


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Import Telegram channel links into the shared SQLite queue."
    )
    parser.add_argument("input_file", type=Path)
    parser.add_argument("--source", choices=("new", "scraped"), required=True)
    parser.add_argument(
        "--batch",
        help="Associate valid unique links with this manual batch name.",
    )
    return parser


def main() -> None:
    args = build_argument_parser().parse_args()
    statistics = import_links_file(args.input_file, args.source, args.batch)
    print(f"Import source: {args.source}")
    if args.batch:
        print(f"Batch name: {validate_batch_name(args.batch)}")
    print(f"Total lines: {statistics.lines_read}")
    print(f"Blank lines ignored: {statistics.blank_lines}")
    print(f"Comments ignored: {statistics.comments}")
    print(f"Invalid lines: {statistics.rejected}")
    print(f"Duplicate lines: {statistics.duplicates_in_file}")
    print(f"Valid Telegram links: {statistics.valid_telegram_links}")
    print(f"Newly inserted: {statistics.inserted}")
    print(f"Existing jobs updated: {statistics.updated}")
    print(f"Existing duplicates unchanged: {statistics.duplicates_in_database}")
    print(f"Protected jobs unchanged: {statistics.protected}")
    if args.batch:
        print(f"Already completed: {statistics.already_completed}")
        print(
            "Already known unfinished: "
            f"{statistics.already_known_unfinished}"
        )
        print(f"Total jobs belonging to batch: {statistics.total_batch_jobs}")


if __name__ == "__main__":
    main()
