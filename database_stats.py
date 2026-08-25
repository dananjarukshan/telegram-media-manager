from __future__ import annotations

import argparse

from channel_jobs import (
    get_batch_statistics,
    get_channel_job_statistics,
    get_discovery_statistics,
    get_worker_statuses,
    migrate_channel_jobs_database,
)
from link_database import get_link_counts, initialize_database
from media_database import get_all_media_counts, initialize_media_database
from discovered_targets import get_discovered_target_statistics


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Print aggregate telegram-media-manager SQLite statistics "
            "without exposing stored links or file paths."
        )
    )
    parser.add_argument(
        "--jobs",
        action="store_true",
        help="Print shared channel-job queue status counts.",
    )
    parser.add_argument(
        "--links",
        action="store_true",
        help="Print Telegram channel-link status counts.",
    )
    parser.add_argument(
        "--media",
        action="store_true",
        help="Print aggregate media checkpoint status counts.",
    )
    parser.add_argument(
        "--discovery",
        action="store_true",
        help="Print aggregate Telegram target-classification counters.",
    )
    parser.add_argument(
        "--batch",
        help="Print aggregate statistics for one named manual batch.",
    )
    return parser


def _print_counts(label: str, counts: dict[str, int]) -> None:
    print(label)
    for status, total in counts.items():
        print(f"  {status}: {total}")


def main() -> None:
    args = build_argument_parser().parse_args()
    initialize_database()
    initialize_media_database()
    migrate_channel_jobs_database()

    if args.batch:
        try:
            batch = get_batch_statistics(args.batch)
        except ValueError as error:
            raise SystemExit(f"database_stats.py: error: {error}") from error
        print(f"Batch: {batch['batch_name']}")
        print(f"  total: {batch['total']}")
        print(f"  manual input jobs: {batch['input_jobs']}")
        print(f"  attempted jobs: {batch['attempted_jobs']}")
        print(f"  completed jobs: {batch['completed_jobs']}")
        print(f"  broadcast channels: {batch['broadcast_channels']}")
        print(f"  excluded non-channels: {batch['excluded_non_channels']}")
        print(f"  manual exclusions needing repair: {batch['manual_excluded_jobs']}")
        print(f"  discovery exclusions: {batch['discovery_excluded_jobs']}")
        print(f"  eligible targets: {batch['eligible_channels']}")
        print(
            "  eligible targets pending: "
            f"{batch['eligible_channels_pending']}"
        )
        print(f"  validation pending: {batch['validation_pending']}")
        print(f"  pending: {batch['pending']}")
        print(f"  processing: {batch['processing']}")
        print(f"  fully completed: {batch['fully_completed']}")
        print(f"  timeout incomplete: {batch['timeout_incomplete']}")
        print(f"  failed: {batch['failed']}")
        print(f"  inaccessible: {batch['inaccessible']}")
        print(
            "  already-completed-before-import: "
            f"{batch['already_completed_before_import']}"
        )
        print(f"  percentage complete: {batch['percentage_complete']:.2f}%")
        return

    specific_section = args.jobs or args.links or args.media or args.discovery
    show_jobs = args.jobs or not specific_section
    show_links = args.links or not specific_section
    show_media = args.media or not specific_section
    show_discovery = args.discovery or not specific_section
    if show_jobs:
        job_statistics = get_channel_job_statistics()
        _print_counts("Channel jobs", job_statistics["statuses"])
        print(f"  total unique jobs: {job_statistics['total']}")
        print(f"  total complete jobs: {job_statistics['complete']}")
        print(f"  total unfinished jobs: {job_statistics['unfinished']}")
        print(f"  total excluded jobs: {job_statistics['excluded']}")
        validation = job_statistics["validation"]
        manual = job_statistics["manual"]
        print("Manual/file input")
        print(f"  input jobs: {manual['input_jobs']}")
        print(f"  attempted jobs: {manual['attempted_jobs']}")
        print(f"  completed jobs: {manual['completed_jobs']}")
        print(f"  pending jobs: {manual['pending_jobs']}")
        print(f"  processing jobs: {manual['processing_jobs']}")
        print(f"  inaccessible jobs: {manual['inaccessible_jobs']}")
        print(f"  failed jobs: {manual['failed_jobs']}")
        print(
            "  timeout/resumable jobs: "
            f"{manual['timeout_resumable_jobs']}"
        )
        print(
            "  broadcast channels accepted: "
            f"{validation['broadcast_channels_accepted']}"
        )
        print(
            "  discovered groups/supergroups excluded: "
            f"{validation['groups_supergroups_excluded']}"
        )
        print(f"  discovered bots excluded: {validation['bots_excluded']}")
        print(f"  discovered users excluded: {validation['users_excluded']}")
        print(
            "  invalid/unresolved targets: "
            f"{validation['invalid_unresolved_targets']}"
        )
        print(
            "  eligible channels pending: "
            f"{validation['eligible_channels_pending']}"
        )
        print(
            "  eligible channels completed: "
            f"{validation['eligible_channels_completed']}"
        )
        processing = job_statistics["processing_by_account"]
        print(f"  account1 processing: {processing['account1']}")
        print("Workers")
        workers = get_worker_statuses()
        if not workers:
            print("  none registered")
        for worker in workers:
            current_job = worker["current_job_id"] or "idle"
            print(
                f"  {worker['worker_id']}: state={worker['state']}, "
                f"account={worker['account_profile']}, job={current_job}, "
                f"completed={worker['completed_count']}, "
                f"timeouts={worker['timeout_count']}, "
                f"failed={worker['failed_count']}, "
                f"elapsed={worker['elapsed_seconds']:.0f}s"
            )
    if show_links:
        _print_counts("Channel links", get_link_counts())
    if show_media:
        _print_counts("Media checkpoints", get_all_media_counts())
    if show_discovery:
        _print_counts(
            "Discovered Telegram targets",
            get_discovered_target_statistics(),
        )
        if not args.discovery:
            _print_counts(
                "Telegram link extraction", get_discovery_statistics()
            )


if __name__ == "__main__":
    main()
