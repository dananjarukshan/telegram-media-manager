from __future__ import annotations

import argparse

from channel_jobs import (
    migrate_channel_jobs_database,
    repair_manual_input_filter_scope,
    validate_batch_name,
)
from link_database import initialize_database
from media_database import initialize_media_database


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Restore manually supplied batch jobs that the former global "
            "broadcast-only policy marked excluded_non_channel."
        )
    )
    parser.add_argument(
        "--batch",
        required=True,
        help="Named manual batch to repair without changing its membership.",
    )
    return parser


def main() -> None:
    args = build_argument_parser().parse_args()
    batch_name = validate_batch_name(args.batch)
    initialize_database()
    initialize_media_database()
    migrate_channel_jobs_database()
    result = repair_manual_input_filter_scope(batch_name)

    print(f"Input-filter scope repair complete: {batch_name}")
    print(
        "Manual batch jobs examined: "
        f"{result.manual_batch_jobs_examined}"
    )
    print(
        "Manual excluded jobs restored: "
        f"{result.manual_excluded_jobs_restored}"
    )
    print(
        "Discovered excluded jobs left unchanged: "
        f"{result.discovered_excluded_jobs_unchanged}"
    )
    print(f"Completed jobs unchanged: {result.completed_jobs_unchanged}")
    print(f"Timeout jobs unchanged: {result.timeout_jobs_unchanged}")
    print(
        "Media checkpoint rows preserved: "
        f"{result.media_checkpoint_rows_preserved}"
    )


if __name__ == "__main__":
    main()
