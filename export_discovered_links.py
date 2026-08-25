from __future__ import annotations

import argparse
from pathlib import Path

from config import EXPORT_DIR
from discovered_targets import get_missing_legacy_discovery_count
from export_lists import export_all_lists


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Idempotently regenerate discovered Telegram target exports "
            "from authoritative SQLite state."
        )
    )
    parser.add_argument(
        "--output-directory", type=Path, default=EXPORT_DIR
    )
    return parser


def main() -> None:
    args = build_argument_parser().parse_args()
    counts = export_all_lists(args.output_directory)
    for filename in (
        "newly_find_links.txt",
        "newly_scraped_links.txt",
        "joined_and_scraped_links.txt",
        "pending_join_request_links.txt",
        "could_not_join_links.txt",
        "inaccessible_links.txt",
    ):
        print(f"{filename}: {counts[filename]}")
    missing = get_missing_legacy_discovery_count()
    if missing:
        print(
            "Limitation: SQLite records that were deleted by the legacy "
            f"non-channel cleanup cannot be reconstructed ({missing} record(s))."
        )


if __name__ == "__main__":
    main()
