from __future__ import annotations

import argparse

from link_database import get_link_counts, initialize_database
from media_database import get_all_media_counts, initialize_media_database


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Print aggregate telegram-media-manager SQLite statistics "
            "without exposing stored links or file paths."
        )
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
    return parser


def _print_counts(label: str, counts: dict[str, int]) -> None:
    print(label)
    for status, total in counts.items():
        print(f"  {status}: {total}")


def main() -> None:
    args = build_argument_parser().parse_args()
    initialize_database()
    initialize_media_database()

    show_links = args.links or not args.media
    show_media = args.media or not args.links
    if show_links:
        _print_counts("Channel links", get_link_counts())
    if show_media:
        _print_counts("Media checkpoints", get_all_media_counts())


if __name__ == "__main__":
    main()
