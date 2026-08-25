from __future__ import annotations

import argparse
import asyncio
from collections.abc import Awaitable, Callable
from typing import Any

from telethon import TelegramClient

from channel_jobs import get_jobs_for_validation, migrate_channel_jobs_database
from channel_validation_workflow import validate_job_rows
from config import ConfigurationError, get_account_profile
from link_database import initialize_database
from media_database import initialize_media_database
from session_lock import SessionInUseError, SessionProfileLock
from telegram_cloud_downloader import (
    _retry_transient_network_call,
    is_transient_network_error,
)


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description=(
            "Safely remove untouched discovered non-channels and terminally "
            "exclude rows that have processing history."
        )
    )
    parser.add_argument("--channels-only", action="store_true", required=True)
    parser.add_argument("--account", choices=("account1",), required=True)
    parser.add_argument(
        "--all-sources",
        action="store_true",
        help=(
            "Inspect all sources, while still cleaning only confirmed "
            "non-channel message-discovery jobs."
        ),
    )
    return parser


async def cleanup_discovered_links(
    account_name: str,
    *,
    all_sources: bool = False,
) -> None:
    profile = get_account_profile(account_name)
    client = TelegramClient(
        str(profile.session_path),
        profile.api_id,
        profile.api_hash,
    )
    try:
        await _retry_transient_network_call(
            client.connect,
            "Telegram connection",
            deadline=None,
            service="Telegram",
        )
        if not await _retry_transient_network_call(
            client.is_user_authorized,
            "Telegram authorization verification",
            deadline=None,
            service="Telegram",
        ):
            raise RuntimeError(
                f"Telegram account {account_name} is not authorized."
            )

        async def network_call(
            operation: Callable[[], Awaitable[Any]],
            operation_name: str,
        ) -> Any:
            return await _retry_transient_network_call(
                operation,
                operation_name,
                deadline=None,
                service="Telegram",
            )

        jobs = await asyncio.to_thread(
            get_jobs_for_validation,
            source_type=None if all_sources else "message_discovery",
        )
        statistics = await validate_job_rows(
            client,
            jobs,
            network_call=network_call,
            is_transient_error=is_transient_network_error,
            cleanup_discoveries=True,
            allow_all_sources=all_sources,
            account_name=account_name,
        )
    finally:
        await client.disconnect()

    print("Channels-only cleanup complete.")
    print(f"Jobs examined: {statistics.examined}")
    print(f"Broadcast channels kept: {statistics.broadcast_channels}")
    print(
        "Already validated broadcasts kept: "
        f"{statistics.already_validated_broadcasts}"
    )
    print(
        "Untouched non-channel discoveries deleted: "
        f"{statistics.deleted_untouched_discoveries}"
    )
    print(
        "Historical non-channel rows preserved/excluded: "
        f"{statistics.preserved_historical_exclusions}"
    )
    print(f"Already excluded: {statistics.already_excluded}")
    print(
        "Manual/imported targets left unchanged: "
        f"{statistics.manual_targets_unchanged}"
    )
    print(
        "Unresolved/inaccessible retained: "
        f"{statistics.unresolved_or_inaccessible}"
    )


def main() -> None:
    args = build_argument_parser().parse_args()
    try:
        profile = get_account_profile(args.account)
        initialize_database()
        initialize_media_database()
        migrate_channel_jobs_database()
        with SessionProfileLock(
            profile.session_path,
            f"cleanup-discovered-{profile.name}",
        ):
            asyncio.run(
                cleanup_discovered_links(
                    args.account,
                    all_sources=args.all_sources,
                )
            )
    except (ConfigurationError, SessionInUseError, RuntimeError, ValueError) as error:
        raise SystemExit(
            f"cleanup_discovered_links.py: error: {error}"
        ) from error


if __name__ == "__main__":
    main()
