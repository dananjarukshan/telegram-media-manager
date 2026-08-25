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
            "Resolve one imported batch before media scraping. Manual/file "
            "targets remain runnable regardless of Telegram peer type."
        )
    )
    parser.add_argument("--batch", required=True)
    parser.add_argument("--account", choices=("account1",), required=True)
    return parser


async def validate_batch(batch_name: str, account_name: str) -> None:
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
            batch_name=batch_name,
        )
        statistics = await validate_job_rows(
            client,
            jobs,
            network_call=network_call,
            is_transient_error=is_transient_network_error,
            account_name=account_name,
        )
    finally:
        await client.disconnect()

    print(f"Batch validation complete: {batch_name}")
    print(f"Jobs examined: {statistics.examined}")
    print(f"Broadcast channels accepted: {statistics.broadcast_channels}")
    print(f"Manual targets allowed: {statistics.manual_targets_allowed}")
    print(
        "Already resolved manual targets: "
        f"{statistics.already_resolved_manual_targets}"
    )
    print(
        "Already validated broadcasts: "
        f"{statistics.already_validated_broadcasts}"
    )
    print(
        "Discovered non-channels excluded: "
        f"{statistics.excluded_non_channels}"
    )
    print(f"Entity duplicates merged: {statistics.entity_duplicates}")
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
            f"validate-batch-{profile.name}",
        ):
            asyncio.run(validate_batch(args.batch, args.account))
    except (ConfigurationError, SessionInUseError, RuntimeError, ValueError) as error:
        raise SystemExit(f"validate_batch.py: error: {error}") from error


if __name__ == "__main__":
    main()
