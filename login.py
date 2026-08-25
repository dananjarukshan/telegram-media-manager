from __future__ import annotations

import argparse
import asyncio

from telethon import TelegramClient

from config import AccountProfile, ConfigurationError, get_account_profile
from session_lock import SessionInUseError, SessionProfileLock


def build_argument_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        description="Authorize one configured Telegram account profile."
    )
    parser.add_argument(
        "--account",
        choices=("account1",),
        default="account1",
        help="Telegram account profile to authorize. Default: account1.",
    )
    return parser


async def login_account(
    account_name: str,
    profile: AccountProfile | None = None,
) -> None:
    profile = profile or get_account_profile(account_name)
    if profile.phone_number is None:
        raise ConfigurationError(
            "Interactive login requires ACCOUNT1_PHONE or TELEGRAM_PHONE."
        )
    profile.session_path.parent.mkdir(parents=True, exist_ok=True)
    client = TelegramClient(
        str(profile.session_path),
        profile.api_id,
        profile.api_hash,
    )

    try:
        print(f"Connecting Telegram profile: {profile.name}")

        await client.start(phone=profile.phone_number)

        me = await client.get_me()

        print()
        print("Login successful.")
        print(f"Profile: {profile.name}")
        print(f"Telegram user ID: {me.id}")
        print(f"First name: {me.first_name}")

        if me.username:
            print(f"Username: @{me.username}")
        else:
            print("Username: not configured")

    finally:
        await client.disconnect()


def main() -> None:
    parser = build_argument_parser()
    args = parser.parse_args()
    try:
        profile = get_account_profile(args.account)
        with SessionProfileLock(profile.session_path, f"login-{profile.name}"):
            asyncio.run(login_account(args.account, profile))
    except ConfigurationError as error:
        parser.error(str(error))
    except SessionInUseError as error:
        parser.exit(2, f"login.py: error: {error}\n")


if __name__ == "__main__":
    main()
