from __future__ import annotations

import asyncio

from telethon import TelegramClient

from config import (
    SESSION_PATH,
    TELEGRAM_API_HASH,
    TELEGRAM_API_ID,
    TELEGRAM_PHONE,
)


async def main() -> None:
    client = TelegramClient(
        str(SESSION_PATH),
        TELEGRAM_API_ID,
        TELEGRAM_API_HASH,
    )

    try:
        print("Connecting to Telegram...")

        await client.start(phone=TELEGRAM_PHONE)

        me = await client.get_me()

        print()
        print("Login successful.")
        print(f"Telegram user ID: {me.id}")
        print(f"First name: {me.first_name}")

        if me.username:
            print(f"Username: @{me.username}")
        else:
            print("Username: not configured")

    finally:
        await client.disconnect()


if __name__ == "__main__":
    asyncio.run(main())