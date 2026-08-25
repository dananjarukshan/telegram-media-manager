from __future__ import annotations

import asyncio
import re
from pathlib import Path

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_downloader.py
    import _bootstrap

from telethon import TelegramClient
from telethon.errors import (
    ChannelPrivateError,
    FloodWaitError,
    UsernameInvalidError,
    UsernameNotOccupiedError,
)

from config import (
    DOWNLOAD_PATH,
    SESSION_PATH,
    TELEGRAM_API_HASH,
    TELEGRAM_API_ID,
)


# Replace this with one small public channel for testing.
TEST_CHANNEL = "https://t.me/+v_Cgt-n3RiY0Y2Jl"

# Only check the latest 100 messages during this first test.
MAX_MESSAGES = 100


def safe_folder_name(value: str) -> str:
    """
    Convert a Telegram channel title into a valid Windows folder name.
    """
    cleaned = re.sub(r'[<>:"/\\|?*]', "_", value)
    cleaned = re.sub(r"\s+", " ", cleaned).strip()

    return cleaned[:100] or "unknown_channel"


async def main() -> None:
    client = TelegramClient(
        str(SESSION_PATH),
        TELEGRAM_API_ID,
        TELEGRAM_API_HASH,
    )

    downloaded_photos = 0
    downloaded_videos = 0
    skipped_messages = 0
    failed_downloads = 0

    try:
        print("Connecting to Telegram...")

        await client.connect()

        if not await client.is_user_authorized():
            raise RuntimeError(
                "Telegram session is not authorized. "
                "Run python login.py first."
            )

        print("Opening channel...")

        entity = await client.get_entity(TEST_CHANNEL)

        channel_title = getattr(
            entity,
            "title",
            getattr(entity, "username", "unknown_channel"),
        )

        channel_folder = (
            Path(DOWNLOAD_PATH) / safe_folder_name(channel_title)
        )

        photos_folder = channel_folder / "photos"
        videos_folder = channel_folder / "videos"

        photos_folder.mkdir(parents=True, exist_ok=True)
        videos_folder.mkdir(parents=True, exist_ok=True)

        print()
        print(f"Channel: {channel_title}")
        print(f"Checking latest {MAX_MESSAGES} messages")
        print(f"Saving files to: {channel_folder}")
        print()

        async for message in client.iter_messages(
            entity,
            limit=MAX_MESSAGES,
        ):
            destination: Path | None = None
            media_type: str | None = None

            if message.photo:
                destination = photos_folder
                media_type = "photo"

            elif message.video:
                destination = videos_folder
                media_type = "video"

            else:
                skipped_messages += 1
                continue

            try:
                print(
                    f"Downloading {media_type} "
                    f"from message {message.id}..."
                )

                saved_path = await message.download_media(
                    file=str(destination)
                )

                if saved_path:
                    print(f"Saved: {saved_path}")

                    if media_type == "photo":
                        downloaded_photos += 1
                    else:
                        downloaded_videos += 1
                else:
                    failed_downloads += 1
                    print(
                        f"Download returned no file for "
                        f"message {message.id}"
                    )

            except Exception as error:
                failed_downloads += 1

                print(
                    f"Failed message {message.id}: "
                    f"{type(error).__name__}: {error}"
                )

    except FloodWaitError as error:
        print()
        print(
            "Telegram requested a temporary pause of "
            f"{error.seconds} seconds."
        )

    except ChannelPrivateError:
        print()
        print(
            "The channel is private, inaccessible, or your "
            "Telegram account is not a member."
        )

    except (UsernameInvalidError, UsernameNotOccupiedError):
        print()
        print("The Telegram channel link or username is invalid.")

    except ValueError as error:
        print()
        print(f"Could not identify the channel: {error}")

    except Exception as error:
        print()
        print(
            f"Unexpected error: "
            f"{type(error).__name__}: {error}"
        )

    finally:
        await client.disconnect()

    print()
    print("Download test completed.")
    print(f"Photos downloaded: {downloaded_photos}")
    print(f"Videos downloaded: {downloaded_videos}")
    print(f"Messages skipped: {skipped_messages}")
    print(f"Downloads failed: {failed_downloads}")


if __name__ == "__main__":
    asyncio.run(main())
