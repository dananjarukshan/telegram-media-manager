from __future__ import annotations

import asyncio

from cloud_storage import test_connection


async def main() -> None:
    print("Testing Backblaze connection...")

    try:
        result = await test_connection()

        print("Connection successful.")
        print(f"Bucket: {result['bucket']}")
        print(f"Endpoint: {result['endpoint']}")

    except Exception as error:
        print(
            f"Connection failed: "
            f"{type(error).__name__}: {error}"
        )


if __name__ == "__main__":
    asyncio.run(main())