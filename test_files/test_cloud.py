from __future__ import annotations

import asyncio

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_cloud.py
    import _bootstrap

from cloud_storage import test_connection as check_cloud_connection


async def main() -> None:
    print("Testing Backblaze connection...")

    try:
        result = await check_cloud_connection()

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
