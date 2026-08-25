from __future__ import annotations

import asyncio
from pathlib import Path

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_cloud_upload.py
    import _bootstrap

from cloud_storage import upload_file


async def main() -> None:
    local_file = Path("cloud-test.txt")

    try:
        result = await upload_file(
            local_path=local_file,
            cloud_key="system-tests/cloud-test.txt",
        )

        print("Upload successful.")
        print(f"Bucket: {result['bucket']}")
        print(f"Cloud key: {result['cloud_key']}")
        print(f"Uploaded bytes: {result['cloud_size']}")

    except Exception as error:
        print(
            f"Upload failed: "
            f"{type(error).__name__}: {error}"
        )


if __name__ == "__main__":
    asyncio.run(main())
