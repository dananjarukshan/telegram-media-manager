from __future__ import annotations

import asyncio
import mimetypes
from pathlib import Path
from typing import Any

import boto3
from boto3.s3.transfer import TransferConfig
from botocore.config import Config
from botocore.exceptions import BotoCoreError, ClientError

from config import (
    B2_APPLICATION_KEY,
    B2_BUCKET_NAME,
    B2_ENDPOINT_URL,
    B2_KEY_ID,
    B2_REGION,
)


TRANSFER_CONFIG = TransferConfig(
    multipart_threshold=32 * 1024 * 1024,
    multipart_chunksize=16 * 1024 * 1024,
    max_concurrency=4,
    use_threads=True,
)


def create_s3_client() -> Any:
    return boto3.client(
        "s3",
        endpoint_url=B2_ENDPOINT_URL,
        aws_access_key_id=B2_KEY_ID,
        aws_secret_access_key=B2_APPLICATION_KEY,
        region_name=B2_REGION,
        config=Config(
            signature_version="s3v4",
            retries={
                "max_attempts": 5,
                "mode": "standard",
            },
        ),
    )


S3_CLIENT = create_s3_client()


def normalize_cloud_key(value: str) -> str:
    return value.replace("\\", "/").lstrip("/")


def test_connection_sync() -> dict[str, str]:
    try:
        S3_CLIENT.head_bucket(Bucket=B2_BUCKET_NAME)

    except (BotoCoreError, ClientError) as error:
        raise RuntimeError(
            f"Backblaze connection failed: {error}"
        ) from error

    return {
        "status": "connected",
        "bucket": B2_BUCKET_NAME,
        "endpoint": B2_ENDPOINT_URL,
    }


async def test_connection() -> dict[str, str]:
    return await asyncio.to_thread(test_connection_sync)


def upload_file_sync(
    local_path: Path,
    cloud_key: str,
) -> dict[str, object]:
    local_path = local_path.resolve()

    if not local_path.exists():
        raise FileNotFoundError(
            f"File does not exist: {local_path}"
        )

    if not local_path.is_file():
        raise ValueError(
            f"Path is not a file: {local_path}"
        )

    normalized_key = normalize_cloud_key(cloud_key)
    local_size = local_path.stat().st_size
    existing_object = get_object_metadata_sync(normalized_key)
    if existing_object is not None:
        existing_size = int(existing_object["cloud_size"])
        if existing_size != local_size:
            raise RuntimeError(
                "Refusing to overwrite an existing Backblaze object because "
                "its size differs from the verified local file."
            )
        return {
            "bucket": B2_BUCKET_NAME,
            "cloud_key": normalized_key,
            "local_size": local_size,
            "cloud_size": existing_size,
            "etag": str(existing_object.get("etag") or ""),
            "existing_object": True,
        }

    content_type, _ = mimetypes.guess_type(local_path.name)

    extra_args: dict[str, str] = {}

    if content_type:
        extra_args["ContentType"] = content_type

    try:
        S3_CLIENT.upload_file(
            Filename=str(local_path),
            Bucket=B2_BUCKET_NAME,
            Key=normalized_key,
            ExtraArgs=extra_args or None,
            Config=TRANSFER_CONFIG,
        )

        cloud_object = S3_CLIENT.head_object(
            Bucket=B2_BUCKET_NAME,
            Key=normalized_key,
        )

    except (BotoCoreError, ClientError) as error:
        raise RuntimeError(
            f"Backblaze upload failed: {error}"
        ) from error

    cloud_size = int(cloud_object["ContentLength"])

    if local_size != cloud_size:
        raise RuntimeError(
            "Upload verification failed because local and cloud "
            "file sizes do not match."
        )

    return {
        "bucket": B2_BUCKET_NAME,
        "cloud_key": normalized_key,
        "local_size": local_size,
        "cloud_size": cloud_size,
        "etag": str(cloud_object.get("ETag", "")).strip('"'),
        "existing_object": False,
    }


async def upload_file(
    local_path: Path,
    cloud_key: str,
) -> dict[str, object]:
    return await asyncio.to_thread(
        upload_file_sync,
        local_path,
        cloud_key,
    )


def get_object_metadata_sync(cloud_key: str) -> dict[str, object] | None:
    """Return verified HEAD metadata, or None when the object is absent."""
    normalized_key = normalize_cloud_key(cloud_key)

    try:
        response = S3_CLIENT.head_object(
            Bucket=B2_BUCKET_NAME,
            Key=normalized_key,
        )
        return {
            "cloud_key": normalized_key,
            "cloud_size": int(response["ContentLength"]),
            "etag": str(response.get("ETag", "")).strip('"'),
        }

    except ClientError as error:
        status_code = error.response.get(
            "ResponseMetadata",
            {},
        ).get("HTTPStatusCode")

        error_code = error.response.get(
            "Error",
            {},
        ).get("Code")

        if status_code == 404:
            return None

        if error_code in {
            "404",
            "NoSuchKey",
            "NotFound",
        }:
            return None

        raise RuntimeError(
            f"Could not check cloud object: {error}"
        ) from error

    except BotoCoreError as error:
        raise RuntimeError(
            f"Could not check cloud object: {error}"
        ) from error


async def get_object_metadata(cloud_key: str) -> dict[str, object] | None:
    return await asyncio.to_thread(get_object_metadata_sync, cloud_key)


def object_exists_sync(cloud_key: str) -> bool:
    """Return True when the cloud object already exists."""
    return get_object_metadata_sync(cloud_key) is not None


async def object_exists(cloud_key: str) -> bool:
    """
    Perform the cloud existence check without blocking
    the asynchronous Telegram client.
    """
    return await asyncio.to_thread(
        object_exists_sync,
        cloud_key,
    )


def upload_text_sync(
    text_content: str,
    cloud_key: str,
) -> dict[str, object]:
    """
    Upload a small UTF-8 text file directly to Backblaze B2.
    """
    normalized_key = normalize_cloud_key(cloud_key)
    encoded_content = text_content.encode("utf-8")

    try:
        response = S3_CLIENT.put_object(
            Bucket=B2_BUCKET_NAME,
            Key=normalized_key,
            Body=encoded_content,
            ContentType="text/plain; charset=utf-8",
        )

        cloud_object = S3_CLIENT.head_object(
            Bucket=B2_BUCKET_NAME,
            Key=normalized_key,
        )

    except (BotoCoreError, ClientError) as error:
        raise RuntimeError(
            f"Backblaze text upload failed: {error}"
        ) from error

    cloud_size = int(
        cloud_object["ContentLength"]
    )

    if cloud_size != len(encoded_content):
        raise RuntimeError(
            "Text upload verification failed because "
            "the uploaded size does not match."
        )

    return {
        "bucket": B2_BUCKET_NAME,
        "cloud_key": normalized_key,
        "cloud_size": cloud_size,
        "etag": str(
            response.get("ETag", "")
        ).strip('"'),
    }


async def upload_text(
    text_content: str,
    cloud_key: str,
) -> dict[str, object]:
    """
    Upload text without blocking the asynchronous downloader.
    """
    return await asyncio.to_thread(
        upload_text_sync,
        text_content,
        cloud_key,
    )
