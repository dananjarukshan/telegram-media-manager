from __future__ import annotations

import argparse
import asyncio
import io
import os
import sqlite3
import tempfile
import threading
import time
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from botocore.exceptions import ClientError, EndpointConnectionError
from telethon.errors import ChannelPrivateError

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_media_pipeline.py
    import _bootstrap


# Allow the modules to import in a clean test environment without requiring
# service credentials. These values are never used for network operations.
for env_name, env_value in {
    "TELEGRAM_API_ID": "1",
    "TELEGRAM_API_HASH": "test-api-hash",
    "BOT_TOKEN": "test-bot-token",
    "TELEGRAM_PHONE": "+10000000000",
    "B2_KEY_ID": "test-key-id",
    "B2_APPLICATION_KEY": "test-application-key",
    "B2_BUCKET_NAME": "test-bucket",
    "B2_ENDPOINT_URL": "https://example.invalid",
    "B2_REGION": "test-region",
}.items():
    os.environ.setdefault(env_name, env_value)

import link_database
import media_database
import telegram_cloud_downloader as downloader
import cloud_storage


class AsyncMessages:
    def __init__(self, messages: list[object]) -> None:
        self._messages = messages

    def __aiter__(self):
        self._iterator = iter(self._messages)
        return self

    async def __anext__(self):
        try:
            return next(self._iterator)
        except StopIteration as error:
            raise StopAsyncIteration from error


class FakeMessage:
    def __init__(
        self,
        message_id: int,
        *,
        media_type: str = "photo",
        content: bytes = b"media",
        download_event: asyncio.Event | None = None,
        download_gate: asyncio.Event | None = None,
        event_log: list[str] | None = None,
    ) -> None:
        self.id = message_id
        self.date = datetime.now(timezone.utc)
        self.photo = object() if media_type == "photo" else None
        self.video = object() if media_type == "video" else None
        extension = ".jpg" if media_type == "photo" else ".mp4"
        self.file = SimpleNamespace(size=len(content), ext=extension)
        self.content = content
        self.download_calls = 0
        self.download_event = download_event
        self.download_gate = download_gate
        self.event_log = event_log

    async def download_media(self, *, file: str) -> str:
        if self.download_gate is not None:
            await self.download_gate.wait()
        self.download_calls += 1
        if self.event_log is not None:
            self.event_log.append(f"download-{self.id}")
        destination = Path(file)
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(self.content)
        if self.download_event is not None:
            self.download_event.set()
        await asyncio.sleep(0)
        return str(destination)


class TrackingQueue(asyncio.Queue[object]):
    def __init__(self) -> None:
        super().__init__()
        self.task_done_calls = 0

    def task_done(self) -> None:
        self.task_done_calls += 1
        super().task_done()


class MediaPipelineTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temp_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temp_directory.name)
        self.database_path = self.root / "checkpoints.db"
        self.database_patch = mock.patch.object(
            link_database,
            "LINK_DATABASE_PATH",
            self.database_path,
        )
        self.database_patch.start()
        link_database.initialize_database()
        media_database.initialize_media_database()

        self.context = downloader.ChannelContext(
            channel_key="channel:123",
            channel_title="Test Channel",
            channel_link="https://t.me/test_channel",
            safe_channel_name="Test Channel",
            photos_folder=self.root / "temp" / "photos",
            videos_folder=self.root / "temp" / "videos",
        )
        self.context.photos_folder.mkdir(parents=True)
        self.context.videos_folder.mkdir(parents=True)

    def tearDown(self) -> None:
        self.database_patch.stop()
        self.temp_directory.cleanup()

    def make_args(self, **changes: object) -> argparse.Namespace:
        values: dict[str, object] = {
            "after": None,
            "before": None,
            "max_file_mb": None,
            "retry_failed": False,
            "dry_run": False,
            "no_pipeline": False,
            "queue_size": 2,
            "keep_local": True,
            "verify_existing_cloud": False,
            "channel_deadline": None,
            "upload_grace_deadline": None,
        }
        values.update(changes)
        return argparse.Namespace(**values)

    def register(self, message_id: int, media_type: str = "photo") -> bool:
        extension = ".jpg" if media_type == "photo" else ".mp4"
        local_path = self.root / f"message_{message_id}{extension}"
        return media_database.register_media(
            channel_key=self.context.channel_key,
            channel_title=self.context.channel_title,
            channel_link=self.context.channel_link,
            message_id=message_id,
            media_type=media_type,
            telegram_file_size=5,
            local_filename=local_path.name,
            local_path=str(local_path),
            file_extension=extension,
            cloud_key=(
                f"telegram-media/Test Channel/{media_type}s/"
                f"message_{message_id}{extension}"
            ),
        )

    def make_upload_item(
        self,
        message_id: int,
        *,
        content: bytes = b"media",
    ) -> tuple[downloader.UploadItem, Path]:
        self.register(message_id)
        local_path = self.root / f"message_{message_id}.jpg"
        local_path.write_bytes(content)
        media_database.mark_media_downloaded(
            self.context.channel_key,
            message_id,
            "photo",
            str(local_path),
            len(content),
            ".jpg",
        )
        return (
            downloader.UploadItem(
                channel_key=self.context.channel_key,
                channel_title=self.context.channel_title,
                channel_link=self.context.channel_link,
                message_id=message_id,
                media_type="photo",
                local_path=local_path,
                cloud_key=(
                    "telegram-media/Test Channel/photos/"
                    f"message_{message_id}.jpg"
                ),
                expected_telegram_size=len(content),
                local_size=len(content),
                file_extension=".jpg",
            ),
            local_path,
        )

    async def test_queue_size_validation_accepts_one_to_three(self) -> None:
        parser = downloader.build_argument_parser()
        for queue_size in (1, 2, 3):
            args = parser.parse_args(
                [
                    "https://t.me/test_channel",
                    "--queue-size",
                    str(queue_size),
                ]
            )
            self.assertEqual(args.queue_size, queue_size)

        for invalid_size in (0, 4):
            with (
                self.assertRaises(SystemExit),
                mock.patch("sys.stderr", new=io.StringIO()),
            ):
                parser.parse_args(
                    [
                        "https://t.me/test_channel",
                        "--queue-size",
                        str(invalid_size),
                    ]
                )

    async def test_parser_accepts_ten_telegram_links(self) -> None:
        links = [
            f"https://t.me/test_channel_{number}"
            for number in range(1, 11)
        ]
        parser = downloader.build_argument_parser()

        args = parser.parse_args([*links, "--all"])

        self.assertEqual(args.telegram_links, links)
        self.assertTrue(args.all)

    async def test_interactive_link_entry_accepts_ten_links(self) -> None:
        links = [
            f"https://t.me/test_channel_{number}"
            for number in range(1, 11)
        ]

        with (
            mock.patch("builtins.input", side_effect=links),
            mock.patch("builtins.print"),
        ):
            entered_links = downloader.collect_telegram_links()

        self.assertEqual(entered_links, links)

    async def test_interactive_link_entry_starts_on_empty_input(self) -> None:
        links = [
            "https://t.me/test_channel_1",
            "https://t.me/test_channel_2",
        ]

        with (
            mock.patch(
                "builtins.input",
                side_effect=[*links, ""],
            ),
            mock.patch("builtins.print"),
        ):
            entered_links = downloader.collect_telegram_links()

        self.assertEqual(entered_links, links)

    async def test_link_queue_processes_links_in_entered_order(self) -> None:
        links = [
            f"https://t.me/test_channel_{number}"
            for number in range(1, 11)
        ]
        args = argparse.Namespace(telegram_links=links)
        process_channel = mock.AsyncMock(
            side_effect=[
                downloader.ChannelRunResult(
                    link,
                    succeeded=position not in (2, 9),
                    error=(
                        "Test channel error."
                        if position in (2, 9)
                        else None
                    ),
                )
                for position, link in enumerate(links, start=1)
            ],
        )

        with (
            mock.patch.object(
                downloader,
                "process_channel",
                process_channel,
            ),
            mock.patch("builtins.print"),
        ):
            completed, failed = await downloader.process_link_queue(args)

        processed_links = [
            call.args[0].telegram_link
            for call in process_channel.await_args_list
        ]
        self.assertEqual(processed_links, links)
        self.assertEqual(completed, 8)
        self.assertEqual(
            [(result.telegram_link, result.error) for result in failed],
            [
                (links[1], "Test channel error."),
                (links[8], "Test channel error."),
            ],
        )

    async def test_private_invite_is_redacted_from_queue_logs(self) -> None:
        private_link = "https://t.me/+SecretInviteCode"
        args = downloader.build_argument_parser().parse_args(
            [private_link, "--dry-run"]
        )
        printed: list[str] = []
        with (
            mock.patch.object(
                downloader,
                "process_channel",
                new=mock.AsyncMock(
                    return_value=downloader.ChannelRunResult(
                        telegram_link=private_link,
                        succeeded=False,
                        error="mock failure",
                    )
                ),
            ),
            mock.patch(
                "builtins.print",
                side_effect=lambda *values, **_kwargs: printed.append(
                    " ".join(str(value) for value in values)
                ),
            ),
        ):
            await downloader.process_link_queue(args)

        output = "\n".join(printed)
        self.assertNotIn("SecretInviteCode", output)
        self.assertIn("[private Telegram invite]", output)

    async def test_media_checkpoint_insertion(self) -> None:
        self.assertTrue(self.register(1))
        record = media_database.get_media_record(
            self.context.channel_key,
            1,
            "photo",
        )
        self.assertIsNotNone(record)
        assert record is not None
        self.assertEqual(record["status"], "queued")
        self.assertEqual(record["telegram_message_id"], 1)
        self.assertTrue(record["local_path"])
        self.assertEqual(record["file_extension"], ".jpg")
        self.assertTrue(record["updated_at"])

    async def test_backblaze_transfer_config_is_tuned(self) -> None:
        config = cloud_storage.TRANSFER_CONFIG
        self.assertEqual(config.multipart_threshold, 32 * 1024**2)
        self.assertEqual(config.multipart_chunksize, 16 * 1024**2)
        self.assertEqual(config.max_concurrency, 4)
        self.assertTrue(config.use_threads)

    async def test_blocking_helpers_run_off_event_loop(self) -> None:
        event_loop_thread = threading.get_ident()
        sqlite_thread = await downloader._call_database(
            threading.get_ident
        )
        self.assertNotEqual(sqlite_thread, event_loop_thread)

        with mock.patch.object(
            cloud_storage,
            "upload_file_sync",
            side_effect=lambda *_: threading.get_ident(),
        ):
            boto_thread = await cloud_storage.upload_file(
                self.root / "unused",
                "unused",
            )
        self.assertNotEqual(boto_thread, event_loop_thread)

    async def test_critical_database_write_finishes_before_cancellation(
        self,
    ) -> None:
        write_started = threading.Event()
        release_write = threading.Event()
        write_finished = threading.Event()

        def blocking_write() -> None:
            write_started.set()
            release_write.wait(timeout=2)
            write_finished.set()

        write_task = asyncio.create_task(
            downloader._call_database_cancellation_safe(blocking_write)
        )
        await asyncio.to_thread(write_started.wait, 2)
        write_task.cancel()
        await asyncio.sleep(0)
        self.assertFalse(write_task.done())
        release_write.set()
        with self.assertRaises(asyncio.CancelledError):
            await asyncio.wait_for(write_task, timeout=2)
        self.assertTrue(write_finished.is_set())

    async def test_disk_reserve_includes_next_download(self) -> None:
        reserve = downloader.MIN_FREE_DISK_GB * 1024**3
        self.assertFalse(
            downloader.enough_space_for_file(
                reserve + 99,
                100,
                queued_local_bytes=50,
            )
        )
        self.assertTrue(
            downloader.enough_space_for_file(
                reserve + 100,
                100,
                queued_local_bytes=50,
            )
        )

    async def test_global_low_disk_waits_then_resumes_download(self) -> None:
        reserve = int(downloader.MIN_FREE_DISK_GB * 1024**3)
        message = FakeMessage(601, content=b"media")
        stats = downloader.RunStats()
        queue: asyncio.Queue[object] = asyncio.Queue()

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                side_effect=[reserve, reserve + len(message.content)],
            ) as free_space_mock,
            mock.patch.object(
                downloader, "DISK_SPACE_RECHECK_SECONDS", 0.01
            ),
            mock.patch("builtins.print"),
        ):
            await downloader.media_producer(
                AsyncMessages([message]),
                self.context,
                self.make_args(),
                queue,
                stats,
                asyncio.Event(),
            )

        record = media_database.get_media_record(
            self.context.channel_key,
            message.id,
            "photo",
        )
        assert record is not None
        self.assertEqual(message.download_calls, 1)
        self.assertEqual(record["status"], "downloaded")
        self.assertEqual(stats.disk_wait_events, 1)
        self.assertGreaterEqual(stats.disk_wait_seconds, 0)
        self.assertIsInstance(queue.get_nowait(), downloader.UploadItem)
        self.assertEqual(free_space_mock.call_count, 2)
        for call in free_space_mock.call_args_list:
            self.assertEqual(call.args, (downloader.TEMP_DOWNLOAD_PATH,))

    async def test_unique_constraint_prevents_duplicate_rows(self) -> None:
        self.assertTrue(self.register(2))
        self.assertFalse(self.register(2))
        with sqlite3.connect(self.database_path) as connection:
            count = connection.execute(
                """
                SELECT COUNT(*) FROM media_files
                WHERE channel_key = ?
                  AND telegram_message_id = 2
                  AND media_type = 'photo'
                """,
                (self.context.channel_key,),
            ).fetchone()[0]
        self.assertEqual(count, 1)

    async def test_completed_media_is_skipped_without_download(self) -> None:
        self.register(3)
        media_database.mark_media_completed(
            self.context.channel_key,
            3,
            "photo",
            5,
            "etag",
        )
        message = FakeMessage(3)
        stats = downloader.RunStats()
        queue: asyncio.Queue[object] = asyncio.Queue()

        await downloader.media_producer(
            AsyncMessages([message]),
            self.context,
            self.make_args(),
            queue,
            stats,
            asyncio.Event(),
        )

        self.assertEqual(stats.completed_skipped, 1)
        self.assertEqual(message.download_calls, 0)
        self.assertTrue(queue.empty())

    async def test_completed_media_makes_no_backblaze_existence_request(
        self,
    ) -> None:
        self.register(30)
        media_database.mark_media_completed(
            self.context.channel_key,
            30,
            "photo",
            5,
            "etag",
        )
        queue: asyncio.Queue[object] = asyncio.Queue()
        with mock.patch.object(
            cloud_storage,
            "object_exists",
            new=mock.AsyncMock(),
        ) as existence_mock:
            await downloader.media_producer(
                AsyncMessages([FakeMessage(30)]),
                self.context,
                self.make_args(),
                queue,
                downloader.RunStats(),
                asyncio.Event(),
            )
        existence_mock.assert_not_awaited()

    async def test_verification_completed_media_avoids_b2_head(self) -> None:
        self.register(301)
        media_database.mark_media_completed(
            self.context.channel_key,
            301,
            "photo",
            5,
            "existing",
        )
        metadata = mock.AsyncMock()

        with mock.patch.object(
            downloader, "get_object_metadata", metadata
        ):
            await downloader.media_producer(
                AsyncMessages([FakeMessage(301)]),
                self.context,
                self.make_args(verify_existing_cloud=True),
                asyncio.Queue(),
                downloader.RunStats(),
                asyncio.Event(),
            )

        metadata.assert_not_awaited()

    async def test_missing_verification_media_checks_b2_and_registers_match(
        self,
    ) -> None:
        message = FakeMessage(302)
        queue: asyncio.Queue[object] = asyncio.Queue()
        metadata = mock.AsyncMock(
            return_value={"cloud_size": 5, "etag": "cloud-etag"}
        )

        with (
            mock.patch.object(downloader, "get_object_metadata", metadata),
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                side_effect=AssertionError("A verified cloud object needs no download"),
            ),
        ):
            await downloader.media_producer(
                AsyncMessages([message]),
                self.context,
                self.make_args(verify_existing_cloud=True),
                queue,
                downloader.RunStats(),
                asyncio.Event(),
            )

        metadata.assert_awaited_once()
        self.assertEqual(message.download_calls, 0)
        self.assertTrue(queue.empty())
        record = media_database.get_media_record(
            self.context.channel_key, 302, "photo"
        )
        self.assertEqual(record["status"], "completed")
        self.assertEqual(record["uploaded_size"], 5)

    async def test_missing_b2_verification_object_is_downloaded(self) -> None:
        message = FakeMessage(303)
        queue: asyncio.Queue[object] = asyncio.Queue()

        with (
            mock.patch.object(
                downloader,
                "get_object_metadata",
                new=mock.AsyncMock(return_value=None),
            ) as metadata,
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
        ):
            await downloader.media_producer(
                AsyncMessages([message]),
                self.context,
                self.make_args(verify_existing_cloud=True),
                queue,
                downloader.RunStats(),
                asyncio.Event(),
            )

        metadata.assert_awaited_once()
        self.assertEqual(message.download_calls, 1)
        item = queue.get_nowait()
        self.assertIsInstance(item, downloader.UploadItem)
        queue.task_done()
        record = media_database.get_media_record(
            self.context.channel_key, 303, "photo"
        )
        self.assertEqual(record["status"], "downloaded")

    async def test_unknown_telegram_size_does_not_trust_b2_size_alone(
        self,
    ) -> None:
        message = FakeMessage(304)
        message.file.size = None
        queue: asyncio.Queue[object] = asyncio.Queue()

        with (
            mock.patch.object(
                downloader,
                "get_object_metadata",
                new=mock.AsyncMock(
                    return_value={"cloud_size": 5, "etag": "unknown-size"}
                ),
            ),
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
        ):
            await downloader.media_producer(
                AsyncMessages([message]),
                self.context,
                self.make_args(verify_existing_cloud=True),
                queue,
                downloader.RunStats(),
                asyncio.Event(),
            )

        self.assertEqual(message.download_calls, 1)
        self.assertIsInstance(queue.get_nowait(), downloader.UploadItem)
        queue.task_done()

    async def test_failed_media_can_be_retried(self) -> None:
        self.register(4)
        media_database.mark_media_failed(
            self.context.channel_key,
            4,
            "photo",
            "temporary failure",
        )
        reset_count = media_database.reset_incomplete_media_for_channel(
            self.context.channel_key,
            retry_failed=True,
        )
        record = media_database.get_media_record(
            self.context.channel_key,
            4,
            "photo",
        )
        self.assertEqual(reset_count, 1)
        assert record is not None
        self.assertEqual(record["status"], "queued")
        self.assertIsNone(record["last_error"])

    async def test_stale_status_recovery(self) -> None:
        for message_id in (5, 6, 7, 8):
            self.register(message_id)
        media_database.mark_media_downloading(
            self.context.channel_key, 5, "photo"
        )
        media_database.mark_media_downloaded(
            self.context.channel_key,
            6,
            "photo",
            str(self.root / "message_6.jpg"),
        )
        media_database.mark_media_uploading(
            self.context.channel_key, 7, "photo"
        )
        media_database.mark_media_failed(
            self.context.channel_key, 8, "photo", "failure"
        )

        reset_count = media_database.reset_incomplete_media_for_channel(
            self.context.channel_key
        )
        self.assertEqual(reset_count, 3)
        for message_id in (5, 6, 7):
            record = media_database.get_media_record(
                self.context.channel_key,
                message_id,
                "photo",
            )
            assert record is not None
            self.assertEqual(record["status"], "queued")
        failed = media_database.get_media_record(
            self.context.channel_key,
            8,
            "photo",
        )
        assert failed is not None
        self.assertEqual(failed["status"], "failed")

    async def test_producer_and_consumer_overlap(self) -> None:
        first_upload_started = asyncio.Event()
        release_first_upload = asyncio.Event()
        second_upload_started = asyncio.Event()
        second_downloaded = asyncio.Event()
        messages = [
            FakeMessage(9),
            FakeMessage(
                10,
                media_type="video",
                download_event=second_downloaded,
                download_gate=first_upload_started,
            ),
        ]
        stats = downloader.RunStats()

        async def fake_upload(
            *, local_path: Path, cloud_key: str
        ) -> dict[str, object]:
            if "message_9" in cloud_key:
                first_upload_started.set()
                await release_first_upload.wait()
            else:
                second_upload_started.set()
            return {
                "cloud_size": local_path.stat().st_size,
                "etag": f"etag-{cloud_key}",
            }

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=fake_upload,
            ) as upload_mock,
        ):
            pipeline_task = asyncio.create_task(
                downloader.run_media_pipeline(
                    AsyncMessages(messages),
                    self.context,
                    self.make_args(queue_size=1),
                    stats,
                )
            )
            await asyncio.wait_for(first_upload_started.wait(), timeout=2)
            await asyncio.wait_for(second_downloaded.wait(), timeout=2)
            self.assertFalse(pipeline_task.done())
            self.assertFalse(second_upload_started.is_set())
            release_first_upload.set()
            await asyncio.wait_for(pipeline_task, timeout=2)
            self.assertTrue(second_upload_started.is_set())

        self.assertEqual(stats.files_downloaded, 2)
        self.assertEqual(stats.files_uploaded, 2)
        self.assertEqual(stats.photos_queued, 1)
        self.assertEqual(stats.videos_queued, 1)
        self.assertEqual(upload_mock.await_count, 2)

    async def test_only_one_telegram_download_runs_at_a_time(self) -> None:
        active_downloads = 0
        maximum_downloads = 0

        class CountingMessage(FakeMessage):
            async def download_media(self, *, file: str) -> str:
                nonlocal active_downloads, maximum_downloads
                active_downloads += 1
                maximum_downloads = max(maximum_downloads, active_downloads)
                try:
                    await asyncio.sleep(0.01)
                    return await super().download_media(file=file)
                finally:
                    active_downloads -= 1

        messages = [CountingMessage(42), CountingMessage(43)]

        async def fake_upload(
            *, local_path: Path, cloud_key: str
        ) -> dict[str, object]:
            return {
                "cloud_size": local_path.stat().st_size,
                "etag": cloud_key,
            }

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=fake_upload,
            ),
        ):
            await downloader.run_media_pipeline(
                AsyncMessages(messages),
                self.context,
                self.make_args(queue_size=3),
                downloader.RunStats(),
            )

        self.assertEqual(maximum_downloads, 1)

    async def test_local_file_deleted_only_after_verified_upload(self) -> None:
        item, local_path = self.make_upload_item(11)
        queue: asyncio.Queue[object] = asyncio.Queue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        stats = downloader.RunStats()

        async def verified_upload(**kwargs: object) -> dict[str, object]:
            self.assertTrue(local_path.exists())
            return {"cloud_size": 5, "etag": "verified"}

        with (
            mock.patch.object(
                downloader,
                "DELETE_LOCAL_AFTER_UPLOAD",
                True,
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=verified_upload,
            ),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(keep_local=False),
                stats,
            )

        self.assertFalse(local_path.exists())
        self.assertEqual(stats.temporary_files_deleted, 1)
        record = media_database.get_media_record(
            self.context.channel_key, 11, "photo"
        )
        assert record is not None
        self.assertEqual(record["status"], "completed")

    async def test_matching_existing_cloud_object_is_not_overwritten(
        self,
    ) -> None:
        local_path = self.root / "existing.jpg"
        local_path.write_bytes(b"media")
        with (
            mock.patch.object(
                cloud_storage,
                "get_object_metadata_sync",
                return_value={"cloud_size": 5, "etag": "existing"},
            ),
            mock.patch.object(
                cloud_storage.S3_CLIENT, "upload_file"
            ) as upload_mock,
        ):
            result = cloud_storage.upload_file_sync(
                local_path, "telegram-media/Test/existing.jpg"
            )

        upload_mock.assert_not_called()
        self.assertTrue(result["existing_object"])
        self.assertEqual(result["cloud_size"], 5)

    async def test_mismatched_existing_cloud_object_is_not_overwritten(
        self,
    ) -> None:
        local_path = self.root / "collision.jpg"
        local_path.write_bytes(b"media")
        with (
            mock.patch.object(
                cloud_storage,
                "get_object_metadata_sync",
                return_value={"cloud_size": 99, "etag": "different"},
            ),
            mock.patch.object(
                cloud_storage.S3_CLIENT, "upload_file"
            ) as upload_mock,
        ):
            with self.assertRaisesRegex(RuntimeError, "Refusing to overwrite"):
                cloud_storage.upload_file_sync(
                    local_path, "telegram-media/Test/collision.jpg"
                )

        upload_mock.assert_not_called()

    async def test_failed_upload_keeps_local_file(self) -> None:
        item, local_path = self.make_upload_item(12)
        queue: asyncio.Queue[object] = asyncio.Queue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        stats = downloader.RunStats()

        with (
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=RuntimeError("mock upload failure"),
            ),
            mock.patch("builtins.print"),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(keep_local=False),
                stats,
            )

        self.assertTrue(local_path.exists())
        self.assertEqual(stats.failed_uploads, 1)
        record = media_database.get_media_record(
            self.context.channel_key, 12, "photo"
        )
        assert record is not None
        self.assertEqual(record["status"], "failed")

    async def test_telegram_disconnect_retries_with_capped_backoff_and_resumes(
        self,
    ) -> None:
        message = FakeMessage(120)
        local_path = self.root / "message_120.jpg"
        calls = 0
        observed_delays: list[float] = []

        async def flaky_download(*, file: str) -> str:
            nonlocal calls
            calls += 1
            destination = Path(file)
            destination.write_bytes(b"partial")
            if calls <= 5:
                raise ConnectionError("temporary Telegram disconnect")
            destination.write_bytes(b"media")
            return str(destination)

        async def observe_wait(
            delay_seconds: float,
            **_kwargs: object,
        ) -> bool:
            observed_delays.append(delay_seconds)
            self.assertTrue(local_path.exists())
            return True

        message.download_media = mock.AsyncMock(side_effect=flaky_download)
        with (
            mock.patch.object(
                downloader.random, "uniform", return_value=0.0
            ),
            mock.patch.object(
                downloader,
                "_wait_for_network_retry",
                side_effect=observe_wait,
            ),
            mock.patch("builtins.print"),
        ):
            saved_path = await downloader._download_media(
                message,
                local_path,
                asyncio.Event(),
            )

        self.assertEqual(saved_path, local_path)
        self.assertEqual(calls, 6)
        self.assertEqual(observed_delays, [5.0, 15.0, 30.0, 60.0, 60.0])
        self.assertEqual(local_path.read_bytes(), b"media")

    async def test_shutdown_during_telegram_outage_preserves_partial_file(
        self,
    ) -> None:
        message = FakeMessage(121)
        local_path = self.root / "message_121.jpg"
        failure_seen = asyncio.Event()
        stop_event = asyncio.Event()

        async def offline_download(*, file: str) -> str:
            Path(file).write_bytes(b"partial")
            failure_seen.set()
            raise OSError("network is unreachable")

        message.download_media = mock.AsyncMock(side_effect=offline_download)
        with (
            mock.patch.object(
                downloader, "NETWORK_RETRY_DELAYS_SECONDS", (60.0,)
            ),
            mock.patch.object(
                downloader.random, "uniform", return_value=0.0
            ),
            mock.patch("builtins.print"),
        ):
            download_task = asyncio.create_task(
                downloader._download_media(
                    message,
                    local_path,
                    stop_event,
                )
            )
            await asyncio.wait_for(failure_seen.wait(), timeout=1)
            stop_event.set()
            saved_path = await asyncio.wait_for(download_task, timeout=1)

        self.assertIsNone(saved_path)
        self.assertTrue(local_path.exists())
        self.assertEqual(local_path.read_bytes(), b"partial")

    async def test_b2_transient_failure_retains_file_then_verifies_completion(
        self,
    ) -> None:
        item, local_path = self.make_upload_item(122)
        queue: asyncio.Queue[object] = asyncio.Queue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        observed_statuses: list[str] = []

        async def observe_wait(
            _delay_seconds: float,
            **_kwargs: object,
        ) -> bool:
            record = media_database.get_media_record(
                self.context.channel_key, 122, "photo"
            )
            assert record is not None
            observed_statuses.append(str(record["status"]))
            self.assertTrue(local_path.exists())
            return True

        upload_mock = mock.AsyncMock(
            side_effect=[
                EndpointConnectionError(endpoint_url="https://b2.invalid"),
                EndpointConnectionError(endpoint_url="https://b2.invalid"),
                {
                    "cloud_size": 5,
                    "etag": "verified-after-reconnect",
                    "existing_object": True,
                },
            ]
        )
        stats = downloader.RunStats()
        with (
            mock.patch.object(downloader, "upload_file", upload_mock),
            mock.patch.object(
                downloader.random, "uniform", return_value=0.0
            ),
            mock.patch.object(
                downloader,
                "_wait_for_network_retry",
                side_effect=observe_wait,
            ),
            mock.patch("builtins.print"),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(keep_local=True),
                stats,
            )

        record = media_database.get_media_record(
            self.context.channel_key, 122, "photo"
        )
        assert record is not None
        self.assertEqual(observed_statuses, ["uploading", "uploading"])
        self.assertEqual(record["status"], "completed")
        self.assertEqual(upload_mock.await_count, 3)
        self.assertEqual(stats.failed_uploads, 0)
        self.assertEqual(stats.files_uploaded, 1)
        self.assertTrue(local_path.exists())

    async def test_permanent_b2_credential_error_is_not_retried(self) -> None:
        item, local_path = self.make_upload_item(123)
        queue: asyncio.Queue[object] = asyncio.Queue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        credential_error = ClientError(
            {
                "Error": {
                    "Code": "InvalidAccessKeyId",
                    "Message": "invalid credentials",
                },
                "ResponseMetadata": {"HTTPStatusCode": 403},
            },
            "PutObject",
        )
        upload_mock = mock.AsyncMock(side_effect=credential_error)
        wait_mock = mock.AsyncMock(return_value=True)

        with (
            mock.patch.object(downloader, "upload_file", upload_mock),
            mock.patch.object(
                downloader, "_wait_for_network_retry", wait_mock
            ),
            mock.patch("builtins.print"),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(keep_local=False),
                downloader.RunStats(),
            )

        record = media_database.get_media_record(
            self.context.channel_key, 123, "photo"
        )
        assert record is not None
        self.assertEqual(upload_mock.await_count, 1)
        wait_mock.assert_not_awaited()
        self.assertEqual(record["status"], "failed")
        self.assertTrue(local_path.exists())

    async def test_telegram_access_error_is_not_network_transient(self) -> None:
        self.assertFalse(
            downloader.is_transient_network_error(ChannelPrivateError(None))
        )

    async def test_network_wait_does_not_consume_active_processing_budget(
        self,
    ) -> None:
        timer = downloader.ActiveProcessingTimer(
            6 * 60 * 60,
            started_at=100.0,
        )
        with mock.patch.object(
            downloader.time, "monotonic", return_value=7300.0
        ):
            self.assertEqual(timer.remaining(), 4 * 60 * 60)
            timer.pause()
        with mock.patch.object(
            downloader.time, "monotonic", return_value=10000.0
        ):
            self.assertEqual(timer.remaining(), 4 * 60 * 60)
            timer.resume()
            self.assertEqual(timer.remaining(), 4 * 60 * 60)

    async def test_upload_verification_failure_is_not_completed(self) -> None:
        item, local_path = self.make_upload_item(31)
        queue: asyncio.Queue[object] = asyncio.Queue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        stats = downloader.RunStats()

        with (
            mock.patch.object(
                downloader,
                "upload_file",
                new=mock.AsyncMock(
                    return_value={"cloud_size": 4, "etag": "bad"}
                ),
            ),
            mock.patch("builtins.print"),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(keep_local=False),
                stats,
            )

        record = media_database.get_media_record(
            self.context.channel_key, 31, "photo"
        )
        assert record is not None
        self.assertEqual(record["status"], "failed")
        self.assertTrue(local_path.exists())
        self.assertEqual(stats.files_uploaded, 0)

    async def test_task_done_called_once_per_queue_value(self) -> None:
        item, _ = self.make_upload_item(32)
        queue = TrackingQueue()
        await queue.put(item)
        await queue.put(downloader.QUEUE_SENTINEL)
        with mock.patch.object(
            downloader,
            "upload_file",
            new=mock.AsyncMock(
                return_value={"cloud_size": 5, "etag": "ok"}
            ),
        ):
            await downloader.uploader_consumer(
                queue,
                self.make_args(),
                downloader.RunStats(),
            )
        await asyncio.wait_for(queue.join(), timeout=1)
        self.assertEqual(queue.task_done_calls, 2)

    async def test_sentinel_stops_consumer(self) -> None:
        queue = TrackingQueue()
        await queue.put(downloader.QUEUE_SENTINEL)
        consumer_task = asyncio.create_task(
            downloader.uploader_consumer(
                queue,
                self.make_args(),
                downloader.RunStats(),
            )
        )
        await asyncio.wait_for(consumer_task, timeout=1)
        self.assertTrue(consumer_task.done())
        self.assertEqual(queue.task_done_calls, 1)

    async def test_downloaded_local_file_reused_after_restart(self) -> None:
        self.register(33)
        local_path = self.root / "message_33.jpg"
        local_path.write_bytes(b"media")
        media_database.mark_media_downloaded(
            self.context.channel_key,
            33,
            "photo",
            str(local_path),
            5,
            ".jpg",
        )
        media_database.reset_incomplete_media_for_channel(
            self.context.channel_key
        )
        message = FakeMessage(33)
        stats = downloader.RunStats()

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                side_effect=AssertionError(
                    "Disk check should not precede local-file reuse"
                ),
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                new=mock.AsyncMock(
                    return_value={"cloud_size": 5, "etag": "reused"}
                ),
            ),
        ):
            await downloader.run_media_pipeline(
                AsyncMessages([message]),
                self.context,
                self.make_args(),
                stats,
            )

        self.assertEqual(message.download_calls, 0)
        self.assertEqual(stats.files_downloaded, 0)
        self.assertEqual(stats.files_uploaded, 1)
        record = media_database.get_media_record(
            self.context.channel_key, 33, "photo"
        )
        assert record is not None
        self.assertEqual(record["status"], "completed")

    async def test_sequential_fallback_waits_for_each_upload(self) -> None:
        event_log: list[str] = []
        messages = [
            FakeMessage(34, event_log=event_log),
            FakeMessage(35, event_log=event_log),
        ]

        async def fake_upload(
            *, local_path: Path, cloud_key: str
        ) -> dict[str, object]:
            message_id = 34 if "message_34" in cloud_key else 35
            event_log.append(f"upload-{message_id}")
            return {
                "cloud_size": local_path.stat().st_size,
                "etag": "sequential",
            }

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=fake_upload,
            ),
        ):
            await downloader.run_media_pipeline(
                AsyncMessages(messages),
                self.context,
                self.make_args(no_pipeline=True),
                downloader.RunStats(),
            )

        self.assertLess(
            event_log.index("upload-34"),
            event_log.index("download-35"),
        )

    async def test_cancellation_finishes_without_queue_deadlock(self) -> None:
        upload_started = asyncio.Event()
        release_upload = asyncio.Event()
        messages = [FakeMessage(36), FakeMessage(37), FakeMessage(38)]

        async def delayed_upload(
            *, local_path: Path, cloud_key: str
        ) -> dict[str, object]:
            if "message_36" in cloud_key:
                upload_started.set()
                await release_upload.wait()
            return {
                "cloud_size": local_path.stat().st_size,
                "etag": "cancel-safe",
            }

        with (
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
            mock.patch.object(
                downloader,
                "upload_file",
                side_effect=delayed_upload,
            ),
        ):
            pipeline_task = asyncio.create_task(
                downloader.run_media_pipeline(
                    AsyncMessages(messages),
                    self.context,
                    self.make_args(queue_size=1),
                    downloader.RunStats(),
                )
            )
            await asyncio.wait_for(upload_started.wait(), timeout=2)
            pipeline_task.cancel()
            release_upload.set()
            with self.assertRaises(downloader.ProcessingInterrupted):
                await asyncio.wait_for(pipeline_task, timeout=2)

    async def test_consumer_crash_does_not_deadlock_pipeline(self) -> None:
        async def crashing_consumer(*args: object) -> None:
            raise RuntimeError("mock consumer crash")

        with (
            mock.patch.object(
                downloader,
                "uploader_consumer",
                side_effect=crashing_consumer,
            ),
            mock.patch.object(
                downloader,
                "get_free_disk_bytes",
                return_value=int(
                    (downloader.MIN_FREE_DISK_GB + 1) * 1024**3
                ),
            ),
        ):
            with self.assertRaisesRegex(
                RuntimeError,
                "Upload consumer stopped unexpectedly",
            ):
                await asyncio.wait_for(
                    downloader.run_media_pipeline(
                        AsyncMessages([FakeMessage(39)]),
                        self.context,
                        self.make_args(queue_size=1),
                        downloader.RunStats(),
                    ),
                    timeout=2,
                )

    async def test_aggregate_media_statistics(self) -> None:
        self.register(40)
        self.register(41)
        media_database.mark_media_completed(
            self.context.channel_key,
            40,
            "photo",
            5,
            "etag",
        )
        media_database.mark_media_failed(
            self.context.channel_key,
            41,
            "photo",
            "failure",
        )
        counts = media_database.get_all_media_counts()
        self.assertEqual(counts["completed"], 1)
        self.assertEqual(counts["failed"], 1)
        self.assertEqual(counts["all"], 2)

    async def test_channel_link_pending_processing_completed(self) -> None:
        link = "https://t.me/test_channel"
        self.assertTrue(link_database.add_discovered_link(link))
        self.assertEqual(link_database.get_link_status(link), "pending")
        link_database.mark_link_processing(link, "Test Channel")
        self.assertEqual(link_database.get_link_status(link), "processing")
        self.assertNotIn(link, link_database.get_pending_links())
        link_database.mark_link_completed(link, "Test Channel")
        self.assertEqual(link_database.get_link_status(link), "completed")

    async def test_message_link_extraction_runs_during_scan(self) -> None:
        message = FakeMessage(13)
        stats = downloader.RunStats()
        queue: asyncio.Queue[object] = asyncio.Queue()
        with (
            mock.patch.object(
                downloader,
                "extract_telegram_links_from_message",
                create=True,
            ) as extraction_mock,
            mock.patch("builtins.print"),
        ):
            await downloader.media_producer(
                AsyncMessages([message]),
                self.context,
                self.make_args(dry_run=True),
                queue,
                stats,
                asyncio.Event(),
            )
        extraction_mock.assert_called_once_with(message)

    async def test_text_caption_entity_and_button_link_discovery(self) -> None:
        text_url_type = type("MessageEntityTextUrl", (), {})
        url_type = type("MessageEntityUrl", (), {})
        text = (
            "Caption https://t.me/Caption_Channel/88 and "
            "https://example.com/unrelated plus t.me/Visible_Channel"
        )
        visible_start = text.index("t.me/Visible_Channel")
        text_url = text_url_type()
        text_url.url = "https://telegram.me/TextUrl_Channel/77"
        url_entity = url_type()
        url_entity.offset = visible_start
        url_entity.length = len("t.me/Visible_Channel")
        button = SimpleNamespace(url="https://t.me/+InviteCode_123")
        message = SimpleNamespace(
            message=text,
            entities=[text_url, url_entity],
            buttons=[[button]],
            reply_markup=None,
        )

        links = downloader.extract_telegram_links_from_message(message)

        self.assertEqual(
            set(links),
            {
                "https://t.me/caption_channel",
                "https://t.me/visible_channel",
                "https://t.me/texturl_channel",
                "https://t.me/+InviteCode_123",
            },
        )
        self.assertNotIn("https://example.com/unrelated", links)

    async def test_monotonic_deadline_stops_before_requesting_messages(
        self,
    ) -> None:
        state = downloader.HistoryScanState()
        messages = downloader._messages_with_job_progress(
            AsyncMessages([FakeMessage(401)]),
            state,
            job_id=None,
            worker_name=None,
            deadline=time.monotonic() - 1,
            write_checkpoints=False,
        )

        examined = [message async for message in messages]

        self.assertEqual(downloader.MAX_CHANNEL_RUNTIME_SECONDS, 21600)
        self.assertEqual(examined, [])
        self.assertTrue(state.timed_out)
        self.assertFalse(state.reached_end)

    async def test_simulated_six_hour_session_marks_timeout_incomplete(
        self,
    ) -> None:
        import channel_jobs

        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        imported = channel_jobs.import_channel_link(
            "https://t.me/six_hour_timeout", "new"
        )
        job = channel_jobs.claim_next_job("worker-1", "account1")
        assert job is not None
        timeout_channel_key = "channel:701"
        timeout_local_path = self.root / "message_701.jpg"
        media_database.register_media(
            channel_key=timeout_channel_key,
            channel_title="Six Hour Timeout",
            channel_link=str(job["normalized_link"]),
            message_id=701,
            media_type="photo",
            telegram_file_size=5,
            local_filename=timeout_local_path.name,
            local_path=str(timeout_local_path),
            file_extension=".jpg",
            cloud_key="telegram-media/six-hour/message_701.jpg",
        )
        media_database.mark_media_completed(
            timeout_channel_key,
            701,
            "photo",
            5,
            "completed-before-timeout",
        )
        channel_jobs.update_job_resume_offset(
            int(imported.job_id),
            "worker-1",
            500,
        )
        args = argparse.Namespace(
            max_channel_hours=6.0,
            upload_grace_minutes=0.0,
        )
        simulated_result = downloader.ChannelRunResult(
            telegram_link=str(job["normalized_link"]),
            succeeded=False,
            error="session deadline",
            queue_job_id=int(imported.job_id),
            timed_out=True,
            history_scan_complete=False,
        )

        with (
            mock.patch.object(
                downloader,
                "process_channel",
                new=mock.AsyncMock(return_value=simulated_result),
            ),
            mock.patch.object(
                downloader,
                "export_all_lists",
                return_value={},
            ),
        ):
            await downloader.process_claimed_channel_job(
                args, job, "worker-1"
            )

        timed_out = channel_jobs.get_job(int(imported.job_id))
        self.assertEqual(downloader.MAX_CHANNEL_RUNTIME_SECONDS, 21600)
        self.assertEqual(timed_out["status"], "timeout_incomplete")
        self.assertEqual(timed_out["timeout_count"], 1)
        self.assertEqual(timed_out["history_scan_complete"], 0)
        self.assertEqual(timed_out["resume_offset_message_id"], 500)
        self.assertIsNone(timed_out["assigned_worker"])
        resumed = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            timeout_cooldown_seconds=0.0,
        )
        self.assertIsNotNone(resumed)
        assert resumed is not None
        self.assertEqual(int(resumed["id"]), int(imported.job_id))
        self.assertEqual(resumed["resume_offset_message_id"], 500)
        completed_media = media_database.get_media_record(
            timeout_channel_key,
            701,
            "photo",
        )
        self.assertIsNotNone(completed_media)
        assert completed_media is not None
        self.assertEqual(completed_media["status"], "completed")

    async def test_timeout_checkpoint_uses_exclusive_older_history_offset(
        self,
    ) -> None:
        import channel_jobs

        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        imported = channel_jobs.import_channel_link(
            "https://t.me/offset_channel", "new"
        )
        claimed = channel_jobs.claim_next_job("worker-1", "account1")
        assert claimed is not None
        state = downloader.HistoryScanState()
        wrapped = downloader._messages_with_job_progress(
            AsyncMessages([FakeMessage(100), FakeMessage(90)]),
            state,
            job_id=int(imported.job_id),
            worker_name="worker-1",
            deadline=None,
            write_checkpoints=True,
        )

        processed_ids = [message.id async for message in wrapped]
        saved = channel_jobs.get_job(int(imported.job_id))[
            "resume_offset_message_id"
        ]
        available_history = [100, 90, 80, 70]
        resumed_ids = [message_id for message_id in available_history if message_id < saved]

        self.assertEqual(processed_ids, [100, 90])
        self.assertEqual(saved, 90)
        self.assertEqual(resumed_ids, [80, 70])
        self.assertTrue(state.reached_end)

    async def test_dry_run_does_not_change_job_or_media_rows(self) -> None:
        import channel_jobs

        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        channel_jobs.import_channel_link(
            "https://t.me/existing_dry_job", "new"
        )
        self.register(501)
        message = FakeMessage(502)
        message.message = "Found https://t.me/new_dry_discovery"

        def dump_database() -> list[str]:
            with sqlite3.connect(self.database_path) as connection:
                return list(connection.iterdump())

        before = dump_database()
        await downloader.media_producer(
            AsyncMessages([message]),
            self.context,
            self.make_args(dry_run=True),
            asyncio.Queue(),
            downloader.RunStats(),
            asyncio.Event(),
        )
        after = dump_database()

        self.assertEqual(after, before)
        with link_database.connect_database() as connection:
            self.assertIsNone(
                connection.execute(
                    "SELECT id FROM channel_jobs WHERE normalized_link = ?",
                    ("https://t.me/new_dry_discovery",),
                ).fetchone()
            )

    async def test_account1_direct_dry_run_does_not_mutate_or_transfer(
        self,
    ) -> None:
        import channel_jobs

        target_link = "https://t.me/account1_dry_run"
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        imported = channel_jobs.import_channel_link(target_link, "new")
        assert imported.job_id is not None

        def dump_database() -> list[str]:
            with sqlite3.connect(self.database_path) as connection:
                return list(connection.iterdump())

        before = dump_database()
        message = FakeMessage(602)
        message.message = "Found https://t.me/unwritten_discovery"
        entity = type("Channel", (), {})()
        entity.id = 9002
        entity.title = "Offline Account 1 Channel"
        entity.username = "account1_dry_run"
        entity.broadcast = True
        entity.megagroup = False
        profile = SimpleNamespace(
            name="account1",
            phone_number=None,
            api_id=1,
            api_hash="offline-account1-hash",
            session_path=self.root / "sessions" / "account1",
            temporary_directory=self.root / "temp" / "account1",
        )

        class OfflineTelegramClient:
            def __init__(self) -> None:
                self.iterated_limit: int | None = None

            async def connect(self) -> None:
                return None

            async def is_user_authorized(self) -> bool:
                return True

            async def get_entity(self, link: str) -> object:
                self.opened_link = link
                return entity

            def iter_messages(
                self,
                selected_entity: object,
                *,
                limit: int | None,
                offset_id: int,
            ) -> AsyncMessages:
                self.selected_entity = selected_entity
                self.iterated_limit = limit
                self.offset_id = offset_id
                return AsyncMessages([message])

            async def disconnect(self) -> None:
                return None

        client = OfflineTelegramClient()
        client_constructor = mock.Mock(return_value=client)
        profile_loader = mock.Mock(return_value=profile)
        upload_text_mock = mock.AsyncMock()
        upload_file_mock = mock.AsyncMock()
        download_mock = mock.AsyncMock()
        args = downloader.build_argument_parser().parse_args(
            [
                target_link,
                "--account",
                "account1",
                "--limit",
                "20",
                "--dry-run",
            ]
        )

        with (
            mock.patch.object(
                downloader, "get_account_profile", profile_loader
            ),
            mock.patch.object(
                downloader, "TelegramClient", client_constructor
            ),
            mock.patch.object(
                downloader, "upload_text", upload_text_mock
            ),
            mock.patch.object(
                downloader, "upload_file", upload_file_mock
            ),
            mock.patch.object(
                downloader, "_download_media", download_mock
            ),
            mock.patch("builtins.print"),
        ):
            completed, failures = await downloader.process_link_queue(args)

        after = dump_database()
        job = channel_jobs.get_job(int(imported.job_id))
        assert job is not None
        self.assertEqual(completed, 1)
        self.assertEqual(failures, [])
        self.assertEqual(before, after)
        self.assertEqual(job["status"], "pending_new")
        self.assertIsNone(job["assigned_worker"])
        self.assertEqual(message.download_calls, 0)
        self.assertEqual(client.opened_link, target_link)
        self.assertEqual(client.iterated_limit, 20)
        profile_loader.assert_called_once_with("account1")
        client_constructor.assert_called_once_with(
            str(profile.session_path), profile.api_id, profile.api_hash
        )
        upload_text_mock.assert_not_awaited()
        upload_file_mock.assert_not_awaited()
        download_mock.assert_not_awaited()


if __name__ == "__main__":
    unittest.main()
