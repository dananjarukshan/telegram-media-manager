from __future__ import annotations

import argparse
import asyncio
import io
import os
import sqlite3
import tempfile
import threading
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock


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
                return_value=20 * 1024**3,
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
                return_value=20 * 1024**3,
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
                return_value=20 * 1024**3,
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
                return_value=20 * 1024**3,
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
                return_value=20 * 1024**3,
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

    async def test_message_link_extraction_is_not_called(self) -> None:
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
        extraction_mock.assert_not_called()


if __name__ == "__main__":
    unittest.main()

