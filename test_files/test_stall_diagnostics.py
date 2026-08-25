from __future__ import annotations

import argparse
import asyncio
import io
import os
import tempfile
import time
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_stall_diagnostics.py
    import _bootstrap


for env_name, env_value in {
    "TELEGRAM_API_ID": "1",
    "TELEGRAM_API_HASH": "test-api-hash",
    "TELEGRAM_PHONE": "+10000000000",
    "B2_KEY_ID": "test-key-id",
    "B2_APPLICATION_KEY": "test-application-key",
    "B2_BUCKET_NAME": "test-bucket",
    "B2_ENDPOINT_URL": "https://example.invalid",
    "B2_REGION": "test-region",
}.items():
    os.environ.setdefault(env_name, env_value)


import channel_jobs
import link_database
import media_database
import telegram_cloud_downloader as downloader


MIN_EXPECTED_MEASURED_SECONDS = 0.0149


class DelayedMessages:
    def __init__(self) -> None:
        self.sent = False

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.sent:
            raise StopAsyncIteration
        self.sent = True
        await asyncio.sleep(0.02)
        return SimpleNamespace(id=77)


class FakeFloodWait(Exception):
    def __init__(self, seconds: float) -> None:
        self.seconds = seconds
        super().__init__(f"wait {seconds}")


class StallDiagnosticTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.database_path = self.root / "diagnostics.db"
        self.database_patch = mock.patch.object(
            link_database,
            "LINK_DATABASE_PATH",
            self.database_path,
        )
        self.database_patch.start()
        link_database.initialize_database()
        media_database.initialize_media_database()
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        downloader._DISCOVERY_CLASSIFICATION_CACHE.clear()
        downloader._DISCOVERY_RESOLUTION_ATTEMPTED.clear()
        self.context = downloader.ChannelContext(
            channel_key="channel:101",
            channel_title="Source",
            channel_link="https://t.me/source_diagnostics",
            safe_channel_name="Source",
            photos_folder=self.root / "photos",
            videos_folder=self.root / "videos",
        )

    def tearDown(self) -> None:
        downloader._DISCOVERY_CLASSIFICATION_CACHE.clear()
        downloader._DISCOVERY_RESOLUTION_ATTEMPTED.clear()
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def test_worker_state_changes_and_persists_safe_diagnostics(self) -> None:
        clock = [0.0]
        tracker = downloader.WorkerOperationTracker(
            "worker-1",
            clock=lambda: clock[0],
        )
        tracker.set_state("producer", "iterating_messages")
        clock[0] = 1.0
        tracker.mark_progress("message", message_id=42)
        tracker.set_state("producer", "downloading_media")

        channel_jobs.register_worker("worker-1", "account1", 123)
        updated = channel_jobs.update_worker_diagnostics(
            "worker-1",
            **tracker.snapshot(),
        )
        worker = channel_jobs.get_worker_statuses()[0]

        self.assertTrue(updated)
        self.assertEqual(worker["operation_state"], "downloading_media")
        self.assertEqual(worker["current_message_id"], 42)
        self.assertIsNotNone(worker["last_telegram_activity_at"])
        self.assertIsNotNone(worker["last_message_examined_at"])

    def test_stall_warning_appears_after_threshold(self) -> None:
        clock = [0.0]
        tracker = downloader.WorkerOperationTracker(
            "worker-2",
            clock=lambda: clock[0],
        )
        tracker.stats = downloader.RunStats()
        tracker.stats.messages_examined = 292
        tracker.stats.files_uploaded = 286
        tracker.set_state("producer", "resolving_discovered_link")
        clock[0] = 120.0

        lines = tracker.stall_warning_lines()

        self.assertIsNotNone(lines)
        assert lines is not None
        self.assertIn("worker-2 has made no progress for 120 seconds", lines[0])
        self.assertIn("State: resolving_discovered_link", lines)
        self.assertIn("Messages examined: 292", lines)
        self.assertIn("Uploads completed: 286", lines)

    def test_stall_warning_is_rate_limited(self) -> None:
        clock = [0.0]
        tracker = downloader.WorkerOperationTracker(
            "worker-1",
            clock=lambda: clock[0],
        )
        clock[0] = 120.0
        self.assertIsNotNone(tracker.stall_warning_lines())
        clock[0] = 239.0
        self.assertIsNone(tracker.stall_warning_lines())
        clock[0] = 240.0
        self.assertIsNotNone(tracker.stall_warning_lines())

    async def test_telegram_message_wait_time_is_measured(self) -> None:
        stats = downloader.RunStats()
        tracker = downloader.WorkerOperationTracker("worker-1", stats=stats)
        token = downloader.OPERATION_TRACKER.set(tracker)
        try:
            wrapped = downloader._messages_with_job_progress(
                DelayedMessages(),
                downloader.HistoryScanState(),
                job_id=None,
                worker_name=None,
                deadline=None,
                write_checkpoints=False,
            )
            message_ids = [message.id async for message in wrapped]
        finally:
            downloader.OPERATION_TRACKER.reset(token)

        self.assertEqual(message_ids, [77])
        self.assertGreaterEqual(
            stats.telegram_message_retrieval_seconds,
            MIN_EXPECTED_MEASURED_SECONDS,
        )
        self.assertIsNotNone(tracker.last_telegram_activity_at)

    async def test_flood_wait_is_reported_separately(self) -> None:
        calls = 0
        stats = downloader.RunStats()
        tracker = downloader.WorkerOperationTracker("worker-1", stats=stats)
        runtime = downloader.NetworkRuntimeContext(
            None,
            downloader.ActiveProcessingTimer(60.0),
            stats=stats,
            tracker=tracker,
        )
        operation_token = downloader.OPERATION_TRACKER.set(tracker)
        runtime_token = downloader.NETWORK_RUNTIME.set(runtime)

        async def operation() -> str:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise FakeFloodWait(0.02)
            return "ok"

        try:
            with mock.patch.object(downloader, "FloodWaitError", FakeFloodWait):
                result = await downloader._retry_transient_network_call(
                    operation,
                    "mocked Telegram request",
                    deadline=None,
                    service="Telegram",
                )
        finally:
            downloader.NETWORK_RUNTIME.reset(runtime_token)
            downloader.OPERATION_TRACKER.reset(operation_token)

        self.assertEqual(result, "ok")
        self.assertEqual(calls, 2)
        self.assertGreaterEqual(
            stats.telegram_flood_wait_seconds,
            MIN_EXPECTED_MEASURED_SECONDS,
        )
        self.assertEqual(stats.telegram_network_wait_seconds, 0.0)

    async def test_discovery_retry_window_does_not_cut_short_flood_wait(self) -> None:
        calls = 0
        stats = downloader.RunStats()
        tracker = downloader.WorkerOperationTracker("worker-1", stats=stats)
        runtime = downloader.NetworkRuntimeContext(
            None,
            downloader.ActiveProcessingTimer(60.0),
            stats=stats,
            tracker=tracker,
        )
        operation_token = downloader.OPERATION_TRACKER.set(tracker)
        runtime_token = downloader.NETWORK_RUNTIME.set(runtime)

        async def operation() -> str:
            nonlocal calls
            calls += 1
            raise FakeFloodWait(0.02)

        started = time.monotonic()
        try:
            with mock.patch.object(downloader, "FloodWaitError", FakeFloodWait):
                with self.assertRaises(asyncio.TimeoutError):
                    await downloader._retry_transient_network_call(
                        operation,
                        "mocked discovery request",
                        deadline=None,
                        service="Telegram",
                        retry_timeout_seconds=0.005,
                    )
        finally:
            downloader.NETWORK_RUNTIME.reset(runtime_token)
            downloader.OPERATION_TRACKER.reset(operation_token)

        self.assertGreaterEqual(
            time.monotonic() - started,
            MIN_EXPECTED_MEASURED_SECONDS,
        )
        self.assertGreaterEqual(
            stats.telegram_flood_wait_seconds,
            MIN_EXPECTED_MEASURED_SECONDS,
        )
        self.assertEqual(calls, 1)

    async def test_discovered_link_resolution_time_is_measured(self) -> None:
        args = argparse.Namespace(
            dry_run=False,
            channel_deadline=None,
            _telegram_client=object(),
            _discovered_link_buffer=[("https://t.me/timed_candidate", 5)],
        )
        stats = downloader.RunStats()
        result = downloader.ChannelValidationResult(
            is_broadcast_channel=True,
            classification="broadcast_channel",
            entity_type="channel",
            entity_id=999,
            title="Timed",
            normalized_link="https://t.me/timed_candidate",
            reason=None,
        )

        async def resolve(*_args, **_kwargs):
            await asyncio.sleep(0.02)
            return result

        with mock.patch.object(
            downloader,
            "_resolve_discovery_candidate",
            side_effect=resolve,
        ):
            await downloader._flush_discovered_links(args, self.context, stats)

        self.assertGreaterEqual(
            stats.discovery_resolution_seconds,
            MIN_EXPECTED_MEASURED_SECONDS,
        )
        self.assertEqual(stats.remote_resolution_attempted, 1)
        self.assertEqual(stats.broadcast_channels_accepted, 1)

    async def test_unresolved_discovery_is_bounded_and_preserved(self) -> None:
        class StalledClient:
            def __init__(self) -> None:
                self.calls = 0

            async def get_entity(self, _link: str):
                self.calls += 1
                await asyncio.Event().wait()

        client = StalledClient()
        args = argparse.Namespace(
            dry_run=False,
            channel_deadline=None,
            _telegram_client=client,
            _discovered_link_buffer=[("https://t.me/stalled_candidate", 8)],
        )
        stats = downloader.RunStats()

        started = time.monotonic()
        with mock.patch.object(
            downloader,
            "DISCOVERY_RESOLVE_TIMEOUT_SECONDS",
            0.02,
        ):
            await downloader._flush_discovered_links(args, self.context, stats)
            args._discovered_link_buffer.append(
                ("https://t.me/stalled_candidate", 8)
            )
            await downloader._flush_discovered_links(args, self.context, stats)

        elapsed = time.monotonic() - started
        with link_database.connect_database() as connection:
            backlog_count = int(
                connection.execute(
                    "SELECT COUNT(*) FROM discovery_resolution_backlog"
                ).fetchone()[0]
            )

        self.assertLess(elapsed, 0.5)
        self.assertEqual(client.calls, 1)
        self.assertEqual(stats.transient_resolution_failures, 1)
        self.assertEqual(backlog_count, 1)

    async def test_b2_upload_time_is_measured(self) -> None:
        local_path = self.root / "upload.bin"
        local_path.write_bytes(b"data")
        item = downloader.UploadItem(
            channel_key="channel:101",
            channel_title="Source",
            channel_link="https://t.me/source_diagnostics",
            message_id=9,
            media_type="photo",
            local_path=local_path,
            cloud_key="telegram-media/source/upload.bin",
            expected_telegram_size=4,
            local_size=4,
            file_extension=".bin",
        )
        stats = downloader.RunStats()

        async def upload(**_kwargs):
            await asyncio.sleep(0.02)
            return {"cloud_size": 4, "etag": "offline"}

        with mock.patch.object(downloader, "upload_file", side_effect=upload):
            result = await downloader._upload_file_with_transient_retry(
                item,
                deadline=None,
                stats=stats,
            )

        self.assertEqual(result["cloud_size"], 4)
        self.assertGreaterEqual(
            stats.upload_seconds,
            MIN_EXPECTED_MEASURED_SECONDS,
        )

    async def test_uploader_idle_time_is_measured(self) -> None:
        get_started = asyncio.Event()

        class ObservedQueue(asyncio.Queue[object]):
            async def get(self) -> object:
                get_started.set()
                return await super().get()

        queue: asyncio.Queue[object] = ObservedQueue()
        stats = downloader.RunStats()
        args = SimpleNamespace(upload_grace_deadline=None)
        consumer = asyncio.create_task(
            downloader.uploader_consumer(queue, args, stats)
        )
        await asyncio.wait_for(get_started.wait(), timeout=1)
        await asyncio.sleep(0.02)
        await queue.put(downloader.QUEUE_SENTINEL)
        await consumer

        self.assertGreater(stats.uploader_idle_seconds, 0.0)

    def test_performance_summary_contains_all_diagnostic_categories(self) -> None:
        output = io.StringIO()
        with mock.patch("sys.stdout", output):
            downloader._print_summary(
                downloader.RunStats(),
                10.0,
                "pending",
                {"completed": 0, "pending": 1, "failed": 0},
                None,
            )

        text = output.getvalue()
        for label in (
            "Telegram message retrieval",
            "Telegram media downloading",
            "Telegram reconnect/network waits",
            "Telegram FloodWait",
            "Discovered-link resolution",
            "Waiting for upload queue",
            "Backblaze uploading",
            "Backblaze retries/network waits",
            "Uploader idle",
            "Disk-space wait",
            "Other processing",
        ):
            self.assertIn(label, text)


if __name__ == "__main__":
    unittest.main()
