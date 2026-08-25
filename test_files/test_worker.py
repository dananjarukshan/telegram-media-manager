from __future__ import annotations

import argparse
import asyncio
import io
import os
import sqlite3
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_worker.py
    import _bootstrap


for env_name, env_value in {
    "TELEGRAM_API_ID": "1",
    "TELEGRAM_API_HASH": "test-api-hash",
    "TELEGRAM_PHONE": "+10000000000",
    "ACCOUNT1_PHONE": "+10000000001",
    "ACCOUNT2_PHONE": "+10000000002",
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
import worker
import worker_control


class AutonomousWorkerTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.database_path = self.root / "queue.db"
        self.database_patch = mock.patch.object(
            link_database, "LINK_DATABASE_PATH", self.database_path
        )
        self.database_patch.start()
        self.export_patch = mock.patch.object(
            worker, "export_all_lists", return_value={}
        )
        self.export_patch.start()
        link_database.initialize_database()
        media_database.initialize_media_database()
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)

    def tearDown(self) -> None:
        self.export_patch.stop()
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def make_args(self, **changes: object) -> argparse.Namespace:
        values: dict[str, object] = {
            "worker_id": "worker-1",
            "account": "account1",
            "max_channel_hours": 6.0,
            "upload_grace_minutes": 30.0,
            "timeout_cooldown_minutes": 0.0,
            "retry_failed_jobs": False,
            "idle_min_seconds": 0.01,
            "idle_max_seconds": 0.02,
            "exit_when_idle": False,
            "max_jobs": None,
            "batch": None,
        }
        values.update(changes)
        return argparse.Namespace(**values)

    def add_job(self, suffix: str) -> int:
        result = channel_jobs.import_channel_link(
            f"https://t.me/worker_{suffix}", "new"
        )
        assert result.job_id is not None
        return result.job_id

    async def test_two_workers_claim_different_jobs(self) -> None:
        first_id = self.add_job("claim_one")
        second_id = self.add_job("claim_two")

        first, second = await asyncio.gather(
            asyncio.to_thread(
                channel_jobs.claim_next_job, "worker-1", "account1"
            ),
            asyncio.to_thread(
                channel_jobs.claim_next_job, "worker-2", "account2"
            ),
        )

        self.assertIsNotNone(first)
        self.assertIsNotNone(second)
        self.assertEqual(
            {int(first["id"]), int(second["id"])},
            {first_id, second_id},
        )

    async def test_canonical_worker_ids_require_matching_accounts(self) -> None:
        parser = worker.build_argument_parser()
        with mock.patch("sys.stderr", new=io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args(
                    ["--worker-id", "worker-1", "--account", "account2"]
                )
            with self.assertRaises(SystemExit):
                args = parser.parse_args(
                    ["--worker-id", "worker-2", "--account", "account1"]
                )
                worker.validate_arguments(parser, args)

        args = parser.parse_args(
            ["--worker-id", "worker-1", "--account", "account1"]
        )
        worker.validate_arguments(parser, args)

    async def test_worker_processes_one_at_a_time_and_loops_to_next(self) -> None:
        self.add_job("serial_one")
        self.add_job("serial_two")
        stop_event = asyncio.Event()
        active = 0
        maximum_active = 0
        processed: list[int] = []

        async def fake_process(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            nonlocal active, maximum_active
            del args
            active += 1
            maximum_active = max(maximum_active, active)
            processed.append(int(job["id"]))
            await asyncio.sleep(0.01)
            channel_jobs.finish_job(
                int(job["id"]), worker_id, "failed", error_message="mock"
            )
            active -= 1
            if len(processed) == 2:
                stop_event.set()

        await asyncio.wait_for(
            worker.run_worker_loop(
                self.make_args(),
                stop_event,
                process_job=fake_process,
                heartbeat_interval_seconds=0.01,
            ),
            timeout=2,
        )

        self.assertEqual(len(processed), 2)
        self.assertEqual(maximum_active, 1)

    async def test_one_job_failure_does_not_stop_the_single_worker(self) -> None:
        self.add_job("isolated_failure_one")
        self.add_job("isolated_failure_two")
        processed_jobs: list[int] = []

        async def isolated_process(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            del args
            processed_jobs.append(int(job["id"]))
            if len(processed_jobs) == 1:
                raise RuntimeError("offline worker-1 failure")
            channel_jobs.finish_job(
                int(job["id"]),
                worker_id,
                "failed",
                error_message="offline second-job completion",
            )

        await asyncio.wait_for(
            worker.run_worker_loop(
                self.make_args(max_jobs=2),
                asyncio.Event(),
                process_job=isolated_process,
                heartbeat_interval_seconds=0.01,
            ),
            timeout=2,
        )

        self.assertEqual(len(processed_jobs), 2)
        statuses = {
            row["worker_id"]: row["state"]
            for row in channel_jobs.get_worker_statuses()
        }
        self.assertEqual(statuses["worker-1"], "stopped")

    async def test_max_jobs_one_exits_after_one_claim(self) -> None:
        first_id = self.add_job("one_job_canary")
        second_id = self.add_job("one_job_left_pending")
        processed: list[int] = []

        async def fake_process(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            del args
            processed.append(int(job["id"]))
            channel_jobs.finish_job(
                int(job["id"]), worker_id, "failed", error_message="mock"
            )

        await asyncio.wait_for(
            worker.run_worker_loop(
                self.make_args(max_jobs=1),
                asyncio.Event(),
                process_job=fake_process,
                heartbeat_interval_seconds=0.01,
            ),
            timeout=2,
        )

        self.assertEqual(processed, [first_id])
        self.assertEqual(
            channel_jobs.get_job(second_id)["status"], "pending_new"
        )

    async def test_worker_batch_scope_ignores_nonbatch_job(self) -> None:
        outside_id = self.add_job("outside_selected_batch")
        batch_id = self.add_job("inside_selected_batch")
        channel_jobs.ensure_batch("selected_batch")
        channel_jobs.associate_job_with_batch(
            "selected_batch", batch_id, 1
        )
        processed: list[int] = []

        async def fake_process(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            del args
            processed.append(int(job["id"]))
            channel_jobs.finish_job(
                int(job["id"]), worker_id, "failed", error_message="offline"
            )

        await asyncio.wait_for(
            worker.run_worker_loop(
                self.make_args(batch="selected_batch", max_jobs=1),
                asyncio.Event(),
                process_job=fake_process,
                heartbeat_interval_seconds=0.01,
            ),
            timeout=2,
        )

        self.assertEqual(processed, [batch_id])
        self.assertEqual(
            channel_jobs.get_job(outside_id)["status"], "pending_new"
        )

    async def test_temporary_empty_batch_queue_does_not_exit_worker(self) -> None:
        job_id = self.add_job("temporarily_owned_by_slower_worker")
        channel_jobs.ensure_batch("temporary_empty_batch")
        channel_jobs.associate_job_with_batch(
            "temporary_empty_batch", job_id, 1
        )
        channel_jobs.register_worker(
            "worker-2", "account2", 202, "temporary_empty_batch"
        )
        slower_claim = channel_jobs.claim_next_job(
            "worker-2",
            "account2",
            batch_name="temporary_empty_batch",
        )
        assert slower_claim is not None
        processed: list[int] = []

        async def fake_process(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            del args
            processed.append(int(job["id"]))
            channel_jobs.finish_job(
                int(job["id"]), worker_id, "failed", error_message="mock"
            )

        task = asyncio.create_task(
            worker.run_worker_loop(
                self.make_args(
                    batch="temporary_empty_batch", max_jobs=1
                ),
                asyncio.Event(),
                process_job=fake_process,
                heartbeat_interval_seconds=0.01,
            )
        )
        await asyncio.sleep(0.06)
        self.assertFalse(task.done())

        channel_jobs.finish_job(
            job_id,
            "worker-2",
            "timeout_incomplete",
            error_message="slower worker yielded a resumable job",
        )
        channel_jobs.stop_worker("worker-2")
        await asyncio.wait_for(task, timeout=2)

        self.assertEqual(processed, [job_id])

    async def test_batch_worker_exits_only_after_terminal_state_and_exports(
        self,
    ) -> None:
        job_id = self.add_job("terminal_batch_worker")
        channel_jobs.ensure_batch("worker_terminal_batch")
        channel_jobs.associate_job_with_batch(
            "worker_terminal_batch", job_id, 1
        )

        async def fake_strict_completion(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            del args, worker_id
            with link_database.connect_database() as connection:
                connection.execute(
                    """
                    UPDATE channel_jobs
                    SET status = 'fully_completed', assigned_worker = NULL,
                        assigned_account = NULL,
                        target_classification = 'broadcast_channel',
                        updated_at = ?
                    WHERE id = ?
                    """,
                    (link_database.utc_now_text(), int(job["id"])),
                )
                connection.commit()

        with (
            mock.patch.object(
                worker, "export_batch_lists", return_value={}
            ) as export_mock,
            mock.patch("builtins.print"),
        ):
            await asyncio.wait_for(
                worker.run_worker_loop(
                    self.make_args(batch="worker_terminal_batch"),
                    asyncio.Event(),
                    process_job=fake_strict_completion,
                    heartbeat_interval_seconds=0.01,
                ),
                timeout=2,
            )

        lifecycle = channel_jobs.get_batch_lifecycle(
            "worker_terminal_batch"
        )
        self.assertEqual(lifecycle["state"], "complete")
        self.assertEqual(lifecycle["recorded_run_state"], "complete")
        export_mock.assert_called_once_with("worker_terminal_batch")

    async def test_session_path_lock_prevents_duplicate_use(self) -> None:
        session = self.root / "sessions" / "account1"
        first = worker.SessionProfileLock(session, "worker-1")
        second = worker.SessionProfileLock(session, "worker-copy")
        first.acquire()
        try:
            with self.assertRaises(worker.SessionInUseError):
                second.acquire()
        finally:
            first.release()

    async def test_local_preflight_checks_profiles_locks_database_and_disk(
        self,
    ) -> None:
        account1 = SimpleNamespace(
            name="account1",
            session_path=self.root / "sessions" / "account1",
            temporary_directory=self.root / "temp" / "account1",
        )
        lock1 = mock.MagicMock()
        database = mock.MagicMock()
        database.__enter__.return_value = database
        free_bytes = int(worker_control.MIN_FREE_DISK_GB * 1024**3) + 1

        with (
            mock.patch.object(
                worker_control,
                "get_account_profile",
                return_value=account1,
            ) as profile_mock,
            mock.patch.object(
                worker_control,
                "SessionProfileLock",
                return_value=lock1,
            ) as lock_mock,
            mock.patch.object(
                worker_control,
                "connect_database",
                return_value=database,
            ) as database_mock,
            mock.patch.object(
                worker_control.shutil,
                "disk_usage",
                return_value=SimpleNamespace(free=free_bytes),
            ) as disk_mock,
            mock.patch("builtins.print"),
        ):
            worker_control.run_local_preflight()

        self.assertEqual(
            [call.args[0] for call in profile_mock.call_args_list],
            ["account1"],
        )
        self.assertEqual(lock_mock.call_count, 1)
        database_mock.assert_called_once_with()
        database.execute.assert_called_once_with("SELECT 1")
        disk_mock.assert_called_once_with(worker_control.TEMP_DOWNLOAD_PATH)

    async def test_inaccessible_account_is_terminal_without_fallback(self) -> None:
        job_id = self.add_job("private_release")
        first = channel_jobs.claim_next_job("worker-1", "account1")
        assert first is not None
        access = channel_jobs.record_account_inaccessible(
            job_id, "worker-1", "account1", "not accessible"
        )

        self.assertTrue(access.released)
        self.assertTrue(access.terminal)
        self.assertEqual(access.status, "inaccessible")
        self.assertIsNone(
            channel_jobs.claim_next_job("worker-1", "account1")
        )

    async def test_single_inaccessible_marks_job_inaccessible(self) -> None:
        job_id = self.add_job("private_single")
        first = channel_jobs.claim_next_job("worker-1", "account1")
        assert first is not None
        result = channel_jobs.record_account_inaccessible(
            job_id, "worker-1", "account1", "account one denied"
        )

        self.assertTrue(result.terminal)
        job = channel_jobs.get_job(job_id)
        assert job is not None
        self.assertEqual(job["status"], "inaccessible")
        self.assertIsNone(job["assigned_worker"])

    async def test_timeout_remains_same_job_and_prefers_same_account(self) -> None:
        resumable_id = self.add_job("timeout_resume")
        first = channel_jobs.claim_next_job("worker-1", "account1")
        assert first is not None
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs SET resume_offset_message_id = 500
                WHERE id = ?
                """,
                (resumable_id,),
            )
            connection.commit()
        channel_jobs.finish_job(
            resumable_id, "worker-1", "timeout_incomplete"
        )
        later_id = self.add_job("later_pending")
        channel_jobs.register_worker("worker-1", "account1", 1)
        channel_jobs.register_worker("worker-2", "account2", 2)

        other_account_job = channel_jobs.claim_next_job(
            "worker-2", "account2"
        )
        assert other_account_job is not None
        self.assertEqual(int(other_account_job["id"]), later_id)

        resumed = channel_jobs.claim_next_job("worker-1", "account1")

        assert resumed is not None
        self.assertEqual(int(resumed["id"]), resumable_id)
        self.assertEqual(resumed["resume_offset_message_id"], 500)

    async def test_worker_heartbeat_updates(self) -> None:
        channel_jobs.register_worker("worker-1", "account1", 1)
        old = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE queue_workers SET heartbeat_at = ? WHERE worker_id = ?",
                (old, "worker-1"),
            )
            connection.commit()
        stop_event = asyncio.Event()
        task = asyncio.create_task(
            worker._worker_heartbeat_loop("worker-1", stop_event, 0.01)
        )
        await asyncio.sleep(0.04)
        stop_event.set()
        await task

        status = channel_jobs.get_worker_statuses()[0]
        self.assertNotEqual(status["heartbeat_at"], old)

    async def test_waiting_for_network_heartbeat_and_workers_are_independent(
        self,
    ) -> None:
        channel_jobs.register_worker("worker-1", "account1", 101)
        channel_jobs.register_worker("worker-2", "account2", 202)
        channel_jobs.set_worker_waiting_for_network(
            "worker-1", "Telegram"
        )
        old = (datetime.now(timezone.utc) - timedelta(hours=1)).isoformat()
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE queue_workers SET heartbeat_at = ? "
                "WHERE worker_id = ?",
                (old, "worker-1"),
            )
            connection.commit()

        stop_event = asyncio.Event()
        heartbeat_task = asyncio.create_task(
            worker._worker_heartbeat_loop(
                "worker-1", stop_event, 0.01
            )
        )
        await asyncio.sleep(0.04)
        stop_event.set()
        await heartbeat_task

        statuses = {
            row["worker_id"]: row
            for row in channel_jobs.get_worker_statuses()
        }
        self.assertEqual(
            statuses["worker-1"]["state"], "waiting_for_network"
        )
        self.assertEqual(
            statuses["worker-1"]["network_service"], "Telegram"
        )
        self.assertNotEqual(statuses["worker-1"]["heartbeat_at"], old)
        self.assertEqual(statuses["worker-2"]["state"], "running")
        self.assertGreaterEqual(statuses["worker-1"]["offline_seconds"], 0)

        cleared = channel_jobs.clear_worker_network_wait("worker-1")
        self.assertTrue(cleared)
        refreshed = {
            row["worker_id"]: row
            for row in channel_jobs.get_worker_statuses()
        }
        self.assertEqual(refreshed["worker-1"]["state"], "running")
        self.assertEqual(refreshed["worker-2"]["state"], "running")

    async def test_status_output_shows_offline_duration_without_links(
        self,
    ) -> None:
        channel_jobs.register_worker("worker-1", "account1", 101)
        channel_jobs.set_worker_waiting_for_network(
            "worker-1", "Backblaze"
        )
        output = io.StringIO()

        with mock.patch("sys.stdout", new=output):
            worker_control.print_status()

        rendered = output.getvalue()
        self.assertIn("state: waiting_for_network", rendered)
        self.assertIn("affected service: Backblaze", rendered)
        self.assertIn("offline duration:", rendered)
        self.assertNotIn("https://t.me/", rendered)

    async def test_two_worker_network_recovery_is_independent(self) -> None:
        channel_jobs.register_worker("worker-1", "account1", 101)
        channel_jobs.register_worker("worker-2", "account2", 202)
        first_failure = asyncio.Event()
        attempts = 0

        async def worker_one_operation() -> str:
            nonlocal attempts
            attempts += 1
            if attempts == 1:
                first_failure.set()
                raise ConnectionError("temporary Telegram disconnect")
            return "worker-1-recovered"

        async def run_with_runtime(
            worker_id: str,
            operation: object,
        ) -> object:
            timer = worker.downloader.ActiveProcessingTimer(60.0)
            runtime = worker.downloader.NetworkRuntimeContext(
                worker_id, timer
            )
            token = worker.downloader.NETWORK_RUNTIME.set(runtime)
            try:
                return await worker.downloader._retry_transient_network_call(
                    operation,
                    "offline test operation",
                    deadline=worker.downloader.ActiveDeadline(timer),
                    service="Telegram",
                )
            finally:
                worker.downloader.NETWORK_RUNTIME.reset(token)

        with (
            mock.patch.object(
                worker.downloader,
                "NETWORK_RETRY_DELAYS_SECONDS",
                (0.1,),
            ),
            mock.patch.object(
                worker.downloader.random, "uniform", return_value=0.0
            ),
            mock.patch("builtins.print"),
        ):
            worker_one_task = asyncio.create_task(
                run_with_runtime("worker-1", worker_one_operation)
            )
            await asyncio.wait_for(first_failure.wait(), timeout=1)
            await asyncio.sleep(0.02)

            statuses = {
                row["worker_id"]: row
                for row in channel_jobs.get_worker_statuses()
            }
            self.assertEqual(
                statuses["worker-1"]["state"], "waiting_for_network"
            )
            self.assertEqual(statuses["worker-2"]["state"], "running")

            async def worker_two_operation() -> str:
                return "worker-2-continued"

            worker_two_result = await run_with_runtime(
                "worker-2", worker_two_operation
            )
            worker_one_result = await asyncio.wait_for(
                worker_one_task, timeout=1
            )

        self.assertEqual(worker_two_result, "worker-2-continued")
        self.assertEqual(worker_one_result, "worker-1-recovered")
        final_states = {
            row["worker_id"]: row["state"]
            for row in channel_jobs.get_worker_statuses()
        }
        self.assertEqual(
            final_states,
            {"worker-1": "running", "worker-2": "running"},
        )

    async def test_stale_ownership_recovery(self) -> None:
        job_id = self.add_job("stale")
        channel_jobs.register_worker("worker-1", "account1", 1)
        claimed = channel_jobs.claim_next_job("worker-1", "account1")
        assert claimed is not None
        channel_jobs.set_worker_current_job("worker-1", job_id)
        old = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET heartbeat_at = ? WHERE id = ?",
                (old, job_id),
            )
            connection.execute(
                "UPDATE queue_workers SET heartbeat_at = ? WHERE worker_id = ?",
                (old, "worker-1"),
            )
            connection.commit()

        recovered = channel_jobs.recover_stale_ownership(120)

        self.assertEqual(recovered.recovered_job_ids, (job_id,))
        job = channel_jobs.get_job(job_id)
        assert job is not None
        self.assertEqual(job["status"], "timeout_incomplete")
        self.assertIsNone(job["assigned_worker"])
        self.assertEqual(channel_jobs.get_worker_statuses()[0]["state"], "stale")

    async def test_ctrl_c_style_shutdown_releases_current_job(self) -> None:
        job_id = self.add_job("shutdown")
        stop_event = asyncio.Event()
        started = asyncio.Event()

        async def blocked_process(*_args: object) -> None:
            started.set()
            await asyncio.Event().wait()

        task = asyncio.create_task(
            worker.run_worker_loop(
                self.make_args(),
                stop_event,
                process_job=blocked_process,
                heartbeat_interval_seconds=0.01,
            )
        )
        await asyncio.wait_for(started.wait(), timeout=1)
        stop_event.set()
        await asyncio.wait_for(task, timeout=2)

        job = channel_jobs.get_job(job_id)
        assert job is not None
        self.assertEqual(job["status"], "timeout_incomplete")
        self.assertIsNone(job["assigned_worker"])

    async def test_worker_specific_stop_file_sets_graceful_stop(self) -> None:
        stop_file = self.root / "worker-1.stop"
        stop_event = asyncio.Event()
        monitor = asyncio.create_task(
            worker._stop_file_monitor(stop_event, stop_file, 0.01)
        )
        stop_file.write_text("stop\n", encoding="utf-8")
        await asyncio.wait_for(monitor, timeout=1)
        self.assertTrue(stop_event.is_set())

    async def test_no_database_transaction_open_during_network_callback(self) -> None:
        job_id = self.add_job("transaction_boundary")
        stop_event = asyncio.Event()
        acquired_write_lock = False

        async def mock_network(
            args: argparse.Namespace,
            job: dict[str, object],
            worker_id: str,
        ) -> None:
            nonlocal acquired_write_lock
            del args
            with link_database.connect_database() as connection:
                connection.execute("BEGIN IMMEDIATE")
                connection.execute(
                    "UPDATE channel_jobs SET updated_at = updated_at WHERE id = ?",
                    (int(job["id"]),),
                )
                connection.commit()
                acquired_write_lock = True
            channel_jobs.finish_job(
                int(job["id"]), worker_id, "failed", error_message="mock"
            )
            stop_event.set()

        await asyncio.wait_for(
            worker.run_worker_loop(
                self.make_args(),
                stop_event,
                process_job=mock_network,
                heartbeat_interval_seconds=0.01,
            ),
            timeout=2,
        )

        self.assertTrue(acquired_write_lock)
        self.assertEqual(channel_jobs.get_job(job_id)["status"], "failed")

    async def test_claim_retries_sqlite_busy_with_bounded_backoff(self) -> None:
        job_id = self.add_job("busy_retry")
        original_connect = link_database.connect_database
        calls = 0

        def flaky_connect() -> sqlite3.Connection:
            nonlocal calls
            calls += 1
            if calls == 1:
                raise sqlite3.OperationalError("database is locked")
            return original_connect()

        with (
            mock.patch.object(
                link_database, "connect_database", side_effect=flaky_connect
            ),
            mock.patch.object(link_database.time, "sleep") as sleep_mock,
        ):
            claimed = channel_jobs.claim_next_job("worker-1", "account1")

        assert claimed is not None
        self.assertEqual(int(claimed["id"]), job_id)
        sleep_mock.assert_called_once()


if __name__ == "__main__":
    unittest.main()
