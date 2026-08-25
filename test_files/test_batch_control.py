from __future__ import annotations

import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_batch_control.py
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


class BatchLifecycleTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.database_path = self.root / "queue.db"
        self.database_patch = mock.patch.object(
            link_database, "LINK_DATABASE_PATH", self.database_path
        )
        self.database_patch.start()
        link_database.initialize_database()
        media_database.initialize_media_database()
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)

    def tearDown(self) -> None:
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def add_batch_job(
        self, batch_name: str, suffix: str, input_order: int
    ) -> int:
        result = channel_jobs.import_channel_link(
            f"https://t.me/batch_control_{suffix}", "new"
        )
        assert result.job_id is not None
        channel_jobs.ensure_batch(batch_name)
        channel_jobs.associate_job_with_batch(
            batch_name, int(result.job_id), input_order
        )
        return int(result.job_id)

    def set_status(self, job_id: int, status: str) -> None:
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = ?, target_classification = 'broadcast_channel',
                    updated_at = ?
                WHERE id = ?
                """,
                (status, link_database.utc_now_text(), job_id),
            )
            connection.commit()

    def test_batch_terminal_states_ignore_discovered_links_outside_batch(
        self,
    ) -> None:
        first = self.add_batch_job("terminal_batch", "terminal_one", 1)
        second = self.add_batch_job("terminal_batch", "terminal_two", 2)
        channel_jobs.enqueue_discovered_links_batch(
            [("https://t.me/outside_discovered_link", 10)],
            source_channel_link="https://t.me/source_channel",
        )

        running = channel_jobs.get_batch_lifecycle("terminal_batch")
        self.assertEqual(running["state"], "running")
        self.assertEqual(running["total"], 2)

        self.set_status(first, "fully_completed")
        self.set_status(second, "verified_completed")
        complete = channel_jobs.get_batch_lifecycle("terminal_batch")
        self.assertEqual(complete["state"], "complete")
        self.assertEqual(complete["complete_count"], 2)

        self.set_status(second, "inaccessible")
        exceptions = channel_jobs.get_batch_lifecycle("terminal_batch")
        self.assertEqual(exceptions["state"], "complete_with_exceptions")
        self.assertEqual(exceptions["inaccessible"], 1)
        self.assertEqual(exceptions["total"], 2)

    def test_resumable_and_retryable_work_prevents_false_completion(self) -> None:
        timeout_job = self.add_batch_job(
            "resumable_batch", "timeout_remaining", 1
        )
        failed_job = self.add_batch_job(
            "resumable_batch", "failed_remaining", 2
        )
        self.set_status(timeout_job, "timeout_incomplete")
        self.set_status(failed_job, "failed")

        lifecycle = channel_jobs.get_batch_lifecycle("resumable_batch")
        self.assertEqual(lifecycle["state"], "running")
        self.assertEqual(lifecycle["timeout_incomplete"], 1)

        self.set_status(timeout_job, "fully_completed")
        without_retry = channel_jobs.get_batch_lifecycle("resumable_batch")
        self.assertEqual(
            without_retry["state"], "complete_with_exceptions"
        )
        self.assertEqual(without_retry["permanent_failed"], 1)

        with_retry = channel_jobs.get_batch_lifecycle(
            "resumable_batch", retry_failed=True
        )
        self.assertEqual(with_retry["state"], "running")
        self.assertEqual(with_retry["retryable_remaining"], 1)

    def test_restart_preserves_shared_queue_and_original_elapsed_start(
        self,
    ) -> None:
        job_id = self.add_batch_job("restart_batch", "restart_job", 1)
        channel_jobs.begin_batch_run("restart_batch")
        first_started = channel_jobs.get_batch_lifecycle(
            "restart_batch"
        )["started_at"]
        channel_jobs.register_worker(
            "worker-1", "account1", 101, "restart_batch"
        )
        claimed = channel_jobs.claim_next_job(
            "worker-1", "account1", batch_name="restart_batch"
        )
        assert claimed is not None
        old = (datetime.now(timezone.utc) - timedelta(minutes=10)).isoformat()
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE queue_workers SET heartbeat_at = ? WHERE worker_id = ?",
                (old, "worker-1"),
            )
            connection.execute(
                "UPDATE channel_jobs SET heartbeat_at = ? WHERE id = ?",
                (old, job_id),
            )
            connection.commit()

        recovered = channel_jobs.recover_stale_ownership(120)
        channel_jobs.begin_batch_run("restart_batch")
        resumed = channel_jobs.claim_next_job(
            "worker-2",
            "account2",
            batch_name="restart_batch",
            timeout_cooldown_seconds=0,
        )

        self.assertEqual(recovered.recovered_job_ids, (job_id,))
        self.assertIsNotNone(resumed)
        self.assertEqual(int(resumed["id"]), job_id)
        self.assertEqual(
            channel_jobs.get_batch_lifecycle("restart_batch")["started_at"],
            first_started,
        )

    def test_worker_status_is_batch_scoped_and_reports_input_order(self) -> None:
        job_id = self.add_batch_job("status_batch", "status_job", 1)
        channel_jobs.register_worker(
            "worker-1", "account1", 111, "status_batch"
        )
        channel_jobs.register_worker(
            "worker-2", "account2", 222, "different_batch"
        )
        channel_jobs.set_worker_current_job("worker-1", job_id)

        workers = channel_jobs.get_batch_worker_statuses("status_batch")

        self.assertEqual(len(workers), 1)
        self.assertEqual(workers[0]["worker_id"], "worker-1")
        self.assertEqual(workers[0]["current_batch_input_order"], 1)


class PowerShellBatchScriptChecks(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        cls.project_root = Path(__file__).resolve().parents[1]
        cls.start_script = (
            cls.project_root / "start_batch.ps1"
        ).read_text(encoding="utf-8")
        cls.stop_script = (
            cls.project_root / "stop_batch.ps1"
        ).read_text(encoding="utf-8")
        cls.status_script = (
            cls.project_root / "batch_status.ps1"
        ).read_text(encoding="utf-8")

    def test_launcher_starts_exactly_one_canonical_worker(self) -> None:
        self.assertEqual(
            self.start_script.count("Start-BatchWorker -WorkerId"), 1
        )
        self.assertIn(
            'Start-BatchWorker -WorkerId "worker-1" -Account "account1"',
            self.start_script,
        )
        self.assertNotIn("worker-2", self.start_script)
        self.assertNotIn("account2", self.start_script)

    def test_duplicate_launcher_has_mutex_and_active_worker_guard(self) -> None:
        self.assertIn("[Threading.Mutex]::new", self.start_script)
        self.assertIn("already has active workers", self.start_script)
        self.assertIn("No additional workers were started", self.start_script)
        self.assertIn("Test-WorkerProcessExists", self.start_script)
        self.assertIn(
            'Test-Path -LiteralPath $databasePath -PathType Leaf',
            self.start_script,
        )
        self.assertIn("exists but contains no jobs", self.start_script)

    def test_pid_runtime_record_contains_only_worker1_pid(self) -> None:
        self.assertIn('"worker-1" = [int]$worker1.process_id', self.start_script)
        self.assertNotIn('"worker-2"', self.start_script)
        self.assertNotIn("phone_number", self.start_script)
        self.assertNotIn("api_hash", self.start_script)

    def test_graceful_stop_targets_recorded_batch_workers_only(self) -> None:
        self.assertNotIn("Stop-Process", self.stop_script)
        self.assertIn("$storedPids.'worker-1'", self.stop_script)
        self.assertNotIn("worker-2", self.stop_script)
        self.assertIn("$_.process_id -eq $expectedPid", self.stop_script)
        self.assertIn('$target.worker_id + ".stop"', self.stop_script)

    def test_status_script_uses_link_free_batch_status_command(self) -> None:
        self.assertIn("batch-status --batch $Batch", self.status_script)
        self.assertNotIn("normalized_link", self.status_script)


if __name__ == "__main__":
    unittest.main()
