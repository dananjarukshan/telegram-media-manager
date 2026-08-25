from __future__ import annotations

import os
import sqlite3
import tempfile
import threading
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_channel_jobs.py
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
import export_lists
import import_links
import link_database
import media_database


class ChannelJobTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.database_path = self.root / "telegram_links.db"
        self.database_patch = mock.patch.object(
            link_database,
            "LINK_DATABASE_PATH",
            self.database_path,
        )
        self.database_patch.start()
        link_database.initialize_database()
        media_database.initialize_media_database()

    def tearDown(self) -> None:
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def migrate(self) -> channel_jobs.MigrationResult:
        return channel_jobs.migrate_channel_jobs_database(
            backup_existing=False
        )

    def write_list(self, name: str, content: str) -> Path:
        path = self.root / name
        path.write_text(content, encoding="utf-8")
        return path

    def get_job(self, normalized_link: str) -> sqlite3.Row:
        with link_database.connect_database() as connection:
            row = connection.execute(
                "SELECT * FROM channel_jobs WHERE normalized_link = ?",
                (normalized_link,),
            ).fetchone()
        self.assertIsNotNone(row)
        assert row is not None
        return row

    def prepare_processing_job(
        self,
        link: str,
        source: str,
        *,
        worker: str = "worker-1",
        entity_id: int = 1001,
        title: str = "Test Channel",
    ) -> dict[str, object]:
        channel_jobs.import_channel_link(link, source)
        job = channel_jobs.claim_next_job(worker, "account1")
        self.assertIsNotNone(job)
        assert job is not None
        channel_jobs.bind_job_entity(
            int(job["id"]),
            "channel",
            entity_id,
            channel_title=title,
            cloud_folder_name=title,
        )
        return job

    def test_every_connection_uses_wal_busy_timeout_and_integrity_pragmas(
        self,
    ) -> None:
        with link_database.connect_database() as connection:
            self.assertEqual(connection.execute("PRAGMA journal_mode").fetchone()[0], "wal")
            self.assertEqual(connection.execute("PRAGMA busy_timeout").fetchone()[0], 30000)
            self.assertEqual(connection.execute("PRAGMA foreign_keys").fetchone()[0], 1)
            self.assertEqual(connection.execute("PRAGMA synchronous").fetchone()[0], 1)

    def test_import_new_links(self) -> None:
        input_path = self.write_list(
            "new_links.txt",
            "\n# comment\nhttps://t.me/New_Channel\nhttps://example.com/no\n",
        )
        statistics = import_links.import_links_file(input_path, "new")
        job = self.get_job("https://t.me/new_channel")

        self.assertEqual(statistics.inserted, 1)
        self.assertEqual(statistics.blank_lines, 1)
        self.assertEqual(statistics.comments, 1)
        self.assertEqual(statistics.rejected, 1)
        self.assertEqual(job["source_type"], "new_file")
        self.assertEqual(job["status"], "pending_new")
        self.assertEqual(job["priority"], 10)

    def test_import_scraped_links(self) -> None:
        input_path = self.write_list(
            "scraped_links.txt",
            "telegram.me/Scraped_Channel\n",
        )
        statistics = import_links.import_links_file(input_path, "scraped")
        job = self.get_job("https://t.me/scraped_channel")

        self.assertEqual(statistics.inserted, 1)
        self.assertEqual(job["source_type"], "scraped_file")
        self.assertEqual(job["status"], "pending_verification")
        self.assertEqual(job["priority"], 30)

    def test_duplicate_links_inside_and_across_files(self) -> None:
        first = self.write_list(
            "scraped.txt",
            "https://t.me/Duplicate_Channel\n"
            "https://t.me/duplicate_channel/42\n",
        )
        second = self.write_list(
            "new.txt",
            "t.me/DUPLICATE_CHANNEL\n",
        )
        first_statistics = import_links.import_links_file(first, "scraped")
        second_statistics = import_links.import_links_file(second, "new")
        job = self.get_job("https://t.me/duplicate_channel")

        self.assertEqual(first_statistics.duplicates_in_file, 1)
        self.assertEqual(second_statistics.updated, 1)
        self.assertEqual(job["source_type"], "new_file")
        self.assertEqual(job["status"], "pending_new")
        with link_database.connect_database() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM channel_jobs"
            ).fetchone()[0]
        self.assertEqual(count, 1)

    def test_post_and_invitation_link_normalization(self) -> None:
        self.assertEqual(
            link_database.normalize_telegram_link(
                "https://t.me/Public_Channel/123?single=true"
            ),
            "https://t.me/public_channel",
        )
        self.assertEqual(
            link_database.normalize_telegram_link("https://t.me/+AbC_123-x"),
            "https://t.me/+AbC_123-x",
        )
        self.assertEqual(
            link_database.normalize_telegram_link(
                "https://telegram.me/joinchat/AbC_123-x"
            ),
            "https://t.me/joinchat/AbC_123-x",
        )
        self.assertIsNone(
            link_database.normalize_telegram_link("https://example.com/channel")
        )
        self.assertIsNone(
            link_database.normalize_telegram_link("https://t.me/channel/not-a-post")
        )

    def test_manual_batch_preserves_unique_valid_input_order(self) -> None:
        input_path = self.write_list(
            "channels_to_scrape.txt",
            "# manual batch\n"
            "https://t.me/Batch_First\n"
            "https://example.com/not-telegram\n"
            "https://t.me/batch_second/22\n"
            "https://t.me/BATCH_FIRST/99\n"
            "\n"
            "https://t.me/+Invite_123\n",
        )

        statistics = import_links.import_links_file(
            input_path,
            "new",
            "main_200_batch",
        )
        jobs = channel_jobs.get_batch_jobs("main_200_batch")

        self.assertEqual(statistics.lines_read, 7)
        self.assertEqual(statistics.valid_telegram_links, 3)
        self.assertEqual(statistics.duplicates_in_file, 1)
        self.assertEqual(statistics.rejected, 1)
        self.assertEqual(statistics.inserted, 3)
        self.assertEqual(statistics.total_batch_jobs, 3)
        self.assertEqual(
            [job["normalized_link"] for job in jobs],
            [
                "https://t.me/batch_first",
                "https://t.me/batch_second",
                "https://t.me/+Invite_123",
            ],
        )
        self.assertEqual([job["input_order"] for job in jobs], [1, 2, 3])
        with link_database.connect_database() as connection:
            count = connection.execute(
                "SELECT COUNT(*) FROM channel_jobs"
            ).fetchone()[0]
        self.assertEqual(count, 3)

        repeated = import_links.import_links_file(
            input_path,
            "new",
            "main_200_batch",
        )
        self.assertEqual(repeated.inserted, 0)
        self.assertEqual(repeated.already_known_unfinished, 3)
        self.assertEqual(repeated.total_batch_jobs, 3)
        self.assertEqual(
            [job["input_order"] for job in channel_jobs.get_batch_jobs(
                "main_200_batch"
            )],
            [1, 2, 3],
        )

    def test_batch_workers_take_next_available_input_order(self) -> None:
        links = [
            f"https://t.me/ordered_batch_{number}"
            for number in range(1, 6)
        ]
        input_path = self.write_list(
            "ordered_batch.txt", "\n".join(links) + "\n"
        )
        import_links.import_links_file(
            input_path, "new", "ordered_worker_batch"
        )

        first = channel_jobs.claim_next_job(
            "worker-1", "account1", batch_name="ordered_worker_batch"
        )
        second = channel_jobs.claim_next_job(
            "worker-2", "account2", batch_name="ordered_worker_batch"
        )
        assert first is not None and second is not None
        self.assertEqual(first["batch_input_order"], 1)
        self.assertEqual(second["batch_input_order"], 2)

        channel_jobs.finish_job(
            int(first["id"]), "worker-1", "failed", error_message="offline"
        )
        third = channel_jobs.claim_next_job(
            "worker-1", "account1", batch_name="ordered_worker_batch"
        )
        assert third is not None
        self.assertEqual(third["batch_input_order"], 3)

        channel_jobs.finish_job(
            int(third["id"]), "worker-1", "failed", error_message="offline"
        )
        fourth = channel_jobs.claim_next_job(
            "worker-1", "account1", batch_name="ordered_worker_batch"
        )
        assert fourth is not None
        self.assertEqual(fourth["batch_input_order"], 4)

        channel_jobs.finish_job(
            int(fourth["id"]), "worker-1", "failed", error_message="offline"
        )
        fifth = channel_jobs.claim_next_job(
            "worker-1", "account1", batch_name="ordered_worker_batch"
        )
        assert fifth is not None
        self.assertEqual(fifth["batch_input_order"], 5)
        self.assertEqual(
            channel_jobs.get_job(int(second["id"]))["status"],
            "processing",
        )

    def test_simultaneous_batch_claims_get_lowest_two_distinct_orders(
        self,
    ) -> None:
        input_path = self.write_list(
            "simultaneous_batch.txt",
            "https://t.me/simultaneous_one\n"
            "https://t.me/simultaneous_two\n"
            "https://t.me/simultaneous_three\n",
        )
        import_links.import_links_file(
            input_path, "new", "simultaneous_batch"
        )
        barrier = threading.Barrier(2)

        def claim(worker_name: str, account_name: str) -> dict[str, object] | None:
            barrier.wait()
            return channel_jobs.claim_next_job(
                worker_name,
                account_name,
                batch_name="simultaneous_batch",
            )

        with ThreadPoolExecutor(max_workers=2) as executor:
            first_future = executor.submit(claim, "worker-1", "account1")
            second_future = executor.submit(claim, "worker-2", "account2")
            claims = [first_future.result(), second_future.result()]

        self.assertTrue(all(claimed is not None for claimed in claims))
        self.assertEqual(
            {int(claimed["batch_input_order"]) for claimed in claims},
            {1, 2},
        )
        self.assertEqual(
            len({int(claimed["id"]) for claimed in claims}),
            2,
        )

    def test_batch_defers_timeout_until_untouched_and_verification_jobs(
        self,
    ) -> None:
        input_path = self.write_list(
            "timeout_priority_batch.txt",
            "https://t.me/timeout_first_order\n"
            "https://t.me/untouched_second_order\n"
            "https://t.me/verification_third_order\n",
        )
        import_links.import_links_file(
            input_path, "new", "timeout_priority_batch"
        )
        batch_jobs = channel_jobs.get_batch_jobs("timeout_priority_batch")
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'timeout_incomplete' "
                "WHERE id = ?",
                (int(batch_jobs[0]["id"]),),
            )
            connection.execute(
                "UPDATE channel_jobs SET status = 'pending_verification' "
                "WHERE id = ?",
                (int(batch_jobs[2]["id"]),),
            )
            connection.commit()

        untouched = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            batch_name="timeout_priority_batch",
        )
        assert untouched is not None
        self.assertEqual(untouched["batch_input_order"], 2)
        self.assertEqual(untouched["claimed_from_status"], "pending_new")
        channel_jobs.finish_job(
            int(untouched["id"]),
            "worker-1",
            "failed",
            error_message="offline",
        )

        verification = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            batch_name="timeout_priority_batch",
        )
        assert verification is not None
        self.assertEqual(verification["batch_input_order"], 3)
        self.assertEqual(
            verification["claimed_from_status"], "pending_verification"
        )
        channel_jobs.finish_job(
            int(verification["id"]),
            "worker-1",
            "failed",
            error_message="offline",
        )

        resumed = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            timeout_cooldown_seconds=0,
            batch_name="timeout_priority_batch",
        )
        assert resumed is not None
        self.assertEqual(resumed["batch_input_order"], 1)
        self.assertEqual(resumed["claimed_from_status"], "timeout_incomplete")

    def test_batch_retryable_failure_follows_timeout_when_enabled(
        self,
    ) -> None:
        input_path = self.write_list(
            "retry_priority_batch.txt",
            "https://t.me/failed_first_order\n"
            "https://t.me/timeout_second_order\n",
        )
        import_links.import_links_file(
            input_path, "new", "retry_priority_batch"
        )
        batch_jobs = channel_jobs.get_batch_jobs("retry_priority_batch")
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'failed' WHERE id = ?",
                (int(batch_jobs[0]["id"]),),
            )
            connection.execute(
                "UPDATE channel_jobs SET status = 'timeout_incomplete' "
                "WHERE id = ?",
                (int(batch_jobs[1]["id"]),),
            )
            connection.commit()

        timeout_job = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            retry_failed=True,
            batch_name="retry_priority_batch",
        )
        assert timeout_job is not None
        self.assertEqual(timeout_job["batch_input_order"], 2)
        self.assertEqual(
            timeout_job["claimed_from_status"], "timeout_incomplete"
        )
        channel_jobs.finish_job(
            int(timeout_job["id"]),
            "worker-1",
            "failed",
            error_message="offline",
        )

        failed_job = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            retry_failed=True,
            batch_name="retry_priority_batch",
        )
        assert failed_job is not None
        self.assertEqual(failed_job["batch_input_order"], 1)
        self.assertEqual(failed_job["claimed_from_status"], "failed")

    def test_batch_claim_does_not_take_discovered_job_outside_batch(
        self,
    ) -> None:
        self.migrate()
        channel_jobs.enqueue_discovered_links_batch(
            [("https://t.me/outside_discovered_job", 44)],
            source_channel_link="https://t.me/discovery_source",
        )
        input_path = self.write_list(
            "isolated_manual_batch.txt",
            "https://t.me/inside_manual_batch\n",
        )
        import_links.import_links_file(
            input_path, "new", "isolated_manual_batch"
        )

        claimed = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            batch_name="isolated_manual_batch",
        )
        assert claimed is not None
        self.assertEqual(
            claimed["normalized_link"],
            "https://t.me/inside_manual_batch",
        )
        channel_jobs.finish_job(
            int(claimed["id"]),
            "worker-1",
            "failed",
            error_message="offline",
        )

        self.assertIsNone(
            channel_jobs.claim_next_job(
                "worker-1",
                "account1",
                batch_name="isolated_manual_batch",
            )
        )
        discovered = self.get_job("https://t.me/outside_discovered_job")
        self.assertEqual(discovered["status"], "discovered_pending")
        self.assertIsNone(discovered["assigned_worker"])

    def test_batch_associates_completed_and_resumable_jobs_without_reset(
        self,
    ) -> None:
        self.migrate()
        completed = channel_jobs.import_channel_link(
            "https://t.me/already_completed_batch", "new"
        )
        resumable = channel_jobs.import_channel_link(
            "https://t.me/resumable_batch_job", "new"
        )
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'fully_completed', history_scan_complete = 1
                WHERE id = ?
                """,
                (completed.job_id,),
            )
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'timeout_incomplete',
                    resume_offset_message_id = 321
                WHERE id = ?
                """,
                (resumable.job_id,),
            )
            connection.commit()
        input_path = self.write_list(
            "existing_batch.txt",
            "https://t.me/already_completed_batch\n"
            "https://t.me/resumable_batch_job\n",
        )

        statistics = import_links.import_links_file(
            input_path, "new", "existing_jobs_batch"
        )
        completed_job = channel_jobs.get_job(int(completed.job_id))
        resumable_job = channel_jobs.get_job(int(resumable.job_id))
        batch_jobs = channel_jobs.get_batch_jobs("existing_jobs_batch")

        assert completed_job is not None and resumable_job is not None
        self.assertEqual(statistics.already_completed, 1)
        self.assertEqual(statistics.already_known_unfinished, 1)
        self.assertEqual(statistics.inserted, 0)
        self.assertEqual(completed_job["status"], "fully_completed")
        self.assertEqual(resumable_job["status"], "timeout_incomplete")
        self.assertEqual(resumable_job["resume_offset_message_id"], 321)
        self.assertEqual(
            [job["status_at_import"] for job in batch_jobs],
            ["fully_completed", "timeout_incomplete"],
        )

    def test_discovered_links_are_not_automatically_added_to_manual_batch(
        self,
    ) -> None:
        self.migrate()
        channel_jobs.enqueue_discovered_links_batch(
            [("https://t.me/discovered_later", 10)],
            source_channel_link="https://t.me/source_manual_batch",
        )
        input_path = self.write_list(
            "manual_only.txt",
            "https://t.me/manual_batch_only\n",
        )

        import_links.import_links_file(
            input_path, "new", "manual_only_batch"
        )
        batch_jobs = channel_jobs.get_batch_jobs("manual_only_batch")
        discovered = self.get_job("https://t.me/discovered_later")

        self.assertEqual(len(batch_jobs), 1)
        self.assertEqual(
            batch_jobs[0]["normalized_link"],
            "https://t.me/manual_batch_only",
        )
        self.assertEqual(discovered["status"], "discovered_pending")

    def test_entity_merge_keeps_one_batch_job_at_earliest_input_order(
        self,
    ) -> None:
        input_path = self.write_list(
            "entity_alias_batch.txt",
            "https://t.me/batch_alias_one\n"
            "https://t.me/batch_alias_two\n",
        )
        import_links.import_links_file(
            input_path, "new", "entity_alias_batch"
        )
        first = channel_jobs.claim_next_job("worker-1", "account1")
        second = channel_jobs.claim_next_job("worker-2", "account2")
        assert first is not None and second is not None
        channel_jobs.bind_job_entity(int(first["id"]), "channel", 88001)
        merged = channel_jobs.bind_job_entity(
            int(second["id"]), "channel", 88001
        )

        batch_jobs = channel_jobs.get_batch_jobs("entity_alias_batch")
        self.assertTrue(merged.merged)
        self.assertEqual(len(batch_jobs), 1)
        self.assertEqual(batch_jobs[0]["input_order"], 1)
        self.assertEqual(batch_jobs[0]["id"], merged.job_id)

    def test_completed_processing_and_timeout_jobs_are_not_reset(self) -> None:
        self.migrate()
        statuses = (
            "fully_completed",
            "verified_completed",
            "processing",
            "timeout_incomplete",
        )
        for index, status in enumerate(statuses, start=1):
            result = channel_jobs.import_channel_link(
                f"https://t.me/protected_{index}",
                "new",
            )
            with link_database.connect_database() as connection:
                connection.execute(
                    "UPDATE channel_jobs SET status = ? WHERE id = ?",
                    (status, result.job_id),
                )
                connection.commit()
            imported = channel_jobs.import_channel_link(
                f"https://t.me/protected_{index}",
                "scraped",
            )
            self.assertEqual(imported.action, "protected")
            self.assertEqual(
                channel_jobs.get_job(int(result.job_id))["status"],
                status,
            )
        self.assertIsNone(
            channel_jobs.claim_next_job(
                "worker-1",
                "account1",
                timeout_cooldown_seconds=3600,
            )
        )

    def test_reimporting_failed_job_clears_its_failed_scan_checkpoint(self) -> None:
        self.migrate()
        imported = channel_jobs.import_channel_link(
            "https://t.me/retry_failed_job", "scraped"
        )
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'failed',
                    resume_offset_message_id = 123,
                    history_scan_complete = 1,
                    last_error = 'test failure'
                WHERE id = ?
                """,
                (imported.job_id,),
            )
            connection.commit()

        retried = channel_jobs.import_channel_link(
            "https://t.me/retry_failed_job", "new"
        )
        job = channel_jobs.get_job(int(imported.job_id))

        self.assertEqual(retried.action, "updated")
        self.assertEqual(job["status"], "pending_new")
        self.assertIsNone(job["resume_offset_message_id"])
        self.assertEqual(job["history_scan_complete"], 0)
        self.assertIsNone(job["last_error"])

    def test_atomic_claim_uses_priority_then_creation_time(self) -> None:
        self.migrate()
        scraped = channel_jobs.import_channel_link(
            "https://t.me/scraped_priority", "scraped"
        )
        new = channel_jobs.import_channel_link(
            "https://t.me/new_priority", "new"
        )

        claimed = channel_jobs.claim_next_job("worker-1", "account1")

        self.assertIsNotNone(claimed)
        assert claimed is not None
        self.assertEqual(claimed["id"], new.job_id)
        self.assertEqual(claimed["status"], "processing")
        self.assertEqual(claimed["attempt_count"], 1)
        self.assertIsNotNone(claimed["started_at"])
        self.assertIsNotNone(claimed["heartbeat_at"])
        self.assertNotEqual(scraped.job_id, new.job_id)

    def test_two_workers_cannot_claim_the_same_job(self) -> None:
        self.migrate()
        channel_jobs.import_channel_link("https://t.me/one_shared_job", "new")
        barrier = threading.Barrier(2)

        def claim(worker: str, account: str):
            barrier.wait(timeout=2)
            return channel_jobs.claim_next_job(worker, account)

        with ThreadPoolExecutor(max_workers=2) as executor:
            results = list(
                executor.map(
                    lambda values: claim(*values),
                    (("worker-1", "account1"), ("worker-2", "account2")),
                )
            )

        claims = [result for result in results if result is not None]
        self.assertEqual(len(claims), 1)
        self.assertEqual(claims[0]["attempt_count"], 1)

    def test_entity_identity_merges_different_links(self) -> None:
        self.migrate()
        channel_jobs.import_channel_link("https://t.me/entity_alias_one", "new")
        channel_jobs.import_channel_link("https://t.me/entity_alias_two", "new")
        first = channel_jobs.claim_next_job("worker-1", "account1")
        second = channel_jobs.claim_next_job("worker-2", "account2")
        assert first is not None and second is not None

        first_binding = channel_jobs.bind_job_entity(
            int(first["id"]), "channel", 12345
        )
        second_binding = channel_jobs.bind_job_entity(
            int(second["id"]), "channel", 12345
        )

        self.assertFalse(first_binding.merged)
        self.assertTrue(second_binding.merged)
        self.assertFalse(second_binding.should_process)
        with link_database.connect_database() as connection:
            jobs = connection.execute(
                "SELECT id FROM channel_jobs WHERE entity_type = ? AND entity_id = ?",
                ("channel", 12345),
            ).fetchall()
            alias = connection.execute(
                "SELECT job_id FROM channel_job_aliases WHERE normalized_link = ?",
                ("https://t.me/entity_alias_two",),
            ).fetchone()
        self.assertEqual(len(jobs), 1)
        self.assertEqual(alias["job_id"], jobs[0]["id"])

    def test_complete_new_job_becomes_fully_completed(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/strict_new_job", "new"
        )
        media_database.register_media(
            channel_key="channel:1001",
            channel_title="Test Channel",
            channel_link="https://t.me/strict_new_job",
            message_id=10,
            media_type="photo",
            telegram_file_size=5,
            local_filename="message_10.jpg",
            cloud_key="telegram-media/Test Channel/photos/message_10.jpg",
        )
        media_database.mark_media_completed(
            "channel:1001", 10, "photo", 5, "verified"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=True,
            resume_offset_message_id=1,
        )

        completion = channel_jobs.complete_job_if_ready(
            int(job["id"]), "worker-1"
        )

        self.assertTrue(completion.completed)
        self.assertEqual(completion.status, "fully_completed")
        completed = channel_jobs.get_job(int(job["id"]))
        self.assertEqual(completed["status"], "fully_completed")
        self.assertIsNone(completed["assigned_worker"])

    def test_complete_scraped_job_becomes_verified_completed(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/strict_scraped_job", "scraped"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=True,
            resume_offset_message_id=1,
        )

        completion = channel_jobs.complete_job_if_ready(
            int(job["id"]), "worker-1"
        )

        self.assertTrue(completion.completed)
        self.assertEqual(completion.status, "verified_completed")

    def test_scraped_completion_requires_matching_size_evidence(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/unverified_scraped_job", "scraped"
        )
        media_database.register_media(
            channel_key="channel:1001",
            channel_title="Test Channel",
            channel_link="https://t.me/unverified_scraped_job",
            message_id=12,
            media_type="photo",
            telegram_file_size=None,
            local_filename="message_12.jpg",
            local_path=None,
            local_size=None,
            cloud_key="telegram-media/Test Channel/photos/message_12.jpg",
        )
        media_database.mark_media_completed(
            "channel:1001", 12, "photo", 5, "unproven"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=True,
            resume_offset_message_id=1,
        )

        completion = channel_jobs.complete_job_if_ready(
            int(job["id"]), "worker-1"
        )

        self.assertFalse(completion.completed)
        self.assertIn("size-verification evidence", completion.reason)
        self.assertEqual(
            channel_jobs.get_job(int(job["id"]))["status"], "processing"
        )

    def test_failed_media_blocks_strict_completion(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/strict_failed_media", "new"
        )
        media_database.register_media(
            channel_key="channel:1001",
            channel_title="Test Channel",
            channel_link="https://t.me/strict_failed_media",
            message_id=11,
            media_type="video",
            telegram_file_size=5,
            local_filename="message_11.mp4",
            cloud_key="telegram-media/Test Channel/videos/message_11.mp4",
        )
        media_database.mark_media_failed(
            "channel:1001", 11, "video", "test failure"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=True,
            resume_offset_message_id=1,
        )

        completion = channel_jobs.complete_job_if_ready(
            int(job["id"]), "worker-1"
        )

        self.assertFalse(completion.completed)
        self.assertIn("incomplete", completion.reason)
        self.assertEqual(
            channel_jobs.get_job(int(job["id"]))["status"], "processing"
        )

    def test_incomplete_history_blocks_strict_completion(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/strict_incomplete_history", "new"
        )

        completion = channel_jobs.complete_job_if_ready(
            int(job["id"]), "worker-1"
        )

        self.assertFalse(completion.completed)
        self.assertIn("history", completion.reason)

    def test_timeout_resume_reclaims_same_job_after_cooldown(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/resumable_timeout", "new"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=False,
            resume_offset_message_id=4321,
        )
        self.assertTrue(
            channel_jobs.finish_job(
                int(job["id"]),
                "worker-1",
                "timeout_incomplete",
                error_message="session deadline",
            )
        )
        timed_out = channel_jobs.get_job(int(job["id"]))
        self.assertEqual(timed_out["timeout_count"], 1)
        self.assertEqual(timed_out["resume_offset_message_id"], 4321)
        self.assertEqual(timed_out["history_scan_complete"], 0)
        self.assertIsNone(timed_out["assigned_worker"])
        self.assertIsNone(
            channel_jobs.claim_next_job(
                "worker-2",
                "account2",
                timeout_cooldown_seconds=3600,
            )
        )

        resumed = channel_jobs.claim_next_job(
            "worker-2",
            "account2",
            timeout_cooldown_seconds=0,
        )

        self.assertIsNotNone(resumed)
        self.assertEqual(resumed["id"], job["id"])
        self.assertEqual(resumed["resume_offset_message_id"], 4321)
        self.assertEqual(resumed["attempt_count"], 2)

    def test_timeout_checkpoint_backtracks_to_incomplete_media(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/timeout_incomplete_media", "new"
        )
        media_database.register_media(
            channel_key="channel:1001",
            channel_title="Test Channel",
            channel_link="https://t.me/timeout_incomplete_media",
            message_id=100,
            media_type="photo",
            telegram_file_size=5,
            local_filename="message_100.jpg",
            cloud_key="telegram-media/Test Channel/photos/message_100.jpg",
        )
        media_database.mark_media_downloaded(
            "channel:1001", 100, "photo", "message_100.jpg", 5, ".jpg"
        )
        channel_jobs.update_job_resume_offset(
            int(job["id"]), "worker-1", 80
        )

        channel_jobs.finish_job(
            int(job["id"]), "worker-1", "timeout_incomplete"
        )

        timed_out = channel_jobs.get_job(int(job["id"]))
        assert timed_out is not None
        self.assertEqual(timed_out["resume_offset_message_id"], 101)
        resumed = channel_jobs.claim_next_job(
            "worker-1", "account1", timeout_cooldown_seconds=0
        )
        self.assertEqual(resumed["id"], job["id"])
        self.assertEqual(resumed["resume_offset_message_id"], 101)

    def test_inaccessible_job_is_protected_from_import_retry_loop(self) -> None:
        self.migrate()
        imported = channel_jobs.import_channel_link(
            "https://t.me/protected_inaccessible", "new"
        )
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'inaccessible' WHERE id = ?",
                (imported.job_id,),
            )
            connection.commit()

        repeated = channel_jobs.import_channel_link(
            "https://t.me/protected_inaccessible", "scraped"
        )

        self.assertEqual(repeated.action, "protected")
        self.assertEqual(
            channel_jobs.get_job(int(imported.job_id))["status"],
            "inaccessible",
        )
        with link_database.connect_database() as connection:
            self.assertEqual(
                connection.execute("SELECT COUNT(*) FROM channel_jobs").fetchone()[0],
                1,
            )

    def test_failed_job_requires_explicit_retry_and_restarts_history(self) -> None:
        self.migrate()
        job = self.prepare_processing_job(
            "https://t.me/explicit_failed_retry", "new"
        )
        channel_jobs.record_job_scan_state(
            int(job["id"]),
            "worker-1",
            history_scan_complete=True,
            resume_offset_message_id=1,
        )
        channel_jobs.finish_job(
            int(job["id"]),
            "worker-1",
            "failed",
            error_message="media failure",
            history_scan_complete=True,
        )

        self.assertIsNone(
            channel_jobs.claim_next_job("worker-2", "account2")
        )
        retried = channel_jobs.claim_next_job(
            "worker-2",
            "account2",
            retry_failed=True,
        )

        self.assertIsNotNone(retried)
        self.assertEqual(retried["id"], job["id"])
        self.assertIsNone(retried["resume_offset_message_id"])
        self.assertEqual(retried["history_scan_complete"], 0)

    def test_cloud_folder_collision_uses_stable_entity_suffix(self) -> None:
        self.migrate()
        channel_jobs.import_channel_link("https://t.me/folder_one", "new")
        channel_jobs.import_channel_link("https://t.me/folder_two", "new")
        first = channel_jobs.claim_next_job("worker-1", "account1")
        second = channel_jobs.claim_next_job("worker-2", "account2")
        assert first is not None and second is not None

        first_binding = channel_jobs.bind_job_entity(
            int(first["id"]),
            "channel",
            111,
            channel_title="Channel Name",
            cloud_folder_name="Channel Name",
        )
        second_binding = channel_jobs.bind_job_entity(
            int(second["id"]),
            "channel",
            222,
            channel_title="Channel Name",
            cloud_folder_name="Channel Name",
        )

        self.assertEqual(first_binding.cloud_folder_name, "Channel Name")
        self.assertEqual(
            second_binding.cloud_folder_name,
            "Channel Name [channel-222]",
        )

    def test_existing_cloud_folder_name_remains_unchanged(self) -> None:
        self.migrate()
        imported = channel_jobs.import_channel_link(
            "https://t.me/existing_folder", "new"
        )
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET cloud_folder_name = ? WHERE id = ?",
                ("Archived Original Folder", imported.job_id),
            )
            connection.commit()
        claimed = channel_jobs.claim_next_job("worker-1", "account1")
        assert claimed is not None

        binding = channel_jobs.bind_job_entity(
            int(claimed["id"]),
            "channel",
            333,
            channel_title="Renamed Channel",
            cloud_folder_name="Renamed Channel",
        )

        self.assertEqual(binding.cloud_folder_name, "Archived Original Folder")

    def test_discovered_batch_ignores_self_and_never_resets_existing_job(
        self,
    ) -> None:
        self.migrate()
        existing = channel_jobs.import_channel_link(
            "https://t.me/already_complete", "new"
        )
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'fully_completed' WHERE id = ?",
                (existing.job_id,),
            )
            connection.commit()

        inserted = channel_jobs.enqueue_discovered_links_batch(
            [
                ("https://t.me/current_channel/99", 7),
                ("https://t.me/already_complete", 7),
                ("https://t.me/genuinely_new/10", 7),
                ("https://example.com/not-telegram", 7),
            ],
            source_channel_link="https://t.me/current_channel",
        )

        self.assertEqual(inserted, 1)
        self.assertEqual(
            channel_jobs.get_job(int(existing.job_id))["status"],
            "fully_completed",
        )
        new_job = self.get_job("https://t.me/genuinely_new")
        self.assertEqual(new_job["source_type"], "message_discovery")
        self.assertEqual(new_job["status"], "discovered_pending")
        self.assertEqual(new_job["priority"], 40)
        self.assertEqual(new_job["source_message_id"], 7)

    def test_migration_is_idempotent_and_creates_a_pre_migration_backup(
        self,
    ) -> None:
        link_database.add_discovered_link("https://t.me/legacy_channel")
        first = channel_jobs.migrate_channel_jobs_database(backup_existing=True)
        second = channel_jobs.migrate_channel_jobs_database(backup_existing=True)

        self.assertTrue(first.version_applied)
        self.assertFalse(second.version_applied)
        self.assertIsNotNone(first.backup_path)
        self.assertTrue(first.backup_path.is_file())
        self.assertIsNone(second.backup_path)
        with sqlite3.connect(first.backup_path) as backup:
            self.assertEqual(
                backup.execute("SELECT COUNT(*) FROM telegram_links").fetchone()[0],
                1,
            )
        with link_database.connect_database() as connection:
            versions = connection.execute(
                "SELECT COUNT(*) FROM schema_versions WHERE version = ? AND name = ?",
                (channel_jobs.SCHEMA_VERSION, channel_jobs.SCHEMA_NAME),
            ).fetchone()[0]
            jobs = connection.execute(
                "SELECT COUNT(*) FROM channel_jobs"
            ).fetchone()[0]
        self.assertEqual(versions, 1)
        self.assertEqual(jobs, 1)

    def test_existing_completed_media_rows_are_preserved(self) -> None:
        media_database.register_media(
            channel_key="channel:1",
            channel_title="Legacy",
            channel_link="https://t.me/legacy_media",
            message_id=99,
            media_type="photo",
            telegram_file_size=5,
            local_filename="message_99.jpg",
            cloud_key="telegram-media/Legacy/photos/message_99.jpg",
        )
        media_database.mark_media_completed(
            "channel:1", 99, "photo", 5, "legacy-etag"
        )

        self.migrate()
        self.migrate()
        record = media_database.get_media_record("channel:1", 99, "photo")

        self.assertIsNotNone(record)
        self.assertEqual(record["status"], "completed")
        self.assertEqual(record["etag"], "legacy-etag")

    def test_batch_migration_is_idempotent_and_preserves_existing_data(
        self,
    ) -> None:
        self.migrate()
        imported = channel_jobs.import_channel_link(
            "https://t.me/pre_batch_existing_job", "new"
        )
        media_database.register_media(
            channel_key="channel:batch-preserve",
            channel_title="Batch Preserve",
            channel_link="https://t.me/pre_batch_existing_job",
            message_id=701,
            media_type="photo",
            telegram_file_size=5,
            local_filename="message_701.jpg",
            cloud_key="telegram-media/Batch Preserve/photos/message_701.jpg",
        )
        channel_jobs.ensure_batch("idempotent_batch")
        channel_jobs.associate_job_with_batch(
            "idempotent_batch", int(imported.job_id), 1
        )

        first = self.migrate()
        second = self.migrate()
        record = media_database.get_media_record(
            "channel:batch-preserve", 701, "photo"
        )
        batch_jobs = channel_jobs.get_batch_jobs("idempotent_batch")

        self.assertFalse(first.version_applied)
        self.assertFalse(second.version_applied)
        self.assertIsNotNone(record)
        self.assertEqual(len(batch_jobs), 1)
        self.assertEqual(batch_jobs[0]["id"], imported.job_id)
        with link_database.connect_database() as connection:
            versions = connection.execute(
                """
                SELECT COUNT(*) FROM schema_versions
                WHERE version = ? AND name = ?
                """,
                (channel_jobs.SCHEMA_VERSION, channel_jobs.SCHEMA_NAME),
            ).fetchone()[0]
        self.assertEqual(versions, 1)

    def test_batch_statistics_and_exports_use_sqlite_and_input_order(
        self,
    ) -> None:
        links = [
            f"https://t.me/batch_status_{number}"
            for number in range(1, 8)
        ]
        input_path = self.write_list(
            "batch_statuses.txt", "\n".join(links) + "\n"
        )
        import_links.import_links_file(
            input_path, "new", "status_export_batch"
        )
        statuses = (
            "fully_completed",
            "verified_completed",
            "pending_new",
            "processing",
            "timeout_incomplete",
            "failed",
            "inaccessible",
        )
        with link_database.connect_database() as connection:
            for link, status in zip(links, statuses):
                connection.execute(
                    """
                    UPDATE channel_jobs
                    SET status = ?, target_classification = 'broadcast_channel'
                    WHERE normalized_link = ?
                    """,
                    (status, link),
                )
            connection.commit()

        statistics = channel_jobs.get_batch_statistics(
            "status_export_batch"
        )
        counts = export_lists.export_batch_lists(
            "status_export_batch", self.root / "exports"
        )
        export_path = self.root / "exports" / "status_export_batch"

        self.assertEqual(statistics["total"], 7)
        self.assertEqual(statistics["pending"], 1)
        self.assertEqual(statistics["processing"], 1)
        self.assertEqual(statistics["fully_completed"], 2)
        self.assertEqual(statistics["timeout_incomplete"], 1)
        self.assertEqual(statistics["failed"], 1)
        self.assertEqual(statistics["inaccessible"], 1)
        self.assertEqual(statistics["already_completed_before_import"], 0)
        self.assertAlmostEqual(
            statistics["percentage_complete"], 200 / 7
        )
        self.assertEqual(counts["completed.txt"], 2)
        self.assertEqual(
            (export_path / "completed.txt")
            .read_text(encoding="utf-8")
            .splitlines(),
            links[:2],
        )
        self.assertEqual(
            set(path.name for path in export_path.glob("*.txt")),
            set(export_lists.BATCH_EXPORT_DEFINITIONS),
        )
        self.assertEqual(
            input_path.read_text(encoding="utf-8"),
            "\n".join(links) + "\n",
        )

    def test_export_lists_are_deduplicated_and_stably_ordered(self) -> None:
        self.migrate()
        channel_jobs.enqueue_validated_discovered_links_batch(
            [
                (
                    "https://t.me/discovered_channel",
                    7,
                    "channel",
                    7007,
                    "Discovered Channel",
                )
            ],
            source_channel_link="https://t.me/source_channel",
        )
        for link in (
            "https://t.me/zulu_channel",
            "https://t.me/alpha_channel",
        ):
            imported = channel_jobs.import_channel_link(link, "new")
            with link_database.connect_database() as connection:
                connection.execute(
                    """
                    UPDATE channel_jobs
                    SET status = 'fully_completed',
                        target_classification = 'broadcast_channel'
                    WHERE id = ?
                    """,
                    (imported.job_id,),
                )
                connection.commit()

        counts = export_lists.export_all_lists(self.root / "exports")
        exported = (
            self.root / "exports" / "fully_scraped_links.txt"
        ).read_text(encoding="utf-8").splitlines()

        self.assertEqual(counts["fully_scraped_links.txt"], 2)
        self.assertEqual(exported, sorted(set(exported), key=str.casefold))
        self.assertEqual(len(exported), len(set(exported)))
        discovered = (
            self.root / "exports" / "discovered_telegram_links.txt"
        ).read_text(encoding="utf-8").splitlines()
        self.assertEqual(discovered, ["https://t.me/discovered_channel"])
        self.assertEqual(
            set(
                path.name
                for path in (self.root / "exports").iterdir()
                if path.suffix == ".txt"
            ),
            set(export_lists.EXPORT_DEFINITIONS)
            | set(export_lists.DISCOVERY_EXPORT_DEFINITIONS),
        )

    def test_atomic_export_replaces_only_after_flushing_temporary_file(
        self,
    ) -> None:
        destination = self.root / "atomic.txt"
        destination.write_text("old\n", encoding="utf-8")
        real_replace = os.replace
        replacement_observations: list[tuple[str, str]] = []

        def observing_replace(source: Path | str, target: Path | str) -> None:
            replacement_observations.append(
                (
                    destination.read_text(encoding="utf-8"),
                    Path(source).read_text(encoding="utf-8"),
                )
            )
            real_replace(source, target)

        with mock.patch.object(export_lists.os, "replace", observing_replace):
            export_lists.atomic_write_lines(
                destination,
                ["https://t.me/one", "https://t.me/one", "https://t.me/two"],
            )

        self.assertEqual(
            replacement_observations,
            [("old\n", "https://t.me/one\nhttps://t.me/two\n")],
        )
        self.assertEqual(
            destination.read_text(encoding="utf-8"),
            "https://t.me/one\nhttps://t.me/two\n",
        )
        self.assertEqual(list(self.root.glob(".atomic.txt.*.tmp")), [])


if __name__ == "__main__":
    unittest.main()
