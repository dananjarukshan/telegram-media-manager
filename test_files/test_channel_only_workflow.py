from __future__ import annotations

import argparse
import asyncio
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from botocore.exceptions import EndpointConnectionError

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_channel_only_workflow.py
    import _bootstrap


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

import channel_jobs
import export_lists
import link_database
import media_database
import telegram_cloud_downloader as downloader
from channel_validation_workflow import validate_job_rows
from channel_validator import (
    CHANNEL_VALIDATION_CACHE,
    validate_channel_target,
    validate_resolved_entity,
)


def telegram_object(type_name: str, **attributes: object) -> object:
    value = type(type_name, (), {})()
    for name, attribute in attributes.items():
        setattr(value, name, attribute)
    return value


class EmptyMessages:
    def __aiter__(self):
        return self

    async def __anext__(self):
        raise StopAsyncIteration


class OfflineClient:
    def __init__(self, entity: object) -> None:
        self.entity = entity
        self.get_entity_calls = 0
        self.iter_messages_calls = 0

    async def connect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_entity(self, link: str) -> object:
        del link
        self.get_entity_calls += 1
        if isinstance(self.entity, BaseException):
            raise self.entity
        return self.entity

    def iter_messages(self, *args: object, **kwargs: object) -> EmptyMessages:
        del args, kwargs
        self.iter_messages_calls += 1
        return EmptyMessages()

    async def disconnect(self) -> None:
        return None


class ChannelOnlyWorkflowTests(unittest.IsolatedAsyncioTestCase):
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
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        CHANNEL_VALIDATION_CACHE.clear()
        self.profile = SimpleNamespace(
            name="account1",
            phone_number="+10000000001",
            api_id=1,
            api_hash="offline-hash",
            session_path=self.root / "sessions" / "account1",
            temporary_directory=self.root / "temp" / "account1",
        )

    def tearDown(self) -> None:
        CHANNEL_VALIDATION_CACHE.clear()
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def channel(
        self,
        entity_id: int,
        *,
        megagroup: bool = False,
        forum: bool = False,
    ) -> object:
        return telegram_object(
            "Channel",
            id=entity_id,
            title=f"Channel {entity_id}",
            username=f"channel_{entity_id}",
            broadcast=not megagroup,
            megagroup=megagroup,
            forum=forum,
        )

    def direct_args(self, link: str) -> argparse.Namespace:
        args = downloader.build_argument_parser().parse_args(
            [link, "--account", "account1", "--all", "--dry-run"]
        )
        args.telegram_link = link
        return args

    async def test_central_validator_classifies_all_entity_types(self) -> None:
        cases = (
            (self.channel(1), "broadcast_channel", True),
            (self.channel(2, megagroup=True), "supergroup", False),
            (
                self.channel(3, megagroup=True, forum=True),
                "supergroup",
                False,
            ),
            (telegram_object("Chat", id=4, title="Group"), "basic_group", False),
            (telegram_object("User", id=5, bot=True), "bot", False),
            (telegram_object("User", id=6, bot=False), "user", False),
            (SimpleNamespace(id=7), "unresolved", False),
        )
        for entity, classification, accepted in cases:
            with self.subTest(classification=classification):
                result = validate_resolved_entity(
                    "https://t.me/test_target",
                    entity,
                )
                self.assertEqual(result.classification, classification)
                self.assertEqual(result.is_broadcast_channel, accepted)

    async def test_manual_group_is_attempted(self) -> None:
        group = self.channel(10, megagroup=True)
        client = OfflineClient(group)
        with (
            mock.patch.object(
                downloader,
                "get_account_profile",
                return_value=self.profile,
            ),
            mock.patch.object(downloader, "TelegramClient", return_value=client),
            mock.patch.object(
                downloader,
                "run_media_pipeline",
                new=mock.AsyncMock(),
            ) as pipeline,
            mock.patch.object(
                downloader,
                "upload_text",
                new=mock.AsyncMock(),
            ) as upload,
            mock.patch("builtins.print"),
        ):
            result = await downloader.process_channel(
                self.direct_args("https://t.me/manual_group")
            )

        self.assertTrue(result.succeeded)
        self.assertFalse(result.skipped_non_channel)
        self.assertEqual(result.validation_classification, "supergroup")
        self.assertEqual(client.iter_messages_calls, 1)
        pipeline.assert_awaited_once()
        upload.assert_not_awaited()
        self.assertEqual(media_database.get_all_media_counts()["all"], 0)

    async def test_manual_broadcast_continues_to_history_scan(self) -> None:
        channel = self.channel(11)
        client = OfflineClient(channel)
        with (
            mock.patch.object(
                downloader,
                "get_account_profile",
                return_value=self.profile,
            ),
            mock.patch.object(downloader, "TelegramClient", return_value=client),
            mock.patch("builtins.print"),
        ):
            result = await downloader.process_channel(
                self.direct_args("https://t.me/manual_channel")
            )

        self.assertTrue(result.succeeded)
        self.assertFalse(result.skipped_non_channel)
        self.assertEqual(client.iter_messages_calls, 1)

    async def test_worker_attempts_imported_group(self) -> None:
        link = "https://t.me/imported_old_group"
        imported = channel_jobs.import_channel_link(link, "new")
        claimed = channel_jobs.claim_next_job("worker-1", "account1")
        assert claimed is not None and imported.job_id is not None
        client = OfflineClient(self.channel(12, megagroup=True))
        args = downloader.build_argument_parser().parse_args(
            ["--job-queue", "--account", "account1", "--exit-when-idle"]
        )
        with (
            mock.patch.object(
                downloader,
                "get_account_profile",
                return_value=self.profile,
            ),
            mock.patch.object(downloader, "TelegramClient", return_value=client),
            mock.patch.object(
                downloader,
                "upload_text",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(downloader, "export_all_lists", return_value={}),
            mock.patch("builtins.print"),
        ):
            result = await downloader.process_claimed_channel_job(
                args,
                claimed,
                "worker-1",
            )

        assert result is not None
        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(job["status"], "fully_completed")
        self.assertEqual(job["target_classification"], "supergroup")
        self.assertEqual(client.iter_messages_calls, 1)
        self.assertEqual(media_database.get_all_media_counts()["all"], 0)

    async def test_transient_validation_failure_does_not_exclude_job(self) -> None:
        link = "https://t.me/transient_pending"
        imported = channel_jobs.import_channel_link(link, "new")
        assert imported.job_id is not None
        client = OfflineClient(
            EndpointConnectionError(endpoint_url="https://example.invalid")
        )

        async def direct_call(operation, operation_name):
            del operation_name
            return await operation()

        with self.assertRaises(EndpointConnectionError):
            await validate_job_rows(
                client,
                [channel_jobs.get_job(imported.job_id)],
                network_call=direct_call,
                is_transient_error=lambda error: isinstance(
                    error, EndpointConnectionError
                ),
            )

        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(job["status"], "pending_new")
        self.assertIsNone(job["target_classification"])

    async def test_batch_validation_marks_single_account_inaccessible(self) -> None:
        imported = channel_jobs.import_channel_link(
            "https://t.me/account_fallback_unknown",
            "new",
        )
        assert imported.job_id is not None
        client = OfflineClient(ValueError("unresolved target"))

        async def direct_call(operation, operation_name):
            del operation_name
            return await operation()

        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        await validate_job_rows(
            client,
            [job],
            network_call=direct_call,
            is_transient_error=lambda error: False,
            account_name="account1",
        )
        saved = channel_jobs.get_job(imported.job_id)
        assert saved is not None
        self.assertEqual(saved["status"], "inaccessible")

    async def test_untouched_discovered_group_is_deleted_safely(self) -> None:
        link = "https://t.me/untouched_discovered_group"
        channel_jobs.enqueue_discovered_links_batch(
            [(link, 1)],
            source_channel_link="https://t.me/source_channel",
        )
        job = channel_jobs.get_job_for_link(link)
        assert job is not None

        result = channel_jobs.cleanup_discovered_non_channel_job(
            int(job["id"]),
            "supergroup",
        )

        self.assertEqual(result.action, "deleted")
        self.assertIsNone(channel_jobs.get_job_for_link(link))

    async def test_discovered_group_with_media_is_excluded_and_preserved(self) -> None:
        link = "https://t.me/historical_discovered_group"
        channel_jobs.enqueue_discovered_links_batch(
            [(link, 2)],
            source_channel_link="https://t.me/source_channel",
        )
        job = channel_jobs.get_job_for_link(link)
        assert job is not None
        media_database.register_media(
            channel_key="channel:999",
            channel_title="Historical group",
            channel_link=link,
            message_id=1,
            media_type="photo",
            telegram_file_size=10,
            local_filename="one.jpg",
            local_path=str(self.root / "one.jpg"),
            file_extension=".jpg",
            cloud_key="telegram-media/historical/photos/one.jpg",
        )

        first = channel_jobs.cleanup_discovered_non_channel_job(
            int(job["id"]),
            "supergroup",
        )
        second = channel_jobs.cleanup_discovered_non_channel_job(
            int(job["id"]),
            "supergroup",
        )

        saved = channel_jobs.get_job(int(job["id"]))
        assert saved is not None
        self.assertEqual(first.action, "excluded")
        self.assertEqual(second.action, "already_excluded")
        self.assertEqual(saved["status"], "excluded_non_channel")
        self.assertIsNotNone(
            media_database.get_media_record("channel:999", 1, "photo")
        )

    async def test_excluded_job_is_never_claimed(self) -> None:
        imported = channel_jobs.import_channel_link(
            "https://t.me/excluded_group",
            "new",
        )
        assert imported.job_id is not None
        channel_jobs.exclude_non_channel_job(
            imported.job_id,
            "basic_group",
        )

        self.assertIsNone(channel_jobs.claim_next_job("worker-1", "account1"))

    async def test_excluded_jobs_do_not_block_batch_completion(self) -> None:
        batch_name = "channels_only_batch"
        jobs = []
        for index in range(2):
            imported = channel_jobs.import_channel_link(
                f"https://t.me/batch_target_{index}",
                "new",
            )
            assert imported.job_id is not None
            jobs.append(imported.job_id)
            channel_jobs.associate_job_with_batch(
                batch_name,
                imported.job_id,
                index + 1,
            )
        discovered = channel_jobs.enqueue_channel_job(
            "https://t.me/batch_discovered_bot",
            source_type="message_discovery",
            status="discovered_pending",
        )
        assert discovered.job_id is not None
        jobs.append(discovered.job_id)
        channel_jobs.associate_job_with_batch(
            batch_name,
            discovered.job_id,
            3,
        )
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'fully_completed',
                    target_classification = 'broadcast_channel'
                WHERE id IN (?, ?)
                """,
                jobs[:2],
            )
            connection.commit()
        channel_jobs.exclude_non_channel_job(discovered.job_id, "bot")

        lifecycle = channel_jobs.get_batch_lifecycle(batch_name)

        self.assertEqual(lifecycle["state"], "complete")
        self.assertEqual(lifecycle["total_imported"], 3)
        self.assertEqual(lifecycle["eligible_channels"], 2)
        self.assertEqual(lifecycle["excluded_non_channels"], 1)
        self.assertEqual(lifecycle["percentage_complete"], 100.0)

    async def test_processing_exports_contain_only_confirmed_channels(self) -> None:
        accepted = channel_jobs.enqueue_channel_job(
            "https://t.me/accepted_pending",
            status="pending_new",
        )
        rejected = channel_jobs.enqueue_channel_job(
            "https://t.me/rejected_pending",
            status="pending_new",
        )
        assert accepted.job_id is not None and rejected.job_id is not None
        channel_jobs.mark_job_validated_broadcast(accepted.job_id, entity_id=400)
        channel_jobs.exclude_non_channel_job(rejected.job_id, "user")

        counts = export_lists.export_all_lists(self.root / "exports")
        pending = (
            self.root / "exports" / "pending_links.txt"
        ).read_text(encoding="utf-8").splitlines()
        excluded = (
            self.root / "exports" / "excluded_non_channels.txt"
        ).read_text(encoding="utf-8").splitlines()

        self.assertEqual(pending, ["https://t.me/accepted_pending"])
        self.assertEqual(
            excluded,
            ["https://t.me/rejected_pending\tuser"],
        )
        self.assertEqual(counts["pending_links.txt"], 1)

    async def test_completed_broadcast_validation_never_resets_status(self) -> None:
        link = "https://t.me/completed_broadcast"
        imported = channel_jobs.import_channel_link(link, "new")
        assert imported.job_id is not None
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'fully_completed' WHERE id = ?",
                (imported.job_id,),
            )
            connection.commit()
        client = OfflineClient(self.channel(500))

        async def direct_call(operation, operation_name):
            del operation_name
            return await operation()

        await validate_job_rows(
            client,
            [channel_jobs.get_job(imported.job_id)],
            network_call=direct_call,
            is_transient_error=lambda error: False,
        )

        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(job["status"], "fully_completed")
        self.assertEqual(job["target_classification"], "broadcast_channel")

    async def test_v6_status_migration_preserves_jobs_and_batch_membership(
        self,
    ) -> None:
        old_path = self.root / "old_v6.db"
        old_statuses = tuple(
            status
            for status in channel_jobs.JOB_STATUSES
            if status != "excluded_non_channel"
        )
        with mock.patch.object(link_database, "LINK_DATABASE_PATH", old_path):
            with link_database.connect_database() as connection:
                connection.execute(
                    "CREATE TABLE schema_versions ("
                    "version INTEGER, name TEXT, applied_at TEXT, "
                    "PRIMARY KEY (version, name))"
                )
                connection.execute(
                    "INSERT INTO schema_versions VALUES (6, 'channel_jobs', 'now')"
                )
                connection.execute(
                    f"""
                    CREATE TABLE channel_jobs (
                        id INTEGER PRIMARY KEY,
                        normalized_link TEXT NOT NULL UNIQUE,
                        original_link TEXT NOT NULL,
                        source_type TEXT NOT NULL
                            CHECK (source_type IN {channel_jobs.SOURCE_TYPES}),
                        status TEXT NOT NULL CHECK (status IN {old_statuses}),
                        priority INTEGER NOT NULL,
                        created_at TEXT NOT NULL,
                        updated_at TEXT NOT NULL
                    )
                    """
                )
                connection.execute(
                    """
                    INSERT INTO channel_jobs VALUES (
                        1, 'https://t.me/old_group',
                        'https://t.me/old_group', 'new_file',
                        'pending_new', 10, 'now', 'now'
                    )
                    """
                )
                connection.execute(
                    "CREATE TABLE channel_batches ("
                    "id INTEGER PRIMARY KEY, batch_name TEXT UNIQUE, "
                    "created_at TEXT, updated_at TEXT)"
                )
                connection.execute(
                    "INSERT INTO channel_batches VALUES (1, 'old_batch', 'now', 'now')"
                )
                connection.execute(
                    f"""
                    CREATE TABLE channel_batch_jobs (
                        batch_id INTEGER NOT NULL,
                        job_id INTEGER NOT NULL,
                        input_order INTEGER NOT NULL,
                        status_at_import TEXT NOT NULL
                            CHECK (status_at_import IN {old_statuses}),
                        associated_at TEXT NOT NULL,
                        PRIMARY KEY (batch_id, job_id),
                        UNIQUE (batch_id, input_order)
                    )
                    """
                )
                connection.execute(
                    "INSERT INTO channel_batch_jobs VALUES "
                    "(1, 1, 1, 'pending_new', 'now')"
                )
                connection.commit()

            channel_jobs.migrate_channel_jobs_database(backup_existing=False)
            self.assertTrue(
                channel_jobs.exclude_non_channel_job(1, "supergroup")
            )
            job = channel_jobs.get_job(1)
            batch = channel_jobs.get_batch_jobs("old_batch")

        assert job is not None
        self.assertEqual(job["status"], "excluded_non_channel")
        self.assertEqual(len(batch), 1)
        self.assertEqual(batch[0]["id"], 1)

    async def test_completed_alias_wins_when_entity_jobs_merge(self) -> None:
        canonical = channel_jobs.import_channel_link(
            "https://t.me/canonical_pending",
            "new",
        )
        completed = channel_jobs.import_channel_link(
            "https://t.me/completed_alias",
            "new",
        )
        assert canonical.job_id is not None and completed.job_id is not None
        channel_jobs.bind_job_entity(canonical.job_id, "channel", 700)
        with link_database.connect_database() as connection:
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'fully_completed', history_scan_complete = 1
                WHERE id = ?
                """,
                (completed.job_id,),
            )
            connection.commit()

        binding = channel_jobs.bind_job_entity(
            completed.job_id,
            "channel",
            700,
        )
        authoritative = channel_jobs.get_job(binding.job_id)

        assert authoritative is not None
        self.assertTrue(binding.merged)
        self.assertEqual(authoritative["status"], "fully_completed")
        self.assertEqual(authoritative["history_scan_complete"], 1)


if __name__ == "__main__":
    unittest.main()
