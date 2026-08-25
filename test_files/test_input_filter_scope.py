from __future__ import annotations

import argparse
import os
import tempfile
import unittest
from datetime import datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_input_filter_scope.py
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
import import_links
import link_database
import media_database
import telegram_cloud_downloader as downloader
from channel_validator import CHANNEL_VALIDATION_CACHE


def telegram_object(type_name: str, **attributes: object) -> object:
    value = type(type_name, (), {})()
    for name, attribute in attributes.items():
        setattr(value, name, attribute)
    return value


class MessageStream:
    def __init__(self, messages: list[object]) -> None:
        self.messages = iter(messages)

    def __aiter__(self):
        return self

    async def __anext__(self):
        try:
            return next(self.messages)
        except StopIteration as error:
            raise StopAsyncIteration from error


class MappingClient:
    def __init__(
        self,
        entities: dict[str, object],
        messages: list[object] | None = None,
    ) -> None:
        self.entities = entities
        self.messages = messages or []
        self.iter_messages_calls = 0

    async def connect(self) -> None:
        return None

    async def is_user_authorized(self) -> bool:
        return True

    async def get_entity(self, link: str) -> object:
        return self.entities[link]

    async def get_messages(self, entity: object, *, limit: int) -> list[object]:
        del entity, limit
        return []

    def iter_messages(self, *args: object, **kwargs: object) -> MessageStream:
        del args, kwargs
        self.iter_messages_calls += 1
        return MessageStream(list(self.messages))

    async def disconnect(self) -> None:
        return None


class InputFilterScopeTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temporary_directory = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary_directory.name)
        self.database_patch = mock.patch.object(
            link_database,
            "LINK_DATABASE_PATH",
            self.root / "telegram_links.db",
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

    def channel(self, entity_id: int, *, megagroup: bool = False) -> object:
        return telegram_object(
            "Channel",
            id=entity_id,
            title=f"Target {entity_id}",
            username=f"target_{entity_id}",
            broadcast=not megagroup,
            megagroup=megagroup,
        )

    def basic_group(self, entity_id: int) -> object:
        return telegram_object(
            "Chat",
            id=entity_id,
            title=f"Group {entity_id}",
        )

    def direct_args(self, link: str) -> argparse.Namespace:
        args = downloader.build_argument_parser().parse_args(
            [link, "--account", "account1", "--all"]
        )
        args.telegram_link = link
        return args

    async def run_imported_target(self, link: str, entity: object) -> dict:
        imported = channel_jobs.import_channel_link(link, "new")
        assert imported.job_id is not None
        claimed = channel_jobs.claim_next_job("worker-1", "account1")
        assert claimed is not None
        client = MappingClient({link: entity})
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
        assert result is not None and result.succeeded
        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(client.iter_messages_calls, 1)
        return job

    async def test_imported_broadcast_channel_is_attempted(self) -> None:
        job = await self.run_imported_target(
            "https://t.me/imported_broadcast",
            self.channel(90),
        )

        self.assertEqual(job["status"], "fully_completed")
        self.assertEqual(job["target_classification"], "broadcast_channel")

    async def test_imported_basic_group_is_attempted(self) -> None:
        job = await self.run_imported_target(
            "https://t.me/imported_basic_group",
            self.basic_group(91),
        )

        self.assertEqual(job["status"], "fully_completed")
        self.assertEqual(job["target_classification"], "basic_group")

    async def test_manual_basic_group_is_attempted(self) -> None:
        link = "https://t.me/manual_basic_group"
        client = MappingClient({link: self.basic_group(100)})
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
            mock.patch("builtins.print"),
        ):
            result = await downloader.process_channel(self.direct_args(link))

        self.assertTrue(result.succeeded)
        self.assertEqual(result.validation_classification, "basic_group")
        self.assertEqual(client.iter_messages_calls, 1)

    async def test_manual_group_can_discover_channel_and_group(self) -> None:
        parent = "https://t.me/manual_parent_group"
        discovered_channel = "https://t.me/discovered_from_group"
        discovered_group = "https://t.me/group_from_group"
        message = SimpleNamespace(
            id=10,
            message=f"{discovered_channel} {discovered_group}",
            raw_text=None,
            text=None,
            entities=[],
            buttons=None,
            reply_markup=None,
            date=datetime.now(timezone.utc),
            photo=None,
            video=None,
        )
        client = MappingClient(
            {
                parent: self.channel(101, megagroup=True),
                discovered_channel: self.channel(102),
                discovered_group: self.channel(103, megagroup=True),
            },
            [message],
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
            mock.patch("builtins.print"),
        ):
            result = await downloader.process_channel(self.direct_args(parent))

        self.assertTrue(result.succeeded)
        accepted = channel_jobs.get_job_for_link(discovered_channel)
        self.assertIsNotNone(accepted)
        assert accepted is not None
        self.assertEqual(accepted["source_type"], "message_discovery")
        self.assertEqual(accepted["target_classification"], "broadcast_channel")
        accepted_group = channel_jobs.get_job_for_link(discovered_group)
        self.assertIsNotNone(accepted_group)
        assert accepted_group is not None
        self.assertEqual(accepted_group["target_classification"], "supergroup")

    async def test_discovered_unvalidated_job_is_never_claimed(self) -> None:
        inserted = channel_jobs.enqueue_channel_job(
            "https://t.me/defensive_discovered_group",
            source_type="message_discovery",
            status="discovered_pending",
        )
        assert inserted.job_id is not None
        channel_jobs.record_job_validation_result(
            inserted.job_id,
            "supergroup",
        )

        claimed = channel_jobs.claim_next_job("worker-1", "account1")

        self.assertIsNone(claimed)

    async def test_repair_is_scoped_idempotent_and_preserves_history(self) -> None:
        batch = "scope_repair_batch"
        group = channel_jobs.import_channel_link(
            "https://t.me/repair_manual_group",
            "new",
        )
        completed = channel_jobs.import_channel_link(
            "https://t.me/repair_completed",
            "new",
        )
        timeout = channel_jobs.import_channel_link(
            "https://t.me/repair_timeout",
            "new",
        )
        discovered = channel_jobs.enqueue_channel_job(
            "https://t.me/repair_discovered_group",
            source_type="message_discovery",
            status="discovered_pending",
        )
        job_ids = [
            group.job_id,
            completed.job_id,
            timeout.job_id,
            discovered.job_id,
        ]
        assert all(job_id is not None for job_id in job_ids)
        for input_order, job_id in enumerate(job_ids, start=1):
            channel_jobs.associate_job_with_batch(
                batch,
                int(job_id),
                input_order,
            )
        channel_jobs.bind_job_entity(
            int(group.job_id),
            "chat",
            201,
            classification="basic_group",
        )
        channel_jobs.exclude_non_channel_job(
            int(group.job_id),
            "basic_group",
        )
        channel_jobs.exclude_non_channel_job(
            int(discovered.job_id),
            "supergroup",
        )
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'fully_completed' WHERE id = ?",
                (completed.job_id,),
            )
            connection.execute(
                """
                UPDATE channel_jobs
                SET status = 'timeout_incomplete', timeout_count = 2,
                    resume_offset_message_id = 500
                WHERE id = ?
                """,
                (timeout.job_id,),
            )
            connection.commit()
        media_database.register_media(
            channel_key="chat:201",
            channel_title="Repair group",
            channel_link="https://t.me/repair_manual_group",
            message_id=1,
            media_type="photo",
            telegram_file_size=10,
            local_filename="repair.jpg",
            local_path=str(self.root / "repair.jpg"),
            file_extension=".jpg",
            cloud_key="telegram-media/repair/photos/repair.jpg",
        )

        first = channel_jobs.repair_manual_input_filter_scope(batch)
        second = channel_jobs.repair_manual_input_filter_scope(batch)

        self.assertEqual(first.manual_batch_jobs_examined, 3)
        self.assertEqual(first.manual_excluded_jobs_restored, 1)
        self.assertEqual(first.discovered_excluded_jobs_unchanged, 1)
        self.assertEqual(first.completed_jobs_unchanged, 1)
        self.assertEqual(first.timeout_jobs_unchanged, 1)
        self.assertEqual(first.media_checkpoint_rows_preserved, 1)
        self.assertEqual(second.manual_excluded_jobs_restored, 0)
        self.assertEqual(
            channel_jobs.get_job(int(group.job_id))["status"],
            "pending_new",
        )
        self.assertEqual(
            channel_jobs.get_job(int(discovered.job_id))["status"],
            "excluded_non_channel",
        )
        self.assertEqual(
            channel_jobs.get_job(int(completed.job_id))["status"],
            "fully_completed",
        )
        timeout_job = channel_jobs.get_job(int(timeout.job_id))
        assert timeout_job is not None
        self.assertEqual(timeout_job["status"], "timeout_incomplete")
        self.assertEqual(timeout_job["timeout_count"], 2)
        self.assertEqual(timeout_job["resume_offset_message_id"], 500)
        self.assertEqual(len(channel_jobs.get_batch_jobs(batch)), 4)
        self.assertIsNotNone(
            media_database.get_media_record("chat:201", 1, "photo")
        )

    async def test_manual_import_reactivates_prior_discovery_exclusion(self) -> None:
        link = "https://t.me/discovered_then_manual_group"
        discovered = channel_jobs.enqueue_channel_job(
            link,
            source_type="message_discovery",
            status="discovered_pending",
        )
        assert discovered.job_id is not None
        channel_jobs.exclude_non_channel_job(
            discovered.job_id,
            "supergroup",
        )

        imported = channel_jobs.import_channel_link(link, "new")
        job = channel_jobs.get_job(int(discovered.job_id))

        assert job is not None
        self.assertEqual(imported.action, "updated")
        self.assertEqual(imported.job_id, discovered.job_id)
        self.assertEqual(job["source_type"], "new_file")
        self.assertEqual(job["status"], "pending_new")

    async def test_batch_import_reactivates_excluded_existing_target(self) -> None:
        link = "https://t.me/excluded_before_batch_import"
        discovered = channel_jobs.enqueue_channel_job(
            link,
            source_type="message_discovery",
            status="discovered_pending",
        )
        assert discovered.job_id is not None
        channel_jobs.exclude_non_channel_job(
            discovered.job_id,
            "supergroup",
        )
        input_path = self.root / "manual_batch.txt"
        input_path.write_text(link + "\n", encoding="utf-8")

        statistics = import_links.import_links_file(
            input_path,
            "new",
            "reactivated_batch",
        )
        job = channel_jobs.get_job(discovered.job_id)

        assert job is not None
        self.assertEqual(statistics.updated, 1)
        self.assertEqual(statistics.total_batch_jobs, 1)
        self.assertEqual(job["source_type"], "new_file")
        self.assertEqual(job["status"], "pending_new")
        self.assertEqual(
            channel_jobs.get_batch_jobs("reactivated_batch")[0]["input_order"],
            1,
        )

    async def test_batch_import_promotes_existing_discovery_to_manual(self) -> None:
        link = "https://t.me/discovered_before_batch_import"
        discovered = channel_jobs.enqueue_channel_job(
            link,
            source_type="message_discovery",
            status="discovered_pending",
        )
        assert discovered.job_id is not None
        channel_jobs.record_job_validation_result(
            discovered.job_id,
            "supergroup",
        )
        input_path = self.root / "promoted_batch.txt"
        input_path.write_text(link + "\n", encoding="utf-8")

        statistics = import_links.import_links_file(
            input_path,
            "new",
            "promoted_batch",
        )
        job = channel_jobs.get_job(discovered.job_id)

        assert job is not None
        self.assertEqual(statistics.updated, 1)
        self.assertEqual(job["source_type"], "new_file")
        self.assertEqual(job["status"], "pending_new")
        claimed = channel_jobs.claim_next_job(
            "worker-1",
            "account1",
            batch_name="promoted_batch",
        )
        self.assertIsNotNone(claimed)

    async def test_manual_batch_export_includes_group(self) -> None:
        batch = "manual_group_export"
        group = channel_jobs.import_channel_link(
            "https://t.me/export_manual_group",
            "new",
        )
        discovered = channel_jobs.enqueue_validated_discovered_links_batch(
            [
                (
                    "https://t.me/export_discovered_channel",
                    1,
                    "channel",
                    301,
                    "Discovered",
                )
            ],
            source_channel_link="https://t.me/source",
        )
        assert group.job_id is not None and discovered.inserted == 1
        discovered_job = channel_jobs.get_job_for_link(
            "https://t.me/export_discovered_channel"
        )
        assert discovered_job is not None
        channel_jobs.record_job_validation_result(
            group.job_id,
            "supergroup",
        )
        channel_jobs.associate_job_with_batch(batch, group.job_id, 1)
        channel_jobs.associate_job_with_batch(
            batch,
            int(discovered_job["id"]),
            2,
        )

        export_lists.export_batch_lists(batch, self.root / "exports")
        pending = (
            self.root / "exports" / batch / "pending.txt"
        ).read_text(encoding="utf-8").splitlines()

        self.assertEqual(
            pending,
            [
                "https://t.me/export_manual_group",
                "https://t.me/export_discovered_channel",
            ],
        )


if __name__ == "__main__":
    unittest.main()
