from __future__ import annotations

import argparse
import os
import sqlite3
import tempfile
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

from botocore.exceptions import EndpointConnectionError

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_discovery_validation.py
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
import discovered_targets
import export_lists
import link_database
import telegram_cloud_downloader as downloader


def telegram_object(type_name: str, **attributes: object) -> object:
    value = type(type_name, (), {})()
    for name, attribute in attributes.items():
        setattr(value, name, attribute)
    return value


class FakeTelegramClient:
    def __init__(
        self,
        *,
        public: dict[str, object] | None = None,
        invites: dict[str, object] | None = None,
    ) -> None:
        self.public = public or {}
        self.invites = invites or {}
        self.entity_calls: list[str] = []
        self.invite_calls: list[str] = []

    @staticmethod
    def _next(value: object) -> object:
        if isinstance(value, list):
            if not value:
                raise AssertionError("No mocked Telegram result remains.")
            return value.pop(0)
        return value

    async def get_entity(self, link: str) -> object:
        self.entity_calls.append(link)
        if link not in self.public:
            raise AssertionError(f"Unexpected public resolution: {link}")
        result = self._next(self.public[link])
        if isinstance(result, BaseException):
            raise result
        return result

    async def __call__(self, request: object) -> object:
        invite_hash = str(getattr(request, "hash"))
        self.invite_calls.append(invite_hash)
        if invite_hash not in self.invites:
            raise AssertionError(f"Unexpected invite inspection: {invite_hash}")
        result = self._next(self.invites[invite_hash])
        if isinstance(result, BaseException):
            raise result
        return result

    async def get_messages(self, entity: object, *, limit: int) -> list[object]:
        del entity, limit
        return []


class DiscoveryValidationTests(unittest.IsolatedAsyncioTestCase):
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
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        downloader._DISCOVERY_CLASSIFICATION_CACHE.clear()
        self.context = downloader.ChannelContext(
            channel_key="channel:1",
            channel_title="Source",
            channel_link="https://t.me/source_channel",
            safe_channel_name="Source",
            photos_folder=self.root / "photos",
            videos_folder=self.root / "videos",
        )

    def tearDown(self) -> None:
        downloader._DISCOVERY_CLASSIFICATION_CACHE.clear()
        self.database_patch.stop()
        self.temporary_directory.cleanup()

    def channel(self, entity_id: int, *, megagroup: bool = False) -> object:
        return telegram_object(
            "Channel",
            id=entity_id,
            title=f"Channel {entity_id}",
            broadcast=not megagroup,
            megagroup=megagroup,
        )

    def args(
        self,
        client: FakeTelegramClient,
        discoveries: list[tuple[str, int]],
    ) -> argparse.Namespace:
        return argparse.Namespace(
            dry_run=False,
            channel_deadline=None,
            _telegram_client=client,
            _discovered_link_buffer=list(discoveries),
        )

    async def flush(
        self,
        client: FakeTelegramClient,
        discoveries: list[tuple[str, int]],
    ) -> tuple[argparse.Namespace, downloader.RunStats]:
        args = self.args(client, discoveries)
        stats = downloader.RunStats()
        await downloader._flush_discovered_links(args, self.context, stats)
        return args, stats

    def job_count(self) -> int:
        with link_database.connect_database() as connection:
            return int(
                connection.execute(
                    "SELECT COUNT(*) FROM channel_jobs"
                ).fetchone()[0]
            )

    async def test_public_broadcast_channel_is_accepted(self) -> None:
        link = "https://t.me/public_broadcast"
        client = FakeTelegramClient(public={link: self.channel(101)})

        _, stats = await self.flush(client, [(link, 10)])

        job = channel_jobs.get_job_for_link(link)
        assert job is not None
        self.assertEqual(job["status"], "discovered_pending")
        self.assertEqual(job["source_type"], "message_discovery")
        self.assertEqual(job["entity_type"], "channel")
        self.assertEqual(job["entity_id"], 101)
        self.assertEqual(job["discovery_classification"], "broadcast_channel")
        self.assertEqual(stats.broadcast_channels_accepted, 1)

    async def test_public_supergroup_is_accepted(self) -> None:
        link = "https://t.me/public_supergroup"
        client = FakeTelegramClient(
            public={link: self.channel(102, megagroup=True)}
        )

        _, stats = await self.flush(client, [(link, 11)])

        self.assertIsNotNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.supergroups_accepted, 1)

    async def test_basic_group_is_accepted(self) -> None:
        link = "https://t.me/basic_group_link"
        group = telegram_object("Chat", id=103, title="Basic group")

        _, stats = await self.flush(
            FakeTelegramClient(public={link: group}),
            [(link, 12)],
        )

        self.assertIsNotNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.basic_groups_accepted, 1)

    async def test_bot_is_rejected_from_entity_metadata(self) -> None:
        link = "https://t.me/name_without_bot_suffix"
        bot = telegram_object("User", id=104, username="helper", bot=True)

        _, stats = await self.flush(
            FakeTelegramClient(public={link: bot}),
            [(link, 13)],
        )

        self.assertIsNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.bots_rejected, 1)

    async def test_normal_user_is_rejected(self) -> None:
        link = "https://t.me/normal_profile"
        user = telegram_object("User", id=105, username="person", bot=False)

        _, stats = await self.flush(
            FakeTelegramClient(public={link: user}),
            [(link, 14)],
        )

        self.assertIsNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.users_rejected, 1)

    async def test_public_post_link_is_normalized_then_accepted(self) -> None:
        root = "https://t.me/post_channel"
        client = FakeTelegramClient(public={root: self.channel(106)})

        await self.flush(client, [(root + "/12345", 15)])

        self.assertIsNotNone(channel_jobs.get_job_for_link(root))
        self.assertEqual(client.entity_calls, [root])

    async def test_root_and_post_url_create_one_job(self) -> None:
        root = "https://t.me/one_channel"
        client = FakeTelegramClient(public={root: self.channel(107)})

        await self.flush(client, [(root, 16), (root + "/99", 17)])

        self.assertEqual(self.job_count(), 1)
        self.assertEqual(client.entity_calls, [root])

    async def test_different_link_for_existing_entity_is_an_alias(self) -> None:
        existing_link = "https://t.me/existing_identity"
        duplicate_link = "https://t.me/renamed_identity"
        existing = channel_jobs.import_channel_link(existing_link, "new")
        assert existing.job_id is not None
        channel_jobs.bind_job_entity(existing.job_id, "channel", 108)
        client = FakeTelegramClient(
            public={duplicate_link: self.channel(108)}
        )

        _, stats = await self.flush(client, [(duplicate_link, 18)])

        self.assertEqual(self.job_count(), 1)
        self.assertEqual(stats.entity_duplicate_channels_skipped, 0)
        duplicate = channel_jobs.get_job_for_link(duplicate_link)
        assert duplicate is not None
        self.assertEqual(duplicate["id"], existing.job_id)

    async def test_existing_completed_channel_is_not_resolved_or_reset(self) -> None:
        link = "https://t.me/already_completed"
        imported = channel_jobs.import_channel_link(link, "new")
        assert imported.job_id is not None
        with link_database.connect_database() as connection:
            connection.execute(
                "UPDATE channel_jobs SET status = 'fully_completed' WHERE id = ?",
                (imported.job_id,),
            )
            connection.commit()
        client = FakeTelegramClient()

        _, stats = await self.flush(client, [(link + "/55", 19)])

        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(job["status"], "fully_completed")
        self.assertEqual(client.entity_calls, [link])
        self.assertEqual(stats.already_known_links_skipped, 0)

    async def test_existing_pending_channel_is_not_resolved_or_reset(self) -> None:
        link = "https://t.me/already_pending"
        imported = channel_jobs.import_channel_link(link, "new")
        assert imported.job_id is not None
        client = FakeTelegramClient()

        _, stats = await self.flush(client, [(link, 20)])

        job = channel_jobs.get_job(imported.job_id)
        assert job is not None
        self.assertEqual(job["status"], "pending_new")
        self.assertEqual(client.entity_calls, [link])
        self.assertEqual(stats.already_known_links_skipped, 0)

    async def test_private_invite_confirmed_broadcast_waits_for_join(
        self,
    ) -> None:
        link = "https://t.me/+BroadcastInvite"
        invite = telegram_object(
            "ChatInvite",
            title="Private broadcast",
            broadcast=True,
            megagroup=False,
        )
        client = FakeTelegramClient(invites={"BroadcastInvite": invite})

        await self.flush(client, [(link, 21)])

        self.assertIsNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(
            discovered_targets.get_discovery_export_lines("newly_find"),
            [link],
        )
        self.assertEqual(client.invite_calls, ["BroadcastInvite"])
        self.assertEqual(client.entity_calls, [])

    async def test_private_invite_confirmed_supergroup_is_accepted(self) -> None:
        link = "https://t.me/joinchat/SupergroupInvite"
        invite = telegram_object(
            "ChatInvite",
            title="Private group",
            broadcast=False,
            megagroup=True,
        )

        _, stats = await self.flush(
            FakeTelegramClient(invites={"SupergroupInvite": invite}),
            [(link, 22)],
        )

        self.assertIsNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.supergroups_accepted, 1)
        self.assertEqual(
            discovered_targets.get_discovery_export_lines("newly_find"),
            [link],
        )

    async def test_private_invite_unknown_type_is_not_queued(self) -> None:
        link = "https://t.me/+UnknownInvite"
        invite = telegram_object(
            "ChatInvite",
            title="Unknown",
            broadcast=False,
            megagroup=False,
        )

        _, stats = await self.flush(
            FakeTelegramClient(invites={"UnknownInvite": invite}),
            [(link, 23)],
        )

        self.assertIsNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(stats.unresolved_invalid_candidates, 1)

    async def test_service_link_is_rejected_before_remote_resolution(self) -> None:
        message = SimpleNamespace(
            message="Try https://t.me/addstickers/NotAChannel",
            entities=[],
            buttons=None,
            reply_markup=None,
        )

        links = downloader.extract_telegram_links_from_message(message)

        self.assertEqual(links, [])
        self.assertEqual(links.service_links_rejected, 1)
        self.assertEqual(links.invalid_candidates, 0)

    async def test_private_c_link_and_unrelated_web_url_are_ignored(self) -> None:
        message = SimpleNamespace(
            message=(
                "https://t.me/c/123456/99 "
                "https://example.com/not-telegram"
            ),
            entities=[],
            buttons=None,
            reply_markup=None,
        )

        links = downloader.extract_telegram_links_from_message(message)

        self.assertEqual(links, [])
        self.assertEqual(links.service_links_rejected, 1)
        self.assertEqual(links.candidates_found, 1)

    async def test_repeated_accepted_target_is_resolved_once(self) -> None:
        link = "https://t.me/repeated_group"
        group = self.channel(109, megagroup=True)
        client = FakeTelegramClient(public={link: group})
        args = self.args(client, [(link, number) for number in range(100)])
        stats = downloader.RunStats()

        await downloader._flush_discovered_links(args, self.context, stats)
        args._discovered_link_buffer.extend(
            (link, number) for number in range(100, 200)
        )
        await downloader._flush_discovered_links(args, self.context, stats)

        self.assertEqual(client.entity_calls, [link])
        self.assertEqual(stats.supergroups_accepted, 1)

    async def test_sqlite_link_check_happens_before_remote_resolution(self) -> None:
        link = "https://t.me/ordered_validation"
        calls: list[str] = []
        real_known = downloader.get_known_discovered_links
        real_record = discovered_targets.record_discovered_target

        def known(links: list[str]) -> set[str]:
            calls.append("sqlite-link-check")
            return real_known(links)

        async def get_entity(value: str) -> object:
            calls.append("telegram-resolution")
            return self.channel(110)

        def record(*args: object, **kwargs: object) -> object:
            calls.append("sqlite-insert")
            return real_record(*args, **kwargs)

        client = FakeTelegramClient(public={link: self.channel(110)})
        client.get_entity = get_entity  # type: ignore[method-assign]
        with (
            mock.patch.object(downloader, "get_known_discovered_links", known),
            mock.patch.object(
                discovered_targets,
                "record_discovered_target",
                record,
            ),
        ):
            await self.flush(client, [(link, 24)])

        self.assertEqual(
            calls,
            ["sqlite-link-check", "telegram-resolution", "sqlite-insert"],
        )

    async def test_transient_failure_is_retried_not_cached_as_rejection(
        self,
    ) -> None:
        link = "https://t.me/transient_channel"
        client = FakeTelegramClient(
            public={
                link: [
                    EndpointConnectionError(
                        endpoint_url="https://example.invalid"
                    ),
                    self.channel(111),
                ]
            }
        )

        with (
            mock.patch.object(
                downloader,
                "_wait_for_network_retry",
                new=mock.AsyncMock(return_value=True),
            ),
            mock.patch("builtins.print"),
        ):
            await self.flush(client, [(link, 25)])

        self.assertEqual(client.entity_calls, [link, link])
        self.assertIsNotNone(channel_jobs.get_job_for_link(link))
        self.assertEqual(
            downloader._DISCOVERY_CLASSIFICATION_CACHE[link].classification,
            "broadcast_channel",
        )

    async def test_no_sqlite_transaction_spans_remote_resolution(self) -> None:
        link = "https://t.me/no_open_transaction"

        async def get_entity(value: str) -> object:
            connection = sqlite3.connect(self.database_path, timeout=0.1)
            try:
                connection.execute("BEGIN IMMEDIATE")
                connection.rollback()
            finally:
                connection.close()
            return self.channel(112)

        client = FakeTelegramClient(public={link: self.channel(112)})
        client.get_entity = get_entity  # type: ignore[method-assign]

        await self.flush(client, [(link, 26)])

        self.assertIsNotNone(channel_jobs.get_job_for_link(link))

    async def test_discovered_export_contains_only_validated_broadcasts(self) -> None:
        accepted = "https://t.me/exported_broadcast"
        unvalidated = "https://t.me/unvalidated_target"
        await self.flush(
            FakeTelegramClient(public={accepted: self.channel(113)}),
            [(accepted, 27)],
        )
        channel_jobs.enqueue_channel_job(
            unvalidated,
            source_type="message_discovery",
            source_channel_link=self.context.channel_link,
            source_message_id=28,
        )

        export_lists.export_all_lists(self.root / "exports")
        exported = (
            self.root / "exports" / "discovered_telegram_links.txt"
        ).read_text(encoding="utf-8").splitlines()

        self.assertEqual(exported, [accepted])


if __name__ == "__main__":
    unittest.main()
