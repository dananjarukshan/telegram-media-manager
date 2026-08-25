from __future__ import annotations

import argparse
import asyncio
import os
import tempfile
import unittest
from datetime import datetime, timedelta, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from . import _bootstrap
except ImportError:
    import _bootstrap

for env_name, env_value in {
    "TELEGRAM_API_ID": "1",
    "TELEGRAM_API_HASH": "offline",
    "B2_KEY_ID": "offline",
    "B2_APPLICATION_KEY": "offline",
    "B2_BUCKET_NAME": "offline",
    "B2_ENDPOINT_URL": "https://example.invalid",
    "B2_REGION": "offline",
}.items():
    os.environ.setdefault(env_name, env_value)

from telethon.errors import (
    ChannelsTooMuchError,
    FloodWaitError,
    InviteHashExpiredError,
    InviteHashInvalidError,
    InviteRequestSentError,
    UserAlreadyParticipantError,
)

import channel_jobs
import discovered_targets
import export_lists
import link_database
import render_worker
import worker
from channel_validator import ChannelValidationResult


def telegram_object(type_name: str, **values: object) -> object:
    result = type(type_name, (), {})()
    for name, value in values.items():
        setattr(result, name, value)
    return result


def channel(entity_id: int, *, megagroup: bool = False, left: bool | None = None):
    return telegram_object(
        "Channel",
        id=entity_id,
        title=f"Target {entity_id}",
        broadcast=not megagroup,
        megagroup=megagroup,
        left=left,
    )


def result_for(link: str, entity: object | None, classification: str):
    return ChannelValidationResult(
        classification == "broadcast_channel",
        classification,
        "chat" if classification == "basic_group" else (
            "user" if classification in {"bot", "user"} else "channel"
        ),
        getattr(entity, "id", None),
        getattr(entity, "title", None),
        link,
        None,
        entity,
    )


class FakeClient:
    def __init__(self) -> None:
        self.public: dict[str, object] = {}
        self.invites: dict[str, list[object]] = {}
        self.readable: dict[int, bool] = {}
        self.join_outcomes: list[object] = []
        self.import_outcomes: list[object] = []
        self.join_calls = 0
        self.import_calls = 0
        self.check_calls = 0
        self.active_joins = 0
        self.maximum_active_joins = 0
        self.join_gate: asyncio.Event | None = None

    async def get_entity(self, link: str) -> object:
        value = self.public[link]
        if isinstance(value, BaseException):
            raise value
        return value

    async def get_messages(self, entity: object, *, limit: int) -> list[object]:
        del limit
        if not self.readable.get(int(getattr(entity, "id", -1)), False):
            raise ValueError("history unavailable")
        return []

    @staticmethod
    def _take(values: list[object], default: object) -> object:
        return values.pop(0) if values else default

    async def __call__(self, request: object) -> object:
        request_name = type(request).__name__
        if request_name == "CheckChatInviteRequest":
            self.check_calls += 1
            values = self.invites[str(getattr(request, "hash"))]
            value = self._take(values, values[-1] if values else None)
        elif request_name == "ImportChatInviteRequest":
            self.import_calls += 1
            value = self._take(self.import_outcomes, SimpleNamespace(chats=[]))
        elif request_name == "JoinChannelRequest":
            self.join_calls += 1
            self.active_joins += 1
            self.maximum_active_joins = max(
                self.maximum_active_joins, self.active_joins
            )
            try:
                if self.join_gate is not None:
                    await self.join_gate.wait()
                value = self._take(self.join_outcomes, SimpleNamespace())
            finally:
                self.active_joins -= 1
        else:
            raise AssertionError(request_name)
        if isinstance(value, BaseException):
            raise value
        return value


class DiscoveredTargetTests(unittest.IsolatedAsyncioTestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.database_patch = mock.patch.object(
            link_database, "LINK_DATABASE_PATH", self.root / "telegram_links.db"
        )
        self.database_patch.start()
        link_database.initialize_database()
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)

    def tearDown(self) -> None:
        self.database_patch.stop()
        self.temporary.cleanup()

    def target(self, target_id: int) -> dict[str, object]:
        connection = link_database.connect_database()
        try:
            row = connection.execute(
                "SELECT * FROM discovered_targets WHERE id = ?", (target_id,)
            ).fetchone()
            assert row is not None
            return dict(row)
        finally:
            connection.close()

    def record(
        self,
        link: str,
        classification: str = "broadcast_channel",
        **kwargs: object,
    ) -> discovered_targets.DiscoveryRecordResult:
        value = discovered_targets.record_discovered_target(
            link, classification, **kwargs
        )
        assert value is not None
        return value

    async def process(self, client: FakeClient, **kwargs: object):
        return await discovered_targets.process_next_join_target(
            client,
            auto_join=True,
            cooldown_seconds=float(kwargs.get("cooldown_seconds", 0)),
            recheck_hours=float(kwargs.get("recheck_hours", 6)),
            now=kwargs.get("now"),
        )

    async def test_01_public_broadcast_discovered(self) -> None:
        link = "https://t.me/public_broadcast"
        entity = channel(101)
        client = FakeClient()
        client.readable[101] = True
        record = await discovered_targets.persist_discovery_validation(
            client,
            result_for(link, entity, "broadcast_channel"),
            discovered_from_job=7,
            discovered_from_message_id=11,
            auto_join=True,
        )
        assert record is not None
        self.assertIsNotNone(record.scrape_job_id)

    async def test_02_public_supergroup_discovered(self) -> None:
        link = "https://t.me/public_supergroup"
        entity = channel(102, megagroup=True)
        client = FakeClient()
        client.readable[102] = True
        record = await discovered_targets.persist_discovery_validation(
            client,
            result_for(link, entity, "supergroup"),
            discovered_from_job=None,
            discovered_from_message_id=12,
            auto_join=True,
        )
        assert record is not None
        self.assertEqual(self.target(record.target_id)["join_status"], "readable_without_join")

    async def test_03_private_invite_discovered_without_scrape_job(self) -> None:
        record = self.record(
            "https://t.me/+PrivateInvite",
            "supergroup",
            entity_type="channel",
            join_status="join_queued",
        )
        self.assertIsNone(record.scrape_job_id)
        self.assertEqual(self.target(record.target_id)["join_status"], "join_queued")

    async def test_04_bot_and_user_are_rejected(self) -> None:
        client = FakeClient()
        for offset, classification in enumerate(("bot", "user"), start=1):
            link = f"https://t.me/rejected_{classification}"
            record = await discovered_targets.persist_discovery_validation(
                client,
                result_for(link, telegram_object("User", id=offset), classification),
                discovered_from_job=None,
                discovered_from_message_id=offset,
                auto_join=True,
            )
            assert record is not None
            self.assertFalse(record.accepted)
            self.assertIsNone(record.scrape_job_id)

    async def test_05_normalized_link_dedupe(self) -> None:
        first = self.record("https://t.me/DedupeTarget/123")
        second = self.record("telegram.me/dedupetarget")
        self.assertEqual(first.target_id, second.target_id)
        self.assertFalse(second.inserted)

    async def test_06_entity_id_dedupe(self) -> None:
        first = self.record(
            "https://t.me/first_entity", entity_type="channel", entity_id=600
        )
        second = self.record(
            "https://t.me/second_entity", entity_type="channel", entity_id=600
        )
        self.assertEqual(first.target_id, second.target_id)
        self.assertTrue(second.entity_duplicate)

    async def test_07_readable_target_does_not_join(self) -> None:
        link = "https://t.me/readable_target"
        entity = channel(107)
        client = FakeClient()
        client.readable[107] = True
        await discovered_targets.persist_discovery_validation(
            client,
            result_for(link, entity, "broadcast_channel"),
            discovered_from_job=None,
            discovered_from_message_id=7,
            auto_join=True,
        )
        self.assertEqual(client.join_calls, 0)

    async def test_08_successful_join_channel_request(self) -> None:
        link = "https://t.me/join_public"
        record = self.record(
            link, entity_type="channel", entity_id=108, join_status="join_queued"
        )
        client = FakeClient()
        client.public[link] = channel(108)
        outcome = await self.process(client)
        self.assertEqual(outcome.status, "joined")
        self.assertEqual(client.join_calls, 1)
        self.assertIsNotNone(self.target(record.target_id)["scrape_job_id"])

    async def test_09_successful_import_chat_invite(self) -> None:
        link = "https://t.me/+ImportInvite"
        record = self.record(link, "supergroup", join_status="join_queued")
        client = FakeClient()
        client.invites["ImportInvite"] = [
            telegram_object(
                "ChatInvite", title="Private", broadcast=False,
                megagroup=True, channel=True, subscription_pricing=None,
            )
        ]
        client.import_outcomes = [SimpleNamespace(chats=[channel(109, megagroup=True)])]
        outcome = await self.process(client)
        self.assertEqual(outcome.status, "joined")
        self.assertEqual(client.import_calls, 1)
        self.assertIsNotNone(self.target(record.target_id)["scrape_job_id"])

    async def test_10_already_participant_is_accessible(self) -> None:
        link = "https://t.me/already_public"
        record = self.record(
            link, entity_type="channel", entity_id=110, join_status="join_queued"
        )
        client = FakeClient()
        client.public[link] = channel(110)
        client.join_outcomes = [UserAlreadyParticipantError(None)]
        outcome = await self.process(client)
        self.assertEqual(outcome.status, "already_member")
        self.assertIsNotNone(self.target(record.target_id)["scrape_job_id"])

    async def test_11_invite_request_sent_becomes_pending(self) -> None:
        link = "https://t.me/+ApprovalInvite"
        record = self.record(link, "supergroup", join_status="join_queued")
        client = FakeClient()
        client.invites["ApprovalInvite"] = [
            telegram_object(
                "ChatInvite", title="Approval", broadcast=False,
                megagroup=True, channel=True, subscription_pricing=None,
            )
        ]
        client.import_outcomes = [InviteRequestSentError(None)]
        outcome = await self.process(client)
        row = self.target(record.target_id)
        self.assertEqual(outcome.status, "join_request_pending")
        self.assertIsNotNone(row["requested_at"])
        self.assertEqual(client.import_calls, 1)

    async def test_12_pending_request_does_not_block_due_join(self) -> None:
        pending = self.record(
            "https://t.me/+StillPending",
            "supergroup",
            join_status="join_request_pending",
        )
        future = (datetime.now(timezone.utc) + timedelta(hours=6)).isoformat()
        discovered_targets.update_join_status(
            pending.target_id, "join_request_pending", next_check_at=future
        )
        link = "https://t.me/next_public"
        self.record(link, entity_type="channel", entity_id=112, join_status="join_queued")
        client = FakeClient()
        client.public[link] = channel(112)
        outcome = await self.process(client)
        self.assertEqual(outcome.status, "joined")

    async def test_13_approved_later_queues_scrape(self) -> None:
        link = "https://t.me/+LaterApproval"
        record = self.record(link, "supergroup", join_status="join_request_pending")
        utc = datetime.now(timezone.utc).isoformat()
        discovered_targets.update_join_status(
            record.target_id,
            "join_request_pending",
            requested_at=utc,
            next_check_at=utc,
        )
        entity = channel(113, megagroup=True)
        client = FakeClient()
        client.invites["LaterApproval"] = [telegram_object("ChatInviteAlready", chat=entity)]
        outcome = await self.process(client)
        self.assertEqual(outcome.status, "joined_after_approval")
        self.assertIsNotNone(outcome.scrape_job_id)

    async def test_14_expired_invite_is_terminal(self) -> None:
        record = self.record(
            "https://t.me/+ExpiredInvite", "supergroup", join_status="join_queued"
        )
        client = FakeClient()
        client.invites["ExpiredInvite"] = [InviteHashExpiredError(None)]
        await self.process(client)
        self.assertEqual(self.target(record.target_id)["join_status"], "invite_expired")

    async def test_15_invalid_invite_is_terminal(self) -> None:
        record = self.record(
            "https://t.me/+InvalidInvite", "supergroup", join_status="join_queued"
        )
        client = FakeClient()
        client.invites["InvalidInvite"] = [InviteHashInvalidError(None)]
        await self.process(client)
        self.assertEqual(self.target(record.target_id)["join_status"], "invite_invalid")

    async def test_16_membership_limit_is_terminal(self) -> None:
        link = "https://t.me/member_limit"
        record = self.record(
            link, entity_type="channel", entity_id=116, join_status="join_queued"
        )
        client = FakeClient()
        client.public[link] = channel(116)
        client.join_outcomes = [ChannelsTooMuchError(None)]
        await self.process(client)
        self.assertEqual(self.target(record.target_id)["join_status"], "membership_limit")

    async def test_17_flood_wait_is_persisted(self) -> None:
        link = "https://t.me/flood_wait"
        record = self.record(
            link, entity_type="channel", entity_id=117, join_status="join_queued"
        )
        client = FakeClient()
        client.public[link] = channel(117)
        client.join_outcomes = [FloodWaitError(None, capture=120)]
        before = datetime.now(timezone.utc)
        await self.process(client)
        row = self.target(record.target_id)
        self.assertEqual(row["join_status"], "join_queued")
        self.assertGreaterEqual(datetime.fromisoformat(str(row["next_join_attempt_at"])), before + timedelta(seconds=119))

    async def test_18_global_join_cooldown_defers_second_target(self) -> None:
        first_link = "https://t.me/cooldown_first"
        second_link = "https://t.me/cooldown_second"
        self.record(first_link, entity_type="channel", entity_id=118, join_status="join_queued")
        self.record(second_link, entity_type="channel", entity_id=119, join_status="join_queued")
        client = FakeClient()
        client.public = {first_link: channel(118), second_link: channel(119)}
        await self.process(client, cooldown_seconds=90)
        outcome = await self.process(client, cooldown_seconds=90)
        self.assertFalse(outcome.worked)

    async def test_19_only_one_join_runs_at_a_time(self) -> None:
        links = ("https://t.me/serial_join_one", "https://t.me/serial_join_two")
        client = FakeClient()
        for offset, link in enumerate(links, start=190):
            self.record(link, entity_type="channel", entity_id=offset, join_status="join_queued")
            client.public[link] = channel(offset)
        client.join_gate = asyncio.Event()
        first = asyncio.create_task(self.process(client))
        await asyncio.sleep(0)
        second = asyncio.create_task(self.process(client))
        await asyncio.sleep(0)
        client.join_gate.set()
        await asyncio.gather(first, second)
        self.assertEqual(client.maximum_active_joins, 1)

    async def test_20_worker_claims_one_discovered_target_per_call(self) -> None:
        ids = []
        for offset in (201, 202):
            record = self.record(
                f"https://t.me/scrape_{offset}",
                entity_type="channel", entity_id=offset,
                join_status="readable_without_join",
            )
            ids.append(discovered_targets.mark_target_accessible(
                record.target_id, "readable_without_join",
                entity_type="channel", entity_id=offset,
            ))
        claimed = channel_jobs.claim_next_job(
            "worker-1", "account1", discovered_only=True
        )
        assert claimed is not None
        self.assertEqual(int(claimed["id"]), ids[0])
        self.assertEqual(str(channel_jobs.get_job(ids[1])["status"]), "discovered_pending")

    async def test_21_discovered_scrape_job_is_not_duplicated(self) -> None:
        record = self.record(
            "https://t.me/one_scrape_job",
            entity_type="channel", entity_id=121,
            join_status="readable_without_join",
        )
        first = discovered_targets.mark_target_accessible(
            record.target_id, "readable_without_join",
            entity_type="channel", entity_id=121,
        )
        second = discovered_targets.mark_target_accessible(
            record.target_id, "already_member",
            entity_type="channel", entity_id=121,
        )
        self.assertEqual(first, second)

    async def test_22_newly_find_export_preserves_first_order(self) -> None:
        self.record("https://t.me/zulu_discovered")
        self.record("https://t.me/alpha_discovered")
        export_lists.export_all_lists(self.root / "exports")
        lines = (self.root / "exports" / "newly_find_links.txt").read_text(encoding="utf-8").splitlines()
        self.assertEqual(lines, ["https://t.me/zulu_discovered", "https://t.me/alpha_discovered"])

    async def test_23_newly_scraped_export(self) -> None:
        record = self.record("https://t.me/scraped_discovered", entity_type="channel", entity_id=123)
        job_id = discovered_targets.mark_target_accessible(record.target_id, "readable_without_join", entity_type="channel", entity_id=123)
        connection = link_database.connect_database()
        try:
            connection.execute("UPDATE channel_jobs SET status = 'fully_completed' WHERE id = ?", (job_id,))
            connection.commit()
        finally:
            connection.close()
        export_lists.export_all_lists(self.root / "exports")
        self.assertEqual((self.root / "exports" / "newly_scraped_links.txt").read_text(encoding="utf-8").splitlines(), ["https://t.me/scraped_discovered"])

    async def test_24_joined_and_scraped_export(self) -> None:
        record = self.record("https://t.me/joined_scraped", entity_type="channel", entity_id=124)
        job_id = discovered_targets.mark_target_accessible(record.target_id, "joined", entity_type="channel", entity_id=124, joined_at=datetime.now(timezone.utc).isoformat(), auto_joined=True)
        connection = link_database.connect_database()
        try:
            connection.execute("UPDATE channel_jobs SET status = 'verified_completed' WHERE id = ?", (job_id,))
            connection.commit()
        finally:
            connection.close()
        export_lists.export_all_lists(self.root / "exports")
        self.assertEqual((self.root / "exports" / "joined_and_scraped_links.txt").read_text(encoding="utf-8").splitlines(), ["https://t.me/joined_scraped"])

    async def test_25_pending_join_export(self) -> None:
        self.record("https://t.me/+PendingExport", "supergroup", join_status="join_request_pending")
        export_lists.export_all_lists(self.root / "exports")
        self.assertEqual((self.root / "exports" / "pending_join_request_links.txt").read_text(encoding="utf-8").splitlines(), ["https://t.me/+PendingExport"])

    async def test_26_could_not_join_export_has_reason(self) -> None:
        record = self.record("https://t.me/+FailureExport", "supergroup", join_status="join_queued")
        discovered_targets.update_join_status(record.target_id, "invite_expired", error="InviteHashExpiredError")
        export_lists.export_all_lists(self.root / "exports")
        self.assertEqual((self.root / "exports" / "could_not_join_links.txt").read_text(encoding="utf-8").splitlines(), ["https://t.me/+FailureExport\tInviteHashExpiredError"])

    async def test_27_legacy_discovery_exports_without_state_reset(self) -> None:
        imported = channel_jobs.enqueue_validated_discovered_links_batch(
            [("https://t.me/legacy_discovered", 27, "channel", 127, "Legacy")],
            source_channel_link="https://t.me/source_legacy",
        )
        self.assertEqual(imported.inserted, 1)
        job = channel_jobs.get_job_for_link("https://t.me/legacy_discovered")
        assert job is not None
        connection = link_database.connect_database()
        try:
            connection.execute("UPDATE channel_jobs SET status = 'timeout_incomplete' WHERE id = ?", (job["id"],))
            connection.commit()
        finally:
            connection.close()
        export_lists.export_all_lists(self.root / "exports")
        self.assertEqual(channel_jobs.get_job(int(job["id"]))["status"], "timeout_incomplete")

    async def test_28_pending_state_survives_repeated_migration(self) -> None:
        record = self.record("https://t.me/+ResumePending", "supergroup", join_status="join_request_pending")
        requested = datetime.now(timezone.utc).isoformat()
        discovered_targets.update_join_status(record.target_id, "join_request_pending", requested_at=requested, next_check_at=requested)
        channel_jobs.migrate_channel_jobs_database(backup_existing=False)
        row = self.target(record.target_id)
        self.assertEqual(row["join_status"], "join_request_pending")
        self.assertEqual(row["requested_at"], requested)

    async def test_29_render_defaults_and_discovered_worker_scope(self) -> None:
        run_mode, _ = render_worker.validate_local_configuration({"RUN_MODE": "idle"})
        self.assertEqual(run_mode, "idle")
        args = render_worker.build_worker_arguments("main_batch")
        self.assertTrue(args.enable_discovery_service)

    async def test_30_discovery_stats_do_not_contain_links(self) -> None:
        self.record("https://t.me/statistics_target")
        statistics = discovered_targets.get_discovered_target_statistics()
        self.assertEqual(statistics["discovered_total"], 1)
        self.assertNotIn("https://", repr(statistics))

    async def test_31_interrupted_join_is_not_resubmitted_on_resume(self) -> None:
        record = self.record(
            "https://t.me/interrupted_join",
            entity_type="channel",
            entity_id=131,
            join_status="joining",
        )
        self.assertEqual(
            discovered_targets.recover_interrupted_join_attempts(), 1
        )
        row = self.target(record.target_id)
        self.assertEqual(row["join_status"], "inaccessible")
        client = FakeClient()
        client.public["https://t.me/interrupted_join"] = channel(131)
        outcome = await self.process(client)
        self.assertFalse(outcome.worked)
        self.assertEqual(client.join_calls, 0)


if __name__ == "__main__":
    unittest.main()
