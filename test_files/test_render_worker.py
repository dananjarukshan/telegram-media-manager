from __future__ import annotations

import argparse
import asyncio
import io
import json
import os
import subprocess
import sys
import tempfile
import threading
import unittest
from pathlib import Path
from types import SimpleNamespace
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_render_worker.py
    import _bootstrap


import render_worker
import worker


class RenderWorkerTests(unittest.TestCase):
    def setUp(self) -> None:
        self.temporary = tempfile.TemporaryDirectory()
        self.root = Path(self.temporary.name)
        self.environment = {
            "RUN_MODE": "full",
            "BATCH_NAME": "main_batch",
            "DATA_DIR": str(self.root / "data"),
            "SESSION_DIR": str(self.root / "sessions"),
            "ACCOUNT1_SESSION_PATH": "",
            "SESSION_PATH": "",
            "TEMP_DIR": str(self.root / "temp"),
            "EXPORT_DIR": str(self.root / "exports"),
            "LOG_DIR": str(self.root / "logs"),
            "INPUT_DIR": str(self.root / "input"),
            "MIN_FREE_DISK_GB": "5",
            "TELEGRAM_API_ID": "100001",
            "TELEGRAM_API_HASH": "offline-api-hash",
            "B2_KEY_ID": "offline-key-id",
            "B2_APPLICATION_KEY": "offline-application-key",
            "B2_BUCKET_NAME": "offline-bucket",
            "B2_ENDPOINT_URL": "https://example.invalid",
            "B2_REGION": "offline-region",
        }

    def tearDown(self) -> None:
        self.temporary.cleanup()

    def test_idle_mode_creates_directories_without_network_calls(self) -> None:
        environment = dict(self.environment, RUN_MODE="idle")
        output = io.StringIO()
        with (
            mock.patch.dict(os.environ, environment, clear=False),
            mock.patch.object(render_worker, "install_signal_handlers"),
            mock.patch.object(render_worker, "safe_idle") as idle_mock,
            mock.patch.object(render_worker, "run_full_mode") as full_mock,
            mock.patch("sys.stdout", new=output),
        ):
            render_worker.main()

        full_mock.assert_not_called()
        idle_mock.assert_called_once()
        self.assertIn(
            "Worker ready - RUN_MODE=idle - Telegram scraping not started",
            output.getvalue(),
        )
        for name in ("data", "sessions", "temp", "exports", "logs", "input"):
            self.assertTrue((self.root / name).is_dir())

    def test_full_mode_requires_existing_account1_session(self) -> None:
        with mock.patch.dict(os.environ, self.environment, clear=False):
            paths = render_worker.resolve_persistent_paths()
            render_worker.prepare_persistent_directories(paths)
            with self.assertRaisesRegex(
                render_worker.DeploymentError,
                "Required authenticated Telegram session is missing",
            ):
                render_worker.run_full_mode(
                    paths,
                    "main_batch",
                    threading.Event(),
                )

    def test_render_paths_match_persistent_disk_layout(self) -> None:
        paths = render_worker.resolve_persistent_paths(self.environment)
        self.assertEqual(paths.database_path, self.root / "data" / "telegram_links.db")
        self.assertEqual(
            render_worker.configured_session_file(paths, self.environment),
            self.root / "sessions" / "account1.session",
        )
        self.assertEqual(paths.temp_dir / "account1", self.root / "temp" / "account1")
        self.assertEqual(
            paths.input_path, self.root / "input" / "channels_to_scrape.txt"
        )

    def test_config_and_database_use_render_persistent_paths(self) -> None:
        project_root = Path(__file__).resolve().parents[1]
        environment = os.environ.copy()
        environment.update(self.environment)
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                (
                    "import json, config, link_database; "
                    "print(json.dumps({"
                    "'database': str(link_database.LINK_DATABASE_PATH), "
                    "'session': str(config.SESSION_PATH), "
                    "'temp': str(config.TEMP_DOWNLOAD_PATH), "
                    "'exports': str(config.EXPORT_DIR), "
                    "'logs': str(config.LOG_DIR), "
                    "'input': str(config.CHANNELS_INPUT_PATH)}))"
                ),
            ],
            cwd=project_root,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        values = json.loads(result.stdout.strip())
        self.assertEqual(
            values["database"], str(self.root / "data" / "telegram_links.db")
        )
        self.assertEqual(
            values["session"], str(self.root / "sessions" / "account1.session")
        )
        self.assertEqual(values["temp"], str(self.root / "temp"))
        self.assertEqual(values["exports"], str(self.root / "exports"))
        self.assertEqual(values["logs"], str(self.root / "logs"))
        self.assertEqual(
            values["input"], str(self.root / "input" / "channels_to_scrape.txt")
        )

    def test_windows_defaults_remain_compatible_without_render_paths(self) -> None:
        paths = render_worker.resolve_persistent_paths({}, base_dir=self.root)
        self.assertEqual(paths.data_dir, self.root / "data")
        self.assertEqual(paths.temp_dir, self.root / "temp_downloads")
        self.assertEqual(
            render_worker.configured_session_file(
                paths,
                {},
                base_dir=self.root,
            ),
            self.root / "sessions" / "user_account.session",
        )

    def test_worker_arguments_are_fixed_to_one_worker_and_account(self) -> None:
        args = render_worker.build_worker_arguments("main_batch")
        self.assertEqual(args.worker_id, "worker-1")
        self.assertEqual(args.account, "account1")
        self.assertEqual(args.batch, "main_batch")
        self.assertTrue(args.enable_discovery_service)
        parser = worker.build_argument_parser()
        with mock.patch("sys.stderr", new=io.StringIO()):
            with self.assertRaises(SystemExit):
                parser.parse_args(
                    ["--worker-id", "worker-2", "--account", "account2"]
                )

    def test_authorized_lifecycle_starts_worker_loop_once(self) -> None:
        args = argparse.Namespace(worker_id="worker-1", account="account1")
        profile = SimpleNamespace(session_path=self.root / "account1")
        with (
            mock.patch.object(
                render_worker,
                "validate_session_authorized",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(
                worker,
                "run_worker_loop",
                new=mock.AsyncMock(),
            ) as loop_mock,
            mock.patch.object(render_worker, "deployment_log"),
        ):
            asyncio.run(
                render_worker._run_authorized_worker(
                    args,
                    profile,
                    threading.Event(),
                )
            )
        loop_mock.assert_awaited_once()
        self.assertIs(loop_mock.await_args.args[0], args)

    def test_authorized_full_lifecycle_enters_discovery_service(self) -> None:
        args = argparse.Namespace(
            worker_id="worker-1",
            account="account1",
            enable_discovery_service=True,
        )
        profile = SimpleNamespace(session_path=self.root / "account1")
        with (
            mock.patch.object(
                render_worker,
                "validate_session_authorized",
                new=mock.AsyncMock(),
            ),
            mock.patch.object(
                worker, "run_worker_loop", new=mock.AsyncMock()
            ),
            mock.patch.object(
                render_worker,
                "_run_discovery_service",
                new=mock.AsyncMock(),
            ) as discovery_mock,
            mock.patch.object(render_worker, "deployment_log"),
        ):
            asyncio.run(
                render_worker._run_authorized_worker(
                    args, profile, threading.Event()
                )
            )
        discovery_mock.assert_awaited_once()

    def test_join_environment_validation_is_offline_and_strict(self) -> None:
        environment = dict(
            self.environment,
            RUN_MODE="idle",
            AUTO_JOIN_DISCOVERED="false",
            JOIN_COOLDOWN_SECONDS="0",
            JOIN_REQUEST_RECHECK_HOURS="1.5",
        )
        self.assertEqual(
            render_worker.validate_local_configuration(environment)[0],
            "idle",
        )
        with self.assertRaisesRegex(
            render_worker.DeploymentError, "AUTO_JOIN_DISCOVERED"
        ):
            render_worker.validate_local_configuration(
                dict(environment, AUTO_JOIN_DISCOVERED="sometimes")
            )

    def test_unauthorized_session_never_invokes_interactive_login(self) -> None:
        client = SimpleNamespace(
            connect=mock.AsyncMock(),
            is_user_authorized=mock.AsyncMock(return_value=False),
            disconnect=mock.AsyncMock(),
            start=mock.AsyncMock(),
        )
        profile = SimpleNamespace(
            session_path=self.root / "sessions" / "account1",
            api_id=100001,
            api_hash="offline-api-hash",
        )
        with mock.patch("telethon.TelegramClient", return_value=client):
            with self.assertRaises(render_worker.SessionAuthorizationError):
                asyncio.run(render_worker.validate_session_authorized(profile))
        client.connect.assert_awaited_once()
        client.is_user_authorized.assert_awaited_once()
        client.start.assert_not_awaited()
        client.disconnect.assert_awaited_once()

    def test_render_production_files_have_no_account2_dependency(self) -> None:
        project_root = Path(__file__).resolve().parents[1]
        production_files = [
            *project_root.glob("*.py"),
            *project_root.glob("*.ps1"),
            *project_root.joinpath("deploy").glob("*"),
        ]
        for path in production_files:
            if not path.is_file():
                continue
            text = path.read_text(encoding="utf-8", errors="ignore").casefold()
            self.assertNotIn("account2", text, path.name)
            self.assertNotIn("worker-2", text, path.name)

    def test_docker_command_uses_linux_render_entry_point(self) -> None:
        project_root = Path(__file__).resolve().parents[1]
        dockerfile = (project_root / "Dockerfile").read_text(encoding="utf-8")
        dockerignore = (project_root / ".dockerignore").read_text(encoding="utf-8")
        self.assertIn('CMD ["python", "render_worker.py"]', dockerfile)
        for protected in (".env", ".venv", "sessions", "*.session"):
            self.assertIn(protected, dockerignore)

    def test_sigterm_bridge_requests_worker_stop(self) -> None:
        shutdown = threading.Event()

        async def exercise() -> None:
            async_stop = asyncio.Event()
            task = asyncio.create_task(
                render_worker._wait_for_thread_shutdown(shutdown, async_stop)
            )
            shutdown.set()
            await asyncio.wait_for(task, timeout=1)
            self.assertTrue(async_stop.is_set())

        asyncio.run(exercise())


if __name__ == "__main__":
    unittest.main()
