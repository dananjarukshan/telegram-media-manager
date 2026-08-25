from __future__ import annotations

import os
import subprocess
import sys
import unittest
from pathlib import Path
from unittest import mock

try:
    from . import _bootstrap
except ImportError:  # Support: python test_files/test_account_profiles.py
    import _bootstrap


# Keep this test module independent from local secrets and external services.
for env_name, env_value in {
    "TELEGRAM_API_ID": "100001",
    "TELEGRAM_API_HASH": "shared-test-api-hash",
    "TELEGRAM_PHONE": "+10000000001",
    "B2_KEY_ID": "test-key-id",
    "B2_APPLICATION_KEY": "test-application-key",
    "B2_BUCKET_NAME": "test-bucket",
    "B2_ENDPOINT_URL": "https://example.invalid",
    "B2_REGION": "test-region",
}.items():
    os.environ.setdefault(env_name, env_value)


import config
import login
import telegram_cloud_downloader as downloader
import worker


class AccountProfileTests(unittest.TestCase):
    def profile_environment(self, **changes: str):
        values = {
            "ACCOUNT1_PHONE": "+10000000011",
            "ACCOUNT1_SESSION_PATH": "sessions/user_account",
            "ACCOUNT1_API_ID": "",
            "ACCOUNT1_API_HASH": "",
        }
        values.update(changes)
        return mock.patch.dict(os.environ, values, clear=False)

    def test_account1_profile_loading(self) -> None:
        with self.profile_environment():
            profile = config.get_account_profile("account1")

        self.assertIsInstance(profile, config.AccountProfile)
        self.assertEqual(profile.name, "account1")
        self.assertEqual(profile.phone_number, "+10000000011")
        self.assertEqual(
            profile.session_path,
            config.BASE_DIR / "sessions" / "user_account",
        )

    def test_account2_profile_is_not_supported(self) -> None:
        with self.assertRaisesRegex(
            config.ConfigurationError, "Only account1 is supported"
        ):
            config.get_account_profile("account2")

    def test_shared_api_credential_fallback(self) -> None:
        with self.profile_environment():
            account1 = config.get_account_profile("account1")

        self.assertEqual(account1.api_id, config.TELEGRAM_API_ID)
        self.assertEqual(account1.api_hash, config.TELEGRAM_API_HASH)

    def test_account_specific_api_overrides(self) -> None:
        with self.profile_environment(
            ACCOUNT1_API_ID="200001",
            ACCOUNT1_API_HASH="account1-test-api-hash",
        ):
            account1 = config.get_account_profile("account1")

        self.assertEqual(account1.api_id, 200001)
        self.assertEqual(account1.api_hash, "account1-test-api-hash")

    def test_only_account1_session_path_is_resolved(self) -> None:
        with self.profile_environment():
            account1 = config.get_account_profile("account1")
        self.assertEqual(account1.session_path, config.SESSION_PATH)

    def test_account1_has_its_own_temporary_directory(self) -> None:
        with self.profile_environment():
            account1 = config.get_account_profile("account1")

        self.assertEqual(
            account1.temporary_directory,
            config.TEMP_DOWNLOAD_PATH / "account1",
        )

    def test_worker_profile_does_not_require_a_phone_number(self) -> None:
        with mock.patch.dict(
            os.environ,
            {"ACCOUNT1_PHONE": "", "TELEGRAM_PHONE": ""},
            clear=False,
        ):
            profile = config.get_account_profile("account1")
        self.assertIsNone(profile.phone_number)

    def test_config_import_succeeds_without_bot_token(self) -> None:
        environment = os.environ.copy()
        environment.update(
            {
                "BOT_TOKEN": "",
                "TELEGRAM_API_ID": "100001",
                "TELEGRAM_API_HASH": "shared-test-api-hash",
                "B2_KEY_ID": "test-key-id",
                "B2_APPLICATION_KEY": "test-application-key",
                "B2_BUCKET_NAME": "test-bucket",
                "B2_ENDPOINT_URL": "https://example.invalid",
                "B2_REGION": "test-region",
            }
        )
        result = subprocess.run(
            [
                sys.executable,
                "-c",
                "import config; assert config.BOT_TOKEN is None",
            ],
            cwd=config.BASE_DIR,
            env=environment,
            capture_output=True,
            text=True,
            check=False,
        )

        self.assertEqual(result.returncode, 0, result.stderr)

    def test_existing_account1_session_path_remains_unchanged(self) -> None:
        configured_path = Path("sessions/user_account")
        with self.profile_environment(
            ACCOUNT1_SESSION_PATH=str(configured_path),
        ):
            profile = config.get_account_profile("account1")

        self.assertEqual(profile.session_path, config.BASE_DIR / configured_path)
        self.assertEqual(profile.session_path.name, "user_account")

    def test_login_and_downloader_only_accept_account1(self) -> None:
        login_args = login.build_argument_parser().parse_args([])
        downloader_args = downloader.build_argument_parser().parse_args(
            ["https://t.me/test_channel"]
        )
        self.assertEqual(login_args.account, "account1")
        self.assertEqual(downloader_args.account, "account1")
        with mock.patch("sys.stderr"):
            with self.assertRaises(SystemExit):
                login.build_argument_parser().parse_args(
                    ["--account", "account2"]
                )
            with self.assertRaises(SystemExit):
                downloader.build_argument_parser().parse_args(
                    ["--account", "account2"]
                )

    def test_all_telegram_cli_paths_share_the_same_session_lock(self) -> None:
        self.assertIs(login.SessionProfileLock, worker.SessionProfileLock)
        self.assertIs(downloader.SessionProfileLock, worker.SessionProfileLock)


if __name__ == "__main__":
    unittest.main()
