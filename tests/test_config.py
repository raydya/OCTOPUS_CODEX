from __future__ import annotations

import os
import tempfile
import unittest
from pathlib import Path
from unittest.mock import patch
from urllib.parse import urlparse, unquote

from octopus.config import Config, ConfigurationError, database_url_from_env


class ConfigTests(unittest.TestCase):
    def setUp(self):
        self.directory = tempfile.TemporaryDirectory()
        self.addCleanup(self.directory.cleanup)
        self.token = Path(self.directory.name) / "token"
        self.token.write_text("a" * 64)
        self.secret = Path(self.directory.name) / "app_secret"
        self.secret.write_text("synthetic-new-app-secret")
        self.env = {
            "FEISHU_APP_ID": "cli_new_application",
            "FEISHU_APP_SECRET_FILE": str(self.secret),
            "DATABASE_URL": "postgresql://test:test@db/test",
            "CODEX_WORKSPACE": "/host/workspace/not/in/container",
            "CODEX_URL": "ws://host.docker.internal:4500",
            "CODEX_TOKEN_FILE": str(self.token),
        }

    def test_independent_credentials_and_host_workspace(self):
        with patch.dict(os.environ, {**self.env, "LARK_APP_ID": "cli_old"}, clear=True):
            config = Config.from_env()
        self.assertEqual(config.app_id, "cli_new_application")
        self.assertEqual(config.app_secret, "synthetic-new-app-secret")
        self.assertEqual(config.workspace, "/host/workspace/not/in/container")

    def test_group_mode_requires_exact_bot_identity(self):
        with patch.dict(os.environ, {**self.env, "FEISHU_ALLOW_GROUPS": "true"}, clear=True):
            with self.assertRaisesRegex(ConfigurationError, "FEISHU_BOT_OPEN_ID"):
                Config.from_env()
            os.environ["FEISHU_BOT_OPEN_ID"] = "ou_new_bot"
            self.assertEqual(Config.from_env().bot_open_id, "ou_new_bot")

    def test_reasoning_effort_is_optional_and_trims_whitespace(self):
        with patch.dict(os.environ, self.env, clear=True):
            self.assertIsNone(Config.from_env().reasoning_effort)
        for value, expected in (("", None), ("   ", None), (" xhigh ", "xhigh")):
            with self.subTest(value=value), patch.dict(
                os.environ, {**self.env, "CODEX_REASONING_EFFORT": value}, clear=True
            ):
                self.assertEqual(Config.from_env().reasoning_effort, expected)

    def test_invalid_reasoning_effort_is_rejected(self):
        with patch.dict(os.environ, {**self.env, "CODEX_REASONING_EFFORT": "xhig"}, clear=True):
            with self.assertRaisesRegex(ConfigurationError, "CODEX_REASONING_EFFORT"):
                Config.from_env()

    def test_topic_routing_defaults_off_and_is_explicitly_switchable_in_readonly(self):
        readonly = {**self.env, "CODEX_READ_ONLY": "true", "QUERY_TOKEN_FILE": str(self.token)}
        with patch.dict(os.environ, readonly, clear=True):
            self.assertFalse(Config.from_env().topic_routing)
        with patch.dict(os.environ, {**readonly, "CODEX_TOPIC_ROUTING": "true"}, clear=True):
            self.assertTrue(Config.from_env().topic_routing)
        with patch.dict(os.environ, {**readonly, "CODEX_TOPIC_ROUTING": "false"}, clear=True):
            self.assertFalse(Config.from_env().topic_routing)
        with patch.dict(os.environ, self.env, clear=True):
            self.assertFalse(Config.from_env().topic_routing)
        for env in ({**readonly, "CODEX_TOPIC_ROUTING": "treu"},
                    {**self.env, "CODEX_TOPIC_ROUTING": "true"}):
            with patch.dict(os.environ, env, clear=True), self.assertRaisesRegex(ConfigurationError, "CODEX_TOPIC_ROUTING"):
                Config.from_env()

    def test_remote_plaintext_and_url_credentials_are_rejected(self):
        for url in ("ws://external.example:4500", "wss://user:secret@external.example"):
            with patch.dict(os.environ, {**self.env, "CODEX_URL": url}, clear=True):
                with self.assertRaises(ConfigurationError):
                    Config.from_env()

    def test_password_file_is_encoded_without_leaking_it(self):
        password = Path(self.directory.name) / "pg_password"
        password.write_text("synthetic:p@ss/word")
        with patch.dict(os.environ, {"POSTGRES_PASSWORD_FILE": str(password), "POSTGRES_HOST": "db"}, clear=True):
            url = urlparse(database_url_from_env())
        self.assertEqual(url.hostname, "db")
        self.assertEqual(unquote(url.password), "synthetic:p@ss/word")

    def test_missing_secret_error_contains_only_field_name(self):
        self.secret.write_text("")
        with patch.dict(os.environ, self.env, clear=True):
            with self.assertRaisesRegex(ConfigurationError, "尚未配置：FEISHU_APP_SECRET"):
                Config.from_env()

    def test_readonly_never_downgrades_on_typo_and_requires_local_query_auth(self):
        secure = {**self.env, "CODEX_READ_ONLY": "true", "QUERY_TOKEN_FILE": str(self.token)}
        with patch.dict(os.environ, secure, clear=True):
            self.assertTrue(Config.from_env().read_only)
        for overrides in ({"CODEX_READ_ONLY": "treu"}, {"QUERY_HOST_URL": "http://evil.test"},
                          {"QUERY_HOST_URL": "http://localhost:4501/path"},
                          {"QUERY_TOKEN_FILE": ""}):
            with self.subTest(overrides=overrides), patch.dict(os.environ, {**secure, **overrides}, clear=True):
                with self.assertRaises(ConfigurationError):
                    Config.from_env()

    def test_joined_groups_need_bot_identity_but_no_group_list(self):
        secure = {**self.env, "CODEX_READ_ONLY": "true", "QUERY_TOKEN_FILE": str(self.token),
                  "FEISHU_ALLOW_GROUPS": "true", "FEISHU_BOT_OPEN_ID": "ou_bot"}
        with patch.dict(os.environ, secure, clear=True):
            self.assertTrue(Config.from_env().allow_groups)
            self.assertEqual(Config.from_env().support_group_ids, ())
        # An old deployment's list no longer limits newly joined groups.
        with patch.dict(os.environ, {**secure, "FEISHU_SUPPORT_GROUP_IDS": "oc_old"}, clear=True):
            self.assertEqual(Config.from_env().support_group_ids, ())
        for override in ({"FEISHU_BOT_OPEN_ID": ""}, {"FEISHU_BOT_OPEN_ID": "cli_app"}):
            with self.subTest(override=override), patch.dict(os.environ, {**secure, **override}, clear=True):
                with self.assertRaises(ConfigurationError):
                    Config.from_env()

    def test_agy_env_vars_work_and_override_legacy_codex_vars(self):
        agy_env = {
            "FEISHU_APP_ID": "cli_new_application",
            "FEISHU_APP_SECRET_FILE": str(self.secret),
            "DATABASE_URL": "postgresql://test:test@db/test",
            "AGY_WORKSPACE": "/host/agy/workspace",
            "CODEX_WORKSPACE": "/host/old/workspace",
            "AGY_URL": "ws://host.docker.internal:4505",
            "CODEX_URL": "ws://host.docker.internal:4500",
            "AGY_TOKEN_FILE": str(self.token),
            "AGY_MODEL": "gemini-4-neon",
            "AGY_REASONING_EFFORT": "high",
            "AGY_READ_ONLY": "true",
            "QUERY_TOKEN_FILE": str(self.token),
        }
        with patch.dict(os.environ, agy_env, clear=True):
            config = Config.from_env()
        self.assertEqual(config.workspace, "/host/agy/workspace")
        self.assertEqual(config.agy_url, "ws://host.docker.internal:4505")
        self.assertEqual(config.agy_executable, "agy")
        self.assertEqual(config.model, "gemini-4-neon")
        self.assertEqual(config.reasoning_effort, "high")
        self.assertTrue(config.read_only)
        self.assertFalse(config.topic_routing)
        self.assertEqual(config.mode, "default")

    def test_agy_mode_auto_allowed_only_outside_readonly(self):
        with patch.dict(os.environ, {**self.env, "AGY_MODE": "auto", "AGY_TOPIC_ROUTING": ""}, clear=True):
            config = Config.from_env()
        self.assertEqual(config.mode, "auto")
        self.assertFalse(config.topic_routing)
        with patch.dict(os.environ, {
            **self.env, "AGY_READ_ONLY": "true", "QUERY_TOKEN_FILE": str(self.token), "AGY_MODE": "auto",
        }, clear=True):
            with self.assertRaisesRegex(ConfigurationError, "AGY_MODE"):
                Config.from_env()
        with patch.dict(os.environ, {**self.env, "AGY_MODE": "yolo"}, clear=True):
            with self.assertRaisesRegex(ConfigurationError, "AGY_MODE"):
                Config.from_env()
