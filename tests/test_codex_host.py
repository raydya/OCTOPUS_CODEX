from __future__ import annotations

import asyncio
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))

import agy_host  # noqa: E402
from octopus.agy import AgyClient  # noqa: E402

PROXY_KEYS = (
    "HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY",
    "http_proxy", "https_proxy", "all_proxy",
)
LOCAL_BYPASS = {"localhost", "127.0.0.1", "::1", "host.docker.internal"}
FAKE_AGY = PROJECT_ROOT / "tests" / "fixtures" / "fake_agy.py"


class AgyHostConfigTests(unittest.TestCase):
    def setUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.addCleanup(self.tempdir.cleanup)
        self.directory = Path(self.tempdir.name).resolve()
        self.project = self.directory / "project with spaces"
        (self.project / "config").mkdir(parents=True)
        (self.project / ".secrets").mkdir(parents=True)
        self.workspace = self.directory / "workspace"
        self.workspace.mkdir()
        self.token = "a" * 64
        (self.project / ".secrets" / "codex_token").write_text(self.token, encoding="utf-8")
        (self.project / "config" / "agy-readonly.json").write_text(
            json.dumps({"developer_instructions": "AGY readonly instructions."}),
            encoding="utf-8",
        )
        self.bin_dir = self.directory / "bin"
        self.bin_dir.mkdir()
        fake_bin = self.bin_dir / "agy"
        fake_bin.write_text("#!/bin/sh\nexit 0\n", encoding="utf-8")
        fake_bin.chmod(0o755)
        self.base_env = {
            "PATH": str(self.bin_dir) + os.pathsep + os.defpath,
            "HOME": str(self.directory),
        }

    def test_dotenv_codex_fallback_and_agy_precedence(self):
        (self.project / ".env").write_text(
            f'CODEX_PORT=4511\nCODEX_WORKSPACE="{self.workspace}"\nCODEX_READ_ONLY=true\n'
            'CODEX_PROXY_URL="http://127.0.0.1:7890" # comment\n',
            encoding="utf-8",
        )
        cfg = agy_host.resolve_host_config(self.base_env, project_root=self.project)
        self.assertEqual(cfg.port, 4511)
        self.assertTrue(cfg.read_only)
        self.assertEqual(cfg.workspace, self.workspace)
        self.assertEqual(cfg.developer_instructions, "AGY readonly instructions.")
        for key in PROXY_KEYS:
            self.assertEqual(cfg.env[key], "http://127.0.0.1:7890")
        for key in ("NO_PROXY", "no_proxy"):
            self.assertTrue(LOCAL_BYPASS <= {x.strip() for x in cfg.env[key].split(",")})
        self.assertIn("--sandbox", agy_host.build_agy_command(cfg))

        # AGY_* env overrides CODEX_* .env
        cfg2 = agy_host.resolve_host_config(
            {**self.base_env, "AGY_PORT": "4522", "AGY_READ_ONLY": "false"},
            project_root=self.project,
        )
        self.assertEqual(cfg2.port, 4522)
        self.assertFalse(cfg2.read_only)
        self.assertNotIn("--sandbox", agy_host.build_agy_command(cfg2))

    def test_agy_token_takes_precedence_over_codex_token(self):
        agy_tok = "b" * 64
        (self.project / ".secrets" / "agy_token").write_text(agy_tok, encoding="utf-8")
        (self.project / ".env").write_text(f'AGY_WORKSPACE="{self.workspace}"\n', encoding="utf-8")
        cfg = agy_host.resolve_host_config(self.base_env, project_root=self.project)
        self.assertEqual(cfg.token, agy_tok)

    def test_dotenv_command_substitution_is_never_executed(self):
        marker = self.directory / "pwned"
        (self.project / ".env").write_text(
            f'IGNORED="$(touch {marker})"\nAGY_WORKSPACE="{self.workspace}"\n',
            encoding="utf-8",
        )
        agy_host.resolve_host_config(self.base_env, project_root=self.project)
        self.assertFalse(marker.exists())

    def test_invalid_proxy_and_port_are_rejected(self):
        (self.project / ".env").write_text(f'AGY_WORKSPACE="{self.workspace}"\n', encoding="utf-8")
        with self.assertRaises(ValueError):
            agy_host.resolve_host_config({**self.base_env, "AGY_PORT": "99999"}, project_root=self.project)
        with self.assertRaises(ValueError):
            agy_host.resolve_host_config({**self.base_env, "AGY_PROXY_URL": "ftp://bad"}, project_root=self.project)


class AgyHostAuthTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.token = "x" * 48
        self.bad_token_file = self.root / "bad_token"
        self.bad_token_file.write_text("y" * 48, encoding="utf-8")
        self.good_token_file = self.root / "good_token"
        self.good_token_file.write_text(self.token, encoding="utf-8")
        config = agy_host.HostConfig(
            port=0,
            token=self.token,
            executable=sys.executable,
            extra_args=(str(FAKE_AGY),),
            workspace=self.workspace,
            read_only=True,
            developer_instructions="Read-only AGY rules.",
            env=dict(os.environ),
            proxy_enabled=False,
        )
        self.server = agy_host.AgyHostServer(config)
        await self.server.start()

    async def asyncTearDown(self):
        await self.server.close()
        self.tempdir.cleanup()

    async def test_wrong_bearer_token_is_rejected(self):
        client = AgyClient(
            url=f"ws://127.0.0.1:{self.server.ws_port}",
            token_file=str(self.bad_token_file),
            read_only=True,
            request_timeout=5,
        )
        with self.assertRaises(ConnectionError):
            await client.start()
        await client.close()

    async def test_reconnect_reuses_initialized_acp_backend(self):
        for _ in range(2):
            client = AgyClient(
                url=f"ws://127.0.0.1:{self.server.ws_port}",
                token_file=str(self.good_token_file),
                read_only=True,
                request_timeout=5,
            )
            await client.start()
            sid = await client.create_thread(str(self.workspace))
            self.assertTrue(sid.startswith("agy-session-"))
            await client.close()

    async def test_concurrent_check_client_does_not_disconnect_primary(self):
        primary = AgyClient(
            url=f"ws://127.0.0.1:{self.server.ws_port}",
            token_file=str(self.good_token_file),
            read_only=True,
            request_timeout=5,
        )
        checker = AgyClient(
            url=f"ws://127.0.0.1:{self.server.ws_port}",
            token_file=str(self.good_token_file),
            read_only=True,
            request_timeout=5,
        )
        await primary.start()
        try:
            await checker.start()
            await checker.close()
            sid = await primary.create_thread(str(self.workspace))
            self.assertTrue(sid.startswith("agy-session-"))
        finally:
            await primary.close()
