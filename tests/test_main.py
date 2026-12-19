from __future__ import annotations

import asyncio
import time
import unittest
from unittest.mock import AsyncMock, patch

from psycopg import OperationalError

import octopus.__main__ as main_mod
from octopus.config import Config


def _test_config() -> Config:
    return Config(
        app_id="cli_test_app",
        app_secret="secret",
        allowed_users=("ou_owner",),
        database_url="postgresql://localhost/octopus",
        database_migrate=False,
        codex_executable="agy",
        codex_url="ws://127.0.0.1:4500",
        codex_token_file=None,
        workspace="/tmp",
        read_only=False,
        topic_routing=False,
    )


class _FakeStore:
    def __init__(self, *, ping_errors: list[Exception | None] | None = None,
                 close_error: Exception | None = None):
        self.is_broken = False
        self._ping_errors = list(ping_errors or [None])
        self._close_error = close_error
        self.ping_calls = 0
        self.close_calls = 0

    async def owners(self) -> list[str]:
        return ["ou_owner"]

    async def acquire_service_lock(self) -> bool:
        return True

    async def ping(self, *, timeout: float = 5.0) -> None:
        self.ping_calls += 1
        err = self._ping_errors.pop(0) if len(self._ping_errors) > 1 else (self._ping_errors[0] if self._ping_errors else None)
        if err is not None:
            raise err

    async def close(self) -> None:
        self.close_calls += 1
        if self._close_error is not None:
            raise self._close_error


class _FakeMessenger:
    def __init__(self, *args, **kwargs):
        self.is_alive = True
        self.connection_stalled = False
        self.is_connected = True


class _FakeBridge:
    def __init__(self, config, store, messenger, client, queries=None):
        self.fatal = asyncio.Event()
        self.fatal_reason = ""
        self.idle = asyncio.Event()
        self.idle.set()
        self.closed = False

    async def start(self) -> None:
        return

    async def close(self) -> None:
        self.closed = True


class MainHealthLoopTests(unittest.IsolatedAsyncioTestCase):
    async def test_periodic_db_ping_failure_exits_and_updates_status(self) -> None:
        store = _FakeStore(ping_errors=[None, OperationalError("lost connection")])
        statuses: list[str] = []
        created_bridges: list[_FakeBridge] = []

        def make_bridge(*args, **kwargs):
            bridge = _FakeBridge(*args, **kwargs)
            created_bridges.append(bridge)
            return bridge

        with (
            patch.object(main_mod, "stop_event", return_value=asyncio.Event()),
            patch.object(main_mod.Config, "from_env", return_value=_test_config()),
            patch.object(main_mod.Store, "open", AsyncMock(return_value=store)),
            patch.object(main_mod, "FeishuMessenger", _FakeMessenger),
            patch.object(main_mod, "agy_client", return_value=object()),
            patch.object(main_mod, "Bridge", side_effect=make_bridge),
            patch.object(main_mod, "status", side_effect=statuses.append),
            patch.object(main_mod, "HEALTH_LOOP_INTERVAL", 0.01),
            patch.object(main_mod, "DB_HEALTH_INTERVAL", 0.01),
            patch.object(main_mod, "DB_HEALTH_TIMEOUT", 0.5),
        ):
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL 连接中断"):
                await main_mod.run(wait_for_config=False)

        self.assertGreaterEqual(store.ping_calls, 2)
        self.assertEqual(store.close_calls, 1)
        self.assertTrue(created_bridges[0].closed)
        self.assertIn("running", statuses)
        self.assertEqual(statuses[-2:], ["database_disconnected", "stopped"])

    async def test_bridge_database_fatal_wakes_immediately_and_skips_idle_wait(self) -> None:
        store = _FakeStore()
        statuses: list[str] = []

        class _FatalBridge(_FakeBridge):
            async def start(self) -> None:
                self.idle.clear()

                async def trigger() -> None:
                    await asyncio.sleep(0.02)
                    self.fatal_reason = "database_disconnected"
                    self.fatal.set()

                asyncio.create_task(trigger())

        started = time.monotonic()
        with (
            patch.object(main_mod, "stop_event", return_value=asyncio.Event()),
            patch.object(main_mod.Config, "from_env", return_value=_test_config()),
            patch.object(main_mod.Store, "open", AsyncMock(return_value=store)),
            patch.object(main_mod, "FeishuMessenger", _FakeMessenger),
            patch.object(main_mod, "agy_client", return_value=object()),
            patch.object(main_mod, "Bridge", _FatalBridge),
            patch.object(main_mod, "status", side_effect=statuses.append),
            patch.object(main_mod, "HEALTH_LOOP_INTERVAL", 30.0),
            patch.object(main_mod, "DB_HEALTH_INTERVAL", 30.0),
        ):
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL 连接中断"):
                await main_mod.run(wait_for_config=False)

        elapsed = time.monotonic() - started
        self.assertLess(elapsed, 1.0)
        self.assertEqual(store.close_calls, 1)
        self.assertEqual(statuses[-2:], ["database_disconnected", "stopped"])

    async def test_store_close_error_still_completes_shutdown_and_sets_stopped(self) -> None:
        store = _FakeStore(
            ping_errors=[OperationalError("broken")],
            close_error=OperationalError("cannot send terminate"),
        )
        store.is_broken = True
        statuses: list[str] = []

        with (
            patch.object(main_mod, "stop_event", return_value=asyncio.Event()),
            patch.object(main_mod.Config, "from_env", return_value=_test_config()),
            patch.object(main_mod.Store, "open", AsyncMock(return_value=store)),
            patch.object(main_mod, "FeishuMessenger", _FakeMessenger),
            patch.object(main_mod, "agy_client", return_value=object()),
            patch.object(main_mod, "Bridge", _FakeBridge),
            patch.object(main_mod, "status", side_effect=statuses.append),
            patch.object(main_mod, "HEALTH_LOOP_INTERVAL", 30.0),
            patch.object(main_mod, "DB_HEALTH_INTERVAL", 30.0),
        ):
            with self.assertRaisesRegex(RuntimeError, "PostgreSQL 连接中断"):
                await main_mod.run(wait_for_config=False)

        self.assertEqual(store.ping_calls, 1)
        self.assertEqual(store.close_calls, 1)
        self.assertEqual(statuses[-2:], ["database_disconnected", "stopped"])


if __name__ == "__main__":
    unittest.main()
