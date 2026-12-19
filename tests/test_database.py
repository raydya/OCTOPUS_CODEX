from __future__ import annotations

import asyncio
import unittest
from unittest.mock import AsyncMock, patch

from psycopg import OperationalError, errors

from octopus.database import (
    KEEPALIVE_COUNT,
    KEEPALIVE_IDLE_SECONDS,
    KEEPALIVE_INTERVAL_SECONDS,
    connect_database,
)
from octopus.store import Store


class FakeCursor:
    def __init__(self, row: dict | None):
        self._row = row

    async def fetchone(self) -> dict | None:
        return self._row


class FakeConnection:
    def __init__(self, *, rows: list[dict | None] | None = None, execute_error: Exception | None = None,
                 delay: float = 0.0, close_error: Exception | None = None):
        self.closed = False
        self.broken = False
        self.queries: list[str] = []
        self._rows = list(rows or [{"ok": 1}])
        self._execute_error = execute_error
        self._delay = delay
        self._close_error = close_error
        self.close_calls = 0

    async def execute(self, query: str, params=None) -> FakeCursor:
        self.queries.append(query)
        if self._delay:
            await asyncio.sleep(self._delay)
        if self._execute_error is not None:
            raise self._execute_error
        row = self._rows.pop(0) if len(self._rows) > 1 else (self._rows[0] if self._rows else None)
        return FakeCursor(row)

    async def close(self) -> None:
        self.close_calls += 1
        self.closed = True
        if self._close_error is not None:
            raise self._close_error


class DatabaseStartupTests(unittest.IsolatedAsyncioTestCase):
    async def test_connect_database_enables_tcp_keepalives(self) -> None:
        connection = object()
        connect = AsyncMock(return_value=connection)
        with patch("octopus.database.AsyncConnection.connect", connect):
            self.assertIs(await connect_database("redacted-test-dsn"), connection)
        _, kwargs = connect.await_args
        self.assertEqual(kwargs["keepalives"], 1)
        self.assertEqual(kwargs["keepalives_idle"], KEEPALIVE_IDLE_SECONDS)
        self.assertEqual(kwargs["keepalives_interval"], KEEPALIVE_INTERVAL_SECONDS)
        self.assertEqual(kwargs["keepalives_count"], KEEPALIVE_COUNT)

    async def test_external_database_can_start_after_the_application(self) -> None:
        connection = object()
        connect = AsyncMock(side_effect=[OperationalError("starting"), connection])
        with patch("octopus.database.AsyncConnection.connect", connect), patch(
            "octopus.database.asyncio.sleep", AsyncMock(),
        ):
            self.assertIs(await connect_database("redacted-test-dsn"), connection)
        self.assertEqual(connect.await_count, 2)

    async def test_unavailable_database_stops_at_deadline_without_exposing_dsn(self) -> None:
        async def unavailable(*args, **kwargs):
            await asyncio.sleep(10)

        with patch("octopus.database.AsyncConnection.connect", unavailable):
            with self.assertRaisesRegex(OperationalError, "等待期限"):
                await connect_database("password=never-print-this", timeout=0.01)

    async def test_authorization_failure_is_not_retried(self) -> None:
        connect = AsyncMock(side_effect=errors.InvalidPassword("invalid"))
        with patch("octopus.database.AsyncConnection.connect", connect):
            with self.assertRaises(errors.InvalidPassword):
                await connect_database("redacted-test-dsn")
        connect.assert_awaited_once()

    async def test_cancellation_does_not_retry(self) -> None:
        connect = AsyncMock(side_effect=asyncio.CancelledError())
        with patch("octopus.database.AsyncConnection.connect", connect):
            with self.assertRaises(asyncio.CancelledError):
                await connect_database("redacted-test-dsn")
        connect.assert_awaited_once()


class StoreHealthTests(unittest.IsolatedAsyncioTestCase):
    async def test_ping_succeeds_without_service_lock(self) -> None:
        conn = FakeConnection(rows=[{"ok": 1}])
        store = Store(conn, "octopus")
        await store.ping(timeout=1.0)
        self.assertEqual(conn.queries, ["SELECT 1 AS ok"])
        self.assertFalse(store.is_broken)

    async def test_ping_verifies_advisory_lock_when_acquired(self) -> None:
        conn = FakeConnection(rows=[{"locked": True}, {"locked": False}])
        store = Store(conn, "octopus")
        store._service_lock_acquired = True
        await store.ping(timeout=1.0)
        self.assertIn("pg_locks", conn.queries[0])
        with self.assertRaisesRegex(OperationalError, "服务锁已丢失"):
            await store.ping(timeout=1.0)
        self.assertFalse(store._service_lock_acquired)

    async def test_ping_fails_immediately_when_connection_broken_or_closed(self) -> None:
        conn = FakeConnection()
        conn.broken = True
        store = Store(conn, "octopus")
        self.assertTrue(store.is_broken)
        with self.assertRaisesRegex(OperationalError, "已断开"):
            await store.ping(timeout=1.0)
        self.assertEqual(conn.queries, [])

        conn.broken = False
        conn.closed = True
        self.assertTrue(store.is_broken)
        with self.assertRaisesRegex(OperationalError, "已断开"):
            await store.ping(timeout=1.0)
        self.assertEqual(conn.queries, [])

    async def test_ping_times_out_when_query_or_lock_hangs(self) -> None:
        slow_conn = FakeConnection(delay=1.0)
        slow_store = Store(slow_conn, "octopus")
        with self.assertRaisesRegex(OperationalError, "超时"):
            await slow_store.ping(timeout=0.02)

        locked_conn = FakeConnection()
        locked_store = Store(locked_conn, "octopus")
        await locked_store._lock.acquire()
        try:
            with self.assertRaisesRegex(OperationalError, "超时"):
                await locked_store.ping(timeout=0.02)
        finally:
            locked_store._lock.release()

    async def test_close_completes_even_when_close_raises(self) -> None:
        conn = FakeConnection(close_error=OperationalError("socket closed"))
        store = Store(conn, "octopus")
        store._service_lock_acquired = True
        await store.close()
        self.assertEqual(conn.close_calls, 1)
        self.assertFalse(store._service_lock_acquired)
