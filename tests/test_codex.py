from __future__ import annotations

import asyncio
import base64
import json
import os
from pathlib import Path
import sys
import tempfile
import unittest

from octopus.agy import (
    ActiveTurnError,
    AgyClient,
    ThreadHistoryUnavailableError,
    _image_inputs,
    is_readonly_shell_command,
    is_readonly_tool_call_allowed,
)
from octopus.codex import AppServerClient
from octopus.contracts import CodexEvent
from octopus.images import ImageInputError
from octopus.queries import TOOL_SPECS

PROJECT_ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(PROJECT_ROOT / "scripts"))
from agy_host import AgyHostServer, HostConfig

FAKE_AGY = Path(__file__).parent / "fixtures" / "fake_agy.py"
PNG_DATA_URI = "data:image/png;base64," + base64.b64encode(b"\x89PNG\r\n\x1a\nfake").decode()


class ReadonlyPolicyTests(unittest.TestCase):
    def test_shell_command_allowlist(self):
        for safe in (
            "rg -n foo src/",
            'rg -l "ITC-94352" . || true',
            'git log --all --grep="ITC-94352" -n 10 --oneline || true',
            'cd subrepo && git status; ls -la',
            'rg "a|b > c" src/ 2>/dev/null | head -n 10',
            "rg foo 2>&1 | wc -l",
            "ls -la",
            "git log -n 5 --oneline",
            "git status",
            "git diff HEAD~1",
            "find src -name '*.py' | head -n 20",
            "cat README.md | wc -l",
            "sed -n '1,20p' src/app.py",
        ):
            with self.subTest(safe=safe):
                self.assertTrue(is_readonly_shell_command(safe))

        for unsafe in (
            "rm -rf /tmp/foo",
            "echo hi > out.txt",
            "echo hi 2> out.txt",
            "cat a.txt >> b.txt",
            "rg foo && rm bar",
            "ls; rm -rf /tmp/x",
            "ls &",
            "echo $(whoami)",
            "sed -i 's/a/b/' file.py",
            "find . -delete",
            "find . -exec rm {} +",
            "git checkout main",
            "git branch -D feat",
            "python3 -c 'print(1)'",
            "curl https://example.com",
            "sort -o out.txt in.txt",
        ):
            with self.subTest(unsafe=unsafe):
                self.assertFalse(is_readonly_shell_command(unsafe))

    def test_tool_call_readonly_gate(self):
        dynamic = {"code_evidence", "docs_search", "tls_search"}
        self.assertTrue(is_readonly_tool_call_allowed({"name": "read_file", "kind": "read"}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({"name": "grep_search", "kind": "search"}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({"name": "mcp_octopus_queries_docs_search", "kind": "other"}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({"name": "mcp_octopus_queries_b355067e_docs_search", "kind": "other"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "mcp_octopus_queries_unknown", "kind": "other"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "mcp_octopus_queries_b355067e_unknown", "kind": "other"}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({
            "name": "call_mcp_tool", "kind": "other",
            "rawInput": {"ServerName": "octopus_queries_b355067e", "ToolName": "docs_search"},
        }, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "edit_file", "kind": "edit"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "write_file", "kind": "other"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "run_command", "kind": "execute",
                                                        "rawInput": {"CommandLine": "ls", "BypassSandbox": True}}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({"name": "run_command", "kind": "execute",
                                                       "rawInput": {"CommandLine": "rg -n main src/"}}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "run_command", "kind": "execute",
                                                        "rawInput": {"CommandLine": "rm -f a.py"}}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({"name": "mcp_grafana_query_prometheus", "kind": "other"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "mcp_grafana_update_dashboard", "kind": "other"}, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({"name": "mcp_playwright_get_page", "kind": "other"}, dynamic))
        self.assertTrue(is_readonly_tool_call_allowed({
            "name": "call_mcp_tool", "kind": "other",
            "rawInput": {"ServerName": "grafana", "ToolName": "search_dashboards"},
        }, dynamic))
        self.assertFalse(is_readonly_tool_call_allowed({
            "name": "call_mcp_tool", "kind": "other",
            "rawInput": {"ServerName": "grafana", "ToolName": "create_annotation"},
        }, dynamic))

    def test_image_inputs_produce_acp_image_blocks(self):
        blocks = _image_inputs((PNG_DATA_URI,))
        self.assertEqual(len(blocks), 1)
        self.assertEqual(blocks[0]["type"], "image")
        self.assertEqual(blocks[0]["mimeType"], "image/png")
        self.assertEqual(blocks[0]["data"], PNG_DATA_URI.split(",", 1)[1])
        with self.assertRaises(ImageInputError):
            _image_inputs(("data:image/gif;base64,R0lGODlh",))


class AgyStdioClientTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.events: asyncio.Queue[CodexEvent] = asyncio.Queue()
        self.client = AppServerClient(
            sys.executable,
            extra_args=[str(FAKE_AGY)],
            model="claude-sonnet-5-5",
            reasoning_effort="xhigh",
            request_timeout=10,
        )
        self.client.on_event(self.events.put_nowait)
        await self.client.start()

    async def asyncTearDown(self):
        await self.client.close()

    async def next_event(self, kind: str, timeout: float = 5.0) -> CodexEvent:
        deadline = asyncio.get_running_loop().time() + timeout
        while True:
            remaining = deadline - asyncio.get_running_loop().time()
            event = await asyncio.wait_for(self.events.get(), max(0.05, remaining))
            if event.type == kind:
                return event

    async def test_session_turn_images_and_resume(self):
        sid = await self.client.create_thread(str(PROJECT_ROOT))
        turn_id = await self.client.start_turn(sid, "hello", images=(PNG_DATA_URI,))
        completed = await self.next_event("completed")
        self.assertEqual(completed.turn_id, turn_id)
        self.assertEqual(completed.status, "completed")
        self.assertIn("echo:hello [images=1]", completed.text)

        await self.client.resume_thread(sid, str(PROJECT_ROOT))
        with self.assertRaises(ThreadHistoryUnavailableError):
            await self.client.resume_thread("nonexistent-session", str(PROJECT_ROOT))

    async def test_resume_thread_falls_back_to_session_load_on_failed_read(self):
        from unittest.mock import patch
        from octopus.agy import _RpcError

        # 1. session/resume suggests session/load -> falls back and succeeds
        calls = []

        async def request_ok(method, params, **kwargs):
            calls.append(method)
            if method == "session/resume":
                raise _RpcError({"code": -32603, "message": "Failed to read session sid-1; retry, or load it with session/load"})
            return {"configOptions": []}

        with patch.object(self.client, "_request", side_effect=request_ok):
            await self.client.resume_thread("sid-1", str(PROJECT_ROOT))
        self.assertEqual(calls[:2], ["session/resume", "session/load"])

        # 2. Both session/resume and session/load fail -> raises ThreadHistoryUnavailableError
        calls.clear()

        async def request_fail(method, params, **kwargs):
            calls.append(method)
            raise _RpcError({"code": -32603, "message": "Failed to read session old-codex; retry, or load it with session/load"})

        with patch.object(self.client, "_request", side_effect=request_fail):
            with self.assertRaises(ThreadHistoryUnavailableError):
                await self.client.resume_thread("old-codex", str(PROJECT_ROOT))
        self.assertEqual(calls, ["session/resume", "session/load"])

    async def test_cancel_and_active_turn_guard(self):
        sid = await self.client.create_thread(str(PROJECT_ROOT))
        turn_id = await self.client.start_turn(sid, "WAIT_CANCEL")
        activity = await self.next_event("activity")
        self.assertIn("Reading slow file", activity.text)
        self.assertEqual(await self.client.active_turn(sid), turn_id)
        with self.assertRaises(ActiveTurnError):
            await self.client.start_turn(sid, "second")
        await self.client.interrupt(sid, turn_id)
        completed = await self.next_event("completed")
        self.assertEqual(completed.status, "interrupted")

    async def test_non_readonly_auto_mode_sets_mode_config_option(self):
        log_file = Path(tempfile.gettempdir()) / f"fake-agy-mode-{os.getpid()}.jsonl"
        log_file.unlink(missing_ok=True)
        self.addCleanup(lambda: log_file.unlink(missing_ok=True))
        prev = os.environ.get("FAKE_AGY_LOG")
        os.environ["FAKE_AGY_LOG"] = str(log_file)
        client = AgyClient(
            sys.executable,
            extra_args=[str(FAKE_AGY)],
            mode="auto",
            request_timeout=10,
        )
        try:
            await client.start()
            sid = await client.create_thread(str(PROJECT_ROOT))
            self.assertTrue(sid.startswith("agy-session-"))
        finally:
            await client.close()
            if prev is None:
                os.environ.pop("FAKE_AGY_LOG", None)
            else:
                os.environ["FAKE_AGY_LOG"] = prev
        entries = [json.loads(line) for line in log_file.read_text(encoding="utf-8").splitlines() if line.strip()]
        self.assertTrue(any(
            e.get("method") == "session/set_config_option"
            and e.get("params", {}).get("configId") == "mode"
            and e.get("params", {}).get("value") == "auto"
            for e in entries
        ))

    async def test_non_readonly_approval_flow_and_auto_read(self):
        sid = await self.client.create_thread(str(PROJECT_ROOT))
        # Read tools auto-allow without prompting user
        await self.client.start_turn(sid, "ASK_READ_PERMISSION")
        done_read = await self.next_event("completed")
        self.assertEqual(done_read.text, "read_permission=allow")

        # Write tools emit approval event and wait for respond_approval
        await self.client.start_turn(sid, "ASK_WRITE_PERMISSION")
        approval = await self.next_event("approval")
        self.assertEqual(approval.kind, "fileChange")
        await self.client.respond_approval(approval.request_id, "accept")
        done_write = await self.next_event("completed")
        self.assertEqual(done_write.text, "permission=allow")


class AgyHostWebSocketIntegrationTests(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        self.tempdir = tempfile.TemporaryDirectory()
        self.root = Path(self.tempdir.name).resolve()
        self.workspace = self.root / "workspace"
        self.workspace.mkdir()
        self.token = "t" * 48
        self.token_file = self.root / "token"
        self.token_file.write_text(self.token, encoding="utf-8")

        host_config = HostConfig(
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
        self.host = AgyHostServer(host_config, tool_timeout=30.0)
        await self.host.start()

    async def asyncTearDown(self):
        await self.host.close()
        self.tempdir.cleanup()

    async def test_readonly_attestation_permission_denial_and_mcp_tool_roundtrip(self):
        tool_calls: list[tuple[str, str, str, dict]] = []

        async def handle_tool(thread_id: str, turn_id: str, name: str, arguments: dict) -> dict:
            tool_calls.append((thread_id, turn_id, name, arguments))
            return {"ok": True, "tool": name, "args": arguments}

        events: asyncio.Queue[CodexEvent] = asyncio.Queue()
        client = AgyClient(
            url=f"ws://127.0.0.1:{self.host.ws_port}",
            token_file=str(self.token_file),
            read_only=True,
            tool_specs=TOOL_SPECS,
            tool_handler=handle_tool,
            reasoning_effort="max",  # maps cleanly to xhigh
            request_timeout=10,
        )
        client.on_event(events.put_nowait)
        await client.start()
        try:
            sid = await client.create_thread(str(self.workspace))

            # Write permission must be auto-denied in read-only mode
            await client.start_turn(sid, "ASK_WRITE_PERMISSION")
            while (ev := await asyncio.wait_for(events.get(), 5)).type != "completed":
                pass
            self.assertEqual(ev.text, "permission=deny")

            # When AGY aborts silently after a read-only denial, emit a clear explanation
            await client.start_turn(sid, "DENY_AND_ABORT")
            while (ev := await asyncio.wait_for(events.get(), 5)).type != "completed":
                pass
            self.assertEqual(ev.status, "completed")
            self.assertIn("edit_file", ev.text)
            self.assertIn("只读模式", ev.text)

            # Controlled query MCP tool round-trips through agy_mcp_bridge -> AgyHostServer -> Bridge._query_tool
            turn_id = await client.start_turn(sid, "CALL_MCP_TOOL:docs_search")
            while (ev := await asyncio.wait_for(events.get(), 10)).type != "completed":
                pass
            self.assertEqual(ev.status, "completed")
            parsed = json.loads(ev.text)
            self.assertEqual(parsed, {"ok": True, "tool": "docs_search", "args": {"query": "order"}})
            self.assertEqual(len(tool_calls), 1)
            self.assertEqual(tool_calls[0][0], sid)
            self.assertEqual(tool_calls[0][1], turn_id)
            # Synthetic toolSummary must have been stripped by agy_mcp_bridge
            self.assertEqual(tool_calls[0][3], {"query": "order"})
        finally:
            await client.close()

    async def test_readonly_client_rejects_non_readonly_host(self):
        non_ro_config = HostConfig(
            port=0,
            token=self.token,
            executable=sys.executable,
            extra_args=(str(FAKE_AGY),),
            workspace=self.workspace,
            read_only=False,
            developer_instructions="",
            env=dict(os.environ),
            proxy_enabled=False,
        )
        non_ro_host = AgyHostServer(non_ro_config)
        await non_ro_host.start()
        try:
            client = AgyClient(
                url=f"ws://127.0.0.1:{non_ro_host.ws_port}",
                token_file=str(self.token_file),
                read_only=True,
                request_timeout=10,
            )
            with self.assertRaisesRegex(RuntimeError, "只读隔离配置校验失败"):
                await client.start()
            await client.close()
        finally:
            await non_ro_host.close()
