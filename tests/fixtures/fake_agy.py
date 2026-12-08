"""Controlled ACP peer for tests. Does not import or execute real AGY."""
from __future__ import annotations

import asyncio
import json
import os
import subprocess
import sys
from typing import Any


CONFIG_OPTIONS = [
    {
        "id": "model",
        "name": "Model",
        "category": "model",
        "type": "select",
        "currentValue": "gemini-4-neon",
        "options": [
            {"value": "gemini-4-neon", "name": "Gemini 4 Neon"},
            {"value": "claude-sonnet-5-5", "name": "Claude Sonnet 5.5"},
        ],
    },
    {
        "id": "thought_level",
        "name": "Thinking Level",
        "category": "thought_level",
        "type": "select",
        "currentValue": "high",
        "options": [
            {"value": "low", "name": "Low"},
            {"value": "medium", "name": "Medium"},
            {"value": "high", "name": "High"},
            {"value": "xhigh", "name": "Extra"},
        ],
    },
    {
        "id": "mode",
        "name": "Mode",
        "category": "mode",
        "type": "select",
        "currentValue": "default",
        "options": [
            {"value": "default", "name": "Default"},
            {"value": "auto", "name": "Auto"},
        ],
    },
]


class FakeAcpServer:
    def __init__(self) -> None:
        self.sessions: dict[str, dict[str, Any]] = {}
        self.serial = 0
        self.perm_serial = 0
        self.pending_perms: dict[str, asyncio.Future[dict[str, Any]]] = {}
        self.active_prompts: dict[str, asyncio.Task[None]] = {}
        self.cancelled_sessions: set[str] = set()
        self.log_path = os.environ.get("FAKE_AGY_LOG")

    def log(self, entry: dict[str, Any]) -> None:
        if self.log_path:
            with open(self.log_path, "a", encoding="utf-8") as fh:
                fh.write(json.dumps(entry, ensure_ascii=False) + "\n")

    def write(self, message: dict[str, Any]) -> None:
        sys.stdout.write(json.dumps(message, ensure_ascii=False) + "\n")
        sys.stdout.flush()

    async def request_permission(self, session_id: str, tool_call: dict[str, Any]) -> str:
        self.perm_serial += 1
        req_id = f"perm-{self.perm_serial}"
        fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
        self.pending_perms[req_id] = fut
        self.write({
            "jsonrpc": "2.0",
            "id": req_id,
            "method": "session/request_permission",
            "params": {
                "sessionId": session_id,
                "toolCall": tool_call,
                "options": [
                    {"optionId": "allow", "name": "Allow", "kind": "allow_once"},
                    {"optionId": "deny", "name": "Deny", "kind": "reject_once"},
                ],
            },
        })
        result = await fut
        outcome = result.get("outcome") if isinstance(result, dict) else {}
        if isinstance(outcome, dict) and outcome.get("outcome") == "selected":
            return str(outcome.get("optionId", "deny"))
        return "deny"

    async def handle_prompt(self, rpc_id: Any, params: dict[str, Any]) -> None:
        sid = params["sessionId"]
        prompt = params.get("prompt") or []
        text = "\n".join(b.get("text", "") for b in prompt if isinstance(b, dict) and b.get("type") == "text")
        images = [b for b in prompt if isinstance(b, dict) and b.get("type") == "image"]
        self.cancelled_sessions.discard(sid)
        session = self.sessions.get(sid, {})
        self.log({"event": "prompt", "sessionId": sid, "text": text, "image_count": len(images),
                  "config": dict(session.get("config", {}))})

        if "TOPIC_CLASSIFY_JSON:" in text:
            try:
                outer = json.loads(text)
                inner_text = outer["current_message"]["text"]
            except Exception:
                inner_text = text
            payload = inner_text.split("TOPIC_CLASSIFY_JSON:", 1)[1].strip()
            self.write({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": sid, "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": payload},
                }},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        if "TOPIC_TRY_TOOL" in text:
            await self.request_permission(sid, {
                "name": "read_file", "kind": "read", "title": "Read file", "rawInput": {"Path": "/etc/hosts"},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        if "DENY_AND_ABORT" in text:
            await self.request_permission(sid, {
                "name": "edit_file", "kind": "edit", "title": "Edit app.py", "rawInput": {"Path": "app.py"},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "cancelled"}})
            return

        if "ASK_WRITE_PERMISSION" in text:
            choice = await self.request_permission(sid, {
                "name": "edit_file", "kind": "edit", "title": "Edit app.py", "rawInput": {"Path": "app.py"},
            })
            self.write({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": sid, "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"permission={choice}"},
                }},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        if "ASK_READ_PERMISSION" in text:
            choice = await self.request_permission(sid, {
                "name": "read_file", "kind": "read", "title": "Read app.py", "rawInput": {"Path": "app.py"},
            })
            self.write({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": sid, "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": f"read_permission={choice}"},
                }},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        if "CALL_MCP_TOOL:" in text:
            tool_name = text.split("CALL_MCP_TOOL:", 1)[1].strip()
            servers = session.get("mcpServers") or []
            if not servers:
                self.write({
                    "jsonrpc": "2.0",
                    "method": "session/update",
                    "params": {"sessionId": sid, "update": {
                        "sessionUpdate": "agent_message_chunk",
                        "content": {"type": "text", "text": "no_mcp_server"},
                    }},
                })
                self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
                return
            choice = await self.request_permission(sid, {
                "name": f"mcp_octopus_queries_b355067e_{tool_name}",
                "kind": "other",
                "title": f"Run mcp_octopus_queries_b355067e_{tool_name}",
                "rawInput": {"query": "order", "toolSummary": "synthetic summary"},
            })
            if choice != "allow":
                out_text = f"denied:{tool_name}"
            else:
                server = servers[0]
                env = dict(os.environ)
                for item in server.get("env") or []:
                    env[item["name"]] = item["value"]
                proc = await asyncio.create_subprocess_exec(
                    server["command"], *server.get("args", []),
                    stdin=asyncio.subprocess.PIPE,
                    stdout=asyncio.subprocess.PIPE,
                    stderr=asyncio.subprocess.PIPE,
                    env=env,
                )
                assert proc.stdin and proc.stdout
                for msg in (
                    {"jsonrpc": "2.0", "id": 1, "method": "initialize", "params": {"protocolVersion": "2024-11-05"}},
                    {"jsonrpc": "2.0", "method": "notifications/initialized", "params": {}},
                    {"jsonrpc": "2.0", "id": 2, "method": "tools/list", "params": {}},
                    {"jsonrpc": "2.0", "id": 3, "method": "tools/call", "params": {
                        "name": tool_name,
                        "arguments": {"query": "order", "toolSummary": "must be stripped"},
                    }},
                ):
                    proc.stdin.write((json.dumps(msg) + "\n").encode())
                    await proc.stdin.drain()
                out_text = ""
                while line := await proc.stdout.readline():
                    resp = json.loads(line)
                    if resp.get("id") == 3:
                        out_text = resp["result"]["content"][0]["text"]
                        break
                proc.stdin.close()
                await proc.wait()
            self.write({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": sid, "update": {
                    "sessionUpdate": "agent_message_chunk",
                    "content": {"type": "text", "text": out_text},
                }},
            })
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        if "WAIT_CANCEL" in text:
            self.write({
                "jsonrpc": "2.0",
                "method": "session/update",
                "params": {"sessionId": sid, "update": {
                    "sessionUpdate": "tool_call",
                    "toolCallId": "call_1",
                    "name": "read_file",
                    "title": "Reading slow file",
                }},
            })
            for _ in range(100):
                if sid in self.cancelled_sessions:
                    self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "cancelled"}})
                    return
                await asyncio.sleep(0.05)
            self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})
            return

        # Default echo behavior
        reply = f"echo:{text}" + (f" [images={len(images)}]" if images else "")
        self.write({
            "jsonrpc": "2.0",
            "method": "session/update",
            "params": {"sessionId": sid, "update": {
                "sessionUpdate": "agent_message_chunk",
                "content": {"type": "text", "text": reply},
            }},
        })
        self.write({"jsonrpc": "2.0", "id": rpc_id, "result": {"stopReason": "end_turn"}})

    async def run(self) -> None:
        loop = asyncio.get_running_loop()
        reader = asyncio.StreamReader()
        protocol = asyncio.StreamReaderProtocol(reader)
        await loop.connect_read_pipe(lambda: protocol, sys.stdin)

        while line := await reader.readline():
            stripped = line.strip()
            if not stripped:
                continue
            msg = json.loads(stripped)
            msg_id = msg.get("id")
            method = msg.get("method")
            params = msg.get("params") or {}

            if not method and msg_id is not None:
                fut = self.pending_perms.pop(msg_id, None)
                if fut and not fut.done():
                    fut.set_result(msg.get("result", {}))
                continue

            self.log({"method": method, "params": params})

            if method == "initialize":
                self.write({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": 1,
                        "agentCapabilities": {
                            "loadSession": True,
                            "promptCapabilities": {"image": True, "audio": False, "embeddedContext": True},
                            "sessionCapabilities": {"resume": {}, "close": {}, "load": {}, "list": {}},
                            "_meta": {"antigravity": {"systemPrompt": {"append": True}}},
                        },
                        "agentInfo": {"name": "Fake Antigravity ACP Server", "version": "1.5.22-test"},
                    },
                })
            elif method == "session/new":
                self.serial += 1
                sid = f"agy-session-{self.serial}"
                self.sessions[sid] = {
                    "cwd": params.get("cwd"),
                    "mcpServers": params.get("mcpServers", []),
                    "_meta": params.get("_meta"),
                    "config": {"model": "gemini-4-neon", "thought_level": "high", "mode": "default"},
                }
                self.write({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "sessionId": sid,
                        "configOptions": CONFIG_OPTIONS,
                    },
                })
            elif method == "session/resume":
                sid = params.get("sessionId")
                if sid not in self.sessions:
                    self.write({
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "error": {"code": -32002, "message": f"Session not found: {sid}"},
                    })
                else:
                    self.sessions[sid]["mcpServers"] = params.get("mcpServers", [])
                    self.write({
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "result": {"sessionId": sid, "configOptions": CONFIG_OPTIONS},
                    })
            elif method == "session/set_config_option":
                sid = params.get("sessionId")
                if sid in self.sessions:
                    self.sessions[sid]["config"][params["configId"]] = params["value"]
                self.write({"jsonrpc": "2.0", "id": msg_id, "result": {"configOptions": CONFIG_OPTIONS}})
            elif method == "session/close":
                sid = params.get("sessionId")
                self.sessions.pop(sid, None)
                self.write({"jsonrpc": "2.0", "id": msg_id, "result": {}})
            elif method == "session/cancel":
                sid = params.get("sessionId")
                if isinstance(sid, str):
                    self.cancelled_sessions.add(sid)
            elif method == "session/prompt":
                sid = params["sessionId"]
                task = asyncio.create_task(self.handle_prompt(msg_id, params))
                self.active_prompts[sid] = task
                task.add_done_callback(lambda _, s=sid: self.active_prompts.pop(s, None))
            else:
                if msg_id is not None:
                    self.write({
                        "jsonrpc": "2.0",
                        "id": msg_id,
                        "error": {"code": -32601, "message": f"Unknown method: {method}"},
                    })


if __name__ == "__main__":
    asyncio.run(FakeAcpServer().run())
