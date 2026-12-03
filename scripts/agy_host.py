"""Launch the host AGY ACP WebSocket bridge with project-local settings.

Pure Python 3.12+ standard library so the host requires no extra packages.
Exposes an authenticated loopback-only RFC 6455 WebSocket server to the Docker
bridge container and multiplexes JSON-RPC 2.0 traffic with ``agy acp`` plus a
loopback MCP callback bridge for Octopus controlled query tools.
"""
from __future__ import annotations

import asyncio
import base64
from dataclasses import dataclass
import hashlib
import hmac
import json
import os
from pathlib import Path
import re
import secrets
import shlex
import shutil
import signal
import struct
import sys
from typing import Any
from urllib.parse import urlsplit

PROJECT_ROOT = Path(__file__).resolve().parent.parent
LOCAL_HOSTS = ("localhost", "127.0.0.1", "::1", "host.docker.internal")
WS_GUID = "258EAFA5-E914-47DA-95CA-C5AB0DC85B11"
MAX_WS_MESSAGE_BYTES = 8 * 1024 * 1024
MAX_HTTP_BODY_BYTES = 256 * 1024
MCP_BRIDGE_SCRIPT = PROJECT_ROOT / "scripts" / "agy_mcp_bridge.py"

_ENV_KEYS = (
    "AGY_PORT", "CODEX_PORT",
    "AGY_PROXY_URL", "CODEX_PROXY_URL",
    "AGY_READ_ONLY", "CODEX_READ_ONLY",
    "AGY_WORKSPACE", "CODEX_WORKSPACE",
    "AGY_EXECUTABLE", "CODEX_EXECUTABLE",
    "AGY_DIAGNOSTICS_ENABLED", "CODEX_DIAGNOSTICS_ENABLED",
)
_ENV_KEY_PATTERN = re.compile(
    r"^\s*(?:export\s+)?(" + "|".join(_ENV_KEYS) + r")\s*=\s*(.*)$"
)


def _unique_json_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate policy field")
        result[key] = value
    return result


def project_settings(project_root: Path | None = None) -> dict[str, str]:
    path = (project_root or PROJECT_ROOT) / ".env"
    if not path.is_file():
        return {}
    settings: dict[str, str] = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        match = _ENV_KEY_PATTERN.match(line)
        if match:
            # Parse only host settings; never source .env as shell code.
            values = shlex.split(match[2], comments=True, posix=True)
            if len(values) > 1:
                raise ValueError(f"{match[1]} must contain one value")
            settings[match[1]] = values[0] if values else ""
    return settings


def _setting(
    env: dict[str, str],
    settings: dict[str, str],
    primary: str,
    legacy: str,
    default: str = "",
) -> str:
    for source in (env, settings):
        if primary in source and source[primary] != "":
            return source[primary]
        if legacy in source and source[legacy] != "":
            return source[legacy]
    return default


def resolve_token_path(project_root: Path | None = None) -> Path:
    root = project_root or PROJECT_ROOT
    secrets_dir = root / ".secrets"
    for name in ("agy_token", "codex_token"):
        candidate = secrets_dir / name
        if candidate.is_file() and candidate.stat().st_size > 0:
            return candidate
    raise ValueError("Missing AGY/Codex authentication token. Run scripts/bootstrap.sh first")


def load_policy_instructions(read_only: bool, diagnostics_enabled: str, project_root: Path | None = None) -> str:
    root = project_root or PROJECT_ROOT
    if read_only:
        candidates = (
            root / "config" / "agy-readonly.json",
            root / "config" / "codex-readonly.json",
        )
        for path in candidates:
            if path.is_file():
                policy = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
                instructions = policy.get("developer_instructions") if isinstance(policy, dict) else None
                if not isinstance(instructions, str) or not instructions.strip():
                    raise ValueError("Invalid read-only policy developer_instructions")
                instructions.encode("utf-8")
                return instructions
        raise ValueError("Missing read-only policy file")

    setting = diagnostics_enabled.strip().lower()
    if setting == "false":
        return ""
    if setting != "true":
        raise ValueError("AGY_DIAGNOSTICS_ENABLED / CODEX_DIAGNOSTICS_ENABLED must be true or false")
    path = root / "config" / "codex-diagnostics.json"
    policy = json.loads(path.read_text(encoding="utf-8"), object_pairs_hook=_unique_json_object)
    instructions = policy.get("developer_instructions") if isinstance(policy, dict) else None
    if not isinstance(instructions, str) or not instructions.strip():
        raise ValueError("Invalid diagnostics policy structure")
    instructions.encode("utf-8")
    return instructions


def build_host_env(env: dict[str, str], proxy: str) -> dict[str, str]:
    updated = dict(env)
    if proxy:
        try:
            parsed = urlsplit(proxy)
            valid = (
                parsed.scheme in {"http", "https", "socks5", "socks5h"}
                and bool(parsed.hostname)
                and (parsed.port is None or 1 <= parsed.port <= 65535)
                and parsed.path in {"", "/"}
                and not parsed.query and not parsed.fragment
                and not any(c.isspace() for c in proxy)
            )
        except ValueError:
            valid = False
        if not valid:
            raise ValueError("AGY_PROXY_URL / CODEX_PROXY_URL must be a valid HTTP(S) or SOCKS5 proxy URL")
        for name in ("HTTP_PROXY", "HTTPS_PROXY", "ALL_PROXY"):
            updated[name] = updated[name.lower()] = proxy

    bypass: list[str] = []
    for entry in (updated.get("NO_PROXY", "") + "," + updated.get("no_proxy", "")).split(",") + list(LOCAL_HOSTS):
        entry = entry.strip()
        if entry and entry not in bypass:
            bypass.append(entry)
    updated["NO_PROXY"] = updated["no_proxy"] = ",".join(bypass)
    return updated


@dataclass(frozen=True)
class HostConfig:
    port: int
    token: str
    executable: str
    extra_args: tuple[str, ...]
    workspace: Path
    read_only: bool
    developer_instructions: str
    env: dict[str, str]
    proxy_enabled: bool


def resolve_host_config(
    env: dict[str, str] | None = None,
    *,
    project_root: Path | None = None,
) -> HostConfig:
    root = project_root or PROJECT_ROOT
    base_env = dict(os.environ if env is None else env)
    settings = project_settings(root)

    port_raw = _setting(base_env, settings, "AGY_PORT", "CODEX_PORT", "4500") or "4500"
    if not re.fullmatch(r"[0-9]+", port_raw) or not 1 <= int(port_raw) <= 65535:
        raise ValueError("AGY_PORT / CODEX_PORT must be an integer between 1 and 65535")
    port = int(port_raw)

    token_path = resolve_token_path(root)
    token = token_path.read_text(encoding="utf-8").strip()
    if len(token) < 32 or any(ch.isspace() for ch in token):
        raise ValueError("Authentication token must be at least 32 non-whitespace characters")

    read_only_raw = _setting(base_env, settings, "AGY_READ_ONLY", "CODEX_READ_ONLY", "false").lower().strip()
    if read_only_raw not in {"true", "false"}:
        raise ValueError("AGY_READ_ONLY / CODEX_READ_ONLY must be true or false")
    read_only = read_only_raw == "true"

    diagnostics_raw = _setting(
        base_env, settings, "AGY_DIAGNOSTICS_ENABLED", "CODEX_DIAGNOSTICS_ENABLED", "false"
    )
    instructions = load_policy_instructions(read_only, diagnostics_raw, project_root=root)

    workspace_raw = _setting(
        base_env, settings, "AGY_WORKSPACE", "CODEX_WORKSPACE", str(Path.home() / "Projects" / "rere")
    )
    workspace = Path(workspace_raw).expanduser()
    if not workspace.is_absolute() or not workspace.is_dir():
        raise ValueError("AGY_WORKSPACE / CODEX_WORKSPACE must be an existing absolute directory")
    workspace = workspace.resolve()

    exe_name = _setting(base_env, settings, "AGY_EXECUTABLE", "CODEX_EXECUTABLE", "agy") or "agy"
    selected = shutil.which(exe_name, path=base_env.get("PATH"))
    if not selected:
        raise ValueError(f"The {exe_name} executable is not available on PATH")
    executable = str(Path(selected).absolute())

    proxy = _setting(base_env, settings, "AGY_PROXY_URL", "CODEX_PROXY_URL", "")
    host_env = build_host_env(base_env, proxy)

    return HostConfig(
        port=port,
        token=token,
        executable=executable,
        extra_args=(),
        workspace=workspace,
        read_only=read_only,
        developer_instructions=instructions,
        env=host_env,
        proxy_enabled=bool(proxy),
    )


def build_agy_command(config: HostConfig) -> list[str]:
    argv = [config.executable, *config.extra_args, "acp", "--disable-telemetry"]
    if config.read_only:
        argv.append("--sandbox")
    return argv


class _WebSocketClosed(Exception):
    pass


class _WebSocketConn:
    """Minimal RFC 6455 server-side WebSocket connection over asyncio streams."""

    def __init__(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter):
        self.reader = reader
        self.writer = writer
        self._write_lock = asyncio.Lock()
        self.closed = False

    async def recv_text(self) -> str:
        fragments: list[bytes] = []
        total = 0
        expect_continuation = False
        while True:
            header = await self._read_exact(2)
            first, second = header[0], header[1]
            fin = bool(first & 0x80)
            rsv = first & 0x70
            opcode = first & 0x0F
            masked = bool(second & 0x80)
            length = second & 0x7F
            if rsv or not masked:
                await self.close(1002)
                raise _WebSocketClosed("protocol error")
            if length == 126:
                (length,) = struct.unpack("!H", await self._read_exact(2))
            elif length == 127:
                (length,) = struct.unpack("!Q", await self._read_exact(8))
            if length > MAX_WS_MESSAGE_BYTES:
                await self.close(1009)
                raise _WebSocketClosed("message too big")
            mask_key = await self._read_exact(4)
            payload = bytearray(await self._read_exact(length))
            for idx in range(length):
                payload[idx] ^= mask_key[idx & 3]
            data = bytes(payload)

            if opcode == 0x8:  # Close
                await self.close(1000)
                raise _WebSocketClosed("client closed")
            if opcode == 0x9:  # Ping
                await self._send_frame(0xA, data)
                continue
            if opcode == 0xA:  # Pong
                continue
            if opcode == 0x1:  # Text
                if expect_continuation:
                    await self.close(1002)
                    raise _WebSocketClosed("unexpected text frame")
                total += len(data)
                if total > MAX_WS_MESSAGE_BYTES:
                    await self.close(1009)
                    raise _WebSocketClosed("message too big")
                fragments.append(data)
                if fin:
                    return b"".join(fragments).decode("utf-8")
                expect_continuation = True
            elif opcode == 0x0:  # Continuation
                if not expect_continuation:
                    await self.close(1002)
                    raise _WebSocketClosed("unexpected continuation frame")
                total += len(data)
                if total > MAX_WS_MESSAGE_BYTES:
                    await self.close(1009)
                    raise _WebSocketClosed("message too big")
                fragments.append(data)
                if fin:
                    return b"".join(fragments).decode("utf-8")
            else:
                await self.close(1003)
                raise _WebSocketClosed("unsupported opcode")

    async def send_text(self, text: str) -> None:
        await self._send_frame(0x1, text.encode("utf-8"))

    async def _send_frame(self, opcode: int, data: bytes) -> None:
        if self.closed:
            raise _WebSocketClosed("connection closed")
        length = len(data)
        if length < 126:
            header = struct.pack("!BB", 0x80 | opcode, length)
        elif length < 65536:
            header = struct.pack("!BBH", 0x80 | opcode, 126, length)
        else:
            header = struct.pack("!BBQ", 0x80 | opcode, 127, length)
        async with self._write_lock:
            if self.closed:
                raise _WebSocketClosed("connection closed")
            self.writer.write(header + data)
            await self.writer.drain()

    async def close(self, code: int = 1000) -> None:
        if self.closed:
            return
        self.closed = True
        try:
            payload = struct.pack("!H", code)
            header = struct.pack("!BB", 0x88, len(payload))
            self.writer.write(header + payload)
            await self.writer.drain()
        except Exception:
            pass
        try:
            self.writer.close()
            await self.writer.wait_closed()
        except Exception:
            pass

    async def _read_exact(self, n: int) -> bytes:
        try:
            return await self.reader.readexactly(n)
        except (asyncio.IncompleteReadError, ConnectionError, OSError) as exc:
            raise _WebSocketClosed("eof") from exc


async def _upgrade_websocket(
    reader: asyncio.StreamReader,
    writer: asyncio.StreamWriter,
    expected_token: str,
) -> _WebSocketConn | None:
    try:
        raw = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
    except Exception:
        writer.close()
        return None
    if len(raw) > 16384:
        writer.write(b"HTTP/1.1 431 Request Header Fields Too Large\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        return None
    lines = raw.decode("latin-1", errors="replace").split("\r\n")
    request_line = lines[0].split(" ")
    if len(request_line) < 3 or request_line[0] != "GET":
        writer.write(b"HTTP/1.1 405 Method Not Allowed\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        return None
    headers: dict[str, str] = {}
    for line in lines[1:]:
        if ":" in line:
            key, value = line.split(":", 1)
            headers[key.strip().lower()] = value.strip()
    auth = headers.get("authorization", "")
    prefix = "Bearer "
    supplied = auth[len(prefix):] if auth.startswith(prefix) else ""
    if not supplied or not hmac.compare_digest(supplied, expected_token):
        writer.write(b"HTTP/1.1 401 Unauthorized\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        return None
    ws_key = headers.get("sec-websocket-key", "")
    if (headers.get("upgrade", "").lower() != "websocket"
            or "upgrade" not in headers.get("connection", "").lower()
            or not ws_key):
        writer.write(b"HTTP/1.1 400 Bad Request\r\nConnection: close\r\n\r\n")
        await writer.drain()
        writer.close()
        return None
    accept = base64.b64encode(hashlib.sha1((ws_key + WS_GUID).encode("ascii")).digest()).decode("ascii")
    response = (
        "HTTP/1.1 101 Switching Protocols\r\n"
        "Upgrade: websocket\r\n"
        "Connection: Upgrade\r\n"
        f"Sec-WebSocket-Accept: {accept}\r\n\r\n"
    )
    writer.write(response.encode("ascii"))
    await writer.drain()
    return _WebSocketConn(reader, writer)


class AgyHostServer:
    """Host server bridging an authenticated WebSocket client to ``agy acp``."""

    def __init__(
        self,
        config: HostConfig,
        *,
        host: str = "127.0.0.1",
        mcp_bridge_script: Path | None = None,
        python_executable: str | None = None,
        tool_timeout: float = 480.0,
    ):
        self.config = config
        self.host = host
        self.mcp_bridge_script = mcp_bridge_script or MCP_BRIDGE_SCRIPT
        self.python_executable = python_executable or sys.executable
        self.tool_timeout = tool_timeout

        self._ws_server: asyncio.AbstractServer | None = None
        self._mcp_server: asyncio.AbstractServer | None = None
        self._mcp_port: int = 0
        self._clients: set[_WebSocketConn] = set()
        self._primary_ws: _WebSocketConn | None = None

        self._proc: asyncio.subprocess.Process | None = None
        self._proc_lock = asyncio.Lock()
        self._proc_write_lock = asyncio.Lock()
        self._proc_tasks: set[asyncio.Task[Any]] = set()
        self._initialized_result: dict[str, Any] | None = None
        self._init_waiters: list[tuple[_WebSocketConn, Any]] = []

        # Pending RPC tracking (bridge -> agy acp)
        self._rpc_serial = 0
        self._rpc_owners: dict[str, tuple[_WebSocketConn, Any]] = {}   # host_rpc_id -> (ws, client_rpc_id)
        self._pending_new_sessions: dict[str, tuple[_WebSocketConn, str]] = {}  # host_rpc_id -> (ws, callback_token)
        self._pending_prompts: dict[str, str] = {}        # host_rpc_id -> session_id
        self._active_turns: dict[str, str] = {}           # session_id -> turn_id
        self._session_owners: dict[str, _WebSocketConn] = {}  # session_id -> ws
        self._session_tokens: dict[str, str] = {}         # callback_token -> session_id
        self._token_by_session: dict[str, str] = {}       # session_id -> callback_token

        # Pending host -> bridge tool calls
        self._tool_serial = 0
        self._pending_tool_calls: dict[str, tuple[_WebSocketConn, asyncio.Future[dict[str, Any]]]] = {}
        self._closed = False

    @property
    def ws_port(self) -> int:
        assert self._ws_server and self._ws_server.sockets
        return self._ws_server.sockets[0].getsockname()[1]

    @property
    def mcp_port(self) -> int:
        return self._mcp_port

    async def start(self) -> None:
        self._mcp_server = await asyncio.start_server(self._handle_mcp_http, "127.0.0.1", 0)
        self._mcp_port = self._mcp_server.sockets[0].getsockname()[1]
        self._ws_server = await asyncio.start_server(
            self._handle_ws_client, self.host, self.config.port, limit=MAX_WS_MESSAGE_BYTES
        )

    async def close(self) -> None:
        self._closed = True
        for ws in list(self._clients):
            await ws.close(1001)
        self._clients.clear()
        self._primary_ws = None
        for server in (self._ws_server, self._mcp_server):
            if server is not None:
                server.close()
                await server.wait_closed()
        self._ws_server = None
        self._mcp_server = None
        for _, fut in self._pending_tool_calls.values():
            if not fut.done():
                fut.set_exception(ConnectionError("Host server closed"))
        self._pending_tool_calls.clear()
        await self._stop_proc()

    async def _ensure_proc(self) -> asyncio.subprocess.Process:
        async with self._proc_lock:
            if self._proc is not None and self._proc.returncode is None:
                return self._proc
            self._initialized_result = None
            argv = build_agy_command(self.config)
            proc = await asyncio.create_subprocess_exec(
                *argv,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.PIPE,
                cwd=str(self.config.workspace),
                env=self.config.env,
                limit=MAX_WS_MESSAGE_BYTES,
            )
            self._proc = proc
            for coro in (self._read_proc_stdout(proc), self._drain_proc_stderr(proc), self._watch_proc_exit(proc)):
                task = asyncio.create_task(coro)
                self._proc_tasks.add(task)
                task.add_done_callback(self._proc_tasks.discard)
            return proc

    async def _stop_proc(self) -> None:
        proc = self._proc
        self._proc = None
        self._initialized_result = None
        if proc is not None:
            if proc.stdin is not None:
                try:
                    proc.stdin.close()
                except Exception:
                    pass
            if proc.returncode is None:
                try:
                    proc.terminate()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(proc.wait(), timeout=2.0)
                except TimeoutError:
                    try:
                        proc.kill()
                    except ProcessLookupError:
                        pass
                    await proc.wait()
        tasks = list(self._proc_tasks)
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    async def _send_to_proc(self, message: dict[str, Any]) -> None:
        proc = await self._ensure_proc()
        if proc.stdin is None or proc.returncode is not None:
            raise ConnectionError("AGY ACP process is not running")
        line = (json.dumps(message, ensure_ascii=False) + "\n").encode("utf-8")
        async with self._proc_write_lock:
            proc.stdin.write(line)
            await proc.stdin.drain()

    async def _send_to_ws(self, ws: _WebSocketConn | None, message: dict[str, Any]) -> None:
        if ws is None or ws.closed:
            return
        try:
            await ws.send_text(json.dumps(message, ensure_ascii=False))
        except Exception:
            await ws.close(1011)

    def _owner_for_session(self, session_id: str | None) -> _WebSocketConn | None:
        if isinstance(session_id, str):
            owner = self._session_owners.get(session_id)
            if owner is not None and not owner.closed:
                return owner
        if self._primary_ws is not None and not self._primary_ws.closed:
            return self._primary_ws
        for client in self._clients:
            if not client.closed:
                return client
        return None

    async def _drain_proc_stderr(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stderr is not None
        while await proc.stderr.read(8192):
            pass

    async def _watch_proc_exit(self, proc: asyncio.subprocess.Process) -> None:
        await proc.wait()
        if self._proc is proc:
            self._proc = None
            self._initialized_result = None
            self._init_waiters.clear()
            self._active_turns.clear()
            self._pending_prompts.clear()
            self._pending_new_sessions.clear()
            self._rpc_owners.clear()
            for _, fut in self._pending_tool_calls.values():
                if not fut.done():
                    fut.set_exception(ConnectionError("AGY ACP process exited"))
            self._pending_tool_calls.clear()
            for ws in list(self._clients):
                if not ws.closed:
                    await ws.close(1011)

    async def _read_proc_stdout(self, proc: asyncio.subprocess.Process) -> None:
        assert proc.stdout is not None
        try:
            while line := await proc.stdout.readline():
                if self._proc is not proc:
                    return
                stripped = line.strip()
                if not stripped:
                    continue
                try:
                    message = json.loads(stripped)
                except ValueError:
                    continue
                if not isinstance(message, dict):
                    continue
                await self._handle_proc_message(message)
        except Exception:
            pass

    async def _handle_proc_message(self, message: dict[str, Any]) -> None:
        msg_id = message.get("id")
        method = message.get("method")
        if not method and msg_id is not None:
            key = str(msg_id)
            # Track initialize caching & fan-out to concurrent waiters
            if key == getattr(self, "_init_rpc_id", None):
                self._init_rpc_id = None
                if "result" in message:
                    self._initialized_result = message["result"]
                waiters = list(self._init_waiters)
                self._init_waiters.clear()
                self._rpc_owners.pop(key, None)
                for waiter_ws, waiter_id in waiters:
                    await self._send_to_ws(waiter_ws, {**message, "id": waiter_id})
                return
            # Track session/new token & owner binding
            new_info = self._pending_new_sessions.pop(key, None)
            if new_info and isinstance(message.get("result"), dict):
                owner_ws, token = new_info
                sid = message["result"].get("sessionId")
                if isinstance(sid, str) and sid:
                    self._session_owners[sid] = owner_ws
                    if token:
                        self._session_tokens[token] = sid
                        self._token_by_session[sid] = token
            # Track session/prompt completion
            prompt_sid = self._pending_prompts.pop(key, None)
            if prompt_sid:
                self._active_turns.pop(prompt_sid, None)
            owner = self._rpc_owners.pop(key, None)
            if owner is not None:
                target_ws, client_id = owner
                await self._send_to_ws(target_ws, {**message, "id": client_id})
            return

        # Notification or server request from agy acp -> route to session owner
        params = message.get("params") if isinstance(message.get("params"), dict) else {}
        sid = params.get("sessionId")
        target = self._owner_for_session(sid if isinstance(sid, str) else None)
        await self._send_to_ws(target, message)

    def _mcp_server_entry(self, token: str, dynamic_tools: list[dict[str, Any]]) -> dict[str, Any]:
        return {
            "name": "octopus_queries",
            "command": self.python_executable,
            "args": ["-u", str(self.mcp_bridge_script)],
            "env": [
                {"name": "OCTOPUS_MCP_URL", "value": f"http://127.0.0.1:{self._mcp_port}/tool"},
                {"name": "OCTOPUS_MCP_TOKEN", "value": token},
                {"name": "OCTOPUS_MCP_TOOLS", "value": json.dumps(dynamic_tools, ensure_ascii=False)},
                {"name": "OCTOPUS_MCP_TIMEOUT", "value": str(int(self.tool_timeout))},
            ],
        }

    def _alloc_host_rpc_id(self, ws: _WebSocketConn, client_id: Any) -> str:
        self._rpc_serial += 1
        host_id = f"host-rpc:{self._rpc_serial}"
        self._rpc_owners[host_id] = (ws, client_id)
        return host_id

    async def _handle_ws_client(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        ws = await _upgrade_websocket(reader, writer, self.config.token)
        if ws is None:
            return
        self._clients.add(ws)
        if self._primary_ws is None or self._primary_ws.closed:
            self._primary_ws = ws
        try:
            while not self._closed:
                raw = await ws.recv_text()
                try:
                    message = json.loads(raw)
                except ValueError:
                    await ws.close(1003)
                    return
                if not isinstance(message, dict):
                    await ws.close(1003)
                    return
                await self._handle_ws_message(ws, message)
        except _WebSocketClosed:
            pass
        finally:
            self._clients.discard(ws)
            if self._primary_ws is ws:
                self._primary_ws = next((c for c in self._clients if not c.closed), None)
            for rpc_id, (owner, fut) in list(self._pending_tool_calls.items()):
                if owner is ws:
                    self._pending_tool_calls.pop(rpc_id, None)
                    if not fut.done():
                        fut.set_exception(ConnectionError("Bridge WebSocket disconnected"))
            for sid, owner in list(self._session_owners.items()):
                if owner is ws:
                    del self._session_owners[sid]
            for host_id, (owner, _) in list(self._rpc_owners.items()):
                if owner is ws:
                    del self._rpc_owners[host_id]
            await ws.close(1000)

    async def _handle_ws_message(self, ws: _WebSocketConn, message: dict[str, Any]) -> None:
        method = message.get("method")
        msg_id = message.get("id")

        # Handle bridge responses to host-initiated octopus/tool/call requests
        if not method and isinstance(msg_id, str) and msg_id in self._pending_tool_calls:
            _, fut = self._pending_tool_calls.pop(msg_id)
            if not fut.done():
                if "error" in message:
                    fut.set_result({"success": False, "text": "Query tool execution failed."})
                else:
                    result = message.get("result") if isinstance(message.get("result"), dict) else {}
                    fut.set_result({
                        "success": result.get("success") is True,
                        "text": result.get("text") if isinstance(result.get("text"), str) else "",
                    })
            return

        if method == "octopus/hostInfo":
            if msg_id is not None:
                await self._send_to_ws(ws, {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "runtime": "agy",
                        "readOnly": self.config.read_only,
                        "sandbox": self.config.read_only,
                        "workspace": str(self.config.workspace),
                        "developerInstructions": self.config.developer_instructions,
                        "mcpBridge": True,
                    },
                })
            return

        if method == "octopus/activeTurn":
            if msg_id is not None:
                params = message.get("params") if isinstance(message.get("params"), dict) else {}
                sid = params.get("sessionId")
                turn_id = self._active_turns.get(sid) if isinstance(sid, str) else None
                await self._send_to_ws(ws, {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {"turnId": turn_id},
                })
            return

        if method == "initialize":
            await self._ensure_proc()
            if self._initialized_result is not None and msg_id is not None:
                await self._send_to_ws(ws, {
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": self._initialized_result,
                })
                return
            if msg_id is not None:
                self._init_waiters.append((ws, msg_id))
                if getattr(self, "_init_rpc_id", None) is not None:
                    return
                host_id = self._alloc_host_rpc_id(ws, msg_id)
                self._init_rpc_id = host_id
                await self._send_to_proc({**message, "id": host_id})
                return
            await self._send_to_proc(message)
            return

        if method in {"session/new", "session/resume", "session/load"}:
            self._primary_ws = ws
            params = dict(message.get("params") or {})
            meta = dict(params.get("_meta") or {}) if isinstance(params.get("_meta"), dict) else {}
            octopus_meta = meta.pop("octopus", None)
            if meta:
                params["_meta"] = meta
            else:
                params.pop("_meta", None)

            if self.config.read_only:
                cwd = params.get("cwd")
                if not isinstance(cwd, str) or Path(cwd).expanduser().resolve() != self.config.workspace:
                    if msg_id is not None:
                        await self._send_to_ws(ws, {
                            "jsonrpc": "2.0",
                            "id": msg_id,
                            "error": {"code": -32602, "message": "Read-only mode requires configured workspace"},
                        })
                    return
                params["cwd"] = str(self.config.workspace)

            ephemeral = isinstance(octopus_meta, dict) and octopus_meta.get("ephemeral") is True
            dynamic_tools = (
                octopus_meta.get("dynamicTools")
                if isinstance(octopus_meta, dict) and isinstance(octopus_meta.get("dynamicTools"), list)
                else []
            )
            mcp_servers = list(params.get("mcpServers") or [])
            host_id = self._alloc_host_rpc_id(ws, msg_id) if msg_id is not None else None
            if method == "session/new":
                token = ""
                if self.config.read_only and not ephemeral and dynamic_tools:
                    token = secrets.token_hex(24)
                    mcp_servers.append(self._mcp_server_entry(token, dynamic_tools))
                if host_id is not None:
                    self._pending_new_sessions[host_id] = (ws, token)
            else:
                sid = params.get("sessionId")
                if isinstance(sid, str) and sid:
                    self._session_owners[sid] = ws
                if self.config.read_only and not ephemeral and dynamic_tools:
                    token = self._token_by_session.get(sid) if isinstance(sid, str) else None
                    if not token:
                        token = secrets.token_hex(24)
                        if isinstance(sid, str) and sid:
                            self._session_tokens[token] = sid
                            self._token_by_session[sid] = token
                    mcp_servers.append(self._mcp_server_entry(token, dynamic_tools))
            params["mcpServers"] = mcp_servers
            forwarded = {**message, "params": params}
            if host_id is not None:
                forwarded["id"] = host_id
            await self._send_to_proc(forwarded)
            return

        if method == "session/close":
            params = message.get("params") if isinstance(message.get("params"), dict) else {}
            sid = params.get("sessionId")
            if isinstance(sid, str):
                self._active_turns.pop(sid, None)
                self._session_owners.pop(sid, None)
                old_token = self._token_by_session.pop(sid, None)
                if old_token:
                    self._session_tokens.pop(old_token, None)
            forwarded = dict(message)
            if msg_id is not None:
                forwarded["id"] = self._alloc_host_rpc_id(ws, msg_id)
            await self._send_to_proc(forwarded)
            return

        if method == "session/prompt":
            self._primary_ws = ws
            params = dict(message.get("params") or {})
            meta = dict(params.get("_meta") or {}) if isinstance(params.get("_meta"), dict) else {}
            octopus_meta = meta.pop("octopus", None)
            if meta:
                params["_meta"] = meta
            else:
                params.pop("_meta", None)
            sid = params.get("sessionId")
            turn_id = (
                octopus_meta.get("turnId")
                if isinstance(octopus_meta, dict) and isinstance(octopus_meta.get("turnId"), str)
                else f"turn:{msg_id}"
            )
            forwarded = {**message, "params": params}
            if msg_id is not None:
                host_id = self._alloc_host_rpc_id(ws, msg_id)
                forwarded["id"] = host_id
                if isinstance(sid, str) and sid:
                    self._session_owners[sid] = ws
                    self._pending_prompts[host_id] = sid
                    self._active_turns[sid] = turn_id
            await self._send_to_proc(forwarded)
            return

        if method and msg_id is not None:
            await self._send_to_proc({**message, "id": self._alloc_host_rpc_id(ws, msg_id)})
            return

        await self._send_to_proc(message)

    async def _handle_mcp_http(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        async def respond(status: int, payload: dict[str, Any]) -> None:
            body = json.dumps(payload, ensure_ascii=False).encode("utf-8")
            reason = {200: "OK", 400: "Bad Request", 401: "Unauthorized", 404: "Not Found",
                      405: "Method Not Allowed", 413: "Payload Too Large", 503: "Service Unavailable"}.get(status, "Error")
            head = (
                f"HTTP/1.1 {status} {reason}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(body)}\r\n"
                "Connection: close\r\n\r\n"
            ).encode("ascii")
            writer.write(head + body)
            await writer.drain()

        try:
            raw_head = await asyncio.wait_for(reader.readuntil(b"\r\n\r\n"), timeout=10)
            lines = raw_head.decode("latin-1", errors="replace").split("\r\n")
            req_parts = lines[0].split(" ")
            if len(req_parts) < 3 or req_parts[0] != "POST":
                await respond(405, {"success": False, "text": "Method not allowed"})
                return
            if req_parts[1] != "/tool":
                await respond(404, {"success": False, "text": "Not found"})
                return
            headers: dict[str, str] = {}
            for line in lines[1:]:
                if ":" in line:
                    k, v = line.split(":", 1)
                    headers[k.strip().lower()] = v.strip()
            auth = headers.get("authorization", "")
            token = auth[len("Bearer "):] if auth.startswith("Bearer ") else ""
            session_id = self._session_tokens.get(token) if token else None
            if not session_id:
                await respond(401, {"success": False, "text": "Unauthorized"})
                return
            try:
                content_length = int(headers.get("content-length", "0"))
            except ValueError:
                await respond(400, {"success": False, "text": "Invalid Content-Length"})
                return
            if content_length < 0 or content_length > MAX_HTTP_BODY_BYTES:
                await respond(413, {"success": False, "text": "Payload too large"})
                return
            raw_body = await asyncio.wait_for(reader.readexactly(content_length), timeout=10)
            body = json.loads(raw_body.decode("utf-8"))
            if not isinstance(body, dict) or not isinstance(body.get("tool"), str) or not isinstance(body.get("arguments"), dict):
                await respond(400, {"success": False, "text": "Invalid tool request"})
                return
            ws = self._owner_for_session(session_id)
            if ws is None or ws.closed:
                await respond(503, {"success": False, "text": "Bridge is not connected"})
                return
            turn_id = self._active_turns.get(session_id, "")
            self._tool_serial += 1
            rpc_id = f"host-tool:{self._tool_serial}"
            fut: asyncio.Future[dict[str, Any]] = asyncio.get_running_loop().create_future()
            self._pending_tool_calls[rpc_id] = (ws, fut)
            try:
                await self._send_to_ws(ws, {
                    "jsonrpc": "2.0",
                    "id": rpc_id,
                    "method": "octopus/tool/call",
                    "params": {
                        "sessionId": session_id,
                        "turnId": turn_id,
                        "tool": body["tool"],
                        "arguments": body["arguments"],
                    },
                })
                result = await asyncio.wait_for(fut, timeout=self.tool_timeout)
                await respond(200, result)
            except TimeoutError:
                await respond(503, {"success": False, "text": "Query tool timed out."})
            except Exception:
                await respond(503, {"success": False, "text": "Query tool call failed."})
            finally:
                self._pending_tool_calls.pop(rpc_id, None)
        except Exception:
            try:
                await respond(400, {"success": False, "text": "Malformed request"})
            except Exception:
                pass
        finally:
            try:
                writer.close()
                await writer.wait_closed()
            except Exception:
                pass


async def serve(config: HostConfig) -> None:
    if config.proxy_enabled:
        print("AGY host: project proxy enabled; local connections bypass proxy.", flush=True)
    if config.read_only:
        print("AGY host: read-only sandbox enabled with controlled query MCP bridge.", flush=True)
    server = AgyHostServer(config)
    await server.start()
    print(f"AGY host: WebSocket-ACP bridge listening on 127.0.0.1:{server.ws_port}", flush=True)
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(sig, stop.set)
        except NotImplementedError:
            pass
    try:
        await stop.wait()
    finally:
        await server.close()


def launch() -> None:
    config = resolve_host_config()
    asyncio.run(serve(config))


if __name__ == "__main__":
    try:
        launch()
    except KeyboardInterrupt:
        sys.exit(0)
    except (ValueError, OSError) as exc:
        # A parsing/OS error can include configuration values; do not echo them.
        print(
            f"Cannot launch AGY host ({type(exc).__name__}); check AGY_PORT/CODEX_PORT, "
            "AGY_PROXY_URL/CODEX_PROXY_URL, AGY_READ_ONLY/CODEX_READ_ONLY, AGY_WORKSPACE/CODEX_WORKSPACE, "
            "the policies, the token file, and agy on PATH.",
            file=sys.stderr,
        )
        sys.exit(1)
