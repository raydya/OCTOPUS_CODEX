#!/usr/bin/env python3
"""Stdio MCP server exposing Octopus controlled query tools to an AGY ACP session.

This process is launched by ``agy acp`` via ``session/new`` / ``session/resume``
``mcpServers`` and forwards ``tools/call`` requests to the host bridge's local
loopback callback, which routes them to ``Bridge._query_tool``.
"""
from __future__ import annotations

import json
import os
import sys
from typing import Any
from urllib.error import HTTPError
from urllib.request import HTTPRedirectHandler, ProxyHandler, Request, build_opener

PROTOCOL_VERSION = "2024-11-05"
SERVER_INFO = {"name": "octopus_queries", "version": "0.1.0"}
MAX_RESPONSE_BYTES = 256 * 1024


class _NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        return None


def _load_tools() -> tuple[list[dict[str, Any]], dict[str, set[str]]]:
    raw = os.environ.get("OCTOPUS_MCP_TOOLS", "[]")
    specs = json.loads(raw)
    if not isinstance(specs, list):
        raise ValueError("OCTOPUS_MCP_TOOLS must be a JSON list")
    tools: list[dict[str, Any]] = []
    allowed_keys: dict[str, set[str]] = {}
    for spec in specs:
        if not isinstance(spec, dict):
            continue
        name = spec.get("name")
        schema = spec.get("inputSchema")
        if not isinstance(name, str) or not isinstance(schema, dict):
            continue
        properties = schema.get("properties")
        allowed_keys[name] = set(properties) if isinstance(properties, dict) else set()
        tools.append({
            "name": name,
            "description": spec.get("description", "") if isinstance(spec.get("description"), str) else "",
            "inputSchema": schema,
            "annotations": {
                "readOnlyHint": True,
                "destructiveHint": False,
                "idempotentHint": True,
                "openWorldHint": False,
            },
        })
    return tools, allowed_keys


def _sanitize_arguments(name: str, arguments: Any, allowed_keys: dict[str, set[str]]) -> dict[str, Any]:
    if not isinstance(arguments, dict):
        return {}
    # AGY CLI injects metadata keys such as "toolSummary" into MCP tool arguments.
    # Strip any synthetic metadata key not declared in the tool's schema so the
    # strict query broker validator accepts the call.
    declared = allowed_keys.get(name)
    if declared is None:
        return dict(arguments)
    cleaned = dict(arguments)
    for synthetic in ("toolSummary",):
        if synthetic not in declared:
            cleaned.pop(synthetic, None)
    return cleaned


def _call_host(url: str, token: str, tool: str, arguments: dict[str, Any], timeout: float) -> tuple[bool, str]:
    body = json.dumps({"tool": tool, "arguments": arguments}, ensure_ascii=False, allow_nan=False).encode("utf-8")
    request = Request(
        url,
        data=body,
        headers={
            "Authorization": f"Bearer {token}",
            "Content-Type": "application/json",
        },
        method="POST",
    )
    opener = build_opener(ProxyHandler({}), _NoRedirect())
    try:
        with opener.open(request, timeout=timeout) as response:
            payload = response.read(MAX_RESPONSE_BYTES + 1)
    except HTTPError as exc:
        try:
            payload = exc.read(8192)
            parsed = json.loads(payload)
            if isinstance(parsed, dict) and isinstance(parsed.get("text"), str):
                return False, parsed["text"]
        except Exception:
            pass
        finally:
            exc.close()
        return False, "Query failed or access was revoked. Narrow the request or contact the administrator."
    except Exception:
        return False, "Query host connection failed or timed out."
    if len(payload) > MAX_RESPONSE_BYTES:
        return False, "Query result exceeds limit."
    try:
        parsed = json.loads(payload)
    except (ValueError, TypeError):
        return False, "Invalid response from query host."
    if not isinstance(parsed, dict) or not isinstance(parsed.get("text"), str):
        return False, "Invalid response from query host."
    return parsed.get("success") is True, parsed["text"]


def _write(message: dict[str, Any]) -> None:
    sys.stdout.write(json.dumps(message, ensure_ascii=False) + "\n")
    sys.stdout.flush()


def main() -> int:
    url = os.environ.get("OCTOPUS_MCP_URL", "").strip()
    token = os.environ.get("OCTOPUS_MCP_TOKEN", "").strip()
    if not url or not token:
        sys.stderr.write("Missing OCTOPUS_MCP_URL or OCTOPUS_MCP_TOKEN\n")
        return 1
    try:
        timeout = float(os.environ.get("OCTOPUS_MCP_TIMEOUT", "480"))
    except ValueError:
        timeout = 480.0
    timeout = max(10.0, min(timeout, 900.0))
    tools, allowed_keys = _load_tools()

    for raw_line in sys.stdin:
        line = raw_line.strip()
        if not line:
            continue
        try:
            message = json.loads(line)
        except ValueError:
            continue
        if not isinstance(message, dict):
            continue
        msg_id = message.get("id")
        method = message.get("method")
        params = message.get("params") if isinstance(message.get("params"), dict) else {}

        if method == "notifications/initialized":
            continue
        if method == "initialize":
            if msg_id is not None:
                _write({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "result": {
                        "protocolVersion": PROTOCOL_VERSION,
                        "capabilities": {"tools": {}},
                        "serverInfo": SERVER_INFO,
                    },
                })
            continue
        if method == "ping":
            if msg_id is not None:
                _write({"jsonrpc": "2.0", "id": msg_id, "result": {}})
            continue
        if method == "tools/list":
            if msg_id is not None:
                _write({"jsonrpc": "2.0", "id": msg_id, "result": {"tools": tools}})
            continue
        if method == "tools/call":
            if msg_id is None:
                continue
            tool_name = params.get("name")
            if not isinstance(tool_name, str) or not tool_name:
                _write({
                    "jsonrpc": "2.0",
                    "id": msg_id,
                    "error": {"code": -32602, "message": "Missing tool name"},
                })
                continue
            clean_args = _sanitize_arguments(tool_name, params.get("arguments"), allowed_keys)
            success, text = _call_host(url, token, tool_name, clean_args, timeout)
            _write({
                "jsonrpc": "2.0",
                "id": msg_id,
                "result": {
                    "content": [{"type": "text", "text": text}],
                    "isError": not success,
                },
            })
            continue
        if msg_id is not None:
            _write({
                "jsonrpc": "2.0",
                "id": msg_id,
                "error": {"code": -32601, "message": f"Method not found: {method}"},
            })
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
