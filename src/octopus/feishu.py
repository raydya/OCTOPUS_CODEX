"""Feishu transport, isolated from the user's lark-cli configuration.

The official SDK's blocking WebSocket client owns a module-global event loop and
has no public close method. It therefore runs in a spawned, terminable process.
The parent only acknowledges a delivery after the supplied inbox handler returns;
those handlers MUST durably enqueue work, never await a complete Codex turn.
"""
from __future__ import annotations

import asyncio
import json
import logging
import multiprocessing
import re
import time
import uuid
from dataclasses import asdict, replace
from typing import Any, Callable

from .contracts import (ActionHandler, CardAction, IncomingMessage, MessageHandler, QuotedContext,
                        ReferenceContextError, View)
from .images import MAX_IMAGE_BYTES, MAX_IMAGES, ImageInputError

CARD_BUDGET = 28_000
DELIVERY_TIMEOUT = 2.0
ENQUEUE_TIMEOUT = 1.7
HEARTBEAT_INTERVAL = 5.0
HEARTBEAT_TIMEOUT = 30.0
CONNECTION_TIMEOUT = 120.0
TRUNCATION = "\n\n…内容较长，已截断显示。"
# Cleanup retries use IDs returned by this app's successful create call. Feishu
# reports these codes when that reaction, its message, or its chat is gone:
# https://open.feishu.cn/document/server-docs/im-v1/message-reaction/delete
REACTION_GONE_CODES = frozenset({231011, 231003, 230110, 231005, 232009})
THREAD_REPLY_UNSUPPORTED_CODES = frozenset({230071, 230072})
IMAGE_DEFAULT_PROMPT = "请结合当前问题、对话上下文和这张图片核验事实并回答问题。"
TOPIC_DEFAULT_PROMPT = "请结合本话题上下文核验事实并回答其中的问题。"
IMAGE_INVALID = "无法读取这条消息中的图片，请重新发送图片。"
IMAGE_LIMIT = f"每条消息最多支持 {MAX_IMAGES} 张不同图片，请分开发送。"
POST_UNSUPPORTED = "这条图文消息包含暂不支持的附件，请改用文字和图片发送。"
IMAGE_DOWNLOAD_FAILED = "图片下载失败，请稍后重新发送图片；如果仍然失败，请联系管理员。"
IMAGE_TOO_LARGE = "图片超过 5 MiB，请压缩后重新发送。"
IMAGE_DOWNLOAD_TIMEOUT = 45.0
THREAD_CONTEXT_PAGE_SIZE = 20
THREAD_CONTEXT_MESSAGES = 12
THREAD_CONTEXT_CHARS = 12_000
THREAD_CONTEXT_ITEM_CHARS = 2_000
GROUP_CONTEXT_PAGE_SIZE = 50
GROUP_CONTEXT_MESSAGES = 24
GROUP_CONTEXT_THREADS = 3
GROUP_CONTEXT_WINDOW_MS = 24 * 60 * 60 * 1000
GROUP_CONTEXT_THREAD_TIMEOUT = 5.0
GROUP_CONTEXT_PARTIAL_NOTE = "[该话题回复未完整读取，以下内容仅包含已取得的消息，不能视为完整讨论。]"
THREAD_CONTEXT_UNAVAILABLE = "无法读取这个话题的上下文，请重新发送问题详情，或联系管理员检查消息读取权限。"
HISTORY_IMAGE_NOTE = "[历史图片未读取；如需分析图片，请在 @ 机器人的当前消息中重新发送。]"
HISTORY_TRUNCATION = "\n[历史正文已截断]"
QUOTED_CONTEXT_UNAVAILABLE = "暂时无法读取你引用的消息内容。"
QUOTED_BODY_BYTES = 200_000
QUOTED_TEXT_CHARS = 12_000
QUOTED_IMAGE_NOTE = "[引用图片未读取]"


def _valid_image_key(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"img_[A-Za-z0-9_-]{1,252}", value) is not None


def _valid_image_message_id(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"om_[A-Za-z0-9_-]{1,253}", value) is not None


def _valid_thread_id(value: Any) -> bool:
    return isinstance(value, str) and re.fullmatch(r"omt_[A-Za-z0-9_-]{1,252}", value) is not None


def _object(value: Any) -> dict[str, Any]:
    return value if isinstance(value, dict) else {}


def _string(value: Any) -> str:
    return value if isinstance(value, str) else ""


class _QuotedText:
    """Extract visible text through known layouts, never arbitrary JSON values.

    Card actions, callback values, URLs and resource keys are not evidence. A
    layout we cannot read fails as a whole instead of supplying partial facts.
    """

    def __init__(self) -> None:
        self.has_text = False
        self.has_unread_images = False
        self.nodes = 0

    def text(self, value: Any, *, markdown: bool = False) -> str:
        if not isinstance(value, str) or "\x00" in value:
            raise ValueError("Invalid quoted text")
        if markdown:
            # Markdown image sources are never fetched or mistaken for facts.
            pattern = r"!\[[^\]\n]*\]\([^\n)]*\)"
            visible = re.sub(pattern, "", value)
            self.has_unread_images = self.has_unread_images or visible != value
            value = re.sub(pattern, QUOTED_IMAGE_NOTE, value)
        else:
            visible = value
        self.has_text = self.has_text or bool(visible.strip())
        return value

    def sequence(self, values: Any, depth: int = 0, *, inline: bool = False) -> str:
        if not isinstance(values, list) or depth > 16:
            raise ValueError("Invalid quoted elements")
        parts = [self.sequence(item, depth + 1, inline=True) if isinstance(item, list)
                 else self.node(item, depth + 1) for item in values]
        return ("" if inline else "\n").join(part for part in parts if part)

    def node(self, value: Any, depth: int = 0) -> str:
        self.nodes += 1
        if not isinstance(value, dict) or depth > 16 or self.nodes > 4096:
            raise ValueError("Invalid quoted element")
        tag = value.get("tag")
        if tag in ("text", "md", "code_block"):
            text = self.text(value.get("text"), markdown=tag == "md")
            return "```\n" + text + "\n```" if tag == "code_block" else text
        if tag in ("plain_text", "lark_md", "markdown"):
            return self.text(value.get("content"), markdown=tag != "plain_text")
        if tag == "a":
            return self.text(value.get("text"))  # Display label, never follow href.
        if tag in ("img", "image", "custom_icon"):
            self.has_unread_images = True
            return QUOTED_IMAGE_NOTE
        if tag == "standard_icon" and isinstance(value.get("token"), str) and value["token"]:
            return ""  # A built-in decorative glyph contains no image resource.
        if tag == "hr":
            return "\n---\n"
        if tag == "at":
            return "[提及用户]"
        if tag == "emotion":
            return "[表情]"
        if tag in ("action", "button", "select_static", "select_person", "select_img", "overflow", "input"):
            return ""  # In particular, never traverse actions/value/behaviors.
        if tag == "div":
            parts = []
            if "text" in value:
                parts.append(self.node(value["text"], depth + 1))
            if "fields" in value:
                fields = value["fields"]
                if not isinstance(fields, list):
                    raise ValueError("Invalid quoted fields")
                for field in fields:
                    if not isinstance(field, dict) or "text" not in field:
                        raise ValueError("Invalid quoted field")
                    parts.append(self.node(field["text"], depth + 1))
            if "extra" in value:
                parts.append(self.node(value["extra"], depth + 1))
            if "text" not in value and "fields" not in value:
                raise ValueError("Missing quoted div text")
            return "\n".join(part for part in parts if part)
        if tag in ("note", "column", "form"):
            # Forms can wrap visible evidence; their inputs/actions stay excluded above.
            return self.sequence(value.get("elements"), depth + 1)
        if tag == "column_set":
            return self.sequence(value.get("columns"), depth + 1)
        raise ValueError("Unsupported quoted element")

    def card(self, content: dict[str, Any]) -> str:
        allowed = {"schema", "config", "card_link", "header", "title", "elements", "body",
                   "actions", "value", "callback"}
        if content.keys() - allowed:
            raise ValueError("Unsupported quoted card layout")
        parts = []
        if "title" in content:
            title = content["title"]
            parts.append(self.text(title) if isinstance(title, str) else self.node(title))
        if "header" in content:
            header = content["header"]
            if not isinstance(header, dict):
                raise ValueError("Invalid quoted header")
            for key in ("title", "subtitle"):
                if key in header:
                    parts.append(self.node(header[key]))
            if "icon" in header:
                icon = header["icon"]
                if isinstance(icon, dict) and "tag" not in icon and _valid_image_key(icon.get("img_key")):
                    icon = {**icon, "tag": "custom_icon"}
                parts.append(self.node(icon))
        if "elements" in content:
            parts.append(self.sequence(content["elements"]))
        if "body" in content:
            body = content["body"]
            if not isinstance(body, dict):
                raise ValueError("Invalid quoted body")
            parts.append(self.sequence(body.get("elements")))
        return "\n".join(part for part in parts if part)

    def post(self, content: dict[str, Any]) -> str:
        if "content" not in content:
            if not content or any(re.fullmatch(r"[a-z]{2}_[a-z]{2}", key) is None for key in content):
                raise ValueError("Unsupported quoted post layout")
            variants = [content.get("zh_cn"), content.get("en_us"), *content.values()]
            content = next((item for item in variants if isinstance(item, dict)), {})
        rows = content.get("content")
        if not isinstance(rows, list) or any(not isinstance(row, list) for row in rows):
            raise ValueError("Invalid quoted post")
        title = self.text(content.get("title", ""))
        text = self.sequence(rows)
        return "\n".join(part for part in (title, text) if part)


def _quoted_body(item: Any) -> tuple[str, bool]:
    raw = getattr(getattr(item, "body", None), "content", None)
    if not isinstance(raw, str) or len(raw.encode("utf-8")) > QUOTED_BODY_BYTES:
        raise ValueError("Invalid quoted content size")
    content = json.loads(raw)
    if not isinstance(content, dict):
        raise ValueError("Invalid quoted content")
    parser = _QuotedText()
    kind = getattr(item, "msg_type", None)
    if kind == "text":
        text = parser.text(content.get("text"))
    elif kind == "post":
        text = parser.post(content)
    elif kind == "interactive":
        text = parser.card(content)
    else:
        raise ValueError("Unsupported quoted message type")
    text = text.strip()
    if not parser.has_text or not text or len(text) > QUOTED_TEXT_CHARS:
        raise ValueError("Quoted message is empty or too long")
    return text, parser.has_unread_images


def _quoted_timestamp(value: Any, *, optional: bool = False) -> int:
    if optional and value is None:
        return 0
    if isinstance(value, str) and value.isascii() and value.isdecimal():
        value = int(value)
    if type(value) is not int or value < (0 if optional else 1):
        raise ValueError("Invalid quoted timestamp")
    return value


def _parse_post(content: dict[str, Any]) -> tuple[str, tuple[str, ...], str]:
    """Preserve paragraph and image order without treating URLs as resources."""
    if "content" not in content:
        languages = [content.get("zh_cn"), content.get("en_us"), *content.values()]
        content = next((item for item in languages if isinstance(item, dict)), {})
    rows = content.get("content")
    if not isinstance(rows, list):
        return "", (), POST_UNSUPPORTED
    lines = [_string(content.get("title"))]
    keys: list[str] = []
    error = ""
    for row in rows:
        if not isinstance(row, list):
            return "", (), POST_UNSUPPORTED
        parts: list[str] = []
        for raw in row:
            item = _object(raw)
            tag = item.get("tag")
            if tag in ("text", "md", "code_block"):
                if not isinstance(item.get("text"), str):
                    error = error or POST_UNSUPPORTED
                    continue
                text = item["text"]
                # Receive-event `content` expands Markdown images into `img`
                # nodes. Do not download anything embedded in arbitrary text.
                if tag == "md" and re.search(r"!\[[^\]\n]*\]\(\s*img_", text):
                    error = error or POST_UNSUPPORTED
                if tag == "code_block":
                    text = "```\n" + text + "\n```"
                parts.append(text)
            elif tag == "a":
                label, href = _string(item.get("text")), _string(item.get("href"))
                parts.append(f"{label} ({href})" if label and href and label != href else label or href)
            elif tag == "img":
                key = item.get("image_key")
                if not _valid_image_key(key):
                    error = error or IMAGE_INVALID
                elif key not in keys and len(keys) >= MAX_IMAGES:
                    error = error or IMAGE_LIMIT
                else:
                    if key not in keys:
                        keys.append(key)
                    parts.append(f"[图片 {keys.index(key) + 1}]")
            elif tag == "at":
                # As with text messages, routing mentions are not part of the prompt.
                continue
            elif tag == "hr":
                parts.append("\n---\n")
            elif tag == "emotion":
                parts.append("[表情 " + _string(item.get("emoji_type")) + "]")
            else:
                # A video's cover image is not the video. Never silently answer
                # a partial message after dropping an unsupported attachment.
                error = error or POST_UNSUPPORTED
        lines.append("".join(parts))
    text = "\n".join(lines).strip()
    if keys and not any(re.sub(r"\[图片 \d+\]", "", line).strip() for line in lines):
        text = "请结合当前问题、对话上下文和所附图片核验事实并回答问题。\n" + text
    return text, tuple(keys), error


def parse_message(value: Any, *, require_group_mention: bool = True,
                  bot_open_id: str | None = None, keep_empty: bool = False) -> IncomingMessage | None:
    """Parse a message; history can retain valid empty bodies to distinguish them from malformed input."""
    root = _object(value)
    event = _object(root.get("event", root))
    sender, message = _object(event.get("sender")), _object(event.get("message"))
    message_type = message.get("message_type")
    if sender.get("sender_type") != "user" or message_type not in ("text", "image", "post"):
        return None
    sender_id = _string(_object(sender.get("sender_id")).get("open_id"))
    message_id, chat_id = _string(message.get("message_id")), _string(message.get("chat_id"))
    chat_type = message.get("chat_type")
    if not sender_id or not message_id or not chat_id or chat_type not in ("p2p", "group"):
        return None
    mentions = message.get("mentions")
    mentions = [_object(item) for item in mentions] if isinstance(mentions, list) else []
    mentioned_bot = bool(bot_open_id and any(_string(item.get("key")) and
                         _object(item.get("id")).get("open_id") == bot_open_id for item in mentions))
    if chat_type == "group" and require_group_mention and not mentioned_bot:
        return None
    root_id, parent_id, thread_id = (message.get(field) or "" for field in
                                   ("root_id", "parent_id", "thread_id"))
    if (any(value and not _valid_image_message_id(value) for value in (root_id, parent_id))
            or thread_id and not _valid_thread_id(thread_id)
            or chat_type == "group" and parent_id and not root_id):
        return None
    try:
        created_at = int(message.get("create_time", ""))
    except (ValueError, TypeError):
        return None
    if created_at <= 0:
        return None
    try:
        content = _object(json.loads(message.get("content", "")))
    except (ValueError, TypeError):
        if message_type == "text":
            return None
        content = {}
    image_keys: tuple[str, ...] = ()
    error = ""
    if message_type == "text":
        text = content.get("text")
        if not isinstance(text, str):
            return None
    elif message_type == "image":
        text = IMAGE_DEFAULT_PROMPT
        if _valid_image_key(content.get("image_key")):
            image_keys = (content["image_key"],)
        else:
            error = IMAGE_INVALID
    else:
        text, image_keys, error = _parse_post(content)
    for mention in mentions:
        key = _string(mention.get("key"))
        if key:
            text = text.replace(key, "")
    text = text.strip()
    if not text and not error and not keep_empty:
        if chat_type == "group" and mentioned_bot:
            text = TOPIC_DEFAULT_PROMPT
        else:
            return None
    return IncomingMessage(message_id, chat_id, sender_id,
                           text if keep_empty and not error else text or "请分析这条消息。",
                           chat_type, created_at, image_keys=image_keys, attachment_error=error,
                           root_id=root_id, parent_id=parent_id, thread_id=thread_id,
                           mentioned_bot=mentioned_bot)


def parse_action(value: Any) -> CardAction | None:
    root = _object(value)
    event = _object(root.get("event", root))
    action, context = _object(event.get("action")), _object(event.get("context"))
    data = _object(action.get("value"))
    sender_id = _string(_object(event.get("operator")).get("open_id"))
    ticket_id, decision = _string(data.get("ticketId")), data.get("decision")
    chat_id = _string(context.get("open_chat_id"))
    message_id = _string(context.get("open_message_id"))
    if (action.get("tag") != "button" or not sender_id or not chat_id or not message_id
            or not ticket_id or len(ticket_id) > 128 or decision not in ("accept", "decline")):
        return None
    return CardAction(ticket_id, decision, sender_id, chat_id, message_id)


def _history_message(item: Any, trigger: IncomingMessage, thread_id: str,
                     *, same_chat: bool = False) -> IncomingMessage | None:
    """Bind history to the event's chat and, for a thread read, its exact topic."""
    message_id = _string(getattr(item, "message_id", None))
    root_id = _string(getattr(item, "root_id", None))
    item_thread = _string(getattr(item, "thread_id", None))
    is_root = message_id == trigger.topic_id
    if (not _valid_image_message_id(message_id) or getattr(item, "chat_id", None) != trigger.chat_id
            or not isinstance(getattr(item, "root_id", "") or "", str)
            or not isinstance(getattr(item, "thread_id", "") or "", str)
            or root_id and not _valid_image_message_id(root_id)
            or item_thread and not _valid_thread_id(item_thread)
            or not same_chat and ((is_root and root_id not in ("", trigger.topic_id))
                                 or (not is_root and root_id != trigger.topic_id)
                                 or (thread_id and item_thread != thread_id))):
        raise ValueError("History item is outside the triggering topic")
    try:
        created_at = int(getattr(item, "create_time", 0))
        updated_at = int(getattr(item, "update_time", 0) or 0)
    except (ValueError, TypeError):
        raise ValueError("History item has no valid timestamp") from None
    if created_at <= 0:
        raise ValueError("History item has no valid timestamp")
    if (message_id == trigger.id or created_at > trigger.created_at or updated_at > trigger.created_at
            or getattr(item, "deleted", False)):
        return None
    sender = getattr(item, "sender", None)
    if getattr(sender, "sender_type", None) != "user":
        return None
    if getattr(sender, "id_type", None) != "open_id" or not _string(getattr(sender, "id", None)):
        raise ValueError("History sender has no valid identity")
    kind = getattr(item, "msg_type", None)
    if kind not in ("text", "post", "image"):
        return None
    content = getattr(getattr(item, "body", None), "content", None)
    if not isinstance(content, str):
        raise ValueError("History message has no valid body")
    if len(content) > 200_000:
        kind, content = "text", _json({"text": "[此条历史消息过长，未读取正文。]"})
    if kind == "image":
        kind, content = "text", _json({"text": HISTORY_IMAGE_NOTE})
    mentions = getattr(item, "mentions", None) or []
    parsed = parse_message({"sender": {"sender_type": "user", "sender_id": {
        "open_id": sender.id}}, "message": {
        "message_id": message_id, "chat_id": trigger.chat_id, "chat_type": "group",
        "message_type": kind, "create_time": created_at, "content": content,
        "root_id": root_id, "thread_id": item_thread,
        "mentions": [{"key": _string(getattr(mention, "key", None))} for mention in mentions],
    }}, require_group_mention=False, keep_empty=True)
    if parsed is None:
        raise ValueError("History message could not be parsed")
    if not parsed.text and not parsed.image_keys and not parsed.attachment_error:
        return None  # Routing-only mentions and empty bodies add no topic evidence.
    text = parsed.text
    if parsed.image_keys:
        text += "\n" + HISTORY_IMAGE_NOTE
    if parsed.attachment_error:
        text += "\n[此条历史消息含未读取的附件。]"
    if len(text) > THREAD_CONTEXT_ITEM_CHARS:
        text = text[:THREAD_CONTEXT_ITEM_CHARS - len(HISTORY_TRUNCATION)] + HISTORY_TRUNCATION
    return replace(parsed, text=text, image_keys=(), attachment_error="")


def _json(value: Any) -> str:
    return json.dumps(value, ensure_ascii=False, separators=(",", ":"))


def build_card(view: View) -> dict[str, Any]:
    colors = {"progress": "blue", "result": "green", "error": "red",
              "approval": "orange", "question": "purple", "info": "blue"}
    columns = []
    for index, action in enumerate(view.actions[:8]):
        if action.url:
            if not action.url.startswith("https://") or len(action.url) > 2048:
                raise ValueError("Invalid button URL")
            button_element: dict[str, Any] = {
                "tag": "button", "text": {"tag": "plain_text", "content": action.label[:80]},
                "type": "primary_filled" if index == 0 else "default",
                "width": "fill", "behaviors": [{
                    "type": "open_url",
                    "default_url": action.url,
                    "pc_url": action.url,
                    "android_url": action.url,
                    "ios_url": action.url,
                }],
            }
        else:
            if not action.ticket_id or len(action.ticket_id) > 128:
                raise ValueError("Invalid approval ticket ID")
            button_element = {
                "tag": "button", "text": {"tag": "plain_text", "content": action.label[:80]},
                "type": "danger" if action.decision == "decline" else "primary_filled" if index == 0 else "default",
                "width": "fill", "behaviors": [{"type": "callback", "value": {
                    "ticketId": action.ticket_id, "decision": action.decision,
                }}],
            }
        columns.append({
            "tag": "column", "width": "weighted", "weight": 1,
            "elements": [button_element],
        })
    card: dict[str, Any] = {
        "schema": "2.0",
        "config": {"update_multi": True, "width_mode": "default", "enable_forward": False},
    }
    if view.title:
        card["header"] = {"title": {"tag": "plain_text", "content": view.title[:80]},
                          "template": colors.get(view.kind, "blue")}

    def set_text(text: str) -> None:
        elements: list[dict[str, Any]] = [{"tag": "markdown", "content": text or "…"}]
        if columns:
            elements.append({"tag": "column_set", "flex_mode": "none", "columns": columns})
        card["body"] = {"elements": elements}

    def fits() -> bool:
        # Account for the nested JSON string, not just the visible UTF-8 text.
        return len(_json({"content": _json(card)}).encode("utf-8")) <= CARD_BUDGET

    text = view.text[:CARD_BUDGET]
    set_text(text + (TRUNCATION if len(text) < len(view.text) else ""))
    if fits():
        return card
    low, high = 0, len(text)
    while low < high:
        middle = (low + high + 1) // 2
        set_text(text[:middle] + TRUNCATION)
        if fits():
            low = middle
        else:
            high = middle - 1
    set_text(text[:low] + TRUNCATION)
    if not fits():
        raise ValueError("Feishu card metadata exceeds the message size limit")
    return card


def _roundtrip(connection: Any, kind: str, payload: dict[str, Any],
               timeout: float = DELIVERY_TIMEOUT) -> None:
    """A callback only succeeds after the parent confirms durable acceptance."""
    delivery_id = uuid.uuid4().hex
    connection.send({"type": kind, "delivery_id": delivery_id, "payload": payload})
    deadline = time.monotonic() + timeout
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0 or not connection.poll(remaining):
            raise RuntimeError("Feishu inbox acceptance timed out")
        reply = connection.recv()
        if reply.get("delivery_id") != delivery_id:
            continue  # A previous timed-out delivery may have a late ACK.
        if reply.get("accepted") is True:
            return
        raise RuntimeError("Feishu inbox did not accept the delivery")


def _post_with_timeout(post: Callable[..., Any]) -> Callable[..., Any]:
    """Bound SDK endpoint discovery, which has no timeout in pinned SDK 1.7.5."""
    def bounded(*args: Any, **kwargs: Any) -> Any:
        if kwargs.get("timeout") is None:
            kwargs["timeout"] = (10, 20)
        return post(*args, **kwargs)
    return bounded


async def _heartbeat(connection: Any, client: Any) -> None:
    while True:
        try:
            # Inspect only connection presence; connection URLs contain credentials.
            connection.send({"type": "heartbeat", "connected": client._conn is not None})
        except (EOFError, OSError):
            return
        await asyncio.sleep(HEARTBEAT_INTERVAL)


def _listener_process(connection: Any, app_id: str, app_secret: str,
                      require_group_mention: bool, bot_open_id: str | None) -> None:
    """Spawn target: SDK-global event loop and raw SDK logs stay in this process."""
    try:
        asyncio.set_event_loop(asyncio.new_event_loop())
        import lark_oapi as lark
        import requests
        from lark_oapi.event.callback.model.p2_card_action_trigger import P2CardActionTriggerResponse
        from lark_oapi.ws.client import loop as sdk_loop
        # This module mutation is confined to the spawned listener, not the parent API client.
        requests.post = _post_with_timeout(requests.post)
        sdk_logger = logging.getLogger("Lark")
        sdk_logger.disabled = True  # SDK errors/connection URLs can include secrets.

        def on_message(data: Any) -> None:
            message = parse_message(json.loads(lark.JSON.marshal(data)),
                                    require_group_mention=require_group_mention, bot_open_id=bot_open_id)
            if message is not None:
                _roundtrip(connection, "message", asdict(message))

        def on_action(data: Any) -> Any:
            action = parse_action(json.loads(lark.JSON.marshal(data)))
            if action is not None:
                _roundtrip(connection, "action", asdict(action))
            return P2CardActionTriggerResponse({"toast": {
                "type": "info" if action is not None else "warning",
                "content": "请求已收到，处理中" if action is not None else "无法识别此操作",
            }})

        handler = (lark.EventDispatcherHandler.builder("", "")
                   .register_p2_im_message_receive_v1(on_message)
                   .register_p2_card_action_trigger(on_action).build())
        class ObservedClient(lark.ws.Client):
            async def _connect(self) -> None:
                await super()._connect()
                # The public SDK hooks only report reconnects, not the initial connection.
                connection.send({"type": "status", "state": "connected"})

        client = ObservedClient(app_id, app_secret, event_handler=handler, auto_reconnect=True)
        client.on_reconnecting = lambda: connection.send({"type": "status", "state": "reconnecting"})
        client.on_reconnected = lambda: connection.send({"type": "status", "state": "connected"})
        connection.send({"type": "status", "state": "starting"})
        sdk_loop.create_task(_heartbeat(connection, client))
        client.start()
    except Exception:
        try:
            connection.send({"type": "status", "state": "failed"})
        except (EOFError, OSError):
            pass
    finally:
        connection.close()


class _LarkApi:
    def __init__(self, app_id: str, app_secret: str) -> None:
        import lark_oapi as lark
        self.client = (lark.Client.builder().app_id(app_id).app_secret(app_secret)
                       .timeout(15).build())
        logging.getLogger("Lark").disabled = True

    def send(self, chat_id: str, content: str, reply_to: str | None, request_id: str,
             reply_in_thread: bool = False) -> Any:
        from lark_oapi.api.im.v1 import (CreateMessageRequest, CreateMessageRequestBody,
                                        ReplyMessageRequest, ReplyMessageRequestBody)
        if reply_to:
            body = (ReplyMessageRequestBody.builder().msg_type("interactive")
                    .content(content).uuid(request_id).reply_in_thread(reply_in_thread).build())
            request = ReplyMessageRequest.builder().message_id(reply_to).request_body(body).build()
            return self.client.im.v1.message.reply(request)
        body = (CreateMessageRequestBody.builder().receive_id(chat_id).msg_type("interactive")
                .content(content).uuid(request_id).build())
        request = (CreateMessageRequest.builder().receive_id_type("chat_id")
                   .request_body(body).build())
        return self.client.im.v1.message.create(request)

    def get_chat(self, chat_id: str) -> Any:
        from lark_oapi.api.im.v1 import GetChatRequest
        request = GetChatRequest.builder().chat_id(chat_id).build()
        return self.client.im.v1.chat.get(request)

    def get_user(self, open_id: str) -> Any:
        from lark_oapi.api.contact.v3 import GetUserRequest
        request = GetUserRequest.builder().user_id(open_id).user_id_type("open_id").build()
        return self.client.contact.v3.user.get(request)

    def get_message(self, message_id: str) -> Any:
        from lark_oapi.api.im.v1 import GetMessageRequest
        # The default format can replace a 2.0 card with an upgrade placeholder.
        request = (GetMessageRequest.builder().message_id(message_id).user_id_type("open_id")
                   .card_msg_content_type("user_card_content").build())
        return self.client.im.v1.message.get(request)

    def list_thread(self, thread_id: str) -> Any:
        from lark_oapi.api.im.v1 import ListMessageRequest
        request = (ListMessageRequest.builder().container_id_type("thread").container_id(thread_id)
                   .sort_type("ByCreateTimeDesc").page_size(THREAD_CONTEXT_PAGE_SIZE).build())
        return self.client.im.v1.message.list(request)

    def list_chat(self, chat_id: str, start_time: str, end_time: str) -> Any:
        from lark_oapi.api.im.v1 import ListMessageRequest
        request = (ListMessageRequest.builder().container_id_type("chat").container_id(chat_id)
                   .start_time(start_time).end_time(end_time).sort_type("ByCreateTimeDesc")
                   .page_size(GROUP_CONTEXT_PAGE_SIZE).build())
        return self.client.im.v1.message.list(request)

    def send_user(self, open_id: str, content: str, request_id: str) -> Any:
        from lark_oapi.api.im.v1 import CreateMessageRequest, CreateMessageRequestBody
        body = (CreateMessageRequestBody.builder().receive_id(open_id).msg_type("interactive")
                .content(content).uuid(request_id).build())
        request = (CreateMessageRequest.builder().receive_id_type("open_id")
                   .request_body(body).build())
        return self.client.im.v1.message.create(request)

    def update(self, message_id: str, content: str) -> Any:
        from lark_oapi.api.im.v1 import PatchMessageRequest, PatchMessageRequestBody
        body = PatchMessageRequestBody.builder().content(content).build()
        request = PatchMessageRequest.builder().message_id(message_id).request_body(body).build()
        return self.client.im.v1.message.patch(request)

    def add_reaction(self, message_id: str, emoji_type: str) -> Any:
        from lark_oapi.api.im.v1 import (CreateMessageReactionRequest,
                                        CreateMessageReactionRequestBody, Emoji)
        emoji = Emoji.builder().emoji_type(emoji_type).build()
        body = CreateMessageReactionRequestBody.builder().reaction_type(emoji).build()
        request = (CreateMessageReactionRequest.builder().message_id(message_id)
                   .request_body(body).build())
        return self.client.im.v1.message_reaction.create(request)

    def remove_reaction(self, message_id: str, reaction_id: str) -> Any:
        from lark_oapi.api.im.v1 import DeleteMessageReactionRequest
        request = (DeleteMessageReactionRequest.builder().message_id(message_id)
                   .reaction_id(reaction_id).build())
        return self.client.im.v1.message_reaction.delete(request)

    def download_image(self, message_id: str, image_key: str) -> bytes:
        """Download only a resource belonging to the triggering message.

        The SDK's resource helper buffers response.content before returning.
        Reuse its per-app tenant-token cache, but bound the actual download.
        """
        import requests
        from lark_oapi.core.token import TokenManager

        if not _valid_image_message_id(message_id) or not _valid_image_key(image_key):
            raise ImageInputError(IMAGE_INVALID)
        deadline = time.monotonic() + IMAGE_DOWNLOAD_TIMEOUT
        try:
            token = TokenManager.get_self_tenant_token(self.client.config)
            if not isinstance(token, str) or not token or time.monotonic() >= deadline:
                raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
            # Both components are restricted path segments; never use a
            # sender-supplied URL, SDK domain override or redirect target.
            url = f"https://open.feishu.cn/open-apis/im/v1/messages/{message_id}/resources/{image_key}"
            with requests.get(url, params={"type": "image"},
                              headers={"Authorization": f"Bearer {token}", "Accept-Encoding": "identity"},
                              auth=lambda request: request, stream=True, allow_redirects=False,
                              timeout=(5, 10)) as response:
                if response.status_code != 200:
                    # Inspect only a bounded code field, never return API text.
                    error_body = response.raw.read1(4096, decode_content=False)
                    try:
                        error_code = _object(json.loads(error_body)).get("code")
                    except (ValueError, TypeError, UnicodeError):
                        error_code = None
                    if error_code == 99991672:
                        raise ImageInputError(
                            "图片读取权限尚未开通，请管理员为机器人启用 im:message:readonly 权限并发布应用版本。")
                    raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                if response.headers.get("Content-Encoding", "").lower() not in ("", "identity"):
                    raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                content_type = response.headers.get("Content-Type", "").split(";", 1)[0].strip().lower()
                if content_type and not (content_type.startswith("image/")
                                         or content_type == "application/octet-stream"):
                    raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                declared_size = response.headers.get("Content-Length")
                if declared_size is not None:
                    if not declared_size.isascii() or not declared_size.isdecimal():
                        raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                    if int(declared_size) > MAX_IMAGE_BYTES:
                        raise ImageInputError(IMAGE_TOO_LARGE)
                data = bytearray()
                while True:
                    if time.monotonic() >= deadline:
                        raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                    # read1 returns after at most one underlying read, unlike
                    # iter_content which may wait forever to fill a large block
                    # from a peer sending a few bytes before every read timeout.
                    chunk = response.raw.read1(min(64 * 1024, MAX_IMAGE_BYTES - len(data) + 1),
                                               decode_content=False)
                    if time.monotonic() >= deadline:
                        raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
                    if not chunk:
                        break
                    if len(data) + len(chunk) > MAX_IMAGE_BYTES:
                        raise ImageInputError(IMAGE_TOO_LARGE)
                    data.extend(chunk)
                if not data:
                    raise ImageInputError(IMAGE_INVALID)
                return bytes(data)
        except ImageInputError:
            raise
        except Exception:
            raise ImageInputError(IMAGE_DOWNLOAD_FAILED) from None


class FeishuMessenger:
    def __init__(self, app_id: str, app_secret: str, logger: Callable[[str], None] | None = None,
                 *, require_group_mention: bool = True, bot_open_id: str | None = None,
                 allow_groups: bool = False, support_group_ids: tuple[str, ...] = (),
                 api: Any = None, process_context: Any = None) -> None:
        if not app_id or not app_secret:
            raise ValueError("Independent Feishu application credentials are required")
        self._app_id, self._app_secret = app_id, app_secret
        self._logger = logger
        self._require_group_mention, self._bot_open_id = require_group_mention, bot_open_id
        self._allow_groups = allow_groups
        # Known chat types only control reply presentation, never authorization.
        self._known_group_ids: set[str] = set()
        self._chat_names: dict[str, str] = {}
        self._user_names: dict[str, str] = {}
        for chat_id in support_group_ids:
            self.remember_group(chat_id)
        self._api = api
        self._api_init_lock: asyncio.Lock | None = None
        self._context = process_context
        self._connection: Any = None
        self._process: Any = None
        self._reader: asyncio.Task[Any] | None = None
        self._closed = False
        self._started_at: float | None = None
        self._disconnected_at: float | None = None
        self._last_heartbeat: float | None = None
        self._connected = False
        self._listener_failed = False
        self._on_message: MessageHandler | None = None
        self._on_action: ActionHandler | None = None

    def remember_group(self, chat_id: str) -> None:
        """Restore presentation metadata from an already validated group message."""
        if (self._allow_groups and isinstance(chat_id, str)
                and re.fullmatch(r"oc_[A-Za-z0-9_-]{1,128}", chat_id)):
            self._known_group_ids.add(chat_id)

    @property
    def is_alive(self) -> bool:
        return bool(not self._closed and self._process is not None and self._process.is_alive()
                    and self._reader is not None and not self._reader.done())

    @property
    def is_connected(self) -> bool:
        return bool(self.is_alive and self._connected and self._last_heartbeat is not None
                    and time.monotonic() - self._last_heartbeat <= HEARTBEAT_TIMEOUT)

    @property
    def connection_stalled(self) -> bool:
        if self._closed or self._started_at is None:
            return False
        if self._listener_failed or not self.is_alive:
            return True
        now = time.monotonic()
        if self._connected:
            return self._last_heartbeat is None or now - self._last_heartbeat > HEARTBEAT_TIMEOUT
        disconnected_at = self._disconnected_at if self._disconnected_at is not None else self._started_at
        return now - disconnected_at > CONNECTION_TIMEOUT

    def _record_connection(self, connected: bool) -> None:
        now = time.monotonic()
        if connected:
            self._connected = True
            self._disconnected_at = None
            self._last_heartbeat = now
        else:
            self._connected = False
            if self._disconnected_at is None:
                self._disconnected_at = now

    def _record_status(self, state: str) -> None:
        if state == "connected":
            self._record_connection(True)
        elif state in ("starting", "reconnecting", "failed"):
            self._record_connection(False)
            if state == "failed":
                self._listener_failed = True

    async def start(self, on_message: MessageHandler, on_action: ActionHandler) -> None:
        if self._process is not None or self._closed:
            raise RuntimeError("Feishu messenger cannot be started twice")
        self._on_message, self._on_action = on_message, on_action
        context = self._context or multiprocessing.get_context("spawn")
        parent, child = context.Pipe(duplex=True)
        process = context.Process(target=_listener_process,
                                  args=(child, self._app_id, self._app_secret,
                                        self._require_group_mention, self._bot_open_id), daemon=True)
        try:
            process.start()
        except Exception:
            parent.close()
            child.close()
            raise RuntimeError("Feishu listener could not start") from None
        child.close()
        self._connection, self._process = parent, process
        self._started_at = time.monotonic()
        self._disconnected_at = self._started_at
        self._reader = asyncio.create_task(self._read_events(), name="feishu-inbox")

    async def _read_events(self) -> None:
        try:
            while not self._closed:
                if not await asyncio.to_thread(self._connection.poll, 0.25):
                    if not self._process.is_alive():
                        break
                    continue
                item = await asyncio.to_thread(self._connection.recv)
                if item.get("type") == "status":
                    state = item.get("state")
                    if state in ("starting", "connected", "reconnecting", "failed"):
                        self._record_status(state)
                        self._log(f"Feishu listener {state}.")
                    continue
                if item.get("type") == "heartbeat":
                    if isinstance(item.get("connected"), bool):
                        self._last_heartbeat = time.monotonic()
                        self._record_connection(item["connected"])
                    continue
                await self._deliver(item)
        except (EOFError, OSError):
            pass
        except asyncio.CancelledError:
            raise
        except Exception:
            self._log("Feishu inbox failed.")
        finally:
            if not self._closed:
                self._log("Feishu listener stopped; restart after checking application configuration.")

    async def _deliver(self, item: dict[str, Any]) -> None:
        accepted = False
        try:
            kind, payload = item.get("type"), item.get("payload", {})
            if kind == "message" and self._on_message is not None:
                message = IncomingMessage(**payload)
                if message.chat_type == "group":
                    self.remember_group(message.chat_id)
                work = self._on_message(message)
            elif kind == "action" and self._on_action is not None:
                work = self._on_action(CardAction(**payload))
            else:
                raise ValueError("Unsupported inbox delivery")
            await asyncio.wait_for(work, timeout=ENQUEUE_TIMEOUT)
            accepted = True
        except asyncio.CancelledError:
            raise
        except Exception as exc:
            self._log(f"Feishu delivery not accepted ({type(exc).__name__}); requesting retry.")
        await asyncio.to_thread(self._connection.send, {
            "delivery_id": item.get("delivery_id"), "accepted": accepted,
        })

    async def send(self, chat_id: str, view: View, reply_to: str | None = None) -> str:
        content = _json(build_card(view))
        reply_in_thread = bool(reply_to)
        try:
            response = await self._request("send", chat_id, content, reply_to, uuid.uuid4().hex,
                                           reply_in_thread)
        except RuntimeError as exc:
            if not (reply_in_thread and any(f"(code {code})" in str(exc)
                                            for code in THREAD_REPLY_UNSUPPORTED_CODES)):
                raise
            response = await self._request("send", chat_id, content, reply_to, uuid.uuid4().hex, False)
        message_id = getattr(getattr(response, "data", None), "message_id", None)
        if not isinstance(message_id, str) or not message_id:
            raise RuntimeError("Feishu send returned no message ID")
        return message_id

    async def send_user(self, open_id: str, view: View, *, request_id: str | None = None) -> str:
        """Send as this application; callers persist request_id across outbox retries."""
        if not isinstance(open_id, str) or re.fullmatch(r"ou_[A-Za-z0-9_-]{1,125}", open_id) is None:
            raise ValueError("A valid Feishu open ID is required")
        if request_id is None:
            request_id = uuid.uuid4().hex
        elif not isinstance(request_id, str) or re.fullmatch(r"[A-Za-z0-9_-]{1,50}", request_id) is None:
            raise ValueError("A valid Feishu message request ID is required")
        response = await self._request("send_user", open_id, _json(build_card(view)), request_id)
        message_id = getattr(getattr(response, "data", None), "message_id", None)
        if not isinstance(message_id, str) or not message_id.strip():
            raise RuntimeError("Feishu send_user returned no message ID")
        return message_id

    async def update(self, message_id: str, view: View) -> None:
        await self._request("update", message_id, _json(build_card(view)))

    async def get_chat_name(self, chat_id: str) -> str | None:
        if not isinstance(chat_id, str) or not re.fullmatch(r"oc_[A-Za-z0-9_-]{1,128}", chat_id):
            return None
        cached = self._chat_names.get(chat_id)
        if cached:
            return cached
        try:
            response = await asyncio.wait_for(self._request("get_chat", chat_id), timeout=5)
            name = getattr(getattr(response, "data", None), "name", None)
            if isinstance(name, str) and name.strip():
                if len(self._chat_names) >= 256:
                    self._chat_names.clear()
                self._chat_names[chat_id] = name.strip()
                return self._chat_names[chat_id]
        except Exception:
            pass
        return None

    async def get_user_name(self, open_id: str) -> str | None:
        if not isinstance(open_id, str) or not re.fullmatch(r"ou_[A-Za-z0-9_-]{1,128}", open_id):
            return None
        cached = self._user_names.get(open_id)
        if cached:
            return cached
        try:
            response = await asyncio.wait_for(self._request("get_user", open_id), timeout=5)
            name = getattr(getattr(getattr(response, "data", None), "user", None), "name", None)
            if isinstance(name, str) and name.strip():
                if len(self._user_names) >= 256:
                    self._user_names.clear()
                self._user_names[open_id] = name.strip()
                return self._user_names[open_id]
        except Exception:
            pass
        return None

    async def add_reaction(self, message_id: str, emoji_type: str = "Typing") -> str:
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("A message ID is required for a Feishu reaction")
        if not isinstance(emoji_type, str) or not emoji_type.strip():
            raise ValueError("An emoji type is required for a Feishu reaction")
        response = await self._request("add_reaction", message_id, emoji_type)
        reaction_id = getattr(getattr(response, "data", None), "reaction_id", None)
        if not isinstance(reaction_id, str) or not reaction_id.strip():
            raise RuntimeError("Feishu add_reaction returned no reaction ID")
        return reaction_id

    async def remove_reaction(self, message_id: str, reaction_id: str) -> None:
        if not isinstance(message_id, str) or not message_id.strip():
            raise ValueError("A message ID is required for a Feishu reaction")
        if not isinstance(reaction_id, str) or not reaction_id.strip():
            raise ValueError("A reaction ID is required to remove a Feishu reaction")
        await self._request("remove_reaction", message_id, reaction_id)

    async def download_image(self, message_id: str, image_key: str) -> bytes:
        if not _valid_image_message_id(message_id) or not _valid_image_key(image_key):
            raise ImageInputError(IMAGE_INVALID)
        if self._closed:
            raise ImageInputError(IMAGE_DOWNLOAD_FAILED)
        try:
            data = await self._invoke("download_image", message_id, image_key)
        except ImageInputError:
            raise
        except Exception:
            raise ImageInputError(IMAGE_DOWNLOAD_FAILED) from None
        if not isinstance(data, bytes) or not data:
            raise ImageInputError(IMAGE_INVALID)
        if len(data) > MAX_IMAGE_BYTES:
            raise ImageInputError(IMAGE_TOO_LARGE)
        return data

    def _check_group_context(self, message: IncomingMessage) -> None:
        if (not self._allow_groups or message.chat_type != "group"
                or not re.fullmatch(r"oc_[A-Za-z0-9_-]{1,128}", message.chat_id)
                or not message.mentioned_bot or not _valid_image_message_id(message.id)
                or message.root_id and not _valid_image_message_id(message.root_id)
                or message.thread_id and not _valid_thread_id(message.thread_id)
                or type(message.created_at) is not int or message.created_at <= 0):
            raise RuntimeError(THREAD_CONTEXT_UNAVAILABLE)
        self.remember_group(message.chat_id)

    async def fetch_group_context(self, message: IncomingMessage) -> tuple[IncomingMessage, ...]:
        """Read a reply's own thread, or recent same-chat discussions for a new @.

        The recent-chat window is discovery input for the topic classifier. It
        does not move old messages into the triggering thread or merge sessions.
        """
        self._check_group_context(message)
        if message.root_id and message.root_id != message.id:
            return await self.fetch_thread_context(message)

        async def fetch() -> tuple[IncomingMessage, ...]:
            since = max(0, message.created_at - GROUP_CONTEXT_WINDOW_MS)
            # Feishu accepts seconds. Include the trigger's second, then filter
            # exact millisecond timestamps below to avoid missing adjacent text.
            response = await self._request("list_chat", message.chat_id, str(since // 1000),
                                           str((message.created_at + 999) // 1000))
            items = getattr(getattr(response, "data", None), "items", None)
            if not isinstance(items, list) or len(items) > GROUP_CONTEXT_PAGE_SIZE:
                raise ValueError("Group history page was not returned")
            candidates: dict[str, IncomingMessage] = {}
            for item in items:
                parsed = _history_message(item, message, "", same_chat=True)
                if parsed is not None and parsed.created_at >= since:
                    candidates[parsed.id] = parsed

            threads: dict[str, str] = {}
            for item in sorted(candidates.values(), key=lambda item: (item.created_at, item.id), reverse=True):
                if item.thread_id:
                    if item.thread_id in threads and threads[item.thread_id] != item.topic_id:
                        raise ValueError("Group history has conflicting thread identities")
                    if item.thread_id not in threads and len(threads) < GROUP_CONTEXT_THREADS:
                        threads[item.thread_id] = item.topic_id

            async def expand(thread_id: str, root_id: str) -> tuple[list[IncomingMessage], bool]:
                try:
                    response = await asyncio.wait_for(self._request("list_thread", thread_id),
                                                      timeout=GROUP_CONTEXT_THREAD_TIMEOUT)
                except Exception:
                    # A missing/inaccessible discussion need not hide other
                    # verified roots. Identity/shape failures below stay fatal.
                    return [], False
                replies = getattr(getattr(response, "data", None), "items", None)
                if not isinstance(replies, list) or len(replies) > THREAD_CONTEXT_PAGE_SIZE:
                    raise ValueError("Group thread page was not returned")
                anchor = replace(message, root_id=root_id, thread_id=thread_id)
                result = []
                for item in replies:
                    parsed = _history_message(item, anchor, thread_id)
                    if parsed is not None and parsed.created_at >= since:
                        result.append(parsed)
                return result, True

            expanded = await asyncio.gather(*(expand(thread, root) for thread, root in threads.items()))
            for (thread_id, root_id), (replies, complete) in zip(threads.items(), expanded):
                for item in replies:
                    candidates[item.id] = item
                if not complete:
                    root = candidates.get(root_id) or next(
                        (item for item in candidates.values() if item.thread_id == thread_id), None)
                    if root is not None:
                        text = root.text[:THREAD_CONTEXT_ITEM_CHARS - len(GROUP_CONTEXT_PARTIAL_NOTE) - 1]
                        candidates[root.id] = replace(root, text=text + "\n" + GROUP_CONTEXT_PARTIAL_NOTE)
            # Keep each expanded discussion's root alongside the latest replies.
            roots = set(threads.values())
            selected: list[IncomingMessage] = []
            remaining = THREAD_CONTEXT_CHARS
            for item in sorted(candidates.values(), key=lambda item: (
                    item.id in roots, item.created_at, item.id), reverse=True):
                if len(selected) >= GROUP_CONTEXT_MESSAGES or remaining <= len(HISTORY_TRUNCATION):
                    break
                text = item.text
                if len(text) > remaining:
                    text = text[:remaining - len(HISTORY_TRUNCATION)] + HISTORY_TRUNCATION
                selected.append(replace(item, text=text))
                remaining -= len(text)
            return tuple(sorted(selected, key=lambda item: (item.created_at, item.id)))

        try:
            return await asyncio.wait_for(fetch(), timeout=35)
        except Exception:
            raise RuntimeError(THREAD_CONTEXT_UNAVAILABLE) from None

    async def fetch_thread_context(self, message: IncomingMessage) -> tuple[IncomingMessage, ...]:
        """Read only this event's root and one bounded page of its topic replies.

        These are partial, untrusted human history snippets, never a model tool
        for fetching an arbitrary chat. Historical images are text placeholders.
        """
        self._check_group_context(message)
        if not message.root_id or message.root_id == message.id:
            return ()  # A topic's first message has no preceding topic context.

        async def fetch() -> tuple[IncomingMessage, ...]:
            response = await self._request("get_message", message.topic_id)
            roots = getattr(getattr(response, "data", None), "items", None)
            if not isinstance(roots, list) or len(roots) != 1:
                raise ValueError("Topic root was not returned")
            root = roots[0]
            if getattr(root, "message_id", None) != message.topic_id:
                raise ValueError("Topic root does not match")
            root_thread = _string(getattr(root, "thread_id", None))
            thread_id = message.thread_id or root_thread
            if thread_id and not _valid_thread_id(thread_id):
                raise ValueError("Topic has no valid thread identity")
            context_root = _history_message(root, message, thread_id)
            candidates = [context_root] if context_root is not None else []
            if thread_id:
                response = await self._request("list_thread", thread_id)
                items = getattr(getattr(response, "data", None), "items", None)
                if not isinstance(items, list) or len(items) > THREAD_CONTEXT_PAGE_SIZE:
                    raise ValueError("Topic page was not returned")
                for item in items:
                    parsed = _history_message(item, message, thread_id)
                    if parsed is not None and parsed.id != message.topic_id:
                        candidates.append(parsed)
            # Preserve the root, then choose recent human messages, keeping the
            # text budget at this boundary even if a caller forgets its own cap.
            selected: dict[str, IncomingMessage] = {}
            remaining = THREAD_CONTEXT_CHARS
            for item in sorted(candidates, key=lambda item: (
                    item.id == message.topic_id, item.created_at), reverse=True):
                if item.id in selected:
                    continue
                if len(selected) >= THREAD_CONTEXT_MESSAGES or remaining <= len(HISTORY_TRUNCATION):
                    break
                text = item.text
                if len(text) > remaining:
                    text = text[:remaining - len(HISTORY_TRUNCATION)] + HISTORY_TRUNCATION
                selected[item.id] = replace(item, text=text)
                remaining -= len(text)
            return tuple(sorted(selected.values(), key=lambda item: (item.created_at, item.id)))

        try:
            return await asyncio.wait_for(fetch(), timeout=35)
        except Exception:
            raise RuntimeError(THREAD_CONTEXT_UNAVAILABLE) from None

    async def fetch_quoted_context(self, message: IncomingMessage) -> QuotedContext | None:
        """Read one directly referenced message in this private chat, never its ancestors."""
        if message.chat_type != "p2p" or not (message.parent_id or message.root_id):
            return None
        target = message.parent_id or message.root_id
        if (not _valid_image_message_id(message.id) or not _valid_image_message_id(target)
                or target == message.id or not message.chat_id
                or type(message.created_at) is not int or message.created_at <= 0):
            raise ReferenceContextError(QUOTED_CONTEXT_UNAVAILABLE)

        async def fetch() -> QuotedContext:
            response = await self._request("get_message", target)
            items = getattr(getattr(response, "data", None), "items", None)
            if not isinstance(items, list) or len(items) != 1:
                raise ValueError("Quoted message was not returned")
            item = items[0]
            if (getattr(item, "message_id", None) != target or getattr(item, "chat_id", None) != message.chat_id
                    or getattr(item, "deleted", False)
                    or getattr(getattr(item, "sender", None), "sender_type", None) not in ("user", "app")):
                raise ValueError("Quoted message is unavailable or outside this chat")
            created_at = _quoted_timestamp(getattr(item, "create_time", None))
            updated_at = _quoted_timestamp(getattr(item, "update_time", None), optional=True)
            if (created_at > message.created_at or updated_at > message.created_at
                    or updated_at and updated_at < created_at):
                raise ValueError("Quoted content is newer than the question")
            text, has_unread_images = _quoted_body(item)
            return QuotedContext(target, message.chat_id, text, created_at, has_unread_images=has_unread_images)

        try:
            return await asyncio.wait_for(fetch(), timeout=35)
        except Exception:
            raise ReferenceContextError(QUOTED_CONTEXT_UNAVAILABLE) from None

    async def _invoke(self, operation: str, *args: Any) -> Any:
        if self._api is None:
            if self._api_init_lock is None:
                self._api_init_lock = asyncio.Lock()
            async with self._api_init_lock:
                if self._api is None:
                    self._api = await asyncio.to_thread(_LarkApi, self._app_id, self._app_secret)
        # SDK authentication performs synchronous I/O even in its async API.
        # Keep all SDK HTTP work off the parent inbox event loop.
        return await asyncio.to_thread(getattr(self._api, operation), *args)

    async def _request(self, operation: str, *args: Any) -> Any:
        if self._closed:
            raise RuntimeError("Feishu messenger is closed")
        try:
            response = await self._invoke(operation, *args)
        except Exception:
            raise RuntimeError(f"Feishu {operation} failed; check connectivity and application permissions") from None
        code = getattr(response, "code", None)
        if operation == "remove_reaction" and isinstance(code, int) and code in REACTION_GONE_CODES:
            # DELETE may have succeeded before persisting cleanup (or before a
            # lost HTTP response). Absence is already the desired final state.
            return response
        if code != 0:
            suffix = f" (code {code})" if isinstance(code, int) else ""
            raise RuntimeError(f"Feishu {operation} failed{suffix}")
        return response

    async def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        self._connected = False
        if self._reader is not None:
            self._reader.cancel()
            await asyncio.gather(self._reader, return_exceptions=True)
        if self._process is not None:
            if self._process.is_alive():
                self._process.terminate()
            await asyncio.to_thread(self._process.join, 2)
            if self._process.is_alive():
                self._process.kill()
                await asyncio.to_thread(self._process.join, 2)
            self._process.close()
        if self._connection is not None:
            self._connection.close()

    def _log(self, message: str) -> None:
        if self._logger is not None:
            try:
                self._logger(message)
            except Exception:
                pass
