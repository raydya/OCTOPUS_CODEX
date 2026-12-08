from __future__ import annotations

import os
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote, urlparse


class ConfigurationError(ValueError):
    pass


def _secret(name: str) -> str:
    path = os.environ.get(f"{name}_FILE", "").strip()
    if path:
        try:
            return Path(path).read_text().strip()
        except OSError as exc:
            raise ConfigurationError(f"无法读取 {name}_FILE 指定的文件") from exc
    return os.environ.get(name, "").strip()


def _env_pair(primary: str, legacy: str, default: str = "") -> str:
    if primary in os.environ and os.environ[primary].strip():
        return os.environ[primary].strip()
    if legacy in os.environ and os.environ[legacy].strip():
        return os.environ[legacy].strip()
    return default


def _env_pair_raw(primary: str, legacy: str, default: str) -> str:
    if primary in os.environ:
        return os.environ[primary].strip()
    if legacy in os.environ:
        return os.environ[legacy].strip()
    return default


def _integer(name: str, default: int, low: int, high: int) -> int:
    try:
        value = int(os.environ.get(name, str(default)))
    except ValueError as exc:
        raise ConfigurationError(f"{name} 必须为整数") from exc
    if not low <= value <= high:
        raise ConfigurationError(f"{name} 必须在 {low}–{high} 之间")
    return value


def database_url_from_env() -> str:
    explicit = os.environ.get("DATABASE_URL", "").strip()
    if explicit:
        return explicit
    password = _secret("POSTGRES_PASSWORD")
    if not password:
        raise ConfigurationError("请设置 DATABASE_URL 或 POSTGRES_PASSWORD_FILE")
    user = quote(os.environ.get("POSTGRES_USER", "octopus"), safe="")
    database = quote(os.environ.get("POSTGRES_DB", "octopus"), safe="")
    host = os.environ.get("POSTGRES_HOST", "127.0.0.1")
    port = _integer("POSTGRES_PORT", 5432, 1, 65535)
    return f"postgresql://{user}:{quote(password, safe='')}@{host}:{port}/{database}"


@dataclass(frozen=True)
class Config:
    app_id: str
    app_secret: str
    database_url: str
    workspace: str
    codex_url: str | None
    codex_token_file: str | None
    codex_executable: str = "agy"
    model: str | None = None
    reasoning_effort: str | None = None
    mode: str = "default"
    allowed_users: tuple[str, ...] = ()
    allow_groups: bool = False
    bot_open_id: str | None = None
    max_concurrent: int = 1
    task_timeout: int = 7200
    approval_timeout: int = 900
    read_only: bool = False
    query_url: str = "http://host.docker.internal:4501"
    query_token_file: str | None = None
    max_pending_per_user: int = 3
    daily_task_limit: int = 100
    min_interval_seconds: int = 2
    max_tool_calls: int = 30
    database_migrate: bool = True
    # Deprecated constructor compatibility; joined groups use allow_groups.
    support_group_ids: tuple[str, ...] = ()
    topic_routing: bool = False

    @property
    def agy_url(self) -> str | None:
        return self.codex_url

    @property
    def agy_token_file(self) -> str | None:
        return self.codex_token_file

    @property
    def agy_executable(self) -> str:
        return self.codex_executable

    @classmethod
    def from_env(cls) -> Config:
        app_id = os.environ.get("FEISHU_APP_ID", "").strip()
        app_secret = _secret("FEISHU_APP_SECRET")
        missing = [name for name, value in (("FEISHU_APP_ID", app_id), ("FEISHU_APP_SECRET", app_secret))
                   if not value or value.startswith("REPLACE_")]
        if missing:
            raise ConfigurationError("尚未配置：" + ", ".join(missing))
        if not app_id.startswith("cli_"):
            raise ConfigurationError("FEISHU_APP_ID 应为新应用的 cli_ 开头的 App ID")
        database_url = database_url_from_env()
        workspace = _env_pair("AGY_WORKSPACE", "CODEX_WORKSPACE")
        if not workspace or not workspace.startswith("/"):
            raise ConfigurationError("AGY_WORKSPACE / CODEX_WORKSPACE 必须是宿主机项目的绝对路径")
        url = _env_pair("AGY_URL", "CODEX_URL") or None
        token_file = _env_pair("AGY_TOKEN_FILE", "CODEX_TOKEN_FILE") or None
        if url:
            parsed = urlparse(url)
            if parsed.scheme not in {"ws", "wss"} or not parsed.hostname:
                raise ConfigurationError("AGY_URL / CODEX_URL 必须是 ws:// 或 wss:// 地址")
            if parsed.username or parsed.password:
                raise ConfigurationError("AGY_URL / CODEX_URL 不可包含凭证，请使用 AGY_TOKEN_FILE / CODEX_TOKEN_FILE")
            local_hosts = {"127.0.0.1", "localhost", "::1", "host.docker.internal"}
            if parsed.scheme == "ws" and parsed.hostname not in local_hosts:
                raise ConfigurationError("远程 AGY 必须使用 wss://；ws:// 仅用于本机或 Docker 宿主机")
            if not token_file or not Path(token_file).is_file():
                raise ConfigurationError("AGY_TOKEN_FILE / CODEX_TOKEN_FILE 必须指向可读的认证令牌文件")
            try:
                if len(Path(token_file).read_text().strip()) < 32:
                    raise ConfigurationError("AGY 认证令牌至少需要 32 个字符")
            except OSError as exc:
                raise ConfigurationError("无法读取 AGY 认证令牌文件") from exc
        elif not Path(workspace).is_dir():
            raise ConfigurationError("本地模式的 AGY_WORKSPACE / CODEX_WORKSPACE 目录不存在")
        allow_groups = os.environ.get("FEISHU_ALLOW_GROUPS", "false").lower() == "true"
        bot_open_id = os.environ.get("FEISHU_BOT_OPEN_ID", "").strip() or None
        if allow_groups and (not bot_open_id or not bot_open_id.startswith("ou_")):
            raise ConfigurationError("启用群聊需设置新应用机器人自己的 FEISHU_BOT_OPEN_ID，以精确识别 @机器人")
        read_only_value = _env_pair_raw("AGY_READ_ONLY", "CODEX_READ_ONLY", "false").lower()
        if read_only_value not in {"true", "false"}:
            raise ConfigurationError("AGY_READ_ONLY / CODEX_READ_ONLY 必须为 true 或 false")
        read_only = read_only_value == "true"
        routing_raw = _env_pair_raw("AGY_TOPIC_ROUTING", "CODEX_TOPIC_ROUTING", "").lower()
        routing_value = routing_raw or ("true" if read_only else "false")
        if routing_value not in {"true", "false"} or (routing_value == "true" and not read_only):
            raise ConfigurationError("AGY_TOPIC_ROUTING / CODEX_TOPIC_ROUTING 必须为 true 或 false，且仅支持只读模式")
        mode = os.environ.get("AGY_MODE", "").strip().lower() or "default"
        if mode not in {"default", "accept-edits", "auto", "plan"}:
            raise ConfigurationError("AGY_MODE 必须为 default、accept-edits、auto 或 plan")
        if read_only and mode != "default":
            raise ConfigurationError("只读模式下 AGY_MODE 必须为 default")
        reasoning_effort = _env_pair("AGY_REASONING_EFFORT", "CODEX_REASONING_EFFORT") or None
        if reasoning_effort is not None and reasoning_effort not in {
            "low", "medium", "high", "xhigh", "max", "ultra",
        }:
            raise ConfigurationError(
                "AGY_REASONING_EFFORT / CODEX_REASONING_EFFORT 必须为 low、medium、high、xhigh、max、ultra 或留空"
            )
        query_url = os.environ.get("QUERY_HOST_URL", "http://host.docker.internal:4501").strip()
        query_token_file = os.environ.get("QUERY_TOKEN_FILE", "").strip() or None
        if read_only:
            parsed_query = urlparse(query_url)
            if (parsed_query.scheme != "http" or parsed_query.hostname not in {"127.0.0.1", "localhost", "host.docker.internal"}
                    or parsed_query.username or parsed_query.password or parsed_query.path not in {"", "/"}
                    or parsed_query.query or parsed_query.fragment):
                raise ConfigurationError("QUERY_HOST_URL 只能指向本机查询服务")
            if not url or not query_token_file or not Path(query_token_file).is_file():
                raise ConfigurationError("只读模式需要宿主机 AGY 和 QUERY_TOKEN_FILE")
            if len(Path(query_token_file).read_text().strip()) < 32:
                raise ConfigurationError("查询接口令牌至少需要32字符")
        return cls(
            app_id=app_id, app_secret=app_secret, database_url=database_url, workspace=workspace,
            codex_url=url, codex_token_file=token_file,
            codex_executable=_env_pair("AGY_EXECUTABLE", "CODEX_EXECUTABLE", "agy"),
            model=_env_pair("AGY_MODEL", "CODEX_MODEL") or None,
            reasoning_effort=reasoning_effort,
            mode=mode,
            allowed_users=tuple(x.strip() for x in os.environ.get("FEISHU_ALLOWED_USERS", "").split(",") if x.strip()),
            allow_groups=allow_groups, bot_open_id=bot_open_id,
            max_concurrent=_integer("MAX_CONCURRENT_TASKS", 1, 1, 8),
            task_timeout=_integer("TASK_TIMEOUT_SECONDS", 7200, 30, 86400),
            approval_timeout=_integer("APPROVAL_TIMEOUT_SECONDS", 900, 30, 3600),
            read_only=read_only, query_url=query_url, query_token_file=query_token_file,
            max_pending_per_user=_integer("MAX_PENDING_PER_USER", 3, 1, 20),
            daily_task_limit=_integer("DAILY_TASK_LIMIT", 100, 1, 10000),
            min_interval_seconds=_integer("MIN_REQUEST_INTERVAL_SECONDS", 2, 0, 60),
            max_tool_calls=_integer("MAX_TOOL_CALLS", 30, 1, 100),
            database_migrate=os.environ.get("DATABASE_MIGRATE", "true").lower() == "true",
            topic_routing=routing_value == "true",
        )
