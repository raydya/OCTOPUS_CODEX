from __future__ import annotations

import argparse
import asyncio
import json
import logging
import os
import secrets
import signal
import sys
import time
from pathlib import Path

from .agy import AgyClient
from .bridge import Bridge
from .config import Config, ConfigurationError, database_url_from_env
from .contracts import CardAction, IncomingMessage, View
from .feishu import FeishuMessenger
from .store import Store
from .queries import QueryClient, TOOL_SPECS

log = logging.getLogger("octopus")
STATUS_FILE = Path(os.environ.get("OCTOPUS_STATUS_FILE", "/run/octopus/status.json"))
HEALTH_LOOP_INTERVAL = 5.0
DB_HEALTH_INTERVAL = 15.0
DB_HEALTH_TIMEOUT = 5.0


async def _wait_any(*events: asyncio.Event, timeout: float) -> None:
    tasks = [asyncio.create_task(event.wait()) for event in events]
    try:
        await asyncio.wait(tasks, timeout=timeout, return_when=asyncio.FIRST_COMPLETED)
    finally:
        for task in tasks:
            if not task.done():
                task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)


def status(state: str) -> None:
    try:
        STATUS_FILE.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
        temporary = STATUS_FILE.with_suffix(".tmp")
        temporary.write_text(json.dumps({"state": state, "time": time.time()}))
        temporary.replace(STATUS_FILE)
    except OSError:
        pass  # A read-only invocation outside Docker need not publish health.


def stop_event() -> asyncio.Event:
    stop = asyncio.Event()
    loop = asyncio.get_running_loop()
    for sig in (signal.SIGINT, signal.SIGTERM):
        loop.add_signal_handler(sig, stop.set)
    return stop


def agy_client(config: Config) -> AgyClient:
    return AgyClient(executable=config.agy_executable, model=config.model,
                     reasoning_effort=config.reasoning_effort, mode=config.mode,
                     url=config.agy_url, token_file=config.agy_token_file,
                     read_only=config.read_only, tool_specs=TOOL_SPECS if config.read_only else None,
                     tool_timeout=max(90, min(config.task_timeout, 450)) if config.read_only else 90)


codex_client = agy_client


async def run(wait_for_config: bool) -> None:
    stop = stop_event()
    try:
        config = Config.from_env()
    except ConfigurationError as exc:
        if not wait_for_config:
            raise
        status("waiting_configuration")
        log.warning("%s。填写本地配置后重建 bridge 容器；当前不会接收任务。", exc)
        await stop.wait()
        return
    store = await Store.open(config.database_url, config.app_id, migrate=config.database_migrate)
    bridge: Bridge | None = None
    try:
        if not config.allowed_users and not await store.owners():
            status("waiting_pair")
            log.warning("新应用尚未配对。运行 docker compose exec bridge python -m octopus pair。")
            while not stop.is_set() and not await store.owners():
                try:
                    await asyncio.wait_for(stop.wait(), 2)
                except TimeoutError:
                    pass
        if stop.is_set():
            return
        # The pair process holds this lock until it closes its temporary listener.
        while not stop.is_set() and not await store.acquire_service_lock():
            try:
                await asyncio.wait_for(stop.wait(), 2)
            except TimeoutError:
                pass
        if stop.is_set():
            return
        messenger = FeishuMessenger(config.app_id, config.app_secret, logger=log.info,
                                    bot_open_id=config.bot_open_id,
                                    allow_groups=config.allow_groups)
        queries = QueryClient(config.query_url, config.query_token_file) if config.read_only else None
        bridge = Bridge(config, store, messenger, agy_client(config), queries=queries)
        await bridge.start()
        log.info("已启动应用 %s 的桥接进程；消息接收情况需在飞书验证。", config.app_id)
        last_db_check = time.monotonic()
        while not stop.is_set() and not bridge.fatal.is_set():
            if not messenger.is_alive:
                status("feishu_stopped")
                log.error("飞书监听进程已退出，准备退出并由 Compose 重启恢复")
                raise RuntimeError("飞书监听进程已退出")
            if messenger.connection_stalled:
                status("feishu_stalled")
                log.error("飞书连接或心跳超时，准备退出并由 Compose 重启恢复")
                raise RuntimeError("飞书连接或心跳超时")
            if getattr(store, "is_broken", False) or time.monotonic() - last_db_check >= DB_HEALTH_INTERVAL:
                try:
                    await store.ping(timeout=DB_HEALTH_TIMEOUT)
                except Exception as exc:
                    status("database_disconnected")
                    log.error("PostgreSQL 连接探活失败（%s），准备退出并由 Compose 重启恢复", type(exc).__name__)
                    raise RuntimeError("PostgreSQL 连接中断，等待 Compose 重启恢复") from None
                last_db_check = time.monotonic()
            status("running" if messenger.is_connected else "feishu_connecting")
            await _wait_any(stop, bridge.fatal, timeout=HEALTH_LOOP_INTERVAL)
        if bridge.fatal.is_set() and not stop.is_set():
            reason = getattr(bridge, "fatal_reason", "") or "agy_disconnected"
            status(reason)
            if reason != "database_disconnected":
                try:
                    await asyncio.wait_for(bridge.idle.wait(), 5)
                except TimeoutError:
                    pass
            if reason == "database_disconnected":
                log.error("PostgreSQL 连接中断，准备退出并由 Compose 重启恢复")
                raise RuntimeError("PostgreSQL 连接中断，等待 Compose 重启恢复")
            if reason == "agy_disconnected":
                log.error("AGY 连接中断，准备退出并由 Compose 重启恢复；未知结果的会话会暂停")
                raise RuntimeError("AGY 连接中断，等待 Compose 重启恢复；未知结果的会话会暂停")
            log.error("后台关键任务异常，准备退出并由 Compose 重启恢复")
            raise RuntimeError("后台关键任务异常，等待 Compose 重启恢复")
    finally:
        if bridge:
            try:
                await asyncio.wait_for(bridge.close(), 20)
            except TimeoutError:
                log.warning("服务停止超时；未完成任务将在重启时标记待检查")
            except Exception:
                log.warning("服务停止清理未完全完成；未完成任务将在重启时标记待检查")
        try:
            await asyncio.wait_for(store.close(), 5)
        except Exception:
            pass
        status("stopped")


async def pair() -> None:
    config = Config.from_env()
    stop = stop_event()
    store = await Store.open(config.database_url, config.app_id, migrate=config.database_migrate)
    messenger = FeishuMessenger(config.app_id, config.app_secret, logger=log.info, bot_open_id=config.bot_open_id)
    try:
        if not await store.acquire_service_lock():
            raise RuntimeError("桥接已在运行。初次配对请在 waiting_pair 状态操作；新增用户可配置 FEISHU_ALLOWED_USERS。")
        code = secrets.token_urlsafe(12)
        complete: asyncio.Future[IncomingMessage] = asyncio.get_running_loop().create_future()

        async def on_message(message: IncomingMessage) -> None:
            if complete.done() or message.chat_type != "p2p":
                return
            supplied = message.text.strip().removeprefix("/pair ")
            if not message.text.strip().startswith("/pair ") or not secrets.compare_digest(supplied, code):
                return
            await store.add_owner(message.sender_id)
            complete.set_result(message)

        async def on_action(_action: CardAction) -> None:
            return

        await messenger.start(on_message, on_action)
        print(f"向新应用机器人私聊发送（10 分钟内有效）：\n/pair {code}", flush=True)
        stop_task = asyncio.create_task(stop.wait())
        try:
            deadline = time.monotonic() + 600
            done = set()
            while time.monotonic() < deadline:
                done, _ = await asyncio.wait([complete, stop_task], timeout=2,
                                             return_when=asyncio.FIRST_COMPLETED)
                if done:
                    break
                if not messenger.is_alive or messenger.connection_stalled:
                    raise RuntimeError("飞书监听连接失败，请检查新应用凭证和事件配置后重新配对")
            if complete in done:
                message = complete.result()
                try:
                    await messenger.send(message.chat_id, View("info", "配对成功",
                        "此飞书账户已绑定本地 AGY。桥接即将就绪，可以发送 /help 查看命令。"), message.id)
                except Exception:
                    log.warning("用户已保存，但配对通知发送失败；请检查机器人发消息权限")
                print("配对成功，用户已保存到 PostgreSQL。", flush=True)
            elif not stop.is_set():
                raise RuntimeError("配对码已过期，请重新运行 pair")
        finally:
            stop_task.cancel()
            await asyncio.gather(stop_task, return_exceptions=True)
    finally:
        await messenger.close()
        await store.close()


async def check() -> None:
    config = Config.from_env()
    store = await Store.open(config.database_url, config.app_id, migrate=config.database_migrate)
    client = agy_client(config)
    try:
        await client.start()
        if config.read_only:
            await QueryClient(config.query_url, config.query_token_file).check()
        print(f"App ID：{config.app_id}\nPostgreSQL：连接成功\nAGY：认证和协议握手成功")
        if config.read_only:
            print("只读配置核验：通过\n宿主机受控查询接口：连接成功")
        print("未执行模型任务。飞书权限和收发消息仍需配对时验证。")
    finally:
        await client.close()
        await store.close()


async def manage(args: argparse.Namespace) -> None:
    config = Config.from_env()
    store = await Store.open(config.database_url, config.app_id, migrate=config.database_migrate)
    try:
        if args.operation == "list":
            for member in await store.members():
                print(member["open_id"], member["role"], "enabled" if member["enabled"] else "disabled")
            return
        import re
        if not args.open_id or not re.fullmatch(r"ou_[A-Za-z0-9_-]{3,128}", args.open_id):
            raise ConfigurationError("请指定此机器人应用下的 open_id")
        await store.audit("local-admin", "member." + args.operation, args.open_id, "requested")
        if args.operation == "add":
            await store.ensure_member(args.open_id, "admin" if args.admin else "member")
        else:
            if args.operation == "enable" and not await store.member(args.open_id):
                raise ConfigurationError("成员不存在")
            await store.set_member_enabled(args.open_id, args.operation == "enable")
        await store.audit("local-admin", "member." + args.operation, args.open_id, "complete")
        print("成员设置已保存；运行中的桥接会自动检查撤权。")
    finally:
        await store.close()


def main() -> int:
    parser = argparse.ArgumentParser(description="独立飞书应用与宿主机 AGY 的持续会话桥接")
    parser.add_argument("command", choices=["run", "pair", "check", "health", "members"], nargs="?", default="run")
    parser.add_argument("operation", choices=["list", "add", "disable", "enable"], nargs="?", default="list")
    parser.add_argument("open_id", nargs="?")
    parser.add_argument("--admin", action="store_true")
    parser.add_argument("--wait-for-config", action="store_true")
    args = parser.parse_args()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(levelname)s %(message)s")
    if args.command == "health":
        try:
            snapshot = json.loads(STATUS_FILE.read_text())
            return 0 if snapshot["state"] == "running" and time.time() - snapshot["time"] < 60 else 1
        except (OSError, ValueError, KeyError):
            return 1
    try:
        if args.command == "run":
            asyncio.run(run(args.wait_for_config))
        elif args.command == "pair":
            asyncio.run(pair())
        elif args.command == "members":
            asyncio.run(manage(args))
        else:
            asyncio.run(check())
        return 0
    except ConfigurationError as exc:
        log.error("%s", exc)
    except KeyboardInterrupt:
        return 130
    except Exception as exc:
        # HTTP/DB errors may embed credentials or request bodies. Do not dump them.
        log.error("服务未能完成操作（%s）。检查配置、依赖服务和连接状态。", type(exc).__name__)
    return 1


if __name__ == "__main__":
    sys.exit(main())
