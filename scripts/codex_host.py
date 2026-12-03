"""Backward-compatible wrapper for launching the host AGY ACP WebSocket bridge."""
from __future__ import annotations

import sys

from agy_host import (  # noqa: F401
    AgyHostServer,
    HostConfig,
    LOCAL_HOSTS,
    PROJECT_ROOT,
    build_agy_command,
    build_host_env,
    launch,
    load_policy_instructions,
    project_settings,
    resolve_host_config,
    resolve_token_path,
    serve,
)

if __name__ == "__main__":
    try:
        launch()
    except KeyboardInterrupt:
        sys.exit(0)
    except (ValueError, OSError) as exc:
        print(
            f"Cannot launch AGY host ({type(exc).__name__}); check AGY_PORT/CODEX_PORT, "
            "AGY_PROXY_URL/CODEX_PROXY_URL, AGY_READ_ONLY/CODEX_READ_ONLY, AGY_WORKSPACE/CODEX_WORKSPACE, "
            "the policies, the token file, and agy on PATH.",
            file=sys.stderr,
        )
        sys.exit(1)
