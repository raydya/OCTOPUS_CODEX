#!/usr/bin/env bash
set -euo pipefail

# Backward-compatible entry point; launches the AGY ACP host bridge.
PROJECT_ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
exec python3 "$PROJECT_ROOT/scripts/agy_host.py"
