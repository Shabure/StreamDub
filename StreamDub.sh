#!/usr/bin/env bash
set -euo pipefail

APP_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
cd "$APP_DIR"

try_python() {
    local cand="$1"
    [ -n "$cand" ] && [ -x "$cand" ] || return 1
    "$cand" -c "import sys; raise SystemExit(0 if sys.version_info >= (3, 9) else 1)" >/dev/null 2>&1 || return 1
    PY_EXE="$cand"
    return 0
}

PY_EXE=""
if try_python "$APP_DIR/.venv/bin/python"; then
    :
elif try_python "$(command -v python3 2>/dev/null || true)"; then
    :
elif try_python "$(command -v python 2>/dev/null || true)"; then
    :
else
    echo "[ERROR] Python 3.9 or newer was not found." >&2
    exit 1
fi

LAUNCH_FILE="$(mktemp)"
cleanup() {
    rm -f "$LAUNCH_FILE"
}
trap cleanup EXIT

set +e
"$PY_EXE" "$APP_DIR/bootstrap.py" --ensure --write-launcher "$LAUNCH_FILE"
BOOT_RC=$?
set -e

PY_LAUNCH="$PY_EXE"
if [ -s "$LAUNCH_FILE" ]; then
    CAND_LAUNCH="$(tr -d '\r\n' < "$LAUNCH_FILE")"
    if [ -x "$CAND_LAUNCH" ]; then
        PY_LAUNCH="$CAND_LAUNCH"
    fi
fi

if [ "$BOOT_RC" -eq 1 ]; then
    echo "[ERROR] Dependency check failed. Launch aborted." >&2
    exit 1
elif [ "$BOOT_RC" -ne 0 ] && [ "$BOOT_RC" -ne 2 ]; then
    echo "[ERROR] Unexpected bootstrap.py exit code: $BOOT_RC." >&2
    exit "$BOOT_RC"
elif [ "$BOOT_RC" -eq 2 ]; then
    echo "[WARN] Some external tools are missing. Opening GUI anyway..." >&2
fi

if [ "${STREAMDUB_DRY_RUN:-0}" = "1" ]; then
    echo "[DRY_RUN] $PY_LAUNCH $APP_DIR/app_gui.py"
    exit 0
fi

exec "$PY_LAUNCH" "$APP_DIR/app_gui.py" "$@"
