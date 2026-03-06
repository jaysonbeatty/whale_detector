#!/usr/bin/env bash
set -euo pipefail

PROJECT_DIR="$(cd "$(dirname "$0")" && pwd)"
PY="$PROJECT_DIR/.venv/bin/python"
LOGDIR="$PROJECT_DIR/logs"
LOG="$LOGDIR/run_loop.log"

mkdir -p "$LOGDIR"

# stop any existing run_loop
pkill -f "run_loop.py" 2>/dev/null || true

: > "$LOG"
nohup "$PY" -u "$PROJECT_DIR/run_loop.py" >> "$LOG" 2>&1 &
echo "Started run_loop. Tail with: tail -f logs/run_loop.log"
