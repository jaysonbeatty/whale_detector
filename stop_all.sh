#!/usr/bin/env bash
set -euo pipefail
pkill -f "run_loop.py" 2>/dev/null || true
echo "Stopped run_loop (if it was running)."
