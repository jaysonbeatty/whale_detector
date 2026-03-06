# stop_all.py
from __future__ import annotations

import os
import time
import signal
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
PIDS = ROOT / "pids"

PROCS = ["polymarket", "kalshi", "daily_movers", "x_poster", "telegram_poster"]


def pid_path(name: str) -> Path:
    return PIDS / f"{name}.pid"


def read_pid(name: str) -> int | None:
    p = pid_path(name)
    if not p.exists():
        return None
    try:
        return int(p.read_text().strip())
    except Exception:
        return None


def is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def pid_matches_name(pid: int, name: str) -> bool:
    expected = {
        "polymarket": str(ROOT / "run_loop.py"),
        "kalshi": str(ROOT / "kalshi_run_loop.py"),
        "daily_movers": str(ROOT / "daily_movers_loop.py"),
        "x_poster": str(ROOT / "x_poster.py"),
        "telegram_poster": str(ROOT / "telegram_poster.py"),
    }.get(name, "")
    if not expected:
        return False
    try:
        out = subprocess.check_output(
            ["ps", "-p", str(pid), "-o", "command="],
            text=True,
        ).strip()
    except Exception:
        return False
    return expected in out


def kill_pg(pid: int, sig: int) -> None:
    """
    Because start_all.py starts each process in its own session/process-group,
    we can signal the entire group via os.killpg(pid, sig).
    """
    try:
        os.killpg(pid, sig)
    except ProcessLookupError:
        pass
    except Exception:
        # fallback: try single pid
        try:
            os.kill(pid, sig)
        except Exception:
            pass


def stop_one(name: str, timeout_sec: int = 8) -> None:
    pid = read_pid(name)
    if not pid:
        print(f"[stop_all] {name}: no pid file")
        return
    if not is_running(pid):
        print(f"[stop_all] {name}: not running (stale pid={pid})")
        try:
            pid_path(name).unlink(missing_ok=True)
        except Exception:
            pass
        return

    if not pid_matches_name(pid, name):
        print(f"[stop_all] {name}: pid file points to different process (pid={pid}); clearing stale pid")
        try:
            pid_path(name).unlink(missing_ok=True)
        except Exception:
            pass
        return

    print(f"[stop_all] {name}: sending SIGTERM to pid={pid}")
    kill_pg(pid, signal.SIGTERM)

    t0 = time.time()
    while time.time() - t0 < timeout_sec:
        if not is_running(pid):
            print(f"[stop_all] {name}: stopped")
            try:
                pid_path(name).unlink(missing_ok=True)
            except Exception:
                pass
            return
        time.sleep(0.2)

    print(f"[stop_all] {name}: still running, sending SIGKILL pid={pid}")
    kill_pg(pid, signal.SIGKILL)
    time.sleep(0.5)

    if not is_running(pid):
        print(f"[stop_all] {name}: killed")
    else:
        print(f"[stop_all] {name}: WARNING still running (pid={pid})")

    try:
        pid_path(name).unlink(missing_ok=True)
    except Exception:
        pass


def main() -> None:
    if not PIDS.exists():
        print("[stop_all] no pids/ directory")
        return

    for name in PROCS:
        stop_one(name)


if __name__ == "__main__":
    main()
