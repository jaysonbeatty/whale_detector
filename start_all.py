# start_all.py
from __future__ import annotations

import os
import sys
import time
import signal
import subprocess
from pathlib import Path

ROOT = Path(__file__).resolve().parent
LOGS = ROOT / "logs"
PIDS = ROOT / "pids"

def configured_procs() -> list[tuple[str, str]]:
    procs: list[tuple[str, str]] = [
        ("polymarket", "run_loop.py"),
        ("kalshi", "kalshi_run_loop.py"),
        ("daily_movers", "daily_movers_loop.py"),
        ("x_poster", "x_poster.py"),
    ]
    if (os.getenv("TELEGRAM_ENABLED") or "").strip().lower() in {"1", "true", "yes"}:
        procs.append(("telegram_poster", "telegram_poster.py"))
    return procs


def ensure_dirs() -> None:
    LOGS.mkdir(exist_ok=True)
    PIDS.mkdir(exist_ok=True)


def pid_path(name: str) -> Path:
    return PIDS / f"{name}.pid"


def is_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except Exception:
        return False


def pid_matches_script(pid: int, script: str) -> bool:
    """
    Protect against stale/reused pid files by checking process command line.
    """
    try:
        out = subprocess.check_output(
            ["ps", "-p", str(pid), "-o", "command="],
            text=True,
        ).strip()
    except Exception:
        return False
    return str(ROOT / script) in out


def read_pid(name: str) -> int | None:
    p = pid_path(name)
    if not p.exists():
        return None
    try:
        return int(p.read_text().strip())
    except Exception:
        return None


def write_pid(name: str, pid: int) -> None:
    pid_path(name).write_text(str(pid))


def start_one(name: str, script: str) -> None:
    existing = read_pid(name)
    if existing and is_running(existing) and pid_matches_script(existing, script):
        print(f"[start_all] {name}: already running (pid={existing})")
        return
    # cleanup stale pid file
    if existing and (not is_running(existing) or not pid_matches_script(existing, script)):
        try:
            pid_path(name).unlink(missing_ok=True)
        except Exception:
            pass

    log_file = (LOGS / f"{name}.log").open("a", buffering=1)  # line-buffered
    cmd = [sys.executable, "-u", str(ROOT / script)]

    # Start in its own process group so stop_all can kill the whole group
    p = subprocess.Popen(
        cmd,
        cwd=str(ROOT),
        stdout=log_file,
        stderr=subprocess.STDOUT,
        start_new_session=True,  # creates a new process group
        env=os.environ.copy(),
    )

    write_pid(name, p.pid)
    print(f"[start_all] {name}: started pid={p.pid} -> logs/{name}.log")


def main() -> None:
    ensure_dirs()
    print(f"[start_all] python={sys.executable}")
    for name, script in configured_procs():
        start_one(name, script)
        time.sleep(0.5)  # small stagger


if __name__ == "__main__":
    main()
