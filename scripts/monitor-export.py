"""Run an export unchanged while reporting memory pressure to the Actions log."""

import datetime
import os
from pathlib import Path
import signal
import subprocess
import sys

import psutil


def report(pid):
    stamp = datetime.datetime.now(datetime.timezone.utc).isoformat(timespec="seconds")
    memory = psutil.virtual_memory()
    try:
        swap_used = f"{psutil.swap_memory().used / (1024 * 1024):.1f}"
    except (OSError, RuntimeError):
        swap_used = "unavailable"
    rss = 0
    count = 0
    try:
        parent = psutil.Process(pid)
        for process in [parent, *parent.children(recursive=True)]:
            try:
                rss += process.memory_info().rss
                count += 1
            except (psutil.NoSuchProcess, psutil.AccessDenied):
                pass
    except (psutil.NoSuchProcess, psutil.AccessDenied):
        pass
    mib = 1024 * 1024
    print(
        f"[MEMORY] {stamp} pid={pid} processes={count} "
        f"tree_rss_mib={rss / mib:.1f} available_mib={memory.available / mib:.1f} "
        f"total_mib={memory.total / mib:.1f} swap_used_mib={swap_used}",
        flush=True,
    )
    # Resolve the current cgroup rather than assuming the process uses its root.
    try:
        entries = Path("/proc/self/cgroup").read_text().splitlines()
        relative = next(line[3:] for line in entries if line.startswith("0::"))
        root = Path("/sys/fs/cgroup") / relative.lstrip("/")
        for name in ("memory.current", "memory.max", "memory.events"):
            value = (root / name).read_text().strip().replace("\n", "; ")
            print(f"[MEMORY] cgroup {name}: {value}", flush=True)
    except (OSError, StopIteration):
        pass  # Windows/local smoke tests and hosts without cgroup v2.
    try:
        for line in Path("/proc/vmstat").read_text().splitlines():
            if line.startswith("oom_kill "):
                print(f"[MEMORY] host {line}", flush=True)
    except OSError:
        pass


def main():
    if len(sys.argv) < 2:
        raise SystemExit("Usage: monitor-export.py COMMAND [ARG ...]")
    env = dict(os.environ, PYTHONUNBUFFERED="1")
    child = subprocess.Popen(sys.argv[1:], env=env)

    def forward_signal(signum, _frame):
        print(f"[MEMORY] Monitor received signal {signum}; forwarding to export", flush=True)
        if child.poll() is None:
            child.send_signal(signum)

    for signum in (signal.SIGTERM, signal.SIGINT):
        signal.signal(signum, forward_signal)
    while True:
        try:
            report(child.pid)
        except Exception as error:
            # Diagnostics must not turn a successful export into a failure.
            print(f"[MEMORY] Sampling failed: {error}", flush=True)
        try:
            result = child.wait(timeout=5)
            break
        except subprocess.TimeoutExpired:
            continue
    try:
        report(child.pid)
    except Exception as error:
        print(f"[MEMORY] Final sampling failed: {error}", flush=True)
    print(f"[MEMORY] Export exit code: {result}", flush=True)
    return result if result >= 0 else 128 - result


if __name__ == "__main__":
    sys.exit(main())
