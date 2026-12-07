from __future__ import annotations

import subprocess
import time
from typing import Callable


def other_ffmpeg_pids(
    our_pid: int | None = None,
    ignore_pids: set[int] | None = None,
) -> list[int]:
    ignore = ignore_pids or set()
    if our_pid is not None:
        ignore = ignore | {our_pid}
    try:
        out = subprocess.run(
            ["pgrep", "-x", "ffmpeg"],
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError:
        return []
    if out.returncode != 0 or not out.stdout.strip():
        return []
    pids = [int(x) for x in out.stdout.strip().split("\n") if x.strip().isdigit()]
    return [p for p in pids if p not in ignore]


def wait_for_no_external_ffmpeg(
    poll_seconds: int,
    our_pid: int | None = None,
    ignore_pids: set[int] | None = None,
    should_abort: Callable[[], bool] | None = None,
) -> bool:
    """Returns False if should_abort() became True while waiting."""
    while True:
        if should_abort and should_abort():
            return False
        if not other_ffmpeg_pids(our_pid, ignore_pids):
            return True
        time.sleep(poll_seconds)