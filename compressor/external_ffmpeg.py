from __future__ import annotations

import subprocess
import time
from typing import Callable


def other_ffmpeg_pids(our_pid: int | None = None) -> list[int]:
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
    if our_pid is not None:
        pids = [p for p in pids if p != our_pid]
    return pids


def wait_for_no_external_ffmpeg(
    poll_seconds: int,
    our_pid: int | None = None,
    should_abort: Callable[[], bool] | None = None,
) -> bool:
    """Returns False if should_abort() became True while waiting."""
    while True:
        if should_abort and should_abort():
            return False
        if not other_ffmpeg_pids(our_pid):
            return True
        time.sleep(poll_seconds)