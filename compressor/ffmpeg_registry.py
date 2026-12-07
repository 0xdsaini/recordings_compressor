"""Persistent registry of compressor-owned ffmpeg PIDs for crash/orphan recovery."""

from __future__ import annotations

import json
import logging
import os
import signal
import subprocess
import threading
import time
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from compressor.job_meta import list_jobs_on_disk
from compressor.paths import FFMPEG_REGISTRY_PATH, JOBS_DIR, job_dir

log = logging.getLogger("compressor.ffmpeg_registry")

_file_lock = threading.Lock()


@dataclass
class FfmpegRegistryEntry:
    pid: int
    job_id: str
    parked: bool = False

    def matches_process(self) -> bool:
        cmd = _read_proc_cmdline(self.pid)
        if cmd is None:
            return False
        needle = f"{job_dir(self.job_id)}/"
        return needle in cmd or ("ffmpeg" in cmd and self.job_id in cmd)


def _read_proc_cmdline(pid: int) -> str | None:
    p = Path(f"/proc/{pid}/cmdline")
    if not p.exists():
        return None
    try:
        raw = p.read_bytes().replace(b"\x00", b" ").decode("utf-8", errors="replace").strip()
        return raw or None
    except OSError:
        return None


def _pid_alive(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except ProcessLookupError:
        return False
    except OSError:
        return False


def _load_raw() -> list[dict[str, Any]]:
    if not FFMPEG_REGISTRY_PATH.exists():
        return []
    try:
        data = json.loads(FFMPEG_REGISTRY_PATH.read_text(encoding="utf-8"))
    except (json.JSONDecodeError, OSError):
        log.warning("Corrupt ffmpeg registry; treating as empty")
        return []
    entries = data.get("entries", [])
    if not isinstance(entries, list):
        return []
    return entries


def _save_raw(entries: list[dict[str, Any]]) -> None:
    FFMPEG_REGISTRY_PATH.parent.mkdir(parents=True, exist_ok=True)
    FFMPEG_REGISTRY_PATH.write_text(
        json.dumps({"entries": entries}, indent=2),
        encoding="utf-8",
    )


def list_entries() -> list[FfmpegRegistryEntry]:
    out: list[FfmpegRegistryEntry] = []
    for item in _load_raw():
        try:
            pid = int(item["pid"])
            job_id = str(item["job_id"])
            parked = bool(item.get("parked", False))
            out.append(FfmpegRegistryEntry(pid=pid, job_id=job_id, parked=parked))
        except (KeyError, TypeError, ValueError):
            continue
    return out


def register_pid(pid: int, job_id: str, *, parked: bool = False) -> None:
    if pid <= 0:
        return
    with _file_lock:
        entries = _load_raw()
        kept = [e for e in entries if int(e.get("pid", -1)) != pid]
        kept.append({"pid": pid, "job_id": job_id, "parked": parked})
        _save_raw(kept)


def set_parked(pid: int, parked: bool) -> None:
    if pid <= 0:
        return
    with _file_lock:
        entries = _load_raw()
        changed = False
        for e in entries:
            if int(e.get("pid", -1)) == pid:
                e["parked"] = parked
                changed = True
                break
        if changed:
            _save_raw(entries)


def unregister_pid(pid: int) -> None:
    if pid <= 0:
        return
    with _file_lock:
        entries = _load_raw()
        kept = [e for e in entries if int(e.get("pid", -1)) != pid]
        if len(kept) != len(entries):
            _save_raw(kept)


def registered_pids() -> set[int]:
    return {e.pid for e in list_entries()}


def kill_process_group(pid: int) -> None:
    """Terminate a compressor ffmpeg PID (including SIGSTOP'd)."""
    if pid <= 0:
        return
    try:
        pgid = os.getpgid(pid)
        try:
            os.killpg(pgid, signal.SIGCONT)
        except (ProcessLookupError, OSError):
            pass
        try:
            os.killpg(pgid, signal.SIGTERM)
        except (ProcessLookupError, OSError):
            try:
                os.kill(pid, signal.SIGTERM)
            except (ProcessLookupError, OSError):
                return
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if not _pid_alive(pid):
                return
            time.sleep(0.1)
        try:
            os.killpg(pgid, signal.SIGKILL)
        except (ProcessLookupError, OSError):
            try:
                os.kill(pid, signal.SIGKILL)
            except (ProcessLookupError, OSError):
                pass
    except ProcessLookupError:
        return


def reap_pid(pid: int, job_id: str | None = None) -> bool:
    """Kill if still our process; remove from registry. Returns True if entry removed."""
    entry = next((e for e in list_entries() if e.pid == pid), None)
    if entry is None and job_id is None:
        return False
    jid = job_id or (entry.job_id if entry else "")
    check = entry or FfmpegRegistryEntry(pid=pid, job_id=jid)
    if _pid_alive(pid):
        if check.matches_process():
            kill_process_group(pid)
        elif jid:
            cmd = _read_proc_cmdline(pid)
            if cmd and "ffmpeg" in cmd and f"{job_dir(jid)}/" in cmd:
                kill_process_group(pid)
            else:
                log.warning(
                    "Skipping kill for pid %s (job %s): cmdline does not match compressor job",
                    pid,
                    jid,
                )
                unregister_pid(pid)
                return True
        else:
            unregister_pid(pid)
            return True
        if _pid_alive(pid):
            log.warning("ffmpeg pid %s still alive after kill", pid)
            return False
    unregister_pid(pid)
    return True


def reap_all_registered() -> int:
    """Kill leftover registered ffmpeg processes; drop dead entries. Returns kill attempts."""
    killed = 0
    for entry in list(list_entries()):
        if not _pid_alive(entry.pid):
            unregister_pid(entry.pid)
            continue
        if entry.matches_process():
            kill_process_group(entry.pid)
            killed += 1
            if _pid_alive(entry.pid):
                log.warning("ffmpeg pid %s still alive after reap", entry.pid)
                continue
        else:
            log.warning(
                "Dropping registry pid %s (job %s): process cmdline mismatch",
                entry.pid,
                entry.job_id,
            )
        unregister_pid(entry.pid)
    return killed


def reconcile_stranded_job_statuses() -> int:
    """Reset in-flight job statuses after supervisor restart."""
    n = 0
    for meta in list_jobs_on_disk():
        if meta.status in ("waiting_external_ffmpeg", "encoding"):
            meta.status = "queued"
            meta.waiting_external_ffmpeg = False
            meta.save()
            n += 1
    return n


def startup_reap_and_reconcile() -> str:
    reaped = reap_all_registered()
    reset = reconcile_stranded_job_statuses()
    extra = _reap_orphan_job_ffmpegs()
    return (
        f"ffmpeg registry: reaped {reaped} registered, "
        f"{extra} orphan job cmdline match(es), reset {reset} stranded job(s)"
    )


def _reap_orphan_job_ffmpegs() -> int:
    """Kill ffmpeg processes under data/jobs/ not in registry (legacy orphans)."""
    known = registered_pids()
    n = 0
    try:
        out = subprocess.run(
            ["pgrep", "-x", "ffmpeg"],
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError:
        return 0
    if out.returncode != 0 or not out.stdout.strip():
        return 0
    jobs_root = str(JOBS_DIR.resolve())
    for line in out.stdout.strip().split("\n"):
        if not line.strip().isdigit():
            continue
        pid = int(line)
        if pid in known:
            continue
        cmd = _read_proc_cmdline(pid)
        if cmd and jobs_root in cmd:
            kill_process_group(pid)
            n += 1
    return n