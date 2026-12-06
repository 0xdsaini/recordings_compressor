from __future__ import annotations

import shutil
from datetime import datetime, timedelta, timezone
from pathlib import Path

from compressor.paths import JOBS_DIR, LOGS_DIR, job_dir


def utc_now() -> datetime:
    return datetime.now(timezone.utc)


def parse_iso(s: str) -> datetime:
    if s.endswith("Z"):
        s = s[:-1] + "+00:00"
    return datetime.fromisoformat(s)


def remove_job_folder(job_id: str) -> None:
    p = job_dir(job_id)
    if p.exists():
        shutil.rmtree(p, ignore_errors=True)


def expire_jobs(retention_days: int) -> list[str]:
    """Delete job folders older than retention_days. Returns removed job ids."""
    cutoff = utc_now() - timedelta(days=retention_days)
    removed: list[str] = []
    if not JOBS_DIR.exists():
        return removed
    for child in JOBS_DIR.iterdir():
        if not child.is_dir():
            continue
        meta_path = child / "meta.json"
        if not meta_path.exists():
            removed.append(child.name)
            shutil.rmtree(child, ignore_errors=True)
            continue
        try:
            import json

            meta = json.loads(meta_path.read_text(encoding="utf-8"))
            created = parse_iso(meta.get("created_at", ""))
        except (ValueError, json.JSONDecodeError, OSError):
            removed.append(child.name)
            shutil.rmtree(child, ignore_errors=True)
            continue
        if created.replace(tzinfo=timezone.utc) < cutoff:
            removed.append(child.name)
            shutil.rmtree(child, ignore_errors=True)
    return removed


def expire_global_logs(retention_days: int) -> int:
    if not LOGS_DIR.exists():
        return 0
    cutoff = utc_now() - timedelta(days=retention_days)
    count = 0
    for f in LOGS_DIR.rglob("*"):
        if not f.is_file():
            continue
        mtime = datetime.fromtimestamp(f.stat().st_mtime, tz=timezone.utc)
        if mtime < cutoff:
            f.unlink(missing_ok=True)
            count += 1
    return count


def wipe_all_jobs() -> None:
    if JOBS_DIR.exists():
        shutil.rmtree(JOBS_DIR, ignore_errors=True)
    JOBS_DIR.mkdir(parents=True, exist_ok=True)


def wipe_job_logs_and_global_logs() -> None:
    if LOGS_DIR.exists():
        shutil.rmtree(LOGS_DIR, ignore_errors=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)
    if JOBS_DIR.exists():
        for child in JOBS_DIR.iterdir():
            logs = child / "logs"
            if logs.exists():
                shutil.rmtree(logs, ignore_errors=True)