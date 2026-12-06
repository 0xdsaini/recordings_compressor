from __future__ import annotations

import logging
import shutil
import threading
import time
from pathlib import Path
from typing import Any, Callable

from compressor.cleanup import expire_global_logs, expire_jobs, remove_job_folder, wipe_all_jobs
from compressor.config import AppConfig
from compressor.encoder import FfmpegProcess, probe_duration
from compressor.external_ffmpeg import wait_for_no_external_ffmpeg
from compressor.job_meta import JobMeta, job_to_api_dict, list_jobs_on_disk
from compressor.paths import JOBS_DIR, LOGS_DIR, ensure_data_dirs

log = logging.getLogger("compressor.jobs")


class JobManager:
    def __init__(self, get_config: Callable[[], AppConfig]) -> None:
        self._get_config = get_config
        self._lock = threading.RLock()
        self._queue: list[str] = []
        self._current_job_id: str | None = None
        self._ffmpeg = FfmpegProcess()
        self._cancel_flags: dict[str, threading.Event] = {}
        self._listeners: dict[str, list[threading.Event]] = {}
        self._broadcast_cv = threading.Condition()
        self._worker: threading.Thread | None = None
        self._running = False
        self._stats_processed = 0
        self._stats_failed = 0
        self._last_startup_cleanup = ""
        ensure_data_dirs()

    def get_config(self) -> AppConfig:
        return self._get_config()

    def _reconcile_queued_jobs(self) -> None:
        """Re-add jobs marked queued on disk if server restarted mid-queue."""
        with self._lock:
            known = set(self._queue)
            if self._current_job_id:
                known.add(self._current_job_id)
            for meta in list_jobs_on_disk():
                if meta.status == "queued" and meta.id not in known:
                    self._queue.append(meta.id)
                    known.add(meta.id)

    def start(self) -> None:
        if self._worker and self._worker.is_alive():
            return
        self._running = True
        cfg = self._get_config()
        removed = expire_jobs(cfg.job_retention_days)
        log_removed = expire_global_logs(cfg.log_retention_days)
        self._last_startup_cleanup = (
            f"Startup cleanup: {len(removed)} job(s), {log_removed} global log file(s)"
        )
        log.info(self._last_startup_cleanup)
        self._reconcile_queued_jobs()
        self._worker = threading.Thread(target=self._worker_loop, daemon=True, name="encode-worker")
        self._worker.start()
        threading.Thread(target=self._periodic_cleanup_loop, daemon=True, name="cleanup").start()

    def stop_worker(self) -> None:
        self._running = False
        self._ffmpeg.kill()
        with self._lock:
            for ev in self._cancel_flags.values():
                ev.set()

    def startup_message(self) -> str:
        return self._last_startup_cleanup

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "processed": self._stats_processed,
                "failed": self._stats_failed,
                "queue": list(self._queue),
                "current_job_id": self._current_job_id,
            }

    def disk_usage(self) -> tuple[float, float]:
        du = shutil.disk_usage(JOBS_DIR.parent)
        return du.free / (1024**3), du.total / (1024**3)

    def subscribe(self, job_id: str) -> threading.Event:
        ev = threading.Event()
        with self._lock:
            self._listeners.setdefault(job_id, []).append(ev)
        return ev

    def _notify_job(self, job_id: str) -> None:
        with self._broadcast_cv:
            self._broadcast_cv.notify_all()
        for ev in self._listeners.get(job_id, []):
            ev.set()

    def create_job(self, original_name: str, total_bytes: int) -> JobMeta:
        cfg = self._get_config()
        max_b = int(cfg.max_file_gb * (1024**3))
        if total_bytes > max_b:
            raise ValueError(f"File exceeds {cfg.max_file_gb} GB limit")
        free_gb, _ = self.disk_usage()
        if free_gb < cfg.min_free_disk_gb:
            raise ValueError(
                f"Insufficient disk space: {free_gb:.1f} GB free "
                f"(need {cfg.min_free_disk_gb} GB)"
            )
        if cfg.paused:
            raise ValueError("Server is paused — new uploads disabled")
        meta = JobMeta.create(original_name, total_bytes, cfg.job_retention_days)
        meta.save()
        self._cancel_flags[meta.id] = threading.Event()
        return meta

    def append_upload(self, job_id: str, offset: int, data: bytes) -> JobMeta:
        meta = JobMeta.load(job_id)
        if not meta:
            raise KeyError("Job not found")
        if meta.status not in ("uploading",):
            raise ValueError("Job is not accepting upload")
        inp = meta.input_path()
        inp.parent.mkdir(parents=True, exist_ok=True)
        if offset == 0:
            with inp.open("wb") as f:
                f.write(data)
        else:
            if inp.stat().st_size != offset:
                raise ValueError(f"Upload offset mismatch: expected {inp.stat().st_size}, got {offset}")
            with inp.open("ab") as f:
                f.write(data)
        meta.upload_bytes = inp.stat().st_size
        meta.save()
        self._notify_job(job_id)
        return meta

    def finalize_upload(self, job_id: str) -> JobMeta:
        meta = JobMeta.load(job_id)
        if not meta:
            raise KeyError("Job not found")
        inp = meta.input_path()
        if not inp.exists():
            raise ValueError("No input file")
        size = inp.stat().st_size
        if meta.total_bytes > 0 and size != meta.total_bytes:
            raise ValueError(f"Upload incomplete: {size} / {meta.total_bytes} bytes")
        meta.upload_bytes = size
        meta.status = "queued"
        meta.save()
        with self._lock:
            if job_id not in self._queue:
                self._queue.append(job_id)
        self._notify_job(job_id)
        return meta

    def cancel_job(self, job_id: str) -> None:
        meta = JobMeta.load(job_id)
        if not meta:
            raise KeyError("Job not found")
        flag = self._cancel_flags.setdefault(job_id, threading.Event())
        flag.set()
        with self._lock:
            if job_id in self._queue:
                self._queue.remove(job_id)
            if self._current_job_id == job_id:
                self._ffmpeg.kill()
        if meta.status == "uploading":
            remove_job_folder(job_id)
            return
        if meta.status in ("queued", "waiting_external_ffmpeg", "encoding"):
            meta.status = "cancelled"
            meta.error = "Cancelled by user"
            meta.failed_at_percent = meta.encode_percent
            meta.save()
            meta.output_path().unlink(missing_ok=True)
        self._notify_job(job_id)

    def delete_job(self, job_id: str) -> None:
        flag = self._cancel_flags.setdefault(job_id, threading.Event())
        flag.set()
        with self._lock:
            if job_id in self._queue:
                self._queue.remove(job_id)
            if self._current_job_id == job_id:
                self._ffmpeg.kill()
        remove_job_folder(job_id)
        self._notify_job(job_id)

    def quit_delete_all_jobs(self) -> None:
        self._ffmpeg.kill()
        with self._lock:
            self._queue.clear()
            for ev in self._cancel_flags.values():
                ev.set()
        wipe_all_jobs()
        self._cancel_flags.clear()

    def nuclear_wipe(self) -> None:
        self.quit_delete_all_jobs()
        if LOGS_DIR.exists():
            shutil.rmtree(LOGS_DIR, ignore_errors=True)
        LOGS_DIR.mkdir(parents=True, exist_ok=True)

    def list_jobs(self) -> list[dict[str, Any]]:
        with self._lock:
            queue = list(self._queue)
            current = self._current_job_id
        jobs = [job_to_api_dict(j) for j in list_jobs_on_disk()]
        for d in jobs:
            jid = d["id"]
            if jid == current:
                d["queue_position"] = 0
            elif jid in queue:
                d["queue_position"] = queue.index(jid) + 1
            else:
                d["queue_position"] = None
        return jobs

    def get_job_dict(self, job_id: str) -> dict[str, Any] | None:
        m = JobMeta.load(job_id)
        if not m:
            return None
        d = job_to_api_dict(m)
        with self._lock:
            queue = list(self._queue)
            current = self._current_job_id
        if job_id == current:
            d["queue_position"] = 0
        elif job_id in queue:
            d["queue_position"] = queue.index(job_id) + 1
        else:
            d["queue_position"] = None
        return d

    def _periodic_cleanup_loop(self) -> None:
        while self._running:
            time.sleep(3600)
            cfg = self._get_config()
            expire_jobs(cfg.job_retention_days)
            expire_global_logs(cfg.log_retention_days)

    def _worker_loop(self) -> None:
        while self._running:
            job_id: str | None = None
            with self._lock:
                if self._queue:
                    job_id = self._queue.pop(0)
            if not job_id:
                time.sleep(0.5)
                continue
            try:
                self._process_job(job_id)
            except Exception:
                log.exception("Encoder worker failed for job %s", job_id)
                with self._lock:
                    self._current_job_id = None

    def _should_abort(self, job_id: str) -> bool:
        ev = self._cancel_flags.get(job_id)
        return bool(ev and ev.is_set()) or not self._running

    def _process_job(self, job_id: str) -> None:
        meta = JobMeta.load(job_id)
        if not meta or meta.status != "queued":
            return
        cfg = self._get_config()
        with self._lock:
            self._current_job_id = job_id
        meta.waiting_external_ffmpeg = True
        meta.status = "waiting_external_ffmpeg"
        meta.save()
        self._notify_job(job_id)

        ok = wait_for_no_external_ffmpeg(
            cfg.external_ffmpeg_poll_seconds,
            our_pid=self._ffmpeg.pid,
            should_abort=lambda: self._should_abort(job_id),
        )
        if not ok or self._should_abort(job_id):
            m = JobMeta.load(job_id)
            if m and m.status != "cancelled":
                m.status = "cancelled"
                m.error = "Cancelled"
                m.failed_at_percent = m.encode_percent
                m.waiting_external_ffmpeg = False
                m.save()
                m.output_path().unlink(missing_ok=True)
            self._current_job_id = None
            self._notify_job(job_id)
            return

        duration = probe_duration(meta.input_path())
        attempts = cfg.max_encode_attempts
        last_reason = ""
        last_pct = 0.0

        for attempt in range(1, attempts + 1):
            if self._should_abort(job_id):
                break
            meta = JobMeta.load(job_id)
            if not meta:
                break
            meta.waiting_external_ffmpeg = False
            meta.status = "encoding"
            meta.attempt = attempt
            meta.error = None
            meta.save()
            self._notify_job(job_id)

            log_path = meta.path() / "logs" / f"encode_attempt_{attempt}.log"
            last_progress_save = 0.0

            def on_progress(pct: float, line: str) -> None:
                nonlocal last_progress_save
                now = time.monotonic()
                if pct < 100 and now - last_progress_save < 0.75:
                    return
                last_progress_save = now
                m2 = JobMeta.load(job_id)
                if not m2:
                    return
                m2.encode_percent = pct
                import re

                sm = re.search(r"speed=\s*([\d.]+)x", line)
                if sm:
                    try:
                        m2.speed_x = float(sm.group(1))
                    except ValueError:
                        pass
                m2.save()
                self._notify_job(job_id)

            success, reason, pct = self._ffmpeg.run_encode(
                meta.input_path(),
                meta.output_path(),
                log_path,
                on_progress,
                duration,
                lambda: self._should_abort(job_id),
            )
            last_reason = reason
            last_pct = pct
            if success:
                meta = JobMeta.load(job_id)
                if meta:
                    meta.status = "ready"
                    meta.encode_percent = 100.0
                    meta.error = None
                    meta.save()
                    with self._lock:
                        self._stats_processed += 1
                self._current_job_id = None
                self._notify_job(job_id)
                return

        meta = JobMeta.load(job_id)
        if meta:
            if self._should_abort(job_id) or meta.status == "cancelled":
                meta.status = "cancelled"
                meta.error = meta.error or "Cancelled"
            else:
                meta.status = "failed"
                meta.error = last_reason
                meta.failed_at_percent = last_pct
                with self._lock:
                    self._stats_failed += 1
            meta.waiting_external_ffmpeg = False
            meta.encode_percent = last_pct
            meta.output_path().unlink(missing_ok=True)
            meta.save()
        self._current_job_id = None
        self._notify_job(job_id)

    def wait_event(self, timeout: float = 1.0) -> None:
        with self._broadcast_cv:
            self._broadcast_cv.wait(timeout=timeout)