from __future__ import annotations

import logging
import re
import shutil
import threading
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any, Callable

from compressor.cleanup import expire_global_logs, expire_jobs, remove_job_folder, wipe_all_jobs
from compressor.config import AppConfig
from compressor.encoder import EncodeOutcome, FfmpegProcess, probe_duration
from compressor.external_ffmpeg import wait_for_no_external_ffmpeg
from compressor.ffmpeg_registry import (
    registered_pids,
    reap_all_registered,
    startup_reap_ffmpeg,
)
from compressor.job_meta import JobMeta, job_to_api_dict, list_jobs_on_disk
from compressor.paths import JOBS_DIR, LOGS_DIR, ensure_data_dirs

log = logging.getLogger("compressor.jobs")

MAX_PARKED_ENCODES = 2


@dataclass
class ParkedEncode:
    job_id: str
    ffmpeg: FfmpegProcess
    attempt: int
    duration: float | None
    log_path: Path


class JobManager:
    def __init__(self, get_config: Callable[[], AppConfig]) -> None:
        self._get_config = get_config
        self._lock = threading.RLock()
        self._queue: list[str] = []
        self._current_job_id: str | None = None
        self._ffmpeg = FfmpegProcess()
        self._cancel_flags: dict[str, threading.Event] = {}
        self._broadcast_cv = threading.Condition()
        self._worker: threading.Thread | None = None
        self._running = False
        self._stats_processed = 0
        self._stats_failed = 0
        self._pipeline_frozen = False
        self._park_requested = False
        self._parked: dict[str, ParkedEncode] = {}
        self._parked_order: list[str] = []
        self._pending_run_first: str | None = None
        self._pending_resume_job_id: str | None = None
        self._worker_wake = threading.Event()
        ensure_data_dirs()

    def get_config(self) -> AppConfig:
        return self._get_config()

    def pipeline_state(self) -> dict[str, Any]:
        with self._lock:
            parked_ids = list(self._parked_order)
            return {
                "pipeline_frozen": self._pipeline_frozen,
                "parked_job_ids": parked_ids,
                "max_parked_slots": MAX_PARKED_ENCODES,
                "parked_slots_full": len(self._parked) >= MAX_PARKED_ENCODES,
            }

    def _kill_all_parked(self) -> None:
        for pe in list(self._parked.values()):
            pe.ffmpeg.kill()

    def _remove_parked(self, job_id: str) -> None:
        self._parked.pop(job_id, None)
        if job_id in self._parked_order:
            self._parked_order.remove(job_id)

    def _clear_all_parked(self) -> None:
        self._parked.clear()
        self._parked_order.clear()

    def _first_parked_job_id(self) -> str | None:
        for jid in self._parked_order:
            if jid in self._parked:
                return jid
        return None

    def _schedule_auto_continue(self) -> None:
        with self._lock:
            next_parked = self._first_parked_job_id()
            if next_parked:
                self._pending_resume_job_id = next_parked
                self._pipeline_frozen = False
                self._park_requested = False
            elif self._queue or not self._parked:
                self._pipeline_frozen = False
                self._park_requested = False
        self._worker_wake.set()

    def _enrich_job_dict(
        self,
        d: dict[str, Any],
        *,
        current: str | None,
        queue: list[str],
        parked_ids: set[str],
        frozen: bool,
    ) -> None:
        jid = d["id"]
        if jid == current:
            d["queue_position"] = 0
        elif jid in queue:
            d["queue_position"] = queue.index(jid) + 1
        else:
            d["queue_position"] = None
        n_parked = len(parked_ids)
        can_act = frozen and not current
        d["can_resume"] = can_act and jid in parked_ids
        d["can_run_first"] = can_act and d["status"] == "queued" and n_parked < MAX_PARKED_ENCODES
        d["pause_slot_lost"] = d["status"] == "paused" and jid not in parked_ids
        if d["status"] in ("encoding", "paused") and not d.get("input_duration_sec"):
            meta = JobMeta.load(jid)
            if meta:
                dur = probe_duration(meta.input_path())
                if dur and dur > 0:
                    meta.input_duration_sec = dur
                    meta.save()
                    d["input_duration_sec"] = dur

    def _reconcile_queued_jobs(self) -> None:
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
        reaped = startup_reap_ffmpeg()
        log.debug("Startup ffmpeg reap: %s process(es)", reaped)
        wipe_all_jobs()
        with self._lock:
            self._queue.clear()
            self._clear_all_parked()
            self._current_job_id = None
            self._pipeline_frozen = False
            self._pending_run_first = None
            self._pending_resume_job_id = None
        self._cancel_flags.clear()
        log.info(
            "Startup: wiped all jobs (fresh session); expired %s before wipe, %s log file(s)",
            len(removed),
            log_removed,
        )
        self._worker = threading.Thread(target=self._worker_loop, daemon=True, name="encode-worker")
        self._worker.start()
        threading.Thread(target=self._periodic_cleanup_loop, daemon=True, name="cleanup").start()

    def stop_worker(self) -> None:
        self._running = False
        self._ffmpeg.kill()
        self._kill_all_parked()
        reap_all_registered()
        self._worker_wake.set()
        with self._lock:
            for ev in self._cancel_flags.values():
                ev.set()

    def get_stats(self) -> dict[str, Any]:
        with self._lock:
            return {
                "processed": self._stats_processed,
                "failed": self._stats_failed,
                "queue": list(self._queue),
                "current_job_id": self._current_job_id,
                "pipeline_frozen": self._pipeline_frozen,
                "parked_job_ids": list(self._parked_order),
            }

    def disk_usage(self) -> tuple[float, float]:
        du = shutil.disk_usage(JOBS_DIR.parent)
        return du.free / (1024**3), du.total / (1024**3)

    def _notify_job(self, job_id: str) -> None:
        with self._broadcast_cv:
            self._broadcast_cv.notify_all()
        self._worker_wake.set()

    def _ignore_ffmpeg_pids(self) -> set[int]:
        pids: set[int] = set(registered_pids())
        for pe in self._parked.values():
            if pe.ffmpeg.pid:
                pids.add(pe.ffmpeg.pid)
        if self._ffmpeg.pid:
            pids.add(self._ffmpeg.pid)
        return pids

    def pause_pipeline(self) -> None:
        with self._lock:
            cur = self._current_job_id
            if self._pipeline_frozen:
                if cur:
                    meta = JobMeta.load(cur)
                    if meta and meta.status == "encoding":
                        if (
                            cur not in self._parked
                            and len(self._parked) >= MAX_PARKED_ENCODES
                        ):
                            raise ValueError(
                                "Two files are already paused in memory. "
                                "Resume or cancel one before pausing another."
                            )
                        self._park_requested = True
                        self._notify_job(cur)
                        return
                raise ValueError("Already paused")
            self._pipeline_frozen = True
            if cur:
                meta = JobMeta.load(cur)
                if meta and meta.status == "encoding":
                    if (
                        cur not in self._parked
                        and len(self._parked) >= MAX_PARKED_ENCODES
                    ):
                        raise ValueError(
                            "Two files are already paused in memory. "
                            "Resume or cancel one before pausing another."
                        )
                    self._park_requested = True
                elif meta and meta.status == "waiting_external_ffmpeg":
                    meta.status = "queued"
                    meta.waiting_external_ffmpeg = False
                    meta.save()
                    if cur not in self._queue:
                        self._queue.insert(0, cur)
                    self._current_job_id = None
        self._notify_job(cur or "")

    def run_job_first(self, job_id: str) -> None:
        meta = JobMeta.load(job_id)
        if not meta:
            raise KeyError("Job not found")
        if meta.status not in ("queued", "paused"):
            raise ValueError("Job must be queued or paused")

        with self._lock:
            if not self._pipeline_frozen:
                raise ValueError("Pause all encoding first")

            if job_id in self._parked:
                self._pipeline_frozen = False
                self._park_requested = False
                self._pending_resume_job_id = job_id
            elif meta.status == "paused":
                raise ValueError(
                    "This pause cannot be resumed (session was restarted or slot was lost). "
                    "Cancel the job to continue."
                )
            else:
                if len(self._parked) >= MAX_PARKED_ENCODES:
                    raise ValueError(
                        "Two files are already paused. "
                        "Resume one or cancel a paused encode before starting another."
                    )
                if job_id in self._queue:
                    self._queue.remove(job_id)
                if self._pending_run_first or self._current_job_id:
                    raise ValueError("Another encode is already in progress")
                self._pending_run_first = job_id

        self._worker_wake.set()
        self._notify_job(job_id)

    def create_job(
        self,
        original_name: str,
        total_bytes: int,
        *,
        encoder: str = "x265",
    ) -> JobMeta:
        cfg = self._get_config()
        max_b = int(cfg.max_file_gb * (1024**3))
        if total_bytes > max_b:
            raise ValueError(f"File exceeds {cfg.max_file_gb} GB limit")
        du = shutil.disk_usage(JOBS_DIR.parent)
        min_free_bytes = int(cfg.min_free_disk_gb * (1024**3))
        if du.free < min_free_bytes:
            free_gb = du.free / (1024**3)
            raise ValueError(
                f"Insufficient disk space: {free_gb:.2f} GB free "
                f"(need at least {cfg.min_free_disk_gb:g} GB to upload)"
            )
        if cfg.paused:
            raise ValueError("Server is paused — new uploads disabled")
        meta = JobMeta.create(
            original_name,
            total_bytes,
            cfg.job_retention_days,
            encoder=encoder,
        )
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
        self._worker_wake.set()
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
            if job_id in self._parked:
                self._parked[job_id].ffmpeg.kill()
                self._remove_parked(job_id)
                if not self._parked and not self._current_job_id:
                    self._pipeline_frozen = False
            if self._pending_run_first == job_id:
                self._pending_run_first = None
            if self._pending_resume_job_id == job_id:
                self._pending_resume_job_id = None
        if meta.status == "uploading":
            remove_job_folder(job_id)
            return
        if meta.status in ("queued", "waiting_external_ffmpeg", "encoding", "paused"):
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
            if job_id in self._parked:
                self._parked[job_id].ffmpeg.kill()
                self._remove_parked(job_id)
                if not self._parked and not self._current_job_id:
                    self._pipeline_frozen = False
            if self._pending_run_first == job_id:
                self._pending_run_first = None
            if self._pending_resume_job_id == job_id:
                self._pending_resume_job_id = None
        remove_job_folder(job_id)
        self._notify_job(job_id)

    def quit_delete_all_jobs(self) -> None:
        self._ffmpeg.kill()
        self._kill_all_parked()
        reap_all_registered()
        with self._lock:
            self._queue.clear()
            self._pipeline_frozen = False
            self._clear_all_parked()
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
            parked_ids = set(self._parked.keys())
            frozen = self._pipeline_frozen
        jobs = [job_to_api_dict(j) for j in list_jobs_on_disk()]
        for d in jobs:
            self._enrich_job_dict(
                d,
                current=current,
                queue=queue,
                parked_ids=parked_ids,
                frozen=frozen,
            )
        return jobs

    def get_job_dict(self, job_id: str, *, meta: JobMeta | None = None) -> dict[str, Any] | None:
        m = meta if meta is not None else JobMeta.load(job_id)
        if not m:
            return None
        d = job_to_api_dict(m)
        with self._lock:
            queue = list(self._queue)
            current = self._current_job_id
            parked_ids = set(self._parked.keys())
            frozen = self._pipeline_frozen
        self._enrich_job_dict(
            d,
            current=current,
            queue=queue,
            parked_ids=parked_ids,
            frozen=frozen,
        )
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
            run_first = False
            parked: ParkedEncode | None = None
            with self._lock:
                if self._pending_resume_job_id:
                    rid = self._pending_resume_job_id
                    self._pending_resume_job_id = None
                    parked = self._parked.get(rid)
                elif self._pending_run_first:
                    job_id = self._pending_run_first
                    self._pending_run_first = None
                    run_first = True
                elif not self._pipeline_frozen and self._queue:
                    job_id = self._queue.pop(0)
            if parked:
                try:
                    self._resume_parked_encode(parked)
                except Exception:
                    log.exception("Resume parked encode failed")
                    with self._lock:
                        self._remove_parked(parked.job_id)
                        if not self._parked:
                            self._pipeline_frozen = False
                continue
            if not job_id:
                self._worker_wake.wait(timeout=0.5)
                self._worker_wake.clear()
                continue
            try:
                self._process_job(job_id, after_interlude=run_first)
            except Exception:
                log.exception("Encoder worker failed for job %s", job_id)
                with self._lock:
                    self._current_job_id = None

    def _should_abort(self, job_id: str) -> bool:
        ev = self._cancel_flags.get(job_id)
        return bool(ev and ev.is_set()) or not self._running

    def _should_park_current(self, job_id: str) -> bool:
        with self._lock:
            return self._park_requested and self._current_job_id == job_id

    def _handle_park(
        self,
        job_id: str,
        attempt: int,
        duration: float | None,
        log_path: Path,
        ffmpeg: FfmpegProcess | None = None,
    ) -> None:
        meta = JobMeta.load(job_id)
        if meta:
            meta.status = "paused"
            meta.waiting_external_ffmpeg = False
            meta.save()
        ff = ffmpeg if ffmpeg is not None else self._ffmpeg
        with self._lock:
            if (
                job_id not in self._parked
                and len(self._parked) >= MAX_PARKED_ENCODES
            ):
                log.error("Cannot park job %s: two pause slots already full", job_id)
                ff.kill()
                return
            self._park_requested = False
            self._pipeline_frozen = True
            self._parked[job_id] = ParkedEncode(
                job_id=job_id,
                ffmpeg=ff,
                attempt=attempt,
                duration=duration,
                log_path=log_path,
            )
            if job_id not in self._parked_order:
                self._parked_order.append(job_id)
            if ffmpeg is None:
                self._ffmpeg = FfmpegProcess()
            self._current_job_id = None
        self._notify_job(job_id)

    def _resume_parked_encode(self, parked: ParkedEncode) -> None:
        job_id = parked.job_id
        meta = JobMeta.load(job_id)
        if not meta:
            with self._lock:
                self._remove_parked(job_id)
            return
        with self._lock:
            parked_live = self._parked.pop(job_id, None)
        if parked_live is None:
            parked_live = parked
        else:
            parked = parked_live
        with self._lock:
            self._current_job_id = job_id
        meta.status = "encoding"
        meta.save()
        parked.ffmpeg.resume()

        def on_progress(pct: float, line: str) -> None:
            m2 = JobMeta.load(job_id)
            if not m2:
                return
            m2.encode_percent = pct
            sm = re.search(r"speed=\s*([\d.]+)x", line)
            if sm:
                try:
                    m2.speed_x = float(sm.group(1))
                except ValueError:
                    pass
            m2.save()
            self._notify_job(job_id)

        outcome, reason, pct = parked.ffmpeg.wait_parked(
            meta.input_path(),
            meta.output_path(),
            parked.log_path,
            on_progress,
            parked.duration,
            lambda: self._should_abort(job_id),
            lambda: self._should_park_current(job_id),
        )
        if outcome == EncodeOutcome.PARKED:
            self._handle_park(
                job_id,
                parked.attempt,
                parked.duration,
                parked.log_path,
                ffmpeg=parked.ffmpeg,
            )
            return

        self._finalize_encode_outcome(job_id, outcome, reason, pct)
        with self._lock:
            self._current_job_id = None
        self._schedule_auto_continue()

    def _finalize_encode_outcome(
        self,
        job_id: str,
        outcome: EncodeOutcome,
        reason: str,
        pct: float,
    ) -> None:
        meta = JobMeta.load(job_id)
        if not meta:
            return
        if outcome == EncodeOutcome.SUCCESS:
            meta.status = "ready"
            meta.encode_percent = 100.0
            meta.error = None
            meta.save()
            with self._lock:
                self._stats_processed += 1
        elif outcome == EncodeOutcome.CANCELLED:
            meta.status = "cancelled"
            meta.error = meta.error or "Cancelled"
            meta.encode_percent = pct
            meta.save()
            meta.output_path().unlink(missing_ok=True)
        else:
            meta.status = "failed"
            meta.error = reason
            meta.failed_at_percent = pct
            meta.encode_percent = pct
            meta.save()
            meta.output_path().unlink(missing_ok=True)
            with self._lock:
                self._stats_failed += 1
        self._notify_job(job_id)

    def _process_job(self, job_id: str, *, after_interlude: bool = False) -> None:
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
            ignore_pids=self._ignore_ffmpeg_pids(),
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
            with self._lock:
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
            if duration and duration > 0:
                meta.input_duration_sec = duration
            meta.save()
            self._notify_job(job_id)

            log_path = meta.path() / "logs" / f"encode_attempt_{attempt}.log"

            def on_progress(pct: float, line: str) -> None:
                m2 = JobMeta.load(job_id)
                if not m2:
                    return
                m2.encode_percent = pct
                sm = re.search(r"speed=\s*([\d.]+)x", line)
                if sm:
                    try:
                        m2.speed_x = float(sm.group(1))
                    except ValueError:
                        pass
                m2.save()
                self._notify_job(job_id)

            enc = meta.encoder if meta.encoder in ("x264", "x265") else "x265"
            outcome, reason, pct = self._ffmpeg.run_encode(
                job_id,
                meta.input_path(),
                meta.output_path(),
                log_path,
                on_progress,
                duration,
                lambda: self._should_abort(job_id),
                lambda: self._should_park_current(job_id),
                encoder=enc,
            )
            last_reason = reason
            last_pct = pct

            if outcome == EncodeOutcome.PARKED:
                self._handle_park(job_id, attempt, duration, log_path)
                return

            if outcome == EncodeOutcome.SUCCESS:
                self._finalize_encode_outcome(job_id, outcome, reason, pct)
                with self._lock:
                    self._current_job_id = None
                self._schedule_auto_continue()
                return

            if outcome == EncodeOutcome.CANCELLED:
                break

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
        with self._lock:
            self._current_job_id = None
        self._notify_job(job_id)
        self._schedule_auto_continue()

    def wait_event(self, timeout: float = 1.0) -> None:
        with self._broadcast_cv:
            self._broadcast_cv.wait(timeout=timeout)