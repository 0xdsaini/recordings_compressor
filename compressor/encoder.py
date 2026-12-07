from __future__ import annotations

import enum
import os
import re
import signal
import subprocess
import threading
import time
from pathlib import Path
from typing import Callable

from compressor.ffmpeg_registry import register_pid, reap_pid, set_parked, unregister_pid

TIME_RE = re.compile(r"time=(\d{2}):(\d{2}):(\d{2})\.(\d{2})")


class EncodeOutcome(enum.Enum):
    SUCCESS = "success"
    FAILED = "failed"
    CANCELLED = "cancelled"
    PARKED = "parked"


def probe_duration(path: Path) -> float | None:
    try:
        out = subprocess.run(
            [
                "ffprobe",
                "-v",
                "error",
                "-show_entries",
                "format=duration",
                "-of",
                "default=noprint_wrappers=1:nokey=1",
                str(path),
            ],
            capture_output=True,
            text=True,
            check=False,
        )
    except FileNotFoundError:
        return None
    if out.returncode != 0:
        return None
    try:
        return float(out.stdout.strip())
    except ValueError:
        return None


def parse_time_seconds(line: str) -> float | None:
    m = TIME_RE.search(line)
    if not m:
        return None
    h, mi, s, cs = int(m.group(1)), int(m.group(2)), int(m.group(3)), int(m.group(4))
    return h * 3600 + mi * 60 + s + cs / 100.0


def get_failure_reason(
    src: Path,
    clean_err: str,
    rc: int,
) -> str:
    reason = ""
    sig_info = ""

    if rc > 128:
        sig_num = rc - 128
        try:
            sig_name = signal.Signals(sig_num).name
            sig_info = f"Process terminated by signal {sig_name} (exit code {rc})"
        except ValueError:
            sig_info = f"Process terminated by signal {sig_num} (exit code {rc})"

    if clean_err.strip():
        error_lines = [
            ln
            for ln in clean_err.splitlines()
            if re.search(
                r"error|invalid|corrupt|no such|permission|not found|unsupported|"
                r"could not|failed|moov atom|moov not found|conversion failed|x265 \[error\]",
                ln,
                re.I,
            )
        ]
        reason = " ".join(error_lines[-10:]) if error_lines else " ".join(
            clean_err.splitlines()[-8:]
        )
        reason = re.sub(r"\s+", " ", reason).strip()

    if not src.exists():
        reason = "Source file does not exist (possibly moved or deleted)"
    elif not os.access(src, os.R_OK):
        reason = "Source file is not readable (permission denied)"
    elif src.stat().st_size == 0:
        reason = "Source file is 0 bytes (empty file)"

    if sig_info:
        if reason:
            reason = f"{sig_info} | Last ffmpeg output: {reason}"
        else:
            reason = (
                f"{sig_info} (e.g., interrupted by user, killed by OS/OOM, or externally stopped)"
            )
    elif not reason:
        reason = f"ffmpeg exited with non-zero status {rc} and produced no error output"
    else:
        reason = f"Exit status {rc} | {reason}"

    if shutil_which("ffprobe") and src.exists() and src.stat().st_size > 0:
        try:
            probe = subprocess.run(
                ["ffprobe", "-v", "error", "-show_error", str(src)],
                capture_output=True,
                text=True,
                check=False,
            )
            probe_err = re.sub(r"\s+", " ", (probe.stdout + probe.stderr)).strip()
            if probe_err:
                reason = f"{reason} | ffprobe: {probe_err}"
        except OSError:
            pass

    return reason


def shutil_which(cmd: str) -> bool:
    from shutil import which

    return which(cmd) is not None


def clean_stderr(raw: str) -> str:
    lines = []
    for ln in raw.replace("\r", "\n").split("\n"):
        if re.match(r"^\s*frame=\s*\d+", ln):
            continue
        if not ln.strip():
            continue
        lines.append(ln)
    return "\n".join(lines)


def build_ffmpeg_cmd(input_path: Path, output_path: Path, *, encoder: str = "x265") -> list[str]:
    base = [
        "ffmpeg",
        "-n",
        "-loglevel",
        "info",
        "-i",
        str(input_path),
        "-map",
        "0:v:0",
        "-map",
        "0:a:0?",
        "-c:a",
        "copy",
        "-movflags",
        "+faststart",
        "-pix_fmt",
        "yuv420p",
    ]
    if encoder == "x264":
        base.extend(["-c:v", "libx264"])
    else:
        base.extend(
            [
                "-c:v",
                "libx265",
                "-preset",
                "ultrafast",
                "-crf",
                "22",
                "-tag:v",
                "hvc1",
            ]
        )
    base.append(str(output_path))
    return base


class FfmpegProcess:
    def __init__(self) -> None:
        self._proc: subprocess.Popen[str] | None = None
        self._lock = threading.Lock()
        self.pid: int | None = None
        self._job_id: str | None = None
        self._raw_err: list[str] = []
        self._stderr_thread: threading.Thread | None = None

    def kill(self) -> None:
        with self._lock:
            proc = self._proc
            pid = self.pid
            job_id = self._job_id
        if proc and proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
            except (ProcessLookupError, OSError):
                proc.terminate()
            try:
                proc.wait(timeout=10)
            except subprocess.TimeoutExpired:
                try:
                    os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
                except (ProcessLookupError, OSError):
                    proc.kill()
        with self._lock:
            self._proc = None
            self.pid = None
            self._job_id = None
        if pid:
            reap_pid(pid, job_id)

    def mark_parked(self) -> None:
        with self._lock:
            pid = self.pid
        if pid:
            set_parked(pid, True)

    def pause(self) -> None:
        with self._lock:
            proc = self._proc
        if proc and proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGSTOP)
            except (ProcessLookupError, OSError):
                pass
            self.mark_parked()

    def resume(self) -> None:
        with self._lock:
            proc = self._proc
            pid = self.pid
        if proc and proc.poll() is None:
            try:
                os.killpg(os.getpgid(proc.pid), signal.SIGCONT)
            except (ProcessLookupError, OSError):
                pass
            if pid:
                set_parked(pid, False)

    def is_alive(self) -> bool:
        with self._lock:
            proc = self._proc
        return proc is not None and proc.poll() is None

    def _read_stderr(self, proc: subprocess.Popen[str]) -> None:
        assert proc.stderr is not None
        try:
            for line in proc.stderr:
                self._raw_err.append(line)
        except (ValueError, OSError):
            pass

    def _start_stderr_thread(self, proc: subprocess.Popen[str]) -> None:
        self._raw_err = []
        self._stderr_thread = threading.Thread(
            target=self._read_stderr,
            args=(proc,),
            daemon=True,
            name="ffmpeg-stderr",
        )
        self._stderr_thread.start()

    def run_encode(
        self,
        job_id: str,
        input_path: Path,
        output_path: Path,
        log_path: Path,
        on_progress: Callable[[float, str], None] | None,
        duration: float | None,
        should_abort: Callable[[], bool],
        should_park: Callable[[], bool] | None = None,
        *,
        fresh_output: bool = True,
        encoder: str = "x265",
    ) -> tuple[EncodeOutcome, str, float]:
        if fresh_output:
            output_path.unlink(missing_ok=True)
        last_percent = 0.0
        last_progress_save = 0.0

        self._proc = subprocess.Popen(
            build_ffmpeg_cmd(input_path, output_path, encoder=encoder),
            stderr=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        with self._lock:
            self.pid = self._proc.pid
            self._job_id = job_id
        register_pid(self._proc.pid, job_id, parked=False)
        self._start_stderr_thread(self._proc)

        while True:
            if should_abort():
                self.kill()
                self._join_stderr()
                self._write_log(log_path)
                output_path.unlink(missing_ok=True)
                return EncodeOutcome.CANCELLED, "Cancelled", last_percent

            if should_park and should_park():
                self.pause()
                self._join_stderr()
                self._write_log(log_path)
                return EncodeOutcome.PARKED, "", last_percent

            if duration and duration > 0 and on_progress:
                raw_text = "".join(self._raw_err)
                for line in raw_text.splitlines()[-5:]:
                    t = parse_time_seconds(line)
                    if t is not None:
                        last_percent = min(99.9, (t / duration) * 100.0)
                        now = time.monotonic()
                        if now - last_progress_save >= 0.75 or last_percent >= 99:
                            last_progress_save = now
                            sm = re.search(r"speed=\s*([\d.]+)x", line)
                            on_progress(last_percent, line.strip())

            assert self._proc is not None
            rc = self._proc.poll()
            if rc is not None:
                break
            time.sleep(0.25)

        self._join_stderr()
        rc = self._proc.wait() if self._proc.poll() is None else self._proc.returncode
        self._write_log(log_path)
        with self._lock:
            finished_pid = self.pid
            finished_job = self._job_id
            self.pid = None
            self._job_id = None
            self._proc = None
        if finished_pid:
            unregister_pid(finished_pid)
            if finished_job and _pid_still_running(finished_pid):
                reap_pid(finished_pid, finished_job)

        raw_text = "".join(self._raw_err)
        if rc == 0 and output_path.is_file() and output_path.stat().st_size > 0:
            if on_progress:
                on_progress(100.0, "done")
            return EncodeOutcome.SUCCESS, "", last_percent

        output_path.unlink(missing_ok=True)
        clean = clean_stderr(raw_text)
        reason = get_failure_reason(input_path, clean, rc or 1)
        return EncodeOutcome.FAILED, reason, last_percent

    def wait_parked(
        self,
        input_path: Path,
        output_path: Path,
        log_path: Path,
        on_progress: Callable[[float, str], None] | None,
        duration: float | None,
        should_abort: Callable[[], bool],
        should_park: Callable[[], bool] | None = None,
    ) -> tuple[EncodeOutcome, str, float]:
        """Wait for an already-running (resumed) ffmpeg to finish."""
        last_percent = 0.0
        last_progress_save = 0.0
        if not self.is_alive():
            return EncodeOutcome.FAILED, "Paused encode process is no longer running", last_percent

        while True:
            if should_abort():
                self.kill()
                self._join_stderr()
                output_path.unlink(missing_ok=True)
                return EncodeOutcome.CANCELLED, "Cancelled", last_percent

            if should_park and should_park():
                self.pause()
                self._join_stderr()
                self._append_log(log_path)
                return EncodeOutcome.PARKED, "", last_percent

            if duration and duration > 0 and on_progress:
                raw_text = "".join(self._raw_err)
                for line in raw_text.splitlines()[-5:]:
                    t = parse_time_seconds(line)
                    if t is not None:
                        last_percent = min(99.9, (t / duration) * 100.0)
                        now = time.monotonic()
                        if now - last_progress_save >= 0.75:
                            last_progress_save = now
                            on_progress(last_percent, line.strip())

            assert self._proc is not None
            if self._proc.poll() is not None:
                break
            time.sleep(0.25)

        self._join_stderr()
        rc = self._proc.wait() if self._proc.poll() is None else self._proc.returncode
        self._append_log(log_path)
        with self._lock:
            finished_pid = self.pid
            finished_job = self._job_id
            self.pid = None
            self._job_id = None
            self._proc = None
        if finished_pid:
            unregister_pid(finished_pid)
            if finished_job and _pid_still_running(finished_pid):
                reap_pid(finished_pid, finished_job)

        raw_text = "".join(self._raw_err)
        if rc == 0 and output_path.is_file() and output_path.stat().st_size > 0:
            if on_progress:
                on_progress(100.0, "done")
            return EncodeOutcome.SUCCESS, "", last_percent

        output_path.unlink(missing_ok=True)
        clean = clean_stderr(raw_text)
        reason = get_failure_reason(input_path, clean, rc or 1)
        return EncodeOutcome.FAILED, reason, last_percent

    def _join_stderr(self) -> None:
        if self._stderr_thread and self._stderr_thread.is_alive():
            self._stderr_thread.join(timeout=2)

    def _write_log(self, log_path: Path) -> None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        log_path.write_text("".join(self._raw_err), encoding="utf-8", errors="replace")

    def _append_log(self, log_path: Path) -> None:
        log_path.parent.mkdir(parents=True, exist_ok=True)
        existing = log_path.read_text(encoding="utf-8", errors="replace") if log_path.exists() else ""
        log_path.write_text(existing + "".join(self._raw_err), encoding="utf-8", errors="replace")


def _pid_still_running(pid: int) -> bool:
    try:
        os.kill(pid, 0)
        return True
    except (ProcessLookupError, OSError):
        return False