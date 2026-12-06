from __future__ import annotations

import os
import re
import signal
import subprocess
import threading
from pathlib import Path
from typing import Callable

TIME_RE = re.compile(r"time=(\d{2}):(\d{2}):(\d{2})\.(\d{2})")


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


class FfmpegProcess:
    def __init__(self) -> None:
        self._proc: subprocess.Popen[str] | None = None
        self._lock = threading.Lock()
        self.pid: int | None = None

    def kill(self) -> None:
        with self._lock:
            if self._proc and self._proc.poll() is None:
                try:
                    os.killpg(os.getpgid(self._proc.pid), signal.SIGTERM)
                except (ProcessLookupError, OSError):
                    self._proc.terminate()
                try:
                    self._proc.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    try:
                        os.killpg(os.getpgid(self._proc.pid), signal.SIGKILL)
                    except (ProcessLookupError, OSError):
                        self._proc.kill()

    def run_encode(
        self,
        input_path: Path,
        output_path: Path,
        log_path: Path,
        on_progress: Callable[[float, str], None] | None,
        duration: float | None,
        should_abort: Callable[[], bool],
    ) -> tuple[bool, str, float]:
        """Returns success, failure_reason or '', last_percent."""
        output_path.unlink(missing_ok=True)
        cmd = [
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
            "-c:v",
            "libx265",
            "-preset",
            "ultrafast",
            "-crf",
            "22",
            "-pix_fmt",
            "yuv420p",
            "-tag:v",
            "hvc1",
            "-c:a",
            "copy",
            "-movflags",
            "+faststart",
            str(output_path),
        ]
        last_percent = 0.0
        raw_err: list[str] = []

        self._proc = subprocess.Popen(
            cmd,
            stderr=subprocess.PIPE,
            stdout=subprocess.DEVNULL,
            text=True,
            bufsize=1,
            start_new_session=True,
        )
        with self._lock:
            self.pid = self._proc.pid

        assert self._proc.stderr is not None
        try:
            for line in self._proc.stderr:
                if should_abort():
                    self.kill()
                    break
                raw_err.append(line)
                if on_progress and duration and duration > 0:
                    t = parse_time_seconds(line)
                    if t is not None:
                        last_percent = min(99.9, (t / duration) * 100.0)
                        on_progress(last_percent, line.strip())
            rc = self._proc.wait()
        finally:
            with self._lock:
                self.pid = None
            self._proc = None

        log_path.parent.mkdir(parents=True, exist_ok=True)
        raw_text = "".join(raw_err)
        log_path.write_text(raw_text, encoding="utf-8", errors="replace")

        if should_abort():
            output_path.unlink(missing_ok=True)
            return False, "Cancelled", last_percent

        if rc == 0 and output_path.is_file() and output_path.stat().st_size > 0:
            if on_progress:
                on_progress(100.0, "done")
            return True, "", last_percent

        output_path.unlink(missing_ok=True)
        clean = clean_stderr(raw_text)
        reason = get_failure_reason(input_path, clean, rc)
        return False, reason, last_percent