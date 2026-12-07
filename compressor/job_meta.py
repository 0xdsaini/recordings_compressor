from __future__ import annotations

import json
import os
import uuid
from dataclasses import asdict, dataclass, fields
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Any

from compressor.paths import ALLOWED_EXTENSIONS, job_dir

VALID_ENCODERS = frozenset({"x264", "x265"})


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).isoformat()


@dataclass
class JobMeta:
    id: str
    original_name: str
    input_ext: str
    created_at: str
    expires_at: str
    status: str = "uploading"
    upload_bytes: int = 0
    total_bytes: int = 0
    output_bytes: int = 0
    encode_percent: float = 0.0
    failed_at_percent: float | None = None
    error: str | None = None
    attempt: int = 0
    speed_x: float | None = None
    input_duration_sec: float | None = None
    waiting_external_ffmpeg: bool = False
    encoder: str = "x265"

    @staticmethod
    def create(
        original_name: str,
        total_bytes: int,
        retention_days: int,
        *,
        encoder: str = "x265",
    ) -> JobMeta:
        if encoder not in VALID_ENCODERS:
            raise ValueError("encoder must be x264 or x265")
        ext = Path(original_name).suffix.lower()
        if ext not in ALLOWED_EXTENSIONS:
            raise ValueError(f"Unsupported extension: {ext}")
        now = datetime.now(timezone.utc)
        job_id = uuid.uuid4().hex
        return JobMeta(
            id=job_id,
            original_name=original_name,
            input_ext=ext,
            created_at=now.isoformat(),
            expires_at=(now + timedelta(days=retention_days)).isoformat(),
            total_bytes=total_bytes,
            encoder=encoder,
        )

    def path(self) -> Path:
        return job_dir(self.id)

    def meta_path(self) -> Path:
        return self.path() / "meta.json"

    def input_path(self) -> Path:
        return self.path() / f"input{self.input_ext}"

    def output_path(self) -> Path:
        return self.path() / "output.mp4"

    def save(self) -> None:
        self.path().mkdir(parents=True, exist_ok=True)
        payload = json.dumps(asdict(self), indent=2)
        target = self.meta_path()
        tmp = target.with_suffix(".json.tmp")
        tmp.write_text(payload, encoding="utf-8")
        os.replace(tmp, target)

    @classmethod
    def load(cls, job_id: str) -> JobMeta | None:
        p = job_dir(job_id) / "meta.json"
        if not p.exists():
            return None
        raw = p.read_text(encoding="utf-8").strip()
        if not raw:
            return None
        try:
            data = json.loads(raw)
        except json.JSONDecodeError:
            return None
        names = {f.name for f in fields(cls)}
        return cls(**{k: data[k] for k in names if k in data})


def list_jobs_on_disk() -> list[JobMeta]:
    from compressor.paths import JOBS_DIR

    jobs: list[JobMeta] = []
    if not JOBS_DIR.exists():
        return jobs
    for child in JOBS_DIR.iterdir():
        if not child.is_dir():
            continue
        m = JobMeta.load(child.name)
        if m:
            jobs.append(m)
    jobs.sort(key=lambda j: j.created_at, reverse=True)
    return jobs


def job_to_api_dict(j: JobMeta) -> dict[str, Any]:
    d = asdict(j)
    inp = j.input_path()
    d["input_bytes"] = inp.stat().st_size if inp.exists() else j.upload_bytes
    out = j.output_path()
    d["output_bytes"] = out.stat().st_size if out.is_file() else 0
    return d