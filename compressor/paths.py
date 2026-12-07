from __future__ import annotations

from pathlib import Path

# Project root = parent of compressor package
PROJECT_ROOT = Path(__file__).resolve().parent.parent
DATA_ROOT = PROJECT_ROOT / "data"
JOBS_DIR = DATA_ROOT / "jobs"
LOGS_DIR = DATA_ROOT / "logs"
CONFIG_PATH = DATA_ROOT / "config.toml"
LOCK_PATH = DATA_ROOT / "run.lock"
FFMPEG_REGISTRY_PATH = DATA_ROOT / "ffmpeg_registry.json"

ALLOWED_EXTENSIONS = {".mov", ".mp4", ".mkv", ".avi", ".m4v", ".webm"}


def ensure_data_dirs() -> None:
    JOBS_DIR.mkdir(parents=True, exist_ok=True)
    LOGS_DIR.mkdir(parents=True, exist_ok=True)


def job_dir(job_id: str) -> Path:
    return JOBS_DIR / job_id


def static_dir() -> Path:
    return Path(__file__).resolve().parent / "static"