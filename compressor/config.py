from __future__ import annotations

try:
    import tomllib
except ModuleNotFoundError:  # Python < 3.11
    import tomli as tomllib  # type: ignore[no-redef]
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any

from compressor.paths import CONFIG_PATH, ensure_data_dirs


@dataclass
class AppConfig:
    host: str = "0.0.0.0"
    port: int = 8080
    max_file_gb: float = 25.0
    min_free_disk_gb: float = 35.0
    job_retention_days: int = 7
    log_retention_days: int = 90
    external_ffmpeg_poll_seconds: int = 60
    max_encode_attempts: int = 3
    paused: bool = False


def _dataclass_to_toml_dict(cfg: AppConfig) -> dict[str, Any]:
    return asdict(cfg)


def default_config() -> AppConfig:
    return AppConfig()


def load_config() -> AppConfig:
    ensure_data_dirs()
    if not CONFIG_PATH.exists():
        cfg = default_config()
        save_config(cfg)
        return cfg
    with CONFIG_PATH.open("rb") as f:
        raw = tomllib.load(f)
    base = default_config()
    d = _dataclass_to_toml_dict(base)
    d.update(raw)
    return AppConfig(**{k: d[k] for k in d if hasattr(base, k)})


def save_config(cfg: AppConfig) -> None:
    ensure_data_dirs()
    lines: list[str] = []
    for key, val in _dataclass_to_toml_dict(cfg).items():
        if isinstance(val, bool):
            lines.append(f"{key} = {str(val).lower()}")
        elif isinstance(val, str):
            lines.append(f'{key} = "{val}"')
        elif isinstance(val, float):
            lines.append(f"{key} = {val}")
        else:
            lines.append(f"{key} = {val}")
    CONFIG_PATH.write_text("\n".join(lines) + "\n", encoding="utf-8")