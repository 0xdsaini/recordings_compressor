"""Single entry: python -m compressor"""

from __future__ import annotations

import atexit
import logging
import os
import sys
import threading
from logging.handlers import RotatingFileHandler

import uvicorn

from compressor.app import create_app
from compressor.config import AppConfig, load_config
from compressor.job_manager import JobManager
from compressor.paths import LOCK_PATH, LOGS_DIR, ensure_data_dirs
from compressor.tui import local_url, run_tui


def acquire_lock() -> bool:
    ensure_data_dirs()
    if LOCK_PATH.exists():
        try:
            old = int(LOCK_PATH.read_text().strip())
            os.kill(old, 0)
            print(f"Already running (pid {old}). Stop it first.", file=sys.stderr)
            return False
        except (OSError, ValueError):
            LOCK_PATH.unlink(missing_ok=True)
    LOCK_PATH.write_text(str(os.getpid()), encoding="utf-8")

    def release() -> None:
        LOCK_PATH.unlink(missing_ok=True)

    atexit.register(release)
    return True


def setup_logging() -> None:
    ensure_data_dirs()
    log_file = LOGS_DIR / "supervisor.log"
    root = logging.getLogger()
    root.setLevel(logging.INFO)
    if not root.handlers:
        fh = RotatingFileHandler(log_file, maxBytes=5_000_000, backupCount=3)
        fh.setFormatter(logging.Formatter("%(asctime)s %(levelname)s %(name)s %(message)s"))
        root.addHandler(fh)
        sh = logging.StreamHandler(sys.stderr)
        sh.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        root.addHandler(sh)


def main() -> None:
    if not acquire_lock():
        sys.exit(1)
    setup_logging()
    cfg_holder: list[AppConfig] = [load_config()]

    def get_config() -> AppConfig:
        cfg_holder[0] = load_config()
        return cfg_holder[0]

    jm = JobManager(get_config)
    jm.start()

    url = local_url(cfg_holder[0])
    app = create_app(jm, url)
    config = uvicorn.Config(
        app,
        host=cfg_holder[0].host,
        port=cfg_holder[0].port,
        log_level="warning",
        access_log=False,
    )
    server = uvicorn.Server(config)
    server_thread = threading.Thread(
        target=server.run,
        name="uvicorn",
        daemon=True,
    )
    server_thread.start()
    logging.info("Web UI at %s", url)

    def stop_server() -> None:
        server.should_exit = True

    try:
        run_tui(jm, get_config, stop_server)
    finally:
        jm.stop_worker()
        stop_server()
        server_thread.join(timeout=5)


if __name__ == "__main__":
    main()