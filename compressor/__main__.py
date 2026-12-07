"""Single entry: python -m compressor"""

from __future__ import annotations

import atexit
import logging
import os
import sys
import threading

import uvicorn

from compressor.app import create_app
from compressor.config import AppConfig, load_config
from compressor.diagnostics import LAST_CRASH, log_paths, run_uvicorn, setup_logging, write_crash_report
from compressor.job_manager import JobManager
from compressor.paths import LOCK_PATH, ensure_data_dirs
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
        target=run_uvicorn,
        args=(server,),
        name="uvicorn",
        daemon=True,
    )
    server_thread.start()
    paths = log_paths()
    logging.info("Web UI at %s", url)
    logging.info("Error logs: %s (latest crash: %s)", paths["errors_log"], paths["last_crash"])

    def stop_server() -> None:
        server.should_exit = True

    try:
        run_tui(jm, get_config, stop_server)
    except Exception:
        logging.exception("Supervisor (TUI) exited with an error")
        write_crash_report("textual supervisor")
        raise
    finally:
        jm.stop_worker()
        stop_server()
        server_thread.join(timeout=5)


if __name__ == "__main__":
    try:
        main()
    except SystemExit:
        raise
    except Exception as exc:
        write_crash_report("main()", exc=exc)
        logging.getLogger("compressor.crash").critical(
            "Fatal — details in %s", LAST_CRASH, exc_info=exc
        )
        print(f"Fatal error (see {LAST_CRASH}): {exc}", file=sys.stderr)
        sys.exit(1)