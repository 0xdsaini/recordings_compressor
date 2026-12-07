"""Server-side error capture for python -m compressor."""

from __future__ import annotations

import logging
import sys
import threading
import traceback
from datetime import datetime, timezone
from logging.handlers import RotatingFileHandler
from pathlib import Path

from compressor.paths import LOGS_DIR, ensure_data_dirs

SUPERVISOR_LOG = LOGS_DIR / "supervisor.log"
ERRORS_LOG = LOGS_DIR / "errors.log"
LAST_CRASH = LOGS_DIR / "last_crash.txt"

_installed = False


class _TracebackFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        msg = super().format(record)
        if record.exc_info and not msg.endswith("\n"):
            exc = self.formatException(record.exc_info)
            if exc and exc not in msg:
                msg = f"{msg}\n{exc}"
        return msg


def _ts() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S UTC")


def write_crash_report(
    label: str,
    *,
    exc: BaseException | None = None,
    tb_text: str | None = None,
) -> Path:
    """Append to errors.log and overwrite last_crash.txt for quick review."""
    ensure_data_dirs()
    if tb_text is None and exc is not None:
        tb_text = "".join(traceback.format_exception(type(exc), exc, exc.__traceback__))
    body = (
        f"\n{'=' * 72}\n"
        f"[{_ts()}] {label}\n"
        f"{tb_text or (repr(exc) if exc else '(no traceback)')}\n"
    )
    with ERRORS_LOG.open("a", encoding="utf-8") as f:
        f.write(body)
    LAST_CRASH.write_text(
        f"Time: {_ts()}\nContext: {label}\n\n{tb_text or repr(exc)}\n",
        encoding="utf-8",
    )
    return LAST_CRASH


def setup_logging() -> None:
    global _installed
    ensure_data_dirs()
    root = logging.getLogger()
    root.setLevel(logging.DEBUG)

    fmt = "%(asctime)s %(levelname)s %(name)s %(message)s"
    tb_fmt = _TracebackFormatter(fmt)

    if not any(getattr(h, "baseFilename", None) == str(SUPERVISOR_LOG) for h in root.handlers):
        sup = RotatingFileHandler(
            SUPERVISOR_LOG,
            maxBytes=5_000_000,
            backupCount=5,
            encoding="utf-8",
        )
        sup.setLevel(logging.INFO)
        sup.setFormatter(logging.Formatter(fmt))
        root.addHandler(sup)

    crash_logger = logging.getLogger("compressor.errors")
    if not crash_logger.handlers:
        err = RotatingFileHandler(
            ERRORS_LOG,
            maxBytes=10_000_000,
            backupCount=5,
            encoding="utf-8",
        )
        err.setLevel(logging.ERROR)
        err.setFormatter(tb_fmt)
        crash_logger.addHandler(err)
        crash_logger.propagate = True

    if not any(isinstance(h, logging.StreamHandler) for h in root.handlers):
        sh = logging.StreamHandler(sys.stderr)
        sh.setLevel(logging.INFO)
        sh.setFormatter(logging.Formatter("%(levelname)s %(message)s"))
        root.addHandler(sh)

    logging.getLogger("uvicorn.access").setLevel(logging.WARNING)
    logging.getLogger("uvicorn.error").setLevel(logging.INFO)

    if not _installed:
        install_exception_hooks()
        _installed = True

    logging.info("Logging to %s (errors with tracebacks: %s)", SUPERVISOR_LOG, ERRORS_LOG)


def install_exception_hooks() -> None:
    main_excepthook = sys.excepthook

    def sys_hook(exc_type, exc, tb) -> None:
        if exc_type is KeyboardInterrupt:
            main_excepthook(exc_type, exc, tb)
            return
        tb_text = "".join(traceback.format_exception(exc_type, exc, tb))
        write_crash_report("uncaught (main thread)", exc=exc, tb_text=tb_text)
        logging.getLogger("compressor.crash").critical(
            "Uncaught exception — see %s", LAST_CRASH, exc_info=(exc_type, exc, tb)
        )
        main_excepthook(exc_type, exc, tb)

    sys.excepthook = sys_hook

    if hasattr(threading, "excepthook"):
        def thread_hook(args: threading.ExceptHookArgs) -> None:
            name = args.thread.name if args.thread else "?"
            tb_text = "".join(
                traceback.format_exception(args.exc_type, args.exc_value, args.exc_traceback)
            )
            write_crash_report(f"uncaught (thread {name})", exc=args.exc_value, tb_text=tb_text)
            logging.getLogger("compressor.crash").critical(
                "Thread %s crashed — see %s",
                name,
                LAST_CRASH,
                exc_info=(args.exc_type, args.exc_value, args.exc_traceback),
            )

        threading.excepthook = thread_hook  # type: ignore[attr-defined]


def log_paths() -> dict[str, str]:
    ensure_data_dirs()
    return {
        "supervisor_log": str(SUPERVISOR_LOG),
        "errors_log": str(ERRORS_LOG),
        "last_crash": str(LAST_CRASH),
    }


def run_uvicorn(server) -> None:
    """Run uvicorn in a thread; log full traceback if it dies."""
    log = logging.getLogger("compressor.web")
    try:
        server.run()
    except Exception:
        log.exception("Uvicorn server exited with an error")
        write_crash_report("uvicorn thread", exc=sys.exc_info()[1])
        raise