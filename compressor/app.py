from __future__ import annotations

import asyncio
import json
import logging
from pathlib import Path
from typing import TYPE_CHECKING

from fastapi import FastAPI, HTTPException, Request
from starlette.requests import Request as StarletteRequest
from fastapi.responses import FileResponse, JSONResponse, StreamingResponse
from fastapi.staticfiles import StaticFiles

from compressor.job_meta import VALID_ENCODERS
from compressor.paths import static_dir

if TYPE_CHECKING:
    from compressor.job_manager import JobManager

_api_log = logging.getLogger("compressor.api")


def create_app(job_manager: JobManager, local_url: str) -> FastAPI:
    app = FastAPI(title="Recordings Compressor")
    app.state.job_manager = job_manager
    app.state.local_url = local_url

    @app.middleware("http")
    async def log_unhandled_errors(request: StarletteRequest, call_next):
        try:
            return await call_next(request)
        except HTTPException:
            raise
        except Exception:
            _api_log.exception("Unhandled error on %s %s", request.method, request.url.path)
            raise

    @app.get("/api/health")
    def health() -> dict:
        return {"ok": True, "url": local_url}

    @app.get("/api/system")
    def system() -> dict:
        jm: JobManager = app.state.job_manager
        free_gb, total_gb = jm.disk_usage()
        cfg = jm.get_config()
        stats = jm.get_stats()
        return {
            "disk_free_gb": round(free_gb, 2),
            "disk_total_gb": round(total_gb, 2),
            "paused": cfg.paused,
            "max_file_gb": cfg.max_file_gb,
            "min_free_disk_gb": cfg.min_free_disk_gb,
            "current_job_id": stats["current_job_id"],
            "queue_length": len(stats["queue"]),
            "queue_ids": stats["queue"],
            **jm.pipeline_state(),
        }

    @app.post("/api/pipeline/pause")
    def pipeline_pause() -> JSONResponse:
        jm: JobManager = app.state.job_manager
        try:
            jm.pause_pipeline()
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        return JSONResponse({"ok": True, **jm.pipeline_state()})

    @app.post("/api/jobs/{job_id}/run-first")
    def run_first(job_id: str) -> JSONResponse:
        jm: JobManager = app.state.job_manager
        try:
            jm.run_job_first(job_id)
        except KeyError:
            raise HTTPException(404, "Job not found") from None
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        job = jm.get_job_dict(job_id)
        return JSONResponse({"ok": True, "job": job})

    @app.get("/api/files")
    def list_files() -> dict:
        jm: JobManager = app.state.job_manager
        return {"jobs": jm.list_jobs()}

    @app.post("/api/jobs")
    async def create_job(request: Request) -> JSONResponse:
        body = await request.json()
        name = body.get("filename") or body.get("original_name")
        total = body.get("total_bytes") or body.get("size")
        if not name or total is None:
            raise HTTPException(400, "filename and total_bytes required")
        encoder = body.get("encoder") or "x265"
        if encoder not in VALID_ENCODERS:
            raise HTTPException(400, "encoder must be x264 or x265")
        jm: JobManager = app.state.job_manager
        try:
            meta = jm.create_job(str(name), int(total), encoder=encoder)
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        return JSONResponse({"job": jm.get_job_dict(meta.id, meta=meta)})

    @app.patch("/api/jobs/{job_id}/upload")
    async def upload_chunk(job_id: str, request: Request) -> JSONResponse:
        offset = request.headers.get("upload-offset") or request.query_params.get("offset")
        if offset is None:
            raise HTTPException(400, "upload-offset header required")
        data = await request.body()
        jm: JobManager = app.state.job_manager
        try:
            meta = jm.append_upload(job_id, int(offset), data)
        except KeyError:
            raise HTTPException(404, "Job not found") from None
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        return JSONResponse({"job": jm.get_job_dict(meta.id, meta=meta)})

    @app.post("/api/jobs/{job_id}/finalize")
    def finalize(job_id: str) -> JSONResponse:
        jm: JobManager = app.state.job_manager
        try:
            meta = jm.finalize_upload(job_id)
        except KeyError:
            raise HTTPException(404, "Job not found") from None
        except ValueError as e:
            raise HTTPException(400, str(e)) from e
        return JSONResponse({"job": jm.get_job_dict(meta.id, meta=meta)})

    @app.post("/api/jobs/{job_id}/cancel")
    def cancel(job_id: str) -> JSONResponse:
        jm: JobManager = app.state.job_manager
        try:
            jm.cancel_job(job_id)
        except KeyError:
            raise HTTPException(404, "Job not found") from None
        job = jm.get_job_dict(job_id)
        return JSONResponse({"job": job})

    @app.delete("/api/jobs/{job_id}")
    def delete(job_id: str) -> JSONResponse:
        jm: JobManager = app.state.job_manager
        try:
            jm.delete_job(job_id)
        except KeyError:
            raise HTTPException(404, "Job not found") from None
        return JSONResponse({"ok": True})

    @app.get("/api/jobs/{job_id}/download")
    def download(job_id: str) -> FileResponse:
        jm: JobManager = app.state.job_manager
        job = jm.get_job_dict(job_id)
        if not job:
            raise HTTPException(404, "Job not found")
        if job["status"] != "ready":
            raise HTTPException(400, "Job not ready")
        from compressor.job_meta import JobMeta

        meta = JobMeta.load(job_id)
        if not meta:
            raise HTTPException(404)
        out = meta.output_path()
        if not out.is_file():
            raise HTTPException(404, "Output missing")
        base = Path(meta.original_name).stem + ".mp4"
        return FileResponse(out, filename=base, media_type="video/mp4")

    @app.get("/api/jobs/{job_id}/events")
    async def events(job_id: str) -> StreamingResponse:
        jm: JobManager = app.state.job_manager
        if not jm.get_job_dict(job_id):
            raise HTTPException(404, "Job not found")

        async def gen():
            while True:
                job = jm.get_job_dict(job_id)
                if not job:
                    yield f"data: {json.dumps({'gone': True})}\n\n"
                    break
                yield f"data: {json.dumps({'job': job})}\n\n"
                if job["status"] in ("ready", "failed", "cancelled"):
                    await asyncio.sleep(2)
                    break
                # Never call threading wait here — it blocks the asyncio loop and stalls uploads.
                await asyncio.sleep(1.0)

        return StreamingResponse(gen(), media_type="text/event-stream")

    static = static_dir()
    if static.is_dir():
        app.mount("/", StaticFiles(directory=str(static), html=True), name="static")

    return app