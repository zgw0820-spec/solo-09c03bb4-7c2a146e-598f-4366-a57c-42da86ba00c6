"""FastAPI application: source preparation API for isolated build lines.

Route aliases are mounted under ``/api/v1`` (primary), ``/api`` and the root
so callers using either convention work.
"""

from __future__ import annotations

import logging
import os
import time
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import APIRouter, FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, JSONResponse

from . import __version__, gitops
from .config import settings
from .models import PrepareRequest, ReclaimRequest
from .reclaim import ReclaimJobNotFound, ReclaimManager, ReclaimValidationError
from .store import Store, utc_now_iso
from .worker import PreparationRunner

logging.basicConfig(
    level=os.environ.get("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
)
log = logging.getLogger("prep.api")

store = Store(settings.state_dir)
runner: PreparationRunner | None = None
reclaim_manager: ReclaimManager | None = None
cache_info: dict[str, Any] = {"status": "starting"}

TERMINAL_STATUSES = {"succeeded", "failed", "superseded"}
TERMINAL_RECLAIM_STATUSES = {"succeeded", "failed"}


def job_view(job: dict[str, Any]) -> dict[str, Any]:
    """Add the caller-friendly ``job_id`` alias and download links."""
    view = dict(job)
    view["job_id"] = job["id"]
    result = job.get("result") or {}
    if result.get("job_download_url"):
        view["download_url"] = result["job_download_url"]
    elif job.get("status") in TERMINAL_STATUSES and job.get("published"):
        view["download_url"] = f"/api/v1/jobs/{job['id']}/download"
    return view


def line_view(line: dict[str, Any]) -> dict[str, Any]:
    view = dict(line)
    if line.get("current"):
        current = dict(line["current"])
        current["line_id"] = line["line_id"]
        current["download_url"] = f"/api/v1/lines/{line['line_id']}/current/download"
        view["current"] = current
    return view


def reclaim_view(record: dict[str, Any]) -> dict[str, Any]:
    """Add the caller-friendly ``reclaim_id`` alias."""
    view = dict(record)
    view["reclaim_id"] = record["id"]
    return view


def _archive_response(archive_path: str, download_name: str) -> FileResponse:
    path = Path(archive_path)
    root = settings.artifact_root.resolve()
    try:
        path.resolve().relative_to(root)
    except (ValueError, OSError):
        raise HTTPException(status_code=409, detail="artifact path is outside the artifact store")
    if not path.is_file():
        raise HTTPException(status_code=409, detail=f"archive is not available: {path.name}")
    return FileResponse(
        str(path),
        media_type="application/gzip",
        filename=download_name,
    )


@asynccontextmanager
async def lifespan(app: FastAPI):
    global runner, reclaim_manager, cache_info
    settings.ensure_dirs()
    runner = PreparationRunner(store)
    reclaim_manager = ReclaimManager(store)
    try:
        cache_info = gitops.ensure_cache()
        log.info("partial-cache ready: %s", cache_info.get("status"))
    except Exception as exc:  # noqa: BLE001 - API still serves and jobs report the failure
        cache_info = {"status": "bootstrap-failed", "error": f"{type(exc).__name__}: {exc}"}
        log.error("cache bootstrap failed: %s", exc)
    app.state.cache_info = cache_info
    try:
        yield
    finally:
        if runner is not None:
            runner.shutdown()
        if reclaim_manager is not None:
            reclaim_manager.shutdown()


app = FastAPI(
    title="Source Preparation Service",
    version=__version__,
    description=(
        "Prepare a path-scoped, offline-usable Git copy of one component from a "
        "monorepo at a caller-specified SHA.  The local blob-less partial clone is "
        "backfilled only for the target directory's missing blobs."
    ),
    lifespan=lifespan,
)

api_router = APIRouter()  # primary router; mounted under several prefixes below
router = api_router


# ---------------------------------------------------------------------------
# health / info
# ---------------------------------------------------------------------------

@app.get("/healthz", tags=["meta"])
@app.get("/health", tags=["meta"])
def healthz() -> dict[str, Any]:
    return {
        "status": "ok",
        "service": "source-preparation",
        "version": __version__,
        "time": utc_now_iso(),
        "data_dir": str(settings.data_dir),
        "source_repo": str(settings.source_repo),
        "source_url": settings.source_url,
        "cache_repo": str(settings.cache_repo),
        "worker_concurrency": settings.worker_concurrency,
        "cache": cache_info,
    }


@app.get("/", tags=["meta"])
def root() -> dict[str, Any]:
    return {
        "service": "source-preparation",
        "version": __version__,
        "docs": "/docs",
        "endpoints": {
            "prepare": "POST /api/v1/prepare",
            "job": "GET /api/v1/jobs/{job_id}",
            "jobs": "GET /api/v1/jobs",
            "line_current": "GET /api/v1/lines/{line_id}/current",
            "line_current_download": "GET /api/v1/lines/{line_id}/current/download",
            "job_download": "GET /api/v1/jobs/{job_id}/download",
            "lines": "GET /api/v1/lines",
            "cache_reclaim": "POST /api/v1/cache/reclaim",
            "cache_reclaim_status": "GET /api/v1/cache/reclaims/{reclaim_id}",
            "cache_reclaims": "GET /api/v1/cache/reclaims",
            "cache_stats": "GET /api/v1/cache/stats",
            "health": "GET /healthz",
        },
    }


# ---------------------------------------------------------------------------
# prepare
# ---------------------------------------------------------------------------

@router.post("/prepare", status_code=202, tags=["prepare"])
def prepare(request: PrepareRequest) -> JSONResponse:
    assert runner is not None
    job = store.create_job(
        line_id=request.line_id,
        sha=request.sha,
        path=request.path,
        delay_seconds=request.delay_seconds,
        request_id=request.request_id,
    )
    runner.submit(job["id"])
    view = job_view(store.get_job(job["id"]) or job)

    if request.wait:
        deadline = time.monotonic() + request.wait_timeout
        while time.monotonic() < deadline:
            current = store.get_job(job["id"])
            if current and current["status"] in TERMINAL_STATUSES:
                view = job_view(current)
                # The preparation itself finished (success, superseded or
                # failed); the body carries the authoritative job status.
                return JSONResponse(status_code=200, content=view)
            time.sleep(0.2)
        view = job_view(store.get_job(job["id"]) or view)

    return JSONResponse(status_code=202, content=view)


@router.get("/jobs", tags=["jobs"])
def list_jobs(
    line_id: str | None = Query(None, description="Filter by build line"),
    limit: int = Query(100, ge=1, le=1000),
) -> dict[str, Any]:
    jobs = [job_view(j) for j in store.list_jobs(line_id=line_id, limit=limit)]
    return {"count": len(jobs), "jobs": jobs}


@router.get("/jobs/{job_id}", tags=["jobs"])
def get_job(job_id: str) -> dict[str, Any]:
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id} not found")
    return job_view(job)


@router.get("/jobs/{job_id}/download", tags=["artifacts"])
@router.get("/jobs/{job_id}/artifact", tags=["artifacts"])
def download_job(job_id: str) -> FileResponse:
    job = store.get_job(job_id)
    if job is None:
        raise HTTPException(status_code=404, detail=f"job {job_id} not found")
    result = job.get("result") or {}
    archive = result.get("archive_path")
    if not archive:
        raise HTTPException(
            status_code=409,
            detail=f"job {job_id} has no downloadable artifact (status={job['status']})",
        )
    name = result.get("archive_name") or f"{job_id}.tar.gz"
    response = _archive_response(archive, name)
    if result.get("archive_sha256"):
        response.headers["X-Artifact-SHA256"] = result["archive_sha256"]
    return response


@router.get("/lines", tags=["lines"])
def list_lines() -> dict[str, Any]:
    lines = [line_view(line) for line in store.list_lines()]
    return {"count": len(lines), "lines": lines}


@router.get("/lines/{line_id}/current", tags=["lines"])
def get_current(line_id: str) -> dict[str, Any]:
    line = store.get_line(line_id)
    if line is None or not line.get("current"):
        raise HTTPException(
            status_code=404,
            detail=f"no published source copy for build line {line_id!r} yet",
        )
    return line_view(line)


@router.get("/lines/{line_id}/current/download", tags=["artifacts"])
def download_current(line_id: str) -> FileResponse:
    line = store.get_line(line_id)
    if line is None or not line.get("current"):
        raise HTTPException(
            status_code=404,
            detail=f"no published source copy for build line {line_id!r} yet",
        )
    current = line["current"]
    archive = current.get("archive_path")
    if not archive:
        raise HTTPException(status_code=409, detail="current pointer has no archive")
    response = _archive_response(archive, current.get("archive_name") or f"{line_id}.tar.gz")
    if current.get("archive_sha256"):
        response.headers["X-Artifact-SHA256"] = current["archive_sha256"]
    return response


# ---------------------------------------------------------------------------
# cache reclamation
# ---------------------------------------------------------------------------

@router.post("/cache/reclaim", status_code=202, tags=["cache"])
def cache_reclaim(request: ReclaimRequest) -> JSONResponse:
    """Reclaim cache blobs except those needed by the selected successful jobs.

    The reclaim runs in a dedicated single-worker thread; the response is a
    reclaim record (``202``) that can be polled at
    ``GET /api/v1/cache/reclaims/{reclaim_id}``.  With ``wait=true`` the call
    blocks until the reclaim finishes and returns ``200`` with the terminal
    record (``status=succeeded|failed``).  Invalid selections fail fast with
    ``404`` (unknown job) or ``400`` (job not successful / bad payload).
    """
    assert reclaim_manager is not None
    try:
        record = reclaim_manager.submit(
            request.job_ids,
            wait=request.wait,
            wait_timeout=request.wait_timeout,
        )
    except ReclaimJobNotFound as exc:
        raise HTTPException(status_code=404, detail=str(exc)) from exc
    except ReclaimValidationError as exc:
        raise HTTPException(status_code=400, detail=str(exc)) from exc

    view = reclaim_view(record)
    if request.wait and record.get("status") in TERMINAL_RECLAIM_STATUSES:
        return JSONResponse(status_code=200, content=view)
    return JSONResponse(status_code=202, content=view)


@router.get("/cache/reclaims", tags=["cache"])
def list_cache_reclaims(limit: int = Query(50, ge=1, le=200)) -> dict[str, Any]:
    assert reclaim_manager is not None
    records = [reclaim_view(record) for record in reclaim_manager.list_reclaims(limit)]
    return {"count": len(records), "reclaims": records}


@router.get("/cache/reclaims/{reclaim_id}", tags=["cache"])
def get_cache_reclaim(reclaim_id: str) -> dict[str, Any]:
    assert reclaim_manager is not None
    record = reclaim_manager.get(reclaim_id)
    if record is None:
        raise HTTPException(status_code=404, detail=f"reclaim {reclaim_id} not found")
    return reclaim_view(record)


@router.get("/cache/stats", tags=["cache"])
def cache_stats() -> dict[str, Any]:
    """Live cache object/space inventory and the reclamation gate state."""
    with gitops.cache_gate.read():
        snapshot = gitops.cache_objects_snapshot()
    return {
        "cache_repo": str(settings.cache_repo),
        "exists": settings.cache_repo.exists(),
        "snapshot": snapshot,
        "gate": gitops.cache_gate.status(),
    }


# Mount the same API under all common prefixes.
for prefix in ("/api/v1", "/api", ""):
    app.include_router(router, prefix=prefix)
