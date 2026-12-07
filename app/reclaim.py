"""Operator-triggered cache reclamation orchestration.

A reclaim request names a set of *successful* preparation jobs.  Their
recorded ``(full SHA, repo-relative path)`` pairs define the component
versions whose blobs must stay in the partial-clone cache; every commit and
tree is always preserved and the blob keep-set is the union over the selected
jobs (a blob needed by even one job survives).

Reclaim records are persisted in ``state/reclaims.json`` (same atomic-write
pattern as jobs/lines) so the operator can poll the outcome and records survive
a restart.  Execution is serialized on a single-thread executor: only one
reclaim runs at a time, while ``POST /prepare`` is never blocked -- preparation
jobs merely wait on :data:`app.gitops.cache_gate` when the destructive phase
needs the exclusive lease.
"""

from __future__ import annotations

import json
import logging
import os
import threading
import time
import traceback
import uuid
from concurrent.futures import ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from . import gitops
from .config import settings
from .store import Store, utc_now_iso

log = logging.getLogger("prep.reclaim")

# Jobs that completed their preparation and have a resolved (sha, path) result.
SUCCESS_JOB_STATUSES = {"succeeded", "superseded"}
TERMINAL_RECLAIM_STATUSES = {"succeeded", "failed"}


class ReclaimValidationError(ValueError):
    """The request selection is invalid (unknown / non-success job ...)."""


class ReclaimJobNotFound(ReclaimValidationError):
    """One of the supplied job ids does not exist."""


def new_reclaim_id() -> str:
    return "r_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]


class ReclaimManager:
    def __init__(self, store: Store, state_dir: Path | str | None = None) -> None:
        self.store = store
        self.dir = Path(state_dir or settings.state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.reclaims_path = self.dir / "reclaims.json"
        self.lock = threading.RLock()
        self.reclaims: dict[str, dict[str, Any]] = self._load(self.reclaims_path)
        # One worker: reclaim plans/swaps are mutually exclusive anyway via the
        # cache gate, and serializing records keeps the audit trail ordered.
        self.pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="cache-reclaim")

        try:
            actions = gitops.recover_interrupted_reclaim()
            for action in actions:
                log.warning("startup reclaim recovery: %s", action)
        except Exception as exc:  # noqa: BLE001 - recovery must not block startup
            log.error("interrupted-reclaim recovery failed: %s", exc)

        self._recover_interrupted_records()

    # -- persistence --------------------------------------------------------
    @staticmethod
    def _load(path: Path) -> dict[str, dict[str, Any]]:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                data = json.load(fh)
            return data if isinstance(data, dict) else {}
        except FileNotFoundError:
            return {}
        except (json.JSONDecodeError, OSError):
            backup = path.with_name(f"{path.name}.corrupt-{int(time.time())}")
            try:
                path.replace(backup)
            except OSError:
                pass
            return {}

    def _atomic_write_locked(self) -> None:
        tmp = self.reclaims_path.with_name(
            f".{self.reclaims_path.name}.tmp-{os.getpid()}-{threading.get_ident()}"
        )
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(self.reclaims, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, self.reclaims_path)

    def _recover_interrupted_records(self) -> None:
        with self.lock:
            changed = False
            for record in self.reclaims.values():
                if record.get("status") in ("queued", "running"):
                    record["status"] = "failed"
                    record["stage"] = "interrupted"
                    record["finished_at"] = utc_now_iso()
                    record["error"] = "service restarted while this reclaim was queued/running"
                    changed = True
            if changed:
                self._atomic_write_locked()

    # -- selection ----------------------------------------------------------
    def preflight(self, job_ids: list[str]) -> list[gitops.ReclaimSpec]:
        specs: list[gitops.ReclaimSpec] = []
        for job_id in job_ids:
            job = self.store.get_job(job_id)
            if job is None:
                raise ReclaimJobNotFound(f"job {job_id!r} does not exist")
            if job.get("status") not in SUCCESS_JOB_STATUSES:
                raise ReclaimValidationError(
                    f"job {job_id} is not a successful preparation "
                    f"(status={job.get('status')}); reclaim anchors must be "
                    "succeeded (or superseded-but-built) jobs"
                )
            result = job.get("result") or {}
            sha = result.get("sha")
            if not (
                isinstance(sha, str)
                and len(sha) == 40
                and all(c in "0123456789abcdef" for c in sha.lower())
            ):
                raise ReclaimValidationError(
                    f"job {job_id} has no resolved full commit SHA in its result record"
                )
            specs.append(
                gitops.ReclaimSpec(
                    job_id=job_id,
                    sha=sha.lower(),
                    path=str(job.get("path") or ""),
                )
            )
        return specs

    # -- lifecycle ----------------------------------------------------------
    def submit(
        self,
        job_ids: list[str],
        *,
        wait: bool = False,
        wait_timeout: float = 300.0,
    ) -> dict[str, Any]:
        specs = self.preflight(job_ids)  # raises before any record/cache change
        reclaim_id = new_reclaim_id()
        now = utc_now_iso()
        record: dict[str, Any] = {
            "id": reclaim_id,
            "status": "queued",  # queued | running | succeeded | failed
            "stage": "queued",
            "job_ids": list(job_ids),
            "specs": [
                {"job_id": spec.job_id, "sha": spec.sha, "path": spec.path} for spec in specs
            ],
            "created_at": now,
            "started_at": None,
            "finished_at": None,
            "error": None,
            "error_trace": None,
            "report": None,
            "events": [
                {"at": now, "stage": "queued",
                 "message": f"reclaim requested for {len(specs)} selected job(s)"}
            ],
        }
        with self.lock:
            self.reclaims[reclaim_id] = record
            self._atomic_write_locked()
        self.pool.submit(self._run, reclaim_id)

        if wait:
            deadline = time.monotonic() + max(1.0, wait_timeout)
            while time.monotonic() < deadline:
                current = self.get(reclaim_id)
                if current is not None and current["status"] in TERMINAL_RECLAIM_STATUSES:
                    return current
                time.sleep(0.2)
        return self.get(reclaim_id) or dict(record)

    def get(self, reclaim_id: str) -> dict[str, Any] | None:
        with self.lock:
            record = self.reclaims.get(reclaim_id)
            return dict(record) if record is not None else None

    def list_reclaims(self, limit: int = 50) -> list[dict[str, Any]]:
        with self.lock:
            records = list(self.reclaims.values())
        records.sort(key=lambda r: r.get("created_at", ""), reverse=True)
        return [dict(r) for r in records[: max(1, min(limit, 200))]]

    def shutdown(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)

    # -- worker -------------------------------------------------------------
    def _event(self, reclaim_id: str, stage: str, message: str) -> None:
        with self.lock:
            record = self.reclaims.get(reclaim_id)
            if record is None:
                return
            record["stage"] = stage
            events = record.setdefault("events", [])
            events.append({"at": utc_now_iso(), "stage": stage, "message": message})
            if len(events) > 80:
                del events[: len(events) - 80]
            self._atomic_write_locked()

    def _update(self, reclaim_id: str, **fields: Any) -> dict[str, Any] | None:
        with self.lock:
            record = self.reclaims.get(reclaim_id)
            if record is None:
                return None
            record.update(fields)
            self._atomic_write_locked()
            return dict(record)

    def _run(self, reclaim_id: str) -> None:
        record = self.get(reclaim_id)
        if record is None:
            return
        self._update(reclaim_id, status="running", started_at=utc_now_iso(), stage="planning")
        try:
            specs = [gitops.ReclaimSpec(**item) for item in record["specs"]]
            report = gitops.reclaim_cache(
                specs, progress=lambda message: self._event(reclaim_id, "reclaim-progress", message)
            )
            self._update(
                reclaim_id,
                status="succeeded",
                stage="done",
                finished_at=utc_now_iso(),
                report=report,
            )
            log.info(
                "reclaim %s succeeded: keep blobs=%s removed blobs=%s freed_bytes=%s",
                reclaim_id,
                (report.get("keep") or {}).get("blobs"),
                (report.get("removed") or {}).get("blobs"),
                report.get("freed_bytes"),
            )
        except Exception as exc:  # noqa: BLE001 - record failure; cache is preserved/restored
            log.error("reclaim %s failed: %s", reclaim_id, exc)
            log.debug("reclaim traceback:\n%s", traceback.format_exc())
            self._update(
                reclaim_id,
                status="failed",
                stage="failed",
                finished_at=utc_now_iso(),
                error=f"{type(exc).__name__}: {str(exc)[:1800]}",
                error_trace=traceback.format_exc()[-4000:],
            )
