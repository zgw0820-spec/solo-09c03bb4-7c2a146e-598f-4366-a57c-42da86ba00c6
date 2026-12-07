"""JSON-file persistence for jobs and per-line published pointers.

The service runs a single uvicorn process with a thread pool, so an in-process
re-entrant lock plus atomic tmp+rename writes gives crash-safe state without a
database.  Acceptance sequence numbers are allocated here in acceptance
order; the publish path uses them to implement the
"earlier-accepted / later-completed request must not overwrite a newer
published copy" rule.
"""

from __future__ import annotations

import json
import os
import threading
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


def utc_now_iso() -> str:
    return datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")


def new_job_id() -> str:
    return "j_" + datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%S") + "_" + uuid.uuid4().hex[:8]


class Store:
    def __init__(self, state_dir: Path | str):
        self.dir = Path(state_dir)
        self.dir.mkdir(parents=True, exist_ok=True)
        self.jobs_path = self.dir / "jobs.json"
        self.lines_path = self.dir / "lines.json"
        self.lock = threading.RLock()
        self.jobs: dict[str, dict[str, Any]] = self._load(self.jobs_path, {})
        self.lines: dict[str, dict[str, Any]] = self._load(self.lines_path, {})

    # -- persistence -------------------------------------------------------
    @staticmethod
    def _load(path: Path, default: Any) -> Any:
        try:
            with open(path, "r", encoding="utf-8") as fh:
                return json.load(fh)
        except FileNotFoundError:
            return default
        except (json.JSONDecodeError, OSError):
            backup = path.with_name(f"{path.name}.corrupt-{int(time.time())}")
            try:
                os.replace(path, backup)
            except OSError:
                pass
            return default

    def _atomic_write(self, path: Path, payload: Any) -> None:
        tmp = path.with_name(f".{path.name}.tmp-{os.getpid()}-{threading.get_ident()}")
        with open(tmp, "w", encoding="utf-8") as fh:
            json.dump(payload, fh, ensure_ascii=False, indent=2, sort_keys=True)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp, path)

    def _save_jobs_locked(self) -> None:
        self._atomic_write(self.jobs_path, self.jobs)

    def _save_lines_locked(self) -> None:
        self._atomic_write(self.lines_path, self.lines)

    # -- jobs --------------------------------------------------------------
    def create_job(
        self,
        *,
        line_id: str,
        sha: str,
        path: str,
        delay_seconds: float,
        request_id: str | None = None,
    ) -> dict[str, Any]:
        with self.lock:
            if request_id:
                for existing in self.jobs.values():
                    if existing.get("line_id") == line_id and existing.get("request_id") == request_id:
                        return dict(existing)

            line = self.lines.get(line_id)
            if line is None:
                line = {
                    "line_id": line_id,
                    "next_seq": 0,
                    "current": None,
                    "created_at": utc_now_iso(),
                    "updated_at": utc_now_iso(),
                }
                self.lines[line_id] = line

            line["next_seq"] = int(line["next_seq"]) + 1
            seq = line["next_seq"]
            now = utc_now_iso()
            job = {
                "id": new_job_id(),
                "request_id": request_id,
                "line_id": line_id,
                "seq": seq,
                "sha": sha.lower(),
                "path": path,
                "delay_seconds": delay_seconds,
                "status": "queued",  # queued | running | succeeded | failed | superseded
                "stage": "accepted",
                "published": False,
                "created_at": now,
                "accepted_at": now,
                "started_at": None,
                "finished_at": None,
                "error": None,
                "result": None,
                "events": [{"at": now, "stage": "accepted", "message": "request accepted"}],
            }
            self.jobs[job["id"]] = job
            line["updated_at"] = now
            self._save_jobs_locked()
            self._save_lines_locked()
            return dict(job)

    def get_job(self, job_id: str) -> dict[str, Any] | None:
        with self.lock:
            job = self.jobs.get(job_id)
            return dict(job) if job is not None else None

    def list_jobs(self, line_id: str | None = None, limit: int = 100) -> list[dict[str, Any]]:
        with self.lock:
            jobs = list(self.jobs.values())
        if line_id:
            jobs = [j for j in jobs if j.get("line_id") == line_id]
        jobs.sort(key=lambda j: (j.get("created_at", ""), int(j.get("seq", 0))), reverse=True)
        return [dict(j) for j in jobs[: max(1, min(limit, 1000))]]

    def update_job(self, job_id: str, **fields: Any) -> dict[str, Any] | None:
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                return None
            job.update(fields)
            self._save_jobs_locked()
            return dict(job)

    def add_event(self, job_id: str, stage: str, message: str | None = None) -> None:
        with self.lock:
            job = self.jobs.get(job_id)
            if job is None:
                return
            events = job.setdefault("events", [])
            events.append({"at": utc_now_iso(), "stage": stage, "message": message})
            if len(events) > 80:
                del events[: len(events) - 80]
            self._save_jobs_locked()

    # -- lines / publication ----------------------------------------------
    def get_line(self, line_id: str) -> dict[str, Any] | None:
        with self.lock:
            line = self.lines.get(line_id)
            return dict(line) if line is not None else None

    def list_lines(self) -> list[dict[str, Any]]:
        with self.lock:
            lines = [dict(line) for line in self.lines.values()]
        lines.sort(key=lambda line: line.get("updated_at", ""), reverse=True)
        return lines

    def publish(self, job_id: str, publication: dict[str, Any]) -> str:
        """Compare-and-swap publication for the job's build line.

        Returns ``"published"`` when this job becomes the line's current copy,
        or ``"superseded"`` when a later-accepted job (higher seq) has already
        published.  A stale job never replaces the newer current copy.
        """
        with self.lock:
            job = self.jobs[job_id]
            line = self.lines[job["line_id"]]
            current = line.get("current")
            if current is not None and int(current.get("seq", 0)) > int(job["seq"]):
                job["status"] = "superseded"
                job["published"] = False
                job["finished_at"] = utc_now_iso()
                self._save_jobs_locked()
                return "superseded"

            publication["published_at"] = utc_now_iso()
            line["current"] = publication
            line["updated_at"] = publication["published_at"]
            job["status"] = "succeeded"
            job["published"] = True
            job["finished_at"] = publication["published_at"]
            self._save_lines_locked()
            self._save_jobs_locked()
            return "published"
