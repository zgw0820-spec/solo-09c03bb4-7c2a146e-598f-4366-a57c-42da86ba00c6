"""Background preparation orchestration.

Jobs run on a thread pool so requests for the same build line can complete in
a different order than they were accepted.  Publication is guarded by
per-line acceptance sequence numbers in :meth:`Store.publish`.
"""

from __future__ import annotations

import hashlib
import logging
import os
import shutil
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Any

from . import gitops
from .config import settings
from .store import Store, utc_now_iso

log = logging.getLogger("prep.worker")


def sha256_file(path: Path) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        for chunk in iter(lambda: fh.read(1024 * 1024), b""):
            digest.update(chunk)
    return digest.hexdigest()


class PreparationRunner:
    def __init__(self, store: Store) -> None:
        self.store = store
        self.pool = ThreadPoolExecutor(
            max_workers=max(1, settings.worker_concurrency),
            thread_name_prefix="prepare-job",
        )
        self._futures: set[Any] = set()
        self._futures_lock = threading.Lock()

    def submit(self, job_id: str) -> None:
        future = self.pool.submit(self._run_job, job_id)
        with self._futures_lock:
            self._futures.add(future)
        future.add_done_callback(self._on_done)

    def _on_done(self, future: Any) -> None:
        with self._futures_lock:
            self._futures.discard(future)
        exc = future.exception()
        if exc is not None:  # pragma: no cover - _run_job catches everything
            log.error("preparation thread crashed: %s", exc, exc_info=exc)

    def shutdown(self) -> None:
        self.pool.shutdown(wait=False, cancel_futures=True)

    # -- helpers -----------------------------------------------------------
    def _event(self, job_id: str, stage: str, message: str | None = None) -> None:
        self.store.update_job(job_id, stage=stage)
        self.store.add_event(job_id, stage, message)
        log.info("job=%s stage=%s %s", job_id, stage, message or "")

    def _swap_current_symlink(self, line_id: str, job_id: str) -> None:
        """Atomically move ``artifacts/<line>/current`` to the new job dir."""
        line_dir = settings.artifact_root / line_id
        line_dir.mkdir(parents=True, exist_ok=True)
        link = line_dir / "current"
        tmp = line_dir / f".current.tmp-{os.getpid()}-{threading.get_ident()}"
        if tmp.is_symlink() or tmp.exists():
            tmp.unlink()
        os.symlink(Path("jobs") / job_id, tmp)
        os.replace(tmp, link)

    # -- main flow ---------------------------------------------------------
    def _run_job(self, job_id: str) -> None:
        job = self.store.get_job(job_id)
        if job is None:
            log.error("unknown job id %s", job_id)
            return

        line_id = job["line_id"]
        job_dir = settings.artifact_root / line_id / "jobs" / job_id
        job_dir.mkdir(parents=True, exist_ok=True)

        try:
            self.store.update_job(job_id, status="running", started_at=utc_now_iso())

            delay = float(job.get("delay_seconds") or 0.0)
            if delay > 0:
                wait = min(delay, settings.max_delay_seconds)
                self._event(job_id, "delay", f"artificial delay {wait:g}s (ordering demo/test)")
                time.sleep(wait)

            self._event(job_id, "ensure-cache", "checking local partial clone")
            # Shared cache lease spanning every cache read/write of this job.
            # Reclamation's exclusive swap waits for these leases to drain, so a
            # job that has started using the cache finishes with its objects.
            with gitops.cache_gate.read():
                cache_info = gitops.ensure_cache()
                if cache_info.get("warnings"):
                    for warning in cache_info["warnings"]:
                        log.warning("job=%s cache: %s", job_id, warning)

                self._event(job_id, "resolve-sha", job["sha"])
                sha_full = gitops.resolve_commit(job["sha"])
                path = job.get("path") or ""
                gitops.require_directory(sha_full, path)

                self._event(job_id, "collect-objects", f"sha={sha_full} path={path or '<root>'}")
                collection = gitops.collect_path_objects(sha_full, path)
                target_count = len(collection.target_blob_oids)

                self._event(job_id, "backfill-blobs", f"{target_count} target blobs to check")
                missing = gitops.find_missing_oids(collection.target_blob_oids)
                backfill = gitops.backfill_target_blobs(missing)
                self._event(
                    job_id,
                    "backfill-done",
                    f"missing={backfill['requested']} fetched={backfill['fetched']} "
                    f"pack_bytes={backfill['pack_bytes']}",
                )

                self._event(job_id, "build-artifact", "building standalone Git copy")
                checkout_stats = gitops.build_artifact(job_dir, collection)
            self._event(
                job_id,
                "artifact-built",
                "files={files} symlinks={symlinks} exec={executables}".format(**checkout_stats),
            )

            self._event(job_id, "offline-trial", "copying and re-checking out without source/cache")
            trial_stats = gitops.offline_trial(job_dir, job_dir / "repo", collection)
            self._event(
                job_id,
                "offline-trial-ok",
                f"network_isolated={trial_stats.get('network_namespace_isolated')}",
            )

            self._event(job_id, "package", "creating downloadable tar.gz")
            archive_path = job_dir / "source-copy.tar.gz"
            manifest = {
                "service": "source-preparation",
                "job_id": job_id,
                "line_id": line_id,
                "seq": int(job["seq"]),
                "requested_sha": job["sha"],
                "sha": sha_full,
                "path": path,
                "sparse_checkout": "non-cone exact pattern /<path>/**",
                "top_level": "git-copy/",
                "created_at": utc_now_iso(),
                "checkout": checkout_stats,
                "offline_trial": trial_stats,
                "backfill": backfill,
                "cache": {
                    "status": cache_info.get("status"),
                    "partial_clone_filter": cache_info.get("partial_clone_filter"),
                    "object_counts": cache_info.get("object_counts"),
                },
                "notes": (
                    "Extract and use `git -C git-copy sparse-checkout list` / "
                    "`git -C git-copy checkout --detach <sha>` offline."
                ),
            }
            gitops.make_archive(job_dir, job_dir / "repo", archive_path, manifest)
            archive_size = archive_path.stat().st_size
            archive_sha = sha256_file(archive_path)

            publication: dict[str, Any] = {
                "job_id": job_id,
                "line_id": line_id,
                "seq": int(job["seq"]),
                "sha": sha_full,
                "requested_sha": job["sha"],
                "path": path,
                "archive_path": str(archive_path),
                "archive_name": f"source-{line_id}-{sha_full[:12]}-{path.replace('/', '_') or 'root'}.tar.gz",
                "archive_size": archive_size,
                "archive_sha256": archive_sha,
                "git_copy_dir": str(job_dir / "repo"),
                "checkout_stats": checkout_stats,
                "offline_trial_stats": trial_stats,
                "backfill_stats": backfill,
                "download_url": f"/api/v1/lines/{line_id}/current/download",
                "job_download_url": f"/api/v1/jobs/{job_id}/download",
                "published_at": utc_now_iso(),
            }
            self.store.update_job(job_id, result=publication)

            outcome = self.store.publish(job_id, publication)
            if outcome == "published":
                self._swap_current_symlink(line_id, job_id)
                log.info(
                    "job=%s PUBLISHED line=%s seq=%s sha=%s path=%s archive=%d bytes",
                    job_id, line_id, job["seq"], sha_full[:12], path or "<root>", archive_size,
                )
            else:
                log.info(
                    "job=%s SUPERSEDED line=%s seq=%s (newer copy already published); "
                    "its archive remains available at %s",
                    job_id, line_id, job["seq"], publication["job_download_url"],
                )

        except Exception as exc:  # noqa: BLE001 - any failure must leave current copy intact
            log.error("job=%s FAILED: %s", job_id, exc)
            log.debug("traceback:\n%s", traceback.format_exc())
            # Best-effort cleanup of a half-built repo so failed jobs don't leave
            # large partial trees; keep the job directory and any pack for audit.
            partial_repo = job_dir / "repo"
            if partial_repo.exists():
                shutil.rmtree(partial_repo, ignore_errors=True)
            self.store.update_job(
                job_id,
                status="failed",
                finished_at=utc_now_iso(),
                error=f"{type(exc).__name__}: {str(exc)[:1800]}",
                error_trace=traceback.format_exc()[-4000:],
            )
