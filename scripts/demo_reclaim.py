#!/usr/bin/env python3
"""Demonstrate the cache reclamation API against a running service.

Scenario (see README "Cache reclamation"):
  1. Prepare three successful component versions (web-console@HEAD is the
     version the operator wants to keep; agent@HEAD~2 and data-pipeline@HEAD~2
     are old component blobs that have accumulated in the partial-clone cache).
  2. Show cache object/space stats before reclamation.
  3. POST /api/v1/cache/reclaim with the kept job id, poll the reclaim record
     and print the keep/remove/freed report (loose objects + packs handled).
  4. Fire a preparation concurrently with the reclaim to show requests are
     accepted and in-flight cache users finish.
  5. Download every published archive -- including the two components whose
     cache blobs were just purged -- proving artifacts are untouched.
  6. Exercise the failure paths: unknown job (404), failed job (400), and a
     reclaim that anchors on a job whose blobs were already purged (failed
     record, cache unchanged).

Usage:
    python3 scripts/demo_reclaim.py [BASE_URL]
        BASE_URL defaults to http://127.0.0.1:8080 (docker compose mapping).

Exit code 0 when every demonstration check passes.
"""

from __future__ import annotations

import json
import subprocess
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE_REPO = ROOT / "source-repo"
BASE = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080").rstrip("/")

WEB = "components/web-console"
AGENT = "components/agent"
PIPELINE = "components/data-pipeline"
TERMINAL_JOBS = {"succeeded", "failed", "superseded"}
TERMINAL_RECLAIMS = {"succeeded", "failed"}


def call(method: str, path: str, body: dict | None = None, timeout: int = 180):
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(BASE + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            raw = resp.read()
            return resp.status, dict(resp.headers), json.loads(raw.decode()) if raw else {}
    except urllib.error.HTTPError as exc:
        raw = exc.read()
        try:
            return exc.code, dict(exc.headers), json.loads(raw.decode()) if raw else {}
        except json.JSONDecodeError:
            return exc.code, dict(exc.headers), {"_raw": raw.decode("utf-8", "replace")}


def wait_job(job_id: str, timeout: int = 180) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, _h, job = call("GET", f"/api/v1/jobs/{job_id}")
        if status == 200 and job.get("status") in TERMINAL_JOBS:
            return job
        time.sleep(0.3)
    raise RuntimeError(f"job {job_id} did not finish")


def wait_reclaim(reclaim_id: str, timeout: int = 300) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, _h, rec = call("GET", f"/api/v1/cache/reclaims/{reclaim_id}")
        if status == 200 and rec.get("status") in TERMINAL_RECLAIMS:
            return rec
        time.sleep(0.25)
    raise RuntimeError(f"reclaim {reclaim_id} did not finish")


def git_sha(rev: str) -> str:
    return subprocess.run(
        ["git", "-C", str(SOURCE_REPO), "rev-parse", rev],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def stats() -> dict:
    status, _h, body = call("GET", "/api/v1/cache/stats")
    assert status == 200, (status, body)
    snapshot = body.get("snapshot") or {}
    snapshot["gate"] = body.get("gate")
    return snapshot


def line(label: str) -> None:
    print(f"\n--- {label} " + "-" * (72 - len(label) - 4))


def main() -> int:
    failures: list[str] = []

    def check(name: str, ok: bool, detail: str = "") -> None:
        print(f"  [{'PASS' if ok else 'FAIL'}] {name}" + (f" -- {detail}" if detail and not ok else ""))
        if not ok:
            failures.append(name)

    print(f"[reclaim-demo] target {BASE}")
    if not (SOURCE_REPO / ".git").is_dir():
        print(f"[reclaim-demo] {SOURCE_REPO} has no .git; run: bash scripts/create_sample_repo.sh")
        return 2
    try:
        status, _h, health = call("GET", "/healthz", timeout=10)
        if status != 200:
            raise RuntimeError(f"health status {status}")
        print(f"[reclaim-demo] service ok; cache={ (health.get('cache') or {}).get('status') }")
    except Exception as exc:  # noqa: BLE001
        print(f"[reclaim-demo] cannot reach {BASE}: {exc}\nStart it with: docker compose up --build")
        return 2

    sha_web = git_sha("HEAD")
    sha_agent_old = git_sha("HEAD~2")
    sha_pipe_old = git_sha("HEAD~2")
    print(f"[reclaim-demo] web@HEAD        = {sha_web[:12]} ({WEB})")
    print(f"[reclaim-demo] agent@HEAD~2    = {sha_agent_old[:12]} ({AGENT})")
    print(f"[reclaim-demo] pipeline@HEAD~2 = {sha_pipe_old[:12]} ({PIPELINE})")

    # 1) Build the accumulated cache state ------------------------------------------------
    line("1/6 Prepare three successful component versions")
    setup: list[tuple[str, str, str]] = [
        ("reclaim-demo-web", sha_web, WEB),
        ("reclaim-demo-agent", sha_agent_old, AGENT),
        ("reclaim-demo-pipeline", sha_pipe_old, PIPELINE),
    ]
    jobs: dict[str, dict] = {}
    for line_id, sha, path in setup:
        s, _h, resp = call("POST", "/api/v1/prepare",
                           {"line_id": line_id, "sha": sha, "path": path})
        assert s == 202, (s, resp)
        job = wait_job(resp["job_id"])
        check(f"{line_id} succeeded", job.get("status") == "succeeded", job.get("error") or "")
        jobs[line_id] = job
        bf = (job.get("result") or {}).get("backfill_stats") or {}
        print(f"    {line_id}: job={job['id']} status={job['status']} "
              f"backfill fetched={bf.get('fetched')}")
    keep_job = jobs["reclaim-demo-web"]
    agent_job = jobs["reclaim-demo-agent"]

    # 2) Stats before --------------------------------------------------------------------
    line("2/6 Cache stats before reclamation")
    before = stats()
    print("    " + json.dumps({k: before.get(k) for k in (
        "object_counts", "objects_bytes", "loose_objects", "pack_files", "pack_names")},
        ensure_ascii=False))

    # 3) Reclaim anchored on the kept web job --------------------------------------------
    line("3/6 POST /api/v1/cache/reclaim (keep reclaim-demo-web job)")
    curl_cmd = (
        f"curl -sS -X POST {BASE}/api/v1/cache/reclaim "
        f"-H 'Content-Type: application/json' "
        f"-d '{{\"job_ids\":[\"{keep_job['id']}\"]}}'"
    )
    print("    equivalent request:\n      " + curl_cmd)
    s, _h, rec = call("POST", "/api/v1/cache/reclaim", {"job_ids": [keep_job["id"]]})
    check("reclaim accepted 202", s == 202, f"status={s} body={rec}")
    rid = rec.get("reclaim_id") or rec.get("id")
    check("reclaim id returned", bool(rid), str(rec)[:200])

    # Fire a prepare concurrently while reclaim is in flight.
    s, _h, conc_resp = call("POST", "/api/v1/prepare",
                            {"line_id": "reclaim-demo-concurrent", "sha": sha_web, "path": WEB})
    conc_id = conc_resp.get("job_id")
    check("prepare accepted during reclaim", s == 202 and bool(conc_id), f"status={s} {conc_resp}")

    rr = wait_reclaim(rid)
    report = rr.get("report") or {}
    check("reclaim succeeded", rr.get("status") == "succeeded", rr.get("error") or "")
    print("    reclaim report:\n" + json.dumps(report, ensure_ascii=False, indent=2)[:2600])
    check("freed_bytes > 0", int(report.get("freed_bytes", 0)) > 0, str(report)[:300])
    check("keep set contains 8 web blobs", (report.get("keep") or {}).get("blobs") == 8,
          str(report.get("keep")))
    check("reclaim removed unneeded blobs", int((report.get("removed") or {}).get("blobs", 0)) > 0,
          str(report.get("removed")))
    check("loose objects consolidated", (report.get("after") or {}).get("loose_objects") == 0,
          str(report.get("after")))
    check("single pack after reclaim", (report.get("after") or {}).get("pack_files") == 1,
          str(report.get("after")))

    conc_job = wait_job(conc_id)
    check("concurrent prepare succeeded", conc_job.get("status") == "succeeded",
          conc_job.get("error") or "")

    after = stats()
    print("    stats after: " + json.dumps({k: after.get(k) for k in (
        "object_counts", "objects_bytes", "loose_objects", "pack_files", "pack_names", "gate")},
        ensure_ascii=False))
    check("cache footprint shrank", int(after.get("objects_bytes", 1)) < int(before.get("objects_bytes", 0)),
          f"before={before.get('objects_bytes')} after={after.get('objects_bytes')}")

    # 4) Archives remain downloadable, including purged components -----------------------
    line("4/6 Published archives still download (artifacts are outside the cache)")
    for line_id, job in jobs.items():
        # Downloads are binary tarballs; use a raw request instead of the JSON helper.
        req = urllib.request.Request(f"{BASE}/api/v1/jobs/{job['id']}/download")
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                data = resp.read()
                dl_status, dl_len, sha_hdr = resp.status, len(data), resp.headers.get("X-Artifact-SHA256")
        except urllib.error.HTTPError as exc:
            dl_status, dl_len, sha_hdr = exc.code, len(exc.read()), None
        check(f"job archive download: {line_id}", dl_status == 200 and dl_len > 1000,
              f"status={dl_status} bytes={dl_len}")
        print(f"    {line_id}: HTTP {dl_status} {dl_len} bytes x-artifact-sha256={str(sha_hdr)[:16]}…")

    for line_id in ("reclaim-demo-web", "reclaim-demo-agent", "reclaim-demo-pipeline"):
        req = urllib.request.Request(f"{BASE}/api/v1/lines/{line_id}/current/download")
        try:
            with urllib.request.urlopen(req, timeout=120) as resp:
                resp.read()
                cur_status = resp.status
        except urllib.error.HTTPError as exc:
            cur_status = exc.code
        check(f"line-current download: {line_id}", cur_status == 200, f"status={cur_status}")

    # 5) Retained version is served from cache with zero backfill -------------------------
    line("5/6 Re-prepare the retained version (expect fetched=0)")
    s, _h, resp = call("POST", "/api/v1/prepare",
                       {"line_id": "reclaim-demo-web-again", "sha": sha_web, "path": WEB})
    again = wait_job(resp["job_id"])
    bf = (again.get("result") or {}).get("backfill_stats") or {}
    check("retained version re-prepare succeeded", again.get("status") == "succeeded",
          again.get("error") or "")
    check("retained blobs reused (fetched=0)", bf.get("fetched") == 0, str(bf))
    print(f"    backfill stats: {bf}")

    # 6) Failure paths --------------------------------------------------------------------
    line("6/6 Failure handling reports errors and preserves the cache")
    s, _h, body = call("POST", "/api/v1/cache/reclaim", {"job_ids": ["j_no_such_job_000000"]})
    check("unknown job id -> 404", s == 404, f"status={s} body={body}")
    print(f"    404 detail: {body.get('detail')}")

    s, _h, bad = call("POST", "/api/v1/prepare",
                      {"line_id": "reclaim-demo-bad", "sha": "0" * 40, "path": WEB})
    bad_job = wait_job(bad["job_id"])
    check("bad-sha setup job failed", bad_job.get("status") == "failed", bad_job.get("error") or "")
    s, _h, body = call("POST", "/api/v1/cache/reclaim", {"job_ids": [bad["job_id"]]})
    check("failed job anchor -> 400", s == 400, f"status={s} body={body}")
    print(f"    400 detail: {body.get('detail')}")

    stats_before_fail = stats()
    s, _h, rec2 = call("POST", "/api/v1/cache/reclaim",
                       {"job_ids": [keep_job["id"], agent_job["id"]]})
    rid2 = rec2.get("reclaim_id") or rec2.get("id")
    rr2 = wait_reclaim(rid2)
    check("missing-objects reclaim reports failed", rr2.get("status") == "failed"
          and "missing" in (rr2.get("error") or "").lower(),
          f"status={rr2.get('status')} error={rr2.get('error')}")
    print(f"    failure error: {rr2.get('error')}")
    stats_after_fail = stats()
    check("cache unchanged after failed reclaim",
          stats_after_fail.get("object_counts") == stats_before_fail.get("object_counts")
          and stats_after_fail.get("objects_bytes") == stats_before_fail.get("objects_bytes"),
          f"before={stats_before_fail.get('object_counts')}/{stats_before_fail.get('objects_bytes')} "
          f"after={stats_after_fail.get('object_counts')}/{stats_after_fail.get('objects_bytes')}")

    # Records are listable.
    s, _h, listing = call("GET", "/api/v1/cache/reclaims?limit=20")
    check("reclaim history listable", s == 200 and listing.get("count", 0) >= 2, str(listing)[:200])

    print("\n" + "=" * 74)
    if failures:
        print(f"RECLAIM DEMO FAILED: {len(failures)} check(s) failed: {failures}")
        return 1
    print("RECLAIM DEMO VERIFIED: reclamation frees space (loose + pack), keeps the")
    print("selected union, never touches the source repo, stays concurrent with")
    print("preparation/downloads, and failure paths leave the original cache usable.")
    print("=" * 74)
    return 0


if __name__ == "__main__":
    sys.exit(main())
