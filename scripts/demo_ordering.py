#!/usr/bin/env python3
"""Demonstrate the same-line ordering guarantee against a running service.

Scenario (see README "Ordering guarantee"):
  1. Request A for build line ORDER-LINE is accepted first (seq 1) and asks
     for an artificial 3 s processing delay.
  2. Request B for the same line is accepted second (seq 2) with no delay and
     finishes quickly and publishes.
  3. A finishes later.  The service must mark A ``superseded`` and keep B as
     the line's current published copy.

Usage: python3 scripts/demo_ordering.py [BASE_URL]
       BASE_URL defaults to http://127.0.0.1:8080 (docker compose mapping).
"""

from __future__ import annotations

import json
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
SOURCE_REPO = ROOT / "source-repo"
LINE = "ordering-demo"
TERMINAL = {"succeeded", "failed", "superseded"}


def call(base: str, method: str, path: str, body: dict | None = None):
    data = json.dumps(body).encode() if body is not None else None
    req = urllib.request.Request(
        base + path, data=data,
        headers={"Content-Type": "application/json"}, method=method,
    )
    try:
        with urllib.request.urlopen(req, timeout=60) as resp:
            return resp.status, json.loads(resp.read().decode())
    except urllib.error.HTTPError as exc:
        return exc.code, json.loads(exc.read().decode())


def wait_job(base: str, job_id: str, timeout: int = 120) -> dict:
    deadline = time.time() + timeout
    while time.time() < deadline:
        status, job = call(base, "GET", f"/api/v1/jobs/{job_id}")
        if status == 200 and job.get("status") in TERMINAL:
            return job
        time.sleep(0.3)
    raise RuntimeError(f"job {job_id} timed out")


def git_sha(rev: str) -> str:
    import subprocess
    return subprocess.run(
        ["git", "-C", str(SOURCE_REPO), "rev-parse", rev],
        capture_output=True, text=True, check=True,
    ).stdout.strip()


def main() -> int:
    base = (sys.argv[1] if len(sys.argv) > 1 else "http://127.0.0.1:8080").rstrip("/")
    print(f"[ordering-demo] target {base}")
    try:
        status, health = call(base, "GET", "/healthz")
        if status != 200:
            raise RuntimeError(f"health status {status}")
        print(f"[ordering-demo] service ok; cache={health.get('cache', {}).get('status')}")
    except Exception as exc:  # noqa: BLE001
        print(f"[ordering-demo] cannot reach service at {base}: {exc}\n"
              f"Start it with: docker compose up --build")
        return 2

    sha_old = git_sha("HEAD~2")
    sha_head = git_sha("HEAD")
    print(f"[ordering-demo] SHA A (older component) = {sha_old[:12]}")
    print(f"[ordering-demo] SHA B (HEAD)          = {sha_head[:12]}")

    print("\n[1] Accept A first with a 3s artificial delay ...")
    s, a = call(base, "POST", "/api/v1/prepare", {
        "line_id": LINE, "sha": sha_old, "path": "components/data-pipeline",
        "delay_seconds": 3.0,
    })
    assert s == 202, (s, a)
    id_a, seq_a = a["job_id"], a["seq"]
    print(f"    A accepted: id={id_a} seq={seq_a} status={a['status']}")

    print("[2] Accept B second, no delay (should finish and publish first) ...")
    s, b = call(base, "POST", "/api/v1/prepare", {
        "line_id": LINE, "sha": sha_head, "path": "components/web-console",
    })
    assert s == 202, (s, b)
    id_b, seq_b = b["job_id"], b["seq"]
    print(f"    B accepted: id={id_b} seq={seq_b} status={b['status']}")

    print("[3] Wait for B ...")
    job_b = wait_job(base, id_b)
    print(f"    B terminal: {job_b['status']} published={job_b.get('published')}")
    assert job_b["status"] == "succeeded", job_b.get("error")

    s, cur = call(base, "GET", f"/api/v1/lines/{LINE}/current")
    current_id = cur["current"]["job_id"]
    print(f"[4] Current published copy now: {current_id} (seq={cur['current']['seq']})")
    assert current_id == id_b, "B should be current"

    print("[5] Wait for the slow A to finish ...")
    job_a = wait_job(base, id_a)
    print(f"    A terminal: {job_a['status']} published={job_a.get('published')}")

    s, cur2 = call(base, "GET", f"/api/v1/lines/{LINE}/current")
    final_id = cur2["current"]["job_id"]
    print(f"[6] Current after A completes: {final_id} (seq={cur2['current']['seq']})")

    ok = (job_a["status"] == "superseded" and job_a.get("published") is False
          and final_id == id_b and seq_b > seq_a)
    print("\n" + ("ORDERING GUARANTEE VERIFIED: slow earlier request A did NOT "
                  "overwrite later published B." if ok else "ORDERING DEMO FAILED"))
    return 0 if ok else 1


if __name__ == "__main__":
    sys.exit(main())
