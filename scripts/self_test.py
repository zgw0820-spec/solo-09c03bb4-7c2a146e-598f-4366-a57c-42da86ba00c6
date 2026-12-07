#!/usr/bin/env python3
"""End-to-end self-test for the Source Preparation Service.

Spins up uvicorn with a fresh DATA_DIR, drives the HTTP API with the stdlib
only, and verifies:

  T1 health + genuine blob-less partial clone cache
  T2 prepare -> poll -> current -> download tarball -> extracted Git copy:
     original SHA, cone sparse-checkout, file contents, exec bits, symlinks,
     no remotes/alternates, and a scrubbed-env offline re-checkout
  T2b alias field names + synchronous wait=1
  T3 failed fetch/path does not move the line's current copy (fallback)
  T4 a delayed new version leaves the current archive downloadable and then
     publishes the newer SHA
  T5 same-line acceptance ordering: seq-1 slow job finishing after seq-2 fast
     job is marked superseded and never replaces the published copy
  T6 state and published pointer survive a service restart

Exit code is 0 only when every check passes.

Run with the project dependencies available (or with .pydeps present, as in
the local verification environment):

    python3 scripts/self_test.py
"""

from __future__ import annotations

import json
import os
import shutil
import signal
import socket
import subprocess
import sys
import tarfile
import tempfile
import time
import urllib.error
import urllib.request
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if (ROOT / ".pydeps").exists():
    sys.path.insert(0, str(ROOT / ".pydeps"))

TERMINAL = {"succeeded", "failed", "superseded"}
SOURCE_REPO = ROOT / "source-repo"
WEB = "components/web-console"
AGENT = "components/agent"
PIPELINE = "components/data-pipeline"


class Checks:
    def __init__(self) -> None:
        self.results: list[tuple[str, bool, str]] = []

    def check(self, name: str, ok: bool, detail: str = "") -> None:
        self.results.append((name, bool(ok), detail))
        mark = "PASS" if ok else "FAIL"
        print(f"  [{mark}] {name}" + (f" -- {detail}" if detail and not ok else ""), flush=True)

    def section(self, title: str) -> None:
        print(f"\n=== {title} ===", flush=True)

    @property
    def failures(self) -> list[tuple[str, str]]:
        return [(n, d) for n, ok, d in self.results if not ok]


# ---------------------------------------------------------------------------
# HTTP / git helpers
# ---------------------------------------------------------------------------

def http_request(base: str, method: str, path: str, body: dict | None = None,
                  timeout: int = 60) -> tuple[int, dict[str, str], bytes]:
    data = json.dumps(body).encode() if body is not None else None
    headers = {"Content-Type": "application/json"} if data is not None else {}
    req = urllib.request.Request(base + path, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            return resp.status, dict(resp.headers), resp.read()
    except urllib.error.HTTPError as exc:
        return exc.code, dict(exc.headers), exc.read()


def header_get(headers: dict[str, str], name: str) -> str | None:
    wanted = name.lower()
    for key, value in headers.items():
        if key.lower() == wanted:
            return value
    return None


def json_call(base: str, method: str, path: str, body: dict | None = None, timeout: int = 60):
    status, _headers, raw = http_request(base, method, path, body, timeout)
    try:
        return status, json.loads(raw.decode())
    except json.JSONDecodeError:
        return status, {"_raw": raw.decode("utf-8", "replace")}


def wait_health(base: str, timeout: int = 90) -> dict:
    deadline = time.time() + timeout
    last = ""
    while time.time() < deadline:
        try:
            status, _h, raw = http_request(base, "GET", "/healthz", timeout=5)
            if status == 200:
                return json.loads(raw)
            last = f"status={status}"
        except Exception as exc:  # noqa: BLE001
            last = str(exc)
        time.sleep(0.5)
    raise RuntimeError(f"service did not become healthy: {last}")


def poll_job(base: str, job_id: str, timeout: int = 150) -> dict:
    deadline = time.time() + timeout
    last: dict = {}
    while time.time() < deadline:
        status, job = json_call(base, "GET", f"/api/v1/jobs/{job_id}")
        if status == 200 and job.get("status") in TERMINAL:
            return job
        last = job if isinstance(job, dict) else {"raw": job}
        time.sleep(0.25)
    raise AssertionError(f"job {job_id} did not reach terminal state; last={json.dumps(last)[:800]}")


def git(args: list[str], cwd: Path | str | None = None, env: dict | None = None,
        check: bool = True, input_bytes: bytes | None = None) -> subprocess.CompletedProcess:
    proc = subprocess.run(
        ["git", "-c", "safe.directory=*", *args],
        cwd=str(cwd) if cwd else None,
        env=env,
        input=input_bytes,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
    )
    if check and proc.returncode != 0:
        raise AssertionError(
            f"git {' '.join(args)} failed rc={proc.returncode}: "
            f"{proc.stderr.decode('utf-8', 'replace')[:600]}"
        )
    return proc


def git_sha(rev: str) -> str:
    return git(["rev-parse", rev], cwd=SOURCE_REPO).stdout.decode().strip()


def pick_port() -> int:
    sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    try:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]
    finally:
        sock.close()


def start_server(data_dir: Path, port: int, log_path: Path):
    pydeps = ROOT / ".pydeps"
    env = os.environ.copy()
    extra_pp = str(pydeps) if pydeps.exists() else ""
    if extra_pp:
        env["PYTHONPATH"] = extra_pp + (os.pathsep + env["PYTHONPATH"] if env.get("PYTHONPATH") else "")
    env.update({
        "DATA_DIR": str(data_dir),
        "SOURCE_REPO": str(SOURCE_REPO),
        "SOURCE_URL": f"file://{SOURCE_REPO}",
        "APP_HOST": "127.0.0.1",
        "APP_PORT": str(port),
        "WORKER_CONCURRENCY": "4",
        "LOG_LEVEL": "INFO",
    })
    log_fh = open(log_path, "wb")
    proc = subprocess.Popen(
        [sys.executable, "-m", "uvicorn", "app.main:app",
         "--host", "127.0.0.1", "--port", str(port)],
        cwd=str(ROOT), env=env, stdout=log_fh, stderr=subprocess.STDOUT,
        start_new_session=True,
    )
    return proc, log_fh


def stop_server(proc: subprocess.Popen, log_fh) -> None:
    try:
        os.killpg(os.getpgid(proc.pid), signal.SIGTERM)
    except ProcessLookupError:
        pass
    try:
        proc.wait(timeout=20)
    except subprocess.TimeoutExpired:
        try:
            os.killpg(os.getpgid(proc.pid), signal.SIGKILL)
        except ProcessLookupError:
            pass
        proc.wait(timeout=10)
    log_fh.close()


def download(base: str, path: str, dest: Path) -> tuple[int, dict[str, str]]:
    status, headers, raw = http_request(base, "GET", path, timeout=120)
    dest.parent.mkdir(parents=True, exist_ok=True)
    dest.write_bytes(raw)
    return status, headers


def verify_git_copy(copy_dir: Path, sha: str, path: str, checks: Checks, label: str) -> list[tuple]:
    head = git(["rev-parse", "HEAD"], cwd=copy_dir).stdout.decode().strip()
    checks.check(f"{label} HEAD == {sha[:12]}", head == sha, f"got {head}")

    sparse = git(["sparse-checkout", "list"], cwd=copy_dir).stdout.decode().split()
    checks.check(f"{label} sparse-checkout scopes {path}",
                 any(path in token for token in sparse), f"list={sparse}")

    remotes = git(["remote"], cwd=copy_dir).stdout.decode().split()
    checks.check(f"{label} no git remotes", remotes == [], f"remotes={remotes}")

    alternates = copy_dir / ".git" / "objects" / "info" / "alternates"
    checks.check(f"{label} no object alternates", not alternates.exists())

    entries: list[tuple] = []
    out = git(["ls-tree", "-r", sha, "--", path], cwd=SOURCE_REPO).stdout.decode("utf-8", "replace")
    for line in out.splitlines():
        if "\t" not in line:
            continue
        meta, name = line.split("\t", 1)
        mode, kind, oid = meta.split()
        entries.append((mode, kind, oid, name))

    checks.check(f"{label} target has entries", len(entries) > 0, f"path={path}")
    for mode, kind, oid, name in entries:
        fp = copy_dir / name
        if kind == "commit":
            continue
        if mode == "120000":
            checks.check(f"{label} symlink preserved: {name}", fp.is_symlink(), "not a symlink")
            want_target = git(["cat-file", "blob", oid], cwd=SOURCE_REPO).stdout
            try:
                got_target = os.readlink(fp).encode("utf-8")
            except OSError:
                got_target = b"<missing>"
            checks.check(f"{label} symlink target content: {name}", got_target == want_target,
                         f"{got_target!r} != {want_target!r}")
        else:
            checks.check(f"{label} file present: {name}", fp.is_file(), "missing")
            want_bytes = git(["cat-file", "blob", oid], cwd=SOURCE_REPO).stdout
            got_bytes = fp.read_bytes() if fp.is_file() else b""
            checks.check(f"{label} content matches source: {name}", got_bytes == want_bytes)
            if mode == "100755":
                mode_bits = fp.stat().st_mode & 0o777 if fp.exists() else 0
                checks.check(f"{label} exec bit preserved: {name}", bool(mode_bits & 0o111),
                             f"mode={mode_bits:o}")
    return entries


def offline_recheckout(tar_extract_dir: Path, sha: str, checks: Checks, label: str) -> Path:
    """Copy an extracted artifact, wipe the worktree and re-checkout offline."""
    src_copy = tar_extract_dir / "git-copy"
    trial = tar_extract_dir / "offline-trial"
    if trial.exists():
        shutil.rmtree(trial)
    shutil.copytree(src_copy, trial, symlinks=True)
    for child in list(trial.iterdir()):
        if child.name == ".git":
            continue
        if child.is_symlink() or child.is_file():
            child.unlink()
        else:
            shutil.rmtree(child, ignore_errors=True)

    home = tar_extract_dir / "offline-home"
    home.mkdir(exist_ok=True)
    clean_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "LANG": "C.UTF-8",
        "HOME": str(home),
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_SYSTEM": "/dev/null",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_NO_LAZY_FETCH": "1",
    }
    proc = subprocess.run(
        ["git", "-c", "safe.directory=*", "-C", str(trial), "checkout", "-f", "--detach", sha],
        stdout=subprocess.PIPE, stderr=subprocess.PIPE, env=clean_env,
    )
    checks.check(f"{label} scrubbed-env offline re-checkout rc=0",
                 proc.returncode == 0, proc.stderr.decode("utf-8", "replace")[-600:])
    return trial


# ---------------------------------------------------------------------------
# scenarios
# ---------------------------------------------------------------------------

def scenario_health_and_cache(base: str, checks: Checks) -> dict:
    checks.section("T1 health + partial clone cache")
    health = wait_health(base)
    checks.check("GET /healthz status ok", health.get("status") == "ok", str(health)[:300])
    cache = health.get("cache") or {}
    checks.check("cache bootstrap created/reused", cache.get("status") in ("created", "reused"),
                 str(cache)[:400])
    checks.check("cache filter is blob:none", cache.get("partial_clone_filter") == "blob:none",
                 str(cache.get("partial_clone_filter")))
    counts = cache.get("object_counts") or {}
    checks.check("cache holds commits+trees", counts.get("commit", 0) >= 3 and counts.get("tree", 0) >= 10,
                 str(counts))
    checks.check("cache holds NO blobs after partial clone", counts.get("blob", 0) == 0, str(counts))
    return health


def scenario_basic_flow(base: str, data_dir: Path, checks: Checks) -> dict:
    checks.section("T2 prepare -> poll -> download -> verify Git copy")
    sha_head = git_sha("HEAD")
    line = "selftest-web"

    status, resp = json_call(base, "POST", "/api/v1/prepare",
                             {"line_id": line, "sha": sha_head, "path": WEB})
    checks.check("POST /api/v1/prepare -> 202", status == 202, f"status={status} resp={resp}")
    job_id = resp.get("job_id") or resp.get("id")
    checks.check("response carries job id + seq", bool(job_id) and resp.get("seq") == 1, str(resp)[:300])

    job = poll_job(base, job_id)
    checks.check("job succeeded", job.get("status") == "succeeded",
                 f"status={job.get('status')} error={job.get('error')}")
    result = job.get("result") or {}
    stats = result.get("checkout_stats") or {}
    bf = result.get("backfill_stats") or {}
    expected_entries = git(["ls-tree", "-r", sha_head, "--", WEB], cwd=SOURCE_REPO).stdout.decode()
    expected_blob_count = sum(
        1 for line in expected_entries.splitlines()
        if len(line.split("\t", 1)[0].split()) >= 2 and line.split("\t", 1)[0].split()[1] == "blob"
    )
    checks.check("target file count reported", stats.get("files", 0) >= 4, str(stats))
    checks.check("symlink count reported >= 2", stats.get("symlinks", 0) >= 2, str(stats))
    checks.check("executable count reported >= 1", stats.get("executables", 0) >= 1, str(stats))
    checks.check("backfill fetched exactly target blobs",
                 bf.get("fetched") == expected_blob_count and bf.get("requested") == expected_blob_count,
                 f"bf={bf} expected={expected_blob_count}")
    checks.check("offline trial passed (service-side)",
                 (result.get("offline_trial_stats") or {}).get("files", 0) >= 4,
                 str(result.get("offline_trial_stats")))

    status, current = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("GET line current -> 200", status == 200, str(current)[:300])
    cur = current.get("current") or {}
    checks.check("current points at this job/SHA", cur.get("job_id") == job_id and cur.get("sha") == sha_head,
                 str(cur)[:300])

    tar_path = data_dir / "downloads" / f"{line}.tar.gz"
    dl_status, headers = download(base, f"/api/v1/lines/{line}/current/download", tar_path)
    checks.check("current download -> 200 gzip", dl_status == 200 and tar_path.stat().st_size > 100,
                 f"status={dl_status} size={tar_path.stat().st_size if tar_path.exists() else 0}")
    if dl_status != 200:
        return {"line": line, "job_id": job_id, "sha": sha_head}

    import hashlib
    actual_sha = hashlib.sha256(tar_path.read_bytes()).hexdigest()
    checks.check("archive sha256 matches pointer/header",
                 actual_sha == cur.get("archive_sha256")
                 and header_get(headers, "X-Artifact-SHA256") == cur.get("archive_sha256"),
                 f"actual={actual_sha[:16]} expected={str(cur.get('archive_sha256'))[:16]} "
                 f"hdr={header_get(headers, 'X-Artifact-SHA256')}")

    extract_dir = data_dir / "extract-t2"
    if extract_dir.exists():
        shutil.rmtree(extract_dir)
    extract_dir.mkdir(parents=True)
    try:
        with tarfile.open(tar_path, "r:gz") as tf:
            tf.extractall(extract_dir)
    except (tarfile.TarError, OSError) as exc:
        checks.check("tarball is a valid gzip tar", False, str(exc))
        return {"line": line, "job_id": job_id, "sha": sha_head}
    checks.check("tarball contains git-copy/.git", (extract_dir / "git-copy" / ".git").is_dir())
    info = json.loads((extract_dir / "PREPARE_INFO.json").read_text())
    checks.check("PREPARE_INFO pins SHA+path", info.get("sha") == sha_head and info.get("path") == WEB,
                 str({k: info.get(k) for k in ("sha", "path", "job_id")}))

    verify_git_copy(extract_dir / "git-copy", sha_head, WEB, checks, "T2 artifact")
    trial = offline_recheckout(extract_dir, sha_head, checks, "T2 delivered copy")
    verify_git_copy(trial, sha_head, WEB, checks, "T2 offline trial copy")
    return {"line": line, "job_id": job_id, "sha": sha_head}


def scenario_aliases_and_wait(base: str, checks: Checks) -> None:
    checks.section("T2b alias fields + wait=true + root prefix")
    sha_head = git_sha("HEAD")
    status, resp = json_call(base, "POST", "/api/prepare", {
        "build_line": "alias-line", "commit": sha_head, "directory": AGENT,
    })
    checks.check("root-level /prepare with aliases -> 202", status == 202, f"{status} {resp}")
    job_id = resp.get("job_id")
    job = poll_job(base, job_id)
    checks.check("alias request succeeded for components/agent",
                 job.get("status") == "succeeded" and job.get("line_id") == "alias-line",
                 f"{job.get('status')} {job.get('error')}")

    status, resp = json_call(base, "POST", "/api/v1/prepare", {
        "line_id": "wait-line", "sha": sha_head, "path": PIPELINE, "wait": True,
    }, timeout=180)
    checks.check("wait=true returns terminal 200", status == 200 and resp.get("status") == "succeeded",
                 f"status={status} resp={str(resp)[:300]}")

    status, listing = json_call(base, "GET", "/api/v1/jobs?line_id=alias-line")
    checks.check("jobs list filtered by line", status == 200 and listing.get("count", 0) >= 1,
                 str(listing)[:200])


def scenario_fallback(base: str, data_dir: Path, checks: Checks) -> dict:
    checks.section("T3 failure keeps current copy (fallback)")
    line = "selftest-fallback"
    sha_old = git_sha("HEAD~1")

    status, resp = json_call(base, "POST", "/api/v1/prepare",
                             {"line_id": line, "sha": sha_old, "path": AGENT})
    good_id = resp["job_id"]
    good = poll_job(base, good_id)
    checks.check("baseline good job succeeded", good.get("status") == "succeeded", good.get("error") or "")

    status, cur = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("baseline current published", status == 200 and cur["current"]["job_id"] == good_id)
    baseline_archive_sha = cur["current"]["archive_sha256"]

    status, bad = json_call(base, "POST", "/api/v1/prepare",
                            {"line_id": line, "sha": "0" * 40, "path": AGENT})
    bad_job = poll_job(base, bad["job_id"])
    checks.check("unknown SHA job failed", bad_job.get("status") == "failed" and bool(bad_job.get("error")),
                 f"{bad_job.get('status')} {bad_job.get('error')}")

    status, bad_path = json_call(base, "POST", "/api/v1/prepare",
                                 {"line_id": line, "sha": git_sha("HEAD"), "path": "components/nope"})
    bad_path_job = poll_job(base, bad_path["job_id"])
    checks.check("missing directory job failed", bad_path_job.get("status") == "failed",
                 f"{bad_path_job.get('status')} {bad_path_job.get('error')}")

    status, cur2 = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("current unchanged after failures",
                 status == 200 and cur2["current"]["job_id"] == good_id
                 and cur2["current"]["archive_sha256"] == baseline_archive_sha,
                 str(cur2.get("current", {}).get("job_id")))

    dl = data_dir / "downloads" / "fallback-current.tar.gz"
    dl_status, _h = download(base, f"/api/v1/lines/{line}/current/download", dl)
    import hashlib
    checks.check("current archive still downloadable after failures",
                 dl_status == 200 and hashlib.sha256(dl.read_bytes()).hexdigest() == baseline_archive_sha)
    return {"line": line, "good_id": good_id, "sha_old": sha_old}


def scenario_live_update(base: str, data_dir: Path, checks: Checks, ctx: dict) -> None:
    checks.section("T4 new version prepares while old current stays downloadable")
    line = ctx["line"]
    sha_new = git_sha("HEAD")

    status, resp = json_call(base, "POST", "/api/v1/prepare", {
        "line_id": line, "sha": sha_new, "path": AGENT, "delay_seconds": 2.0,
    })
    new_id = resp["job_id"]
    new_seq = resp.get("seq")
    checks.check("delayed new-version request accepted (next seq)", new_seq == 4,
                 f"resp seq={new_seq} (T3 used seqs 1-3 on this line)")

    # While the new job is sleeping/preparing, the old copy must still be served.
    time.sleep(0.4)
    old_tar = data_dir / "downloads" / "live-old.tar.gz"
    dl_status, _h = download(base, f"/api/v1/lines/{line}/current/download", old_tar)
    status, cur = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("old current still served during preparation",
                 dl_status == 200 and cur["current"]["job_id"] == ctx["good_id"],
                 f"dl={dl_status} cur={cur.get('current', {}).get('job_id')}")
    extract = data_dir / "extract-live-old"
    if extract.exists():
        shutil.rmtree(extract)
    extract.mkdir(parents=True)
    with tarfile.open(old_tar, "r:gz") as tf:
        tf.extractall(extract)
    old_info = json.loads((extract / "PREPARE_INFO.json").read_text())
    checks.check("served old copy pins the old SHA", old_info.get("sha") == ctx["sha_old"],
                 f"old_info sha={old_info.get('sha')}")

    new_job = poll_job(base, new_id, timeout=90)
    checks.check("new-version job succeeded", new_job.get("status") == "succeeded", new_job.get("error") or "")

    status, cur_new = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    c = cur_new.get("current") or {}
    checks.check("current switched to new job/SHA",
                 c.get("job_id") == new_id and c.get("sha") == sha_new and c.get("seq") == new_seq,
                 str(c)[:300])

    new_tar = data_dir / "downloads" / "live-new.tar.gz"
    download(base, f"/api/v1/lines/{line}/current/download", new_tar)
    extract2 = data_dir / "extract-live-new"
    if extract2.exists():
        shutil.rmtree(extract2)
    extract2.mkdir(parents=True)
    with tarfile.open(new_tar, "r:gz") as tf:
        tf.extractall(extract2)
    verify_git_copy(extract2 / "git-copy", sha_new, AGENT, checks, "T4 new current")
    ctx["new_id"] = new_id


def scenario_ordering(base: str, checks: Checks) -> dict:
    checks.section("T5 same-line out-of-order completion must not overwrite")
    line = "selftest-order"
    sha_c1 = git_sha("HEAD~2")
    sha_head = git_sha("HEAD")

    # A is accepted first (seq 1) but deliberately slow.
    status, a = json_call(base, "POST", "/api/v1/prepare", {
        "line_id": line, "sha": sha_c1, "path": PIPELINE, "delay_seconds": 3.0,
    })
    checks.check("request A accepted seq=1", status == 202 and a.get("seq") == 1, str(a)[:200])
    id_a = a["job_id"]

    # B is accepted later (seq 2) and finishes quickly.
    status, b = json_call(base, "POST", "/api/v1/prepare", {
        "line_id": line, "sha": sha_head, "path": WEB, "delay_seconds": 0,
    })
    checks.check("request B accepted seq=2", status == 202 and b.get("seq") == 2, str(b)[:200])
    id_b = b["job_id"]

    job_b = poll_job(base, id_b, timeout=90)
    checks.check("B (later) succeeded and published",
                 job_b.get("status") == "succeeded" and job_b.get("published") is True,
                 f"{job_b.get('status')} {job_b.get('error')}")

    status, cur = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("current is B immediately after B completes",
                 cur["current"]["job_id"] == id_b and cur["current"]["seq"] == 2,
                 str(cur.get("current", {}).get("job_id")))

    # Now A (accepted first, slow) completes.
    job_a = poll_job(base, id_a, timeout=90)
    checks.check("A (earlier) ends as superseded, not published",
                 job_a.get("status") == "superseded" and job_a.get("published") is False,
                 f"status={job_a.get('status')} error={job_a.get('error')}")

    status, cur2 = json_call(base, "GET", f"/api/v1/lines/{line}/current")
    checks.check("current still B after A completes",
                 cur2["current"]["job_id"] == id_b and cur2["current"]["seq"] == 2,
                 str(cur2.get("current", {}).get("job_id")))

    # A's own archive was still built and remains downloadable by job id.
    dl_status, _h, _raw = http_request(base, "GET", f"/api/v1/jobs/{id_a}/download", timeout=60)
    checks.check("superseded A archive remains fetchable by job id", dl_status == 200,
                 f"status={dl_status}")

    status, listing = json_call(base, "GET", f"/api/v1/jobs?line_id={line}")
    ids = {j["id"]: j["status"] for j in listing.get("jobs", [])}
    checks.check("job listing shows A superseded / B succeeded",
                 ids.get(id_a) == "superseded" and ids.get(id_b) == "succeeded", str(ids))

    return {"line": line, "id_a": id_a, "id_b": id_b, "sha_b": sha_head}


def scenario_restart(base: str, checks: Checks, order_ctx: dict, fallback_ctx: dict) -> None:
    checks.section("T6 state survives service restart")
    if order_ctx.get("line"):
        line = order_ctx["line"]
        status, cur = json_call(base, "GET", f"/api/v1/lines/{line}/current")
        checks.check("ordering current survives restart",
                     status == 200 and cur.get("current", {}).get("job_id") == order_ctx.get("id_b"),
                     str(cur)[:200])
        status, job_a = json_call(base, "GET", f"/api/v1/jobs/{order_ctx['id_a']}")
        checks.check("superseded job record survives restart",
                     status == 200 and job_a.get("status") == "superseded")
        dl_status, _h, _raw = http_request(base, "GET",
                                           f"/api/v1/lines/{line}/current/download", timeout=60)
        checks.check("current archive downloadable after restart", dl_status == 200, f"status={dl_status}")
    if fallback_ctx.get("good_id"):
        status, job_good = json_call(base, "GET", f"/api/v1/jobs/{fallback_ctx['good_id']}")
        checks.check("fallback baseline job survives restart",
                     status == 200 and job_good.get("status") == "succeeded")
    health = wait_health(base, timeout=60)
    checks.check("cache reused after restart", (health.get("cache") or {}).get("status") == "reused",
                 str(health.get("cache", {}).get("status")))


# ---------------------------------------------------------------------------
# main
# ---------------------------------------------------------------------------

def main() -> int:
    checks = Checks()
    print(f"ROOT={ROOT}", flush=True)

    if not SOURCE_REPO.is_dir() or not (SOURCE_REPO / ".git").is_dir():
        print("sample source repo missing; running scripts/create_sample_repo.sh ...", flush=True)
        proc = subprocess.run(["bash", str(ROOT / "scripts" / "create_sample_repo.sh")],
                              cwd=str(ROOT), capture_output=True, text=True)
        print(proc.stdout[-2000:])
        if proc.returncode != 0:
            print(proc.stderr[-2000:])
            checks.check("sample repo creation", False, "create_sample_repo.sh failed")
            return _summary(checks)

    data_dir = Path(os.environ.get("SELFTEST_DATA_DIR") or tempfile.mkdtemp(prefix="sp-prep-selftest-"))
    data_dir.mkdir(parents=True, exist_ok=True)
    print(f"DATA_DIR={data_dir}", flush=True)

    port = int(os.environ.get("SELFTEST_PORT") or pick_port())
    base = f"http://127.0.0.1:{port}"
    log1 = data_dir / "server-1.log"
    proc1, fh1 = start_server(data_dir, port, log1)
    try:
        try:
            wait_health(base)
        except Exception as exc:  # noqa: BLE001
            print("server #1 failed to start; log tail:\n", _tail(log1))
            checks.check("server #1 startup", False, str(exc))
            return _summary(checks)

        def run_scenario(name: str, fn, *args):
            try:
                return fn(*args)
            except Exception as exc:  # noqa: BLE001 - record and continue other flows
                import traceback
                traceback.print_exc()
                checks.check(name, False, f"scenario raised {type(exc).__name__}: {exc}")
                return None

        run_scenario("T1 health/cache", scenario_health_and_cache, base, checks)
        run_scenario("T2 basic flow", scenario_basic_flow, base, data_dir, checks)
        run_scenario("T2b aliases/wait", scenario_aliases_and_wait, base, checks)
        fallback_ctx = run_scenario("T3 fallback", scenario_fallback, base, data_dir, checks) or {}
        if fallback_ctx.get("good_id"):
            run_scenario("T4 live update", scenario_live_update, base, data_dir, checks, fallback_ctx)
        order_ctx = run_scenario("T5 ordering", scenario_ordering, base, checks) or {}
    finally:
        stop_server(proc1, fh1)

    # Restart with the same DATA_DIR.
    log2 = data_dir / "server-2.log"
    proc2, fh2 = start_server(data_dir, port, log2)
    try:
        try:
            wait_health(base)
            if order_ctx.get("id_b") or fallback_ctx.get("good_id"):
                scenario_restart(base, checks, order_ctx, fallback_ctx)
            else:
                checks.check("T6 restart (skipped: prior contexts missing)", False, "no state to verify")
        except Exception as exc:  # noqa: BLE001
            print("restart phase error:", exc)
            print(_tail(log2))
            checks.check("restart phase", False, str(exc))
    finally:
        stop_server(proc2, fh2)

    return _summary(checks)


def _tail(path: Path, n: int = 60) -> str:
    try:
        lines = path.read_text(errors="replace").splitlines()
        return "\n".join(lines[-n:])
    except OSError:
        return f"(no log at {path})"


def _summary(checks: Checks) -> int:
    total = len(checks.results)
    failed = checks.failures
    print(f"\n{'='*70}\nSELF-TEST SUMMARY: {total - len(failed)}/{total} checks passed")
    if failed:
        print("FAILURES:")
        for name, detail in failed:
            print(f"  - {name} :: {detail[:300]}")
        print("\nSELF-TEST RESULT: FAIL")
        return 1
    print("SELF-TEST RESULT: PASS")
    return 0


if __name__ == "__main__":
    sys.exit(main())
