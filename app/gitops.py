"""Git mechanics for path-scoped source preparation.

Pipeline per prepare job:

1. A bare **partial clone** cache (``--filter=blob:none``) already holds every
   commit and tree of the origin monorepo.  It is bootstrapped once and synced
   with ``git fetch --filter=blob:none``.
2. For ``(sha, path)`` we enumerate the tree objects and the blobs referenced
   by the target directory at that SHA.  Blobs already present in the cache
   are skipped; only the missing target blobs are packed straight from the
   local source repository and unpacked into the cache -- the "回源只补取目标
   目录缺失的 blob" step.
3. A fresh standalone repository is created per job and receives exactly the
   objects required to pin the original SHA: the commit, the root tree, all
   trees reachable at the SHA (so sparse-checkout machinery is happy) and the
   target directory's blobs (symlinks included, mode bits included).
4. The repository is configured for cone sparse-checkout of ``path`` and the
   original SHA is checked out detached.  File modes, contents and symlinks
   are verified against the source tree.
5. An **offline trial** copies the artifact, wipes the working tree and
   re-runs the checkout with a scrubbed environment (no global/system git
   config, no prompt, no lazy fetch).  The artifact has no remote and no
   alternates, so success proves independence from both the source repo and
   the cache.
6. The verified Git copy is packed into a tar.gz (symlinks and modes survive
   tar) together with a ``PREPARE_INFO.json`` manifest.
"""

from __future__ import annotations

import logging
import os
import shutil
import subprocess
import threading
import tarfile  # noqa: F401  (archive helper uses the stdlib tarfile below)
import uuid
from contextlib import contextmanager
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any, Iterable, Sequence

from .config import settings

log = logging.getLogger("prep.gitops")

# Serializes cache bootstrap/sync across worker threads (single uvicorn process).
_CACHE_LOCK = threading.RLock()


class CacheGate:
    """Fair read/write gate for the cache object store.

    A preparation job holds a *shared* read lease for its whole
    cache-touching segment (resolve/collect/backfill/build pack).  Cache
    reclamation holds the *exclusive* lease while it rewrites the object
    store.  Once a writer is queued, new readers wait behind it, so
    maintenance cannot be starved by continuous arrivals; readers already
    inside their critical section finish first and keep using their objects.
    """

    def __init__(self) -> None:
        self._cond = threading.Condition(threading.RLock())
        self._readers = 0
        self._writer = False
        self._writers_waiting = 0

    @contextmanager
    def read(self):
        with self._cond:
            while self._writer or self._writers_waiting > 0:
                self._cond.wait()
            self._readers += 1
        try:
            yield
        finally:
            with self._cond:
                self._readers -= 1
                if self._readers == 0:
                    self._cond.notify_all()

    @contextmanager
    def exclusive(self):
        with self._cond:
            self._writers_waiting += 1
            while self._writer or self._readers > 0:
                self._cond.wait()
            self._writers_waiting -= 1
            self._writer = True
        try:
            yield
        finally:
            with self._cond:
                self._writer = False
                self._cond.notify_all()

    def status(self) -> dict[str, int]:
        with self._cond:
            return {
                "active_readers": self._readers,
                "writer_active": 1 if self._writer else 0,
                "writers_waiting": self._writers_waiting,
            }


# Process-wide gate shared by preparation workers and the reclaim manager.
cache_gate = CacheGate()


class GitError(RuntimeError):
    """A git subprocess failed."""

    def __init__(self, argv: Sequence[str], returncode: int, stdout: bytes, stderr: bytes):
        self.argv = list(argv)
        self.returncode = returncode
        self.stdout = stdout or b""
        self.stderr = stderr or b""
        detail = self.stderr.decode("utf-8", "replace").strip()
        if len(detail) > 1200:
            detail = detail[-1200:]
        super().__init__(
            f"git command failed (rc={returncode}): {' '.join(self.argv[:8])}\n{detail}"
        )


class SourceRepoError(RuntimeError):
    pass


class TrialCheckError(RuntimeError):
    pass


# ---------------------------------------------------------------------------
# subprocess helpers
# ---------------------------------------------------------------------------

def _base_env(clean: bool = False) -> dict[str, str]:
    if clean:
        return {
            "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
            "LANG": os.environ.get("LANG", "C.UTF-8"),
            "LC_ALL": os.environ.get("LC_ALL", "C.UTF-8"),
            "HOME": os.environ.get("HOME", "/tmp"),
        }
    env = os.environ.copy()
    env["GIT_TERMINAL_PROMPT"] = "0"
    # Defensive defaults for the upload-pack side of file:// transports.
    env.setdefault("GIT_CONFIG_COUNT", "3")
    env.setdefault("GIT_CONFIG_KEY_0", "uploadpack.allowFilter")
    env.setdefault("GIT_CONFIG_VALUE_0", "true")
    env.setdefault("GIT_CONFIG_KEY_1", "uploadpack.allowReachableSHA1InWant")
    env.setdefault("GIT_CONFIG_VALUE_1", "true")
    env.setdefault("GIT_CONFIG_KEY_2", "uploadpack.allowAnySHA1InWant")
    env.setdefault("GIT_CONFIG_VALUE_2", "true")
    return env


def run_git(
    args: Sequence[str],
    *,
    cwd: str | Path | None = None,
    input_bytes: bytes | None = None,
    stdin_file: str | Path | None = None,
    env: dict[str, str] | None = None,
    clean_env: bool = False,
    timeout: int | None = None,
    check: bool = True,
) -> subprocess.CompletedProcess[bytes]:
    """Run git with ``-c safe.directory=*`` so bind-mounted repos owned by
    another uid still work."""
    argv = ["git", "-c", "safe.directory=*", *[str(a) for a in args]]
    run_env = env if env is not None else _base_env(clean=clean_env)

    stdin_fh = None
    run_kwargs: dict[str, Any] = {
        "cwd": str(cwd) if cwd is not None else None,
        "stdout": subprocess.PIPE,
        "stderr": subprocess.PIPE,
        "env": run_env,
        "timeout": timeout or settings.git_timeout,
    }
    if stdin_file is not None:
        stdin_fh = open(stdin_file, "rb")
        run_kwargs["stdin"] = stdin_fh
    elif input_bytes is not None:
        run_kwargs["input"] = input_bytes

    try:
        proc = subprocess.run(argv, **run_kwargs)
    except subprocess.TimeoutExpired as exc:
        raise GitError(
            argv,
            -1,
            exc.stdout or b"",
            (exc.stderr or b"") + f"\nTimed out after {timeout or settings.git_timeout}s".encode(),
        ) from exc
    finally:
        if stdin_fh is not None:
            stdin_fh.close()

    if check and proc.returncode != 0:
        raise GitError(argv, proc.returncode, proc.stdout or b"", proc.stderr or b"")
    return proc


def run_git_to_file(
    args: Sequence[str],
    out_path: Path,
    *,
    cwd: str | Path | None = None,
    input_bytes: bytes | None = None,
    env: dict[str, str] | None = None,
) -> tuple[int, bytes]:
    """Run git whose stdout is streamed to ``out_path`` (for pack files)."""
    argv = ["git", "-c", "safe.directory=*", *[str(a) for a in args]]
    run_env = env if env is not None else _base_env()
    with open(out_path, "wb") as out:
        proc = subprocess.Popen(
            argv,
            cwd=str(cwd) if cwd is not None else None,
            stdin=subprocess.PIPE if input_bytes is not None else None,
            stdout=out,
            stderr=subprocess.PIPE,
            env=run_env,
        )
        try:
            _stdout, err = proc.communicate(input=input_bytes, timeout=settings.git_timeout)
        except subprocess.TimeoutExpired as exc:
            proc.kill()
            _stdout, err = proc.communicate()
            raise GitError(
                argv, -1, exc.stdout or b"",
                (err or b"") + f"\nTimed out after {settings.git_timeout}s".encode(),
            ) from exc
    return proc.returncode, err or b""


# ---------------------------------------------------------------------------
# path normalization / data model
# ---------------------------------------------------------------------------

class InvalidTargetPath(ValueError):
    pass


def normalize_target_path(raw: str | None) -> str:
    """Normalize a caller-supplied repo-relative directory.

    Empty / ``.`` / ``/`` means the repository root (the whole monorepo).
    Absolute-looking paths are treated as repo-relative; ``..`` segments and
    NUL bytes are rejected.
    """
    if raw is None:
        return ""
    text = str(raw).strip().replace("\\", "/")
    if "\x00" in text:
        raise InvalidTargetPath("path must not contain NUL bytes")
    text = text.lstrip("/")
    parts: list[str] = []
    for segment in text.split("/"):
        if segment in ("", "."):
            continue
        if segment == "..":
            raise InvalidTargetPath("path must not contain '..' segments")
        parts.append(segment)
    return "/".join(parts)


@dataclass(frozen=True)
class TreeEntry:
    mode: str
    kind: str  # "blob" | "tree" | "commit"
    oid: str
    name: str  # repo-root-relative path


@dataclass
class PathCollection:
    sha: str
    path: str
    root_tree: str
    all_tree_oids: list[str] = field(default_factory=list)
    entries: list[TreeEntry] = field(default_factory=list)

    @property
    def target_blob_oids(self) -> list[str]:
        return [e.oid for e in self.entries if e.kind == "blob"]

    @property
    def target_entries(self) -> list[TreeEntry]:
        return self.entries


# ---------------------------------------------------------------------------
# source + cache
# ---------------------------------------------------------------------------

def verify_source_repo(source: Path | None = None) -> Path:
    source = Path(source or settings.source_repo)
    if not (source / ".git").exists():
        raise SourceRepoError(
            f"local source repository not found at {source} "
            "(run scripts/create_sample_repo.sh or mount the real monorepo there)"
        )
    proc = run_git(["rev-parse", "--is-inside-work-tree"], cwd=source, check=False)
    if proc.returncode != 0 or proc.stdout.strip() != b"true":
        raise SourceRepoError(f"{source} is not a git repository: {proc.stderr.decode('utf-8', 'replace')}")
    return source


def _object_type_counts(repo: Path) -> dict[str, int]:
    proc = run_git(
        ["cat-file", "--batch-all-objects", "--batch-check=%(objecttype)"],
        cwd=repo,
        env={**_base_env(), "GIT_NO_LAZY_FETCH": "1"},
        check=False,
    )
    counts: dict[str, int] = {}
    for line in proc.stdout.decode("utf-8", "replace").splitlines():
        kind = line.strip()
        if kind:
            counts[kind] = counts.get(kind, 0) + 1
    return counts


def ensure_cache() -> dict[str, Any]:
    """Create or sync the bare blob-less partial clone cache (thread-safe)."""
    with _CACHE_LOCK:
        return _ensure_cache_locked()


def _ensure_cache_locked() -> dict[str, Any]:
    cache = settings.cache_repo
    cache.parent.mkdir(parents=True, exist_ok=True)
    source = verify_source_repo()

    if cache.exists() and (cache / "HEAD").exists():
        # Keep the origin URL pointed at the configured local source.
        url_proc = run_git(["remote", "get-url", "origin"], cwd=cache, check=False)
        current_url = url_proc.stdout.decode().strip() if url_proc.returncode == 0 else ""
        if current_url != settings.source_url:
            run_git(["remote", "set-url", "origin", settings.source_url], cwd=cache, check=False)

        warnings: list[str] = []
        if settings.sync_cache_on_start:
            fetch = run_git(
                ["fetch", "--filter=blob:none", "--prune", "origin",
                 "+refs/heads/*:refs/remotes/origin/*"],
                cwd=cache,
                check=False,
            )
            if fetch.returncode != 0:
                warnings.append(
                    "cache sync fetch failed: "
                    + fetch.stderr.decode("utf-8", "replace")[-500:]
                )
        cfg = run_git(["config", "--get", "remote.origin.partialclonefilter"], cwd=cache, check=False)
        partial_filter = cfg.stdout.decode().strip() if cfg.returncode == 0 else ""
        return {
            "status": "reused",
            "cache": str(cache),
            "source": str(source),
            "partial_clone_filter": partial_filter or None,
            "object_counts": _object_type_counts(cache),
            "warnings": warnings,
        }

    cache.parent.mkdir(parents=True, exist_ok=True)
    clone = run_git(
        ["clone", "--bare", "--filter=blob:none", settings.source_url, str(cache)],
        check=False,
        timeout=max(settings.git_timeout, 1800),
    )
    if clone.returncode != 0:
        raise GitError(clone.args, clone.returncode, clone.stdout, clone.stderr)
    cfg = run_git(["config", "--get", "remote.origin.partialclonefilter"], cwd=cache, check=False)
    partial_filter = cfg.stdout.decode().strip() if cfg.returncode == 0 else ""
    return {
        "status": "created",
        "cache": str(cache),
        "source": str(source),
        "partial_clone_filter": partial_filter or None,
        "object_counts": _object_type_counts(cache),
        "warnings": [] if partial_filter == "blob:none" else [
            "server did not apply --filter=blob:none; cache may contain full blobs "
            "(selective backfill still skips objects already present)"
        ],
    }


def resolve_commit(sha_or_abbrev: str) -> str:
    proc = run_git(
        ["rev-parse", "--verify", "--quiet", f"{sha_or_abbrev}^{{commit}}"],
        cwd=settings.cache_repo,
        check=False,
    )
    if proc.returncode == 0 and proc.stdout.strip():
        return proc.stdout.decode().strip().lower()

    # The per-job ref sync covers every branch tip; also allow an explicit
    # (possibly non-ref) SHA: fetch commit+trees only for that object.  The
    # upload-pack side gets allow*SHA1InWant via GIT_CONFIG_* / source config.
    fetch = run_git(
        ["fetch", "--filter=blob:none", "--no-tags", "origin", sha_or_abbrev],
        cwd=settings.cache_repo,
        check=False,
    )
    if fetch.returncode != 0:
        raise KeyError(
            f"commit {sha_or_abbrev!r} is not available in the local cache and "
            f"could not be fetched from the source: "
            + fetch.stderr.decode("utf-8", "replace").strip()[-500:]
        )
    proc = run_git(
        ["rev-parse", "--verify", "--quiet", f"{sha_or_abbrev}^{{commit}}"],
        cwd=settings.cache_repo,
        check=False,
    )
    if proc.returncode != 0 or not proc.stdout.strip():
        raise KeyError(
            f"commit {sha_or_abbrev!r} could not be resolved after fetch: "
            + proc.stderr.decode("utf-8", "replace").strip()[-500:]
        )
    return proc.stdout.decode().strip().lower()


def require_directory(sha_full: str, path: str) -> str:
    """Return the tree OID of ``path`` at ``sha_full`` or raise."""
    if path == "":
        return run_git(["rev-parse", f"{sha_full}^{{tree}}"], cwd=settings.cache_repo).stdout.decode().strip()
    proc = run_git(
        ["rev-parse", "--verify", "--quiet", f"{sha_full}:{path}"],
        cwd=settings.cache_repo,
        check=False,
    )
    if proc.returncode != 0:
        raise FileNotFoundError(
            f"directory {path!r} does not exist at commit {sha_full}: "
            + proc.stderr.decode("utf-8", "replace").strip()[-400:]
        )
    oid = proc.stdout.decode().strip()
    kind = run_git(["cat-file", "-t", oid], cwd=settings.cache_repo).stdout.decode().strip()
    if kind != "tree":
        raise InvalidTargetPath(f"target {path!r} at {sha_full} is a {kind}, not a directory")
    return oid


def collect_path_objects(
    sha_full: str, path: str, *, env: dict[str, str] | None = None
) -> PathCollection:
    root_tree = run_git(
        ["rev-parse", f"{sha_full}^{{tree}}"], cwd=settings.cache_repo, env=env
    ).stdout.decode().strip()

    trees_proc = run_git(
        ["ls-tree", "-r", "-t", sha_full], cwd=settings.cache_repo, env=env
    )
    all_tree_oids: list[str] = []
    for line in trees_proc.stdout.decode("utf-8", "replace").splitlines():
        if "\t" not in line:
            continue
        meta, _name = line.split("\t", 1)
        parts = meta.split()
        if len(parts) >= 3 and parts[1] == "tree":
            all_tree_oids.append(parts[2])

    args = ["ls-tree", "-r", sha_full]
    if path:
        args += ["--", path]
    entries_proc = run_git(args, cwd=settings.cache_repo, env=env)
    entries: list[TreeEntry] = []
    for line in entries_proc.stdout.decode("utf-8", "replace").splitlines():
        if "\t" not in line:
            continue
        meta, name = line.split("\t", 1)
        parts = meta.split()
        if len(parts) < 3:
            continue
        mode, kind, oid = parts[0], parts[1], parts[2]
        entries.append(TreeEntry(mode=mode, kind=kind, oid=oid, name=name))

    return PathCollection(
        sha=sha_full, path=path, root_tree=root_tree,
        all_tree_oids=sorted(set(all_tree_oids)), entries=entries,
    )


def local_object_oids(repo: Path | None = None) -> set[str]:
    """Inventory of objects physically present in a repository.

    Uses ``--batch-all-objects`` so it never walks a requested OID through the
    promisor lazy-fetch path (which ``cat-file --batch-check`` does for
    missing objects in a partial clone, fatally when lazy fetch is disabled).
    """
    return set(object_inventory(repo))


def object_inventory(repo: Path | None = None) -> dict[str, str]:
    """Return ``{oid: object_type}`` for every physically present object."""
    repo = Path(repo or settings.cache_repo)
    proc = run_git(
        ["cat-file", "--batch-all-objects", "--batch-check=%(objectname) %(objecttype)"],
        cwd=repo,
        env={**_base_env(), "GIT_NO_LAZY_FETCH": "1"},
        check=False,
    )
    inventory: dict[str, str] = {}
    for line in proc.stdout.decode("utf-8", "replace").splitlines():
        parts = line.split()
        if len(parts) >= 2 and len(parts[0]) == 40 and all(
            c in "0123456789abcdef" for c in parts[0]
        ):
            inventory[parts[0]] = parts[1]
    return inventory


def cache_objects_snapshot(repo: Path | None = None) -> dict[str, Any]:
    """Physical footprint of a bare repository's object store.

    Counts objects by type (local inventory), sums logical file bytes under
    ``objects/`` and counts loose objects versus pack files.  Used by the
    reclaim API to report what was actually freed.
    """
    repo = Path(repo or settings.cache_repo)
    objects_dir = repo / "objects"
    counts: dict[str, int] = {}
    total_bytes = 0
    loose_objects = 0
    loose_bytes = 0
    pack_paths: list[Path] = []

    if objects_dir.is_dir():
        for oid, otype in object_inventory(repo).items():
            counts[otype] = counts.get(otype, 0) + 1

        for path in objects_dir.rglob("*"):
            try:
                if path.is_file() and not path.is_symlink():
                    total_bytes += path.stat().st_size
            except OSError:
                continue

        for shard in objects_dir.glob("??"):
            if not shard.is_dir() or len(shard.name) != 2:
                continue
            if not all(c in "0123456789abcdef" for c in shard.name):
                continue
            for obj in shard.iterdir():
                try:
                    if obj.is_file() and len(obj.name) == 38:
                        loose_objects += 1
                        loose_bytes += obj.stat().st_size
                except OSError:
                    continue

        pack_dir = objects_dir / "pack"
        if pack_dir.is_dir():
            pack_paths = sorted(pack_dir.glob("*.pack"))

    pack_bytes = 0
    for pack in pack_paths:
        try:
            pack_bytes += pack.stat().st_size
        except OSError:
            pass

    return {
        "object_counts": dict(sorted(counts.items())),
        "object_total": sum(counts.values()),
        "objects_bytes": total_bytes,
        "loose_objects": loose_objects,
        "loose_bytes": loose_bytes,
        "pack_files": len(pack_paths),
        "pack_bytes": pack_bytes,
        "pack_names": [p.name for p in pack_paths],
    }


def find_missing_oids(oids: Sequence[str]) -> list[str]:
    """Return requested OIDs absent from the cache object store.

    The inventory is computed once and the difference in Python, so the
    partial-clone promisor machinery never fetches anything here.
    """
    wanted = list(dict.fromkeys(oid for oid in oids if oid))
    if not wanted:
        return []
    present = local_object_oids()
    return [oid for oid in wanted if oid not in present]


def backfill_target_blobs(missing_oids: Sequence[str]) -> dict[str, Any]:
    """Fetch exactly ``missing_oids`` blobs from the source repo into cache.

    The blobs are packed by the *source* git (object-list mode, no reachability
    closure) and unpacked into the cache.  This is the only 回源 data transfer
    for a job.
    """
    missing = list(missing_oids)
    stats: dict[str, Any] = {"requested": len(missing), "fetched": 0, "pack_bytes": 0}
    if not missing:
        return stats

    source = verify_source_repo()
    pack_path = settings.tmp_dir / f"backfill-{uuid.uuid4().hex}.pack"
    try:
        rc, err = run_git_to_file(
            ["pack-objects", "--stdout"],
            pack_path,
            cwd=source,
            input_bytes=("\n".join(missing) + "\n").encode(),
        )
        if rc != 0:
            raise GitError(["pack-objects", "--stdout"], rc, b"", err)
        pack_bytes = pack_path.stat().st_size
        unpack = run_git(["unpack-objects", "-q"], cwd=settings.cache_repo, stdin_file=pack_path, check=False)
        if unpack.returncode != 0:
            raise GitError(unpack.args, unpack.returncode, unpack.stdout, unpack.stderr)
        stats["fetched"] = len(missing)
        stats["pack_bytes"] = pack_bytes
        # Confirm every requested blob is now readable.
        still_missing = find_missing_oids(missing)
        if still_missing:
            raise GitError(
                ["unpack-objects"], 1, b"",
                f"blobs still missing after backfill: {', '.join(still_missing[:10])}".encode(),
            )
        return stats
    finally:
        try:
            pack_path.unlink(missing_ok=True)
        except OSError:
            pass


# ---------------------------------------------------------------------------
# artifact construction + verification
# ---------------------------------------------------------------------------

def _checkout_and_verify(repo: Path, coll: PathCollection) -> dict[str, int]:
    head = run_git(["rev-parse", "HEAD"], cwd=repo).stdout.decode().strip()
    if head != coll.sha:
        raise TrialCheckError(f"HEAD {head} != requested SHA {coll.sha}")

    files = symlinks = executables = 0
    total_bytes = 0
    for entry in coll.entries:
        target = repo / entry.name
        if entry.kind == "commit":
            # Gitlink (submodule): not supported in this path-scoped copy.
            continue
        if entry.kind != "blob":
            continue
        if entry.mode == "120000":
            symlinks += 1
            if not target.is_symlink():
                raise TrialCheckError(f"expected symlink at {entry.name}")
            got = os.readlink(target)
            want = run_git(["cat-file", "blob", entry.oid], cwd=repo).stdout
            if got.encode("utf-8", "surrogateescape") != want:
                raise TrialCheckError(
                    f"symlink target mismatch for {entry.name}: {got!r} != {want!r}"
                )
            continue

        files += 1
        if not target.is_file():
            raise TrialCheckError(f"expected regular file at {entry.name}")
        mode = target.stat().st_mode & 0o777
        if entry.mode == "100755":
            executables += 1
            if not (mode & 0o111):
                raise TrialCheckError(f"executable bit not preserved on {entry.name} (mode {mode:o})")
        data = target.read_bytes()
        total_bytes += len(data)
        blob = run_git(["cat-file", "blob", entry.oid], cwd=repo).stdout
        if data != blob:
            raise TrialCheckError(f"content mismatch for {entry.name}")

    # Git's own index/worktree comparison for the target path (catches mode
    # drift and anything our per-entry checks miss).
    diff_args = ["diff", "--quiet", "HEAD"]
    diff_args += ["--", coll.path] if coll.path else ["--"]
    diff = run_git(diff_args, cwd=repo, check=False)
    if diff.returncode != 0:
        raise TrialCheckError(
            "git diff reports differences in the target path:\n"
            + diff.stderr.decode("utf-8", "replace")[-800:]
            + diff.stdout.decode("utf-8", "replace")[-800:]
        )

    return {
        "files": files,
        "symlinks": symlinks,
        "executables": executables,
        "file_bytes": total_bytes,
    }


def build_artifact(job_dir: Path, coll: PathCollection) -> dict[str, int]:
    """Create the standalone path-scoped Git copy and check it out."""
    repo = job_dir / "repo"
    if repo.exists():
        shutil.rmtree(repo)
    repo.mkdir(parents=True)

    run_git(["init", "-q", "-b", "main"], cwd=repo)
    for key, value in (
        ("core.fileMode", "true"),
        ("core.symlinks", "true"),
        ("core.autocrlf", "false"),
        ("core.eol", "lf"),
        ("core.preloadIndex", "true"),
        ("gc.auto", "0"),
    ):
        run_git(["config", key, value], cwd=repo)

    want_oids = sorted(
        {coll.sha, coll.root_tree, *coll.all_tree_oids, *coll.target_blob_oids}
    )
    pack_path = job_dir / "artifact.pack"
    try:
        rc, err = run_git_to_file(
            ["pack-objects", "--stdout"],
            pack_path,
            cwd=settings.cache_repo,
            input_bytes=("\n".join(want_oids) + "\n").encode(),
        )
        if rc != 0:
            raise GitError(["pack-objects", "--stdout"], rc, b"", err)
        unpack = run_git(["unpack-objects", "-q"], cwd=repo, stdin_file=pack_path, check=False)
        if unpack.returncode != 0:
            raise GitError(unpack.args, unpack.returncode, unpack.stdout, unpack.stderr)
    finally:
        try:
            pack_path.unlink(missing_ok=True)
        except OSError:
            pass

    # Exact, path-scoped sparse checkout (non-cone pattern `/<path>/**`):
    # unlike cone mode this does NOT materialize loose files sitting in
    # ancestor directories, so the artifact's path-scoped object set is
    # sufficient and no out-of-scope blob is required.
    run_git(["sparse-checkout", "init", "--no-cone"], cwd=repo)
    if coll.path == "":
        run_git(["sparse-checkout", "disable"], cwd=repo)
    else:
        run_git(["sparse-checkout", "set", "--no-cone", f"/{coll.path}/**"], cwd=repo)

    checkout = run_git(["checkout", "-f", "--detach", coll.sha], cwd=repo, check=False)
    if checkout.returncode != 0:
        raise GitError(checkout.args, checkout.returncode, checkout.stdout, checkout.stderr)

    stats = _checkout_and_verify(repo, coll)
    stats["objects_packed"] = len(want_oids)
    return stats


def _unshare_net_available() -> bool:
    try:
        proc = subprocess.run(
            ["unshare", "-U", "-n", "true"],
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
            timeout=10,
        )
        return proc.returncode == 0
    except (FileNotFoundError, subprocess.SubprocessError):
        return False


def offline_trial(job_dir: Path, repo: Path, coll: PathCollection) -> dict[str, Any]:
    """Copy the artifact, wipe the worktree and re-checkout with no origin."""
    trial_root = job_dir / "trial"
    if trial_root.exists():
        shutil.rmtree(trial_root)
    trial_root.mkdir(parents=True)
    trial_repo = trial_root / "git-copy"
    shutil.copytree(repo, trial_repo, symlinks=True)

    # The copy must not reference the cache via alternates or remotes.
    alternates = trial_repo / ".git" / "objects" / "info" / "alternates"
    if alternates.exists():
        raise TrialCheckError(f"artifact references alternates: {alternates.read_text()!r}")
    remotes = run_git(["remote"], cwd=trial_repo)
    if remotes.stdout.strip():
        raise TrialCheckError(f"artifact has remotes: {remotes.stdout.decode()!r}")

    # Wipe the checked-out working tree, keeping only .git.
    for child in list(trial_repo.iterdir()):
        if child.name == ".git":
            continue
        if child.is_symlink() or child.is_file():
            child.unlink()
        else:
            shutil.rmtree(child, ignore_errors=True)

    home = trial_root / "home"
    home.mkdir(exist_ok=True)
    clean_env = {
        "PATH": os.environ.get("PATH", "/usr/local/bin:/usr/bin:/bin"),
        "LANG": os.environ.get("LANG", "C.UTF-8"),
        "HOME": str(home),
        "GIT_CONFIG_GLOBAL": "/dev/null",
        "GIT_CONFIG_SYSTEM": "/dev/null",
        "GIT_TERMINAL_PROMPT": "0",
        "GIT_NO_LAZY_FETCH": "1",
    }

    git_prefix = ["git", "-c", "safe.directory=*"]
    isolated = _unshare_net_available()
    if isolated:
        git_prefix = ["unshare", "-U", "-n", "git", "-c", "safe.directory=*"]

    argv = [*git_prefix, "-C", str(trial_repo), "checkout", "-f", "--detach", coll.sha]
    proc = subprocess.run(
        argv,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        env=clean_env,
        timeout=settings.git_timeout,
    )
    if proc.returncode != 0:
        shutil.rmtree(trial_root, ignore_errors=True)
        raise TrialCheckError(
            "offline re-checkout failed: "
            + proc.stderr.decode("utf-8", "replace")[-1200:]
        )

    stats = _checkout_and_verify(trial_repo, coll)
    stats["network_namespace_isolated"] = isolated
    shutil.rmtree(trial_root, ignore_errors=True)
    return stats


def make_archive(
    job_dir: Path,
    repo: Path,
    archive_path: Path,
    manifest: dict[str, Any],
) -> None:
    """Tar.gz the Git copy (top-level ``git-copy/``) plus PREPARE_INFO.json."""
    import json

    manifest_path = job_dir / "PREPARE_INFO.json"
    manifest_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2) + "\n", encoding="utf-8")

    if archive_path.exists():
        archive_path.unlink()
    with tarfile.open(archive_path, "w:gz", compresslevel=settings.archive_compress_level) as tf:
        tf.add(repo, arcname="git-copy", recursive=True)
        tf.add(manifest_path, arcname="PREPARE_INFO.json")


# ---------------------------------------------------------------------------
# cache reclamation (operator-triggered blob GC anchored on successful jobs)
# ---------------------------------------------------------------------------

class ReclaimError(RuntimeError):
    """Reclamation could not be completed safely."""


class ReclaimPlanError(ReclaimError):
    """The selection cannot be served from the local cache (e.g. objects missing).

    Raised before any mutation of the object store; the original cache is
    therefore untouched.
    """


@dataclass(frozen=True)
class ReclaimSpec:
    """One selected successful job's component version to retain."""

    job_id: str
    sha: str  # full resolved commit SHA
    path: str  # normalized repo-relative component path ("" = whole repo)


@dataclass
class ReclaimPlan:
    specs: list[ReclaimSpec]
    inventory: dict[str, str]
    keep: set[str]
    required_blobs: dict[str, list[str]]
    removable_blobs: list[str]
    per_job: list[dict[str, Any]]


def _reclaim_env() -> dict[str, str]:
    """Git environment for reclaim: normal config plus no promisor lazy fetch.

    Reclamation is strictly local: it never invokes the source repository and
    ``GIT_NO_LAZY_FETCH=1`` makes any accidental missing-object walk fail
    instead of triggering a network/file fetch.
    """
    return {**_base_env(), "GIT_NO_LAZY_FETCH": "1"}


def build_reclaim_plan(specs: Sequence[ReclaimSpec]) -> ReclaimPlan:
    """Compute the exact keep/remove sets for ``specs`` from the local cache.

    Every commit/tree/tag object currently in the cache is preserved (the
    service contract is to keep all existing commits and trees); the blob
    keep-set is the union of the target-directory blobs required by every
    selected job -- a blob needed by even one selected job is retained.  Any
    selected job whose objects are absent raises :class:`ReclaimPlanError`.
    """
    cache = settings.cache_repo
    if not (cache.exists() and (cache / "HEAD").exists()):
        raise ReclaimError(f"cache repository not found at {cache}; run a preparation first")

    env = _reclaim_env()
    inventory = object_inventory(cache)

    # Preserve every non-blob object (commits, trees and any tag objects).
    keep: set[str] = {oid for oid, otype in inventory.items() if otype != "blob"}
    required_blobs: dict[str, list[str]] = {}
    per_job: list[dict[str, Any]] = []
    missing: list[str] = []

    for spec in specs:
        sha = str(spec.sha or "").strip().lower()
        if len(sha) != 40 or any(c not in "0123456789abcdef" for c in sha):
            raise ReclaimPlanError(f"job {spec.job_id}: invalid full commit SHA {spec.sha!r}")

        commit_proc = run_git(
            ["rev-parse", "--verify", "--quiet", f"{sha}^{{commit}}"],
            cwd=cache,
            env=env,
            check=False,
        )
        if commit_proc.returncode != 0 or not commit_proc.stdout.strip():
            raise ReclaimPlanError(
                f"job {spec.job_id}: commit {sha} is not present in the local cache; "
                "reclamation never fetches from the source repository"
            )
        resolved = commit_proc.stdout.decode("utf-8", "replace").strip().lower()
        if inventory.get(resolved) != "commit":
            raise ReclaimPlanError(
                f"job {spec.job_id}: commit object {resolved} is not physically present in the cache"
            )

        try:
            path = normalize_target_path(spec.path)
        except InvalidTargetPath as exc:
            raise ReclaimPlanError(f"job {spec.job_id}: invalid path {spec.path!r}: {exc}") from exc

        if path == "":
            tree_proc = run_git(
                ["rev-parse", "--verify", "--quiet", f"{resolved}^{{tree}}"],
                cwd=cache,
                env=env,
                check=False,
            )
            if tree_proc.returncode != 0 or not tree_proc.stdout.strip():
                raise ReclaimPlanError(f"job {spec.job_id}: root tree of {resolved} is missing")
        else:
            dir_proc = run_git(
                ["rev-parse", "--verify", "--quiet", f"{resolved}:{path}"],
                cwd=cache,
                env=env,
                check=False,
            )
            if dir_proc.returncode != 0 or not dir_proc.stdout.strip():
                raise ReclaimPlanError(
                    f"job {spec.job_id}: directory {path!r} does not exist at commit {resolved} "
                    "in the local cache"
                )

        collection = collect_path_objects(resolved, path, env=env)

        job_blob_oids: set[str] = set()
        for entry in collection.entries:
            if entry.kind == "blob":
                job_blob_oids.add(entry.oid)
                required_blobs.setdefault(entry.oid, []).append(spec.job_id)
                keep.add(entry.oid)
                if inventory.get(entry.oid) != "blob":
                    missing.append(entry.oid)
            else:
                # Trees (and gitlinks/commits if any) are always preserved.
                keep.add(entry.oid)

        for oid in (collection.root_tree, *collection.all_tree_oids):
            keep.add(oid)
            if oid not in inventory:
                missing.append(oid)

        per_job.append(
            {
                "job_id": spec.job_id,
                "sha": resolved,
                "path": path,
                "blob_count": len(job_blob_oids),
                "blob_oids": sorted(job_blob_oids),
            }
        )

    if missing:
        unique_missing = sorted(set(missing))
        shown = ", ".join(unique_missing[:12])
        more = " …" if len(unique_missing) > 12 else ""
        raise ReclaimPlanError(
            "selected job(s) require objects missing from the cache; refusing to reclaim "
            f"and leaving the original cache untouched ({len(unique_missing)} missing object(s)): "
            f"{shown}{more}"
        )

    removable = sorted(oid for oid, otype in inventory.items() if otype == "blob" and oid not in keep)
    return ReclaimPlan(
        specs=list(specs),
        inventory=inventory,
        keep=keep,
        required_blobs=required_blobs,
        removable_blobs=removable,
        per_job=per_job,
    )


def _verify_reclaimed_store(cache: Path, plan: ReclaimPlan) -> None:
    """Post-swap check: the new object store must contain exactly the keep set."""
    inventory = object_inventory(cache)
    actual = set(inventory)
    expected = set(plan.keep)
    if actual != expected:
        missing = sorted(expected - actual)[:10]
        extra = sorted(actual - expected)[:10]
        raise ReclaimError(
            "reclaimed object store set mismatch "
            f"(missing={missing}{'…' if len(expected - actual) > 10 else ''}; "
            f"extra={extra}{'…' if len(actual - expected) > 10 else ''})"
        )
    env = _reclaim_env()
    for spec in plan.specs:
        proc = run_git(
            ["rev-parse", "--verify", "--quiet", f"{spec.sha}^{{commit}}"],
            cwd=cache,
            env=env,
            check=False,
        )
        if proc.returncode != 0:
            raise ReclaimError(
                f"post-reclaim commit check failed for job {spec.job_id}: "
                + proc.stderr.decode("utf-8", "replace")[-300:]
            )


def _dir_bytes(path: Path) -> int:
    total = 0
    if not path.exists():
        return 0
    for child in path.rglob("*"):
        try:
            if child.is_file() and not child.is_symlink():
                total += child.stat().st_size
        except OSError:
            continue
    return total


def _execute_object_store_swap(plan: ReclaimPlan) -> dict[str, Any]:
    """Rebuild ``objects/`` as one consolidated pack of the keep set.

    Strategy (handles loose objects and every existing pack uniformly):

    1. Pack exactly ``plan.keep`` into a staging object directory
       (``.reclaim-stage-<token>/objects`` layout with one pack + idx and a
       copied ``info/`` minus stale commit-graph caches).
    2. Rename the live ``objects`` directory aside to
       ``objects.bak-reclaim-<token>`` and activate the staging directory.
    3. Verify the new store contains exactly the keep set and selected commits
       resolve.  On any failure, remove the new store and rename the backup
       back -- the original cache is restored.
    4. Only after verification succeeds, delete the backup directory so the
       reclaimed space is actually released.
    """
    cache = settings.cache_repo
    objects_dir = cache / "objects"
    token = uuid.uuid4().hex[:12]
    stage = cache / f".reclaim-stage-{token}"
    backup = cache / f"objects.bak-reclaim-{token}"

    before = cache_objects_snapshot(cache)
    activated = False

    try:
        stage.mkdir(parents=True)
        (stage / "pack").mkdir()

        info_src = objects_dir / "info"
        info_dst = stage / "info"
        if info_src.is_dir():
            shutil.copytree(info_src, info_dst)
            # Commit-graph / multi-pack caches describe the old layout; git
            # rebuilds them.  Keep ``alternates`` if the store had any.
            stale_graph = info_dst / "commit-graph"
            stale_graph.unlink(missing_ok=True)
            stale_graphs = info_dst / "commit-graphs"
            if stale_graphs.is_dir():
                shutil.rmtree(stale_graphs, ignore_errors=True)
        else:
            info_dst.mkdir(parents=True)

        pack_tmp = stage / "keep.pack"
        keep_oids = sorted(plan.keep)
        rc, err = run_git_to_file(
            ["pack-objects", "--stdout"],
            pack_tmp,
            cwd=cache,
            input_bytes=("\n".join(keep_oids) + "\n").encode("ascii"),
            env=_reclaim_env(),
        )
        if rc != 0:
            raise ReclaimError(
                f"pack-objects for {len(keep_oids)} keep objects failed rc={rc}: "
                + err.decode("utf-8", "replace")[-600:]
            )
        if not pack_tmp.is_file() or pack_tmp.stat().st_size == 0:
            raise ReclaimError("pack-objects produced an empty pack")

        index_proc = run_git(
            ["index-pack", str(pack_tmp)],
            cwd=stage,
            env=_reclaim_env(),
            check=False,
        )
        if index_proc.returncode != 0:
            raise ReclaimError(
                "index-pack failed: " + index_proc.stderr.decode("utf-8", "replace")[-600:]
            )
        idx_tmp = stage / "keep.idx"
        if not idx_tmp.is_file():
            raise ReclaimError("git index-pack did not create keep.idx")

        pack_dst = stage / "pack" / f"reclaim-{token}.pack"
        idx_dst = stage / "pack" / f"reclaim-{token}.idx"
        os.rename(pack_tmp, pack_dst)
        os.rename(idx_tmp, idx_dst)
        rev_tmp = stage / "keep.rev"
        if rev_tmp.is_file():
            os.rename(rev_tmp, stage / "pack" / f"reclaim-{token}.rev")

        # Swap the whole object store.  Both renames are inside the cache
        # directory (same filesystem), so each is atomic.
        os.rename(objects_dir, backup)
        try:
            os.rename(stage, objects_dir)
        except OSError as exc:
            try:
                os.rename(backup, objects_dir)
            except OSError:
                log.error("could not restore cache objects from %s", backup)
            raise ReclaimError(
                f"could not activate reclaimed object store; original cache restored: {exc}"
            ) from exc
        activated = True

        try:
            _verify_reclaimed_store(cache, plan)
        except Exception as exc:  # noqa: BLE001 - rollback and report failure
            log.error("reclaim verification failed, rolling cache back: %s", exc)
            shutil.rmtree(objects_dir, ignore_errors=True)
            os.rename(backup, objects_dir)
            raise ReclaimError(f"{exc}; original cache restored") from exc

        after = cache_objects_snapshot(cache)
        backup_bytes = _dir_bytes(backup)
        warning: str | None = None
        try:
            shutil.rmtree(backup)
        except OSError as exc:
            warning = f"old object-store backup at {backup} could not be removed: {exc}"
            log.warning("reclaim cleanup: %s", warning)

        # Authoritative breakdown from the activated store.
        keep_counts = dict(sorted(after["object_counts"].items()))
        kept_blob_count = keep_counts.get("blob", 0)

        report: dict[str, Any] = {
            "token": token,
            "before": {
                "object_counts": before["object_counts"],
                "object_total": before["object_total"],
                "objects_bytes": before["objects_bytes"],
                "loose_objects": before["loose_objects"],
                "pack_files": before["pack_files"],
            },
            "keep": {
                "total_objects": len(plan.keep),
                "commits": keep_counts.get("commit", 0),
                "trees": keep_counts.get("tree", 0),
                "blobs": kept_blob_count,
                "tags": keep_counts.get("tag", 0),
                "selected_jobs": len(plan.specs),
            },
            "required_blobs_by_job": {
                item["job_id"]: {"sha": item["sha"], "path": item["path"], "blob_count": item["blob_count"]}
                for item in plan.per_job
            },
            "removed": {
                "blobs": len(plan.removable_blobs),
                "objects": before["object_total"] - len(plan.keep),
                "loose_objects": before["loose_objects"],
                "pack_files": before["pack_files"],
            },
            "after": {
                "object_counts": after["object_counts"],
                "object_total": after["object_total"],
                "objects_bytes": after["objects_bytes"],
                "loose_objects": after["loose_objects"],
                "pack_files": after["pack_files"],
            },
            "freed_bytes": max(0, before["objects_bytes"] - after["objects_bytes"]),
            "backup_bytes": backup_bytes,
            "backup_removed": not backup.exists(),
            "store_layout": "single consolidated pack objects/pack/reclaim-<token>.pack",
        }
        if warning:
            report["warning"] = warning
        return report

    finally:
        if not activated:
            shutil.rmtree(stage, ignore_errors=True)


def reclaim_cache(
    specs: Sequence[ReclaimSpec], *, progress: Any = None
) -> dict[str, Any]:
    """Reclaim cache blobs not needed by ``specs`` (serialized against jobs).

    The planning and the destructive swap run under :data:`cache_gate`'s
    exclusive lease, so every preparation job that started a cache segment
    first finishes with its objects.  The reclaim itself never touches the
    source repository.
    """
    specs = list(specs)
    if not specs:
        raise ReclaimPlanError("at least one selected job is required")
    cache = settings.cache_repo
    if not cache.exists():
        raise ReclaimError(f"cache repository not found at {cache}; run a preparation first")

    def _emit(message: str) -> None:
        if progress is not None:
            try:
                progress(message)
            except Exception:  # noqa: BLE001 - progress callbacks must not break reclaim
                pass

    with cache_gate.exclusive():
        plan = build_reclaim_plan(specs)
        _emit(
            f"plan: keep {len(plan.keep)} objects "
            f"({sum(1 for oid in plan.keep if plan.inventory.get(oid) == 'blob')} blobs); "
            f"remove {len(plan.removable_blobs)} unneeded blobs"
        )
        report = _execute_object_store_swap(plan)
    _emit(f"done: freed {report['freed_bytes']} bytes")
    return report


def recover_interrupted_reclaim() -> list[str]:
    """Reconcile leftover reclaim staging/backup dirs after a process restart.

    The object-store swap has two stable states: either ``objects/`` is still
    the original store and ``objects.bak-reclaim-*`` is a full copy (restore
    it), or the new store is active and the backup is stale (delete it).
    Staging directories are always disposable.
    """
    cache = settings.cache_repo
    if not cache.is_dir():
        return []
    actions: list[str] = []
    objects_dir = cache / "objects"

    for backup in sorted(cache.glob("objects.bak-reclaim-*")):
        try:
            if objects_dir.is_dir():
                shutil.rmtree(backup, ignore_errors=True)
                actions.append(f"removed stale reclaim backup {backup.name}")
            else:
                os.rename(backup, objects_dir)
                actions.append(f"restored original object store from {backup.name}")
        except OSError as exc:
            log.warning("could not reconcile reclaim backup %s: %s", backup, exc)

    for stage in sorted(cache.glob(".reclaim-stage-*")):
        shutil.rmtree(stage, ignore_errors=True)
        actions.append(f"removed stale reclaim stage {stage.name}")

    return actions
