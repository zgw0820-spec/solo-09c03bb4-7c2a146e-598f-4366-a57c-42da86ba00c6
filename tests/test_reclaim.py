"""Tests for cache reclamation mechanics (real local git, no FastAPI needed).

These tests drive :mod:`app.gitops` against a temporary DATA_DIR and the
bundled sample source repository.  They verify:

  * the keep-set is the union of selected jobs' target blobs while every
    commit/tree survives;
  * loose objects and old packs are replaced by one consolidated pack and
    disk footprint actually shrinks (backup directory removed);
  * reclaim never touches the source repository (its path is pointed at a
    nonexistent location during the run);
  * missing selected objects abort with ReclaimPlanError and leave the cache
    inventory byte-for-byte identical;
  * a failure during the store swap rolls the original object store back;
  * the CacheGate makes an exclusive reclaim wait for in-flight readers and
    queues new readers behind a waiting writer.

Run::

    PYTHONPATH=.pydeps:. python3 -m unittest tests.test_reclaim -v
"""

from __future__ import annotations

import os
import shutil
import subprocess
import sys
import tempfile
import threading
import time
import unittest
from pathlib import Path
from unittest import mock

ROOT = Path(__file__).resolve().parent.parent
if (ROOT / ".pydeps").exists() and str(ROOT / ".pydeps") not in sys.path:
    sys.path.insert(0, str(ROOT / ".pydeps"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app import gitops  # noqa: E402
from app.config import settings  # noqa: E402
from app.gitops import (  # noqa: E402
    CacheGate,
    ReclaimError,
    ReclaimPlanError,
    ReclaimSpec,
)

SOURCE_REPO = ROOT / "source-repo"
WEB = "components/web-console"
AGENT = "components/agent"


def git_sha(rev: str) -> str:
    proc = subprocess.run(
        ["git", "-C", str(SOURCE_REPO), "rev-parse", rev],
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    return proc.stdout.decode().strip()


def tree_blob_oids(sha: str, path: str) -> set[str]:
    proc = subprocess.run(
        ["git", "-c", "safe.directory=*", "ls-tree", "-r", sha, "--", path],
        cwd=str(SOURCE_REPO),
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        check=True,
    )
    oids: set[str] = set()
    for line in proc.stdout.decode().splitlines():
        if "\t" not in line:
            continue
        meta, _name = line.split("\t", 1)
        parts = meta.split()
        if len(parts) >= 3 and parts[1] == "blob":
            oids.add(parts[2])
    return oids


class TestCacheGateConcurrency(unittest.TestCase):
    def test_writer_waits_for_readers_and_readers_queue(self) -> None:
        gate = CacheGate()
        reader_entered = threading.Event()
        release_reader = threading.Event()

        def slow_reader() -> None:
            with gate.read():
                reader_entered.set()
                release_reader.wait(timeout=10)

        reader_thread = threading.Thread(target=slow_reader, name="slow-reader")
        reader_thread.start()
        self.assertTrue(reader_entered.wait(timeout=5), "first reader did not enter")

        writer_done = threading.Event()

        def writer() -> None:
            with gate.exclusive():
                writer_done.set()

        writer_thread = threading.Thread(target=writer, name="reclaim-writer")
        writer_thread.start()
        time.sleep(0.3)
        self.assertFalse(writer_done.wait(timeout=0.2), "writer must wait for active reader")

        second_reader_entered = threading.Event()

        def queued_reader() -> None:
            with gate.read():
                second_reader_entered.set()

        second_thread = threading.Thread(target=queued_reader, name="queued-reader")
        second_thread.start()
        time.sleep(0.3)
        self.assertFalse(
            second_reader_entered.wait(timeout=0.2),
            "new reader must queue behind a waiting writer",
        )

        release_reader.set()
        reader_thread.join(timeout=10)
        writer_thread.join(timeout=10)
        second_thread.join(timeout=10)
        self.assertFalse(reader_thread.is_alive())
        self.assertTrue(writer_done.is_set(), "writer did not acquire after reader release")
        self.assertTrue(second_reader_entered.wait(timeout=5), "queued reader starved")
        self.assertEqual(gate.status(), {"active_readers": 0, "writer_active": 0, "writers_waiting": 0})


class TestReclaimGitMechanics(unittest.TestCase):
    @classmethod
    def setUpClass(cls) -> None:
        if not (SOURCE_REPO / ".git").is_dir():
            subprocess.run(["bash", str(ROOT / "scripts" / "create_sample_repo.sh")], check=True)

        cls._tmp = tempfile.TemporaryDirectory(prefix="reclaim-unit-")
        root = Path(cls._tmp.name)
        cls._saved = {
            key: getattr(settings, key)
            for key in (
                "data_dir",
                "state_dir",
                "cache_dir",
                "cache_repo",
                "artifact_root",
                "tmp_dir",
                "source_repo",
                "source_url",
                "git_timeout",
            )
        }
        settings.data_dir = root / "data"
        settings.state_dir = settings.data_dir / "state"
        settings.cache_dir = settings.data_dir / "cache"
        settings.cache_repo = settings.cache_dir / "monorepo-cache.git"
        settings.artifact_root = settings.data_dir / "artifacts"
        settings.tmp_dir = settings.data_dir / "tmp"
        settings.source_repo = SOURCE_REPO
        settings.source_url = f"file://{SOURCE_REPO}"
        settings.git_timeout = 120
        settings.ensure_dirs()

        gitops.ensure_cache()
        cls.sha_web_head = git_sha("HEAD")
        cls.sha_agent_old = git_sha("HEAD~2")

        # Warm the cache with two component versions, mirroring successful jobs.
        for sha, path in (
            (cls.sha_web_head, WEB),
            (cls.sha_agent_old, AGENT),
        ):
            collection = gitops.collect_path_objects(sha, path)
            missing = gitops.find_missing_oids(collection.target_blob_oids)
            gitops.backfill_target_blobs(missing)

        cls.web_oids = tree_blob_oids(cls.sha_web_head, WEB)
        cls.agent_oids = tree_blob_oids(cls.sha_agent_old, AGENT)

    @classmethod
    def tearDownClass(cls) -> None:
        for key, value in cls._saved.items():
            setattr(settings, key, value)
        cls._tmp.cleanup()

    def _cache_git(self, *args: str, check: bool = True) -> subprocess.CompletedProcess:
        return gitops.run_git(
            list(args),
            cwd=settings.cache_repo,
            env={**gitops._base_env(), "GIT_NO_LAZY_FETCH": "1"},
            check=check,
        )

    def test_01_reclaim_keeps_union_and_releases_space_no_source(self) -> None:
        before = gitops.cache_objects_snapshot()
        self.assertGreater(before["object_counts"].get("blob", 0), 0, "setup should have blobs")
        self.assertGreaterEqual(before["loose_objects"], 1, "backfilled blobs are loose")
        before_inventory = gitops.object_inventory()
        commit_count = before["object_counts"].get("commit", 0)
        tree_count = before["object_counts"].get("tree", 0)
        self.assertGreaterEqual(commit_count, 3)
        self.assertGreaterEqual(tree_count, 20)

        # Point the configured source somewhere nonexistent: reclaim must not
        # use it (all work is local to the cache).
        settings.source_repo = Path("/nonexistent/reclaim-must-not-touch-source")
        settings.source_url = "file:///nonexistent/reclaim-must-not-touch-source"
        try:
            report = gitops.reclaim_cache(
                [ReclaimSpec("j-keep-web", self.sha_web_head, WEB)]
            )
        finally:
            settings.source_repo = SOURCE_REPO
            settings.source_url = f"file://{SOURCE_REPO}"

        after = gitops.cache_objects_snapshot()
        inventory = gitops.object_inventory()

        self.assertGreater(report["freed_bytes"], 0, "freed_bytes must be positive")
        self.assertEqual(report["keep"]["blobs"], len(self.web_oids))
        self.assertEqual(after["object_counts"].get("blob"), len(self.web_oids))
        self.assertEqual(after["object_counts"].get("commit"), commit_count)
        self.assertEqual(after["object_counts"].get("tree"), tree_count)
        # Every commit/tree from the original cache survives.
        for oid, otype in before_inventory.items():
            if otype != "blob":
                self.assertIn(oid, inventory, f"non-blob object {oid} ({otype}) was removed")
        # Selected blobs survive; the other component's blobs are gone.
        for oid in self.web_oids:
            self.assertIn(oid, inventory, f"selected blob {oid} must be retained")
            self.assertEqual(self._cache_git("cat-file", "-e", oid).returncode, 0)
        for oid in self.agent_oids:
            self.assertNotIn(oid, inventory, f"unselected blob {oid} must be reclaimed")
            proc = self._cache_git("cat-file", "-e", oid, check=False)
            self.assertNotEqual(proc.returncode, 0)

        # Loose objects and old packs are both gone: one consolidated pack.
        self.assertEqual(after["loose_objects"], 0, "loose objects must be removed")
        self.assertEqual(after["pack_files"], 1, f"expected one pack, got {after['pack_names']}")
        self.assertTrue(after["pack_names"][0].startswith("reclaim-"))
        self.assertLess(after["objects_bytes"], before["objects_bytes"])

        cache_root = settings.cache_repo.parent
        self.assertEqual(list(cache_root.glob("objects.bak-reclaim-*")), [])
        self.assertEqual(list(cache_root.glob(".reclaim-stage-*")), [])
        self.assertTrue(report["backup_removed"])
        self.assertGreater(report["removed"]["blobs"], 0)

    def test_02_missing_selected_objects_aborts_without_mutation(self) -> None:
        # State after test_01: only web blobs remain; agent-old blobs were
        # reclaimed.  Selecting both jobs must fail the plan and leave the
        # cache exactly as it was.
        before_inventory = gitops.object_inventory()
        before_snapshot = gitops.cache_objects_snapshot()

        with self.assertRaises(ReclaimPlanError) as ctx:
            gitops.reclaim_cache(
                [
                    ReclaimSpec("j-keep-web", self.sha_web_head, WEB),
                    ReclaimSpec("j-missing-agent", self.sha_agent_old, AGENT),
                ]
            )
        self.assertIn("missing", str(ctx.exception).lower())

        after_inventory = gitops.object_inventory()
        after_snapshot = gitops.cache_objects_snapshot()
        self.assertEqual(after_inventory, before_inventory)
        self.assertEqual(after_snapshot["objects_bytes"], before_snapshot["objects_bytes"])
        self.assertEqual(after_snapshot["object_counts"], before_snapshot["object_counts"])
        cache_root = settings.cache_repo.parent
        self.assertEqual(list(cache_root.glob("objects.bak-reclaim-*")), [])
        self.assertEqual(list(cache_root.glob(".reclaim-stage-*")), [])

        # A completely unknown commit also fails cleanly.
        with self.assertRaises(ReclaimPlanError):
            gitops.reclaim_cache([ReclaimSpec("j-bad-sha", "0" * 40, "")])

    def test_03_swap_verification_failure_rolls_back(self) -> None:
        before_inventory = gitops.object_inventory()
        before_snapshot = gitops.cache_objects_snapshot()

        def boom(_cache: Path, _plan: gitops.ReclaimPlan) -> None:
            raise RuntimeError("synthetic post-swap verification failure")

        with mock.patch.object(gitops, "_verify_reclaimed_store", side_effect=boom):
            with self.assertRaises(ReclaimError) as ctx:
                gitops.reclaim_cache([ReclaimSpec("j-keep-web", self.sha_web_head, WEB)])
        self.assertIn("restored", str(ctx.exception))

        after_inventory = gitops.object_inventory()
        after_snapshot = gitops.cache_objects_snapshot()
        self.assertEqual(set(after_inventory), set(before_inventory), "rollback must restore all objects")
        self.assertEqual(after_snapshot["objects_bytes"], before_snapshot["objects_bytes"])
        cache_root = settings.cache_repo.parent
        self.assertEqual(list(cache_root.glob("objects.bak-reclaim-*")), [])
        self.assertEqual(list(cache_root.glob(".reclaim-stage-*")), [])
        # The restored cache is still usable.
        proc = self._cache_git("rev-parse", "--verify", "--quiet", f"{self.sha_web_head}^{{commit}}")
        self.assertEqual(proc.returncode, 0)


if __name__ == "__main__":
    unittest.main(verbosity=2)
