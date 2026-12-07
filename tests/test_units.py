"""Unit tests for pure logic: path normalization, request aliases, publish CAS.

Run from the repository root with the project dependencies available::

    PYTHONPATH=.pydeps:. python3 -m unittest tests.test_units -v
"""

from __future__ import annotations

import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
if (ROOT / ".pydeps").exists() and str(ROOT / ".pydeps") not in sys.path:
    sys.path.insert(0, str(ROOT / ".pydeps"))
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from app.gitops import InvalidTargetPath, normalize_target_path  # noqa: E402
from app.models import PrepareRequest  # noqa: E402
from app.store import Store  # noqa: E402


class TestNormalizePath(unittest.TestCase):
    def test_basic(self):
        self.assertEqual(normalize_target_path("components/web-console"), "components/web-console")
        self.assertEqual(normalize_target_path("./components/web-console/"), "components/web-console")
        self.assertEqual(normalize_target_path("/components/web-console"), "components/web-console")
        self.assertEqual(normalize_target_path("components//web-console"), "components/web-console")
        self.assertEqual(normalize_target_path(""), "")
        self.assertEqual(normalize_target_path(None), "")
        self.assertEqual(normalize_target_path("/"), "")
        self.assertEqual(normalize_target_path("."), "")

    def test_reject_traversal(self):
        with self.assertRaises(InvalidTargetPath):
            normalize_target_path("components/../etc")
        with self.assertRaises(InvalidTargetPath):
            normalize_target_path("..")
        with self.assertRaises(InvalidTargetPath):
            normalize_target_path("a/\x00b")


class TestPrepareRequestAliases(unittest.TestCase):
    def test_alias_fields(self):
        req = PrepareRequest.model_validate({
            "build_line": "line-1",
            "commit_sha": "d07cfde82395",
            "directory": "components/agent",
        })
        self.assertEqual(req.line_id, "line-1")
        self.assertEqual(req.sha, "d07cfde82395")
        self.assertEqual(req.path, "components/agent")
        self.assertFalse(req.wait)

    def test_primary_fields_and_wait(self):
        req = PrepareRequest.model_validate({
            "line_id": "L_x.1",
            "sha": "0" * 40,
            "path": "components/web-console",
            "wait": "true",
            "delay": "1.5",
        })
        self.assertTrue(req.wait)
        self.assertEqual(req.delay_seconds, 1.5)

    def test_invalid_line_and_sha(self):
        with self.assertRaises(Exception):
            PrepareRequest.model_validate({"line_id": "bad/line", "sha": "abc", "path": ""})
        with self.assertRaises(Exception):
            PrepareRequest.model_validate({"line_id": "ok", "sha": "not-a-sha", "path": ""})


class TestPublishCasOrdering(unittest.TestCase):
    def setUp(self):
        self._tmp = tempfile.TemporaryDirectory()
        self.store = Store(Path(self._tmp.name) / "state")

    def tearDown(self):
        self._tmp.cleanup()

    def _pub(self, job_id: str, seq: int, sha: str) -> dict:
        return {
            "job_id": job_id, "line_id": "L", "seq": seq, "sha": sha, "path": "c",
            "archive_path": "/tmp/x.tar.gz", "archive_name": f"{job_id}.tar.gz",
            "archive_size": 1, "archive_sha256": "a" * 64,
        }

    def test_late_older_job_cannot_overwrite_newer_publish(self):
        a = self.store.create_job(line_id="L", sha="a" * 40, path="c", delay_seconds=0)
        b = self.store.create_job(line_id="L", sha="b" * 40, path="c", delay_seconds=0)
        self.assertEqual((a["id"], a["seq"]), (a["id"], 1))
        self.assertEqual(b["seq"], 2)

        # Later-accepted B finishes and publishes first.
        self.assertEqual(self.store.publish(b["id"], self._pub(b["id"], 2, "b" * 40)), "published")
        line = self.store.get_line("L")
        self.assertEqual(line["current"]["job_id"], b["id"])
        self.assertEqual(self.store.get_job(b["id"])["status"], "succeeded")

        # Earlier-accepted A finishes late: must be superseded, not publish.
        outcome = self.store.publish(a["id"], self._pub(a["id"], 1, "a" * 40))
        self.assertEqual(outcome, "superseded")
        line = self.store.get_line("L")
        self.assertEqual(line["current"]["job_id"], b["id"], "current copy must remain B")
        self.assertEqual(self.store.get_job(a["id"])["status"], "superseded")
        self.assertFalse(self.store.get_job(a["id"])["published"])

    def test_older_job_publishes_when_newer_never_published(self):
        a = self.store.create_job(line_id="L2", sha="a" * 40, path="c", delay_seconds=0)
        # B accepted later but fails (no publish) - A's success is still current.
        b = self.store.create_job(line_id="L2", sha="b" * 40, path="c", delay_seconds=0)
        self.store.update_job(b["id"], status="failed", error="boom")
        self.assertEqual(self.store.publish(a["id"], self._pub(a["id"], 1, "a" * 40)), "published")
        self.assertEqual(self.store.get_line("L2")["current"]["job_id"], a["id"])


if __name__ == "__main__":
    unittest.main(verbosity=2)
