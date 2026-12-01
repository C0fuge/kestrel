"""Driver regressions: no live GitHub dispatches, builds or AI requests."""

import argparse
import importlib.util
import json
from pathlib import Path
import subprocess
import tempfile
import unittest
import zipfile
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("ci_run", Path(__file__).with_name("ci-run.py"))
DRIVER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(DRIVER)
SHA = "a" * 40
REQUEST = "00000000-0000-0000-0000-000000000001"


def run_record(run_id=11, sha=SHA, conclusion="success", event="workflow_dispatch"):
    return {"id": run_id, "head_sha": sha, "head_branch": "topic",
            "event": event, "created_at": "2026-01-01T00:00:02Z",
            "html_url": f"https://example.test/runs/{run_id}", "status": "completed",
            "display_title": f"Dev CI [{REQUEST}]", "run_attempt": 1,
            "conclusion": conclusion}


def state_record():
    return {"schema_version": 1, "repo": "example/project", "ref": "topic", "sha": SHA,
            "created_at": "2026-01-01T00:00:01+00:00", "known_run_ids": [10],
            "request_id": REQUEST, "run_attempt": 1,
            "inputs": {"tier": "fast", "modules": "flight-server", "tests": "",
                       "package": "false", "request_id": REQUEST}, "usage_check": None, "run_id": 11}


class FakeGitHub:
    def __init__(self):
        self.dispatched = 0
        self.fail_dispatch = False
        self.runs = []
        self.run = run_record()
        self.artifacts = [{"id": 88, "name": "ci-test-summary", "expired": False}]
        self.downloads = []

    def request(self, path, paginate=False):
        if "/commits/" in path:
            return {"sha": SHA}
        if "workflows/" in path:
            return {"workflow_runs": self.runs}
        if "/jobs?" in path:
            return [{"jobs": [{"id": 2, "conclusion": self.run["conclusion"]}]}]
        if "/artifacts?" in path:
            return [{"artifacts": self.artifacts}]
        return self.run

    def dispatch(self, state):
        self.dispatched += 1
        if self.fail_dispatch:
            raise DRIVER.DriverError("lost receipt")
        self.run["display_title"] = f"Dev CI [{state['request_id']}]"
        self.runs = [self.run]

    def download(self, path, destination):
        self.downloads.append(path)
        if "artifacts/88/" in path:
            with zipfile.ZipFile(destination, "w") as archive:
                archive.writestr("summary.json", json.dumps({
                    "schema_version": 1, "status": "passed", "report_status": "passed",
                    "build_outcome": "success", "tier": "fast", "scope": {},
                    "totals": {"tests": 2, "passed": 2, "failures": 0, "errors": 0, "skipped": 0},
                    "failed_tests": [], "invalid_reports": []}))
        else:
            Path(destination).write_bytes(b"raw fixture bytes; never extracted")


class DriverTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.path = self.root / "state.json"
        self.gh = FakeGitHub()
        self.args = argparse.Namespace(repo="example/project", ref="topic", tier="fast",
                                       modules="flight-server", tests="", state=str(self.path),
                                       usage_check=None, discover_timeout=0)

    def test_start_dispatches_once_and_existing_state_reuses_run(self):
        with patch.object(DRIVER, "utcnow", return_value="2026-01-01T00:00:01+00:00"):
            result = DRIVER.start(self.args, self.gh)
        self.assertEqual(11, result["run_id"])
        DRIVER.start(self.args, self.gh)
        self.assertEqual(1, self.gh.dispatched)
        self.args.tests = "ChangedTest"
        with self.assertRaisesRegex(DRIVER.DriverError, "another request"):
            DRIVER.start(self.args, self.gh)

    def test_uncertain_receipt_is_not_dispatched_again(self):
        self.gh.fail_dispatch = True
        with patch.object(DRIVER, "utcnow", return_value="2026-01-01T00:00:01+00:00"):
            with self.assertRaisesRegex(DRIVER.DriverError, "lost receipt"):
                DRIVER.start(self.args, self.gh)
        self.assertEqual("dispatch_uncertain", json.loads(self.path.read_text())["phase"])
        saved = json.loads(self.path.read_text())
        self.gh.run["display_title"] = f"Dev CI [{saved['request_id']}]"
        self.gh.runs = [self.gh.run]
        result = DRIVER.start(self.args, self.gh)
        self.assertEqual(11, result["run_id"])
        self.assertEqual(1, self.gh.dispatched)

    def test_no_candidate_does_not_dispatch_on_resume(self):
        state = state_record()
        state.pop("run_id")
        DRIVER.write_json(self.path, state)
        with self.assertRaisesRegex(DRIVER.DriverError, "not identified"):
            DRIVER.start(self.args, self.gh)
        self.assertEqual(0, self.gh.dispatched)

    def test_known_wrong_sha_wrong_event_and_old_runs_do_not_match(self):
        state = state_record()
        old = run_record(12)
        old["created_at"] = "2025-12-31T23:59:00Z"
        candidates = [run_record(10), run_record(12, "b" * 40),
                      run_record(13, event="push"), old]
        self.assertIsNone(DRIVER.match_run(state, candidates))

    def test_ambiguous_dispatch_refuses_arbitrary_choice(self):
        with self.assertRaisesRegex(DRIVER.DriverError, "ambiguous"):
            DRIVER.match_run(state_record(), [run_record(11), run_record(12)])

    def test_usage_failure_prevents_dispatch(self):
        self.args.usage_check = str(self.root / "guard.py")
        with patch.object(DRIVER.subprocess, "run", return_value=subprocess.CompletedProcess([], 70)):
            with self.assertRaises(DRIVER.UsageStop):
                DRIVER.start(self.args, self.gh)
        self.assertFalse(self.path.exists())
        self.assertEqual(0, self.gh.dispatched)

    def test_watch_inherits_usage_guard_and_does_not_cancel(self):
        state = state_record()
        state["usage_check"] = "guard.py"
        DRIVER.write_json(self.path, state)
        args = argparse.Namespace(state=str(self.path), output=str(self.root / "output"),
                                  usage_check=None, timeout=1, interval=1)
        with patch.object(DRIVER.subprocess, "run", return_value=subprocess.CompletedProcess([], 70)):
            with self.assertRaises(DRIVER.UsageStop):
                DRIVER.watch(args, self.gh)
        self.assertEqual([], self.gh.downloads)
        self.assertEqual(0, self.gh.dispatched)

    def test_watch_refuses_changed_run_identity(self):
        DRIVER.write_json(self.path, state_record())
        self.gh.run["head_sha"] = "b" * 40
        args = argparse.Namespace(state=str(self.path), output=str(self.root / "output"),
                                  usage_check=None, timeout=1, interval=1)
        with self.assertRaisesRegex(DRIVER.DriverError, "identity"):
            DRIVER.watch(args, self.gh)
        self.assertEqual([], self.gh.downloads)

    def test_failed_run_keeps_failure_and_raw_zips_manifest(self):
        DRIVER.write_json(self.path, state_record())
        self.gh.run["conclusion"] = "failure"
        args = argparse.Namespace(state=str(self.path), output=str(self.root / "output"),
                                  usage_check=None, timeout=1, interval=1)
        result = DRIVER.watch(args, self.gh)
        self.assertEqual("failure", result["conclusion"])
        self.assertTrue(result["collection_complete"])
        folder = self.root / "output" / "11" / "attempt-1"
        manifest = json.loads((folder / "manifest.json").read_text())
        entries = {entry["path"]: entry for entry in manifest["files"]}
        self.assertIn("logs.zip", entries)
        self.assertIn("artifact-88.zip", entries)
        self.assertEqual(DRIVER.digest(folder / "logs.zip"), entries["logs.zip"]["sha256"])
        self.assertEqual("collected", json.loads(self.path.read_text())["phase"])

    def test_missing_artifacts_cannot_be_a_complete_collection(self):
        self.gh.artifacts = []
        result = DRIVER.collect(self.gh, state_record(), self.gh.run, self.root)
        self.assertFalse(result["collection_complete"])
        self.assertIn("no retained artifacts", result["errors"][0])

    def test_expired_artifact_and_digest_mismatch_are_retained_as_errors(self):
        self.gh.artifacts = [{"id": 1, "expired": True},
                             {"id": 2, "expired": False, "digest": "sha256:" + "0" * 64}]
        result = DRIVER.collect(self.gh, state_record(), self.gh.run, self.root)
        self.assertFalse(result["collection_complete"])
        self.assertEqual(3, len(result["errors"]))
        self.assertTrue((self.root / "11" / "attempt-1" / "artifact-2.zip").exists())

    def test_usage_unavailable_fails_closed(self):
        with patch.object(DRIVER.subprocess, "run", side_effect=subprocess.TimeoutExpired([], 30)):
            with self.assertRaises(DRIVER.UsageStop):
                DRIVER.check_usage({"usage_check": "guard.py"})

    def test_other_nonce_never_matches_even_when_it_is_the_only_new_run(self):
        other = run_record()
        other["display_title"] = "Dev CI [another-request]"
        self.assertIsNone(DRIVER.match_run(state_record(), [other]))

    def test_supplied_guard_is_persisted_before_resume_discovery(self):
        state = state_record()
        state.pop("run_id")
        DRIVER.write_json(self.path, state)
        self.args.usage_check = str(self.root / "guard.py")
        with patch.object(DRIVER.subprocess, "run", return_value=subprocess.CompletedProcess([], 70)):
            with self.assertRaises(DRIVER.UsageStop):
                DRIVER.start(self.args, self.gh)
        self.assertEqual(self.args.usage_check, json.loads(self.path.read_text())["usage_check"])
        self.assertEqual(0, self.gh.dispatched)

    def test_external_rerun_is_refused_before_collection(self):
        DRIVER.write_json(self.path, state_record())
        self.gh.run["run_attempt"] = 2
        args = argparse.Namespace(state=str(self.path), output=str(self.root / "output"),
                                  usage_check=None, timeout=1, interval=1)
        with self.assertRaisesRegex(DRIVER.DriverError, "identity"):
            DRIVER.watch(args, self.gh)
        self.assertFalse((self.root / "output").exists())

    def test_repeated_collection_reuses_verified_bytes_without_overwrite(self):
        state = state_record()
        first = DRIVER.collect(self.gh, state, self.gh.run, self.root)
        downloads = list(self.gh.downloads)
        second = DRIVER.collect(self.gh, state, self.gh.run, self.root)
        self.assertEqual(first, second)
        self.assertEqual(downloads, self.gh.downloads)
        log = self.root / "11" / "attempt-1" / "logs.zip"
        log.write_bytes(b"changed")
        with self.assertRaisesRegex(DRIVER.DriverError, "refusing to overwrite"):
            DRIVER.collect(self.gh, state, self.gh.run, self.root)
        self.assertEqual(b"changed", log.read_bytes())

    def test_summary_member_is_unique_bounded_and_never_extracted(self):
        path = self.root / "artifact.zip"
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("../summary.json", "{}")
            archive.writestr("other/summary.json", "{}")
        with self.assertRaisesRegex(DRIVER.DriverError, "ambiguous"):
            DRIVER.read_test_summary(path)
        self.assertFalse((self.root.parent / "summary.json").exists())
        with zipfile.ZipFile(path, "w") as archive:
            archive.writestr("summary.json", "x" * (2 * 1024 * 1024 + 1))
        with self.assertRaisesRegex(DRIVER.DriverError, "larger"):
            DRIVER.read_test_summary(path)

    def test_cli_returns_nonzero_for_cancelled_or_failed_run(self):
        for conclusion in ("cancelled", "failure", None):
            with self.subTest(conclusion=conclusion):
                result = {"collection_complete": True, "conclusion": conclusion,
                          "maven_summary": {"status": "passed"}}
                with patch.object(DRIVER, "watch", return_value=result):
                    code = DRIVER.main(["watch", "--state", str(self.path), "--output", str(self.root)])
                self.assertEqual(1, code)


if __name__ == "__main__":
    unittest.main()
