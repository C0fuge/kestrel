"""Exercise retained-data, output-schema and owned cleanup refusals without Java or Docker."""
import copy
import gzip
import importlib.util
import io
import json
from pathlib import Path
import stat
import sys
import tempfile
import unittest
from unittest import mock
import warnings
import zipfile
import hashlib

SPEC = importlib.util.spec_from_file_location("reader", Path(__file__).with_name("native-profile-analysis.py"))
READER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(READER)


class ProfileAnalysisTest(unittest.TestCase):
    def test_unpinned_or_dirty_checkout_refused_before_importing_external_code(self):
        for responses in (("wrong",), (READER.BRIDGE_SOURCE, " M changed.py")):
            with self.subTest(responses=responses), mock.patch.object(sys, "argv", ["reader", "--bridge", "/unused",
                     "--native-controls", "/unused", "--output", "/unused"]), \
                    mock.patch.object(READER.subprocess, "check_output", side_effect=responses), \
                    mock.patch.object(READER.runpy, "run_path") as execute:
                with self.assertRaises(ValueError):
                    READER.main()
                execute.assert_not_called()

    def archive(self, changed=False, extra=None):
        payload = b"sample"
        raw = hashlib.sha256(payload).hexdigest() + "  payload.txt\n"
        data = {"payload.txt": payload, "RAW-SHA256SUMS": raw.encode(), "workflow-finalization.json": b"{}"}
        final = "".join(hashlib.sha256(value).hexdigest() + "  " + name + "\n" for name, value in data.items())
        stream = io.BytesIO()
        with zipfile.ZipFile(stream, "w") as archive:
            for name, value in data.items():
                archive.writestr(name, b"changed" if changed and name == "payload.txt" else value)
            archive.writestr("SHA256SUMS", final)
            if extra:
                with warnings.catch_warnings():
                    warnings.simplefilter("ignore", UserWarning)
                    archive.writestr(*extra)
        stream.seek(0)
        return zipfile.ZipFile(stream)

    def test_complete_manifest_passes_and_changed_bytes_fail(self):
        with self.archive() as archive:
            self.assertIn("payload.txt", READER.manifest(archive))
        with self.archive(changed=True) as archive, self.assertRaisesRegex(ValueError, "digest differs"):
            READER.manifest(archive)

    def test_duplicate_traversal_and_symlink_members_refused(self):
        link = zipfile.ZipInfo("link")
        link.external_attr = (stat.S_IFLNK | 0o777) << 16
        for extra in (("payload.txt", b"duplicate"), ("../escape", b"unsafe"), (link, b"target")):
            with self.subTest(extra=str(extra[0])), self.archive(extra=extra) as archive, self.assertRaises(ValueError):
                READER.manifest(archive)

    def test_wrong_archive_size_or_sha_fails_before_zip_access(self):
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "input.zip"
            path.write_bytes(b"not a ZIP")
            for size, digest in ((1, READER.ARCHIVE_SHA), (path.stat().st_size, "a" * 64)):
                with self.subTest(size=size), mock.patch.object(READER, "ARCHIVE_BYTES", size), self.assertRaises(ValueError):
                    READER.project_recordings(path, Path(temporary) / "work", Path(temporary) / "out", {},
                                              {"BUILD": {"digest": lambda value: digest}})

    def metadata(self):
        run = {"id": READER.RUN, "head_sha": READER.BRIDGE_SOURCE, "run_attempt": 1,
               "event": "workflow_dispatch", "conclusion": "success", "status": "completed",
               "head_branch": "ci/native-image-screen-20261202"}
        artifact = {"id": READER.ARTIFACT, "digest": "sha256:" + READER.ARCHIVE_SHA,
                    "size_in_bytes": READER.ARCHIVE_BYTES, "expired": False,
                    "workflow_run": {"id": READER.RUN, "head_sha": READER.BRIDGE_SOURCE},
                    "name": f"native-image-screen-{READER.RUN}-1"}
        return run, artifact

    def test_wrong_run_attempt_sha_and_artifact_are_refused(self):
        run, artifact = self.metadata()
        READER.metadata(run, artifact)
        for record, field, value in ((run, "run_attempt", 2), (run, "head_sha", "wrong"),
                                      (artifact, "digest", "sha256:wrong"), (artifact, "expired", True)):
            changed = copy.deepcopy(record)
            changed[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                READER.metadata(changed if record is run else run, changed if record is artifact else artifact)

    def event(self, kind, thread="flight-server-default-executor-1"):
        value = {"type": kind, "time": "2026-12-02T02:25:00Z", "thread": thread, "duration_ns": 1,
                 "stack_present": True, "truncated": False,
                 "frames": [{"method": "pro.surpin.Handler.read", "descriptor": "()V", "line": 12,
                             "frame_type": "JIT compiled", "java_frame": True}]}
        if kind == "jdk.ObjectAllocationSample":
            value.update(weight=32, **{"class": "byte[]"})
        return value

    def derived(self, root, events=None, counts=None):
        events = events or [self.event("jdk.ExecutionSample"), self.event("jdk.ObjectAllocationSample"),
                            self.event("jdk.ThreadPark", "perf-client-1")]
        counts = counts or {"jdk.ExecutionSample": 1, "jdk.ObjectAllocationSample": 1,
                            "jdk.ThreadPark": 1, "jdk.InitialEnvironmentVariable": 14}
        for label in READER.LABELS:
            folder = root / label
            folder.mkdir()
            (folder / "reader.json").write_text(json.dumps({"observed_event_counts": counts}))
            with gzip.open(folder / "events.jsonl.gz", "wt") as output:
                for event in events:
                    output.write(json.dumps(event) + "\n")
        return {label: {"query_records": 10} for label in READER.LABELS}

    def test_summary_separates_scopes_weights_absent_kinds_and_skipped_private_counts(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = self.derived(root)
            result = READER.summarize(root, inputs)["recordings"]["r1-A"]
            self.assertEqual(32, result["sampled_weights_by_scope"]["server:jdk.ObjectAllocationSample"])
            self.assertEqual(1, result["recorded_duration_ns_by_scope"]["client:jdk.ThreadPark"])
            self.assertIsNone(result["selected_events"]["jdk.NativeMethodSample"]["count"])
            self.assertEqual({"jdk.InitialEnvironmentVariable": 14}, result["skipped_private_event_type_counts"])
            self.assertEqual("pro.surpin.Handler.read", result["leaf"]["server:jdk.ExecutionSample"][0]["name"])

    def test_summary_refuses_private_payload_unknown_kind_missing_weight_and_count_mismatch(self):
        base = [self.event("jdk.ExecutionSample"), self.event("jdk.ObjectAllocationSample")]
        cases = []
        for kind in ("jdk.InitialEnvironmentVariable", "unknown.event"):
            cases.append((base + [self.event(kind)], {"jdk.ExecutionSample": 1, "jdk.ObjectAllocationSample": 1}))
        missing = copy.deepcopy(base)
        del missing[1]["weight"]
        cases.append((missing, {"jdk.ExecutionSample": 1, "jdk.ObjectAllocationSample": 1}))
        cases.append((base, {"jdk.ExecutionSample": 2, "jdk.ObjectAllocationSample": 1}))
        for events, counts in cases:
            with self.subTest(events=events[-1]["type"]), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                inputs = self.derived(root, events, counts)
                with self.assertRaises((ValueError, KeyError)):
                    READER.summarize(root, inputs)

    def test_summary_retains_unknown_recorded_method_and_rejects_malformed_json(self):
        events = [self.event("jdk.ExecutionSample"), self.event("jdk.ObjectAllocationSample")]
        events[0]["frames"][0].update(method=None, descriptor=None, java_frame=False, frame_type="Native")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            inputs = self.derived(root, events, {"jdk.ExecutionSample": 1, "jdk.ObjectAllocationSample": 1})
            result = READER.summarize(root, inputs)["recordings"]["r1-A"]
            self.assertEqual("unknown recorded method", result["leaf"]["server:jdk.ExecutionSample"][0]["name"])
            with gzip.open(root / "r1-A/events.jsonl.gz", "wt") as output:
                output.write("not JSON\n")
            with self.assertRaises(json.JSONDecodeError):
                READER.summarize(root, inputs)

    def native(self, failure=None, ownership=False):
        native = {"IMAGE_ID": "sha256:" + "a" * 64, "BUILD": {"save": mock.Mock()},
                  "command": mock.Mock(), "cleanup_container": mock.Mock(return_value={"ExitCode": 0, "OOMKilled": False}),
                  "SMOKE": {"fetch": mock.Mock(side_effect=failure)}}
        def inspect(*args):
            command = native["command"].call_args.args[0]
            binds = [command[index + 1] for index, value in enumerate(command) if value == "--volume"]
            return {"HostConfig": {"NanoCpus": 2_000_000_000, "Memory": 4 * 1024**3, "MemorySwap": 4 * 1024**3,
                      "PidsLimit": 256, "ReadonlyRootfs": True, "NetworkMode": "none", "CapDrop": ["ALL"],
                      "Privileged": False, "Mounts": [], "Binds": binds, "PidMode": "",
                      "SecurityOpt": ["no-new-privileges"], "Tmpfs": {"/tmp": "rw,exec,nosuid,nodev,size=256m,mode=1777"}},
                    "Config": {"User": f"{READER.os.getuid()}:{READER.os.getgid()}", "Env": ["JAVA_TOOL_OPTIONS="],
                      "Entrypoint": ["/opt/java/openjdk/bin/java"], "Cmd": ["-Xmx1g", "-Duser.home=/tmp", "--source", "21",
                      "/reader/RetainedJfrReader.java", "/recordings", "/output"]}}
        native["inspect"] = mock.Mock(side_effect=inspect)
        native["check_owned"] = mock.Mock(side_effect=ValueError("ownership differs") if ownership else None, return_value="b" * 64)
        return native

    def test_timeout_preserves_primary_error_and_cleans_exact_recorded_id(self):
        with tempfile.TemporaryDirectory() as temporary:
            native = self.native(failure=TimeoutError("bounded attach"))
            with self.assertRaisesRegex(TimeoutError, "bounded attach"):
                READER.run_guest(native, Path("/reader.java"), Path("/profiles"), Path(temporary) / "reader", mock.Mock())
            owned = native["cleanup_container"].call_args.args[1]
            self.assertEqual("b" * 64, owned["id"])
            self.assertEqual("native-image-smoke-" + owned["nonce"], owned["name"])
            self.assertEqual(420, native["SMOKE"]["fetch"].call_args.kwargs["timeout"])
            command = native["command"].call_args.args[0]
            self.assertIn("--network=none", command)
            self.assertNotIn("GH_TOKEN", " ".join(command))

    def test_ownership_refusal_never_starts_guest_and_finalizer_uses_recorded_identity(self):
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            native = self.native(ownership=True)
            with self.assertRaisesRegex(ValueError, "ownership"):
                READER.run_guest(native, Path("/reader.java"), Path("/profiles"), root / "reader", mock.Mock())
            native["SMOKE"]["fetch"].assert_not_called()
            owned = {"id": "b" * 64, "nonce": "c" * 32, "name": "native-image-smoke-" + "c" * 32}
            (root / "reader/owned-container.json").write_text(json.dumps(owned))
            (root / "reader/owned-container-id.json").write_text(json.dumps(owned))
            native["SMOKE"]["finalize"] = mock.Mock()
            READER.finalize(root, native, "failure")
            self.assertEqual(owned, native["cleanup_container"].call_args.args[1])
            native["SMOKE"]["finalize"].assert_called_once_with(root, "failure")


if __name__ == "__main__":
    unittest.main()
