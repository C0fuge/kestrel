"""Check artifact/source guards and owned cleanup failures without runtime execution."""
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import struct
import tarfile
import tempfile
import time
import unittest
from unittest.mock import patch
import zipfile

HERE = Path(__file__).parent
SPEC = importlib.util.spec_from_file_location("prefix_proof", HERE / "arrow-prefix-proof.py")
PROOF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROOF)


def toy_class(major=55):
    """Make a minimal classfile for structural archive guards without invoking a compiler."""
    names = [b"proof/Synthetic", b"java/lang/Object"]
    pool = b"".join(b"\x01" + struct.pack(">H", len(name)) + name for name in names)
    pool += b"\x07\x00\x01\x07\x00\x02"
    return b"\xca\xfe\xba\xbe" + struct.pack(">HHH", 0, major, 5) + pool + struct.pack(
        ">HHHHHHH", 0x21, 3, 4, 0, 0, 0, 0)


class ArtifactGuards(unittest.TestCase):
    """Exercise hostile archives, strict source contexts and compiler-effect controls."""

    def test_graph_target_and_unchanged_control_are_explicit(self):
        """Accept an identical control while preserving all resources and rejecting ABI drift."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            original = root / "original.jar"
            body = toy_class()
            with zipfile.ZipFile(original, "w") as archive:
                archive.writestr(PROOF.OUTER, body)
                archive.writestr("META-INF/LICENSE", b"retained")
                archive.writestr("native/platform", b"retained-platform")
            result = PROOF.derive(original, root / "control.jar", body, {"variant": "control"})
            self.assertEqual([], result["changed"])
            self.assertEqual(2, result["preserved_entries"])
            with self.assertRaisesRegex(ValueError, "ABI"):
                PROOF.derive(original, root / "wrong.jar", toy_class(61), {})

    def test_duplicate_traversal_and_signed_replacement_are_refused(self):
        """Reject ambiguous, escaping and signed replacement inputs."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name in ("../escape", "/absolute", "META-INF/SIGNATURE.SF"):
                target = root / "bad.jar"
                with zipfile.ZipFile(target, "w") as archive:
                    archive.writestr(name, b"bad")
                with self.assertRaises(ValueError):
                    PROOF.entries(target, reject_signed=True)
            with zipfile.ZipFile(root / "duplicate.jar", "w") as archive:
                archive.writestr("same", b"first")
                with self.assertWarns(UserWarning):
                    archive.writestr("same", b"second")
            with self.assertRaises(ValueError):
                PROOF.entries(root / "duplicate.jar")

    def test_source_patch_drift_and_second_file_are_refused(self):
        """Require pinned complete source, patch and target instead of a fuzzy text replacement."""
        import difflib
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            old, new = b"before\nold\nafter\n", b"before\nnew\nafter\n"
            diff = "".join(difflib.unified_diff(old.decode().splitlines(True), new.decode().splitlines(True),
                fromfile="a/ArrowMessage.java", tofile="b/ArrowMessage.java"))
            source_patch = root / "source.patch"
            source_patch.write_text(diff)
            sha = lambda value: hashlib.sha256(value).hexdigest()
            self.assertEqual(new, PROOF.apply_exact(old, source_patch, sha(old), sha(diff.encode()), sha(new)))
            with self.assertRaises(ValueError):
                PROOF.apply_exact(b"changed\n", source_patch, sha(old), sha(diff.encode()), sha(new))
            source_patch.write_text(diff + "--- a/other\n+++ b/other\n")
            with self.assertRaises(ValueError):
                PROOF.apply_exact(old, source_patch, sha(old), PROOF.digest(source_patch), sha(new))

    def test_existing_seal_rejects_unlisted_or_changed_raw_files(self):
        """Do not treat an interrupted output with missing evidence as already finalized."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            PROOF.save(root / "owner.json", {"nonce": "example"})
            (root / "raw.txt").write_text("original")
            PROOF.seal(root)
            PROOF.recover(root)
            (root / "extra.txt").write_text("unlisted")
            with self.assertRaisesRegex(ValueError, "omits"):
                PROOF.recover(root)
            (root / "extra.txt").unlink()
            (root / "raw.txt").write_text("changed")
            with self.assertRaisesRegex(ValueError, "differs"):
                PROOF.recover(root)

    def test_fixed_inventory_requires_real_wire_and_lifetime_evidence(self):
        """A positive count cannot replace missing cases, categories or actual raw wire bytes."""
        import copy
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wires").mkdir()
            (root / "wires/metadata-only-null.bin").write_bytes(b"")
            expected = {"cases": [{"name": "metadata-only-null", "category": "metadata-only", "wire": True}]}
            summary = {"ok": True, "allocator_after": 0, "resource_count": 1,
                       "transport_fast_append_tested": False, "large_uint32_body_allocated": False,
                       "case_count": 1, "wire_case_count": 1, "cases": [
                           {"name": "metadata-only-null", "category": "metadata-only", "wire_complete": True,
                            "allocator_after": 0, "wire_bytes": 0,
                            "wire_sha256": hashlib.sha256(b"").hexdigest()}]}
            self.assertEqual({"metadata-only-null.bin": hashlib.sha256(b"").hexdigest()},
                             PROOF.verify_fixture(root, summary, expected))
            for key, value in (("category", "wrong"), ("allocator_after", 1), ("wire_complete", False),
                               ("wire_sha256", "0" * 64)):
                broken = copy.deepcopy(summary)
                broken["cases"][0][key] = value
                with self.assertRaises(ValueError):
                    PROOF.verify_fixture(root, broken, expected)
            (root / "wires/extra.bin").write_bytes(b"unlisted")
            with self.assertRaisesRegex(ValueError, "inventory"):
                PROOF.verify_fixture(root, summary, expected)

    def test_actual_protobuf_provider_must_be_unique_and_pinned(self):
        """A resolved JAR does not count when another artifact actually supplied the encoder."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jar = root / "protobuf-java-4.34.1.jar"
            with zipfile.ZipFile(jar, "w") as archive:
                archive.writestr("com/google/protobuf/CodedOutputStream.class", b"fixture")
            sha = PROOF.digest(jar)
            log = root / "classes.log"
            row = "[1.2s][info][class,load] com.google.protobuf.CodedOutputStream source: "
            log.write_text(row + "file:/proof/deps/" + jar.name + "\n")
            self.assertEqual(sha, PROOF.protobuf_provider(log, jar, sha)["jar_sha256"])
            for content in ("", row + "file:/other/wrong.jar\n",
                            (row + "file:/proof/deps/" + jar.name + "\n") * 2):
                log.write_text(content)
                with self.assertRaises(ValueError):
                    PROOF.protobuf_provider(log, jar, sha)
            log.write_text(row + "file:/proof/deps/" + jar.name + "\n")
            with self.assertRaises(ValueError):
                PROOF.protobuf_provider(log, jar, "0" * 64)


class CleanupGuards(unittest.TestCase):
    """Exercise ambiguous creation and independently bounded exact-ownership cleanup."""

    def make_proof(self, folder, container=None):
        """Make a cleanup-only object whose Docker calls are supplied by each test."""
        value = object.__new__(PROOF.Proof)
        value.output, value.nonce = Path(folder), "a" * 32
        value.name, value.container = "arrow-prefix-" + value.nonce, container
        value.image_id, value.pins = "sha256:" + "b" * 64, {}
        value.deadline, value.last_stderr = 0, ""
        return value

    def test_not_found_is_not_a_daemon_error(self):
        """Accept the retained lowercase response while preserving exact target identity."""
        identity = "8cef3ab919e5a198d7285c1fb0a83df8ffc3dab00530dff3a6cb09b0d111a553"
        retained = "error: no such object: " + identity + "\n"
        self.assertTrue(PROOF.absent(1, "[]\n", retained, identity))
        self.assertTrue(PROOF.absent(1, "[]\n", "ERROR: NO SUCH OBJECT: " + identity, identity))
        self.assertTrue(PROOF.absent(1, "", "Error response from daemon: No such container: owned", "owned"))
        for error in ("Cannot connect to the Docker daemon", "Error: No such object: other",
                      "error: no such object: " + identity.upper(), "error: no such object: " + identity + "x", ""):
            self.assertFalse(PROOF.absent(1, "", error, identity))
        self.assertFalse(PROOF.absent(1, "unexpected", retained, identity))
        self.assertFalse(PROOF.absent(124, "", retained, identity))

    def test_ambiguous_create_recovers_exact_nonce_identity_and_cleanup_reserve(self):
        """Recover the intended name and remove its owned ID even after the work budget expires."""
        with tempfile.TemporaryDirectory() as temporary:
            proof = self.make_proof(temporary)
            identity = "c" * 64
            commands = []
            def run(label, command, **options):
                commands.append((label, command))
                self.assertGreater(proof.deadline, time.monotonic() + 30)
                if label == "cleanup-identity":
                    self.assertEqual(proof.name, command[-1])
                    return 0, json.dumps({"id": identity, "image": proof.image_id,
                                          "labels": {"prefix.proof": proof.nonce}})
                if label == "state":
                    return 0, json.dumps({"Running": False, "OOMKilled": False, "ExitCode": 0})
                if label == "removed":
                    proof.last_stderr = "Error: No such object: " + identity
                    return 1, "[]"
                return 0, ""
            proof.run = run
            proof.cleanup()
            result = json.loads((Path(temporary) / "cleanup.json").read_text())
            self.assertTrue(result["removed"])
            self.assertEqual(identity, proof.container)
            self.assertEqual(["cleanup-identity", "stop", "state", "remove", "removed"],
                             [name for name, command in commands])

    def test_wrong_nonce_never_mutates(self):
        """Do not stop or remove a name/ID whose ownership label differs."""
        with tempfile.TemporaryDirectory() as temporary:
            proof = self.make_proof(temporary)
            commands = []
            def run(label, command, **options):
                commands.append(label)
                return 0, json.dumps({"id": "c" * 64, "image": proof.image_id,
                                      "labels": {"prefix.proof": "other"}})
            proof.run = run
            with self.assertRaisesRegex(ValueError, "unowned"):
                proof.cleanup()
            self.assertEqual(["cleanup-identity"], commands)

    def test_stop_or_state_failure_still_attempts_owned_removal(self):
        """Retain failure rather than leave an owned guest after a stop/state error."""
        with tempfile.TemporaryDirectory() as temporary:
            proof = self.make_proof(temporary, "c" * 64)
            calls = []
            def run(label, command, **options):
                calls.append(label)
                if label == "cleanup-identity":
                    return 0, json.dumps({"id": proof.container, "image": proof.image_id,
                                          "labels": {"prefix.proof": proof.nonce}})
                if label in ("stop", "state"):
                    return 1, ""
                if label == "removed":
                    proof.last_stderr = "Error: No such object: " + proof.container
                    return 1, "[]"
                return 0, ""
            proof.run = run
            with self.assertRaises(ValueError):
                proof.cleanup()
            self.assertIn("remove", calls)
            self.assertTrue(json.loads((Path(temporary) / "cleanup.json").read_text())["removed"])


class CompilerInputGuards(unittest.TestCase):
    """Exercise bounded official-input handling with tiny synthetic data, never a real JDK."""

    LIMITS = {"max_members": 20, "max_member_bytes": 1024, "max_payload_bytes": 4096,
              "extract_seconds": 10}

    def make_archive(self, path, members):
        """Write explicit synthetic tar types and permissions without extracting them."""
        with tarfile.open(path, "w:gz") as archive:
            for name, kind, value, mode in members:
                info = tarfile.TarInfo(name)
                info.type, info.mode = kind, mode
                if kind == tarfile.REGTYPE:
                    info.size = len(value)
                    archive.addfile(info, io.BytesIO(value))
                else:
                    if kind in (tarfile.SYMTYPE, tarfile.LNKTYPE):
                        info.linkname = value
                    archive.addfile(info)

    def test_streamed_download_retains_verified_original_and_failure_receipts(self):
        """Refuse truncated, oversized or wrong-hash inputs while retaining actual received bytes."""
        payload = b"synthetic compiler input"
        metadata = {"url": "https://example.invalid/compiler.tar.gz", "bytes": len(payload),
                    "sha256": hashlib.sha256(payload).hexdigest()}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for label, received in (("good", payload), ("short", payload[:-1]),
                                    ("long", payload + b"!"), ("wrong-hash", b"x" * len(payload))):
                with self.subTest(label=label):
                    response = io.BytesIO(received)
                    response.status = 200
                    target, receipt = root / (label + ".tar.gz"), root / (label + ".json")
                    with patch.object(PROOF.urllib.request, "urlopen", return_value=response):
                        if label == "good":
                            PROOF.streamed_download(metadata, target, receipt, 1024, 10)
                        else:
                            with self.assertRaises(ValueError):
                                PROOF.streamed_download(metadata, target, receipt, 1024, 10)
                    evidence = json.loads(receipt.read_text())
                    self.assertEqual(received, target.read_bytes())
                    self.assertEqual(len(received), evidence["bytes"])
                    self.assertEqual(hashlib.sha256(received).hexdigest(), evidence["sha256"])
                    self.assertEqual(label == "good", evidence["verified"])
            with patch.object(PROOF.urllib.request, "urlopen") as fetch:
                with self.assertRaisesRegex(ValueError, "bound"):
                    PROOF.streamed_download(metadata, root / "blocked", root / "blocked.json", 1, 10)
                fetch.assert_not_called()

    def test_streamed_download_deadline_retains_partial_input(self):
        """A slow input cannot consume an unbounded download window or lose its failure receipt."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            metadata = {"url": "https://example.invalid/slow", "bytes": 2,
                        "sha256": hashlib.sha256(b"ab").hexdigest()}
            response = io.BytesIO(b"ab")
            response.status = 200
            with patch.object(PROOF.urllib.request, "urlopen", return_value=response), \
                    patch.object(response, "read", side_effect=[b"a"]), \
                    patch.object(PROOF.time, "monotonic", side_effect=[0, 0, 11, 11]):
                with self.assertRaises(TimeoutError):
                    PROOF.streamed_download(metadata, root / "partial", root / "receipt.json", 1024, 10)
            evidence = json.loads((root / "receipt.json").read_text())
            self.assertEqual(b"a", (root / "partial").read_bytes())
            self.assertEqual(1, evidence["bytes"])
            self.assertFalse(evidence["verified"])
            self.assertEqual("TimeoutError", evidence["error_type"])

    def test_wall_timer_interrupts_a_blocked_read_and_restores_prior_handler(self):
        """A blocked HTTP read must be interruptible without waiting for another chunk-loop check."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            metadata = {"url": "https://example.invalid/blocked", "bytes": 1,
                        "sha256": hashlib.sha256(b"a").hexdigest()}
            response = io.BytesIO(b"a")
            response.status = 200
            previous = PROOF.signal.getsignal(PROOF.signal.SIGALRM)
            def blocked(size):
                PROOF.signal.getsignal(PROOF.signal.SIGALRM)(PROOF.signal.SIGALRM, None)
            with patch.object(PROOF.urllib.request, "urlopen", return_value=response), \
                    patch.object(response, "read", side_effect=blocked):
                with self.assertRaises(TimeoutError):
                    PROOF.streamed_download(metadata, root / "partial", root / "receipt.json", 1024, 10)
            self.assertEqual(previous, PROOF.signal.getsignal(PROOF.signal.SIGALRM))
            self.assertEqual((0.0, 0.0), PROOF.signal.getitimer(PROOF.signal.ITIMER_REAL))
            evidence = json.loads((root / "receipt.json").read_text())
            self.assertFalse(evidence["verified"])
            self.assertEqual("TimeoutError", evidence["error_type"])

    def test_archive_preserves_contents_and_safe_links_with_sanitized_permissions(self):
        """Keep compiler files/link graph and inventory while discarding archive ownership/write bits."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive, cache, inventory = root / "input.tar.gz", root / "cache", root / "inventory.json"
            self.make_archive(archive, [
                ("jdk", tarfile.DIRTYPE, "", 0o777),
                ("jdk/bin/javac", tarfile.REGTYPE, b"synthetic executable", 0o777),
                ("jdk/release", tarfile.REGTYPE, b"synthetic release", 0o666),
                ("jdk/bin/compiler", tarfile.SYMTYPE, "javac", 0o777),
                ("jdk/bin/compiler-hard", tarfile.LNKTYPE, "jdk/bin/javac", 0o755)])
            home = PROOF.extract_compiler(archive, cache, inventory, self.LIMITS)
            evidence = json.loads(inventory.read_text())
            self.assertEqual(cache / "jdk", home)
            self.assertTrue(evidence["ok"])
            self.assertEqual(5, evidence["member_count"])
            self.assertEqual(b"synthetic executable", (home / "bin/compiler").read_bytes())
            self.assertEqual((home / "bin/javac").stat().st_ino, (home / "bin/compiler-hard").stat().st_ino)
            self.assertEqual(0o755, (home / "bin/javac").stat().st_mode & 0o777)
            self.assertEqual(0o644, (home / "release").stat().st_mode & 0o777)
            rows = {row["path"]: row for row in evidence["files"]}
            self.assertEqual(hashlib.sha256(b"synthetic executable").hexdigest(),
                             rows["jdk/bin/javac"]["sha256"])
            self.assertEqual({"jdk/bin/compiler": "bin/javac", "jdk/bin/compiler-hard": "bin/compiler-hard"},
                             evidence["resolved_links"])
            self.assertEqual(["jdk", "jdk/bin/javac", "jdk/release"],
                             [row["path"] for row in evidence["files"] if row["type"] in ("directory", "file")])

    def test_unsafe_archive_members_and_resource_limits_are_refused(self):
        """Refuse escaping paths/links, special files, privileged modes and excessive expanded inputs."""
        file = ("jdk/release", tarfile.REGTYPE, b"safe", 0o644)
        cases = {
            "traversal": [("jdk/../escape", tarfile.REGTYPE, b"bad", 0o644)],
            "absolute": [("/escape", tarfile.REGTYPE, b"bad", 0o644)],
            "duplicate": [file, file],
            "multiple-roots": [file, ("other/release", tarfile.REGTYPE, b"bad", 0o644)],
            "root-file": [("jdk", tarfile.REGTYPE, b"bad", 0o644)],
            "absolute-link": [file, ("jdk/link", tarfile.SYMTYPE, "/etc/passwd", 0o777)],
            "escape-link": [file, ("jdk/link", tarfile.SYMTYPE, "../../escape", 0o777)],
            "hardlink-outside": [file, ("jdk/link", tarfile.LNKTYPE, "outside", 0o644)],
            "hardlink-nonfile": [("jdk/dir", tarfile.DIRTYPE, "", 0o755),
                                 ("jdk/link", tarfile.LNKTYPE, "jdk/dir", 0o644)],
            "link-ancestor": [file, ("jdk/link", tarfile.SYMTYPE, "target", 0o777),
                              ("jdk/link/file", tarfile.REGTYPE, b"bad", 0o644)],
            "fifo": [("jdk/pipe", tarfile.FIFOTYPE, "", 0o644)],
            "privileged": [("jdk/bin/javac", tarfile.REGTYPE, b"bad", 0o4755)],
            "member-bound": [("jdk/large", tarfile.REGTYPE, b"x" * 1025, 0o644)],
            "payload-bound": [("jdk/" + str(i), tarfile.REGTYPE, b"x" * 1024, 0o644) for i in range(5)],
            "count-bound": [("jdk/" + str(i), tarfile.REGTYPE, b"", 0o644) for i in range(21)]}
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for label, members in cases.items():
                with self.subTest(label=label):
                    folder = root / label
                    folder.mkdir()
                    self.make_archive(folder / "input.tar.gz", members)
                    with self.assertRaises(ValueError):
                        PROOF.extract_compiler(folder / "input.tar.gz", folder / "cache",
                                               folder / "inventory.json", self.LIMITS)
                    self.assertFalse(json.loads((folder / "inventory.json").read_text())["ok"])
            self.assertFalse((root / "escape").exists())

    def test_archive_deadline_refuses_before_installing_compiler_files(self):
        """Retain a failed inventory if bounded extraction times out before a usable JDK exists."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            self.make_archive(root / "input.tar.gz", [("jdk/release", tarfile.REGTYPE, b"small", 0o644)])
            with patch.object(PROOF.time, "monotonic", side_effect=[0, 11, 11]):
                with self.assertRaises(TimeoutError):
                    PROOF.extract_compiler(root / "input.tar.gz", root / "cache",
                                           root / "inventory.json", self.LIMITS)
            evidence = json.loads((root / "inventory.json").read_text())
            self.assertFalse(evidence["ok"])
            self.assertEqual("TimeoutError", evidence["error_type"])
            self.assertFalse((root / "cache").exists())

    def test_link_expansion_pivot_dangling_and_cycles_are_refused(self):
        """Lexically safe targets must still resolve within the actual root after every link expands."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            cases = {
                "pivot": [("jdk/safe", tarfile.DIRTYPE, "", 0o755),
                          ("jdk/safe/link", tarfile.SYMTYPE, "..", 0o777),
                          ("jdk/a", tarfile.SYMTYPE, "safe/link/../../escape", 0o777)],
                "dangling": [("jdk/link", tarfile.SYMTYPE, "missing", 0o777)],
                "cycle": [("jdk/a", tarfile.SYMTYPE, "b", 0o777),
                          ("jdk/b", tarfile.SYMTYPE, "a", 0o777)]}
            for label, members in cases.items():
                with self.subTest(label=label):
                    folder = root / label
                    folder.mkdir()
                    (folder / "escape").write_bytes(b"outside sentinel")
                    self.make_archive(folder / "input.tar.gz", members)
                    with self.assertRaisesRegex(ValueError, "outside" if label == "pivot" else "dangling|cyclic"):
                        PROOF.extract_compiler(folder / "input.tar.gz", folder / "cache",
                                               folder / "inventory.json", self.LIMITS)
                    self.assertFalse(json.loads((folder / "inventory.json").read_text())["ok"])
                    self.assertEqual(b"outside sentinel", (folder / "escape").read_bytes())


if __name__ == "__main__":
    unittest.main()
