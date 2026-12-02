"""Check artifact/source guards and owned cleanup failures without runtime execution."""
import hashlib
import importlib.util
import json
from pathlib import Path
import struct
import tempfile
import time
import unittest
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
        """Require Docker's explicit not-found text for the inspected target."""
        self.assertTrue(PROOF.absent(1, "[]\n", "Error: No such object: owned", "owned"))
        for error in ("Cannot connect to the Docker daemon", "Error: No such object: other", ""):
            self.assertFalse(PROOF.absent(1, "", error, "owned"))
        self.assertFalse(PROOF.absent(124, "", "Error: No such object: owned", "owned"))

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


if __name__ == "__main__":
    unittest.main()
