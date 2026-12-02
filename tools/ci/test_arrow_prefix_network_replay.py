"""Exercise retained-package trust and replay failure guards without runtime tools."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import stat
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import zipfile

SPEC = importlib.util.spec_from_file_location("prefix_network_replay", Path(__file__).with_name("arrow-prefix-network-replay.py"))
REPLAY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REPLAY)


def archive_fixture(root, members, ledger=None, symlink=None):
    """Produce a small known-byte archive whose trust envelope can be independently corrupted."""
    archive = root / "prior.zip"
    rows = ledger if ledger is not None else {name: hashlib.sha256(data).hexdigest() for name, data in members.items()}
    seal = "".join(digest + "  " + name + "\n" for name, digest in sorted(rows.items())).encode()
    with zipfile.ZipFile(archive, "w") as output:
        for name, data in members.items():
            info = zipfile.ZipInfo(REPLAY.PREFIX + name)
            if name == symlink:
                info.external_attr = (stat.S_IFLNK | 0o777) << 16
            output.writestr(info, data)
        output.writestr(REPLAY.PREFIX + "SHA256SUMS", seal)
    expected = {"bytes": archive.stat().st_size, "sha256": hashlib.sha256(archive.read_bytes()).hexdigest()}
    return archive, expected


def metadata_fixture():
    """Return the explicitly failed source run and matching artifact receipt."""
    pins = REPLAY.UPSTREAM
    run = {"id": pins["run"], "head_sha": pins["sha"], "run_attempt": 1,
           "status": "completed", "conclusion": "failure", "event": "workflow_dispatch",
           "head_branch": "ci/arrow-prefix-proof-20261202", "path": ".github/workflows/arrow-prefix-server-proof.yml"}
    artifact = {"id": pins["artifact"], "expired": False, "size_in_bytes": pins["bytes"],
                "digest": "sha256:" + pins["sha256"], "workflow_run": {"id": pins["run"], "head_sha": pins["sha"]}}
    return run, artifact


class ReplayTrustGuards(unittest.TestCase):
    """Require exact original package evidence without weakening failed-run provenance."""

    def test_only_exact_failed_run_attempt_and_unexpired_digest_are_accepted(self):
        """An unrelated success, retry, wrong workflow or stale artifact cannot supply packages."""
        run, artifact = metadata_fixture()
        REPLAY.metadata(run, artifact)
        for key, value in (("conclusion", "success"), ("run_attempt", 2), ("head_sha", "b" * 40),
                           ("path", ".github/workflows/unrelated.yml"), ("event", "push")):
            with self.subTest(field=key), self.assertRaises(ValueError):
                REPLAY.metadata({**run, key: value}, artifact)
        for key, value in (("expired", True), ("size_in_bytes", 1), ("digest", "sha256:" + "b" * 64)):
            with self.subTest(field=key), self.assertRaises(ValueError):
                REPLAY.metadata(run, {**artifact, key: value})

    def test_all_sealed_files_are_verified_while_only_input_evidence_is_extracted(self):
        """Unconsumed historical runtime output still belongs to the immutable original seal."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            members = {"packages/control/server.jar": b"actual", "data/data-manifest.json": b"{}",
                       "runtime/prior-only/server.log": b"preserved-in-old-artifact"}
            archive, expected = archive_fixture(root, members)
            copied = REPLAY.extract_prior(archive, root / "owned", root / "receipt.json", expected)
            self.assertEqual(set(copied), {"packages/control/server.jar", "data/data-manifest.json"})
            self.assertFalse((root / "owned/runtime").exists())
            receipt = json.loads((root / "receipt.json").read_text())
            self.assertEqual(receipt["sealed_files_verified"], 3)
            self.assertFalse(receipt["archive_reuploaded"])
            with self.assertRaises(ValueError):
                REPLAY.extract_prior(archive, root / "owned", root / "second.json", expected)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive, expected = archive_fixture(root, members, {name: "a" * 64 for name in members})
            with self.assertRaises(ValueError):
                REPLAY.extract_prior(archive, root / "owned", root / "receipt.json", expected)

    def test_archive_root_paths_links_and_unsealed_extras_are_refused(self):
        """A cryptographically pinned test envelope still cannot authorize unsafe extraction."""
        for name, link, ledger in (("../escape", None, None), ("packages/control/server.jar", "packages/control/server.jar", None),
                                   ("input/extra.json", None, {})):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                archive, expected = archive_fixture(root, {name: b"data"}, ledger, link)
                with self.assertRaises(ValueError):
                    REPLAY.extract_prior(archive, root / "owned", root / "receipt.json", expected)
                self.assertFalse((root / "escape").exists())

    def test_whole_archive_hash_is_required_before_any_member_copy(self):
        """A valid ZIP with the wrong source bytes is refused before extraction creates its cache."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive, expected = archive_fixture(root, {"input/test.json": b"{}"})
            with self.assertRaises(ValueError):
                REPLAY.extract_prior(archive, root / "owned", root / "receipt.json", {**expected, "sha256": "a" * 64})
            self.assertFalse((root / "owned").exists())

    def test_required_provenance_members_are_selected_without_old_runtime_logs(self):
        """The reused input cache contains exact failure and actual-JDK receipts needed before launch."""
        for name in ("runtime/control-copy/failure.json", "runtime/control-copy/summary.json", "container.json",
                     "commands/007-java-version/command.json", "commands/007-java-version/status.json",
                     "commands/007-java-version/stderr.txt"):
            with self.subTest(name=name):
                self.assertTrue(REPLAY.selected(name))
        self.assertFalse(REPLAY.selected("runtime/control-copy/server.log"))
        self.assertFalse(REPLAY.selected("models/resolved-poms/unneeded.pom"))

    def test_shaded_classes_are_bound_and_test_only_classes_cannot_leak(self):
        """A common wrong class cannot hide behind cross-role equality or a compiled class ledger."""
        reactor = {key: {"scopes": ["compile"]} for key in (
            "pro.surpin.arrowflight:arrow-flight-spi:jar::1.0.0",
            "pro.surpin.arrowflight:arrow-flight-codec-lz4:jar::1.0.0")}
        classes = {"flight-server/target/classes/app/Server.class": "a" * 64,
                   "flight-plugin-fixture/target/classes/app/Fixture.class": "b" * 64}
        entries = {"app/Server.class": "a" * 64}
        self.assertEqual(REPLAY.compiled_binding(classes, entries, reactor), {"flight-server": 1, "flight-plugin-fixture": 1})
        for wrong in ({"app/Server.class": "b" * 64}, {**entries, "app/Fixture.class": "b" * 64}):
            with self.assertRaises(ValueError):
                REPLAY.compiled_binding(classes, wrong, reactor)
        with self.assertRaises(ValueError):
            REPLAY.compiled_binding(classes, entries, {})

    def test_prior_xml_requires_all_sixteen_exact_unskipped_methods(self):
        """Previous focused tests remain explicit verified upstream evidence, never assumed reruns."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            for name, count in REPLAY.SERVER.SUITES.items():
                suite = ET.Element("testsuite", name=REPLAY.SERVER.SUITE_PACKAGES[name], tests=str(count), errors="0", failures="0", skipped="0")
                for method in sorted(REPLAY.SERVER.SUITE_METHODS[name]):
                    ET.SubElement(suite, "testcase", classname=REPLAY.SERVER.SUITE_PACKAGES[name], name=method)
                (root / ("TEST-" + REPLAY.SERVER.SUITE_PACKAGES[name] + ".xml")).write_bytes(ET.tostring(suite))
            self.assertEqual(sum(row["tests"] for row in REPLAY.SERVER.verify_test_reports(root).values()), 16)
            next(root.glob("*PreparedStatementSchemaTest.xml")).unlink()
            with self.assertRaises(ValueError):
                REPLAY.SERVER.verify_test_reports(root)

    def test_replay_guest_only_mounts_the_exact_prior_inputs_read_only(self):
        """The inherited owned guest can neither write prior bytes nor mount an unrelated directory."""
        proof = object.__new__(REPLAY.ReplayProof)
        proof.prior = Path("/task/prefix-network-prior-owned")
        command = ["docker", "create", "-v", str(proof.prior) + ":/server:ro", "pinned-image", "sh"]
        with patch.object(REPLAY.CONSUMER.ConsumerProof, "run", return_value=(0, "")) as parent:
            proof.run("create", command)
            self.assertIn(str(proof.prior) + ":/prior:ro", parent.call_args.args[1])
            self.assertNotIn(str(proof.prior) + ":/prior", parent.call_args.args[1])
        with self.assertRaises(ValueError):
            proof.run("create", ["docker", "create", "-v", "/unrelated:/server:ro"])

    def test_failed_runtime_integrity_check_records_changed_inputs(self):
        """Failed launches still compare every consumed byte rather than silently losing post-run evidence."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            proof = object.__new__(REPLAY.ReplayProof)
            proof.output, proof.prior = root / "raw", root / "prior"
            (proof.output / "input").mkdir(parents=True)
            proof.prior.mkdir()
            (proof.prior / "file").write_bytes(b"old")
            before = {"prior": REPLAY.SERVER.file_inventory(proof.prior), "input": {}}
            REPLAY.BASE.save(proof.output / "input-integrity-before.json", before)
            self.assertTrue(proof.integrity_after()["ok"])
            (proof.prior / "file").write_bytes(b"changed")
            after = proof.integrity_after()
            self.assertFalse(after["ok"])
            self.assertEqual(after["differences"]["prior"], ["file"])

    def test_interrupted_integrity_recovery_preserves_original_seal_and_is_idempotent(self):
        """Finalizer appends only an independently sealed sidecar after proved owned cleanup."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw, nonce = root / "raw", "a" * 32
            (raw / "input").mkdir(parents=True)
            prior = root / ("prefix-network-prior-" + nonce)
            prior.mkdir()
            (prior / "file").write_bytes(b"retained")
            pins = json.loads((REPLAY.INPUTS / "pins.json").read_text())
            REPLAY.BASE.save(raw / "owner.json", {"nonce": nonce, "image": pins["image"], "intended_container_name": "arrow-prefix-" + nonce})
            REPLAY.BASE.save(raw / "cleanup.json", {"removed": True, "stopped": True})
            REPLAY.BASE.save(raw / "input-integrity-before.json", {"prior": REPLAY.SERVER.file_inventory(prior), "input": {}})
            REPLAY.BASE.seal(raw)
            before = REPLAY.SERVER.file_inventory(raw)
            REPLAY.recover_replay(raw)
            sidecar = root / "raw-integrity-recovery"
            first = REPLAY.SERVER.file_inventory(sidecar)
            REPLAY.recover_replay(raw)
            self.assertEqual(before, REPLAY.SERVER.file_inventory(raw))
            self.assertEqual(first, REPLAY.SERVER.file_inventory(sidecar))
            self.assertTrue(json.loads((sidecar / "input-integrity-after.json").read_text())["ok"])

    def test_existing_unowned_integrity_sidecar_is_not_adopted(self):
        """An existing unrelated recovery directory cannot be claimed by writing a new owner file."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            raw, nonce = root / "raw", "a" * 32
            raw.mkdir()
            pins = json.loads((REPLAY.INPUTS / "pins.json").read_text())
            REPLAY.BASE.save(raw / "owner.json", {"nonce": nonce, "image": pins["image"], "intended_container_name": "arrow-prefix-" + nonce})
            REPLAY.BASE.save(raw / "cleanup.json", {"removed": True, "stopped": True})
            REPLAY.BASE.seal(raw)
            sidecar = root / "raw-integrity-recovery"
            sidecar.mkdir()
            (sidecar / "keep.txt").write_text("unrelated")
            before = REPLAY.SERVER.file_inventory(raw)
            with self.assertRaises(ValueError):
                REPLAY.recover_replay(raw)
            self.assertEqual(before, REPLAY.SERVER.file_inventory(raw))
            self.assertEqual({name.name: name.read_text() for name in sidecar.iterdir()}, {"keep.txt": "unrelated"})

    def test_local_runtime_is_refused_before_any_output_creation(self):
        """Python regression checks cannot authorize laptop runtime execution."""
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}), patch("sys.argv", ["replay", "--output", "/unused"]):
            with self.assertRaises(SystemExit):
                REPLAY.main()


if __name__ == "__main__":
    unittest.main()
