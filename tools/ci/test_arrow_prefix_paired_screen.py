"""Exercise fixed packaged-screen inputs, resources, ownership and raw retention without runtime tools."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import stat
import tempfile
import time
import unittest
from unittest.mock import patch
import zipfile

SPEC = importlib.util.spec_from_file_location("prefix_paired_screen", Path(__file__).with_name("arrow-prefix-paired-screen.py"))
SCREEN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SCREEN)


def profile_fixture():
    """Return the finite profile with explicit synthetic source hashes."""
    return {**copy.deepcopy(SCREEN.FIXED), "approved_for_one_fixed_screen": True,
            "network_proof": SCREEN.NETWORK, "independent_network_audit_sha256": SCREEN.AUDIT,
            "adoption_allowed": False, "distribution_ready": False,
            "client_sources": {name: "a" * 64 for name in SCREEN.CLIENT_FILES}}


def metadata_fixture():
    """Construct the exact completed successful prerequisite metadata."""
    source = SCREEN.NETWORK
    run = {"id": source["run"], "head_sha": source["sha"], "run_attempt": 1,
           "status": "completed", "conclusion": "success", "event": "workflow_dispatch",
           "head_branch": "ci/arrow-prefix-proof-20261202", "path": ".github/workflows/arrow-prefix-network-replay.yml"}
    artifact = {"id": source["artifact"], "expired": False, "size_in_bytes": source["bytes"],
                "digest": "sha256:" + source["sha256"], "workflow_run": {"id": source["run"], "head_sha": source["sha"]}}
    return run, artifact


def archive_fixture(root, members, ledger=None, symlink=None):
    """Create a tiny independently checkable network archive rather than extracting runtime dependencies."""
    path = root / "proof.zip"
    hashes = ledger if ledger is not None else {name: hashlib.sha256(data).hexdigest() for name, data in members.items()}
    seal = "".join(digest + "  " + name + "\n" for name, digest in sorted(hashes.items())).encode()
    with zipfile.ZipFile(path, "w") as archive:
        for name, data in members.items():
            info = zipfile.ZipInfo(SCREEN.NETWORK_PREFIX + name)
            if name == symlink:
                info.external_attr = (stat.S_IFLNK | 0o777) << 16
            archive.writestr(info, data)
        archive.writestr(SCREEN.NETWORK_PREFIX + "SHA256SUMS", seal)
    return path, {"bytes": path.stat().st_size, "sha256": hashlib.sha256(path.read_bytes()).hexdigest()}


def owner_fixture(root, nonce):
    """Create an ordinary task owner without creating any container or subprocess."""
    root.mkdir()
    pins = SCREEN.REPLAY.read_json(SCREEN.INPUTS, "pins.json")
    SCREEN.BASE.save(root / "owner.json", {"nonce": nonce, "image": pins["image"],
                     "intended_container_name": "arrow-prefix-" + nonce})
    return pins


class FixedScreenGuards(unittest.TestCase):
    """Require the reviewed finite profile and immutable prerequisite identities."""

    def test_fixed_profile_cannot_expand_or_silently_change_workload(self):
        """Rounds, duration, mix, transport and source pins cannot be arbitrary workflow inputs."""
        profile = profile_fixture()
        self.assertEqual(SCREEN.profile_checked(profile)["clients"], [1, 8, 32])
        for key, value in (("rounds", [["A", "B"]]), ("clients", [True, 8, 32]), ("seconds", 30),
                           ("warmup_seconds", 3), ("heavy_every", 0), ("zero_copy", False),
                           ("memory_bytes", 6 * 1024**3), ("adoption_allowed", True),
                           ("independent_network_audit_sha256", "b" * 64), ("client_sources", {})):
            with self.subTest(field=key), self.assertRaises(ValueError):
                SCREEN.profile_checked({**profile, key: value})

    def test_only_exact_successful_network_attempt_can_supply_readiness(self):
        """A failure, push, retry, expired artifact or unrelated workflow is refused."""
        run, artifact = metadata_fixture()
        SCREEN.network_metadata(run, artifact)
        for key, value in (("conclusion", "failure"), ("run_attempt", True), ("run_attempt", 2),
                           ("head_sha", "b" * 40), ("event", "push"), ("path", ".github/workflows/other.yml")):
            with self.subTest(field=key), self.assertRaises(ValueError):
                SCREEN.network_metadata({**run, key: value}, artifact)
        for key, value in (("expired", True), ("size_in_bytes", 1), ("digest", "sha256:" + "b" * 64)):
            with self.subTest(field=key), self.assertRaises(ValueError):
                SCREEN.network_metadata(run, {**artifact, key: value})

    def test_old_default_resources_and_fixed_screening_affinity_are_distinct(self):
        """Existing correctness argv remains unchanged while all measured actors need the same allowed four CPUs."""
        limits, arguments = SCREEN.CONSUMER.guest_resources()
        self.assertEqual(limits, {"memory": 6 * 1024**3, "swap": 6 * 1024**3, "nano_cpus": 2000000000, "pids": 256})
        self.assertEqual(arguments, ["--memory=6g", "--memory-swap=6g", "--cpus=2", "--pids-limit=256"])
        resources = SCREEN.fixed_resources([3, 5, 7, 9, 11])
        self.assertEqual(resources["cpu_set"], "3,5,7,9")
        limits, arguments = SCREEN.CONSUMER.guest_resources(resources, [3, 5, 7, 9, 11])
        self.assertEqual(limits["memory"], 8 * 1024**3)
        self.assertIn("--cpuset-cpus=3,5,7,9", arguments)
        for change in ({"cpu_set": "3,5,7,7"}, {"cpu_set": "9,7,5,3"}, {"cpu_set": "03,5,7,9"},
                       {"cpu_set": "3,5,7,13"}, {"memory": 16 * 1024**3}, {"pids": 1024}):
            with self.subTest(change=change), self.assertRaises(ValueError):
                SCREEN.CONSUMER.guest_resources({**resources, **change}, [3, 5, 7, 9, 11])
        with self.assertRaises(ValueError):
            SCREEN.fixed_resources([1, 2, 3])

    def test_network_seal_and_crc_are_checked_before_reused_bytes_are_accepted(self):
        """All small proof members remain covered, including observations not used by timing code."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            members = {"result.json": b'{"ok":true}', "runtime/control-copy/raw.txt": b"actual-observed"}
            archive, expected = archive_fixture(root, members)
            copied = SCREEN.extract_network(archive, root / "owned", root / "receipt.json", expected)
            self.assertEqual(set(copied), set(members))
            receipt = json.loads((root / "receipt.json").read_text())
            self.assertEqual(receipt["sealed_files_verified"], 2)
            self.assertFalse(receipt["archive_reuploaded"])
            with self.assertRaises(ValueError):
                SCREEN.extract_network(archive, root / "owned", root / "second.json", expected)
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive, expected = archive_fixture(root, members, {name: "a" * 64 for name in members})
            with self.assertRaises(ValueError):
                SCREEN.extract_network(archive, root / "owned", root / "receipt.json", expected)

    def test_bad_archive_paths_links_or_digest_cannot_write_outside_owned_cache(self):
        """Pinned test envelopes still cannot authorize traversal, links or unsealed extra files."""
        for name, link, ledger in (("../escape", None, None), ("input/link", "input/link", None), ("input/extra", None, {})):
            with self.subTest(name=name), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                archive, expected = archive_fixture(root, {name: b"data"}, ledger, link)
                with self.assertRaises(ValueError):
                    SCREEN.extract_network(archive, root / "owned", root / "receipt.json", expected)
                self.assertFalse((root / "escape").exists())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive, expected = archive_fixture(root, {"result.json": b"{}"})
            with self.assertRaises(ValueError):
                SCREEN.extract_network(archive, root / "owned", root / "receipt.json", {**expected, "sha256": "a" * 64})
            self.assertFalse((root / "owned").exists())

    def test_generated_inputs_are_distinct_bytes_copies_without_writable_inode_aliases(self):
        """Frozen ranked data can outlive setup cleanup without exposing setup output as a writable alias."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "setup-raw"
            source.mkdir()
            (source / "part.parquet").write_bytes(b"generated-once")
            copied = SCREEN.copy_frozen(source, root / "frozen")
            self.assertIn("part.parquet", copied)
            self.assertNotEqual((source / "part.parquet").stat().st_ino, (root / "frozen/part.parquet").stat().st_ino)
            (source / "part.parquet").write_bytes(b"changed-source-after-copy")
            self.assertEqual((root / "frozen/part.parquet").read_bytes(), b"generated-once")
            with self.assertRaises(ValueError):
                SCREEN.copy_frozen(source, root / "frozen")
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            source = root / "setup-raw"
            source.mkdir()
            (root / "outside").write_text("preserve")
            (source / "linked").symlink_to(root / "outside")
            with self.assertRaises(ValueError):
                SCREEN.copy_frozen(source, root / "frozen")
            self.assertEqual((root / "outside").read_text(), "preserve")

    def test_ranked_mounts_never_include_writable_dataset_or_client_alias(self):
        """Only setup can write its generated data and classes; ranked actors use explicit read-only mounts."""
        actor = object.__new__(SCREEN.Actor)
        actor.prior, actor.data, actor.compiled = Path("/task/prior"), Path("/task/data"), Path("/task/classes")
        actor.pins, actor.setup = {"image": "pinned-image"}, False
        command = ["docker", "create", "-v", "/task/prior:/server:ro", "pinned-image", "sh"]
        with patch.object(SCREEN.CONSUMER.ConsumerProof, "run", return_value=(0, "")) as parent:
            actor.run("create", command)
            argv = parent.call_args.args[1]
            self.assertIn("/task/prior:/prior:ro", argv)
            self.assertIn("/task/data:/screen-data:ro", argv)
            self.assertIn("/task/classes:/classes:ro", argv)
            self.assertNotIn("/task/data:/screen-data", argv)
            actor.setup = True
            actor.run("create", command)
            self.assertIn("/task/data:/screen-data", parent.call_args.args[1])
        with self.assertRaises(ValueError):
            actor.run("create", ["docker", "create", "pinned-image"])

    def test_native_paths_are_retained_raw_but_only_explicit_role_bytes_are_compared(self):
        """Temporary JNI paths cannot cause false mismatches or widen the claimed native-library coverage."""
        roles = {name: {"status": "mapped", "path": "/tmp/owned-" + name, "bytes": 1, "sha256": "a" * 64}
                 for name in ("duckdb", "libstdcxx", "libc", "libm", "libgcc", "libpthread", "libdl", "loader")}
        normalized = SCREEN.normalized_native(roles)
        self.assertTrue(all("path" not in value for value in normalized.values()))
        for bad in ({**roles, "unexpected-extra-library": roles["duckdb"]}, {**roles, "duckdb": {"status": "mapped", "bytes": 0, "sha256": "a" * 64}}):
            with self.assertRaises(ValueError):
                SCREEN.normalized_native(bad)

    def test_before_warmup_identity_must_precede_admission_and_bind_actual_pid(self):
        """An after-the-fact identity marker cannot qualify already measured samples."""
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            raw_map = b"actual-native-map\n"
            (folder / "server-maps-before-warmup.log").write_bytes(raw_map)
            roles = {name: {"status": "mapped", "bytes": 1, "sha256": "a" * 64} for name in
                     ("duckdb", "libstdcxx", "libc", "libm", "libgcc", "libpthread", "libdl", "loader")}
            server = {name: {"jar_sha256": "b" * 64, "class_sha256": "c" * 64, "provider": "file:/prior/server.jar"}
                      for name in SCREEN.SERVER.SERVER_CLASSES}
            providers = {name: {"jar_sha256": "b" * 64, "class_sha256": "c" * 64, "source_jar": "/prior/server.jar"}
                         for name in server}
            summary = {"server_process": {"pid": 11, "start_instant": "fixed", "server_jar_sha256": "d" * 64}}
            before = {"ok": True, "verified_before_warmup": True, "nano_time": 5, "pid": 11,
                      "server_start": "fixed", "server_jar_sha256": "d" * 64, "server_providers": providers,
                      "native": {"pid": 11, "roles": roles, "maps_sha256": hashlib.sha256(raw_map).hexdigest()}}
            (folder / "phases.json").write_text(json.dumps([{"measured": False, "admission_start_ns": 10}]))
            (folder / "resource-summary.json").write_text(json.dumps({"samples": 1, "interval_seconds": 1,
                "server_arrow_allocator_instrumented": False, "server_jmx": {"status": "available"}}))
            (folder / "resources.jsonl").write_text("{}\n")
            (folder / "before-warmup-identity.json").write_text(json.dumps(before))
            identity = {"server": server, "native": roles}
            self.assertTrue(SCREEN.before_warmup_checked(folder, summary, identity)["ok"])
            for field, value in (("nano_time", 11), ("pid", 12), ("server_jar_sha256", "e" * 64), ("verified_before_warmup", False)):
                (folder / "before-warmup-identity.json").write_text(json.dumps({**before, field: value}))
                with self.subTest(field=field), self.assertRaises(ValueError):
                    SCREEN.before_warmup_checked(folder, summary, identity)

    def test_unowned_or_overlapping_actor_receipts_are_refused_before_recovery(self):
        """Saved paths cannot adopt foreign leaves or two simultaneous runtimes."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "raw"
            owner_fixture(root, "a" * 32)
            for name in ("actor-starts", "actor-completions", "trials"):
                (root / name).mkdir()
            leaf = root / "trials/r1-A"
            leaf_pins = owner_fixture(leaf, "b" * 32)
            SCREEN.BASE.save(root / "actor-starts/r1-A.json", {"label": "r1-A", "relative_output": "trials/r1-A",
                "nonce": "c" * 32, "intended_container_name": "arrow-prefix-" + "b" * 32, "image": leaf_pins["image"]})
            with patch.object(SCREEN.BASE, "recover") as recover, self.assertRaises(ValueError):
                SCREEN.finalize_parent(root, recovered=True)
            recover.assert_not_called()
            self.assertFalse((root / "SHA256SUMS").exists())

    def test_interruption_finalizer_preserves_setup_bytes_and_seals_without_rerunning(self):
        """Interrupted generation is retained directly in owned raw before any frozen-cache copy."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary) / "raw"
            owner_fixture(root, "a" * 32)
            for name in ("actor-starts", "actor-completions", "trials", "input"):
                (root / name).mkdir()
            SCREEN.BASE.save(root / "workspace.json", {"nonce": "a" * 32, **{key: prefix + "a" * 32 for key, prefix in
                (("prior", "prefix-screen-prior-"), ("network", "prefix-screen-network-"),
                 ("data", "prefix-screen-data-"), ("compiled", "prefix-screen-classes-"))}})
            leaf = root / "setup"
            pins = owner_fixture(leaf, "b" * 32)
            (leaf / "screen-data").mkdir()
            (leaf / "screen-data/partial.parquet").write_bytes(b"partial-generated-bytes")
            SCREEN.BASE.save(root / "actor-starts/setup.json", {"label": "setup", "relative_output": "setup",
                "nonce": "b" * 32, "intended_container_name": "arrow-prefix-" + "b" * 32, "image": pins["image"]})
            original_recover = SCREEN.BASE.recover
            calls = []
            def recover_owned(path):
                calls.append(path)
                if path == leaf and not (leaf / "SHA256SUMS").exists():
                    SCREEN.BASE.save(leaf / "cleanup.json", {"stopped": True, "removed": True, "oom_killed": False,
                        "exit_code": 0, "stop_status": 0, "remove_status": 0})
                    SCREEN.BASE.seal(leaf)
                else:
                    original_recover(path)
            with patch.object(SCREEN.BASE, "recover", side_effect=recover_owned):
                SCREEN.finalize_parent(root, recovered=True)
                before = SCREEN.SERVER.file_inventory(root)
                SCREEN.finalize_parent(root, recovered=True)
            self.assertEqual((leaf / "screen-data/partial.parquet").read_bytes(), b"partial-generated-bytes")
            self.assertEqual(SCREEN.SERVER.file_inventory(root), before)
            self.assertFalse(json.loads((root / "finalization.json").read_text())["ok"])
            self.assertTrue(json.loads((root / "finalization.json").read_text())["recovered_without_restart"])
            self.assertEqual(calls[0], leaf)
            original_parent_seal = (root / "SHA256SUMS").read_bytes()
            leaf_seal = leaf / "SHA256SUMS"
            reordered = b"\n".join(reversed(leaf_seal.read_bytes().splitlines())) + b"\n"
            leaf_seal.write_bytes(reordered)
            with self.assertRaisesRegex(ValueError, "completion"):
                SCREEN.finalize_parent(root, recovered=True)
            self.assertEqual((root / "SHA256SUMS").read_bytes(), original_parent_seal)
            self.assertEqual(leaf_seal.read_bytes(), reordered)

    def test_local_runtime_entrypoint_refuses_before_creating_output(self):
        """Python source tests never authorize Java, Maven or Docker on the laptop."""
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}), patch("sys.argv", ["screen", "--output", "/unused"]):
            with self.assertRaises(SystemExit):
                SCREEN.main()


if __name__ == "__main__":
    unittest.main()
