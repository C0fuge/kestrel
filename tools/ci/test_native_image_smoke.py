"""Exercise exact-image smoke boundaries using synthetic evidence and mocked Docker only."""

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("image_smoke", Path(__file__).with_name("native-image-smoke.py"))
IMAGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(IMAGE)


def sha(value):
    """Hash deterministic fixture bytes."""
    return hashlib.sha256(value).hexdigest()


class ImageSmokeTest(unittest.TestCase):
    """Never infer correctness from successful downloads, image loading or a stopped client."""

    def test_jfr_json_stdout_stays_strict_while_diagnostic_stderr_is_retained(self):
        """Exercise the actual shell guard with a fake JFR, including malformed/private/nonzero refusals."""
        recipe = (IMAGE.HERE / "native-compiler/smoke.sh").read_text()
        start = recipe.index("jfr print --json --events")
        guard = recipe[start:recipe.index("# Select cheap upstream JDBC checks;", start)]
        diagnostic = "Picked up JAVA_TOOL_OPTIONS: -Duser.home=/tmp/native-home"
        fake = ('smoke=$1; task_payload=$2; task_jfr_status=$3; rc=0\n'
                'jfr() { printf "%s\\n" "' + diagnostic + '" >&2; '
                'printf "%s\\n" "$task_payload"; return "$task_jfr_status"; }\n')
        for label, payload, status, accepted in (
                ("valid", '{"recording":{"events":[]}}', 0, True),
                ("private-event", '{"recording":{"events":[{"type":"jdk.InitialEnvironmentVariable"}]}}', 0, False),
                ("malformed", '{"recording":', 0, False),
                ("jfr-failure", '{"recording":{"events":[]}}', 7, False)):
            with self.subTest(case=label), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                result = subprocess.run(["bash", "-euo", "pipefail", "-c", fake + guard + '\nexit "$rc"\n',
                                         "fake-jfr-test", str(root), payload, str(status)], capture_output=True, text=True)
                self.assertEqual(accepted, result.returncode == 0)
                self.assertEqual(payload + "\n", (root / "jfr-private-events.json").read_text())
                self.assertEqual(diagnostic + "\n", (root / "jfr-private-events.stderr").read_text())
                if accepted:
                    self.assertEqual([], json.loads((root / "jfr-private-events.json").read_text())["recording"]["events"])

    def owned(self):
        return {"name": "native-image-smoke-" + "a" * 32, "nonce": "a" * 32, "id": "b" * 64}

    def state(self, binds=(), running=False, variant="gcc"):
        owned = self.owned()
        return {"Id": owned["id"], "Name": "/" + owned["name"], "Image": IMAGE.IMAGE_ID,
                "Config": {"Labels": {"research.native-image-smoke": owned["nonce"]},
                           "User": f"{os.getuid()}:{os.getgid()}", "Entrypoint": ["/bin/bash"],
                           "Cmd": ["/control/guest-smoke.sh", variant]},
                "State": {"Running": running, "ExitCode": 0, "OOMKilled": False},
                "HostConfig": {"Memory": 10 * 1024**3, "MemorySwap": 10 * 1024**3,
                               "NanoCpus": 2_000_000_000, "PidsLimit": 1024,
                               "Binds": list(binds), "ReadonlyRootfs": True, "CapDrop": ["ALL"],
                               "Tmpfs": {"/tmp": "rw,exec,nosuid,nodev,size=2g,mode=1777"}}}

    def test_preparation_metadata_cannot_adopt_other_attempt_or_artifact(self):
        run = {"id": IMAGE.PREP_RUN, "head_sha": IMAGE.PREP_SOURCE, "run_attempt": 1,
               "event": "workflow_dispatch", "status": "completed", "conclusion": "success"}
        artifact = {"id": IMAGE.PREP_ARTIFACT, "workflow_run": {"id": IMAGE.PREP_RUN, "head_sha": IMAGE.PREP_SOURCE},
                    "expired": False, "digest": "sha256:" + IMAGE.PREP_ZIP_SHA,
                    "size_in_bytes": IMAGE.PREP_ZIP_BYTES, "name": "native-tooling-image-46782179713-1"}
        IMAGE.verify_preparation_metadata(run, artifact)
        for field, value in (("head_sha", "other"), ("run_attempt", 2), ("conclusion", "failure")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                IMAGE.verify_preparation_metadata({**run, field: value}, artifact)
        for field, value in (("digest", "sha256:" + "c" * 64), ("size_in_bytes", 1), ("expired", True), ("id", 1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                IMAGE.verify_preparation_metadata(run, {**artifact, field: value})

    def test_preparation_final_manifest_rejects_missing_extra_or_changed_files(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "proof").write_bytes(b"complete")
            (root / "SHA256SUMS").write_text(sha(b"complete") + "  proof\n")
            IMAGE.verify_final_manifest(root)
            (root / "proof").write_bytes(b"changed")
            with self.assertRaises(ValueError):
                IMAGE.verify_final_manifest(root)
            (root / "proof").write_bytes(b"complete")
            (root / "extra").write_text("unsealed")
            with self.assertRaises(ValueError):
                IMAGE.verify_final_manifest(root)

    def test_loaded_image_requires_classic_before_load_and_exact_runtime_identity(self):
        expected = {"Id": IMAGE.IMAGE_ID, "Os": "linux", "Architecture": "amd64",
                    "RootFS": {"Layers": ["a", "b"]},
                    "Config": {"Env": ["A=1", "B=2"], "Entrypoint": ["mvn-entrypoint"], "Cmd": ["mvn"]}}
        for mutation in (None, "Id", "Architecture", "RootFS", "Config"):
            actual = copy.deepcopy(expected)
            if mutation == "Config":
                actual["Config"]["Env"].reverse()
            elif mutation:
                actual[mutation] = "other"
            events = []
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory, \
                    mock.patch.object(IMAGE, "classic_backend", side_effect=lambda *a: events.append("classic")), \
                    mock.patch.object(IMAGE, "command", side_effect=lambda argv, *a, **k: events.append(argv)), \
                    mock.patch.object(IMAGE, "inspect", return_value=actual):
                args = (Path(directory), expected, Path(directory), mock.Mock())
                if mutation:
                    with self.assertRaises(ValueError):
                        IMAGE.load_image(*args)
                else:
                    IMAGE.load_image(*args)
                self.assertEqual("classic", events[0])
                self.assertEqual(["docker", "image", "load"], events[1][:3])

    def test_exact_guest_command_and_actual_resource_mount_contract(self):
        paths = [Path("/task") / name for name in ("control", "preparation", "original", "gcc", "common")]
        for variant in IMAGE.VARIANTS:
            argv, binds = IMAGE.container_command(variant, self.owned(), *paths)
            self.assertIn("--pull=never", argv)
            self.assertEqual([IMAGE.IMAGE_ID, "/control/guest-smoke.sh", variant], argv[-3:])
            self.assertFalse(any("docker.sock" in value or "GH_TOKEN" in value or ":/root" in value for value in argv))
            self.assertIn("/task/common:/common:" + ("rw" if variant == "gcc" else "ro"), binds)
            self.assertTrue(all(value.endswith(":ro") for value in binds if "/common/extensions:" in value
                                or "/duckdb_jdbc.jar:" in value or "/libduckdb_java.so_linux_amd64:" in value))
            value = self.state(binds, variant=variant)
            IMAGE.check_container(value, binds, variant)
            IMAGE.check_owned(value, self.owned())
            for field, changed in (("MemorySwap", -1), ("NanoCpus", 1), ("Privileged", True),
                                   ("Binds", binds + ["/outside:/host:rw"]), ("ReadonlyRootfs", False),
                                   ("Tmpfs", {"/tmp": "rw,noexec,size=2g,mode=1777"})):
                mutated = copy.deepcopy(value)
                mutated["HostConfig"][field] = changed
                with self.subTest(variant=variant, field=field), self.assertRaises(ValueError):
                    IMAGE.check_container(mutated, binds, variant)
            for field, changed in (("Image", IMAGE.TOOLS["BASE_ID"]), ("Id", "c" * 64), ("Name", "/unrelated")):
                with self.subTest(field=field), self.assertRaises(ValueError):
                    IMAGE.check_owned({**value, field: changed}, self.owned())
        subprocess.run(["bash", "-n"], input=IMAGE.GUEST, text=True, check=True)
        self.assertIn("m['inspect_elf']", IMAGE.GUEST)
        self.assertIn("/control/tools/ci/native-image-runtime.py", IMAGE.GUEST)

    def test_cleanup_escalates_only_owned_id_then_retains_logs_before_removal(self):
        running = self.state(running=True)
        stopped = self.state()
        calls = []
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(IMAGE, "inspect", side_effect=[running, running, stopped]), \
                mock.patch.object(IMAGE, "command", side_effect=lambda argv, *a, **k: calls.append(argv)):
            IMAGE.cleanup_container(Path(directory), self.owned())
            self.assertTrue((Path(directory) / "cleanup-complete.json").is_file())
        self.assertEqual(["stop", "kill", "logs", "rm"], [argv[1] for argv in calls])
        self.assertTrue(all(argv[-1] == self.owned()["id"] for argv in calls))

    def test_timeout_of_attached_client_still_stops_actual_owned_guest(self):
        state = self.state()
        calls = []

        def fake(argv, output, label, *args, **kwargs):
            calls.append(argv)
            if argv[1] == "create":
                state["Name"] = "/" + argv[argv.index("--name") + 1]
                state["Config"]["Labels"]["research.native-image-smoke"] = argv[argv.index("--label") + 1].split("=", 1)[1]
                state["HostConfig"]["Binds"] = [argv[i + 1] for i, value in enumerate(argv) if value == "--volume"]
            elif argv[1:3] == ["container", "inspect"]:
                return json.dumps(state)
            elif argv[1] == "start":
                state["State"]["Running"] = True
                raise TimeoutError("synthetic attached Docker client timeout")
            elif argv[1] == "stop":
                state["State"]["Running"] = False
            return ""

        with tempfile.TemporaryDirectory() as directory, mock.patch.object(IMAGE, "command", side_effect=fake):
            root = Path(directory)
            with self.assertRaisesRegex(TimeoutError, "attached Docker client"):
                IMAGE.run_variant("gcc", root, root, root, root, root, mock.Mock())
            self.assertFalse(state["State"]["Running"])
            self.assertTrue((root / "cleanup-complete.json").is_file())
            self.assertIn("rm", [argv[1] for argv in calls])

    def test_finalizer_uses_new_prefix_after_partial_cleanup_and_preserves_old_log(self):
        calls = []
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            folder = output / "gcc"
            folder.mkdir()
            IMAGE.BUILD["save"](folder / "owned-container.json", self.owned())
            (folder / "cleanup-inspect.log").write_text("immutable partial original")

            def fake(argv, target, label, *args, **kwargs):
                calls.append(label)
                value = json.dumps(self.state()) if argv[1:3] == ["container", "inspect"] else ""
                with (target / (label + ".log")).open("x") as stream:
                    stream.write(value)
                return value

            with mock.patch.object(IMAGE, "command", side_effect=fake):
                IMAGE.finalize(output, "cancelled")
            self.assertTrue(all(name.startswith("workflow-cleanup-") for name in calls))
            self.assertEqual("immutable partial original", (folder / "cleanup-inspect.log").read_text())
            self.assertTrue((folder / "cleanup-complete.json").is_file())
            self.assertTrue((output / "SHA256SUMS").is_file())
            self.assertFalse((output / "result.json").exists())

    def test_zero_oom_is_required_even_when_legacy_cgroup_validator_passes(self):
        for events, valid in (("oom 0\noom_kill 0\noom_group_kill 0", True),
                              ("oom 1\noom_kill 0\noom_group_kill 0", False),
                              ("oom 0\noom_kill 1\noom_group_kill 0", False),
                              ("oom 0\noom_kill 0", False)):
            with self.subTest(events=events), tempfile.TemporaryDirectory() as directory, \
                    mock.patch.dict(IMAGE.BUILD["RESOURCES"], {"verify": mock.Mock()}):
                folder = Path(directory)
                for edge in ("before", "exit"):
                    IMAGE.BUILD["save"](folder / ("smoke-cgroup-" + edge + ".json"),
                                        {"files": {"memory.events": {"text": events}}})
                if valid:
                    IMAGE.verify_container_resources(folder)
                else:
                    with self.assertRaises(ValueError):
                        IMAGE.verify_container_resources(folder)

    def test_every_variant_must_pass_and_shared_corpus_cannot_change(self):
        for failure in (None, "stock-gate", "stock-corpus", "gcc-cleanup"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                original, output = root / "original", root / "output"
                (output / "common/extensions").mkdir(parents=True)
                data = {}
                for variant in IMAGE.VARIANTS:
                    folder = original / variant
                    folder.mkdir(parents=True)
                    data[variant] = {}
                    for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
                        payload = (variant + name).encode()
                        (folder / name).write_bytes(payload)
                        data[variant][name] = sha(payload)
                (output / "common/extensions/avro.duckdb_extension").write_bytes(b"avro")
                (output / "common/upstream-tests.jar").write_bytes(b"upstream")
                data["gcc"]["duckdb_jdbc_tests.jar"] = sha(b"upstream")
                events = []

                def variant_run(variant, control, preparation, source, folder, common, budget):
                    events.append(variant)
                    (folder / "smoke").mkdir()
                    IMAGE.BUILD["save"](folder / "smoke/avro-loaded.json", {"sha256": sha(b"avro")})
                    if variant == "gcc":
                        (common / "fixture.parquet").write_bytes(b"common corpus")
                    if failure == "stock-corpus" and variant == "stock":
                        (common / "fixture.parquet").chmod(0o644)
                        (common / "fixture.parquet").write_bytes(b"changed corpus")
                    if failure == "gcc-cleanup" and variant == "gcc":
                        IMAGE.BUILD["save"](folder / "cleanup-failure.json", {"error": "synthetic daemon failure"})
                        raise RuntimeError("synthetic unverified running task")

                def verify(folder):
                    if failure == "stock-gate" and folder.name == "stock":
                        raise ValueError("synthetic mandatory gate failure")

                with mock.patch.dict(IMAGE.SMOKE, {"BINARIES": data, "EXTENSION_PAYLOADS": {"avro": {"sha256": sha(b"avro")}},
                                                  "jar_inventory": mock.Mock()}), \
                        mock.patch.dict(IMAGE.BUILD, {"verify_smoke": verify}), \
                        mock.patch.object(IMAGE, "run_variant", side_effect=variant_run), \
                        mock.patch.object(IMAGE, "verify_runtime", return_value={"runtime_roles": {"libstdcxx": {"sha256": "a" * 64}}}):
                    args = (original, root, root, output, {"avro": {"sha256": sha(b"avro")}}, mock.Mock())
                    if failure:
                        with self.assertRaises((ValueError, RuntimeError)):
                            IMAGE.run_smokes(*args)
                    else:
                        self.assertEqual(sha(b"common corpus"), IMAGE.run_smokes(*args)["corpus_sha256"])
                    self.assertEqual(["gcc"] if failure == "gcc-cleanup" else list(IMAGE.VARIANTS), events)


if __name__ == "__main__":
    unittest.main()
