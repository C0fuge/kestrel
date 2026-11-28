"""Check retained-input failures without downloads, engine builds or JNI execution."""

import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest import mock
import zipfile

import test_native_compiler_build as compiler_fixtures


SPEC = importlib.util.spec_from_file_location("native_resume", Path(__file__).with_name("native-smoke-resume.py"))
RESUME = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RESUME)


class NativeSmokeResumeTest(unittest.TestCase):
    """Require original identity and all retained contracts before a smoke can execute."""

    def manifests(self, root):
        """Seal a synthetic immutable tree in the original two manifest scopes."""
        for name in ("SHA256SUMS", "RAW-SHA256SUMS"):
            (root / name).unlink(missing_ok=True)
        for name, excluded in (("RAW-SHA256SUMS", {"workflow-cleanup.json"}), ("SHA256SUMS", set())):
            rows = [path for path in root.rglob("*") if path.is_file() and path.name not in excluded]
            (root / name).write_text("".join(RESUME.BUILD["digest"](path) + "  " + str(path.relative_to(root)) + "\n"
                                           for path in sorted(rows)))

    def fixture(self, root):
        """Produce tiny successful compiler metadata while leaving native payloads unexecuted."""
        helper = compiler_fixtures.NativeCompilerBuildTest()
        helper.probes(root)
        source = root / "jdbc-source.tar.gz"
        source.write_bytes(b"synthetic source archive")
        RESUME.BUILD["save"](root / "plan.json", {"mode": "build-smoke", "jdbc_commit": RESUME.BUILD["JDBC"],
            "core_commit": RESUME.BUILD["CORE"], "base_image": RESUME.BUILD["BASE"]})
        RESUME.BUILD["save"](root / "source-version-manifest.json", {"jdbc_commit": RESUME.BUILD["JDBC"],
            "duckdb_commit": RESUME.BUILD["CORE"], "duckdb_version": "v1.5.6", "snappy_sha256": RESUME.BUILD["SNAPPY"]})
        RESUME.BUILD["save"](root / "preflight-result.json", {"ok": True})
        RESUME.BUILD["save"](root / "failure.json", {"error_type": "HTTPError", "message": "HTTP Error 403: Forbidden"})
        RESUME.BUILD["save"](root / "workflow-cleanup.json", [])
        RESUME.BUILD["check_probes"](root)
        binaries = {}
        for variant in ("gcc", "clang", "stock"):
            folder = root / variant
            folder.mkdir(exist_ok=True)
            native = folder / "libduckdb_java.so_linux_amd64"
            native.write_bytes(("synthetic-" + variant).encode())
            with zipfile.ZipFile(folder / "duckdb_jdbc.jar", "w") as archive:
                archive.writestr(native.name, native.read_bytes())
                archive.writestr("org/duckdb/Synthetic.class", b"same Java bytes")
            names = [native.name, "duckdb_jdbc.jar"]
            if variant != "stock":
                (folder / "duckdb_jdbc_tests.jar").write_bytes(b"synthetic test JAR")
                names.append("duckdb_jdbc_tests.jar")
                (folder / "build-compile_commands.json").write_bytes((folder / "compile_commands.json").read_bytes())
                cgroup = helper.cgroup_fixture(folder)
                with (cgroup / "memory.events").open("a") as stream:
                    stream.write("oom_group_kill 0\n")
                for phase in ("configure", "build"):
                    for edge in ("before", "exit"):
                        RESUME.BUILD["RESOURCES"]["snapshot"](folder, phase, edge, None if edge == "before" else 0, cgroup)
                    for suffix in ("recipe", "retention"):
                        (folder / (phase + "-" + suffix + "-exit-status.txt")).write_text("0\n")
                    RESUME.BUILD["save"](folder / (phase + ".status.json"), {"status": 0})
                    RESUME.BUILD["save"](folder / (phase + "-container-state.json"),
                                         {"stdout": json.dumps({"ExitCode": 0, "OOMKilled": False})})
            binaries[variant] = {name: RESUME.BUILD["digest"](folder / name) for name in names}
        self.manifests(root)
        return binaries, RESUME.BUILD["digest"](source)

    def test_exact_run_artifact_and_mirrored_asset_metadata_are_required(self):
        """Names and successful downloads cannot replace immutable source and digest binding."""
        run = {"id": RESUME.INPUT_RUN, "head_sha": RESUME.INPUT_SOURCE, "run_attempt": 1,
               "event": "workflow_dispatch", "status": "completed", "conclusion": "failure"}
        artifact = {"id": RESUME.INPUT_ARTIFACT, "workflow_run": {"id": RESUME.INPUT_RUN, "head_sha": RESUME.INPUT_SOURCE},
                    "expired": False, "digest": "sha256:" + RESUME.INPUT_SHA,
                    "name": "native-compiler-build-smoke-46062127296-1"}
        asset = {"id": RESUME.EXTENSION_ASSET, "digest": "sha256:" + RESUME.EXTENSION_SHA,
                 "name": "duckdb-extensions-v1.5.6.tar.zst", "size": 36514797}
        RESUME.verify_metadata(run, artifact, asset)
        for number, key, value in ((0, "head_sha", "other"), (0, "run_attempt", 2),
                                   (1, "id", 1), (1, "expired", True), (1, "digest", "changed"),
                                   (2, "id", 1), (2, "digest", "changed"), (2, "size", 1)):
            values = [dict(run), dict(artifact), dict(asset)]
            values[number][key] = value
            with self.subTest(number=number, key=key), self.assertRaises(ValueError):
                RESUME.verify_metadata(*values)

    def test_archive_digest_traversal_and_duplicate_entries_fail_before_extraction(self):
        """An approved name cannot admit different bytes or escaping archive members."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            archive = root / "input.zip"
            with zipfile.ZipFile(archive, "w") as source:
                source.writestr("../escape", b"bad")
            with self.assertRaisesRegex(ValueError, "SHA-256"):
                RESUME.unpack_input(archive, root / "wrong", "0" * 64)
            self.assertFalse((root / "wrong").exists())
            with self.assertRaisesRegex(ValueError, "Unsafe"):
                RESUME.unpack_input(archive, root / "unsafe", RESUME.BUILD["digest"](archive))
            self.assertFalse((root / "escape").exists())
            with zipfile.ZipFile(archive, "w") as source:
                source.writestr("entry", b"first")
                with self.assertWarns(UserWarning):
                    source.writestr("entry", b"second")
            with self.assertRaisesRegex(ValueError, "Invalid input ZIP"):
                RESUME.unpack_input(archive, root / "duplicate", RESUME.BUILD["digest"](archive))
            with zipfile.ZipFile(archive, "w") as source:
                item = zipfile.ZipInfo("linked")
                item.external_attr = 0o120777 << 16
                source.writestr(item, "../outside")
            with self.assertRaisesRegex(ValueError, "Unsafe input ZIP"):
                RESUME.unpack_input(archive, root / "linked", RESUME.BUILD["digest"](archive))

    def test_mutated_manifest_source_jar_native_selector_and_resources_are_rejected(self):
        """Coherent digests cannot excuse invalid source/compiler/resource contracts before native loading."""
        for mutation in ("none", "manifest", "source", "jar", "native", "selector", "resources"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                raw, output = root / "raw", root / "output"
                raw.mkdir()
                output.mkdir()
                binaries, source_hash = self.fixture(raw)
                if mutation == "manifest":
                    (raw / "gcc/macros.txt").write_text("changed after seal")
                elif mutation == "source":
                    path = raw / "plan.json"
                    path.write_text(path.read_text().replace(RESUME.BUILD["CORE"], "different-source"))
                elif mutation == "jar":
                    (raw / "gcc/duckdb_jdbc.jar").write_bytes(b"different jar")
                elif mutation == "native":
                    (raw / "clang/libduckdb_java.so_linux_amd64").write_bytes(b"different native")
                elif mutation == "selector":
                    path = raw / "clang/compile_commands.json"
                    path.write_text(path.read_text().replace("--no-default-config", "--config=other.cfg"))
                    (raw / "clang/build-compile_commands.json").write_bytes(path.read_bytes())
                elif mutation == "resources":
                    path = raw / "gcc/build-cgroup-exit.json"
                    data = json.loads(path.read_text())
                    data["files"]["memory.events"]["text"] = "oom 1\noom_kill 1\noom_group_kill 0\n"
                    path.write_text(json.dumps(data))
                if mutation not in ("none", "manifest"):
                    self.manifests(raw)
                with mock.patch.object(RESUME, "BINARIES", binaries), mock.patch.object(RESUME, "SOURCE_SHA", source_hash):
                    if mutation == "none":
                        RESUME.verify_contracts(raw, output)
                        self.assertTrue((output / "input-contract-verified.json").is_file())
                    else:
                        with self.assertRaises((ValueError, KeyError)):
                            RESUME.verify_contracts(raw, output)
                        self.assertFalse((output / "input-contract-verified.json").exists())
                self.assertFalse(any(output.glob("*-smoke*")))

    def test_extension_selection_rejects_missing_linked_duplicate_escaping_or_changed_children(self):
        """All three exact regular signed children are required, including the iceberg Avro dependency."""
        expected = {name: {"sha256": hashlib.sha256(b"test").hexdigest(), "bytes": 4}
                    for name in ("httpfs", "iceberg", "avro")}
        for selected in expected:
            for mutation in ("none", "missing", "link", "duplicate", "escape", "changed"):
                with self.subTest(selected=selected, mutation=mutation), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory)
                    archive = root / "extensions.tar"
                    with tarfile.open(archive, "w") as source:
                        for name in expected:
                            if mutation == "missing" and name == selected:
                                continue
                            item = tarfile.TarInfo("v1.5.6/linux_amd64/" + name + ".duckdb_extension")
                            item.size = 4
                            if mutation == "link" and name == selected:
                                item.type, item.linkname, item.size = tarfile.SYMTYPE, "/outside", 0
                            payload = b"bad!" if mutation == "changed" and name == selected else b"test"
                            source.addfile(item, None if item.issym() else io.BytesIO(payload))
                            if mutation == "duplicate" and name == selected:
                                source.addfile(item, io.BytesIO(payload))
                        if mutation == "escape":
                            source.addfile(tarfile.TarInfo("../escape"), io.BytesIO())
                    with mock.patch.object(RESUME, "EXTENSION_PAYLOADS", expected):
                        if mutation == "none":
                            result = RESUME.select_extensions(archive, root / "selected", root)
                            self.assertEqual(set(expected), set(result))
                            for name in expected:
                                self.assertEqual(expected[name]["sha256"], result[name]["sha256"])
                                self.assertEqual(0o444, (root / "selected" / (name + ".duckdb_extension")).stat().st_mode & 0o777)
                        else:
                            with self.assertRaises(ValueError):
                                RESUME.select_extensions(archive, root / "selected", root)

    def test_fixture_loads_signed_avro_before_existing_extensions_without_bypasses(self):
        """The explicit dependency LOAD preserves the existing mapped-file and native signature/version gates."""
        source = (RESUME.HERE / "native-compiler/NativeCompilerSmoke.java").read_text()
        self.assertIn('List.of("avro", "httpfs", "iceberg")', source)
        self.assertIn('shared.resolve(extension + ".duckdb_extension").toRealPath()', source)
        self.assertIn('Path.of(mapped.getFirst()).toRealPath().equals(file)', source)
        self.assertIn('properties.setProperty("autoinstall_known_extensions", "false")', source)
        self.assertIn('properties.setProperty("autoload_known_extensions", "false")', source)
        self.assertIn("WHERE extension_name IN ('httpfs','iceberg') AND loaded", source)
        for bypass in ("allow_unsigned_extensions", "allow_extensions_metadata_mismatch", "storage_compatibility_version"):
            self.assertNotIn(bypass, source)

    def test_elf_header_gate_is_not_replaced_by_a_successful_readelf_exit(self):
        """A different architecture or executable cannot be loaded as the retained x86-64 JNI library."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for header in ("Class: ELF64\nData: little endian\nType: DYN\nMachine: X86-64\n", "Class: ELF32\nType: EXEC\nMachine: ARM\n"):
                prefix = root / "elf"
                def command(args, output, **kwargs):
                    """Retain a synthetic successful tool result without running an ELF file."""
                    output.with_suffix(".log").write_text(header)
                with mock.patch.dict(RESUME.BUILD, {"run": command}):
                    if "ELF64" in header:
                        RESUME.inspect_elf(Path("synthetic.so"), prefix)
                    else:
                        with self.assertRaisesRegex(ValueError, "ELF contract"):
                            RESUME.inspect_elf(Path("synthetic.so"), prefix)

    def test_all_elf_inputs_precede_smokes_and_any_failed_gate_prevents_success(self):
        """Identity preparation cannot mark a run green or skip the remaining variant diagnostics."""
        for failure in (None, "gcc", "elf", "runtime", "budget", "avro"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                raw, output = root / "raw", root / "output"
                raw.mkdir()
                output.mkdir()
                binaries, _ = self.fixture(raw)
                common = output / "common"
                extensions = common / "extensions"
                extensions.mkdir(parents=True)
                identities = {}
                for name in ("httpfs", "iceberg", "avro"):
                    path = extensions / (name + ".duckdb_extension")
                    path.write_bytes(name.encode())
                    identities[name] = {"sha256": RESUME.BUILD["digest"](path), "bytes": path.stat().st_size}
                events = []
                clock = [100.0]
                with mock.patch.object(RESUME.time, "monotonic", side_effect=lambda: clock[0]):
                    budget = RESUME.WorkBudget(160 if failure == "budget" else 1320, output)

                def inspect(path, prefix, **kwargs):
                    """Record a verified ELF boundary without loading native code."""
                    events.append("elf-" + path.parent.name)
                    if failure == "elf" and path.parent.name == "clang":
                        raise ValueError("synthetic bad ELF")

                def command(argv, prefix, **kwargs):
                    """Produce only synthetic smoke evidence; never execute the requested Java command."""
                    variant = Path(argv[2]).name
                    events.append("run-" + variant)
                    self.assertLessEqual(kwargs["timeout"], min(600, budget.deadline - clock[0] - 12))
                    if failure == "budget":
                        clock[0] += kwargs["timeout"]
                        RESUME.BUILD["save"](prefix.with_suffix(".status.json"), {"status": 124})
                        raise RuntimeError("synthetic deadline-limited timeout")
                    clock[0] += 100
                    if variant == "gcc":
                        (common / "fixture.parquet").write_bytes(b"shared fixture")
                    smoke = output / variant / "smoke"
                    smoke.mkdir()
                    RESUME.BUILD["save"](smoke / "avro-loaded.json",
                                         {"sha256": "changed" if failure == "avro" and variant == "gcc" else identities["avro"]["sha256"]})
                    runtime = "b" * 64 if failure == "runtime" and variant == "clang" else "a" * 64
                    RESUME.BUILD["save"](smoke / "libstdcxx-runtime.json", {"sha256": runtime})

                def verify(folder):
                    """Reject one synthetic semantic result independently of successful process exits."""
                    events.append("verify-" + folder.name)
                    if folder.name == failure:
                        raise ValueError("synthetic wrong answer")

                with mock.patch.object(RESUME, "BINARIES", binaries), mock.patch.object(RESUME, "EXTENSION_PAYLOADS", identities), \
                        mock.patch.object(RESUME, "inspect_elf", side_effect=inspect), \
                        mock.patch.dict(RESUME.BUILD, {"run": command, "verify_smoke": verify}), \
                        mock.patch.object(RESUME.time, "monotonic", side_effect=lambda: clock[0]):
                    if failure:
                        with self.assertRaises(ValueError):
                            RESUME.run_smokes(raw, output, identities, budget=budget)
                    else:
                        result = RESUME.run_smokes(raw, output, identities, budget=budget)
                        self.assertEqual({"gcc", "stock", "clang"}, set(result["mapped_runtimes"]))
                self.assertEqual(["elf-gcc", "elf-stock", "elf-clang"], events[:3])
                if failure == "elf":
                    self.assertEqual(3, len(events))
                elif failure == "budget":
                    self.assertEqual(["run-gcc"], events[3:])
                    self.assertEqual("gcc-smoke", RESUME.read(output / "budget-expired.json")["label"])
                    self.assertEqual(3, len(list(output.glob("*-smoke-failure.json"))))
                else:
                    self.assertEqual(["run-gcc", "verify-gcc", "run-stock", "verify-stock", "run-clang", "verify-clang"], events[3:])
                if failure == "gcc":
                    self.assertTrue((output / "gcc-smoke-failure.json").is_file())
                self.assertFalse((output / "result.json").exists())

    def test_fetch_deadline_clamps_wait_and_retains_explicit_expiry_status(self):
        """A clamped input timeout records budget failure and cannot start native execution."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            with mock.patch.object(RESUME.time, "monotonic", return_value=100):
                budget = RESUME.WorkBudget(20, root)
                process = mock.Mock(returncode=124)
                process.wait.side_effect = RESUME.subprocess.TimeoutExpired(["synthetic"], 8)
                process.poll.return_value = 124
                with mock.patch.object(RESUME.subprocess, "Popen", return_value=process):
                    with self.assertRaisesRegex(TimeoutError, "Overall work budget"):
                        RESUME.fetch(["synthetic"], root / "response", root, "input", budget=budget)
                process.wait.assert_called_once_with(timeout=8)
            status = RESUME.read(root / "input.status.json")
            self.assertTrue(status["deadline_limited"] and status["budget_expired"])
            self.assertEqual(124, status["status"])
            self.assertTrue((root / "budget-expired.json").is_file())

    def test_always_finalizer_seals_partial_hard_kill_evidence_without_success(self):
        """Controller interruption leaves a failed partial upload with complete hashes and no fabricated result."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "partial.log").write_bytes(b"retained before controller termination")
            RESUME.finalize(root, "cancelled")
            RESUME.finalize(root, "cancelled")
            self.assertFalse((root / "result.json").exists())
            self.assertEqual("ControllerIncomplete", RESUME.read(root / "failure.json")["error_type"])
            self.assertFalse(RESUME.read(root / "workflow-finalization.json")["raw_seal_present"])
            rows = dict((name, digest) for digest, name in
                        (line.split("  ", 1) for line in (root / "SHA256SUMS").read_text().splitlines()))
            self.assertEqual({p.name for p in root.iterdir() if p.name != "SHA256SUMS"}, set(rows))
            for name, digest in rows.items():
                self.assertEqual(digest, RESUME.BUILD["digest"](root / name))


if __name__ == "__main__":
    unittest.main()
