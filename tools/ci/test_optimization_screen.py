#!/usr/bin/env python3
"""Check public screening argument boundaries and the answer-equivalence gate."""

import csv
import importlib.util
import json
import hashlib
from pathlib import Path
import tempfile
import subprocess
import unittest
import zipfile
from unittest import mock


SPEC = importlib.util.spec_from_file_location("screen", Path(__file__).with_name("optimization-screen.py"))
SCREEN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SCREEN)


class OptimizationScreenTest(unittest.TestCase):
    """Checks safety and correctness decisions without starting containers."""

    def test_native_inputs_require_both_actual_unique_driver_jars(self):
        """Runtime injection cannot silently retain the stock driver on one side."""
        self.assertIsNone(SCREEN.checked_native_jars(None, None))
        self.assertEqual([], SCREEN.native_arguments(None))
        with tempfile.TemporaryDirectory() as directory:
            path = Path(directory) / "candidate.jar"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("org/duckdb/DuckDBDriver.class", b"driver")
                archive.writestr(SCREEN.NATIVE_MEMBER, b"native payload")
            with self.assertRaisesRegex(ValueError, "Both"):
                SCREEN.checked_native_jars(path, None)
            value = SCREEN.checked_native_jars(path, path)["A"]
            self.assertEqual(path.resolve(), value["path"])
            self.assertEqual(hashlib.sha256(path.read_bytes()).hexdigest(), value["sha256"])
            self.assertEqual(hashlib.sha256(b"native payload").hexdigest(), value["native_sha256"])
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("org/duckdb/DuckDBDriver.class", b"driver")
            with self.assertRaisesRegex(ValueError, "Linux amd64"):
                SCREEN.checked_native_jars(path, path)

    def test_jdbc_class_inventory_describes_equal_changed_and_missing_entries(self):
        """Whole-JAR controls retain Java-class differences rather than rejecting valid stock variants."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            inputs = {}
            payloads = {"A": {"driver.class": b"same", "changed.class": b"old", "only-A.class": b"A"},
                        "B": {"driver.class": b"same", "changed.class": b"new", "only-B.class": b"B"}}
            for side, values in payloads.items():
                path = root / (side + ".jar")
                with zipfile.ZipFile(path, "w") as archive:
                    for name, value in values.items():
                        archive.writestr(name, value)
                    archive.writestr("META-INF/MANIFEST.MF", "different manifest " + side)
                inputs[side] = {"path": path}
            result = SCREEN.inventory_jdbc_classes(inputs, root / "classes.json")
            self.assertEqual({"unchanged": 1, "changed": 1, "A_only": 1, "B_only": 1}, result["counts"])
            self.assertEqual(["driver.class"], result["unchanged"])
            self.assertEqual(["changed.class"], result["changed"])
            self.assertEqual(["only-A.class"], result["A_only"])
            self.assertEqual(["only-B.class"], result["B_only"])
            self.assertEqual(hashlib.sha256(b"old").hexdigest(), result["entries"]["A"]["changed.class"])
            self.assertNotIn("META-INF/MANIFEST.MF", result["entries"]["A"])
            same = SCREEN.inventory_jdbc_classes({"A": inputs["A"], "B": inputs["A"]}, root / "same.json")
            self.assertEqual({"unchanged": 3, "changed": 0, "A_only": 0, "B_only": 0}, same["counts"])

    def test_native_summary_names_both_payloads_and_requires_actual_common_runtime(self):
        """Native summaries distinguish equal server commits while the historical summary gets no new lines."""
        self.assertEqual([], SCREEN.native_summary_lines(None, None))
        inputs = {"A": {"sha256": "a" * 64, "native_sha256": "b" * 64},
                  "B": {"sha256": "c" * 64, "native_sha256": "d" * 64}}
        text = "\n".join(SCREEN.native_summary_lines(inputs, "e" * 64))
        for value in ("a" * 64, "b" * 64, "c" * 64, "d" * 64, "e" * 64):
            self.assertIn(value, text)
        self.assertIn("whole-JAR variant screening", text)
        self.assertIn("differences are allowed", text)
        self.assertIn("external correctness smokes", text)
        self.assertIn("jdbc-class-entries.json", text)
        with self.assertRaisesRegex(ValueError, "verified common runtime"):
            SCREEN.native_summary_lines(inputs, None)

    def test_jdbc_inventory_reads_snapshots_after_the_caller_path_changes(self):
        """A mutable original JAR cannot rewrite the class identities of an already accepted snapshot."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            paths = {}
            for side in ("A", "B"):
                paths[side] = root / (side + ".jar")
                with zipfile.ZipFile(paths[side], "w") as archive:
                    archive.writestr("org/duckdb/DuckDBDriver.class", b"same class")
                    archive.writestr(SCREEN.NATIVE_MEMBER, b"native")
            inputs = SCREEN.checked_native_jars(paths["A"], paths["B"])

            def inspect(command, path):
                """Change the caller's A path only after its immutable snapshot was accepted."""
                path.write_text("mock ELF inspection")
                if path.parent.name == "A":
                    paths["A"].write_bytes(b"caller replaced the input")

            with mock.patch.object(SCREEN, "command_log", side_effect=inspect):
                snapshots = SCREEN.prepare_native_jars(inputs, root / "output")
            result = json.loads((root / "output/native-inputs/jdbc-class-entries.json").read_text())
            self.assertEqual({"unchanged": 1, "changed": 0, "A_only": 0, "B_only": 0}, result["counts"])
            self.assertEqual(inputs["A"]["sha256"], hashlib.sha256(snapshots["A"]["path"].read_bytes()).hexdigest())
            self.assertEqual(hashlib.sha256(b"same class").hexdigest(),
                             result["entries"]["A"]["org/duckdb/DuckDBDriver.class"])

    def test_native_identity_rejects_wrong_actual_payload_runtime_and_source(self):
        """A successful process alone cannot turn another loaded native library into ranked data."""
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            value = {"sha256": "a" * 64, "native_sha256": "b" * 64}
            actual = {"driver_resources": "1", "jar_sha256": "a" * 64, "native_sha256": "b" * 64,
                      "runtime_sha256": "c" * 64, "native_version": "v1.5.6", "native_source": "069cc9f9b5"}
            (folder / "native-identity-verified.txt").write_text("verified before warmup\n")
            for label in ("native-mapped-elf", "native-runtime-elf"):
                (folder / (label + ".status.txt")).write_text("0\n")
            path = folder / "native-identity.json"
            path.write_text(json.dumps(actual))
            self.assertEqual("c" * 64, SCREEN.verify_native_identity(folder, value))
            for field, wrong in (("driver_resources", "2"), ("jar_sha256", "d" * 64),
                                 ("native_sha256", "d" * 64), ("runtime_sha256", "unreadable"),
                                 ("native_version", "v1.5.5"), ("native_source", "anothercore")):
                with self.subTest(field=field):
                    path.write_text(json.dumps({**actual, field: wrong}))
                    with self.assertRaisesRegex(ValueError, "identity differs"):
                        SCREEN.verify_native_identity(folder, value)
            path.write_text(json.dumps(actual))
            with self.assertRaisesRegex(ValueError, "identity differs"):
                SCREEN.verify_native_identity(folder, value, "d" * 64)
            (folder / "native-identity-verified.txt").write_text("not verified\n")
            with self.assertRaisesRegex(ValueError, "identity differs"):
                SCREEN.verify_native_identity(folder, value)

    def test_native_input_snapshot_rejects_payload_change_before_readelf(self):
        """The mounted input is an immutable snapshot rather than a mutable caller path."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "input.jar"
            source.write_bytes(b"original")
            inputs = {"A": {"path": source, "sha256": hashlib.sha256(b"original").hexdigest()}}
            with mock.patch.object(SCREEN.shutil, "copyfileobj", side_effect=lambda source, target: target.write(b"changed")), \
                    mock.patch.object(SCREEN, "command_log") as readelf:
                with self.assertRaisesRegex(ValueError, "changed while"):
                    SCREEN.prepare_native_jars(inputs, root / "output")
            readelf.assert_not_called()

    def test_native_compiled_class_gate_rejects_source_or_harness_changes(self):
        """A native-only comparison cannot rank accidentally different Java class bytes."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            sources = {side: root / side for side in ("A", "B")}
            for source in sources.values():
                path = source / "flight-server/target/classes/synthetic/Server.class"
                path.parent.mkdir(parents=True)
                path.write_bytes(b"same source")
            SCREEN.verify_common_native_classes(sources, root)
            path = sources["B"] / "flight-server/target/classes/synthetic/Server.class"
            path.write_bytes(b"different source")
            with self.assertRaisesRegex(ValueError, "classes differ"):
                SCREEN.verify_common_native_classes(sources, root)
            proof = json.loads((root / "native-common-classes.json").read_text())
            self.assertNotEqual(proof["A"], proof["B"])

    def test_native_mount_is_read_only_and_runtime_override_uses_only_surefire(self):
        """No Maven coordinate, source POM or shared cache file is replaced by native injection."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            source.mkdir()
            jar = root / "variant.jar"
            jar.write_bytes(b"snapshot")
            value = {"path": jar, "sha256": "a" * 64, "native_sha256": "b" * 64}
            process = mock.Mock()
            process.poll.return_value = 0
            process.wait.return_value = 0
            with mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": lambda *args: None}), \
                    mock.patch.object(SCREEN.subprocess, "Popen", return_value=process) as popen, \
                    mock.patch.object(SCREEN.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "state", "")):
                SCREEN.run_container("native-test-owned", source, root / "output", root / "data", root / "cache",
                                     ["test"], "pinned", "0-3", [], native_jar=value, native_runtime_sha="c" * 64)
            command = popen.call_args.args[0]
            self.assertIn(str(jar) + ":/native/duckdb_jdbc.jar:ro", command)
            child = command[command.index("benchmark-trial") + 1:]
            self.assertEqual(["mvn", "--settings", "/ci-maven-settings.xml", "-B", "-ntp",
                              "-Dmaven.repo.local=/maven-cache", "-pl", "flight-server", "-am",
                              "test", *SCREEN.native_arguments(value, "c" * 64)], child)
            self.assertFalse(any("install-file" in arg or "duckdb.version=" in arg for arg in child))

    def test_native_pair_checks_both_forks_before_any_ranked_round(self):
        """A different B runtime stops the real execution plan before it can generate ranked samples."""
        for wrong_runtime in (False, True):
            with self.subTest(wrong_runtime=wrong_runtime), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                jar = root / "candidate.jar"
                with zipfile.ZipFile(jar, "w") as archive:
                    archive.writestr("org/duckdb/DuckDBDriver.class", b"driver")
                    archive.writestr(SCREEN.NATIVE_MEMBER, b"native")
                for side in ("baseline", "candidate"):
                    harness = root / side / SCREEN.HARNESS
                    harness.mkdir(parents=True)
                    (harness / "SmallQueryThroughputPerfTest.java").write_text("NativeJarIdentity.verifyIfRequested()")
                    (harness / "PerfRunArtifacts.java").write_text("collector")
                    (harness / "NativeJarIdentity.java").write_text("identity")
                calls = []

                def runner(*args, **kwargs):
                    """Emit only explicit identity evidence from each simulated workload JVM."""
                    calls.append((args, kwargs))
                    value = kwargs.get("native_jar")
                    if value is not None:
                        folder = args[2]
                        folder.mkdir()
                        runtime = "d" * 64 if wrong_runtime and folder.name == "native-preflight-B" else "c" * 64
                        (folder / "native-identity.json").write_text(json.dumps({
                            "driver_resources": "1", "jar_sha256": value["sha256"],
                            "native_sha256": value["native_sha256"], "runtime_sha256": runtime,
                            "native_version": "v1.5.6", "native_source": "069cc9f9b5"}))
                        (folder / "native-identity-verified.txt").write_text("verified before warmup\n")
                        for label in ("native-mapped-elf", "native-runtime-elf"):
                            (folder / (label + ".status.txt")).write_text("0\n")

                summary = {"1": {**dict.fromkeys(SCREEN.KIND_METRICS, 1), "cpu_ms_per_query": 1,
                                 "query_kinds": {"0": {**dict.fromkeys(SCREEN.KIND_METRICS, 1),
                                                       "sample_fraction": 1}}}}
                arguments = ["screen", "--baseline", str(root / "baseline"), "--candidate", str(root / "candidate"),
                             "--output", str(root / "output"), "--baseline-native-jar", str(jar),
                             "--candidate-native-jar", str(jar)]
                with mock.patch.dict(SCREEN.os.environ, {"SCREEN_ROUNDS": "1", "SCREEN_CLIENTS": "1"}, clear=True), \
                        mock.patch("sys.argv", arguments), \
                        mock.patch.object(SCREEN.os, "sched_getaffinity", return_value={0, 1, 2, 3}), \
                        mock.patch.object(SCREEN.Path, "home", return_value=root), \
                        mock.patch.object(SCREEN.subprocess, "check_output", side_effect=lambda args, **kwargs:
                                          "" if "status" in args else "test-commit"), \
                        mock.patch.object(SCREEN, "command_log", side_effect=lambda command, path: path.write_text("")), \
                        mock.patch.object(SCREEN, "prepare_native_jars", side_effect=lambda inputs, output: inputs), \
                        mock.patch.object(SCREEN, "verify_common_native_classes"), \
                        mock.patch.object(SCREEN, "run_container", side_effect=runner), \
                        mock.patch.object(SCREEN, "summary_of", return_value=(summary, {(1,): ("answer",)})) as summarize:
                    if wrong_runtime:
                        with self.assertRaisesRegex(ValueError, "identity differs"):
                            SCREEN.main()
                        summarize.assert_not_called()
                    else:
                        SCREEN.main()
                names = [args[2].name for args, _ in calls]
                self.assertEqual(["build-A", "build-B", "preflight", "native-preflight-B"], names[:4])
                self.assertEqual(4 if wrong_runtime else 6, len(calls))
                self.assertIn("-Dperf.nativeIdentityOnly=true", calls[3][0][5])
                self.assertEqual("c" * 64, calls[3][1]["native_runtime_sha"])
                if not wrong_runtime:
                    self.assertEqual(["r1-A", "r1-B"], names[4:])
                    self.assertTrue(all(kwargs["native_runtime_sha"] == "c" * 64 for _, kwargs in calls[4:]))
                    summary_text = (root / "output/summary.md").read_text()
                    self.assertIn("Native payloads (whole-JAR variant screening)", summary_text)
                    self.assertIn("c" * 64, summary_text)
                    self.assertIn(calls[2][1]["native_jar"]["sha256"], summary_text)

    def test_native_inputs_reject_old_harness_options_and_excessive_identity_budget(self):
        """Opt-in native work fails before containers when common source or workload bounds cannot hold."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            harness = root / "candidate" / SCREEN.HARNESS
            harness.mkdir(parents=True)
            (harness / "SmallQueryThroughputPerfTest.java").write_text("historical harness")
            jar = root / "input.jar"
            with zipfile.ZipFile(jar, "w") as archive:
                archive.writestr("org/duckdb/DuckDBDriver.class", b"driver")
                archive.writestr(SCREEN.NATIVE_MEMBER, b"native")
            arguments = ["screen", "--baseline", str(root / "baseline"), "--candidate", str(root / "candidate"),
                         "--output", str(root / "output"), "--baseline-native-jar", str(jar),
                         "--candidate-native-jar", str(jar)]
            for stage in ("old harness", "different options", "budget"):
                environment = {"SCREEN_ROUNDS": "1"}
                if stage != "old harness":
                    (harness / "NativeJarIdentity.java").write_text("identity")
                    (harness / "SmallQueryThroughputPerfTest.java").write_text("NativeJarIdentity.verifyIfRequested() perf.warmupMode")
                if stage == "different options":
                    environment["SCREEN_VARIANT_OPTIONS"] = "-Dperf.producingStreams=2"
                if stage == "budget":
                    environment.update(SCREEN_ROUNDS="3", SCREEN_SECONDS="15", SCREEN_CLIENTS="8,32",
                                       SCREEN_WARMUP_SECONDS="20", SCREEN_WARMUP_MODE="per-step")
                with self.subTest(stage=stage), mock.patch.dict(SCREEN.os.environ, environment, clear=True), \
                        mock.patch("sys.argv", arguments), mock.patch.object(SCREEN, "run_container") as runner:
                    with self.assertRaises(ValueError):
                        SCREEN.main()
                    runner.assert_not_called()
                    self.assertFalse((root / "output").exists())

    def test_rejects_shell_and_non_server_properties(self):
        """Workflow input cannot introduce commands or Maven/output settings."""
        for value in ("-DduckDbThreads=2;uname", "-Dmaven.repo.local=/tmp/other", "-Dperf.output=/elsewhere",
                      "-Dperf.heavyEvery=8", "-Dperf.warmupSeconds=30", "-Dperf.warmupMode=per-step",
                      "-DduckDbPassword=secret", "--settings /tmp/settings.xml", "-DduckDbThreads=4",
                      "-DduckDbSharedDatabase=true", "-DduckDbMemoryLimit=1GB"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                SCREEN.checked_options(value)
        self.assertEqual(["-Darrowflight.experimental.integerLiteralParameters=true", "-Dperf.producingStreams=2"],
                         SCREEN.checked_options("-Darrowflight.experimental.integerLiteralParameters=true "
                                                "-Dperf.producingStreams=2"))
        self.assertEqual(["-Dperf.threads=4", "-Dperf.shared=4:1GB"],
                         SCREEN.checked_options("-Dperf.threads=4 -Dperf.shared=4:1GB"))

    def test_heavy_interval_is_bounded(self):
        """A common workload interval accepts both boundaries and rejects malformed input."""
        for value in ("0", "1", "8", "64"):
            self.assertEqual(int(value), SCREEN.checked_heavy_every(value))
        for value in ("-1", "65", "1.5", "eight", "8 -Dperf.seconds=60"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                SCREEN.checked_heavy_every(value)

    def test_measurement_budget_leaves_time_to_upload(self):
        """Bound excessive dispatch inputs before a long cloud run can start."""
        self.assertEqual(1230, SCREEN.planned_measurement_seconds(3, 15, [1, 8, 32]))
        self.assertLess(SCREEN.planned_measurement_seconds(3, 15, [1, 8, 32]), 1500)
        with self.assertRaises(ValueError):
            SCREEN.planned_measurement_seconds(5, 60, list(range(1, 65)))
        with self.assertRaises(ValueError):
            SCREEN.planned_measurement_seconds(5, 60, [1, 2, 4, 8, 16, 32, 64])

    def test_warmup_configuration_is_bounded_and_default_plan_is_unchanged(self):
        """Common controls reject malformed input and retain one automatic eight-client warmup by default."""
        for value in ("0", "1", "120"):
            self.assertEqual(int(value), SCREEN.checked_warmup_seconds(value))
        for value in ("-1", "121", "", "1.5", "later", "8 -Dperf.seconds=60"):
            with self.subTest(value=value), self.assertRaises(ValueError):
                SCREEN.checked_warmup_seconds(value)
        for mode in ("legacy", "per-step"):
            self.assertEqual(mode, SCREEN.checked_warmup_mode(mode))
        for mode in ("", "each", "PER_STEP"):
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                SCREEN.checked_warmup_mode(mode)
        self.assertEqual({"mode": "legacy", "configured_seconds": 0,
                          "steps": [{"label": "warmup-c8", "clients": 8, "seconds": 5}]},
                         SCREEN.warmup_plan(15, [1, 8, 32]))
        self.assertEqual(306, SCREEN.nominal_measurement_seconds(3, 15, [1, 8, 32]))

    def test_budget_counts_each_warmup_and_the_longer_unranked_preflight(self):
        """Every warmup, measured and preflight step can consume its own thirty-second drain."""
        self.assertEqual(1223, SCREEN.planned_measurement_seconds(2, 15, [1, 8, 32], 12, "per-step"))
        self.assertEqual(613, SCREEN.planned_measurement_seconds(1, 3, [8], 120, "per-step"))
        self.assertLess(SCREEN.planned_measurement_seconds(3, 15, [1, 8, 32], 30, "legacy"), 1500)
        self.assertEqual(1067, SCREEN.planned_measurement_seconds(2, 30, [8, 32], 20, "per-step"))
        with self.assertRaises(ValueError):
            SCREEN.planned_measurement_seconds(3, 15, [1, 8, 32], 30, "per-step")

    def test_requested_warmup_plan_must_be_emitted_exactly(self):
        """An older or ineffective harness cannot silently ignore common warmup flags."""
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            with self.assertRaisesRegex(ValueError, "updated candidate harness"):
                SCREEN.verify_warmup_plan(folder, 15, [8, 32], 7, "per-step")
            actual = ("warmup_mode,configured_warmup_seconds,step,label,clients,seconds,measured\n"
                      "per-step,7,1,warmup-step-1-c8,8,7,false\n"
                      "per-step,7,2,c8,8,15,true\n"
                      "per-step,7,3,warmup-step-2-c32,32,7,false\n"
                      "per-step,7,4,c32,32,15,true\n")
            path = folder / "warmup-plan.csv"
            path.write_text(actual)
            SCREEN.verify_warmup_plan(folder, 15, [8, 32], 7, "per-step")
            for replacement in (actual.replace("warmup-step-2-c32", "warmup-c8"),
                                actual.replace(",32,7,false", ",8,7,false"),
                                actual.replace(",8,7,false", ",8,5,false"),
                                actual.replace("per-step", "legacy")):
                path.write_text(replacement)
                with self.assertRaisesRegex(ValueError, "differs from the common request"):
                    SCREEN.verify_warmup_plan(folder, 15, [8, 32], 7, "per-step")
            path.write_text(actual.splitlines()[0] + "\nlegacy,7,1,warmup-c8,8,7,false\nlegacy,7,2,c1,1,15,true\n")
            SCREEN.verify_warmup_plan(folder, 15, [1], 7, "legacy")

    def test_custom_warmup_rejects_an_older_candidate_before_starting_containers(self):
        """Historical candidates remain default-compatible and must opt into the new harness for new controls."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            harness = root / "candidate" / SCREEN.HARNESS
            harness.mkdir(parents=True)
            (harness / "SmallQueryThroughputPerfTest.java").write_text("historical harness")
            arguments = ["screen", "--baseline", str(root / "baseline"), "--candidate", str(root / "candidate"),
                         "--output", str(root / "output")]
            with mock.patch.dict(SCREEN.os.environ, {"SCREEN_WARMUP_MODE": "per-step", "SCREEN_ROUNDS": "1"}, clear=True), \
                    mock.patch("sys.argv", arguments), mock.patch.object(SCREEN, "run_container") as runner:
                with self.assertRaisesRegex(ValueError, "updated.*harness"):
                    SCREEN.main()
            runner.assert_not_called()
            self.assertFalse((root / "output").exists())

    def test_shared_single_jvm_budget_and_legacy_arguments(self):
        """Other collectors reuse the same workload/drain/setup contract without changing default flags."""
        self.assertEqual({"nominal_workload_seconds": 50, "drain_seconds": 60, "setup_seconds": 20,
                          "planned_work_seconds": 130}, SCREEN.trial_budget(30, [32], 20, "per-step"))
        self.assertEqual([], SCREEN.warmup_arguments(0, "legacy"))
        self.assertEqual(["-Dperf.warmupSeconds=20", "-Dperf.warmupMode=per-step"],
                         SCREEN.warmup_arguments(20, "per-step"))
        with tempfile.TemporaryDirectory() as directory:
            source = Path(directory)
            SCREEN.require_warmup_harness(source, 0, "legacy")
            with self.assertRaisesRegex(ValueError, "updated.*harness"):
                SCREEN.require_warmup_harness(source, 20, "per-step")
            harness = source / SCREEN.HARNESS / "SmallQueryThroughputPerfTest.java"
            harness.parent.mkdir(parents=True)
            harness.write_text("supports perf.warmupMode")
            SCREEN.require_warmup_harness(source, 20, "per-step")

    def test_numeric_container_user_has_native_unix_identity(self):
        """Hadoop's native Unix login must resolve the runner UID even when the image cannot."""
        passwd = "root:x:0:0:root:/root:/bin/sh\n"
        groups = "root:x:0:\n"
        mapped = SCREEN.container_identity(passwd, groups, 1001, 1001)
        self.assertIn("screen-user-1001:x:1001:1001:", mapped[0])
        self.assertIn("screen-group-1001:x:1001:", mapped[1])
        self.assertEqual(mapped, SCREEN.container_identity(*mapped, 1001, 1001))
        self.assertEqual((passwd, groups), SCREEN.container_identity(passwd, groups, 0, 0))

    def test_answer_gate_checks_values_and_requires_overlap(self):
        """Different timing samples may overlap partially, but overlapping answers must match."""
        first = {(1, "0", "1", "0", "42"): ("1", "99", "8", "1")}
        self.assertEqual(1, SCREEN.matching_answers(first, dict(first)))
        for other in ({}, {(1, "0", "1", "0", "42"): ("1", "98", "8", "1")}):
            with self.assertRaises(ValueError):
                SCREEN.matching_answers(first, other)

    def test_summary_uses_raw_samples_and_retains_tail_metrics(self):
        """Summary percentiles, throughput and transfer totals come from all raw samples."""
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            with (folder / "c1.csv").open("w") as output:
                writer = csv.writer(output)
                writer.writerow(("thread", "sequence", "query_kind", "key", "start_ns", "latency_ns",
                                 "rows", "checksum", "arrow_bytes", "batches"))
                for index, latency in enumerate((1_000_000, 2_000_000, 9_000_000)):
                    writer.writerow((0, index, 2 if index == 2 else 0, index, index * 100, latency,
                                     1, index, 8, 1))
            (folder / "c1-wall.txt").write_text("wall_seconds=2\nprocess_cpu_ns=3000000\n")
            (folder / "resources.csv").write_text(
                "rss_kib,heap_used,direct_bytes,gc_count,gc_ms,threads\n10,20,30,1,2,3\n11,22,33,2,3,4\n")
            (folder / "profile.jfr").write_bytes(b"test-profile")
            summary, answers = SCREEN.summary_of(folder, [1])
            self.assertEqual(1.5, summary["1"]["qps"])
            self.assertEqual(2, summary["1"]["p50_ms"])
            self.assertEqual(9, summary["1"]["p95_ms"])
            self.assertEqual(9, summary["1"]["p99_ms"])
            self.assertEqual(24, summary["1"]["arrow_bytes"])
            self.assertEqual(3, len(answers))
            self.assertEqual(11, summary["resource_peaks"]["rss_kib"])
            self.assertEqual("legacy: no per-sample status", summary["1"]["answer_evidence"])
            self.assertEqual({"queries": 2, "qps": 1, "p50_ms": 2, "p95_ms": 2,
                              "p99_ms": 2, "max_ms": 2, "sample_fraction": 2 / 3},
                             summary["1"]["query_kinds"]["0"])
            self.assertEqual({"queries": 1, "qps": .5, "p50_ms": 9, "p95_ms": 9,
                              "p99_ms": 9, "max_ms": 9, "sample_fraction": 1 / 3},
                             summary["1"]["query_kinds"]["2"])
            lines = (folder / "c1.csv").read_text().splitlines()
            (folder / "c1.csv").write_text(lines[0] + ",ok,error_type\n" + "".join(
                line + ",1,\n" for line in lines[1:]))
            modern, _ = SCREEN.summary_of(folder, [1])
            self.assertEqual("all samples ok=1", modern["1"]["answer_evidence"])
            self.assertEqual(summary["1"]["query_kinds"], modern["1"]["query_kinds"])

    def test_summary_rejects_failed_samples_before_ranking(self):
        """Failed execution and incorrect answers stay raw evidence and cannot become fast samples."""
        with tempfile.TemporaryDirectory() as directory:
            folder = Path(directory)
            for error_type in ("answer_mismatch", "RuntimeException"):
                with self.subTest(error_type=error_type):
                    (folder / "c1.csv").write_text(
                        "thread,sequence,query_kind,key,start_ns,latency_ns,rows,checksum,arrow_bytes,batches,ok,error_type\n"
                        f"0,0,2,1,0,1000000,-1,0,-1,-1,0,{error_type}\n")
                    with self.assertRaisesRegex(ValueError, f"Failed samples.*{error_type}"):
                        SCREEN.summary_of(folder, [1])
                    self.assertFalse((folder / "summary.json").exists())
                    self.assertIn(error_type, (folder / "c1.csv").read_text())

    def test_paired_kinds_keep_short_query_tail_regression_visible(self):
        """A total throughput gain must retain slower short-query tails in each paired ratio."""
        measurements = []
        for baseline_scale in (1, 4):
            baseline = {metric: baseline_scale for metric in SCREEN.KIND_METRICS}
            fast = {**baseline, "qps": baseline_scale * 2}
            slow_tail = {**baseline, "p95_ms": baseline_scale * 3,
                         "p99_ms": baseline_scale * 5, "max_ms": baseline_scale * 7}
            measurements.append({
                "A": {"8": {**baseline, "cpu_ms_per_query": 1, "query_kinds": {"0": baseline, "2": baseline}}},
                "B": {"8": {**fast, "cpu_ms_per_query": 1, "query_kinds": {"0": slow_tail, "2": fast}}},
            })
        ratios = SCREEN.paired_ratios(measurements, [8])["8"]
        self.assertEqual({"pairs": [2, 2], "median": 2}, ratios["aggregate"]["qps"])
        self.assertEqual({"pairs": [5, 5], "median": 5}, ratios["query_kinds"]["0"]["p99_ms"])
        self.assertEqual(7, ratios["query_kinds"]["0"]["max_ms"]["median"])
        del measurements[1]["B"]["8"]["query_kinds"]["2"]
        with self.assertRaisesRegex(ValueError, "Query kinds differ"):
            SCREEN.paired_ratios(measurements, [8])

    def test_trial_failure_keeps_optional_snapshots_and_existing_cleanup(self):
        """Per-trial metadata uses the created directory, retains flags and survives a failed Maven child."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = root / "source"
            source.mkdir()
            output = root / "trial"
            snapshots = []

            def snapshot(path, filesystem):
                self.assertTrue(output.is_dir())
                self.assertFalse((output / "resources.csv").exists())
                self.assertEqual(output, filesystem)
                path.write_text("optional snapshot")
                snapshots.append(path.name)
                return True

            process = mock.Mock()
            process.poll.return_value = 7
            process.wait.return_value = 7
            with mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": snapshot}), \
                    mock.patch.object(SCREEN.subprocess, "Popen", return_value=process) as popen, \
                    mock.patch.object(SCREEN.subprocess, "run", return_value=subprocess.CompletedProcess([], 0, "state", "")) as run:
                with self.assertRaisesRegex(RuntimeError, "failed"):
                    SCREEN.run_container("owned-container", source, output, root / "data", root / "cache",
                                         ["test", "-Dperf.output=/output"], "pinned", "0-3", ["-Dperf.producingStreams=2"])
            command = popen.call_args.args[0]
            child = command[command.index("benchmark-trial") + 1:]
            self.assertEqual(["mvn", "--settings", "/ci-maven-settings.xml", "-B", "-ntp",
                              "-Dmaven.repo.local=/maven-cache", "-pl", "flight-server", "-am",
                              "test", "-Dperf.output=/output", "-Dperf.producingStreams=2"], child)
            self.assertEqual(["system-host-before.json", "system-host-after.json"], snapshots)
            self.assertTrue((output / "maven.log").exists())
            self.assertTrue((output / "container-state.txt").exists())
            self.assertEqual(["docker", "rm", "-f", "owned-container"], run.call_args.args[0])

    def test_both_roles_use_retained_read_only_controller_settings(self):
        """Both source roles share repository settings without relabeling existing cache origins."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            cache = root / "cache"
            cache.mkdir()
            origin = cache / "_remote.repositories"
            origin.write_text("retained.jar>central=\n")
            expected = Path(SCREEN.__file__).with_name("maven-central-cache.xml").read_bytes()
            retained = []
            for role in ("A", "B"):
                source = root / ("source-" + role)
                conflicting = source / "tools/ci/maven-central-cache.xml"
                conflicting.parent.mkdir(parents=True)
                conflicting.write_text("<settings><offline>true</offline></settings>")
                output = root / ("trial-" + role)
                process = mock.Mock()
                process.poll.return_value = process.wait.return_value = 0
                with mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": lambda *args: None}), \
                        mock.patch.object(SCREEN.subprocess, "Popen", return_value=process) as popen, \
                        mock.patch.object(SCREEN.subprocess, "run", return_value=
                                          subprocess.CompletedProcess([], 0, "state", "")):
                    SCREEN.run_container("owned-" + role, source, output, root / "data", cache,
                                         ["test"], "pinned", "0-3", [])
                command = popen.call_args.args[0]
                self.assertIn(str(Path(SCREEN.__file__).with_name("maven-central-cache.xml").resolve())
                              + ":/ci-maven-settings.xml:ro", command)
                child = command[command.index("benchmark-trial") + 1:]
                self.assertEqual(["mvn", "--settings", "/ci-maven-settings.xml"], child[:3])
                self.assertNotIn("-U", child)
                retained.append((output / "maven-central-cache.xml").read_bytes())
            self.assertEqual([expected, expected], retained)
            self.assertEqual("retained.jar>central=\n", origin.read_text())

    def test_controller_settings_cannot_overlap_writable_source(self):
        """A writable alias to the active settings is refused before a guest starts."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source = Path(SCREEN.__file__).resolve().parents[2]
            with mock.patch.object(SCREEN.subprocess, "Popen") as popen:
                with self.assertRaisesRegex(ValueError, "overlap a writable guest mount"):
                    SCREEN.run_container("owned", source, root / "output", root / "data",
                                         root / "cache", ["test"], "pinned", "0-3", [])
                popen.assert_not_called()

    def test_main_passes_same_workload_to_both_sides(self):
        """The actual measurement plan shares the workload while limiting variant properties to B."""
        trials, checks, metadata = self.shared_plan({})
        self.assertEqual([], checks)
        self.assertEqual({"mode": "legacy", "configured_seconds": 0,
                          "steps": [{"label": "warmup-c8", "clients": 8, "seconds": 5}]}, metadata["warmup_plan"])
        for args in trials:
            self.assertFalse(any(value.startswith("-Dperf.warmup") for value in args[5]))

    def test_main_passes_and_verifies_custom_warmup_on_both_sides_and_preflight(self):
        """Warmup is common, verified for each actual attempt and cannot become a B-only workload change."""
        trials, checks, metadata = self.shared_plan({"SCREEN_WARMUP_MODE": "per-step", "SCREEN_WARMUP_SECONDS": "7"})
        self.assertEqual(5, len(checks))
        self.assertEqual([("preflight", 3, [1], 7, "per-step"), ("r1-A", 15, [1], 7, "per-step"),
                          ("r1-B", 15, [1], 7, "per-step"), ("r2-B", 15, [1], 7, "per-step"),
                          ("r2-A", 15, [1], 7, "per-step")], checks)
        self.assertEqual({"mode": "per-step", "configured_seconds": 7,
                          "steps": [{"label": "warmup-step-1-c1", "clients": 1, "seconds": 7}]},
                         metadata["warmup_plan"])
        for args in trials:
            self.assertEqual(1, args[5].count("-Dperf.warmupSeconds=7"))
            self.assertEqual(1, args[5].count("-Dperf.warmupMode=per-step"))

    def shared_plan(self, warmup_environment):
        """Exercise the actual runner plan with mocked containers and optional warmup controls."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            for side in ("baseline", "candidate"):
                harness = root / side / SCREEN.HARNESS
                harness.mkdir(parents=True)
                for filename in ("SmallQueryThroughputPerfTest.java", "PerfRunArtifacts.java"):
                    (harness / filename).write_text("test harness perf.warmupMode")
            summary = {"1": {**dict.fromkeys(SCREEN.KIND_METRICS, 1), "cpu_ms_per_query": 1,
                             "query_kinds": {"0": {**dict.fromkeys(SCREEN.KIND_METRICS, 1),
                                                   "sample_fraction": 1}}}}
            environment = {"SCREEN_ROUNDS": "2", "SCREEN_CLIENTS": "1", "SCREEN_HEAVY_EVERY": "8",
                           "SCREEN_VARIANT_OPTIONS": "-Dperf.producingStreams=2", **warmup_environment}
            arguments = ["screen", "--baseline", str(root / "baseline"), "--candidate", str(root / "candidate"),
                         "--output", str(root / "output")]
            with mock.patch.dict(SCREEN.os.environ, environment, clear=True), \
                    mock.patch("sys.argv", arguments), \
                    mock.patch.object(SCREEN.os, "sched_getaffinity", return_value={0, 1, 2, 3}), \
                    mock.patch.object(SCREEN.Path, "home", return_value=root), \
                    mock.patch.object(SCREEN.subprocess, "check_output", return_value="test-commit"), \
                    mock.patch.object(SCREEN, "command_log", side_effect=lambda command, path: path.write_text("")), \
                    mock.patch.object(SCREEN, "run_container") as runner, \
                    mock.patch.object(SCREEN, "verify_warmup_plan") as verify_plan, \
                    mock.patch.object(SCREEN, "summary_of", return_value=(summary, {(1,): ("answer",)})):
                SCREEN.main()
            trials = [call.args for call in runner.call_args_list if "-Dperf.heavyEvery=8" in call.args[5]]
            self.assertEqual(["preflight", "r1-A", "r1-B", "r2-B", "r2-A"], [args[2].name for args in trials])
            for args in trials:
                self.assertEqual(1, args[5].count("-Dperf.heavyEvery=8"))
                self.assertEqual(["-Dperf.producingStreams=2"] if args[2].name.endswith("-B") else [], args[8])
            self.assertTrue((root / "output/paired-ratios.json").is_file())
            self.assertNotIn("Native payloads", (root / "output/summary.md").read_text())
            checks = [(call.args[0].name, *call.args[1:]) for call in verify_plan.call_args_list]
            return trials, checks, json.loads((root / "output/screen.json").read_text())


if __name__ == "__main__":
    unittest.main()
