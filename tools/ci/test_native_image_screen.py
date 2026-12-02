"""Check the prepared-image bridge without Docker, Java, Maven or native execution."""

import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest import mock
import zipfile


SPEC = importlib.util.spec_from_file_location("bridge", Path(__file__).with_name("native-image-screen.py"))
BRIDGE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BRIDGE)
SCREEN = BRIDGE.SCREEN
IMAGE_ID = "sha256:" + "a" * 64


class PreparedScreenTest(unittest.TestCase):
    """Keep old execution unchanged and reject unverified prepared timing paths."""

    def test_candidate_choice_preserves_default_and_only_selects_verified_jar_and_label(self):
        proof = Path("/task/proof")
        original = dict(BRIDGE.PROFILE)
        default_jar, default_profile = BRIDGE.candidate_settings(proof)
        self.assertEqual(proof / "gcc/duckdb_jdbc.jar", default_jar)
        self.assertEqual(original, default_profile)
        clang_jar, clang_profile = BRIDGE.candidate_settings(proof, "clang")
        self.assertEqual(proof / "clang/duckdb_jdbc.jar", clang_jar)
        self.assertEqual("stock-vs-clang-whole-jar", clang_profile["SCREEN_VARIANT_NAME"])
        self.assertEqual(["SCREEN_VARIANT_NAME"], [key for key in original if original[key] != clang_profile[key]])
        self.assertEqual(original, BRIDGE.PROFILE)
        for invalid in ("stock", "GCC", "../clang", "gcc -Doption=true", ""):
            with self.subTest(candidate=invalid), self.assertRaises(ValueError):
                BRIDGE.candidate_settings(proof, invalid)

    def test_invalid_cli_candidate_is_refused_before_source_or_docker_access(self):
        with mock.patch.object(sys, "argv", ["bridge", "--native-controls", "/unused", "--output", "/unused",
                                             "--candidate-variant", "arbitrary"]), \
                mock.patch.object(BRIDGE, "source_identity") as source, \
                mock.patch.object(BRIDGE.subprocess, "run") as run, \
                mock.patch.object(BRIDGE.subprocess, "Popen") as popen, mock.patch.object(sys, "stderr"):
            with self.assertRaises(SystemExit) as caught:
                BRIDGE.main()
            self.assertEqual(2, caught.exception.code)
            source.assert_not_called()
            run.assert_not_called()
            popen.assert_not_called()

    def test_confirmation_is_frozen_and_its_trial_bounds_match_the_selected_workload(self):
        screen, confirmation = BRIDGE.profile_settings(), BRIDGE.profile_settings("confirmation")
        self.assertEqual(BRIDGE.PROFILE, screen)
        changed = {key: value for key, value in confirmation.items() if screen[key] != value}
        self.assertEqual({"SCREEN_ROUNDS": "3", "SCREEN_SECONDS": "15", "SCREEN_CLIENTS": "8,32"}, changed)
        confirmation["SCREEN_SECONDS"] = "99"
        self.assertEqual("15", BRIDGE.profile_settings("confirmation")["SCREEN_SECONDS"])
        confirmation = BRIDGE.profile_settings("confirmation")
        self.assertEqual(1486, SCREEN.planned_measurement_seconds(3, 15, [8, 32], 3, "per-step")
                         + 7 * SCREEN.NATIVE_IDENTITY_SECONDS + 60)
        self.assertLessEqual(1486, SCREEN.PLANNED_WORK_LIMIT_SECONDS)
        for profile, ranked_bound in ((screen, 283), (confirmation, 220)):
            self.assertEqual(ranked_bound, BRIDGE.trial_timeout(profile, "r1-A"))
            self.assertEqual(ranked_bound, BRIDGE.trial_timeout(profile, "r3-B"))
            for name in ("preflight", "native-preflight-B"):
                self.assertEqual(130, BRIDGE.trial_timeout(profile, name))
            self.assertEqual(600, BRIDGE.trial_timeout(profile, "build-A"))
            self.assertEqual(600, BRIDGE.trial_timeout(profile, "build-B"))
        for invalid in ("full", "Confirmation", "", "../screen"):
            with self.subTest(profile=invalid), self.assertRaises(ValueError):
                BRIDGE.profile_settings(invalid)

    def test_invalid_cli_profile_is_refused_before_source_or_docker_access(self):
        with mock.patch.object(sys, "argv", ["bridge", "--native-controls", "/unused", "--output", "/unused",
                                             "--profile", "arbitrary"]), \
                mock.patch.object(BRIDGE, "source_identity") as source, \
                mock.patch.object(BRIDGE.subprocess, "run") as run, \
                mock.patch.object(BRIDGE.subprocess, "Popen") as popen, mock.patch.object(sys, "stderr"):
            with self.assertRaises(SystemExit) as caught:
                BRIDGE.main()
            self.assertEqual(2, caught.exception.code)
            source.assert_not_called()
            run.assert_not_called()
            popen.assert_not_called()

    def test_confirmation_budget_inherits_checks_and_agrees_with_workflow_deadlines(self):
        class PinnedBudget:
            def __init__(self, seconds, output):
                self.legacy = (seconds, output)

            def timeout(self, maximum, label):
                return min(maximum, self.deadline - BRIDGE.time.monotonic() - 12)

            def check(self, label):
                if BRIDGE.time.monotonic() >= self.deadline:
                    raise TimeoutError(label)

        saved = {}
        native = {"SMOKE": {"WorkBudget": PinnedBudget},
                  "BUILD": {"save": lambda path, value: saved.update({path.name: value})}}
        output = Path("/task/output")
        screen = BRIDGE.work_budget(native, output)
        self.assertIs(type(screen), PinnedBudget)
        self.assertEqual((1320, output), screen.legacy)
        self.assertFalse(saved)
        with mock.patch.object(BRIDGE.time, "monotonic", return_value=100):
            confirmation = BRIDGE.work_budget(native, output, "confirmation")
            self.assertEqual((100, 3400, output), (confirmation.started, confirmation.deadline, confirmation.evidence))
            self.assertEqual(600, confirmation.timeout(600, "build"))
            confirmation.check("before")
        self.assertIs(type(confirmation).timeout, PinnedBudget.timeout)
        self.assertIs(type(confirmation).check, PinnedBudget.check)
        self.assertEqual({"work_seconds": 3300, "step_seconds": 3480, "finalization_reserve_seconds": 180,
                          "process_stop_reserve_seconds": 12}, saved["work-budget.json"])
        with mock.patch.object(BRIDGE.time, "monotonic", return_value=3390):
            self.assertEqual(-2, confirmation.timeout(600, "deadline"))
        with mock.patch.object(BRIDGE.time, "monotonic", return_value=3400), self.assertRaises(TimeoutError):
            confirmation.check("expired")
        workflow = (Path(__file__).parents[2] / ".github/workflows/native-image-screen.yml").read_text()
        self.assertIn("timeout-minutes: ${{ inputs.profile == 'confirmation' && 75 || 40 }}", workflow)
        self.assertIn("timeout-minutes: ${{ inputs.profile == 'confirmation' && 58 || 25 }}", workflow)
        self.assertEqual({"work_seconds": 1320, "step_seconds": 1500}, BRIDGE.PROFILE_LIMITS["screen"])
        self.assertEqual(58 * 60, BRIDGE.PROFILE_LIMITS["confirmation"]["step_seconds"])
        self.assertGreaterEqual(3300 - (2 * 600 + 1486), 600)

    def test_selected_profile_flows_to_executor_and_success_or_failure_metadata(self):
        for name, variant, failing in (("screen", "gcc", False), ("confirmation", "clang", False),
                                       ("confirmation", "clang", True)):
            with self.subTest(profile=name, failing=failing), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                output, proof = root / "output", root / "proof"
                native = {"IMAGE_ID": IMAGE_ID, "CLASSIC": {"guard": mock.Mock()}, "load_image": mock.Mock(),
                          "BUILD": {"save": lambda path, value: path.write_text(json.dumps(value)), "seal": mock.Mock()}}
                argv = ["bridge", "--native-controls", str(root / "controls"), "--output", str(output),
                        "--work", str(root / "work"), "--baseline", str(root / "baseline"),
                        "--candidate", str(root / "candidate"), "--candidate-variant", variant]
                if name != "screen":
                    argv += ["--profile", name]
                with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, {}, clear=True), \
                        mock.patch.object(BRIDGE, "source_identity"), \
                        mock.patch.object(BRIDGE.runpy, "run_path", return_value=native), \
                        mock.patch.object(BRIDGE, "work_budget") as budget, \
                        mock.patch.object(BRIDGE, "fetch_proof", return_value=(proof, root / "prepared", "image")), \
                        mock.patch.object(BRIDGE, "verify_correctness"), \
                        mock.patch.object(SCREEN, "main", side_effect=ValueError("synthetic failure") if failing else None) as run:
                    if failing:
                        with self.assertRaisesRegex(ValueError, "synthetic failure"):
                            BRIDGE.main()
                    else:
                        BRIDGE.main()
                    selected = BRIDGE.candidate_settings(proof, variant, name)[1]
                    self.assertEqual(selected, run.call_args.kwargs["prepared_executor"].profile)
                    self.assertEqual(selected, {key: os.environ[key] for key in selected})
                    self.assertIn(str(proof / "stock/duckdb_jdbc.jar"), sys.argv)
                    self.assertIn(str(proof / variant / "duckdb_jdbc.jar"), sys.argv)
                    budget.assert_called_once_with(native, output, name)
                metadata = json.loads((output / ("failure.json" if failing else "result.json")).read_text())
                self.assertEqual((name, variant, "stock", selected),
                                 (metadata["profile_name"], metadata["candidate_variant"], metadata["baseline_variant"], metadata["profile"]))

    def test_correctness_projection_recreates_only_generated_verdicts_and_rejects_changed_outcomes(self):
        """Real exclusive writes must succeed without touching original verdicts or losing raw observations."""
        for mismatch in (None, "verified.json", "upstream-verified.json"):
            with self.subTest(mismatch=mismatch), tempfile.TemporaryDirectory() as directory:
                base = Path(directory)
                original, output, projection = base / "original", base / "output", base / "replay"
                (original / "common").mkdir(parents=True)
                output.mkdir()
                (original / "common/fixture.parquet").write_bytes(b"corpus")
                variants = ("gcc", "stock", "clang")
                runtime = {"runtime_roles": {"libstdcxx": {"sha256": BRIDGE.RUNTIME_SHA}}}
                result = {"ok": True, "mode": "same-prepared-image-native-correctness", "image_id": IMAGE_ID,
                          "image_archive_sha256": "a" * 64, "variants": list(variants), "engine_rebuilt": False,
                          "image_rebuilt": False, "benchmark_run": False, "runtimes": dict.fromkeys(variants, runtime),
                          "corpus_sha256": hashlib.sha256(b"corpus").hexdigest()}
                (original / "result.json").write_text(json.dumps(result))
                (original / "input-contract-verified.json").write_text(json.dumps({"ok": True, "engine_rebuilt": False,
                     "source_archive_sha256": "source", "binaries": {}, "manifests": {"SHA256SUMS": 182, "RAW-SHA256SUMS": 180}}))
                verdicts = {"verified.json": {"ok": True, "smoke_slots": ["all-existing-slots"]},
                            "upstream-verified.json": {"ok": True, "tests": ["all-existing-upstream-tests"]}}
                for variant in variants:
                    smoke = original / variant / "smoke"
                    smoke.mkdir(parents=True)
                    for name, value in verdicts.items():
                        (smoke / name).write_text(json.dumps(value))
                        (smoke / name).chmod(0o444)
                    nested = original / variant / "unrelated/smoke"
                    nested.mkdir(parents=True)
                    for name in verdicts:
                        (nested / name).write_text("unrelated original")
                    (smoke / "raw-observation.json").write_text('{"original":"raw"}')
                    (original / variant / "cleanup-complete.json").write_text(json.dumps(
                        {"stopped": True, "removed": True, "exit_code": 0, "oom_killed": False}))
                before = {str(path.relative_to(original)): path.read_bytes() for path in original.rglob("*") if path.is_file()}
                calls = []

                def verify(folder):
                    calls.append(folder.name)
                    self.assertEqual('{"original":"raw"}', (folder / "smoke/raw-observation.json").read_text())
                    for name in verdicts:
                        self.assertEqual("unrelated original", (folder / "unrelated/smoke" / name).read_text())
                    for name, value in verdicts.items():
                        generated = {**value, "changed": True} if name == mismatch else value
                        with (folder / "smoke" / name).open("x") as stream:
                            json.dump(generated, stream)

                def save(path, value):
                    with path.open("x") as stream:
                        json.dump(value, stream)

                entries = {"class" + str(index): "hash" for index in range(91)}
                native = {"verify_final_manifest": mock.Mock(), "IMAGE_ID": IMAGE_ID, "IMAGE_TAR_SHA": "a" * 64,
                          "VARIANTS": variants, "CONTROL_FILES": (), "verify_runtime": mock.Mock(return_value=runtime),
                          "BUILD": {"verify_smoke": verify, "digest": lambda path: hashlib.sha256(path.read_bytes()).hexdigest(), "save": save},
                          "SMOKE": {"SOURCE_SHA": "source", "BINARIES": {}, "jar_inventory": mock.Mock(return_value={
                              "classes": {"entries": dict.fromkeys(variants, entries)}})}}
                if mismatch:
                    with self.assertRaisesRegex(ValueError, "Regenerated correctness verdict differs"):
                        BRIDGE.verify_correctness(original, base / "prepared", native, base / "controls", projection, output)
                    self.assertFalse((output / "correctness-gate.json").exists())
                else:
                    BRIDGE.verify_correctness(original, base / "prepared", native, base / "controls", projection, output)
                    self.assertEqual(list(variants), calls)
                    self.assertTrue((output / "correctness-gate.json").is_file())
                    for name in verdicts:
                        self.assertNotEqual((original / "gcc/smoke" / name).stat().st_ino,
                                            (projection / "gcc/smoke" / name).stat().st_ino)
                after = {str(path.relative_to(original)): path.read_bytes() for path in original.rglob("*") if path.is_file()}
                self.assertEqual(before, after)

    def test_prepared_cli_fails_closed_before_commands_when_context_is_missing(self):
        cases = ({}, {"prepared_executor": mock.Mock()},
                 {"prepared_executor": mock.Mock(), "expected_native_runtime": "b" * 64},
                 {"prepared_executor": mock.Mock(), "prepared_cache": Path("/task/cache")})
        for kwargs in cases:
            with self.subTest(kwargs=list(kwargs)), mock.patch.object(sys, "argv", ["screen", "--baseline", "a", "--candidate", "b",
                     "--output", "out", "--prepared-image-id", IMAGE_ID]), \
                    mock.patch.object(SCREEN.subprocess, "run") as run, mock.patch.object(SCREEN.subprocess, "Popen") as popen:
                with self.assertRaises(ValueError):
                    SCREEN.main(**kwargs)
                run.assert_not_called()
                popen.assert_not_called()
        self.assertEqual("maven:3.9-eclipse-temurin-21", SCREEN.IMAGE)

    def test_prepared_command_uses_exact_image_and_callback_without_legacy_cleanup(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            executor = mock.Mock()
            with mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": mock.Mock()}), \
                    mock.patch.object(SCREEN.subprocess, "Popen") as popen, mock.patch.object(SCREEN.subprocess, "run") as run:
                SCREEN.run_container("task", root, root / "out", root / "data", root / "cache", ["test"], "pinned", "0,1,2,3", [],
                                     image_id=IMAGE_ID, container_executor=executor)
                popen.assert_not_called()
                run.assert_not_called()
                command = executor.call_args.args[0]
                self.assertIn("--pull=never", command)
                self.assertIn(IMAGE_ID, command)
                self.assertNotIn(SCREEN.IMAGE, command)
                self.assertEqual("test", command[-1])

    def test_first_a_preflight_receives_expected_runtime_before_any_timing(self):
        class FirstPreflight(Exception):
            pass
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            jar = root / "native.jar"
            with zipfile.ZipFile(jar, "w") as archive:
                archive.writestr("org/duckdb/DuckDBDriver.class", b"driver")
                archive.writestr(SCREEN.NATIVE_MEMBER, b"native")
            for name in ("a", "b"):
                harness = root / name / SCREEN.HARNESS
                harness.mkdir(parents=True)
                (harness / "SmallQueryThroughputPerfTest.java").write_text("NativeJarIdentity.verifyIfRequested() perf.warmupMode")
                (harness / "PerfRunArtifacts.java").write_text("collector")
                (harness / "NativeJarIdentity.java").write_text("identity")
            calls, commands = [], []

            def execute(argv, folder, source):
                calls.append(folder.name)
                if folder.name == "preflight":
                    self.assertIn("-Dperf.nativeRuntimeSha256=" + BRIDGE.RUNTIME_SHA, argv)
                    raise FirstPreflight()

            def command_log(argv, path):
                commands.append(argv)
                path.write_text(IMAGE_ID + " []\n" if path.name == "image-identity.txt" else "public metadata")

            argv = ["screen", "--baseline", str(root / "a"), "--candidate", str(root / "b"), "--output", str(root / "out"),
                    "--baseline-native-jar", str(jar), "--candidate-native-jar", str(jar), "--prepared-image-id", IMAGE_ID]
            with mock.patch.object(sys, "argv", argv), mock.patch.dict(os.environ, BRIDGE.PROFILE), \
                    mock.patch.object(SCREEN, "prepare_native_jars", side_effect=lambda values, output: values), \
                    mock.patch.object(SCREEN, "verify_common_native_classes"), mock.patch.object(SCREEN, "command_log", side_effect=command_log), \
                    mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": mock.Mock()}), \
                    mock.patch.object(SCREEN.subprocess, "check_output", side_effect=lambda argv, **kwargs:
                                      BRIDGE.SERVER_SOURCE if "rev-parse" in argv else ""), \
                    mock.patch.object(SCREEN.os, "sched_getaffinity", return_value={0, 1, 2, 3}):
                with self.assertRaises(FirstPreflight):
                    SCREEN.main(prepared_executor=execute, expected_native_runtime=BRIDGE.RUNTIME_SHA, prepared_cache=root / "private-cache")
            self.assertEqual(["build-A", "build-B", "preflight"], calls)
            self.assertFalse(any(argv[:2] == ["docker", "pull"] or argv[:2] == ["docker", "run"] for argv in commands))

    def test_successful_correctness_metadata_and_fixed_profile_are_required(self):
        run = {"id": BRIDGE.NATIVE_RUN, "head_sha": BRIDGE.CONTROLS_SOURCE, "run_attempt": 1,
               "event": "workflow_dispatch", "status": "completed", "conclusion": "success"}
        artifact = {"id": BRIDGE.NATIVE_ARTIFACT, "workflow_run": {"id": BRIDGE.NATIVE_RUN, "head_sha": BRIDGE.CONTROLS_SOURCE},
                    "expired": False, "digest": "sha256:" + BRIDGE.NATIVE_SHA, "size_in_bytes": BRIDGE.NATIVE_BYTES,
                    "name": "native-image-smoke-46785896002-1"}
        BRIDGE.verify_native_metadata(run, artifact)
        for field, value in (("head_sha", "other"), ("run_attempt", 2), ("conclusion", "failure")):
            with self.subTest(field=field), self.assertRaises(ValueError):
                BRIDGE.verify_native_metadata({**run, field: value}, artifact)
        for field, value in (("digest", "other"), ("expired", True), ("size_in_bytes", 1)):
            with self.subTest(field=field), self.assertRaises(ValueError):
                BRIDGE.verify_native_metadata(run, {**artifact, field: value})
        self.assertEqual(("1", "10", "1,8,32", "4", "3", "per-step", ""), tuple(BRIDGE.PROFILE[key] for key in
                         ("SCREEN_ROUNDS", "SCREEN_SECONDS", "SCREEN_CLIENTS", "SCREEN_HEAVY_EVERY", "SCREEN_WARMUP_SECONDS",
                          "SCREEN_WARMUP_MODE", "SCREEN_VARIANT_OPTIONS")))

    def resource_files(self, folder, mutation=None):
        """Represent actual framed pinned performance cgroup reads, not compiler smoke limits."""
        fields = {"cpu.stat": "usage_usec 10\nuser_usec 5\nsystem_usec 5", "cpu.max": "max 100000",
                  "cpuset.cpus.effective": "0-3", "memory.current": "100", "memory.peak": "200",
                  "memory.max": str(8 * 1024**3), "memory.swap.max": "0",
                  "memory.events": "oom 0\noom_kill 0\noom_group_kill 0", "pids.max": "1024", "io.stat": ""}
        if mutation == "smoke-envelope":
            fields["memory.max"] = str(10 * 1024**3)
        elif mutation == "swap":
            fields["memory.swap.max"] = "max"
        elif mutation == "oom":
            fields["memory.events"] = "oom 1\noom_kill 0\noom_group_kill 0"
        elif mutation == "cpuset":
            fields["cpuset.cpus.effective"] = "0-1"
        for edge in ("before", "after"):
            text = ""
            for path in BRIDGE.CGROUP_FILES:
                code = 1 if mutation == "missing-read" and path.endswith("memory.peak") else 0
                text += "@@FILE " + path + "\n" + fields[Path(path).name] + "\n@@STATUS " + path + " " + str(code) + "\n"
            (folder / ("system-container-" + edge + ".txt")).write_text(text)

    def test_performance_envelope_and_zero_oom_cannot_be_substituted_by_smoke_success(self):
        for mutation in (None, "smoke-envelope", "swap", "oom", "cpuset", "missing-read"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                folder = Path(directory)
                self.resource_files(folder, mutation)
                if mutation:
                    with self.assertRaises(ValueError):
                        BRIDGE.verify_resource_frames(folder, "0,1,2,3")
                else:
                    BRIDGE.verify_resource_frames(folder, "0,1,2,3")

    def test_trial_timeout_retains_legacy_evidence_and_attempts_owned_cleanup_if_client_stop_fails(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            source, output = root / "source", root / "trial"
            reports = source / "flight-server/target/surefire-reports"
            reports.mkdir(parents=True)
            (reports / "TEST-SmallQueryThroughputPerfTest.xml").write_text("report")
            (root / "passwd").write_text("synthetic")
            output.mkdir()
            process = mock.Mock()
            process.poll.return_value = None
            native = {"IMAGE_ID": IMAGE_ID, "BUILD": {"save": lambda path, value: path.write_text(json.dumps(value)),
                      "stop_process": mock.Mock(side_effect=RuntimeError("synthetic client-stop failure"))},
                      "command": mock.Mock(), "check_owned": mock.Mock(return_value="b" * 64), "cleanup_container": mock.Mock()}
            native["inspect"] = mock.Mock(return_value={"HostConfig": {"Memory": 8 * 1024**3, "MemorySwap": 8 * 1024**3,
                                            "PidsLimit": 1024, "NanoCpus": 0, "CpusetCpus": "0,1,2,3", "Binds": []}})
            argv = ["docker", "run", "--pull=never", "--name", "old", "--cpuset-cpus=0,1,2,3", IMAGE_ID,
                    *SCREEN.SYSTEM["wrapped_trial"](["mvn", "test"])]
            budget = mock.Mock()
            budget.timeout.return_value = 0
            with mock.patch.object(BRIDGE.subprocess, "Popen", return_value=process), \
                    mock.patch.dict(SCREEN.SYSTEM, {"save_host_snapshot": mock.Mock()}), \
                    self.assertRaisesRegex(ValueError, "deadline expired"):
                BRIDGE.PreparedExecutor(native, budget)(argv, output, source)
            native["cleanup_container"].assert_called_once()
            self.assertTrue((output / "owned-container-id.json").is_file())
            self.assertTrue((output / "client-stop-failure.json").is_file())
            self.assertTrue((output / "TEST-SmallQueryThroughputPerfTest.xml").is_file())
            self.assertTrue((output / "warnings-errors.log").is_file())
            self.assertTrue((output / "cgroup.jsonl").is_file())

    def test_always_finalizer_recovers_only_recorded_unfinished_trials(self):
        with tempfile.TemporaryDirectory() as directory:
            output = Path(directory)
            folder = output / "screen/preflight"
            folder.mkdir(parents=True)
            owned = {"name": "native-image-smoke-" + "a" * 32, "nonce": "a" * 32, "id": "b" * 64}
            (folder / "owned-container.json").write_text(json.dumps(owned))
            (folder / "cleanup-inspect.log").write_text("original partial")
            native = {"cleanup_container": mock.Mock(), "BUILD": {"save": mock.Mock()}, "SMOKE": {"finalize": mock.Mock()}}
            BRIDGE.finalize(output, native, "cancelled")
            args = native["cleanup_container"].call_args.args
            self.assertEqual((folder, owned), args[:2])
            self.assertTrue(args[2].startswith("workflow-cleanup-"))
            self.assertEqual("original partial", (folder / "cleanup-inspect.log").read_text())
            native["SMOKE"]["finalize"].assert_called_once_with(output, "cancelled")


if __name__ == "__main__":
    unittest.main()
