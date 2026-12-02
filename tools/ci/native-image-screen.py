#!/usr/bin/env python3
"""Gate frozen whole-JAR distribution comparisons on immutable exact-image correctness."""

import argparse
import hashlib
import importlib.util
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import subprocess
import sys
import time
import uuid
import zipfile


HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("prepared_screen", HERE / "optimization-screen.py")
SCREEN = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SCREEN)
CONTROLS_SOURCE = "152c5d0309cf12408192c1042cb25145e885fb8d"
SERVER_SOURCE = "fcb8fd28b8a8e532371246fe3adaa19f29a93363"
NATIVE_RUN = 46785896002
NATIVE_ARTIFACT = 15559935577
NATIVE_SHA = "18caad14ac3292a28ff21e182a04a8d4dcb351ab8702039071332392aa060245"
NATIVE_BYTES = 219492890
RUNTIME_SHA = "1fd75fe70354a416d75aef22bcae68c47bd25d20e2d0568c30b1a9838cf62f11"
PROFILE = {"SCREEN_ROUNDS": "1", "SCREEN_SECONDS": "10", "SCREEN_CLIENTS": "1,8,32",
           "SCREEN_HEAVY_EVERY": "4", "SCREEN_WARMUP_MODE": "per-step", "SCREEN_WARMUP_SECONDS": "3",
           "SCREEN_CPU_MODE": "pinned", "SCREEN_VARIANT_NAME": "stock-vs-gcc-whole-jar", "SCREEN_VARIANT_OPTIONS": ""}
PROFILES = {"screen": PROFILE, "confirmation": {**PROFILE, "SCREEN_ROUNDS": "3", "SCREEN_SECONDS": "15",
                                                "SCREEN_CLIENTS": "8,32"}}
PROFILE_LIMITS = {"screen": {"work_seconds": 1320, "step_seconds": 1500},
                  "confirmation": {"work_seconds": 3300, "step_seconds": 3480}}
CGROUP_FILES = tuple("/sys/fs/cgroup/" + name for name in
                     ("cpu.stat", "cpu.max", "cpuset.cpus.effective", "memory.current", "memory.peak", "memory.max",
                      "memory.swap.max", "memory.events", "pids.max", "io.stat"))


def require(value, message):
    """Fail closed before timing when identity, correctness or owned cleanup is incomplete."""
    if not value:
        raise ValueError(message)


def read(path):
    """Read retained public structured evidence."""
    return json.loads(path.read_text())


def profile_settings(name="screen"):
    """Return only a frozen preset without changing the historical screen defaults."""
    require(name in PROFILES, "Profile must be screen or confirmation")
    return dict(PROFILES[name])


def work_budget(native, output, profile_name="screen"):
    """Keep inherited deadline enforcement while recording the selected step's real cleanup reserve."""
    limits = PROFILE_LIMITS[profile_name]
    if profile_name == "screen":
        return native["SMOKE"]["WorkBudget"](limits["work_seconds"], output)

    class ConfirmationBudget(native["SMOKE"]["WorkBudget"]):
        """Use the pinned timeout/check implementation with an accurate confirmation deadline."""

        def __init__(self):
            """Record the fixed confirmation work allowance and its separate step reserve."""
            self.started = time.monotonic()
            self.deadline = self.started + limits["work_seconds"]
            self.evidence = output
            native["BUILD"]["save"](output / "work-budget.json", {**limits,
                                  "finalization_reserve_seconds": limits["step_seconds"] - limits["work_seconds"],
                                  "process_stop_reserve_seconds": 12})

    return ConfirmationBudget()


def trial_timeout(profile, folder_name):
    """Bound the selected frozen workload, retaining the existing build and preflight caps."""
    if folder_name.startswith("build-"):
        return 600
    preflight = folder_name in ("preflight", "native-preflight-B")
    seconds = 3 if preflight else int(profile["SCREEN_SECONDS"])
    clients = [1] if preflight else [int(value) for value in profile["SCREEN_CLIENTS"].split(",")]
    return SCREEN.trial_budget(seconds, clients, int(profile["SCREEN_WARMUP_SECONDS"]),
                               profile["SCREEN_WARMUP_MODE"], 24)["planned_work_seconds"] + SCREEN.NATIVE_IDENTITY_SECONDS


def candidate_settings(proof, variant="gcc", profile_name="screen"):
    """Select only one already-verified distribution, keeping every workload setting frozen."""
    require(variant in ("gcc", "clang"), "Candidate distribution must be gcc or clang")
    profile = {**profile_settings(profile_name), "SCREEN_VARIANT_NAME": "stock-vs-" + variant + "-whole-jar"}
    return proof / variant / "duckdb_jdbc.jar", profile


def source_identity(path, expected):
    """Require exact clean separately checked-out source without modifying it."""
    require(subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True, timeout=15).strip() == expected,
            "Pinned source checkout differs")
    require(not subprocess.check_output(["git", "-C", str(path), "status", "--porcelain"], text=True, timeout=15).strip(),
            "Pinned source checkout is not clean")


def verify_native_metadata(run, artifact):
    """Require the successful three-variant same-image correctness attempt and its exact original archive."""
    require(run["id"] == NATIVE_RUN and run["head_sha"] == CONTROLS_SOURCE and run["run_attempt"] == 1
            and run["event"] == "workflow_dispatch" and run["status"] == "completed" and run["conclusion"] == "success",
            "Unexpected same-image correctness run")
    require(artifact["id"] == NATIVE_ARTIFACT and artifact["workflow_run"]["id"] == NATIVE_RUN
            and artifact["workflow_run"]["head_sha"] == CONTROLS_SOURCE and artifact["expired"] is False
            and artifact["digest"] == "sha256:" + NATIVE_SHA and artifact["size_in_bytes"] == NATIVE_BYTES
            and artifact["name"] == "native-image-smoke-46785896002-1", "Unexpected same-image correctness artifact")


def verify_correctness(root, prepared, native, controls, projection, output):
    """Replay all existing data-only correctness/runtime gates, preserving immutable original proof files."""
    native["verify_final_manifest"](root)
    result = read(root / "result.json")
    require(result["ok"] is True and result["mode"] == "same-prepared-image-native-correctness"
            and result["image_id"] == native["IMAGE_ID"] and result["image_archive_sha256"] == native["IMAGE_TAR_SHA"]
            and result["variants"] == list(native["VARIANTS"]) and result["engine_rebuilt"] is False
            and result["image_rebuilt"] is False and result["benchmark_run"] is False, "Same-image correctness result differs")
    contract = read(root / "input-contract-verified.json")
    require(contract["ok"] is True and contract["engine_rebuilt"] is False
            and contract["source_archive_sha256"] == native["SMOKE"]["SOURCE_SHA"]
            and contract["binaries"] == native["SMOKE"]["BINARIES"]
            and contract["manifests"] == {"SHA256SUMS": 182, "RAW-SHA256SUMS": 180}, "Retained compiler contract differs")
    for name in native["CONTROL_FILES"]:
        require(native["BUILD"]["digest"](controls / "tools/ci" / name)
                == native["BUILD"]["digest"](root / "controls/tools/ci" / name), "Native control source differs")
    shutil.copytree(root / "common", projection / "common", copy_function=os.link)
    for variant in native["VARIANTS"]:
        shutil.copytree(root / variant, projection / variant, copy_function=os.link,
                        ignore=lambda folder, names: ["verified.json", "upstream-verified.json"]
                        if Path(folder) == root / variant / "smoke" else [])
        native["BUILD"]["verify_smoke"](projection / variant)
        for verdict in ("verified.json", "upstream-verified.json"):
            require(read(projection / variant / "smoke" / verdict) == read(root / variant / "smoke" / verdict),
                    "Regenerated correctness verdict differs: " + variant + "/" + verdict)
        actual = native["verify_runtime"](projection / variant, prepared / "preparation", variant)
        require(actual == result["runtimes"][variant] and actual["runtime_roles"]["libstdcxx"]["sha256"] == RUNTIME_SHA,
                "Guest correctness runtime does not match the prepared screening image")
        cleanup = read(root / variant / "cleanup-complete.json")
        require(cleanup["stopped"] is True and cleanup["removed"] is True and cleanup["exit_code"] == 0
                and cleanup["oom_killed"] is False, "Correctness guest cleanup was not successful")
    corpus = native["BUILD"]["digest"](root / "common/fixture.parquet")
    require(corpus == result["corpus_sha256"], "Correctness corpus differs")
    inventories = native["SMOKE"]["jar_inventory"](projection)
    classes = inventories["classes"]["entries"]
    require(len(classes["gcc"]) == 91 and classes["gcc"] == classes["stock"] == classes["clang"],
            "The reviewed 91 driver class entries differ")
    native["BUILD"]["save"](output / "correctness-gate.json", {"ok": True, "run": NATIVE_RUN, "artifact": NATIVE_ARTIFACT,
                            "artifact_sha256": NATIVE_SHA, "image_id": native["IMAGE_ID"], "mapped_libstdcxx_sha256": RUNTIME_SHA,
                            "variants": list(native["VARIANTS"]), "java_class_entries_identical": 91,
                            "scope": "Whole-JAR distribution screen; no compiler-only attribution or adoption"})


def cpu_ids(text):
    """Read Linux cpuset declarations without confusing quota with CPU affinity."""
    values = set()
    for part in text.strip().split(","):
        bounds = [int(value) for value in part.split("-")]
        require(len(bounds) in (1, 2) and min(bounds) >= 0, "Invalid CPU affinity")
        values.update(range(bounds[0], bounds[-1] + 1))
    return values


def verify_resource_frames(folder, cpuset):
    """Require actual four-CPU/8-GiB/no-swap/1024-pid frames and zero OOM before and after each guest."""
    snapshots = []
    for edge in ("before", "after"):
        text = (folder / ("system-container-" + edge + ".txt")).read_text()
        fields = {}
        for path in CGROUP_FILES:
            matches = re.findall(r"@@FILE " + re.escape(path) + r"\n(.*?)\n@@STATUS " + re.escape(path) + r" (\d+)(?:\n|$)", text, re.S)
            require(len(matches) == 1 and matches[0][1] == "0", "Required performance cgroup read failed")
            fields[Path(path).name] = matches[0][0].strip()
        require(int(fields["memory.max"]) == 8 * 1024**3 and fields["memory.swap.max"] == "0"
                and fields["pids.max"] == "1024" and cpu_ids(fields["cpuset.cpus.effective"]) == cpu_ids(cpuset)
                and len(cpu_ids(cpuset)) == 4, "Actual performance resource envelope differs")
        quota, period = fields["cpu.max"].split()
        require(quota == "max" and int(period) > 0, "Pinned trial unexpectedly uses a CPU quota")
        current, peak = int(fields["memory.current"]), int(fields["memory.peak"])
        require(0 <= current <= peak <= 8 * 1024**3, "Invalid performance memory counters")
        events = dict(row.split() for row in fields["memory.events"].splitlines())
        require(all(events.get(name) == "0" for name in ("oom", "oom_kill", "oom_group_kill")), "Performance cgroup OOM")
        cpu = dict((name, int(value)) for name, value in (row.split() for row in fields["cpu.stat"].splitlines()))
        require(all(cpu.get(name, -1) >= 0 for name in ("usage_usec", "user_usec", "system_usec")), "Missing performance CPU counters")
        snapshots.append(cpu)
    require(snapshots[1]["usage_usec"] >= snapshots[0]["usage_usec"], "Performance counter order differs")


class PreparedExecutor:
    """Bound the existing runner's exact commands and retain nonce/image-owned cleanup evidence."""

    def __init__(self, native, budget, profile=None):
        self.native, self.budget = native, budget
        self.profile = dict(PROFILE if profile is None else profile)

    def __call__(self, command, folder, source):
        """Replace only the execution boundary; retain the existing Maven/harness arguments and collectors."""
        require(command[:2] == ["docker", "run"] and "--pull=never" in command
                and self.native["IMAGE_ID"] in command, "Unverified prepared command")
        marker = command.index("benchmark-trial")
        require(command[marker - 3:marker - 1] == ["sh", "-c"], "Unexpected measurement wrapper")
        paths = (*SCREEN.SYSTEM["HOST_SNAPSHOT_FILES"], *SCREEN.SYSTEM["CGROUP_PRESSURE_FILES"], *CGROUP_FILES)
        create = command[:marker - 3] + SCREEN.SYSTEM["wrapped_trial"](command[marker + 1:], paths=paths)
        create[1] = "create"
        nonce = uuid.uuid4().hex
        owned = {"nonce": nonce, "name": "native-image-smoke-" + nonce}
        create[create.index("--name") + 1] = owned["name"]
        create[2:2] = ["--label", "research.native-image-smoke=" + nonce, "--pids-limit=1024"]
        self.native["BUILD"]["save"](folder / "owned-container.json", owned)
        process, state = None, None
        try:
            self.native["command"](create, folder, "prepared-create", 30, self.budget)
            actual = self.native["inspect"]("container", owned["name"], folder, "prepared-container", self.budget)
            owned["id"] = self.native["check_owned"](actual, owned)
            self.native["BUILD"]["save"](folder / "owned-container-id.json", owned)
            limits = actual["HostConfig"]
            cpuset = next(value.split("=", 1)[1] for value in create if value.startswith("--cpuset-cpus="))
            binds = [create[i + 1] for i, value in enumerate(create) if value == "-v"]
            require(limits["Memory"] == 8 * 1024**3 and limits["MemorySwap"] == 8 * 1024**3
                    and limits["PidsLimit"] == 1024 and limits["NanoCpus"] == 0
                    and limits["CpusetCpus"] == cpuset and len(cpu_ids(cpuset)) == 4
                    and sorted(limits["Binds"]) == sorted(binds) and not limits.get("Mounts")
                    and not limits.get("Privileged"), "Actual prepared performance container differs")
            bound = trial_timeout(self.profile, folder.name)
            deadline = time.monotonic() + self.budget.timeout(bound, folder.name)
            with (folder / "maven.log").open("w") as log, (folder / "cgroup.jsonl").open("w") as metrics:
                process = subprocess.Popen(["docker", "start", "--attach", owned["id"]], stdout=log,
                                           stderr=subprocess.STDOUT, start_new_session=True)
                while process.poll() is None:
                    remaining = deadline - time.monotonic()
                    require(remaining > 0, "Prepared trial deadline expired")
                    argv = ["docker", "exec", owned["id"], "sh", "-c",
                            "for f in cpu.stat memory.current memory.peak memory.events io.stat pids.current; "
                            "do echo /sys/fs/cgroup/$f; cat /sys/fs/cgroup/$f; done"]
                    try:
                        sample = subprocess.run(argv, capture_output=True, text=True, timeout=min(5, remaining))
                        frame = {"time_ns": time.time_ns(), "status": sample.returncode, "cgroup": sample.stdout, "error": sample.stderr}
                    except subprocess.TimeoutExpired:
                        frame = {"time_ns": time.time_ns(), "status": 124, "cgroup": "", "error": "bounded cgroup poll timed out"}
                    metrics.write(json.dumps(frame) + "\n")
                    metrics.flush()
                    time.sleep(min(1, max(0, deadline - time.monotonic())))
                require(process.wait(timeout=1) == 0, "Prepared guest failed; see retained Maven log")
        finally:
            primary = sys.exc_info()[0] is not None
            if process is not None and process.poll() is None:
                try:
                    self.native["BUILD"]["stop_process"](process)
                except BaseException as error:
                    self.native["BUILD"]["save"](folder / "client-stop-failure.json",
                                                {"error_type": type(error).__name__, "message": str(error)})
            try:
                state = self.native["cleanup_container"](folder, owned)
            except BaseException as error:
                self.native["BUILD"]["save"](folder / "cleanup-failure.json", {"error_type": type(error).__name__, "message": str(error)})
                if not primary:
                    raise
            finally:
                SCREEN.SYSTEM["save_host_snapshot"](folder / "system-host-after.json", folder)
                reports = source / "flight-server/target/surefire-reports"
                for report in reports.glob("*SmallQueryThroughputPerfTest*"):
                    shutil.copyfile(report, folder / report.name)
                text = (folder / "maven.log").read_text(errors="replace") if (folder / "maven.log").exists() else ""
                (folder / "warnings-errors.log").write_text("\n".join(line for line in text.splitlines()
                                                        if re.search(r"\bWARN(?:ING)?\b|\bERROR\b", line)) + "\n")
        require(state is not None and state["ExitCode"] == 0 and state.get("OOMKilled") is False, "Prepared guest did not finish cleanly")
        verify_resource_frames(folder, cpuset)
        self.budget.check(folder.name + "-finished")


def finalize(output, native, outcome):
    """Recover only recorded prepared trials before sealing the wrapper's partial or complete proof."""
    if not output.is_dir():
        return
    screen = output / "screen"
    failures = []
    for record in screen.glob("*/owned-container.json") if screen.is_dir() else []:
        folder = record.parent
        if (folder / "cleanup-complete.json").exists():
            continue
        owned = read(folder / "owned-container-id.json") if (folder / "owned-container-id.json").exists() else read(record)
        try:
            native["cleanup_container"](folder, owned, "workflow-cleanup-" + uuid.uuid4().hex)
        except BaseException as error:
            failures.append({"trial": folder.name, "error_type": type(error).__name__, "message": str(error)})
    if failures and not (output / "finalization-failure.json").exists():
        native["BUILD"]["save"](output / "finalization-failure.json", failures)
    native["SMOKE"]["finalize"](output, outcome)
    require(not failures, "Prepared trial cleanup remains unverified")


def fetch_proof(native, work, output, budget):
    """Download only immutable approved archives, keeping large original data in task work storage."""
    metadata, downloads = output / "inputs", work / "downloads"
    metadata.mkdir()
    downloads.mkdir()
    for label, run, artifact in (("native", NATIVE_RUN, NATIVE_ARTIFACT),
                                 ("preparation", native["PREP_RUN"], native["PREP_ARTIFACT"])):
        for name, endpoint in (("run", f"actions/runs/{run}"), ("artifact", f"actions/artifacts/{artifact}")):
            native["SMOKE"]["fetch"](["gh", "api", f"repos/C0fuge/kestrel/{endpoint}"], metadata / (label + "-" + name + ".json"),
                                       output, "fetch-" + label + "-" + name, budget=budget)
    verify_native_metadata(read(metadata / "native-run.json"), read(metadata / "native-artifact.json"))
    native["verify_preparation_metadata"](read(metadata / "preparation-run.json"), read(metadata / "preparation-artifact.json"))
    roots = {}
    for label, artifact, digest, size in (("native", NATIVE_ARTIFACT, NATIVE_SHA, NATIVE_BYTES),
                                         ("preparation", native["PREP_ARTIFACT"], native["PREP_ZIP_SHA"], native["PREP_ZIP_BYTES"])):
        archive = downloads / (label + ".zip")
        native["SMOKE"]["fetch"](["gh", "api", f"repos/C0fuge/kestrel/actions/artifacts/{artifact}/zip"], archive,
                                  output, "fetch-" + label + "-zip", budget=budget)
        require(archive.stat().st_size == size, "Immutable archive size differs")
        roots[label] = native["SMOKE"]["unpack_input"](archive, work / label, digest)
        archive.chmod(0o444)
        for path in roots[label].rglob("*"):
            if path.is_file():
                path.chmod(0o444)
    image = native["verify_preparation"](roots["preparation"])
    shutil.copytree(roots["preparation"] / "preparation", output / "preparation-proof")
    return roots["native"], roots["preparation"], image


def main():
    """Run the frozen single-node comparison or recover its recorded hosted trial containers."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--native-controls", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--baseline", type=Path)
    parser.add_argument("--candidate", type=Path)
    parser.add_argument("--candidate-variant", choices=("gcc", "clang"), default="gcc")
    parser.add_argument("--profile", choices=("screen", "confirmation"), default="screen")
    parser.add_argument("--finalize", action="store_true")
    parser.add_argument("--step-outcome", default="unknown")
    args = parser.parse_args()
    _, profile = candidate_settings(Path("."), args.candidate_variant, args.profile)
    controls = args.native_controls.resolve()
    source_identity(controls, CONTROLS_SOURCE)
    native = runpy.run_path(str(controls / "tools/ci/native-image-smoke.py"))
    native["CLASSIC"]["guard"]()
    output = args.output.resolve()
    if args.finalize:
        finalize(output, native, args.step_outcome)
        return
    require(all(value is not None for value in (args.work, args.baseline, args.candidate)), "Task work and both pinned source checkouts required")
    work = args.work.resolve()
    require(work != output and work not in output.parents and output not in work.parents, "Work and evidence must be separate")
    source_identity(args.baseline.resolve(), SERVER_SOURCE)
    source_identity(args.candidate.resolve(), SERVER_SOURCE)
    output.mkdir(parents=True)
    work.mkdir(parents=True)
    budget = work_budget(native, output, args.profile)
    try:
        proof, prepared, image = fetch_proof(native, work, output, budget)
        verify_correctness(proof, prepared, native, controls, work / "correctness-replay", output)
        native["load_image"](prepared, image, output, budget)
        candidate_jar, profile = candidate_settings(proof, args.candidate_variant, args.profile)
        os.environ.update(profile)
        sys.argv = [str(HERE / "optimization-screen.py"), "--baseline", str(args.baseline.resolve()),
                    "--candidate", str(args.candidate.resolve()), "--output", str(output / "screen"),
                    "--baseline-native-jar", str(proof / "stock/duckdb_jdbc.jar"),
                    "--candidate-native-jar", str(candidate_jar), "--prepared-image-id", native["IMAGE_ID"]]
        SCREEN.main(prepared_executor=PreparedExecutor(native, budget, profile), expected_native_runtime=RUNTIME_SHA,
                    prepared_cache=work / "maven-cache")
        budget.check("completed-whole-jar-screen")
        native["BUILD"]["save"](output / "result.json", {"ok": True, "profile_name": args.profile, "profile": profile, "candidate_variant": args.candidate_variant,
                                "baseline_variant": "stock", "server_source": SERVER_SOURCE,
                                "native_controls_source": CONTROLS_SOURCE, "correctness_run": NATIVE_RUN,
                                "image_id": native["IMAGE_ID"], "engine_rebuilt": False, "image_rebuilt": False,
                                "scope": "Stock/" + args.candidate_variant + " whole-JAR distribution comparison; no compiler-only attribution or adoption"})
    except BaseException as error:
        native["BUILD"]["save"](output / "failure.json", {"error_type": type(error).__name__, "message": str(error),
                                                          "profile_name": args.profile, "profile": profile,
                                                          "candidate_variant": args.candidate_variant, "baseline_variant": "stock"})
        raise
    finally:
        native["BUILD"]["seal"](output, "RAW-SHA256SUMS")


def interrupted(signum, frame):
    """Run owned-container cleanup when the hosted controller is interrupted."""
    raise InterruptedError("Prepared screen interrupted")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    main()
