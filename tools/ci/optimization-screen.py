#!/usr/bin/env python3
"""Run paired embedded Flight SQL screenings and retain every measurement."""

import argparse
import csv
import functools
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shlex
import shutil
import statistics
import subprocess
import tempfile
import time
import zipfile


SYSTEM = runpy.run_path(str(Path(__file__).with_name("benchmark-system.py")))
HARNESS = Path("flight-server/src/test/java/pro/surpin/data/arrowflight/server")
IMAGE = "maven:3.9-eclipse-temurin-21"
JVM = "-Xms512m -Xmx2g -XX:MaxDirectMemorySize=1g -XX:ActiveProcessorCount=4 -Duser.home=/tmp"
KIND_METRICS = ("queries", "qps", "p50_ms", "p95_ms", "p99_ms", "max_ms")
DRAIN_SECONDS_PER_STEP = 30
PLANNED_WORK_LIMIT_SECONDS = 1500
NATIVE_MEMBER = "libduckdb_java.so_linux_amd64"
NATIVE_MOUNT = "/native/duckdb_jdbc.jar"
NATIVE_IDENTITY_SECONDS = 40


def checked_native_jars(baseline, candidate):
    """Require both explicit JARs and retain their actual driver/native payload identities."""
    if baseline is None and candidate is None:
        return None
    if baseline is None or candidate is None:
        raise ValueError("Both baseline and candidate native JAR inputs are required")
    result = {}
    for side, value in (("A", baseline), ("B", candidate)):
        path = value.resolve(strict=True)
        if not path.is_file():
            raise ValueError("Native JAR input must be a regular file")
        with path.open("rb") as source:
            sha = hashlib.file_digest(source, "sha256").hexdigest()
        with zipfile.ZipFile(path) as archive:
            names = archive.namelist()
            if len(names) != len(set(names)) or "org/duckdb/DuckDBDriver.class" not in names or NATIVE_MEMBER not in names:
                raise ValueError("Native JAR requires unique entries, one DuckDB driver and the Linux amd64 library")
            with archive.open(NATIVE_MEMBER) as source:
                native_sha = hashlib.file_digest(source, "sha256").hexdigest()
        result[side] = {"path": path, "sha256": sha, "native_sha256": native_sha, "bytes": path.stat().st_size}
    return result


def prepare_native_jars(inputs, output):
    """Snapshot explicit inputs and retain required ELF versions before starting containers."""
    if inputs is None:
        return None
    result = {}
    for side, value in inputs.items():
        folder = output / "native-inputs" / side
        folder.mkdir(parents=True)
        path = folder / "duckdb_jdbc.jar"
        with value["path"].open("rb") as source, path.open("xb") as target:
            shutil.copyfileobj(source, target)
        with path.open("rb") as source:
            if hashlib.file_digest(source, "sha256").hexdigest() != value["sha256"]:
                raise ValueError("Native JAR changed while its immutable snapshot was copied")
        with zipfile.ZipFile(path) as archive, tempfile.TemporaryDirectory(prefix="native-elf-") as temporary:
            library = Path(temporary) / NATIVE_MEMBER
            with archive.open(NATIVE_MEMBER) as source, library.open("xb") as target:
                shutil.copyfileobj(source, target)
            command_log(["readelf", "-h", "-V", str(library)], folder / "native-elf.txt")
        result[side] = {**value, "path": path}
        save_json(folder / "identity.json", {key: data for key, data in value.items() if key != "path"})
    inventory_jdbc_classes(result, output / "native-inputs" / "jdbc-class-entries.json")
    return result


def inventory_jdbc_classes(inputs, output):
    """Describe JDBC class bytes in both immutable snapshots without rejecting package differences."""
    entries = {}
    for side, value in inputs.items():
        with zipfile.ZipFile(value["path"]) as archive:
            entries[side] = {}
            for name in sorted(archive.namelist()):
                if name.endswith(".class"):
                    with archive.open(name) as source:
                        entries[side][name] = hashlib.file_digest(source, "sha256").hexdigest()
    first, second = entries["A"], entries["B"]
    shared = first.keys() & second.keys()
    differences = {"unchanged": sorted(name for name in shared if first[name] == second[name]),
                   "changed": sorted(name for name in shared if first[name] != second[name]),
                   "A_only": sorted(first.keys() - second.keys()), "B_only": sorted(second.keys() - first.keys())}
    result = {"scope": "JDBC .class entries only; resources, manifests and service metadata are not compared",
              "policy": "Descriptive whole-JAR variant comparison; differences are not rejected",
              "entries": entries, **differences, "counts": {key: len(value) for key, value in differences.items()}}
    save_json(output, result)
    return result


def native_summary_lines(inputs, runtime_sha):
    """Identify optional native payloads without changing legacy summary text."""
    if inputs is None:
        return []
    if runtime_sha is None or not re.fullmatch(r"[0-9a-f]{64}", runtime_sha):
        raise ValueError("Native summary requires the verified common runtime hash")
    return ["", "Native payloads (whole-JAR variant screening):", "",
            "| Side | JDBC JAR SHA-256 | Mapped JNI SHA-256 |", "|---|---|---|",
            *[f"| {side} | `{inputs[side]['sha256']}` | `{inputs[side]['native_sha256']}` |" for side in ("A", "B")],
            "", f"Common mapped libstdc++ SHA-256: `{runtime_sha}`.",
            "JDBC `.class` entry hashes and unchanged/changed/A-only/B-only lists/counts: "
            "`native-inputs/jdbc-class-entries.json` (descriptive; differences are allowed).",
            "Compiler attribution still requires matching Java entries, control of other package differences "
            "and external correctness smokes in the actual trial runtime."]


def native_arguments(value, runtime_sha=None):
    """Override only Surefire's runtime classpath and request fail-closed fork identity checks."""
    if value is None:
        return []
    return ["-Dmaven.test.dependency.excludes=org.duckdb:duckdb_jdbc",
            "-Dmaven.test.additionalClasspath=" + NATIVE_MOUNT,
            "-Dperf.nativeJar=" + NATIVE_MOUNT, "-Dperf.nativeJarSha256=" + value["sha256"],
            "-Dperf.nativeLibrarySha256=" + value["native_sha256"],
            *([] if runtime_sha is None else ["-Dperf.nativeRuntimeSha256=" + runtime_sha])]


def verify_native_identity(folder, value, runtime_sha=None):
    """Require actual Java-fork identity evidence before using a trial's timing samples."""
    data = json.loads((folder / "native-identity.json").read_text())
    if (data["jar_sha256"] != value["sha256"] or data["native_sha256"] != value["native_sha256"]
            or data["driver_resources"] != "1" or data["native_version"] != "v1.5.6"
            or data["native_source"] != "069cc9f9b5" or not re.fullmatch(r"[0-9a-f]{64}", data["runtime_sha256"])
            or (runtime_sha is not None and data["runtime_sha256"] != runtime_sha)
            or any((folder / (label + ".status.txt")).read_text() != "0\n"
                   for label in ("native-mapped-elf", "native-runtime-elf"))
            or (folder / "native-identity-verified.txt").read_text() != "verified before warmup\n"):
        raise ValueError("Actual native fork identity differs from the common request")
    return data["runtime_sha256"]


def verify_common_native_classes(sources, output):
    """Require identical compiled server and harness classes before comparing native payloads."""
    inventories = {}
    for side, source in sources.items():
        paths = sorted({*source.glob("*/target/classes/**/*.class"),
                        *(source / "flight-server/target/test-classes").rglob("*.class")})
        if not paths:
            raise ValueError("Native comparison requires compiled server and harness classes")
        inventories[side] = {str(path.relative_to(source)): hashlib.sha256(path.read_bytes()).hexdigest()
                             for path in paths}
    save_json(output / "native-common-classes.json", inventories)
    if inventories["A"] != inventories["B"]:
        raise ValueError("Compiled server or harness classes differ between native variants")


def checked_heavy_every(value):
    """Keep the workload mix bounded and identical on both measured revisions."""
    try:
        value = int(value)
    except ValueError as error:
        raise ValueError("Heavy query interval must be an integer in 0..64") from error
    if not 0 <= value <= 64:
        raise ValueError("Heavy query interval must be an integer in 0..64")
    return value


def checked_warmup_seconds(value):
    """Accept a common duration override, with zero preserving the legacy automatic duration."""
    try:
        value = int(value)
    except ValueError as error:
        raise ValueError("Warmup seconds must be an integer in 0..120") from error
    if not 0 <= value <= 120:
        raise ValueError("Warmup seconds must be an integer in 0..120")
    return value


def checked_warmup_mode(value):
    """Keep common warmup placement explicit rather than accepting truthy strings."""
    if value not in ("legacy", "per-step"):
        raise ValueError("Warmup mode must be legacy or per-step")
    return value


def warmup_plan(seconds, clients, configured_seconds=0, mode="legacy"):
    """Describe the same resolved warmup sequence as the overlaid Java harness."""
    duration = configured_seconds or max(3, seconds // 3)
    steps = ([{"label": "warmup-c8", "clients": 8, "seconds": duration}] if mode == "legacy" else
             [{"label": f"warmup-step-{index}-c{count}", "clients": count, "seconds": duration}
              for index, count in enumerate(clients, 1)])
    return {"mode": mode, "configured_seconds": configured_seconds, "steps": steps}


def require_warmup_harness(source, configured_seconds, mode):
    """Reject unsupported opt-in warmup controls before downloading or building anything."""
    if configured_seconds != 0 or mode != "legacy":
        harness = source / HARNESS / "SmallQueryThroughputPerfTest.java"
        if not harness.is_file() or "perf.warmupMode" not in harness.read_text():
            raise ValueError("Requested warmup controls require the updated measurement harness")


def warmup_arguments(configured_seconds, mode):
    """Pass only opt-in controls so historical default-source commands remain unchanged."""
    return ([] if configured_seconds == 0 and mode == "legacy" else
            ["-Dperf.warmupSeconds=" + str(configured_seconds), "-Dperf.warmupMode=" + mode])


def trial_budget(seconds, clients, configured_seconds=0, mode="legacy", setup_seconds=20):
    """Bound one JVM's configured workload and per-step drains, separately from builds and tools."""
    warmup = warmup_plan(seconds, clients, configured_seconds, mode)["steps"]
    nominal = seconds * len(clients) + sum(step["seconds"] for step in warmup)
    drains = (len(clients) + len(warmup)) * DRAIN_SECONDS_PER_STEP
    return {"nominal_workload_seconds": nominal, "drain_seconds": drains, "setup_seconds": setup_seconds,
            "planned_work_seconds": nominal + drains + setup_seconds}


def verify_warmup_plan(folder, seconds, clients, configured_seconds, mode):
    """Require an opt-in warmup request to match the harness's actual immutable plan."""
    warmup = warmup_plan(seconds, clients, configured_seconds, mode)["steps"]
    measured = [{"label": f"c{count}", "clients": count, "seconds": seconds, "measured": True} for count in clients]
    if mode == "legacy":
        steps = [{**warmup[0], "measured": False}, *measured]
    else:
        steps = [step for pair in zip(warmup, measured) for step in ({**pair[0], "measured": False}, pair[1])]
    expected = [{"warmup_mode": mode, "configured_warmup_seconds": str(configured_seconds), "step": str(index),
                 **{key: str(value).lower() for key, value in step.items()}} for index, step in enumerate(steps, 1)]
    path = folder / "warmup-plan.csv"
    if not path.is_file():
        raise ValueError("Requested warmup controls require the updated candidate harness and warmup-plan.csv")
    with path.open() as source:
        actual = list(csv.DictReader(source))
    if actual != expected:
        raise ValueError(f"Actual warmup plan differs from the common request in {folder.name}")


def sample_summary(rows, seconds):
    """Report throughput and tails over the same full measurement wall interval."""
    latency = sorted(int(row["latency_ns"]) / 1e6 for row in rows)
    return {
        "queries": len(rows), "qps": len(rows) / seconds,
        "p50_ms": latency[len(latency) // 2],
        "p95_ms": latency[int(len(latency) * .95)],
        "p99_ms": latency[int(len(latency) * .99)], "max_ms": latency[-1],
    }


def paired_ratios(measurements, clients):
    """Retain each paired ratio and its median, including every query kind's tails."""
    result = {}
    for concurrency in clients:
        key = str(concurrency)
        kinds = set(measurements[0]["A"][key]["query_kinds"])
        if any(set(row[side][key]["query_kinds"]) != kinds
               for row in measurements for side in ("A", "B")):
            raise ValueError(f"Query kinds differ across paired measurements at {concurrency} clients")
        result[key] = {"aggregate": {}, "query_kinds": {kind: {} for kind in sorted(kinds)}}
        for kind in (None, *sorted(kinds)):
            destination = result[key]["aggregate"] if kind is None else result[key]["query_kinds"][kind]
            metrics = (*KIND_METRICS, "cpu_ms_per_query") if kind is None else KIND_METRICS
            for metric in metrics:
                ratios = []
                for row in measurements:
                    baseline, candidate = row["A"][key], row["B"][key]
                    if kind is not None:
                        baseline, candidate = baseline["query_kinds"][kind], candidate["query_kinds"][kind]
                    ratios.append(candidate[metric] / baseline[metric])
                destination[metric] = {"pairs": ratios, "median": statistics.median(ratios)}
    return result


def checked_options(text):
    """Accept only non-secret server property arguments, never shell commands."""
    options = shlex.split(text)
    pattern = (r"-D(?:arrowflight\.experimental\.[A-Za-z0-9_.-]+|duckDb[A-Za-z0-9]+|resourceProfile"
               r"|perf\.(?:producingStreams|threads|threadsUnderLoad|shared))=[A-Za-z0-9_.,:+/-]+")
    if any(not re.fullmatch(pattern, option) for option in options):
        raise ValueError("Candidate options must be allowed -Dserver.property=value arguments")
    if any(re.search(r"password|secret|token|credential|keytab", option, re.I) for option in options):
        raise ValueError("Do not put credentials in a public screening run")
    overridden = ("-DduckDbThreads", "-DduckDbShared", "-DduckDbMemoryLimit=",
                  "-DduckDbWarmConnections=", "-DduckDbGroups=")
    if any(option.startswith(overridden) for option in options):
        raise ValueError("The embedded harness overrides these settings; use perf.threads, "
                         "perf.threadsUnderLoad or perf.shared")
    return options


def nominal_measurement_seconds(rounds, seconds, clients, warmup_seconds=0, warmup_mode="legacy"):
    """Count configured query-loop durations without drain, setup or build allowances."""
    trial = trial_budget(seconds, clients, warmup_seconds, warmup_mode)
    preflight = trial_budget(3, [1], warmup_seconds, warmup_mode, 24)
    return 2 * rounds * trial["nominal_workload_seconds"] + preflight["nominal_workload_seconds"]


def planned_measurement_seconds(rounds, seconds, clients, warmup_seconds=0, warmup_mode="legacy"):
    """Reserve every step's bounded in-flight drain plus setup before admitting a trial plan."""
    trial = trial_budget(seconds, clients, warmup_seconds, warmup_mode)
    preflight = trial_budget(3, [1], warmup_seconds, warmup_mode, 24)
    planned = 2 * rounds * trial["planned_work_seconds"] + preflight["planned_work_seconds"]
    if len(clients) > 8 or planned > PLANNED_WORK_LIMIT_SECONDS:
        raise ValueError("At most eight concurrency steps and twenty-five planned work minutes are allowed")
    return planned


def save_json(path, value):
    """Write structured metadata without shell interpolation."""
    path.write_text(json.dumps(value, indent=2) + "\n")


def container_identity(passwd, groups, uid, gid):
    """Give a numeric runner UID/GID a native Unix identity without root-owned outputs."""
    if not any(line.split(":")[2] == str(uid) for line in passwd.splitlines() if len(line.split(":")) >= 4):
        passwd = passwd.rstrip("\n") + f"\nscreen-user-{uid}:x:{uid}:{gid}:Screening user:/tmp:/bin/sh\n"
    if not any(line.split(":")[2] == str(gid) for line in groups.splitlines() if len(line.split(":")) >= 3):
        groups = groups.rstrip("\n") + f"\nscreen-group-{gid}:x:{gid}:\n"
    return passwd, groups


def command_log(command, path):
    """Preserve the exact command and its complete output."""
    save_json(path.with_suffix(".command.json"), command)
    with path.open("w") as output:
        subprocess.run(command, stdout=output, stderr=subprocess.STDOUT, check=True)


def summary_of(folder, clients):
    """Summarize individual samples and retain typed answer evidence by workload key."""
    result, answers = {}, {}
    for concurrency in clients:
        with (folder / f"c{concurrency}.csv").open() as source:
            rows = list(csv.DictReader(source))
        if not rows:
            raise ValueError(f"No samples for concurrency {concurrency}")
        failed = [row for row in rows if row.get("ok", "1") != "1"]
        if failed:
            errors = sorted({row.get("error_type", "unknown") for row in failed})
            raise ValueError(f"Failed samples at {concurrency} clients: {len(failed)}; errors={errors}")
        wall = dict(line.split("=", 1) for line in
                    (folder / f"c{concurrency}-wall.txt").read_text().splitlines())
        seconds = float(wall["wall_seconds"])
        result[str(concurrency)] = {
            **sample_summary(rows, seconds),
            "answer_evidence": "all samples ok=1" if "ok" in rows[0] else "legacy: no per-sample status",
            "query_kinds": {
                kind: {**sample_summary([row for row in rows if row["query_kind"] == kind], seconds),
                       "sample_fraction": sum(row["query_kind"] == kind for row in rows) / len(rows)}
                for kind in sorted({row["query_kind"] for row in rows})
            },
            "cpu_ms_per_query": int(wall["process_cpu_ns"]) / 1e6 / len(rows),
            "arrow_bytes": sum(int(row["arrow_bytes"]) for row in rows),
            "batches": sum(int(row["batches"]) for row in rows),
            "arrow_buffer_mb_s": sum(int(row["arrow_bytes"]) for row in rows) / 1e6 / seconds,
        }
        for row in rows:
            key = (concurrency, row["thread"], row["sequence"], row["query_kind"], row["key"])
            answers[key] = tuple(row[name] for name in ("rows", "checksum", "arrow_bytes", "batches"))
    with (folder / "resources.csv").open() as source:
        resources = list(csv.DictReader(source))
    if not resources or not (folder / "profile.jfr").is_file():
        raise ValueError("Missing resource samples or JFR profile")
    result["resource_peaks"] = {
        name: max(int(row[name]) for row in resources)
        for name in ("rss_kib", "heap_used", "direct_bytes", "gc_count", "gc_ms", "threads")
    }
    save_json(folder / "summary.json", result)
    return result, answers


def matching_answers(first, second):
    """Require equal rows, values, buffers and batches for every overlapping query."""
    common = first.keys() & second.keys()
    mismatches = [key for key in common if first[key] != second[key]]
    if not common or mismatches:
        raise ValueError(f"Answer gate failed: overlap={len(common)}, mismatches={mismatches[:5]}")
    return len(common)


def run_container(name, source, output, data, cache, arguments, cpu_mode, cpu_set, options,
                  native_jar=None, native_runtime_sha=None, image_id=None, container_executor=None):
    """Run one dedicated container while retaining cgroup counters and full logs."""
    if image_id is not None and (not re.fullmatch(r"sha256:[0-9a-f]{64}", image_id) or container_executor is None):
        raise ValueError("An exact prepared image requires its verified bounded executor")
    output.mkdir(parents=True)
    SYSTEM["save_host_snapshot"](output / "system-host-before.json", output)
    print(f"Starting {output.name}; complete Maven log: {output.name}/maven.log", flush=True)
    cpu = ["--cpuset-cpus=" + cpu_set] if cpu_mode == "pinned" else ["--cpus=4"]
    command = ["docker", "run", *([] if image_id is None else ["--pull=never"]), "--name", name, "--hostname", "screen-node",
               "--add-host", "screen-node:127.0.0.1", "--network", "host",
               *cpu, "--memory=8g", "--memory-swap=8g", "--user", f"{os.getuid()}:{os.getgid()}",
               "-e", "HOME=/tmp", "-e", "MAVEN_CONFIG=/tmp/.m2", "-e", "LC_ALL=C.UTF-8",
               "-e", "JAVA_TOOL_OPTIONS=" + JVM, "-v", str(source) + ":/work",
               "-v", str(output) + ":/output", "-v", str(data) + ":/data",
               "-v", str(output.parent / "container-passwd") + ":/etc/passwd:ro",
               "-v", str(output.parent / "container-group") + ":/etc/group:ro",
               *([] if native_jar is None else ["-v", str(native_jar["path"]) + ":" + NATIVE_MOUNT + ":ro"]),
               "-v", str(cache) + ":/maven-cache", "-w", "/work", image_id or IMAGE,
               *SYSTEM["wrapped_trial"]([
                   "mvn", "-B", "-ntp", "-Dmaven.repo.local=/maven-cache", "-pl", "flight-server", "-am",
                   *arguments, *options, *native_arguments(native_jar, native_runtime_sha)])]
    save_json(output / "command.json", command)
    if image_id is not None:
        return container_executor(command, output, source)
    process = None
    try:
        with (output / "maven.log").open("w") as log, (output / "cgroup.jsonl").open("w") as metrics:
            process = subprocess.Popen(command, stdout=log, stderr=subprocess.STDOUT)
            while process.poll() is None:
                # Only this task-owned container is inspected; output contains no environment secrets.
                sample = subprocess.run(["docker", "exec", name, "sh", "-c",
                                         "for f in cpu.stat memory.current memory.events io.stat pids.current; "
                                         "do echo /sys/fs/cgroup/$f; cat /sys/fs/cgroup/$f; done"],
                                        capture_output=True, text=True)
                metrics.write(json.dumps({"time_ns": time.time_ns(), "cgroup": sample.stdout,
                                          "error": sample.stderr, "status": sample.returncode}) + "\n")
                metrics.flush()
                time.sleep(1)
            if process.wait() != 0:
                raise RuntimeError(f"{name} failed; complete output is in {output.name}/maven.log")
    finally:
        SYSTEM["save_host_snapshot"](output / "system-host-after.json", output)
        inspected = subprocess.run(["docker", "inspect", "--format",
                                    "state={{json .State}} memory={{.HostConfig.Memory}} "
                                    "nano_cpus={{.HostConfig.NanoCpus}} cpuset={{.HostConfig.CpusetCpus}}", name],
                                   capture_output=True, text=True)
        (output / "container-state.txt").write_text(inspected.stdout + inspected.stderr)
        reports = source / "flight-server/target/surefire-reports"
        for report in reports.glob("*SmallQueryThroughputPerfTest*"):
            shutil.copyfile(report, output / report.name)
        text = (output / "maven.log").read_text(errors="replace")
        (output / "warnings-errors.log").write_text("\n".join(
            line for line in text.splitlines() if re.search(r"\bWARN(?:ING)?\b|\bERROR\b", line)) + "\n")
        # These names are unique to this run; never prune or remove unrelated containers.
        subprocess.run(["docker", "rm", "-f", name], stdout=subprocess.DEVNULL, check=False)


def main(prepared_executor=None, expected_native_runtime=None, prepared_cache=None):
    """Build both revisions, measure alternating pairs and write an auditable summary."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--baseline-native-jar", type=Path)
    parser.add_argument("--candidate-native-jar", type=Path)
    parser.add_argument("--prepared-image-id")
    args = parser.parse_args()
    image = args.prepared_image_id or IMAGE
    prepared = args.prepared_image_id is not None
    if prepared:
        if (not re.fullmatch(r"sha256:[0-9a-f]{64}", image) or prepared_executor is None or prepared_cache is None
                or not re.fullmatch(r"[0-9a-f]{64}", expected_native_runtime or "")):
            raise ValueError("Prepared image requires the verified executor, runtime and private cache context")
    elif any(value is not None for value in (prepared_executor, expected_native_runtime, prepared_cache)):
        raise ValueError("Prepared execution context requires an exact prepared image")
    runner = (functools.partial(run_container, image_id=image, container_executor=prepared_executor)
              if prepared else run_container)
    rounds = int(os.environ.get("SCREEN_ROUNDS", "3"))
    seconds = int(os.environ.get("SCREEN_SECONDS", "15"))
    clients = [int(value) for value in os.environ.get("SCREEN_CLIENTS", "1,8,32").split(",")]
    heavy_every = checked_heavy_every(os.environ.get("SCREEN_HEAVY_EVERY", "0"))
    warmup_seconds = checked_warmup_seconds(os.environ.get("SCREEN_WARMUP_SECONDS", "0"))
    warmup_mode = checked_warmup_mode(os.environ.get("SCREEN_WARMUP_MODE", "legacy"))
    if not 1 <= rounds <= 5 or not 3 <= seconds <= 60 or not clients or any(not 1 <= c <= 64 for c in clients):
        raise ValueError("Expected 1..5 rounds, 3..60 seconds and 1..64 clients")
    if clients != sorted(set(clients)):
        raise ValueError("Client counts must be unique and increasing")
    planned = planned_measurement_seconds(rounds, seconds, clients, warmup_seconds, warmup_mode)
    mode = os.environ.get("SCREEN_CPU_MODE", "pinned")
    if mode not in ("pinned", "quota"):
        raise ValueError("CPU mode must be pinned or quota")
    options = checked_options(os.environ.get("SCREEN_VARIANT_OPTIONS", ""))
    custom_warmup = warmup_seconds != 0 or warmup_mode != "legacy"
    require_warmup_harness(args.candidate.resolve(), warmup_seconds, warmup_mode)
    native_inputs = checked_native_jars(args.baseline_native_jar, args.candidate_native_jar)
    if prepared and native_inputs is None:
        raise ValueError("Prepared native screening requires both verified native JARs")
    if native_inputs is not None:
        if options:
            raise ValueError("Native JAR comparisons require identical server options on both sides")
        harness = args.candidate.resolve() / HARNESS
        if (not (harness / "NativeJarIdentity.java").is_file()
                or "NativeJarIdentity.verifyIfRequested()" not in
                (harness / "SmallQueryThroughputPerfTest.java").read_text()):
            raise ValueError("Native JAR inputs require the updated native identity harness")
        # Existing A preflight and every ranked fork inspect two actual ELF files; the
        # separate B identity-only server start also needs its ordinary setup allowance.
        planned += (2 * rounds + 1) * NATIVE_IDENTITY_SECONDS + 60
        if planned > PLANNED_WORK_LIMIT_SECONDS:
            raise ValueError("Native identity preflight exceeds the planned work limit")
    output = args.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    native_inputs = prepare_native_jars(native_inputs, output)
    sources = {"A": args.baseline.resolve(), "B": args.candidate.resolve()}
    cache = Path(prepared_cache).resolve() if prepared else Path.home() / ".m2/repository"
    cache.mkdir(parents=True, exist_ok=True)
    data = output / "data"
    data.mkdir()
    affinity = sorted(os.sched_getaffinity(0))
    if len(affinity) < 4:
        raise ValueError("This screening requires four available CPUs")
    cpu_set = ",".join(map(str, affinity[:4]))
    commits = {side: subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip()
               for side, source in sources.items()}
    if native_inputs is not None:
        if commits["A"] != commits["B"]:
            raise ValueError("Native JAR comparisons require the same server source commit")
        for source in sources.values():
            if subprocess.check_output(["git", "-C", str(source), "status", "--porcelain"], text=True).strip():
                raise ValueError("Native JAR comparisons require clean source checkouts before harness overlay")
    save_json(output / "screen.json", {"commits": commits, "rounds": rounds, "seconds": seconds,
              "variant": os.environ.get("SCREEN_VARIANT_NAME", "custom"),
              "clients": clients, "variant_options": options, "cpu_mode": mode, "cpu_set": cpu_set,
              "heavy_every": heavy_every,
              "warmup_plan": warmup_plan(seconds, clients, warmup_seconds, warmup_mode),
              "preflight_warmup_plan": warmup_plan(3, [1], warmup_seconds, warmup_mode),
              "planned_measurement_seconds": planned,
              "nominal_workload_seconds": nominal_measurement_seconds(
                  rounds, seconds, clients, warmup_seconds, warmup_mode),
              "drain_seconds_per_step": DRAIN_SECONDS_PER_STEP,
              "planned_work_limit_seconds": PLANNED_WORK_LIMIT_SECONDS,
              **({} if native_inputs is None else {"native_jars": {
                  side: {key: value for key, value in entry.items() if key != "path"}
                  for side, entry in native_inputs.items()}, "native_identity_preflight_seconds": 60,
                  "native_identity_per_existing_fork_seconds": NATIVE_IDENTITY_SECONDS}),
              "scope": "embedded server and clients share one JVM; screening ratios, not production QPS"})
    command_log(["lscpu"], output / "hardware.txt")
    command_log(["docker", "version"], output / "docker-version.txt")
    if not prepared:
        command_log(["docker", "pull", IMAGE], output / "image-pull.txt")
    command_log(["docker", "image", "inspect", "--format", "{{.Id}} {{json .RepoDigests}}", image],
                output / "image-identity.txt")
    if prepared and (output / "image-identity.txt").read_text().split()[0] != image:
        raise ValueError("Actual loaded prepared image differs")
    # The same collector/client implementation measures both source revisions.
    for filename in ("SmallQueryThroughputPerfTest.java", "PerfRunArtifacts.java"):
        source = sources["B"] / HARNESS / filename
        if not source.is_file():
            raise ValueError(f"Candidate lacks the raw measurement harness: {filename}")
        shutil.copyfile(source, sources["A"] / HARNESS / filename)
    native_helper = sources["B"] / HARNESS / "NativeJarIdentity.java"
    if native_helper.is_file():
        shutil.copyfile(native_helper, sources["A"] / HARNESS / native_helper.name)
    identity = re.sub(r"[^A-Za-z0-9_.-]", "-", os.environ.get("GITHUB_RUN_ID", "local"))
    prefix = "opt-screen-" + identity + "-" + str(os.getpid())
    if prepared:
        (output / "image-passwd.txt").write_text("root:x:0:0:root:/root:/bin/sh\n")
        (output / "image-group.txt").write_text("root:x:0:\n")
        save_json(output / "container-identity.json", {"source": "synthetic prepared-image identity",
                  "uid": os.getuid(), "gid": os.getgid()})
    else:
        command_log(["docker", "run", "--rm", "--name", prefix + "-passwd", "--entrypoint", "cat", IMAGE,
                     "/etc/passwd"], output / "image-passwd.txt")
        command_log(["docker", "run", "--rm", "--name", prefix + "-group", "--entrypoint", "cat", IMAGE,
                     "/etc/group"], output / "image-group.txt")
    passwd, groups = container_identity((output / "image-passwd.txt").read_text(),
                                       (output / "image-group.txt").read_text(), os.getuid(), os.getgid())
    (output / "container-passwd").write_text(passwd)
    (output / "container-group").write_text(groups)
    for side in ("A", "B"):
        runner(prefix + "-build-" + side.lower(), sources[side], output / ("build-" + side),
                      data, cache, ["package", "-DskipTests", "-Dcheckstyle.skip", "-Dspotbugs.skip"],
                      mode, cpu_set, [])
    if native_inputs is not None:
        verify_common_native_classes(sources, output)
    common = ["test", "-Pperf", "-Dgroups=perf", "-DexcludedGroups=", "-Djacoco.skip=true",
              "-Dtest=SmallQueryThroughputPerfTest", "-Dsurefire.failIfNoSpecifiedTests=false",
              "-Dcheckstyle.skip", "-Dspotbugs.skip", "-Dperf.threads=2", "-Dperf.shared=2:512MB",
              "-Dperf.dataDir=/data", "-Dperf.output=/output", "-Dperf.heavyEvery=" + str(heavy_every)]
    common += warmup_arguments(warmup_seconds, warmup_mode)
    # Generate and warm the exact data set before either ranked side; preserve this attempt too.
    runner(prefix + "-preflight", sources["A"], output / "preflight", data, cache,
                  common + ["-Dperf.clients=1", "-Dperf.seconds=3"], mode, cpu_set, [],
                  **({} if native_inputs is None else {"native_jar": native_inputs["A"],
                     **({} if expected_native_runtime is None else {"native_runtime_sha": expected_native_runtime})}))
    native_runtime = None
    if native_inputs is not None:
        native_runtime = verify_native_identity(output / "preflight", native_inputs["A"], expected_native_runtime)
        folder = output / "native-preflight-B"
        runner(prefix + "-native-preflight-b", sources["B"], folder, data, cache,
                      common + ["-Dperf.clients=1", "-Dperf.seconds=3", "-Dperf.nativeIdentityOnly=true"],
                      mode, cpu_set, [], native_jar=native_inputs["B"], native_runtime_sha=native_runtime)
        verify_native_identity(folder, native_inputs["B"], native_runtime)
    if custom_warmup:
        verify_warmup_plan(output / "preflight", 3, [1], warmup_seconds, warmup_mode)
    measurements, evidence = [], []
    for index in range(1, rounds + 1):
        order = ("A", "B") if index % 2 else ("B", "A")
        pair = {}
        for side in order:
            folder = output / f"r{index}-{side}"
            runner(prefix + f"-r{index}-" + side.lower(), sources[side], folder, data, cache,
                          common + ["-Dperf.clients=" + ",".join(map(str, clients)), "-Dperf.seconds=" + str(seconds)],
                          mode, cpu_set, options if side == "B" else [],
                          **({} if native_inputs is None else {"native_jar": native_inputs[side],
                                                              "native_runtime_sha": native_runtime}))
            if native_inputs is not None:
                verify_native_identity(folder, native_inputs[side], native_runtime)
            if custom_warmup:
                verify_warmup_plan(folder, seconds, clients, warmup_seconds, warmup_mode)
            pair[side] = summary_of(folder, clients)
        overlap = matching_answers(pair["A"][1], pair["B"][1])
        evidence.append({"round": index, "order": list(order), "overlapping_answers": overlap, "mismatches": 0})
        measurements.append({side: pair[side][0] for side in ("A", "B")})
    save_json(output / "correctness.json", evidence)
    save_json(output / "measurements.json", measurements)
    ratios = paired_ratios(measurements, clients)
    save_json(output / "paired-ratios.json", ratios)
    lines = ["## Optimization screening", "", "Candidate / baseline ratios on one shared GitHub runner.",
             "Embedded server and clients share four CPUs and one JVM. Absolute QPS is not a production estimate.",
             "", f"A: `{commits['A']}`; B: `{commits['B']}`; CPU mode: `{mode}`; heavy interval: `{heavy_every}`.", "",
             f"Common warmup: `{warmup_mode}`, duration `{warmup_seconds or 'auto'}` seconds; "
             "the resolved plan is retained for every attempt.",
             *native_summary_lines(native_inputs, native_runtime), "",
             "| Clients | QPS ratio | p95 ratio | p99 ratio | CPU/query ratio |", "|---:|---:|---:|---:|---:|"]
    for concurrency in clients:
        key = str(concurrency)
        values = [ratios[key]["aggregate"][metric]["median"]
                  for metric in ("qps", "p95_ms", "p99_ms", "cpu_ms_per_query")]
        lines.append("| " + str(concurrency) + " | " + " | ".join(f"{value:.3f}" for value in values) + " |")
    lines += ["", "Query kinds: 0 = point lookup; 1 = filtered count; 2 = bounded self-join count.",
              "Each kind's QPS uses the full step wall time. All ratios are medians of paired B/A ratios.",
              "Inspect short-query p95/p99/max separately: aggregate QPS can hide a tail regression.",
              "Observed counts and shares below are medians across rounds; exact counts remain in each summary.", "",
              "| Clients | Kind | A count | B count | A share | B share |",
              "|---:|---:|---:|---:|---:|---:|"]
    for concurrency in clients:
        key = str(concurrency)
        for kind in ratios[key]["query_kinds"]:
            values = [statistics.median(row[side][key]["query_kinds"][kind][metric] for row in measurements)
                      for metric in ("queries", "sample_fraction") for side in ("A", "B")]
            lines.append(f"| {concurrency} | {kind} | {values[0]:g} | {values[1]:g} | "
                         f"{values[2]:.1%} | {values[3]:.1%} |")
    lines += ["",
              "| Clients | Kind | Count ratio | QPS ratio | p50 ratio | p95 ratio | p99 ratio | Max ratio |",
              "|---:|---:|---:|---:|---:|---:|---:|---:|"]
    for concurrency in clients:
        for kind, values in ratios[str(concurrency)]["query_kinds"].items():
            lines.append(f"| {concurrency} | {kind} | " + " | ".join(
                f"{values[metric]['median']:.3f}" for metric in KIND_METRICS) + " |")
    lines += ["", f"All {rounds} paired answer gates passed. All samples, hashes, JFR profiles, resource/cgroup",
              "measurements, runtime flags, startup stages, hardware and full logs are retained as artifacts.",
              "No TPC-H or full-scan workload was run by this small-query screening."]
    (output / "summary.md").write_text("\n".join(lines) + "\n")


if __name__ == "__main__":
    try:
        main()
    finally:
        # Keep raw failed attempts as well; checksum every retained artifact at job exit.
        parsed = argparse.ArgumentParser(add_help=False)
        parsed.add_argument("--output", type=Path)
        known, _ = parsed.parse_known_args()
        if known.output and known.output.is_dir():
            files = sorted(path for path in known.output.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
            (known.output / "SHA256SUMS").write_text("".join(
                hashlib.sha256(path.read_bytes()).hexdigest() + "  " + str(path.relative_to(known.output)) + "\n"
                for path in files))
