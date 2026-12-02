#!/usr/bin/env python3
"""Read six retained JFRs inside the already verified image without running a benchmark."""
import argparse
import collections
import csv
import gzip
import hashlib
import io
import json
import os
from pathlib import Path, PurePosixPath
import re
import runpy
import shutil
import signal
import stat
import subprocess
import sys
import uuid
import zipfile

BRIDGE_SOURCE = "eaf04284c95f4d0e325a97fb5b5f5260f9157024"
NATIVE_SOURCE = "152c5d0309cf12408192c1042cb25145e885fb8d"
RUN, ARTIFACT = 46793940211, 15562189841
ARCHIVE_SHA = "50c76ab51d8b729705652db250b94b0395be9f4c20d4f2587179c4661c19cfdd"
ARCHIVE_BYTES = 123147970
LABELS = tuple(f"r{number}-{side}" for number in range(1, 4) for side in ("A", "B"))
EVENTS = ("jdk.ExecutionSample", "jdk.NativeMethodSample", "jdk.ObjectAllocationSample", "jdk.ThreadPark",
          "jdk.JavaMonitorEnter", "jdk.JavaMonitorWait", "jdk.ThreadSleep", "jdk.GarbageCollection",
          "jdk.SafepointBegin", "jdk.SafepointEnd")
PRIVATE = {"jdk.InitialEnvironmentVariable", "jdk.InitialSystemProperty"}


def require(value, message):
    """Refuse incomplete provenance, input validation or derived evidence."""
    if not value:
        raise ValueError(message)


def read(path):
    """Read a bounded local structured proof document."""
    require(path.stat().st_size <= 4 * 1024**2, "Proof document exceeds analysis bound")
    return json.loads(path.read_text())


def source_identity(path, expected):
    """Reject an unpinned or dirty control checkout before importing executable helpers."""
    require(subprocess.check_output(["git", "-C", str(path), "rev-parse", "HEAD"], text=True, timeout=15).strip() == expected,
            "Pinned control checkout differs")
    require(not subprocess.check_output(["git", "-C", str(path), "status", "--porcelain"], text=True, timeout=15).strip(),
            "Pinned control checkout is dirty")


def metadata(run, artifact):
    """Bind the input to the successful fixed confirmation attempt and immutable artifact."""
    require(run["id"] == RUN and run["head_sha"] == BRIDGE_SOURCE and run["run_attempt"] == 1
            and run["event"] == "workflow_dispatch" and run["conclusion"] == "success" and run["status"] == "completed"
            and run["head_branch"] == "ci/native-image-screen-20261202", "Confirmation run identity differs")
    require(artifact["id"] == ARTIFACT and artifact["digest"] == "sha256:" + ARCHIVE_SHA
            and artifact["size_in_bytes"] == ARCHIVE_BYTES and artifact["expired"] is False
            and artifact["workflow_run"]["id"] == RUN and artifact["workflow_run"]["head_sha"] == BRIDGE_SOURCE
            and artifact["name"] == f"native-image-screen-{RUN}-1", "Confirmation artifact identity differs")


def manifest(archive):
    """Check every original file digest and reject duplicate or nonregular archive paths without extraction."""
    infos = archive.infolist()
    require(len(infos) <= 2048 and len({item.filename for item in infos}) == len(infos), "Duplicate or excessive ZIP members")
    require(sum(item.file_size for item in infos) <= 400 * 1024**2, "Input ZIP exceeds uncompressed bound")
    for item in infos:
        path = PurePosixPath(item.filename)
        mode = stat.S_IFMT(item.external_attr >> 16)
        require(not path.is_absolute() and ".." not in path.parts and "\\" not in item.filename
                and mode in (0, stat.S_IFREG, stat.S_IFDIR) and not item.flag_bits & 1,
                "Unsafe or encrypted input ZIP member")
    files = {item.filename for item in infos if not item.is_dir()}
    result = {}
    for name in ("SHA256SUMS", "RAW-SHA256SUMS"):
        require(archive.getinfo(name).file_size <= 512 * 1024, "Manifest exceeds bound")
        rows = {}
        for line in archive.read(name).decode().splitlines():
            digest, member = line.split("  ", 1)
            require(member not in rows and re.fullmatch(r"[0-9a-f]{64}", digest), "Invalid manifest entry")
            rows[member] = digest
        expected = files - {"SHA256SUMS"} if name == "SHA256SUMS" else files - {
            "SHA256SUMS", "RAW-SHA256SUMS", "workflow-finalization.json"}
        require(set(rows) == expected, "Manifest member set differs")
        for member, digest in rows.items():
            if member in result:
                require(result[member] == digest, "Raw and final manifests disagree")
                continue
            with archive.open(member) as stream:
                require(hashlib.file_digest(stream, "sha256").hexdigest() == digest, "Manifest digest differs")
            result[member] = digest
    return result


def project_recordings(path, work, output, bridge, native):
    """Verify the fixed screen and copy only named immutable recordings and small tables."""
    require(path.stat().st_size == ARCHIVE_BYTES and native["BUILD"]["digest"](path) == ARCHIVE_SHA,
            "Confirmation ZIP size or digest differs")
    with zipfile.ZipFile(path) as archive:
        hashes = manifest(archive)
        def document(name):
            require(archive.getinfo(name).file_size <= 4 * 1024**2, "Source proof document exceeds bound")
            return json.loads(archive.read(name))
        top, screen, gate = (document(name) for name in ("result.json", "screen/screen.json", "correctness-gate.json"))
        require(top["ok"] is True and top["image_id"] == native["IMAGE_ID"]
                and top["server_source"] == bridge["SERVER_SOURCE"] and top["native_controls_source"] == NATIVE_SOURCE
                and top["engine_rebuilt"] is False and top["image_rebuilt"] is False
                and top["profile_name"] == "confirmation" and top["candidate_variant"] == "clang"
                and top["baseline_variant"] == "stock" and top["profile"] == bridge["candidate_settings"](Path("."), "clang", "confirmation")[1],
                "Confirmation result/profile differs")
        require(screen["commits"] == {"A": bridge["SERVER_SOURCE"], "B": bridge["SERVER_SOURCE"]}
                and screen["rounds"] == 3 and screen["seconds"] == 15 and screen["clients"] == [8, 32]
                and screen["heavy_every"] == 4 and screen["variant_options"] == []
                and screen["cpu_set"] == "0,1,2,3" and screen["cpu_mode"] == "pinned", "Confirmation workload differs")
        require(gate["ok"] is True and gate["run"] == bridge["NATIVE_RUN"] and gate["artifact"] == bridge["NATIVE_ARTIFACT"]
                and gate["artifact_sha256"] == bridge["NATIVE_SHA"] and gate["image_id"] == native["IMAGE_ID"]
                and gate["mapped_libstdcxx_sha256"] == bridge["RUNTIME_SHA"] and gate["java_class_entries_identical"] == 91,
                "Confirmation native correctness gate differs")
        classes = document("screen/native-common-classes.json")
        require(len(classes["A"]) == 803 and classes["A"] == classes["B"], "Measured server class entries differ")
        correctness = document("screen/correctness.json")
        require(len(correctness) == 3 and all(row["round"] == number and row["mismatches"] == 0
                and row["overlapping_answers"] > 0 and row["order"] == (["A", "B"] if number != 2 else ["B", "A"])
                for number, row in enumerate(correctness, 1)), "Paired answer gate differs")
        finished = document("workflow-finalization.json")
        require(finished["work_step_outcome"] == "success" and finished["raw_seal_present"] is True
                and finished["result_present"] is True,
                "Confirmation finalization was not successful")
        trials = ("build-A", "build-B", "preflight", "native-preflight-B", *LABELS)
        for label in trials:
            cleanup = document(f"screen/{label}/cleanup-complete.json")
            require(cleanup["stopped"] is True and cleanup["removed"] is True and cleanup["exit_code"] == 0
                    and cleanup["oom_killed"] is False, "Original trial cleanup differs")
        selected = {}
        for label in LABELS:
            folder = work / "recordings" / label
            folder.mkdir(parents=True)
            source = f"screen/{label}/"
            identity = document(source + "native-identity.json")
            side = label[-1]
            require(identity["jar_sha256"] == screen["native_jars"][side]["sha256"]
                    and identity["native_sha256"] == screen["native_jars"][side]["native_sha256"]
                    and identity["runtime_sha256"] == bridge["RUNTIME_SHA"] and identity["driver_resources"] == "1"
                    and archive.read(source + "native-identity-verified.txt") == b"verified before warmup\n",
                    "Recorded native identity differs")
            selected[label] = {"sha256": hashes[source + "profile.jfr"],
                               "bytes": archive.getinfo(source + "profile.jfr").file_size, "query_records": 0}
            for name in ("profile.jfr", "warmup-plan.csv", "c8.csv", "c32.csv", "warmup-step-1-c8.csv",
                         "warmup-step-2-c32.csv", "resources.csv", "stages.tsv", "runtime.txt"):
                with archive.open(source + name) as original, (folder / name).open("xb") as target:
                    shutil.copyfileobj(original, target)
                (folder / name).chmod(0o444)
                if name.endswith(".csv") and name.startswith(("c", "warmup-step")):
                    with (folder / name).open() as table:
                        for row in csv.DictReader(table):
                            require(row["ok"] == "1" and row["error_type"] == "", "Failed retained query sample")
                            selected[label]["query_records"] += 1
            with (folder / "profile.jfr").open("rb") as recording:
                require(recording.read(4) == b"FLR\x00", "Malformed retained JFR header")
            require(selected[label]["query_records"] > 0, "Empty retained query tables")
        native["BUILD"]["save"](output / "recording-inputs.json", {"run": RUN, "artifact": ARTIFACT,
                     "artifact_sha256": ARCHIVE_SHA, "recordings": selected, "original_files_unchanged": True,
                     "source_scope": "Each recording includes initialization, warmup and ranked measurement phases",
                     "original_binary_handling": "Read-only task work input only; original recordings are not republished"})
    return selected


def guest_command(native, owned, reader, recordings, destination):
    """Mount only reader source, immutable JFRs and this task's writable output without credentials."""
    binds = [str(reader) + ":/reader/RetainedJfrReader.java:ro", str(recordings) + ":/recordings:ro",
             str(destination) + ":/output:rw"]
    command = ["docker", "create", "--pull=never", "--name", owned["name"], "--label",
               "research.native-image-smoke=" + owned["nonce"], "--hostname", "retained-profile",
               "--cpus=2", "--memory=4g", "--memory-swap=4g", "--pids-limit=256", "--network=none",
               "--user", f"{os.getuid()}:{os.getgid()}", "--read-only", "--cap-drop=ALL",
               "--security-opt", "no-new-privileges", "--tmpfs", "/tmp:rw,exec,nosuid,nodev,size=256m,mode=1777",
               "--env", "JAVA_TOOL_OPTIONS=", "--env", "JDK_JAVA_OPTIONS=", "--env", "_JAVA_OPTIONS=",
               "--entrypoint", "/opt/java/openjdk/bin/java"]
    for bind in binds:
        command.extend(["--volume", bind])
    return command + [native["IMAGE_ID"], "-Xmx1g", "-Duser.home=/tmp", "--source", "21",
                      "/reader/RetainedJfrReader.java", "/recordings", "/output"], binds


def run_guest(native, reader, recordings, folder, budget):
    """Use inherited nonce/image ownership cleanup even after attached-client failure or timeout."""
    folder.mkdir()
    (folder / "derived").mkdir()
    nonce = uuid.uuid4().hex
    owned = {"name": "native-image-smoke-" + nonce, "nonce": nonce}
    native["BUILD"]["save"](folder / "owned-container.json", owned)
    state = None
    try:
        command, binds = guest_command(native, owned, reader, recordings, folder / "derived")
        native["command"](command, folder, "reader-create", 30, budget)
        value = native["inspect"]("container", owned["name"], folder, "reader-container", budget)
        owned["id"] = native["check_owned"](value, owned)
        native["BUILD"]["save"](folder / "owned-container-id.json", owned)
        limits = value["HostConfig"]
        require(limits["NanoCpus"] == 2_000_000_000 and limits["Memory"] == 4 * 1024**3
                and limits["MemorySwap"] == 4 * 1024**3 and limits["PidsLimit"] == 256
                and limits["ReadonlyRootfs"] is True and limits["NetworkMode"] == "none"
                and limits["CapDrop"] == ["ALL"] and not limits.get("Privileged") and not limits.get("Mounts")
                and limits.get("PidMode") != "host" and limits.get("SecurityOpt") == ["no-new-privileges"]
                and limits.get("Tmpfs") == {"/tmp": "rw,exec,nosuid,nodev,size=256m,mode=1777"}
                and sorted(limits["Binds"]) == sorted(binds)
                and value["Config"]["User"] == f"{os.getuid()}:{os.getgid()}"
                and value["Config"]["Entrypoint"] == ["/opt/java/openjdk/bin/java"]
                and value["Config"]["Cmd"] == ["-Xmx1g", "-Duser.home=/tmp", "--source", "21",
                                               "/reader/RetainedJfrReader.java", "/recordings", "/output"]
                and not any(re.search(r"TOKEN|PASSWORD|SECRET|KEYTAB|CREDENTIAL", field.split("=", 1)[0], re.I)
                            for field in value["Config"]["Env"]), "JFR reader isolation differs")
        native["SMOKE"]["fetch"](["docker", "start", "--attach", owned["id"]], folder / "reader.stdout.log",
                                  folder, "reader-attached", timeout=420, budget=budget)
    finally:
        primary = sys.exc_info()[0] is not None
        try:
            state = native["cleanup_container"](folder, owned)
        except BaseException as error:
            native["BUILD"]["save"](folder / "cleanup-failure.json", {"error_type": type(error).__name__, "message": str(error)})
            if not primary:
                raise
    require(state is not None and state["ExitCode"] == 0 and state.get("OOMKilled") is False,
            "Retained JFR reader did not complete successfully")


def summarize(folder, inputs):
    """Keep sampled counts and weights separate from CPU attribution and exact allocation totals."""
    result = {}
    for label in LABELS:
        root = folder / label
        observed = read(root / "reader.json")["observed_event_counts"]
        require(isinstance(observed, dict) and all(isinstance(kind, str) and type(value) is int and value > 0
                for kind, value in observed.items()), "Invalid recording type counts")
        counts, weights = collections.Counter(), collections.Counter()
        leaves, inclusive, classes = (collections.defaultdict(collections.Counter) for _ in range(3))
        max_frames, truncated, stackless = 0, collections.Counter(), collections.Counter()
        durations = collections.Counter()
        with gzip.open(root / "events.jsonl.gz", "rt") as stream:
            for line in stream:
                require(len(line) <= 2 * 1024**2, "Derived event line exceeds bound")
                event = json.loads(line)
                kind, thread, frames = event["type"], event["thread"], event["frames"]
                require(kind in EVENTS and isinstance(thread, str) and isinstance(frames, list)
                        and type(event["truncated"]) is bool and type(event["stack_present"]) is bool
                        and isinstance(event["time"], str) and type(event["duration_ns"]) is int
                        and event["duration_ns"] >= 0, "Invalid selected event schema")
                require(all((frame["method"] is None or isinstance(frame["method"], str))
                            and (frame["descriptor"] is None or isinstance(frame["descriptor"], str))
                            and isinstance(frame["frame_type"], str) and type(frame["java_frame"]) is bool
                            and type(frame["line"]) is int for frame in frames),
                        "Invalid recorded frame schema")
                scope = "server" if thread.startswith("flight-server-default-executor-") else (
                    "client" if thread.startswith("perf-client-") else "other")
                key = scope + ":" + kind
                counts[kind] += 1
                counts[key] += 1
                truncated[key] += event["truncated"]
                stackless[key] += not event["stack_present"]
                if kind not in ("jdk.ExecutionSample", "jdk.NativeMethodSample", "jdk.ObjectAllocationSample"):
                    durations[key] += event["duration_ns"]
                max_frames = max(max_frames, len(frames))
                weight = event["weight"] if kind == "jdk.ObjectAllocationSample" else 1
                require(type(weight) is int and weight > 0, "Missing or invalid sampled allocation weight")
                weights[key] += weight
                if frames:
                    leaves[key][frames[0]["method"] or "unknown recorded method"] += weight
                for name in {frame["method"] for frame in frames if frame["method"] and frame["method"].startswith("pro.surpin.")}:
                    inclusive[key][name] += weight
                if kind == "jdk.ObjectAllocationSample":
                    require(isinstance(event["class"], str) and event["class"], "Missing sampled allocation class")
                    classes[scope][event["class"]] += weight
        require(all(counts[kind] == observed.get(kind, 0) for kind in EVENTS), "Selected event count differs from recording")
        require(counts["jdk.ObjectAllocationSample"] > 0 and counts["jdk.ExecutionSample"] > 0,
                "Required allocation/execution samples are absent")
        top = lambda values: {key: [{"name": name, "value": value} for name, value in items.most_common(20)]
                              for key, items in values.items()}
        result[label] = {"observed_event_counts": observed, "selected_events": {kind: {
            "status": "observed" if kind in observed else "absent_from_recording; enablement unknown",
            "count": observed.get(kind)} for kind in EVENTS}, "counts_by_scope": dict(counts),
            "sampled_weights_by_scope": dict(weights), "truncated_by_scope": dict(truncated),
            "recorded_duration_ns_by_scope": dict(durations),
            "stackless_by_scope": dict(stackless), "maximum_observed_recorded_frames": max_frames,
            "leaf": top(leaves), "inclusive_application": top(inclusive), "allocation_classes": top(classes),
            "all_logged_queries_including_warmup": inputs[label]["query_records"],
            "skipped_private_event_type_counts": {kind: observed[kind] for kind in PRIVATE if kind in observed}}
    return {"recordings": result, "scope": "Whole recordings include initialization and warmups; no phase alignment or CPU percentages",
            "allocation_metric": "JFR sampled allocation weight estimate, not exact allocated bytes",
            "stack_scope": "Every frame retained by RecordingFile; truncated flags retained; JNI entry only, no native symbol stacks or complete DuckDB worker CPU",
            "absence_policy": "No observed event does not establish zero waiting, allocation or CPU cost",
            "privacy": "Payload fields are accessed only for selected events; other event types, including private initialization events, contribute type counts only",
            "duration_scope": "Recorded event durations may overlap across threads; sums are neither CPU time nor elapsed wall time"}


def finalize(output, native, outcome):
    """Recover only the one recorded analysis guest and seal partial derived evidence."""
    if not output.is_dir():
        return
    folder = output / "reader"
    if (folder / "owned-container.json").is_file() and not (folder / "cleanup-complete.json").exists():
        owned = read(folder / "owned-container-id.json") if (folder / "owned-container-id.json").exists() else read(folder / "owned-container.json")
        try:
            native["cleanup_container"](folder, owned, "workflow-cleanup-" + uuid.uuid4().hex)
        except BaseException as error:
            native["BUILD"]["save"](output / "finalization-failure.json", {"error_type": type(error).__name__, "message": str(error)})
            raise
        finally:
            native["SMOKE"]["finalize"](output, outcome)
    else:
        native["SMOKE"]["finalize"](output, outcome)


def main():
    """Replay pinned proofs and parse retained recordings, with no workload execution path."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--bridge", type=Path, required=True)
    parser.add_argument("--native-controls", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--finalize", action="store_true")
    parser.add_argument("--step-outcome", default="unknown")
    args = parser.parse_args()
    source_identity(args.bridge.resolve(), BRIDGE_SOURCE)
    source_identity(args.native_controls.resolve(), NATIVE_SOURCE)
    bridge = runpy.run_path(str(args.bridge.resolve() / "tools/ci/native-image-screen.py"))
    native = runpy.run_path(str(args.native_controls.resolve() / "tools/ci/native-image-smoke.py"))
    native["CLASSIC"]["guard"]()
    output = args.output.resolve()
    if args.finalize:
        finalize(output, native, args.step_outcome)
        return
    require(args.work is not None, "Separate task work directory required")
    work = args.work.resolve()
    require(work != output and work not in output.parents and output not in work.parents, "Work and evidence must be separate")
    output.mkdir(parents=True)
    work.mkdir(parents=True)
    budget = native["SMOKE"]["WorkBudget"](1200, output)
    try:
        proof, prepared, image = bridge["fetch_proof"](native, work, output, budget)
        bridge["verify_correctness"](proof, prepared, native, args.native_controls.resolve(), work / "proof-replay", output)
        inputs = output / "inputs"
        for label, endpoint in (("confirmation-run", f"actions/runs/{RUN}"), ("confirmation-artifact", f"actions/artifacts/{ARTIFACT}")):
            native["SMOKE"]["fetch"](["gh", "api", f"repos/C0fuge/kestrel/{endpoint}"], inputs / (label + ".json"),
                                      output, "fetch-" + label, budget=budget)
        metadata(read(inputs / "confirmation-run.json"), read(inputs / "confirmation-artifact.json"))
        archive = work / "confirmation.zip"
        native["SMOKE"]["fetch"](["gh", "api", f"repos/C0fuge/kestrel/actions/artifacts/{ARTIFACT}/zip"], archive,
                                  output, "fetch-confirmation-zip", budget=budget)
        recordings = project_recordings(archive, work, output, bridge, native)
        native["load_image"](prepared, image, output, budget)
        reader = Path(__file__).with_name("RetainedJfrReader.java").resolve()
        shutil.copyfile(reader, output / reader.name)
        run_guest(native, reader, work / "recordings", output / "reader", budget)
        summary = summarize(output / "reader/derived", recordings)
        native["BUILD"]["save"](output / "profile-summary.json", summary)
        budget.check("retained-profile-analysis")
        native["BUILD"]["save"](output / "result.json", {"ok": True, "input_run": RUN, "input_artifact": ARTIFACT,
            "input_artifact_sha256": ARCHIVE_SHA, "image_id": native["IMAGE_ID"], "benchmark_run": False,
            "engine_built": False, "image_rebuilt": False, "recordings": list(recordings), "scope": summary["scope"]})
    except BaseException as error:
        native["BUILD"]["save"](output / "failure.json", {"error_type": type(error).__name__, "message": str(error)})
        raise
    finally:
        native["BUILD"]["seal"](output, "RAW-SHA256SUMS")


def interrupted(signum, frame):
    """Allow the shared owned-container cleanup path to handle controller interruption."""
    raise InterruptedError("Retained profile reader interrupted")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, interrupted)
    signal.signal(signal.SIGINT, interrupted)
    main()
