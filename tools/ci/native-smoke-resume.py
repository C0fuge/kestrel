#!/usr/bin/env python3
"""Verify one retained compiler artifact and run correctness smokes without rebuilding an engine."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import stat
import subprocess
import tarfile
import time
import zipfile


HERE = Path(__file__).resolve().parent
BUILD = runpy.run_path(str(HERE / "native-compiler-build.py"))
REPO = "C0fuge/kestrel"
INPUT_RUN = 46062127296
INPUT_SOURCE = "c644c75de1f81a73c7e21ad5d04f6bb5eb5b9bae"
INPUT_ARTIFACT = 15230328996
INPUT_SHA = "078f77f4cd9a075b3a9cb8339e6f883feaeb0bc0a3ff7187469e1a252a93543d"
SOURCE_SHA = "2f5734a5af73f3f56d43ae57cc54483b9f53b3e143e015dad7291dbf22a3db8f"
EXTENSION_ASSET = 680307923
EXTENSION_SHA = "de7b2385bb78f3c2a2e11ab7916a90e17b091b3857acf52881808bddb4758da5"
EXTENSION_PAYLOADS = {
    "httpfs": {"sha256": "ff36e7d2561e21b958c243c6bd5f6a10cfc055a98ea76c0280b94728b57588e2", "bytes": 21580734},
    "iceberg": {"sha256": "2bdd905d59f589443ac6de471be5bd62612622ef57c5efa16ad19686653bf13f", "bytes": 50827374},
    "avro": {"sha256": "b20da226f598bffdca32811b10332b7bf492b20d4ee99096d1bbc02cf72d2f43", "bytes": 12081526}}
BINARIES = {
    "gcc": {"duckdb_jdbc.jar": "6a2ab968668568ffacc82090e152ff7b598e1bc83801181bc25bc84c25664951",
            "libduckdb_java.so_linux_amd64": "069514bdb482d69a14d9cbc10264f239fe102b4659acffe294fe07836825e7c0",
            "duckdb_jdbc_tests.jar": "9e8dfb9915a96284d399362f90415b4c36fc2b32ee7013dd073c09eacdb39d49"},
    "clang": {"duckdb_jdbc.jar": "be4a51b50c82bfafa1f04d65cd030a5cd08cb8c1d5d8bec18db6b70dc29857ed",
              "libduckdb_java.so_linux_amd64": "abba3ff7e32631a397ee9dde15bc3fe40fb43eefc18c43160444ccaa3de90e0a",
              "duckdb_jdbc_tests.jar": "07b06b8c92d50ab660667ae7fd3b044a8da78c0738e0321d5b962d2b5166e929"},
    "stock": {"duckdb_jdbc.jar": BUILD["STOCK_JAR"], "libduckdb_java.so_linux_amd64": BUILD["STOCK_NATIVE"]}}


def require(condition, message):
    """Reject evidence that does not identify the approved retained inputs."""
    if not condition:
        raise ValueError(message)


def read(path):
    """Read retained JSON metadata."""
    return json.loads(path.read_text())


class WorkBudget:
    """Keep one monotonic work deadline, leaving the step's finalization reserve untouched."""

    def __init__(self, seconds, evidence):
        """Start the shared work clock before setup, fetches or native inspection."""
        self.started = time.monotonic()
        self.deadline = self.started + seconds
        self.evidence = evidence
        BUILD["save"](evidence / "work-budget.json", {"work_seconds": seconds,
                      "step_seconds": 1500, "finalization_reserve_seconds": 1500 - seconds,
                      "process_stop_reserve_seconds": 12})

    def expire(self, label):
        """Record budget exhaustion as failure, independently of any partial smoke evidence."""
        path = self.evidence / "budget-expired.json"
        if not path.exists():
            BUILD["save"](path, {"ok": False, "label": label, "error_type": "WorkBudgetExpired",
                          "elapsed_seconds": time.monotonic() - self.started})
        raise TimeoutError("Overall work budget expired: " + label)

    def timeout(self, maximum, label):
        """Clamp every child wait while retaining time to terminate that command's process group."""
        remaining = self.deadline - time.monotonic() - 12
        if remaining <= 0:
            self.expire(label)
        return min(maximum, remaining)

    def check(self, label):
        """Reject completion after the common work deadline, including non-process verification."""
        if time.monotonic() >= self.deadline:
            self.expire(label)


def bounded_run(argv, prefix, timeout, budget=None):
    """Use the existing command controller with the remaining shared work allowance."""
    allowed = budget.timeout(timeout, prefix.name) if budget else timeout
    if budget:
        BUILD["save"](prefix.with_suffix(".budget.json"), {"requested_seconds": timeout,
                      "allowed_seconds": allowed, "deadline_limited": allowed < timeout})
    try:
        BUILD["run"](argv, prefix, timeout=allowed)
    except Exception:
        status = prefix.with_suffix(".status.json")
        if budget and allowed < timeout and status.is_file() and read(status)["status"] == 124:
            budget.expire(prefix.name)
        raise
    if budget:
        budget.check(prefix.name)


def fetch(argv, destination, evidence, label, timeout=300, budget=None):
    """Keep every public response, command and failure while stopping only its own process group."""
    BUILD["save"](evidence / (label + ".command.json"), argv)
    process = None
    result = {"start_epoch_ns": time.time_ns()}
    allowed = budget.timeout(timeout, label) if budget else timeout
    result.update(timeout_seconds=allowed, deadline_limited=allowed < timeout)
    try:
        with destination.open("xb") as output, (evidence / (label + ".stderr")).open("xb") as errors:
            process = subprocess.Popen(argv, stdout=output, stderr=errors, start_new_session=True)
            result["status"] = process.wait(timeout=allowed)
            require(result["status"] == 0, "Input command failed: " + label)
            if budget:
                budget.check(label)
    except subprocess.TimeoutExpired:
        result["failure"] = "CommandTimeout"
        if budget and allowed < timeout:
            result["budget_expired"] = True
            budget.expire(label)
        raise
    except BaseException as error:
        result["failure"] = type(error).__name__ + ": " + str(error)
        raise
    finally:
        if process is not None and process.poll() is None:
            BUILD["stop_process"](process)
        result.update(end_epoch_ns=time.time_ns(), status=process.returncode if process else None)
        BUILD["save"](evidence / (label + ".status.json"), result)


def verify_metadata(run, artifact, extension):
    """Bind downloaded bytes to the exact failed build and mirrored signed-extension asset."""
    require(run["id"] == INPUT_RUN and run["head_sha"] == INPUT_SOURCE and run["run_attempt"] == 1
            and run["event"] == "workflow_dispatch" and run["status"] == "completed"
            and run["conclusion"] == "failure", "Unexpected original native run")
    require(artifact["id"] == INPUT_ARTIFACT and artifact["workflow_run"]["id"] == INPUT_RUN
            and artifact["workflow_run"]["head_sha"] == INPUT_SOURCE and not artifact["expired"]
            and artifact["digest"] == "sha256:" + INPUT_SHA
            and artifact["name"] == "native-compiler-build-smoke-46062127296-1", "Unexpected original artifact")
    require(extension["id"] == EXTENSION_ASSET and extension["digest"] == "sha256:" + EXTENSION_SHA
            and extension["name"] == "duckdb-extensions-v1.5.6.tar.zst"
            and extension["size"] == 36514797, "Unexpected mirrored extension asset")


def unpack_input(archive, destination, expected_sha=INPUT_SHA):
    """Extract the immutable archive only after digest, uniqueness and regular-path checks."""
    require(BUILD["digest"](archive) == expected_sha, "Original artifact SHA-256 differs")
    destination.mkdir()
    with zipfile.ZipFile(archive) as source:
        names = source.namelist()
        require(len(names) == len(set(names)) and source.testzip() is None, "Invalid input ZIP")
        for item in source.infolist():
            path = Path(item.filename)
            require(not path.is_absolute() and ".." not in path.parts
                    and not stat.S_ISLNK(item.external_attr >> 16), "Unsafe input ZIP member")
        source.extractall(destination)
    return destination


def verify_manifests(root):
    """Require both exact input file sets and every retained digest before any native execution."""
    files = {str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()}
    result = {}
    for name, excluded in (("SHA256SUMS", {"SHA256SUMS"}),
                           ("RAW-SHA256SUMS", {"SHA256SUMS", "RAW-SHA256SUMS", "workflow-cleanup.json"})):
        rows = {}
        for line in (root / name).read_text().splitlines():
            digest, path = line.split("  ", 1)
            require(path not in rows and re.fullmatch(r"[0-9a-f]{64}", digest), "Invalid input manifest entry")
            rows[path] = digest
        require(set(rows) == files - excluded, "Original manifest file set differs")
        for name_in_tree, digest in rows.items():
            require(BUILD["digest"](root / name_in_tree) == digest, "Original manifest digest differs")
        result[name] = len(rows)
    return result


def verify_contracts(root, evidence):
    """Recheck retained source, real compiler flags, resource bounds and exact binary payloads."""
    manifests = verify_manifests(root)
    plan = read(root / "plan.json")
    require(plan["mode"] == "build-smoke" and plan["jdbc_commit"] == BUILD["JDBC"]
            and plan["core_commit"] == BUILD["CORE"] and plan["base_image"] == BUILD["BASE"], "Source plan differs")
    require(BUILD["digest"](root / "jdbc-source.tar.gz") == SOURCE_SHA, "Source archive differs")
    source = read(root / "source-version-manifest.json")
    require(source["jdbc_commit"] == BUILD["JDBC"] and source["duckdb_commit"] == BUILD["CORE"]
            and source["duckdb_version"] == "v1.5.6" and source["snappy_sha256"] == BUILD["SNAPPY"], "Source graph differs")
    require(read(root / "preflight-result.json")["ok"] is True
            and read(root / "failure.json") == {"error_type": "HTTPError", "message": "HTTP Error 403: Forbidden"},
            "Unexpected original failure stage")
    projection = evidence / "compiler-contract"
    projection.mkdir()
    for compiler in ("gcc", "clang"):
        folder, target = root / compiler, projection / compiler
        target.mkdir()
        for name in ("effective.json", "macros.txt", "compile_commands.json", "gcc-toolchain-root.txt",
                     "gcc-install-dir.txt", "gcc-libgcc-file.txt", "default-config.json"):
            shutil.copyfile(folder / name, target / name)
        for path in folder.glob("default-config-*.cfg"):
            shutil.copyfile(path, target / path.name)
        require(BUILD["digest"](folder / "compile_commands.json") == BUILD["digest"](folder / "build-compile_commands.json"),
                "Compiler commands changed during build")
        for phase in ("configure", "build"):
            BUILD["RESOURCES"]["verify"](folder, phase)
            status = read(folder / (phase + ".status.json"))
            state = json.loads(read(folder / (phase + "-container-state.json"))["stdout"])
            require(status["status"] == 0 and state["ExitCode"] == 0 and state["OOMKilled"] is False,
                    "Original native phase did not complete")
            for edge in ("before", "exit"):
                events = read(folder / (phase + "-cgroup-" + edge + ".json"))["files"]["memory.events"]["text"]
                counts = dict(line.split() for line in events.splitlines())
                require(all(counts.get(name) == "0" for name in ("oom", "oom_kill", "oom_group_kill")), "Original phase OOM")
    BUILD["check_probes"](projection)
    require(read(projection / "verified-compiler-probes.json") == read(root / "verified-compiler-probes.json"),
            "Retained compiler proof differs")
    for variant, values in BINARIES.items():
        for name, digest in values.items():
            require(BUILD["digest"](root / variant / name) == digest, "Original native/JAR payload differs")
        with zipfile.ZipFile(root / variant / "duckdb_jdbc.jar") as archive:
            with archive.open("libduckdb_java.so_linux_amd64") as payload:
                require(hashlib.file_digest(payload, "sha256").hexdigest() == values["libduckdb_java.so_linux_amd64"],
                        "Retained JAR and JNI library disagree")
    BUILD["save"](evidence / "input-contract-verified.json", {"ok": True, "manifests": manifests,
                  "source_archive_sha256": SOURCE_SHA, "binaries": BINARIES, "engine_rebuilt": False})


def select_extensions(archive, target, evidence):
    """Copy only unique regular versioned signed-extension payloads from the pinned tar."""
    target.mkdir()
    identities = {}
    with tarfile.open(archive) as source:
        members = source.getmembers()
        for item in members:
            path = Path(item.name)
            require(not path.is_absolute() and ".." not in path.parts, "Unsafe extension archive path")
        for name, expected in EXTENSION_PAYLOADS.items():
            suffix = ("v1.5.6", "linux_amd64", name + ".duckdb_extension")
            choices = [item for item in members if tuple(Path(item.name).parts[-3:]) == suffix]
            require(len(choices) == 1 and choices[0].isfile(), "Missing, ambiguous or linked extension payload")
            path = target / (name + ".duckdb_extension")
            with source.extractfile(choices[0]) as payload, path.open("xb") as output:
                shutil.copyfileobj(payload, output)
            require(BUILD["digest"](path) == expected["sha256"] and path.stat().st_size == expected["bytes"],
                    "Signed extension child identity differs: " + name)
            path.chmod(0o444)
            identities[name] = {**expected,
                                "signature_check": "Required by unchanged signed LOAD, including the iceberg Avro dependency"}
    BUILD["save"](evidence / "shared-extensions.json", identities)
    return identities


def inspect_elf(path, prefix, budget=None):
    """Retain actual ELF headers, dependencies and version requirements before loading JNI."""
    bounded_run(["readelf", "-h", "-n", "-d", "-V", str(path)], prefix, timeout=30, budget=budget)
    text = prefix.with_suffix(".log").read_text()
    require(re.search(r"Class:\s+ELF64", text) and re.search(r"Type:\s+DYN\b", text)
            and re.search(r"Machine:.*X86-64", text) and "little endian" in text, "Unexpected JNI ELF contract")


def jar_inventory(root):
    """Describe class and resource differences without treating whole-JAR controls as compiler-only proof."""
    entries = {}
    for variant in BINARIES:
        with zipfile.ZipFile(root / variant / "duckdb_jdbc.jar") as archive:
            entries[variant] = {item.filename: hashlib.sha256(archive.read(item)).hexdigest()
                                for item in archive.infolist() if not item.is_dir()
                                and not Path(item.filename).name.startswith("libduckdb_java")}
    result = {}
    for kind in ("classes", "resources"):
        values = {variant: {name: digest for name, digest in rows.items()
                            if name.endswith(".class") == (kind == "classes")} for variant, rows in entries.items()}
        comparisons = {}
        for first, second in (("gcc", "clang"), ("stock", "gcc"), ("stock", "clang")):
            a, b = values[first], values[second]
            shared = a.keys() & b.keys()
            differences = {"unchanged": sorted(name for name in shared if a[name] == b[name]),
                           "changed": sorted(name for name in shared if a[name] != b[name]),
                           "A_only": sorted(a.keys() - b.keys()), "B_only": sorted(b.keys() - a.keys())}
            comparisons[first + "-vs-" + second] = {**differences,
                "counts": {name: len(rows) for name, rows in differences.items()}}
        result[kind] = {"entries": values, "comparisons": comparisons}
    BUILD["save"](root / "jar-entry-comparison.json", result)
    return result


def run_smokes(root, output, extensions, budget=None):
    """Prepare every verified binary before running all existing correctness gates and retaining failures."""
    common = output / "common"
    for variant in ("gcc", "stock", "clang"):
        folder = output / variant
        folder.mkdir()
        for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
            shutil.copyfile(root / variant / name, folder / name)
            require(BUILD["digest"](folder / name) == BINARIES[variant][name], "Copied native input changed")
            (folder / name).chmod(0o444)
        inspect_elf(folder / "libduckdb_java.so_linux_amd64", folder / "input-elf", budget=budget)
    jar_inventory(output)
    corpus = common / "fixture.parquet"
    corpus_sha, failed = None, []
    for variant in ("gcc", "stock", "clang"):
        folder = output / variant
        try:
            bounded_run(["bash", str(HERE / "native-compiler/smoke.sh"), str(folder), str(corpus),
                          str(common / "extensions"), str(common / "upstream-tests.jar")], output / (variant + "-smoke"), timeout=600, budget=budget)
            BUILD["verify_smoke"](folder)
            require(read(folder / "smoke/avro-loaded.json")["sha256"] == EXTENSION_PAYLOADS["avro"]["sha256"],
                    "Actual mapped Avro dependency differs")
            if budget:
                budget.check(variant + "-verification")
            for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
                require(BUILD["digest"](folder / name) == BINARIES[variant][name], "Native input changed during smoke")
            current = BUILD["digest"](corpus)
            require(corpus_sha is None or current == corpus_sha, "Common corpus bytes changed")
            for name, identity in extensions.items():
                require(BUILD["digest"](common / "extensions" / (name + ".duckdb_extension")) == identity["sha256"], "Common signed extension bytes changed")
        except Exception as error:
            failed.append(variant)
            BUILD["save"](output / (variant + "-smoke-failure.json"),
                          {"error_type": type(error).__name__, "message": str(error)})
        finally:
            if variant == "gcc" and corpus.is_file():
                corpus_sha = BUILD["digest"](corpus)
                BUILD["save"](common / "input-identity.json", {"writer": "gcc", "sha256": corpus_sha,
                              "bytes": corpus.stat().st_size, "readers": ["gcc", "stock", "clang"]})
    require(not failed, "Correctness smoke failed: " + ",".join(failed))
    runtimes = {variant: read(output / variant / "smoke/libstdcxx-runtime.json") for variant in BINARIES}
    require(len({value["sha256"] for value in runtimes.values()}) == 1, "Actual mapped runtimes differ")
    if budget:
        budget.check("all-three-smokes")
    return {"corpus_sha256": corpus_sha, "mapped_runtimes": runtimes}


def finalize(output, outcome):
    """Seal retained partial evidence even if the work controller never reached its finally block."""
    if not output.is_dir():
        return
    path = output / "workflow-finalization.json"
    if not path.exists():
        BUILD["save"](path, {"work_step_outcome": outcome, "raw_seal_present": (output / "RAW-SHA256SUMS").exists(),
                      "result_present": (output / "result.json").exists(), "epoch_ns": time.time_ns()})
    if not (output / "result.json").exists() and not (output / "failure.json").exists():
        BUILD["save"](output / "failure.json", {"phase": "workflow-finalization", "error_type": "ControllerIncomplete",
                      "message": "Controller ended before producing a result or failure; partial evidence only"})
    if not (output / "SHA256SUMS").exists():
        BUILD["seal"](output)


def main():
    """Resume only the pinned retained binaries; download and identity success never imply smoke success."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--work-seconds", type=int, default=1320)
    parser.add_argument("--finalize", action="store_true")
    parser.add_argument("--step-outcome", default="unknown")
    args = parser.parse_args()
    if args.finalize:
        finalize(args.output.resolve(), args.step_outcome)
        return
    require(args.work is not None and 60 <= args.work_seconds <= 1320, "Work path and 60..1320-second allowance required")
    require(os.environ.get("GITHUB_ACTIONS") == "true" and os.getuid() != 0, "Smoke continuation runs only on a non-root GitHub runner")
    output, work = args.output.resolve(), args.work.resolve()
    output.mkdir(parents=True, exist_ok=False)
    phase = "setup"
    budget = WorkBudget(args.work_seconds, output)
    try:
        work.mkdir(parents=True, exist_ok=False)
        BUILD["SYSTEM"]["save_host_snapshot"](output / "host-before.json", output)
        bounded_run(["lscpu"], output / "hardware", timeout=30, budget=budget)
        bounded_run(["java", "-version"], output / "java-version", timeout=30, budget=budget)
        controls = output / "controls"
        controls.mkdir()
        for name in ("native-smoke-resume.py", "native-compiler-build.py", "benchmark-system.py", "native-compiler/effective.py",
                     "native-compiler/resources.py", "native-compiler/smoke.sh", "native-compiler/NativeCompilerSmoke.java",
                     "native-compiler/BoundedUpstreamSmoke.java", "native-compiler/pom.xml"):
            target = controls / name
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copyfile(HERE / name, target)
        for name in ("TpchChecksum.java", "TpchArrowValues.java"):
            shutil.copyfile(HERE.parent.parent / "flight-server/src/test/java/pro/surpin/data/arrowflight/server" / name,
                            controls / name)
        inputs = output / "inputs"
        inputs.mkdir()
        phase = "input-download"
        requests = (("run.json", f"repos/{REPO}/actions/runs/{INPUT_RUN}"),
                    ("artifact.json", f"repos/{REPO}/actions/artifacts/{INPUT_ARTIFACT}"),
                    ("extension-asset.json", f"repos/{REPO}/releases/assets/{EXTENSION_ASSET}"))
        for name, endpoint in requests:
            fetch(["gh", "api", endpoint], inputs / name, output, "fetch-" + name, budget=budget)
        verify_metadata(*(read(inputs / name) for name, _ in requests))
        original = inputs / "native-build.zip"
        fetch(["gh", "api", f"repos/{REPO}/actions/artifacts/{INPUT_ARTIFACT}/zip"], original, output, "fetch-native-build", budget=budget)
        original.chmod(0o444)
        phase = "input-verification"
        root = unpack_input(original, work / "original")
        verify_contracts(root, output)
        budget.check("input-verification")
        for path in root.rglob("*"):
            if path.is_file():
                path.chmod(0o444)
        for path in sorted((path for path in root.rglob("*") if path.is_dir()), reverse=True):
            path.chmod(0o555)
        root.chmod(0o555)
        phase = "signed-extension-download"
        archive = inputs / "extensions.tar.zst"
        fetch(["gh", "api", "-H", "Accept: application/octet-stream",
               f"repos/{REPO}/releases/assets/{EXTENSION_ASSET}"], archive, output, "fetch-extensions", budget=budget)
        require(BUILD["digest"](archive) == EXTENSION_SHA, "Mirrored extension archive SHA-256 differs")
        archive.chmod(0o444)
        tar = work / "extensions.tar"
        fetch(["zstd", "-d", "-c", str(archive)], tar, output, "decompress-extensions", timeout=60, budget=budget)
        common = output / "common"
        common.mkdir()
        extensions = select_extensions(tar, common / "extensions", common)
        shutil.copyfile(root / "gcc/duckdb_jdbc_tests.jar", common / "upstream-tests.jar")
        phase = "native-smokes"
        verified = run_smokes(root, output, extensions, budget=budget)
        BUILD["save"](output / "result.json", {"ok": True, "mode": "artifact-smoke-only", "engine_rebuilt": False,
                      "input_run": INPUT_RUN, "input_artifact": INPUT_ARTIFACT, "input_sha256": INPUT_SHA,
                      "smokes_run": True, **verified,
                      "scope": "Three correctness/upstream/cancellation/signed-load smokes; no performance or adoption claim"})
    except BaseException as error:
        BUILD["save"](output / "failure.json", {"phase": phase, "error_type": type(error).__name__, "message": str(error)})
        raise
    finally:
        try:
            BUILD["SYSTEM"]["save_host_snapshot"](output / "host-after.json", output)
        finally:
            BUILD["seal"](output, "RAW-SHA256SUMS")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, BUILD["interrupted"])
    signal.signal(signal.SIGINT, BUILD["interrupted"])
    main()
