#!/usr/bin/env python3
"""Run one fixed descriptive paired screen against audited retained server packages."""
import argparse
import copy
import hashlib
import importlib.util
import json
import os
from pathlib import Path, PurePosixPath
import re
import shutil
import stat
import subprocess
import time
import zipfile

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("prefix_network_replay", HERE / "arrow-prefix-network-replay.py")
REPLAY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(REPLAY)
SERVER, CONSUMER, BASE, INPUTS = REPLAY.SERVER, REPLAY.CONSUMER, REPLAY.BASE, REPLAY.INPUTS
NETWORK = {"run": 46841885013, "artifact": 15585595374, "attempt": 1,
           "sha": "00b737cdffd135087c26585a2b535a6e5040a24f", "bytes": 4496386,
           "sha256": "1e3018ea44aa14ad2fc11584e422104eaeb75f289d48d4c75f77b12e7ea40dec"}
AUDIT = "b7849aa6bad80f8110e59213b022fb6d3243e4d9e3fc3e58456927e9d47f4ea4"
NETWORK_PREFIX = "arrow-prefix-network-replay/"
CLIENT_FILES = {"PrefixPackagedClient.java", "PrefixPairedLoad.java", "PrefixProcessMetrics.java"}
TRIALS = (("r1-A", "control"), ("r1-B", "patched"), ("r2-B", "patched"), ("r2-A", "control"))
FIXED = {"rounds": [["A", "B"], ["B", "A"]], "clients": [1, 8, 32], "warmup_seconds": 20,
         "seconds": 15, "heavy_every": 4, "zero_copy": True, "server_threads": 1,
         "resource_profile": "balanced", "result_mode": "complete", "client_mode": "prepared",
         "cpu_count": 4, "memory_bytes": 8 * 1024**3, "swap_bytes": 8 * 1024**3,
         "pids": 256, "sample_interval_ms": 1000}


def profile_checked(profile):
    """Permit only the reviewed finite profile and three exact external client source identities."""
    if (profile.get("approved_for_one_fixed_screen") is not True
            or profile.get("network_proof") != NETWORK or profile.get("independent_network_audit_sha256") != AUDIT
            or profile.get("adoption_allowed") is not False or profile.get("distribution_ready") is not False):
        raise ValueError("The successful network proof has not approved this fixed screen")
    for key, expected in FIXED.items():
        if type(profile.get(key)) is not type(expected) or profile[key] != expected:
            raise ValueError("Fixed paired screening profile differs: " + key)
    if any(type(value) is not int for value in profile["clients"]):
        raise ValueError("Fixed concurrency values must be literal integers")
    sources = profile.get("client_sources", {})
    if not isinstance(sources, dict) or set(sources) != CLIENT_FILES or any(not isinstance(value, str) or not re.fullmatch(r"[a-f0-9]{64}", value)
                                           for value in sources.values()):
        raise ValueError("Screen client source identities are incomplete")
    return profile


def network_metadata(run, artifact):
    """Require the exact completed successful network replay and its unexpired artifact."""
    if (run.get("id") != NETWORK["run"] or run.get("head_sha") != NETWORK["sha"]
            or type(run.get("run_attempt")) is not int or run["run_attempt"] != 1
            or run.get("status") != "completed" or run.get("conclusion") != "success"
            or run.get("event") != "workflow_dispatch" or run.get("head_branch") != "ci/arrow-prefix-proof-20261202"
            or run.get("path") != ".github/workflows/arrow-prefix-network-replay.yml"
            or artifact.get("id") != NETWORK["artifact"] or artifact.get("expired") is not False
            or artifact.get("size_in_bytes") != NETWORK["bytes"]
            or artifact.get("digest") != "sha256:" + NETWORK["sha256"]
            or artifact.get("workflow_run", {}).get("id") != NETWORK["run"]
            or artifact.get("workflow_run", {}).get("head_sha") != NETWORK["sha"]):
        raise ValueError("Successful network proof metadata differs")


def extract_network(archive_path, destination, receipt, expected=None):
    """Verify every original network file and CRC while retaining its small evidence in an owned cache."""
    expected = NETWORK if expected is None else expected
    if (archive_path.is_symlink() or not archive_path.is_file() or archive_path.stat().st_size != expected["bytes"]
            or BASE.digest(archive_path) != expected["sha256"]):
        raise ValueError("Successful network archive size or hash differs")
    if destination.exists() or any(path.is_symlink() for path in (destination, *destination.parents)):
        raise ValueError("Network proof cache is not a new ordinary owned path")
    destination.mkdir()
    selected, sealed, total = {}, {}, 0
    with zipfile.ZipFile(archive_path) as archive:
        infos = archive.infolist()
        if len(infos) > 10000 or len({item.filename for item in infos}) != len(infos):
            raise ValueError("Duplicate or excessive successful network members")
        for item in infos:
            path, mode = PurePosixPath(item.filename), item.external_attr >> 16
            total += item.file_size
            if (path.is_absolute() or ".." in path.parts or "\\" in item.filename
                    or any(ord(char) < 32 for char in item.filename) or item.file_size > 512 * 1024**2
                    or total > 1024**3 or stat.S_IFMT(mode) not in (0, stat.S_IFREG, stat.S_IFDIR)):
                raise ValueError("Unsafe successful network archive")
        seal_name = NETWORK_PREFIX + "SHA256SUMS"
        seal = archive.read(seal_name)
        if len(seal) > 8 * 1024**2:
            raise ValueError("Excessive successful network seal")
        for line in seal.decode().splitlines():
            digest, separator, name = line.partition("  ")
            path = PurePosixPath(name)
            if (not separator or not re.fullmatch(r"[a-f0-9]{64}", digest) or name in sealed
                    or path.is_absolute() or ".." in path.parts or "\\" in name or name == "SHA256SUMS"):
                raise ValueError("Malformed successful network seal")
            sealed[name] = digest
        actual = {item.filename[len(NETWORK_PREFIX):] for item in infos
                  if item.filename.startswith(NETWORK_PREFIX) and item.filename != seal_name and not item.is_dir()}
        if actual != sealed.keys():
            raise ValueError("Successful network seal omits or adds files")
        for item in infos:
            if item.is_dir():
                continue
            name = item.filename.removeprefix(NETWORK_PREFIX)
            wanted = item.filename.startswith(NETWORK_PREFIX) and item.filename != seal_name
            digest = hashlib.sha256()
            target = destination / name if wanted else None
            if target:
                target.parent.mkdir(parents=True, exist_ok=True)
            with archive.open(item) as incoming:
                if target:
                    with target.open("xb") as outgoing:
                        while block := incoming.read(1024**2):
                            digest.update(block)
                            outgoing.write(block)
                else:
                    while block := incoming.read(1024**2):
                        digest.update(block)
            if wanted:
                if digest.hexdigest() != sealed[name]:
                    raise ValueError("Successful network raw member differs from its seal")
                selected[name] = {"sha256": digest.hexdigest(), "bytes": item.file_size}
    BASE.save(receipt, {"source": NETWORK, "raw_seal_sha256": SERVER.sha_bytes(seal),
              "sealed_files_verified": len(sealed), "zip_members_crc_verified": len(infos),
              "selected_files": selected, "archive_reuploaded": False, "selected_inputs_reuploaded": False})
    (receipt.parent / "network-raw-SHA256SUMS.txt").write_bytes(seal)
    return selected


def successful_cleanup(value):
    """Accept only the completed owned no-OOM stop/removal contract."""
    return (value.get("stopped") is True and value.get("removed") is True
            and value.get("oom_killed") is False
            and all(type(value.get(key)) is int and value[key] == 0 for key in ("exit_code", "stop_status", "remove_status")))


def normalized_native(roles):
    """Compare only the eight explicit runtime roles while retaining full raw mappings separately."""
    expected = {"duckdb", "libstdcxx", "libc", "libm", "libgcc", "libpthread", "libdl", "loader"}
    if not isinstance(roles, dict) or set(roles) != expected:
        raise ValueError("Explicit native role inventory differs")
    result = {}
    for name, row in roles.items():
        if row.get("status") == "unmapped":
            result[name] = {"status": "unmapped"}
        elif (row.get("status") == "mapped" and type(row.get("bytes")) is int and row["bytes"] > 0
              and isinstance(row.get("sha256"), str) and re.fullmatch(r"[a-f0-9]{64}", row["sha256"])):
            result[name] = {key: row[key] for key in ("status", "sha256", "bytes")}
        else:
            raise ValueError("Malformed explicit native role")
    return result


def launch_identity(folder, summary, prior, original, graph, package, classes, prefix="/prior", client_log=None):
    """Rebind actual client/server class logs and native mappings to the exact retained input bytes."""
    server_jars = [package, *sorted((package.parent / "libs").glob("*.jar"))]
    paths = {path: prefix + "/" + str(path.relative_to(prior)) for path in server_jars}
    providers = CONSUMER.verify_providers(folder / "server-classes.log", server_jars, paths, SERVER.SERVER_CLASSES)
    source_jars = [prior / row["file"] for _, row in CONSUMER.ordered_items(graph)]
    expected = SERVER.provider_class_hashes(source_jars, (*CONSUMER.PROVIDERS, "org.duckdb.DuckDBDriver"))
    for name in SERVER.SERVER_CLASSES[-3:]:
        expected[name] = classes["flight-server/target/classes/" + name.replace(".", "/") + ".class"]
    if any(providers[name]["class_sha256"] != expected[name] for name in SERVER.SERVER_CLASSES):
        raise ValueError("Actual ranked server loaded a different reviewed or compiled class")
    client_jars = [prior / row["file"] for _, row in CONSUMER.ordered_items(original)]
    client_paths = {path: prefix + "/" + str(path.relative_to(prior)) for path in client_jars}
    client_log = folder.parent / "client-classes.log" if client_log is None else client_log
    client = CONSUMER.verify_providers(client_log, client_jars, client_paths, CONSUMER.PROVIDERS[:2])
    for name, row in client.items():
        actual = summary.get("client_providers", {}).get(name, {})
        if actual.get("resource_count") != 1 or any(actual.get(key) != row[key] for key in ("jar_sha256", "class_sha256")):
            raise ValueError("Ranked client provider evidence differs")
    native = summary.get("native", {})
    if (native.get("pid") != summary.get("server_process", {}).get("pid")
            or native.get("maps_sha256") != BASE.digest(folder / "server-maps-before-stop.log")):
        raise ValueError("Actual native mapping is not bound to the exact owned server")
    return {"server": providers, "client": client, "native": normalized_native(native.get("roles", {}))}


def network_checked(root, prior, reviewed, original, graphs, packages, classes, policy):
    """Recheck the approved four-launch correctness result before permitting any measured actor."""
    result = REPLAY.read_json(root, "result.json")
    if (result.get("ok") is not True or result.get("network_launches") != 4
            or result.get("cases_per_launch") != 10 or result.get("prior_focused_tests") != 16
            or result.get("external_runtime_jars") != 115 or result.get("package_entries") != 59217
            or result.get("server_source") != CONSUMER.SERVER or result.get("prior_package_source") != REPLAY.UPSTREAM
            or result.get("image_ref") != REPLAY.read_json(INPUTS, "pins.json")["image"]
            or result.get("java_runtime") != REPLAY.read_json(INPUTS, "pins.json")["java_runtime"]
            or any(result.get(key) is not False for key in ("benchmark_run", "sdk_recompiled", "package_built",
                                                           "focused_tests_run", "engine_built", "image_rebuilt",
                                                           "server_integrated", "distribution_ready"))):
        raise ValueError("Prior successful network result changed its proof scope")
    if (REPLAY.read_json(root, "finalization.json") != {"benchmark_run": False, "cleanup_present": True, "ok": True, "result_present": True}
            or not successful_cleanup(REPLAY.read_json(root, "cleanup.json"))):
        raise ValueError("Prior successful network finalization or cleanup differs")
    integrity = REPLAY.read_json(root, "input-integrity-after.json")
    before = REPLAY.read_json(root, "input-integrity-before.json")
    if integrity.get("ok") is not True or integrity.get("baseline_available") is not True or before.get("prior") != SERVER.file_inventory(prior):
        raise ValueError("Prior successful replay inputs differ from the actual retained cache")
    identities = {}
    for role in SERVER.ROLES:
        for mode in (False, True):
            label = role + ("-retaining" if mode else "-copy")
            folder = root / "runtime" / label
            summary = REPLAY.read_json(folder, "summary.json")
            plan = REPLAY.read_json(folder, "plan.json")
            SERVER.verify_client(summary, plan, policy["cases"])
            oracle_checked(REPLAY.read_json(folder, "enum-oracle-regression.json"))
            copied_log = folder.parent / (label + "-client-classes.log")
            identity = launch_identity(folder, summary, prior, original, graphs[role], packages[role],
                                       classes[role], client_log=copied_log)
            if identity["native"] != result.get("native_roles"):
                raise ValueError("Prior successful mapped runtime roles differ")
            identities[label] = identity
    return result, identities


def oracle_checked(value):
    """Require every live fixture's same-oracle positive and negative regression receipt."""
    names = {"missing-provider", "missing-encoding", "wrong-value-type", "unexpected-empty-domain",
             "unexpected-empty-row", "unexpected-empty-batch", "unexpected-empty-row-count",
             "unexpected-empty-null-count", "missing-populated-domain", "wrong-populated-domain"}
    rows = value.get("refused_examples", [])
    if value.get("ok") is not True or value.get("valid_examples") != 2 or len(rows) != 10 or set(rows) != names:
        raise ValueError("Fixed enum oracle regression is incomplete")


def before_warmup_checked(folder, summary, identities):
    """Require actual package, class and native identity before the first admitted warmup query."""
    before = REPLAY.read_json(folder, "before-warmup-identity.json")
    phases = json.loads((folder / "phases.json").read_text())
    if (not isinstance(phases, list) or not phases or phases[0].get("measured") is not False
            or before.get("ok") is not True or before.get("verified_before_warmup") is not True
            or type(before.get("nano_time")) is not int
            or before["nano_time"] > phases[0].get("admission_start_ns", -1)
            or before.get("pid") != summary["server_process"]["pid"]
            or before.get("server_start") != summary["server_process"]["start_instant"]
            or before.get("server_jar_sha256") != summary["server_process"]["server_jar_sha256"]):
        raise ValueError("Actual ranked server identity was not proved before warmup")
    actual = before.get("server_providers", {})
    if set(actual) != set(SERVER.SERVER_CLASSES):
        raise ValueError("Before-warmup provider inventory differs")
    for name, row in identities["server"].items():
        if any(actual[name].get(key) != row[key] for key in ("jar_sha256", "class_sha256")):
            raise ValueError("Before-warmup actual provider bytes differ")
        source = actual[name].get("source_jar")
        if source not in (row["provider"], row["provider"].removeprefix("file:")):
            raise ValueError("Before-warmup source JAR differs")
    native = before.get("native", {})
    if (native.get("pid") != before["pid"] or normalized_native(native.get("roles", {})) != identities["native"]
            or native.get("maps_sha256") != BASE.digest(folder / "server-maps-before-warmup.log")):
        raise ValueError("Before-warmup native mapping identity differs")
    resource = REPLAY.read_json(folder, "resource-summary.json")
    if (type(resource.get("samples")) is not int or resource["samples"] < 1
            or resource.get("interval_seconds") != 1 or resource.get("server_arrow_allocator_instrumented") is not False
            or resource.get("server_jmx", {}).get("status") not in ("available", "unavailable")
            or resource.get("server_jmx", {}).get("status") == "unavailable" and not resource["server_jmx"].get("reason")):
        raise ValueError("Periodic resource collection metadata is incomplete")
    for name in ("resources.jsonl", "phases.json"):
        path = folder / name
        if path.is_symlink() or not path.is_file() or path.stat().st_size == 0:
            raise ValueError("Required raw resource file is missing: " + name)
    return {"ok": True, "verified_before_warmup": True, "nano_time": before["nano_time"],
            "first_warmup_admission_ns": phases[0]["admission_start_ns"], "resource_samples": resource["samples"]}


def copy_frozen(source, destination):
    """Copy bounded ordinary generated bytes to a distinct new read-only input cache without hardlinks."""
    if destination.exists() or any(path.is_symlink() for path in (destination, *destination.parents)):
        raise ValueError("Frozen generated cache must be a new ordinary path")
    inventory = SERVER.file_inventory(source)
    if not inventory or len(inventory) > 4096:
        raise ValueError("Empty or excessive generated input tree")
    total = 0
    for name in inventory:
        path = source / name
        if path.is_symlink() or any(part.is_symlink() for part in path.parents) or not stat.S_ISREG(path.stat().st_mode):
            raise ValueError("Generated source contains a linked or special file")
        total += path.stat().st_size
        if path.stat().st_size > 256 * 1024**2 or total > 512 * 1024**2:
            raise ValueError("Generated input payload is excessive")
    shutil.copytree(source, destination, copy_function=shutil.copyfile)
    if SERVER.file_inventory(destination) != inventory:
        raise ValueError("Generated frozen copy differs")
    if any(os.path.samestat((source / name).stat(), (destination / name).stat()) for name in inventory):
        raise ValueError("Frozen generated inputs have a writable source inode alias")
    return inventory


def fixed_resources(affinity=None):
    """Pin every setup and ranked actor to the same first four available host CPUs."""
    allowed = sorted(os.sched_getaffinity(0) if affinity is None else affinity)
    if len(allowed) < 4:
        raise ValueError("The fixed screen requires four available host CPUs")
    return {"memory": 8 * 1024**3, "swap": 8 * 1024**3, "nano_cpus": 4000000000,
            "pids": 256, "cpu_set": ",".join(map(str, allowed[:4]))}


class Actor(CONSUMER.ConsumerProof):
    """Reuse exact existing owned lifecycle with explicit setup-write or ranked-read-only mounts."""

    def __init__(self, output, prior, data, compiled, resources, setup):
        """Bind only the parent's reviewed caches and the selected immutable resource contract."""
        super().__init__(output)
        self.prior, self.data, self.compiled = prior, data, compiled
        self.resources, self.setup = resources, setup
        (self.output / "models").mkdir()

    def run(self, label, command, timeout=180, required=True):
        """Replace the unused source mount and add no writable alias of ranked data or client classes."""
        if label == "create":
            old = str(self.prior) + ":/server:ro"
            if command[:2] != ["docker", "create"] or command.count(old) != 1:
                raise ValueError("Unexpected screened actor create command")
            mode = "" if self.setup else ":ro"
            command = [str(self.prior) + ":/prior:ro" if item == old else item for item in command]
            index = command.index(self.pins["image"])
            command = [*command[:index], "-v", str(self.data) + ":/screen-data" + mode,
                       "-v", str(self.compiled) + ":/classes" + mode, *command[index:]]
        return super().run(label, command, timeout, required)

    def start(self):
        """Start the bounded actor while proving its requested CPU and memory resources."""
        self.start_guest(self.prior, self.resources)

    def jfr_summaries(self):
        """Read both available recordings after client exit without hiding any earlier failure."""
        records = {}
        for label, relative in (("client", "runtime/client.jfr"), ("server", "runtime/trial/server.jfr")):
            path = self.output / relative
            if path.is_file() and not path.is_symlink():
                status, _ = self.run("jfr-summary-" + label, ["docker", "exec", self.container, "jfr", "summary", "/proof/" + relative], 60, required=False)
                records[label] = {"available": True, "bytes": path.stat().st_size, "sha256": BASE.digest(path), "summary_exit": status}
            else:
                records[label] = {"available": False, "reason": "recording file was not produced before owned cleanup"}
        BASE.save(self.output / "jfr-recordings.json", records)
        if any(not row.get("available") or row.get("summary_exit") != 0 for row in records.values()):
            raise ValueError("Both retained raw JFR recordings and readable summaries are required")


class PairedScreen(BASE.Proof):
    """Coordinate one setup and four separate measured actors without creating a parent runtime container."""

    def __init__(self, output):
        """Create exclusive parent evidence and its nonce-bound retained-input locations."""
        super().__init__(output)
        self.prior = self.output.parent / ("prefix-screen-prior-" + self.nonce)
        self.network = self.output.parent / ("prefix-screen-network-" + self.nonce)
        self.data = self.output.parent / ("prefix-screen-data-" + self.nonce)
        self.compiled = self.output.parent / ("prefix-screen-classes-" + self.nonce)
        self.active = None
        self.resources = fixed_resources()
        for name in ("models", "actor-starts", "actor-completions", "trials"):
            (self.output / name).mkdir()
        BASE.save(self.output / "workspace.json", {"nonce": self.nonce,
            "prior": self.prior.name, "network": self.network.name, "data": self.data.name,
            "compiled": self.compiled.name, "resources": self.resources})

    def begin(self, label, actor):
        """Claim one exact actor before its first runtime operation and forbid overlapping actors."""
        if self.active is not None or not re.fullmatch(r"setup|r[12]-[AB]", label):
            raise ValueError("Only one fixed owned actor may run at a time")
        relative = "setup" if label == "setup" else "trials/" + label
        if actor.output != self.output / relative:
            raise ValueError("Actor output is not the fixed relative evidence location")
        actor.deadline = min(actor.deadline, self.deadline - 120)
        BASE.save(self.output / "actor-starts" / (label + ".json"), {"label": label, "relative_output": relative,
                  "nonce": actor.nonce, "intended_container_name": actor.name, "image": actor.pins["image"]})
        self.active = (label, actor)

    def finish(self, failure=None):
        """Finalize only the exact active leaf and retain primary failures alongside cleanup evidence."""
        if self.active is None:
            return failure
        label, actor = self.active
        if failure is not None:
            BASE.save(actor.output / "failure.json", {"type": type(failure).__name__, "message": str(failure)})
        try:
            try:
                actor.snapshot("final")
            finally:
                actor.cleanup()
            if not successful_cleanup(REPLAY.read_json(actor.output, "cleanup.json")):
                raise ValueError("Owned leaf cleanup did not satisfy exit-zero/no-OOM/removal")
        except Exception as error:
            failure = failure or error
            BASE.save(actor.output / "cleanup-failure.json", {"type": type(error).__name__, "message": str(error)})
        BASE.save(actor.output / "finalization.json", {"ok": failure is None, "result_present": (actor.output / "work-result.json").is_file(),
                  "cleanup_present": (actor.output / "cleanup.json").is_file(), "benchmark_run": label != "setup"})
        BASE.seal(actor.output)
        BASE.save(self.output / "actor-completions" / (label + ".json"), {"label": label, "ok": failure is None,
                  "nonce": actor.nonce, "seal_sha256": BASE.digest(actor.output / "SHA256SUMS")})
        self.active = None
        return failure

    def integrity(self):
        """Compare all consumed frozen bytes even after partial measured work fails."""
        baseline = self.output / "frozen-inputs-before.json"
        if not baseline.is_file():
            return {"ok": False, "baseline_available": False, "scope": "Ranked inputs were not frozen before failure"}
        before = REPLAY.read_json(self.output, "frozen-inputs-before.json")
        actual = {"prior": SERVER.file_inventory(self.prior), "network": SERVER.file_inventory(self.network),
                  "data": SERVER.file_inventory(self.data), "compiled": SERVER.file_inventory(self.compiled),
                  "input": SERVER.file_inventory(self.output / "input")}
        changes = {label: sorted(name for name in set(before[label]) | set(actual[label])
                   if before[label].get(name) != actual[label].get(name)) for label in before}
        return {"ok": not any(changes.values()), "baseline_available": True, "changes": changes,
                "file_counts": {label: len(rows) for label, rows in actual.items()}}

    def work(self, package_archive, network_archive, receipts):
        """Validate proofs, compile/generate once, then execute the four fixed paired trials."""
        profile = profile_checked(REPLAY.read_json(INPUTS, "paired-screen-profile.json"))
        for name, digest in profile["client_sources"].items():
            if BASE.digest(INPUTS / name) != digest:
                raise ValueError("Ranked external client source changed")
        for name in (*CLIENT_FILES, "server-proof-inputs.json", "paired-screen-profile.json", "replay-package-review.json"):
            shutil.copyfile(INPUTS / name, self.output / "input" / name)
        shutil.copyfile(HERE / "arrow-prefix-screen-summary.py", self.output / "input/arrow-prefix-screen-summary.py")
        policy = REPLAY.read_json(self.output, "input/server-proof-inputs.json")
        if policy["fixture_sha256"] != profile["client_sources"]["PrefixPackagedClient.java"]:
            raise ValueError("Ranked fixture and ordinary proof fixture pin differ")
        for key in ("package", "network"):
            for name in ("run.json", "artifact.json", "download-receipt.json"):
                shutil.copyfile(receipts / key / name, self.output / "input" / (key + "-" + name))
        REPLAY.metadata(REPLAY.read_json(receipts / "package", "run.json"), REPLAY.read_json(receipts / "package", "artifact.json"))
        network_metadata(REPLAY.read_json(receipts / "network", "run.json"), REPLAY.read_json(receipts / "network", "artifact.json"))
        REPLAY.extract_prior(package_archive, self.prior, self.output / "input/prior-members.json")
        extract_network(network_archive, self.network, self.output / "input/network-members.json")
        reviewed, original, graphs, packages, classes, equivalent, tests, _ = REPLAY.validate_prior(self.prior,
            REPLAY.read_json(self.output, "input/replay-package-review.json"))
        proof, identities = network_checked(self.network, self.prior, reviewed, original, graphs, packages, classes, policy)
        BASE.save(self.output / "readiness.json", {"ok": True, "network_source": NETWORK, "package_source": REPLAY.UPSTREAM,
            "independent_network_audit_sha256": AUDIT, "prior_focused_tests": tests, "network_launches": 4,
            "cases_per_launch": 10, "package_equivalence": equivalent, "prior_actual_identities": identities,
            "no_prior_checks_rerun": True, "adoption_allowed": False})
        self.run("hardware-lscpu", ["lscpu"], required=False)
        self.run("hardware-uname", ["uname", "-srvm"], required=False)
        self.run("docker-version", ["docker", "version"], required=False)
        BASE.save(self.output / "profile.json", {**profile, "resources": self.resources,
                  "allowed_host_cpus": sorted(os.sched_getaffinity(0)), "trials": [{"label": label, "role": role} for label, role in TRIALS]})
        cp = ":".join("/prior/" + row["file"] for _, row in CONSUMER.ordered_items(original))
        setup_output = self.output / "setup"
        setup_output_data, setup_output_classes = setup_output / "screen-data", setup_output / "compiled-client"
        setup = Actor(setup_output, self.prior, setup_output_data, setup_output_classes, self.resources, True)
        setup_output_data.mkdir(); setup_output_classes.mkdir()
        for name in CLIENT_FILES:
            shutil.copyfile(INPUTS / name, setup.output / "input" / name)
        self.begin("setup", setup)
        failure = None
        try:
            setup.start()
            setup.guest("compile-screen-client", ["javac", "--add-modules=jdk.attach", "-proc:none", "--release", "21",
                "-classpath", cp, "-d", "/classes", *["/proof/input/" + name for name in sorted(CLIENT_FILES)]], 180)
            compiled = SERVER.file_inventory(setup_output_classes)
            if not compiled or any(set(compiled) & CONSUMER.jar_inventory(self.prior / row["file"]) for row in original.values()):
                raise ValueError("Screen client shadows an unchanged selected dependency")
            BASE.save(setup.output / "compiled-client.json", compiled)
            plan = {"mode": "generate-screen", "output_dir": "/proof/setup-result", "data_dir": "/screen-data",
                    "correctness_data_dir": "/prior/data", "java_runtime": setup.pins["java_runtime"]}
            BASE.save(setup.output / "models/generate-plan.json", plan)
            setup.guest("generate-screen-data", ["java", "--add-modules=jdk.attach", "-ea", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-classpath", "/classes:" + cp, "org.apache.arrow.flight.PrefixPackagedClient", "/proof/models/generate-plan.json"], 180)
            BASE.save(setup.output / "work-result.json", {"ok": True, "compiled_client_files": len(compiled), "package_built": False,
                "dataset_generated_once": True, "data_files": SERVER.file_inventory(setup_output_data)})
        except Exception as error:
            failure = error
        failure = self.finish(failure)
        if failure:
            raise failure
        copy_frozen(setup_output_data, self.data)
        copy_frozen(setup_output_classes, self.compiled)
        before = {"prior": SERVER.file_inventory(self.prior), "network": SERVER.file_inventory(self.network),
                  "data": SERVER.file_inventory(self.data), "compiled": SERVER.file_inventory(self.compiled),
                  "input": SERVER.file_inventory(self.output / "input")}
        BASE.save(self.output / "frozen-inputs-before.json", before)
        manifest_hash = BASE.digest(self.data / "data-manifest.json")
        outcomes = []
        for label, role in TRIALS:
            trial = Actor(self.output / "trials" / label, self.prior, self.data, self.compiled, self.resources, False)
            self.begin(label, trial)
            failure = None
            try:
                trial.start()
                package = packages[role]
                server_jars = [package, *sorted((package.parent / "libs").glob("*.jar"))]
                plan = {"mode": "screen", "output_dir": "/proof/runtime/trial", "role": role, "zero_copy": True,
                    "server_jar": "/prior/" + str(package.relative_to(self.prior)), "server_jar_sha256": BASE.digest(package),
                    "server_classpath_entries": ["/prior/" + str(path.relative_to(self.prior)) for path in server_jars],
                    "server_main": SERVER.MAIN, "data_dir": "/screen-data", "data_manifest_sha256": manifest_hash,
                    "java_runtime": trial.pins["java_runtime"], "server_class_log": "/proof/runtime/trial/server-classes.log",
                    "expected_server_class_sha256": reviewed["sdk_jars"][role]["class_sha256"],
                    "client_expected_core_jar_sha256": CONSUMER.JARS["original"][1],
                    "client_expected_core_class_sha256": reviewed["sdk_jars"]["control"]["class_sha256"],
                    "expected_native_sha256": {"duckdb": proof["native_sha256"]},
                    "client_jfr": "/proof/runtime/client.jfr",
                    "screen": {key: profile[key] for key in ("clients", "warmup_seconds", "seconds", "heavy_every")}}
                BASE.save(trial.output / "models/trial-plan.json", plan)
                command = ["java", "--add-modules=jdk.attach", "-ea", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                    "-XX:NativeMemoryTracking=summary", "-XX:FlightRecorderOptions=stackdepth=128",
                    "-XX:StartFlightRecording=filename=/proof/runtime/client.jfr,settings=profile,dumponexit=true",
                    "-Xlog:gc*:file=/proof/runtime/client-gc.log:time,uptime,level,tags",
                    "-Xlog:class+load=info:file=/proof/runtime/client-classes.log:time,uptime,level,tags",
                    "-classpath", "/classes:" + cp, "org.apache.arrow.flight.PrefixPackagedClient", "/proof/models/trial-plan.json"]
                client_failure = None
                try:
                    trial.guest("screen-client", command, 420)
                except Exception as error:
                    client_failure = error
                try:
                    trial.jfr_summaries()
                except Exception as error:
                    BASE.save(trial.output / "jfr-summary-failure.json", {"type": type(error).__name__, "message": str(error)})
                    client_failure = client_failure or error
                if client_failure:
                    raise client_failure
                folder = trial.output / "runtime/trial"
                summary = REPLAY.read_json(folder, "summary.json")
                SERVER.verify_client(summary, plan, policy["cases"], benchmark=True)
                oracle_checked(REPLAY.read_json(folder, "enum-oracle-regression.json"))
                metrics = REPLAY.read_json(folder, "screen-summary.json")
                if (metrics.get("ok") is not True or metrics.get("clients") != [1, 8, 32]
                        or any(metrics.get(key) != profile[key] for key in ("warmup_seconds", "seconds", "heavy_every"))
                        or metrics.get("workload_rows") != 400000 or len(metrics.get("phases", [])) != 6):
                    raise ValueError("Ranked helper did not complete the exact measured profile")
                identity = launch_identity(folder, summary, self.prior, original, graphs[role], package, classes[role])
                if identity["native"] != proof["native_roles"]:
                    raise ValueError("Ranked mapped runtime identities differ from the successful network proof")
                BASE.save(trial.output / "actual-identities.json", identity)
                BASE.save(trial.output / "before-warmup-validation.json", before_warmup_checked(folder, summary, identity))
                integrity = self.integrity()
                BASE.save(trial.output / "input-integrity-after.json", integrity)
                if not integrity["ok"]:
                    raise ValueError("Frozen inputs changed during a measured trial")
                BASE.save(trial.output / "work-result.json", {"ok": True, "role": role, "label": label,
                    "benchmark_run": True, "package_built": False, "profile_completed": True})
                outcomes.append({"label": label, "role": role, "ok": True})
            except Exception as error:
                failure = error
            failure = self.finish(failure)
            if failure:
                raise failure
        summary_command = ["python3", str(HERE / "arrow-prefix-screen-summary.py")]
        for label, _ in TRIALS:
            summary_command += ["--trial", label + "=" + str(self.output / "trials" / label / "runtime/trial")]
        summary_command += ["--output", str(self.output / "analysis")]
        self.run("paired-descriptive-summary", summary_command, 180)
        BASE.save(self.output / "result.json", {"ok": True, "benchmark_run": True, "trials": outcomes,
            "rounds": 2, "order": [list(value) for value in FIXED["rounds"]], "clients": [1, 8, 32],
            "seconds": 15, "warmup_seconds": 20, "heavy_every": 4, "zero_copy": True,
            "package_built": False, "sdk_recompiled": False, "engine_built": False, "image_rebuilt": False,
            "network_proof": NETWORK, "package_proof": REPLAY.UPSTREAM,
            "server_source": CONSUMER.SERVER, "server_integrated": False, "distribution_ready": False,
            "adoption_allowed": False, "scope": "One descriptive whole-package screen on separate server/client JVMs; no production QPS or significance"})


def actor_records(output):
    """Validate fixed relative leaf names and owner receipts before any interruption cleanup."""
    records = []
    if any((output / name).is_symlink() for name in ("actor-starts", "actor-completions")):
        raise ValueError("Linked parent actor receipt directory is refused")
    for path in sorted((output / "actor-starts").glob("*.json")):
        row = REPLAY.read_json(path.parent, path.name)
        label = row.get("label")
        relative = "setup" if label == "setup" else "trials/" + str(label)
        if (not isinstance(label, str) or not re.fullmatch(r"setup|r[12]-[AB]", label)
                or path.name != label + ".json" or row.get("relative_output") != relative):
            raise ValueError("Invalid fixed actor receipt")
        leaf, owner = CONSUMER.recovery_owner(output / relative)
        if any(row.get(key) != owner.get(key) for key in ("nonce", "intended_container_name", "image")):
            raise ValueError("Actor receipt does not own its leaf runtime")
        records.append((label, leaf, row))
    return records


def completion_checked(output, label, leaf, row):
    """Bind every leaf seal to its exclusive parent completion before trusting the aggregate."""
    completion = REPLAY.read_json(output / "actor-completions", label + ".json")
    allowed = {"label", "nonce", "ok", "seal_sha256", "interrupted"}
    final = REPLAY.read_json(leaf, "finalization.json") if (leaf / "finalization.json").is_file() else {}
    if (set(completion) - allowed or completion.get("label") != label or completion.get("nonce") != row["nonce"]
            or completion.get("seal_sha256") != BASE.digest(leaf / "SHA256SUMS")
            or type(completion.get("ok")) is not bool or completion["ok"] is not (final.get("ok") is True)
            or "interrupted" in completion and completion["interrupted"] is not True):
        raise ValueError("Actor completion does not bind its exact owned leaf seal")
    return completion


def workspace_paths(output, owner):
    """Locate only exact parent-nonce caches without linked ancestors or arbitrary saved absolute paths."""
    workspace = REPLAY.read_json(output, "workspace.json")
    if workspace.get("nonce") != owner["nonce"]:
        raise ValueError("Screen workspace owner differs")
    paths = {}
    for key, prefix in (("prior", "prefix-screen-prior-"), ("network", "prefix-screen-network-"),
                        ("data", "prefix-screen-data-"), ("compiled", "prefix-screen-classes-")):
        name = prefix + owner["nonce"]
        if workspace.get(key) != name:
            raise ValueError("Screen cache name differs from parent ownership")
        path = output.parent / name
        if any(part.is_symlink() for part in (path, *path.parents)):
            raise ValueError("Linked screen workspace cache is refused")
        paths[key] = path
    return paths


def finalize_parent(output, failure=None, recovered=False):
    """Clean only unfinished owned leaves, compare frozen bytes, and seal the aggregate without restarting work."""
    output, owner = CONSUMER.recovery_owner(output)
    if (output / "SHA256SUMS").is_file():
        BASE.recover(output)
        for label, leaf, row in actor_records(output):
            BASE.recover(leaf)
            completion_checked(output, label, leaf, row)
        return
    records = actor_records(output)
    unfinished = [row for row in records if not (row[1] / "SHA256SUMS").is_file()]
    if len(unfinished) > 1:
        raise ValueError("More than one unsealed actor cannot be adopted by interruption cleanup")
    for label, leaf, row in records:
        BASE.recover(leaf)
        completion = output / "actor-completions" / (label + ".json")
        if not completion.exists():
            BASE.save(completion, {"label": label, "nonce": row["nonce"], "ok": False,
                      "seal_sha256": BASE.digest(leaf / "SHA256SUMS"), "interrupted": True})
        completion_checked(output, label, leaf, row)
    if {path.stem for path in (output / "actor-completions").glob("*.json")} != {label for label, _, _ in records}:
        raise ValueError("Parent completion set contains an unowned actor")
    paths = workspace_paths(output, owner)
    if not (output / "frozen-inputs-after.json").is_file():
        baseline = output / "frozen-inputs-before.json"
        integrity = {"ok": False, "baseline_available": False}
        if baseline.is_file():
            before = REPLAY.read_json(output, baseline.name)
            actual = {**{key: SERVER.file_inventory(path) for key, path in paths.items()},
                      "input": SERVER.file_inventory(output / "input")}
            changes = {key: sorted(name for name in set(before[key]) | set(actual[key])
                       if before[key].get(name) != actual[key].get(name)) for key in before}
            integrity = {"ok": not any(changes.values()), "baseline_available": True, "changes": changes}
            if not integrity["ok"]:
                failure = failure or ValueError("Frozen screening inputs changed")
        BASE.save(output / "frozen-inputs-after.json", integrity)
    cleanups = {}
    for label, leaf, _ in records:
        if (leaf / "cleanup.json").is_file():
            cleanups[label] = REPLAY.read_json(leaf, "cleanup.json")
        elif (leaf / "cleanup-recovery.json").is_file():
            cleanups[label] = REPLAY.read_json(leaf, "cleanup-recovery.json")
        else:
            cleanups[label] = {"unavailable": True}
    all_clean = all(successful_cleanup(value) for value in cleanups.values())
    if not all_clean:
        failure = failure or ValueError("An owned actor did not retain successful cleanup")
    BASE.save(output / "cleanup.json", {"ok": all_clean, "actors": cleanups,
              "scope": "Only the recorded setup and ranked leaf containers; the parent creates no runtime container"})
    BASE.save(output / "finalization.json", {"ok": failure is None and not recovered and (output / "result.json").is_file(),
              "result_present": (output / "result.json").is_file(), "benchmark_run": True,
              "recovered_without_restart": recovered, "actors_started": len(records), "cleanup_present": True})
    BASE.seal(output)
    if failure:
        raise failure


def main():
    """Execute only on hosted CI and preserve all partial setup, measured, and interruption evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    for name in ("output", "package-artifact", "network-artifact", "receipts"):
        parser.add_argument("--" + name, type=Path, required=name == "output")
    parser.add_argument("--finalize-only", action="store_true")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("Runtime tools execute only on a GitHub-hosted runner")
    if args.finalize_only:
        finalize_parent(args.output, recovered=True)
        return
    if not args.package_artifact or not args.network_artifact or not args.receipts:
        parser.error("Both exact archives and receipt directories are required")
    proof, failure = PairedScreen(args.output), None
    try:
        proof.work(args.package_artifact.resolve(strict=True), args.network_artifact.resolve(strict=True), args.receipts.resolve(strict=True))
    except Exception as error:
        failure = error
        BASE.save(proof.output / "failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        failure = proof.finish(failure)
        finalize_parent(proof.output, failure)


if __name__ == "__main__":
    main()
