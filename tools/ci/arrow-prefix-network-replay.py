#!/usr/bin/env python3
"""Replay separate-client network correctness against exact audited retained server packages."""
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
import tarfile
import zipfile

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("prefix_server_proof", HERE / "arrow-prefix-server-proof.py")
SERVER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SERVER)
CONSUMER, BASE, INPUTS = SERVER.CONSUMER, SERVER.BASE, SERVER.INPUTS
UPSTREAM = {"run": 46837812151, "artifact": 15582398781, "attempt": 1,
            "sha": "30e51b14bd937d36a8da3a4137a331253d0d6bfe", "bytes": 963431081,
            "sha256": "24e3c52c7bec1a2ec1e3cee14b6b7ce553147556ab50c6b953a5dd6c597771b3"}
PREFIX = "arrow-prefix-server-proof/"


def metadata(run, artifact):
    """Require the specific completed failed package run, never an unrelated success or retry."""
    if (run.get("id") != UPSTREAM["run"] or run.get("head_sha") != UPSTREAM["sha"]
            or type(run.get("run_attempt")) is not int or run.get("run_attempt") != UPSTREAM["attempt"] or run.get("status") != "completed"
            or run.get("conclusion") != "failure" or run.get("event") != "workflow_dispatch"
            or run.get("head_branch") != "ci/arrow-prefix-proof-20261202"
            or run.get("path") != ".github/workflows/arrow-prefix-server-proof.yml"
            or artifact.get("id") != UPSTREAM["artifact"] or artifact.get("expired") is not False
            or artifact.get("size_in_bytes") != UPSTREAM["bytes"]
            or artifact.get("digest") != "sha256:" + UPSTREAM["sha256"]
            or artifact.get("workflow_run", {}).get("id") != UPSTREAM["run"]
            or artifact.get("workflow_run", {}).get("head_sha") != UPSTREAM["sha"]):
        raise ValueError("Pinned prior failed package proof metadata differs")


def selected(name):
    """Select only retained package inputs and correctness evidence, excluding previous runtime output."""
    prefixes = ("input/", "packages/", "deps/", "data/", "focused-reports/")
    if name.startswith(prefixes):
        return True
    if name.startswith("models/") and not name.startswith("models/resolved-poms/"):
        return True
    return name in {"package-equivalence.json", "focused-tests.json", "package-retention.json",
                    "server-source.json", "owner.json", "image.json", "limits.json", "failure.json",
                    "finalization.json", "cleanup.json", "container.json",
                    "runtime/control-copy/failure.json", "runtime/control-copy/summary.json"} or name.startswith("commands/007-java-version/")


def extract_prior(archive_path, destination, receipt, expected=None):
    """Verify every original sealed file and CRC, then copy bounded ordinary selected members once."""
    expected = UPSTREAM if expected is None else expected
    if (archive_path.is_symlink() or not archive_path.is_file()
            or archive_path.stat().st_size != expected["bytes"] or BASE.digest(archive_path) != expected["sha256"]):
        raise ValueError("Prior package archive size or SHA differs")
    if any(path.is_symlink() for path in (destination, *destination.parents)) or destination.exists():
        raise ValueError("Prior package extraction requires a new ordinary owned path")
    destination.mkdir()
    extracted, sealed, total = {}, {}, 0
    with zipfile.ZipFile(archive_path) as archive:
        infos = archive.infolist()
        names = {item.filename for item in infos}
        if len(infos) > 20000 or len(names) != len(infos):
            raise ValueError("Excessive or duplicate prior archive members")
        for item in infos:
            path, mode = PurePosixPath(item.filename), item.external_attr >> 16
            if (path.is_absolute() or ".." in path.parts or "\\" in item.filename
                    or any(ord(char) < 32 for char in item.filename)
                    or item.file_size > 1024**3
                    or stat.S_IFMT(mode) not in (0, stat.S_IFREG, stat.S_IFDIR)):
                raise ValueError("Unsafe prior archive member")
            total += item.file_size
            if total > 5 * 1024**3:
                raise ValueError("Excessive prior expanded payload")
        seal_name = PREFIX + "SHA256SUMS"
        seal = archive.read(seal_name)
        if len(seal) > 8 * 1024**2:
            raise ValueError("Excessive prior raw seal")
        for line in seal.decode().splitlines():
            digest, separator, name = line.partition("  ")
            path = PurePosixPath(name)
            if (not separator or not re.fullmatch(r"[a-f0-9]{64}", digest) or name in sealed
                    or path.is_absolute() or ".." in path.parts or "\\" in name or name == "SHA256SUMS"):
                raise ValueError("Malformed prior raw seal")
            sealed[name] = digest
        actual = {name[len(PREFIX):] for name in names if name.startswith(PREFIX)
                  and name != seal_name and not archive.getinfo(name).is_dir()}
        if actual != sealed.keys():
            raise ValueError("Prior raw seal omits or adds files")
        for item in infos:
            if item.is_dir():
                continue
            name = item.filename.removeprefix(PREFIX)
            wanted = item.filename.startswith(PREFIX) and selected(name)
            target = destination / name if wanted else None
            if target:
                target.parent.mkdir(parents=True, exist_ok=True)
            digest = hashlib.sha256()
            with archive.open(item) as incoming:
                if target:
                    with target.open("xb") as outgoing:
                        while block := incoming.read(1024**2):
                            digest.update(block)
                            outgoing.write(block)
                else:
                    while block := incoming.read(1024**2):
                        digest.update(block)
            if item.filename.startswith(PREFIX) and item.filename != seal_name and digest.hexdigest() != sealed[name]:
                raise ValueError("Prior raw member differs from its original seal")
            if wanted:
                extracted[name] = {"bytes": item.file_size, "sha256": digest.hexdigest()}
        (receipt.parent / "prior-raw-SHA256SUMS.txt").write_bytes(seal)
    BASE.save(receipt, {"archive_bytes": expected["bytes"], "archive_sha256": expected["sha256"],
              "raw_seal_sha256": SERVER.sha_bytes(seal), "sealed_files_verified": len(sealed),
              "zip_members_crc_verified": len(infos), "selected_files": extracted,
              "archive_reuploaded": False, "selected_inputs_reuploaded": False,
              "source": UPSTREAM, "scope": "Exact prior immutable artifact supplies read-only runtime inputs"})
    return extracted


def read_json(root, name):
    """Read one bounded ordinary retained metadata object."""
    path = root / name
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 16 * 1024**2:
        raise ValueError("Missing or excessive prior metadata: " + name)
    value = json.loads(path.read_text())
    if not isinstance(value, dict):
        raise ValueError("Prior metadata is not an object: " + name)
    return value


def prior_provenance(root):
    """Require the specific previously observed fixture failure and unchanged owned runtime identity."""
    pins = read_json(INPUTS, "pins.json")
    if read_json(root, "input/pins.json") != pins:
        raise ValueError("Prior SDK/compiler/runtime pins differ")
    image = read_json(root, "image.json")
    if image.get("requested") != pins["image"] or pins["image"] not in image.get("digests", []):
        raise ValueError("Prior image is not the unchanged pinned image")
    owner, container = read_json(root, "owner.json"), read_json(root, "container.json")
    if (owner.get("image") != pins["image"] or not re.fullmatch(r"[a-f0-9]{32}", owner.get("nonce", ""))
            or owner.get("intended_container_name") != "arrow-prefix-" + owner["nonce"]
            or container.get("name") != owner["intended_container_name"]):
        raise ValueError("Prior owner and container identity differ")
    cleanup = read_json(root, "cleanup.json")
    if (cleanup.get("id") != container.get("id") or cleanup.get("stopped") is not True
            or cleanup.get("removed") is not True or cleanup.get("oom_killed") is not False
            or any(cleanup.get(key) != 0 for key in ("exit_code", "stop_status", "remove_status"))):
        raise ValueError("Prior owned cleanup did not pass")
    final = read_json(root, "finalization.json")
    failure = read_json(root, "failure.json")
    actual = read_json(root, "runtime/control-copy/failure.json")
    if (final != {"benchmark_run": False, "cleanup_present": True, "ok": False, "result_present": False}
            or failure != {"type": "RuntimeError", "message": "network-control-copy failed; inspect retained command files"}
            or actual.get("type") != "java.lang.AssertionError" or actual.get("message") != "Enum domain dictionary differs"):
        raise ValueError("Prior outcome is not the specifically reviewed empty-enum fixture failure")
    prefix = root / "commands/007-java-version"
    if (read_json(prefix, "status.json").get("exit_code") != 0
            or json.loads((prefix / "command.json").read_text()) != ["docker", "exec", container["id"], "java", "-version"]
            or pins["java_runtime"] not in (prefix / "stderr.txt").read_text()):
        raise ValueError("Prior actual Java runtime proof differs")
    return {"prior_failure": actual["message"], "image": image, "java_runtime": pins["java_runtime"], "owned_cleanup": True}


def compiled_binding(classes, entries, reactor):
    """Bind every shaded source class while retaining explicit absent build/test module boundaries."""
    expected_reactor = {"pro.surpin.arrowflight:arrow-flight-spi:jar::1.0.0",
                        "pro.surpin.arrowflight:arrow-flight-codec-lz4:jar::1.0.0"}
    if set(reactor) != expected_reactor or any(row.get("scopes") != ["compile"] for row in reactor.values()):
        raise ValueError("Retained shaded reactor model differs")
    shaded = {"flight-server", "flight-spi", "flight-codec-lz4"}
    counts = {}
    for name, digest in classes.items():
        module, separator, entry = name.partition("/target/classes/")
        if (not separator or not re.fullmatch(r"[a-z0-9-]+", module) or not entry.endswith(".class")
                or ".." in PurePosixPath(entry).parts or not re.fullmatch(r"[a-f0-9]{64}", digest)):
            raise ValueError("Malformed retained compiled class ledger")
        counts[module] = counts.get(module, 0) + 1
        if module in shaded:
            if entries.get(entry) != digest:
                raise ValueError("Retained shaded class differs from compiled source ledger")
        elif entry in entries:
            raise ValueError("A test/build-only module class leaked into the actual package")
    return counts


def validate_prior(root, review):
    """Recheck retained source, artifacts, mediated libraries, all package bytes and previous exact tests."""
    if (review.get("approved_for_network_replay") is not True or review.get("source") != UPSTREAM
            or not re.fullmatch(r"[a-f0-9]{64}", review.get("independent_audit_sha256", ""))
            or review.get("benchmark_allowed") is not False or review.get("distribution_ready") is not False):
        raise ValueError("Exact retained package bytes have not received independent review")
    provenance = prior_provenance(root)
    source = read_json(root, "server-source.json")
    if source.get("sha") != CONSUMER.SERVER or source.get("archive_sha256") != BASE.digest(root / "input/server-source.tar"):
        raise ValueError("Retained tracked server source identity differs")
    with tarfile.open(root / "input/server-source.tar", "r:") as archive:
        poms = [item for item in archive.getmembers() if item.name == "flight-server/pom.xml"]
        if len(poms) != 1 or not poms[0].isfile() or poms[0].size > 1024**2:
            raise ValueError("Retained source lacks one ordinary server POM")
        source_pom = archive.extractfile(poms[0]).read()
    frozen = json.loads((INPUTS / "server-proof-inputs.json").read_text())["frozen_inputs"]
    for name, digest in frozen.items():
        if BASE.digest(root / "input" / name) != digest or BASE.digest(INPUTS / name) != digest:
            raise ValueError("Retained reviewed frozen input differs")
    reviewed = read_json(root, "input/reviewed-consumer.json")
    sdk, poms, packages, graphs, libraries, classes = {}, {}, {}, {}, {}, {}
    original = read_json(root, "models/original/selected-external.json")
    reference = read_json(root, "input/reviewed-server-runtime.json")
    expected = CONSUMER.normalized_graph(reference, "original")
    for role, graph in (("original", original), *[(role, read_json(root, "models/" + role + "/selected-external.json"))
                                                 for role in SERVER.ROLES]):
        SERVER.selected_core_identity(graph, role)
        if CONSUMER.normalized_graph(graph, role) != expected or len(graph) != 115:
            raise ValueError("Retained mediated runtime graph differs")
        for row in graph.values():
            path = PurePosixPath(row["file"])
            if path.is_absolute() or ".." in path.parts or not row["file"].startswith("deps/" + role + "/"):
                raise ValueError("Unsafe retained runtime path")
            actual = root / row["file"]
            if actual.is_symlink() or not actual.is_file() or BASE.digest(actual) != row["sha256"]:
                raise ValueError("Retained selected runtime JAR differs")
        if role != "original":
            graphs[role] = graph
    for role in SERVER.ROLES:
        sdk[role] = root / "input" / (role + ".jar")
        if BASE.digest(sdk[role]) != CONSUMER.JARS[role][1]:
            raise ValueError("Retained proved SDK JAR differs")
        poms[role] = (root / "models" / (role + "-server.pom")).read_bytes()
        if poms[role] != SERVER.source_overlay(source_pom, role):
            raise ValueError("Retained server source overlay differs")
        folder = root / "packages" / role
        packages[role] = folder / "server.jar"
        if BASE.digest(packages[role]) != review.get("packages", {}).get(role):
            raise ValueError("Retained actual package is not its independently reviewed whole JAR")
        entries = SERVER.archive_hashes(packages[role])
        if entries != read_json(folder, "package-entries.json"):
            raise ValueError("Retained actual package class/resource inventory differs")
        selected_provided = read_json(root, "models/" + role + "/selected-provided.json")
        graph = SERVER.provided_coordinates(read_json(root, "models/" + role + "/all-tree.json"))
        needed = SERVER.required_provided_model((root / "models" / role / "effective-server-pom.xml").read_bytes(), graph)
        if needed != selected_provided.get("required_direct_model_coordinates") or graph.keys() != selected_provided.get("dependencies", {}).keys():
            raise ValueError("Retained provided tree or direct model differs")
        for key, row in graph.items():
            actual = selected_provided["dependencies"][key]
            expected_path = "/".join([*row["groupId"].split("."), row["artifactId"], row["version"],
                row["artifactId"] + "-" + row["version"] + ("-" + row["classifier"] if row["classifier"] else "") + ".jar"])
            if actual.get("repository_path") != expected_path or any(actual.get(name) != value for name, value in row.items()):
                raise ValueError("Retained selected provided coordinate state differs")
        libraries[role] = SERVER.libs_identity(folder / "libs", selected_provided["dependencies"])
        if libraries[role] != read_json(folder, "provided-libs.json") or len(libraries[role]) != 62:
            raise ValueError("Retained provided libraries differ")
        classes[role] = read_json(folder, "compiled-classes.json")
        counts = compiled_binding(classes[role], entries, read_json(root, "models/" + role + "/selected-reactor.json"))
        if counts != {"flight-server": 313, "flight-spi": 46, "flight-codec-lz4": 2,
                      "flight-plugin-fixture": 3, "flight-plugin-hive": 63, "flight-plugin-iceberg": 30, "flight-plugin-s3": 30}:
            raise ValueError("Retained compiled module class inventory differs")
    if libraries["control"] != libraries["patched"] or classes["control"] != classes["patched"]:
        raise ValueError("Retained provided bytes or compiled application classes differ")
    equivalent = SERVER.package_equivalence(packages["control"], packages["patched"], sdk, poms)
    if equivalent != read_json(root, "package-equivalence.json") or equivalent["entries"] != 59217:
        raise ValueError("Retained actual package equivalence differs")
    tests = SERVER.verify_test_reports(root / "focused-reports")
    if tests != read_json(root, "focused-tests.json"):
        raise ValueError("Prior exact focused test XML differs")
    manifest = read_json(root, "data/data-manifest.json")
    if any(manifest.get(key) != value for key, value in {"rows": 131073, "id_sum": 8590000128, "nulls": 7711}.items()):
        raise ValueError("Retained literal dataset oracle differs")
    for row in manifest.get("files", []):
        relative = PurePosixPath(row["relative_path"])
        if relative.is_absolute() or ".." in relative.parts or BASE.digest(root / "data" / relative) != row["sha256"]:
            raise ValueError("Retained deterministic dataset differs")
    if not manifest.get("files"):
        raise ValueError("Retained deterministic dataset is empty")
    return reviewed, original, graphs, packages, classes, equivalent, tests, provenance


class ReplayProof(CONSUMER.ConsumerProof):
    """Use existing owned lifecycle while keeping immutable prior runtime inputs in a read-only mount."""
    network_checks = SERVER.ServerProof.network_checks

    def __init__(self, output):
        """Create exclusive raw and the exact nonce-owned input cache outside uploaded output."""
        super().__init__(output)
        self.prior = self.output.parent / ("prefix-network-prior-" + self.nonce)
        (self.output / "models").mkdir()

    def run(self, label, command, timeout=180, required=True):
        """Replace only the unused source mount with the exact read-only prior archive cache."""
        if label == "create":
            expected = str(self.prior) + ":/server:ro"
            if command[:2] != ["docker", "create"] or command.count(expected) != 1:
                raise ValueError("Unexpected replay guest creation command")
            command = [str(self.prior) + ":/prior:ro" if item == expected else item for item in command]
        return super().run(label, command, timeout, required)

    def integrity_after(self):
        """Compare all consumed input bytes on success or after failed/interrupted owned cleanup."""
        before_path = self.output / "input-integrity-before.json"
        if not before_path.is_file():
            return {"ok": False, "baseline_available": False, "scope": "Input verification had not reached runtime readiness"}
        before = read_json(self.output, "input-integrity-before.json")
        actual = {"prior": SERVER.file_inventory(self.prior), "input": SERVER.file_inventory(self.output / "input")}
        differences = {label: sorted(name for name in set(before[label]) | set(actual[label])
                       if before[label].get(name) != actual[label].get(name)) for label in before}
        return {"ok": not any(differences.values()), "baseline_available": True,
                "differences": differences, "prior_files": len(actual["prior"]),
                "input_files": len(actual["input"]), "scope": "All consumed ordinary input bytes compared to pre-execution hashes"}

    def work(self, archive, receipts):
        """Verify existing packages and prior focused tests, then compile only the changed external fixture."""
        run = read_json(receipts, "run.json")
        artifact = read_json(receipts, "artifact.json")
        metadata(run, artifact)
        for name in ("run.json", "artifact.json", "download-receipt.json"):
            shutil.copyfile(receipts / name, self.output / "input" / ("prior-" + name))
        for name in ("PrefixPackagedClient.java", "server-proof-inputs.json", "replay-package-review.json"):
            shutil.copyfile(INPUTS / name, self.output / "input" / name)
        policy = read_json(self.output, "input/server-proof-inputs.json")
        if BASE.digest(self.output / "input/PrefixPackagedClient.java") != policy["fixture_sha256"]:
            raise ValueError("Corrected external fixture differs from its pinned source")
        SERVER.retain_client_helpers(self.output / "input", policy)
        extract_prior(archive, self.prior, self.output / "input/prior-members.json")
        review = read_json(self.output, "input/replay-package-review.json")
        reviewed, original, graphs, packages, classes, equivalent, tests, provenance = validate_prior(self.prior, review)
        BASE.save(self.output / "prior-package-validation.json", {"ok": True, "source": UPSTREAM,
            "package_equivalence": equivalent, "prior_focused_tests": tests,
            "package_built": False, "focused_tests_run": False, "sdk_recompiled": False,
            "prior_inputs_read_only": True, "prior_provenance": provenance, "scope": "Previously retained actual package and focused-test evidence revalidated"})
        self.before = {"prior": SERVER.file_inventory(self.prior), "input": SERVER.file_inventory(self.output / "input")}
        BASE.save(self.output / "input-integrity-before.json", self.before)
        self.start_guest(self.prior)
        network = self.network_checks(policy, reviewed, original, graphs, packages, classes, self.prior, reuse_data=True)
        if not self.integrity_after()["ok"]:
            raise ValueError("Read-only prior inputs or corrected fixture changed during replay")
        self.snapshot("after")
        BASE.save(self.output / "result.json", {"ok": True, "scope": "Exact retained packages with corrected separate-client network oracle",
            "benchmark_run": False, "package_built": False, "focused_tests_run": False, "prior_focused_tests": 16,
            "sdk_recompiled": False, "engine_built": False, "image_rebuilt": False,
            "prior_package_source": UPSTREAM, "server_source": CONSUMER.SERVER,
            "consumer_model_ready": True, "server_integrated": False, "isolated_package_tested": True,
            "network_transport_tested": True, "distribution_ready": False, "variants": list(SERVER.ROLES),
            "cases_per_launch": len(policy["cases"]), "external_runtime_jars": len(original),
            "package_entries": equivalent["entries"], "image_id": self.image_id,
            "image_ref": self.pins["image"], "java_runtime": self.pins["java_runtime"], **network})


def recover_replay(output):
    """Seal owned cleanup first and retain interrupted integrity comparison without changing original raw."""
    output, owner = CONSUMER.recovery_owner(output)
    BASE.recover(output)
    if (output / "input-integrity-after.json").is_file():
        return
    sidecar = output.parent / (output.name + "-integrity-recovery")
    bound = {**owner, "original_output_name": output.name, "original_seal_sha256": BASE.digest(output / "SHA256SUMS"),
             "prior_cache_name": "prefix-network-prior-" + owner["nonce"],
             "scope": "Read-only supplemental input-integrity evidence after owned cleanup"}
    if sidecar.is_symlink() or sidecar.exists() and not sidecar.is_dir():
        raise ValueError("Linked replay integrity sidecar is refused")
    if sidecar.exists():
        if not (sidecar / "owner.json").is_file() or (sidecar / "owner.json").is_symlink():
            raise ValueError("Existing replay integrity sidecar has no ordinary owner")
        CONSUMER.same_json(sidecar / "owner.json", bound)
    else:
        sidecar.mkdir()
        BASE.save(sidecar / "owner.json", bound)
    if (sidecar / "SHA256SUMS").is_file():
        BASE.recover(sidecar)
        if read_json(sidecar, "recovery.json").get("captured") is not True:
            raise ValueError("Previously sealed interrupted integrity capture failed")
        return
    failure = None
    try:
        if not SERVER.cleanup_complete(output, owner):
            raise ValueError("Interrupted input comparison requires proved owned cleanup")
        proof = object.__new__(ReplayProof)
        proof.output, proof.prior = output, output.parent / bound["prior_cache_name"]
        if any(path.is_symlink() for path in (proof.prior, *proof.prior.parents)):
            raise ValueError("Linked replay prior input cache is refused")
        integrity = proof.integrity_after()
        CONSUMER.same_json(sidecar / "input-integrity-after.json", integrity)
        if integrity["baseline_available"] and not integrity["ok"]:
            raise ValueError("Consumed replay input bytes changed before interruption recovery")
    except Exception as error:
        failure = error
        CONSUMER.same_json(sidecar / "integrity-capture-failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        try:
            CONSUMER.same_json(sidecar / "recovery.json", {"captured": failure is None, "work_restarted": False,
                "runtime_executed": False, "result_ready": False, "benchmark_run": False, "distribution_ready": False})
        finally:
            BASE.seal(sidecar)
    if failure:
        raise ValueError("Interrupted integrity capture failed; original and sidecar seals retained") from failure


def main():
    """Run hosted-only replay with exact cleanup and immutable failure/interruption raw retention."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--receipts", type=Path)
    parser.add_argument("--finalize-only", action="store_true")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("Runtime tools execute only on a GitHub-hosted runner")
    if args.finalize_only:
        recover_replay(args.output)
        return
    if not args.artifact or not args.receipts:
        parser.error("--artifact and --receipts are required for new replay")
    proof, failure = ReplayProof(args.output), None
    try:
        proof.work(args.artifact.resolve(strict=True), args.receipts.resolve(strict=True))
    except Exception as error:
        failure = error
        BASE.save(proof.output / "failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        try:
            try:
                proof.snapshot("final")
            finally:
                proof.cleanup()
        except Exception as error:
            failure = failure or error
            BASE.save(proof.output / "cleanup-failure.json", {"type": type(error).__name__, "message": str(error)})
        try:
            integrity = proof.integrity_after()
            BASE.save(proof.output / "input-integrity-after.json", integrity)
            if integrity["baseline_available"] and not integrity["ok"]:
                raise ValueError("Consumed replay input bytes changed")
        except Exception as error:
            failure = failure or error
            BASE.save(proof.output / "input-integrity-failure.json", {"type": type(error).__name__, "message": str(error)})
        BASE.save(proof.output / "finalization.json", {"ok": failure is None, "benchmark_run": False,
            "result_present": (proof.output / "result.json").is_file(), "cleanup_present": (proof.output / "cleanup.json").is_file()})
        BASE.seal(proof.output)
    if failure:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
