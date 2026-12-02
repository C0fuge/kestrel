#!/usr/bin/env python3
"""Build two isolated real server packages and prove separate-JVM Flight correctness."""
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
import tarfile
import time
import xml.etree.ElementTree as ET
import zipfile

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("prefix_consumer_proof", HERE / "arrow-prefix-consumer-proof.py")
CONSUMER = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(CONSUMER)
BASE, INPUTS = CONSUMER.BASE, HERE / "arrow-prefix"
ROLES = ("control", "patched")
NATIVE = "libduckdb_java.so_linux_amd64"
MAIN = "pro.surpin.data.arrowflight.server.HadoopArrowFlightServer"
SERVER_CLASSES = (*CONSUMER.PROVIDERS, "org.duckdb.DuckDBDriver", MAIN,
                  "pro.surpin.data.arrowflight.server.adapters.FlightSqlProducer",
                  "pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter")
SUITES = {"CompleteAnswerIntegrationTest": 9, "DuckDbDictionaryStreamTest": 3,
          "PreparedStatementSchemaTest": 4}
SUITE_PACKAGES = {name: "pro.surpin.data.arrowflight.server." + (
    "adapters." if name != "CompleteAnswerIntegrationTest" else "") + name for name in SUITES}
SUITE_METHODS = {
    "CompleteAnswerIntegrationTest": {"queryReturnsOneEndpoint", "nestedCommentIsIgnoredThroughFlight",
        "preparedStatementBindsParameterValues", "severalStatementsAreRefused", "valuesSentForTheFirstHandleAreUsed",
        "untypedParameterKeepsTheAnnouncedSchema", "boundParameterSchemaMatchesItsStream",
        "untypedParameterInArithmeticIsPrepared", "runtimeQueryErrorIsInvalidArgument"},
    "DuckDbDictionaryStreamTest": {"enumValuesSurviveAcrossBatches", "emptyEnumResultTransfersSchema",
                                    "nestedEnumsTransferTheirDictionary"},
    "PreparedStatementSchemaTest": {"schemaUsesEmbeddedParameters", "schemaUsesClusterBindings",
                                    "unboundSchemaRemainsSupported", "rejectsMultipleRowsBeforeSerialization"}}
REACTOR_PROPERTIES = {"META-INF/maven/pro.surpin.arrowflight/" + name + "/pom.properties": name
                      for name in ("arrow-flight-server", "arrow-flight-spi", "arrow-flight-codec-lz4")}


def sha_bytes(data):
    """Return the immutable byte identity."""
    return hashlib.sha256(data).hexdigest()


def source_overlay(data, role):
    """Apply the reviewed SDK substitution while retaining the actual copied reactor parent."""
    root = CONSUMER.xml(CONSUMER.server_overlay(data, role))
    root.find(CONSUMER.q("parent")).find(CONSUMER.q("relativePath")).text = "../pom.xml"
    ET.indent(root)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"


def file_inventory(root):
    """Inventory ordinary files without accepting symbolic links or special files."""
    result = {}
    for path in sorted(root.rglob("*")):
        if path.is_symlink():
            raise ValueError("Linked task file is refused")
        if path.is_file():
            if not stat.S_ISREG(path.stat().st_mode):
                raise ValueError("Special task file is refused")
            result[str(path.relative_to(root))] = BASE.digest(path)
    return result


def extract_source(archive, destination):
    """Expand only bounded ordinary tracked source files into an exclusive build copy."""
    destination.mkdir(parents=True, exist_ok=False)
    seen, size = set(), 0
    deadline = time.monotonic() + 60
    with tarfile.open(archive, "r:") as source:
        for item in source:
            name, path = item.name, PurePosixPath(item.name)
            if (time.monotonic() > deadline or len(seen) >= 20000 or name in seen
                    or path.is_absolute() or ".." in path.parts or "\\" in name
                    or any(ord(char) < 32 for char in name)
                    or not (item.isdir() or item.isfile()) or item.size > 256 * 1024**2
                    or item.mode & 0o7000):
                raise ValueError("Unsafe or excessive tracked source archive")
            seen.add(name)
            target = destination.joinpath(*path.parts)
            if item.isdir():
                target.mkdir(parents=True, exist_ok=True)
                continue
            size += item.size
            if size > 512 * 1024**2:
                raise ValueError("Excessive tracked source payload")
            target.parent.mkdir(parents=True, exist_ok=True)
            with source.extractfile(item) as incoming, target.open("xb") as output:
                shutil.copyfileobj(incoming, output)
            target.chmod(0o755 if item.mode & 0o111 else 0o644)
    return file_inventory(destination)


def archive_hashes(path):
    """Hash each unique complete package entry without materializing large native payloads."""
    names = CONSUMER.jar_inventory(path, verify_crc=True)
    result = {}
    with zipfile.ZipFile(path) as archive:
        for name in sorted(names):
            with archive.open(name) as source:
                result[name] = hashlib.file_digest(source, "sha256").hexdigest()
    return result


def native_hash(path):
    """Read the selected embedded Linux JNI payload from its actual container archive."""
    with zipfile.ZipFile(path) as archive:
        if archive.namelist().count(NATIVE) != 1:
            raise ValueError("Missing or duplicate embedded stock JNI resource")
        with archive.open(NATIVE) as source:
            return hashlib.file_digest(source, "sha256").hexdigest()


def properties(data):
    """Normalize only ordinary generated Maven property comments, never class or service resources."""
    result = {}
    for line in data.decode("iso-8859-1").splitlines():
        if not line.strip() or line.lstrip().startswith(("#", "!")):
            continue
        key, separator, value = line.partition("=")
        if not separator or key in result or key not in ("groupId", "artifactId", "version"):
            raise ValueError("Unexpected generated Maven properties")
        result[key] = value
    if set(result) != {"groupId", "artifactId", "version"}:
        raise ValueError("Incomplete generated Maven coordinate properties")
    return result


def package_equivalence(first, second, sdk, poms):
    """Allow only the observed outer class and exact reviewed provenance/own Maven metadata."""
    before, after = archive_hashes(first), archive_hashes(second)
    if before.keys() != after.keys():
        raise ValueError("Packaged class/platform/service resource inventory changed")
    changed = {name for name in before if before[name] != after[name]}
    if BASE.OUTER not in changed:
        raise ValueError("Packaged SDK outer class did not change")
    allowed = {BASE.OUTER, BASE.PROVENANCE,
               "META-INF/maven/pro.surpin.arrowflight/arrow-flight-server/pom.xml"}
    containment = {}
    with zipfile.ZipFile(first) as a, zipfile.ZipFile(second) as b:
        for name in changed:
            if name in REACTOR_PROPERTIES:
                expected = {"groupId": "pro.surpin.arrowflight", "artifactId": REACTOR_PROPERTIES[name], "version": "1.0.0"}
                if properties(a.read(name)) != expected or properties(b.read(name)) != expected:
                    raise ValueError("Generated reactor Maven coordinates changed")
                allowed.add(name)
        if not changed <= allowed:
            raise ValueError("Packaged nonallowlisted entries changed: " + ",".join(sorted(changed - allowed)))
        for role, archive in (("control", a), ("patched", b)):
            core = BASE.entries(sdk[role])
            ordinary = [name for name in core if name.endswith(".class") and PurePosixPath(name).name != "module-info.class"]
            descriptors = [name for name in core if name.endswith(".class") and PurePosixPath(name).name == "module-info.class"]
            if not ordinary or any(name not in before or archive.read(name) != core[name] for name in ordinary):
                raise ValueError("Actual package dropped or rewrote an ordinary selected SDK class")
            services = [name for name in core if name.startswith("META-INF/services/") and not name.endswith("/")]
            for name in services:
                if name not in before:
                    raise ValueError("Actual package omitted a selected SDK service file")
                expected = {line.partition("#")[0].strip() for line in core[name].decode().splitlines()} - {""}
                actual = {line.partition("#")[0].strip() for line in archive.read(name).decode().splitlines()} - {""}
                if not expected <= actual:
                    raise ValueError("Actual package omitted a selected SDK service provider")
            containment[role] = {"ordinary_sdk_classes_bound": len(ordinary),
                                 "service_files_bound": services,
                                 "module_descriptor_exception": descriptors,
                                 "module_scope": "Exact module-info.class descriptors are not SDK identity gates in a merged classpath JAR"}
            ordinary_resources = [name for name in core if not name.endswith((".class", "/"))
                                  and not name.startswith("META-INF/")]
            maven_resources = [name for name in core if name.startswith("META-INF/maven/org.apache.arrow/flight-core/")
                               and not name.endswith("/")]
            for name in (*ordinary_resources, *maven_resources):
                if name not in before or archive.read(name) != core[name]:
                    raise ValueError("Actual package omitted or changed a selected SDK resource")
            containment[role].update(ordinary_sdk_resources_bound=ordinary_resources,
                                    original_sdk_maven_metadata_bound=maven_resources,
                                    manifest_and_legal_policy="Original SDK JAR retains exact manifest/legal bytes in input; unchanged ordinary Maven manifest/legal aggregation is compared byte-for-byte across actual packages")
            for name in (BASE.OUTER, BASE.PROVENANCE):
                if archive.read(name) != core[name]:
                    raise ValueError("Packaged selected SDK class or provenance differs")
            own = "META-INF/maven/pro.surpin.arrowflight/arrow-flight-server/pom.xml"
            if archive.read(own) != poms[role]:
                raise ValueError("Packaged server Maven model is not its exact generated local input")
    return {"ok": True, "entries": len(before), "changed": sorted(changed),
            "unchanged": len(before) - len(changed), "all_other_class_and_resource_bytes_equal": True,
            "selected_sdk_containment": containment}


def provided_coordinates(tree):
    """Select effective provided nodes from the complete newly mediated dependency tree."""
    result = {}
    def visit(node, root=False):
        if not isinstance(node, dict):
            raise ValueError("Malformed provided dependency tree")
        if not root and node.get("scope") not in ("compile", "runtime", "provided", "test", "system"):
            raise ValueError("Unexpected scope in complete dependency tree")
        if not root and node.get("scope") == "provided":
            if node.get("type", "jar") != "jar":
                raise ValueError("Unexpected artifact type in selected provided closure")
            row = {key: CONSUMER.literal(node.get(key), key) for key in ("groupId", "artifactId", "version")}
            row.update(type="jar", classifier=node.get("classifier", "") or "", scope="provided")
            optional = node.get("optional", False)
            if not (type(optional) is bool or type(optional) is str and optional in ("true", "false")):
                raise ValueError("Invalid provided optional state")
            row["optional_states"] = [optional in (True, "true")]
            if row["classifier"]:
                CONSUMER.literal(row["classifier"], "classifier")
            key = ":".join([row["groupId"], row["artifactId"], "jar", row["classifier"], row["version"]])
            if key in result:
                row["optional_states"] = sorted(set(result[key]["optional_states"]) | set(row["optional_states"]))
            result[key] = row
        children = node.get("children", [])
        if not isinstance(children, list):
            raise ValueError("Malformed provided children")
        for child in children:
            visit(child)
    visit(tree, True)
    if not result:
        raise ValueError("Empty provided closure")
    return result


def required_provided_model(data, graph):
    """Require every direct provided dependency from the actual effective POM in the selected tree."""
    root = CONSUMER.xml(data)
    dependencies = root.find(CONSUMER.q("dependencies"))
    required = set()
    for node in dependencies if dependencies is not None else ():
        if CONSUMER.text(node, "scope", "compile") != "provided":
            continue
        values = [CONSUMER.literal(CONSUMER.text(node, key), key) for key in ("groupId", "artifactId", "version")]
        kind = CONSUMER.literal(CONSUMER.text(node, "type", "jar"), "type")
        classifier = CONSUMER.text(node, "classifier", "")
        if classifier:
            CONSUMER.literal(classifier, "classifier")
        if kind != "jar":
            raise ValueError("Unsupported direct provided type in actual effective model")
        required.add(":".join([values[0], values[1], kind, classifier, values[2]]))
    if not required or not required <= graph.keys():
        raise ValueError("Selected provided closure omits actual direct provided model dependencies")
    return sorted(required)


def bind_provided_artifacts(cache, graph):
    """Bind every selected provided coordinate to the already resolved exact ordinary repository artifact."""
    for row in graph.values():
        name = row["artifactId"] + "-" + row["version"] + ("-" + row["classifier"] if row["classifier"] else "") + ".jar"
        relative = Path(*row["groupId"].split("."), row["artifactId"], row["version"], name)
        path = cache / relative
        if (any(parent.is_symlink() for parent in (path, *path.parents)) or not path.is_file()
                or not stat.S_ISREG(path.stat().st_mode) or path.stat().st_size > 1024**3):
            raise ValueError("Selected provided artifact is absent, excessive or linked in isolated repository")
        CONSUMER.jar_inventory(path, verify_crc=True)
        row.update(sha256=BASE.digest(path), bytes=path.stat().st_size, repository_path=str(relative))


def owned_build_root(output, nonce):
    """Locate only the exact ordinary nonce-bound disposable build directory."""
    if not isinstance(nonce, str) or not re.fullmatch(r"[a-f0-9]{32}", nonce):
        raise ValueError("Invalid package retention owner nonce")
    root = output.parent / ("prefix-server-build-" + nonce)
    if (any(path.is_symlink() for path in (root, *root.parents))
            or root.exists() and (not root.is_dir() or root.resolve() != root.absolute())):
        raise ValueError("Package retention build root is not the exact ordinary owned path")
    return root


def capture_package(build_root, output, role, inventory_only=False):
    """Retain bounded ordinary produced bytes before validating a possibly incomplete package."""
    if role not in ROLES:
        raise ValueError("Unknown package retention role")
    folder = output / role
    if (any(path.is_symlink() for path in (folder, *folder.parents))
            or folder.exists() and not folder.is_dir()):
        raise ValueError("Unsafe package retention destination")
    if not inventory_only:
        folder.mkdir(parents=True, exist_ok=True)
    target = build_root / role / "flight-server/target"
    seen, total, files = set(), 0, {}

    def ordinary(path):
        if any(part.is_symlink() for part in (path, *path.parents) if part.is_relative_to(build_root)):
            raise ValueError("Linked produced package path is refused")
        if path.exists() and not (path.is_dir() or stat.S_ISREG(path.stat().st_mode)):
            raise ValueError("Special produced package path is refused")

    def retain(source, destination):
        nonlocal total
        ordinary(source)
        relative = str(destination.relative_to(folder))
        if relative in seen or len(seen) >= 4096 or source.stat().st_size > 1024**3:
            raise ValueError("Duplicate or excessive produced package file")
        seen.add(relative)
        total += source.stat().st_size
        if total > 4 * 1024**3:
            raise ValueError("Excessive produced package payload")
        if (any(path.is_symlink() for path in (destination, *destination.parents))
                or destination.exists() and not destination.is_file()):
            raise ValueError("Unsafe retained package file")
        if not inventory_only:
            destination.parent.mkdir(parents=True, exist_ok=True)
        expected = BASE.digest(source)
        if destination.exists():
            if destination.stat().st_size != source.stat().st_size or BASE.digest(destination) != expected:
                raise ValueError("Existing unsealed package capture differs; preserve it for review")
        elif inventory_only:
            raise ValueError("Previously captured package file is missing")
        else:
            with source.open("rb") as incoming, destination.open("xb") as outgoing:
                shutil.copyfileobj(incoming, outgoing)
        if BASE.digest(destination) != expected or BASE.digest(source) != expected:
            raise ValueError("Produced package changed during unverified retention")
        files[relative] = {"sha256": expected, "bytes": destination.stat().st_size}

    ordinary(target)
    diagnostics = []
    if target.is_dir():
        for path in sorted(target.iterdir()):
            if len(diagnostics) >= 4096:
                raise ValueError("Excessive produced target listing")
            diagnostics.append({"name": path.name, "kind": "symlink" if path.is_symlink() else (
                "directory" if path.is_dir() else "file"),
                "bytes": path.stat().st_size if path.is_file() and not path.is_symlink() else None})
        for name, retained in (("arrow-flight-server-1.0.0-shaded.jar", "server.jar"),
                               ("libs-dependencies.txt", "libs-dependencies.txt")):
            path = target / name
            if path.exists():
                if not path.is_file():
                    raise ValueError("Expected produced package file is not ordinary")
                retain(path, folder / retained)
        libraries = target / "libs"
        ordinary(libraries)
        if libraries.exists():
            if not libraries.is_dir():
                raise ValueError("Produced provided library directory is not ordinary")
            if (folder / "libs").is_symlink():
                raise ValueError("Linked provided library capture directory is refused")
            if not inventory_only:
                (folder / "libs").mkdir(exist_ok=True)
            for path in sorted(libraries.iterdir()):
                ordinary(path)
                if not path.is_file() or path.suffix != ".jar":
                    raise ValueError("Unexpected produced provided library entry")
                retain(path, folder / "libs" / path.name)
    classes = {}
    for path in sorted((build_root / role).glob("*/target/classes/**/*.class")):
        ordinary(path)
        if not path.is_file() or path.stat().st_size > 2 * 1024**2 or len(classes) >= 20000:
            raise ValueError("Invalid or excessive compiled package class inventory")
        classes[str(path.relative_to(build_root / role))] = BASE.digest(path)
    result = {"role": role, "files": files, "bytes": total,
              "target_present": target.is_dir(), "compiled_classes": len(classes),
              "compiled_classes_sha256": sha_bytes(json.dumps(classes, sort_keys=True).encode()),
              "unverified": True, "package_validated": False, "benchmark_run": False,
              "scope": "Observed ordinary produced files only; incomplete or failed builds are preserved without readiness claims"}
    if not inventory_only:
        CONSUMER.same_json(folder / "compiled-classes.json", classes)
        CONSUMER.same_json(folder / "target-listing.json", diagnostics)
        CONSUMER.same_json(folder / "capture.json", result)
    return result


def cleanup_complete(output, owner):
    """Accept only existing evidence that the exact owned writer has stopped and disappeared."""
    for name in ("cleanup.json", "cleanup-recovery.json"):
        path = output / name
        if path.is_file() and not path.is_symlink():
            report = json.loads(path.read_text())
            if report.get("removed") is True and report.get("stopped") is True or (
                    report.get("container_present") is False
                    and report.get("verified_absent_name") == owner["intended_container_name"]):
                return True
    return False


def recover_server(output):
    """Preserve interrupted package bytes in an owned sealed sidecar after immutable original cleanup."""
    output, owner = CONSUMER.recovery_owner(output)
    model_failure = None
    try:
        CONSUMER.recover_consumer(output)
    except Exception as error:
        model_failure = error
        if not (output / "SHA256SUMS").is_file():
            raise
        BASE.recover(output)
    if (output / "package-retention.json").is_file():
        if model_failure:
            raise model_failure
        return
    seal = BASE.digest(output / "SHA256SUMS")
    sidecar = output.parent / (output.name + "-package-recovery")
    bound = {"nonce": owner["nonce"], "image": owner["image"],
             "intended_container_name": owner["intended_container_name"],
             "original_output_name": output.name, "original_seal_sha256": seal,
             "build_name": "prefix-server-build-" + owner["nonce"],
             "scope": "Read-only unverified supplemental produced package retention"}
    if sidecar.is_symlink() or sidecar.exists() and not sidecar.is_dir():
        raise ValueError("Refuse linked or unowned package recovery sidecar")
    if sidecar.exists():
        if not (sidecar / "owner.json").is_file():
            raise ValueError("Existing package recovery sidecar lacks ownership")
        CONSUMER.same_json(sidecar / "owner.json", bound)
    else:
        sidecar.mkdir()
        BASE.save(sidecar / "owner.json", bound)
    if (sidecar / "SHA256SUMS").is_file():
        BASE.recover(sidecar)
        prior = json.loads((sidecar / "package-recovery.json").read_text())
        if prior.get("capture_completed") is not True:
            raise ValueError("Previously sealed supplemental package capture failed")
        if model_failure:
            raise model_failure
        return
    failure = None
    try:
        if not cleanup_complete(output, owner):
            raise ValueError("Package capture requires proved owned cleanup")
        build = owned_build_root(output, owner["nonce"])
        captures = {role: capture_package(build, sidecar / "packages", role) for role in ROLES}
        CONSUMER.same_json(sidecar / "package-capture.json", captures)
    except Exception as error:
        failure = error
        CONSUMER.same_json(sidecar / "package-capture-failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        try:
            CONSUMER.same_json(sidecar / "package-recovery.json", {"original_seal_sha256": seal,
                "capture_completed": failure is None, "work_restarted": False, "runtime_executed": False,
                "benchmark_run": False, "package_validated": False, "distribution_ready": False})
        finally:
            BASE.seal(sidecar)
    if failure:
        raise ValueError("Supplemental package capture failed; original and sidecar seals retained") from failure
    if model_failure:
        raise model_failure


def libs_identity(folder, graph):
    """Bind every actual packaged provided JAR to its exact newly selected coordinate."""
    expected, result = {}, {}
    for key, row in graph.items():
        name = row["artifactId"] + "-" + row["version"] + ("-" + row["classifier"] if row["classifier"] else "") + ".jar"
        if name in expected:
            raise ValueError("Provided artifact filename collision")
        expected[name] = key
    actual = {path.name for path in folder.iterdir()}
    if actual != expected.keys():
        raise ValueError("Actual provided libs differ from selected provided closure")
    for name, key in sorted(expected.items()):
        path = folder / name
        if path.is_symlink() or not path.is_file():
            raise ValueError("Linked or missing provided library")
        CONSUMER.jar_inventory(path, verify_crc=True)
        actual_hash, actual_bytes = BASE.digest(path), path.stat().st_size
        if graph[key].get("sha256") != actual_hash or graph[key].get("bytes") != actual_bytes:
            raise ValueError("Packaged provided library differs from its actual selected repository artifact")
        result[key] = {**graph[key], "filename": name}
    return result


def verify_test_reports(folder):
    """Require the three exact selected suites and all sixteen distinct successful test cases."""
    result = {}
    for name, count in SUITES.items():
        candidates = list(folder.glob("TEST-*." + name + ".xml"))
        if len(candidates) != 1 or candidates[0].is_symlink():
            raise ValueError("Missing or duplicate required test suite: " + name)
        root = ET.fromstring(candidates[0].read_bytes())
        cases = root.findall("testcase")
        if (root.get("name") != SUITE_PACKAGES[name]
                or any(case.get("classname") != SUITE_PACKAGES[name] for case in cases)
                or int(root.get("tests", "-1")) != count
                or len(cases) != count or len({(case.get("classname"), case.get("name")) for case in cases}) != count
                or {case.get("name") for case in cases} != SUITE_METHODS[name]
                or any(case.find(tag) is not None for case in cases for tag in ("failure", "error", "skipped"))
                or any(int(root.get(key, "-1")) != 0 for key in ("errors", "failures", "skipped"))):
            raise ValueError("Required selected test cases failed, skipped or changed: " + name)
        result[name] = {"tests": count, "errors": 0, "failures": 0, "skipped": 0,
                        "xml_sha256": BASE.digest(candidates[0])}
    return result


def retain_client_helpers(destination, policy):
    """Keep the two exact client helper sources needed even by the unchanged correctness mode."""
    expected = {"PrefixPairedLoad.java", "PrefixProcessMetrics.java"}
    helpers = policy.get("client_helpers", {})
    if not isinstance(helpers, dict) or set(helpers) != expected:
        raise ValueError("Pinned external client helper sources are incomplete")
    for name, digest in helpers.items():
        source = INPUTS / name
        if (not isinstance(digest, str) or not re.fullmatch(r"[a-f0-9]{64}", digest)
                or source.is_symlink() or BASE.digest(source) != digest):
            raise ValueError("Pinned external client helper source differs")
        target = destination / name
        if target.exists() or target.is_symlink():
            raise ValueError("External client helper destination is not exclusive")
        shutil.copyfile(source, target)
    return sorted(expected)


def verify_client(summary, requested, cases, benchmark=False):
    """Refuse missing client cases, substituted SDKs or forced/unrequested server exits."""
    if type(benchmark) is not bool:
        raise ValueError("Explicit benchmark scope must be boolean")
    rows = summary.get("cases")
    if (summary.get("ok") is not True or summary.get("role") != requested["role"]
            or summary.get("zero_copy") is not requested["zero_copy"]
            or summary.get("network_transport_tested") is not True
            or summary.get("isolated_package_tested") is not True
            or summary.get("server_integrated") is not False or summary.get("distribution_ready") is not False
            or summary.get("benchmark_run") is not benchmark
            or summary.get("case_count") != len(cases) or summary.get("expected_case_count") != len(cases)
            or summary.get("client_allocator_after") != 0
            or not isinstance(rows, list) or [row.get("name") for row in rows] != cases
            or any(row.get("ok") is not True for row in rows)
            or summary.get("data_manifest_sha256") != requested["data_manifest_sha256"]):
        raise ValueError("Incomplete actual packaged-server client inventory")
    process = summary.get("server_process", {})
    if (type(process.get("pid")) is not int or process["pid"] <= 0 or not process.get("start_instant")
            or process.get("requested_termination") is not True or process.get("forced") is not False
            or process.get("unrequested_exit") is not False or process.get("alive_after_cleanup") is not False
            or process.get("shutdown_hook_completed") is not True or process.get("allocator_leak_log_observed") is not False
            or type(process.get("exit_code")) is not int or process["exit_code"] not in (0, 143)
            or process.get("server_jar_sha256") != requested["server_jar_sha256"]
            or process.get("server_classpath_entries") != requested["server_classpath_entries"]):
        raise ValueError("Actual packaged server did not complete the exact requested graceful lifecycle")
    argv = process.get("argv")
    if (not isinstance(argv, list) or not all(isinstance(value, str) for value in argv)
            or argv.count("-cp") != 1 or "-classpath" in argv or "--class-path" in argv):
        raise ValueError("Actual server process arguments have an ambiguous classpath")
    cp = argv.index("-cp")
    expected_mode = "-DflightZeroCopyWrites=" + str(requested["zero_copy"]).lower()
    if (len(argv) <= cp + 2 or argv[cp + 1] != ":".join(requested["server_classpath_entries"])
            or argv[cp + 2] != MAIN or [value for value in argv if value.startswith("-DflightZeroCopyWrites=")] != [expected_mode]):
        raise ValueError("Actual server classpath, main or transport mode differs")
    return {"ok": True, "cases": len(rows), "role": requested["role"], "zero_copy": requested["zero_copy"]}


def provider_class_hashes(jars, names):
    """Bind expected critical class bytes to one actual reviewed source JAR each."""
    inventories = {path: CONSUMER.jar_inventory(path) for path in jars}
    result = {}
    for name in names:
        entry = name.replace(".", "/") + ".class"
        candidates = [path for path in jars if entry in inventories[path]]
        if len(candidates) != 1:
            raise ValueError("Missing or duplicate reviewed critical provider: " + name)
        with zipfile.ZipFile(candidates[0]) as archive:
            if archive.getinfo(entry).file_size > 2 * 1024**2:
                raise ValueError("Excessive critical class bytes")
            result[name] = sha_bytes(archive.read(entry))
    return result


def selected_core_identity(graph, role):
    """Keep the one normalized core exception bound to its exact previously proved whole JAR."""
    core = [row for row in graph.values() if (row["groupId"], row["artifactId"]) in (
            ("org.apache.arrow", "flight-core"), (CONSUMER.GROUP, CONSUMER.ARTIFACT))]
    if len(core) != 1 or core[0].get("sha256") != CONSUMER.JARS[role][1]:
        raise ValueError("Actual selected core artifact differs from its proved whole-JAR identity")


def reviewed_receipts(run, artifact, reviewed):
    """Bind the reviewed models to the exact completed, unexpired consumer proof metadata."""
    if (run.get("id") != reviewed["source_run"] or run.get("head_sha") != reviewed["source_sha"]
            or run.get("status") != "completed" or run.get("conclusion") != "success"
            or run.get("event") != "workflow_dispatch" or run.get("run_attempt") != 1
            or run.get("path") != ".github/workflows/arrow-prefix-consumer-proof.yml"
            or artifact.get("id") != reviewed["artifact"] or artifact.get("expired") is not False
            or artifact.get("size_in_bytes") != reviewed["artifact_bytes"]
            or artifact.get("digest") != "sha256:" + reviewed["artifact_sha256"]
            or artifact.get("workflow_run", {}).get("id") != reviewed["source_run"]
            or artifact.get("workflow_run", {}).get("head_sha") != reviewed["source_sha"]):
        raise ValueError("Reviewed consumer GitHub receipt differs")


class ServerProof(CONSUMER.ConsumerProof):
    """Reuse owned cleanup/model retention with a separate disposable build workspace."""

    def __init__(self, output):
        """Create exclusive evidence and a nonce-bound build copy outside uploaded raw."""
        super().__init__(output)
        self.build_root = self.output.parent / ("prefix-server-build-" + self.nonce)
        self.build_root.mkdir()
        (self.output / "models").mkdir()

    def run(self, label, command, timeout=180, required=True):
        """Add only the task-owned writable build mount to the reviewed guest creation argv."""
        if label == "create":
            if command[:2] != ["docker", "create"] or command.count(self.pins["image"]) != 1:
                raise ValueError("Unexpected inherited guest creation command")
            index = command.index(self.pins["image"])
            command = [*command[:index], "-v", str(self.build_root) + ":/build", *command[index:]]
        return super().run(label, command, timeout, required)

    def project(self, role, label, arguments, timeout=900):
        """Run the actual copied reactor with the isolated Maven repository."""
        failure = None
        try:
            return self.guest(label, ["mvn", "-B", "-ntp", "-f", "/build/" + role + "/pom.xml",
                "-Dmaven.repo.local=/m2", "-pl", "flight-server", "-am", *arguments], timeout)
        except Exception as error:
            failure = error
            raise
        finally:
            if label == "package-" + role:
                try:
                    capture_package(owned_build_root(self.output, self.nonce), self.output / "packages", role)
                except Exception as error:
                    BASE.save(self.output / ("package-capture-failure-" + role + ".json"), {
                        "type": type(error).__name__, "message": str(error),
                        "command_failed": failure is not None, "package_validated": False})
                    if failure is None:
                        raise

    def source_copies(self, source):
        """Retain tracked input bytes and permit only the explicit local SDK model overlay."""
        actual = subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip()
        if actual != CONSUMER.SERVER or subprocess.check_output(["git", "-C", str(source), "status", "--porcelain"], text=True):
            raise ValueError("Source is not the exact clean baseline")
        archive = self.output / "input/server-source.tar"
        with archive.open("xb") as stream:
            subprocess.run(["git", "-C", str(source), "archive", "--format=tar", actual], stdout=stream, check=True, timeout=60)
        inventories, poms = {}, {}
        for role in ROLES:
            folder = self.build_root / role
            inventories[role] = extract_source(archive, folder)
            path = folder / "flight-server/pom.xml"
            poms[role] = source_overlay(path.read_bytes(), role)
            path.write_bytes(poms[role])
            after = file_inventory(folder)
            changed = {name for name in after if after[name] != inventories[role].get(name)}
            if after.keys() != inventories[role].keys() or changed != {"flight-server/pom.xml"}:
                raise ValueError("Local build source changed beyond its SDK overlay")
            BASE.save(self.output / "models" / (role + "-source.json"), {"before": inventories[role], "after": after,
                      "allowed_change": "flight-server/pom.xml", "source": actual})
            (self.output / "models" / (role + "-server.pom")).write_bytes(poms[role])
        if inventories["control"] != inventories["patched"]:
            raise ValueError("Copied source bytes differ before local overlays")
        BASE.save(self.output / "server-source.json", {"sha": actual, "archive_sha256": BASE.digest(archive),
                  "tracked_files": len(inventories["control"]), "production_source_changed": False})
        return poms

    def collect_role(self, role, internal):
        """Collect actual runtime and provided models from the copied server POM."""
        graph, reactor = self.collect(role, "/build/" + role + "/flight-server/pom.xml", internal)
        target = self.output / "models" / role / "all-tree.json"
        self.mvn("all-tree-" + role, "/build/" + role + "/flight-server/pom.xml",
                 ["org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree",
                  "-DoutputType=json", "-DoutputFile=/proof/" + str(target.relative_to(self.output))], 300)
        provided = provided_coordinates(json.loads(target.read_text()))
        required = required_provided_model((target.parent / "effective-server-pom.xml").read_bytes(), provided)
        expected_cache = self.output.parent / ("prefix-m2-" + self.nonce)
        if self.cache != expected_cache or self.cache.is_symlink() or not self.cache.is_dir():
            raise ValueError("Provided artifacts require the exact isolated nonce repository")
        bind_provided_artifacts(self.cache, provided)
        BASE.save(target.parent / "selected-provided.json", {"dependencies": provided,
                  "required_direct_model_coordinates": required, "source": "all-tree.json",
                  "selection": "Actual mediated nodes whose scope is provided; all scopes retained in source tree"})
        return graph, reactor, provided

    def save_package(self, role, provided):
        """Validate already retained produced bytes without discarding failed package evidence."""
        folder = self.output / "packages" / role
        jar = folder / "server.jar"
        if jar.is_symlink() or not jar.is_file():
            raise ValueError("Missing actual shaded server artifact")
        identities = libs_identity(folder / "libs", provided)
        classes = json.loads((folder / "compiled-classes.json").read_text())
        if not classes:
            raise ValueError("No actual compiled application classes")
        BASE.save(folder / "provided-libs.json", identities)
        BASE.save(folder / "package-entries.json", archive_hashes(folder / "server.jar"))
        return folder / "server.jar", identities, classes

    def retain_final_packages(self):
        """Keep any missing interrupted snapshot after cleanup without rewriting earlier captured bytes."""
        output, owner = CONSUMER.recovery_owner(self.output)
        if not cleanup_complete(output, owner):
            raise ValueError("Final package retention requires proved owned cleanup")
        build = owned_build_root(output, self.nonce)
        paths = {}
        for role in ROLES:
            captured = output / "packages" / role / "capture.json"
            if captured.is_file() and not captured.is_symlink():
                try:
                    if json.loads(captured.read_text()) == capture_package(
                            build, output / "packages", role, inventory_only=True):
                        paths[role] = "packages/" + role
                        continue
                except ValueError:
                    pass
            capture_package(build, output / "final-packages", role)
            paths[role] = "final-packages/" + role
        BASE.save(output / "package-retention.json", {"owner_nonce": self.nonce,
                  "paths": paths, "capture_completed": True, "package_validated": False,
                  "scope": "Unverified observed output retained once per role; missing build products are explicit"})

    def redirect_reports(self):
        """Have Surefire write directly to raw while linking only its empty owned build target."""
        raw = self.output / "focused-reports"
        raw.mkdir(exist_ok=False)
        target = self.build_root / "patched/flight-server/target/surefire-reports"
        if (target.parent.is_symlink() or target.parent.resolve() != self.build_root / "patched/flight-server/target"
                or target.is_symlink() or target.exists() and (not target.is_dir() or any(target.iterdir()))):
            raise ValueError("Refuse replacing an unowned or nonempty Surefire report directory")
        if target.exists():
            target.rmdir()
        target.symlink_to("/proof/focused-reports", target_is_directory=True)
        BASE.save(self.output / "focused-report-retention.json", {"owner_nonce": self.nonce,
                  "build_path": "/build/patched/flight-server/target/surefire-reports",
                  "guest_target": "/proof/focused-reports", "direct_raw_writes": True,
                  "scope": "Only the empty task-owned build target is linked; no raw or source input link"})

    def work(self, archive, source, receipts):
        """Build two real packages and execute the same separate client over both transport modes."""
        policy = json.loads((INPUTS / "server-proof-inputs.json").read_text())
        for name, expected in policy["frozen_inputs"].items():
            if BASE.digest(INPUTS / name) != expected:
                raise ValueError("Reviewed frozen input changed: " + name)
            shutil.copyfile(INPUTS / name, self.output / "input" / name)
        for name in ("server-proof-inputs.json", "PrefixPackagedClient.java"):
            shutil.copyfile(INPUTS / name, self.output / "input" / name)
        if BASE.digest(self.output / "input/PrefixPackagedClient.java") != policy["fixture_sha256"]:
            raise ValueError("External client fixture source differs")
        retain_client_helpers(self.output / "input", policy)
        reviewed = json.loads((self.output / "input/reviewed-consumer.json").read_text())
        if (reviewed.get("consumer_model_ready") is not True or reviewed.get("source_run") != 46827609340
                or reviewed.get("server_source") != CONSUMER.SERVER):
            raise ValueError("Exact consumer model has not been reviewed")
        CONSUMER.upstream_receipts(archive.parent)
        for name in ("run.json", "artifact.json"):
            shutil.copyfile(archive.parent / name, self.output / "input" / ("sdk-" + name))
        for name in ("consumer-run.json", "consumer-artifact.json"):
            shutil.copyfile(receipts / name, self.output / "input" / name)
        run = json.loads((receipts / "consumer-run.json").read_text())
        artifact = json.loads((receipts / "consumer-artifact.json").read_text())
        reviewed_receipts(run, artifact, reviewed)
        CONSUMER.verify_upstream(archive, self.output / "input")
        with zipfile.ZipFile(archive) as upstream:
            (self.output / "input/upstream-raw-seal.txt").write_bytes(upstream.read("SHA256SUMS"))
        BASE.save(self.output / "input/source-archive-receipt.json", {**CONSUMER.UPSTREAM,
            "archive_reuploaded": False, "selected_inputs_retained": True,
            "prior_complete_raw_retained": "Original immutable SDK and consumer proof artifacts"})
        sdk = {role: self.output / "input" / (role + ".jar") for role in ROLES}
        for role in ROLES:
            self.repository_file(CONSUMER.GROUP, CONSUMER.ARTIFACT, CONSUMER.VERSIONS[role], "pom",
                                 (self.output / "input" / ("consumer-" + role + ".pom")).read_bytes())
            self.repository_file(CONSUMER.GROUP, CONSUMER.ARTIFACT, CONSUMER.VERSIONS[role], "jar", sdk[role].read_bytes())
        self.repository_file("org.apache.arrow", "flight-core", "19.0.0", "pom",
                             (self.output / "input/flight-core-19.0.0.pom").read_bytes())
        self.repository_file("org.apache.arrow", "flight-core", "19.0.0", "jar",
                             (self.output / "input/original.jar").read_bytes())
        poms = self.source_copies(source)
        internal = self.reactor_metadata(source)
        immutable_inputs = file_inventory(self.output / "input")
        self.start_guest(source)
        reference = json.loads((self.output / "input/reviewed-server-runtime.json").read_text())
        expected_graph = CONSUMER.normalized_graph(reference, "original")
        original = copy.deepcopy(reference)
        (self.output / "models/original").mkdir()
        self.materialize("original", original)
        selected_core_identity(original, "original")
        if CONSUMER.normalized_graph(original, "original") != expected_graph:
            raise ValueError("Unchanged external client graph differs from its reviewed bytes")
        packages, graphs, libs, classes = {}, {}, {}, {}
        for role in ROLES:
            self.project(role, "package-" + role, ["package", "-DskipTests", "-Dcheckstyle.skip",
                         "-Dspotbugs.skip", "-Djacoco.skip=true"], 900)
            graphs[role], _, provided = self.collect_role(role, internal)
            self.materialize(role, graphs[role])
            selected_core_identity(graphs[role], role)
            if CONSUMER.normalized_graph(graphs[role], role) != expected_graph:
                raise ValueError("Actual built server runtime differs from reviewed external graph")
            packages[role], libs[role], classes[role] = self.save_package(role, provided)
        if libs["control"] != libs["patched"] or classes["control"] != classes["patched"]:
            raise ValueError("Provided bytes or compiled application classes changed")
        equivalent = package_equivalence(packages["control"], packages["patched"], sdk, poms)
        BASE.save(self.output / "package-equivalence.json", equivalent)
        self.redirect_reports()
        self.project("patched", "focused-regressions", ["test", "-Dtest=" + ",".join(SUITES),
                     "-Dsurefire.failIfNoSpecifiedTests=false", "-DexcludedGroups=perf,smoke,real-services,spark,s3",
                     "-Dcheckstyle.skip", "-Dspotbugs.skip", "-Djacoco.skip=true"], 600)
        reports = self.output / "focused-reports"
        BASE.save(self.output / "focused-tests.json", verify_test_reports(reports))
        network = self.network_checks(policy, reviewed, original, graphs, packages, classes)
        if file_inventory(self.output / "input") != immutable_inputs:
            raise ValueError("Immutable selected proof input changed")
        for role in ROLES:
            if BASE.digest(packages[role]) != BASE.digest(self.build_root / role / "flight-server/target/arrow-flight-server-1.0.0-shaded.jar"):
                raise ValueError("Actual retained server package changed after build")
            if archive_hashes(packages[role]) != json.loads((packages[role].parent / "package-entries.json").read_text()):
                raise ValueError("Selected packaged class or resource changed after execution")
            if any(BASE.digest(packages[role].parent / "libs" / row["filename"]) != row["sha256"] for row in libs[role].values()):
                raise ValueError("Selected provided library changed after execution")
            inventory = json.loads((self.output / "models" / (role + "-source.json")).read_text())["after"]
            if any(BASE.digest(self.build_root / role / name) != expected for name, expected in inventory.items()):
                raise ValueError("Tracked local build input changed during execution")
        if any(BASE.digest(self.output / row["file"]) != row["sha256"] for graph in [original, *graphs.values()] for row in graph.values()):
            raise ValueError("Selected external dependency changed after resolution")
        self.snapshot("after")
        BASE.save(self.output / "result.json", {"ok": True, "scope": "isolated actual server package and loopback Flight SQL correctness",
             "benchmark_run": False, "sdk_recompiled": False, "server_source": CONSUMER.SERVER,
             "consumer_model_ready": True, "server_integrated": False, "isolated_package_tested": True,
             "network_transport_tested": True, "distribution_ready": False, "variants": list(ROLES),
             "network_launches": network["network_launches"], "cases_per_launch": len(policy["cases"]),
             "focused_tests": sum(SUITES.values()), "external_runtime_jars": len(original),
             "package_entries": equivalent["entries"], **{key: network[key] for key in (
                 "native_sha256", "mapped_libstdcxx_sha256", "native_roles")}, "image_id": self.image_id,
             "image_ref": self.pins["image"], "java_runtime": self.pins["java_runtime"]})

    def network_checks(self, policy, reviewed, original, graphs, packages, classes, evidence=None, reuse_data=False):
        """Run unchanged separate-client network checks over exact new or retained input bytes."""
        evidence = self.output if evidence is None else evidence
        guest_root = "/proof" if evidence == self.output else "/prior"
        cp_jars = [evidence / row["file"] for _, row in CONSUMER.ordered_items(original)]
        cp = ":".join(guest_root + "/" + str(path.relative_to(evidence)) for path in cp_jars)
        self.guest("compile-external-client", ["javac", "--add-modules=jdk.attach", "-proc:none", "--release", "21", "-classpath", cp,
                   "-d", "/proof/client-classes", *["/proof/input/" + name for name in (
                       "PrefixPackagedClient.java", "PrefixPairedLoad.java", "PrefixProcessMetrics.java")]])
        generated = self.output / "client-classes"
        compiled = {str(path.relative_to(generated)) for path in generated.rglob("*.class")}
        if not compiled or any(CONSUMER.jar_inventory(path) & compiled for path in cp_jars):
            raise ValueError("External client shadows a selected dependency class")
        java = ["java", "--add-modules=jdk.attach", "-ea", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-classpath", "/proof/client-classes:" + cp, "org.apache.arrow.flight.PrefixPackagedClient"]
        data = evidence / "data"
        if not reuse_data:
            generated_output = self.output / "data-generation"
            generation_plan = {"mode": "generate", "output_dir": "/proof/data-generation", "data_dir": "/proof/data",
                               "java_runtime": self.pins["java_runtime"]}
            BASE.save(self.output / "models/generate-plan.json", generation_plan)
            self.guest("generate-data", [*java, "/proof/models/generate-plan.json"], 120)
        manifest = data / "data-manifest.json"
        if not manifest.is_file() or manifest.is_symlink():
            raise ValueError("Missing deterministic dataset receipt")
        data_before = file_inventory(data)
        native_candidates = [path for path in cp_jars if NATIVE in CONSUMER.jar_inventory(path)]
        if len(native_candidates) != 1:
            raise ValueError("Unchanged client graph has ambiguous stock native resource")
        expected_native = native_hash(native_candidates[0])
        outcomes, native_runtime, native_roles = {}, None, None
        for role in ROLES:
            package = packages[role]
            if native_hash(package) != expected_native:
                raise ValueError("Packaged native engine differs from unchanged stock JNI")
            server_jars = [package, *sorted((package.parent / "libs").glob("*.jar"))]
            server_paths = {path: guest_root + "/" + str(path.relative_to(evidence)) for path in server_jars}
            for mode in (False, True):
                label = role + ("-retaining" if mode else "-copy")
                folder = self.output / "runtime" / label
                plan = {"mode": "run", "output_dir": "/proof/runtime/" + label, "role": role, "zero_copy": mode,
                        "server_jar": server_paths[package], "server_jar_sha256": BASE.digest(package),
                        "server_classpath_entries": [server_paths[path] for path in server_jars],
                        "server_main": MAIN, "data_dir": guest_root + "/data", "data_manifest_sha256": BASE.digest(manifest),
                        "java_runtime": self.pins["java_runtime"], "server_class_log": "/proof/runtime/" + label + "/server-classes.log",
                        "expected_server_class_sha256": reviewed["sdk_jars"][role]["class_sha256"],
                        "client_expected_core_jar_sha256": CONSUMER.JARS["original"][1],
                        "client_expected_core_class_sha256": reviewed["sdk_jars"]["control"]["class_sha256"],
                        "expected_native_sha256": {"duckdb": expected_native}}
                plan_path = self.output / "models" / (label + "-plan.json")
                BASE.save(plan_path, plan)
                client_log = "/proof/runtime/" + label + "-client-classes.log"
                client_gc = "/proof/runtime/" + label + "-client-gc.log"
                command = [*java[:3], "-Xlog:class+load=info:file=" + client_log + ":time,uptime,level,tags",
                           "-Xlog:gc*:file=" + client_gc + ":time,uptime,level,tags", *java[3:],
                           "/proof/" + str(plan_path.relative_to(self.output))]
                self.guest("network-" + label, command, 240)
                summary = json.loads((folder / "summary.json").read_text())
                outcomes[label] = verify_client(summary, plan, policy["cases"])
                oracle = json.loads((folder / "enum-oracle-regression.json").read_text())
                expected_refusals = {"missing-provider", "missing-encoding", "wrong-value-type", "unexpected-empty-domain",
                    "unexpected-empty-row", "unexpected-empty-batch", "unexpected-empty-row-count", "unexpected-empty-null-count",
                    "missing-populated-domain", "wrong-populated-domain"}
                if (oracle.get("ok") is not True or oracle.get("valid_examples") != 2
                        or not isinstance(oracle.get("refused_examples"), list)
                        or len(oracle["refused_examples"]) != 10 or set(oracle["refused_examples"]) != expected_refusals):
                    raise ValueError("Corrected enum oracle regression did not check every required negative observation")
                provider = CONSUMER.verify_providers(folder / "server-classes.log", server_jars, server_paths, SERVER_CLASSES)
                source_jars = [evidence / row["file"] for _, row in CONSUMER.ordered_items(graphs[role])]
                expected_classes = provider_class_hashes(source_jars, (*CONSUMER.PROVIDERS, "org.duckdb.DuckDBDriver"))
                for name in (MAIN, "pro.surpin.data.arrowflight.server.adapters.FlightSqlProducer",
                             "pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter"):
                    expected_classes[name] = classes[role]["flight-server/target/classes/" + name.replace(".", "/") + ".class"]
                if any(provider[name]["class_sha256"] != expected_classes[name] for name in SERVER_CLASSES):
                    raise ValueError("Actual packaged server loaded different critical reviewed or compiled class bytes")
                BASE.save(folder / "actual-server-providers.json", provider)
                client_paths = {path: guest_root + "/" + str(path.relative_to(evidence)) for path in cp_jars}
                client_providers = CONSUMER.verify_providers(self.output / "runtime" / (label + "-client-classes.log"),
                                                             cp_jars, client_paths, CONSUMER.PROVIDERS[:2])
                declared_client = summary.get("client_providers", {})
                if any(declared_client.get(name, {}).get("resource_count") != 1 or any(
                        declared_client.get(name, {}).get(key) != row[key] for key in ("jar_sha256", "class_sha256"))
                       for name, row in client_providers.items()):
                    raise ValueError("External client's independent actual provider reports differ")
                BASE.save(folder / "actual-client-providers.json", client_providers)
                native = summary.get("native", {})
                observed = native.get("roles", {})
                if (native.get("pid") != summary["server_process"]["pid"]
                        or native.get("maps_sha256") != BASE.digest(folder / "server-maps-before-stop.log")):
                    raise ValueError("Actual live mapping evidence is not bound to the exact owned server process")
                if observed.get("duckdb", {}).get("status") != "mapped" or observed.get("duckdb", {}).get("sha256") != expected_native:
                    raise ValueError("Actual server JNI mapping differs")
                runtime_sha = observed.get("libstdcxx", {}).get("sha256")
                if (observed.get("libstdcxx", {}).get("status") != "mapped"
                        or not isinstance(runtime_sha, str) or not re.fullmatch(r"[a-f0-9]{64}", runtime_sha)):
                    raise ValueError("Actual server C++ runtime mapping unavailable")
                if native_runtime is not None and runtime_sha != native_runtime:
                    raise ValueError("Actual mapped C++ runtime differs across package roles/modes")
                native_runtime = runtime_sha
                expected_roles = {"duckdb", "libstdcxx", "libc", "libm", "libgcc", "libpthread", "libdl", "loader"}
                if set(observed) != expected_roles:
                    raise ValueError("Actual native role inventory differs")
                normalized_roles = {}
                for name, row in observed.items():
                    if row.get("status") == "unmapped":
                        normalized_roles[name] = {"status": "unmapped"}
                    elif (row.get("status") == "mapped" and type(row.get("bytes")) is int and row["bytes"] > 0
                          and re.fullmatch(r"[a-f0-9]{64}", row.get("sha256", ""))):
                        normalized_roles[name] = {key: row[key] for key in ("status", "sha256", "bytes")}
                    else:
                        raise ValueError("Malformed actual native role observation")
                if native_roles is not None and normalized_roles != native_roles:
                    raise ValueError("Actual mapped native runtime roles changed between server launches")
                native_roles = normalized_roles
                if file_inventory(data) != data_before:
                    raise ValueError("Shared deterministic dataset changed between network checks")
        if any(BASE.digest(evidence / row["file"]) != row["sha256"] for graph in [original, *graphs.values()] for row in graph.values()):
            raise ValueError("Selected external dependency changed during network execution")
        return {"network_launches": len(outcomes), "native_sha256": expected_native,
                "mapped_libstdcxx_sha256": native_runtime, "native_roles": native_roles}


def main():
    """Run only on hosted CI and preserve cleanup, interruption metadata and raw outcomes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--server-source", type=Path)
    parser.add_argument("--receipts", type=Path)
    parser.add_argument("--finalize-only", action="store_true")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("Runtime tools execute only on a GitHub-hosted runner")
    if args.finalize_only:
        recover_server(args.output)
        return
    if not args.artifact or not args.server_source or not args.receipts:
        parser.error("--artifact, --server-source and --receipts are required for new work")
    proof = ServerProof(args.output)
    failure = None
    try:
        proof.work(args.artifact.resolve(strict=True), args.server_source.resolve(strict=True), args.receipts.resolve(strict=True))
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
            proof.retain_final_packages()
        except Exception as error:
            failure = failure or error
            BASE.save(proof.output / "package-retention-failure.json", {"type": type(error).__name__, "message": str(error)})
        try:
            proof.snapshot_models()
        except Exception as error:
            failure = failure or error
            BASE.save(proof.output / "model-snapshot-failure.json", {"type": type(error).__name__, "message": str(error)})
        BASE.save(proof.output / "finalization.json", {"ok": failure is None, "benchmark_run": False,
                  "result_present": (proof.output / "result.json").is_file(),
                  "cleanup_present": (proof.output / "cleanup.json").is_file()})
        BASE.seal(proof.output)
    if failure:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
