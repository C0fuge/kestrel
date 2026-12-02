#!/usr/bin/env python3
"""Check isolated experimental SDK consumers on the server-mediated external runtime graph."""
import argparse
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
import urllib.parse
import xml.etree.ElementTree as ET
import zipfile

HERE = Path(__file__).resolve().parent
SPEC = importlib.util.spec_from_file_location("prefix_artifact_proof", HERE / "arrow-prefix-proof.py")
BASE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(BASE)
INPUTS = HERE / "arrow-prefix"
NS = "http://maven.apache.org/POM/4.0.0"
ET.register_namespace("", NS)
UPSTREAM = {"run": 46822613563, "attempt": 1, "artifact": 15576731288,
            "sha": "4cca98381a6d97f76f4eb66b56015b6575023c75",
            "archive_sha256": "54d3ea9dddd15728c856efad1b094eb1c7a17b5732088b215b49854a5a2ae045",
            "archive_bytes": 222478848, "sealed_files": 417}
SERVER = "fcb8fd28b8a8e532371246fe3adaa19f29a93363"
GROUP, ARTIFACT = "proof.experimental.arrow", "flight-core-prefix"
VERSIONS = {role: "19.0.0-" + role + "-4cca98381a6d" for role in ("control", "patched")}
JARS = {"original": ("input/flight-core-19.0.0.jar", "330f7c70523e775fe65bebd4ded92e4669f5d958bdc439f5038299eb2c9bbc99"),
        "control": ("artifacts/control.jar", "e59b4d4d8fb1aed4004a2d0efd0eb96aceab7d6014d1f1f8bb8fa3d7cece837b"),
        "patched": ("artifacts/patched.jar", "38cc8c1ea10a7f9a08349a6820d74f90b43fa93e64ec764b75370625e98d1d47")}
PROVIDERS = ("org.apache.arrow.flight.ArrowMessage", "com.google.protobuf.CodedOutputStream",
             "org.apache.arrow.flight.grpc.AddWritableBuffer", "io.grpc.internal.MessageFramer",
             "io.grpc.netty.NettyWritableBuffer", "io.netty.buffer.ByteBuf")
ATOM = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.+\-]*")


def q(name):
    """Qualify one Maven element."""
    return "{" + NS + "}" + name


def xml(data):
    """Read bounded Maven XML without entity declarations or a namespace ambiguity."""
    if len(data) > 8 * 1024**2 or b"<!DOCTYPE" in data.upper() or b"<!ENTITY" in data.upper():
        raise ValueError("Unsafe or excessive Maven XML")
    root = ET.fromstring(data)
    if root.tag != q("project"):
        raise ValueError("Expected one namespaced Maven project")
    return root


def text(root, name, default=None):
    """Read one unambiguous scalar child."""
    children = root.findall(q(name))
    if len(children) > 1:
        raise ValueError("Duplicate Maven model field: " + name)
    return (children[0].text or "").strip() if children else default


def literal(value, field):
    """Refuse unresolved, ranged, mutable or unsafe artifact coordinates."""
    if (not isinstance(value, str) or not ATOM.fullmatch(value)
            or value.upper() in ("LATEST", "RELEASE") or value.upper().endswith("SNAPSHOT")):
        raise ValueError("Nonliteral Maven " + field)
    return value


def dependency(node):
    """Preserve every consumer dependency attribute and exclusion with literal coordinates."""
    allowed = {"groupId", "artifactId", "version", "type", "classifier", "scope", "optional", "exclusions"}
    if any(child.tag.removeprefix("{" + NS + "}") not in allowed for child in node):
        raise ValueError("Unsupported consumer dependency field")
    result = {key: literal(text(node, key), key) for key in ("groupId", "artifactId", "version")}
    for key in ("type", "classifier", "scope", "optional"):
        value = text(node, key)
        if value:
            result[key] = literal(value, key)
    if result.get("scope", "compile") not in ("compile", "runtime", "provided", "test", "import"):
        raise ValueError("Unsupported dependency scope")
    if result.get("optional", "false") not in ("true", "false"):
        raise ValueError("Invalid optional flag")
    exclusions = node.findall(q("exclusions"))
    if len(exclusions) > 1:
        raise ValueError("Duplicate exclusion list")
    result["exclusions"] = []
    for item in exclusions[0] if exclusions else []:
        if item.tag != q("exclusion") or {child.tag for child in item} != {q("groupId"), q("artifactId")}:
            raise ValueError("Unsupported exclusion metadata")
        result["exclusions"].append({key: ("*" if text(item, key) == "*" else literal(text(item, key), key))
                                     for key in ("groupId", "artifactId")})
    return result


def add_dependencies(parent, values):
    """Emit a literal Maven dependency list without copying executable model sections."""
    deps = ET.SubElement(parent, q("dependencies"))
    for value in values:
        node = ET.SubElement(deps, q("dependency"))
        for key in ("groupId", "artifactId", "version", "type", "classifier", "scope", "optional"):
            if key in value:
                ET.SubElement(node, q(key)).text = value[key]
        if value["exclusions"]:
            exclusions = ET.SubElement(node, q("exclusions"))
            for exclusion in value["exclusions"]:
                item = ET.SubElement(exclusions, q("exclusion"))
                for key in ("groupId", "artifactId"):
                    ET.SubElement(item, q(key)).text = exclusion[key]


def frozen_consumer(data, role):
    """Freeze the original SDK effective dependencies and management under a distinct local GAV."""
    original = xml(data)
    if [text(original, key) for key in ("groupId", "artifactId", "version")] != [
            "org.apache.arrow", "flight-core", "19.0.0"]:
        raise ValueError("Not the original SDK effective model")
    dependencies = original.findall(q("dependencies"))
    if len(dependencies) != 1:
        raise ValueError("Missing or duplicate SDK dependency list")
    direct = [dependency(node) for node in dependencies[0]]
    management = original.findall(q("dependencyManagement") + "/" + q("dependencies"))
    if len(management) > 1:
        raise ValueError("Duplicate SDK dependency management")
    managed = [dependency(node) for node in management[0]] if management else []
    root = ET.Element(q("project"))
    for key, value in (("modelVersion", "4.0.0"), ("groupId", GROUP), ("artifactId", ARTIFACT),
                       ("version", VERSIONS[role]), ("packaging", "jar"),
                       ("name", "Experimental Arrow prefix consumer")):
        ET.SubElement(root, q(key)).text = value
    licenses = original.findall(q("licenses"))
    if len(licenses) > 1:
        raise ValueError("Ambiguous SDK license metadata")
    if licenses:
        root.append(ET.fromstring(ET.tostring(licenses[0])))
    if managed:
        add_dependencies(ET.SubElement(root, q("dependencyManagement")), managed)
    add_dependencies(root, direct)
    ET.indent(root)
    body = ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"
    if b"${" in body or any(root.find(q(key)) is not None for key in (
            "parent", "repositories", "pluginRepositories", "build", "distributionManagement")):
        raise ValueError("Frozen consumer retained an inherited or executable model")
    return body, {"dependencies": direct, "dependency_management": managed,
                  "scope": "Original effective consumer model, literal parentless experimental GAV"}


def server_overlay(data, role):
    """Replace only core coordinates and exclude the original from all remaining dependency paths."""
    root = xml(data)
    parent = root.find(q("parent"))
    if parent is None:
        raise ValueError("Expected actual server parent")
    relative = parent.find(q("relativePath"))
    if relative is None:
        relative = ET.SubElement(parent, q("relativePath"))
    relative.text = "/server/pom.xml"
    direct = root.find(q("dependencies"))
    if direct is None:
        raise ValueError("Missing actual server dependencies")
    replaced = 0
    for node in direct:
        if (text(node, "groupId"), text(node, "artifactId")) == ("org.apache.arrow", "flight-core"):
            node.find(q("groupId")).text = GROUP
            node.find(q("artifactId")).text = ARTIFACT
            node.find(q("version")).text = VERSIONS[role]
            replaced += 1
        exclusions = node.find(q("exclusions"))
        if exclusions is None:
            exclusions = ET.SubElement(node, q("exclusions"))
        if not any((text(item, "groupId"), text(item, "artifactId")) == (
                "org.apache.arrow", "flight-core") for item in exclusions):
            item = ET.SubElement(exclusions, q("exclusion"))
            ET.SubElement(item, q("groupId")).text = "org.apache.arrow"
            ET.SubElement(item, q("artifactId")).text = "flight-core"
    if replaced != 1:
        raise ValueError("Expected exactly one direct original SDK dependency")
    ET.indent(root)
    return ET.tostring(root, encoding="utf-8", xml_declaration=True) + b"\n"


def runtime_coordinates(tree, internal):
    """Retain the actual selected runtime graph without flattening dependency management."""
    selected, reactor = {}, {}
    def visit(node, root=False):
        if not isinstance(node, dict):
            raise ValueError("Malformed actual dependency tree")
        if not root:
            scope = node.get("scope")
            if scope not in ("compile", "runtime"):
                raise ValueError("Non-runtime node in scope-filtered actual tree")
            values = [literal(node.get(key), key) for key in ("groupId", "artifactId", "version")]
            kind = literal(node.get("type", "jar"), "type")
            classifier = node.get("classifier", "") or ""
            if classifier:
                literal(classifier, "classifier")
            if kind != "jar":
                raise ValueError("Unsupported selected runtime artifact type: " + kind)
            key = ":".join([values[0], values[1], kind, classifier, values[2]])
            target = reactor if (values[0], values[1], values[2]) in internal else selected
            optional = node.get("optional", False)
            if not (type(optional) is bool or type(optional) is str and optional in ("true", "false")):
                raise ValueError("Invalid selected optional flag")
            row = {"groupId": values[0], "artifactId": values[1], "version": values[2],
                   "type": kind, "classifier": classifier, "scopes": [scope],
                   "optional_states": [optional in (True, "true")]}
            if key in target:
                row["scopes"] = sorted(set(target[key]["scopes"]) | {scope})
                row["optional_states"] = sorted(set(target[key]["optional_states"]) | set(row["optional_states"]))
            target[key] = row
        children = node.get("children", [])
        if not isinstance(children, list):
            raise ValueError("Malformed actual dependency children")
        for child in children:
            visit(child)
    visit(tree, True)
    if not selected:
        raise ValueError("Empty server-mediated external runtime graph")
    return selected, reactor


def normalized_graph(graph, role):
    """Normalize only the one selected core coordinate; preserve every other coordinate and scope."""
    result, count = {}, 0
    for key, row in graph.items():
        value = dict(row)
        original = (row["groupId"], row["artifactId"]) == ("org.apache.arrow", "flight-core")
        custom = (row["groupId"], row["artifactId"]) == (GROUP, ARTIFACT)
        if original or custom:
            if (role == "original" and (not original or row["version"] != "19.0.0")) or (
                    role != "original" and (not custom or row["version"] != VERSIONS[role])):
                raise ValueError("Wrong or surviving original core coordinate")
            if row["classifier"] or row["type"] != "jar":
                raise ValueError("Unexpected core type/classifier")
            count += 1
            value.update(groupId="org.apache.arrow", artifactId="flight-core", version="19.0.0")
            key = "org.apache.arrow:flight-core:jar::19.0.0"
            value.pop("sha256", None)
            value.pop("bytes", None)
        value.pop("file", None)
        if key in result:
            raise ValueError("Duplicate normalized dependency")
        result[key] = value
    if count != 1:
        raise ValueError("Expected one selected core artifact")
    return result


def ordered_items(graph):
    """Keep the selected core in the same normalized runtime classpath position for every role."""
    def key(item):
        value = item[1]
        if (value["groupId"], value["artifactId"]) in (("org.apache.arrow", "flight-core"), (GROUP, ARTIFACT)):
            return "org.apache.arrow:flight-core:jar::19.0.0"
        return item[0]
    return sorted(graph.items(), key=key)


def verify_upstream(archive, output):
    """Verify every original sealed member before reusing only the three immutable SDK artifacts."""
    if archive.stat().st_size != UPSTREAM["archive_bytes"] or BASE.digest(archive) != UPSTREAM["archive_sha256"]:
        raise ValueError("Upstream artifact ZIP pin differs")
    with zipfile.ZipFile(archive) as source:
        infos = source.infolist()
        names = [item.filename for item in infos]
        if len(names) != len(set(names)) or len(names) != UPSTREAM["sealed_files"] + 1:
            raise ValueError("Upstream member inventory differs")
        for item in infos:
            path = PurePosixPath(item.filename)
            if (path.is_absolute() or ".." in path.parts or "\\" in item.filename
                    or any(ord(char) < 32 for char in item.filename) or item.is_dir()
                    or stat.S_ISLNK(item.external_attr >> 16) or item.file_size > 256 * 1024**2):
                raise ValueError("Unsafe upstream member")
        seal = {}
        for line in source.read("SHA256SUMS").decode().splitlines():
            expected, name = line.split("  ", 1)
            if not re.fullmatch(r"[a-f0-9]{64}", expected) or name in seal:
                raise ValueError("Ambiguous upstream seal")
            seal[name] = expected
        if set(seal) != set(names) - {"SHA256SUMS"}:
            raise ValueError("Upstream seal omits or adds files")
        for name, expected in seal.items():
            with source.open(name) as stream:
                if hashlib.file_digest(stream, "sha256").hexdigest() != expected:
                    raise ValueError("Upstream raw hash differs")
        if source.testzip() is not None:
            raise ValueError("Upstream ZIP CRC differs")
        final = json.loads(source.read("finalization.json"))
        cleanup = json.loads(source.read("cleanup.json"))
        result = json.loads(source.read("result.json"))
        if (final.get("ok") is not True or final.get("result_present") is not True
                or result.get("ok") is not True or result.get("variants") != list(JARS)
                or result.get("case_count") != 65 or result.get("wire_files") != 58
                or cleanup.get("removed") is not True or cleanup.get("stopped") is not True
                or cleanup.get("oom_killed") is not False or cleanup.get("exit_code") != 0):
            raise ValueError("Upstream correctness/finalization/cleanup gate failed")
        for role, (name, expected) in JARS.items():
            data = source.read(name)
            if hashlib.sha256(data).hexdigest() != expected:
                raise ValueError("Upstream SDK JAR identity differs")
            (output / (role + ".jar")).write_bytes(data)
        for name in ("input/flight-core-19.0.0.pom", "input/pins.json"):
            (output / PurePosixPath(name).name).write_bytes(source.read(name))
    original = BASE.entries(output / "original.jar", reject_signed=True)
    family = {name for name in original if name.startswith("org/apache/arrow/flight/ArrowMessage") and name.endswith(".class")}
    if len(family) != 6:
        raise ValueError("Original class family differs")
    for role in ("control", "patched"):
        current = BASE.entries(output / (role + ".jar"))
        if current.keys() != original.keys() | {BASE.PROVENANCE}:
            raise ValueError("Derived SDK resource inventory differs")
        if any(current[name] != original[name] for name in original if name != BASE.OUTER):
            raise ValueError("Derived SDK changed another class/platform/service resource")
        if any(BASE.graph(current[name]) != BASE.graph(original[name]) for name in family):
            raise ValueError("Derived SDK ABI/nest graph differs")
    if BASE.entries(output / "control.jar")[BASE.OUTER] != original[BASE.OUTER]:
        raise ValueError("Control outer class is not the observed byte-identical control")
    if BASE.entries(output / "patched.jar")[BASE.OUTER] == original[BASE.OUTER]:
        raise ValueError("Patched outer class is unchanged")
    BASE.save(output / "upstream-verification.json", {**UPSTREAM, "ok": True,
              "sealed_files_verified": len(seal), "class_family_count": len(family),
              "sdk_recompiled": False, "compiler_downloaded": False})


def upstream_receipts(folder):
    """Bind retained GitHub run and artifact metadata to the immutable upstream proof input."""
    run = json.loads((folder / "run.json").read_text())
    artifact = json.loads((folder / "artifact.json").read_text())
    if (run.get("id") != UPSTREAM["run"] or run.get("head_sha") != UPSTREAM["sha"]
            or run.get("run_attempt") != 1 or run.get("status") != "completed"
            or run.get("conclusion") != "success" or run.get("event") != "workflow_dispatch"
            or run.get("path") != ".github/workflows/arrow-prefix-proof.yml"
            or artifact.get("id") != UPSTREAM["artifact"] or artifact.get("expired") is not False
            or artifact.get("size_in_bytes") != UPSTREAM["archive_bytes"]
            or artifact.get("digest") != "sha256:" + UPSTREAM["archive_sha256"]
            or artifact.get("workflow_run", {}).get("id") != UPSTREAM["run"]
            or artifact.get("workflow_run", {}).get("head_sha") != UPSTREAM["sha"]):
        raise ValueError("Retained upstream run/artifact receipt differs")


def jar_inventory(path, verify_crc=False):
    """Inspect large unchanged native JARs without loading their payloads into memory."""
    with zipfile.ZipFile(path) as archive:
        infos = archive.infolist()
        names = set()
        if len(infos) > 100000 or sum(item.file_size for item in infos) > 2 * 1024**3:
            raise ValueError("Excessive runtime JAR inventory")
        for item in infos:
            name, member = item.filename, PurePosixPath(item.filename)
            if (name in names or member.is_absolute() or ".." in member.parts or "\\" in name
                    or item.file_size > 1024**3 or stat.S_ISLNK(item.external_attr >> 16)):
                raise ValueError("Unsafe or duplicate runtime JAR member")
            names.add(name)
        if verify_crc and archive.testzip() is not None:
            raise ValueError("Runtime JAR CRC differs")
        return names


def verify_providers(log, jars, guest_paths, classes=PROVIDERS):
    """Bind actual JVM providers to unique selected artifact and class bytes without instrumentation."""
    records = {}
    contents = {path: jar_inventory(path) for path in jars}
    loaded = log.read_text()
    for name in classes:
        entry = name.replace(".", "/") + ".class"
        candidates = [path for path in jars if entry in contents[path]]
        hits = re.findall(r"\]\s+" + re.escape(name) + r" source:\s+(\S+)\s*$", loaded, re.M)
        if len(candidates) != 1 or len(hits) != 1:
            raise ValueError("Missing or duplicate actual class provider: " + name)
        path = candidates[0]
        uri = urllib.parse.urlparse(hits[0])
        if uri.scheme != "file" or uri.netloc or urllib.parse.unquote(uri.path) != guest_paths[path]:
            raise ValueError("Actual class provider differs: " + name)
        with zipfile.ZipFile(path) as archive:
            if archive.getinfo(entry).file_size > 2 * 1024**2:
                raise ValueError("Excessive provider class")
            class_bytes = archive.read(entry)
        records[name] = {"jar_sha256": BASE.digest(path),
                         "class_sha256": hashlib.sha256(class_bytes).hexdigest(),
                         "provider": hits[0], "resource_count": 1}
    return records


def verify_transport(folder, summary, expected):
    """Require every named actual transport case and complete retained gRPC frame stream."""
    required, rows = expected["cases"], summary.get("cases")
    if (summary.get("ok") is not True or summary.get("allocator_after") != 0
            or summary.get("resource_count") != 1 or summary.get("transport_fast_append_tested") is not True
            or summary.get("case_count") != len(required)
            or summary.get("wire_case_count") != sum(row["wire"] for row in required)
            or summary.get("server_integrated", False) is not False
            or summary.get("network_transport_tested", False) is not False
            or not isinstance(rows, list) or len(rows) != len(required)):
        raise ValueError("Incomplete actual transport inventory")
    wires, partials = {}, {}
    for row, wanted in zip(rows, required):
        if (row.get("name") != wanted["name"] or row.get("category") != wanted["category"]
                or row.get("ok") is not True or row.get("allocator_after") != 0
                or row.get("wire_complete") is not wanted["wire"]):
            raise ValueError("Actual transport case or lifetime differs")
        if wanted["wire"]:
            name = wanted["name"] + ".bin"
            if not re.fullmatch(r"[a-z0-9_-]+\.bin", name):
                raise ValueError("Unsafe transport wire name")
            path = folder / "wires" / name
            if not path.is_file() or path.is_symlink():
                raise ValueError("Missing complete transport wire")
            wires[name] = BASE.digest(path)
            if row.get("wire_sha256") != wires[name] or row.get("wire_bytes") != path.stat().st_size:
                raise ValueError("Transport wire bytes differ")
            data, offset, payloads = path.read_bytes(), 0, []
            while offset < len(data):
                if len(data) - offset < 5 or data[offset] != 0:
                    raise ValueError("Invalid complete uncompressed gRPC frame header")
                size = int.from_bytes(data[offset + 1:offset + 5], "big")
                offset += 5
                if size > len(data) - offset:
                    raise ValueError("Truncated complete gRPC frame payload")
                payloads.append(hashlib.sha256(data[offset:offset + size]).hexdigest())
                offset += size
            if not payloads or row.get("frame_count") != len(payloads) or row.get("payload_sha256") != payloads:
                raise ValueError("Actual gRPC framing/payload inventory differs")
        else:
            name = wanted["name"] + ".bin"
            path = folder / "partial" / name
            if not path.is_file() or path.is_symlink():
                raise ValueError("Missing labelled partial transport bytes")
            partials[name] = BASE.digest(path)
            if row.get("partial_sha256") != partials[name] or row.get("partial_bytes") != path.stat().st_size:
                raise ValueError("Partial transport bytes differ")
        if wanted["category"] == "append-probe" and (
                row.get("append_returned") is not (wanted["name"] == "append-enabled-empty")
                or row.get("target_class") != "io.grpc.internal.MessageFramer$BufferChainOutputStream"):
            raise ValueError("Actual append availability probe failed")
    actual = {str(path.relative_to(folder / "wires")) for path in (folder / "wires").rglob("*") if path.is_file()}
    if actual != wires.keys():
        raise ValueError("Unexpected transport wire inventory")
    actual_partial = {str(path.relative_to(folder / "partial")) for path in (folder / "partial").rglob("*") if path.is_file()}
    if actual_partial != partials.keys():
        raise ValueError("Unexpected partial transport inventory")
    return wires


def same_json(path, value):
    """Resume only byte-preserved structured evidence whose complete content already agrees."""
    if path.is_symlink():
        raise ValueError("Linked evidence receipt is refused")
    if path.exists():
        if not path.is_file() or path.stat().st_size > 16 * 1024**2 or json.dumps(
                json.loads(path.read_text()), sort_keys=True) != json.dumps(value, sort_keys=True):
            raise ValueError("Existing evidence receipt differs")
        return
    BASE.save(path, value)


def recovery_owner(output):
    """Validate the original task ownership before deriving any sibling cache or sidecar path."""
    output = output.absolute()
    if any(path.is_symlink() for path in (output, *output.parents)):
        raise ValueError("Linked original output path is refused")
    output = output.resolve(strict=True)
    path = output / "owner.json"
    if path.is_symlink() or not path.is_file() or path.stat().st_size > 64 * 1024:
        raise ValueError("Original owner record is unavailable")
    owner = json.loads(path.read_text())
    pins = json.loads((INPUTS / "pins.json").read_text())
    nonce = owner.get("nonce")
    if (not isinstance(nonce, str) or not re.fullmatch(r"[a-f0-9]{32}", nonce)
            or owner.get("intended_container_name") != "arrow-prefix-" + nonce
            or owner.get("image") != pins["image"]):
        raise ValueError("Invalid consumer recovery ownership")
    return output, owner


def recover_consumer(output):
    """Seal owned cleanup first, then preserve missing model metadata in a separately sealed sidecar."""
    output, owner = recovery_owner(output)
    BASE.recover(output)
    if (output / "models/resolved-poms.json").is_file():
        return
    original_seal = BASE.digest(output / "SHA256SUMS")
    sidecar = output.parent / (output.name + "-model-recovery")
    bound = {"nonce": owner["nonce"], "image": owner["image"],
             "intended_container_name": owner["intended_container_name"],
             "original_output_name": output.name, "original_seal_sha256": original_seal,
             "cache_name": "prefix-m2-" + owner["nonce"], "scope": "read-only supplemental POM retention"}
    if sidecar.is_symlink() or sidecar.exists() and not sidecar.is_dir():
        raise ValueError("Refuse unowned linked model recovery sidecar")
    if sidecar.exists():
        if not (sidecar / "owner.json").is_file():
            raise ValueError("Existing model recovery sidecar has no owner")
        same_json(sidecar / "owner.json", bound)
    else:
        sidecar.mkdir()
        BASE.save(sidecar / "owner.json", bound)
    if (sidecar / "SHA256SUMS").is_file():
        BASE.recover(sidecar)
        return
    failure = None
    try:
        stable = False
        for name in ("cleanup.json", "cleanup-recovery.json"):
            path = output / name
            if not path.is_file():
                continue
            report = json.loads(path.read_text())
            stable |= report.get("removed") is True and report.get("stopped") is True
            stable |= (report.get("container_present") is False
                       and report.get("verified_absent_name") == owner["intended_container_name"])
        if not stable:
            raise ValueError("Owned cleanup is not proved; cache snapshot is refused")
        proof = object.__new__(ConsumerProof)
        proof.output, proof.nonce = sidecar, owner["nonce"]
        proof.cache = output.parent / bound["cache_name"]
        proof.snapshot_models()
    except Exception as error:
        failure = error
        same_json(sidecar / "model-capture-failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        try:
            same_json(sidecar / "consumer-model-recovery.json", {
                "original_seal_sha256": original_seal, "metadata_captured": failure is None,
                "work_restarted": False, "runtime_executed": False, "dependency_resolution_performed": False,
                "result_ready": False, "consumer_model_ready": False, "server_integrated": False,
                "distribution_ready": False})
        finally:
            BASE.seal(sidecar)
    if failure:
        raise ValueError("Supplemental model capture failed; original and sidecar seals retained") from failure


def guest_resources(value=None, affinity=None):
    """Keep the old correctness limits or accept only the fixed four-CPU screening contract."""
    default = {"memory": 6 * 1024**3, "swap": 6 * 1024**3, "nano_cpus": 2000000000, "pids": 256}
    if value is None:
        return default, ["--memory=6g", "--memory-swap=6g", "--cpus=2", "--pids-limit=256"]
    expected = {"memory": 8 * 1024**3, "swap": 8 * 1024**3, "nano_cpus": 4000000000, "pids": 256}
    if (not isinstance(value, dict) or set(value) != {*expected, "cpu_set"}
            or any(type(value.get(key)) is not int or value[key] != wanted for key, wanted in expected.items())
            or not isinstance(value.get("cpu_set"), str) or not re.fullmatch(r"[0-9]+(?:,[0-9]+){3}", value["cpu_set"])):
        raise ValueError("Only the fixed screening resource contract is allowed")
    cpus = [int(item) for item in value["cpu_set"].split(",")]
    allowed = set(os.sched_getaffinity(0) if affinity is None else affinity)
    if cpus != sorted(set(cpus)) or len(cpus) != 4 or not set(cpus) <= allowed or ",".join(map(str, cpus)) != value["cpu_set"]:
        raise ValueError("Screening needs four distinct allowed CPUs in a stable order")
    return expected, ["--memory=8g", "--memory-swap=8g", "--cpus=4", "--cpuset-cpus=" + value["cpu_set"], "--pids-limit=256"]


class ConsumerProof(BASE.Proof):
    """Reuse exact owned cleanup and sealing while resolving no server application binaries."""

    def start_guest(self, source, resources=None):
        """Start one immutable-image guest with exact bounded resources and read-only source inputs."""
        expected_limits, resource_arguments = guest_resources(resources)
        self.run("pull", ["docker", "pull", self.pins["image"]], timeout=180)
        _, raw = self.run("image", ["docker", "image", "inspect", "--format",
            '{"id":{{json .Id}},"digests":{{json .RepoDigests}}}', self.pins["image"]])
        image = json.loads(raw)
        if (not re.fullmatch(r"sha256:[a-f0-9]{64}", image["id"]) or not any(
                item.split("@", 1)[-1] == self.pins["image"].split("@", 1)[-1] for item in image["digests"])):
            raise ValueError("Immutable image digest differs")
        self.image_id = image["id"]
        BASE.save(self.output / "image.json", {"requested": self.pins["image"], **image})
        self.snapshot("before")
        _, identity = self.run("create", ["docker", "create", "--name", self.name, "--hostname", "proof-node",
            "--label", "prefix.proof=" + self.nonce, *resource_arguments, "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp", "-e", "MAVEN_CONFIG=/m2",
            "-e", "JAVA_TOOL_OPTIONS=-Xmx2g -Duser.home=/tmp",
            "-v", str(self.output) + ":/proof", "-v", str(self.output / "input") + ":/proof/input:ro",
            "-v", str(source) + ":/server:ro", "-v", str(self.cache) + ":/m2",
            self.pins["image"], "sh", "-c", 'trap "exit 0" TERM INT; while :; do sleep 1 & wait $!; done'])
        self.container = identity.strip()
        if not re.fullmatch(r"[a-f0-9]{64}", self.container):
            raise ValueError("Missing full owned identity")
        BASE.save(self.output / "container.json", {"id": self.container, "name": self.name})
        self.run("start", ["docker", "start", self.container])
        _, raw = self.run("actual-limits", ["docker", "inspect", "--format",
            '{"memory":{{.HostConfig.Memory}},"swap":{{.HostConfig.MemorySwap}},'
            '"nano_cpus":{{.HostConfig.NanoCpus}},"pids":{{.HostConfig.PidsLimit}}}', self.container])
        limits = json.loads(raw)
        if limits != expected_limits:
            raise ValueError("Actual owned limits differ")
        BASE.save(self.output / "limits.json", limits)
        if resources is not None:
            _, actual_set = self.run("actual-cpu-set", ["docker", "inspect", "--format", "{{json .HostConfig.CpusetCpus}}", self.container])
            if json.loads(actual_set) != resources["cpu_set"]:
                raise ValueError("Actual owned CPU affinity differs")
            BASE.save(self.output / "cpu-affinity.json", {"requested": resources["cpu_set"], "actual": json.loads(actual_set),
                      "allowed_host_cpus": sorted(os.sched_getaffinity(0))})
        self.snapshot("guest-before")
        self.guest("java-version", ["java", "-version"])
        if self.pins["java_runtime"] not in self.last_stderr:
            raise ValueError("Actual Java runtime differs")
        version = self.guest("maven-version", ["mvn", "-version"])
        (self.output / "models/maven-version.txt").write_text(version + self.last_stderr)

    def mvn(self, label, pom, arguments, timeout=180):
        """Run one pinned Maven goal inside the task-local repository."""
        return self.guest(label, ["mvn", "-B", "-ntp", "-f", pom, "-Dmaven.repo.local=/m2", *arguments], timeout)

    def repository_file(self, group, artifact, version, extension, data):
        """Install actual unmodified metadata or a distinct experimental artifact without fake JARs."""
        for key, value in (("group", group), ("artifact", artifact), ("version", version)):
            literal(value, key)
        target = self.cache / group.replace(".", "/") / artifact / version / (artifact + "-" + version + "." + extension)
        target.parent.mkdir(parents=True, exist_ok=True)
        if target.exists() and target.read_bytes() != data:
            raise ValueError("Task-local Maven identity already has other bytes")
        if not target.exists():
            target.write_bytes(data)
        return {"groupId": group, "artifactId": artifact, "version": version,
                "extension": extension, "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()}

    def reactor_metadata(self, source):
        """Copy only the actual pinned reactor descriptors into the private resolver repository."""
        root = xml((source / "pom.xml").read_bytes())
        modules = root.find(q("modules"))
        if modules is None:
            raise ValueError("Missing actual reactor modules")
        paths = [Path("pom.xml")]
        for node in modules:
            value = (node.text or "").strip()
            if not re.fullmatch(r"[A-Za-z0-9_-]+", value):
                raise ValueError("Unsafe reactor module path")
            paths.append(Path(value) / "pom.xml")
        receipts, internal = [], set()
        folder = self.output / "models/reactor-poms"
        folder.mkdir(parents=True)
        for path in paths:
            data = (source / path).read_bytes()
            model = xml(data)
            parent = model.find(q("parent"))
            group = text(model, "groupId", text(parent, "groupId") if parent is not None else None)
            version = text(model, "version", text(parent, "version") if parent is not None else None)
            artifact = text(model, "artifactId")
            internal.add((group, artifact, version))
            receipt = self.repository_file(group, artifact, version, "pom", data)
            receipt.update(source="/server/" + str(path), metadata_only=True, fake_jar_created=False)
            receipts.append(receipt)
            (folder / (artifact + ".pom")).write_bytes(data)
        BASE.save(self.output / "models/reactor-descriptors.json", receipts)
        return internal

    def collect(self, role, pom, internal):
        """Collect actual Maven-selected runtime dependencies without requiring reactor binaries."""
        target = "/proof/models/" + role
        (self.output / "models" / role).mkdir(exist_ok=True)
        self.mvn("effective-server-" + role, pom, ["org.apache.maven.plugins:maven-help-plugin:3.5.1:effective-pom",
                 "-Doutput=" + target + "/effective-server-pom.xml"], 240)
        profiles = self.mvn("active-profiles-" + role, pom,
                            ["org.apache.maven.plugins:maven-help-plugin:3.5.1:active-profiles"], 120)
        (self.output / "models" / role / "active-profiles.txt").write_text(profiles)
        for kind in ("json", "text"):
            self.mvn("tree-" + role + "-" + kind, pom,
                     ["org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree", "-Dscope=runtime",
                      "-DoutputType=" + kind, "-DoutputFile=" + target + "/tree." + kind], 300)
        tree = json.loads((self.output / "models" / role / "tree.json").read_text())
        graph, reactor = runtime_coordinates(tree, internal)
        BASE.save(self.output / "models" / role / "selected-reactor.json", reactor)
        return graph, reactor

    def snapshot_models(self):
        """Resume bounded byte-equal POM retention from only the exact nonce-bound task cache."""
        if not isinstance(self.nonce, str) or not re.fullmatch(r"[a-f0-9]{32}", self.nonce):
            raise ValueError("Invalid metadata cache nonce")
        expected = self.output.parent / ("prefix-m2-" + self.nonce)
        if (self.cache.absolute() != expected.absolute() or self.cache.is_symlink()
                or not self.cache.is_dir() or self.cache.resolve() != expected.absolute()
                or any(path.is_symlink() for path in (self.output, *self.output.parents))):
            raise ValueError("Metadata cache is not the exact owned nonce path")
        folder = self.output / "models/resolved-poms"
        if any(path.is_symlink() for path in (folder, *folder.parents)):
            raise ValueError("Linked model snapshot destination is refused")
        folder.mkdir(parents=True, exist_ok=True)
        receipts, total = [], 0
        paths, scanned, deadline = [], 0, time.monotonic() + 30
        for base, directories, files in os.walk(self.cache, followlinks=False):
            if time.monotonic() > deadline:
                raise TimeoutError("Resolved POM snapshot exceeded its work bound")
            scanned += len(directories) + len(files)
            if scanned > 100000:
                raise ValueError("Excessive metadata cache scan")
            for name in (*directories, *files):
                if (Path(base) / name).is_symlink():
                    raise ValueError("Unexpected link in metadata cache")
            for name in files:
                if name.endswith(".pom"):
                    paths.append(Path(base) / name)
            if len(paths) > 20000:
                raise ValueError("Excessive resolved POM count")
        paths.sort()
        for path in paths:
            if time.monotonic() > deadline:
                raise TimeoutError("Resolved POM snapshot exceeded its work bound")
            relative = path.relative_to(self.cache)
            if "\\" in str(relative) or any(ord(char) < 32 for char in str(relative)):
                raise ValueError("Unsafe resolved POM snapshot name")
            before = path.stat()
            total += before.st_size
            if not stat.S_ISREG(before.st_mode) or before.st_size > 8 * 1024**2 or total > 256 * 1024**2:
                raise ValueError("Excessive resolved POM metadata bytes")
            data = path.read_bytes()
            after = path.stat()
            if before.st_size != after.st_size or before.st_mtime_ns != after.st_mtime_ns:
                raise ValueError("Resolved POM changed during final snapshot")
            target = folder / relative
            if any(parent.is_symlink() for parent in (target, *target.parents)):
                raise ValueError("Linked partial model snapshot is refused")
            target.parent.mkdir(parents=True, exist_ok=True)
            if target.exists():
                if not target.is_file() or target.stat().st_size != len(data) or target.read_bytes() != data:
                    raise ValueError("Existing partial model bytes differ")
            else:
                with target.open("xb") as output:
                    output.write(data)
            receipts.append({"path": str(relative), "bytes": len(data), "sha256": hashlib.sha256(data).hexdigest()})
        expected_names = {str(path.relative_to(self.cache)) for path in paths}
        actual_names = set()
        scanned = 0
        for base, directories, files in os.walk(folder, followlinks=False):
            scanned += len(directories) + len(files)
            if time.monotonic() > deadline or scanned > 100000:
                raise ValueError("Partial model inventory exceeds its work bound")
            for name in (*directories, *files):
                if (Path(base) / name).is_symlink():
                    raise ValueError("Linked partial model snapshot is refused")
            actual_names.update(str((Path(base) / name).relative_to(folder)) for name in files)
        if expected_names != actual_names:
            raise ValueError("Existing model snapshot contains unowned or missing files")
        same_json(self.output / "models/resolved-poms.json", {"files": receipts, "bytes": total,
                  "scope": "Actual isolated resolver POM files, including parent/BOM/plugin descriptors; no settings or credentials"})

    def materialize(self, role, graph):
        """Copy only selected external runtime JARs with their full classifier/type coordinates."""
        root = ET.Element(q("project"))
        for key, value in (("modelVersion", "4.0.0"), ("groupId", "proof.synthetic"),
                           ("artifactId", "runtime-artifact-copy"), ("version", "1")):
            ET.SubElement(root, q(key)).text = value
        plugin = ET.SubElement(ET.SubElement(ET.SubElement(root, q("build")), q("plugins")), q("plugin"))
        for key, value in (("groupId", "org.apache.maven.plugins"), ("artifactId", "maven-dependency-plugin"), ("version", "3.8.1")):
            ET.SubElement(plugin, q(key)).text = value
        items = ET.SubElement(ET.SubElement(plugin, q("configuration")), q("artifactItems"))
        folder = self.output / "deps" / role
        folder.mkdir(parents=True)
        for index, (key, row) in enumerate(ordered_items(graph)):
            item = ET.SubElement(items, q("artifactItem"))
            for field in ("groupId", "artifactId", "version", "type", "classifier"):
                if row[field]:
                    ET.SubElement(item, q(field)).text = row[field]
            row["file"] = f"deps/{role}/{index:04}.jar"
            ET.SubElement(item, q("outputDirectory")).text = "/proof/deps/" + role
            ET.SubElement(item, q("destFileName")).text = f"{index:04}.jar"
        ET.indent(root)
        path = self.output / "models" / role / "copy-pom.xml"
        path.write_bytes(ET.tostring(root, encoding="utf-8", xml_declaration=True))
        self.mvn("copy-selected-" + role, "/proof/" + str(path.relative_to(self.output)),
                 ["org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy"], 480)
        for row in graph.values():
            path = self.output / row["file"]
            if path.is_symlink() or not path.is_file():
                raise ValueError("Selected actual runtime artifact is missing")
            row.update(sha256=BASE.digest(path), bytes=path.stat().st_size)
            jar_inventory(path, verify_crc=True)
        if {path.name for path in folder.iterdir()} != {Path(row["file"]).name for row in graph.values()}:
            raise ValueError("Unexpected selected runtime artifact")
        BASE.save(self.output / "models" / role / "selected-external.json", graph)

    def work(self, archive, source):
        """Freeze and verify consumer models, real external graphs and independent runtime fixtures."""
        actual = subprocess.check_output(["git", "-C", str(source), "rev-parse", "HEAD"], text=True).strip()
        if actual != SERVER or subprocess.check_output(["git", "-C", str(source), "status", "--porcelain"], text=True):
            raise ValueError("Server source is not the exact clean pinned checkout")
        BASE.save(self.output / "server-source.json", {"sha": actual, "source_mutated": False,
                  "scope": "Real baseline POM external runtime graph; server classes are not built or executed"})
        upstream_receipts(archive.parent)
        for name in ("run.json", "artifact.json"):
            shutil.copyfile(archive.parent / name, self.output / "input" / ("upstream-" + name))
        verify_upstream(archive, self.output / "input")
        for name in ("PrefixWireProof.java", "expected-inventory.json", "PrefixGrpcTransportProof.java",
                     "PrefixWritableBufferProbe.java", "expected-transport-inventory.json"):
            shutil.copyfile(INPUTS / name, self.output / "input" / name)
        if BASE.digest(self.output / "input/expected-inventory.json") != self.pins["fixture_inventory_sha256"]:
            raise ValueError("Unchanged original fixture inventory drifted")
        if BASE.digest(self.output / "input/PrefixWireProof.java") != "49eec32b475e4371536447b3ea821d31a9808bbf023abeeb73fa5132fb1f57e6":
            raise ValueError("Unchanged original 65-case fixture drifted")
        if BASE.digest(self.output / "input/pins.json") != BASE.digest(INPUTS / "pins.json"):
            raise ValueError("Upstream SDK pins differ from source pins")
        transport = json.loads((self.output / "input/expected-transport-inventory.json").read_text())
        if set(transport["required_providers"]) != set(PROVIDERS):
            raise ValueError("Transport provider inventory differs")
        for name, metadata in transport.get("source_artifacts", {}).items():
            if (Path(name).name != name or not name.endswith("-sources.jar")
                    or not metadata["url"].startswith("https://repo.maven.apache.org/maven2/io/grpc/")):
                raise ValueError("Unexpected transport source archive")
            BASE.streamed_download(metadata, self.output / "input" / name,
                                   self.output / (name + ".download.json"), 16 * 1024**2, 60)
            source_entries = BASE.entries(self.output / "input" / name)
            for entry, expected_hash in metadata["source_entries"].items():
                if entry not in source_entries or hashlib.sha256(source_entries[entry]).hexdigest() != expected_hash:
                    raise ValueError("Pinned upstream transport source differs")
        input_hashes = {path.name: BASE.digest(path) for path in (self.output / "input").iterdir()}
        internal = self.reactor_metadata(source)
        self.repository_file("org.apache.arrow", "flight-core", "19.0.0", "pom",
                             (self.output / "input/flight-core-19.0.0.pom").read_bytes())
        self.repository_file("org.apache.arrow", "flight-core", "19.0.0", "jar",
                             (self.output / "input/original.jar").read_bytes())
        self.start_guest(source)
        sdk = "/proof/input/flight-core-19.0.0.pom"
        self.mvn("effective-original-sdk", sdk, ["org.apache.maven.plugins:maven-help-plugin:3.5.1:effective-pom",
                 "-Doutput=/proof/models/effective-original-sdk.xml"], 240)
        profiles = self.mvn("active-original-sdk", sdk,
                            ["org.apache.maven.plugins:maven-help-plugin:3.5.1:active-profiles"], 120)
        (self.output / "models/sdk-active-profiles.txt").write_text(profiles)
        effective = (self.output / "models/effective-original-sdk.xml").read_bytes()
        contracts = {}
        for role in ("control", "patched"):
            body, contract = frozen_consumer(effective, role)
            contracts[role] = contract
            (self.output / "models" / (role + ".pom")).write_bytes(body)
            self.repository_file(GROUP, ARTIFACT, VERSIONS[role], "pom", body)
            self.repository_file(GROUP, ARTIFACT, VERSIONS[role], "jar",
                                 (self.output / "input" / (role + ".jar")).read_bytes())
        if contracts["control"] != contracts["patched"]:
            raise ValueError("Experimental consumers differ beyond their own coordinate")
        BASE.save(self.output / "models/frozen-consumer-model.json", contracts["control"])
        graphs, reactors, wires, frames = {}, {}, {}, {}
        expected = json.loads((self.output / "input/expected-inventory.json").read_text())
        for role in JARS:
            if role == "original":
                pom = "/server/flight-server/pom.xml"
            else:
                folder = self.output / "models" / role
                folder.mkdir()
                path = folder / "server-pom.xml"
                path.write_bytes(server_overlay((source / "flight-server/pom.xml").read_bytes(), role))
                pom = "/proof/" + str(path.relative_to(self.output))
            graphs[role], reactors[role] = self.collect(role, pom, internal)
            self.materialize(role, graphs[role])
            for row in graphs[role].values():
                if row["groupId"] == "io.grpc" and row["version"] != "1.84.2":
                    raise ValueError("Actual server gRPC version differs")
                if row["groupId"] == "io.netty" and row["artifactId"] in (
                        "netty-buffer", "netty-common", "netty-handler", "netty-transport", "netty-codec-http2"
                        ) and row["version"] != "4.2.19.Final":
                    raise ValueError("Actual server Netty version differs")
                if (row["groupId"], row["artifactId"]) == ("com.google.protobuf", "protobuf-java") and (
                        row["version"] != "4.34.1" or row["sha256"] != self.pins["protobuf-java-4.34.1.jar"]["sha256"]):
                    raise ValueError("Actual server protobuf pin differs")
        if not normalized_graph(graphs["original"], "original") == normalized_graph(
                graphs["control"], "control") == normalized_graph(graphs["patched"], "patched"):
            raise ValueError("Real selected external coordinates/scopes/JAR bytes changed beyond core")
        if not reactors["original"] == reactors["control"] == reactors["patched"]:
            raise ValueError("Actual reactor runtime coordinates changed")
        BASE.save(self.output / "models/graph-equivalence.json", {"ok": True,
                  "external_runtime_artifacts": {role: len(value) for role, value in graphs.items()},
                  "internal_runtime_artifacts_executed": False, "allowed_difference": "selected core GAV/JAR only"})
        original_cp = ":".join("/proof/" + row["file"] for _, row in ordered_items(graphs["original"]))
        self.guest("compile-fixtures", ["javac", "-proc:none", "--release", "21", "-classpath", original_cp,
                   "-d", "/proof/fixture-classes", "/proof/input/PrefixWireProof.java",
                   "/proof/input/PrefixGrpcTransportProof.java", "/proof/input/PrefixWritableBufferProbe.java"])
        generated = self.output / "fixture-classes"
        for role, graph in graphs.items():
            ordered = ordered_items(graph)
            jars = [self.output / row["file"] for _, row in ordered]
            paths = {path: "/proof/" + str(path.relative_to(self.output)) for path in jars}
            BASE.save(self.output / "models" / role / "runtime-classpath.json",
                      {"entries": [{"coordinate": key, "guest_path": paths[self.output / row["file"]],
                                    "sha256": row["sha256"]} for key, row in ordered],
                       "order": "Normalized original core coordinate; all other complete coordinates unchanged",
                       "server_application_classes_present": False})
            for jar in jars:
                if jar_inventory(jar) & {str(path.relative_to(generated)) for path in generated.rglob("*.class")}:
                    raise ValueError("Fixture shadows a dependency class")
            candidates = [jar for jar in jars if BASE.OUTER in jar_inventory(jar)]
            if len(candidates) != 1 or BASE.digest(candidates[0]) != JARS[role][1]:
                raise ValueError("Selected runtime core class/JAR differs")
            core = candidates[0]
            class_sha = hashlib.sha256(BASE.entries(core)[BASE.OUTER]).hexdigest()
            cp = ":".join(["/proof/fixture-classes", *(paths[path] for path in jars)])
            for fixture, main in (("wire", "PrefixWireProof"), ("grpc", "PrefixGrpcTransportProof")):
                folder = self.output / "runtime" / (fixture + "-" + role)
                log = self.output / "runtime" / (fixture + "-classes-" + role + ".log")
                self.guest(fixture + "-fixture-" + role, ["java", "-ea", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                    "-Xlog:class+load=info:file=/proof/" + str(log.relative_to(self.output)) + ":time,uptime,level,tags",
                    "-Darrow.memory.debug.allocator=true", "-Dio.netty.leakDetection.level=paranoid",
                    "-classpath", cp, "org.apache.arrow.flight." + main,
                    "/proof/" + str(folder.relative_to(self.output)), BASE.digest(core), class_sha, role], 180)
                summary = json.loads((folder / "summary.json").read_text())
                identity = summary.get("identity", {})
                actual_class = identity.get("outer_class_sha256") if fixture == "wire" else identity.get("class_sha256")
                if (identity.get("variant") != role or identity.get("jar_sha256") != BASE.digest(core)
                        or actual_class != class_sha or summary.get("resource_count") != 1):
                    raise ValueError("Fixture actual core identity differs from role input")
                if fixture == "wire":
                    wires[role] = BASE.verify_fixture(folder, summary, expected)
                    classes = PROVIDERS[:2]
                else:
                    frames[role] = verify_transport(folder, summary, transport)
                    classes = PROVIDERS
                actual_providers = verify_providers(log, jars, paths, classes)
                if fixture == "grpc":
                    declared = summary.get("providers", {})
                    if set(declared) != set(PROVIDERS) or any(
                            declared[name].get("resource_count") != 1 or any(
                                declared[name].get(key) != actual_providers[name][key]
                                for key in ("jar_sha256", "class_sha256")) for name in PROVIDERS):
                        raise ValueError("Independent transport provider reports differ")
                BASE.save(folder / "actual-providers.json", actual_providers)
        if not wires["original"] == wires["control"] == wires["patched"] or not frames[
                "original"] == frames["control"] == frames["patched"]:
            raise ValueError("Actual independent runtime wire/framing bytes differ")
        if input_hashes != {path.name: BASE.digest(path) for path in (self.output / "input").iterdir()}:
            raise ValueError("Immutable proof input bytes changed")
        if any(BASE.digest(self.output / row["file"]) != row["sha256"] for graph in graphs.values() for row in graph.values()):
            raise ValueError("Selected runtime dependency changed after resolution")
        self.snapshot("after")
        BASE.save(self.output / "result.json", {"ok": True, "scope": "consumer model and server-mediated external runtime graph only",
             "upstream": UPSTREAM, "server_source": SERVER, "benchmark_run": False, "sdk_recompiled": False,
             "consumer_model_ready": False, "consumer_model_review_pending": True, "server_integrated": False,
             "distribution_ready": False, "transport_fast_append_tested": True,
             "network_transport_tested": False, "server_application_classes_executed": False, "variants": list(JARS),
             "cases_per_variant": len(expected["cases"]), "full_wires_per_variant": len(wires["original"]),
             "transport_cases_per_variant": len(transport["cases"]), "full_transport_wires_per_variant": len(frames["original"]),
             "image_id": self.image_id, "image_ref": self.pins["image"], "java_runtime": self.pins["java_runtime"]})


def main():
    """Run hosted-only work and reuse independent interruption cleanup and full raw seals."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--artifact", type=Path)
    parser.add_argument("--server-source", type=Path)
    parser.add_argument("--finalize-only", action="store_true")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("Runtime tools execute only on a GitHub-hosted runner")
    if args.finalize_only:
        recover_consumer(args.output)
        return
    if not args.artifact or not args.server_source:
        parser.error("--artifact and --server-source are required for new work")
    proof = ConsumerProof(args.output)
    failure = None
    try:
        proof.work(args.artifact.resolve(strict=True), args.server_source.resolve(strict=True))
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
