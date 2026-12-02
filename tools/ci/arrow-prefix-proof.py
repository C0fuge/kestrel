#!/usr/bin/env python3
"""Build an isolated dependency artifact and compare real Arrow wire/lifetime fixtures."""
import argparse
import hashlib
import json
import os
from pathlib import Path, PurePosixPath
import re
import runpy
import shutil
import struct
import subprocess
import sys
import time
import urllib.request
import urllib.parse
import uuid
import zipfile

HERE = Path(__file__).resolve().parent
INPUTS = HERE / "arrow-prefix"
SYSTEM = runpy.run_path(str(HERE / "benchmark-system.py"))
OUTER = "org/apache/arrow/flight/ArrowMessage.class"
PROVENANCE = "META-INF/arrow-prefix-artifact-proof.json"
LIMIT = 16 * 1024**2


def digest(path):
    """Hash one regular retained file."""
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def save(path, data):
    """Write structured evidence without overwriting an earlier phase."""
    with Path(path).open("x") as stream:
        json.dump(data, stream, indent=2, sort_keys=True)
        stream.write("\n")


def absent(code, stdout, stderr, target):
    """Accept only Docker's explicit not-found response for the exact inspected identity."""
    messages = {f"Error: No such object: {target}", f"Error: No such container: {target}",
                f"Error response from daemon: No such container: {target}"}
    return code == 1 and stdout.strip() in ("", "[]") and stderr.strip() in messages


def entries(path, reject_signed=False):
    """Read a bounded unique JAR inventory, refusing unsafe or signed archives."""
    result = {}
    with zipfile.ZipFile(path) as archive:
        if len(archive.infolist()) > 10000:
            raise ValueError("Too many JAR members")
        for info in archive.infolist():
            name, parts = info.filename, PurePosixPath(info.filename)
            if (name in result or parts.is_absolute() or ".." in parts.parts or "\\" in name
                    or info.file_size > LIMIT or (info.external_attr >> 16) & 0o170000 == 0o120000):
                raise ValueError("Unsafe, duplicate or excessive JAR member")
            if reject_signed and re.fullmatch(r"META-INF/[^/]+\.(SF|RSA|DSA|EC)", name, re.I):
                raise ValueError("Refuse to invalidate a signed JAR")
            result[name] = archive.read(info)
        if archive.testzip() is not None:
            raise ValueError("JAR CRC failed")
    return result


def graph(data):
    """Describe bytecode target, ABI and nest/inner graph without executing a class."""
    if data[:4] != b"\xca\xfe\xba\xbe":
        raise ValueError("Not a class file")
    minor, major, count = struct.unpack_from(">HHH", data, 4)
    position, cp, index = 10, [None] * count, 1
    def take(fmt):
        nonlocal position
        value = struct.unpack_from(fmt, data, position)
        position += struct.calcsize(fmt)
        return value[0] if len(value) == 1 else value
    while index < count:
        tag = take(">B")
        if tag == 1:
            size = take(">H")
            cp[index] = data[position:position + size].decode("utf-8", errors="replace")
            position += size
        elif tag in (7, 8, 16, 19, 20):
            cp[index] = (tag, take(">H"))
        elif tag in (3, 4):
            cp[index] = (tag, data[position:position + 4].hex())
            position += 4
        elif tag == 12:
            cp[index] = (tag, *take(">HH"))
        elif tag in (9, 10, 11, 17, 18):
            position += 4
        elif tag in (5, 6):
            position += 8
            index += 1
        elif tag == 15:
            position += 3
        else:
            raise ValueError("Unsupported class constant")
        index += 1
    def name(i):
        return None if i == 0 else cp[cp[i][1]]
    flags, this, parent = take(">HHH")
    interfaces = [name(take(">H")) for _ in range(take(">H"))]
    def attributes():
        nonlocal position
        values = {}
        for _ in range(take(">H")):
            key, size = cp[take(">H")], take(">I")
            payload = data[position:position + size]
            position += size
            if key == "Signature":
                values[key] = cp[struct.unpack(">H", payload)[0]]
            elif key == "ConstantValue":
                values[key] = cp[struct.unpack(">H", payload)[0]]
            elif key == "MethodParameters":
                values[key] = [(cp[a] if a else None, b) for a, b in
                               (struct.unpack_from(">HH", payload, 1 + i * 4)
                                for i in range(payload[0]))]
            elif key == "NestHost":
                values[key] = name(struct.unpack(">H", payload)[0])
            elif key == "NestMembers":
                n = struct.unpack_from(">H", payload)[0]
                values[key] = sorted(name(struct.unpack_from(">H", payload, 2 + i * 2)[0]) for i in range(n))
            elif key == "InnerClasses":
                n = struct.unpack_from(">H", payload)[0]
                values[key] = sorted((name(a), name(b), cp[c] if c else None, d)
                                     for a, b, c, d in (struct.unpack_from(">HHHH", payload, 2 + i * 8)
                                                        for i in range(n)))
            elif key == "Exceptions":
                n = struct.unpack_from(">H", payload)[0]
                values[key] = [name(struct.unpack_from(">H", payload, 2 + i * 2)[0]) for i in range(n)]
            elif key == "EnclosingMethod":
                owner, method = struct.unpack(">HH", payload)
                values[key] = (name(owner), (cp[cp[method][1]], cp[cp[method][2]]) if method else None)
            elif key in ("Synthetic", "Deprecated"):
                values[key] = True
            elif key.startswith("Runtime"):
                raise ValueError("Annotation metadata requires an explicit preservation proof")
        return values
    def members():
        values = []
        for _ in range(take(">H")):
            access, member_name, descriptor = take(">HHH")
            values.append((access, cp[member_name], cp[descriptor], attributes()))
        return values
    result = {"minor": minor, "major": major, "flags": flags, "class": name(this),
              "super": name(parent), "interfaces": interfaces, "fields": members(), "methods": members()}
    result["attributes"] = attributes()
    if position != len(data):
        raise ValueError("Incomplete class parser")
    return result


def derive(original, output, outer, evidence):
    """Replace only the outer class while retaining every original resource and nested class."""
    before = entries(original, reject_signed=True)
    if OUTER not in before or PROVENANCE in before:
        raise ValueError("Unexpected original JAR")
    if graph(before[OUTER]) != graph(outer):
        raise ValueError("Outer target/ABI/nest graph changed")
    with zipfile.ZipFile(original) as source, zipfile.ZipFile(output, "x") as target:
        for info in source.infolist():
            target.writestr(info, outer if info.filename == OUTER else before[info.filename])
        target.writestr(PROVENANCE, json.dumps(evidence, sort_keys=True).encode())
    after = entries(output)
    if after.keys() != before.keys() | {PROVENANCE}:
        raise ValueError("JAR resource inventory changed")
    changed = [name for name in before if before[name] != after[name]]
    if any(name != OUTER for name in changed):
        raise ValueError("Unexpected JAR content differences: " + repr(changed))
    return {"changed": changed, "preserved_entries": len(before) - 1, "added": [PROVENANCE],
            "sha256": digest(output), "class_sha256": hashlib.sha256(outer).hexdigest(),
            "original_graph": graph(before[OUTER]), "patched_graph": graph(outer)}


def apply_exact(original, patch, source_sha, patch_sha, target_sha):
    """Apply one pinned unified source diff, rejecting context drift and extra file edits."""
    import difflib
    if hashlib.sha256(original).hexdigest() != source_sha or digest(patch) != patch_sha:
        raise ValueError("Source or patch pin mismatch")
    text = original.decode()
    lines = Path(patch).read_text().splitlines(True)
    if lines[:2] != ["--- a/ArrowMessage.java\n", "+++ b/ArrowMessage.java\n"]:
        raise ValueError("Only one source file may be patched")
    match = re.fullmatch(r"@@ -(\d+),(\d+) \+(\d+),(\d+) @@.*\n", lines[2])
    if not match:
        raise ValueError("One exact source hunk required")
    old, new = [], []
    for line in lines[3:]:
        if line.startswith((" ", "-")):
            old.append(line[1:])
        if line.startswith((" ", "+")):
            new.append(line[1:])
        if not line.startswith((" ", "-", "+")):
            raise ValueError("Unsupported patch line")
    start, count, new_start, new_count = map(int, match.groups())
    source = text.splitlines(True)
    if (count != len(old) or new_count != len(new) or start != new_start
            or source[start - 1:start - 1 + count] != old):
        raise ValueError("Source patch context differs")
    changed = "".join(source[:start - 1] + new + source[start - 1 + count:]).encode()
    if hashlib.sha256(changed).hexdigest() != target_sha:
        raise ValueError("Patched source pin differs")
    canonical = "".join(difflib.unified_diff(text.splitlines(True), changed.decode().splitlines(True),
                                           fromfile="a/ArrowMessage.java", tofile="b/ArrowMessage.java"))
    if canonical != Path(patch).read_text():
        raise ValueError("Noncanonical source patch")
    return changed


def verify_fixture(folder, summary, expected):
    """Require the fixed case/category inventory and every complete wire, allowing valid empty wires."""
    required = expected["cases"]
    cases = summary.get("cases")
    if (summary.get("ok") is not True or summary.get("allocator_after") != 0
            or summary.get("resource_count") != 1
            or summary.get("transport_fast_append_tested") is not False
            or summary.get("large_uint32_body_allocated") is not False
            or summary.get("case_count") != len(required)
            or summary.get("wire_case_count") != sum(row["wire"] for row in required)
            or not isinstance(cases, list) or len(cases) != len(required)):
        raise ValueError("Incomplete fixed wire/lifetime/identity inventory")
    paths = {}
    for row, wanted in zip(cases, required):
        if (row.get("name") != wanted["name"] or row.get("category") != wanted["category"]
                or row.get("wire_complete") is not wanted["wire"] or row.get("allocator_after") != 0):
            raise ValueError("Required fixture case/category/lifetime evidence differs")
        if wanted["wire"]:
            name = wanted["name"] + ".bin"
            if not re.fullmatch(r"[a-z0-9_-]+\.bin", name):
                raise ValueError("Unsafe fixture wire name")
            path = folder / "wires" / name
            if path.is_symlink() or not path.is_file():
                raise ValueError("Required full wire file is missing")
            paths[name] = digest(path)
            if row.get("wire_sha256") != paths[name] or row.get("wire_bytes") != path.stat().st_size:
                raise ValueError("Actual full wire differs from its fixture evidence")
    actual = {str(path.relative_to(folder / "wires")) for path in (folder / "wires").rglob("*")
              if path.is_file()}
    if actual != paths.keys():
        raise ValueError("Full wire inventory differs")
    return paths


def protobuf_provider(log, jar, expected_sha):
    """Bind the JVM's actual loaded encoder provider to the pinned original protobuf artifact."""
    providers = re.findall(r"\]\s+com\.google\.protobuf\.CodedOutputStream source:\s+(\S+)\s*$",
                           Path(log).read_text(), re.M)
    if len(providers) != 1:
        raise ValueError("Missing or ambiguous actual protobuf class provider")
    uri = urllib.parse.urlparse(providers[0])
    expected_path = "/proof/deps/" + jar.name
    if (uri.scheme != "file" or uri.netloc or urllib.parse.unquote(uri.path) != expected_path
            or digest(jar) != expected_sha):
        raise ValueError("Actual loaded protobuf artifact differs from the pin")
    raw_class = entries(jar)["com/google/protobuf/CodedOutputStream.class"]
    return {"class": "com.google.protobuf.CodedOutputStream", "provider": providers[0],
            "jar_sha256": expected_sha, "class_sha256": hashlib.sha256(raw_class).hexdigest(),
            "scope": "JVM class-load provider; no instrumentation or custom classloader"}


class Proof:
    """Own a single resource-bounded hosted container and retain every command outcome."""

    def __init__(self, output):
        """Create an exclusive task record and bind its nonce."""
        self.output = output.resolve()
        self.output.mkdir(parents=True, exist_ok=False)
        self.nonce, self.container, self.serial = uuid.uuid4().hex, None, 0
        self.name = "arrow-prefix-" + self.nonce
        self.last_stderr = ""
        self.image_id = None
        self.deadline = time.monotonic() + 1500
        self.pins = json.loads((INPUTS / "pins.json").read_text())
        save(self.output / "owner.json", {"nonce": self.nonce, "image": self.pins["image"],
                                        "intended_container_name": self.name})
        for name in ("input", "commands", "source", "compiled", "artifacts", "runtime"):
            (self.output / name).mkdir()
        self.cache = self.output.parent / ("prefix-m2-" + self.nonce)
        self.cache.mkdir()

    def run(self, label, command, timeout=180, required=True):
        """Retain argv/stdout/stderr/status under a unique command label."""
        self.serial += 1
        folder = self.output / "commands" / f"{self.serial:03}-{label}"
        folder.mkdir()
        save(folder / "command.json", command)
        status = {"started_ns": time.time_ns()}
        try:
            with (folder / "stdout.txt").open("xb") as out, (folder / "stderr.txt").open("xb") as err:
                result = subprocess.run(command, stdout=out, stderr=err,
                                        timeout=min(timeout, max(1, self.deadline - time.monotonic())))
            status["exit_code"] = result.returncode
        except subprocess.TimeoutExpired:
            status.update(exit_code=124, timed_out=True)
        finally:
            status["finished_ns"] = time.time_ns()
            save(folder / "status.json", status)
        stdout = (folder / "stdout.txt").read_text(errors="replace")
        self.last_stderr = (folder / "stderr.txt").read_text(errors="replace")
        if required and status["exit_code"] != 0:
            raise RuntimeError(label + " failed; inspect retained command files")
        return status["exit_code"], stdout

    def guest(self, label, command, timeout=180):
        """Execute only in the owned guest."""
        return self.run(label, ["docker", "exec", self.container, *command], timeout)[1]

    def snapshot(self, edge):
        """Retain scoped optional cgroup and host evidence."""
        SYSTEM["save_host_snapshot"](self.output / f"system-host-{edge}.json", self.output)
        if self.container:
            command = SYSTEM["framed_read_command"]((*SYSTEM["HOST_SNAPSHOT_FILES"],
                                                      *SYSTEM["CGROUP_PRESSURE_FILES"],
                                                      *SYSTEM["CGROUP_COUNTER_FILES"]))
            self.run("snapshot-" + edge, ["docker", "exec", self.container, "sh", "-c", command],
                     required=False)

    def cleanup(self, report_name="cleanup.json"):
        """Stop and remove only the nonce/image/ID-bound guest and prove the final state."""
        self.deadline = max(self.deadline, time.monotonic() + 120)
        target = self.container or self.name
        code, raw = self.run("cleanup-identity", ["docker", "inspect", "--format",
            '{"id":{{json .Id}},"image":{{json .Image}},"labels":{{json .Config.Labels}}}',
            target], timeout=15, required=False)
        if code:
            if not self.container and absent(code, raw, self.last_stderr, target):
                save(self.output / report_name, {"container_present": False,
                                                   "verified_absent_name": self.name})
                return
            raise ValueError("Container identity unavailable; cleanup must not guess")
        found = json.loads(raw)
        identity, image, labels = found["id"], found["image"], found["labels"]
        if (not re.fullmatch(r"[a-f0-9]{64}", identity)
                or (self.container and identity != self.container)
                or image != self.image_id or labels.get("prefix.proof") != self.nonce):
            raise ValueError("Refuse cleanup of unowned container")
        self.container = identity
        stop, _ = self.run("stop", ["docker", "stop", "--time", "10", identity],
                           timeout=30, required=False)
        code, state = self.run("state", ["docker", "inspect", "--format", "{{json .State}}", identity],
                               timeout=15, required=False)
        try:
            final = json.loads(state) if code == 0 else None
        except ValueError:
            final = None
        removed, _ = self.run("remove", ["docker", "rm", "-f", identity], timeout=30, required=False)
        code, raw = self.run("removed", ["docker", "inspect", identity], timeout=15, required=False)
        report = {"id": identity, "state": final, "stop_status": stop, "remove_status": removed,
                  "removed": absent(code, raw, self.last_stderr, identity),
                  "stopped": not final["Running"] if final else False,
                  "oom_killed": final["OOMKilled"] if final else None,
                  "exit_code": final["ExitCode"] if final else None}
        save(self.output / report_name, report)
        if stop or removed or not report["removed"] or not report["stopped"] or report["oom_killed"] or report["exit_code"] != 0:
            raise ValueError("Owned guest cleanup proof failed")

    def work(self):
        """Resolve isolated dependencies, build three full JARs and run independent JVM fixtures."""
        pins, output = self.pins, self.output
        for name in ("pins.json", "ArrowMessage.patch", "proof-pom.xml", "PrefixWireProof.java",
                     "expected-inventory.json"):
            shutil.copyfile(INPUTS / name, output / "input" / name)
        if digest(output / "input/expected-inventory.json") != pins["fixture_inventory_sha256"]:
            raise ValueError("Required fixture inventory pin differs")
        expected = json.loads((output / "input/expected-inventory.json").read_text())
        for name, metadata in pins.items():
            if not isinstance(metadata, dict) or "url" not in metadata:
                continue
            with urllib.request.urlopen(metadata["url"], timeout=45) as response:
                data = response.read(LIMIT + 1)
            (output / "input" / name).write_bytes(data)
            if len(data) != metadata["bytes"] or hashlib.sha256(data).hexdigest() != metadata["sha256"]:
                raise ValueError("Published artifact pin differs: " + name)
        original = output / "input/flight-core-19.0.0.jar"
        original_entries = entries(original, reject_signed=True)
        outer_graph = graph(original_entries[OUTER])
        if outer_graph["major"] != pins["class_major"] or pins["class_major"] != 55:
            raise ValueError("Published original bytecode target differs")
        sources = entries(output / "input/flight-core-19.0.0-sources.jar")
        source = sources["org/apache/arrow/flight/ArrowMessage.java"]
        patched = apply_exact(source, output / "input/ArrowMessage.patch", pins["source_sha256"],
                              pins["patch_sha256"], pins["patched_source_sha256"])
        for label, content in (("control", source), ("patched", patched)):
            (output / "source" / label).mkdir()
            (output / "source" / label / "ArrowMessage.java").write_bytes(content)
        self.run("docker-version", ["docker", "version"])
        self.run("pull", ["docker", "pull", pins["image"]], timeout=180)
        _, image = self.run("image", ["docker", "image", "inspect", "--format",
             '{"id":{{json .Id}},"digests":{{json .RepoDigests}}}', pins["image"]])
        image = json.loads(image)
        if (not re.fullmatch(r"sha256:[a-f0-9]{64}", image["id"])
                or not any(value.split("@", 1)[-1] == pins["image"].split("@", 1)[-1]
                           for value in image["digests"])):
            raise ValueError("Immutable Maven repository digest differs")
        self.image_id = image["id"]
        save(output / "image.json", {"requested": pins["image"], **image})
        self.snapshot("before")
        _, identity = self.run("create", ["docker", "create", "--name", self.name, "--hostname", "proof-node",
            "--label", "prefix.proof=" + self.nonce, "--memory=6g", "--memory-swap=6g", "--cpus=2",
            "--pids-limit=256", "--cap-drop=ALL", "--security-opt=no-new-privileges",
            "--user", f"{os.getuid()}:{os.getgid()}", "-e", "HOME=/tmp", "-e", "MAVEN_CONFIG=/m2",
            "-e", "JAVA_TOOL_OPTIONS=-Xmx2g -Duser.home=/tmp",
            "-v", str(output) + ":/proof", "-v", str(self.cache) + ":/m2",
            pins["image"], "sh", "-c", 'trap "exit 0" TERM INT; while :; do sleep 1 & wait $!; done'])
        self.container = identity.strip()
        if not re.fullmatch(r"[a-f0-9]{64}", self.container):
            raise ValueError("Missing full container identity")
        save(output / "container.json", {"id": self.container, "name": self.name})
        self.run("start", ["docker", "start", self.container])
        _, limits = self.run("actual-limits", ["docker", "inspect", "--format",
             '{"memory":{{.HostConfig.Memory}},"swap":{{.HostConfig.MemorySwap}},'
             '"nano_cpus":{{.HostConfig.NanoCpus}},"pids":{{.HostConfig.PidsLimit}}}', self.container])
        limits = json.loads(limits)
        if limits != {"memory": 6 * 1024**3, "swap": 6 * 1024**3, "nano_cpus": 2000000000, "pids": 256}:
            raise ValueError("Actual owned guest limits differ")
        save(output / "limits.json", limits)
        self.snapshot("guest-before")
        self.guest("java-version", ["java", "-version"])
        if pins["java_runtime"] not in self.last_stderr:
            raise ValueError("Pinned Java runtime differs")
        mvn = ["mvn", "-B", "-ntp", "-f", "/proof/input/proof-pom.xml", "-Dmaven.repo.local=/m2"]
        self.guest("resolve", [*mvn, "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:copy-dependencies",
                              "-DincludeScope=runtime", "-DoutputDirectory=/proof/deps"], timeout=600)
        self.guest("dependency-tree", [*mvn, "org.apache.maven.plugins:maven-dependency-plugin:3.8.1:tree",
                                      "-DoutputFile=/proof/dependency-tree.txt"], timeout=120)
        self.guest("effective-pom", [*mvn, "org.apache.maven.plugins:maven-help-plugin:3.5.1:effective-pom",
                                    "-Doutput=/proof/effective-proof-pom.xml"], timeout=120)
        dependencies = sorted((output / "deps").glob("*.jar"))
        core = [path for path in dependencies if path.name.startswith("flight-core-")]
        if len(core) != 1 or digest(core[0]) != pins["flight-core-19.0.0.jar"]["sha256"]:
            raise ValueError("Resolved original flight-core differs")
        protobuf = [path for path in dependencies if path.name.startswith("protobuf-java-") and "util" not in path.name]
        if len(protobuf) != 1 or digest(protobuf[0]) != pins["protobuf-java-4.34.1.jar"]["sha256"]:
            raise ValueError("Resolved protobuf differs")
        # No classifier, native platform or service resource is removed from the selected core JAR.
        inventories = {path.name: {"bytes": path.stat().st_size, "sha256": digest(path)} for path in dependencies}
        save(output / "dependencies.json", inventories)
        cp = ":".join("/proof/deps/" + path.name for path in dependencies)
        generated = {}
        original_classes = {name for name in original_entries if name.startswith(
            "org/apache/arrow/flight/ArrowMessage") and name.endswith(".class")}
        for label in ("control", "patched"):
            target = output / "compiled" / label
            target.mkdir()
            parameter_flags = ["-parameters"] if any("MethodParameters" in member[3]
                                                     for member in outer_graph["methods"]) else []
            self.guest("compile-" + label, ["javac", "-g", *parameter_flags, "--release", "11", "-sourcepath", "",
                       "-classpath", cp, "-d", "/proof/compiled/" + label,
                       "/proof/source/" + label + "/ArrowMessage.java"])
            compiled = {str(path.relative_to(target)): path.read_bytes() for path in target.rglob("*.class")}
            if compiled.keys() != original_classes:
                raise ValueError("Recompiled nest class inventory differs")
            for entry in original_classes:
                if graph(compiled[entry]) != graph(original_entries[entry]):
                    raise ValueError("Class target/ABI/nest graph differs: " + entry)
            save(output / ("compiled-graph-" + label + ".json"),
                 {name: {"sha256": hashlib.sha256(body).hexdigest(), "graph": graph(body)}
                  for name, body in sorted(compiled.items())})
            jar = output / "artifacts" / (label + ".jar")
            generated[label] = derive(original, jar, compiled[OUTER],
                {"scope": "experimental artifact/correctness proof only; not a published GAV",
                 "variant": label, "source_sha256": hashlib.sha256(
                     (output / "source" / label / "ArrowMessage.java").read_bytes()).hexdigest(),
                 "original_jar_sha256": digest(original), "patch_sha256": pins["patch_sha256"]})
        save(output / "jar-equivalence.json", generated)
        if generated["patched"]["class_sha256"] in (
                hashlib.sha256(original_entries[OUTER]).hexdigest(), generated["control"]["class_sha256"]):
            raise ValueError("Patched outer class is unchanged")
        # javap supplements the byte-level graph inventory; compiler byte differences remain explicit.
        for label, jar in (("original", "/proof/input/flight-core-19.0.0.jar"),
                           ("control", "/proof/artifacts/control.jar"), ("patched", "/proof/artifacts/patched.jar")):
            text = self.guest("javap-" + label, ["javap", "-p", "-s", "-classpath", jar,
                                               "org.apache.arrow.flight.ArrowMessage"])
            (output / ("abi-" + label + ".txt")).write_text(text)
        if len({(output / ("abi-" + label + ".txt")).read_text() for label in ("original", "control", "patched")}) != 1:
            raise ValueError("javap outer ABI differs")
        self.guest("compile-fixture", ["javac", "--release", "21", "-classpath", cp, "-d",
                   "/proof/fixture-classes", "/proof/input/PrefixWireProof.java"])
        if (output / "fixture-classes" / OUTER).exists():
            raise ValueError("Fixture compile unexpectedly shadows ArrowMessage")
        remaining = [path for path in dependencies if path != core[0]]
        for path in remaining:
            if OUTER in entries(path):
                raise ValueError("Dependency contains another ArrowMessage resource")
        summaries, wires = {}, {}
        for label, jar in (("original", original), ("control", output / "artifacts/control.jar"),
                           ("patched", output / "artifacts/patched.jar")):
            class_sha = hashlib.sha256(entries(jar)[OUTER]).hexdigest()
            runtime_cp = ":".join(["/proof/fixture-classes",
                "/proof/" + str(jar.relative_to(output)), *("/proof/deps/" + path.name for path in remaining)])
            self.guest("fixture-" + label, ["java", "-ea", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "-Xlog:gc*:file=/proof/runtime/gc-" + label + ".log:time,uptime,level,tags",
                "-Xlog:class+load=info:file=/proof/runtime/classes-" + label + ".log:time,uptime,level,tags",
                "-Darrow.memory.debug.allocator=true", "-Dio.netty.leakDetection.level=paranoid",
                "-classpath", runtime_cp, "org.apache.arrow.flight.PrefixWireProof",
                "/proof/runtime/" + label, digest(jar), class_sha, label], timeout=180)
            provider = protobuf_provider(output / "runtime" / ("classes-" + label + ".log"), protobuf[0],
                                         pins["protobuf-java-4.34.1.jar"]["sha256"])
            save(output / "runtime" / label / "protobuf-provider.json", provider)
            summaries[label] = json.loads((output / "runtime" / label / "summary.json").read_text())
            wires[label] = verify_fixture(output / "runtime" / label, summaries[label], expected)
        if not wires["original"] or not wires["original"] == wires["control"] == wires["patched"]:
            raise ValueError("Independent serializer wire bytes differ")
        cases = [[case["name"] for case in summaries[label]["cases"]] for label in summaries]
        if cases[0] != cases[1] or cases[0] != cases[2] or len(cases[0]) != len(set(cases[0])):
            raise ValueError("Independent fixture case inventories differ")
        self.snapshot("after")
        save(output / "result.json", {"ok": True, "scope": "artifact/wire/lifetime proof only",
             "benchmark_run": False, "server_integrated": False, "consumer_model_ready": False,
             "distribution_ready": False, "transport_fast_append_tested": False,
             "variants": list(summaries), "case_count": len(cases[0]),
             "wire_files": len(wires["original"]), "wires": wires["original"],
             "image_id": self.image_id, "image_ref": pins["image"],
             "java_runtime": pins["java_runtime"], "source_major": pins["class_major"]})


def seal(output):
    """Seal all raw evidence, excluding only the separately mounted disposable Maven cache."""
    if not (output / "owner.json").is_file():
        raise ValueError("Missing proof ownership record")
    files = sorted(path for path in output.rglob("*") if path.is_file() and path.name != "SHA256SUMS")
    if any(path.is_symlink() for path in output.rglob("*")):
        raise ValueError("Symlink in proof output")
    ledger = "".join(digest(path) + "  " + str(path.relative_to(output)) + "\n" for path in files)
    with (output / "SHA256SUMS").open("x") as stream:
        stream.write(ledger)


def recover(output):
    """Finalize an interrupted owned attempt without rerunning its work."""
    output = output.resolve()
    if (output / "SHA256SUMS").is_file():
        names = set()
        for line in (output / "SHA256SUMS").read_text().splitlines():
            expected, name = line.split("  ", 1)
            path = PurePosixPath(name)
            if (name in names or path.is_absolute() or ".." in path.parts
                    or (output / name).is_symlink() or digest(output / name) != expected):
                raise ValueError("Existing raw seal differs")
            names.add(name)
        actual = {str(path.relative_to(output)) for path in output.rglob("*")
                  if path.is_file() and path.name != "SHA256SUMS"}
        if actual != names:
            raise ValueError("Existing raw seal omits or adds files")
        return
    owner = json.loads((output / "owner.json").read_text())
    proof = object.__new__(Proof)
    proof.output, proof.nonce = output, owner["nonce"]
    proof.name, proof.last_stderr = owner["intended_container_name"], ""
    proof.pins = json.loads((INPUTS / "pins.json").read_text())
    if (not re.fullmatch(r"[a-f0-9]{32}", proof.nonce)
            or proof.name != "arrow-prefix-" + proof.nonce or owner["image"] != proof.pins["image"]):
        raise ValueError("Invalid recovery ownership record")
    proof.serial = max((int(path.name.split("-", 1)[0]) for path in (output / "commands").iterdir()), default=0)
    proof.deadline = time.monotonic() + 120
    proof.container = json.loads((output / "container.json").read_text())["id"] if (output / "container.json").exists() else None
    proof.image_id = json.loads((output / "image.json").read_text())["id"] if (output / "image.json").exists() else None
    try:
        prior = json.loads((output / "cleanup.json").read_text()) if (output / "cleanup.json").is_file() else {}
        if not prior.get("removed") and prior.get("container_present") is not False:
            proof.cleanup("cleanup-recovery.json")
        save(output / "interruption-finalization.json", {"work_restarted": False, "result_ready": False})
    except Exception as error:
        save(output / "interruption-finalization-failure.json",
             {"type": type(error).__name__, "message": str(error), "work_restarted": False})
        raise
    finally:
        seal(output)


def main():
    """Run only under explicit GitHub-hosted authorization; always retain failure/cleanup evidence."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--finalize-only", action="store_true")
    args = parser.parse_args()
    if os.environ.get("GITHUB_ACTIONS") != "true" or os.environ.get("RUNNER_ENVIRONMENT") != "github-hosted":
        raise SystemExit("This proof executes runtime tools only on a GitHub-hosted runner")
    if args.finalize_only:
        recover(args.output)
        return
    proof = Proof(args.output)
    failure = None
    try:
        proof.work()
    except Exception as error:
        failure = error
        save(proof.output / "failure.json", {"type": type(error).__name__, "message": str(error)})
    finally:
        try:
            try:
                proof.snapshot("final")
            finally:
                proof.cleanup()
        except Exception as error:
            failure = failure or error
            save(proof.output / "cleanup-failure.json", {"type": type(error).__name__, "message": str(error)})
        save(proof.output / "finalization.json", {"ok": failure is None, "benchmark_run": False,
             "result_present": (proof.output / "result.json").is_file(),
             "cleanup_present": (proof.output / "cleanup.json").is_file()})
        seal(proof.output)
    if failure:
        raise SystemExit(1)


if __name__ == "__main__":
    main()
