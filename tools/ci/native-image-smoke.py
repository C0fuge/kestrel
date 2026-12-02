#!/usr/bin/env python3
"""Run retained native correctness gates in one exact prepared image without rebuilding anything."""

import argparse
import hashlib
import json
import os
from pathlib import Path
import re
import runpy
import shutil
import signal
import sys
import time
import uuid


HERE = Path(__file__).resolve().parent
SMOKE = runpy.run_path(str(HERE / "native-smoke-resume.py"))
BUILD = SMOKE["BUILD"]
TOOLS = runpy.run_path(str(HERE / "native-tooling-image.py"))
CLASSIC = runpy.run_path(str(HERE / "native-tooling/classic-store.py"))
PREP_RUN = 46782179713
PREP_SOURCE = "472061dfee277ca1f067682ef5ae0d3ee0f2f35a"
PREP_ARTIFACT = 15557659074
PREP_ZIP_SHA = "3ee480192572d155a017ee0f301bbaa51f5528d50651fb7a1ef56f648258f57f"
PREP_ZIP_BYTES = 254775015
IMAGE_ID = "sha256:0a986ba46b753e2ae2b629d45586b54b16556b68fbcf700a2c0469301bceabf9"
IMAGE_TAR_SHA = "9ea7dfbf596839772ed1be7b8c8ad959e181fca50a176c6151b897bfb4a8861b"
IMAGE_TAR_BYTES = 573978112
VARIANTS = ("gcc", "stock", "clang")
REQUIRED_ROLES = ("libc", "libstdcxx", "loader", "libgcc", "libm")
CONTROL_FILES = ("native-smoke-resume.py", "native-compiler-build.py", "benchmark-system.py",
                 "native-compiler/effective.py", "native-compiler/resources.py", "native-compiler/smoke.sh",
                 "native-compiler/NativeCompilerSmoke.java", "native-compiler/BoundedUpstreamSmoke.java",
                 "native-compiler/pom.xml", "native-image-runtime.py")
GUEST = r'''#!/usr/bin/env bash
set -euo pipefail
variant=$1
evidence=/output/$variant
mkdir -p /tmp/native-home /tmp/native-maven
snapshot() {
  python3 - "$evidence" "$1" "$2" <<'PY'
import runpy,sys
from pathlib import Path
m=runpy.run_path('/control/tools/ci/native-compiler/resources.py')
raise SystemExit(m['snapshot'](Path(sys.argv[1]),'smoke',sys.argv[2],None if sys.argv[3]=='none' else int(sys.argv[3])))
PY
}
finish() {
  status=$?
  trap - EXIT
  set +e
  printf '%s\n' "$status" > "$evidence/smoke-recipe-exit-status.txt"
  snapshot exit "$status"
  retained=$?
  printf '%s\n' "$retained" > "$evidence/smoke-retention-exit-status.txt"
  if [ "$status" -eq 0 ] && [ "$retained" -ne 0 ]; then status=$retained; fi
  exit "$status"
}
trap finish EXIT
snapshot before none
cat /proc/self/mountinfo > "$evidence/guest-mountinfo.txt"
awk '$5 == "/tmp" { found=1; if ($6 ~ /(^|,)noexec(,|$)/) exit 1 } END { if (!found) exit 1 }' "$evidence/guest-mountinfo.txt"
python3 - "$evidence" <<'PY'
import runpy,sys
from pathlib import Path
m=runpy.run_path('/control/tools/ci/native-smoke-resume.py')
p=Path(sys.argv[1]);m['inspect_elf'](p/'libduckdb_java.so_linux_amd64',p/'input-elf')
PY
bash /control/tools/ci/native-compiler/smoke.sh "$evidence" /common/fixture.parquet /common/extensions /common/upstream-tests.jar
python3 /control/tools/ci/native-image-runtime.py --preparation /preparation --smoke "$evidence/smoke"
'''


def require(value, message):
    """Reject missing identity, correctness or owned-container termination evidence."""
    if not value:
        raise ValueError(message)


def read(path):
    """Read retained structured evidence."""
    return json.loads(path.read_text())


def command(argv, output, label, timeout=30, budget=None):
    """Retain complete bounded public command results without passing account credentials into guests."""
    SMOKE["bounded_run"](argv, output / label, timeout, budget)
    return (output / (label + ".log")).read_text()


def inspect(kind, identity, output, label, budget=None):
    """Inspect an exact recorded image or task container."""
    return json.loads(command(["docker", kind, "inspect", "--format", "{{json .}}", identity], output, label, budget=budget))


def verify_preparation_metadata(run, artifact):
    """Bind the prepared image input to its single completed successful source/attempt/archive."""
    require(run["id"] == PREP_RUN and run["head_sha"] == PREP_SOURCE and run["run_attempt"] == 1
            and run["event"] == "workflow_dispatch" and run["status"] == "completed" and run["conclusion"] == "success",
            "Unexpected preparation run")
    require(artifact["id"] == PREP_ARTIFACT and artifact["workflow_run"]["id"] == PREP_RUN
            and artifact["workflow_run"]["head_sha"] == PREP_SOURCE and not artifact["expired"]
            and artifact["digest"] == "sha256:" + PREP_ZIP_SHA and artifact["size_in_bytes"] == PREP_ZIP_BYTES
            and artifact["name"] == "native-tooling-image-46782179713-1", "Unexpected preparation artifact")


def verify_final_manifest(root):
    """Require every retained preparation file and final digest without modifying the original projection."""
    files = {str(path.relative_to(root)) for path in root.rglob("*") if path.is_file()}
    rows = {}
    for line in (root / "SHA256SUMS").read_text().splitlines():
        digest, name = line.split("  ", 1)
        require(name not in rows and re.fullmatch(r"[0-9a-f]{64}", digest), "Invalid preparation manifest")
        rows[name] = digest
    require(set(rows) == files - {"SHA256SUMS"}, "Preparation manifest file set differs")
    for name, digest in rows.items():
        require(BUILD["digest"](root / name) == digest, "Preparation manifest digest differs")


def verify_preparation(root):
    """Require exact Docker archive/config/layers, unchanged runtime invariants and successful owned cleanup."""
    verify_final_manifest(root)
    result, image, base = (read(root / name) for name in ("result.json", "prepared-image.log", "base-image.log"))
    require(result["ok"] is True and result["image_id"] == IMAGE_ID and image["Id"] == IMAGE_ID
            and result["sha256"] == IMAGE_TAR_SHA and result["bytes"] == IMAGE_TAR_BYTES
            and result["engine_built"] is False and result["duckdb_jni_loaded"] is False
            and result["benchmark_run"] is False, "Prepared image result differs")
    TOOLS["check_base"](base)
    TOOLS["check_config"](image["Config"], base["Config"])
    require(image["Os"] == "linux" and image["Architecture"] == "amd64"
            and result["layers"] == image["RootFS"]["Layers"] and len(result["layers"]) == 10
            and image["RootFS"]["Layers"][:-1] == base["RootFS"]["Layers"], "Prepared platform/layer graph differs")
    verified = TOOLS["INVARIANTS"]["verify"](root / "preparation")
    require(result["invariants"] == verified and verified == read(root / "preparation/invariants-verified.json"),
            "Prepared runtime invariant proof differs")
    cleanup = read(root / "cleanup-complete.json")
    require(cleanup["stopped"] is True and cleanup["removed"] is True and cleanup["exit_code"] == 0
            and cleanup["oom_killed"] is False and read(root / "workflow-finalization.json")["result_present"] is True,
            "Prepared package work did not finish and stop cleanly")
    identity = TOOLS["validate_archive"](root / "native-tooling-image.docker.tar", image)
    require(identity == read(root / "archive-identity.json") and identity["sha256"] == IMAGE_TAR_SHA
            and identity["bytes"] == IMAGE_TAR_BYTES, "Prepared Docker archive identity differs")
    return image


def classic_backend(output):
    """Require the actual empty classic daemon before loading any image, without implicit fallback setup."""
    CLASSIC["guard"]()
    target = output / "backend"
    target.mkdir()
    require(CLASSIC["execute"](target, ["docker", "context", "show"]).stdout.strip() == "default", "Wrong Docker context")
    endpoint = CLASSIC["execute"](target, ["docker", "context", "inspect", "default", "--format",
                                          "{{json .Endpoints.docker.Host}}"])
    require(json.loads(endpoint.stdout) == CLASSIC["SOCKET"], "Wrong local Docker socket")
    CLASSIC["empty_daemon"](target)
    require(CLASSIC["classic"](CLASSIC["backend"](target, "before-load")), "Classic overlay2 is required before load")


def load_image(root, image, output, budget):
    """Load only the verified Docker archive and require the exact loaded config/layer graph."""
    classic_backend(output)
    command(["docker", "image", "load", "--input", str(root / "native-tooling-image.docker.tar")],
            output, "image-load", 180, budget)
    actual = inspect("image", IMAGE_ID, output, "loaded-image", budget)
    require(actual["Id"] == IMAGE_ID and actual["Os"] == "linux" and actual["Architecture"] == "amd64"
            and actual["RootFS"] == image["RootFS"], "Loaded exact image/layers differ")
    TOOLS["check_config"](actual["Config"], image["Config"])
    budget.check("verified-image-load")


def control_projection(work, output):
    """Copy only reviewed public control sources and synthetic identity files into read-only guest inputs."""
    control = work / "control"
    control.mkdir()
    for name in CONTROL_FILES:
        target = control / "tools/ci" / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE / name, target)
    package = Path("flight-server/src/test/java/pro/surpin/data/arrowflight/server")
    for name in ("TpchChecksum.java", "TpchArrowValues.java"):
        target = control / package / name
        target.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(HERE.parent.parent / package / name, target)
    (control / "guest-smoke.sh").write_text(GUEST)
    uid, gid = os.getuid(), os.getgid()
    (control / "passwd").write_text("root:x:0:0:root:/root:/bin/bash\n"
                                     + f"native-smoke:x:{uid}:{gid}:Native smoke:/tmp/native-home:/bin/bash\n")
    (control / "group").write_text("root:x:0:\n" + f"native-smoke:x:{gid}:\n")
    controls = output / "controls"
    shutil.copytree(control, controls)
    BUILD["save"](output / "control-identities.json", {str(path.relative_to(control)): BUILD["digest"](path)
                  for path in control.rglob("*") if path.is_file()})
    return control


def container_command(variant, owned, control, preparation, original, folder, common):
    """Launch only the exact prepared image, with task inputs read-only and no host credentials or caches."""
    require(variant in VARIANTS, "Unknown native variant")
    uid, gid = os.getuid(), os.getgid()
    binds = [str(control) + ":/control:ro", str(preparation) + ":/preparation:ro",
             str(folder) + ":/output/" + variant + ":rw", str(common) + ":/common:" + ("rw" if variant == "gcc" else "ro"),
             str(common / "extensions") + ":/common/extensions:ro", str(common / "upstream-tests.jar") + ":/common/upstream-tests.jar:ro",
             str(control / "passwd") + ":/etc/passwd:ro", str(control / "group") + ":/etc/group:ro"]
    for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
        binds.append(str(original / variant / name) + ":/output/" + variant + "/" + name + ":ro")
    argv = ["docker", "create", "--pull=never", "--name", owned["name"], "--label", "research.native-image-smoke=" + owned["nonce"],
            "--hostname", "native-screen", "--cpus=2", "--memory=10g", "--memory-swap=10g", "--pids-limit=1024",
            "--user", f"{uid}:{gid}", "--read-only", "--tmpfs", "/tmp:rw,exec,nosuid,nodev,size=2g,mode=1777", "--cap-drop=ALL",
            "--security-opt", "no-new-privileges", "--env", "JAVA_TOOL_OPTIONS=-Duser.home=/tmp/native-home",
            "--env", "MAVEN_CONFIG=/tmp/native-maven", "--entrypoint", "/bin/bash"]
    for bind in binds:
        argv.extend(["--volume", bind])
    return argv + [IMAGE_ID, "/control/guest-smoke.sh", variant], binds


def check_owned(value, owned):
    """Bind every stop/log/remove operation to this nonce and derived-image container ID."""
    require(re.fullmatch(r"[0-9a-f]{32}", owned["nonce"])
            and owned["name"] == "native-image-smoke-" + owned["nonce"]
            and value["Name"].lstrip("/") == owned["name"] and value["Image"] == IMAGE_ID
            and value["Config"]["Labels"].get("research.native-image-smoke") == owned["nonce"], "Task container ownership differs")
    identity = value["Id"]
    require(re.fullmatch(r"[0-9a-f]{64}", identity) and (not owned.get("id") or owned["id"] == identity), "Task container ID differs")
    return identity


def check_container(value, binds, variant):
    """Require actual smoke resource/isolation declarations before starting the owned container."""
    limits = value["HostConfig"]
    require(limits["Memory"] == 10 * 1024**3 and limits["MemorySwap"] == 10 * 1024**3
            and limits["NanoCpus"] == 2_000_000_000 and limits["PidsLimit"] == 1024, "Actual smoke envelope differs")
    require(sorted(limits["Binds"]) == sorted(binds) and not limits.get("Mounts") and not limits.get("Privileged")
            and limits.get("ReadonlyRootfs") is True and limits.get("NetworkMode") != "host"
            and limits.get("PidMode") != "host" and limits.get("CapDrop") == ["ALL"]
            and set(limits.get("Tmpfs", {})) == {"/tmp"}
            and set(limits["Tmpfs"]["/tmp"].split(",")) == {"rw", "exec", "nosuid", "nodev", "size=2g", "mode=1777"}
            and value["Config"]["User"] == f"{os.getuid()}:{os.getgid()}"
            and value["Config"]["Entrypoint"] == ["/bin/bash"]
            and value["Config"]["Cmd"] == ["/control/guest-smoke.sh", variant], "Unexpected smoke mounts/user/isolation")


def cleanup_container(folder, owned, prefix="cleanup"):
    """Stop and verify only this task, retain its state/logs, then remove the stopped exact ID."""
    try:
        value = inspect("container", owned.get("id") or owned["name"], folder, prefix + "-inspect")
    except RuntimeError:
        text = (folder / (prefix + "-inspect.log")).read_text()
        if not owned.get("id") and re.search(r"No such (container|object)", text, re.I):
            BUILD["save"](folder / "cleanup-complete.json", {"created": False, "stopped": True, "removed": False})
            return None
        raise
    identity = check_owned(value, owned)
    if value["State"]["Running"]:
        try:
            command(["docker", "stop", "--time", "5", identity], folder, prefix + "-stop", 15)
        except RuntimeError:
            pass
        value = inspect("container", identity, folder, prefix + "-after-stop")
        check_owned(value, owned)
        if value["State"]["Running"]:
            command(["docker", "kill", "--signal", "KILL", identity], folder, prefix + "-kill", 15)
            value = inspect("container", identity, folder, prefix + "-after-kill")
            check_owned(value, owned)
    require(not value["State"]["Running"], "Owned smoke container did not stop")
    command(["docker", "logs", identity], folder, prefix + "-container-console", 30)
    command(["docker", "rm", "--volumes", identity], folder, prefix + "-remove", 30)
    BUILD["save"](folder / "cleanup-complete.json", {"id": identity, "stopped": True, "removed": True,
                  "exit_code": value["State"]["ExitCode"], "oom_killed": value["State"].get("OOMKilled")})
    return value["State"]


def run_variant(variant, control, preparation, original, folder, common, budget):
    """Run a bounded guest and stop daemon work even when its attached Docker client times out."""
    nonce = uuid.uuid4().hex
    owned = {"name": "native-image-smoke-" + nonce, "nonce": nonce}
    BUILD["save"](folder / "owned-container.json", owned)
    state = None
    try:
        argv, binds = container_command(variant, owned, control, preparation, original, folder, common)
        command(argv, folder, "container-create", 30, budget)
        value = inspect("container", owned["name"], folder, "created-container", budget)
        owned["id"] = check_owned(value, owned)
        BUILD["save"](folder / "owned-container-id.json", owned)
        check_container(value, binds, variant)
        command(["docker", "start", "--attach", owned["id"]], folder, "smoke-attached", 600, budget)
    finally:
        primary = sys.exc_info()[0] is not None
        try:
            state = cleanup_container(folder, owned)
        except BaseException as error:
            BUILD["save"](folder / "cleanup-failure.json", {"error_type": type(error).__name__, "message": str(error)})
            if not primary:
                raise
    require(state is not None and state["ExitCode"] == 0 and state.get("OOMKilled") is False,
            "Native smoke container did not complete successfully")
    verify_container_resources(folder)


def verify_container_resources(folder):
    """Apply the unchanged exact resource envelope and additionally require zero cgroup OOM events."""
    BUILD["RESOURCES"]["verify"](folder, "smoke")
    for edge in ("before", "exit"):
        events = read(folder / ("smoke-cgroup-" + edge + ".json"))["files"]["memory.events"]["text"]
        values = dict(line.split() for line in events.splitlines())
        require(all(values.get(name) == "0" for name in ("oom", "oom_kill", "oom_group_kill")), "Smoke cgroup OOM")


def verify_runtime(folder, preparation, variant):
    """Require the guest's complete mapped-runtime verdict and compare identities to the prepared proof."""
    result = read(folder / "smoke/image-runtime-verified.json")
    expected = read(preparation / "invariants-verified.json")["runtime_roles"]
    require(result["ok"] is True and result["jni"]["sha256"] == SMOKE["BINARIES"][variant]["libduckdb_java.so_linux_amd64"],
            "Guest runtime/JNI verification missing")
    for role, identity in expected.items():
        actual = result["runtime_roles"][role]
        if role in REQUIRED_ROLES or actual["status"] == "mapped":
            require(actual["status"] == "mapped" and actual["path"] == identity["path"]
                    and actual["sha256"] == identity["sha256"], "Mapped image runtime differs: " + role)
        else:
            require(role in ("libdl", "libpthread") and actual["status"] == "unmapped"
                    and actual["expected_path"] == identity["path"] and actual["expected_sha256"] == identity["sha256"],
                    "Unmapped runtime role is unproven")
    jdk = dict(reversed(line.split("  ", 1)) for line in (preparation / "after/jdk-files.sha256").read_text().splitlines())
    for name in ("java_executable", "libjvm"):
        require(result[name]["path"] in jdk and result[name]["sha256"] == jdk[result[name]["path"]], "Mapped JDK image bytes differ")
    return result


def run_smokes(original, preparation, control, output, extensions, budget):
    """Require all unchanged eight-slot/upstream/cancel gates in GCC, stock and Clang guests."""
    common = output / "common"
    corpus = common / "fixture.parquet"
    for variant in VARIANTS:
        folder = output / variant
        folder.mkdir()
        for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
            shutil.copyfile(original / variant / name, folder / name)
            require(BUILD["digest"](folder / name) == SMOKE["BINARIES"][variant][name], "Copied native input changed")
            (folder / name).chmod(0o444)
    SMOKE["jar_inventory"](output)
    corpus_sha, failures, runtimes = None, [], {}
    for variant in VARIANTS:
        folder = output / variant
        try:
            run_variant(variant, control, preparation, original, folder, common, budget)
            BUILD["verify_smoke"](folder)
            runtimes[variant] = verify_runtime(folder, preparation, variant)
            require(read(folder / "smoke/avro-loaded.json")["sha256"] == SMOKE["EXTENSION_PAYLOADS"]["avro"]["sha256"],
                    "Mapped Avro differs")
            current = BUILD["digest"](corpus)
            require(corpus_sha is None or current == corpus_sha, "Common GCC-written corpus changed")
            for name in ("duckdb_jdbc.jar", "libduckdb_java.so_linux_amd64"):
                require(BUILD["digest"](folder / name) == SMOKE["BINARIES"][variant][name]
                        and BUILD["digest"](original / variant / name) == SMOKE["BINARIES"][variant][name], "Native/JAR input changed")
            for name, identity in extensions.items():
                require(BUILD["digest"](common / "extensions" / (name + ".duckdb_extension")) == identity["sha256"], "Signed extension input changed")
            require(BUILD["digest"](common / "upstream-tests.jar") == SMOKE["BINARIES"]["gcc"]["duckdb_jdbc_tests.jar"],
                    "Common upstream test JAR changed")
            budget.check(variant + "-verification")
        except Exception as error:
            failures.append(variant)
            BUILD["save"](folder / "smoke-failure.json", {"error_type": type(error).__name__, "message": str(error)})
            if (folder / "cleanup-failure.json").exists() or (output / "budget-expired.json").exists():
                raise
        finally:
            if variant == "gcc" and corpus.is_file():
                corpus_sha = BUILD["digest"](corpus)
                corpus.chmod(0o444)
                BUILD["save"](common / "input-identity.json", {"writer": "gcc", "sha256": corpus_sha,
                              "bytes": corpus.stat().st_size, "readers": list(VARIANTS)})
    require(not failures, "Same-image correctness failed: " + ",".join(failures))
    require(len({value["runtime_roles"]["libstdcxx"]["sha256"] for value in runtimes.values()}) == 1,
            "Mapped common libstdc++ differs")
    return {"corpus_sha256": corpus_sha, "runtimes": runtimes}


def finalize(output, outcome):
    """Recover only recorded owned smoke containers after a hard controller interruption, then seal raw evidence."""
    if not output.is_dir():
        return
    failures = []
    for variant in VARIANTS:
        folder = output / variant
        if (folder / "owned-container.json").is_file() and not (folder / "cleanup-complete.json").exists():
            owned = read(folder / "owned-container-id.json") if (folder / "owned-container-id.json").exists() else read(folder / "owned-container.json")
            try:
                cleanup_container(folder, owned, "workflow-cleanup-" + uuid.uuid4().hex)
            except BaseException as error:
                failures.append({"variant": variant, "error_type": type(error).__name__, "message": str(error)})
    if failures and not (output / "finalization-failure.json").exists():
        BUILD["save"](output / "finalization-failure.json", failures)
    SMOKE["finalize"](output, outcome)
    require(not failures, "Owned smoke cleanup could not be verified")


def fetch_inputs(output, work, budget):
    """Fetch only pinned immutable preparation/build/extension inputs and reapply existing retained-build contracts."""
    inputs = output / "inputs"
    inputs.mkdir()
    downloads = work / "downloads"
    downloads.mkdir()
    requests = (("preparation-run.json", f"actions/runs/{PREP_RUN}"),
                ("preparation-artifact.json", f"actions/artifacts/{PREP_ARTIFACT}"),
                ("native-run.json", f"actions/runs/{SMOKE['INPUT_RUN']}"),
                ("native-artifact.json", f"actions/artifacts/{SMOKE['INPUT_ARTIFACT']}"),
                ("extension-asset.json", f"releases/assets/{SMOKE['EXTENSION_ASSET']}"))
    for name, suffix in requests:
        SMOKE["fetch"](["gh", "api", f"repos/{SMOKE['REPO']}/{suffix}"], inputs / name, output, "fetch-" + name, budget=budget)
    verify_preparation_metadata(read(inputs / "preparation-run.json"), read(inputs / "preparation-artifact.json"))
    SMOKE["verify_metadata"](*(read(inputs / name) for name in ("native-run.json", "native-artifact.json", "extension-asset.json")))
    for name, artifact, sha in (("preparation.zip", PREP_ARTIFACT, PREP_ZIP_SHA),
                                ("native-build.zip", SMOKE["INPUT_ARTIFACT"], SMOKE["INPUT_SHA"])):
        path = downloads / name
        SMOKE["fetch"](["gh", "api", f"repos/{SMOKE['REPO']}/actions/artifacts/{artifact}/zip"], path, output, "fetch-" + name, budget=budget)
        require(BUILD["digest"](path) == sha, "Pinned input ZIP differs")
        path.chmod(0o444)
    require((downloads / "preparation.zip").stat().st_size == PREP_ZIP_BYTES, "Preparation ZIP size differs")
    prepared = SMOKE["unpack_input"](downloads / "preparation.zip", work / "prepared", PREP_ZIP_SHA)
    image = verify_preparation(prepared)
    shutil.copytree(prepared / "preparation", output / "preparation-proof")
    for name in ("result.json", "archive-identity.json", "prepared-image.log", "base-image.log", "cleanup-complete.json"):
        shutil.copyfile(prepared / name, inputs / ("prepared-" + name))
    BUILD["save"](inputs / "verified-input-archives.json", {name: {"sha256": BUILD["digest"](downloads / name),
                  "bytes": (downloads / name).stat().st_size} for name in ("preparation.zip", "native-build.zip")})
    original = SMOKE["unpack_input"](downloads / "native-build.zip", work / "original")
    SMOKE["verify_contracts"](original, output)
    for root in (prepared, original):
        for path in root.rglob("*"):
            if path.is_file():
                path.chmod(0o444)
    archive = downloads / "extensions.tar.zst"
    SMOKE["fetch"](["gh", "api", "-H", "Accept: application/octet-stream",
                    f"repos/{SMOKE['REPO']}/releases/assets/{SMOKE['EXTENSION_ASSET']}"], archive, output, "fetch-extensions", budget=budget)
    require(BUILD["digest"](archive) == SMOKE["EXTENSION_SHA"], "Signed extension archive differs")
    archive.chmod(0o444)
    tar = work / "extensions.tar"
    SMOKE["fetch"](["zstd", "-d", "-c", str(archive)], tar, output, "decompress-extensions", timeout=60, budget=budget)
    common = output / "common"
    common.mkdir()
    extensions = SMOKE["select_extensions"](tar, common / "extensions", common)
    shutil.copyfile(original / "gcc/duckdb_jdbc_tests.jar", common / "upstream-tests.jar")
    (common / "upstream-tests.jar").chmod(0o444)
    return prepared, original, image, extensions


def main():
    """Run only the reviewed hosted exact-image smoke or its owned-container finalization."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--work", type=Path)
    parser.add_argument("--finalize", action="store_true")
    parser.add_argument("--step-outcome", default="unknown")
    args = parser.parse_args()
    if args.finalize:
        finalize(args.output.resolve(), args.step_outcome)
        return
    CLASSIC["guard"]()
    require(args.work is not None, "A fresh task work path is required")
    output, work = args.output.resolve(), args.work.resolve()
    require(output != work and output not in work.parents and work not in output.parents, "Work and evidence must be separate")
    output.mkdir(parents=True)
    work.mkdir(parents=True)
    budget = SMOKE["WorkBudget"](1320, output)
    try:
        BUILD["SYSTEM"]["save_host_snapshot"](output / "host-before.json", output)
        prepared, original, image, extensions = fetch_inputs(output, work, budget)
        load_image(prepared, image, output, budget)
        control = control_projection(work, output)
        verified = run_smokes(original, prepared / "preparation", control, output, extensions, budget)
        BUILD["save"](output / "result.json", {"ok": True, "mode": "same-prepared-image-native-correctness",
                      "image_id": IMAGE_ID, "image_archive_sha256": IMAGE_TAR_SHA, "engine_rebuilt": False,
                      "image_rebuilt": False, "benchmark_run": False, "variants": list(VARIANTS), **verified})
    except BaseException as error:
        BUILD["save"](output / "failure.json", {"error_type": type(error).__name__, "message": str(error)})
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
