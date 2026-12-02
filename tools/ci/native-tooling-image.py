#!/usr/bin/env python3
"""Prepare and export one exact Maven tooling image; never build/load a DuckDB engine."""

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
import tarfile
import time
import uuid


HERE = Path(__file__).resolve().parent
SMOKE = runpy.run_path(str(HERE / "native-smoke-resume.py"))
BUILD = SMOKE["BUILD"]
INVARIANTS = runpy.run_path(str(HERE / "native-tooling/invariants.py"))
BASE = "docker.io/library/maven@sha256:a972570be789ee5c9fa23446a8914ac7327560b5c022f662cfa9452aef829f18"
BASE_ID = "sha256:78c15bf72c16a84af6729cde60a2dae707c937a5276cab76592fcfc1e5d3024a"
PROOF = "/usr/share/native-tooling-proof"
CONFIG_FIELDS = ("Entrypoint", "Cmd", "Env", "User", "WorkingDir")


def require(value, message):
    """Reject identity, invariants or incomplete resource cleanup before image success."""
    if not value:
        raise ValueError(message)


def load(path):
    """Read retained structured evidence."""
    return json.loads(path.read_text())


def image_id(value):
    """Accept only exact local SHA-256 config identities."""
    require(re.fullmatch(r"sha256:[0-9a-f]{64}", value), "Invalid exact image identity")
    return value


def execute(argv, output, label, timeout=30, budget=None):
    """Retain complete bounded child output and status, sharing the common work deadline."""
    prefix = output / label
    SMOKE["bounded_run"](argv, prefix, timeout, budget=budget)
    return prefix.with_suffix(".log").read_text()


def inspect(kind, identity, output, label, budget=None):
    """Retain full exact task image/container configuration without ambient environment data."""
    return json.loads(execute(["docker", kind, "inspect", "--format", "{{json .}}", identity], output, label, budget=budget))


def check_base(value):
    """Require the reviewed Linux/amd64 base config, with its recorded immutable repository digest."""
    require(value["Id"] == BASE_ID and value["Os"] == "linux" and value["Architecture"] == "amd64"
            and BASE.removeprefix("docker.io/library/") in
            {name.removeprefix("docker.io/library/") for name in value["RepoDigests"]}, "Resolved Maven base identity differs; no fallback")
    require(value["Config"].get("User", "") in ("", "0", "root", "0:0", "root:root"),
            "Package preparation requires the reviewed root base identity")


def config_changes(base):
    """Restore base entrypoint/command while preserving and later asserting every other runtime field."""
    return ["--change", "ENTRYPOINT " + json.dumps(base["Entrypoint"], separators=(",", ":")),
            "--change", "CMD " + json.dumps(base["Cmd"], separators=(",", ":"))]


def check_config(actual, base):
    """Reject preparation commands or environment/user/workdir drift in the committed runtime default."""
    require(all(config_field(actual, name) == config_field(base, name) for name in CONFIG_FIELDS),
            "Committed runtime config differs from base")


def config_field(config, name):
    """Normalize only omitted Docker default User/WorkingDir strings, rejecting explicit non-string values."""
    if name in ("User", "WorkingDir"):
        value = config.get(name, "")
        require(isinstance(value, str), "Docker " + name + " must be a string when present")
        return value
    return config.get(name)


def check_preparation(value, base):
    """Require actual declared resource/isolation limits before package work starts."""
    config, limits = value["Config"], value["HostConfig"]
    require(all(config_field(config, name) == config_field(base, name) for name in ("Env", "User", "WorkingDir"))
            and config["Entrypoint"] == ["/bin/bash"] and config["Cmd"] == ["/task-native-tooling/prepare.sh"],
            "Preparation unexpectedly changes base environment/user/workdir or recipe")
    require(not limits.get("Binds") and not limits.get("Mounts") and not limits.get("Privileged")
            and limits.get("NetworkMode") != "host" and limits.get("PidMode") != "host",
            "Host mounts or privileged/host namespace preparation are forbidden")
    require(limits.get("Memory") == 2 * 1024**3 and limits.get("MemorySwap") == 2 * 1024**3
            and limits.get("NanoCpus") == 2_000_000_000 and limits.get("PidsLimit") == 256,
            "Actual preparation resource declarations differ")


def check_owned(value, owned):
    """Bind all stop/kill/commit operations to the one recorded preparation container."""
    require(re.fullmatch(r"[0-9a-f]{32}", owned["nonce"])
            and owned["name"] == "native-tooling-" + owned["nonce"], "Invalid task container record")
    require(value["Name"].lstrip("/") == owned["name"] and value["Image"] == BASE_ID
            and value["Config"]["Labels"].get("research.native-tooling") == owned["nonce"], "Container ownership differs")
    identity = value["Id"]
    require(re.fullmatch(r"[0-9a-f]{64}", identity)
            and (owned.get("id") is None or owned["id"] == identity), "Container ID differs")
    return identity


def stopped_container(output, owned, label):
    """Stop package work by exact container ID, escalating only that task if it remains running."""
    try:
        state = inspect("container", owned.get("id") or owned["name"], output, label + "-inspect")
    except RuntimeError:
        text = (output / (label + "-inspect.log")).read_text()
        if owned.get("id") is None and re.search(r"No such (container|object)", text, re.I):
            return None, None
        raise
    identity = check_owned(state, owned)
    if state["State"]["Running"]:
        try:
            execute(["docker", "stop", "--time", "5", identity], output, label + "-stop", timeout=15)
        except RuntimeError:
            pass
        state = inspect("container", identity, output, label + "-after-stop")
        check_owned(state, owned)
        if state["State"]["Running"]:
            execute(["docker", "kill", "--signal", "KILL", identity], output, label + "-kill", timeout=15)
            state = inspect("container", identity, output, label + "-after-kill")
            check_owned(state, owned)
    require(not state["State"]["Running"], "Preparation package work did not stop")
    return identity, state


def retain_and_remove(output, owned, label):
    """Preserve stopped state/proof before removing only the exact fresh task container and its volumes."""
    identity, state = stopped_container(output, owned, label)
    if identity is None:
        BUILD["save"](output / (label + "-complete.json"), {"created": False, "stopped": True, "removed": False})
        return
    target = output / (label + "-preparation")
    try:
        execute(["docker", "cp", identity + ":" + PROOF, str(target)], output, label + "-proof", timeout=30)
    except RuntimeError:
        pass  # Early failures can precede proof-directory creation; raw state/log/status remain.
    execute(["docker", "rm", "--volumes", identity], output, label + "-remove", timeout=30)
    BUILD["save"](output / (label + "-complete.json"), {"id": identity, "stopped": True, "removed": True,
                  "exit_code": state["State"]["ExitCode"], "oom_killed": state["State"].get("OOMKilled")})


def validate_archive(archive, image):
    """Require one safe Docker-save manifest, exact config bytes and every uncompressed layer diff ID."""
    with tarfile.open(archive) as source:
        members = source.getmembers()
        names = [item.name for item in members]
        require(len(names) == len(set(names)), "Duplicate Docker archive members")
        for item in members:
            path = Path(item.name)
            require(not path.is_absolute() and ".." not in path.parts and not item.issym() and not item.islnk()
                    and (item.isfile() or item.isdir()),
                    "Unsafe outer Docker archive member")
        manifest = json.load(source.extractfile("manifest.json"))
        require(len(manifest) == 1, "Docker archive must contain exactly one intended image")
        entry = manifest[0]
        with source.extractfile(entry["Config"]) as config:
            require("sha256:" + hashlib.file_digest(config, "sha256").hexdigest() == image["Id"], "Docker archive config differs")
        require(len(entry["Layers"]) == len(image["RootFS"]["Layers"]), "Docker archive layer count differs")
        for name, expected in zip(entry["Layers"], image["RootFS"]["Layers"]):
            with source.extractfile(name) as layer:
                require("sha256:" + hashlib.file_digest(layer, "sha256").hexdigest() == expected, "Docker archive layer bytes differ")
    return {"format": "Docker image archive", "sha256": BUILD["digest"](archive), "bytes": archive.stat().st_size,
            "image_id": image["Id"], "layers": image["RootFS"]["Layers"]}


def prepare(output):
    """Prepare only Python3/time in a bounded owned container, commit stopped success and export exact bytes."""
    budget = SMOKE["WorkBudget"](1320, output)
    nonce = uuid.uuid4().hex
    owned = {"name": "native-tooling-" + nonce, "nonce": nonce}
    execute(["docker", "version"], output, "docker-version", 30, budget)
    execute(["docker", "pull", "--platform", "linux/amd64", BASE], output, "base-pull", 300, budget)
    base = inspect("image", BASE, output, "base-image", budget)
    check_base(base)
    context = output / "recipe"
    context.mkdir()
    for name in ("prepare.sh", "invariants.py"):
        shutil.copyfile(HERE / "native-tooling" / name, context / name)
    BUILD["save"](output / "recipe-identity.json", {name: BUILD["digest"](context / name) for name in ("prepare.sh", "invariants.py")})
    created = False
    result = None
    try:
        BUILD["save"](output / "owned-container.json", owned)
        created = True  # Recovery can inspect the exact nonce/label if create loses its stdout.
        execute(["docker", "create", "--name", owned["name"], "--label", "research.native-tooling=" + nonce,
                 "--cpus=2", "--memory=2g", "--memory-swap=2g", "--pids-limit=256", "--security-opt", "no-new-privileges",
                 "--entrypoint", "/bin/bash", BASE_ID, "/task-native-tooling/prepare.sh"], output, "preparation-create", 30, budget)
        prepared = inspect("container", owned["name"], output, "created-container", budget)
        owned["id"] = check_owned(prepared, owned)
        BUILD["save"](output / "owned-container-id.json", owned)
        check_preparation(prepared, base["Config"])
        execute(["docker", "cp", str(context) + "/.", owned["id"] + ":/task-native-tooling"], output, "recipe-copy", 30, budget)
        try:
            execute(["docker", "start", "--attach", owned["id"]], output, "package-preparation", 600, budget)
        except BaseException:
            try:
                stopped_container(output, owned, "precommit-state")
            except BaseException as error:
                BUILD["save"](output / "precommit-stop-failure.json", {"error_type": type(error).__name__, "message": str(error)})
            raise
        _, state = stopped_container(output, owned, "precommit-state")
        require(state["State"]["ExitCode"] == 0 and not state["State"].get("OOMKilled"), "Preparation did not finish successfully")
        execute(["docker", "cp", owned["id"] + ":" + PROOF, str(output / "preparation")], output, "proof-copy", 30, budget)
        proof = output / "preparation"
        require((proof / "recipe-exit.status").read_text().strip() == "0"
                and (proof / "last-phase.txt").read_text().strip() == "complete", "Recipe did not seal a successful exit")
        verified = INVARIANTS["verify"](proof)
        require(verified == load(proof / "invariants-verified.json"), "Retained invariant result differs")
        for name in ("prepare.sh", "invariants.py"):
            require(BUILD["digest"](proof / name) == BUILD["digest"](context / name), "Reviewed recipe changed")
        tag = "native-tooling-prepared:" + nonce
        execute(["docker", "commit", *config_changes(base["Config"]), owned["id"], tag], output, "image-commit", 180, budget)
        image = inspect("image", tag, output, "prepared-image", budget)
        image_id(image["Id"])
        require(image["RootFS"]["Layers"][:len(base["RootFS"]["Layers"])] == base["RootFS"]["Layers"],
                "Prepared image no longer has the exact base layers")
        check_config(image["Config"], base["Config"])
        require(image["Os"] == "linux" and image["Architecture"] == "amd64", "Prepared runtime platform differs")
        archive = output / "native-tooling-image.docker.tar"
        execute(["docker", "image", "save", "--output", str(archive), image["Id"]], output, "image-export", 180, budget)
        identity = validate_archive(archive, image)
        budget.check("archive-verification")
        BUILD["save"](output / "archive-identity.json", identity)
        result = {"ok": True, "base": BASE, "base_image_id": BASE_ID, **identity, "invariants": verified,
                  "engine_built": False, "duckdb_jni_loaded": False, "benchmark_run": False}
    finally:
        if created:
            primary_failure = sys.exc_info()[0] is not None
            try:
                retain_and_remove(output, owned, "cleanup")
            except BaseException as error:
                BUILD["save"](output / "cleanup-failure.json", {"error_type": type(error).__name__, "message": str(error)})
                if not primary_failure:
                    raise
    return result


def finalize(output):
    """Stop recorded package work and seal partial evidence after a controller hard kill."""
    if not output.is_dir():
        return
    try:
        if (output / "owned-container.json").is_file() and not any((output / name).exists() for name in
                ("cleanup-complete.json", "workflow-cleanup-complete.json")):
            owned = load(output / "owned-container-id.json") if (output / "owned-container-id.json").exists() else load(output / "owned-container.json")
            retain_and_remove(output, owned, "workflow-cleanup")
        if not (output / "result.json").exists() and not (output / "failure.json").exists():
            BUILD["save"](output / "failure.json", {"error_type": "ControllerIncomplete", "message": "Partial preparation; no reusable image claim"})
        if not (output / "workflow-finalization.json").exists():
            BUILD["save"](output / "workflow-finalization.json", {"epoch_ns": time.time_ns(),
                          "result_present": (output / "result.json").is_file(), "retention": "Best effort after hard daemon/runner termination"})
    except BaseException as error:
        if not (output / "workflow-cleanup-failure.json").exists():
            BUILD["save"](output / "workflow-cleanup-failure.json", {"error_type": type(error).__name__, "message": str(error)})
        raise
    finally:
        if not (output / "SHA256SUMS").exists():
            BUILD["seal"](output)


def main():
    """Gate actual image operations to a separately reviewed explicit cloud workflow."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--finalize", action="store_true")
    args = parser.parse_args()
    output = args.output.resolve()
    if args.finalize:
        finalize(output)
        return
    require(os.environ.get("GITHUB_ACTIONS") == "true" and os.getuid() != 0, "Image preparation is cloud-only/non-root")
    output.mkdir(parents=True)
    try:
        result = prepare(output)
        BUILD["save"](output / "result.json", result)
    except BaseException as error:
        BUILD["save"](output / "failure.json", {"error_type": type(error).__name__, "message": str(error)})
        raise
    finally:
        BUILD["seal"](output, "RAW-SHA256SUMS")


if __name__ == "__main__":
    signal.signal(signal.SIGTERM, BUILD["interrupted"])
    signal.signal(signal.SIGINT, BUILD["interrupted"])
    main()
