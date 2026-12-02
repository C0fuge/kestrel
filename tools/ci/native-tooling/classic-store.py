#!/usr/bin/env python3
"""Select classic Docker storage only on an empty dedicated GitHub-hosted Linux runner."""

import argparse
import copy
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


DAEMON_CONFIG = "/etc/docker/daemon.json"
SOCKET = "unix:///var/run/docker.sock"


def require(value, message):
    """Refuse setup outside the exact disposable runner or backend contract."""
    if not value:
        raise ValueError(message)


def guard():
    """Reject local, self-hosted, root, non-Linux, and alternate Docker endpoints before commands."""
    require(os.environ.get("GITHUB_ACTIONS") == "true"
            and os.environ.get("RUNNER_ENVIRONMENT") == "github-hosted"
            and sys.platform == "linux" and os.geteuid() != 0,
            "Classic-store setup requires a non-root dedicated GitHub-hosted Linux job")
    require(not any(os.environ.get(key) for key in ("DOCKER_HOST", "DOCKER_TLS_VERIFY", "DOCKER_CERT_PATH"))
            and os.environ.get("DOCKER_CONTEXT", "default") == "default",
            "Alternate Docker endpoint, TLS, or context is forbidden")


def save(path, value):
    """Retain selected metadata without raw daemon configuration or proxy credentials."""
    path.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")


def execute(output, argv, text=None, allowed=(0,)):
    """Run bounded local setup commands and retain only their arguments and exit status."""
    status = "not_started"
    try:
        result = subprocess.run(argv, input=text, text=True, capture_output=True, timeout=60, check=False)
        status = result.returncode
        require(status in allowed, "Backend setup command failed: " + argv[0])
        return result
    except subprocess.TimeoutExpired:
        status = "timeout"
        raise
    finally:
        with (output / "command-status.jsonl").open("a") as log:
            log.write(json.dumps({"argv": argv, "status": status}) + "\n")


def empty_daemon(output):
    """Refuse both running and stopped containers without removing or stopping anything."""
    result = execute(output, ["docker", "container", "ls", "--all", "--quiet", "--no-trunc"])
    require(not result.stdout.strip(), "Docker has existing running or stopped containers")


def backend(output, phase):
    """Retain only fields that establish the actual storage backend and daemon scope."""
    value = json.loads(execute(output, ["docker", "info", "--format", "{{json .}}"]).stdout)
    selected = {name: value.get(name) for name in
                ("Driver", "DriverStatus", "ServerVersion", "OSType", "Architecture", "SecurityOptions")}
    save(output / (phase + ".json"), selected)
    require(selected["OSType"] == "linux"
            and not any("rootless" in str(item).lower() for item in selected.get("SecurityOptions") or []),
            "A local rootful Linux Docker daemon is required")
    return selected


def classic(value):
    """Require overlay2 and reject containerd snapshotter declarations."""
    return value.get("Driver") == "overlay2" and "containerd" not in json.dumps(value.get("DriverStatus")).lower()


def merged_config(original):
    """Preserve every setting except the one intended containerd snapshotter feature flag."""
    require(isinstance(original, dict), "Docker daemon configuration must be an object")
    value = copy.deepcopy(original)
    features = value.setdefault("features", {})
    require(isinstance(features, dict), "Docker daemon features must be an object")
    features["containerd-snapshotter"] = False
    return value


def configure(output):
    """Configure only an empty default local daemon and prove classic storage after any restart."""
    guard()
    context = execute(output, ["docker", "context", "show"]).stdout.strip()
    require(context == "default", "Only the default Docker context is permitted")
    endpoint = json.loads(execute(output, ["docker", "context", "inspect", "default", "--format",
                                         "{{json .Endpoints.docker.Host}}"]).stdout)
    require(endpoint == SOCKET, "Only the default local Docker socket is permitted")
    save(output / "endpoint.json", {"context": context, "endpoint": endpoint})
    empty_daemon(output)
    before = backend(output, "backend-before")
    exists = execute(output, ["sudo", "-n", "test", "-e", DAEMON_CONFIG], allowed=(0, 1)).returncode == 0
    raw = execute(output, ["sudo", "-n", "cat", DAEMON_CONFIG]).stdout if exists else "{}"
    original = json.loads(raw)
    desired = merged_config(original)
    changed = original.get("features", {}).get("containerd-snapshotter") is not False
    hashes = {"config_existed": exists, "before_sha256": hashlib.sha256(raw.encode()).hexdigest() if exists else None,
              "changed_only": "features.containerd-snapshotter", "config_written": False, "daemon_restarted": False}
    save(output / "config-status.json", hashes)
    if changed:
        empty_daemon(output)
        encoded = json.dumps(desired, indent=2) + "\n"
        execute(output, ["sudo", "-n", "tee", DAEMON_CONFIG], text=encoded)
        actual = execute(output, ["sudo", "-n", "cat", DAEMON_CONFIG]).stdout
        require(actual == encoded, "Written Docker daemon configuration differs")
        hashes.update(config_written=True, after_sha256=hashlib.sha256(actual.encode()).hexdigest())
        save(output / "config-status.json", hashes)
    else:
        hashes["after_sha256"] = hashes["before_sha256"]
        save(output / "config-status.json", hashes)
    if changed or not classic(before):
        empty_daemon(output)
        execute(output, ["sudo", "-n", "systemctl", "restart", "docker"])
        hashes["daemon_restarted"] = True
        save(output / "config-status.json", hashes)
    after = backend(output, "backend-after")
    require(classic(after), "Docker backend did not become classic overlay2")
    empty_daemon(output)


def main():
    """Keep backend setup evidence separate from the immutable image-preparation artifact."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    guard()
    args.output.mkdir(parents=True)
    status = {"ok": False}
    try:
        configure(args.output)
        status = {"ok": True, "backend": "overlay2", "containers_removed": False}
    except Exception as error:
        status.update(error_type=type(error).__name__, message=str(error))
        raise
    finally:
        save(args.output / "status.json", status)


if __name__ == "__main__":
    main()
