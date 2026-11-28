#!/usr/bin/env python3
"""Verify package/runtime immutability and preparation tools without loading DuckDB."""

import hashlib
import json
from pathlib import Path
import re
import sys


RUNTIME_FILES = ("jdk-files.sha256", "jdk-links.tsv", "runtime-files.sha256", "runtime-paths.tsv")
VERSION_TOOLS = ("python3", "/usr/bin/time", "java", "javac", "mvn", "jfr", "readelf", "bash")


def require(value, message):
    """Reject incomplete or changed preparation evidence."""
    if not value:
        raise ValueError(message)


def packages(path):
    """Read an exact installed binary-package/version map."""
    result = {}
    for line in path.read_text().splitlines():
        name, version = line.split("\t")
        require(name not in result and name and version, "Invalid package inventory")
        result[name] = version
    require(result, "Empty installed package inventory")
    return result


def planned_additions(path):
    """Reject APT removals or changes to installed packages before permitting installation."""
    lines = path.read_text().splitlines()
    require(not any(re.match(r"^(Remv|Purg) |^Inst \S+ \[", line) for line in lines),
            "APT plan changes an installed package")
    return {line.split()[1].split(":")[0] for line in lines if line.startswith("Inst ")}


def verify(root):
    """Require all old versions and runtime bytes unchanged, with only planned additions and complete tools."""
    before, after = (packages(root / phase / "packages.tsv") for phase in ("before", "after"))
    require(all(after.get(name) == version for name, version in before.items()),
            "A pre-existing package was removed or its version changed")
    added = {name.split(":")[0] for name in after.keys() - before.keys()}
    require(added == planned_additions(root / "apt-plan.log") and {"python3", "time"} <= added,
            "Installed additions differ from the explicit Python3/time dependency plan")
    for name in RUNTIME_FILES:
        first, second = root / "before" / name, root / "after" / name
        require(first.is_file() and second.is_file() and first.read_bytes() == second.read_bytes()
                and (name == "jdk-links.tsv" or first.stat().st_size > 0),
                "JDK/libc/libstdc++/loader identity changed: " + name)
        if name.endswith(".sha256"):
            rows = [line.split("  ", 1) for line in first.read_text().splitlines()]
            require(rows and all(len(row) == 2 and re.fullmatch(r"[0-9a-f]{64}", row[0]) for row in rows),
                    "Invalid runtime byte manifest")
    for phase in ("before", "after"):
        folder = root / phase
        for name, expected in (("memory.max", str(2 * 1024**3)), ("memory.swap.max", "0"), ("pids.max", "256")):
            require((folder / ("cgroup-" + name)).read_text().strip() == expected, "Actual cgroup limit differs: " + name)
        quota, period = (folder / "cgroup-cpu.max").read_text().split()
        require(quota.isdecimal() and period.isdecimal() and int(period) > 0 and int(quota) == 2 * int(period),
                "Actual CPU cgroup limit differs")
        events = dict(line.split() for line in (folder / "cgroup-memory.events").read_text().splitlines())
        require(all(events.get(name) == "0" for name in ("oom", "oom_kill", "oom_group_kill")), "Preparation cgroup OOM")
        for name in ("cpu.stat", "memory.current", "memory.peak", "io.stat"):
            require((folder / ("cgroup-" + name)).is_file(), "Missing preparation resource frame")
        for name in ("libc", "libstdcxx", "loader", "libgcc"):
            text = (root / phase / (name + ".elf")).read_text()
            require(re.search(r"Class:\s+ELF64", text) and re.search(r"Type:\s+DYN\b", text)
                    and re.search(r"Machine:.*X86-64", text), "Runtime input is not the actual amd64 ELF: " + name)
    for name in VERSION_TOOLS:
        label = Path(name).name
        require((root / (label + ".version-status")).read_text().strip() == "0",
                "Required tool version failed: " + name)
        require((root / (label + ".version")).stat().st_size > 0, "Missing tool version output")
    require(re.search(r'version "21\.', (root / "java.version").read_text()), "Java21 is required")
    require((root / "tool-lookups.status").read_text().strip() == "0", "A required tool is absent")
    return {"ok": True, "old_packages_unchanged": len(before), "added_packages": sorted(added),
            "runtime_manifest_sha256": {name: hashlib.sha256((root / "after" / name).read_bytes()).hexdigest()
                                        for name in RUNTIME_FILES},
            "scope": "Tool preparation only; no DuckDB engine build, JNI or benchmark"}


if __name__ == "__main__":
    result = verify(Path(sys.argv[1]))
    with (Path(sys.argv[1]) / "invariants-verified.json").open("x") as output:
        json.dump(result, output, indent=2)
        output.write("\n")
