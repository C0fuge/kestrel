#!/usr/bin/env python3
"""Verify a retained main-smoke JVM's actual mapped files inside its exact image."""

import argparse
import hashlib
import json
from pathlib import Path
import re

ROLES = ("libc", "libstdcxx", "loader", "libgcc", "libm", "libdl", "libpthread")
MANDATORY = frozenset(ROLES[:5])
MANIFESTS = ("jdk-files.sha256", "jdk-links.tsv", "runtime-files.sha256", "runtime-paths.tsv")
PATTERNS = {
    "libc": r"libc(?:\.so(?:\.\d+)*|-\d[^/]*\.so)",
    "libstdcxx": r"libstdc\+\+\.so(?:\..*)?",
    "loader": r"(?:ld-linux[^/]*|ld-\d[^/]*)\.so(?:\..*)?",
    "libgcc": r"libgcc_s\.so(?:\..*)?",
    "libm": r"libm(?:\.so(?:\.\d+)*|-\d[^/]*\.so)",
    "libdl": r"libdl(?:\.so(?:\.\d+)*|-\d[^/]*\.so)",
    "libpthread": r"libpthread(?:\.so(?:\.\d+)*|-\d[^/]*\.so)"}


def require(value, message):
    """Reject absent, ambiguous or changed actual runtime evidence."""
    if not value:
        raise ValueError(message)


def digest(path):
    """Hash current same-image bytes with bounded memory."""
    with Path(path).open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def hashes(path):
    """Read a unique absolute-path SHA256 manifest."""
    result = {}
    for line in Path(path).read_text().splitlines():
        value, name = line.split("  ", 1)
        require(re.fullmatch(r"[0-9a-f]{64}", value) and Path(name).is_absolute()
                and ".." not in Path(name).parts and name not in result, "Invalid runtime byte manifest")
        result[name] = value
    require(result, "Empty runtime byte manifest")
    return result


def mapped_files(path):
    """Read immutable JVM maps, never the verifier's or host process maps."""
    result = set()
    for line in Path(path).read_text().splitlines():
        fields = line.split(maxsplit=5)
        require(len(fields) >= 5 and re.fullmatch(r"[0-9a-f]+-[0-9a-f]+", fields[0])
                and re.fullmatch(r"[r-][w-][x-][ps]", fields[1]), "Malformed actual JVM maps")
        if len(fields) == 6 and fields[5].startswith("/"):
            require(not fields[5].endswith(" (deleted)") and ".." not in Path(fields[5]).parts,
                    "Deleted or unresolved actual JVM mapping")
            result.add(fields[5])
    require(result, "No file-backed actual JVM mappings")
    return result


def regular(path):
    """Resolve one persistent mapped file inside this same image."""
    path = Path(path).resolve(strict=True)
    require(path.is_file(), "Mapped runtime path is not a regular file")
    return path


def verify(preparation, smoke):
    """Bind actual JVM/JNI/runtime mappings to the retained preparation byte manifests."""
    preparation, smoke = Path(preparation), Path(smoke)
    proof = json.loads((preparation / "invariants-verified.json").read_text())
    require(proof.get("ok") is True and set(proof["runtime_roles"]) == set(ROLES),
            "Incomplete verified preparation runtime roles")
    for name in MANIFESTS:
        require(digest(preparation / "after" / name) == proof["runtime_manifest_sha256"][name],
                "Preparation runtime manifest differs")
    jdk = hashes(preparation / "after/jdk-files.sha256")
    expected_roles = proof["runtime_roles"]
    runtime_hashes = hashes(preparation / "after/runtime-files.sha256")
    role_paths = dict(line.split("\t", 1) for line in
                      (preparation / "after/runtime-paths.tsv").read_text().splitlines())
    require(set(role_paths) == set(ROLES) and len(runtime_hashes) == len(ROLES),
            "Incomplete preparation runtime path manifest")
    for role, expected in expected_roles.items():
        require(role_paths[role] == expected["path"]
                and runtime_hashes.get(expected["path"]) == expected["sha256"],
                "Preparation role paths/hashes disagree")
    java_entries = [name for name in jdk if name.endswith("/bin/java")]
    jvm_entries = [name for name in jdk if Path(name).name == "libjvm.so"]
    require(len(java_entries) == len(jvm_entries) == 1, "Ambiguous preparation Java/libjvm manifest")
    expected_java, expected_jvm = map(regular, (java_entries[0], jvm_entries[0]))
    expected_home = expected_java.parent.parent
    java_home = (smoke / "java-home.txt").read_text().strip()
    executable = (smoke / "java-executable.txt").read_text().strip()
    require(Path(java_home).is_absolute() and Path(executable).is_absolute()
            and regular(Path(java_home) / "bin/java") == expected_java
            and Path(java_home).resolve(strict=True) == expected_home
            and regular(executable) == expected_java, "Actual JVM home/executable differs from prepared JDK")
    require((smoke / "java-executable.sha256").read_text().strip() == jdk[java_entries[0]]
            and digest(expected_java) == jdk[java_entries[0]], "Actual Java executable SHA256 differs")
    maps = mapped_files(smoke / "jvm-maps.txt")
    jdk_mapped, jvms, launchers = {}, set(), set()
    mapped_roles = {role: set() for role in ROLES}
    native_paths = []
    jdk_library_names = {Path(name).name for name in jdk if ".so" in Path(name).name}
    for name in maps:
        path = Path(name)
        if path.name.startswith("libduckdb_java"):
            native_paths.append(name)
            continue  # JVM exit may delete its extracted JNI file; its in-process hash is retained separately.
        is_jdk = (path.is_relative_to(Path(java_home)) or path.is_relative_to(expected_home)
                  or path.name in jdk_library_names)
        roles = [role for role, pattern in PATTERNS.items() if re.fullmatch(pattern, path.name)]
        if is_jdk or roles or name == executable:
            resolved = regular(path)
            if is_jdk or name == executable:
                require(str(resolved) in jdk and digest(resolved) == jdk[str(resolved)],
                        "Actual mapped JDK file differs or is outside preparation manifest")
                jdk_mapped[str(resolved)] = jdk[str(resolved)]
            if path.name == "libjvm.so":
                require(resolved == expected_jvm, "Alternative mapped libjvm")
                jvms.add(resolved)
            if name == executable:
                launchers.add(resolved)
            for role in roles:
                expected = expected_roles[role]
                require(resolved == regular(expected["path"]) and digest(resolved) == expected["sha256"],
                        "Alternative or changed mapped native runtime: " + role)
                mapped_roles[role].add(resolved)
    require(jvms == {expected_jvm} and launchers == {expected_java}, "Missing actual Java executable/libjvm mapping")
    require(len(native_paths) == 1, "Missing or ambiguous actual JNI mapping")
    native = json.loads((smoke / "loaded-native.json").read_text())
    native_sha = digest(smoke.parent / "libduckdb_java.so_linux_amd64")
    require(native.get("sha256") == native_sha and native.get("expected_sha256") == native_sha
            and native.get("mapped_basename") == Path(native_paths[0]).name,
            "Actual mapped JNI evidence differs from selected input")
    roles = {}
    for role in ROLES:
        values, expected = mapped_roles[role], expected_roles[role]
        require(len(values) <= 1 and (values or role not in MANDATORY),
                "Missing or ambiguous mandatory mapped runtime: " + role)
        roles[role] = ({"status": "mapped", "path": str(next(iter(values))), "sha256": expected["sha256"]}
                       if values else {"status": "unmapped", "expected_path": expected["path"],
                                       "expected_sha256": expected["sha256"]})
    libstdcxx = json.loads((smoke / "libstdcxx-runtime.json").read_text())
    require(libstdcxx.get("sha256") == expected_roles["libstdcxx"]["sha256"]
            and libstdcxx.get("mapped_basename") == Path(expected_roles["libstdcxx"]["path"]).name,
            "Legacy mapped libstdc++ proof differs from preparation")
    return {"ok": True, "java_home": str(expected_home),
            "java_executable": {"path": str(expected_java), "sha256": jdk[java_entries[0]]},
            "libjvm": {"path": str(expected_jvm), "sha256": jdk[jvm_entries[0]]},
            "jdk_mapped_files": [{"path": name, "sha256": value} for name, value in sorted(jdk_mapped.items())],
            "jni": {"mapped_path": native_paths[0], "sha256": native_sha}, "runtime_roles": roles,
            "scope": "Actual main native-smoke JVM snapshot; unmapped optional roles are not claimed loaded"}


def main():
    """Write new exact-image verification evidence only after every identity check passes."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--preparation", type=Path, required=True)
    parser.add_argument("--smoke", type=Path, required=True)
    args = parser.parse_args()
    result = verify(args.preparation, args.smoke)
    with (args.smoke / "image-runtime-verified.json").open("x") as output:
        json.dump(result, output, indent=2)
        output.write("\n")


if __name__ == "__main__":
    main()
