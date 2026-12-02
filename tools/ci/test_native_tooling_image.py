"""Check preparation invariants and exact resource cleanup with no Docker, package or native execution."""

import copy
import hashlib
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import subprocess
import shlex
import re
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("tooling", Path(__file__).with_name("native-tooling-image.py"))
TOOL = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(TOOL)
INV = TOOL.INVARIANTS


class NativeToolingImageTest(unittest.TestCase):
    """Require immutable old packages/runtime and task-container termination before any reusable archive claim."""

    def proof(self, root):
        """Create complete synthetic package/runtime evidence without executing its named tools."""
        root.mkdir()
        for phase in ("before", "after"):
            folder = root / phase
            folder.mkdir()
            text = "libc6:amd64\t2.39\nlibstdc++6:amd64\t14\n"
            if phase == "after":
                text += "python3\t3.12\npython3-minimal\t3.12\ntime\t1.9\n"
            (folder / "packages.tsv").write_text(text)
            counters = {"cpu.max": "200000 100000", "memory.max": str(2 * 1024**3), "memory.swap.max": "0",
                        "pids.max": "256", "cpu.stat": "usage_usec 1", "memory.current": "1", "memory.peak": "1",
                        "memory.events": "oom 0\noom_kill 0\noom_group_kill 0", "io.stat": ""}
            for name, value in counters.items():
                (folder / ("cgroup-" + name)).write_text(value + "\n")
            for name in INV["RUNTIME_FILES"]:
                if name == "runtime-paths.tsv":
                    content = "".join(role + "\t/public/runtime/" + role + ".so\n" for role in INV["RUNTIME_ROLES"])
                elif name == "runtime-files.sha256":
                    content = "".join(hashlib.sha256(role.encode()).hexdigest() + "  /public/runtime/" + role + ".so\n"
                                      for role in INV["RUNTIME_ROLES"])
                else:
                    content = "" if name == "jdk-links.tsv" else "a" * 64 + "  /public/runtime-file\n"
                (folder / name).write_text(content)
            for name in INV["RUNTIME_ROLES"]:
                (folder / (name + ".elf")).write_text("Class: ELF64\nType: DYN\nMachine: Advanced Micro Devices X86-64\n")
        (root / "apt-plan.log").write_text("Inst python3-minimal (3.12 Ubuntu)\nInst python3 (3.12 Ubuntu)\nInst time (1.9 Ubuntu)\n")
        for name in INV["VERSION_TOOLS"]:
            label = Path(name).name
            (root / (label + ".version-status")).write_text("0\n")
            (root / (label + ".version")).write_text('openjdk version "21.0.12"\n' if label == "java" else "synthetic tool version\n")
        (root / "tool-lookups.status").write_text("0\n")
        (root / "recipe-exit.status").write_text("0\n")
        (root / "last-phase.txt").write_text("complete\n")
        for name in ("prepare.sh", "invariants.py"):
            (root / name).write_bytes((TOOL.HERE / "native-tooling" / name).read_bytes())
        TOOL.BUILD["save"](root / "invariants-verified.json", INV["verify"](root))

    def base(self):
        """Return only the reviewed image identity/config fields needed by the controller."""
        return {"Id": TOOL.BASE_ID, "Os": "linux", "Architecture": "amd64", "RepoDigests": [TOOL.BASE],
                "RootFS": {"Layers": []},
                "Config": {"Entrypoint": ["/usr/local/bin/mvn-entrypoint.sh"], "Cmd": ["mvn"],
                           "Env": ["JAVA_HOME=/opt/java/openjdk", "MAVEN_CONFIG=/root/.m2"], "User": "", "WorkingDir": ""}}

    def archive(self, path, mutation=None, config=None):
        """Write one tiny Docker-save layout, never an actual image or filesystem layer operation."""
        layer = b"synthetic uncompressed layer tar bytes"
        layer_id = "sha256:" + hashlib.sha256(layer).hexdigest()
        blob = json.dumps({"config": config or self.base()["Config"], "rootfs": {"type": "layers", "diff_ids": [layer_id]}}).encode()
        image = {"Id": "sha256:" + hashlib.sha256(blob).hexdigest(), "RootFS": {"Layers": [layer_id]},
                 "Config": config or self.base()["Config"], "Os": "linux", "Architecture": "amd64"}
        manifest = [{"Config": "config.json", "Layers": ["layer/layer.tar"], "RepoTags": ["native-tooling-prepared:synthetic"]}]
        if mutation == "count":
            manifest *= 2
        members = {"manifest.json": json.dumps(manifest).encode(), "config.json": blob, "layer/layer.tar": layer}
        if mutation in ("config", "layer"):
            members["config.json" if mutation == "config" else "layer/layer.tar"] = b"changed bytes"
        if mutation == "escape":
            members["../escape"] = b"bad"
        with tarfile.open(path, "w") as archive:
            for name, data in members.items():
                item = tarfile.TarInfo(name)
                item.size = len(data)
                archive.addfile(item, io.BytesIO(data))
            if mutation == "duplicate":
                item = tarfile.TarInfo("config.json")
                item.size = len(blob)
                archive.addfile(item, io.BytesIO(blob))
            if mutation == "link":
                item = tarfile.TarInfo("linked")
                item.type, item.linkname = tarfile.SYMTYPE, "/outside"
                archive.addfile(item)
            if mutation in ("char-device", "block-device", "fifo"):
                item = tarfile.TarInfo("nonregular")
                item.type = {"char-device": tarfile.CHRTYPE, "block-device": tarfile.BLKTYPE, "fifo": tarfile.FIFOTYPE}[mutation]
                archive.addfile(item)
        return image

    def test_base_and_runtime_config_are_exact(self):
        """A tag/different architecture or preparation command cannot replace the reviewed base runtime."""
        base = self.base()
        TOOL.check_base(base)
        short = copy.deepcopy(base)
        short["RepoDigests"] = [TOOL.BASE.removeprefix("docker.io/library/")]
        TOOL.check_base(short)
        for field, value in (("Id", "sha256:" + "b" * 64), ("Architecture", "arm64"), ("RepoDigests", ["maven:latest"])):
            changed = copy.deepcopy(base)
            changed[field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                TOOL.check_base(changed)
        TOOL.check_config(base["Config"], base["Config"])
        for field in TOOL.CONFIG_FIELDS:
            changed = copy.deepcopy(base["Config"])
            changed[field] = ["/task/prepare.sh"] if field in ("Cmd", "Entrypoint", "Env") else "changed"
            with self.subTest(field=field), self.assertRaises(ValueError):
                TOOL.check_config(changed, base["Config"])
        changes = TOOL.config_changes(base["Config"])
        self.assertIn('CMD ["mvn"]', changes)
        self.assertIn('ENTRYPOINT ["/usr/local/bin/mvn-entrypoint.sh"]', changes)

    def test_omitted_default_strings_match_empty_container_fields_without_coercing_other_values(self):
        """Actual Docker image omission and container empty strings agree only for User and WorkingDir."""
        image = self.base()["Config"]
        image.pop("User")
        image.pop("WorkingDir")
        actual = {**image, "User": "", "WorkingDir": ""}
        preparation = {"Config": {**actual, "Entrypoint": ["/bin/bash"], "Cmd": ["/task-native-tooling/prepare.sh"]},
                       "HostConfig": {"Memory": 2 * 1024**3, "MemorySwap": 2 * 1024**3,
                                      "NanoCpus": 2_000_000_000, "PidsLimit": 256}}
        TOOL.check_config(actual, image)
        TOOL.check_config(image, actual)
        TOOL.check_preparation(preparation, image)
        for field in ("User", "WorkingDir"):
            for value in (None, False, 0, [], {}, "nonempty-drift"):
                with self.subTest(field=field, value=value):
                    mutated = {**actual, field: value}
                    with self.assertRaises(ValueError):
                        TOOL.check_config(mutated, image)
                    with self.assertRaises(ValueError):
                        TOOL.check_config(image, mutated)
                    with self.assertRaises(ValueError):
                        TOOL.check_preparation({**preparation, "Config": {**preparation["Config"], field: value}}, image)
                    with self.assertRaises(ValueError):
                        TOOL.check_preparation(preparation, {**image, field: value})
                    if not isinstance(value, str):
                        with self.assertRaises(ValueError):
                            TOOL.check_config(mutated, mutated)
        for field in ("Env", "Entrypoint", "Cmd"):
            for value in (None, "malformed-string", list(reversed(image["Env"])) if field == "Env" else ["changed"]):
                with self.subTest(field=field, value=value), self.assertRaises(ValueError):
                    TOOL.check_config({**actual, field: value}, image)
        with self.assertRaises(ValueError):
            TOOL.check_preparation({**preparation, "Config": {**preparation["Config"], "Env": list(reversed(image["Env"]))}}, image)

    def test_package_plan_and_runtime_tool_mutations_cannot_pass(self):
        """APT exit zero cannot excuse an old upgrade/removal, runtime mutation or absent preparation tool."""
        for mutation in (None, "upgrade", "remove", "unplanned", "plan-upgrade", "plan-remove", "jdk", "links", "libc", "elf", "tool", "java", "limit", "oom"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "proof"
                self.proof(root)
                if mutation in ("upgrade", "remove", "unplanned"):
                    path = root / "after/packages.tsv"
                    text = path.read_text()
                    if mutation == "upgrade":
                        text = text.replace("2.39", "2.40")
                    elif mutation == "remove":
                        text = text.replace("libc6:amd64\t2.39\n", "")
                    else:
                        text += "unplanned\t1\n"
                    path.write_text(text)
                elif mutation in ("plan-upgrade", "plan-remove"):
                    with (root / "apt-plan.log").open("a") as output:
                        output.write("Inst libc6 [2.39] (2.40 Ubuntu)\n" if mutation == "plan-upgrade" else "Remv libc6 [2.39]\n")
                elif mutation in ("jdk", "links", "libc"):
                    name = {"jdk": "jdk-files.sha256", "links": "jdk-links.tsv", "libc": "runtime-files.sha256"}[mutation]
                    with (root / "after" / name).open("a") as output:
                        output.write("changed\n")
                elif mutation == "elf":
                    (root / "after/libstdcxx.elf").write_text("GROUP ( /some/library.so )\n")
                elif mutation == "tool":
                    (root / "time.version-status").write_text("127\n")
                elif mutation == "java":
                    (root / "java.version").write_text('openjdk version "25.0.1"\n')
                elif mutation == "limit":
                    (root / "before/cgroup-memory.max").write_text("max\n")
                elif mutation == "oom":
                    (root / "after/cgroup-memory.events").write_text("oom 1\noom_kill 1\noom_group_kill 0\n")
                if mutation:
                    with self.assertRaises(ValueError):
                        INV["verify"](root)
                else:
                    self.assertEqual(["python3", "python3-minimal", "time"], INV["verify"](root)["added_packages"])

    def test_complete_runtime_roles_match_recipe_and_reject_missing_or_mutated_dependencies(self):
        """Every named native dependency needs matching path, bytes and ELF evidence in both phases."""
        recipe = (TOOL.HERE / "native-tooling/prepare.sh").read_text()
        line = next(line for line in recipe.splitlines() if line.strip().startswith("for task_spec in "))
        specs = shlex.split(line.split(" in ", 1)[1].removesuffix("; do"))
        self.assertEqual(INV["RUNTIME_ROLES"], tuple(spec.split(":", 1)[0] for spec in specs))
        required = {"libm": "/lib/x86_64-linux-gnu/libm.so.6", "libdl": "/lib/x86_64-linux-gnu/libdl.so.2",
                    "libpthread": "/lib/x86_64-linux-gnu/libpthread.so.0"}
        self.assertEqual(required, {role: path for role, path in (spec.split(":", 1) for spec in specs) if role in required})
        for role in INV["RUNTIME_ROLES"]:
            for mutation in ("missing-role", "missing-elf", "changed-bytes", "changed-path", "invalid-elf"):
                with self.subTest(role=role, mutation=mutation), tempfile.TemporaryDirectory() as directory:
                    root = Path(directory) / "proof"
                    self.proof(root)
                    if mutation == "missing-role":
                        for phase in ("before", "after"):
                            for filename in ("runtime-paths.tsv", "runtime-files.sha256"):
                                path = root / phase / filename
                                path.write_text("".join(line for line in path.read_text().splitlines(keepends=True)
                                                        if "/runtime/" + role + ".so" not in line))
                    elif mutation == "missing-elf":
                        (root / "after" / (role + ".elf")).unlink()
                    elif mutation == "changed-bytes":
                        path = root / "after/runtime-files.sha256"
                        path.write_text(path.read_text().replace(hashlib.sha256(role.encode()).hexdigest(), "b" * 64))
                    elif mutation == "changed-path":
                        path = root / "after/runtime-paths.tsv"
                        path.write_text(path.read_text().replace("/runtime/" + role + ".so", "/runtime/other.so"))
                    else:
                        (root / "after" / (role + ".elf")).write_text("GROUP ( /some/library.so )\n")
                    with self.assertRaises(ValueError):
                        INV["verify"](root)
        for mutation in ("one-hash-row", "duplicate-role", "unknown-role", "hash-path-mismatch"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                root = Path(directory) / "proof"
                self.proof(root)
                for phase in ("before", "after"):
                    if mutation == "one-hash-row":
                        path = root / phase / "runtime-files.sha256"
                        path.write_text(path.read_text().splitlines()[0] + "\n")
                    else:
                        path = root / phase / ("runtime-files.sha256" if mutation == "hash-path-mismatch" else "runtime-paths.tsv")
                        text = path.read_text()
                        text = text.replace("/runtime/libm.so", "/runtime/mismatched.so") if mutation == "hash-path-mismatch" else text.replace("libm\t", "libc\t" if mutation == "duplicate-role" else "unknown\t")
                        path.write_text(text)
                with self.assertRaises(ValueError):
                    INV["verify"](root)

    def test_docker_archive_requires_exact_config_layers_and_safe_unique_outer_paths(self):
        """An archive label cannot replace the actual config/layer byte identities."""
        for mutation in (None, "config", "layer", "count", "escape", "duplicate", "link", "truncate", "char-device", "block-device", "fifo"):
            with self.subTest(mutation=mutation), tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "image.docker.tar"
                image = self.archive(path, mutation)
                if mutation == "truncate":
                    path.write_bytes(path.read_bytes()[:10])
                if mutation:
                    with self.assertRaises((ValueError, tarfile.ReadError)):
                        TOOL.validate_archive(path, image)
                else:
                    result = TOOL.validate_archive(path, image)
                    self.assertEqual("Docker image archive", result["format"])
                    self.assertEqual(TOOL.BUILD["digest"](path), result["sha256"])

    def test_owned_stop_escalates_only_exact_recorded_container_and_rejects_redirects(self):
        """A killed client cannot leave package work running or target an unrelated container."""
        owned = {"nonce": "a" * 32, "name": "native-tooling-" + "a" * 32, "id": "b" * 64}
        state = {"Id": owned["id"], "Name": "/" + owned["name"], "Image": TOOL.BASE_ID,
                 "Config": {"Labels": {"research.native-tooling": owned["nonce"]}}, "State": {"Running": True, "ExitCode": 0}}
        stopped = copy.deepcopy(state)
        stopped["State"]["Running"] = False
        calls = []
        with tempfile.TemporaryDirectory() as directory, mock.patch.object(TOOL, "inspect", side_effect=[state, state, stopped]), \
                mock.patch.object(TOOL, "execute", side_effect=lambda args, *a, **k: calls.append(args)):
            identity, result = TOOL.stopped_container(Path(directory), owned, "test")
            self.assertEqual(owned["id"], identity)
            self.assertFalse(result["State"]["Running"])
        self.assertEqual([["docker", "stop", "--time", "5", owned["id"]],
                          ["docker", "kill", "--signal", "KILL", owned["id"]]], calls)
        for field, value in (("Image", "different"), ("Name", "/unrelated"), ("Id", "c" * 64)):
            changed = copy.deepcopy(state)
            changed[field] = value
            with self.assertRaises(ValueError):
                TOOL.check_owned(changed, owned)

    def test_preparation_success_and_failures_never_commit_running_or_unverified_package_work(self):
        """Synthetic controller attempts preserve stop/cleanup, config restoration and archive gates without Docker."""
        for failure in (None, "base", "create", "timeout", "timeout-cleanup", "budget", "package", "config", "archive"):
            with self.subTest(failure=failure), tempfile.TemporaryDirectory() as directory:
                output = Path(directory)
                base = self.base()
                if failure == "base":
                    base["Id"] = "sha256:" + "e" * 64
                calls = []
                state = None
                prepared_image = None
                clock = [100.0]

                def execute(argv, evidence, label, timeout=30, budget=None):
                    """Simulate only public controller responses and filesystem proof, never its commands."""
                    nonlocal state, prepared_image
                    calls.append(argv)
                    if budget:
                        self.assertLessEqual(budget.timeout(timeout, label), timeout)
                    result = ""
                    if argv[1:3] == ["image", "inspect"]:
                        result = json.dumps(base if argv[-1] == TOOL.BASE else prepared_image)
                    elif argv[1:3] == ["container", "inspect"]:
                        if failure == "timeout-cleanup" and label.startswith("precommit-state"):
                            raise RuntimeError("synthetic stop inspection failure")
                        if state is None:
                            (evidence / (label + ".log")).write_text("Error: No such container: synthetic")
                            raise RuntimeError("synthetic create did not happen")
                        result = json.dumps(state)
                    elif argv[1] == "create":
                        if failure == "create":
                            raise RuntimeError("synthetic original create failure")
                        self.assertNotIn("--privileged", argv)
                        self.assertFalse(any(value in ("-v", "--volume", "--mount") or value.startswith("HOME=") for value in argv))
                        name = argv[argv.index("--name") + 1]
                        nonce = name.removeprefix("native-tooling-")
                        state = {"Id": "b" * 64, "Name": "/" + name, "Image": TOOL.BASE_ID,
                                 "Config": {**copy.deepcopy(base["Config"]), "Entrypoint": ["/bin/bash"],
                                            "Cmd": ["/task-native-tooling/prepare.sh"], "Labels": {"research.native-tooling": nonce}},
                                 "State": {"Running": False, "ExitCode": 0, "OOMKilled": False},
                                 "HostConfig": {"Binds": None, "Memory": 2 * 1024**3, "MemorySwap": 2 * 1024**3,
                                                "NanoCpus": 2_000_000_000, "PidsLimit": 256}}
                    elif argv[1] == "start":
                        if failure in ("timeout", "timeout-cleanup", "budget"):
                            state["State"]["Running"] = True
                            if failure == "budget":
                                clock[0] += 1321
                                budget.expire(label)
                            raise RuntimeError("synthetic preparation timeout")
                        if failure == "package":
                            state["State"]["ExitCode"] = 41
                    elif argv[1] == "stop":
                        state["State"]["Running"] = False
                    elif argv[1] == "cp" and ":" + TOOL.PROOF in argv[2]:
                        self.proof(Path(argv[3]))
                    elif argv[1] == "commit":
                        self.assertFalse(state["State"]["Running"])
                        self.assertEqual(0, state["State"]["ExitCode"])
                        prepared_image = self.archive(output / "template.tar")
                        if failure == "config":
                            prepared_image["Config"] = {**prepared_image["Config"], "Cmd": ["/task/prepare.sh"]}
                    elif argv[1:3] == ["image", "save"]:
                        path = Path(argv[argv.index("--output") + 1])
                        self.archive(path, "layer" if failure == "archive" else None)
                    elif argv[1] == "rm":
                        self.assertFalse(state["State"]["Running"])
                        self.assertEqual(state["Id"], argv[-1])
                    (evidence / (label + ".log")).write_text(result)
                    return result

                with mock.patch.object(TOOL, "execute", side_effect=execute), \
                        mock.patch.object(TOOL.SMOKE["time"], "monotonic", side_effect=lambda: clock[0]):
                    if failure:
                        with self.assertRaises((ValueError, RuntimeError, TimeoutError)) as caught:
                            TOOL.prepare(output)
                        if failure == "timeout-cleanup":
                            self.assertIn("synthetic preparation timeout", str(caught.exception))
                            self.assertTrue((output / "precommit-stop-failure.json").is_file())
                    else:
                        result = TOOL.prepare(output)
                        self.assertTrue(result["ok"])
                        self.assertFalse(result["engine_built"] or result["duckdb_jni_loaded"])
                if failure not in ("base", "create"):
                    self.assertFalse(state["State"]["Running"])
                    self.assertTrue((output / "cleanup-complete.json").is_file())
                if failure in ("base", "create", "timeout", "timeout-cleanup", "budget", "package"):
                    self.assertFalse(any(args[1] == "commit" for args in calls))
                if failure in ("timeout", "timeout-cleanup", "budget"):
                    self.assertTrue(any(args[1] == "stop" for args in calls))
                self.assertFalse(any(args[1] in ("build", "exec") for args in calls))
                if failure != "base":
                    self.assertEqual({"prepare.sh", "invariants.py"}, {path.name for path in (output / "recipe").iterdir()})
                if failure == "budget":
                    self.assertTrue((output / "budget-expired.json").is_file())

    def test_hard_kill_finalizer_retries_owned_cleanup_and_seals_partial_failure(self):
        """A controller killed during APT leaves exact task cleanup and hashes, never a successful image claim."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            TOOL.BUILD["save"](root / "owned-container.json", {"name": "native-tooling-" + "a" * 32, "nonce": "a" * 32})
            (root / "partial.log").write_text("synthetic retained package output")
            calls = []
            with mock.patch.object(TOOL, "retain_and_remove", side_effect=lambda *args: calls.append(args)):
                TOOL.finalize(root)
            self.assertEqual(1, len(calls))
            self.assertEqual("ControllerIncomplete", TOOL.load(root / "failure.json")["error_type"])
            self.assertFalse((root / "result.json").exists())
            for line in (root / "SHA256SUMS").read_text().splitlines():
                digest, name = line.split("  ", 1)
                self.assertEqual(digest, TOOL.BUILD["digest"](root / name))

    def test_recipe_apt_guard_rejects_changes_before_python_is_installed(self):
        """The actual shell dry-run guard agrees with the Python manifest guard without invoking APT."""
        recipe = (TOOL.HERE / "native-tooling/prepare.sh").read_text()
        line = next(line for line in recipe.splitlines() if line.startswith("if grep -Eq"))
        pattern = shlex.split(line)[3]
        for text, reject in (("Inst python3 (3.12 Ubuntu)\n", False),
                             ("Inst libc6 [2.39] (2.40 Ubuntu)\n", True), ("Remv libc6 [2.39]\n", True),
                             ("Inst libexpat1 [2.6.1-2ubuntu0.4] (2.6.1-2ubuntu0.8 Ubuntu:24.04/noble-updates [amd64])\n", True)):
            with tempfile.TemporaryDirectory() as directory:
                path = Path(directory) / "plan"
                path.write_text(text)
                result = subprocess.run(["grep", "-Eq", pattern, str(path)], capture_output=True)
                self.assertEqual(reject, result.returncode == 0)
                if reject:
                    with self.assertRaises(ValueError):
                        INV["planned_additions"](path)
                else:
                    self.assertEqual({"python3"}, INV["planned_additions"](path))
        self.assertNotRegex(recipe, r"(?:^|\s)(?:HOME|home|CODEX_HOME)=")
        self.assertIn("--no-install-recommends --no-upgrade -y python3 time", recipe)

    def test_exact_installed_preferences_and_same_policy_apply_to_simulation_and_install(self):
        """Exact installed versions outrank the base-suite preference in the same policy used for every resolver call."""
        recipe = (TOOL.HERE / "native-tooling/prepare.sh").read_text()
        generation = recipe.split("phase=apt-preferences\n", 1)[1].split("phase=apt-update\n", 1)[0]
        inventory = "libexpat1:amd64\t2.6.1-2ubuntu0.4\nlibc6:amd64\t2.39-0ubuntu8.6\nbase-files\t13ubuntu10.3\nepoch-package\t2:1.0+build~1-3\n"
        wanted = dict(line.split("\t") for line in inventory.splitlines())
        commands = [line for line in recipe.splitlines() if "${task_apt_options[@]}" in line]
        self.assertEqual(3, len(commands))
        # These shell functions record argv only; no APT program is executed.
        mocks = 'apt-cache() { printf "%s\\n" "$@"; }; apt-get() { printf "%s\\n" "$@"; };\n'
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            (root / "before").mkdir()
            (root / "before/packages.tsv").write_text(inventory)
            program = "proof=" + shlex.quote(str(root)) + "\n" + generation + mocks + "\n".join(commands)
            subprocess.run(["bash", "-euo", "pipefail", "-c", program], check=True, capture_output=True)
            actual = {}
            blocks = (root / "installed-versions.pref").read_text().strip().split("\n\n")
            base_policy = dict(line.split(": ", 1) for line in blocks[-1].splitlines())
            self.assertEqual({"Package": "*", "Pin": "release a=noble", "Pin-Priority": "990"}, base_policy)
            for block in blocks[:-1]:
                fields = dict(line.split(": ", 1) for line in block.splitlines())
                self.assertEqual("1001", fields["Pin-Priority"])
                self.assertGreater(int(fields["Pin-Priority"]), int(base_policy["Pin-Priority"]))
                self.assertTrue(fields["Pin"].startswith("version "))
                actual[fields["Package"]] = fields["Pin"].removeprefix("version ")
            self.assertEqual(wanted, actual)
            for filename in ("apt-policy.log", "apt-plan.log", "apt-install.log"):
                argv = (root / filename).read_text().splitlines()
                self.assertEqual(["-o", "Dir::Etc::preferences=" + str(root / "installed-versions.pref")], argv[:2])
            self.assertIn("--simulate", (root / "apt-plan.log").read_text().splitlines())
            self.assertNotIn("--simulate", (root / "apt-install.log").read_text().splitlines())
        for invalid in ("", "broken-row\n", "pkg\t1\npkg\t2\n", "pkg\t*\n", "pkg*\t1\n"):
            with self.subTest(invalid=invalid), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                (root / "before").mkdir()
                (root / "before/packages.tsv").write_text(invalid)
                program = "proof=" + shlex.quote(str(root)) + "\n" + generation
                result = subprocess.run(["bash", "-euo", "pipefail", "-c", program], capture_output=True)
                self.assertNotEqual(0, result.returncode)
        self.assertNotIn("apt-mark", recipe)
        self.assertNotIn("--allow-downgrades", recipe)
        self.assertNotIn("-t noble", recipe)

    def test_finalizer_seals_retained_status_even_if_daemon_cleanup_fails(self):
        """An unavailable daemon cannot turn partial evidence into a reusable image claim."""
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            TOOL.BUILD["save"](root / "owned-container.json", {"nonce": "a" * 32, "name": "native-tooling-" + "a" * 32})
            with mock.patch.object(TOOL, "retain_and_remove", side_effect=RuntimeError("synthetic daemon unavailable")):
                with self.assertRaises(RuntimeError):
                    TOOL.finalize(root)
            self.assertTrue((root / "SHA256SUMS").is_file())
            self.assertTrue((root / "workflow-cleanup-failure.json").is_file())
            self.assertFalse((root / "result.json").exists())


if __name__ == "__main__":
    unittest.main()
