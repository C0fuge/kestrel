"""Exercise hosted backend setup decisions with every Docker/sudo command mocked."""

import importlib.util
import json
import os
from pathlib import Path
import subprocess
import tempfile
import unittest
from unittest import mock


SPEC = importlib.util.spec_from_file_location("classic_store", Path(__file__).with_name("native-tooling") / "classic-store.py")
STORE = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(STORE)
HOSTED = {"GITHUB_ACTIONS": "true", "RUNNER_ENVIRONMENT": "github-hosted"}


class ClassicStoreTest(unittest.TestCase):
    """Require empty hosted local storage before any daemon mutation or restart."""

    def simulate(self, root, config=None, **options):
        """Route all external setup commands to a synthetic daemon, never the actual machine."""
        state = {"config": json.dumps(config) if config is not None else None, "restarted": False, "calls": []}

        def fake(argv, **kwargs):
            state["calls"].append(argv)
            code, out = 0, ""
            if argv == ["docker", "context", "show"]:
                out = options.get("context", "default")
            elif argv[:4] == ["docker", "context", "inspect", "default"]:
                out = json.dumps(options.get("endpoint", STORE.SOCKET))
            elif argv[:3] == ["docker", "container", "ls"]:
                out = options.get("containers", "")
            elif argv[:2] == ["docker", "info"]:
                after = state["restarted"] or options.get("already_classic")
                driver = options.get("after_driver", "overlay2") if after else "overlayfs"
                out = json.dumps({"Driver": driver, "DriverStatus": options.get("after_status", []) if after
                                  else [["driver-type", "io.containerd.snapshotter.v1"]],
                                  "ServerVersion": "29.4.2", "OSType": "linux", "Architecture": "x86_64",
                                  "SecurityOptions": options.get("security", ["name=seccomp"])})
            elif argv == ["sudo", "-n", "test", "-e", STORE.DAEMON_CONFIG]:
                code = 0 if state["config"] is not None else 1
            elif argv == ["sudo", "-n", "cat", STORE.DAEMON_CONFIG]:
                out = state["config"]
            elif argv == ["sudo", "-n", "tee", STORE.DAEMON_CONFIG]:
                state["config"] = kwargs["input"]
                out = state["config"]
            elif argv == ["sudo", "-n", "systemctl", "restart", "docker"]:
                state["restarted"] = True
            else:
                raise AssertionError("Unexpected setup command: " + repr(argv))
            return subprocess.CompletedProcess(argv, code, out, "")

        with mock.patch.dict(os.environ, HOSTED, clear=True), mock.patch.object(STORE.sys, "platform", "linux"), \
                mock.patch.object(STORE.os, "geteuid", return_value=1001), \
                mock.patch.object(STORE.subprocess, "run", side_effect=fake):
            STORE.configure(root)
        return state

    def test_wrong_host_root_or_endpoint_env_cannot_execute_commands(self):
        cases = [("local", {}, "linux", 1001), ("self-hosted", {**HOSTED, "RUNNER_ENVIRONMENT": "self-hosted"}, "linux", 1001),
                 ("root", HOSTED, "linux", 0), ("non-linux", HOSTED, "darwin", 1001)]
        cases.extend((name, {**HOSTED, name: value}, "linux", 1001) for name, value in
                     (("DOCKER_HOST", "tcp://example.invalid:2375"), ("DOCKER_CONTEXT", "remote"),
                      ("DOCKER_TLS_VERIFY", "1"), ("DOCKER_CERT_PATH", "/unused/certs")))
        for label, env, platform, uid in cases:
            with self.subTest(case=label), tempfile.TemporaryDirectory() as directory, \
                    mock.patch.dict(os.environ, env, clear=True), mock.patch.object(STORE.sys, "platform", platform), \
                    mock.patch.object(STORE.os, "geteuid", return_value=uid), \
                    mock.patch.object(STORE.subprocess, "run") as execute:
                with self.assertRaises(ValueError):
                    STORE.configure(Path(directory))
                execute.assert_not_called()

    def test_default_context_and_local_socket_are_required_before_sudo(self):
        for options in ({"context": "remote"}, {"endpoint": "tcp://example.invalid:2375"},
                        {"endpoint": "unix:///run/user/1001/docker.sock"}):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with self.assertRaises(ValueError):
                    self.simulate(root, **options)
                commands = [json.loads(line)["argv"] for line in (root / "command-status.jsonl").read_text().splitlines()]
                self.assertFalse(any(argv[0] == "sudo" for argv in commands))

    def test_running_or_stopped_container_refuses_before_config_or_restart(self):
        for label in ("running", "stopped"):
            with self.subTest(state=label), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with self.assertRaisesRegex(ValueError, "existing running or stopped"):
                    self.simulate(root, containers="a" * 64 + "\n")
                commands = [json.loads(line)["argv"] for line in (root / "command-status.jsonl").read_text().splitlines()]
                self.assertFalse(any(argv[0] == "sudo" for argv in commands))
                self.assertIn(["docker", "container", "ls", "--all", "--quiet", "--no-trunc"], commands)

    def test_config_preserves_unrelated_values_and_never_retains_raw_credentials(self):
        config = {"features": {"buildkit": True, "containerd-snapshotter": True}, "log-driver": "local",
                  "proxies": {"http-proxy": "http://example-proxy.invalid"}}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = self.simulate(root, config)
            self.assertTrue(state["restarted"])
            expected = {**config, "features": {"buildkit": True, "containerd-snapshotter": False}}
            self.assertEqual(expected, json.loads(state["config"]))
            status = json.loads((root / "config-status.json").read_text())
            self.assertTrue(status["config_written"] and status["daemon_restarted"])
            self.assertNotEqual(status["before_sha256"], status["after_sha256"])
            retained = "".join(path.read_text() for path in root.iterdir())
            self.assertNotIn("example-proxy.invalid", retained)
            self.assertEqual("overlay2", json.loads((root / "backend-after.json").read_text())["Driver"])

    def test_absent_config_is_created_and_already_classic_config_is_untouched(self):
        with tempfile.TemporaryDirectory() as directory:
            state = self.simulate(Path(directory))
            self.assertEqual({"features": {"containerd-snapshotter": False}}, json.loads(state["config"]))
        config = {"features": {"containerd-snapshotter": False}, "storage-driver": "overlay2"}
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            state = self.simulate(root, config, already_classic=True)
            self.assertFalse(state["restarted"])
            self.assertFalse(any("tee" in argv or "systemctl" in argv for argv in state["calls"]))
            status = json.loads((root / "config-status.json").read_text())
            self.assertEqual(status["before_sha256"], status["after_sha256"])

    def test_invalid_config_and_rootless_daemon_cannot_be_mutated(self):
        for config, options in (([], {}), ({"features": []}, {}), ({}, {"security": ["name=rootless"]})):
            with self.subTest(config=config, options=options), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with self.assertRaises(ValueError):
                    self.simulate(root, config, **options)
                commands = [json.loads(line)["argv"] for line in (root / "command-status.jsonl").read_text().splitlines()]
                self.assertFalse(any("tee" in argv or "systemctl" in argv for argv in commands))

    def test_nonclassic_or_containerd_postcondition_cannot_pass(self):
        for options in ({"after_driver": "overlayfs"}, {"after_driver": "btrfs"},
                        {"after_status": [["driver-type", "io.containerd.snapshotter.v1"]]}):
            with self.subTest(options=options), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                with self.assertRaisesRegex(ValueError, "did not become classic"):
                    self.simulate(root, {}, **options)
                self.assertTrue((root / "backend-before.json").is_file())
                self.assertTrue((root / "backend-after.json").is_file())


if __name__ == "__main__":
    unittest.main()
