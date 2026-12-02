"""Exercise model, package and process refusal guards without runtime tools."""
import copy
import importlib.util
import io
import json
from pathlib import Path
import tarfile
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import zipfile

SPEC = importlib.util.spec_from_file_location("prefix_server_proof", Path(__file__).with_name("arrow-prefix-server-proof.py"))
PROOF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROOF)


def jar(path, values):
    """Write a small exact synthetic archive for a byte-inventory guard."""
    with zipfile.ZipFile(path, "w") as archive:
        for name, value in values.items():
            archive.writestr(name, value)


class SourceAndModelGuards(unittest.TestCase):
    """Protect real source copies and exact provided-model boundaries."""

    def test_build_overlay_keeps_real_relative_parent_and_other_arrow_version(self):
        """A writable source copy must resolve its own actual parent, never the metadata-only mount."""
        data = b'<project xmlns="http://maven.apache.org/POM/4.0.0"><modelVersion>4.0.0</modelVersion><parent><groupId>app</groupId><artifactId>parent</artifactId><version>1</version></parent><properties><arrow.version>19.0.0</arrow.version></properties><dependencies><dependency><groupId>org.apache.arrow</groupId><artifactId>flight-core</artifactId><version>${arrow.version}</version></dependency><dependency><groupId>org.apache.arrow</groupId><artifactId>arrow-vector</artifactId><version>${arrow.version}</version></dependency></dependencies></project>'
        root = PROOF.CONSUMER.xml(PROOF.source_overlay(data, "patched"))
        self.assertEqual(root.find(PROOF.CONSUMER.q("parent")).findtext(PROOF.CONSUMER.q("relativePath")), "../pom.xml")
        self.assertEqual(root.find(PROOF.CONSUMER.q("properties")).findtext(PROOF.CONSUMER.q("arrow.version")), "19.0.0")
        deps = root.find(PROOF.CONSUMER.q("dependencies"))
        self.assertEqual(PROOF.CONSUMER.text(deps[0], "groupId"), PROOF.CONSUMER.GROUP)
        self.assertEqual(PROOF.CONSUMER.text(deps[1], "artifactId"), "arrow-vector")

    def test_source_archive_refuses_links_paths_duplicates_and_special_files(self):
        """Tracked source retention cannot traverse links or rewrite a repeated file."""
        for kind in ("escape", "symlink", "duplicate", "fifo"):
            with self.subTest(kind=kind), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                archive = root / "input.tar"
                with tarfile.open(archive, "w") as output:
                    member = tarfile.TarInfo("../escape" if kind == "escape" else "file")
                    if kind == "symlink":
                        member.type, member.linkname = tarfile.SYMTYPE, "outside"
                    elif kind == "fifo":
                        member.type = tarfile.FIFOTYPE
                    else:
                        member.size = 1
                    output.addfile(member, io.BytesIO(b"x") if member.isfile() else None)
                    if kind == "duplicate":
                        output.addfile(member, io.BytesIO(b"y"))
                with self.assertRaises(ValueError):
                    PROOF.extract_source(archive, root / "copy")
                self.assertFalse((root / "escape").exists())

    def test_source_archive_preserves_only_regular_bytes_and_execute_intent(self):
        """Ordinary source bytes and wrapper execute permission remain reproducible."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            archive = root / "input.tar"
            with tarfile.open(archive, "w") as output:
                item = tarfile.TarInfo("module/run.sh")
                item.mode, item.size = 0o775, 3
                output.addfile(item, io.BytesIO(b"abc"))
            actual = PROOF.extract_source(archive, root / "copy")
            self.assertEqual(actual, {"module/run.sh": PROOF.sha_bytes(b"abc")})
            self.assertEqual((root / "copy/module/run.sh").stat().st_mode & 0o777, 0o755)

    def test_provided_model_keeps_native_classifier_and_optional_state(self):
        """Provided scope is newly observed rather than inferred from the runtime manifest."""
        node = {"groupId": "g", "artifactId": "native", "version": "1.2", "type": "jar",
                "scope": "provided", "classifier": "linux-x86_64", "optional": "true"}
        values = PROOF.provided_coordinates({"children": [node]})
        self.assertEqual(list(values), ["g:native:jar:linux-x86_64:1.2"])
        self.assertEqual(next(iter(values.values()))["optional_states"], [True])
        for field, value in (("scope", "runtime"), ("optional", 1), ("version", "LATEST"), ("type", "pom")):
            bad = {**node, field: value}
            with self.subTest(field=field), self.assertRaises(ValueError):
                PROOF.provided_coordinates({"children": [bad]})

    def test_provided_files_must_match_exact_scope_and_filename_coordinate(self):
        """No extra, missing or colliding provided artifact can silently reach the packaged classpath."""
        graph = PROOF.provided_coordinates({"children": [{"groupId": "g", "artifactId": "lib", "version": "1", "scope": "provided"}]})
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            jar(folder / "lib-1.jar", {"x.class": b"x"})
            actual = PROOF.libs_identity(folder, graph)
            self.assertEqual(len(actual), 1)
            jar(folder / "extra.jar", {"x.class": b"x"})
            with self.assertRaises(ValueError):
                PROOF.libs_identity(folder, graph)
            (folder / "extra.jar").unlink()
            collision = {**graph, "other": {**next(iter(graph.values())), "groupId": "another"}}
            with self.assertRaises(ValueError):
                PROOF.libs_identity(folder, collision)

    def test_receipts_require_exact_completed_consumer_run_and_archive(self):
        """A successful unrelated or expired workflow cannot stand in for the reviewed model."""
        reviewed = {"source_run": 7, "source_sha": "a" * 40, "artifact": 8, "artifact_bytes": 9, "artifact_sha256": "b" * 64}
        run = {"id": 7, "head_sha": "a" * 40, "run_attempt": 1, "event": "workflow_dispatch",
               "status": "completed", "conclusion": "success", "path": ".github/workflows/arrow-prefix-consumer-proof.yml"}
        artifact = {"id": 8, "size_in_bytes": 9, "expired": False, "digest": "sha256:" + "b" * 64,
                    "workflow_run": {"id": 7, "head_sha": "a" * 40}}
        PROOF.reviewed_receipts(run, artifact, reviewed)
        for object_name, key, value in (("run", "status", "in_progress"), ("run", "run_attempt", 2),
                                        ("run", "path", "other.yml"), ("artifact", "expired", True),
                                        ("artifact", "digest", "sha256:" + "c" * 64)):
            changed_run, changed_artifact = copy.deepcopy(run), copy.deepcopy(artifact)
            (changed_run if object_name == "run" else changed_artifact)[key] = value
            with self.subTest(field=key), self.assertRaises(ValueError):
                PROOF.reviewed_receipts(changed_run, changed_artifact, reviewed)


class PackageAndRuntimeGuards(unittest.TestCase):
    """Bind actual package bytes and complete external-client outcomes."""

    def test_package_allows_only_outer_exact_provenance_and_own_model(self):
        """Class or service changes cannot hide behind an unrestricted metadata exception."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            own = "META-INF/maven/pro.surpin.arrowflight/arrow-flight-server/pom.xml"
            metadata = "META-INF/maven/org.apache.arrow/flight-core/"
            shared = {"unchanged.class": b"same", "META-INF/services/test": b"service", "native.so": b"native",
                      metadata + "pom.xml": b"original-sdk-pom", metadata + "pom.properties": b"original-sdk-properties"}
            sdks, poms = {}, {"control": b"control-pom", "patched": b"patched-pom"}
            packages = {}
            for role in PROOF.ROLES:
                sdk = {PROOF.BASE.OUTER: role.encode(), PROOF.BASE.PROVENANCE: ("proof-" + role).encode()}
                sdks[role] = root / (role + "-sdk.jar")
                packages[role] = root / (role + ".jar")
                jar(sdks[role], {**sdk, metadata: b"", **{name: data for name, data in shared.items() if name.startswith(metadata)}})
                jar(packages[role], {**shared, **sdk, own: poms[role]})
            result = PROOF.package_equivalence(packages["control"], packages["patched"], sdks, poms)
            self.assertTrue(result["ok"])
            for name in ("unchanged.class", "META-INF/services/test", "native.so"):
                values = {**shared, PROOF.BASE.OUTER: b"patched", PROOF.BASE.PROVENANCE: b"proof-patched", own: poms["patched"]}
                values[name] = b"wrong"
                jar(packages["patched"], values)
                with self.subTest(name=name), self.assertRaises(ValueError):
                    PROOF.package_equivalence(packages["control"], packages["patched"], sdks, poms)

    def test_generated_properties_comments_cannot_change_actual_coordinates(self):
        """Only generated comments may differ; unknown properties and changed GAV remain failures."""
        values = b"groupId=g\nartifactId=a\nversion=1\n"
        self.assertEqual(PROOF.properties(b"# old\n" + values), PROOF.properties(b"# new\n" + values))
        with self.assertRaises(ValueError):
            PROOF.properties(values + b"host=/private\n")
        self.assertNotEqual(PROOF.properties(values), PROOF.properties(values.replace(b"version=1", b"version=2")))

    def test_equal_nested_corruption_in_both_packages_cannot_hide(self):
        """Cross-role equality cannot replace containment of the original selected SDK class bytes."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            own = "META-INF/maven/pro.surpin.arrowflight/arrow-flight-server/pom.xml"
            nested = "org/apache/arrow/flight/ArrowMessage$HeaderType.class"
            sdks, packages, poms = {}, {}, {}
            for role in PROOF.ROLES:
                core = {PROOF.BASE.OUTER: role.encode(), PROOF.BASE.PROVENANCE: role.encode(), nested: b"original"}
                sdks[role], packages[role], poms[role] = root / (role + "-sdk.jar"), root / (role + ".jar"), role.encode()
                jar(sdks[role], core)
                jar(packages[role], {**core, nested: b"same-wrong-both", own: poms[role]})
            with self.assertRaises(ValueError):
                PROOF.package_equivalence(packages["control"], packages["patched"], sdks, poms)

    def test_exact_focused_xml_reports_require_all16_unskipped_cases(self):
        """Total counts cannot hide a missing required suite or skipped individual case."""
        with tempfile.TemporaryDirectory() as temporary:
            folder = Path(temporary)
            for name, count in PROOF.SUITES.items():
                suite = ET.Element("testsuite", name=PROOF.SUITE_PACKAGES[name], tests=str(count), errors="0", failures="0", skipped="0")
                for method in sorted(PROOF.SUITE_METHODS[name]):
                    ET.SubElement(suite, "testcase", classname=PROOF.SUITE_PACKAGES[name], name=method)
                (folder / ("TEST-" + PROOF.SUITE_PACKAGES[name] + ".xml")).write_bytes(ET.tostring(suite))
            self.assertEqual(sum(row["tests"] for row in PROOF.verify_test_reports(folder).values()), 16)
            target = next(folder.glob("*CompleteAnswerIntegrationTest.xml"))
            suite = ET.fromstring(target.read_bytes())
            case = suite.find("testcase")
            original_name = case.get("name")
            case.set("name", "substitutedMethod")
            target.write_bytes(ET.tostring(suite))
            with self.assertRaises(ValueError):
                PROOF.verify_test_reports(folder)
            case.set("name", original_name)
            ET.SubElement(suite.find("testcase"), "skipped")
            target.write_bytes(ET.tostring(suite))
            with self.assertRaises(ValueError):
                PROOF.verify_test_reports(folder)

    def test_client_inventory_refuses_missing_failed_or_wrong_data_cases(self):
        """A positive summary must still bind every actual external network case."""
        names = ["first", "second"]
        plan = {"role": "patched", "zero_copy": True, "data_manifest_sha256": "a" * 64,
                "server_jar_sha256": "b" * 64, "server_classpath_entries": ["/proof/server.jar"]}
        summary = {"ok": True, **plan, "network_transport_tested": True, "client_allocator_after": 0,
                   "isolated_package_tested": True, "server_integrated": False, "distribution_ready": False,
                   "benchmark_run": False, "case_count": 2, "expected_case_count": 2,
                   "cases": [{"name": name, "ok": True} for name in names],
                   "server_process": {"pid": 11, "start_instant": "fixed", "requested_termination": True,
                       "forced": False, "unrequested_exit": False, "alive_after_cleanup": False,
                       "shutdown_hook_completed": True, "allocator_leak_log_observed": False,
                       "exit_code": 143, "server_jar_sha256": "b" * 64, "server_classpath_entries": ["/proof/server.jar"],
                       "argv": ["java", "-DflightZeroCopyWrites=true", "-cp", "/proof/server.jar", PROOF.MAIN]}}
        self.assertTrue(PROOF.verify_client(summary, plan, names)["ok"])
        for key, value in (("cases", summary["cases"][:1]), ("data_manifest_sha256", "b" * 64),
                           ("client_allocator_after", 1), ("role", "control"), ("zero_copy", False)):
            with self.subTest(field=key), self.assertRaises(ValueError):
                PROOF.verify_client({**summary, key: value}, plan, names)
        for key, value in (("forced", True), ("requested_termination", False), ("exit_code", 137),
                           ("shutdown_hook_completed", False), ("server_classpath_entries", ["/test/classes"])):
            with self.subTest(field=key), self.assertRaises(ValueError):
                PROOF.verify_client({**summary, "server_process": {**summary["server_process"], key: value}}, plan, names)
        with self.assertRaises(ValueError):
            PROOF.verify_client({**summary, "server_process": {**summary["server_process"],
                "argv": ["java", "-DflightZeroCopyWrites=false", "-cp", "/proof/server.jar", PROOF.MAIN]}}, plan, names)

    def test_report_redirect_is_only_an_empty_owned_disposable_target(self):
        """Failed Surefire output must stream into raw without replacing source or existing diagnostic data."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            proof = object.__new__(PROOF.ServerProof)
            proof.output, proof.build_root, proof.nonce = root / "raw", root / "build", "a" * 32
            proof.output.mkdir()
            target = proof.build_root / "patched/flight-server/target/surefire-reports"
            target.mkdir(parents=True)
            proof.redirect_reports()
            self.assertTrue(target.is_symlink())
            self.assertEqual(target.readlink(), Path("/proof/focused-reports"))
            self.assertFalse((proof.output / "focused-reports").is_symlink())
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            proof = object.__new__(PROOF.ServerProof)
            proof.output, proof.build_root, proof.nonce = root / "raw", root / "build", "a" * 32
            proof.output.mkdir()
            target = proof.build_root / "patched/flight-server/target/surefire-reports"
            target.mkdir(parents=True)
            (target / "prior.xml").write_text("preserve")
            with self.assertRaises(ValueError):
                proof.redirect_reports()
            self.assertEqual((target / "prior.xml").read_text(), "preserve")

    def test_critical_provider_binding_rejects_a_common_wrong_or_duplicate_source(self):
        """Expected package class hashes come from the reviewed JAR bytes, not common wrong output."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            a, b = root / "a.jar", root / "b.jar"
            jar(a, {"g/C.class": b"actual"})
            expected = PROOF.provider_class_hashes([a], ["g.C"])
            self.assertEqual(expected["g.C"], PROOF.sha_bytes(b"actual"))
            jar(b, {"g/C.class": b"other"})
            with self.assertRaises(ValueError):
                PROOF.provider_class_hashes([a, b], ["g.C"])
            core = {"groupId": "org.apache.arrow", "artifactId": "flight-core",
                    "sha256": PROOF.CONSUMER.JARS["original"][1]}
            PROOF.selected_core_identity({"core": core}, "original")
            with self.assertRaises(ValueError):
                PROOF.selected_core_identity({"core": {**core, "sha256": "a" * 64}}, "original")

    def test_build_mount_changes_only_reviewed_create_command(self):
        """The disposable build tree must not change runtime/security commands or mount shared state."""
        proof = object.__new__(PROOF.ServerProof)
        proof.pins, proof.build_root = {"image": "maven@sha256:" + "a" * 64}, Path("/task/prefix-server-build-owned")
        command = ["docker", "create", "--cap-drop=ALL", proof.pins["image"], "sh"]
        with patch.object(PROOF.CONSUMER.ConsumerProof, "run", return_value=(0, "")) as parent:
            proof.run("create", command)
            argv = parent.call_args.args[1]
            self.assertIn("/task/prefix-server-build-owned:/build", argv)
            self.assertIn("--cap-drop=ALL", argv)
            proof.run("ordinary", ["docker", "inspect", "id"])
            self.assertEqual(parent.call_args.args[1], ["docker", "inspect", "id"])
        with self.assertRaises(ValueError):
            proof.run("create", ["something", proof.pins["image"]])

    def test_local_runtime_entrypoint_refuses_before_creating_output(self):
        """Python guards never authorize Java/Maven/Docker execution on the laptop."""
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}), patch("sys.argv", ["proof", "--output", "/unused"]):
            with self.assertRaises(SystemExit):
                PROOF.main()


if __name__ == "__main__":
    unittest.main()
