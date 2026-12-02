"""Exercise model, mediation, provider and transport refusal guards without runtime tools."""
import copy
import hashlib
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import xml.etree.ElementTree as ET
import zipfile

HERE = Path(__file__).parent
SPEC = importlib.util.spec_from_file_location("prefix_consumer", HERE / "arrow-prefix-consumer-proof.py")
PROOF = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(PROOF)


def project(dependencies, management=""):
    """Make an original effective SDK model for bounded metadata guards."""
    return (f'<project xmlns="{PROOF.NS}"><modelVersion>4.0.0</modelVersion>'
            '<groupId>org.apache.arrow</groupId><artifactId>flight-core</artifactId><version>19.0.0</version>'
            '<parent><groupId>org.apache.arrow</groupId><artifactId>arrow-flight</artifactId><version>19.0.0</version></parent>'
            '<repositories><repository><id>unused</id></repository></repositories><build><plugins/></build>'
            f'{management}<dependencies>{dependencies}</dependencies></project>').encode()


def dep(version="19.0.0", extra=""):
    """Make one explicit SDK dependency."""
    return ('<dependency><groupId>org.apache.arrow</groupId><artifactId>arrow-vector</artifactId>'
            f'<version>{version}</version>{extra}</dependency>')


def node(group="org.example", artifact="runtime", version="1.0", **extra):
    """Make a selected actual dependency node."""
    return {"groupId": group, "artifactId": artifact, "version": version,
            "type": "jar", "scope": "runtime", **extra}


class ModelGuards(unittest.TestCase):
    """Check consumer metadata, exact coordinate substitution and full runtime mediation keys."""

    def test_freeze_retains_typed_test_optional_exclusions_and_management(self):
        """Keep the consumer contract while dropping project-relative inheritance and executable model sections."""
        extra = ('<type>test-jar</type><classifier>tests</classifier><scope>test</scope><optional>true</optional>'
                 '<exclusions><exclusion><groupId>io.example</groupId><artifactId>*</artifactId></exclusion></exclusions>')
        management = '<dependencyManagement><dependencies>' + dep("19.0.0") + '</dependencies></dependencyManagement>'
        body, contract = PROOF.frozen_consumer(project(dep(extra=extra), management), "control")
        root = PROOF.xml(body)
        self.assertIsNone(root.find(PROOF.q("parent")))
        self.assertIsNone(root.find(PROOF.q("repositories")))
        self.assertIsNone(root.find(PROOF.q("build")))
        self.assertEqual("19.0.0", contract["dependency_management"][0]["version"])
        self.assertEqual("test-jar", contract["dependencies"][0]["type"])
        self.assertEqual("tests", contract["dependencies"][0]["classifier"])
        self.assertEqual("test", contract["dependencies"][0]["scope"])
        self.assertEqual("true", contract["dependencies"][0]["optional"])
        self.assertEqual("*", contract["dependencies"][0]["exclusions"][0]["artifactId"])
        _, patched = PROOF.frozen_consumer(project(dep(extra=extra), management), "patched")
        self.assertEqual(contract, patched)

    def test_unresolved_ranges_mutable_versions_and_system_paths_refuse(self):
        """Do not silently guess effective versions or permit host-bound dependencies."""
        for value in ("${project.version}", "[19,20)", "LATEST", "RELEASE", "19-SNAPSHOT", ""):
            with self.subTest(value=value), self.assertRaises(ValueError):
                PROOF.frozen_consumer(project(dep(value)), "control")
        for extra in ('<systemPath>/tmp/host.jar</systemPath>', '<scope>system</scope>', '<optional>maybe</optional>'):
            with self.subTest(extra=extra), self.assertRaises(ValueError):
                PROOF.frozen_consumer(project(dep(extra=extra)), "control")
        self.assertEqual("1.0.RELEASE", PROOF.literal("1.0.RELEASE", "version"))

    def test_xml_entities_and_duplicate_fields_refuse(self):
        """Reject hostile XML and ambiguous scalar declarations before model derivation."""
        with self.assertRaises(ValueError):
            PROOF.xml(b'<!DOCTYPE project [<!ENTITY x "x">]><project/>')
        with self.assertRaises(ValueError):
            PROOF.frozen_consumer(project(dep(extra="<version>20</version>")), "control")
        with self.assertRaises(ValueError):
            PROOF.frozen_consumer(project(dep()).replace(b"flight-core", b"wrong-core"), "control")

    def test_overlay_changes_only_core_coordinate_and_exclusion_paths(self):
        """Retain the server Arrow version and other dependencies while excluding original core paths."""
        original = (f'<project xmlns="{PROOF.NS}"><parent><groupId>actual</groupId>'
                    '<artifactId>parent</artifactId><version>1</version></parent><properties>'
                    '<arrow.version>19.0.0</arrow.version></properties><dependencies>'
                    '<dependency><groupId>org.apache.arrow</groupId><artifactId>flight-core</artifactId><version>${arrow.version}</version></dependency>'
                    '<dependency><groupId>org.apache.arrow</groupId><artifactId>flight-sql</artifactId><version>${arrow.version}</version></dependency>'
                    '</dependencies></project>').encode()
        root = PROOF.xml(PROOF.server_overlay(original, "patched"))
        self.assertEqual("19.0.0", root.find(PROOF.q("properties") + "/" + PROOF.q("arrow.version")).text)
        dependencies = root.find(PROOF.q("dependencies"))
        self.assertEqual(PROOF.GROUP, PROOF.text(dependencies[0], "groupId"))
        self.assertEqual("flight-sql", PROOF.text(dependencies[1], "artifactId"))
        for item in dependencies:
            exclusion = item.find(PROOF.q("exclusions") + "/" + PROOF.q("exclusion"))
            self.assertEqual("flight-core", PROOF.text(exclusion, "artifactId"))

    def test_actual_tree_retains_native_classifier_scope_and_internal_boundary(self):
        """Represent selected external JARs exactly and never invent reactor binaries."""
        tree = {"children": [node(classifier="linux-x86_64", optional="true"),
                             node("actual", "reactor", "1", scope="compile")]}
        external, internal = PROOF.runtime_coordinates(tree, {("actual", "reactor", "1")})
        self.assertEqual(["org.example:runtime:jar:linux-x86_64:1.0"], list(external))
        self.assertEqual([True], next(iter(external.values()))["optional_states"])
        self.assertEqual(["actual:reactor:jar::1"], list(internal))
        for fields in ({"scope": "test"}, {"type": "test-jar"}, {"optional": 0}, {"optional": 1}, {"version": "[1,2)"}):
            with self.subTest(fields=fields), self.assertRaises(ValueError):
                PROOF.runtime_coordinates({"children": [node(**fields)]}, set())

    def test_equivalence_normalizes_only_selected_core_and_preserves_bytes(self):
        """A different dependency hash, classifier, scope or surviving original remains a refusal."""
        graphs = {}
        for role in PROOF.JARS:
            core = node("org.apache.arrow", "flight-core", "19.0.0") if role == "original" else node(
                PROOF.GROUP, PROOF.ARTIFACT, PROOF.VERSIONS[role])
            graph, _ = PROOF.runtime_coordinates({"children": [core, node()]}, set())
            for value in graph.values():
                value.update(sha256="a" * 64, bytes=20, file="private/ignored.jar")
            graphs[role] = graph
        baseline = PROOF.normalized_graph(graphs["original"], "original")
        self.assertEqual(baseline, PROOF.normalized_graph(graphs["patched"], "patched"))
        changed = copy.deepcopy(graphs["patched"])
        changed["org.example:runtime:jar::1.0"]["sha256"] = "b" * 64
        self.assertNotEqual(baseline, PROOF.normalized_graph(changed, "patched"))
        with self.assertRaises(ValueError):
            PROOF.normalized_graph(graphs["original"], "patched")
        with self.assertRaises(ValueError):
            PROOF.normalized_graph({}, "original")

    def test_descriptor_repository_refuses_coordinate_overwrite(self):
        """Task-local metadata registration cannot replace another artifact identity."""
        with tempfile.TemporaryDirectory() as temporary:
            proof = object.__new__(PROOF.ConsumerProof)
            proof.cache = Path(temporary)
            first = proof.repository_file("actual", "module", "1", "pom", b"real-pom")
            self.assertEqual("pom", first["extension"])
            self.assertFalse(any(proof.cache.rglob("*.jar")))
            with self.assertRaises(ValueError):
                proof.repository_file("actual", "module", "1", "pom", b"other-pom")

    def test_normalized_classpath_order_keeps_core_position(self):
        """A different experimental group must not reorder the selected core among other runtime artifacts."""
        orders = []
        for role in PROOF.JARS:
            core = node("org.apache.arrow", "flight-core", "19.0.0") if role == "original" else node(
                PROOF.GROUP, PROOF.ARTIFACT, PROOF.VERSIONS[role])
            graph, _ = PROOF.runtime_coordinates({"children": [core, node("org.apache.arrow", "flight-sql"),
                                                                 node("org.slf4j", "slf4j-api")]}, set())
            orders.append(["core" if row["artifactId"] in ("flight-core", PROOF.ARTIFACT) else row["artifactId"]
                           for _, row in PROOF.ordered_items(graph)])
        self.assertEqual(orders[0], orders[1])
        self.assertEqual(orders[0], orders[2])

    def test_resolved_pom_snapshot_excludes_settings_and_records_real_bytes(self):
        """Keep actual resolver POM provenance after cleanup without copying credentials or requiring binaries."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            proof = object.__new__(PROOF.ConsumerProof)
            proof.nonce = "a" * 32
            proof.cache, proof.output = root / ("prefix-m2-" + proof.nonce), root / "output"
            proof.cache.mkdir()
            proof.output.mkdir()
            (proof.cache / "module.pom").write_bytes(b"actual descriptor")
            (proof.cache / "settings.xml").write_bytes(b"never copied")
            proof.snapshot_models()
            receipt = json.loads((proof.output / "models/resolved-poms.json").read_text())
            self.assertEqual(1, len(receipt["files"]))
            self.assertEqual(hashlib.sha256(b"actual descriptor").hexdigest(), receipt["files"][0]["sha256"])
            self.assertEqual(b"actual descriptor", (proof.output / "models/resolved-poms/module.pom").read_bytes())
            self.assertFalse(any(proof.output.rglob("settings.xml")))


class EvidenceGuards(unittest.TestCase):
    """Reject mismatched upstream evidence, wrong actual providers and incomplete frame streams."""

    def test_upstream_receipts_require_completed_exact_original_run(self):
        """Do not reuse another SHA, attempt, expired artifact or missing archive digest."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            run = {"id": PROOF.UPSTREAM["run"], "head_sha": PROOF.UPSTREAM["sha"], "run_attempt": 1,
                   "status": "completed", "conclusion": "success", "event": "workflow_dispatch",
                   "path": ".github/workflows/arrow-prefix-proof.yml"}
            artifact = {"id": PROOF.UPSTREAM["artifact"], "expired": False,
                        "size_in_bytes": PROOF.UPSTREAM["archive_bytes"],
                        "digest": "sha256:" + PROOF.UPSTREAM["archive_sha256"],
                        "workflow_run": {"id": run["id"], "head_sha": run["head_sha"]}}
            (root / "run.json").write_text(json.dumps(run))
            (root / "artifact.json").write_text(json.dumps(artifact))
            PROOF.upstream_receipts(root)
            for key, value in (("head_sha", "f" * 40), ("run_attempt", 2), ("conclusion", "failure")):
                bad = dict(run, **{key: value})
                (root / "run.json").write_text(json.dumps(bad))
                with self.assertRaises(ValueError):
                    PROOF.upstream_receipts(root)
            (root / "run.json").write_text(json.dumps(run))
            artifact["digest"] = "sha256:" + "0" * 64
            (root / "artifact.json").write_text(json.dumps(artifact))
            with self.assertRaises(ValueError):
                PROOF.upstream_receipts(root)

    def test_actual_provider_is_unique_and_matches_jvm_location(self):
        """Presence on a selected graph cannot substitute for the JVM's actual class source."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            jar, second, log = root / "runtime.jar", root / "second.jar", root / "classes.log"
            with zipfile.ZipFile(jar, "w") as archive:
                archive.writestr("org/example/Target.class", b"actual")
            line = "[1.2s][info][class,load] org.example.Target source: file:/proof/deps/runtime.jar\n"
            log.write_text(line)
            result = PROOF.verify_providers(log, [jar], {jar: "/proof/deps/runtime.jar"}, ["org.example.Target"])
            self.assertEqual(1, result["org.example.Target"]["resource_count"])
            with zipfile.ZipFile(second, "w") as archive:
                archive.writestr("org/example/Target.class", b"duplicate")
            with self.assertRaises(ValueError):
                PROOF.verify_providers(log, [jar, second], {jar: "/proof/deps/runtime.jar"}, ["org.example.Target"])
            for content in ("", line * 2, line.replace("runtime.jar", "wrong.jar")):
                log.write_text(content)
                with self.assertRaises(ValueError):
                    PROOF.verify_providers(log, [jar], {jar: "/proof/deps/runtime.jar"}, ["org.example.Target"])

    def test_complete_framing_and_positive_append_probe_are_required(self):
        """A positive summary cannot hide truncated frames, missing payloads or fallback append."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            (root / "wires").mkdir()
            (root / "partial").mkdir()
            data = b"\x00\x00\x00\x00\x01x"
            (root / "wires/append-enabled-empty.bin").write_bytes(data)
            expected = {"cases": [{"name": "append-enabled-empty", "category": "append-probe", "wire": True}]}
            row = {**expected["cases"][0], "ok": True, "allocator_after": 0, "wire_complete": True,
                   "wire_sha256": hashlib.sha256(data).hexdigest(), "wire_bytes": len(data), "frame_count": 1,
                   "payload_sha256": [hashlib.sha256(b"x").hexdigest()], "append_returned": True,
                   "target_class": "io.grpc.internal.MessageFramer$BufferChainOutputStream"}
            summary = {"ok": True, "allocator_after": 0, "resource_count": 1,
                       "transport_fast_append_tested": True, "case_count": 1, "wire_case_count": 1, "cases": [row]}
            PROOF.verify_transport(root, summary, expected)
            for key, value in (("append_returned", False), ("ok", False), ("allocator_after", 1),
                               ("frame_count", 2), ("payload_sha256", []), ("wire_bytes", 1)):
                bad = copy.deepcopy(summary)
                bad["cases"][0][key] = value
                with self.subTest(key=key), self.assertRaises(ValueError):
                    PROOF.verify_transport(root, bad, expected)
            (root / "wires/append-enabled-empty.bin").write_bytes(data[:-1])
            bad = copy.deepcopy(summary)
            bad["cases"][0].update(wire_sha256=hashlib.sha256(data[:-1]).hexdigest(), wire_bytes=len(data) - 1)
            with self.assertRaises(ValueError):
                PROOF.verify_transport(root, bad, expected)

    def test_runtime_jar_duplicate_and_escaping_members_refuse(self):
        """Do not confuse large permitted native members with unsafe archive paths or duplicates."""
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "test.jar"
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("../escape", b"x")
            with self.assertRaises(ValueError):
                PROOF.jar_inventory(path)
            with zipfile.ZipFile(path, "w") as archive:
                archive.writestr("same", b"x")
                with self.assertWarns(UserWarning):
                    archive.writestr("same", b"y")
            with self.assertRaises(ValueError):
                PROOF.jar_inventory(path)

    def test_upstream_whole_seal_refuses_omitted_and_changed_members(self):
        """A pinned ZIP container hash cannot substitute for its exact complete inner raw seal."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output = root / "output"
            output.mkdir()
            archive = root / "input.zip"
            for content, seal in ((b"changed", hashlib.sha256(b"original").hexdigest() + "  raw.txt\n"),
                                  (b"original", hashlib.sha256(b"original").hexdigest() + "  omitted.txt\n")):
                with zipfile.ZipFile(archive, "w") as source:
                    source.writestr("raw.txt", content)
                    source.writestr("SHA256SUMS", seal)
                pins = {"archive_bytes": archive.stat().st_size, "archive_sha256": PROOF.BASE.digest(archive), "sealed_files": 1}
                with patch.dict(PROOF.UPSTREAM, pins), self.assertRaises(ValueError):
                    PROOF.verify_upstream(archive, output)
    def test_hosted_runtime_guard_refuses_local_execution(self):
        """Importing or checking guards never authorizes local Java, Maven or Docker execution."""
        with patch.dict("os.environ", {"GITHUB_ACTIONS": "false"}), patch("sys.argv", ["proof", "--output", "/unused"]):
            with self.assertRaisesRegex(SystemExit, "GitHub-hosted"):
                PROOF.main()


class InterruptedModelGuards(unittest.TestCase):
    """Check owned post-cleanup metadata rescue without changing the original sealed attempt."""

    def attempt(self, root):
        """Create an interrupted owned attempt and its isolated POM-only cache fixture."""
        output = root / "proof"
        output.mkdir()
        (output / "commands").mkdir()
        nonce = "a" * 32
        cache = root / ("prefix-m2-" + nonce)
        cache.mkdir()
        (cache / "one.pom").write_bytes(b"first actual POM")
        (cache / "two.pom").write_bytes(b"second actual POM")
        (cache / "settings.xml").write_bytes(b"never copy settings")
        owner = {"nonce": nonce, "intended_container_name": "arrow-prefix-" + nonce,
                 "image": json.loads((PROOF.INPUTS / "pins.json").read_text())["image"]}
        PROOF.BASE.save(output / "owner.json", owner)
        return output, cache, owner

    def bytes(self, folder):
        """Snapshot fixture bytes for unchanged-history assertions."""
        return {str(path.relative_to(folder)): path.read_bytes() for path in folder.rglob("*") if path.is_file()}

    def test_interrupted_cleanup_precedes_separate_capture_and_equal_partial_resume(self):
        """Rescue only exact owned POMs after cleanup while preserving the original seal and completed partial bytes."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output, cache, owner = self.attempt(root)
            events = []
            def cleanup(proof, report_name):
                events.append("cleanup")
                PROOF.BASE.save(proof.output / report_name, {"removed": True, "stopped": True})
            with patch.object(PROOF.BASE.Proof, "cleanup", new=cleanup):
                PROOF.BASE.recover(output)
            original = self.bytes(output)
            sidecar = root / "proof-model-recovery"
            sidecar.mkdir()
            bound = {**owner, "original_output_name": output.name,
                     "original_seal_sha256": PROOF.BASE.digest(output / "SHA256SUMS"),
                     "cache_name": cache.name, "scope": "read-only supplemental POM retention"}
            PROOF.BASE.save(sidecar / "owner.json", bound)
            partial = sidecar / "models/resolved-poms"
            partial.mkdir(parents=True)
            (partial / "one.pom").write_bytes((cache / "one.pom").read_bytes())
            actual_snapshot = PROOF.ConsumerProof.snapshot_models
            def snapshot(proof):
                self.assertEqual(["cleanup"], events)
                self.assertTrue((output / "SHA256SUMS").is_file())
                events.append("capture")
                actual_snapshot(proof)
            with patch.object(PROOF.ConsumerProof, "snapshot_models", new=snapshot):
                PROOF.recover_consumer(output)
            self.assertEqual(original, self.bytes(output))
            self.assertEqual(b"first actual POM", (partial / "one.pom").read_bytes())
            self.assertEqual(b"second actual POM", (partial / "two.pom").read_bytes())
            self.assertFalse(any(sidecar.rglob("settings.xml")))
            receipt = json.loads((sidecar / "consumer-model-recovery.json").read_text())
            self.assertTrue(receipt["metadata_captured"])
            self.assertFalse(receipt["result_ready"])
            self.assertFalse(receipt["runtime_executed"])
            self.assertFalse(receipt["dependency_resolution_performed"])
            PROOF.BASE.recover(sidecar)
            supplemental = self.bytes(sidecar)
            with patch.object(PROOF.ConsumerProof, "snapshot_models", side_effect=AssertionError("must not recapture")):
                PROOF.recover_consumer(output)
            self.assertEqual(supplemental, self.bytes(sidecar))

    def test_normal_completed_snapshot_and_result_are_byte_unchanged(self):
        """A normal sealed model receipt prevents cleanup, cache reads and supplemental work."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            output, cache, owner = self.attempt(root)
            proof = object.__new__(PROOF.ConsumerProof)
            proof.output, proof.cache, proof.nonce = output, cache, owner["nonce"]
            proof.snapshot_models()
            PROOF.BASE.save(output / "result.json", {"ok": True, "consumer_model_ready": False})
            PROOF.BASE.save(output / "finalization.json", {"ok": True})
            PROOF.BASE.seal(output)
            before = self.bytes(output)
            with patch.object(PROOF.BASE.Proof, "cleanup", side_effect=AssertionError("must not cleanup")), \
                    patch.object(PROOF.ConsumerProof, "snapshot_models", side_effect=AssertionError("must not snapshot")):
                PROOF.recover_consumer(output)
            self.assertEqual(before, self.bytes(output))
            self.assertFalse((root / "proof-model-recovery").exists())

    def test_wrong_cache_and_linked_cache_or_sidecar_never_copy_unowned_data(self):
        """Refuse wrong nonce bindings and escaping links without changing the referenced data."""
        for mode in ("wrong-cache", "partial-conflict", "cache-link", "sidecar-link"):
            with self.subTest(mode=mode), tempfile.TemporaryDirectory() as temporary:
                root = Path(temporary)
                output, cache, owner = self.attempt(root)
                unowned = root / "unowned"
                unowned.mkdir()
                (unowned / "private.pom").write_bytes(b"not task metadata")
                before = self.bytes(unowned)
                if mode == "wrong-cache":
                    proof = object.__new__(PROOF.ConsumerProof)
                    proof.output, proof.cache, proof.nonce = output, unowned, owner["nonce"]
                    with self.assertRaisesRegex(ValueError, "exact owned nonce"):
                        proof.snapshot_models()
                elif mode == "partial-conflict":
                    partial = output / "models/resolved-poms"
                    partial.mkdir(parents=True)
                    (partial / "one.pom").write_bytes(b"conflicting earlier bytes")
                    proof = object.__new__(PROOF.ConsumerProof)
                    proof.output, proof.cache, proof.nonce = output, cache, owner["nonce"]
                    with self.assertRaisesRegex(ValueError, "partial model bytes differ"):
                        proof.snapshot_models()
                    self.assertEqual(b"conflicting earlier bytes", (partial / "one.pom").read_bytes())
                    self.assertFalse((output / "models/resolved-poms.json").exists())
                else:
                    PROOF.BASE.save(output / "cleanup.json", {"removed": True, "stopped": True})
                    PROOF.BASE.seal(output)
                    original = self.bytes(output)
                    if mode == "cache-link":
                        cache.rename(root / "retained-task-cache")
                        cache.symlink_to(unowned, target_is_directory=True)
                    else:
                        (root / "proof-model-recovery").symlink_to(unowned, target_is_directory=True)
                    with self.assertRaises(ValueError):
                        PROOF.recover_consumer(output)
                    self.assertEqual(original, self.bytes(output))
                    if mode == "cache-link":
                        sidecar = root / "proof-model-recovery"
                        self.assertTrue((sidecar / "SHA256SUMS").is_file())
                        self.assertFalse(json.loads((sidecar / "consumer-model-recovery.json").read_text())["metadata_captured"])
                        self.assertFalse(any(sidecar.rglob("private.pom")))
                self.assertEqual(before, self.bytes(unowned))


if __name__ == "__main__":
    unittest.main()
