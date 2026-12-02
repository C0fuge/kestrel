"""Synthetic image/runtime evidence gates; never execute Java, Docker or downloaded files."""

import hashlib
import importlib.util
import json
from pathlib import Path
import shutil
import tempfile
import unittest

SPEC = importlib.util.spec_from_file_location("image_runtime", Path(__file__).with_name("native-image-runtime.py"))
RUNTIME = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(RUNTIME)


def sha(path):
    return hashlib.sha256(path.read_bytes()).hexdigest()


class RuntimeIdentityTest(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        self.preparation = self.root / "preparation"
        self.after = self.preparation / "after"
        self.after.mkdir(parents=True)
        self.smoke = self.root / "gcc/smoke"
        self.smoke.mkdir(parents=True)
        self.home = self.root / "jdk"
        self.jdk = {}
        for name in ("bin/java", "lib/server/libjvm.so", "lib/libjava.so", "lib/modules"):
            path = self.home / name
            path.parent.mkdir(parents=True, exist_ok=True)
            path.write_bytes(("fixture jdk " + name).encode())
            self.jdk[str(path)] = sha(path)
        self.java = self.home / "bin/java"
        self.jvm = self.home / "lib/server/libjvm.so"
        self.roles = {}
        names = {"libc": "libc.so.6", "libstdcxx": "libstdc++.so.6.0.33",
                 "loader": "ld-linux-x86-64.so.2", "libgcc": "libgcc_s.so.1",
                 "libm": "libm.so.6", "libdl": "libdl.so.2", "libpthread": "libpthread.so.0"}
        for role, name in names.items():
            path = self.root / "system" / name
            path.parent.mkdir(exist_ok=True)
            path.write_bytes(("fixture native " + role).encode())
            self.roles[role] = {"path": str(path), "sha256": sha(path)}
        self.native = self.root / "extracted/libduckdb_java_test.so"
        self.native.parent.mkdir()
        self.native.write_bytes(b"fixture selected JNI")
        self.selected = self.smoke.parent / "libduckdb_java.so_linux_amd64"
        shutil.copyfile(self.native, self.selected)
        self.write_json(self.smoke / "loaded-native.json", {
            "sha256": sha(self.native), "expected_sha256": sha(self.native),
            "mapped_basename": self.native.name})
        self.write_json(self.smoke / "libstdcxx-runtime.json", {
            "sha256": self.roles["libstdcxx"]["sha256"],
            "mapped_basename": Path(self.roles["libstdcxx"]["path"]).name})
        (self.smoke / "java-home.txt").write_text(str(self.home) + "\n")
        (self.smoke / "java-executable.txt").write_text(str(self.java) + "\n")
        (self.smoke / "java-executable.sha256").write_text(sha(self.java) + "\n")
        (self.after / "jdk-files.sha256").write_text("".join(f"{value}  {path}\n" for path, value in self.jdk.items()))
        (self.after / "jdk-links.tsv").write_text("")
        (self.after / "runtime-files.sha256").write_text("".join(
            f"{item['sha256']}  {item['path']}\n" for item in self.roles.values()))
        (self.after / "runtime-paths.tsv").write_text("".join(
            f"{role}\t{item['path']}\n" for role, item in self.roles.items()))
        self.proof = {"ok": True, "runtime_roles": self.roles,
                      "runtime_manifest_sha256": {name: sha(self.after / name) for name in RUNTIME.MANIFESTS}}
        self.write_json(self.preparation / "invariants-verified.json", self.proof)
        self.maps = list(self.jdk) + [self.roles[role]["path"] for role in RUNTIME.MANDATORY] + [str(self.native)]
        self.save_maps()

    @staticmethod
    def write_json(path, value):
        path.write_text(json.dumps(value))

    def save_maps(self):
        # Duplicate segments of the same file are normal; anonymous mappings are not library proof.
        lines = [f"{index+1:08x}-{index+2:08x} r-xp 00000000 00:01 123 {path}\n"
                 for index, path in enumerate(self.maps + self.maps[:2])]
        (self.smoke / "jvm-maps.txt").write_text("".join(lines) + "10000000-10001000 rw-p 00000000 00:00 0 [heap]\n")

    def verify(self):
        return RUNTIME.verify(self.preparation, self.smoke)

    def test_exact_runtime_and_unmapped_glibc_stubs_pass_after_jni_extraction_deleted(self):
        self.native.unlink()
        result = self.verify()
        self.assertTrue(result["ok"])
        self.assertEqual(4, len(result["jdk_mapped_files"]))
        self.assertEqual("unmapped", result["runtime_roles"]["libdl"]["status"])
        self.assertEqual("unmapped", result["runtime_roles"]["libpthread"]["status"])
        self.assertNotIn("sha256", result["runtime_roles"]["libdl"])
        self.assertEqual(str(self.jvm), result["libjvm"]["path"])

    def test_optional_roles_when_actually_mapped_are_hashed(self):
        self.maps += [self.roles[name]["path"] for name in ("libdl", "libpthread")]
        self.save_maps()
        result = self.verify()
        self.assertEqual("mapped", result["runtime_roles"]["libdl"]["status"])
        self.assertEqual(self.roles["libpthread"]["sha256"], result["runtime_roles"]["libpthread"]["sha256"])

    def test_missing_jni_mapping_refused(self):
        self.maps.remove(str(self.native)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "JNI mapping"):
            self.verify()

    def test_duplicate_jni_mapping_refused_even_when_one_hash_matches(self):
        self.maps.append(str(self.native.with_name("libduckdb_java_other.so"))); self.save_maps()
        with self.assertRaisesRegex(ValueError, "JNI mapping"):
            self.verify()

    def test_jni_hash_evidence_must_match_selected_bytes(self):
        self.selected.write_bytes(b"different native")
        with self.assertRaisesRegex(ValueError, "JNI evidence"):
            self.verify()

    def test_jni_basename_must_identify_the_mapped_object(self):
        value = json.loads((self.smoke / "loaded-native.json").read_text())
        value["mapped_basename"] = "libduckdb_java_other.so"
        self.write_json(self.smoke / "loaded-native.json", value)
        with self.assertRaisesRegex(ValueError, "JNI evidence"):
            self.verify()

    def test_wrong_live_java_executable_hash_refused(self):
        (self.smoke / "java-executable.sha256").write_text("0" * 64)
        with self.assertRaisesRegex(ValueError, "Java executable SHA"):
            self.verify()

    def test_different_java_launcher_outside_prepared_jdk_refused(self):
        alternative = self.root / "other-java"
        shutil.copyfile(self.java, alternative)
        (self.smoke / "java-executable.txt").write_text(str(alternative))
        with self.assertRaisesRegex(ValueError, "home/executable"):
            self.verify()

    def test_different_java_home_refused(self):
        other = self.root / "different-jdk"
        (other / "bin").mkdir(parents=True)
        shutil.copyfile(self.java, other / "bin/java")
        (self.smoke / "java-home.txt").write_text(str(other))
        with self.assertRaisesRegex(ValueError, "home/executable"):
            self.verify()

    def test_absent_java_executable_mapping_refused(self):
        self.maps.remove(str(self.java)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "Java executable/libjvm"):
            self.verify()

    def test_absent_libjvm_mapping_refused(self):
        self.maps.remove(str(self.jvm)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "Java executable/libjvm"):
            self.verify()

    def test_alternative_libjvm_path_refused_even_with_equal_bytes(self):
        other = self.root / "other/libjvm.so"
        other.parent.mkdir(); shutil.copyfile(self.jvm, other)
        self.maps.append(str(other)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "JDK file|libjvm"):
            self.verify()

    def test_mapped_jdk_module_bytes_must_match_manifest(self):
        (self.home / "lib/modules").write_bytes(b"drift")
        with self.assertRaisesRegex(ValueError, "JDK file"):
            self.verify()

    def test_new_unmanifested_jdk_mapping_refused(self):
        other = self.home / "lib/extra-data"
        other.write_bytes(b"unmanifested")
        self.maps.append(str(other)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "JDK file"):
            self.verify()

    def test_every_mandatory_native_role_must_be_actually_mapped(self):
        original = list(self.maps)
        for role in RUNTIME.MANDATORY:
            with self.subTest(role=role):
                self.maps = [path for path in original if path != self.roles[role]["path"]]
                self.save_maps()
                with self.assertRaisesRegex(ValueError, "mandatory mapped runtime"):
                    self.verify()

    def test_alternative_runtime_path_refused_even_if_byte_identical(self):
        original = Path(self.roles["libc"]["path"])
        alternate = self.root / "alternative" / original.name
        alternate.parent.mkdir(); shutil.copyfile(original, alternate)
        self.maps.append(str(alternate)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "Alternative or changed mapped native"):
            self.verify()

    def test_changed_mapped_optional_runtime_refused(self):
        optional = Path(self.roles["libdl"]["path"])
        optional.write_bytes(b"modified")
        self.maps.append(str(optional)); self.save_maps()
        with self.assertRaisesRegex(ValueError, "changed mapped native"):
            self.verify()

    def test_legacy_libstdcxx_hash_must_match_preparation_not_only_other_variants(self):
        self.write_json(self.smoke / "libstdcxx-runtime.json", {"sha256": "0" * 64})
        with self.assertRaisesRegex(ValueError, "Legacy mapped"):
            self.verify()

    def test_manifest_bytes_are_bound_to_preparation_proof(self):
        with (self.after / "jdk-files.sha256").open("a") as output:
            output.write("0" * 64 + "  /different/java\n")
        with self.assertRaisesRegex(ValueError, "manifest differs"):
            self.verify()

    def test_deleted_persistent_mapping_is_not_relabelled_valid(self):
        self.maps[-1] += " (deleted)"; self.save_maps()
        with self.assertRaisesRegex(ValueError, "Deleted"):
            self.verify()

    def test_changed_java_file_cannot_reuse_old_live_hash(self):
        self.java.write_bytes(b"replaced")
        with self.assertRaisesRegex(ValueError, "Java executable SHA"):
            self.verify()

    def test_malformed_maps_refused(self):
        (self.smoke / "jvm-maps.txt").write_text(str(self.jvm))
        with self.assertRaisesRegex(ValueError, "Malformed"):
            self.verify()


if __name__ == "__main__":
    unittest.main()
