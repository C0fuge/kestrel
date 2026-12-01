"""Exercise missing, damaged, partial, skipped, and failing CI test evidence."""

import contextlib
import hashlib
import io
import json
from pathlib import Path
import runpy
import tempfile
import unittest


REPORT = runpy.run_path(str(Path(__file__).with_name("test-report.py")))


def fixture(root, module="sample", text=None):
    """Write one actual Surefire-style report and return its path."""
    path = root / module / "target/surefire-reports/TEST-Sample.xml"
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(text or '<testsuite tests="3" failures="0" errors="0" skipped="1">'
                    '<testcase name="one"/><testcase name="two"/>'
                    '<testcase name="notRun"><skipped/></testcase></testsuite>', encoding="utf-8")
    return path


class TestReportTest(unittest.TestCase):
    """Check reporting decisions rather than reproducing the XML parser."""

    def test_missing_and_zero_tests_cannot_pass_even_after_successful_build(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            result = REPORT["summarize"](root, "success")
            self.assertEqual(("incomplete", "missing"), (result["status"], result["report_status"]))
            fixture(root, text='<testsuite tests="0" failures="0" errors="0" skipped="0"/>')
            result = REPORT["summarize"](root, "success")
            self.assertEqual(("incomplete", "empty"), (result["status"], result["report_status"]))

    def test_skipped_counts_are_not_successes_and_all_skipped_is_incomplete(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture(root)
            result = REPORT["summarize"](root, "success", "fast", "sample", "Sample*")
            self.assertEqual("passed", result["status"])
            self.assertEqual({"tests": 3, "passed": 2, "failures": 0, "errors": 0, "skipped": 1}, result["totals"])
            self.assertEqual("Sample*", result["scope"]["test_pattern"])
            fixture(root, text='<testsuite tests="2" failures="0" errors="0" skipped="2">'
                    '<testcase name="a"><skipped/></testcase><testcase name="b"><skipped/></testcase></testsuite>')
            result = REPORT["summarize"](root, "success")
            self.assertEqual(("incomplete", "all_skipped"), (result["status"], result["report_status"]))

    def test_failed_build_with_valid_partial_reports_does_not_pass(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture(root)
            for outcome in ("failure", "skipped", "unknown", "cancelled"):
                with self.subTest(outcome=outcome):
                    result = REPORT["summarize"](root, outcome)
                    self.assertNotEqual("passed", result["status"])
                    self.assertEqual("passed", result["report_status"])

    def test_failure_and_error_names_survive_multiple_module_aggregation(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture(root, "good")
            fixture(root, "bad", '<testsuite tests="2" failures="1" errors="1" skipped="0">'
                    '<testcase classname="Broken" name="fails"><failure/></testcase>'
                    '<testcase classname="Broken" name="errors"><error/></testcase></testsuite>')
            result = REPORT["summarize"](root, "success")
            self.assertEqual(("failed", "failed"), (result["status"], result["report_status"]))
            self.assertEqual(5, result["totals"]["tests"])
            self.assertEqual(["failure", "error"], [case["outcome"] for case in result["failed_tests"]])
            self.assertIn("Broken#fails", REPORT["markdown"](result))

    def test_malformed_xml_and_invalid_counters_retain_other_observations(self):
        invalid = ['<testsuite', '<testsuite tests="1" failures="0" errors="0"/>',
                   '<testsuite tests="-1" failures="0" errors="0" skipped="0"/>',
                   '<testsuite tests="1" failures="1" errors="1" skipped="0"/>',
                   '<testsuite tests="1" failures="0" errors="0" skipped="0"/>',
                   '<something tests="1" failures="0" errors="0" skipped="0"/>']
        for text in invalid:
            with self.subTest(text=text), tempfile.TemporaryDirectory() as directory:
                root = Path(directory)
                fixture(root, "good")
                fixture(root, "bad", text)
                result = REPORT["summarize"](root, "success")
                self.assertEqual(("incomplete", "malformed"), (result["status"], result["report_status"]))
                self.assertEqual(3, result["totals"]["tests"])
                self.assertEqual("bad/target/surefire-reports/TEST-Sample.xml", result["invalid_reports"][0]["path"])
                self.assertEqual(2, len(result["raw_reports"]["surefire"]))

    def test_nested_suite_aggregate_is_not_counted_twice(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            fixture(root, text='<testsuites tests="2"><testsuite tests="2" failures="0" errors="0" skipped="0">'
                    '<testsuite tests="2" failures="0" errors="0" skipped="0">'
                    '<testcase name="a"/><testcase name="b"/></testsuite></testsuite></testsuites>')
            result = REPORT["summarize"](root, "success")
            self.assertEqual(2, result["totals"]["tests"])

    def test_raw_inventory_keeps_dumps_and_static_xml_with_hashes(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            path = fixture(root)
            (path.parent / "jvm.dumpstream").write_bytes(b"diagnostic")
            for name in ("checkstyle-result.xml", "spotbugsXml.xml"):
                (root / "sample/target" / name).write_bytes(b"<report/>")
            result = REPORT["summarize"](root, "success")
            self.assertEqual([2, 1, 1], [len(result["raw_reports"][name]) for name in ("surefire", "checkstyle", "spotbugs")])
            dump = next(row for row in result["raw_reports"]["surefire"] if row["path"].endswith("dumpstream"))
            self.assertEqual(hashlib.sha256(b"diagnostic").hexdigest(), dump["sha256"])
            self.assertEqual(10, dump["bytes"])

    def test_cli_writes_both_formats_and_appends_summary_before_failure_exit(self):
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory)
            output = root / "out"
            step_summary = root / "step.md"
            step_summary.write_text("Earlier gate\n", encoding="utf-8")
            with contextlib.redirect_stdout(io.StringIO()):
                code = REPORT["main"](["--root", str(root), "--output", str(output),
                                       "--build-outcome", "failure", "--github-summary", str(step_summary)])
            self.assertEqual(1, code)
            self.assertEqual("missing", json.loads((output / "summary.json").read_text())["report_status"])
            self.assertTrue((output / "summary.md").is_file())
            self.assertTrue(step_summary.read_text().startswith("Earlier gate\n## Test report"))


if __name__ == "__main__":
    unittest.main()
