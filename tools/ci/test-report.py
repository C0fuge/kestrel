#!/usr/bin/env python3
"""Summarize observed Surefire results without treating absent evidence as a pass."""

import argparse
import hashlib
import json
from pathlib import Path
import xml.etree.ElementTree as ET


COUNTERS = ("tests", "failures", "errors", "skipped")


def local_name(element):
    """Return an XML element name without its optional namespace."""
    return element.tag.rsplit("}", 1)[-1]


def read_suites(path):
    """Read leaf suites and reject missing, negative, or inconsistent counters."""
    root = ET.parse(path).getroot()
    if local_name(root) not in ("testsuite", "testsuites"):
        raise ValueError("expected testsuite or testsuites root")
    suites = [node for node in root.iter() if local_name(node) == "testsuite"
              and not any(local_name(child) == "testsuite" for child in list(node.iter())[1:])]
    if not suites:
        raise ValueError("no test suites")
    totals = dict.fromkeys(COUNTERS, 0)
    failures = []
    for suite in suites:
        counts = {}
        for key in COUNTERS:
            value = suite.get(key, "")
            if not value.isascii() or not value.isdecimal():
                raise ValueError("missing or invalid " + key + " counter")
            counts[key] = int(value)
        if sum(counts[key] for key in COUNTERS[1:]) > counts["tests"]:
            raise ValueError("outcome counters exceed test count")
        cases = [case for case in suite if local_name(case) == "testcase"]
        observed = {"tests": len(cases), "failures": 0, "errors": 0, "skipped": 0}
        for case in cases:
            outcomes = {local_name(child) for child in case} & {"failure", "error", "skipped"}
            if len(outcomes) > 1:
                raise ValueError("test case has conflicting outcomes")
            for name in outcomes:
                observed[{"failure": "failures", "error": "errors", "skipped": "skipped"}[name]] += 1
        if observed != counts:
            raise ValueError("suite counters do not match test cases")
        for key in COUNTERS:
            totals[key] += counts[key]
        for case in cases:
            for result in case:
                if local_name(result) in ("failure", "error"):
                    failures.append({"class": case.get("classname", suite.get("name", "")),
                                     "test": case.get("name", ""), "outcome": local_name(result)})
    return totals, failures


def inventory(root, patterns):
    """Bind every matching raw report to its relative name, size, and SHA-256."""
    files = sorted({path for pattern in patterns for path in root.glob(pattern) if path.is_file()})
    return [{"path": path.relative_to(root).as_posix(), "bytes": path.stat().st_size,
             "sha256": hashlib.sha256(path.read_bytes()).hexdigest()} for path in files]


def summarize(root, build_outcome="unknown", tier="unknown", modules="", tests=""):
    """Return observed test counts and explicit evidence and build states."""
    root = Path(root)
    totals = dict.fromkeys(COUNTERS, 0)
    by_module, issues, failures = {}, [], []
    raw = {
        "surefire": inventory(root, ("*/target/surefire-reports/**/*",)),
        "checkstyle": inventory(root, ("target/checkstyle*.xml", "*/target/checkstyle*.xml")),
        "spotbugs": inventory(root, ("target/spotbugs*.xml", "*/target/spotbugs*.xml")),
    }
    reports = sorted(root.glob("*/target/surefire-reports/TEST-*.xml"))
    for path in reports:
        relative = path.relative_to(root).as_posix()
        try:
            counts, failed_cases = read_suites(path)
        except (ET.ParseError, ValueError, OSError) as error:
            reason = type(error).__name__ if isinstance(error, OSError) else str(error)
            issues.append({"path": relative, "reason": reason})
            continue
        module = path.relative_to(root).parts[0]
        row = by_module.setdefault(module, dict.fromkeys(COUNTERS, 0))
        for key in COUNTERS:
            row[key] += counts[key]
            totals[key] += counts[key]
        failures.extend(dict(module=module, **case) for case in failed_cases)
    totals["passed"] = totals["tests"] - sum(totals[key] for key in COUNTERS[1:])
    if issues:
        report_status = "malformed"
    elif not reports:
        report_status = "missing"
    elif not totals["tests"]:
        report_status = "empty"
    elif totals["failures"] or totals["errors"]:
        report_status = "failed"
    elif not totals["passed"]:
        report_status = "all_skipped"
    else:
        report_status = "passed"
    if build_outcome == "failure" or report_status == "failed":
        status = "failed"
    elif build_outcome == "success" and report_status == "passed":
        status = "passed"
    else:
        status = "incomplete"
    return {"schema_version": 1, "status": status, "report_status": report_status,
            "build_outcome": build_outcome, "tier": tier,
            "scope": {"modules": modules, "test_pattern": tests,
                      "coverage": "observed reports only; not a completeness assertion"},
            "totals": totals, "modules": by_module, "report_files": len(reports),
            "invalid_reports": issues, "failed_tests": failures, "raw_reports": raw}


def cell(value):
    """Escape report identifiers for a compact Markdown table."""
    return str(value).replace("\n", " ").replace("\r", " ").replace("|", "\\|").replace("`", "'")


def markdown(report):
    """Describe observed results and missing evidence separately from build success."""
    lines = ["## Test report", "",
             "Status: **" + report["status"] + "**; reports: **" + report["report_status"]
             + "**; Maven step: **" + report["build_outcome"] + "**; tier: " + report["tier"] + ".", "",
             "| module | tests | passed | failures | errors | skipped |",
             "|---|---:|---:|---:|---:|---:|---:|"]
    for module, row in sorted(report["modules"].items()):
        passed = row["tests"] - sum(row[key] for key in COUNTERS[1:])
        values = [row["tests"], passed, row["failures"], row["errors"], row["skipped"]]
        lines.append("| " + cell(module) + " | " + " | ".join(map(str, values)) + " |")
    total = report["totals"]
    lines.append("| **total** | " + " | ".join(str(total[key]) for key in
                 ("tests", "passed", "failures", "errors", "skipped")) + " |")
    lines.extend(["", "Counts cover observed valid XML only. Skipped tests are not passed tests; "
                  "missing modules and later standalone gates are not inferred from these counts.", "",
                  "Raw files: " + ", ".join(name + "=" + str(len(files))
                                           for name, files in report["raw_reports"].items()) + "."])
    for issue in report["invalid_reports"][:20]:
        lines.append("- Invalid report `" + cell(issue["path"]) + "`: " + cell(issue["reason"]))
    for case in report["failed_tests"][:20]:
        lines.append("- " + case["outcome"] + ": `" + cell(case["module"] + "/" + case["class"]
                     + "#" + case["test"]) + "`")
    if len(report["invalid_reports"]) > 20 or len(report["failed_tests"]) > 20:
        lines.append("- Remaining entries are retained in summary.json and the raw reports.")
    return "\n".join(lines) + "\n"


def main(argv=None):
    """Write stable machine and human summaries before returning a non-pass status."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=Path("."))
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--build-outcome", choices=("success", "failure", "skipped", "cancelled", "unknown"),
                        default="unknown")
    parser.add_argument("--tier", choices=("fast", "full", "unknown"), default="unknown")
    parser.add_argument("--modules", default="")
    parser.add_argument("--tests", default="")
    parser.add_argument("--github-summary", type=Path)
    args = parser.parse_args(argv)
    report = summarize(args.root, args.build_outcome, args.tier, args.modules, args.tests)
    args.output.mkdir(parents=True, exist_ok=True)
    (args.output / "summary.json").write_text(json.dumps(report, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    text = markdown(report)
    (args.output / "summary.md").write_text(text, encoding="utf-8")
    if args.github_summary:
        with args.github_summary.open("a", encoding="utf-8") as output:
            output.write(text)
    print("test-report: " + report["status"] + "; reports=" + report["report_status"]
          + "; " + json.dumps(report["totals"], sort_keys=True))
    return 0 if report["status"] == "passed" else 1


if __name__ == "__main__":
    raise SystemExit(main())
