# Automated test evidence

Dev CI writes a compact `target/ci-test-summary/summary.json` and `summary.md` after
the Maven step, on success and failure. Its job summary shows module counts,
passed versus skipped tests, failed test names, and report errors. Read this
summary before opening a full job log.

The existing `surefire-reports` artifact now retains the original XML, text,
dump, and dumpstream files on successful runs too. The `ci-test-summary` artifact
contains the summaries and generated Checkstyle/SpotBugs XML. Reports that were
never generated cannot be uploaded; the JSON inventory records relative paths,
sizes, and SHA-256 values for files that exist. The separate
`standalone-correctness-logs` artifact retains complete server/client logs and
classpath files from the distributed-concurrency and memory-limit checks
(`dc35`, `m39`, `m40`) when generated, including partial logs on failure. It
excludes generated datasets and spill directories. All three artifacts retain thirty days
of evidence, so download them before expiry when preserving benchmark or release
evidence. The normal workflow logs and standalone gate outputs remain separate.

`status` is `passed` only when the selected Maven step succeeded and observed
Surefire reports contain executed successful tests with no reported failures or
errors. Missing reports, zero tests, all-skipped tests, invalid counters, and
malformed XML are explicit non-pass states. `report_status` describes XML alone;
`build_outcome` preserves the Maven outcome even if valid partial XML exists.
Counts describe the observed reports, not a proof that every module, requested
test, or later standalone gate ran. Fast-tier scope is recorded in `scope`;
Checkstyle/SpotBugs remain enforced by the unchanged Maven checks.

Run the cheap reporting regressions without Maven or services:

```bash
python3 -m unittest discover -s tools/ci -p 'test_test_report.py'
```

To summarize a local build, pass its actual Maven outcome:

```bash
python3 tools/ci/test-report.py --root . --output target/ci-test-summary \
  --build-outcome success --tier full
```

The command writes both formats before exiting nonzero for a failed or incomplete
result. It does not execute tests, modify raw reports, or replace the workflow's
existing Maven and standalone gates.
