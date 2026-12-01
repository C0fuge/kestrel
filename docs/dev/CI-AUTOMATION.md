# CI without model polling

`tools/ci/ci-run.py` uses Python's standard library and an authenticated `gh` CLI.
It dispatches Dev CI once, observes the recorded run, and saves raw evidence.
Use a new private state file for each distinct request; keep state and output
outside the checkout. The driver requires POSIX file locking.

```bash
python3 tools/ci/ci-run.py start \
  --repo example/project --ref feature-branch --tier fast \
  --modules flight-server --tests 'RelatedTest*,RegressionTest*' \
  --state /tmp/ci-request/state.json --usage-check /path/to/usage_guard.py

python3 tools/ci/ci-run.py watch \
  --state /tmp/ci-request/state.json --output /tmp/ci-results \
  --timeout 3600 --interval 30
```

The optional usage check is a Python script, run with the current interpreter.
Exit zero allows work; any nonzero result, timeout or inability to run it stops
the driver with exit 70. Its path persists in state and `watch` inherits it.
Supplying `--usage-check` while resuming also persists and checks the new guard
before discovery. The guard itself must obtain current account limits and apply
the desired threshold. The driver neither consumes a reset credit nor cancels
an already running GitHub job when it stops.

A UUID is persisted before dispatch and sent as the workflow's `request_id`.
Discovery requires the exact `Dev CI [UUID]` display title, SHA, branch, dispatch
event and a new run ID. Another dispatch on the same branch cannot be adopted.
A lost dispatch receipt is left uncertain: running `start` again with the same
arguments/state only discovers the original request; it never sends it again.
If no matching run exists, investigate the saved request instead of deleting its
state and blindly dispatching again. `watch` can also resume run discovery.

Run ID and attempt are pinned. External reruns are refused; attempt-specific
jobs and log endpoints retain the original attempt. Raw run metadata, paginated
job/artifact metadata, logs ZIP and every available artifact ZIP go beneath
`OUTPUT/RUN_ID/attempt-N/`, with byte counts and SHA256 hashes in `manifest.json`.
GitHub artifact digests are checked when provided. ZIPs stay intact; only the
single size-limited `summary.json` in `ci-test-summary` is read in memory.
Its concise Maven totals are reported separately from the overall CI conclusion:
a later standalone gate can still fail after Maven passes.

Exit zero from `watch` requires a successful workflow, complete evidence
collection and a passing test summary. Missing, expired or malformed evidence
cannot become a successful result. A failed or cancelled run remains failed.
Repeated observation reuses a saved collection after verifying its hashes; it
never overwrites retained bytes. An interrupted or incomplete collection is
preserved. Choose a fresh `--output` directory to collect it again, without
redispatching or rerunning the tests.

The default watch deadline is one hour. Reaching it leaves CI running and state
resumable. There are no scheduled AI calls, automatic reruns, merges or releases.
Use the full tier only for final integration; package/service release gates
remain controlled by the existing workflow.

Run the cheap offline driver regressions with:

```bash
python3 -m unittest discover -s tools/ci -p test_ci_run.py -q
```
