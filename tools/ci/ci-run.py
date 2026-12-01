#!/usr/bin/env python3
"""Dispatch once, resume CI observation, and retain raw results without model polling."""

import argparse
import contextlib
import datetime as dt
import fcntl
import hashlib
import json
from pathlib import Path
import re
import subprocess
import sys
import time
import uuid
import zipfile
from urllib.parse import quote

WORKFLOW = "dev-ci.yml"


class DriverError(RuntimeError):
    """An unsafe or incomplete CI operation."""


class UsageStop(DriverError):
    """A configured external usage check refused further work."""


def utcnow():
    return dt.datetime.now(dt.timezone.utc).isoformat()


def write_json(path, value):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    temporary = path.with_name(path.name + ".tmp")
    temporary.write_text(json.dumps(value, indent=2, sort_keys=True) + "\n")
    temporary.replace(path)


@contextlib.contextmanager
def state_lock(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    with path.with_name(path.name + ".lock").open("a") as lock:
        try:
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            raise DriverError("another driver owns this state file") from exc
        yield


def check_usage(state):
    check = state.get("usage_check")
    if check:
        try:
            result = subprocess.run([sys.executable, check], capture_output=True,
                                    text=True, timeout=30, check=False)
        except (OSError, subprocess.TimeoutExpired) as exc:
            raise UsageStop("usage check unavailable; no further work") from exc
        if result.returncode:
            raise UsageStop(f"usage check refused work (exit {result.returncode})")


class GitHub:
    """Small bounded gh wrapper; never starts an AI session or reruns a workflow."""

    def request(self, path, paginate=False):
        command = ["gh", "api"]
        if paginate:
            command.extend(["--paginate", "--slurp"])
        command.append(path)
        result = subprocess.run(command, capture_output=True, timeout=60, check=False)
        if result.returncode:
            raise DriverError("gh api failed: " + result.stderr.decode(errors="replace")[-1200:])
        try:
            return json.loads(result.stdout)
        except ValueError as exc:
            raise DriverError("gh api returned invalid JSON") from exc

    def dispatch(self, state):
        command = ["gh", "workflow", "run", WORKFLOW, "--repo", state["repo"],
                   "--ref", state["ref"]]
        for key, value in state["inputs"].items():
            command.extend(["-f", f"{key}={value}"])
        result = subprocess.run(command, capture_output=True, timeout=60, check=False)
        if result.returncode:
            raise DriverError("workflow dispatch receipt uncertain: "
                              + result.stderr.decode(errors="replace")[-1200:])

    def download(self, path, destination):
        destination = Path(destination)
        temporary = destination.with_name(destination.name + ".part")
        try:
            with temporary.open("wb") as stream:
                result = subprocess.run(["gh", "api", path], stdout=stream,
                                        stderr=subprocess.PIPE, timeout=180, check=False)
            if result.returncode or not temporary.stat().st_size:
                raise DriverError("raw download failed: "
                                  + result.stderr.decode(errors="replace")[-1200:])
            temporary.replace(destination)
        finally:
            temporary.unlink(missing_ok=True)


def list_runs(gh, state):
    branch = quote(state["ref"], safe="")
    data = gh.request(f"repos/{state['repo']}/actions/workflows/{WORKFLOW}/runs"
                      f"?event=workflow_dispatch&branch={branch}&per_page=100")
    return data["workflow_runs"]


def match_run(state, runs):
    known = set(state["known_run_ids"])
    # The five-second allowance covers API timestamp precision, not an old run.
    cutoff = dt.datetime.fromisoformat(state["created_at"]) - dt.timedelta(seconds=5)
    matches = []
    for run in runs:
        if (run["id"] in known or run.get("head_sha") != state["sha"]
                or run.get("event") != "workflow_dispatch"
                or run.get("head_branch") != state["ref"]
                or run.get("display_title") != f"Dev CI [{state['request_id']}]"):
            continue
        created = dt.datetime.fromisoformat(run["created_at"].replace("Z", "+00:00"))
        if created >= cutoff:
            matches.append(run)
    if len(matches) > 1:
        raise DriverError("ambiguous dispatch: multiple new runs match the exact ref/SHA; "
                          "inspect their inputs; retain this state and do not redispatch")
    return matches[0] if matches else None


def discover(gh, state, state_path, timeout=60, interval=3):
    deadline = time.monotonic() + timeout
    while True:
        check_usage(state)
        run = match_run(state, list_runs(gh, state))
        if run:
            state.update(run_id=run["id"], run_attempt=run["run_attempt"],
                         run_url=run["html_url"], phase="observing")
            write_json(state_path, state)
            return run
        if time.monotonic() >= deadline:
            raise DriverError("dispatch not identified yet; resume with the same state file "
                              "(no second dispatch will be made)")
        time.sleep(min(interval, max(0, deadline - time.monotonic())))


def start(args, gh):
    path = Path(args.state)
    inputs = {"tier": args.tier, "modules": args.modules,
              "tests": args.tests, "package": "false"}
    if path.exists():
        state = json.loads(path.read_text())
        saved_inputs = {key: value for key, value in state["inputs"].items() if key != "request_id"}
        if (state["repo"], state["ref"], saved_inputs) != (args.repo, args.ref, inputs):
            raise DriverError("state already describes another request; choose a new state file")
        if args.usage_check:
            state["usage_check"] = str(Path(args.usage_check).resolve())
            write_json(path, state)
        check_usage(state)
        if state.get("run_id"):
            return state
        discover(gh, state, path, args.discover_timeout)
        return state
    request_id = str(uuid.uuid4())
    inputs["request_id"] = request_id
    state = {"schema_version": 1, "repo": args.repo, "ref": args.ref,
             "request_id": request_id, "inputs": inputs, "usage_check": str(Path(args.usage_check).resolve())
             if args.usage_check else None}
    check_usage(state)
    state["sha"] = gh.request(f"repos/{args.repo}/commits/{quote(args.ref, safe='')}")["sha"]
    if not re.fullmatch(r"[0-9a-f]{40}", state["sha"]):
        raise DriverError("unexpected head SHA")
    state["known_run_ids"] = [run["id"] for run in list_runs(gh, state)]
    state.update(created_at=utcnow(), phase="dispatch_intent")
    # Persist BEFORE the mutation: an uncertain receipt must never cause a duplicate dispatch.
    write_json(path, state)
    check_usage(state)
    try:
        gh.dispatch(state)
    except (DriverError, OSError, subprocess.TimeoutExpired):
        state["phase"] = "dispatch_uncertain"
        write_json(path, state)
        raise
    state["phase"] = "dispatch_requested"
    write_json(path, state)
    discover(gh, state, path, args.discover_timeout)
    return state


def validate_run(state, run):
    if (run.get("id") != state["run_id"] or run.get("head_sha") != state["sha"]
            or run.get("head_branch") != state["ref"]
            or run.get("event") != "workflow_dispatch"
            or run.get("run_attempt") != state["run_attempt"]
            or run.get("display_title") != f"Dev CI [{state['request_id']}]"):
        raise DriverError("run identity no longer matches the recorded dispatch")


def digest(path):
    sha = hashlib.sha256()
    with Path(path).open("rb") as stream:
        for chunk in iter(lambda: stream.read(1024 * 1024), b""):
            sha.update(chunk)
    return sha.hexdigest()


def read_test_summary(path):
    """Read one bounded JSON member in memory; never extract archive paths."""
    with zipfile.ZipFile(path) as archive:
        members = [member for member in archive.infolist()
                   if member.filename.split("/")[-1] == "summary.json"]
        if len(members) != 1 or members[0].file_size > 2 * 1024 * 1024:
            raise DriverError("test summary missing, ambiguous or larger than 2 MiB")
        report = json.loads(archive.read(members[0]))
    if report.get("schema_version") != 1 or report.get("status") not in {
            "passed", "failed", "incomplete"}:
        raise DriverError("unsupported test summary schema/status")
    totals = report.get("totals", {})
    if any(type(totals.get(key)) is not int or totals[key] < 0
           for key in ("tests", "passed", "failures", "errors", "skipped")):
        raise DriverError("invalid test summary totals")
    concise = {key: report.get(key) for key in
               ("status", "report_status", "build_outcome", "tier", "scope", "totals")}
    concise["failed_test_count"] = len(report.get("failed_tests", []))
    concise["invalid_report_count"] = len(report.get("invalid_reports", []))
    return concise


def collect(gh, state, run, output):
    validate_run(state, run)
    folder = Path(output) / str(state["run_id"]) / f"attempt-{state['run_attempt']}"
    if folder.exists() and any(folder.iterdir()):
        manifest_path = folder / "manifest.json"
        summary_path = folder / "summary.json"
        if not manifest_path.exists() or not summary_path.exists():
            raise DriverError("partial collection preserved; choose a fresh --output directory")
        for entry in json.loads(manifest_path.read_text())["files"]:
            if Path(entry["path"]).name != entry["path"]:
                raise DriverError("invalid saved manifest path")
            if digest(folder / entry["path"]) != entry["sha256"]:
                raise DriverError("saved collection changed; refusing to overwrite it")
        previous = json.loads(summary_path.read_text())
        if (previous["run_id"], previous["run_attempt"], previous["head_sha"]) != (
                run["id"], state["run_attempt"], run["head_sha"]):
            raise DriverError("saved collection identity changed")
        return previous
    folder.mkdir(parents=True, exist_ok=True)
    write_json(folder / "run.json", run)
    prefix = f"repos/{state['repo']}/actions/runs/{state['run_id']}"
    errors = []
    artifacts = []
    test_summary = None
    for name in ("jobs", "artifacts"):
        check_usage(state)
        try:
            endpoint = f"{prefix}/attempts/{state['run_attempt']}/jobs" if name == "jobs" else f"{prefix}/artifacts"
            pages = gh.request(f"{endpoint}?per_page=100", paginate=True)
            write_json(folder / f"{name}.json", pages)
            if name == "artifacts":
                artifacts = [artifact for page in pages for artifact in page["artifacts"]]
        except (DriverError, OSError, subprocess.TimeoutExpired) as exc:
            errors.append(f"{name}: {exc}")
    if not artifacts:
        errors.append("no retained artifacts; test report evidence is unavailable")
    downloads = [("logs.zip", f"{prefix}/attempts/{state['run_attempt']}/logs", None, False)]
    for artifact in artifacts:
        if artifact.get("expired"):
            errors.append(f"artifact {artifact['id']} expired")
            continue
        artifact_id = int(artifact["id"])
        downloads.append((f"artifact-{artifact_id}.zip",
                          f"repos/{state['repo']}/actions/artifacts/{artifact_id}/zip",
                          artifact.get("digest"), artifact.get("name") == "ci-test-summary"))
    for name, endpoint, expected, is_test_summary in downloads:
        check_usage(state)
        try:
            gh.download(endpoint, folder / name)
            if expected and expected != "sha256:" + digest(folder / name):
                errors.append(f"{name}: GitHub SHA256 digest mismatch")
            elif is_test_summary:
                if test_summary is not None:
                    raise DriverError("multiple ci-test-summary artifacts")
                test_summary = read_test_summary(folder / name)
        except (DriverError, OSError, ValueError, zipfile.BadZipFile, subprocess.TimeoutExpired) as exc:
            errors.append(f"{name}: {exc}")
    if test_summary is None:
        errors.append("ci-test-summary artifact unavailable or invalid")
    check_usage(state)
    validate_run(state, gh.request(prefix))
    summary = {"run_id": run["id"], "run_attempt": state["run_attempt"], "head_sha": run["head_sha"],
               "url": run["html_url"], "status": run["status"],
               "conclusion": run.get("conclusion"), "collection_complete": not errors,
               "artifact_count": len(artifacts), "errors": errors,
               "maven_summary": test_summary}
    write_json(folder / "summary.json", summary)
    files = [{"path": file.name, "bytes": file.stat().st_size, "sha256": digest(file)}
             for file in sorted(folder.iterdir())
             if file.is_file() and file.name != "manifest.json" and not file.name.endswith(".part")]
    write_json(folder / "manifest.json", {"files": files})
    return summary


def watch(args, gh):
    path = Path(args.state)
    state = json.loads(path.read_text())
    if args.usage_check:
        state["usage_check"] = str(Path(args.usage_check).resolve())
        write_json(path, state)
    deadline = time.monotonic() + args.timeout
    if not state.get("run_id"):
        discover(gh, state, path, min(60, args.timeout))
    while True:
        check_usage(state)
        run = gh.request(f"repos/{state['repo']}/actions/runs/{state['run_id']}")
        validate_run(state, run)
        state.update(last_checked_at=utcnow(), status=run["status"],
                     conclusion=run.get("conclusion"))
        write_json(path, state)
        if run["status"] == "completed":
            summary = collect(gh, state, run, args.output)
            state.update(phase="collected" if summary["collection_complete"] else "collection_incomplete",
                         output=str(Path(args.output).resolve() / str(state["run_id"])
                                    / f"attempt-{state['run_attempt']}"))
            write_json(path, state)
            return summary
        if time.monotonic() >= deadline:
            raise DriverError("watch deadline reached; CI remains running, resume the same state file")
        time.sleep(min(args.interval, max(0, deadline - time.monotonic())))


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    commands = parser.add_subparsers(dest="command", required=True)
    dispatch = commands.add_parser("start", help="dispatch once, then identify the exact run")
    dispatch.add_argument("--repo", required=True)
    dispatch.add_argument("--ref", required=True, help="branch name, without refs/heads/")
    dispatch.add_argument("--tier", choices=("fast", "full"), default="fast")
    dispatch.add_argument("--modules", default="flight-server")
    dispatch.add_argument("--tests", default="")
    dispatch.add_argument("--discover-timeout", type=float, default=60)
    observer = commands.add_parser("watch", help="resume observation and collect terminal results")
    observer.add_argument("--output", required=True)
    observer.add_argument("--timeout", type=float, default=3600)
    observer.add_argument("--interval", type=float, default=30)
    for command in (dispatch, observer):
        command.add_argument("--state", required=True)
        command.add_argument("--usage-check", help="Python script; any nonzero result stops work")
    args = parser.parse_args(argv)
    if args.command == "start" and (not re.fullmatch(r"[\w.-]+/[\w.-]+", args.repo)
                                    or args.ref.startswith("refs/") or not args.ref):
        parser.error("--repo must be owner/name and --ref must be a branch name")
    if args.command == "watch" and (not 0 < args.interval <= 60 or args.timeout <= 0):
        parser.error("--interval must be in (0, 60] and --timeout must be positive")
    if args.command == "start" and args.discover_timeout < 0:
        parser.error("--discover-timeout must be nonnegative")
    try:
        with state_lock(args.state):
            result = start(args, GitHub()) if args.command == "start" else watch(args, GitHub())
        display = result if args.command == "watch" else {
            key: result.get(key) for key in ("run_id", "sha", "run_url", "phase")}
        print(json.dumps(display, sort_keys=True))
        if args.command == "watch":
            return 0 if (result["collection_complete"] and result["conclusion"] == "success"
                         and result["maven_summary"]["status"] == "passed") else 1
        return 0
    except UsageStop as exc:
        print(str(exc), file=sys.stderr)
        return 70
    except (DriverError, OSError, ValueError, KeyError, subprocess.TimeoutExpired) as exc:
        print(str(exc), file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
