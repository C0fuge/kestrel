#!/usr/bin/env python3
"""Validate complete paired samples and retain descriptive, uncensored screening statistics."""
import argparse
import csv
import hashlib
import json
from pathlib import Path
import re
import statistics

LABELS = ("r1-A", "r1-B", "r2-B", "r2-A")
CLIENTS = (1, 8, 32)
ROWS = 400000
CAVEAT = ("Two paired screenings; descriptive B/A ratios only. No significance, promotion or production QPS claim. "
          "Raw maxima depend on sample count. Matched keys equalize counts but do not remove scheduling or survivor-selection effects.")


def integer(value, name):
    """Accept only literal integer sample fields, never missing, fractional or boolean substitutes."""
    if type(value) is int:
        return value
    if not isinstance(value, str) or not re.fullmatch(r"-?[0-9]+", value):
        raise ValueError("Invalid integer field: " + name)
    return int(value)


def boolean(value):
    """Read an explicit raw CSV boolean without coercing arbitrary text."""
    if type(value) is bool:
        return value
    if value in ("true", "1"):
        return True
    if value in ("false", "0"):
        return False
    raise ValueError("Invalid sample boolean")


def signed(value, bits):
    """Reproduce Java's signed fixed-width integer arithmetic."""
    return (value + (1 << (bits - 1))) % (1 << bits) - (1 << (bits - 1))


def java_hash(value):
    """Compute Java String.hashCode for the fixed ASCII workload values."""
    result = 0
    for character in value:
        result = signed(31 * result + ord(character), 32)
    return result


def oracle(client, sequence):
    """Derive query kind, key, exact first value and all-field checksum independently of the client."""
    if client < 0 or sequence < 0:
        raise ValueError("Negative workload identity")
    key = ((client * 100003 + sequence) * 7919) % ROWS
    slot = client + sequence
    kind = 2 if slot % 4 == 3 else (0 if (slot - slot // 4) % 2 == 0 else 1)
    first = min(key, 5000) * (ROWS // 1000) if kind == 2 else key
    if kind == 0:
        price = key * 7 % 100000
        values = (str(key), str(key % 1000), str(price // 10) + "." + str(price % 10), "comment " + str(key))
    else:
        values = (str(first),)
    checksum = 1
    for value in values:
        checksum = signed(31 * checksum + java_hash(value), 64)
    return kind, key, first, checksum


def distribution(values):
    """Use explicit floor(n*p) empirical order statistics, retaining the actual sample count."""
    values = sorted(values)
    if not values:
        raise ValueError("No latency samples")
    return {"queries": len(values), **{name: values[min(int(len(values) * fraction), len(values) - 1)] / 1e6
            for name, fraction in (("p50_ms", .50), ("p95_ms", .95), ("p99_ms", .99), ("max_ms", 1.0))}}


def sample_key(row):
    """Identify the same deterministic workload request within a concurrency step."""
    return tuple(row[name] for name in ("clients", "client", "sequence", "kind", "key"))


def validate_phase(raw, phase):
    """Require every admitted answer, exact independent oracle, timestamps and complete worker prefixes."""
    start, deadline, drain = (integer(phase[name], name) for name in
                              ("admission_start_ns", "admission_deadline_ns", "drain_end_ns"))
    clients = integer(phase["clients"], "clients")
    if (clients <= 0 or not start < deadline <= drain or phase.get("ok") is not True
            or phase.get("workers_terminated") is not True):
        raise ValueError("Invalid phase boundaries")
    measured = boolean(phase["measured"])
    if phase["label"] != ("measure" if measured else "warmup") + "-c" + str(clients):
        raise ValueError("Phase label does not describe its actual workload")
    samples, identities, sequences = [], set(), {}
    fields = ("clients", "client", "sequence", "kind", "key", "start_ns", "end_ns", "elapsed_ns",
              "prepare_ns", "info_ns", "first_batch_ns", "read_ns", "close_ns", "rows", "first",
              "checksum", "expected_checksum", "bytes", "batches")
    for original in raw:
        row = {**original, **{name: integer(original[name], name) for name in fields}}
        if (row["phase"] != phase["label"] or boolean(row["measured"]) != measured
                or row["clients"] != clients or not 0 <= row["client"] < clients
                or not boolean(row["ok"]) or row.get("error") not in ("", None)):
            raise ValueError("Failed or mismatched phase sample")
        if (not start <= row["start_ns"] < deadline or not row["start_ns"] <= row["end_ns"] <= drain
                or row["elapsed_ns"] != row["end_ns"] - row["start_ns"] or row["elapsed_ns"] <= 0
                or any(not 0 <= row[name] <= row["elapsed_ns"] for name in
                       ("prepare_ns", "info_ns", "first_batch_ns", "read_ns", "close_ns"))):
            raise ValueError("Sample timing is outside the actual admission/drain window")
        kind, key, first, checksum = oracle(row["client"], row["sequence"])
        if ((row["kind"], row["key"], row["first"], row["rows"], row["checksum"], row["expected_checksum"])
                != (kind, key, first, 1, checksum, checksum) or row["bytes"] <= 0 or row["batches"] <= 0):
            raise ValueError("Full workload answer oracle differs")
        identity = sample_key(row)
        if identity in identities:
            raise ValueError("Duplicate workload sample")
        identities.add(identity)
        sequences.setdefault(row["client"], []).append(row["sequence"])
        samples.append(row)
    if set(sequences) != set(range(clients)) or any(sorted(items) != list(range(len(items))) for items in sequences.values()):
        raise ValueError("Missing worker or incomplete raw sequence")
    inside = sum(row["end_ns"] <= deadline for row in samples)
    if (integer(phase["admitted"], "admitted") != len(samples)
            or integer(phase["completed_in_window"], "completed_in_window") != inside
            or integer(phase["completed_after_deadline"], "completed_after_deadline") != len(samples) - inside
            or integer(phase["errors"], "errors") != 0):
        raise ValueError("Recorded phase counters do not match complete raw samples")
    requested = integer(phase["requested_seconds"], "requested_seconds")
    if deadline - start != requested * 1000000000:
        raise ValueError("Actual admission window differs from requested duration")
    return samples


def phase_summary(rows, phase):
    """Separate fixed-window completion throughput from complete, uncensored admission/drain statistics."""
    start, deadline, drain = (phase[name] for name in ("admission_start_ns", "admission_deadline_ns", "drain_end_ns"))
    window, wall = (deadline - start) / 1e9, (drain - start) / 1e9
    inside = sum(row["end_ns"] <= deadline for row in rows)
    result = {**distribution([row["elapsed_ns"] for row in rows]), "qps": inside / window,
              "drained_qps": len(rows) / wall, "completed_in_window": inside,
              "completed_after_deadline": len(rows) - inside, "window_seconds": window,
              "admission_to_drain_seconds": wall, "arrow_buffer_bytes": sum(row["bytes"] for row in rows),
              "batches": sum(row["batches"] for row in rows),
              "arrow_buffer_mb_s": sum(row["bytes"] for row in rows) / 1e6 / wall}
    for process in ("server", "client"):
        name = process + "_cpu_ns"
        before, after = integer(phase["cpu_before"][name], name), integer(phase["cpu_after"][name], name)
        if before < 0 or after < before:
            raise ValueError("Invalid per-process CPU boundary")
        result[process + "_cpu_ms_per_query"] = (after - before) / 1e6 / len(rows)
    result["cpu_scope"] = "Admission start through complete drain, divided by all admitted/completed queries; excludes warmup"
    result["query_kinds"] = {}
    for kind in (0, 1, 2):
        selected = [row for row in rows if row["kind"] == kind]
        if not selected:
            raise ValueError("Missing measured query kind")
        result["query_kinds"][str(kind)] = {**distribution([row["elapsed_ns"] for row in selected]),
            "qps": sum(row["end_ns"] <= deadline for row in selected) / window,
            "drained_qps": len(selected) / wall, "sample_fraction": len(selected) / len(rows)}
    return result


def numeric_peaks(path):
    """Retain maxima of reported numeric resource fields without inventing missing metrics or units."""
    peaks, count = {}, 0
    def visit(value, prefix=""):
        if isinstance(value, dict):
            for name, item in value.items():
                visit(item, prefix + ("." if prefix else "") + str(name))
        elif isinstance(value, list):
            for index, item in enumerate(value):
                name = str(item.get("name", index)) if isinstance(item, dict) else str(index)
                visit(item, prefix + "[" + name + "]")
        elif type(value) in (int, float):
            peaks[prefix] = max(peaks.get(prefix, value), value)
        elif isinstance(value, str) and re.fullmatch(r"[0-9]+\s*", value):
            visit(int(value), prefix)
        elif isinstance(value, str) and "\n" in value:
            for line in value.splitlines():
                match = re.fullmatch(r"([A-Za-z_][A-Za-z0-9_.()\[\]-]*):?\s+([0-9]+)(?:\s+(kB))?\s*", line)
                if match:
                    name, amount, unit = match.groups()
                    visit(int(amount), prefix + "." + name + ("_" + unit if unit else ""))
    with path.open() as source:
        for line in source:
            if line.strip():
                visit(json.loads(line))
                count += 1
    if not count:
        raise ValueError("Missing resource samples")
    return {"samples": count, "numeric_maxima": peaks,
            "scope": "Observed numeric fields only; cumulative-counter maxima are not rates and sampled maxima are not kernel peaks"}


def read_trial(folder):
    """Validate both warmup and measured files, retaining source hashes and measured rows separately."""
    summary = json.loads((folder / "screen-summary.json").read_text())
    if any(summary.get(name) != value for name, value in {"ok": True, "clients": list(CLIENTS),
            "warmup_seconds": 20, "seconds": 15, "heavy_every": 4, "workload_rows": ROWS}.items()):
        raise ValueError("Screen profile differs")
    phases = json.loads((folder / "phases.json").read_text())
    expected = [(measured, clients) for clients in CLIENTS for measured in (False, True)]
    if [(boolean(p["measured"]), p["clients"]) for p in phases] != expected:
        raise ValueError("Per-step warmup or concurrency order differs")
    all_rows, measurements, sources = {}, {}, {}
    def digest(path):
        with path.open("rb") as source:
            return hashlib.file_digest(source, "sha256").hexdigest()
    for phase in phases:
        if not re.fullmatch(r"(?:warmup|measure)-c(?:1|8|32)", phase["label"]):
            raise ValueError("Unsafe or unexpected phase label")
        path = folder / ("samples-" + phase["label"] + ".csv")
        with path.open(newline="") as source:
            rows = validate_phase(list(csv.DictReader(source)), phase)
        if phase["requested_seconds"] != (15 if phase["measured"] else 20):
            raise ValueError("Unexpected warmup or measurement duration")
        sources[path.name] = digest(path)
        all_rows[phase["label"]] = rows
        if phase["measured"]:
            measurements[str(phase["clients"])] = phase_summary(rows, phase)
    for name in ("screen-summary.json", "phases.json", "resources.jsonl"):
        sources[name] = digest(folder / name)
    return measurements, all_rows, {"source_sha256": sources, "resources": numeric_peaks(folder / "resources.jsonl")}


def ratio(first, second, metric):
    """Keep undefined zero-denominator ratios explicit rather than manufacturing a value."""
    return second[metric] / first[metric] if first[metric] > 0 else None


def paired_results(measurements, rows):
    """Keep both paired ratios, full and equal-key tails, all kind counts and correctness overlap."""
    result, matched, correctness = {}, {}, []
    metrics = ("qps", "drained_qps", "p50_ms", "p95_ms", "p99_ms", "max_ms",
               "server_cpu_ms_per_query", "client_cpu_ms_per_query", "arrow_buffer_mb_s")
    for clients in CLIENTS:
        key, label = str(clients), "measure-c" + str(clients)
        result[key] = {"aggregate": {}, "query_kinds": {str(kind): {} for kind in range(3)}}
        matched[key] = {}
        for kind in (None, 0, 1, 2):
            target = result[key]["aggregate"] if kind is None else result[key]["query_kinds"][str(kind)]
            for metric in metrics if kind is None else metrics[:6]:
                pairs = []
                for round_number in (1, 2):
                    a, b = measurements[f"r{round_number}-A"][key], measurements[f"r{round_number}-B"][key]
                    if kind is not None:
                        a, b = a["query_kinds"][str(kind)], b["query_kinds"][str(kind)]
                    pairs.append(ratio(a, b, metric))
                target[metric] = {"pairs": pairs, "median": statistics.median(pairs) if all(v is not None for v in pairs) else None}
        for round_number in (1, 2):
            a = {sample_key(row): row for row in rows[f"r{round_number}-A"][label]}
            b = {sample_key(row): row for row in rows[f"r{round_number}-B"][label]}
            overlap = sorted(a.keys() & b.keys())
            if not overlap:
                raise ValueError("No comparable workload overlap")
            for identity in overlap:
                if any(a[identity][name] != b[identity][name] for name in ("rows", "first", "checksum", "expected_checksum")):
                    raise ValueError("Paired answer differs")
            correctness.append({"round": round_number, "clients": clients, "overlapping_answers": len(overlap), "mismatches": 0})
            for kind in (None, 0, 1, 2):
                selected = [identity for identity in overlap if kind is None or a[identity]["kind"] == kind]
                if not selected:
                    raise ValueError("Missing matched query kind")
                da = distribution([a[identity]["elapsed_ns"] for identity in selected])
                db = distribution([b[identity]["elapsed_ns"] for identity in selected])
                item = matched[key].setdefault("aggregate" if kind is None else str(kind), {"pairs": []})
                item["pairs"].append({"round": round_number, "equal_count": len(selected), "A": da, "B": db,
                                      "B_A": {name: ratio(da, db, name) for name in ("p50_ms", "p95_ms", "p99_ms", "max_ms")}})
        for item in matched[key].values():
            item["B_A_median"] = {name: statistics.median(pair["B_A"][name] for pair in item["pairs"])
                                   for name in ("p50_ms", "p95_ms", "p99_ms", "max_ms")}
    return result, matched, correctness


def main():
    """Write new analysis artifacts without modifying any original sample or sealed leaf."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--trial", action="append", required=True)
    parser.add_argument("--output", type=Path, required=True)
    args = parser.parse_args()
    trials = {}
    for value in args.trial:
        label, separator, path = value.partition("=")
        if not separator or label not in LABELS or label in trials:
            parser.error("Require one LABEL=DIR for each fixed trial")
        trials[label] = Path(path)
    if set(trials) != set(LABELS):
        parser.error("Require all four fixed trial labels")
    args.output.mkdir(parents=True, exist_ok=False)
    try:
        measurements, rows, evidence = {}, {}, {}
        for label in LABELS:
            measurements[label], rows[label], evidence[label] = read_trial(trials[label])
        ratios, matched, correctness = paired_results(measurements, rows)
        saturation = {label: {"tested_clients": list(CLIENTS), "completion_qps": [values[str(c)]["qps"] for c in CLIENTS],
                       "highest_observed_qps_clients": max(CLIENTS, key=lambda c: values[str(c)]["qps"]),
                       "scope": "Observed tested-point maximum only; true saturation is not established by three points"}
                      for label, values in measurements.items()}
        documents = {"measurements.json": measurements, "paired-ratios.json": ratios, "matched-tails.json": matched,
                     "correctness.json": correctness, "source-and-resources.json": evidence, "saturation-observations.json": saturation}
        for name, value in documents.items():
            with (args.output / name).open("x") as output:
                json.dump(value, output, indent=2, allow_nan=False)
                output.write("\n")
        with (args.output / "summary.md").open("x") as output:
            output.write("# Separate-process paired screen\n\n" + CAVEAT + "\n\n")
            output.write("Completion QPS counts finishes inside the fixed window. Drained QPS and CPU/query include all admitted work through complete drain. Latencies retain late completions. Arrow-buffer throughput describes logical buffers, not physical scan or exact wire bytes.\n\n")
            output.write("| Clients | QPS B/A pairs | Server CPU/query B/A pairs | Matched p99 B/A median |\n|---|---|---|---|\n")
            for clients in CLIENTS:
                values = ratios[str(clients)]["aggregate"]
                output.write(f"| {clients} | {values['qps']['pairs']} | {values['server_cpu_ms_per_query']['pairs']} | {matched[str(clients)]['aggregate']['B_A_median']['p99_ms']:.6f} |\n")
        with (args.output / "result.json").open("x") as output:
            json.dump({"ok": True, "samples_oracle_valid": sum(len(v) for trial in rows.values() for v in trial.values()),
                       "caveat": CAVEAT, "quantiles": "sorted[floor(n*p)] clipped to last index",
                       "benchmark_adoption_allowed": False, "server_integrated": False, "distribution_ready": False}, output, indent=2)
            output.write("\n")
    except Exception as error:
        with (args.output / "failure.json").open("x") as output:
            json.dump({"type": type(error).__name__, "message": str(error)}, output, indent=2)
            output.write("\n")
        raise


if __name__ == "__main__":
    main()
