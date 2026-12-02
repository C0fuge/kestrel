"""Protect independently derived answers, complete drains and descriptive equal-key comparisons."""
import copy
import csv
import importlib.util
import json
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

SPEC = importlib.util.spec_from_file_location("prefix_screen_summary", Path(__file__).with_name("arrow-prefix-screen-summary.py"))
SUMMARY = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(SUMMARY)


def observations():
    """Construct independently bounded admissions with one late completion and full worker sequence."""
    phase = {"label": "measure-c1", "measured": True, "clients": 1, "requested_seconds": 15,
             "ok": True, "workers_terminated": True,
             "admission_start_ns": 0, "admission_deadline_ns": 15000000000, "drain_end_ns": 16500000000,
             "admitted": 8, "completed_in_window": 7, "completed_after_deadline": 1, "errors": 0,
             "cpu_before": {"client_cpu_ns": 100, "server_cpu_ns": 200},
             "cpu_after": {"client_cpu_ns": 40000100, "server_cpu_ns": 80000200}}
    rows = []
    for sequence in range(8):
        kind, key, first, checksum = SUMMARY.oracle(0, sequence)
        start = sequence * 2000000000
        end = start + (2000000000 if sequence == 7 else 500000000)
        rows.append({"phase": phase["label"], "measured": "true", "clients": 1, "client": 0,
                     "sequence": sequence, "kind": kind, "key": key, "start_ns": start, "end_ns": end,
                     "elapsed_ns": end - start, "prepare_ns": 100, "info_ns": 100, "first_batch_ns": 200,
                     "read_ns": 200, "close_ns": 100, "rows": 1, "first": first, "checksum": checksum,
                     "expected_checksum": checksum, "bytes": 32, "batches": 1, "ok": "1", "error": ""})
    return rows, phase


class ScreenStatisticsTests(unittest.TestCase):
    """Exercise the substantive sample and comparison boundaries without running a benchmark."""

    def test_java_hash_and_literal_point_count_oracles_are_independent(self):
        """Known Java hashes and exact dataset values anchor the checksum implementation."""
        self.assertEqual(SUMMARY.java_hash("abc"), 96354)
        self.assertEqual(SUMMARY.java_hash("polygenelubricants"), -2147483648)
        self.assertEqual(SUMMARY.oracle(0, 0), (0, 0, 0, -1491142530))
        self.assertEqual(SUMMARY.oracle(0, 1), (1, 7919, 7919, 1694889))
        self.assertEqual(SUMMARY.oracle(0, 3)[:3], (2, 23757, 2000000))
        self.assertEqual(SUMMARY.signed((1 << 63), 64), -(1 << 63))

    def test_late_completions_are_retained_without_inflating_fixed_window_qps(self):
        """Completion throughput, drained throughput and latency tails use their declared populations."""
        raw, phase = observations()
        rows = SUMMARY.validate_phase(raw, phase)
        values = SUMMARY.phase_summary(rows, phase)
        self.assertEqual(values["queries"], 8)
        self.assertEqual(values["completed_after_deadline"], 1)
        self.assertAlmostEqual(values["qps"], 7 / 15)
        self.assertAlmostEqual(values["drained_qps"], 8 / 16.5)
        self.assertEqual(values["max_ms"], 2000)
        self.assertEqual(values["server_cpu_ms_per_query"], 10)
        self.assertEqual(values["client_cpu_ms_per_query"], 5)

    def test_failed_answer_corruption_and_wrong_workload_identity_are_rejected(self):
        """A client-provided expected checksum cannot bless common wrong returned values."""
        raw, phase = observations()
        for field, value in (("ok", "0"), ("error", "failure"), ("first", 7), ("rows", 0),
                             ("kind", 2), ("key", 100), ("checksum", 1), ("expected_checksum", 1),
                             ("bytes", 0), ("batches", 0)):
            changed = copy.deepcopy(raw)
            changed[0][field] = value
            with self.subTest(field=field), self.assertRaises(ValueError):
                SUMMARY.validate_phase(changed, phase)
        changed = copy.deepcopy(raw)
        changed[0]["checksum"] = changed[0]["expected_checksum"] = 1
        with self.assertRaises(ValueError):
            SUMMARY.validate_phase(changed, phase)

    def test_raw_loss_duplicates_and_deadline_censoring_are_rejected(self):
        """Missing tail records and incomplete per-worker sequence cannot silently enter statistics."""
        raw, phase = observations()
        for changed in (raw[:-1], [*raw, raw[0]], [raw[0], *raw[2:]]):
            with self.assertRaises(ValueError):
                SUMMARY.validate_phase(changed, phase)
        changed = copy.deepcopy(raw)
        changed[-1]["start_ns"] = phase["admission_deadline_ns"]
        with self.assertRaises(ValueError):
            SUMMARY.validate_phase(changed, phase)

    def test_false_cpu_boundaries_and_inconsistent_counters_are_rejected(self):
        """Measured CPU must use valid per-process start/end counters and complete raw counts."""
        raw, phase = observations()
        changed = copy.deepcopy(phase)
        changed["completed_in_window"] = 8
        with self.assertRaises(ValueError):
            SUMMARY.validate_phase(raw, changed)
        changed = copy.deepcopy(phase)
        changed["cpu_after"]["server_cpu_ns"] = 0
        with self.assertRaises(ValueError):
            SUMMARY.phase_summary(raw, changed)
        for field in ("ok", "workers_terminated"):
            changed = copy.deepcopy(phase)
            changed[field] = False
            with self.subTest(field=field), self.assertRaises(ValueError):
                SUMMARY.validate_phase(raw, changed)

    def test_empirical_quantile_rule_and_zero_ratio_are_explicit(self):
        """Small-sample percentiles use the documented order statistic and undefined ratios stay null."""
        result = SUMMARY.distribution([1000000, 2000000, 3000000, 4000000])
        self.assertEqual((result["p50_ms"], result["p95_ms"], result["max_ms"]), (3, 4, 4))
        self.assertIsNone(SUMMARY.ratio({"metric": 0}, {"metric": 1}, "metric"))

    def test_resource_arrays_and_numeric_kernel_files_keep_real_maxima(self):
        """Named JVM pools and numeric kernel snapshots are retained without invented absent fields."""
        with tempfile.TemporaryDirectory() as temporary:
            path = Path(temporary) / "resources.jsonl"
            path.write_text('{"pools":[{"name":"direct","used":10}],"memory.peak":"123\\n",'
                            '"status":"VmRSS:\\t45 kB\\nPss: 23 kB\\nThreads:\\t3\\n"}\n'
                            '{"pools":[{"name":"direct","used":7}],"memory.peak":"150\\n"}\n')
            result = SUMMARY.numeric_peaks(path)
            self.assertEqual(result["numeric_maxima"]["pools[direct].used"], 10)
            self.assertEqual(result["numeric_maxima"]["memory.peak"], 150)
            self.assertEqual(result["numeric_maxima"]["status.VmRSS_kB"], 45)
            self.assertEqual(result["numeric_maxima"]["status.Pss_kB"], 23)
            self.assertEqual(result["numeric_maxima"]["status.Threads"], 3)
            self.assertNotIn("unavailable", result["numeric_maxima"])

    def test_matched_tails_preserve_equal_counts_and_reject_answer_mismatch(self):
        """Both pair directions retain actual equal-key populations, not pooled pseudo-replicates."""
        raw, phase = observations()
        values = SUMMARY.phase_summary(raw, phase)
        measurements, rows = {}, {}
        for label in SUMMARY.LABELS:
            measurements[label] = {str(c): copy.deepcopy(values) for c in SUMMARY.CLIENTS}
            rows[label] = {"measure-c" + str(c): copy.deepcopy(raw) for c in SUMMARY.CLIENTS}
        ratios, matched, correctness = SUMMARY.paired_results(measurements, rows)
        self.assertEqual(ratios["1"]["aggregate"]["qps"]["pairs"], [1, 1])
        self.assertEqual(matched["1"]["aggregate"]["pairs"][0]["equal_count"], 8)
        self.assertEqual(len(correctness), 6)
        rows["r2-B"]["measure-c1"][0]["checksum"] += 1
        with self.assertRaises(ValueError):
            SUMMARY.paired_results(measurements, rows)

    def test_complete_cli_preserves_sources_and_all_six_uncensored_phases(self):
        """The real file adapter validates four campaigns before emitting paired artifact outputs."""
        with tempfile.TemporaryDirectory() as temporary:
            root = Path(temporary)
            arguments = ["summary"]
            total = 0
            for label in SUMMARY.LABELS:
                folder = root / label
                folder.mkdir()
                phases = []
                for clients in SUMMARY.CLIENTS:
                    for measured in (False, True):
                        base_rows, phase = observations()
                        phase.update(label=("measure" if measured else "warmup") + "-c" + str(clients),
                                     clients=clients, measured=measured, requested_seconds=15 if measured else 20)
                        phase["admission_deadline_ns"] = phase["requested_seconds"] * 1000000000
                        phase["drain_end_ns"] = phase["admission_deadline_ns"] + 1500000000
                        rows = []
                        for client in range(clients):
                            for original in base_rows:
                                row = copy.deepcopy(original)
                                kind, key, first, checksum = SUMMARY.oracle(client, row["sequence"])
                                row.update(phase=phase["label"], measured=str(measured).lower(), clients=clients,
                                           client=client, kind=kind, key=key, first=first, checksum=checksum,
                                           expected_checksum=checksum)
                                rows.append(row)
                        phase.update(admitted=len(rows), completed_in_window=sum(
                            row["end_ns"] <= phase["admission_deadline_ns"] for row in rows))
                        phase["completed_after_deadline"] = len(rows) - phase["completed_in_window"]
                        with (folder / ("samples-" + phase["label"] + ".csv")).open("w", newline="") as output:
                            writer = csv.DictWriter(output, fieldnames=list(rows[0]))
                            writer.writeheader()
                            writer.writerows(rows)
                        total += len(rows)
                        phases.append(phase)
                (folder / "phases.json").write_text(json.dumps(phases))
                (folder / "screen-summary.json").write_text(json.dumps({"ok": True, "clients": list(SUMMARY.CLIENTS),
                    "warmup_seconds": 20, "seconds": 15, "heavy_every": 4, "workload_rows": 400000}))
                (folder / "resources.jsonl").write_text('{"rss":123}\n')
                arguments += ["--trial", label + "=" + str(folder)]
            arguments += ["--output", str(root / "analysis")]
            with patch("sys.argv", arguments):
                SUMMARY.main()
            result = json.loads((root / "analysis/result.json").read_text())
            self.assertTrue(result["ok"])
            self.assertEqual(result["samples_oracle_valid"], total)
            self.assertFalse(result["benchmark_adoption_allowed"])
            evidence = json.loads((root / "analysis/source-and-resources.json").read_text())
            self.assertEqual(len(evidence["r1-A"]["source_sha256"]), 9)
            ratios = json.loads((root / "analysis/paired-ratios.json").read_text())
            self.assertEqual(ratios["32"]["aggregate"]["qps"]["pairs"], [1, 1])


if __name__ == "__main__":
    unittest.main()
