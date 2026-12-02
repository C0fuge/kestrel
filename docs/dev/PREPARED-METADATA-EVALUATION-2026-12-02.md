# Combined prepared metadata evaluation — 2026-12-02

Do not promote the combined prepared-metadata path. The relevant workload showed a small benefit at eight clients, but no consistent throughput benefit at one or 32 clients. CPU per query and heavy-query tails were higher at one client in both pairs. This screening does not justify another confirmation run or final integration gates. Keep the existing server behavior.

## Candidate and validation

Baseline: `fcb8fd28b8a8e532371246fe3adaa19f29a93363`.
Candidate: `a8562d107747585a329630f15797b42aa1c1d7c9`.

Complete prepared-statement creation previously expanded catalog/time-travel/Arrow SQL and requested cached metadata separately for result and parameter schemas. The candidate returns both schemas from one expanded query and views snapshot, retaining the pair in the existing description-cache entry. Bound-value handling and the existing validation, invalidation and error paths remain.

[Initial FAST](https://github.com/C0fuge/kestrel/actions/runs/46803675492) produced 102 cases: 101 passed and one new positive named-JDBC fixture errored. The test-only correction retained positional parameter coverage and added a direct JDBC null-binding probe with paired/legacy API refusal parity. [Corrected FAST](https://github.com/C0fuge/kestrel/actions/runs/46805276732) passed all six adapter tests and retained a clean Checkstyle report. Production and all nine other test suites are byte-identical across the correction; those suites provided 97 passes. The combined evidence covers 103 distinct cases across two revisions, not a single 103-test run. No local Java execution was used.

## Measurement

[Screening run](https://github.com/C0fuge/kestrel/actions/runs/46805719322), attempt 1: two pairs in AB/BA order, fresh JVMs, 15 seconds per measured step at 1/8/32 clients, 20-second per-step warmup, every fourth query heavy, four pinned CPUs. Both variants use stock DuckDB 1.5.6 and JDK `21.0.12.1+1-LTS` in one hosted job using image `sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320`.

The workload uses complete-mode prepared clients. Each successful sample includes prepare, execute, DoGet/read and close, so the changed metadata path is exercised. Candidate measurements contain 21,470 successful prepares; another 26,798 are in warmup. These counts follow from the required client path and successful CSV rows; there is no separate server-side method counter. SQL uses literals, so this is not a bound-parameter benchmark. CPU and latency cover the complete request in a JVM shared by server and clients, rather than metadata alone.

B/A ratios below retain both pairs. Above one means more throughput for QPS and more cost or delay for the other metrics.

| Clients | QPS pairs | CPU/query pairs | Aggregate p95 pairs | Aggregate p99 pairs |
| --- | --- | --- | --- | --- |
| 1 | 1.0201 / 0.9856 | 1.0267 / 1.0309 | 1.0045 / 1.0189 | 1.0493 / 1.0023 |
| 8 | 1.0231 / 1.0120 | 0.9788 / 0.9884 | 0.9652 / 0.9741 | 0.9562 / 0.9625 |
| 32 | 1.0013 / 0.9956 | 0.9988 / 1.0038 | 1.0102 / 0.9994 | 0.9962 / 0.9940 |

Equal workload-key comparisons also retain the less favorable observations:

| Clients and query kind | Matched samples per side, pairs | p95 B/A pairs | p99 B/A pairs | max B/A pairs |
| --- | --- | --- | --- | --- |
| 1, heavy join count | 530 / 535 | 1.0423 / 1.0034 | 1.0863 / 1.0293 | 1.2730 / 1.1233 |
| 8, filtered count | 1,526 / 1,527 | 1.0122 / 0.9993 | 1.0463 / 0.9376 | 2.5154 / 1.0028 |
| 32, point lookup | 1,643 / 1,635 | 1.0165 / 1.0418 | 0.9981 / 0.9984 | 0.8500 / 0.8680 |

These are descriptive samples, not significance tests or proof that the metadata component itself became slower. Maxima depend strongly on sampling and scheduling. Matching keys equalizes counts within each pair but does not remove scheduling or survivor-selection effects. The eight-client improvement is insufficient for the goal of broader efficiency without material latency tradeoffs.

## Integrity, resources and limits

All 98,649 logged query records were independently checked against the deterministic answer oracle: 42,792 measured, 53,177 ranked warmup and 2,680 preflight. There were 21,155 overlapping measured answers and zero mismatches. Original artifact `15567879458` is 22,276,729 bytes, SHA-256 `79b427ac2a404afdcb4ed9d1cbac7496443adf6428babb72bb0b1979822f5456`; GitHub digest, ZIP CRC and all 203 hashes covering the other members of the 204-file archive were verified.

All seven retained container exit states report exit 0 and no OOM. The runner requests removal in its finalizer, but this legacy executor does not retain the removal return status or a post-removal verification ledger. There are four shared runtime warning excerpts per fork, including Hadoop native-library fallback and Hazelcast access/address warnings; they are retained rather than treated as absent.

All eleven added optional cgroup counters were readable before and after each of the seven trials. Ranked whole-container `memory.peak` A/B values were 1,452,519,424 / 1,484,271,616 bytes in pair 1 and 1,468,112,896 / 1,485,611,008 bytes in pair 2. They show no memory reduction. This is a whole-container high-water mark including Maven, JVM and page cache, not process RSS or a measured-phase-only peak. All retained OOM event counters were zero.

Raw query and warmup CSVs, per-kind tails, wall/process CPU counters, RSS/heap/direct/GC samples, startup/first-query timings, Arrow buffer bytes and batches, cgroup/pressure/IO/limit snapshots, flags, hardware/runtime identity, warnings and JFR binaries remain in the artifact. JFR binary headers and hashes were verified; events were not parsed for this decision. There is no native worker-stack, exact allocation, standalone production-QPS or TPC-H claim. Full integration tests and deployment were not run for this declined candidate.
