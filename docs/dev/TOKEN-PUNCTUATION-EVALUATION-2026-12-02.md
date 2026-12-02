# Fixed SQL punctuation text evaluation — 2026-12-02

Do not promote this candidate. At 32 clients both screening pairs had higher throughput and lower CPU per query, but the one-client p95 of each query kind was higher in both pairs, and the retained memory high-water marks did not improve. Keep the existing lexer. These observations do not justify another confirmation run or final integration gates for this small allocation hypothesis.

## Candidate and validation

Baseline: `fcb8fd28b8a8e532371246fe3adaa19f29a93363`.
Candidate: `1c4a4399ae98a618c736a7bca697e925f88dcd2e`.

The candidate returns fifteen fixed string literals from the existing single-character symbol path, retaining `String.valueOf(char)` for other characters. The eager Token record, lexical branches, kinds, values and UTF-16 offsets remain unchanged. Removing the helper and restoring its sole call makes the entire production file identical to baseline. Earlier lazy-token and combined prepared-metadata changes are excluded.

Retained stock JFRs put String/backing-array sampled allocation weight at this call site at approximately 0.75–1.07% of sampled server allocation. That whole-recording estimate includes initialization and warmup and excludes Token objects; it is not a predicted latency or CPU benefit.

[Exact FAST](https://github.com/C0fuge/kestrel/actions/runs/46808810452) passed 33 tests across six requested XML suites, including all four new punctuation cases, with zero skipped, failed or errored cases and a clean Checkstyle report. The four new cases retain 81 exact expected tokens across compound operators, qualified names, numeric/dollar parameters, nested/line comments, quoted blocks and unknown or isolated/paired surrogate symbols. Root and independent review checked their UTF-16 source spans. No Java runtime was executed locally.

## Measurement

[Screening run](https://github.com/C0fuge/kestrel/actions/runs/46809203568), attempt 1: two AB/BA pairs, fresh JVMs, 15 seconds per measured step at 1/8/32 clients, 20-second per-step warmup, every fourth query heavy and four pinned CPUs. Both sources use stock DuckDB 1.5.6 and JDK `21.0.12.1+1-LTS` in one hosted job using image `sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320`.

The host reports Intel Xeon 6973P-C. Absolute rates must not be pooled with earlier jobs on different hardware. Complete-mode prepared clients exercise this tokenizer through the existing metadata paths. Each sample includes prepare, execute, DoGet/read and close. SQL contains literals; this is not a bound-parameter benchmark. CPU and memory include the server and clients sharing one JVM.

B/A ratios retain both pairs. Above one means more throughput for QPS and more cost or delay for the other metrics.

| Clients | QPS pairs | CPU/query pairs | Aggregate p95 pairs | Aggregate p99 pairs |
| --- | --- | --- | --- | --- |
| 1 | 1.0031 / 1.0013 | 0.9948 / 1.0529 | 0.9810 / 0.9741 | 0.9908 / 0.9852 |
| 8 | 0.9902 / 1.0363 | 1.0083 / 0.9640 | 1.0007 / 0.9583 | 1.0393 / 0.9611 |
| 32 | 1.0105 / 1.0529 | 0.9879 / 0.9548 | 0.9946 / 0.9713 | 1.0132 / 0.9602 |

The aggregate improvement does not summarize every query kind. On equal workload keys:

| Clients and query kind | Matched samples per side, pairs | p95 B/A pairs | p99 B/A pairs | max B/A pairs |
| --- | --- | --- | --- | --- |
| 1, point lookup | 1,252 / 1,260 | 1.0326 / 1.0378 | 1.0064 / 1.0479 | 0.5028 / 0.9835 |
| 1, filtered count | 1,251 / 1,260 | 1.0226 / 1.0365 | 1.0018 / 1.1766 | 1.1063 / 1.6746 |
| 1, heavy join count | 834 / 840 | 1.0103 / 1.0340 | 1.0016 / 1.0652 | 1.2063 / 1.0364 |
| 32, point lookup | 2,923 / 2,796 | 0.9603 / 0.8833 | 0.9802 / 0.9062 | 1.1578 / 0.6971 |
| 32, filtered count | 2,926 / 2,797 | 0.9848 / 0.9354 | 0.9620 / 0.9749 | 1.2198 / 0.8927 |

The decision retains both the 32-client benefit and the one-client tail tradeoff. It does not assert statistical significance, a causal regression, or that fixed strings are intrinsically ineffective. Maxima depend strongly on sampling and scheduling. Matching workload keys equalizes counts within each pair but does not remove scheduling or survivor-selection effects. Allocation-event reduction was not measured in this run; the retained JFRs were not parsed for this decision.

## Integrity, resources and limits

All 170,960 logged query records matched the independent deterministic answer oracle: 74,352 measured, 92,314 ranked warmup and 4,294 preflight. There were 36,676 overlapping measured answers and zero mismatches. Original artifact `15571145645` is 30,361,157 bytes, SHA-256 `92d2172df23a52cf6e9497007f44737633f13f7baec29016cecfa579adf72263`. GitHub digest, ZIP CRC and all 203 hashes covering the other members of the 204-file archive were verified.

All eleven optional cgroup counters were readable before and after each of seven trials. Ranked whole-container `memory.peak` A/B values were 1,471,893,504 / 1,935,699,968 bytes in pair 1 and 1,486,737,408 / 1,532,944,384 bytes in pair 2. Sampled process RSS peaks were 1,022,296 / 1,469,348 KiB and 1,027,476 / 1,077,184 KiB respectively. These observations show no memory reduction and do not establish a leak or isolated allocation effect. Container peaks include Maven, JVM and page cache; process samples include startup/warmup and are not measured-phase-only high-water marks.

All seven retained container exit states report exit 0 and no OOM; retained OOM event counters were zero. The runner requests removal in its finalizer but does not retain removal return status or post-removal verification. One build-A polling subprocess returned 137 near completion, with an empty error field; its main container still exited 0 without OOM. Other polling gaps occur before creation or after exit. Four common runtime warning excerpts per fork, including Hadoop native-library fallback and Hazelcast access/address warnings, remain in the artifact.

Raw query and warmup CSVs, per-kind tails, wall/process CPU counters, RSS/heap/direct/GC samples, startup/first-query timings, Arrow buffer bytes and batches, cgroup/pressure/IO/limit snapshots, flags, hardware/runtime identity, warnings and JFR binaries are retained. Binary JFR headers and hashes were verified without reading event payloads. There is no separate native allocator statistic, complete native worker-stack, standalone production-QPS or TPC-H claim. Full integration tests and deployment were not run for this declined candidate.
