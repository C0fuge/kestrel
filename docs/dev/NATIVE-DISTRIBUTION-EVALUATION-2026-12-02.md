# Native distribution evaluation, 2026-12-02

Retain the stock distribution. The rebuilt GCC distribution did not show a
consistent throughput improvement. Clang improved aggregate throughput and CPU
per query in this mixed workload, but its short-query tails were worse in the
three-pair confirmation. Neither distribution is adopted from this experiment.

These are descriptive **whole-JAR distribution** comparisons. All 91 JDBC class
entries match, but manifests and native platform payload sets differ. Stock
contains payloads for other platforms; the rebuilt candidates contain Linux
amd64 only. A smaller candidate archive is not evidence that dropping platform
coverage is acceptable. No compiler-only or causal attribution follows.

## Fixed inputs and checks

Both sides use server source `fcb8fd28b8a8e532371246fe3adaa19f29a93363`.
The immutable prepared image is
`sha256:0a986ba46b753e2ae2b629d45586b54b16556b68fbcf700a2c0469301bceabf9`.
The [three-variant correctness prerequisite](https://github.com/C0fuge/kestrel/actions/runs/46785896002)
passed every configured smoke/upstream gate in that image. Performance forks
verify the selected JAR, mapped JNI/libstdc++, one driver resource and matching
compiled server/harness classes before accepting the measurements.

The workload runs embedded clients and server in one JVM, four pinned logical
CPUs, 8 GiB container memory without swap, a 2 GiB Java heap and 1 GiB direct
memory cap. A deterministic mix alternates point and filtered-count queries,
with a bounded join every fourth query. Each concurrency step has a three-second
warmup. Measurements include prepare, execution and consumption; QPS uses the
actual wall interval including in-flight drain. This is not a production QPS,
steady-state, independent full-scan or TPC-H result.

## Initial screens

Each initial screen has one A-to-B pair, ten seconds per step at 1/8/32 clients.
A is stock; B is the named candidate. Absolute rates from separate hosted jobs
must not be compared as if they shared the same host conditions.

| Clients | GCC/stock QPS | Clang/stock QPS | Clang/stock aggregate p95 |
| ---: | ---: | ---: | ---: |
| 1 | 1.0230 | 0.9910 | 0.9863 |
| 8 | 1.0262 | 1.0787 | 0.8829 |
| 32 | 0.9879 | 1.0640 | 0.8763 |

The [GCC screen](https://github.com/C0fuge/kestrel/actions/runs/46790300493)
passed 12,315 overlapping-answer checks with zero mismatches. No further GCC
repetitions were justified by its mixed result. The
[Clang screen](https://github.com/C0fuge/kestrel/actions/runs/46791919582)
passed 8,389 overlapping-answer checks with zero mismatches. Its aggregate gain
warranted a bounded confirmation because short-query latency moved in the
opposite direction.

## Clang confirmation

The [confirmation run](https://github.com/C0fuge/kestrel/actions/runs/46793940211)
uses control `eaf04284c95f4d0e325a97fb5b5f5260f9157024`: three alternating
pairs AB/BA/AB, fifteen seconds per step at 8/32 clients. Image, server source,
native inputs, CPU affinity, warmup and query mix stay fixed. All three answer
gates passed, totaling 21,615 overlapping-answer checks with zero mismatches.
All ten owned build/preflight/trial containers exited successfully, had no OOM
and were stopped and removed.

| Clients | QPS B/A, pairs 1 / 2 / 3 | Median QPS B/A | Median CPU/query B/A | Median aggregate p95 B/A |
| ---: | --- | ---: | ---: | ---: |
| 8 | 1.0218 / 1.0591 / 0.9974 | 1.0218 | 0.9715 | 0.9177 |
| 32 | 1.0629 / 1.0328 / 1.0338 | 1.0338 | 0.9476 | 0.9061 |

Aggregate latency hides a short-query tradeoff. To check unequal sample counts,
the following tails use only matching concurrency/thread/sequence/query-kind/key
records within each pair, with equal row counts and checksums. Counts are equal
between A and B in each comparison; this does not remove scheduling or survivor
selection effects. Ratios are computed per pair before taking their median.

| Clients | Query kind | Matched records per side, pairs 1 / 2 / 3 | Median p95 B/A | Median p99 B/A | Median max B/A |
| ---: | --- | --- | ---: | ---: | ---: |
| 8 | Point | 1176 / 1169 / 1131 | 1.0403 | 1.0275 | 1.2379 |
| 8 | Filtered count | 1175 / 1170 / 1129 | 1.0216 | 0.9972 | 0.9995 |
| 32 | Point | 1568 / 1537 / 1515 | 1.0003 | 1.0930 | 1.2412 |
| 32 | Filtered count | 1569 / 1536 / 1516 | 1.0762 | 1.1300 | 1.1947 |

At 32 clients, both short-query kinds have higher matched p99 and maximum in
all three pairs. Filtered-count p95 is also higher in all three pairs. The modest
aggregate throughput gain therefore does not justify replacing stock for this
workload. Three short pairs on one hosted runner do not establish significance
or predict other workloads; no additional blind repetitions are planned.

## Retained evidence and next step

Original confirmation artifact `15562189841`, 123,147,970 bytes, SHA256
`50c76ab51d8b729705652db250b94b0395be9f4c20d4f2587179c4661c19cfdd`,
contains per-query and warmup records, answer checksums, hardware/JVM flags,
native identities, resource/cgroup samples, startup timings, logs and binary JFR
recordings. Original artifacts and all earlier failed attempts remain retained;
derived matching analyses do not alter them.

The next investigation reads those existing recordings to identify server-side
allocation and execution sites, separating embedded-client samples and JNI
entry samples. Reading a recording runs no server query and adds no benchmark
sample. Recorded Java stacks do not provide full native worker stacks or exact
CPU attribution. No engine/image rebuild, dependency promotion or deployment
is part of this evaluation.
