# Local pruning policy evaluation

The early local-pruning policy return is declined. The fixed screen does not
establish a performance benefit: throughput is essentially flat at 32 clients,
and point-query tails are higher in both pairs. At eight clients, QPS is lower
and embedded JVM CPU/query is higher in both pairs. No further screen or full
integration suite is planned for this runtime candidate. The existing pruning
code remains in main.

## Exact validation and comparison

The [successful FAST](https://github.com/C0fuge/kestrel/actions/runs/47225684428),
attempt 1, passed 114 tests in all six requested suites, with no skips, failures
or errors and zero observed Checkstyle errors. The earlier
[attempt](https://github.com/C0fuge/kestrel/actions/runs/47222745540) stopped before
compilation/tests with Maven Central HTTP 429; its original raw is preserved.

The [one fixed A/B screen](https://github.com/C0fuge/kestrel/actions/runs/47226283056),
attempt 1, compares baseline `fcb8fd28b8a8e532371246fe3adaa19f29a93363` with
`d6f5de8b73ef6fd1e92dbc82149a89a15ce35797`: A/B then B/A, 1/8/32 clients,
20-second per-step warmup, 15-second measurement, a bounded heavy query every
fourth request, the same options and four pinned logical CPUs. There are two
pairs, so ratios are descriptive observations, with no significance or causal
attribution. The server and clients share one JVM. CPU/query includes both and
observers; it is not server-only efficiency or production QPS.

The table is the median of the two separate B/A ratios, expressed as percent
change. Legacy QPS divides all completed requests by measured admission-through-
drain wall time; latency tails retain late completions. It is not fixed-window
completion QPS. Quantiles use sorted[floor(n*p)], clipped to the last element.

| Clients | QPS | Embedded CPU/query | Aggregate p95 | Aggregate p99 |
|---|---:|---:|---:|---:|
| 1 | +0.79% | -0.73% | -0.58% | -1.12% |
| 8 | -0.59% | +0.49% | -0.12% | -3.12% |
| 32 | +0.05% | +0.04% | -0.78% | +2.20% |

At eight clients, QPS B/A is **0.997342 / 0.990919**, and embedded CPU/query is
**1.002058 / 1.007668**. At 32 clients, matched point-query p99 B/A is
**1.048819 / 1.063037**, with maxima **1.301800 / 1.200517**. Aggregate p95 is
slightly lower at 32 clients and aggregate p99 is lower at eight; those mixed
results do not establish an overall gain. Equal workload keys equalize counts,
while retaining scheduling and survivor-selection effects. Maxima remain
outlier-sensitive; no distribution-wide or statistically proven regression is
claimed.

## Correctness and retained evidence

All 26 query CSVs contain 138,030 valid records: 59,927 ranked measured,
74,183 ranked warmup and 3,920 preflight records. All 29,672 overlapping measured
answers agree: 14,877 in the first pair and 14,795 in the second. There are zero
recorded errors or mismatches. Independent replay checked worker prefixes,
keys/kinds, complete checksums, rows, logical Arrow-buffer bytes and batches.
The CSV has no explicit first-value column: the pinned harness checks that value
before writing ok, while the independent replay checks the full expected checksum.
All 330 nominal-deadline late records remain in raw. Ranked latency distributions
retain the corresponding measured late completions.

The original [screen artifact](https://github.com/C0fuge/kestrel/actions/runs/47226283056/artifacts/15785611940)
is 26,562,401 bytes, SHA-256
`d51c29aebdfe1f5cc3ae265d7121f7a592cfbf2aba874912c414596f29f0b5e7`.
Independent audits verified its 211 safe unique ZIP members and CRC, all 210
sealed files, six collector hashes/GitHub artifact digest, and 2,249 analysis
value/structure comparisons. Four Parquet footers each record 100,000 rows, with
schema/generator/hash binding; no fresh complete Parquet cell decode was performed.
The separate CI/metrics audit passed 439 assertions. Original failed/successful
FAST archives, screen archive, recordings, every sample and independent audit
outputs remain retained.

## Memory and metric scope

| Trial | Whole-container kernel peak MiB | Sampled embedded JVM RSS maximum MiB | Sampled embedded heap maximum MiB |
|---|---:|---:|---:|
| r1-A | 1423.51 | 1002.00 | 426.54 |
| r1-B | 1414.11 | 1013.45 | 381.53 |
| r2-B | 1406.60 | 994.59 | 386.41 |
| r2-A | 1463.26 | 1050.67 | 410.29 |

MiB is 1,048,576 bytes; proc kB (the CSV calls it rss_kib) is converted using
1,024 bytes per kB. Kernel peaks and sampled heap maxima are lower for B in both
pairs; sampled RSS is higher for B in the first pair and lower in the second.
Kernel memory.peak includes the whole fresh container's Maven, forked test JVM,
page cache and observers. Resource maxima include initialization and warmups.
They are not server-only or measured-phase-only memory measurements.

The four ranked resource files retain 1,077/1,077/1,075/1,075 samples in execution
order r1-A/r1-B/r2-B/r2-A. Five whole-test JFR files, summed GC bean counters,
heap/nonheap/NIO pools, process CPU/RSS, logical bytes/batches, raw phase timing,
host PSI and available cgroup snapshots remain retained. Startup is the
sampler-relative ready-minus-start interval; the first-query observation is the
first point lookup of warmup, not a separate cold-start/SELECT1 probe. There is no
first-batch latency field.

The legacy collector has no separate server/client CPU, PSS, NMT, standalone GC
logs, numeric Arrow allocator usage, complete proc/network counters or exact wire
or physical scan throughput. TPC-H is outside this workload. GC totals combine
bean categories. NIO pools are not complete native/Arrow allocation measurements.
The image digest is recorded once globally, and runtime text reports Java
21.0.12.1+1-LTS and DuckDB v1.5.6; per-role ImageID/provider/JAR/JNI/ELF hashes are
absent. Stronger identity claims from the separate prefix-package proof do not
apply to this legacy screen.

Seven main containers cover two builds, one preflight and four ranked trials;
two short passwd/group helper runs additionally request --rm. The main containers
retain exited-zero/OOM-false states before removal is requested. The controller
discards docker rm status and records no post-removal inspect, so retained evidence
does not independently establish final absence. Cpuset 0-3 and 8 GiB/no-extra-swap
are observed; there is no CPU quota or requested PID limit.

## CI recovery remains separate

All seven screen settings copies and the FAST copy match the committed
credential-free settings. Active controller settings are read-only outside all
writable guest mounts, with separate artifact copies. The controller performs no
forced origin-metadata rewrite; normal Maven cache writes are permitted and
before/after _remote.repositories bytes were not retained or compared. Quiet
logs do not identify every retrieval endpoint or establish complete cache
availability.

The CI-only recovery is tracked independently in [PR23](https://github.com/C0fuge/kestrel/pull/23),
with all Java files and POMs identical to the baseline and its own final FULL gate.
Its successful focused validation does not make this pruning candidate effective.
No runtime candidate, server package or production deployment is adopted here.
