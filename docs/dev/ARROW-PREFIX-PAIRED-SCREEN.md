# Arrow prefix separate-process paired screen

## Result: retain the control package

The [fixed hosted screen, attempt 1](https://github.com/C0fuge/kestrel/actions/runs/46849519792)
completed successfully on source `6ea3ac849b51849f1dde5d6d487c7ace5bed770d`.
The patched package shows no performance benefit in this screen: completion
QPS is lower and server CPU/query, aggregate p95 and aggregate p99 are higher in
all six paired comparisons. The candidate is rejected; no repeat, full integration
suite, main change or distribution adoption is planned for it.

The table gives the median of the two paired B/A ratios, expressed as percent
change. A is control and B is patched. These are descriptive observations from
two pairs, not significance estimates or a causal attribution to the scratch-size
change.

| Clients | Completion QPS | Server CPU/query | Aggregate p95 | Aggregate p99 | Matched aggregate p99 |
|---|---:|---:|---:|---:|---:|
| 1 | -6.52% | +4.11% | +4.86% | +5.65% | +5.65% |
| 8 | -6.48% | +5.39% | +5.76% | +4.57% | +4.54% |
| 32 | -6.51% | +5.60% | +3.96% | +3.41% | +3.24% |

Both underlying ratios remain visible below, in round order A/B then B/A.
CPU/query covers admission through complete drain in the separate server process.
Drained QPS also decreases in every comparison; late answers remain in latency
distributions.

| Clients | Completion QPS B/A pairs | Server CPU/query B/A pairs | Aggregate p99 B/A pairs |
|---|---|---|---|
| 1 | 0.953697 / 0.915843 | 1.051655 / 1.030448 | 1.011292 / 1.101791 |
| 8 | 0.948915 / 0.921437 | 1.039565 / 1.068278 | 1.043645 / 1.047852 |
| 32 | 0.944233 / 0.925572 | 1.038880 / 1.073022 | 1.042975 / 1.025202 |

All 158,747 query records pass the independent answer oracle: 70,572 measured and
88,175 warmup records. The 34,101 overlapping measured workload identities have
zero mismatches. Every measured phase completes its admitted requests, including
the 1/8/32 late completions at the corresponding concurrency. Full/per-kind
samples, p50/p95/p99/max, mixed-query shares and matched tails remain available.
Matched per-kind p99 medians are also above one for every tested kind/concurrency;
equal identities do not remove scheduling or survivor-selection effects. All four
trials have their highest observed QPS at 32 clients; three tested points do not
establish a universal saturation ceiling.

### Evidence and limits

The original [screen artifact](https://github.com/C0fuge/kestrel/actions/runs/46849519792/artifacts/15588561682)
is 52,947,173 bytes, SHA-256
`93918837c796b0d97fb50a7f4e034ea77ea9ec63968f7447dfcf035e134802e0`.
Its 904 ZIP members retain all query samples, analysis, commands, actual resource
limits, providers/native identities, process/JVM/cgroup metrics, logs, recordings,
and the parent/five-actor seal and cleanup chains. Original collector metadata,
logs, prior artifacts and independent audit outputs are retained separately.

The exact retained server JAR SHA-256 values are control
`8f65d8c31ad3cdc80250e0b71ef6dcacd2f13640ee01dbdeada90a7ffd399ed0`
and patched
`a24fc5a816a5da8667055244e74989e1e5a5e755b43f664164a4aef5b5d89d65`.
The [package proof](https://github.com/C0fuge/kestrel/actions/runs/46837812151)
supplies the sixteen prior focused regression methods; they were not rerun here.
The [network replay](https://github.com/C0fuge/kestrel/actions/runs/46841885013)
supplies the independently reviewed four-launch correctness prerequisite. The
screen additionally runs its own fixed correctness cases before each trial's
warmup. No server package, SDK, native engine or image was rebuilt for this screen.

Independent static audits verified the original archive/collector hashes and CRC,
parent and five actor seals, owner/completion/cleanup chains, consumed prerequisite
bytes, all answer oracles and phase/worker boundaries, and 3,371 analysis value or
structure comparisons. The four orders Parquet footers each contain 100,000 rows;
their schema, generation SQL and retained hashes agree. This audit did not freshly
decode every stored Parquet cell. Runtime/package identities and recorded metric
coverage passed a further 1,343 assertions. Runtime is Java `21.0.12.1+1-LTS` in
`maven@sha256:99e61abcff91a9b1333463bd8451fb18495d6eba9250ac66a338b518f8278320`.

Server JMX was available in all four trials. Process/JVM samples number
95/94/94/94 in execution order r1-A/r1-B/r2-B/r2-A; use their retained timestamps,
not an assumed exact one-second cadence. Kernel cgroup peaks and sampled process
maxima have different scope. NIO direct pools omit other Arrow/native allocations,
and numeric server Arrow allocator usage is uninstrumented. No server allocator-zero
claim follows from the absence of allocator-leak messages.

| Trial | Cgroup kernel peak MiB | Sampled server RSS/PSS maxima MiB | Sampled server heap maximum MiB | Startup / first-query ms |
|---|---:|---:|---:|---:|
| r1-A | 1066.14 | 663.94 / 649.97 | 85.70 | 2621 / 473.158 |
| r1-B | 1020.38 | 613.05 / 600.57 | 83.57 | 2676 / 455.936 |
| r2-B | 1095.28 | 653.03 / 640.42 | 89.20 | 2908 / 628.613 |
| r2-A | 1070.16 | 663.93 / 651.78 | 87.73 | 2571 / 441.544 |

MiB is 1,048,576 bytes; proc kB values are converted using 1,024 bytes per kB.
These are whole-trial observations, including warmup. Cgroup memory.peak includes
the client, server, helpers, page cache and post-trial JFR summary; it is not server
RSS or a measured-phase-only peak. Cgroup peak and sampled server heap are lower
for B in the first pair and higher in the second; sampled RSS/PSS are lower in
both pairs. First-query time covers a fully drained SELECT 1 before
fixed cases and warmup. Startup spans launch, process identity/JAR checks and
observing the startup log marker with polling; it is not an internal startup timer.
Server NIO direct maxima are 114,688 bytes in every trial, mapped maxima are zero;
these do not establish total native/Arrow memory usage. Client memory, whole-JVM
GC logs/counters and all sixteen successful NMT snapshots remain in raw. Client
CPU includes sampling work, and the common instrumentation overhead is not isolated.

There are twelve JFR files for eight JVM process timelines: the two server
snapshots per trial are not independent recordings. Whole-trial profiles include
startup and warmup. Raw NMT, GC, pressure, network and I/O evidence retains its
availability and units. Exact physical scan MB/s, exact wire throughput and TPC-H
are outside this workload. Eight named readable native ELF roles agree; the mapped,
unlinked Netty epoll file has no readable actual ELF hash, while its packaged
resource bytes remain fixed. This does not establish complete loaded-ELF coverage.

All five owned containers exited zero without OOM and were removed with exact
absence verified. All four owned server children ended after requested SIGTERM
with exit 143, completed shutdown hooks, no forced termination and no allocator-leak
log evidence. Client allocator counts returned to zero. Main integration,
distribution readiness and adoption remain false.

## Fixed protocol

This manual hosted experiment compares the exact audited control and patched server
packages using the same original-SDK client. The successful package/network proof
is [46841885013](https://github.com/C0fuge/kestrel/actions/runs/46841885013); the
retained package source is [46837812151](https://github.com/C0fuge/kestrel/actions/runs/46837812151).
Main dependencies and application/SDK/native binaries are not rebuilt for this
screen. Only the external client and measurement helpers are compiled once.

| Setting | Fixed value |
|---|---|
| Trial order | A/B, then B/A; A is control, B is patched |
| Clients per trial | 1, 8, 32, ascending |
| Per-step warmup / measurement | 20 seconds / 15 seconds |
| Workload | Prepared complete answers; point, count, bounded self join every fourth request |
| Dataset | Original 400,000-row, four-file orders workload plus the unchanged correctness table |
| Server profile | Balanced, one DuckDB thread, zero-copy writes enabled |
| Resources | Same four pinned allowed CPUs; 8 GiB memory with no extra swap; 256 PIDs |
| Isolation | One setup actor, then a fresh owned ranked container for each trial |

Setup generates the data once with the unchanged stock driver and compiles the
same external client. The ranked containers mount exact packages, dependencies,
compiled client and generated dataset read-only, with no writable aliases. Each
has a separate cgroup so kernel memory/event/peak counters are trial-specific.
Source/input/member hashes, actual resource limits, image/JDK/JNI/runtime identity,
class providers, PID/start time and cleanup are checked and retained.

Every admitted query retains its worker, sequence, kind, key, phase times, complete
answer status, row/first/checksum oracle, logical Arrow-buffer bytes and batches.
Point answers check all four fields; count/join answers have independent literal
oracles. Warmup samples remain raw. Output buffers are flushed on failure and
interruption; the timed loop does not open a file per query. Raw request identity
is stable across paired trials.

The fixed-window completion QPS counts only queries completed before the admission
deadline. Drained QPS divides all admitted/completed work by the full start-to-drain
wall time. Latencies include late completions. Server and client CPU/query use
separate process counters over that same complete admission/drain interval, with
warmup excluded. Both throughput definitions and all phase boundaries remain in
the output, rather than assigning late completions to an artificial fixed wall.

The collector retains separate server/client process and JVM samples, heap/NIO
direct/mapped pools, GC/thread metrics, available proc/cgroup/pressure/peak/swap/I/O
and network counters, both JFR recordings and GC logs, startup/first-query timings,
flags/hardware/runtime versions and complete transcripts. Optional unavailable
metrics carry their reason and raw failure evidence. NIO direct buffers do not
measure all Arrow/native allocations; sampled maxima are distinct from kernel
peaks. Logical Arrow-buffer throughput is not physical scan or exact wire
throughput. Backend scan throughput and TPC-H are outside this mixed-query screen.
Whole-recording JFRs include initialization/warmups; phase timestamps permit later
analysis without rerunning the benchmark.

Analysis validates every raw answer independently, then preserves full and
per-query-kind distributions, both paired B/A ratios and their medians, equal-key
tail comparisons and exact overlap counts. Quantiles use sorted[floor(n*p)],
clipped to the last element. The highest QPS at tested 1/8/32 clients is reported
as an observed point, without asserting a universal saturation ceiling. Two pairs
provide descriptive screening evidence. Raw maxima depend on sample count;
equal-key populations retain scheduling and survivor-selection effects. There is
no significance, promotion or production-QPS claim and no automatic repeat or
adoption.
