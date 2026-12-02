# Arrow prefix separate-process paired screen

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
