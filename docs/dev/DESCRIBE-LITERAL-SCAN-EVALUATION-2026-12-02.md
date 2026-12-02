# Bounded integer scanner evaluation

Decision: do not promote [PR 13](https://github.com/C0fuge/kestrel/pull/13).
Keep the baseline implementation. The experiment is correct and removes the
targeted allocations, but the available measurements do not establish an overall
performance improvement, and maximum-latency observations remain unfavorable.

The baseline is `e8fb1459075e6199c66336dceecc80d90a590a70`; the candidate is
`849cbfac930b32dd64c2a7a61facbbeb1039c6ac`. The candidate replaces only the
`[0-9]{1,9}` / `[0-9]{1,18}` integer predicate in `DescribeKey` with a bounded
ASCII scan. SQL, key construction, planning and decimal/date recognition are unchanged.

## Correctness

[FAST 46769250138](https://github.com/C0fuge/kestrel/actions/runs/46769250138)
passed 80 focused tests. [FULL 46773876328](https://github.com/C0fuge/kestrel/actions/runs/46773876328)
passed 2,193 tests with one skip and zero failures/errors; all 16 Checkstyle and
15 SpotBugs reports are clean. The original reports and logs are retained.

[Initial screening 46769784125](https://github.com/C0fuge/kestrel/actions/runs/46769784125)
used two A/B, B/A pairs at 1/8/32 clients.
[Confirmation 46771819644](https://github.com/C0fuge/kestrel/actions/runs/46771819644)
used three A/B, B/A, A/B pairs at 8/32 clients. All 341,007 raw query records
passed an independent value/checksum/bytes/batches oracle; 74,976 overlapping
paired comparisons matched. No query errors or OOM occurred.

## Allocation and timing evidence

Four first-screen JFRs show 91/69 baseline allocation samples at the numeric
matcher site and none in either candidate recording. Estimated server-thread
allocation weight per logged query falls 0.47%/0.97%. Recordings include startup,
warmups and measurement; these are sampled whole-recording estimates, not exact
measurement-phase allocation rates. Other allocations in the method remain.

The three-pair confirmation has favorable median QPS ratios of 1.026/1.034 and
aggregate p99 ratios of 0.969/0.951 at 8/32 clients. The initial two 32-client
pairs instead have about 0.7% lower QPS and higher filtered-count p99. JVM/JIT
age and hosted-runner differences limit cross-job interpretation; absolute QPS
from different hosts is never pooled.

Across all five within-host paired ratios at 32 clients, median QPS is 1.012,
p95 is 1.002 and p99 is 0.994. RSS peaks are lower in all five pairs, while heap
and GC observations are mixed. These are descriptive observations, not a causal
speedup or a proven steady state.

Maximum latency remains higher after restricting both sides to identical
`(concurrency, thread, sequence, query kind, key)` sample sets. At 32 clients,
aggregate maxima increase in four of five pairs, with median ratio 1.102;
point-query maxima increase in three of five, with median ratio 1.136.
Different completed-query counts therefore do not explain this observation.
These few maxima do not prove a production regression, but the unresolved
tradeoff is enough to withhold this small allocation optimization.

No additional repeats are planned for this candidate. Its source branch, original
artifacts, JFRs, raw CSVs, hashes and reproducible derived analyses are preserved.
Main receives this evaluation only, with no candidate runtime changes.
