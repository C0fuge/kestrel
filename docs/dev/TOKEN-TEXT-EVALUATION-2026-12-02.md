# Lazy token text evaluation, 2026-12-02

Retain the eager token representation. Lazy text passed the correctness checks,
but its small high-concurrency throughput gains did not justify slower
single-client throughput and worse short-query tails in the two-pair screen.
The candidate is not merged and no further repetitions are planned.

## Candidate and validation

Candidate `940c84842e18a9309d2df9aaa08e2570b356c1d1` replaces the package-private
token record with a source span and per-token memoized text. Lexer branches and
offsets stay unchanged. The materialized-text constructor and record-style
accessors/equality/hash/toString behavior are preserved, with no global SQL cache.
The volatile cache permits equivalent cold-race substring computations.

The [targeted FAST](https://github.com/C0fuge/kestrel/actions/runs/46799247839)
passed all 34 tests in the six requested suites, including all five new token
tests, with no failures, errors or skips. Checkstyle reported no errors. New
tests cover token kinds/offsets, comments/dollar quotes, Unicode/malformed input,
record value/null/constructor behavior, memoization and bounded concurrent reads.
The automated continuation required actual passing XML for each requested suite
before it could dispatch the performance comparison.

## Paired screen

The [A/B run](https://github.com/C0fuge/kestrel/actions/runs/46799660208) compares
baseline `fcb8fd28b8a8e532371246fe3adaa19f29a93363` with the exact candidate.
It uses two alternating pairs AB/BA, fifteen seconds at each of 1/8/32 clients,
twenty-second per-step warmups, a bounded heavy query every fourth query and
four pinned logical CPUs. Both variants use the stock dependency and the same
image pulled once within this dedicated hosted job. Actual JDK is
`21.0.12.1+1-LTS`, DuckDB `v1.5.6`. This is separate from the earlier immutable
native-distribution experiment; absolute rates across those jobs are not pooled.

All 22,697 overlapping-answer checks passed with zero mismatches: 11,370 in
pair 1 and 11,327 in pair 2. Embedded clients and server share a JVM and CPUs;
these are descriptive screening ratios, not production QPS or significance.

| Clients | QPS B/A, AB / BA | Median QPS B/A | CPU/query B/A, AB / BA | Aggregate p95 B/A, AB / BA |
| ---: | --- | ---: | --- | --- |
| 1 | 0.9775 / 0.9878 | 0.9826 | 1.0257 / 0.9982 | 1.0120 / 1.0108 |
| 8 | 1.0241 / 1.0137 | 1.0189 | 0.9772 / 0.9872 | 0.9754 / 0.9705 |
| 32 | 1.0136 / 1.0048 | 1.0092 | 0.9931 / 0.9936 | 0.9620 / 0.9795 |

## Short-query tails on matching samples

The following comparisons keep only identical concurrency/thread/sequence/query
kind/key records within each pair, with equal answer checksums and sample counts
on both sides. Equal counts do not remove scheduling or survivor-selection
effects. Quantiles and maxima are evaluated per pair rather than pooling runs.

| Clients | Kind | Matched records per side, AB / BA | p99 B/A, AB / BA | Max B/A, AB / BA |
| ---: | --- | --- | --- | --- |
| 1 | Point | 889 / 888 | 1.3028 / 1.1754 | 1.8873 / 0.9047 |
| 1 | Filtered count | 888 / 888 | 1.0491 / 1.1920 | 0.4796 / 1.0929 |
| 32 | Filtered count | 1737 / 1757 | 1.1051 / 1.0400 | 1.1487 / 1.3324 |

At one client, point p99 changes from 5.81 to 7.57 ms in AB and from 7.25 to
8.52 ms in BA. At 32 clients, filtered-count p99 changes from 113.99 to
125.97 ms and from 113.49 to 118.03 ms. Its p95 is also higher in both pairs,
with ratios 1.0289 / 1.0401. This repeated tradeoff, combined with slower
single-client throughput, is sufficient to decline the candidate for now;
two short pairs do not establish a universal regression or compiler causality.

## Evidence and limits

Original artifact `15565124458` is 22,976,484 bytes, SHA256
`2e0f6ed9d3058c9314618b36b643de6a136422794af3b7a5c99edc683210cac8`.
It retains per-query and warmup records, checksums, resource/cgroup samples,
hardware/runtime flags, image identity, startup data, Arrow bytes/batches, logs
and binary JFRs. Original artifacts and source revisions remain unchanged.

The legacy Java runner retains seven exited/exit-zero/no-OOM container states
and requests their removal, without a separate retained post-removal ledger.
Its cgroup samples contain current memory rather than `memory.peak`; sampled
maxima are not kernel high-water marks. Missing metrics are not reported as zero.
No additional run is needed to reject this candidate. Optional cgroup counter
snapshots are being improved for subsequent comparisons.

Allocation work can move from `TimeTravelClause.tokens` to `Token.text`; the
absence of an allocation at the old site would not demonstrate lower total
allocation. No such reduction is claimed here. The next investigation removes
duplicated prepared-result/parameter metadata processing while retaining the
existing lexer and schema cache.
