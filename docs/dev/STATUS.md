# Server development status (cloud + local)

## Bounded integer scanner experiment (2026-12-02)

Post-lifecycle screening [46765442423](https://github.com/C0fuge/kestrel/actions/runs/46765442423)
passed every answer gate. Its two paired rounds show only indicative QPS ratios
and variable tails; no causal speedup is established. Four JFR recordings identify
integer matchers in `DescribeKey.literalOfComparison` as 0.65–0.83% of estimated
server-thread allocation weight, including warmup. Java CPU samples for that
method are sparse and native C++ execution is opaque to these recordings.

The experiment replaces only the `[0-9]{1,9}` / `[0-9]{1,18}` predicate with a
bounded ASCII scan. Old regex oracles test boundaries and mixed/Unicode text;
public describe and pruning shape checks retain their separate length limits.
SQL text, cache-key construction, decimal/date handling and planning are unchanged.
FAST correctness and paired allocation/latency measurements remain required.

## Automated checks (2026-12-02)

The prepared shutdown/footer change now includes deterministic CI orchestration:
one dispatch bound to a UUID, exact commit and attempt; bounded observation;
raw ZIP retention with SHA-256; and machine-readable test counts. Surefire,
Checkstyle/SpotBugs and standalone correctness logs are retained on success and
failure for 30 days. See [CI automation](CI-AUTOMATION.md) and
[report semantics](CI-REPORTS.md). All 110 Python helper regressions passed locally.

The new lifecycle tests no longer assert process-global native-library absence:
other tests may legitimately load DuckDB in the reused Surefire JVM. Owned-memory,
executor-return, cancellation and ordering assertions remain.

[FAST 46760956721](https://github.com/C0fuge/kestrel/actions/runs/46760956721)
passed all 44 selected regressions. [Final FULL 46761882812](https://github.com/C0fuge/kestrel/actions/runs/46761882812)
on exact `fc7b63181ec607349f05299fd71807fdda166737` passed 2,190 tests with one
skip and zero failures/errors. All three raw artifacts were retained and collected.
This checkpoint changes documentation only after that verified source revision;
no speedup is claimed.

## Current checkpoint (2026-11-28)

Integration `0b7c1ba3` adds explicit decoded dictionary query results, execution-owned
copy-cache shutdown and verified optional native-JAR screening inputs.
[PR 11](https://github.com/C0fuge/kestrel/pull/11) was integrated by a local
fast-forward after source, author/committer metadata and independent reviews passed.

[Final full CI 46185215179](https://github.com/C0fuge/kestrel/actions/runs/46185215179)
passed on that exact commit: **2,174 tests, zero failures/errors and one unchanged
JDBC scanner-extension skip**. All 276 unchanged class reports retain their counts
and multiplicities; the existing helper adds one case and six new classes add
30 cases. There are 283 class reports and 14 module totals. All 16 Checkstyle and
15 SpotBugs module results are clean. The three standalone gates pass all four
answers: 48/48 exact merged answers at both direct-memory limits and exact
100M-group answers in both memory scopes, with zero OOM kills. The original
19-entry logs ZIP passed CRC and SHA-256 checks; no XML artifact is uploaded by
the workflow on success, so this is explicitly a log-based verification.

Query clients can request `x-flight-dictionary-mode=decoded`. Result metadata and
DoGet then use ordinary value vectors, including the exercised nested and empty
results. Encoded requests retain their existing path; parameter schemas and
specialized merge restrictions are unchanged. Decoded dictionary batches use
regular IPC copies and additional Arrow buffers. Actual JDBC 19 Statement and
PreparedStatement enum/list getters pass through a separate endpoint. That
unmodified standalone driver runs in a bounded child JVM rather than contributing
its shaded Netty version resources to the parent server test classpath. The
server dependency floor and its assertions are unchanged. Delayed LZ4/Zstd
consumption and active cancellation/actual producer-return ownership also pass.

ExecutionService now closes its own lazy copy cache after transport/distributed
termination and before adapter/store teardown. It does not create a cache during
close, and closing the service prevents late cache creation/publication. The
borrowed I/O executor remains separately owned. This does not claim that every
Flight worker or detached I/O task has terminated; broader shutdown ownership is
separate work.

Optional paired native-JAR inputs require the same server source/options/classes
and verify actual driver JAR, mapped JNI and real libstdc++ identities before
warmup. Class-entry differences are reported separately from native payloads.
Existing defaults stay unchanged. Correctness in the chosen runtime and measured
whole-workload results are prerequisites for any compiler/dependency adoption.

Main push checks are separate and currently pending:
[Dev CI 46187338076](https://github.com/C0fuge/kestrel/actions/runs/46187338076),
[Catalogs CI 46187338042](https://github.com/C0fuge/kestrel/actions/runs/46187338042).
No release package, production deployment or throughput improvement is claimed.

### Previous integration

Integration `ca8bdd69` aligned statement/prepared dictionary descriptions with
DoGet, closed the test helper's owned adapter and I/O pools, and pinned four Maven
plugin calls in catalog checks. Its final and main Dev checks passed 2,143 tests,
zero failures/errors and one unchanged skip. Its main
[Catalogs CI 46063789922](https://github.com/C0fuge/kestrel/actions/runs/46063789922)
passed all 12 configured jobs, including the full catalog matrix. Detailed Java
refusal probes remain observational and include operations that get through;
this success is not a universal isolation claim.

Earlier `75a99c5e` fixes direct dictionary delivery and terminal cache acquisitions,
and adds opt-in common warmup/deadline controls. Optional CPU timing, typed
TPC-H/restart checks and raw telemetry remain; disabled stream timing creates no
CPU sampler or counter reads. Rejected literal rewrites and schema IPC caches are
absent. See [CPU timing](STREAM-TIMING-CPU.md),
[screening](OPTIMIZATION-SCREENING.md), [TPC-H telemetry](TPCH-TELEMETRY.md) and the
[literal coercion counterexample](LITERAL-COERCION-REJECTION-2026-11-27.md).

### Direct dictionary streams

DuckDB ENUM exports use dictionary indices. Direct streams now pass their live
Arrow reader as dictionary provider at both first-data and empty-result starts.
Three real Flight regressions failed with a null-provider exception before the fix;
six regular/zero-copy streams now pass, covering nulls, nested enum lists, empty
results and multiple one-row batches. Fast CI also passed all 130 selected adapter,
retry, counter and dictionary tests. Specialized copy/merge/distributed dictionary
restrictions are unchanged; JDBC value decoding is available through the explicit
mode described above.

### Local-copy cache close fix

`LocalCopyCache.close()` now fails unfinished copy promises, including queued copies whose
tasks never start, rejects acquisitions after close and wakes disk-room waiters. Local file
creation and publication share the close boundary; a source that returns after consuming an
interrupt is closed without recreating a local copy. Pending-byte reservations are released
once, and completed promises and existing lease release semantics remain intact. Close still
deletes completed copy files; callers must finish using their leases before closing the cache.
An I/O provider that ignores interruption may retain its stream until its operation returns.

The deterministic before-fix test saturated a one-thread pool and proved the second copy was
queued before close; its acquisition timed out while the 26 existing tests passed. After the
fix, all 31 focused tests and direct Checkstyle passed in an isolated Java 21 container without
network access. The exact combined fast CI passed 34 tests, and the full reactor,
Checkstyle, SpotBugs and resource gates above subsequently passed. That API-only change did not wire cache or `IoPool` shutdown into bootstrap.
The current integration adds execution-owned cache closure; borrowed/shared IO and
complete Flight-worker shutdown remain separate ownership boundaries.
The queue-cancellation ownership review was prompted by the independently inspected
[DazzleDuck executor helper](https://github.com/dazzleduck-web/dazzleduck-sql-server/blob/09d40128a46c5229d7e7c73fcf8ce4161ee8508d/dazzleduck-sql-flight/src/main/java/io/dazzleduck/sql/flight/server/StreamExecutors.java);
the cache's separate copy promises require their own completion and publication rules.

### CPU and compiler research

The [matching-concurrency CPU diagnostic](CPU-DIAGNOSTIC-2026-11-27.md#matching-concurrency-follow-up)
passes its identities, native-worker coverage, actual plans and all 33,235 answer
checks. Twenty-second warmup still does not demonstrate steady state; raw temporal
and resource evidence remains preserved. No experimental performance default changes.
The separate GCC/Clang configure-only preflight caught different GCC header versions
despite a nominal common toolchain root. Its strict library gate refused the comparison;
no native engine build or compiler-performance conclusion followed from that attempt.
[Corrected preflight 46061379966](https://github.com/C0fuge/kestrel/actions/runs/46061379966)
passes with matching GCC 14 headers/library resolution, ABI, C++ standard and common
flags. Retained automatic Clang configs confirm the earlier GCC 15 selection;
the corrected command disables those configs and selects the recorded installation.
Artifact digest, CRC, all 130 final/128 raw manifest entries and both containers'
mandatory resource snapshots were checked. The separate
[build/smoke run 46062127296](https://github.com/C0fuge/kestrel/actions/runs/46062127296)
completed both native builds but failed fetching shared extensions with HTTP 403
before correctness ran. The later
[retained-binary smoke 46184809820](https://github.com/C0fuge/kestrel/actions/runs/46184809820)
reused the exact binaries and pinned signed Avro/httpfs/Iceberg files. Stock, GCC
and Clang each pass all eight selected correctness slots, all three selected
upstream tests, JNI/runtime identities, native limits and cancellation readiness.
All original archives, manifests and failed attempts are retained. This proves
those gates on the recorded Ubuntu host/JDK runtime only. The actual Maven
screening container still needs all-three correctness checks before any native
performance comparison; compiler speed and dependency adoption remain unproven.

### Earlier correctness batch

Prepared-statement GetSchema now uses bound values; unsupported multirow parameter
uploads are rejected before IPC copying. Nested SQL block comments are handled correctly,
including a regression through a real Flight SQL client. These correctness fixes are
integrated in `25b225fa`; experimental performance switches are not enabled or included.
`fc89a55a` also fixes concurrent root-JDBC inspection in the shared-describe test and
retains both worker failures in diagnostics; its ten concurrent describe rounds and
timeouts are unchanged.

[Full Dev CI 46035230051](https://github.com/C0fuge/kestrel/actions/runs/46035230051)
passed on `fc89a55a`: 2,082 tests, zero failures/errors and one skipped,
Checkstyle and SpotBugs. Follow-up gates passed 48/48 exact concurrent distributed
answers and both cgroup memory-pressure scenarios with zero OOM kills. The workflow
installs reactor artifacts before standalone checks. No release package or production
deployment was made. See [implementation review](IMPLEMENTATION-REVIEW-2026-11-27.md).

The older dated entries below are historical checkpoints, not current pending work.

## Where things stand (2026-10-23)

- `main` = branch integration-3: integration-2 (our engine on upstream layout, cluster fixes for member loss and the
  ticket secret, DuckDB 1.4.5, hadoopfs timeout settings, extension version check) + catalog SPI + plugins s3, lakefs,
  iceberg (hadoop + REST/Gravitino), hive (HMS 3.1.3 Thrift) + stand fixes (lakeFS L-02..05, Iceberg I-06..09,
  Hive HV-07..12). Local build "int7" = this main at 4b2aa29 (eq deletes: every query reads all columns of a snapshot with equality deletes, filters kept outside the scan — correct, ~40 s per query on 1.5 M rows; see Next steps 2). Full offline build green: server 638 tests.
- Verified on the maintainer's stand (HDFS, MinIO S3, lakeFS, HMS+PostgreSQL, Gravitino 1.3.1): TPC-H SF10 22/22 via
  JDBC and the Trino plugin (checksums 9e2af63e8711 / 05bc0dc2713a), 3-node cluster kill tests, lakeFS 22/22 per
  branch/commit/tag, Hive 76/89 reference queries (rest explained), Gravitino 15 tables = DuckDB; clients: Trino plugin,
  StarRocks native connector, ADBC (separate repos).
- CI: `.github/workflows/dev-ci.yml` (push to main on code paths + manual; ~6 min): `clean verify checkstyle:check
  spotbugs:check -DexcludedGroups=perf,real-services` with the DuckDB 1.4.5 extensions from `ci-assets` (Iceberg and
  fake-S3 integration tests run; hadoopfs IT skipped). Manual dispatch with input `package=true` adds the release
  job (linux-only jar + plugins tar + START-NOTES + SHA256SUMS as pre-release `server-<version>-<sha>`); dispatch via
  the GitHub MCP `actions_run_trigger` (`gh` is not authenticated in cloud sessions). Upstream `ci.yml` is
  manual-only. Locally the JVM needs a UTF-8 locale (`LC_ALL=C.UTF-8`) or the Hive tests fail on non-ASCII paths.
- Build: `./mvnw -B clean package` (JDK 21); linux-only jar: `-Plinux-only`; plugins dir: `tools/make-plugin-dir.sh`.
  Integration tests that need real DuckDB extensions take `-Diceberg.it.extensionDir=<dir with v1.4.5/linux_amd64>`
  and `-Dhadoopfs.it.extension=<file>` (hadoopfs needs libkrb5 etc. — run that one in an AlmaLinux 8 container or
  skip it); `perf` tests are opt-in.

## Next steps (one per session)

> **ITEM 57 DONE 06d6468b (2026-11-18T13:53Z, core lane).** Main full Dev CI 44311547842 green; package 44311669381
> (`pkg/06d6468b`) green with Service cluster 44314762330, hdfs 44314767562, security 44314772794, stores 44314777714 ->
> pre-release **`server-1.0.0-06d6468b17c5`** (7 assets, 13:52Z). Next: marten reruns q14/q15/q04 on it; Q-57a open;
> no other open core item until the maintainer's next note. Branch `pkg/06d6468b` can be deleted. Details of the fix:
> Cause: Q54-1 (f1ad5b22, balanced `duckDbPreserveInsertionOrder=false` on remote data dirs). DuckDB 1.5.6 runs a
> selective filter over remote Parquet up to 1.7x slower without the insertion order (plain DuckDB + httpfs, same S3
> endpoint, 3 threads, warm: q14's month of lineitem 0.52 vs 1.55 s with the external file cache, 1.79 vs 3.07 s without;
> 50 % filter 4.66 vs 3.37 s and a full scan 3.66 vs 2.82 s favour the dropped order; EXPLAIN ANALYZE shows equal times,
> so it is in result collection). Item 53 (shared DuckDB) is neutral: per-connection balanced on the same build was as
> slow (3.3 s). Server repro (local, S3 via rclone, SF10-shaped lineitem 60 M rows / part 2 M, partial-mode ADBC scans of
> q14's shapes, server on 3 cores): before -> after q14 lineitem scan best 3.53 -> 1.95 s, q15's quarter 3.5-3.7 ->
> 2.1-2.4 s, a full 3-column scan 4.1-4.8 -> 4.9-5.1 s (the gain Q54-1 bought; +0-4 % on the stand); answers equal. Fix:
> balanced keeps the file order on every data dir again (golden setup of 5f02e5b3 reverted); explicit `false` and
> `speed` unchanged. A per-query `SET SESSION preserve_insertion_order` for filtered scans only was tried and is refused
> after the lockdown (`lock_configuration`); doing it would need a second pre-lockdown connection per session - see
> Q-57a. Main full Dev CI 44311547842 and package run 44311669381 (`pkg/06d6468b`) were in progress at session end:
> next session reads them; if green -> pre-release `server-1.0.0-06d6468b...` and `ITEM 57 DONE`; branch `pkg/06d6468b`
> can then be deleted. marten should rerun q14/q15/q04 on that build.

> **Maintainer, 2026-11-18 15:50 - ITEM 57 (core): TPC-H q14 2x slower in the default profile through the StarRocks connector.** marten's same-CPU compare (EPYC 7763, SF10, partial-mode scans from StarRocks, 22/22 correct): q14 1.79 s on `6f0aa5a026fa` -> 3.62 s on `36f3302321ba` (+102 %; slower on every runner), q15 +18 %, q04 +11 %; the speed profile is on par, the sum is 3 % faster. q14 = lineitem join part, one month of l_shipdate; StarRocks sends partial-mode scans of lineitem (date range filter) and part. Suspects in the default (balanced) profile between those builds: item 53 (balanced on the node's shared DuckDB: threads / connections per scan), Q54-1 (preserve_insertion_order=false on remote dirs), 52(b) cache cap / Q-52a budget sizing (smaller per-connection memory_limit), 55(b) (distributedAggregateMinBytes). marten is bisecting over f4feb0d5e404 / 5f02e5b35611 (in its m4-assets) - read its Open questions. Reproduce with partial-mode scans of q14's shapes in balanced (S3 cell), find the cause, fix without losing the items' gains; write `ITEM 57 DONE <sha>` with numbers and package.

> **Core next step (2026-11-18T07:45Z):** none open. Package run 44253203263 (`pkg/36f33023` = `main` 36f33023) green
> with Service cluster 44255135230, hdfs 44255139047, security 44255142307, stores 44255146545 -> pre-release
> **`server-1.0.0-36f3302321ba`** (7 assets, published 07:17Z) carries 52(b), 54, 55(a)/(c), Q-52a and 56: the build for
> the stand rerun. Branch `pkg/36f33023` can be deleted (the session's delete was refused). No open core item until the
> maintainer's next note.

> **Q-52a DONE c9d9b4f4 (2026-11-18, core lane).** Without `memoryBudgetBytes` or a cgroup limit, `HostLimits.detect()`
> caps the machine memory at 4 GiB per available core (`memoryBudget source=host-capped ... cores=16`: 754 GB host,
> 16 pinned cores -> 64 GiB); the WARN `memoryBudget=unset` fires for `host` / `host-capped` above 64 GiB only.
> Per-connection DuckDB limits are budget / connections / 1.5 (`DuckDbSizing.RSS_OVERSHOOT_PERCENT`); the 1 GiB /
> 512 MiB floors, the reserved-budget cap (items 44/46: harness 6 GB keeps 1024 MiB) and `speed`'s node-wide limit
> (sized from the split without the factor, 4402 MiB in tpch-perf's 8 GB unchanged) stay. The cluster run's shape
> (16 cores, -Xmx8g, direct 8g) now gets 4 x 6553 MiB (~39 GiB RSS at 1.5x, under the 48 GB watchdog). Side effect:
> DuckDB threads follow the lower limit (1 per GiB above 4): e.g. 64 cores / 96 GiB 16 -> 11, 48 GiB 7 -> 4; laptop
> stand 8c/16g 2201 -> 1467 MiB, 16c/24g 3942 -> 2628 MiB. Full Dev CI 44211784971 green (main f2f7832f). Q-52a / Q-51a closed (Q-52b: lane 6's, answered keep). Next: package once 54,
> 55(a), 55(c) are DONE (lanes 4/5/6); no other open core item.
> **Core, 2026-11-18T04:50Z:** 54 and 55(c) are DONE. 55(a) waits only for the maintainer's real-cluster rerun on
> lane 5's pre-release `server-1.0.0-5f02e5b35611` (package run 44231671868, `main` 5f02e5b3 = newest code commit, so
> it already holds every runtime change, Q-52a included). The core lane has nothing to package unless code lands after 5f02e5b3.

> **Maintainer, 2026-11-18 03:50 - answers Q-52a / Q-52b / Q-51a (core lane, small).** **Q-52a: options (2) + (3)** - on a host without a cgroup limit cap the detected budget at 4 GiB per available core (16 pinned cores -> 64 GiB; `memoryBudgetBytes` / a cgroup limit still win; start line `memoryBudget source=host-capped`), and size per-connection DuckDB limits with the measured ~1.5x RSS overshoot. **Q-52b: keep the cap default** (min(budget/4, 8 GiB)). **Q-51a:** marten reads in partial mode (its docs), nothing to do. Then the core lane packages once 54, 55(a), 55(c) are DONE (lanes 4/5/6).

> **Maintainer, 2026-11-17 19:20 - split:** item 52(b) (why a streaming aggregate over the 1.27 TB table needs > 48 GB; cap it) moved to lane 6; the core lane keeps 52(a) (`memoryBudgetBytes`, WARN). Package once 52(a)/(b), 53, 54, 55(a)/(b)/(c) are each DONE.

> **ITEM 52(a) DONE 183a1775 (2026-11-17, core lane; Dev CI 44111204306 green).** New setting `memoryBudgetBytes`
> (`arrowflight.memoryBudgetBytes`, env `FLIGHT_MEMORY_BUDGET`; `48g`, `48GiB`, `50GB` or bytes) replaces host / cgroup
> detection in `HostLimits.detect()`, so balanced and speed size DuckDB (and its external file cache) from it; start line
> `memoryBudget source=setting`; `source=host` above 64 GiB logs one WARN `memoryBudget=unset`; malformed / 0 fails the
> start. RSS question reproduced with DuckDB 1.5.6 + httpfs over a local range HTTP server (13 GB of Parquet, 300 M
> rows, count/min/max/sum, 4 threads): the external file cache fills to ~88 % of `memory_limit` and stays after the query
> (memory_limit 6GB: cache 5250 MiB, peak RSS 8743 MiB; 1GB: cache 910 MiB, RSS 1331 MiB; cache off: RSS 186 MiB; local
> files are not cached). So the cache is already bounded by `memory_limit` per connection; balanced's 160188MiB x 4
> connections on the 754 GB host simply let it reach 48 / 96 GB. With `memoryBudgetBytes=48g`, -Xmx8g, direct 8g the 4
> connections share ~27 GiB. RSS ran ~1.45x `memory_limit` - documented in README; no separate cache cap added (DuckDB
> has none; see Q-52a). These measurements are input for 52(b) in lane 6.

> **Maintainer, 2026-11-17 18:10 - ITEM 52 (core): explicit memory budget.** Real cluster run 2026-11-16 on `server-1.0.0-d2e27119fda4` (3 nodes, 80 cores / 754 GB each, server pinned to 16 cores, client to 16 others, -Xmx8g, direct 8g, HDFS 3.1.3 Kerberos, DataNodes `authentication,privacy`, direct SASL reads, TPC-H SF10 + a 1.27 TB table; cgroup v1 - the `systemd-run --user --scope -p MemoryMax=48G` scope gets no memory controller, so the server logs `memoryBudget source=host memoryMiB=773103 cgroupMiB=0`). Fork answers 22/22 TPC-H in all 3 rounds in every profile, 0 errors. Balanced sized DuckDB from the host: `duckdb=sizing threads=4 memoryLimit=160188MiB connections=4 budgetMiB=653041`, and its RSS grew to the bench's 48 GB (then 96 GB) watchdog on `SELECT count(id), min(id), max(id), sum(id) FROM <1.27 TB table>` (killed both times; speed with an explicit duckDbMemoryLimit=56 GiB stayed at 66.7 GB and answered). Add a setting `memoryBudgetBytes` (env `FLIGHT_MEMORY_BUDGET`, accepts `48g`) that overrides host / cgroup detection (start line `memoryBudget source=setting`), so every profile sizes DuckDB, Arrow and caches from it; and when the source is `host` and the host has > 64 GiB, log one WARN that no budget is set. Also check why a full-table count/min/max/sum over 1.27 TB needs > 48 GB RSS in balanced at all (streaming aggregate should be small): reproduce on a big generated table with a low memoryLimit; if DuckDB's buffer pool / external file cache retains read blocks, cap the external file cache within the budget. Write `ITEM 52 DONE <sha>`; package after 52-55 are each DONE.

> **ITEM 51 DONE 6f0aa5a0 (2026-11-16 20:50Z, core lane).** marten's SF10 compare on `server-1.0.0-6f0aa5a026fa`
> (marten `docs/CONNECTOR-COMPARE.md` a576386, as recorded by the orchestrator 19:58Z): 22/22 correct; `ours_rf`
> (`flight.runtime_filters.max_keys=4096`) faster in both run orders - warm sum ratio 0.937 (ours first, 43899589063,
> Intel) and 0.995 (ours_rf first, 43899594632, AMD), ~3 % order-corrected on the TPC-H sum; q21 -16/-17 %, q11
> -20/-30 %; no query systematically slower. On d2e27119fda4 (block ignored) there was no such gain. Q-51a stays open
> (the gain implies marten reads in partial mode; ARF2 bloom filters still skipped - decision for the maintainer). No
> open core item until the maintainer's next note.

> **ITEM 51 PACKAGED (2026-11-16 09:27Z, core lane) - waits for the stand numbers before `ITEM 51 DONE`.** `main`
> e2a3838f + 6f0aa5a0: the ticket's runtime filter block (field 15, `ARF1`; `ARF2` accepted, its bloom filters checked
> and skipped) narrows plain scans in **partial** mode on integer output columns (range + IN up to 4096 keys, range
> above, ANDed into the scan's WHERE: DuckDB prunes row groups / files); other queries, complete mode, other columns /
> types ignore it; malformed block -> `INVALID_ARGUMENT`; tickets without it unchanged. Format in
> `docs/integrations/starrocks.md`. Dev CI 43831943883 (main), packaging on `pkg/6f0aa5a0`: Dev CI 43834254344 (build,
> service gate, package), Service cluster 43836555978, hdfs 43836560693, security 43836564596, stores 43836569443 green
> -> pre-release **`server-1.0.0-6f0aa5a026fa`**. Next: marten's compare `paths=ours,ours_rf` (and reversed) at SF10 on
> this pre-release; check that marten's connector reads in partial mode (Q-51a). Branch `pkg/6f0aa5a0` can be deleted.

> **Maintainer, 2026-11-16 11:15 - ITEM 51: runtime join filters from the ticket (UPSTREAM-SYNC S8 - go, wire change approved).** marten `flbcef73` (opt-in `flight.runtime_filters.max_keys`) now sends StarRocks join runtime filters with the Flight ticket (field 15, block `ARF1`: IN-sets + bitsets on integer keys, cap 4096 keys); kestrel d2e27119fda4 ignores the block, so marten measured no gain. Implement: parse the block (marten's format, see marten docs/UPSTREAM-REVIEW and patch 0003; also accept upstream's `ARF2` bloom form if cheap), apply it to the scan as a DuckDB filter (IN list for small sets, min/max range + bitset / bloom check for large ones, pushed into the Parquet scan so row groups and files prune), tickets without the block unchanged (compatibility within a release), authz / Ranger unaffected (filter only narrows rows). Tests: answers equal with and without the block (TPC-H joins), malformed block refused cleanly. Measure with marten's compare `paths=ours,ours_rf` and reversed at SF10 once packaged (core packages when CI is green; this is the next build for the stand). Write `ITEM 51 DONE <sha>` with numbers.

> **ITEM 50 PACKAGED (2026-11-16 02:05Z, core lane; maintainer 04:50).** `package=true` on `pkg/d2e27119` (= `main`
> d2e27119, newest code commit: item 50) green: Dev CI 43786741509 (build, service gate, package); Service cluster
> 43788205329, hdfs 43788208920, security 43788212571, stores 43788216221 -> pre-release **`server-1.0.0-d2e27119fda4`**
> (7 assets). Next: the stand check of item 50 on this pre-release; no open core item until the maintainer's next note.
> Branch `pkg/d2e27119` can be deleted (also `pkg/7ab48cd6`).

> **Maintainer, 2026-11-16 04:50 - package `main` now (ITEM 50 from lane 3, d2e27119 / 7648bc7a, is a runtime change not in `server-1.0.0-7ab48cd6675c`).** `package=true` on a `pkg/<sha>` branch at the newest code commit of `main` as last time (main's own push run 43784755805 was refused by the service gate only because `main` moved during the build). This is the build for the real cluster this morning if it is green; no other change in this session.

> **Maintainer, 2026-11-16 01:40 - ITEM 49: upstream server changes since `cec626bbb54a` (09.11) - split over the four lanes.**
> upstream `VadimSurpin/arrow-flight-server` branch `feat/starrocks-native-integration` is at `28d6ea713b8e` (15.11), 49 commits ahead of `cec626b`; most are findings docs and connector patches, the server
> commits are split: **49(a) core (this file):** `3bb34baecbf4` httpfs connection caching (`duckDbHttpConnectionCaching`, S3),
> `1f3551f3b25a` one `streamTiming` log line per stream, `245281cee230` accurate read-only Flight SQL capabilities.
> **49(b) plugins:** `a5d6a43e9dbe` scan cancellation propagation + optional scan admission limit, `fd3c76a1d092` bounded
> retained Flight / metadata state. **49(c) catalogs:** `b85c78487f4f` + `9e8bcf5cd51d` table-statistics footers read in parallel.
> **49(d) lane 3:** `0419ac23bc0c` refresh of the distributed Parquet file inventory, `ea2f83f1a77d` long runtime IN-filters sent to
> DuckDB as a range. Rule (memory: ours vs theirs per feature): read the upstream commit, compare with what kestrel already does, keep the more effective one (measure where it is about speed; equality tests where it touches answers); never weaken our own features; own branch `fix/49x`, merge into `main` when its CI is green, then write `ITEM 49(x) DONE <sha>` here. If kestrel already does it as well or better, write `ITEM 49(x) NOT NEEDED` with the reason (one line per upstream commit). Upstream is read-only: never push there. **The core lane packages (`package=true`) once 49(a)-(d) are each DONE or NOT NEEDED** (runtime
> changes only); the lang package of 2c169a53db3b is not waiting for this.

> **ITEM 49 PACKAGED (2026-11-16 00:42Z, core lane).** 49(a)-(d) are each DONE (runtime changes: read-only SqlInfo DDL,
> opt-in `streamTimingLog`, metadata cache caps, parallel cold footers, `fileInventoryRefreshSeconds`), so `package=true`
> on `pkg/7ab48cd6` (= `main` 7ab48cd6, last code commit): Dev CI 43779798629 (build, service gate, package), Service
> cluster 43779843821, hdfs 43779846125, security 43779848053, stores 43779850715 green -> pre-release
> **`server-1.0.0-7ab48cd6675c`** (7 assets). Next: the stand check of item 49 on this pre-release; no open core item
> until the maintainer's next note. Branch `pkg/7ab48cd6` can be deleted (session push could not delete it).

> **ITEM 49(a) DONE 376c7ded (2026-11-15, core lane).** `245281cee230` adopted (SqlInfo `SQL_DDL_SCHEMA` /
> `SQL_DDL_TABLE` false; regression test `sqlInfoReportsReadOnlyCapabilities`). `1f3551f3b25a` adopted as opt-in setting
> `streamTimingLog` (default false; upstream logs it always - kept off so the per-query path gains no INFO line, item 15;
> SQL redacted before the 80-character cut; also qid). `3bb34baecbf4` NOT NEEDED: kestrel already has
> `arrowflight.s3.connectionCaching` (default true, per named store and lakeFS, covered by S3PluginTest). Dev CI
> 43770907427 green on `fix/49a`. Packaging waits for 49(b)-(d).

> **ITEM 49(d) DONE 64d566cb (2026-11-15, lane 3; test fix 7ab48cd6).** `0419ac23bc0c` adopted, kestrel form: new
> setting `fileInventoryRefreshSeconds` (`FLIGHT_FILE_INVENTORY_REFRESH_SECONDS`, default 30, 0 = start only); each node
> lists its data directory again on a thread of its own (`flight-inventory`) and publishes its inventory only when it
> changed (compared with its own copy, no map read). Not adopted from upstream: removing a stopped / heartbeat-dead
> node's inventory (kestrel keeps it so that on local disks the lost node's files fail the plan instead of leaving the
> answer). Regression test `FileInventoryRefreshIntegrationTest` (fails without the refresh). `ea2f83f1a77d` NOT NEEDED:
> kestrel has no runtime IN-filters (UPSTREAM-SYNC S8, open wire change), nothing to bound. Dev CI 43772386973 green,
> Service cluster 43770896293 green on `fix/49d`. Runtime change: counts toward the 49(a)-(d) package. Found on the way
> (pre-existing, not changed): the planner tells nodes apart by host (`HostUtils.normalize`), so two nodes of one host
> on local, unshared directories may get each other's files planned (a "No files found" error, not a wrong answer).

> **ITEM 49(c) DONE df3dae71 (2026-11-15, lane 4).** `b85c78487f4f` + `9e8bcf5cd51d` adopted, improved: cold footers of
> `ParquetAdapter.estimateRowCount` and the statistics action are read on a shared `parquet-footer` pool
> (`-DparquetFooterThreads`, default 16; new class `adapters/ParquetFooterReads`), the caller reading the first file;
> unlike upstream, fresh cached footers are summed without any pool hand-off and a single file is read inline (the warm
> planning path of point queries is unchanged), nested calls run inline, exception types are kept (action status
> mapping unchanged). Core files touched: `ParquetAdapter`, `TableStatisticsService` (maintainer exception). Dev CI
> 43770947562 green on `fix/49c`; push Dev CI on main 43774021600 green (a69848c9).

> **MAIN PACKAGED (2026-11-12 04:28Z, core lane).** `main` held unpackaged runtime changes: Q-40b-1 (2f31c071, file
> pruning off by default for a local, unshared `dataDir`), item 48 + Q3 (lane 3, 97ad4f22: dc filtered one-row
> aggregates over <= 4 pruned files computed locally; default `arrowAllocatorLimitBytes` = 75 % of direct memory) and
> item 47 (lane 4, 2c169a53: attached databases hidden from DuckDB metadata functions). Lane 3's `package=true` run on
> `main` (43147654545 on 97ad4f22) was refused by the service gate because `main` moved during the build (43149903188
> on 00da2257 was a plain build, green), so `package=true` on `pkg/2c169a53` (= `main` 2c169a53, last code commit): Dev CI 43150534816
> (build, service gate, package) green; Service cluster 43152195437, hdfs 43152198658, security 43152201884, stores
> 43152204958 (dispatched by the gate) green -> pre-release **`server-1.0.0-2c169a53db3b`** (7 assets). Next: the stand
> check of items 47 / 48 / Q3 on this pre-release (lane 3's notes: small-query mix at 32 clients under dc; start line
> `arrowAllocator limitMiB=... source=directMemory`); no open core item until the maintainer's next note. Branch
> `pkg/2c169a53` can be deleted (also `pkg/74464701`, `pkg/29f1267b`).

> **ITEM 46 PACKAGED (2026-11-11 18:20Z, core lane).** The plugins lane's item 46 (DuckDB connection limits within one
> reserved budget, qid on denial WARNs, requested SASL QOP in the start line; merged c96a1272 + CI mirror fixes) changes
> runtime behaviour, so `package=true` on `pkg/74464701` (= `main` 74464701, last code commit): Dev CI 43071198734
> (build, service gate, package) green; Service cluster 43074009015, security 43074016951, stores 43074022598 (dispatched
> by the gate), hdfs 43064709693 and Catalogs CI 43064709784 (push on `main`) green -> pre-release
> **`server-1.0.0-74464701e372`** (7 assets). Next: the stand check of item 46 on this pre-release; no open core item
> until the maintainer's next note. Branch `pkg/74464701` can be deleted (also `pkg/29f1267b`).

> **MORNING BUILD 2026-11-11 DONE (04:55Z, core lane; maintainer 00:45).** (1) hadoopfs `51b7220-afc8` is the CI /
> release default (`29f1267b`; `tools/ci/hadoopfs-pinned.sh`, sha256 `78fdd5d7...96dcef` = the `ci-assets` digest);
> (2) `fix/44` has nothing unmerged (items 44 (1)(2)(3) and 45 are on `main`); (3) `package=true` on `pkg/29f1267b`
> (= `main` 29f1267b; the run on `main` itself was refused by the service gate because the orchestrator's docs commit
> 3fb1961f moved `main` during the build) green: Dev CI 42956935228 (build, service gate, package); Service cluster
> 42955011424, hdfs 42955011583 (`sasl-direct` cell `authentication,privacy`, direct=true with afc8), security
> 42958566480, stores 42958570049, Catalogs CI 42955011409 -> pre-release **`server-1.0.0-29f1267b995f`** (7 assets).
> Next: the stand + the independent cluster check on this pre-release; no open core item until the maintainer's next
> note. Branch `pkg/29f1267b` can be deleted.

> **Maintainer, 2026-11-11 00:45 - FIRST at the 2026-11-11 morning session (~04:00Z): the newest build.** Before
> anything else: (1) make hadoopfs **`51b7220-afc8`** the CI / release default (extension repo release; afc7 = AES
> cipher option for privacy, afc8 = several QOPs like `authentication,privacy` chosen by the client's order) - it is in
> `ci-assets` as `hadoopfs-v1.5.6-afc8.duckdb_extension`; (2) if the plugins lane's `fix/44` is green but not merged,
> merge it (item 44 (1)(3) at least); item 45 is on `main`; (3) Dev CI `package=true` on `main` and a STATUS Log line
> with the pre-release id. This build goes to the real cluster; the maintainer's stand + the independent cluster check
> follow.

> **Q-43m answered (maintainer 2026-11-11 00:05): fixed as ITEM 44 in the plugins lane** (parts (1), (3) merged
> 2335ddc6, balanced 22/22 at 1024 MiB on the harness shape; part (2) Ranger staleness open there). No open core item
> until the maintainer's next note.

> **BUILD FOR THE REAL CLUSTER DONE (2026-11-10 17:18Z, core lane; maintainer 11:30).** `package=true` on `pkg/2ff22144`
> (= `main` 2ff22144: 40(a), 40(b) DONE 135e6dac, 41 + follow-ups, merged parts of 42 / 43) green: Dev CI 42857169249
> (build, service gate, package); Service cluster 42860270956, hdfs 42860277541, security 42860284292, stores
> 42860290386 -> pre-release **`server-1.0.0-2ff221447b5d`** (7 assets). Next: the stand + the independent cluster
> check on this pre-release; no open core item until the maintainer's next note. Branches `pkg/2ff22144`,
> `pkg/37bf9401` can be deleted.

> **ITEM 41 DONE (2026-11-10 08:40Z, core lane).** `package=true` on `pkg/37bf9401` green (Dev CI 42777511119;
> Service cluster 42777497907, hdfs 42777501115, security 42777504125, stores 42777507448) -> pre-release
> `server-1.0.0-37bf9401d77c` (7 assets). Steps: (1) hadoopfs `51b7220-afc6` is the CI / release default; (2)
> `hdfsSaslDataTransfer=auto|on|off` (auto: afc6+ and `dfs.data.transfer.protection` + kerberos in LIBHDFS3_CONF ->
> direct SASL reads of non-local blocks, no copies; start line `hdfs=saslDataTransfer mode=auto direct=true`); (3)
> CI topology `sasl-direct`. **Since 2026-11-10 09:00Z the `sasl-direct` cell runs `authentication,privacy`** (the
> real cluster's DataNode value, maintainer's 11:25 answer; `SASL_DIRECT_PROTECTION` overrides): Service hdfs
> 42785951630 (db35b57a) green, both profiles `direct=true transferProtection=authentication,privacy` - afc6 works
> with several QOPs, no fallback needed. The branch `pkg/37bf9401` is still there (the session could not delete it).
>
> **11:00 note (too-old hadoopfs fails clearly) DONE (`004d844e` + golden-test fix `7b36459b`).** Cause of
> `Statement was closed`: DuckDB's JDBC driver closes a statement whose SET it refuses (checked with duckdb_jdbc
> 1.5.6.0), and the setup tried `SET hdfs_metadata_cache_ttl_ms` on afc3. The setup now reads the extension's version /
> `hdfs*` settings first and sends only what the build has; WARN `hdfs=extensionTooOld version=... need=51b7220-afc4
> ttlMs=... metadataCache=off`. **Not done: refreshing `duckdb-extensions-v1.5.6.tar.zst` in `ci-assets`** with afc6 -
> the session's permission rules refused changing that shared release asset. For the maintainer: rebuilt set (same 4
> files, hadoopfs replaced by afc6) has sha256 `4e4eda87eb4684c926936e9765e34ae4a61587bce89f4b3528f64154e2d26777`
> (zstd 19, 36.9 MB); recipe: extract the set, `tools/ci/hadoopfs-pinned.sh <dir>`, repack. CI does not need it
> (`hadoopfs-pinned.sh` swaps the file in every job).
>
> **Item 41 follow-up (2) DONE (2026-11-10 10:30Z, core lane; `7e716797` + `a8ded50d`).** On the direct SASL path
> every query logs `hdfs=reads files=N direct=true nodeLocal=A remote=B remoteBytes=C unknown=D` (partial tickets in
> `readParquet` / the join path; complete answers in `completeFromCopies`, from the same pruning Q-42 now does there);
> `files=0` lines (no table, merged, refused) as on the copy path. Locality: `HadoopDataStore` remembers each listed
> file's local bytes (views refresh, inventory, planning listings; LRU 200 000 files); a file not remembered lists its
> table directory once. Service hdfs 42794862424 (attempt 2; attempt 1's ha-krb-sasl balanced failed in setup, 1 s)
> green: sasl-direct balanced 402 of 402 queries with a line, 367 direct lines, remote files 841, unknown 0. Dev CI
> 42794847349 green. Not measured: whether the per-query count costs anything on the real cluster's point queries
> (no storage call when the file is remembered).
>
> **Next for the core lane:** (1) DONE 17:18Z (see top); was: as soon as the catalogs lane writes "ITEM 40(b) DONE": Dev CI `package=true` on `main`
> (the build for the real cluster, maintainer 11:30); (2) DONE above; was: item 41 follow-up from the 11:25 answer - one
> `hdfs=reads` line per query on the direct SASL path (files read node-local = all blocks on this node's DataNode vs
> remote by block hosts, remote bytes if cheap), then re-enable the per-query check for `sasl-direct` in
> `tools/ci/service-hdfs-cell.sh` (line ~754). Today the line is written only when `ParquetAdapter.localCopies()` is
> true (`ExecutionService.copies`, `logNoFileReads`, `logRefusedReads`, `completeFromCopies` returns early): the direct
> path needs its own count from `store.readableHere(file)` over the query's files (partial tickets: the ticket's files;
> complete: `QueryTables` + listings) without new NameNode calls per query where the listing cache already has hosts.

> **ITEM 39 DONE (2026-11-10 06:34Z, core lane).** Dev CI `package=true` 42764387193 on `ci/core-39pkg2` (894afb9b,
> = main) green incl. the service gate (Service hdfs 42764375265, cluster 42767259358, stores 42767268942, security
> 42767265035); pre-release `server-1.0.0-894afb9b48c4` (7 assets). **Next for the core lane: item 41** (afc6 into
> `ci-assets` waits for the maintainer's upload), item 40(b) after it. The stand + the independent cluster check
> follow on this pre-release.

> **Maintainer, 2026-11-10 00:10 - ITEM 39, last step before `package=true` (core lane).** All four parts are on `main`
> (39(c) DONE bf72114c). Before packaging:
> (1) **hadoopfs `51b7220-afc4`** (extension repo release, DuckDB v1.5.6; file-status + located-blocks cache, lazy open
> from cached blocks, correct mtimes; NameNode RPCs per repeated point query measured down there) is in `ci-assets` as
> `hadoopfs-v1.5.6-afc4.duckdb_extension` (sha256 64a97a6b08e1f725c980d46f25d664a1c3edde8a73b624ac31bdc75f9095942c).
> Make it the CI / release default instead of afc3.
> (2) New optional server setting `hdfsMetadataCacheTtlMs` (`arrowflight.hdfs.metadataCacheTtlMs`, env) -> DuckDB
> `SET hdfs_metadata_cache_ttl_ms` on every connection; **default 30000 when the data dir is hdfs://**, 0 = off; start
> line `hdfs=metadataCache ttlMs=...`. Measure `hdfs-point-perf.yml` opens / RPCs per query again.
> (3) **Answer Q11: yes** - `duckDbExternalFileCache=true` becomes the balanced default on HDFS, provided the afc4 mtime
> check holds on the point cell (a rewritten file is read fresh); document it in START-NOTES / CHANGELOG.
> Then Dev CI `package=true` and "ITEM 39 DONE". The stand + the independent cluster check follow.

> **Maintainer, 2026-11-10 11:30 - THE BUILD FOR THE REAL CLUSTER = the package right after "ITEM 40(b) DONE"
> (corrects the 11:20 note).** Item 41's own `package=true` may go out as an intermediate pre-release. Then, as soon as
> the catalogs lane writes "ITEM 40(b) DONE" (merged into `main`), run Dev CI `package=true` on `main` before any other
> core work, with everything else that is merged and green there by then (40(a), 41, and whatever parts of 42 / 43 are
> merged); do not wait for unfinished parts of 42 / 43. STATUS Log line with the pre-release id.

> **Maintainer, 2026-11-10 11:00 - small, with item 41: a too-old hadoopfs must fail clearly.** `894afb9b48c4` started
> with the afc3 extension (the `ci-assets` extension set) fails `IllegalStateException: DuckDB cannot be set up for
> the data store: Statement was closed`. At start, check the loaded hadoopfs version / that `hdfs_metadata_cache_ttl_ms`
> exists; if not, WARN `hdfs=extensionTooOld version=... need >= 51b7220-afc4` and run without the metadata cache (or
> fail with that message) instead of the closed-statement error. Also refresh the `duckdb-extensions-v1.5.6.tar.zst`
> set in `ci-assets` with the pinned hadoopfs so other users of the set get it.

> **Maintainer, 2026-11-10 08:20 - ITEM 41 (after item 39 is packaged; core lane, may be split): DuckDB reads SASL
> DataNodes directly.** The extension repo released hadoopfs `51b7220-afc5` (listing cache: a repeated point query with
> a glob makes no NameNode call) and **`51b7220-afc6`: SASL data-transfer protection on the read path** (DIGEST-MD5 on
> the block token, authentication / integrity / privacy; Kerberos single-node HDFS 3.4.1 with
> `dfs.data.transfer.protection=privacy`: an 11-block file read fully and by point reads, identical; a plain read
> refused). Settings: `dfs.data.transfer.protection` + `hadoop.security.authentication=kerberos` in LIBHDFS3_CONF.
> Not yet: AES cipher negotiation (3des wrap now, slower), `dfs.encrypt.data.transfer`, write path.
> (1) Take afc6 into `ci-assets` (I upload it) and make it the default. (2) When the extension supports SASL data
> transfer (version check or a probe read of a non-local block at start), the `shortCircuitOnly` mode is not needed:
> plan files to any node, read non-local blocks directly, keep node-local copies only as a fallback (setting
> `hdfsSaslDataTransfer=auto|on|off`, start line `hdfs=saslDataTransfer ...`). (3) CI: the sasl-cluster cells with
> copies off must pass TPC-H 22/22 plain + spread set exact, and a timing of spread scans copies vs direct.
> "ITEM 41 DONE" with `package=true`.

> **Maintainer, 2026-11-10 00:25 - ITEM 40 (after item 39 is packaged): close the gap to GizmoSQL.** The compare
> harness now runs GizmoSQL v1.42.2 (Flight SQL server on the same DuckDB v1.5.6, C++), results in the performance
> repo `results/FRESH-gizmo-deafc861cce3.md`: 22/22 everywhere; **S3 TPC-H SF10: gizmo 33.5 s vs our speed 50.4 s
> (1.48-1.51x, every round)**; local: gizmo level/ahead of speed (TPC-H 1.01-1.07, small-query mix steps take speed
> 1.19-1.41x gizmo's time, load 0.85-1.00) at 0.2-0.8 of speed's memory; local small c1 p50 speed 1.16-1.18x balanced
> (confirmed regression). Split, in parallel:
> - **(a) plugins lane, branch `fix/40a-s3`:** S3 SF10 - compare DuckDB settings/pragmas and the S3 read path
>   (gizmo uses plain DuckDB httpfs; diff `SELECT * FROM duckdb_settings()` of both servers in the harness, threads,
>   external file cache, prefetch, `s3_*` settings, statement cache / per-query view setup) and fix ours.
> - **(b) MOVED to the catalogs lane (2026-11-10 10:40, `CATALOGS-STATUS.md`):** per-query overhead of small queries (Java/Flight path vs DuckDB time: profile the small set,
>   speed c1 regression vs balanced) and memory of speed vs gizmo.
> Each part: measure with the harness against gizmo (the performance repo can run a wave on request), "ITEM 40(x) DONE".

> **HDFS NameNode failover bug (2026-11-09, found by lane 3, fixed by the core lane in `2429782f`: Dev CI 42638389703 green, Service cluster 42638482163 13/13 incl. hdfs-ha loss).** Cause
> (libhdfs3 source, `NamenodeProxy.cpp` `NAMENODE_HA_RETRY_*`): on a standby NameNode libhdfs3 switches to the other
> one and tries again at most `dfs.client.failover.max.attempts` (15) times **without pausing**, so while `haadmin
> -failover` has left both NameNodes standby it gives up within milliseconds (the Java client sleeps 0.5..15 s between
> tries). Fix (server, no status-code change): `DuckDbAdapter.retryOnStandby` runs a query again after 0.5 / 1 / 2 / 4
> / 8 s when the standby refusal came before anything was sent (prepare, catalog view, execution before the first
> batch); log `duckdb=standbyRetry`. **Lane 3 (D16):** rerun `service-cluster.yml` (hdfs-ha loss) on `main`; if it
> is still red, look for the failing answer's `duckdb=standbyRetry` lines (none = the refusal came from a path not
> covered, e.g. after the first batch or in GetFlightInfo). Long term: a pause in libhdfs3's HA retry (patched
> hadoopfs build, outside this repo). Before the fix the cell was intermittent (red in 2 of 3 runs; push
> run 42635146358 on `ace241be` green).

> **ITEM 39(a) DONE (2026-11-09, core lane): part 1 `ffe0b1d2` (Dev CI 42620776092), part 2 `53647b1a` + test fix
> `655bec3a` (Dev CI 42628870401 red on the test, 42630578494 green).** Part 1: an ambiguous plain name is `INVALID_ARGUMENT: Table orders exists in schemas orders, tpch:
> qualify it ...`; server setting `defaultSchema` (`FLIGHT_DEFAULT_SCHEMA`). Part 2: per-session schema - Flight SQL
> session option `schema` (SetSessionOptions; unknown schema -> INVALID_VALUE, empty unsets) or call header `schema`
> (JDBC URL `...?schema=tpch`; header before session option, both before `defaultSchema`). Implemented as a text
> rewrite (`ExecutionService.qualifyForSchema`) at every SQL entry (statement, prepare, schema calls, plain
> descriptors), before access checks, instead of the suggested `SET search_path` on the pooled connection: tickets,
> prepared handles, the HDFS `qualifyPlainNames` step and dc peer calls then carry `schema.table` with no ticket
> format change and no connection state to reset. Safety: DuckDB's parse (`QueryTables`) of the rewritten text must
> show no plain name of that schema (token check when it cannot parse); else `INVALID_ARGUMENT ... qualify it
> (schema.table)` (test: a named window hiding the FROM name). Tests: `PlainNameSchemaIntegrationTest` (+3: header in
> both modes + prepared, session option, missed name), `TableReferencesTest`. Remaining for "ITEM 39 DONE": (c) on
> `main`, then the core lane's `package=true`. **For the stand:** JDBC `...?schema=tpch` or `-DdefaultSchema=tpch`
> should give TPC-H plain names 22/22.
>
> **Item 39 (b) note (core lane, pushed before the split was seen, `39f84617`):** `HostLimits` reads the process's own
> cgroup and its parents (was the mount point only); start log `memoryBudget source=cgroup|host memoryMiB= hostMiB=
> cgroupMiB= cgroup=`. Dev CI step (speed server in a `MemoryMax=3G` scope): `source=cgroup memoryMiB=3072`, 100 M-group
> aggregate exact in 4.0 s, scope peak 2.86 GB, oom_kill 0. **Caveat:** on the runner the JDK (21.0.13) already
> reported 3072 MiB for the host as well (`hostMiB=3072`), so that step passes without the fix too; the regression
> test is the unit test (`DuckDbSizingTest`). On the stand, the `memoryBudget` line (or the old `duckdb=sizing
> memoryMiB=`) decides: if memory already read ~48 GB there, the RSS overshoot has another cause (memory outside
> DuckDB's `memory_limit`). Handed to the plugins lane in `PLUGINS-STATUS.md`.

> **Maintainer, 2026-11-09 16:30 - ITEM 39 IS SPLIT ACROSS FOUR LANES, worked in parallel (maintainer exception to the
> lane scope limits for this item only).** Each part on its own branch, each branch merged into `main` by its lane when
> its CI is green (rebase on `origin/main` first, small commits, keep both sides of CHANGELOG conflicts, never rewrite
> another lane's commits):
> - **(a) core lane (this file), on `main`:** plain names via a default schema + clear ambiguity error.
> - **(b) plugins lane (`PLUGINS-STATUS.md`), branch `fix/39b-memory`:** speed / dc memory budget from the cgroup limit.
> - **(c) catalogs lane (`CATALOGS-STATUS.md`), branch `fix/39c-point`:** balanced point/small-query collapse on HDFS +
>   speed point-query rate (may touch the small-query path, ExecutionService, DuckDbAdapter, catalog views).
> - **(d) lane 3 (`LANE3-STATUS.md`), branch `lane/distributed`:** dc small-query tails + the 2 GiB allocator cap on
>   concurrent dc scans.
> Each lane writes "ITEM 39(x) DONE" (x = a/b/c/d) in its own STATUS Log with the merge commit. When all four are on
> `main`, the core lane runs Dev CI `package=true` and writes "ITEM 39 DONE". Details of every part: the item 39 note
> below.

> **Maintainer, 2026-11-09 16:00 - BUG FIRST, ITEM 39: results of the real-cluster benchmark (build `35c15ab226b9`).**
> Cluster: 3 DataNodes (80 cores, 754 GB each; server pinned to 16 cores, 48 GB cgroup scope, -Xmx8g, 8g direct),
> HDFS with `dfs.data.transfer.protection=authentication,privacy`, Kerberos, short-circuit; first node holds 100 % of
> the blocks (0 copies needed: 441k / 1.3M / 1.7M files short-circuit in bal / speed / dc). Data root has several
> schemas: `tpch` (SF10), a 1.27 TB single table `events.events`, and other schemas whose table names collide with
> TPC-H (`orders.orders` next to `tpch.orders`). Upstream for reference: TPC-H 0/22, dies under load.
> (a) **Plain names that exist in two schemas fail as "does not exist":** TPC-H with plain names 10/22 in every fork
> variant; q03 q04 q05 q07 q08 q09 q10 q12 q13 q18 q21 q22 fail `NOT_FOUND: Catalog Error: Table with name orders does
> not exist!` (prepare). Resolve plain names through a default schema (session/connection property, e.g. Flight SQL
> `catalog`/`schema` connection options or `SET schema`, plus a server setting `defaultSchema`); if a plain name is
> ambiguous without one, refuse with `INVALID_ARGUMENT: table orders exists in schemas orders, tpch: qualify it or set
> a default schema` - never "does not exist". CI: a second schema with an `orders` table.
> (b) **speed / dc ignore the cgroup memory limit:** on the 1.27 TB table (`SELECT count(id), min(id), max(id),
> sum(id) FROM events.events`, filtered sums, GROUP BY) the speed server grew to 49.4 GB RSS (dc 50.5 GB on all three
> nodes) and was killed by the 48 GB budget; balanced answered all 6 (b03 1236 s, b04 2924 s, b05 2604 s) at 4.6 GB.
> The node-wide DuckDB memory limit of speed is derived from host RAM (754 GB) instead of the cgroup / container limit
> (`/sys/fs/cgroup/memory.max` of the process, cgroup v1 `memory.limit_in_bytes`) and MaxDirectMemory/heap. Derive it
> from the effective limit; log `memoryBudget source=cgroup|host`. CI: a cell with a cgroup limit far below host RAM
> and an aggregate over data larger than the limit (spill, no OOM kill).
> (c) **balanced small/point queries collapse on HDFS:** closed-loop point queries (`point_orders`, `point_lineitem`,
> `count_filter` on tpch SF10) bal 24.5 / 22.6 / 27.2 / 25.8 / 13.1 q/s at 1 / 8 / 32 / 64 / 128 clients, p95 14.8 s at
> 128, server CPU only 2-6 cores busy (not CPU-bound: a lock or per-query HDFS metadata/view work); speed 31-192 q/s,
> dc 35-245 q/s; upstream 32 / 192 / 468 / 462 / 448 q/s (with 2-10 % errors from 32 clients). Small-query classes:
> bal c32 p95 2.6 s / p99 6.0 s vs speed 0.38 / 1.0 s. Profile where balanced waits (thread dumps under 32 clients on
> HDFS), and bring speed's point-query rate towards upstream's (~460 q/s on 16 cores) - per-query HDFS listing /
> footer / view work is the suspect; reuse it across queries.
> (d) dc (speed + distributedComplete): small-query p99 1.3 s at 8 and 8.2 s at 32 clients (speed 0.17 / 1.0 s);
> 8 concurrent full scans: 2 errors (`Unable to allocate buffer ... Current allocation: 2147231193` - a 2 GiB
> allocator cap although direct memory is 8g - and `INTERRUPT Error: Interrupted!`) - check item 35's fix covers the
> 2 GiB cap.
> Each with tests + CI, `package=true`, "ITEM 39 DONE".

> **Item 38 (2026-11-07, core lane): (1)-(4) done in code and CI (`b69660b9`); pre-release `server-1.0.0-b69660b9260a`
> published** (branch `pkg/b69660b9`: Dev CI 42403052289 incl. package, Service cluster 42403042241, hdfs 42403044908,
> security 42403047248, stores 42403049750 green; push Dev CI on main 42403022881 green). (1) Without `hdfsKerberos*`
> a KEYRING/KCM cache is checked with `klist -s <cache>`: WARN `hdfs=noTicketCache cache=<name> checked=true|false`
> when it holds no valid ticket or klist is missing. (2) The drain waits (>= 1 s grace) for calls the stop gate
> still counts after Flight terminated; still-running calls -> WARN `shutdownDrain=timeout ... methods={DoGet=n}:
> these calls are cut`; the done line ends `runningCalls=0`. Root cause not proven on the stand (likely a DoGet
> started after the gate went idle, or its end reached the gate on the call executor after the transport closed).
> (3) `distributedComplete=fallback` reason is its first line (`(+n lines)`); on a stopping (deregistered) node INFO
> `stopping=true`. (4) START-NOTES describe the stop log as written (no per-query line for refused queries).
> **For the stand:** rerun the item 37 stop-under-load and keytab-less KEYRING start on `server-1.0.0-b69660b9260a`;
> expect no `runningCalls=1` on a `done` line, the KEYRING WARN, a one-line INFO fallback; then "ITEM 38 DONE".

> **Maintainer, 2026-11-07 21:00 - ITEM 37 DONE (stand, `06c5adc7d7c9`).** ~30 000 hash-checked answers, none wrong.
> Ranger off -> `UNAUTHORIZED` (PERMISSION_DENIED) + one WARN `result=denied`, 0 stacks, answers again +3.4 s after the
> policy is back (was +45 s); stop under load: 0 ERROR / Filesystem closed / Rejected / leak, 1337 and 2997 clients
> got 'The server is stopping', 22 stack lines per stop (was 605-655); refusal WARN SQL once; noTicketCache WARN at
> start; regression 6 x 117/117, 8 DC scans + 32 clients at 512m direct 0 errors. ITEM 38 (minor, logs/hints):
> (1) no start hint when the krb5 default cache is KEYRING/KCM and no `hdfsKerberos*` is set (`default_ccache_name =
> KEYRING:persistent:%{uid}`, no ticket.cache.path): extend the noTicketCache check to non-FILE defaults;
> (2) a drain may end with `runningCalls=1 methods={DoGet=1}` (privileged, under load; no client error) - wait for
> DoGet streams too or log which call was cut;
> (3) on the stopping node one `distributedComplete=fallback` WARN carries a 21-line stack in its reason
> (`UNAUTHENTICATED: Internal calls are accepted from live cluster members only`) - one line, and expected during stop
> (INFO);
> (4) per-query `result=stopping` lines do not exist (only `refusedQueries=` in the drain line) - fine, but make
> START-NOTES match the code. `package=true` when done, "ITEM 38 DONE".

> **Done 2026-11-07 07:05Z (core lane): pre-release `server-1.0.0-06c5adc7d7c9` published** (code = item 37 (a)-(d),
> `4264bed7` + docs). All runs on branch `pkg/06c5adc7`: Dev CI 42348141046 (build, service-gate, package green),
> Service cluster 42348149036, hdfs 42348150642, security 42348152343, stores 42348154085 green. **For the stand:**
> rerun 37 (a)-(d) on `server-1.0.0-06c5adc7d7c9`, then "ITEM 37 DONE". Next package=true: `tools/ci/package-release.sh
> [commit]` (branch `pkg/<sha>`, dispatches everything at once; `main` may move meanwhile).
>
> ~~**Orchestrator, 2026-11-07 05:55Z - item 37 `package=true` produced no pre-release (bug-first, process).**~~ Dev CI
> 42343340513 on `4264bed7`: build green, `service-gate` failed: no service-*.yml run on `4264bed7` and main moved on to
> `99949670` (the `[skip ci]` lock/unlock commits), so `package` was skipped. Dispatch the four service-*.yml and the
> `package=true` Dev CI on one commit (a branch at that commit, or main with no push in between), then point the stand
> at that pre-release.

> **Item 37 (2026-11-07, core lane): (a)-(d) done in code and CI (`04637d9e`..`35d9420a`); Dev CI 42342174052 green;
> Service hdfs 42342173100 green (all 10 cells).** (a) Storage refusals (`Permission denied` from HDFS/Ranger in a `RemoteException` /
> `AccessControlException`, DuckDB's IO error, Java's `AccessDeniedException`) are `PERMISSION_DENIED 'Schema or
> table access denied: the storage refused to read the table's files'` with one WARN `query=denied` /
> `result=denied` line naming the storage's reason (not sent to the client); a failed Kerberos login
> (`AccessControlException: Client cannot authenticate`) stays a server error. A view that failed to be created is
> created again by the next query naming it (all every 30 s), and meanwhile its queries get the view's error instead
> of "does not exist". Found and fixed by the new CI stage: one table with unreadable files **failed the server's
> start** (catalog load read every footer; now `catalog=footerUnreadable` WARN, table stays listed and denied), and
> such a table stayed denied for up to 60 s after its permission was back (views now refresh every 5 s while a table
> cannot be described). (b) Stop order: leave the pool -> `StopGate` (gRPC interceptor) answers new GetFlightInfo /
> PollFlightInfo / GetSchema / DoPut / DoExchange `UNAVAILABLE 'The server is stopping; retry the query'` while the
> running calls finish -> Flight shutdown -> close (shutdownNow after 3 s) -> DuckDB, stores, allocator. The stop
> runs as a Hadoop shutdown hook ahead of Hadoop's FileSystem close (`Filesystem closed`). The Flight call executor
> is ours and shut down after termination (FlightServer.shutdown() shut its own down under running calls:
> `RejectedExecutionException` + `RST_STREAM INTERNAL_ERROR`, found by the CI stage). `io.grpc.netty` JUL logger at
> SEVERE from the stop on. (c) Multi-table refusal reason is `Can only select from ONE table, but got <n> tables`
> (no SQL), so the WARN carries the SQL once. (d) WARN `hdfs=noTicketCache` at start when LIBHDFS3_CONF says
> Kerberos, no `hdfsKerberos*` is set and the ticket cache the extension reads is missing (keyring/KCM not checked).
> **CI stage** (Service hdfs, ha-krb / ha-krb-sasl balanced, HDFS permissions now on in those cells): stop under 8
> query threads (stand: 0 `result=stopping`; CI: 59 / 27 stopping answers, drain done in ~0.35 s, 0 bad lines, every
> failure UNAVAILABLE) and a server started with tpch.nation `chmod 600` (denied with one WARN, other tables answer,
> answers again after `chmod 644` without a restart). **For the stand:** rerun 37 (a)-(d) on the `package=true`
> build of this unlock commit, then "ITEM 37 DONE"; one `stop` note: a DoAction call may still count as running when the drain ends (`methods={DoAction=1}`
> once in CI, harmless).

> **Maintainer, 2026-11-07 02:20 - stand re-check of `6384bc55b173`: ITEM 35 DONE, item 36 (1) (2) (5) done; ITEM 37 =
> the rest of 36.** No wrong answer in ~24 000 hash-checked answers; DC small disk 12/12 + 8/8, 0 deleted-open copies;
> 8 DC scans at 512m direct 16/16 + 6935 small 0 failed (waits instead of errors); keytab start with
> `hdfsKerberos*` + FILE cache answers, KEYRING/KCM fails at start with the cause; NN host crash with the START-NOTES
> client settings: slowest 26.6 s; regression 6 x 117/117. Egret ACCEPT 6384: SHIP. Item 37:
> (a) **Ranger denial** still `INTERNAL: Query execution failed: RemoteException: Permission denied: user=flight,
> access=EXECUTE, inode="/data/parquet/tpch":hdfs:hdfs:drwxr-x---` (SASL) with ERROR + ~109 stack lines, no
> `query=denied`; on privileged DataNodes it is `INVALID_ARGUMENT: Catalog Error: Table with name lineitem does not
> exist!` (the views failed) and after the policy is back the node answers only after +45 s. Map a RemoteException
> unwrapping to AccessControlException (and DuckDB's "Permission denied" IO error) to PERMISSION_DENIED with one WARN
> `query=denied`; views that failed on permission must be re-created on the next query (not "does not exist").
> (b) **Node stop under load** (3 servers speed + DC, 32 clients, `podman stop -t 25` of one server): 0
> `result=stopping` lines, clients only get `UNAVAILABLE: io exception`; the node logs 6-10 Netty WARN
> `NettyServerHandler$5.operationComplete()` with `RejectedExecutionException ... [Shutting down]`, 5 ERROR
> `Query execution failed: IOException: Filesystem closed` (Hadoop FileSystem closed before the drain ends) and once
> `Error closing allocator / IllegalStateException: Memory was leaked by query. Memory leaked: (829)`; 605-655 stack
> lines per stop. Fix the shutdown order: stop accepting -> drain running queries (answer new ones UNAVAILABLE 'The
> server is stopping; retry the query') -> close Flight -> close Hadoop FileSystem / allocators; shut gRPC executors
> without Netty stacks; no allocator leak.
> (c) Partial-mode multi-table refusal WARN still carries the SQL twice (the rewritten SQL inside `reason='... Can
> only select from ONE table, but got query: ...'` and then `query='...'`, up to 2.3 kB per line): put only the
> original SQL once.
> (d) Keytab-only start without `hdfsKerberos*` (no ticket cache): starts, every query `Table ... does not exist`
> (log `views=createFailed error='IO Error: Unable to connect to HDFS'`): WARN at start (or fail) when HDFS uses
> Kerberos and no readable ticket cache is found.
> CI for each; `package=true`; "ITEM 37 DONE".

> **Item 36 (4) (2026-11-06, core lane): rest of the log noise done in code and CI (`e7b4bfa6`, Dev CI 42264944379 green).** (a) Node stop: a query
> meeting a stopped pool (`RejectedExecutionException` anywhere in its causes: execution, describe, schema) logs one
> WARN (`result=stopping`, `query=failed` / `schema=failed`) and answers `UNAVAILABLE 'The server is stopping; retry
> the query'` instead of ERROR + stack + INTERNAL; a stream starting during stop skips its cancel check instead of
> failing (`DuckDbAdapter.scheduleOrSkip`). Which pool threw on the stand is not known (no stand log); the mapping is
> generic, so every source is covered. (b) `pool=queueGrowth` at most once per 10 s per node (`LogRateLimit`), with
> `peakQueued=` / `suppressed=`; the I/O pool is now its own class `IoPool`, and a task it refuses after stop no
> longer stays counted as active. (c) `views=unreadableTable` is INFO with "queries read node-local copies of its
> files" when `hdfsLocalCopyDir` copies are on. (d) Not done: "SQL twice" in the refusal WARN - the `first=true`
> refusal line carries the exception stack, whose DuckDB message repeats the SQL; now on one line apart from the
> stack. Needs one stand log line to confirm which record it is. **For the stand:** stop a node under load: expect
> `result=stopping` WARN lines, no `RejectedExecutionException` stacks; 32 clients: <= 1 `pool=queueGrowth` per 10 s.
> **Next for item 36:** stand rerun of the `package=true` build ((1) leak, (2) keytab start, (4) logs), then "ITEM 36
> DONE" from the maintainer.

> **Item 36 (2026-11-06 17:40Z, core lane, `9b9875c0` / `06e3c0e5` / `ba8b5d82`): (1) CI cell done and green, (2)
> done in code, (4) one-line part done; Dev CI 42255936543 green.** (1) Service hdfs 42255067021 (all 10 cells green) has a new
> last stage in the sasl-cluster speed cell: three servers as on the stand (`resourceProfile=speed`,
> `distributedComplete=true`, `hdfsLocalCopyDir=/lcopy` on a 60 MiB tmpfs each, default reserve; the largest lineitem
> file is 52 MB), eight complete queries over `chunks.lineitem` (no node holds a file whole) twice: 16/16 exact, 16
> merged, 14 `oneStreamPerNode`, 2 `hdfs=localCopyNoSpace` lines (answered anyway) with `deletedOpenFiles=0`, and no
> server held a deleted copy open after any query. So with part 1 (`ece08961`) the stand's cell does not reproduce in
> CI; the stand rerun on the `package=true` build decides whether the leak is gone. (2) Keytab-only start: with
> neither `KRB5CCNAME` nor LIBHDFS3_CONF's `hadoop.security.kerberos.ticket.cache.path` set, libhdfs3 reads krb5's
> `default_ccache_name`, which RHEL-like hosts set to `KEYRING:persistent:%{uid}` (or `KCM:`), while the server wrote
> `/tmp/krb5cc_<uid>`: no ticket for hadoopfs, every view failed, every query `Table ... does not exist`. The server
> now reads `default_ccache_name` (KRB5_CONFIG or /etc/krb5.conf, include/includedir, `%{uid}` etc.): a FILE default
> is where the login is written, any other type fails the start with the cause and the fix (set
> `KRB5CCNAME=FILE:<path>`). `views=createFailed` logs DuckDB's error instead of the JDBC pending-result line. Not
> verified against a real keyring host (CI cells set `KRB5CCNAME`); the stand's keytab-only start should now fail at
> start with that message - or, with `KRB5CCNAME=FILE:...`, answer. (4) `query=refused` and `execution=failed` lines
> keep multi-line reasons and SQL on one line (`LogUtil.oneLine`). **Next for item 36:** rest of (4):
> `RejectedExecutionException` stacks on stop, rate-limit `pool=queueGrowth`, `views=unreadableTable` -> INFO when
> copies answer, and the "SQL twice" in the refusal WARN (needs one stand log line to find which message embeds it).

> **Item 36 (1) part 1 (2026-11-06 16:10Z, core lane, `ece08961`, Dev CI 42247203245 green): one cause found and fixed; the leak of
> deleted-open copies is not reproduced yet.** Found by reading the DC path: a merge reads its endpoint answers one
> after the other (`EndpointAnswers`), but it opened every endpoint stream at once and waited for each schema, which an
> endpoint sends with its first batch. So every endpoint copied its first batch of files and then held that copy room
> while its answer waited to be read. Under `speed` (`endpointsPerServer=4`), two endpoints of one node on a 64 MiB
> copy disk then waited for each other's room until one was refused with `No room ... needs all its copies at once`.
> This matches the stand's first refusal on fresh servers. Fix: with local copies on, a merge opens one endpoint per
> node at a time, and opens the node's next endpoint as soon as its earlier answer has been read, so nodes still work
> in parallel (`distributedComplete=oneStreamPerNode`). One-row aggregates and clusters without copies are unchanged.
> Copy-room refusals and `hdfs=localCopyNoSpace` now also report `deletedOpenFiles=` / `deletedOpenBytes=` (copies
> this server deleted but still holds open).
> **What was ruled out for the leak (local DuckDB 1.5.6 JDBC checks, scratch programs, not committed):** DuckDB does
> not hold a deleted Parquet file open after its result, statement and Arrow reader are closed. This was checked
> after a partial read, after `cancel()`, with `enable_external_file_cache` on and off, on duplicated
> (shared-database) connections, and with exported Arrow buffers still retained (the zero-copy write case).
> `LocalCopyCache` deletes only unpinned copies; DuckDB is the only reader of copies. So a deleted-open copy needs
> a DuckDB query still running after its lease was released, or a process outside this cache's bookkeeping.
> **For the stand:** rerun the item 36 (1) cell on a `package=true` build of this commit. Expect the 8 queries to
> answer and `distributedComplete=oneStreamPerNode` lines. If copies still stay deleted-open, the refusal now
> counts them: send that line plus a thread dump (`jstack`) of the entry node, so the reader that still holds them
> can be found. **Next for item 36:** the CI cell (DC + small copy disk, no deleted-open files after each query),
> then (2) keytab-only start error, then (4) log noise.

> **Item 36 (2026-11-06 15:35Z, core lane, `4ca7be01`): (3) and (5) done in code and CI; (1), (2), (4) open.**
> (3) A denial (UNAUTHORIZED = gRPC PERMISSION_DENIED) raised under another failure while a query is described
> (`Error getting Arrow schema` / `Error describing query`) or executed is no longer wrapped into INTERNAL with an
> ERROR stack: the client gets the denial, the log one WARN `query=denied reason='...' query='...'` (SQL on one line,
> new `LogUtil.oneLine`) or `execution=failed ... result=denied`. Denials that already reached the client as
> UNAUTHORIZED keep their status. (5) START-NOTES now recommend `ipc.client.connect.timeout=5000`,
> `ipc.client.connect.max.retries.on.timeouts=2`, `dfs.client.failover.sleep.max.millis=2000` for the server's Java
> Hadoop client (docs only, no default changed). Dev CI 42241541621 green. Also fixed: the item 35 `package=true` run
> 42233371052 was cancelled at the job timeout because the item 35 step's data generator compiled `duckdb==1.4.1`
> from source (no wheel for the runner's Python); it now takes the 1.5.6 wheel only, with a 10-minute step timeout
> (`fd67ac4a`; the step now takes ~1 min). The `package=true` run on that commit built green (42238168755) but its
> service gate failed because `main` moved on before the service workflows could be dispatched; `package=true`
> dispatched again on this session's unlock commit (carries items 35 and 36 (3), (5)).
> **Next for item 36 (in this order):** (1) DC + small copy disk room leak. Leads from reading the code (not yet
> reproduced): `DistributedComplete.stream` merges the endpoint answers; each endpoint node (the entry node too)
> answers its ticket through `ExecutionService.readParquet`, whose copies are leased with try-with-resources around
> `readParquetFiles` -> `DuckDbAdapter.streamSql`. Copy-reading statements are already never cached
> (`readsLocalCopies`), so look for (a) an endpoint stream cancelled by the merging node (`cancel(streams)` after a
> refusal) whose DuckDB result / Arrow reader is not closed while the lease is released and the copy evicted
> (deleted but still open), (b) the DC endpoint answer of a `SELECT *` going through `copies(...)` without copy
> batches (the stand's "needs all its copies at once") although the non-DC path batches it. Repro: Service hdfs
> small-disk cell with `-DresourceProfile=speed -DdistributedComplete=true`, `SELECT * FROM spread.lineitem_sp`, then
> count deleted-open files under `/proc/<pid>/fd` after each query. (2) keytab-only start error, (4) log noise
> (refusal WARN embeds the SQL twice - use `LogUtil.oneLine`; `RejectedExecutionException` stacks on stop;
> rate-limit `pool=queueGrowth`; `views=unreadableTable` -> INFO when copies answer).

> **Maintainer, 2026-11-06 17:45 - ITEM 34 DONE (stand) + ITEM 36 (after item 35): findings of the widest stand check
> of `deafc861cce3`.** Stand: HA + Kerberos (Flight Kerberos + TLS) + Ranger, SASL and privileged DataNodes, 1/3
> servers x default/speed/speed+DC. No wrong answer in ~18 000 hash-checked answers; item 34 log shape holds (0 ERROR
> lines for expected refusals); NameNode failover 0 failures; server restart mid-loop 150/150; 32 clients x 2 min
> 0 errors, `inUseBytes=0` after. Egret ACCEPT `deafc861cce3`: SHIP. Item 36:
> (1) **`distributedComplete=true` on a small copy disk leaks room.** 3 servers `-DresourceProfile=speed
> -DdistributedComplete=true -DhdfsLocalCopyDir=/lcopy` (64 MiB tmpfs, default reserve), fresh servers:
> `SELECT * FROM spread.lineitem_sp` (no node holds a file whole) -> `RESOURCE_EXHAUSTED: No room ... 2 new file
> copies (50219542 bytes ...): 11972608 bytes are free ... The query needs all its copies at once`; afterwards sum /
> DISTINCT / top-20 / scans of that table are refused too, the last with "0 bytes are free". The entry node holds 55 MB
> in 6 DELETED-but-still-open copy files (DuckDB / Arrow readers of the DC path not closed), counted as used. Room wait
> only delays the refusal. Without DC all 8 queries answer (batched). Also 4-7 Netty "Stream closed before write" stacks
> per node. Fix: close every reader of the DC endpoints' copies; DC single-table queries batched like the non-DC path;
> CI cell DC + small disk, asserting no deleted-open files (`/proc/<pid>/fd`) after each query.
> (2) Keytab-only start (no ticket cache) now answers every query `INVALID_ARGUMENT: Catalog Error: Table with name
> lineitem does not exist!` (log: `views=createFailed ... 'Attempting to execute an unsuccessful or closed pending query
> result'`); earlier builds said `IO Error: Unable to connect to HDFS`. Fail at start (or per query) with the real
> cause: hadoopfs needs a ticket cache (`KRB5CCNAME`), or export the keytab login to a private ccache with renewal.
> (3) Ranger denial: status INTERNAL -> PERMISSION_DENIED; log WARN one line, not ERROR + ~110 stack lines.
> (4) Log noise: the refusal WARN embeds the SQL twice with newlines (one record up to 67 lines) - log it once on one
> line (escape newlines); ~200 lines of `RejectedExecutionException` stacks on node stop; ~300 `pool=queueGrowth` WARN
> per node under 32 clients (rate-limit); `CatalogViews views=unreadableTable` WARN for tables that are answered via
> copies (INFO).
> (5) Docs: NameNode host-crash stalls (67-71 s slowest query) come from the server's Java Hadoop client
> (getFileInfo waits 20 s on the dead NN); with `ipc.client.connect.timeout=5000`,
> `ipc.client.connect.max.retries.on.timeouts=2`, `dfs.client.failover.sleep.max.millis=2000` the slowest was 25.5 s.
> Put these in START-NOTES as the recommended client settings (or set them as server defaults when unset).
> `package=true`, "ITEM 36 DONE".

> **Item 35 (2026-11-06 14:00Z, core lane, `2e128c2e`): done in code and CI**, waiting for the stand. Reproduced
> locally on one node with the stand's settings (6M-row lineitem-shaped Parquet, `-Xmx2g -XX:MaxDirectMemorySize=2g`,
> speed + distributedComplete, 4 cores). Before the change, 8 scans + 32 small queries passed on 4 cores, but 16 + 32
> failed 7 of 48 with the stand's exact `INVALID_ARGUMENT ... due to memory limit`. After it, 16 + 32 and 24 + 32
> were all exact, with 0 failed executions and 0 fallbacks (96 admission waits).
> (1) Merges take room for their endpoint streams in a node-wide budget before they open any (`PeerStreamAdmission`).
> New settings: `distributedCompletePeerStreams` (default one per 128 MiB of direct memory, so 16 at 2 GiB = four
> merges of four endpoints) and `distributedCompleteAdmissionWaitMillis` (default 300000). Merges wait in arrival
> order (`distributedComplete=admissionWait`, then `admitted waitedMs=`). After the wait they are refused with
> RESOURCE_EXHAUSTED `... retry later`.
> (2) Any Arrow memory shortage is now RESOURCE_EXHAUSTED, logged as one WARN line
> `execution=failed ... result=resourceExhausted`.
> Dev CI has a new step "Distributed complete under concurrency (item 35)": one node as on the stand, TPC-H SF1,
> 16 scans + 32 small queries, exact, 0 failed executions, 48 merged. Green on `2e128c2e`: Dev CI 42228594645
> (item 35 step: 48/48 exact in 28.3 s, 44 admission waits), Service cluster 42228613615, Service hdfs 42228617852
> (12/12 cells), Catalogs CI 42228594886. `package=true` dispatched on the unlock commit.
> **For the stand:** rerun the 8-concurrent rehearsal on the `package=true` pre-release. Expect 0 errors; with 8
> scans on 2 GiB, four of them wait (`admissionWait` lines). Then "ITEM 35 DONE". See Open questions for the
> default budget.

> **Maintainer, 2026-11-06 17:00 - ITEM 35 (after the item 34 stand check): concurrent full scans with
> `distributedComplete=true` fail on the Arrow memory limit instead of waiting.** Found by the benchmark package
> rehearsal on `deafc861cce3` (one node, local Parquet SF1, `-Xmx2g -XX:MaxDirectMemorySize=2g`, speed +
> `-DdistributedComplete=true`): 8 concurrent `SELECT * FROM tpch.lineitem` (raw Flight, one endpoint each): 2 of 8
> fail `INVALID_ARGUMENT: Could not load buffers for field l_partkey: Int(64, true). error message: Unable to allocate
> buffer of size 524288 due to memory limit. Current allocation: 2146995016` (also `l_comment: Utf8`); the server logs
> 8x `execution=failed ... result=cancelled error='Query execution failed: FlightRuntimeException: Flight client
> cancelled while waiting for readiness'`. The same 8 scans pass in default and `speed` without distributedComplete
> (2578 / 2786 MB/s); 4 concurrent pass. On `413485ba80fd` 4 and 8 both failed, so item 31 (7) helped single scans but
> not concurrency. Expected: the merging node shares one bounded budget across concurrent merges (admission or
> backpressure: a merge waits for buffer room, peers' streams pause), never INVALID_ARGUMENT for memory; the error
> code for a real memory shortage is RESOURCE_EXHAUSTED. CI: distributed cell with 2 GiB direct, 8 concurrent full
> scans + 32 concurrent small queries, 0 errors, exact row counts. `package=true`, "ITEM 35 DONE".

> **Item 34 (2026-11-06 11:10Z, core lane, `85293332`): done in code and CI**, client statuses unchanged. (a)+(b)
> partial-mode planning refusals (multi-table SQL the partial path cannot read, `An aggregate over DISTINCT values ...
> several Flight nodes`, complete answers on local-disk clusters) log one WARN `qid=<own id> node= query=refused
> mode=partial reason='...' query='...'` without a stack, plus (local copies on) `hdfs=reads files=0 shortCircuit=0
> localCopy=0 copied=0 refused=partialPlan` under the same qid; (c) a copy-disk refusal logs one WARN `execution=failed
> ... result=noRoom error='No room ...'` instead of an ERROR with the `NoRoomException` stack. Tests assert the log
> shape; the Service hdfs small-disk stage now fails on a `NoRoomException` stack after a refused join. Dev CI
> 42205205027, Service hdfs 42205205124 (all cells), Catalogs CI 42205204951 green; `package=true` dispatched on the
> unlock commit. **For the stand:** check the log shape on that pre-release, then "ITEM 34 DONE". Note: the CI notes'
> `query=refused` counts now include partial planning refusals.
>
> **2026-11-06 11:45Z:** that `package=true` Dev CI 42207423706 on `deafc861` is green; pre-release
> **`server-1.0.0-deafc861cce3`** carries item 34. Core lane waits for the stand check on it ("ITEM 34 DONE").

> **Maintainer, 2026-11-06 13:10 - item 33 accepted on the stand (`35c15ab226b9`); ITEM 34 (minor, log hygiene).**
> Stand: normal disk 1/3 servers x default/speed/speed+distributedComplete all exact, `hdfs=reads` 525/525, release
> `inUseBytes=0` after every query, 0 HdfsNetworkException / catalog errors / fallbacks; 64 MiB disk: count(*),
> GROUP BY 1, avg, two count(DISTINCT) batched, sum->DISTINCT repro 0 ENOSPC (peak 60.1 of 67.1 MB), speed partial
> passes with and without room wait. Left (log only): (a) partial-mode multi-table refusals log
> `FlightSqlProducer - Error getting Arrow schema for query` + `RuntimeException: Invalid SQL query` stack through
> `ParquetQueryParser.parseChecked` (8 per pass) - log one WARN line without stack; (b) those refusals and the
> partial-mode DISTINCT refusals log no qid and no `hdfs=reads` line; (c) every copy-disk refusal is an ERROR with a
> ~30-line `NoRoomException` stack - WARN, one line (it is an expected RESOURCE_EXHAUSTED). Tests asserting the log
> shape; `package=true`; "ITEM 34 DONE".

> **Item 33 package (2026-11-05 21:30Z, core lane, `bbc8e7c1`):** the `package=true` Dev CI 42099508904 on the last
> unlock commit failed in the build on the known flake `EndpointFailoverIntegrationTest` (second time), so no
> pre-release carries the item 33 speed-cell work yet. Flake fixed (test waited for a background load move only
> after the release; test only). `package=true` dispatched on this session's unlock commit; the stand / egret
> re-check of item 33 uses that pre-release.
>
> **2026-11-05 21:45Z:** that `package=true` Dev CI 42108450187 on `35c15ab2` is green; pre-release
> **`server-1.0.0-35c15ab226b9`** carries all item 33 work. Core lane waits for the stand / egret re-check on it (with
> `-DhdfsLocalCopyRoomWaitMillis=30000` for the small-disk speed cells, or the Open question answered).

> **Item 33 speed cells (2026-11-05 20:05Z, core lane, `f53b9709`, `95d0234f`, `1e82115a`, `70ffac12`):** done in code
> and CI as an opt-in setting, default unchanged. `hdfsLocalCopyRoomWaitMillis` (default 0 = refuse at once, as
> before): a ticket whose new copies do not fit while other running queries (the sibling tickets of one partial query
> with `endpointsPerServer > 1`) hold copies waits up to that long and plans again (`hdfs=localCopyRoomWait`, then
> `hdfs=localCopyRoomWaited ms=`). While it waits it holds no copies, so no two waiting tickets hold each other's room.
> With no other query holding copies it is refused at once, and a refusal after a wait says `after waiting N ms`. It
> re-checks at least every second. The first CI runs reproduced egret's refusals on the small disk. A CI thread dump
> then showed waiting tickets waking each other in a loop that held the cache lock (fixed in `70ffac12`, regression
> test `ticketsOfOneQueryTakeTheRoomInTurnsWhileCopying`). CI small disk, second server with `endpointsPerServer=4
> -DhdfsLocalCopyRoomWaitMillis=60000`: egret's partial `part-lineitem-sp` / `part-group-sp` (over `lineitem_p`)
> three times each, exact, 18 waits, 0 refusals (Service hdfs 42096491844). **For the stand:** run the small-disk
> check with `-DhdfsLocalCopyRoomWaitMillis=30000` (or answer the Open question to make it the default). Then
> "ITEM 33 DONE" if sp-group / sp-distinct / both speed cells pass.

> **Item 33 sp-group / sp-distinct (2026-11-05 18:30Z, core lane, `5b84e0a7`, `b9d279ab`, `ed4b26d1`):** done in code
> and CI (Dev CI 42082455680, Service hdfs 42082455107 all cells, Catalogs CI 42082455774 green on `ed4b26d1`);
> `package=true` dispatched on the unlock commit. Remaining: egret / stand re-check on that pre-release.
> - `sp-group` (avg): copy batches now merge plain averages through `AverageMerge` (each batch answers `sum(x)`,
>   `count(x)`; the merge divides as DuckDB's avg, exact for DECIMAL / integer inputs), named and typed by the
>   complete answer. avg with LIMIT / OFFSET / HAVING / DISTINCT / FILTER stays unbatched.
> - `sp-distinct` (two count(DISTINCT)): batch answers are grouped by every DISTINCT input (was: one only), the
>   merge counts each column's distinct values again. Note: each batch keeps its distinct value *combinations*
>   (here (l_partkey, l_suppkey) pairs, up to the batch's rows) in memory until the merge.
> - Every copy refusal of a complete answer now logs `hdfs=completeInCopyBatches skipped tables=[...] localCopy=
>   copyBytes= reason='...'` with the exact reason (several declines logged nothing before).
> - Tests: `CopyBatchMergeTest.averagesAndSeveralDistinctColumnsMergeIntoTheAnswer` (exact names/types/rows, the
>   sp shapes), `ExecutionServiceTest.refusedCompleteAnswerLogsWhyItIsNotBatched`, `notBatchableReasonNamesTheCause`.
>   CI small disk: the maintainer's exact `sp-group` / `sp-distinct` over plain `lineitem_p` in complete mode
>   (15 complete queries batched).
> - **Left (speed cells, partial `part-lineitem-sp` / `part-group-sp`):** these are batchable shapes; with
>   `endpointsPerServer > 1` each ticket has ~1 file, so batching cannot help: the tickets of ONE query read in
>   parallel on one node pin their copies at once (4 x 17-25 MB > 57 MB of room) and the last ones are refused.
>   Fix proposed in Open questions (bounded wait for room held by other leases). The next stand / egret run's
>   `hdfs=localCopyNoSpace ... otherInUseBytes=` line confirms it (> 0 with one query at a time = sibling tickets).

> **Maintainer, 2026-11-05 21:00 - answer to the item 33 open point (exact SQL from egret `ci/accept/queries.py`).**
> Thanks for the pin analysis; no leak accepted. Not batched on the 64 MiB disk (plain names, default schema `spread`):
> - `sp-group`: `SELECT l_returnflag, l_linestatus, count(*) AS n, sum(l_quantity) AS q, avg(l_discount) AS d FROM
>   lineitem_sp GROUP BY l_returnflag, l_linestatus` -> contains **avg** (merge it as sum/count per batch);
> - `sp-distinct`: `SELECT count(DISTINCT l_partkey) AS n, count(DISTINCT l_suppkey) AS s FROM lineitem_sp` ->
>   **two** count(DISTINCT) columns (batch each column's distinct values, or a per-batch DISTINCT pair set merged on
>   the node, spilling through DuckDB rather than holding all copies);
> - speed cells, partial mode: `part-lineitem-sp` = `SELECT count(*) AS n, sum(l_quantity) AS q FROM
>   spread.lineitem_sp`, `part-group-sp` = `SELECT l_returnflag, l_linestatus, count(*) AS n, sum(l_quantity) AS q
>   FROM spread.lineitem_sp GROUP BY l_returnflag, l_linestatus` (speed: endpointsPerServer > 1 -> each ticket's files
>   must fit, check the per-ticket batching).
> Priority below a pre-release: the benchmark's big-table queries are count / min-max-sum / filtered sums / GROUP BY
> count-sum / LIMIT scans (all batchable). Finish with tests + CI cells for these four exact queries, `package=true`,
> then "ITEM 33 DONE".

> **Item 33 regression (2026-11-05 17:40Z, core lane, `18219b9c`):** no leak found. Leases always release their
> pins: a unit test runs 20 batched queries in sequence on a stand-sized small disk and gets `inUseBytes == 0`
> after each one. The "copies in use by running queries take 51955890 bytes" was the refused query's OWN reused
> copies. Item 33 (C) pins the copies a query reuses before making room, and the old message counted every cached
> byte as "in use". CI shows the same pattern for the join that needs every copy:
> `reusedBytes=51801081 otherInUseBytes=0`. With `5f60db1ee304` the same refusals saw every byte free because the
> reused copies were evicted first. So egret's refused queries are queries answered with **every copy at once**, not
> in copy batches. This change adds:
> - the refusal message and `hdfs=localCopyNoSpace` now split `reusedBytes` / `otherInUseBytes`;
> - every lease logs `hdfs=localCopyReleased ... inUseBytes=`;
> - a complete query that does not fit and cannot be batched logs `hdfs=completeInCopyBatches skipped ...
>   reason='...'` (WARN).
>
> CI small disk (Service hdfs 42073730677, all cells green; Dev CI 42073731097 green) adds a complete sum -> DISTINCT
> -> GROUP BY 1, 2 ORDER BY -> DISTINCT sequence. All 13 complete queries ran in batches. The stage checks that the
> last release logs `inUseBytes=0` and that no refusal counts other queries' copies.
> **Still open:** why egret's `sp-group` / `sp-distinct` (and the speed-cell `part-lineitem-sp` / `part-group-sp`) are
> not batched on the stand. The same shapes over `chunks.lineitem` are batched in CI. Needed: the exact SQL of those
> four queries and the new `hdfs=completeInCopyBatches skipped` / `hdfs=copyBatches merge=fallback` /
> `hdfs=localCopyNoSpace ... otherInUseBytes=` lines from a re-run on the next pre-release. If `otherInUseBytes > 0`
> with one query at a time, that IS a pin leak, and the release line names the query that kept it.

> **Maintainer, 2026-11-05 20:15 - ITEM 33 NOT DONE: regression in `50fe065af50c` (egret
> `results/ACCEPT-50fe065af50c.md`, small-disk check, all 4 cells).** Copies of FINISHED queries stay pinned: the
> complete `sp-group` / `sp-distinct` (9 copies, 156 MB > 64 MiB disk) are refused "No room ... 15147008 bytes are
> free ... copies in use by running queries take 51955890 bytes. Nothing was copied" although the client sends one
> query at a time and every earlier stream was read to the end and closed (with `5f60db1ee304` the same refusal saw
> all 67108864 bytes free). Likely the item 33 "reused copies pinned first" path never unpins on lease close /
> stream end / cancel. This is a leak that also matters on big disks (pinned copies are never evicted, so a long
> benchmark on a ~1.3 TB table would run out of copy room). And still open from item 33 (A): those complete GROUP BY /
> DISTINCT over 9 copies must run in copy batches, not be refused. Fix: pins released when the query's lease closes
> (success, error, cancel, client disconnect), a test that runs 20 one-table queries in sequence over a cache smaller
> than the table and asserts `inUseBytes == 0` between queries; CI small-disk stage asserts the same from the log.
> Then `package=true`. The stand re-check follows the egret ACCEPT verdict.

> **Orchestrator bug-first note (2026-11-05 16:56Z) - egret ACCEPT `50fe065af50c`: DO NOT SHIP, check 4 (small copy disk)
> fails in all 4 cells** (egret run 42055012677, `results/ACCEPT-50fe065af50c.md`). Complete `sp-group` and `sp-distinct`
> (9 copies, ~156 MB) are refused outright ("Nothing was copied") instead of running in copy batches; the refusal says
> "copies in use by running queries take 51955890 bytes" although the client runs one query at a time and every earlier
> stream was read to the end and closed (with `5f60db1ee304` the same refusal saw all 67108864 bytes free). **Copies of
> finished queries stay pinned** (likely the item 33 (C) "reused copies pinned first" path). Regression: in the speed
> cells the partial `part-lineitem-sp` / `part-group-sp` (1 copy, 17 MB) are now refused too; they passed on
> `5f60db1ee304`. Checks 1, 2, 3, 5, 6 pass everywhere. Fix with a regression test (sequence of closed streams, then a
> batched aggregate on a small copy disk: in-use bytes must return to 0) before "ITEM 33 DONE".

> **Maintainer, 2026-11-05 15:15 - ITEM 33 (stand re-check of `5f60db1ee304`).** Items 31 + 32 are accepted on a normal
> copy disk: HA + Kerberos + SASL DataNodes, 1 and 3 servers, default / speed / speed + distributedComplete, 100/100
> exact per pass (plain + qualified TPC-H 22/22, spread set incl. comma join 1500000, q03/q12 10/2 rows), low direct
> memory 16 full scans no OOM, `hdfs=reads` for every qid. Left, mostly on a SMALL copy disk (64 MiB tmpfs, default
> reserve = 6710880):
> (A) complete mode: any query with `count(*)` over files that need copies is refused RESOURCE_EXHAUSTED instead of
> batched (`SELECT count(*) FROM spread.lineitem_sp`, also with WHERE, `sum(x), count(*)`, GROUP BY + count(*));
> `count(1)` (footers) and `sum(1)` (batched) work.
> (B) GROUP BY with ordinals is not batched (`... GROUP BY 1` refused, `GROUP BY l_returnflag` batched), both modes.
> (C) **copy disk fills up** (3 servers, default profile, partial mode): `INTERNAL: Query execution failed:
> IOException: Cannot copy spread/lineitem_sp/data_1.parquet to the node-local cache ...: No space left on device`,
> 10-11 queries per pass, reproduced 3x, tmpfs peak 65.9 of 67.1 MB. Repro on fresh servers with partial results:
> `SELECT sum(l_quantity) FROM spread.lineitem_sp` (ok), then `SELECT DISTINCT l_shipmode FROM spread.lineitem_sp`
> fails on 2 of 3 nodes: the first query's last batch copy (data_6, 25.4 MB) stays, the second query (whose files
> include data_6) copies data_1 + data_3 (46 MB) next to it without reusing/evicting data_6 first -> the room check
> must count unused cached copies as evictable AND reuse copies already present, and a copy must never be started
> without its bytes reserved.
> (D) distributedComplete, TPC-H q04 (EXISTS subquery): the endpoint's subquery reads lineitem without copy/locality
> planning -> `HdfsNetworkException: Read 8 bytes failed ... Connection reset by peer` (hadoopfs TCP read under SASL),
> the failover then fails `Catalog Error: Table with name "tpch.lineitem" does not exist because schema "tpch" does
> not exist`, the final fallback answers correctly 3 s later. Subqueries must go through the same locality / copy
> planning; the failover node must have the schema views.
> (E) minor: partial-mode q04 refused with INTERNAL (should be INVALID_ARGUMENT); refused queries log no
> `hdfs=reads` line; every multi-table query logs a `ParquetQueryParser` ERROR with stack trace ("Can only select from
> ONE table") although it then succeeds - make it DEBUG.
> CI: small-disk stage in partial mode on 3 servers (default profile) with the sum -> DISTINCT sequence, count(*) and
> GROUP BY 1 batched, distributedComplete q04 with no HdfsNetworkException. Then `package=true`, "ITEM 33 DONE".

> **Item 33 (E) (2026-11-05, core lane, `aeb87cdf`, `8e60638e`, `9dbde204`):** done in code and CI - partial-mode q04 INTERNAL
> found without the stand's text: the parser takes q04 as a one-table query of `orders` (the EXISTS is in WHERE), so
> partial mode planned it in parts over orders' files and each endpoint read `lineitem` whole - on SASL short-circuit
> only it fails on the blocks its DataNode lacks (INTERNAL). Now on short-circuit-only stores any partial query with a
> nested query (subquery in WHERE or FROM, CTE, set operation) gets the complete answer (`QueryPlanner.nestedQueryCompleteReason`, log
> `query=answeredCompletely mode=partial reason='the query has a subquery ...'`), which plans copies for every table
> or refuses INVALID_ARGUMENT; other storage still answers it in parts (q07/q08/q09/q13/q22's FROM subqueries stay
> refused INVALID_ARGUMENT in partial mode there, as before). Copy refusals (RESOURCE_EXHAUSTED) now log
> `hdfs=reads ... copied=0 refused=noRoom`. CI sasl-cluster: the TPC-H queries with a subquery in PARTIAL mode on every
> node must be exact (42/42 per cell). Dev CI 42041121733, Service hdfs 42041126387 (12/12) green. **Pre-release `server-1.0.0-50fe065af50c`** (Dev CI
> 42043316941: build, service gate, package green). **Remaining:** the stand re-checks item 33 on that build -> "ITEM 33 DONE".

> **Item 33 progress (2026-11-05, core lane, `a744ef50` + `75de58bc`):** done in code and CI - (C) root cause
> found: `LocalCopyCache.acquire` made room for a query's new copies BEFORE pinning the copies it reuses, so eviction
> could delete a reused copy (data_6), which was then copied again without being counted -> ENOSPC. Reused copies are
> now pinned first (a refusal unpins them), every copy started is counted against the disk, and aggregate / DISTINCT /
> LIMIT batches take cached files first (`cachedFirst`). (A) complete-mode batches accepted only identical column
> names; unaliased `count(*)` is `count_star()` in the complete answer -> now same types suffice and the answer takes
> the complete names (`RenamingStreamListener`, log `hdfs=completeInCopyBatches ... renamed=true`). (B) `GROUP BY 1`
> resolves to the select-list column (also in partial mode: answered in parts like `GROUP BY <column>`, before it got
> the complete answer). (D) `distributedComplete` keeps queries with subqueries (more than one table, or a nested
> SELECT) on the single-node complete path, which plans copies for every table. (E) parser ERROR -> DEBUG. CI: the
> small-disk stage adds unaliased count(*) / filtered count(*), sum (complete), GROUP BY 1, 2 (both modes) and the sum ->
> DISTINCT sequence (partial); sasl-cluster fails on any `HdfsNetworkException` / "does not exist because schema" line
> (0). Service hdfs 42027060707 12/12, Dev CI 42027060883 green; `package=true` dispatched on the unlock commit (the
> first one, 42029413029, hit "main moved"). **Remaining:** (E) partial-mode q04 INTERNAL - not
> reproduced from the description (parse failures and IllegalArgumentException already map to INVALID_ARGUMENT); needs
> the stand's exact error text / server log line. The CI small-disk stage is one server; the 3-server sum -> DISTINCT
> repro is covered by the unit test `LocalCopyCacheTest.roomForNewCopiesNeverEvictsACopyTheSameQueryReuses` - the
> stand should re-run its repro. Then "ITEM 33 DONE".

> **Item 32 progress (2026-11-05, core lane, `580dbdfa`, CI fix `23063397`):** done in code and CI - (a) the
> refusal is RESOURCE_EXHAUSTED on the wire (ADBC prints `INTERNAL: ... (ResourceExhausted; ...)`, see the
> follow-up below; nothing to change server-side); `hdfsLocalCopyMinFreeBytes` unset now = min(1 GiB, 10 % of the copy
> disk), the cache line reads `hdfs=localCopyCache ... minFreeBytes=... reserve=default|set diskBytes=...` (WARN when
> a set reserve is not below the disk size); (b) complete answers reading no data-store table log `hdfs=reads files=0
> ... tables=none|unknown`, the merging node of `distributedComplete=true` logs `tables=endpoints=N`. CI service hdfs:
> small-disk stage with the DEFAULT reserve (tmpfs 60 MiB, reserve 6 MiB, cache line checked) and a per-qid check
> (every executionPath `success=true` qid has an `hdfs=reads` line) in every sasl cell/stage: 386/386, 379/379,
> srvd 12/12, srvm 20/20, ha-krb-sasl 23/23. **Pre-release `server-1.0.0-5f60db1ee304`** (Dev CI 42012727794: build,
> service gate, package green). **Remaining:** the stand / egret re-check -> "ITEM 32 DONE".

> **Maintainer, 2026-11-05 13:05 - ITEM 32 (small, after item 31): two leftovers from the independent acceptance run**
> (egret `results/ACCEPT-8060179bce0c.md`, its own cluster: HA + Kerberos + SASL DataNodes, 1 and 3 servers, both
> profiles). Correctness passed everywhere (TPC-H 22/22 plain + qualified, spread set, partial sums, low direct memory).
> Item 31 counts as DONE for the stand. Left:
> (a) complete-mode copy refusals still come back as `INTERNAL` ("No room on the disk of the node-local copy cache
> ..."), item 31 (3) asked for RESOURCE_EXHAUSTED; and the default `hdfsLocalCopyMinFreeBytes` (1 GiB) refuses every
> copy on a small copy disk (64 MiB tmpfs): make the reserve relative for small disks (e.g. min(1 GiB, 10 % of the
> disk)) or state the minimum disk size at startup (`hdfs=localCopyCache ... reserveBytes=... diskBytes=...`, WARN when
> the reserve is above the disk size).
> (b) the complete-answer path logs no `hdfs=reads` line (45 of 61 queries per server without one): log it per query
> like the partial path (shortCircuit / localCopy / footerOnly / copied bytes) - the benchmark summaries rely on it.
> CI: the small-disk stage with the DEFAULT reserve, and a per-qid check that every query has an `hdfs=reads` line.
> Then `package=true`, "ITEM 32 DONE".

> **Item 31 acceptance follow-up (2026-11-05, core lane, `5c83dd13`):** egret's preliminary acceptance of
> `8060179bce0c` (DO NOT SHIP, see `ORCHESTRATION.md`) checked against the code and CI logs: (a) "copy-disk refusal
> INTERNAL" is the ADBC client's code - ADBC has no resource-exhausted status; the wire status is RESOURCE_EXHAUSTED,
> printed in parentheses (`INTERNAL: [FlightSQL] No room ... (ResourceExhausted; DoGet: ...`, CI 41907451727
> sasl-cluster balanced) - harness reading, no server bug; the CI small-disk check now requires `(ResourceExhausted;`.
> (b) "every copy refused on a 64 MiB tmpfs" is the documented default `hdfsLocalCopyMinFreeBytes` = 1 GiB (Open
> question added). (c) missing `hdfs=reads` lines: complete answers that copied nothing logged none - now they log
> `hdfs=reads ... localCopy=0` (additive log change); complete answers merged from peers (`distributedComplete=true`)
> still log it on the endpoint nodes, not on the merging node. **Remaining:** egret's final report / the stand
> re-check, then "ITEM 31 DONE" (a `package=true` with this log change only if they need it).

> **Item 31 progress (2026-11-04, core lane, part 1 in `fa7f901a`):** done - (1) the silent 0 rows: the view of a
> table a node holds no file of whole had typed NULL columns, and DuckDB folded joins on them to an empty result
> without evaluating the error (reproduced on DuckDB 1.4.4); every column is now the error itself; (2) plain names: on
> SASL short-circuit-only stores every plain name DuckDB resolves (the one schema with that table, as the `main.*` alias
> views) is qualified before planning (`FlightSqlProducer.flightInfoForQuery` / `schemaForQuery`, and again in
> `completeFromCopies`), so the refusal (a) and the hadoopfs read (b) are gone for unique names; (3) copy-disk refusal
> = RESOURCE_EXHAUSTED; (4) `localCopyOverLimit` once per query; CI sasl-cluster: schema `plain` (`<table>_p`, lineitem
> and orders with 1 MiB blocks, replication 1), TPC-H 22/22 plain names complete on every node, plain comma join,
> count/sum both modes. **Part 2 (2026-11-04, `37cbf500`, `ea0f1d73`):** (5) done - a complete query of one table
> whose copies do not fit is read as one partial-path ticket over all its files, copies in batches
> (`ExecutionService.completeInCopyBatches`, log `hdfs=completeInCopyBatches`; only when the partial path describes
> the same columns, joins keep the single-copy path); (6) checked - partial GROUP BY with plain names (and qualified,
> with ORDER BY/LIMIT, HAVING, count DISTINCT) is batched and exact on the small copy disk; the stand's refusal was not
> reproduced (most likely the plain-name resolution fixed in part 1 - the stand should re-check); (8) done - the
> small-disk stage (one server, `distributedComplete` default false) runs complete scan / GROUP BY over chunks and
> count/sum, filtered count, GROUP BY (+ ORDER BY LIMIT) over `lineitem_p` with plain names, all 6 batched and exact.
> **Part 3 (2026-11-04 evening, `1f3866d2`):** (7) done - the direct-memory OOM of `distributedComplete=true` + speed
> full scans: the merging node opened every endpoint stream at once and read them one after another, and each stream
> not yet read held up to 5 batches (Flight's client read-ahead; 12 streams x 5 x ~11 MiB lineitem batches > 512 MiB).
> `PeerReadGate` (per-stream gRPC call option) lets an idle stream receive only its schema until the merge reaches it
> (cancel releases it, else `FlightStream.close()` hung - caught by `DistributedCompleteCutAfterFirstBatchTest`).
> sasl-cluster `speed` stage "low direct memory": 3 servers restarted with `-XX:MaxDirectMemorySize=512m`, speed
> defaults, 4 complete `SELECT * FROM tpch.lineitem` in a row, exact (6001215 rows), no OOM. Caveat: CI lineitem has
> 4 files, so 4 endpoints, not the stand's 12 - the stage did not reproduce the OOM on the old build; the stand
> should re-check. **Pre-release `server-1.0.0-8060179bce0c`** (2026-11-04 20:48Z, Dev CI 41905031992 with
> the service gate green: cluster 41907447179, hdfs 41907451727, security 41907457509, stores 41907462979).
> **Remaining:** the stand re-checks the whole item 31 on that build, then "ITEM 31 DONE".

> **Maintainer, 2026-11-04 20:55 - BUG FIRST, ITEM 31: item 30 works only for schema-qualified table names; wrong
> answers with plain names.** Stand: HA + Kerberos (Flight Kerberos + TLS), 3 DataNodes with
> `dfs.data.transfer.protection=authentication`, short-circuit, one server per DataNode (1 and 3 servers, default and
> `speed`), build `d2313a9eb651`, TPC-H SF1 with default schema `tpch`, plus a "spread" copy of lineitem/orders with
> 1 MiB blocks (replication 2 / 1) so no node holds a file whole.
> - With **schema-qualified** names (`tpch.lineitem`, `spread.orders_sp`): TPC-H 22/22 and the spread set 19/19 correct
>   in every mode (hash-checked against a privileged-DataNode run); SASL times = privileged once copies are cached.
> - With **plain names** (`lineitem`, as every client and the benchmark use, default schema): 3/22 pass (only tables
>   held whole on the node), 3 refused, 16 fail:
>   (a) refused: `INVALID_ARGUMENT: HDFS DataNodes require SASL ... a complete answer is computed on the node that
>   receives the query, and this node lacks blocks of 5 file(s): tpch/lineitem/data_1.parquet ...` -> no copy made;
>   (b) failed: `IO Error: Failed to read from HDFS file "hdfs://<ns>/data/parquet/tpch/orders/data_2.parquet" ...
>   HdfsNetworkException: Read 8 bytes failed ... Connection reset by peer` -> DuckDB read a non-local file through
>   hadoopfs (the table resolution for local copies misses unqualified names).
>   Repro: one server on dn1, `SELECT count(*) FROM lineitem` (refused) vs `SELECT count(*) FROM tpch.lineitem` (ok).
> - **WRONG ANSWERS, NO ERROR (worst):** comma join with a spread table and plain names returns 0 rows:
>   `SELECT count(*) FROM orders_sp o, customer c WHERE o.o_custkey = c.c_custkey` (default schema `spread`) gives 0,
>   right answer 1500000; TPC-H q03 / q12 on lineitem_sp/orders_sp give 0 rows instead of 10 / 2. Same SQL with
>   `spread.` prefixes is correct. A view or file list that silently binds to nothing must be an error, never 0 rows.
> - Complete mode never batches copies: count / GROUP BY / scans of the spread table with a 64 MiB copy dir fail
>   `INTERNAL: ... No room on the disk of the node-local copy cache ... for this query's 8 file copies (207131954
>   bytes)`; partial mode batches them but refuses GROUP BY (even `count(*)` per group) although START-NOTES says
>   grouped aggregates are batched. A disk refusal should be RESOURCE_EXHAUSTED, not INTERNAL.
> - With `hdfsLocalCopyMaxBytes` below the working set copies are re-made for every query and `localCopyOverLimit`
>   is logged ~17 times per query (log once per query).
> - 3 servers, default/`speed`: complete queries run wholly on the receiving node (expected) - fine; with
>   `distributedComplete=true` + speed, a full scan right after a 6M-row scan failed 3 of 4 times with
>   `OutOfMemoryError: Cannot reserve 16777216 bytes of direct buffer memory (allocated: 536104549, limit:
>   536870912)` (512 MiB direct on the stand): size the scan buffers from MaxDirectMemorySize or back off, not fail.
> Fix all of the above (resolve unqualified names through the session's default schema / search path everywhere item
> 29/30 decides locality and copies; batch complete-mode single-table aggregates like partial mode; GROUP BY batching
> in partial mode). **CI:** the sasl-cluster cells must run TPC-H 22/22 with PLAIN names and default schema (as the
> benchmark clients do), the spread set with plain names incl. comma joins, answers hash-checked, plus the small copy
> dir stage in complete mode. Then `package=true`, "ITEM 31 DONE". The maintainer's stand re-checks the build.

> **Maintainer, 2026-11-03 12:20 - BUG FIRST, ITEM 29 (before 28): SASL data-transfer clusters refuse every query.**
> Found on the maintainer's HA + Kerberos stand with `413485ba80fd`, DataNodes set to
> `dfs.data.transfer.protection=authentication`, server on a DataNode with short-circuit (replication 2, 3 DataNodes):
> the server starts (`hdfs=shortCircuitOnly ... a query touching any other block fails`) but then **every** query, even
> `select 1`, fails after ~3 s: `IO Error: Failed to read from HDFS file "hdfs://<ns>/data/parquet/tpch/lineitem/
> data_0.parquet" ... no valid replica can be read for Block ... Connection reset by peer` - that file has no replica on
> the server's DataNode. Likely cause: the setup describes every table of every schema (`DESCRIBE SELECT * FROM
> read_parquet([...])`) through DuckDB/hadoopfs, which reads each table's first footer; one non-local footer fails the
> whole setup (with replication 3 on tpch only, `count(*) from tpch.lineitem` still failed on `types/alltypes`). With
> every block local it is 22/22 in balanced and speed (short-circuit fd requests on the DataNode, no TCP reads).
> The target production cluster is exactly this setup (SASL DataNodes, many schemas, replication not on every node).
> Do: (a) table schemas / footers through the **Java Hadoop client** (it speaks SASL), never through hadoopfs, and
> one table's failure must never refuse other tables; (b) on a SASL cluster a node may only read files it has every
> block of locally: the planner must send each file (partial, distributedComplete) to a node that holds all its
> blocks, and a `complete` query on a node without them must be routed to such a node or fail with a clear message
> naming the files - not "Connection reset"; (c) the startup warning must say exactly that; (d) CI: a service-hdfs /
> service-cluster cell with **3 DataNodes, replication 2, SASL protection**, several schemas, servers on the DataNodes
> - TPC-H 22/22 through the partial / distributedComplete path and a clear error for a deliberately non-local file;
> (e) `package=true`. Longer term (write it as an Open question with options, do not build now): reading non-local
> blocks under SASL (a SASL-capable libhdfs3 / hadoopfs, or a Java-client read path for remote blocks).
> Then "ITEM 29 DONE".
> **Maintainer, 2026-11-03 13:45 - stand finding on `00e3e896b31e` (item 29 part 1), must be fixed in part 2:** under
> SASL with replication 2 (3 DataNodes, server on dn1, short-circuit) startup is fine now (all 10 tables described via
> the Java client, no skipTable) but **0/22 still pass and even `count(*)` of fully local tables fails**: every query
> runs `CREATE OR REPLACE VIEW tpch.<t> AS SELECT * FROM read_parquet([hdfs://...])` in DuckDB, binding reads the first
> file's footer through hadoopfs, and the first non-local first file (alphabetical: `tpch/nation/data_0.parquet`) fails
> the whole view setup -> `Failed to read from HDFS file ".../nation/data_0.parquet" at offset 0 ... no valid replica
> ... Connection reset by peer`. With the first files of every table put on dn1, counts of local tables and q02/q11/q16
> pass (same md5 as the all-local run), the rest fail on non-local data blocks (expected until item 30). Fix: the view
> must not bind through hadoopfs for a non-local file (create it from the Java-read schema, e.g. typed columns / an
> explicit `schema`/`columns` for read_parquet, or bind lazily per referenced table), and a failing CREATE VIEW must be
> per-table like a failed describe (skip + reason), never failing other tables. Add this exact layout (non-local first
> file of a table the query does not touch) to the sasl-cluster CI cell.

> **Maintainer, 2026-11-03 14:45 - item 30 is the build that goes to the real cluster; its CI must look like it.**
> The target is 3 DataNodes with SASL data transfer, Kerberos, HA NameNodes, one server per DataNode, and a
> ~1.3 TB single table whose files have blocks on several nodes (most files are not held whole by any node). So, in
> addition to the 13:15 note: (a) run the item 30 checks in the `ha-krb-sasl` topology too, not only plain SASL;
> (b) 3 servers, one per DataNode, both profiles, TPC-H 22/22 with correct answers plus a full scan and a
> GROUP BY over a table where NO file is held whole by any node; (c) a cache smaller than the data the query
> needs (`hdfsLocalCopyMaxBytes` below the table size): the query must finish (evict/stream, delete after use),
> not fail or fill the disk; (d) a file larger than the cache limit; (e) log per query how many files went
> short-circuit vs local copy and the copy throughput. The maintainer's local stand will not be available for the
> next hours, so the CI cells are the acceptance test: "ITEM 30 DONE" only with these green and `package=true`.

> **Maintainer, 2026-11-03 13:15 - ITEM 30 right after item 29 part 2 (decision on the Open question "reading
> non-local HDFS blocks under SASL"): option (3), a local copy.** When a file needed by a query has no node holding
> all its blocks (SASL DataNodes, short-circuit only), the node that runs the query copies the file through the Java
> Hadoop client (SASL works) into a bounded node-local cache directory (setting `hdfsLocalCopyDir` +
> `hdfsLocalCopyMaxBytes`, default under the DuckDB temp root, LRU eviction, keyed by path + length + modification
> time so a changed file is copied again) and DuckDB reads the local copy with full Parquet pushdown. Copy whole files
> (parallel per file, bounded concurrency), reuse copies across queries, log `hdfs=localCopy file=... bytes=... ms=...`.
> Only for files that cannot be read short-circuit; local files keep the direct path. Tests: unit (cache keys,
> eviction, concurrent copies of one file), CI cell (3 DataNodes, replication 2, SASL): every TPC-H file readable,
> 22/22, plus a file whose blocks are spread so no node has all of them. Document the disk cost in START-NOTES.
> `package=true`. Then "ITEM 30 DONE". Option (1) (SASL-capable libhdfs3 in hadoopfs) stays a long-term Open question.

ITEM 29 DONE (2026-11-03, core session). **Part 1 done (75e63681, dcc8f919):** (a) on HDFS the views take each
> table's first footer through the Java Hadoop client (`FooterStub`: footer without row groups copied below the DuckDB
> temp root, DuckDB describes that, removed at once; same types and hive partition columns, other stores unchanged); a
> table whose first file cannot be described (any store) is skipped with `views=skipTable ... reason=describe` and a
> query naming it gets that reason instead of failing every query. (c) the `hdfs=shortCircuitOnly` warning says schemas
> go through the Java client and DuckDB reads only files with every block on the node. Pre-release
> `server-1.0.0-00e3e896b31e` (dev CI 41609483775, package 41612114451 with service gate green): on the stand `select 1`
> and queries over tables whose files are all local should work again; other files still fail until part 2.
> **Part 2 done (8ec89fe9, ed7cd026, df3c23f1, 5122cea1; service-hdfs cell 73970819):** (b) with
> `dfs.data.transfer.protection` set `HadoopDataStore` reports as a file's hosts / in the node inventory only DataNodes
> holding **every** block (`wholeFileReadsOnly`); the planner sends each file only to such a live node (backups too),
> and a file no live node holds whole, a join no node can read, or a `complete` answer on a node missing blocks fails
> at once naming the files (not "Connection reset"). Stand finding 13:45 fixed: views bind on a file the node holds
> whole (a table it holds none of gets a typed view that raises the reason when read), one view DuckDB cannot create
> is skipped alone (`views=createFailed`), and partial-query schemas are described on a readable sample / Java footer
> stub (they fell back to a guess: ADBC "inconsistent schema", sum of decimal as double). (d) `service-hdfs.yml` cell
> `sasl-cluster`: 3 DataNodes, 3 servers, Kerberos + SASL, `distributedComplete=true`; schemas tpch (replication 3,
> TPC-H 22/22 on every node), spread (replication 2: exact in parts and merged complete on every node; its first
> files are non-local on some node - the stand's layout), split (one file, 1 MiB blocks, no DataNode holds all:
> refused naming the file). Joins over files no single node holds whole still fail clearly - that is item 30 (local
> copy). (e) `package=true`: see the Log line. **Next: item 30.**
ITEM 30 PART 1 (2026-11-03, core session, a523356e; not yet "DONE"). `LocalCopyCache` (server `storage`): whole
> copies through the Java Hadoop client below `<DuckDB temp root>/localcopy/<hash>/<relative path>` (Hive `k=v`
> directories kept), keyed by location + length + modification time, LRU eviction beyond `hdfsLocalCopyMaxBytes`
> (default 32GiB, 0 = off), copies in use never evicted (over the limit they are deleted when the query ends; a file
> larger than the limit is copied and deleted after use), one copy per file for concurrent queries,
> `hdfsLocalCopyThreads` (4) parallel copies, a short copy refused. Partial endpoints and joins on a node lacking
> blocks copy the ticket's unreadable files and DuckDB reads the copies; the planner treats such files as readable
> anywhere (`localCopies()`: whole-file holders keep priority, the rest least loaded; a join goes to the node with most
> local input). Logs `hdfs=localCopy` per copy, `hdfs=reads files shortCircuit localCopy copied reused copiedBytes
> copyMs copyMBps` per query. START-NOTES documents the disk cost. sasl-cluster cell: `split.t` (no node holds it
> whole) now answered from copies in both modes + a join with spread.orders in parts; TCP-read bound includes the
> copies. 750fea75: a one-endpoint `distributedComplete` plan whose files this node lacks is read from the endpoint
> (it copies) instead of refused; joins described on samples / footer stubs (first CI run 41639379768: join schema
> guessed as utf8 on 2 of 3 nodes, complete split.t refused). **Part 2a done (2026-11-03, 690becd9, 0ebb0171):**
> (1) a `complete` answer computed on a node lacking blocks (non-mergeable shapes such as TPC-H joins, or
> `distributedComplete=false`) copies the files of the tables it reads that the node lacks
> (`ExecutionService.completeFromCopies`: tables named by `QueryTables`, schema-qualified references replaced by
> `read_parquet` over copies + files held whole, typed as the view; a reference the rewrite misses is refused naming
> the files; log `hdfs=completeFromCopies`). sasl-cluster cell: TPC-H 22/22 over `spread` (replication 2) in complete
> mode on all 3 nodes = 66/66 exact, `split.t` join in complete mode too (service-hdfs 41659194422 green 10/10; complete
> answers from copies per node 20-21). **Part 2b step 1 (2026-11-03, d067e622, c00a0fba, 20392696, 94a45267):** a partial-mode plain
> scan (`ExecutionService.concatenatable`: no aggregate / ORDER BY / LIMIT / OFFSET / DISTINCT / window) whose copies
> exceed `hdfsLocalCopyMaxBytes` is read in batches that fit (`copyBatches`: held files in the first batch, a file larger
> than the limit alone), each batch's lease closed before the next is copied, all rows through one client stream
> (`ConcatenatingStreamListener`: listener-owned root fed by `VectorUnloader`/`VectorLoader`; other columns or
> dictionaries refused); log `hdfs=copyBatches`. sasl-cluster cell: schema `chunks` (all lineitem, 1 MiB blocks,
> replication 1), full scan + GROUP BY in both modes on every node; `speed` sets the cache below the smallest file and
> requires a `hdfs=copyBatches` line. **Part 2b step 2 (2026-11-03, b2630cfe):** a partial-mode aggregate that
> `CompleteAnswerMerge` can merge (`ExecutionService.mergeable`: count/sum/min/max per selected group, ORDER BY of
> output columns; endpoint tickets never carry avg - distributed complete sends sum/count) whose copies exceed the
> cache is answered per batch that fits, part answers kept in memory (`CollectedAnswers`) and merged into the
> ticket's answer via `readArrowParts` + `mergeSql`, typed as `resultSchema` (else `merge=fallback`: old path). Logs
> `hdfs=copyBatches ... merge=aggregate`, `hdfs=copyBatches merged parts= partBytes=`. sasl-cluster `speed` now
> requires the chunks GROUP BY merged, no fallback (6 merged, 0 fallback). Part answers are held in JVM memory: a
> GROUP BY with about as many groups as rows holds about its answer per node (not bounded yet).
> **Part 2b step 3 (2026-11-03 evening, a4bbbab0):** also merged per batch of copies: an aggregate with LIMIT (batches
> answer `CompleteAnswerMerge.partQuery` = without ORDER BY / LIMIT, ORDER BY + LIMIT applied to the merge,
> `mergePartsSql`), and a scan with DISTINCT and/or LIMIT (optional ORDER BY of output columns; log `merge=rows`). A
> merge SQL the ORDER BY cannot be applied to is detected before copying (`merge=fallback`, old path). sasl-cluster
> checks chunks GROUP BY ORDER BY LIMIT 3, DISTINCT and a top-5 scan in both modes; `speed` requires `merge=rows`.
> **Still open (part 2b, next session):** (2) (c) cache smaller than a query's
> input for the other shapes - HAVING, aggregates over DISTINCT values / avg / expressions, a scan with ORDER BY and no
> LIMIT (its parts would hold every row in memory), joins and complete answers
> (the footer-answered `count(*)` no longer copies: done 2026-11-03 evening, 712047f8): today the copies
> a query needs are all held at once (over the limit, deleted after use) - bound it (process a ticket's files in
> batches that fit, valid for partial aggregates only if merged; or stream per file) so the disk is never filled.
> (`ConcatenatingStreamListener` sends several DuckDB readers as one stream and can be reused for that.) Complete
> non-mergeable answers over
> more than the cache cannot be computed from copies at once (needs a decision: refuse clearly, or spill to the DuckDB
> temp dir with its own bound);
> (3) ~~`hdfsLocalCopyDir`~~ done 2026-11-03 evening (842f4a88): copies go to a per-process `duckdb-<pid>-*`
> subdirectory there, allow-listed and checked by `LockdownCheck`; the sasl-cluster balanced cell copies into `/copies`;
> (4) CI: the
> sasl-cluster cell is the `ha-krb-sasl` topology with 3 DataNodes / 3 servers and now has TPC-H 22/22 (spread,
> complete) + full scan + GROUP BY over `chunks` (no file held whole), and under `speed` a cache smaller than every
> file (so smaller than the table and than `split.t`); the cell now requires `hdfs=reads` lines with local copies and
> footer-only `count(*)` lines (`footerOnly=`); left: a bound on the copy directory's peak size (disk part done
> 2026-11-03 night, 336f9607: `hdfsLocalCopyMinFreeBytes`, default 1 GiB - a query's new copies must leave that free
> on the copies' disk, unused copies evicted for room first, else refused before copying, naming the files
> (`hdfs=localCopyNoSpace`); copy batches sized by min(cache limit, disk room). So the disk is never filled; a join /
> complete answer larger than the free disk now fails clearly. Still open: a bound below the disk for those shapes =
> the Open question. Small-disk CI stage done 2026-11-03 late (0418b441, 4a1d354f): sasl-cluster balanced ends with
> one server (numServers=1) whose `/copies` is a host tmpfs of largest lineitem file + minFreeBytes (8 MiB) + 4 MiB,
> below `chunks.lineitem`; scan + GROUP BY in parts answered in disk-sized batches before and after a complete chunks
> join that is refused by the guard naming the files, tmpfs peak sampled below its size. It found a bug, fixed: SQL over
> copies stayed in the per-session DuckDB statement cache, whose open statements keep the files open, so evicted
> copies kept their disk space (2nd batch refused with 0 bytes in use); such SQL is now prepared per run and closed);
> (5) `package=true`, then "ITEM 30 DONE". **HAVING / DISTINCT aggregates done 2026-11-04 (e9cdd42a):**
> `CopyBatchMerge` merges batch answers of an aggregate with HAVING (plain count/sum/min/max, selected group columns,
> literals, AND/OR/NOT, comparisons, `+ - *`) and of count/sum over DISTINCT values of one plain column (single-server
> partial mode; distributed tickets never carry these shapes: refused with several servers); log `merge=rewrite`;
> small-disk stage checks HAVING + count(DISTINCT) over chunks. avg is never on this path (routed to complete mode).
ITEM 30 DONE (2026-11-04, core session, d2313a9e; pre-release `server-1.0.0-d2313a9eb651`, Dev CI `package=true`
> 41774819696 with the service gate: service-cluster 41776324282, -hdfs 41776328578, -security 41776332023, -stores
> 41776335441 all green on d2313a9e). Closed as proposed (no maintainer answer to the Open question): the free-disk
> guard (`hdfsLocalCopyMinFreeBytes`) is the bound. **Known limits** (START-NOTES, CHANGELOG): a join, a non-mergeable
> `complete` answer and a scan with ORDER BY and no LIMIT hold all their copies at once; beyond the copies' free disk
> they are refused before copying, naming the files. **Next:** no open core item; stand rerun of item 30 on
> `d2313a9eb651` (SASL HA cluster, 3 servers) is with the maintainer / egret.
> **Next session:** what remains of item 30 is complete answers / joins over more than the copy room (Open question,
> waits on the maintainer) and a scan with ORDER BY and no LIMIT (would need a sorted merge / spill). Proposal: unless
> the maintainer answers, treat the free-disk guard as the bound, run `package=true` and write "ITEM 30 DONE" with
> those two listed as known limits.


> **Maintainer, 2026-11-03 11:45 - answers + ITEM 28 (small, docs).** (1) libhadoop: do **not** bundle it (it does not
> speed anything up: data reads go through hadoopfs, only the few Java footer reads would gain); document in START-NOTES
> how to point the server JVM at an existing libhadoop (`-Djava.library.path`) and that without it footer reads go over
> TCP (SASL works). (2) `speed` with `preserve_insertion_order=false`: keep it; state in CHANGELOG / START-NOTES / the
> profile table that rows of queries without ORDER BY come in any order under `speed` and how to restore the file
> order. (3) Item 27 stand rerun: egret runs the three-way (scan x1/x4/x8 + ADBC export) on `413485ba80fd` now.
> Then "ITEM 28 DONE"; no pre-release needed for docs only.
ITEM 28 DONE (2026-11-03, core session, docs only, no CI/pre-release). START-NOTES: libhadoop bullet (not bundled;
> `-Djava.library.path` / `LD_LIBRARY_PATH` to an existing Hadoop 3.x `lib/native`, `dfs.client.read.shortcircuit` +
> `dfs.domain.socket.path` in the class-path `hdfs-site.xml`; without it only the Java footer reads go over TCP, SASL
> works); "Row order under `speed`" paragraph + profile table cell (ORDER BY or `-DduckDbPreserveInsertionOrder=true` /
> `DUCKDB_PRESERVE_INSERTION_ORDER=true` restores the file order); CHANGELOG "Documentation" entry. **Next:** no open core
> item; item 27 stand rerun is with egret (Open questions).

> **Maintainer, 2026-11-03 00:45 - NEW ITEMS 26-27 (take 26 first). Every finished item: `package=true` (the service gate
> must pass) and a dated Log line.**
> **ITEM 26 - hadoopfs must read short-circuit.** service-hdfs / service-cluster show every block read over TCP
> (`ReadBlockOpNumOps == BlocksRead`) although short-circuit is configured. On the target cluster DataNodes require
> SASL data-transfer protection (`dfs.data.transfer.protection`), which libhdfs3 does not speak: there only
> short-circuit local reads work. (a) find why hadoopfs does not use the domain socket (settings it reads: libhdfs3
> `dfs.client.read.shortcircuit`, `dfs.domain.socket.path` in `LIBHDFS3_CONF`, the server's `duckDbHdfsShortcircuit` /
> `duckDbHdfsDomainSocketPath`; socket permissions; DataNode `dfs.client.read.shortcircuit` and
> `dfs.block.local-path-access.user`); (b) fix and prove it in CI: a service-hdfs cell whose DataNode enforces
> `dfs.data.transfer.protection=authentication` (TCP reads must fail, short-circuit reads pass 22/22), with the
> DataNode metrics showing short-circuit reads; (c) a clear startup/first-read error when a node can neither
> short-circuit nor read over TCP.
ITEM 26 DONE (2026-11-03, core session, e016818c..25aa7eec; pre-release `server-1.0.0-25aa7eec0f0f`). **Next: item 27.** **(a) Cause:** the hadoopfs
> extension hands libhdfs3 its own `hdfs_shortcircuit` (default false) and `hdfs_domain_socket_path` (default empty),
> which override `dfs.client.read.shortcircuit` / `dfs.domain.socket.path` in `LIBHDFS3_CONF`; libhdfs3 reads
> short-circuit only with both set (reproduced locally against apache/hadoop 3.4.1: either one alone, or LIBHDFS3_CONF
> alone, reads over TCP; both set -> `REQUEST_SHORT_CIRCUIT_FDS success`, no TCP block). The server set them only from
> explicit `duckDbHdfsShortcircuit` / `duckDbHdfsDomainSocketPath` (env `HDFS_SHORTCIRCUIT` / `HDFS_DOMAIN_SOCKET_PATH`
> also work). Note: `ReadBlockOpNumOps` also counts short-circuit fd requests; the TCP measure is `BlocksRead`.
> **Fix:** unset, both now come from LIBHDFS3_CONF, then the server's Hadoop configuration (`HdfsShortCircuit`; startup
> line `hdfs=shortCircuit enabled=... source=...`); a missing socket or a non-local block still falls back to TCP
> (checked). **(c)** with `dfs.data.transfer.protection` set and short-circuit off or no socket on the node, the start
> stops with the reason; with it on, `hdfs=shortCircuitOnly` warns that blocks without a local replica cannot be read.
> **(b)** `service-hdfs.yml` cell `ha-krb-sasl` (DataNode `dfs.data.transfer.protection=authentication`: plain TCP
> read refused, SASL read passes) answers TPC-H 22/22 short-circuit (~930 fd requests); every cell checks short-circuit.
> **Stand:** short-circuit now follows the LIBHDFS3_CONF / hdfs-site.xml values without extra settings; check the
> `hdfs=shortCircuit enabled=true` line on every node.
> **ITEM 27 - S3 single-stream scan and export vs upstream.** Fresh three-way run (upstream `6e264c10f403`): speed S3
> scan x1 0.80 and ADBC export 0.73 of upstream (x4/x8 0.93-0.96); balanced lower still. Upstream lists with Hadoop s3a
> and reads with httpfs. Profile one full `lineitem` read on S3 (CI fake S3), compare DuckDB httpfs settings
> (`http_keep_alive`, `s3_url_style`, read-ahead / range sizes, `threads` per scan, parallel row-group reads), Arrow
> batch sizes and the Flight writer path; implement what closes the gap; measure with the scan perf workflow (x1, x4,
> export) against upstream on the same runner.
ITEM 27 DONE (2026-11-03, core session, 413485ba; pre-release `server-1.0.0-413485ba80fd`). **Next: no open item from
> the maintainer's 2026-11-03 list; take the next open numbered item below or ask.** New manual workflow `scan-perf.yml`
> (`tools/ci/scan-adbc.py`): lineitem on a local S3 endpoint (rclone), full `SELECT *` read x1 / x4 / Parquet export via
> ADBC, for this ref (profile), option variants and the upstream commit (built with its Hadoop runtime, `s3a://` data
> dir) on one runner, answers checked. **Cause of the scan gap:** `preserve_insertion_order` (upstream sets false, ours kept
> DuckDB's true): with it, parallel scan threads wait to hand on batches in file order. Same batches (458), batch size and
> Flight path otherwise; a 64 MiB `streaming_buffer_size` gives nothing on S3 (x1 910 vs 910, +300 MiB peak). **Fix:**
> `speed` offers `duckDbPreserveInsertionOrder=false` (explicit setting wins, balanced unchanged). SF5, 4 CPUs, best of 3,
> MB/s (ratio to upstream 6e264c10): speed before x1 548 (1.05) / x4 751 (0.90) / export 191 (1.05); after 653 (1.25) /
> 856 (1.02) / 178 (0.98); same answers, peak 1.9 GiB vs upstream 2.7 GiB (run 41589080058; without upstream 41585815577,
> 41587292385: x1 886-910 -> 1118-1121). The export shape is bound by the client's Parquet writer on the runner (all
> configs ~180-330 MB/s), so it cannot show a server gap here; the stand's export 0.73 needs the stand rerun (Open questions).
> *2026-11-03 07:45 (core session): no open core item.* Every numbered item left is a stand check (2, 13, 15, 27
> rerun) or waits on the maintainer (0 S7/S8, 8, 9, 1b libs pruning, Open questions: item 27 stand rerun, libhadoop for the
> Java client). The core lane idles until the maintainer adds an item or answers one of those.

> **Maintainer, 2026-11-02 18:00 - BUG FIRST (before item 24): HDFS is broken with `f06b5834e76e` on a real cluster.**
> Production-like Hadoop 3.1.3 HA cluster (Kerberos, short-circuit local reads, `hdfs://<nameservice>/data/parquet`,
> 3 DataNodes, our `hadoopfs` 1.5.6 extension). Two failures, every query, every node:
> 1. **balanced**: every query is refused - `query=refused`, DuckDB `Invalid Input Error: Attempting to execute an
>    unsuccessful or closed pending query result` (no stack in the log), even `SELECT count(*) FROM tpch.lineitem`;
> 2. **speed / dc** (shared DuckDB): start fails - `IllegalStateException: DuckDB cannot be set up for the data store`
>    from `DuckDbAdapter.openSharedRoot -> LockdownCheck.verify`: `allowed_directories` reads back the HDFS root as a
>    path *relative to the server's working directory* (`<cwd>/hdfs:/<nameservice>/data/parquet/`), not `hdfs:/...`.
> **Root cause found on the maintainer's HA + Kerberos stand (2026-11-02 18:40):** with only
> `-Darrowflight.duckdb.extensionDir` set, `hadoopfs` is NOT loaded for an `hdfs://` data dir; both failures reproduce
> exactly. With `-DduckDbHdfsExtension=<extensionDir>/v1.5.6/linux_amd64/hadoopfs.duckdb_extension` (or env
> `DUCKDB_HDFS_EXTENSION`) f06b5834e76e answers TPC-H SF1 22/22 in balanced AND speed. The load logic is the same in
> 4eaab05 / 7562 / f06 (old gap). Fix instead of (b) below: resolve `hadoopfs` from `extensionDir` when the data dir
> is `hdfs://` (like httpfs for S3), and if it cannot be found, stop at start with a clear message - never start and
> refuse every query. Keep (a), (c), (d).
> (Old) hypothesis: `SET allowed_directories` runs before `hadoopfs` is loaded, so DuckDB 1.5.6 does not know the `hdfs:`
> scheme and makes the collapsed `hdfs:/ns/...` an absolute local path; then (1) every `hdfs://` read is outside the
> allowed directories and the real error is hidden behind the pending-result wrapper. Do: (a) reproduce in CI with a
> real HDFS (Hadoop container, nameservice-style URI `hdfs://<ns>/...` if an HA-less nameservice is not possible use
> `hdfs://<host>:<port>/...`) for balanced AND speed, TPC-H SF1 22/22 - this path has no end-to-end CI test today;
> (b) fix the order (load the storage extensions before the lockdown) and/or allow-list the HDFS root in the form
> DuckDB stores it; (c) surface the underlying DuckDB error instead of the pending-result wrapper (log the first error
> of a refused query with its stack); (d) `package=true` pre-release. Then write "HDFS FIX DONE" at the start of a line
> and continue with item 24 (its build will then carry both).

> **Plugins lane, 2026-11-02 (service matrix, cell `ranger`) - BUG FIRST (after the HDFS fix): under any authorization
> provider half of TPC-H is refused.** `FlightAuthorization.requireQuery` names a query's tables with
> `ParquetQueryParser.parse` unless `hasNestedQuery` is true, and that parse refuses what DuckDB would run: comma joins
> (`FROM a, b WHERE ...`: q3, q5, q10, q12, q14, q19 -> INVALID_ARGUMENT "Can only select from ONE table"), a FROM
> subquery that `flattenSubqueryWrapper` flattens so `hasNestedQuery` says false (q7, q8, q9, q13, q22 -> "A subquery
> in FROM is supported only in the form ..."), and any `?` parameter (prepared statements with bound parameters ->
> "Statement parameters (?) are not supported"). Without a provider (`ldap`/`jwt`/`hive` cells, allow-all) the same
> 22 queries and the prepared query pass. Reproduce: `service-security.yml` cell `ranger` (run 41483268562; also with
> the built-in `ranger` provider - same code path). Suggested fix: when the parse fails (or always), name the tables
> with `QueryTables.of(text)` (DuckDB's parse; it accepts joins, subqueries and `?`), keep refusing what it refuses;
> regression tests: a comma join, a FROM subquery and a `?` query under a test provider are answered, with every table
> checked. Fixed when the `ranger` cell's 22 queries + prepared pass.

RANGER TABLE CHECK FIX DONE (2026-11-02, core session, 48090377). `FlightAuthorization.requireQuery`: when the text
> parse refuses a query (comma join, `?`/`$n` parameter) or its FROM-subquery flattening throws (a FROM subquery with a
> join, aggregate or GROUP BY), `QueryTables.of` (DuckDB's parse) names every table and each is checked; what it
> refuses (table functions, catalog-qualified names, several statements, non-SELECT) stays INVALID_ARGUMENT; a name
> without schema stays UNAUTHORIZED. Test `FlightAuthorizationTextParseTest` (TPC-H-shaped comma join, q13/q9-style
> FROM subqueries, `?` and `$3`: answered with exactly their tables checked; an unreadable table in each denied).
> service-security 41488081427 on 48090377: all 8 cells green, **ranger balanced + speed green** (22 queries +
> prepared + mask/filter probes). Dev CI + `package=true` 41491152401 green (branch `ci/core-authz-fix` = main f8ba588a;
> the main push runs were cancelled by lane 3 pushes), pre-release `server-1.0.0-f8ba588a8295`. Next: item 25 core part.

> **Maintainer, 2026-11-02 18:30 - ITEM 25 SPLIT across the lanes** (runs in parallel): plugins lane ->
> `service-security.yml` (LDAP, JWT, Ranger, Hive tables), catalogs lane -> `service-stores.yml` (S3, lakeFS, Ozone,
> Iceberg, PostgreSQL/MySQL), lane 3 -> `service-cluster.yml` (3 nodes on HDFS and S3, node loss). **Core lane, after
> the HDFS fix:** `service-hdfs.yml` (HDFS plain + **HA nameservice + Kerberos (KDC container) + short-circuit**, one
> node, balanced and speed, TPC-H SF1 22/22) and the **gate**: the `package=true` job publishes only when the latest
> run of every `service-*.yml` on the same commit is green (wait for them or dispatch them). The description below is
> the original single-lane version; follow the split.
> **(orig.) ITEM 25 right after the HDFS fix: SERVICE MATRIX gate for every pre-release.**
> The HDFS failure reached a real cluster because no CI run talks to real services end to end with the current
> build. Add a workflow `service-matrix.yml` that runs on every `package=true` (and on dispatch) and blocks the
> pre-release if any cell fails. For each service a real container, the server in **balanced and speed** (single
> node, plus a 3-node cluster for HDFS and S3), TPC-H SF1 22/22 with answers checked + metadata + a prepared query:
> HDFS plain and **HA nameservice + Kerberos (KDC container) + short-circuit** (`docker-compose.ci.yml` already has a
> NameNode/DataNode layout), S3 (MinIO), lakeFS, Ozone (S3 gateway), Hive Metastore (Parquet/ORC/text/Avro tables),
> Iceberg REST (Polaris or Lakekeeper) + Hadoop catalog, PostgreSQL/MySQL (jdbc plugin), LDAP (OpenLDAP) and JWT
> login, Ranger (policies on table + a mask + a row filter, if a Ranger container fits; else the existing in-process
> Ranger test, but through the real server). Matrix jobs in parallel; a summary table (service x profile -> pass/fail
> + first error line) in the job summary. Document it in CONTRIBUTING/STATUS. Then "ITEM 25 DONE".

ITEM 25 CORE PART DONE (2026-11-02, core session, 759b3f28 / f5579621). (1) `service-hdfs.yml` +
> `tools/ci/service-hdfs-cell.sh`: one server node on apache/hadoop 3.4.1 (1 DataNode, short-circuit configured, server in
> the DataNode's network namespace with its domain socket, hadoopfs from `extensionDir` only), topologies `plain`, `ha`
> (nameservice `ns1`, shared edits directory, manual failover; nn1 standby / nn2 active, so the client fails over) and
> `ha-krb` (ha + Kerberos: MIT KDC container, nn/dn/HTTP principals from a keytab, block access tokens, DataNode without
> SASL data-transfer protection via `ignore.secure.ports.for.testing` - the CI stand-in for the stand's privileged-port
> DataNodes; the server logs in itself with `hdfsKerberosPrincipal`/`hdfsKerberosKeytab`, startup line
> `hdfs=kerberosTicketCache` checked) x balanced / speed; TPC-H SF1 22/22 + metadata + prepared (lane 3's
> `service-cluster-check.py`). Runs 41497147537 (push) and 41500352375 (gate): 6/6 pass, 0 refused. As lane 3 found, all
> block reads go over TCP (`ReadBlockOpNumOps == BlocksRead`): hadoopfs does not read short-circuit (see Open questions).
> (2) Gate: Dev CI `package=true` has a job `service-gate` (`tools/ci/service-gate.sh`): the latest run of every
> `service-*.yml` on the commit must be green; missing or cancelled runs are dispatched on the same branch (only while it
> still points at the commit - dispatch `package=true` from a pinned branch like `ci/core-gate` when other lanes are
> pushing to main) and waited for (up to 180 min). Verified: Dev CI 41498383883 on `ci/core-gate` (= main 57e05488)
> dispatched service-cluster 41500347523, -hdfs 41500352375, -security 41500357307, -stores 41500362497 (all green), then
> published pre-release `server-1.0.0-57e054887f7a`. Documented in CONTRIBUTING (Service matrix) and CHANGELOG.

HDFS FIX DONE (2026-11-02, core session, 385fa083 / 2f307313 / c4cd985f; pre-release server-1.0.0-c4cd985f37e3).
> **Cause found (reproduced locally on DuckDB 1.5.6 with our `hadoopfs-v1.5.6-afc3`):** 1.5.6 stores each
> `allowed_directories` entry through `VirtualFileSystem::CanonicalizePath` of the file system that claims the path.
> With hadoopfs loaded (`LOAD` already runs before the lockdown in `configureConnection`, so the order is right) an
> `hdfs://ns/d` root reads back as `hdfs:/ns/d/` and the check passes, in balanced and in the shared DuckDB
> (`DuckDbAdapterTest.hadoopfsUnderTheLockdown*`, now run in Dev CI with the real extension). The `<cwd>/hdfs:/...` form
> appears **only when no hadoopfs is loaded in that DuckDB**: then the local file system makes the root relative to the
> working directory, every `hdfs://` read fails with `IO Error: No files found` wrapped by the JDBC driver as `Attempting
> to execute an unsuccessful or closed pending query result`. Balanced did not notice because it ran the startup check
> only when `duckDbHdfsExtension` or a setup statement was set; speed always checks. **Stand: check that
> `-DduckDbHdfsExtension` / `DUCKDB_HDFS_EXTENSION` reaches the server JVM on every node** (startup line
> `duckdb=hdfsExtensionLoaded` must appear; with this build a missing one stops the start with `DuckDB has no file system
> for hdfs:// ... set duckDbHdfsExtension`). Done: (b) balanced runs the lockdown check at startup whenever the lockdown
> has roots; the check names the missing extension (`LockdownCheck.unhandledScheme`); per the maintainer's root cause
> (only `extensionDir` set): an `hdfs://` data dir resolves `hadoopfs` from `arrowflight.duckdb.extensionDir` when
> `duckDbHdfsExtension` is unset, and stops the start if the directory lacks it
> (`ConfigAdapterTest.hdfsDataDirFindsHadoopfsInTheExtensionDir`); (c) refused queries carry DuckDB's
> own error line (`DuckDbErrors.errorLine`: `IO Error ...`/`Permission Error ...` instead of the wrapper) to the client
> and the log, and the first refusal on a node is logged with its stack (`query=refused ... first=true`). Tests:
> `LockdownCheckTest.namesTheExtensionAUriRootNeeds`, `.balancedServerWithoutHadoopfsStopsAtStartup`,
> `DuckDbErrorsTest`, `DuckDbAdapterTest.hadoopfsUnderTheLockdownOfTheSharedDuckDb` (Dev CI now runs the three hadoopfs
> tests with the real v1.5.6 extension: libssl1.1 / libxml2 2.9 / ICU 66 from the Ubuntu 20.04 pool on LD_LIBRARY_PATH).
> (a) real HDFS end to end: lane 3's `service-cluster.yml` (apache/hadoop 3.4.1, NameNode + 3 DataNodes, short-circuit
> on, 3 server nodes, TPC-H SF1 checked) on 2f307313, run 41469353046: hdfs balanced / speed / speed+dc / node loss all
> green, 0 refused (it sets `DUCKDB_HDFS_EXTENSION`; the extensionDir path is covered by the unit test). Not covered: HA
> nameservice + Kerberos (stand only). (d) `package=true` 41475681887 green, pre-release `server-1.0.0-c4cd985f37e3`.

> **Maintainer, 2026-11-02 - ITEM 24 (take it first): `resourceProfile=speed` turns the DuckDB external file cache on.**
> egret wave `fc-s3-f06b5834e76e` (run 41437523179, `results/fc-s3-f06b5834e76e-41437523179/`, S3, 2 CPUs / 6 GB, 3
> rounds): speed + `-DduckDbExternalFileCache=true` vs speed: TPC-H SF10 ADBC 262.5 -> 42.7 s (0.16 every round); small
> queries p95 at c1/c8/c32 0.03-0.05 (c32 p95 18.0 s -> 0.58 s, the S3 tail of ITEM 23b is gone), p50 0.25-0.44; scans x4/x8
> +6-8 %, x1 0.93; peak RSS x1.6-2.1 (up to ~3 GB of 6). 0 errors. Upstream has DuckDB's file and metadata caches on by
> default (its 325a26b2c6 adds a switch to turn them off). Do: (a) under `speed` with the shared DuckDB, offer
> `duckDbExternalFileCache=true` (explicit setting still wins); the cache lives in the one shared instance, so it is
> bounded by the shared memory limit - verify that (unit test of the profile + a CI check that peak RSS stays under the
> container limit on S3 SF10 and on local); (b) HDFS: the cache was off because per-connection instances grew to the
> container limit on HDFS - run the hadoopfs path (`tpch-perf.yml` on the HDFS store if there is one, else the fake-HDFS /
> local path) with speed + cache and confirm memory is bounded; if HDFS still grows, keep the cache off for hdfs:// only;
> (c) also check DuckDB's Parquet metadata cache (`parquet_metadata_cache`) the same way and add it if it helps;
> (d) CHANGELOG + START-NOTES (speed row: what it turns on and the memory cost); (e) one `package=true` pre-release.
> Then write "ITEM 24 DONE" at the start of a line.
>
ITEM 24 DONE (2026-11-02, core session, 518a2475).
> (a) `speed` offers `duckDbExternalFileCache=true` while the shared DuckDB is
> on (explicit `-D`/env wins; `speed` with `duckDbSharedDatabase=false` and `balanced` keep it off). One buffer pool, so
> the node-wide `memory_limit` bounds it: `S3IntegrationTest.theExternalFileCacheOfTheSharedDuckDbStaysWithinItsLimit`
> (2 sessions read 3x the 128 MiB limit twice: cache <= limit); the private OOM-retry DuckDB of a thread never caches
> (`DuckDbSharedDatabaseTest.onlyTheSharedDatabaseKeepsTheExternalFileCache`); startup line `duckdb=externalFileCache
> nodeWide=<limit> privateDatabase=off bound=sharedMemoryLimit`. Dev CI 41453962047 green. 2 CPUs / 6 GB, -Xmx3g,
> direct 2g, 1 round: TPC-H SF10 **S3** balanced 283.6 s, speed 91.2 s, peak 1640 vs 3317 MiB, same answers (tpch-perf
> 41453978726); **local** 40.0 vs 37.6 s, peak 1690 vs 1717 MiB (41458186484; local files are not cached).
> small-query-perf 41453983213 (S3, 0 errors, 0 OOM retries), quota / pinned: speed c1 214 / 176 q/s p95 7.5 / 9.9 ms
> (speed without the cache 43 / 42 q/s, 38.6 / 39.2 ms; balanced 42 q/s 39 ms); c8 314 / 323 q/s p95 65 / 43 ms
> (no cache 170 / 179, 105 / 97 ms); c32 392 / 401 q/s p99 189 / 194 ms (no cache 239 / 260, 355 / 305 ms) - the c8
> p95 spread of 23b is gone. (b) **HDFS not measured**: CI has no HDFS store (hadoopfs IT skipped). The OOM kills on
> HDFS came from per-connection instances each caching up to their own limit; with the shared DuckDB there is one
> limit, as shown on fake S3. **egret / stand:** run speed on the HDFS store and watch peak RSS; if it still grows past
> the shared limit, the fallback is to keep the cache off for hdfs:// data dirs under `speed`. (c)
> `parquet_metadata_cache`: the s3 plugin already turns it (and `enable_http_metadata_cache`) on by default
> (`arrowflight.s3.metadataCache=true`, lakeFS inherits) in both profiles, so the S3 numbers above include it; local
> reads footers from the page cache - not added. (d) CHANGELOG, README, START-NOTES speed row. (e) pre-release: dev-ci `package=true` 41459673523 green, pre-release `server-1.0.0-fca6512a8046` (7 assets); **egret:** re-measure speed vs balanced on it (S3 and HDFS).

> **Maintainer, 2026-10-30 14:40 - ITEM 23b, bug first: `resourceProfile=speed` fails S3 small queries at 32 clients.**
> egret run 41029626461 (`results/ITEM23-d752a7358a65.md`, 2 CPUs / 6 GB, -Xmx3g, direct 2g): under `speed`, S3 small
> queries at 32 clients fail in every round (ADBC 702-753 / 1280, JDBC 66-91 / 1280; failed classes show as "answers
> differ"); balanced 0 errors, local c32 clean, no OOM kill. The error text (artifact `ab-i23-small-s3`,
> `B/r*/small-*-c32.err`) is DuckDB's own: `Out of Memory Error: failed to allocate data of size 1.0 MiB (... /1.0 GiB
> used) - Reducing the number of threads ...`. So the shared DuckDB under `speed` gets one **node-wide 1 GiB** limit
> (6 GB - 3 GB heap - 2 GB direct) and 32 concurrent S3 queries with all-core threads exhaust it; balanced has
> per-connection limits and fewer threads. Fix so that `speed` never fails a query that balanced answers, e.g.:
> size the shared limit with the speed profile's own heap/direct budget (or give `speed` a smaller heap/direct share),
> bound concurrent producing statements / threads per query in the shared database under memory pressure, and/or
> retry a statement that hit DuckDB OOM once on a private connection with balanced sizing. Unit test for the 6 GB /
> -Xmx3g / direct 2g profile; CI check: `tpch-perf`-style S3 small queries at 32 clients under `speed` with 0 errors.
> Keep the gains measured there (c8/c32 p50 -37-50 %, scan x8 +36-43 %, load +11-22 %); also look at the S3 c8
> p95/p99 tail (1.38-1.64 vs balanced). Then `package=true` and "ITEM 23b DONE" (one line, at the start of a line).

> *Partly done 2026-10-30 (core session, eb1f15d4 + 5ffcb9bf) - **not** "ITEM 23b DONE": `speed` still fails S3 c32.*
> (1) `speed`'s node-wide `duckDbMemoryLimit` = what balanced gives its expected connections together (per-connection
> limit x connections, <= 80 % of memory): 2 GiB instead of 1 GiB on the egret profile (the old 75 % term was always
> smaller; dropped). (2) A query that runs out of the shared DuckDB's memory **before anything was sent** runs once more
> on a private per-thread DuckDB sized as one balanced connection (`duckdb=outOfMemoryRetry`); the schema now goes out
> with the first batch. Unit tests: `DuckDbSharedDatabaseTest.outOfMemory*`, `ResourceProfileTest.speedNeverGives...`.
> Dev CI 41050634698 green. (3) CI check: `small-query-perf.yml` takes `store=s3`, `memory`, fails on any query error,
> uploads client/server logs (`small-query-logs`). Runs 41050643434 / 41052300882 (s3, 6g, 2 CPUs, -Xmx3g, direct 2g):
> balanced (8d8321ed and head) 0 errors, c32 148-226 q/s, p99 474-1223 ms; **speed fails at c32 in both CPU modes**
> with `Out of Memory Error ... (1.9 GiB/2.0 GiB used)` although 13-108 queries per step were rescued by the retry -
> the failing ones had already sent a batch (streamed results). speed c1/c8: c8 p50 31-34 ms vs balanced 45-55 ms, but
> p95 ~120 ms vs 75-96. **Next core session:** find what holds ~2 GiB in the shared DuckDB with 32 S3 small queries
> (`duckdb_memory()` by tag / server log of run 41052300882's artifact; suspects: httpfs read buffers per thread x
> threads x queries, the parquet metadata cache), then bound it: e.g. under `speed` cap concurrent producing streams in
> the shared DuckDB (`duckDbProducingStreams` ~ cores x 2) or per-query threads, or a larger limit; rerun
> `small-query-perf.yml store=s3 memory=6g clients=1,8,32 headOptions=-DresourceProfile=speed` until 0 errors.

> **ITEM 23b DONE (2026-10-30, 843e4ad5).** Root cause found with a local repro (in-process server on the shared
> DuckDB, fake S3, 32 clients, `-Dperf.shared=2:2048MiB`): `duckdb_memory()` showed **ALLOCATOR 2042 MiB** - every
> session of the shared DuckDB cached up to `duckDbStatementCacheSize` (64) prepared statements, and a bound S3 scan
> keeps httpfs's 1 MiB read buffer, so ~32 sessions x 64 statements filled the 2 GiB limit (cache size 1: no OOM).
> Fix: the sessions' caches share one node-wide budget (memory limit / 8 at 1 MiB each = 256 for 2 GiB, startup log
> `cachedStatementBudget=`); past it a session evicts its own LRU statement. OOM in the shared DuckDB now logs
> `duckdb=sharedOutOfMemory` with memory by tag. Balanced is unchanged. Dev CI 41076937636 green; small-query-perf
> 41076949440 (s3, 6g, 2 CPUs, -Xmx3g, direct 2g, 1 round) **speed 0 errors, 0 OOM retries**: c32 263 / 275 q/s
> (balanced 152 / 170), p99 323 / 289 ms (balanced 926 / 916); c8 p50 32 / 34 ms (balanced 52 / 47). `package=true`
> run 41079217638 green, pre-release `server-1.0.0-843e4ad5b610` (7 assets). **egret:** re-measure speed vs balanced. **Still open (not a failure, follow-up for the next core session):** speed's low-concurrency tail on
> S3 - c1 35 q/s vs 43-45, p95 58 vs 36-38 ms; c8 p95 115-117 vs 77-94 ms. Suspect: `duckDbThreads` = all cores per
> query in the shared DuckDB (each point lookup fans out to every thread) - try `small-query-perf.yml store=s3
> memory=6g headOptions="-DresourceProfile=speed -DduckDbThreads=1"` and compare c1/c8 p95.
>
> *Follow-up done 2026-10-30 (f06b5834): the c1 tail was too **few** threads, not too many.* `speed` gave the shared
> DuckDB `duckDbThreads` = cores = 2 while balanced gives every connection 4 (floor `MIN_THREADS`). Run 41083790232
> (s3, 6g, 2 CPUs, one round, same runner; `small-query-perf.yml` `headOptions` now takes several configs split by
> `;`): pinned c1 balanced 42-49 q/s p95 33-36 ms; speed 39.5 / 53 ms; speed+threads1 26 / 102 ms (worse);
> speed+threads4 50 / 32 ms; c8 p95 balanced 62-64, speed 106, threads4 83; c32 345-348 q/s for all speed variants
> (balanced 212-237). Fix: `speed` threads = max(cores, balanced's threads per query) (`ResourceProfile.speedThreads`,
> test `speedNeverGivesFewerThreadsThanBalanced`; 4+ cores unchanged). Confirmation run 41086327483 on f06b5834
> (slower runner): 0 errors; pinned c1 speed 44.0 q/s p95 36.6 = balanced 44.0 / 37.0; c32 271 vs 176 q/s, p99 298
> vs 812 ms. **Still open (small):** speed's c8 p95 is ~1.2x balanced (pinned 95 vs 77, quota 104 vs 95 ms) while
> its c8 p50 is lower (36 vs 45) and q/s higher (187 vs 169) - a wider spread in the shared pool, not a slowdown;
> next idea if wanted: `duckDbThreadsUnderLoad` under speed. `package=true` 41088951155 green, pre-release
> `server-1.0.0-f06b5834e76e`. **egret:** re-measure speed vs balanced on it.
>
> *c8 p95 follow-up checked 2026-10-30 (core session, run 41092186152, no code change):* `duckDbThreadsUnderLoad`
> cannot apply under `speed` (the shared DuckDB's threads are node-wide; the adapter ignores it there), so the lever
> left is `duckDbProducingStreams`. S3, 6g, 2 CPUs, one round, pinned: speed c8 p50/p95 37/96 ms, 180 q/s, c32 262
> q/s; +cap 8: 38/96 ms, c32 190 q/s; +cap 4: 55/99 ms, 135 q/s, c32 140 q/s; balanced 45/74 ms, 174 q/s, c32 173
> q/s (quota mode the same picture). The cap does not narrow the c8 tail and costs c32 throughput, so `speed` stays
> as it is; the c8 p95 spread is accepted (higher q/s, lower p50). Nothing open in the core lane's Next steps.

> **Maintainer, 2026-10-29 22:10 - NEW ITEM 23 after WRAP-UP (take it first): speed for resources, one switch.**
> Default results stay as they are (final egret run: default path = 7562, upstream native 20-25 % faster on 4-stream
> scans at 2-3x our memory). Add **`resourceProfile`** (`-DresourceProfile` / env `FLIGHT_RESOURCE_PROFILE`), values
> `balanced` (default, today's behaviour, nothing changes) and **`speed`**: trade memory and CPU for speed by turning on
> what we already measured as faster - `duckDbSharedDatabase=true` (with `duckDbSharedMaxThreads` = all cores),
> `flightZeroCopyWrites=true`, `duckDbThreads` = cores (not the 19b size rule), a larger DuckDB memory limit (node-wide,
> e.g. 75 % of the container/host memory minus the JVM heap and direct budget), `endpointsPerServer` 4 for partial scans,
> a larger backpressure threshold (16 MiB) and the S3/lakeFS read cache on with a size from free memory (the s3 plugin's
> cache settings). Any setting the operator sets explicitly wins over the profile. Log one startup line with the
> effective values. Steps: (a) ConfigAdapter + profile resolution + unit tests for 4/16/64-core and 6/32/256 GB profiles
> (explicit settings win); (b) CI perf check in `tpch-perf.yml` (balanced vs speed, local + S3, peak RSS recorded);
> (c) CHANGELOG + START-NOTES (what `speed` turns on and its memory cost); (d) one `package=true` pre-release.
> Then write "ITEM 23 DONE" here; egret measures speed vs balanced vs upstream native.
>
> *(a)-(d) done 2026-10-29 (1a25c7e1, see Log), **but `speed` is slower on S3** - not "ITEM 23 DONE" yet.* Dev CI
> 40937759137 + 40941532522 green, pre-release `server-1.0.0-1a25c7e13802`. TPC-H SF10, 4c/8g (-Xmx3g, direct 2g), 1
> round: local (run 40937773731) default 13.93 s, threads4 13.75 s, speed 13.76 s, peak 1680 / 1671 / 1770 MiB;
> **s3 (run 40939989610) default 243.65 s, threads4 241.84 s, speed 323.92 s (1.33x slower), peak ~1650 vs 3252 MiB**;
> 22/22 same answers everywhere. Prime suspect: the s3 read cache `speed` turns on (`-Xmx`/5 = 614 MiB; one pass reads
> every file once, so it only adds the loopback hop and heap). Isolation run 40945132304 (`extra=-DresourceProfile=speed
> -Darrowflight.s3.cacheMegabytes=0`, store=s3) was running at session end. **Next core session:** read that run; if the
> cache is the cause, drop the read caches from `speed` (one `offer` loop in `ResourceProfile.speed`, the test
> `speedSizesTheSharedDuckDbByHost` / `smallHeapLeavesTheReadCachesOff`, CHANGELOG/START-NOTES rows), else try
> `-DresourceProfile=speed -DduckDbSharedDatabase=false` next; then `package=true` and "ITEM 23 DONE".
>
> **ITEM 23 DONE (2026-10-29, d752a735).** Isolation run 40945132304 (s3, speed with the s3 cache off) 286.21 s vs
> default 284.45 s: the read caches were the cause. `speed` no longer turns the s3/lakeFS read caches on (they stay as
> configured). Confirmation run 40951528634 (s3, SF10, 4c/8g): default 388.40 s, threads4 397.20 s, speed 388.29 s,
> 22/22 same answers, speed peak 1696 MiB. Dev CI `package=true` 40951524580 green, pre-release
> `server-1.0.0-d752a7358a65`. **egret:** measure speed vs balanced vs upstream native on this pre-release.

**WRAP-UP DONE (2026-10-29 13:00, core lane).** Final pre-release `server-1.0.0-1e7b43a4e0c7` (dev-ci `package=true`
on 1e7b43a4, 7 assets) carries main's last code change; everything after it is `[skip ci]` docs. Plugins and catalogs
lanes wrote DONE, lane 3 is paused. The core lane takes no further items until the maintainer lifts FINISH MODE (the
S3 slowdown item below stays open for then).

> **Maintainer, 2026-10-29 13:00 - FINISH MODE.** No new features or investigations; finish what is started. Core lane:
> (1) item 22: the thread cap for the shared DuckDB on large nodes (small change, speed) + CI test; (2) finish what is
> half-done and keep CI green; (3) final consolidation: CHANGELOG and START-NOTES describe every setting added since
> 7562a5bdb7b9 with its default, one final `package=true` pre-release from main. Plugins lane finishes P6, catalogs lane finishes C1 2b + C2, the distributed lane stays paused. When (1)-(3) are done, write
> "WRAP-UP DONE" at the top of Next steps and stop taking items.
>
> *(1) done 2026-10-29 (0e9b9b5d, see Log):* `duckDbSharedMaxThreads` (default 8, 0 = no cap) - shared DuckDB threads
> min(cores, cap) unless `duckDbThreads` is set; unit tests for 4/16/64-core profiles. **Stand:** 16c/24g shared vs off
> again (c1/c8 p50, mixed p99, TPC-H) on the pre-release. **Next for the core lane: (3)** consolidation of CHANGELOG +
> START-NOTES (every setting since 7562a5bdb7b9 with its default) and the final `package=true` pre-release; (2) nothing
> half-done known in the core lane.
>
> *(3) docs done 2026-10-29 (e8cb1c78):* CHANGELOG `[Unreleased]` and START-NOTES carry one table "Settings since
> 7562a5bdb7b9" (changed defaults, new server, plugin and auth-provider settings, each with its default). *(2):* main
> CI was red (`RangerHiveFlightSqlTest`, quoted-name partial join) - fixed in 4d7c3fa3, green in run 40858061955.
> **Open for (3):** the final `package=true` pre-release. Run 40860291863 (dispatched by the plugins lane on 146e675,
> contains both) was running at session end; next core session: if it published `server-1.0.0-146e6757a01f` and
> nothing runtime-relevant landed since, write "WRAP-UP DONE" here; otherwise dispatch one more `package=true` from
> main once the plugins/catalogs lanes have stopped pushing (each push cancels the running Dev CI).
> *2026-10-29 12:10 (core session):* run 40860291863 published the 146e6757a01f pre-release, but runtime
> changes landed after it (lane 4: SPI 1.9 / 1.10 core, jdbc plugin, iceberg-rest manifests). Main green again at
> 1e7b43a4 (run 40868732917) after lane 4's LockdownCheck fix a6a6c868. The catalogs lane still held its lock and had not
> written "CATALOGS LANE DONE", so no `package=true` yet. **Next core session:** when CATALOGS-STATUS says DONE (or
> LOCK-CATALOGS is empty / stale) and main CI is green, dispatch one `package=true` from main, then write "WRAP-UP DONE".

> **Bug first (maintainer, 2026-10-29 03:30, CI build tracking): S3 heavier queries keep coming out slower than
> 7562a5bdb7b9.** Same-runner flags in four tracked builds: d22cdac (S3 small p95), 94ad610 (S3 ADBC c1 p95 1.08),
> 2cfa23e (S3 SF1 JDBC 1.14), **9044653 (S3 TPC-H SF10 ADBC 1.10, rounds 1.06/1.10/1.21, 260.5 -> 285.7 s) - this build
> already has the thread floor (9efe670)**, so threads are not the whole story. Local disk is equal or faster in the same
> runs. Find the S3-only cause: candidates are the 19b per-connection `memory_limit` (DuckDB's buffer pool / external
> file cache evicting S3 data earlier), the S3 cache code path when the cache is off (item 17), connection caching /
> retry wrapper (0g/0e), the opt-in caps leaking into defaults. Bisect on S3 with the CI fake-S3 perf test
> (`S3ReadPathPerfTest` / `tpch-perf.yml` on S3) between 7562a5b and 9044653, `duckDbMemoryLimit=none` as the first A/B;
> fix, `package=true` pre-release; the screening re-measures.
>
> *Investigated 2026-10-29 (cloud session, run 40794647875, see Log): not reproduced on a local S3 endpoint - head is
> 1.57x faster than 7562a5b there, and `duckDbMemoryLimit=none` is as slow as 7562a5b.* `tpch-perf.yml` now takes
> `store=s3` (rclone S3 server on the runner, real s3 plugin + httpfs). SF10, 2 CPUs / 6 GB, best of 2 rounds:
> default (1024MiB per connection, 4 threads) 283.8 s, `-DduckDbThreads=4` 282.5 s, 7562a5b 444.7 s (warm-up 339.7),
> head `-DduckDbMemoryLimit=none` 443.9 s; 22/22 same answers. So the per-connection `memory_limit` *helps* on S3 and is
> not the cause; the plugin path with the read cache off is byte-for-byte the old setup (only refactored). **Still open:**
> what the screening's S3 setup has that this one lacks (ADBC client, MinIO over a network with latency, another memory
> profile) - see Open question "S3 screening setup". Next: rerun `tpch-perf.yml store=s3` with the screening's exact
> container profile once known, or add latency (`tc netem` on the S3 port) to the workflow.
> *2026-10-29 (second cloud session, run 40806686740): with latency still not reproduced.* New input `s3latency`
> (netem on the S3 port only; connect time measured 10.1 ms). SF10, 2 CPUs / 6 GB, +10 ms RTT, 1 measured round:
> default 234.6 s, threads4 235.3 s, 7562a5b 236.0 s, head `-DduckDbMemoryLimit=none` 239.4 s; 22/22 same answers.
> With a round trip all builds are equal (the 1.57x gain of the 0-latency run disappears, no slowdown appears). Still
> waiting for the screening's S3 details (Open question); without them the next useful run is the screening's own
> client (ADBC) against `store=s3`, which this workflow does not have yet.
> *2026-10-29 (third cloud session, run 40813188390): with the ADBC client still not reproduced.* New input
> `client=adbc` (`tools/ci/tpch-adbc.py`, ADBC Flight SQL driver 1.13.0, Go, via Python). SF10, store=s3, no added
> latency, 2 CPUs / 6 GB, 1 measured round: default 282.4 s, threads4 281.4 s, 7562a5b 283.0 s (warm-ups 274.5 /
> 284.2 / 282.3); 22/22 same answers. With ADBC 7562a5b is as fast as head (with the Java client it was 444.7 s at 0
> latency), so the 0-latency gap of run 40794647875 is client-dependent, and the screening's 1.10 is not visible with
> its own client here either. The workflow can now replay the screening's client, latency and container profile;
> what is left is the screening's S3 server / network (Open question "S3 screening setup"). **No further CI run is
> useful without that answer**; until then the core lane continues with the other open code items.

> ~~**Bug first (maintainer, 2026-10-28 16:30, laptop stand p19b): item 19b defaults make heavy queries 1.35-1.7x slower.**~~
> *Fixed 2026-10-28 (9efe670, see Log):* default threads cores / 4 in 4..16, the per-GiB cap only above 4, per-connection
> `memory_limit` unchanged (1024/2201/3942 MiB on the three profiles, `DuckDbSizingTest`). New manual workflow
> `tpch-perf.yml` (run 40722015834, SF10, 4c/8g container): default 21.82 s, `-DduckDbThreads=4` 21.38 s, pre-fix
> 2d93081 (2 threads) 29.48 s; all 22 row counts = DuckDB's own. **Screening/stand:** re-measure the pre-release
> (see Log) against `7562a5bdb7b9`; the CI perf check of the note is `tpch-perf.yml`, not in Dev CI (SF10 takes ~10 min).
> Original report:
> Under container limits 4c/8g, 8c/16g, 16c/24g (ADBC + raw Flight, HDFS SF10, 3 rounds, 22/22, 0 OOM): `duckdb=sizing`
> correctly reports container cores/memory, but chooses threads 2/2/3 (16c/24g cut from 4 to 3 by the 1-thread-per-GiB
> cap at 3942 MiB) -> TPC-H SF10 17.95/17.94/13.43 s vs 7562a5bdb7b9 (4 threads) 10.71/10.73/9.92. With 4 threads and the
> 1 GiB limit: 10.11 s -> the memory limit is neutral (RSS 3.2-3.9 GB both), the thread count is the cause. t8/t16: SF10
> -23/-20 % but small queries at 8/32 clients p50 1.6-3x worse, RSS +27 % at t16. Fix: thread floor 4 by default
> (max(4, cores/4), at most 16), drop or soften the per-GiB thread cap (e.g. only when memory_limit < 1 GiB x 4), keep
> the default per-connection memory_limit; more threads for heavy queries only via the adaptive step 2 (opt-in). Add
> a unit test for the three profiles above and a CI perf check that SF10 at 4 vCPU is not slower than with
> `-DduckDbThreads=4`. Package pre-release; the screening repo and the stand re-measure it.

> ~~**Bug first (maintainer, 2026-10-28 11:30, CI build tracking `track-4bb6441569be`): small local ADBC tail at 8 clients.**~~
> *Investigated 2026-10-28 (cloud session, see Log): not a server regression - a CPU-quota effect.* Under `docker --cpus=2`
> (CFS quota, as the screening runs) c8 latency is bimodal in **both** builds: p50 11-15 ms, p95 59-63 ms (queries that
> span a throttled 100 ms period); pinned to 2 cores (`--cpuset-cpus`) p95 is 37-42 ms. 4b47b0c vs 7562a5b, same runner
> (workflow `small-query-perf.yml`, run 40665245865, plain statements = ADBC's path, client on other cores, 2 rounds):
> quota c8 p50 0.72/0.80x, p95 0.94/0.93x, p99 0.95/0.95x, q/s +22/+29 %; pinned c8 p50 0.89/0.79x, p95 0.91/0.87x.
> The p95 is set by the throttle stall, so it stays ~1.0x while p50 falls; the screening's 1.07 is within that stall's
> run-to-run spread. `duckDbThreads=4` on head does not change the quota tail (p95 61.0/61.6). No code change; for the
> screening: read c8 tails under `--cpus` as throttling, or add a `--cpuset-cpus` run (see Open question "Quota tails").
> Original report:
> **Small local ADBC tail at 8 clients.**
> `4bb6441569be` vs `7562a5bdb7b9`, same runner, 3/3 rounds: ADBC c8 p95 1.07 (1.10 1.06 1.12), p99 1.15 (1.14 1.16 1.15)
> while p50 is 0.75; JDBC and 32 clients not affected. Small, but in every round. Look at it together with item 21 (same
> path): reproduce with `SmallQueryThroughputPerfTest` (ADBC-like prepare/execute, 8 clients, 2 CPUs), check whether a
> stage-3 change (item 21 step 1 per-DoGet event, item 22 thread/stream caps, compression code path when not asked)
> adds a stall for some queries; keep the p50 gain. Then continue with the open stage-3 item.

> ~~**Bug (fixed in 4bb6441569be, confirmed by CI tracking)**~~ **Bug first (maintainer, 2026-10-28, from the CI screening's build tracking, `results/BUILDS.md` /
> `track-d22cdaccb4e1`): S3 small queries got slower in the tail.** `d22cdaccb4e1` vs `7562a5bdb7b9`, same runner, 4 vCPU,
> 3/3 rounds: p95 at 8 and 32 clients +12-21 % (JDBC c32 p95 1.21, JDBC c8 p95 1.12, ADBC c8 p95 1.20) while p50 is
> 0.65-0.91 and local disk is not affected. Prime suspect: the size-aware `duckDbThreads` default (item 19: 4 vCPU -> 2
> threads vs 4 before) - S3 reads are round-trip bound, fewer threads per query = longer tails (item 19 already flagged
> this). Check by an A/B with `-DduckDbThreads=4` on the same build (perf test with fake S3 latency, 8/32 clients); if
> confirmed, make the default per store (S3/remote stores keep >= 4) or otherwise restore the tail without losing the
> local-disk gains; else bisect between 7562a5b and d22cdac. Take this before continuing item 22 (finish the current
> step of 22 first if you are in the middle of it).
> *Done 2026-10-28 (4bb6441, package run 40635098385 green, pre-release `server-1.0.0-4bb6441569be`; see Log):* confirmed by a local A/B (server over fake S3 + real s3 plugin, 4 cores,
> `SmallQueryThroughputPerfTest -Dperf.store=s3`): 2 threads lengthen c1/c8 p95 by 1.13-1.7x. Default is now
> max(4, cores / 4) (at most 8) when `dataDir` is `s3://`/`s3a://`/`s3n://`/`lakefs://`; local/HDFS unchanged.
> **Screening:** measure the pre-release against `7562a5bdb7b9` (expect S3 c8/c32 p95 back to ~1.0x, local disk
> unchanged); if c32 q/s on S3 drops noticeably, see Open question "S3 thread default".

> **Maintainer, 2026-10-28 22:30 - keep the core lane busy; do not wait for measurements.** Screening/stand numbers arrive
> on their own; meanwhile take code items in this order: (1) **item 21 continued** - upstream native still does ~70 q/s vs
> our ~53 on 2 CPUs (screening `track-94ad61021d93`): next cuts from your item-21 breakdown (e.g. a one-round-trip path for
> small results, plan/prepare cache keyed by SQL text + catalog snapshot, Hazelcast work off the single-node path, fewer
> allocations per batch); goal >= upstream q/s at 8 and 32 clients with c1 p50 not worse. (2) **item 22 continued** -
> 4-8 stream scans: goal >= 750 MB/s on 2 CPUs (now ~1.18x of 7562a5b at 8 streams). (3) **item 19b step 2** adaptive
> threads per query (opt-in). (4) item 16 decision from the existing numbers. Each with a `package=true` pre-release.
>
> *(1) item 21, 2026-10-28 evening (936b2d7, see Log):* found that since the 19b floor (4 threads) a 1-3 core node
> ran **every** query on the `duckDbThreadsUnderLoad` connection (running x 4 > 2 even for one query) - fixed: a
> query alone keeps its threads. Local, 2 cores (`taskset -c 0,1`, JaCoCo off, prepared client, 10 s steps):
> default c1/c8/c32 54.9/144/156 q/s, `-DduckDbThreadsUnderLoad=1` 54.7/173/211 (+20 % / +36 %), `-DduckDbThreads=1`
> 55.1/170/210. So on 2 CPUs the 4-thread default costs ~25 % small-query q/s and `duckDbThreadsUnderLoad=1` gets
> it back without taking threads from a lone heavy query. **Screening:** the load test on the new pre-release with
> and without `-DduckDbThreadsUnderLoad=1` vs upstream native (2 CPUs); see Open question "Item 21 (b)" for turning
> it on by default on small nodes. Next code step of 21 if a gap remains: none server-side known (see "Item 21 (d)");
> then item 22 / 19b step 2 / 16 as listed.
>
> *(2) item 22, 2026-10-28 late (cloud session, no code change, see Log):* no server-side Java cut left on the scan
> path. JFR of 8 partial-mode endpoints on 2 cores: 91 % of the DoGet threads' native samples sit in DuckDB's
> `getNextArrayStream` (the batch itself), the Java side (C-data import + Flight `putNext` copy) is a small share and
> the copy is already removable (`flightZeroCopyWrites`). The remaining gap to upstream is DuckDB's thread pools: one
> per worker connection (ours) vs one shared pool (upstream S5) - see the new Open question "Item 22: one DuckDB
> scheduler". The in-process A/B on this box was noise-bound (two default runs 166-206 MB/s at 4/8 endpoints; the
> opt-in combinations fell inside that spread), so the decision stays with the screening's runs of the opt-ins already
> in the pre-releases. *(3) 19b step 2* was done before (fd9f62f, `duckDbThreadsWhenIdle`). *(4) item 16 decided:*
> no default change (see item 16). Next core code step: the Open question above, if the maintainer wants it.
>
> *Item 22 shared DuckDB, step 1 done 2026-10-28 (4075216, see Log):* opt-in `duckDbSharedDatabase` (default false).
> **Screening:** 4/8-stream scans, small-query load and SF10 on the pre-release with `-DduckDbSharedDatabase=true` vs
> without (and vs `7562a5bdb7b9`). **Next steps of the shared DuckDB** (each small, own pre-release): ~~(a) the describe
> connection (today still one small DuckDB per worker, 1 thread / 256 MB) as a second catalog of the shared one~~
> (done 2026-10-28, e751192, see Log: a second node-wide DuckDB, not a catalog of the query one, so describes still
> read no files); (b) a stand round with Ranger and the hive/iceberg catalogs on; ~~(c) `duckDbStreamingBufferSize` in shared mode~~
> (done 2026-10-28, 17f4eca, see Log: `duckDbSharedBufferedConnections` connections, default 64, get the buffer
> before the lockdown and are lent to sessions; screening: the 4/8-stream scans with `-DduckDbSharedDatabase=true
> -DduckDbStreamingBufferSize=64MiB` vs shared alone); (d) default change only after the screening's numbers and the maintainer's decision.
> *Memory check 2026-10-29 (cloud session, see Log):* the node-wide 1 GiB `memory_limit` that shared mode gets on 2c/6g
> holds 4 concurrent TPC-H SF10 clients (run 40819058399: 0 errors, 22/22 equal answers on every client, pass 136.4 s vs
> 141.6 s, container peak 3367 vs 3135 MiB, +7 %). Scans (local, 2 cores, same 1024MiB limit): JVM heap/direct equal, peak
> RSS +0-3 % at 4/8 endpoints, +27 % / 0 % at 4/8 complete-mode clients with +29 % / +58 % MB/s - the extra native memory
> follows throughput, not a leak. Left for (d): the stand round (b) and the maintainer's decision.
> *Per-user isolation 2026-10-29 (cloud session, see Log):* `SharedDatabaseAuthorizationIntegrationTest` - one user
> reads a granted table while another without the grant probes it (name, join, union, CTE, file and metadata
> functions, other sessions' catalogs) on the shared DuckDB and per session, both modes: refused in both, answers
> correct; nothing shared-specific (item 8 applies to both modes alike). The maintainer's test list for (d) is complete;
> left: the stand round (b) and the decision.

> **Maintainer, 2026-10-28: stage 3 - take these in this order before every other open item** (the presentation build is
> fixed at `server-1.0.0-7562a5bdb7b9`; nothing below may change its package, only new pre-releases). Basis: the
> four-server comparison in the public CI screening repo (identical containers: 2 CPUs, 6 GB, `-Xmx3g`, direct 2g; reports
> `COMPARE-SPEED/LOAD/ROBUSTNESS-2026-10-27.md`): ours wins TPC-H, memory, cancel, soak and cluster, upstream native wins
> three places. Every item: code + tests + CI green + `package=true` pre-release with a Log line saying what changed and the
> local numbers; the screening repo then measures each such pre-release against `7562a5bdb7b9` on the same runner.
> Item 18 step 2 is unblocked (answers in Open questions).
> 1. item 20 (new) - **response compression for slow links.** Upstream: ZSTD 264 MB/s vs ours 104 MB/s at 10 ms / 1 Gbit
>    (S11 in `UPSTREAM-SYNC.md`; we have no compression). Arrow IPC body compression (LZ4_FRAME and ZSTD, level setting),
>    off by default; enabled per connection when the client asks (call header and Flight SQL session option, e.g.
>    `arrow-compression: zstd`) or for all streams by a server setting. Rules: never for clients that did not ask (the stock
>    JDBC driver lacks the codec - add `arrow-compression` to our patched driver and say so in START-NOTES); skip
>    compression for small batches / when the ratio is poor; compress in parallel per batch without breaking the
>    outbound budget (0f). Tests: same answers with and without compression for Java Flight, ADBC (C++/Go) and pyarrow;
>    a CI perf test with `tc netem` delay 10 ms + rate 1 Gbit (MB/s, CPU, both codecs) - goal >= upstream's 264 MB/s.
>    *Step 1 done 2026-10-27 (6ca7352 + 85aaf46, pre-release `server-1.0.0-85aaf4604d9a`, see Log):* opt-in ZSTD per call (`arrow-compression: zstd|none` header on
>    DoGet) or server default `flightCompression` (none), `flightCompressionLevel` (1), `flightCompressionMinBytes`
>    (64 KiB, smaller batches plain), a stream gives up after 4 batches that shrink < 10 %; metrics
>    `arrowflight_flight_compress*`. Found: Arrow Java's LZ4_FRAME codec (commons-compress) cannot compress 8 MB in
>    2 min, so `lz4` is refused for now; Java Flight clients decode ZSTD once `arrow-compression` + `zstd-jni` are on
>    their class path (ServiceLoader), no driver code needed for that. ZSTD level 1 single-thread ~250-285 MB/s
>    compress, ~450-600 MB/s decompress (8 MiB of small longs, ratio 2.9). *Step (b) done 2026-10-27 (d22cdac, see
>    Log):* `arrow-compression: lz4` / `flightCompression=lz4` via our own `Lz4FrameCodec` on lz4-java (JNI, from the libs
>    set; lz4 refused if missing), ~510 MB/s vs ZSTD ~330 MB/s single thread (`StreamCompressionPerfTest`, perf tag).
>    *Step (c) done 2026-10-27 (ba4139a, see Log):* Flight SQL session option `arrow-compression` via
>    SetSessionOptions (node-local sessions, cookie `arrow_flight_session_id`, unknown cookies ignored,
>    `flightSessionIdleSeconds` 3600 / `flightSessionMax` 10000); header > session > `flightCompression`.
>    **Next steps of 20:** ~~(b) LZ4 via lz4-java~~; ~~(c)
>    Flight SQL session option `arrow-compression`~~; ~~(d) START-NOTES text + the patched JDBC driver change
>    described for the coordinator~~ (done 2026-10-28, see Log; the driver itself lives in a client repo);
>    ~~(e) pyarrow / ADBC C++/Go answer checks in CI~~ (done 2026-10-28, `CompressionClientsIntegrationTest`; ADBC C++
>    is not a separate Python package - pyarrow Flight is the C++ client); ~~(f) parallel per-buffer compression within
>    a batch and the `tc netem` 10 ms / 1 Gbit CI perf test~~ (done 2026-10-28, cadd1ac, pre-release
>    `server-1.0.0-cadd1aca9c23`; `flightCompressionThreads`, workflow `compression-perf.yml`: zstd 429 MB/s vs plain 90
>    at 10 ms / 1 Gbit on synthetic lineitem, ratio 4.9 - see Log). **Item 20 done**; ~~open follow-up: lz4 reads
>    by Java clients are bound by commons-compress's decoder (~180 MB/s), pyarrow/ADBC are not~~ (done 2026-10-29,
>    see Log: module `flight-codec-lz4`, release asset `arrow-flight-codec-lz4-<version>.jar` for Java clients, ~2 GB/s
>    decode; the patched JDBC driver / Trino plugin bundle it - coordinator).
> 2. item 21 (new) - **small single-table queries under load.** On 2 CPUs upstream native reaches ~84 queries/s vs ours
>    ~50 (both CPU-bound from 8 clients); c1 latency is already ours. So this is CPU per query, not waiting: profile one
>    query end to end under 8-32 clients (async-profiler or JFR in a 2-CPU container), list where the CPU goes
>    (GetFlightInfo + DoGet round trips, planning / views snapshot, statement cache, auth per call, metrics, logging,
>    Hazelcast in single-node mode, thread hand-offs, Arrow allocation, DuckDB threads vs cores) and cut the top items;
>    compare with upstream's path for the same query. Goal: >= upstream's queries/s at 8 and 32 clients on 2 CPUs with
>    identical answers; c1 p50 must not get worse.
>    *Step 1 done 2026-10-28 (881b7c6, package run 40618153054 green, pre-release `server-1.0.0-881b7c62b373`; see Log):* new perf test `SmallQueryThroughputPerfTest` (1/8/32 clients, point lookup +
>    filtered count as stock clients run them: prepare, GetFlightInfo, DoGet, close; q/s, p50/p95, process CPU per
>    query and per thread group; run it under `taskset -c 0,1`). Where the CPU goes (local, 2 CPUs, c32, 4 local
>    Parquet files, ~11 ms CPU per query incl. the in-process client): DoGet handler ~5.7 ms = DuckDB prepare of the
>    new text 0.8 + execute/Arrow export 3.4 + fetch 0.45 + Flight putNext 0.27 + execution-path event 0.29 + ticket
>    decode/metrics/qid 0.25; GetFlightInfo 0.67 (0.64 of it Hazelcast registry + heartbeat reads, local dirs only);
>    prepare (cached describe) 0.16; close 0.03; gRPC/netty for the 4 calls ~2; DuckDB's second thread ~1.4 (see
>    (b)); client ~0.9. Cut: the Hazelcast reads on a one-member cluster, the Jackson tree of the event, a
>    `Mac.getInstance` per ticket, `String.format` per qid: c8 159 -> 188 q/s, c32 222 -> 250 (same session, A/B
>    twice). JaCoCo's agent costs ~25 % q/s here: measure with `-Djacoco.skip=true -DargLine=-Dx=1`.
>    **Next steps of 21:** (b) `duckDbThreads=1` gives another ~9 % at c8 on 2 CPUs (c1 unchanged locally) but the
>    lockdown (`lock_configuration`) forbids changing threads per query under load - Open question; (c) the storage
>    the screening repo uses for the load test (local vs HDFS/S3): over HDFS every query also opens files through
>    hadoopfs (not profiled here) - measure on the stand / screening which part is storage; ~~(d) the remaining
>    DoGet prepare and the 4 gRPC calls per query~~ (measured 2026-10-28, see Log: the server's own Java work is now
>    ~0.2 ms of ~6 ms CPU per query at c32; the rest is DuckDB's own prepare + execute + Arrow export (~4 ms, same as
>    plain DuckDB JDBC on one connection) and the describe of each new text (~0.5 ms); plain statements are 10-15 %
>    more q/s than prepare/execute/close. No server cut left on this path short of the Open question (b) or fewer
>    describes - see Open question "Item 21 (d)"). **Next for 21:** wait for the screening's numbers on
>    `server-1.0.0-881b7c62b373` (with and without `-DduckDbThreads=1`) before more work here; meanwhile item 22.
> 3. item 22 (new) - **one scan in 4-8 parallel streams.** Upstream 807-823 MB/s vs ours 463-502 MB/s on 2 CPUs (at about
>    twice our memory; one stream is a tie). Find why (per-stream DuckDB work, batch size, copies between DuckDB's Arrow
>    output and the Flight stream, the per-stream budget of 0f, endpoint split of S6) and close the gap. Goal >= 750 MB/s
>    with peak RSS at most +25 % over today's.
>    *Step 1 done 2026-10-28 (see Log):* new perf test `ParallelScanPerfTest` (one partial-mode scan in N endpoints -
>    complete mode is always one stream - or N concurrent complete-mode scans; `-Dperf.server=host:port` measures a
>    separately started server). Findings on 2 cores: the server's CPU per GB grows with the number of parallel
>    streams because every endpoint runs in its own DuckDB with `duckDbThreads` (2) threads; plain DuckDB JDBC shows
>    the same (4 instances x 2 threads ~830 MB/s at 2.1-2.6 s CPU/GB, x 1 thread ~1270 MB/s at 1.5). Cut, opt-in:
>    `duckDbThreadsUnderLoad` (second, low-thread connection per worker for DoGets that start while running DoGets x
>    `duckDbThreads` > cores). Measured with a pyarrow client on other cores, 16-file 6 M-row lineitem-like table:
>    4 endpoints 712 -> 792 MB/s, 8 endpoints 579 -> 611, 1 stream unchanged. Zero-copy Flight writes
>    (`arrow.flight.enable_zero_copy_write`, not used by us) were inconclusive here (+11 % once, worse once).
>    **Next steps of 22:** (b) the screening repo measures the pre-release with `-DduckDbThreadsUnderLoad=1` and
>    `endpointsPerServer` 4/8 (partial mode); ~~(c) 8 endpoints stay ~20 % below 4 on 2 cores: try capping the DoGets
>    that produce batches at once to the cores (opt-in) and look at per-stream budget waits~~ (done 2026-10-28, db66d64, opt-in
>    `duckDbProducingStreams`, in pre-release `server-1.0.0-9506620bb170`, see Log; screening: measure with value 2 = cores / duckDbThreads at 4/8 endpoints, alone
>    and with `duckDbThreadsUnderLoad=1`); ~~(d) zero-copy writes
>    for the DuckDB stream path only (its buffers are fresh per batch)~~ (done 2026-10-28, 78a2720, opt-in
>    `flightZeroCopyWrites`, in pre-release `server-1.0.0-7f308a6cdb4d`, see Log; local A/B: 8 endpoints +1-15 % MB/s,
>    -10-14 % CPU/GB, 1/4 streams within noise; screening: measure `-DflightZeroCopyWrites=true` at 1/4/8 endpoints,
>    alone and with `duckDbProducingStreams=2`). **Item 22 has no open code step**; next is the screening's numbers.
>    Caveat (see the maintainer's S3 tail bug above): fewer threads per query lengthen round-trip-bound S3 reads, so
>    leave `duckDbThreadsUnderLoad` off on S3 nodes until that bug is understood; it targets CPU-bound local/HDFS scans.
> 3b. item 17 (e) (new, from the CI screening's cache run 40569584228, `COMPARE-CACHE-2026-10-27.md`) - **S3 read cache
>    memory and large scans.** With `arrowflight.s3.cacheMegabytes=1024` (`-Xmx3g`, direct 2g, 6 GB container) peak RSS
>    was ~5.7 GB vs ~2.3 GB off (2.45x; ~300 MB from the container limit, no OOM kill yet) - find where the extra ~3.4 GB
>    lives (heap LRU vs copies per request vs DuckDB buffers holding the same data) and bound the whole thing to the
>    configured size; and TPC-H SF10 is ~8 % slower with the cache on (does not fit, the cache churns) - bypass the
>    cache for large sequential reads (size-aware admission). Wins to keep: repeated small queries p95 8-20x faster,
>    SF1 0.32-0.47x. Take it right after item 20.
>    *Done 2026-10-28 (99113c9, package run 40645727394 green, pre-release `server-1.0.0-99113c98c1c3`; see Log):* the extra memory was mostly the cache itself: each 1 MiB block was one
>    array, a humongous G1 object taking a whole 2 MiB region (256 MiB of blocks = 512 MiB of heap at `-Xmx3g`), so
>    1 GiB of cache used ~2 GiB and the heap filled to `-Xmx`; plus each miss GET (up to 64 MiB) buffered by the SDK and
>    copied twice. Now 256 KiB pieces + streamed misses (heap = configured size). Size-aware admission does not work
>    for DuckDB (scans read column chunks of 2 KiB-3 MiB, a `SELECT *` point lookup a whole 4.5 MiB row group), so
>    instead opt-in `arrowflight.s3.cacheAdmission=reuse` (scan-resistant: kept on the second miss within the cache's
>    reach). **Screening:** the cache run again (`cacheMegabytes=1024`) on the pre-release: peak RSS (expect ~1 GB
>    less), SF10 with `always` and with `reuse` vs off, repeated small queries p95 with both. See Open question
>    "Read cache admission default".
> 3c. item 19b (new, maintainer 2026-10-28) - **DuckDB threads and memory by host size (cores AND memory).** Today:
>    threads = cores / 4 clamped 2..8 (S3/lakeFS >= 4), `duckDbMemoryLimit` unset (DuckDB default = 80 % of RAM *per
>    instance*, and we run one instance per worker connection -> no real bound). Production hosts are large (many cores,
>    a lot of RAM): the cap of 8 leaves them idle, and the memory side is uncontrolled. Make the defaults depend on both:
>    read the limits the JVM really has (cgroup/container cores and `memory.max`, else physical RAM); DuckDB budget =
>    memory - `-Xmx` - direct memory - headroom (~15 %); per-connection `memory_limit` = budget / expected concurrent
>    connections (worker pool / `maxConnections`), at least 1 GB; threads per query = min(cores-based value,
>    memory_limit / ~1 GB per thread (DuckDB's guidance for joins/aggregates)), with the upper clamp raised for big hosts
>    (e.g. 16, maybe 32 - measure). Explicit settings always win; one startup line with the inputs and the chosen values.
>    Step 2 (opt-in): adaptive threads per query - a heavy query gets more threads when the node is idle (`SET threads`
>    per connection), fewer under concurrency. Tests: formula across host profiles (2c/6g container, 4c/16g, 16c/64g,
>    64c/512g, small `memory.max` with many cores), no OOM in the existing 6 GB container tests; perf in CI on 4 vCPU
>    (no regression vs today's defaults) - large hosts are measured on the maintainer's stand later.
>    *Step 1 done 2026-10-28 (a9e43ca, package run 40673683569 green, pre-release `server-1.0.0-a9e43ca5e296`; see Log):* `DuckDbSizing` + `HostLimits` (cgroup v2/v1 `memory.max`, JVM total
>    memory, `-Xmx`, direct limit); `memory_limit` per connection = budget / `duckDbMemoryConnections` (default cores /
>    threads, at least 2), >= 1 GiB, <= 80 % of memory; threads cores / 4 in 2..16 (S3 >= 4), <= 1 per GiB, >= 2;
>    `duckDbMemoryLimit=none` = old behaviour; startup line `duckdb=sizing`. **Next of 19b:** screening on the
>    pre-release (2c/6g gets 1 GiB per connection - TPC-H SF10 and the load test vs `7562a5bdb7b9`, see Open question
>    "Item 19b expected connections"); stand: large hosts, clamp 16 vs 32; ~~step 2 (adaptive threads, opt-in)~~
>    (done 2026-10-28, fd9f62f, see Log: opt-in `duckDbThreadsWhenIdle` = more threads for a DoGet that starts alone on
>    the node; "fewer under concurrency" is the existing `duckDbThreadsUnderLoad`). **Stand (large hosts):** a lone
>    TPC-H SF10 query on 16+ cores with `duckDbThreadsWhenIdle=<cores>` vs default, and the load test with both on.
>    *Fix 2026-10-28 (9efe670, stand p19b):* thread floor 4 (cores / 4 in 4..16), per-GiB cap only above 4; the memory
>    split keeps its divisor (cores / (cores / 4 in 2..16)).
> 4. ~~item 18 step 2~~ - **moved to lane 3** (`docs/dev/LANE3-STATUS.md`, branch `lane/distributed`, 2026-10-28). Was: distributed complete mode (answers below; opt-in `distributedComplete`, default false).
> 5. ~~item 17 (a) - local-disk tier of the S3 read cache: opt-in (`arrowflight.s3.cacheDiskPath` + size cap, default off;
>    whether production has a local disk is unknown, so it must stay optional).~~ *Done 2026-10-28 (ea55a4f, in pre-release `server-1.0.0-177dfe3e5716`, see Log):*
>    `cacheDiskPath` + `cacheDiskMegabytes` (s3 and lakefs), write-behind block files, CRC-32C checked, LRU in bytes.
>    **Stand / screening:** S3 SF10 JDBC + repeated small queries with `cacheMegabytes=256`, `cacheDiskPath` on a local
>    disk, `cacheDiskMegabytes=16384` vs memory-only 1024: timings, RSS, `diskHits=` / `diskDropped=` in `s3=cacheClosed`.
> 6. then the stand rounds of items 15, 16, 19 and the other open items as before.

> **Stage 2, approved by the maintainer 2026-10-26 - take these in this order before the other open items** (basis: `docs/dev/TUNING.md`
> and the speed comparison in `docs/dev/UPSTREAM-SYNC.md`; each one: code + tests + CI green + a `package=true` pre-release when it
> changes runtime behaviour, so the coordinator can measure it on the stand):
> 1. ~~item 14 - DuckDB 1.5.6~~ - code done 2026-10-27 (see item 14 and Log); stand rerun pending.
> 2. item 15 - per-query overhead (target <= 3 ms over plain DuckDB for a point query) - steps 1, 2, 2 (a), (b) and 3 done 2026-10-27 (see item 15); stand measure pending, then close.
> 3. ~~item 0g - S3 connections: reuse/pool connections so 32 clients x 8 threads do not exhaust local ports (TIME_WAIT).~~ - code done
>    2026-10-27 (6acc9cc, pre-release `server-1.0.0-6acc9cce0b26`; `arrowflight.s3.connectionCaching`, default true = DuckDB 1.5 `httpfs_connection_caching`; see item 0g and Log); stand rerun pending.
> 4. item 17 (new) - S3 read path: a memory-bounded DuckDB external file cache (unbounded it was ~40x faster on S3 but OOM-killed
>    the server), parallel range reads / prefetch, metadata (footer, listing) cache. Goal: close the 2-3x gap to HDFS.
>    *2026-10-27 findings (cloud session, DuckDB 1.5.6 + fake S3):* (i) footers: DuckDB 1.5.6 already keeps a file's HEAD + footer
>    per connection: a repeated 4-file query makes 12 instead of 20 requests with `parquet_metadata_cache` off, and turning it on
>    changes nothing (20 -> 12 both ways) - no footer-cache setting needed; listing cache not looked at yet. (ii) memory bound:
>    1.5.6 has no size setting for the external file cache (only `enable_external_file_cache` / `validate_external_file_cache`);
>    it lives in each connection's buffer pool, so the only bound is `duckDbMemoryLimit` x live connections (one DuckDB per
>    worker thread). A real bound needs either a shared DuckDB database (UPSTREAM-SYNC S5, rejected for view isolation) or a
>    node-wide cache of our own below DuckDB - design question, next session. (iii) bug found and fixed (7562a5b): the
>    per-connection metadata makes the first query after an S3 object is rewritten fail with httpfs's ETag-changed error on
>    every connection that read it before; now retried once before the first batch (pre-release `server-1.0.0-7562a5bdb7b9`, see Log).
>    *2026-10-27 (second cloud session):* (iv) listing: already cached on the Java side (snapshot per data directory,
>    `listingTtlSeconds`, background refresh) and DuckDB gets explicit file URIs, so it never lists - nothing to add. (v) range
>    reads (`S3ReadPathPerfTest`, fake S3 with 10 ms per request, 8 files x 4 row groups x 100k rows): with the plugin's
>    defaults a repeated query sends no HEAD and no footer read, one GET per row group (all its columns together), a
>    pruned point query 2 GETs (~70 ms vs ~48 ms at 0 ms latency, i.e. ~2 round trips); more threads read row groups side
>    by side (scan 1346 / 503 / 448 ms at 1 / 4 / 8 threads). `prefetch_all_parquet_files` changes nothing on S3;
>    `metadataCache=false` costs a HEAD + footer GETs per file and query (point 71 -> 179 ms at 8 threads). So no new
>    read setting; the pattern is now pinned in CI (`S3IntegrationTest.repeatedQueriesReadOnlyTheRowGroupsTheyNeed`).
>    What is left of item 17 is the bounded data cache: Open questions, "S3 read cache with a memory bound".
>    *2026-10-27 (third cloud session): option A step 1 done (84fec77, pre-release `server-1.0.0-84fec772ec50`, see Log):* opt-in `arrowflight.s3.cacheMegabytes`
>    (default 0 = off) + `cacheCheckSeconds` (default 10): node-wide heap LRU of 1 MiB blocks behind a 127.0.0.1
>    endpoint, SigV4-checked random key per store, misses with `If-Match`. **Stand:** S3 SF10 JDBC and the 32-client
>    small-query step with `arrowflight.s3.cacheMegabytes=1024` (and `-Xmx` >= 2.5g) vs off: timings, RSS, the
>    `s3=cacheClosed` hit/miss line; expect repeated rounds near the HDFS numbers and no OOM. **Next steps of 17:**
>    ~~(a) local-disk tier with a size cap~~ (done 2026-10-28, ea55a4f, opt-in, see Log);
>    ~~(b) lakeFS stores through the cache~~ (done 2026-10-27, 752e272: opt-in `arrowflight.lakefs.cacheMegabytes` /
>    `cacheCheckSeconds`, own cache per plugin class loader, metrics `arrowflight_lakefs_cache_*`, pre-release
>    `server-1.0.0-752e272b3ab6`; see Log); ~~(c) single-flight for concurrent misses of one block~~ (done 2026-10-27,
>    8625e28, pre-release `server-1.0.0-8625e28f08cd`: one S3 read per missed block for all concurrent requests,
>    `joined=` in the `s3=cacheClosed` line); ~~(d) metrics~~ (done 2026-10-27, b28fedf, pre-release `server-1.0.0-b28fedf9edbf`:
>    `arrowflight_s3_cache_*` on `/metrics` through the new SPI 1.3 `StoreContext.metrics()`, see Log). **Stand
>    (optional):** one round of the S3 SF10 JDBC step at `duckDbThreads=8` vs 4 to see how much of the HDFS gap is
>    round trips per thread (feeds item 19: a lower thread default may cost more on S3 than on HDFS).
> 5. item 18 (new) - distributed complete mode: in a cluster the planning node computes a complete answer alone; let each node
>    compute its part (partial aggregates / filtered scans) in parallel and merge on the planning node, for queries where this is
>    provably correct; fall back to today's path otherwise. Opt-in setting first; must keep the complete-mode wire contract.
>    *Step 1 done 2026-10-27 (895dc20, no runtime change):* `CompleteAnswerMerge` - which query shapes merge provably
>    (single table; plain columns, count/sum/min/max, GROUP BY of selected columns, DISTINCT, ORDER BY over output
>    columns, LIMIT except on aggregates) and the DuckDB merge SQL over the union of endpoint answers; checked against
>    DuckDB over all rows incl. an empty endpoint, names and types (`CompleteAnswerMergeTest`). **Step 2 is blocked on
>    Open questions "Item 18: node-to-node calls"** (how the planning node calls its peers, under whose identity).
>    Then: step 2 = node-to-node DoGet of the partial endpoints + merge in a DuckDB of the planning node behind an
>    opt-in setting (`distributedComplete`, default false), fallback to today's path on any refusal or peer error
>    before the first batch; step 3 = cluster integration test (3 nodes, answers = single-node answers).
> 6. ~~item 16 - single-stream scan opt-ins as defaults for plain scans (only if answers unchanged).~~ *Local check done 2026-10-27
>    (see item 16): no default change - `false` is slower, 64 MiB within noise. Decided 2026-10-28 from the existing
>    numbers (maintainer's queue (4)): defaults stay, both remain opt-ins.*
> 7. ~~item 19 (new) - size-aware `duckDbThreads` default (cores/4, clamped 2..8); default change approved as part of stage 2.~~
>    Code done 2026-10-27 (04e5580, package run 40536373045 green, pre-release `server-1.0.0-04e558056068`; see Log): unset or 0 = cores / 4 between 2 and 8, explicit values
>    unchanged, startup line `duckdb=threads perConnection= availableProcessors=`. **Stand:** check the startup line on the
>    stand hosts (cores the JVM sees in the container) and rerun small JDBC/ADBC c1/c8/c32 + SF10 JDBC (HDFS and S3) with
>    the default vs `-DduckDbThreads=4`; together with the item 15 round. If S3 heavy queries lose much at 2 threads on small
>    hosts, a per-store default is the next question.

0g. ~~**Bug (stand, 2026-10-26, build 57d252b1437f): S3 + `duckDbThreads=8`, 32 concurrent small queries fail with
    ephemeral-port exhaustion.**~~ — **cause found, workaround + startup WARN done 2026-10-26 (9f7eb4f, see Log); the
    server-side fix needs a decision (Open questions, "S3 connection churn").** **Server-side fix done 2026-10-27 (6acc9cc, package run 40470316519 green, pre-release
    `server-1.0.0-6acc9cce0b26`; see Log):** DuckDB 1.5.6's httpfs has `httpfs_connection_caching` (default off; churn measured unchanged on 1.5.6: 40 + 31
    connections for two queries, 8 files x 4 row groups, 8 threads); the s3 plugin now turns it on (new setting
    `arrowflight.s3.connectionCaching`, default true): 8 + 0 connections, later queries 0, a cut connection is reopened.
    **Stand:** rerun the 32-client small-query step at 8 threads on the pre-release *without* `tcp_tw_reuse=1` (expect 0
    failures, TIME_WAIT toward S3 near 0, startup line `s3=open ... connectionCaching=true`, no `s3=ephemeralPorts` WARN)
    and the SF10 JDBC S3 round (timings vs 45fc0a9/e46f28d; expect equal or faster). DuckDB 1.4.5 httpfs keeps HTTP
    clients per open file handle only, and at 2+ threads a thread opens a file anew for each row group it takes, so
    about every range read opens a new connection (`http_keep_alive`, the curl client and the prefetch settings change
    nothing; measured 78 connections / 96 requests per query at 4-16 threads vs 32 at 1 thread, 16 files x 4 row
    groups). Only `duckDbExternalFileCache=true` (DuckDB default, ours off) stops it for repeated reads: a repeated
    query on the same connection opens 0 connections. **Stand:** rerun the 32-client small-query step at 8 threads
    with `--sysctl net.ipv4.tcp_tw_reuse=1` (expect 0 failures, check the startup WARN is gone), and once with
    `duckDbExternalFileCache=true` (count TIME_WAIT as before; note RSS). Original report: Every round (3/3): 32-64 ADBC and 0-1 JDBC queries of the 32-client small-query step fail
    "IO Error: Could not establish connection error for HTTP GET to '<s3 endpoint>/.../data_N.parquet'" (123-192 server
    log lines per round). Measured in the server's network namespace every 5 s: sockets in TIME_WAIT toward the S3
    endpoint reach 28231 = the whole `ip_local_port_range` (32768-60999) during that step; 4 threads peak at 20-22k
    (70-78 %, no failures yet), the SF10 JDBC step 18-24k at both. TIME_WAIT lasts 60 s, so the ~6 s retry of 0e cannot
    bridge it. Fix: reuse HTTP connections (httpfs keep-alive across queries / one connection cache for all DuckDB
    instances of a node, check `http_keep_alive` and whether each worker's instance opens its own), or fewer, larger
    range reads; test: count new connections per query at 8 threads x 32 clients against a local S3 (rclone/MinIO) and
    assert it stays bounded. Document the deployment workaround (`net.ipv4.tcp_tw_reuse=1`, wider port range).
    (MinIO's `MINIO_API_REQUESTS_MAX` not checked; the failures are TCP connect errors, not 503 throttling.)

0h. **Recheck (stand): 3-node heavy4 slower on 57d252b1437f?** 4 concurrent heavy JDBC queries (q01 q09 q18 q21, SF10,
    complete mode, 4 threads): slowest 5.2 s (rounds 4.9-5.3) vs 4.4 s (3.7-4.7) for 4eaab052deaf in the same session;
    single node unchanged (2.6 vs 2.6 s), cluster SF10 JDBC not slower (13.7 vs 15.3 s). Possibly the outbound budget
    (per-stream share = budget / open streams) or the planner change; rerun with more rounds before acting.

0f. ~~**Bug (stand, 2026-10-26): 3-node cluster, 8 concurrent partial-mode full scans -> streams CANCELLED and a node
    dies.**~~ — done 2026-10-26 (dd31117, see Log): all streams of a node share one outbound budget
    (`flightOutboundBudgetBytes`, default a quarter of the direct memory limit; each stream budget / open streams,
    at least 1 MiB). **Stand:** rerun the 8-client x 3-endpoint lineitem SF10 rounds (1 and 8 DuckDB threads) on
    a pre-release with this commit; check the startup line `Flight outbound budget: ...` and that no endpoint read
    fails and no node dies; note the timings against the single-server run. If a node still dies without a Java
    error, it is native memory (DuckDB `duckDbMemoryLimit` x live connections, see Open questions), not Flight.
    Original report: 3 servers (HDFS, `-Xmx2g`, `duckDbMemoryLimit=1GB`, 4 GB containers, server 4eaab052deaf), 8 clients each
    reading all 3 endpoints of lineitem SF10: 7-10 endpoint reads per round fail "CANCELLED: Server sendMessage()
    failed" in every round (1 and 8 DuckDB threads); with 8 threads the node serving the coordinator role was gone
    after the scan in 2 of 2 valid rounds (container removed, no exit info). A single server with the same clients has
    0 errors. Same mechanism as item 13b (256 MiB backpressure per stream exhausts direct memory): bound the per-stream
    and total outbound buffer (13b default 16 MiB and/or a global budget), fail a stream instead of the process, and
    add a test with many concurrent streams under a small `MaxDirectMemorySize`.
    **Correction (2026-10-26, stand):** the "node dies" part was a benchmark-harness artifact, not a server crash: the
    harness memory guard removes the server container when host MemAvailable falls below 4.5 GB, and this scan needs
    ~10-11 GB of host memory (3 servers + client); both removals fell inside the scan step. The CANCELLED errors were
    real. **Stand result on 57d252b1437f:** 8 clients x 3 endpoints, 0 failed endpoint reads in 6/6 rounds (4 and 8
    threads), all 480 M rows, no node lost, max node RSS 4.1 GB, startup line `Flight outbound budget: 536870912 bytes
    shared by all streams (per stream at most 268435456, at least 1048576)`; control 4eaab052deaf in the same session:
    5/7/10 failed reads per round (direct-memory OOM -> CANCELLED). Fixed. Timings in `docs/dev/TUNING.md`.

0e. ~~**Bug (stand, 2026-10-26): S3 + `duckDbThreads=8` -> every complete-mode query fails**~~ "Could not
    establish connection" — done 2026-10-26 (c71ee2e, see Log): DuckDB now retries S3 requests (connect errors
    included) for ~6 s instead of its own ~0.5 s; settings `arrowflight.s3.httpRetries` / `httpRetryWaitMs` /
    `httpRetryBackoff`. **Stand:** rerun SF10 JDBC on MinIO at `duckDbThreads=8` (and 4 as control, timings). If
    it still fails, the endpoint refuses for longer than 6 s: count client sockets in TIME_WAIT during the round
    (`ss -tan state time-wait | wc -l` vs `net.ipv4.ip_local_port_range`) and MinIO's
    `MINIO_API_REQUESTS_MAX` — httpfs opens a new connection for most range GETs at 8+ threads (measured: 144
    connections / 352 requests at 8 threads, 322 at 32, 32 at 1), so ephemeral-port exhaustion is the likely
    limit; then raise `httpRetries` or report the numbers. Also recheck the S3-outage time (3-node stand (a)):
    a read now retries ~6 s before failing.
    **Stand result on 57d252b1437f (2026-10-26):** SF10 JDBC on MinIO at 8 threads 22/22 in 3/3 rounds (24.2 s; 4 threads
    33.4 s), all raw scans complete -> heavy path fixed. The 32-client small-query step still fails at 8 threads:
    ephemeral-port exhaustion, measured -> new item 0g.

0d. ~~**Intermittent `GetFlightInfo` TIMED_OUT with a cluster member down (StarRocks connector CI)**~~ — done
    2026-10-26 (8e755fb, see Log): the planner's node-load read (and, on shared storage, the inventory read) was a
    Hazelcast whole-map query (`entrySet`), which waits ~10 s after a member left whose address stops answering
    (container gone); now key lookups of the current members. A stopped server leaves Hazelcast gracefully
    (Hazelcast's terminating shutdown hook off, graceful wait max 5 s). Left: a *crashed* node (kill -9, host gone)
    still blocks every map operation on its partitions until Hazelcast drops the member (10 s, see Open questions).
    StarRocks repo: rerun marten m4 check 6 on the next pre-release before moving its default off 20b887839edf.

0c. ~~**Maintainer decision 2026-10-26: make `duckDbThreads` default 4**~~ — done 2026-10-26 (60e888b, CI run
    40245198713 green, pre-release `server-1.0.0-60e888bc26ec`). Items 13b-d stay as proposals (behaviour/default
    changes there still need approval).

0b. ~~**Bug: `duckDbStatementCacheSize=0` breaks parameterized prepared statements**~~ — done 2026-10-25 (see Log):
    `streamComplete` streams its bound statement directly; the parse check in `streamSql` used to evict and close it
    from a one-statement cache (0 is clamped to 1). Stand: rerun the perf screening's cache-size-0 case (JDBC + ADBC).

> **Maintainer, 2026-10-25:** the production Hadoop cluster has HA NameNode with ZooKeeper (automatic failover),
> Kerberos and Ranger. Versions (2026-10-25): Hadoop 3.1.3 (vendor build) on the cluster side; HA with 2 NameNodes,
> automatic failover, ConfiguredFailoverProxyProvider, RPC 8020; ZooKeeper 3.9.2 ensemble, SASL/Kerberos; Ranger 2.4.0
> (HDFS authorizer on the NameNodes; plugins also for Hive). Our client libs must work against a Hadoop 3.1 cluster
> (RPC/SASL compatibility of the newer hadoop-client), and Ranger checks must target the 2.4 REST API. Consequences: item 11 (ZooKeeper and lz4-java missing from the new
> runtime libs set) is now required — put the ZooKeeper client (and its Curator/Jute deps as Hadoop needs them) and
> lz4-java back into the libs set, with a startup/link check that the HA/ZK and Kerberos code paths load. Keep items
> 7 (Kerberos for HMS and HDFS), 8 (Ranger subquery bypass) and 9 (per-user identity) — they are needed for production.

0a. ~~**hadoopfs timeout defaults 3 s / 10 s**~~ — done 2026-10-24 (732e238, CI run 40140133221 green).

> **Stand, 3-node S3 cluster on int7 (2026-10-25)** (unnumbered; sessions keep taking the numbered items, see Open questions): all correct (JDBC 22/22, Trino 22/22, B2, B5, mid-stream kill, ticket matrix, MinIO outage + recovery without restart). Server follow-ups, none give wrong results: (a) during an S3 outage each read needs 20–40 s to fail (DuckDB httpfs retries + DNS); make S3 retry/timeout settings explicit and shorter when the endpoint is unreachable; (b) ~~plans that are never read keep their node load reservation up to 10 min~~ — partly fixed 2026-10-26 (9168a44, see Log): `CancelFlightInfo` / `CancelQuery` release a plan's reservations at once; clients that abandon a plan without cancelling still hold them 10 min (shorter TTL = default change, Open questions). Original: skewing later plans (one node got no endpoints ~5 min) — release reservations on ticket expiry/cancel or shorten the TTL; (c) ~~after B5 the first plan on S3 waits 9–10 s while dead members are dropped (HDFS cluster: ~1 s) — find why~~ — cause found 2026-10-27 (9934d3b, see Log): a crashed node whose *address* vanished (container removed) holds every map operation on its partitions until `hazelcast.max.no.heartbeat.seconds` (10 s); one whose port still refuses is dropped in ~0.35 s — so the two stands most likely differed in how the nodes died. Same mechanism as the 0d crash Open question (faster detection = maintainer's call); `-D` override documented in START-NOTES. **Stand:** note how B5 kills the nodes on both stands (process vs container/host); optionally rerun B5 on S3 with `-Dhazelcast.max.no.heartbeat.seconds=5`.

> **Stand regression, single node, build 4eaab052deaf with the new runtime libs set (2026-10-25)** (unnumbered): the
> release jar + `flight-server-libs` (60 jars, Hadoop 3.5.0) instead of the old 335-jar libs dir, against int7 on the
> same node, alternating runs. HDFS (HA nameservice, hadoopfs 51b7220-afc3): startup log shows timeouts 3000/10000,
> extension versions and `storageSetupVerified` (lockdown check); TPC-H SF10 JDBC 22/22 `9e2af63e8711` x3, Trino 455
> + plugin v10 22/22 `05bc0dc2713a` x3, jdbc.sh 27/2, safety 82/82. S3 plugin on MinIO (read-only user): JDBC 22/22
> x2, 27/2 + 82/82. HMS catalog (hdfs + s3 roots, libthrift 0.24.0): reference queries 76 OK / 2 expected / 11
> time travel in complete and partial mode (= int7). Iceberg local warehouse: 9/9 answers = int7, refusals intact.
> Timings equal within noise (HDFS JDBC warm 24.6 vs 24.7 s, Trino 43.9 vs 43.7 s, S3 JDBC 33.0 vs 32.9 s); JVM
> RSS ~50 MB lower idle, same peak (2.1–2.5 GB after Trino). No missing class on any tested path; a Kerberos keytab
> login (no KDC) reaches JAAS. Follow-ups: items 10 and 11.

> **Stand, secure HA HDFS (production profile), build 4eaab052deaf (2026-10-25)** (unnumbered): on-demand stand with an
> MIT Kerberos KDC, ZooKeeper 3.9.2 x3 (SASL client auth required + quorum SASL), Hadoop 3.1.3 with 2 NameNodes + ZKFC
> (automatic failover, ConfiguredFailoverProxyProvider, RPC 8020), 3 JournalNodes, 3 DataNodes (Kerberos, block access
> tokens, HTTPS_ONLY), Ranger Admin 2.4.0 (PostgreSQL) with the Ranger HDFS plugin on both NameNodes (policy download via
> SPNEGO; test policies: one user reads `tpch` only, another nothing, the server principal reads all). Data SF1 tpch +
> types. Results:
> - **Works:** Kerberos Flight authentication (`FLIGHT_KERBEROS_*` + TLS) with a real KDC: keytab login, SPNEGO
>   `Negotiate` handshake from a Java client, bearer session; the Java Hadoop client of the new libs set (3.5.0) against
>   the 3.1.3 cluster: Kerberos RPC, HA nameservice and failover — no ZooKeeper class is needed on this client path
>   (item 11 is still right for the elector/ZK code paths, not hit here). Queries with hadoopfs (libhdfs3, Kerberos from
>   a ticket cache) read correctly once DataNodes do not require SASL on data transfer (secure DataNodes on privileged
>   ports). Ranger: disabling the server principal's policy makes queries fail with HDFS `Permission denied` within the
>   10 s policy poll; enabling it again restores them.
> - **(a) hadoopfs cannot read from DataNodes with SASL data transfer protection** (`dfs.data.transfer.protection`, the
>   usual Hadoop 3 secure setup without privileged ports) nor with `dfs.encrypt.data.transfer=true`: NameNode RPC works,
>   every block read fails (`Read 8 bytes failed from <dn>:9866`; DataNode: `InvalidMagicNumberException`, the client never
>   sends the SASL handshake). The Java client reads fine. Production must use privileged-port DataNodes, or the
>   extension needs the SASL data-transfer handshake (libhdfs3) — check which one production uses.
> - ~~**(b) hadoopfs needs a ticket cache:**~~ done 2026-10-26 (2b2cac8, see Log): optional `hdfsKerberosPrincipal` +
>   `hdfsKerberosKeytab` make the server write and renew the MIT ticket cache the extension reads (default: LIBHDFS3_CONF's
>   `hadoop.security.kerberos.ticket.cache.path`, else `KRB5CCNAME`, else `/tmp/krb5cc_<uid>`). **Stand:** on the secure
>   HA stand drop the external `kinit`, set both settings (server keytab), check the startup line
>   `hdfs=kerberosTicketCache ... ticketEnd=...` and no cache WARN, run queries; with a short `ticket_lifetime` (e.g.
>   10 min) check that queries keep working past the first lifetime (a renewal line every ~8 min). Original: with only the server keytab (no `KRB5CCNAME` cache) the Java side starts and
>   lists, every query fails `IO Error: Unable to connect to HDFS: hdfs://<ns>`. The server does not hand its keytab
>   login to the extension; today an external `kinit -kt` (+ renewal before expiry) is required. Options: the server
>   writes and renews a private ccache from its keytab, or the extension takes keytab + principal settings.
> - ~~**(c) Short-circuit is forced on:**~~ fixed 2026-10-26 (see Log): the deployment's value is kept, otherwise on only with a `dfs.domain.socket.path`. Original: `HadoopDataStoreProvider.open` sets `dfs.client.read.shortcircuit=true`; a client
>   config without `dfs.domain.socket.path` (no local DataNode) stops the server at start (`The short-circuit local reads
>   feature is enabled but dfs.domain.socket.path is not set`). Keep the deployment's value / make it a setting.
> - **(d) NameNode host crash with libhdfs3 defaults:** partly done 2026-10-26 (8e0307f, see Log): the hadoopfs
>   extension (afc3) has no RPC timeout setting, so the server cannot set them in DuckDB; it now WARNs at startup on HDFS
>   for each of the four `rpc.client.*` timeouts LIBHDFS3_CONF leaves unset or over 60 s, and the values below are
>   documented (`arrowflight.properties`, START-NOTES). **Stand:** put them into the stand's/production LIBHDFS3_CONF.
>   Making the server supply them needs extension settings (`hdfs_rpc_*`, hadoopfs repo) — ask if wanted. Original: killing the active NameNode *process* costs the running query
>   ~10 s (60/60 OK). Killing the whole active NameNode *host* (its address disappears; new active after ~27 s): one
>   query hung 170 s and failed (`Failed to invoke RPC call "getFileInfo" on server <old active>:8020 ... Connection reset
>   by peer`), later queries OK. With `rpc.client.connect.timeout=5000`, `rpc.client.read.timeout=15000`,
>   `rpc.client.write.timeout=15000`, `rpc.client.timeout=20000`, `rpc.client.connect.retry=2` in the libhdfs3 conf: 80/80
>   OK, the slowest query 32.6 s (= the failover itself). Consider shipping these as defaults next to the DataNode
>   timeouts (item 0a) or documenting them.
> - ~~**(e)**~~ fixed 2026-10-26 (see Log): stack frames are dropped from every client error text. Original: HDFS errors reach the Flight client with the NameNode's Java stack trace in the message (e.g. the
>   `Permission denied` above, `FSPermissionChecker...`); trim to the first line.
> - As expected without item 9, every authenticated user reads what the server principal may read (Ranger sees only
>   the server principal). Kerberized HMS on this stand: prepared (principal + keytab, auth_to_local, proxyuser), not run.

0. **Upstream is active again (checked 2026-10-23)** — upstream `main` is still dbacd8d (our base), but new work sits on
   public upstream branches (read-only for us: `git fetch https://github.com/VadimSurpin/arrow-flight-server.git
   '+refs/heads/*:refs/remotes/upstream/*'`; never push there). Review per feature and port what beats ours (rule:
   try ours and theirs, keep the more effective variant per feature, our features stay; record the decision per item
   in docs/dev/UPSTREAM-SYNC.md with numbers where possible):
   - `feat/starrocks-native-integration` (86 commits, 10-16..10-23): server — stream DuckDB results instead of
     materializing (compare with ours), bounded DuckDB read-ahead + unordered scan output, apply client runtime
     IN-filters and bloom filters to plain scans, table-statistics Flight action, optional parallel ZSTD batch
     compression + wire-format matrix, narrow DECIMAL wire form (`decimalWire=narrow`), DuckDB spill to a temp dir,
     S3 via s3a + httpfs (compare with our S3 plugin), join key reduction / parse cache limit, exit on failed start;
     plus their StarRocks fork patches (runtime filters to the Flight server, aggregate predicate pushdown) — note
     anything our StarRocks/Trino connectors should adopt in Open questions (the coordinator forwards it).
   - `feat/trino-flight-connector` (11 commits, 10-16..10-22): their own Trino connector (`flight-trino`: Kerberos
     auth, statistics, routing/partitioning, types) — compare with our plugin (separate repo); server-side bits only here.
   - `perf/pushdown-statistics` (3 commits, August): check if anything is still useful.
   - Dependabot PRs upstream: hazelcast 5.7.0, netty 4.2.19, grpc 1.85.0 — fold into 1b.
   - **Progress:** triage of every server-side feature is in `docs/dev/UPSTREAM-SYNC.md` (rows S1..S12, T1..T2).
     S1 (exit on failed start) ported, S2 ours already, S5 (shared DuckDB database) rejected as-is (breaks our
     per-connection catalog views), S3 (spill size cap) ported as per-connection `duckDbMaxTempSize`, S4
     ported as opt-in `duckDbPreserveInsertionOrder` / `duckDbStreamingBufferSize` (order audit clean; stand
     measurement pending, see Open questions), S6 ported as opt-in `endpointsPerServer` (fixed upstream's
     split of single-node queries; stand measurement pending), S9 ported as action
     `arrowflight.table_statistics` (no NDV yet), T1 rejected in favour of S9, S10 rejected as-is
     (upstream drops the file lockdown for S3; speed comparison moved to the stand, Open questions),
     T2 ported (client pool identity covers every setting; routing headers on every call), perf
     branch: P1 (Q6/Q17) ours already, P3 ported (Spark post-pushdown statistics, filter part
     opt-in), P4 cost gate deferred to the stand, S11 (batch compression) deferred (Open
     questions), S12 ported to all three query-text caches together with item 6. The remaining
     item 0 work is only S7/S8 (wait on Open questions) and the stand measurements: 1b is next.
1b. **Dependency security upgrades** (audit 2026-10-23: `docs/dev/DEPENDENCY-AUDIT.md`; native/C++ items there are
   unverified). **Done 2026-10-24 (server module):** Hazelcast 5.7.0, Netty 4.2.19 under `netty-bom`, `netty-all`
   replaced (README notes the private Hazelcast port; `DependencyFloorTest`); `flight-spark` imports the same
   `netty-bom`. **Done 2026-10-24 (client group):** `flight-client-core` / `flight-starrocks` on the same BOM
   (Netty 4.2.19, tcnative 2.0.84, no `netty-all` from the provided Hadoop deps; `NettyFloorTest`).
   **Done 2026-10-24 (Jackson):** one Jackson 2.21.8 (`jackson-bom`) in server, client-core, spark and
   starrocks; the Spark connector's shaded jar relocates Jackson (Spark 3.5 keeps its 2.15); Iceberg plugin
   2.22.3; floor tests in every module. Stand: run one Spark read with the new shaded connector jar.
   Dev CI runs again (2026-10-24 22:49, repo public). **Done 2026-10-25 (Parquet read path):** server Parquet
   1.13.1 → 1.18.1, bringing aircompressor 2.0.3 and snappy-java 1.1.10.8 (`DependencyFloorTest.parquetCodecs*`).
   **Done 2026-10-25 (Hive plugin):** libthrift 0.9.3 → 0.24.0 for the metastore client (1 GiB response cap);
   the test metastore (Hive 3.1.3 server, broken on libthrift 0.14+) runs on 0.9.3 in its own class loader.
   Stand: one Hive reference run (framed and unframed if the HMS has both) with the new plugin dir.
   **Done 2026-10-25 (runtime libs set):** the build copies the Hadoop client libraries the shaded jar leaves to
   the deployment (`provided`) to `flight-server/target/libs` (58 jars, 42 MB, Hadoop 3.5.0, mediated against
   the jar's own libraries); the `package` dispatch publishes it as `flight-server-libs-<version>-<sha>.tar.zst`;
   `LibsSetTest` checks floors and starts the server on jar classpath + libs (Parquet read) and without libs
   (must fail). START-NOTES / README now start with `java -cp '<jar>:libs/*'` (`java -jar` never worked without
   Hadoop on the class path). Stand: replace the old libs dir with the new asset (first `package` dispatch
   pending, see Log) and run one HDFS + one S3 query. Follow-up (optional, after that stand run): prune what only
   Hadoop daemons use from the set — MapReduce/YARN client, Jetty 9.4.58 (EOL line), Jersey 2/hk2, leveldbjni,
   commons-daemon, jline, `hadoop-hdfs` (server) — the server's own code uses hadoop-common + hdfs-client only;
   the API jars overlapping the shaded jar (javax.servlet 4.0.0 vs jakarta.servlet-api 4.0.4, JAX-RS 1.1 in
   Ranger's `jersey-bundle` vs jakarta.ws.rs-api 2.1.6, javax.annotation/inject) would go with them.
   Item 1b is done apart from the stand checks named above.
2. **Iceberg equality deletes are correct but slow** — **complete mode done 2026-10-25** (5466f86): snapshots with
   equality deletes are read by `CatalogSources.deletesAppliedSource` (read_parquet by field ID, ANTI JOINs on the
   equality columns with IS NOT DISTINCT FROM, position deletes on normalised path + `file_row_number`; delete
   assignment = the plugin's `FileScanTask.deletes()`, i.e. Iceberg's sequence-number rules); deletion vectors,
   columns without field ID, equality columns the schema dropped, a column named `file_row_number` keep the old
   iceberg_scan read. **Partial mode done 2026-10-25** (see Log): `completeReason` accepts deletes that
   `CatalogSources.deletesApplicable` covers; the executing node re-derives each ticket file's delete files from
   the pinned snapshot (tickets unchanged) and reads them with `deletesAppliedSource`. **Remaining:** (ii) stand: time the int7 eq-delete
   queries (was 25–90 s) on the new source and check answers vs the old ones, in complete mode (JDBC) and partial
   mode (Trino, StarRocks: these tables now get one endpoint per node instead of one complete endpoint); ~~(iii) many data files with position
   deletes become one UNION ALL branch each — measure planning time on a table after a large MERGE.~~ Done
   2026-10-27 (4e77c6b, package run 40544759257 green, pre-release `server-1.0.0-4e77c6bda59a`, see Log): files sharing their delete files are one branch; 500 files with one shared
   position delete file: prepare ~750 -> ~20 ms, run ~1200 -> ~50 ms. **Stand (with (ii)):** a table after a
   large MERGE (position deletes over many files): planning + query time and answers vs the previous build. Original
   text: Iceberg equality deletes are correct but slow (full scan of all columns per query, 25–90 s; DuckDB 1.4.5's
   iceberg extension refuses or mis-applies eq deletes when filters/projections are pushed). Make them fast and
   correct: e.g. read data files + equality delete files yourself (anti-join on the equality columns with sequence-
   number rules), in complete and partial mode (partial: per-file anti-join on the node). Prove with a test table
   with eq + position deletes vs an independent answer.
3. ~~**Iceberg time travel**~~ — done 2026-10-25 (see Log): `FOR VERSION AS OF <id | 'tag'>` / `FOR TIMESTAMP AS OF
   TIMESTAMP '<time> <zone>'` after an iceberg-hadoop / iceberg-rest table name, complete mode (rewritten to a read of
   the snapshot's own files, deletes and columns); partial mode answers such queries completely. Follow-ups (optional):
   ~~(a) partial mode in parts~~ - done 2026-10-27 (b7be8d1, package run 40582448194 green, pre-release
   `server-1.0.0-b7be8d166498`, see Log): a partial query of one table with one clause
   and nothing else (no join, subquery, set operation) is planned in parts on the travelled snapshot; ~~(b) Iceberg tables registered in a Hive
   Metastore (`TableFormat` needs an `asOf`)~~ (done 2026-10-28, SPI 1.5 `TableFormat.asOf`, see Log); ~~(c) snapshots that cannot be read file by file (deletion vectors,
   renamed nested fields) are refused~~ (done 2026-10-28, 411e804, in pre-release `server-1.0.0-2cfa23eb62f9`, see Log: read by `iceberg_scan(...,
   snapshot_from_id => )`, which on DuckDB 1.5.6 uses the snapshot's schema; refused only when DuckDB's columns differ
   from the snapshot's declared ones). **Stand:** one travelled snapshot of a table with deletion vectors (v3, if the
   stand's writers produce them) vs Spark's answer. For the coordinator: Trino plugin / StarRocks connector may forward the clause.
4. ~~**Second S3 store**~~ — done 2026-10-25 (see Log): named stores `arrowflight.s3.stores=<name>,...`, each
   with `arrowflight.s3.<name>.root` and its own endpoint/region/URL style/credentials, own DuckDB secret
   `flight_s3_<name>`. Stand: one Iceberg or Hive catalog in a second MinIO bucket with another (read-only)
   user next to the S3 data directory; check both secrets in the startup log and one query per store.
5. ~~**Config precedence bug (upstream)**~~ — done 2026-10-25 (see Log): every `-D` name > environment >
   `etc/plugins/<ns>.properties` > `arrowflight.properties` > default, server and plugin settings alike.
   Stand: check that no leftover environment variable (e.g. `FLIGHT_RESULT_MODE`, `DUCKDB_*`) now changes
   behaviour that the bundled file used to hide.
6. ~~**Prepared-statement cache bound**~~ — done 2026-10-24 with UPSTREAM-SYNC S12: the statement cache already was
   an LRU of `duckDbStatementCacheSize` (default 64) per worker thread; now texts over 256 Ki chars stay out of it
   (and out of the parse and schema caches), evictions and skips are Prometheus counters.
7. ~~**Kerberos for the HMS client**~~ — done 2026-10-25 (see Log): `arrowflight.hive.authentication=kerberos`,
   SASL/GSSAPI as Hive's client (`metastorePrincipal` with `_HOST`, `saslQop` default
   `auth-conf,auth-int,auth`), login from `clientPrincipal` + `clientKeytab` or the ticket cache
   (`KRB5CCNAME` / `clientTicketCache`), renewed at 80 % of the TGT lifetime; framed + Kerberos refused.
   Tested with an in-process Kerby KDC and a SASL front for the test metastore (no kerberized real HMS in CI).
   Stand: the prepared kerberized HMS (principal, keytab, auth_to_local, proxyuser) — reference queries with
   `authentication=kerberos`, once from the keytab and once from a `kinit` cache, with the metastore's
   `hadoop.rpc.protection` = authentication and = privacy. HDFS Kerberos with hadoopfs: see the secure HA
   stand findings (a) above (data-transfer SASL) — still open, not numbered; (b) (ticket cache) done 2026-10-26.
8. **Ranger hardening** (security): details are kept outside this public repo; ask the maintainer before starting. (The maintainer wants Ranger/
   Kerberos finished before production; implement here, the stand check comes later.)
9. **Per-user identity** (needed for Ranger/Kerberos): JWT/bearer pass-through of the end user to Ranger checks;
   design in Open questions first. **Design written 2026-10-26** (Open questions, "Item 9"): phase A trusted-proxy
   header, phase B JWT provider, phase C storage-level identity; waits on the maintainer's answers.
10. ~~**Local catalog roots under an HDFS `fs.defaultFS`**~~ — done 2026-10-25 (see Log): a catalog location
   without a scheme (`/wh`, `file:/wh`, `file:///wh` all normalise to `/wh`) now opens a local store
   (`file:/wh`) instead of resolving against `fs.defaultFS`; the data directory as a plain path still follows
   `fs.defaultFS`. Stand: the int7 case (`-Darrowflight.iceberg-hadoop.warehouse=file:///wh` with the HDFS
   client config on the class path) must start and answer.
11. ~~**Runtime libs set gaps**~~ — done 2026-10-25 (see Log): the set now carries ZooKeeper 3.8.6 (+ jute,
   audience-annotations) and lz4-java (`at.yawk.lz4` 1.10.4), Curator is 5.2.0 in jar and set alike (the jar had
   curator-framework 2.13.0 with curator-client 5.2.0). `LibsSetTest` links every class of hadoop-common,
   hadoop-hdfs-client and hadoop-auth on the thin class path. Stand: replace the libs dir with release `server-1.0.0-c3b276054cc3`'s
   `flight-server-libs` asset and run one HDFS query against the HA nameservice; a real Kerberos login (KDC)
   is still item 7. Note: lz4-java 1.12.1 exists (we follow Hadoop 3.5.0's 1.10.4).

12. ~~**`s3a://` / `s3n://` catalog roots are not matched by the open S3 stores**~~ — done 2026-10-26 (514782d,
   see Log): `CatalogLocations.normalize` (server) and `Locations.normalize` (iceberg plugin) map s3a/s3n to
   s3, so store lookup (`holder`, both `locate`s), the roots checks, `read_parquet` lists and the position
   delete `file_path` match treat the three forms as one. Stand: one Iceberg table written by Spark through S3A
   (`s3a://` paths in its metadata) under an `s3://` or `s3a://` warehouse, complete and partial mode.

13. **Tuning defaults from the perf campaign** (stand + CI screening 2026-10-25/26, `docs/dev/TUNING.md`):
    (a) ~~`duckDbThreads` default 2 -> 4~~ done as item 0c (plain 4) (SF10 JDBC 1.8x, SF1 1.3x faster; single point lookup +14 %, 32-client p95
    unchanged), or a size-aware default (cores / 4, between 2 and 8); (b) `flightBackpressureThresholdBytes` default
    256 MiB -> 16 MiB (no measured loss; with `endpointsPerServer` 4/8 the 256 MiB per stream exhausts
    `MaxDirectMemorySize` and streams are CANCELLED); (c) ~~`duckDbExternalFileCache=true` has no memory bound and gets the
    server OOM-killed on SF10 (HDFS and S3) - bound it or document it as unsafe~~ (done 2026-10-28, 3042102, see Log:
    DuckDB 1.5.6 keeps the cache within each connection's `memory_limit`, so since 19b's default it is bounded per
    connection (node: limit x live connections); startup line `duckdb=externalFileCache`, WARN
    `duckdb=externalFileCacheUnbounded` with `duckDbMemoryLimit=none`; README documents it; default stays off. The
    node-wide bound for S3/lakeFS is item 17's read cache); (d) ~~ADBC Go driver connects rarely fail
    with "failed to update autocommit: rpc error: code = Unimplemented"~~ — fixed 2026-10-26 (4939fb7, see Log):
    the call is BeginTransaction (ADBC sends it only when it decoded SqlInfo TRANSACTION as supported); concurrent
    DoGet streams corrupted each other's empty buffers through Arrow's shared empty buffer (`EmptyListOffsets`).
    **Stand:** rerun the 8-client ADBC connect rounds (45 runs); expect no autocommit error and no
    `beginTransaction refused` WARN line in the server log; if one appears, note the ADBC version. Connector side (forward to the Trino
    connector repo): Trino q18 fails "Java heap space" (6 GB heap) as soon as `endpointsPerServer` > 1.

14. ~~**DuckDB 1.5.6**~~ — **code done 2026-10-27 (a442867 + 27f583a, CI run 40441645851 green, pre-release `server-1.0.0-27f583adccd7`); stand rerun
    done 2026-10-27 (short check, single node HDFS: small JDBC/ADBC c1/c8/c32, JDBC TPC-H SF1/SF10, 3 rounds vs 57d252b and
    upstream native; all checksums match; numbers in the Log). Not covered by this check: Trino, S3, Hive/Iceberg reference
    queries, 3 nodes.** **Coordinator (done 2026-10-27: both files are in `ci-assets`, sha256 in its SHA256SUMS; build distributed to the client repos):** put `duckdb-extensions-v1.5.6.tar.zst` (httpfs, iceberg, avro, hadoopfs `51b7220-afc3` /
    v1.5.6 under `v1.5.6/linux_amd64/`) and `hadoopfs-v1.5.6-afc3.duckdb_extension` into `ci-assets` (Dev CI uses it
    when present, else the official httpfs/iceberg/avro builds); the stand needs the v1.5.6 extension set, the
    startup check refuses the 1.4.5 files. **Stand:** P4 small + TPC-H SF1/SF10 (checksums 9e2af63e8711 / 05bc0dc2713a)
    + Trino, HDFS and S3, Hive/Iceberg reference queries; check the startup lockdown passes with hdfs:// and s3:// roots
    (1.5.6 stores a URI root whose scheme no loaded extension registers as a local path — fails closed at startup).
    Note for 0g/17: httpfs 1.5.6 uses a curl client by default and has `httpfs_connection_caching` (default false):
    measure connections per query with it on before building a pool of our own.
    Original: (upstream speed comparison 2026-10-27, `docs/dev/UPSTREAM-SYNC.md` "Speed comparison 2026-10-26"): both
    upstream builds bundle DuckDB 1.5.6; on the same HDFS files, without a Flight server, 1.5.6 answers a point lookup in
    5.6 ms vs 10.6 ms and a filtered count in 9.6 vs 15.8 ms (1.4.5). The hadoopfs extension from our patched sources builds and
    loads for v1.5.6 (footer `51b7220-afc3` / `v1.5.6`). Upgrade `duckdb_jdbc` to 1.5.6.0 and the CI extension set (httpfs, iceberg,
    avro, hadoopfs), run the full suite, then the stand rerun (P4 small + TPC-H SF1/SF10 + Trino). Expected: 5-6 ms less per
    small query (25-45 % of the small-query p50).
15. **Per-query overhead** (same comparison): a point query costs ~15-20 ms over Flight vs ~6-11 ms in plain DuckDB; upstream
    (even its fork-point `main`, which keeps per-connection instances like ours) answers point/count queries 35-50 % faster
    and TPC-H SF1 via Trino 17 % faster. Profile GetFlightInfo -> first batch for a point query (per-connection catalog view
    refresh, inventory planning, load accounting) and cut what is not needed for a single-node plain query; target <= +3 ms
    over raw DuckDB. Regression test with a latency budget is not reliable in CI: measure on the stand.
    *Stand 2026-10-27 (p156, DuckDB 1.5.6 build 27f583adccd7 vs 57d252b1437f):* single-client latency improved ~17 %, but
    under concurrency it got worse: JDBC c8 p95 +18 %, c32 p50 +13-15 % (JDBC and ADBC), consistent over 3 rounds. Check whether
    1.5.6 needs different per-connection settings (threads / scheduler / connection reuse) and include c8/c32 in the target.
    **Step 1 done 2026-10-27 (775100b, CI run 40453394028 green, pre-release `server-1.0.0-775100bf923f`; see Log).** Local profile (`PointQueryOverheadPerfTest`, tag `perf`, 4 cores,
    client in the same JVM, 400k rows / 4 files, varying literal per query): plain DuckDB point 1.7 ms; over Flight in
    complete mode (default) 14.0 ms = prepare 3.6 + GetFlightInfo 3.7 + DoGet 5.0 + close 1.2. Cause: three DuckDB
    describes and four parse checks of the same text per query (prepare: result + parameter schema; GetFlightInfo:
    result again). Now one description per (text, views snapshot) serves both, the describe connection keeps its
    parse-check statement, close does not wait for Hazelcast: 10.2 ms (prepare 1.9, info 2.2, DoGet 4.7, close 1.0),
    c8 p50 31 -> 22 ms, c32 94 -> 58 ms. Server-side work left per query: describe ~0.4 ms, DoGet parse check +
    prepare + run ~1.8 ms (raw 1.5-1.7), Hazelcast ~0.05 ms; the rest is the 4 gRPC calls stock clients make (~1 ms
    each here). **Stand:** rerun small JDBC/ADBC c1/c8/c32 on the pre-release of this commit vs 27f583a.
    **Step 2 (part) done 2026-10-27 (80ccac9, CI run 40459493162 green, pre-release `server-1.0.0-80ccac9d9de6`; see Log):**
    the parse check of a text runs once per node (shared by describe and DoGet), DEBUG-only log arguments are no
    longer built, the execution-path event reuses its regex/digest. Local (same test, noisy 4-core box, before ->
    after in the same session): complete point total p50 12.8-13.3 -> 11.9 ms, DoGet 6.1-6.4 -> 5.4 ms, c32
    74-82 -> 71 ms. What is left in a complete-mode DoGet (JFR): DuckDB prepare + execute of the new text
    (~= plain DuckDB), Arrow C import + Flight schema/batch messages, the INFO `executionPath=` line ((b)
    below). Local-profile artifacts that do *not* happen on the stand: GetFlightInfo's `allServerLoads` Hazelcast
    `entrySet` (only for non-shared storage, i.e. local dirs; ~60 % of the local info phase) and the partial-mode
    `sampleFile` listing forking `ls` for local-FS permissions. **Stand:** small JDBC/ADBC c1/c8/c32 on this
    pre-release vs 775100b and 27f583a. c8/c32 vs 1.4.5 not explained yet: at c32 with `duckDbThreads=4` every
    worker's DuckDB has 4 threads (128 on 4 cores locally); worth one stand round at `duckDbThreads=2` (c32) to see
    whether the 1.5.6 regression is scheduler oversubscription (feeds item 19).
    **Step 2 (a) done 2026-10-27 (01cdd57, CI run 40462267120 green; pre-release `server-1.0.0-45fc0a9e6e02` with (b)):** partial-mode describes bind against a sample file remembered
    per table for 30 s (re-listed once when a describe cannot read it). Local, before -> after in one session:
    partial point prepare p50 28.5 -> 3.4 ms, total 38.4 -> 12.5 ms, c8 97 -> 28 ms, c32 73 -> 74 ms; complete
    mode unchanged (point 15.8 / 16.4 ms on this noisier box). **Stand:** partial-mode small queries (JDBC/ADBC
    with `x-flight-result-mode: partial`) c1/c8 and complete c1/c8/c32 on `server-1.0.0-45fc0a9e6e02` vs 80ccac9.
    **Step 2 candidates left:** (b) the INFO line
    `executionPath=...` per DoGet goes through slf4j-simple to stderr synchronously (contention at c32): consider
    DEBUG or an async logger (log change -> ask); **Maintainer 2026-10-27: approved - make it asynchronous, keep the line at INFO.** (c) the DoGet parse check repeats the describe's (needed: DoGet can
    reach a node that did not describe).
    **(b) done 2026-10-27 (45fc0a9, package run 40463504538 green, pre-release `server-1.0.0-45fc0a9e6e02`):** the `executionPath=` INFO line is written by a background thread
    (approved above). Local, same session: complete point p50 15.8 -> 15.1 ms, c32 90 -> 78 ms; partial c8 28 -> 24 ms.
    **Proposal to close item 15** after the stand round: the server-side work per query is now ~= plain DuckDB
    + ~1 ms; what remains is the 4 gRPC calls stock clients make (client side, not ours to cut).
    **Step 3 done 2026-10-27 (e46f28d, package run 40467177476 green, pre-release `server-1.0.0-e46f28dfdf09`; see Log):** a complete-mode prepare of a query
    without `?` parameters returns the plain SQL handle, so GetFlightInfo skips the synchronous Hazelcast `get`
    of parameter values and close skips the delete (both remote on a multi-node cluster). Server-side TIMING of
    a complete point DoGet (local, c1): `execution.total` 3.6 ms, of which DuckDB prepare + run to the first batch
    2.5 ms (plain DuckDB over the same files 1.9 ms); client-side DoGet 4.9 ms (the rest = the gRPC call).
    **c8/c32 check (local, same session, `perf.threads` 4 / 2 / 1):** complete c32 p50 64-69 / 57 / 51 ms, c8
    22-23 / 22 / 20 ms; c1 point unchanged, c1 count 9.2 / 11.3 / 13.2 ms. So the concurrency loss is mostly DuckDB
    thread oversubscription (32 sessions x 4 threads on 4 cores), the item 19 question, not per-query overhead.
    **Stand:** small JDBC/ADBC c1/c8/c32 on `server-1.0.0-e46f28dfdf09` vs 45fc0a9, plus one c32 round at
    `duckDbThreads=2`; then close item 15 (remaining time is client gRPC round trips and DuckDB itself) and take
    item 19 earlier if the c32 round confirms oversubscription.
16. **Single-stream scan throughput** (same comparison): upstream native (defaults `preserve_insertion_order=false`,
    `streaming_buffer_size=64MiB`, DuckDB 1.5.6) streams one full `lineitem` scan at 1510 MB/s with 8 threads vs ~950 MB/s
    for ours at any thread count (4 and 8 concurrent scans: equal). Measure our opt-ins `duckDbPreserveInsertionOrder=false`
    + `duckDbStreamingBufferSize=64MiB` on the stand (scan x1, Trino splits) before and after item 14; if answers are unchanged
    and x1 improves, propose them as defaults for plain scans without ORDER BY (default change -> Open questions first).
    **Local check 2026-10-27 (DuckDB 1.5.6, new `ScanThroughputPerfTest`, numbers in `docs/dev/TUNING.md`):** answers equal
    in all four variants, but `duckDbPreserveInsertionOrder=false` is *slower* (4 threads 334-349 vs 348-388 MB/s, 8 threads
    234-246 vs 346-367; same 92 Flight batches, so inside DuckDB) and a 64 MiB buffer +5-15 % (4/16 MiB: noise). So no
    default change from this box (client in the same JVM on 4 cores, CPU-bound). **Stand (decides):** scan x1 (JDBC/ADBC
    full lineitem SF10, complete mode) at the default threads with `-DduckDbStreamingBufferSize=64MiB` vs unset and
    `-DduckDbPreserveInsertionOrder=false` vs unset, 3 rounds; also RSS. Adopt the 64 MiB buffer as default only if x1 gains
    clearly (> 15 %) without RSS growth at 8 concurrent scans; `false` only if it is faster there too.
    **Decided 2026-10-28 (maintainer's queue (4): "decision from the existing numbers"): no default change, item 16
    closed.** The numbers: stand campaign (`TUNING.md` settings table: both within noise), local 1.5.6
    check (`false` 4-35 % slower, 64 MiB +5-15 %, below the 15 % bar). Both stay opt-ins
    (`duckDbPreserveInsertionOrder=false`, `duckDbStreamingBufferSize=64MiB`) for single-client bulk reads; a later
    stand round may reopen it only with x1 > +15 % at no RSS cost. The single-stream gap to upstream (1510 vs ~950
    MB/s) is not these two settings; it goes with the DuckDB scheduler question of item 22 (Open questions).

## Open questions

- **Q-57a (core, 2026-11-18, item 57):** `speed` still drops the insertion order for every query, so its selective
  filtered scans over remote Parquet pay the same up-to-1.7x (q14's month 1.8 vs 3.1 s in plain DuckDB 1.5.6) while its
  full scans gain ~20 % (item 27). Options: (1) leave speed as is; (2) speed keeps the order too (full S3 scan
  1118 -> 910 MB/s); (3) per query: each session gets a second connection set to `preserve_insertion_order=true`
  before the lockdown and plain scans with a WHERE run there (twice the session's views/catalog upkeep; same for
  balanced would bring back Q54-1's full-scan gain). Recommendation: (1) now, (3) only if the stand shows speed's q14 as
  a problem.

- **(Q-55a-nl, 2026-11-18, lane 5) Default of `distributedCompleteMergeLoadTracking`.** **Answered 2026-11-18 (maintainer): default false - done by lane 5 (CHANGELOG).** The plans of a
  distributed-complete merge write their endpoints' load reservations and added load to the cluster maps like client
  plans, and release them after the merge read them (within ms). On a CPU-loaded node these writes are a large part of a
  small merged query's planning tail (`hazelcast.planWrites` p50 ~90 / p99 ~250 ms at c8 on the CI cell). false skips
  them; the load then counts only in this node's 250 ms cluster snapshot, so other nodes' plans do not see this node's
  merge load (load balancing between coordinators changes). Default true = unchanged. Numbers: DC tail perf
  44207273404 (dc vs dc-nl), read by lane 5's next session. Options: keep true, or default false.
- **(Q-55a-mc, 2026-11-17, lane 5) Default of `distributedCompleteMemberCheckMillis`.** **Answered 2026-11-18 (maintainer): default 250 - done by lane 5 (CHANGELOG).** Every node-to-node call of
  distributed complete is admitted only from the address of a live member, read from the cluster maps (registry +
  heartbeats) per call; under load those reads wait for CPU before the endpoint starts. The new setting remembers an
  admitted address for that many ms (refused addresses are checked every call; the signed identity header is checked
  every call regardless). Default 0 = unchanged. With 250: DC tail perf 44178943268 c8 p99 405-639 ms vs 512-721
  without, q/s +20-25 %. Effect on security: a node that stopped being a live member can still make internal calls
  (with a valid signature) for up to that time after its last admitted call - the heartbeat timeout already allows
  seconds. Options: keep 0, or default 250. Lane 5 recommends 250.
- **(Q-52b, 2026-11-17, lane 6) Default of `duckDbExternalFileCacheMaxBytes`.** Item 52 (b) caps the external file
  cache of the DuckDB-per-connection mode by default at min(DuckDB budget / 4, 8 GiB), split over the expected
  connections; a connection above its share after a query is closed and reopened (loses its statement cache, footer
  cache and hadoopfs fds). Affects only `duckDbSharedDatabase=false` with the cache on (e.g. explicit per-connection
  setups on HDFS); balanced's shared DuckDB is unchanged. Options: keep the default, or default `0` (no cap, old
  behaviour). `0` restores the old behaviour per node. Maintainer's call.
- **(Q-52a, 2026-11-17, core lane) Default budget on big hosts without a cgroup limit.** Item 52 only warns when
  balanced sizes from a > 64 GiB host. Options: (1) keep (operator sets `memoryBudgetBytes`); (2) cap the detected host
  budget by default, e.g. at 4 GiB per available core (16 cores -> 64 GiB), which changes existing defaults; (3) also
  budget ~1.5x `memory_limit` per connection for RSS (measured overshoot) when splitting the budget. Maintainer's call. **Answered 2026-11-18: (2) + (3); done c9d9b4f4.**

- **(Q-51a, 2026-11-16, core lane) Runtime filters in complete mode and bloom filters.** Item 51 applies the block only
  to partial-mode tickets (a complete ticket runs the whole query on one node, distributed complete included; wrapping
  it is possible but untested). If marten's StarRocks connector reads with `x-flight-result-mode: complete` it will see
  no gain - check its mode first. `ARF2` bloom filters are parsed and skipped; applying them needs upstream's per-row
  Java check (794ae7c, `BloomRowFilter`) after DuckDB, worth it only if the stand shows IN-sets capped at 4096 keys
  leave much to cut. Decision for the maintainer after the SF10 numbers. **Answered 2026-11-18: marten reads in partial mode; nothing to do.**

- **(Q-43m, 2026-11-10 20:45Z, core lane; ANSWERED 2026-11-11 00:05 -> plugins-lane ITEM 44, parts (1)(3) merged 2335ddc6) balanced fails heavy TPC-H on small hosts since Q-42(a) - change the budget
  rule?** egret FRESH 42865250390 on `server-1.0.0-2ff221447b5d` (orchestrator 19:58Z): `balanced` runs with DuckDB
  `memory_limit=128MiB` per connection and fails with `Out of Memory Error ... (127.8 MiB/128.0 MiB used)` - local
  SF10 q09/q10/q13 every round (19/22), S3 SF1 3-5 and SF10 5-8 queries per round; `speed` 22/22. Errors, not wrong
  rows. Cause (no bug in the code; it does what the Q-42 answer asked): `DuckDbSizing.compute` caps the per-connection
  limit at the budget `memory - maxHeap - maxDirect - 15 %`, which on egret's 6 GiB / -Xmx3g / direct 2g is ~103 MiB,
  so the 128 MiB floor applies (before 15220a77: 1 GiB x 2 connections, 22/22, RSS ~1.6 GB - the JVM limits are far
  above what the JVM really uses). Options: **(A, proposed)** size balanced's cap with `speed`'s reservation
  (`ResourceProfile.speedReservation`: heap = min(-Xmx, max(1 GiB, 2 x heap in use)), direct = min(limit, 1 GiB +
  25 %)) - egret: budget ~2663 MiB, 1331 MiB per connection (>= the old 1 GiB), item 42's 3 GiB OOM-kill shape stays
  capped as now; (B) undo the cap for balanced only (keep it for speed / shared); (C) keep it and have the harness set
  `duckDbMemoryLimit`. Not changed without your word (a default). Until then the stand on this pre-release should use
  `speed` or set `duckDbMemoryLimit` on small hosts; the start WARN `duckdb=memoryLimitBelowFloor` names this case.

- **Answer (maintainer, 2026-11-10 11:25): yes, log it** - on the direct path one `hdfs=reads` line per query with
  files read node-local (all blocks on this node's DataNode) vs remote (by block hosts) and remote bytes if cheap; the
  benchmark package's summary counts them. And **test `authentication,privacy` (several QOPs) with afc6 in CI before
  item 41's package**: the real cluster's DataNodes are configured exactly so (`dfs.data.transfer.protection =
  authentication,privacy`); if afc6 fails there, auto must fall back to the short-circuit-only path with copies.
- **Item 41: per-query `hdfs=reads` lines on the direct SASL path** - answered above (11:25: yes, log it; QOPs
  `authentication,privacy` now tested in CI, green). Implementation is in Next steps.

- **Item 35: default budget of distributed complete merges (2026-11-06, core lane, review wanted).** With
  `distributedComplete=true`, merges now wait for room instead of all running at once. The default is one endpoint
  stream per 128 MiB of direct memory, taken from the stand's numbers (32 streams failed at 2 GiB, 16 passed). On
  small nodes this runs merges one at a time: the CI cluster cells have 1 GiB direct and 6 endpoints per query, so
  each node runs one merge at a time, and small aggregate merges also wait behind full scans. A finer budget, such
  as charging small-answer shapes less, can follow if the stand's throughput numbers call for it. Set
  `distributedCompletePeerStreams` to raise it per node.

- **Item 33, speed cells: copy refusals between tickets of one query (2026-11-05, core lane, decision needed).**
  With `endpointsPerServer > 1` on a small copy disk, the tickets of one partial query run in parallel on a node and
  each pins its copies; when their sum exceeds the room, the later tickets are refused RESOURCE_EXHAUSTED at once
  although the room comes back as soon as the earlier tickets end. Proposal: a copy that does not fit because other
  leases hold the room waits for a release (bounded) before it is refused - new setting
  `hdfsLocalCopyRoomWaitMillis`, default 30000 (0 = refuse at once, today's behaviour). This changes a default
  (refusal -> bounded wait), so it waits for the maintainer's OK; the core lane builds it next if agreed.
  *Update 2026-11-05 20:05Z (`f53b9709` .. `70ffac12`):* built with default 0 (today's behaviour), works in CI
  (speed cells exact, 0 refusals with the wait on); the question left is only whether the default becomes 30000 (a
  one-line change in `ConfigAdapter.hdfsLocalCopyRoomWaitMillis`). Note: a ticket can only wait while the client keeps
  reading the other endpoints; a client that reads endpoints strictly one after another would still time out.

- *(Answered 2026-11-05 by the maintainer in item 32: `hdfsLocalCopyMinFreeBytes` default -> min(1 GiB, 10 % of the
  copy disk); built in `580dbdfa`.)*

- **Item 31: plain names in several schemas (2026-11-04, core lane).** A plain name is resolved like DuckDB resolves
  it: through the `main.*` alias view, which exists only when exactly one schema has a table of that name. The Flight
  `SCHEMA` call header the Java client sends for its default schema is ignored by the server today, so `lineitem` with
  default schema `spread` fails ("Catalog Error") when `tpch.lineitem` also exists. Option: honour the header (or a
  session option) as the first schema to resolve plain names in - new optional behaviour, but it changes which table a
  plain name reads for clients that already send it. Should it be built, and on by default?

- **Item 30: complete (non-mergeable) answers and joins whose copies exceed `hdfsLocalCopyMaxBytes` (2026-11-03, core
  lane, decision needed).** Scans and mergeable aggregates are now processed in batches that fit the cache; a join or a
  non-mergeable `complete` answer (TPC-H joins, window functions, HAVING / LIMIT over groups) needs all its input at
  once, so today its copies are all held during the query (beyond the limit deleted when it ends) and the copy
  directory can grow to that query's input size. Options: (1) refuse such a query up front when its copies would
  exceed the limit, naming the files and the limit (disk never filled; the query fails); (2) a second bound
  `hdfsLocalCopyHardMaxBytes` (default e.g. 2x the cache or a share of the disk's free space): run while the
  copies fit it, refuse beyond it; (3) keep today's behaviour (bounded only by the disk) and document it. Core lane's
  suggestion: (2), with the free-space check at copy time so a query fails with a clear message instead of filling the
  disk. Until answered, the core lane continues with the remaining shapes that can be batched (other aggregates). *Update
  2026-11-03 night (336f9607):* the free-space check part of (2) is in (`hdfsLocalCopyMinFreeBytes`, default 1 GiB:
  such a query is refused before copying when its copies would leave less free on the copies' disk), so the disk is
  no longer filled; the question left is whether to refuse earlier (a hard bound below the free disk, or option 1).
  *2026-11-04:* item 30 closed with the free-disk guard as the bound (pre-release `server-1.0.0-d2313a9eb651`); an
  answer here would be a follow-up item.

- *(Fixed 2026-11-05 in `bbc8e7c1`: it recurred in Dev CI 42099508904; the test checked the planned node's load before the server's background claim moved it.)* **Flake seen 2026-11-03 (core lane):** `EndpointFailoverIntegrationTest.ticketPlannedForAnotherNodeGivesTheSameAnswerAndMovesItsLoad`
  failed once in Dev CI 41644812393 (load 1000, want 700); passed before and locally. Watch for a repeat (likely a
  load-reservation timing race); no decision needed unless it recurs.
- *(Answered 2026-11-03 13:15 by the maintainer: "reading non-local HDFS blocks under SASL" -> option 3, a local copy =
  item 30; option 1, a SASL-capable libhdfs3 in hadoopfs, stays long term.)*
- **service-cluster `hdfs-ha / loss` failed once on `00e3e896` (run 41614141178, seen by the orchestrator):** q18
  non-retryable during the NameNode failover, `Unable to get file info ... Operation category READ is not supported in
  state standby` (11 other cells pass; 413485ba passed). Passed again on 5122cea1 (41628772790), so likely a flake of
  the failover timing; watch for a repeat (lane 3 owns that workflow). No decision needed unless it recurs.
- **Item 27 stand rerun (2026-11-03, core lane).** CI cannot reproduce the stand's S3 x1 0.80 / export 0.73: on a runner
  ours (speed) was already 1.05 x1 / 0.90 x4 of upstream before the fix and 1.25 / 1.02 after it; the export shape there is
  client-bound. Please rerun the three-way scan x1 / x4 / ADBC export with `server-1.0.0-413485ba80fd` (speed). If export
  stays below upstream, say how the stand's export client writes (format, batch handling) so `scan-adbc.py` can match it.
  Note: under `speed`, rows of queries without ORDER BY now come in any order (`-DduckDbPreserveInsertionOrder=true`
  restores the file order).
- **Item 23 `speed` details (2026-10-29, core lane, FYI - all opt-in).** (1) The note says "a larger backpressure
  threshold (16 MiB)", but the effective default is 256 MiB (bundled `arrowflight.properties`); `speed` uses 16 MiB, as
  TUNING.md measured it necessary with 4 endpoints per node. (2) `duckDbMemoryLimit` under `speed` is 75 % of memory
  minus heap and direct (node-wide); balanced's shared formula would give 85 % minus both (capped at 80 %), so on big
  nodes `speed` is a little more conservative than plain `duckDbSharedDatabase=true`. (3) "Explicit" = `-D` or
  environment (or a plugin's `<ns>.properties`); a value in an `arrowflight.properties` on the class path loses to the
  profile. Say if any of these should change.

- **Subqueries under an authorization provider (2026-10-29, core lane, FYI - reversible).** The plugins lane's bypass
  fix (f411c13) refused every nested query under a provider; b3bbcce lets them back in with every table named from
  DuckDB's own parse (`QueryTables`, `json_serialize_sql`) and checked. Still refused there: table functions,
  `DESCRIBE`/`SHOW` sources, catalog-qualified names, names without a schema that are no CTE in scope. If the
  maintainer prefers the stricter refusal, revert b3bbcce (tests then expect INVALID_ARGUMENT again).

- **S3 screening setup (2026-10-29, core lane).** The "Bug first" S3 slowdown (9044653 vs 7562a5b, SF10 ADBC 1.10)
  does not reproduce with `tpch-perf.yml store=s3` (local rclone S3, Java Flight SQL client, 2 CPUs / 6 GB): head is
  1.57x faster, and dropping the per-connection `memory_limit` makes it as slow as 7562a5b. Which S3 server, network
  latency, container profile and server options does the screening use for its S3 runs (and does it pass any
  `duckDb*` override)? With those the workflow can replay it on the same runner.
  *2026-10-29 addendum:* the ADBC client (`client=adbc`) does not reproduce it either (run 40813188390: head 282.4 s,
  7562a5b 283.0 s, SF10, 2 CPUs / 6 GB). Is the screening's MinIO on another host or in another container on the same
  runner, and what are its CPU / memory limits? A MinIO sharing the server's 2 CPUs would make S3 reads compete with
  DuckDB for CPU, which none of these runs model.

- **Maintainer 2026-10-29, answer to "Item 22: one DuckDB scheduler": yes, build it as the opt-in
  `duckDbSharedDatabase` (default false)** *(step 1 built 2026-10-28, 4075216, see Log; a default change is still
  open)* - one shared database per node, connection-local TEMP views, per-query
  names, secrets/lockdown set once per node, node-wide `memory_limit`/`threads`. Required before any default change:
  tests for view isolation between concurrent sessions and users (incl. Ranger-filtered views), lockdown checks with the
  shared instance, identical TPC-H answers, a short security note in the Log (what an attacker could reach across
  sessions and why not). Steps small, one `package=true` pre-release per step; the screening measures 4/8-stream scans,
  small-query load and SF10 on it vs off. This is now the core lane's next code item.

- **Item 22: one DuckDB scheduler (2026-10-28, core lane).** Every worker connection is its own in-memory DuckDB with
  its own thread pool, so N parallel streams start N x `duckDbThreads` threads on the node (plain DuckDB JDBC on 2
  cores: 4 instances x 2 threads ~830 MB/s at 2.1-2.6 s CPU/GB, x 1 thread ~1270 MB/s at 1.5); upstream shares one
  database (S5), i.e. one pool sized to the cores. The opt-ins `duckDbThreadsUnderLoad`, `duckDbProducingStreams`
  and `flightZeroCopyWrites` only approximate that. S5 was rejected because our catalog views, secrets, temp
  directory and lockdown are per instance. A design that keeps the isolation: one shared database per node with
  per-connection `TEMP` views (connection-local in DuckDB) and per-query names for anything else, secrets and
  lockdown set once for the node, the spill cap global; `memory_limit` and `threads` become node-wide (simpler
  than 19b's per-connection split). It is a large change of security-relevant code (lockdown, secrets) and of the
  meaning of existing settings, so: build it as an opt-in (`duckDbSharedDatabase`, default false) behind its own
  tests (view isolation between concurrent sessions, lockdown checks, same answers), or leave item 22 to the
  screening's numbers of the existing opt-ins? Maintainer's call; nothing is built yet.

- **Item 19b expected connections (2026-10-28, core lane).** The default `memory_limit` divides the DuckDB budget by
  `duckDbMemoryConnections` = cores / threads (at least 2), i.e. the queries that fill the cores - not by the worker
  pool (32-64 threads), which would leave a single heavy query 1 GiB on most hosts. More concurrent heavy queries can
  still overcommit the budget (each is capped, the sum is not; still far below the old 80 % of RAM per instance).
  On the 2c/6g screening container (`-Xmx3g`, direct 2g) the budget is ~0.1 GiB, so every connection gets the 1 GiB
  floor (was 4.8 GiB); TUNING.md's stand round saw no speed change at `duckDbMemoryLimit=1GB` on SF10, but the
  screening should confirm. Options if it regresses: a floor of 2 GiB, or divide by the worker pool only above some
  host size. Maintainer's call on the divisor; `duckDbMemoryLimit=none` restores the old behaviour per deployment.

- **Quota tails (2026-10-28, core lane, for the screening/coordinator).** With `--cpus=2` the c8/c32 p95/p99 of small
  queries are dominated by CFS throttling (a query that crosses a throttled period waits ~45 ms), in every build; ratios
  of p95 between builds then mostly measure the stall, not the server. Proposal: the screening adds one pinned run
  (`--cpuset-cpus`) or reports p50 + q/s as the primary small-query numbers under quota. No server setting can remove
  the stall short of using less CPU per query. Maintainer's call; nothing changes in the server.

- **Read cache admission default (item 17 (e), 2026-10-28).** `cacheAdmission=reuse` (opt-in) keeps a block only
  on its second miss while it is among the last N not-kept names (N = cache blocks): scans larger than the cache stop
  churning it, but a repeated query hits from its third run instead of its second. If the screening shows SF10
  back near "off" with `reuse` and the small-query p95 win intact, should `reuse` become the default (an existing
  opt-in feature's behaviour, hence the question)?

- **S3 thread default (2026-10-28, cloud session).** The fix keeps >= 4 DuckDB threads on S3/lakeFS data
  directories (maintainer's suggestion). Decided by the data directory's scheme only: catalogs whose tables are on
  S3 behind a local/HDFS data directory (Iceberg REST/Hive on S3) keep cores / 4 - set `duckDbThreads=4` there, or
  should the default look at the catalogs' stores too? Local in-process run (CPU-saturated by the fake S3 and the
  clients) showed c32 q/s -18 % at 4 vs 2 threads while c1/c8 p95 improved; the screening's numbers decide whether
  `duckDbThreadsUnderLoad` should become the S3 answer for c32.

- **Item 21 (d): what is left per small query is DuckDB (2026-10-28).** Measured locally (2 CPUs, the perf test's
  point lookup / filtered count over 4 local Parquet files): plain DuckDB JDBC on one connection, new text each
  time, costs ~3.5-4 ms CPU per query with Arrow export (prepare ~0.5 of it); ours costs ~4.5 ms in the Flight
  executor threads (that DuckDB work + ~0.5 ms describing the new text over the empty views) + ~0.4 ms gRPC/netty.
  JFR: no Java hot spot left in our code (sampled frames outside DuckDB are scattered, < 5 % in total). Not
  helping: `parquet_metadata_cache` for local files, Arrow batch size, profiling/progress settings. Remaining
  levers, each needing a decision: (1) `duckDbThreads=1` on small-query nodes (question (b) above; at c1 the
  second DuckDB thread doubles the CPU per query: ~15 vs ~6 ms); (2) clients sending plain statements
  (GetFlightInfo + DoGet) instead of prepare/execute/close: +10-15 % q/s at c8/c32, a client-side change
  (patched JDBC driver / ADBC usage), not a server one; (3) skipping the describe run for texts whose schema
  DuckDB's prepare already gives (scalar types only) - saves ~0.3 ms (~5 %) but the Arrow schema then comes from
  our own type mapping instead of DuckDB's export, a wire-visible risk; recommendation: not worth it. If the
  screening still shows a gap after (1), the gap is DuckDB per-query cost on its runner, not our server path.

- **Item 21 (b): DuckDB threads under load (2026-10-28).** On 2 CPUs with 8-32 small queries at once, `duckDbThreads=1`
  instead of the default 2 saves ~1.4 ms CPU per query (+9 % q/s at c8, local; heavy single queries lose their second
  thread). Changing the thread count per query when more queries run than cores is not possible today: every
  session sets `lock_configuration = true` after its setup, and `SET threads` is refused after that. Options: (1)
  leave it, document `duckDbThreads=1` for small-query nodes; (2) a 1-core default floor for <= 2 cores (default
  change); (3) open a second, 1-thread connection per worker for use under load (memory: one more DuckDB per
  worker). Recommendation: (1) now, and let the screening repo measure `-DduckDbThreads=1` on the pre-release.
  *2026-10-28:* option (3) built as an opt-in for item 22 (`duckDbThreadsUnderLoad`, default 0 = off; no default
  changed). The question left is only whether to turn it on by default (e.g. 1 on nodes with <= 4 cores) once the
  screening / stand numbers are in.
  *2026-10-28 evening:* more pressing since the 19b floor: a 2-core node now runs 4 threads per query, and locally
  (2 cores) that is ~25 % fewer small-query q/s at c8/c32 than 1 thread; `duckDbThreadsUnderLoad=1` (after the
  936b2d7 fix) recovers all of it (c8 144 -> 173, c32 156 -> 211) while a lone query keeps 4. Proposal: default
  `duckDbThreadsUnderLoad=1` when cores <= 4 (else 0) - a default change, so waiting for the maintainer; the
  screening's numbers on the pre-release would confirm it.

- **Maintainer 2026-10-28, answers for item 18:** (1) identity: option (b) - an internal call signed with the ticket
  secret carrying the user name, accepted only from live cluster members' addresses and only when
  `distributedComplete=true` (default false); document that the ticket secret then allows impersonation and must be
  protected like a keytab. (2) yes, reuse the server's TLS settings and trust store for node-to-node calls. (3) yes:
  peer failure before the first batch -> fall back to the single-node path; after the first batch -> fail the query.
- **Maintainer 2026-10-28, item 17 follow-ups:** (1) production local disk is unknown - build the disk tier as an
  opt-in (path + size cap). (2) keep `cacheCheckSeconds=10` as the default and document it.


- **Item 18: node-to-node calls for distributed complete mode (2026-10-27).** The merge is ready (step 1); what is
  left needs a server to call its peers, which it never does today (only clients call nodes). The planning node
  would plan the query in parts as in partial mode, read each part with a Flight DoGet from its node (its own parts
  locally), merge in DuckDB and stream the complete answer. Questions: (1) identity on the peer: with Ranger
  authorization every peer must check the *client's* user. Options: (a) forward the client's bearer token / basic
  credentials as received (no Kerberos: a service ticket cannot be forwarded without delegation); (b) a cluster-
  internal call signed with the existing ticket secret, carrying the user name, which the peer trusts and authorizes
  as that user (works for every auth provider; makes the ticket secret a credential for any user - a leak of it
  then means full impersonation, today it means forged tickets); (c) only for `AllowAllAuthorization` setups.
  Proposal: (b), off unless `distributedComplete=true`, peers accept it only from live cluster members' addresses.
  (2) TLS between nodes: reuse the server's own TLS settings and trust store for the internal client - ok?
  (3) a peer failure mid-stream after the first batch fails the query (as today for a lost node), before the first
  batch the planning node falls back to the single-node path - ok?

- **S3 read cache follow-ups (item 17, 2026-10-27).** Step 1 is on the heap (bounded at half of `-Xmx`). (1) Is a
  local disk with a size cap available on the production hosts for a second, larger tier (the original proposal)?
  (2) Default `cacheCheckSeconds=10`: a file rewritten in place under the same key may be answered in its old version
  (never mixed) for up to that long while the cache is on; lake tables (Iceberg, lakeFS, Hive) never rewrite keys,
  plain S3 directories might. Keep 10, or 0 (a HEAD per GET: saves bandwidth, not round trips)?

- **Maintainer 2026-10-27: option (A) chosen** for the S3 read cache below (node-wide byte-bounded range cache in the s3 plugin behind a 127.0.0.1-only loopback endpoint with a per-process token; note the security review in the Log). Do it as the next part of item 17.
- **S3 read cache with a memory bound (item 17, 2026-10-27).** The stand measured DuckDB's external file cache ~40x
  faster for repeated S3 reads but it OOM-killed the server: DuckDB 1.5.6 has no size setting for it, it lives in each
  connection's buffer pool (one DuckDB per worker thread), so the only bound is `duckDbMemoryLimit` x live connections.
  The read pattern itself is already lean (item 17 (v)), so the remaining gain is caching data. Options:
  (A) a node-wide range cache in the s3 plugin: DuckDB reads `s3://` through a loopback HTTP endpoint of the plugin
  that answers GETs from a byte-bounded LRU (memory, or local disk with a size cap) keyed by bucket/key/ETag/range and
  forwards misses to S3 with the plugin's own signed client; one cache for all DuckDB instances, bound in bytes,
  invalidated by the listing's ETag/mtime. Costs: a hop and a copy per miss, credentials stay in Java (DuckDB would
  send unsigned requests to the loopback port, so the port needs a per-process token header and must bind
  127.0.0.1 only - security review), more code (~1-2 sessions). (B) the community `cache_httpfs` extension (in-memory /
  on-disk block cache with a size cap below httpfs): needs a build for 1.5.6 in `ci-assets`, a community
  extension under our startup lockdown, and its cache is per DuckDB instance unless on disk. (C) keep it off and
  document `duckDbExternalFileCache=true` only with a `duckDbMemoryLimit` x `maxConnections` that fits the host.
  Proposal: (A) with a local-disk cache, opt-in setting first (`arrowflight.s3.cacheBytes`, default 0 = off). Which
  one, and is a local disk for it available on the production hosts?

- ~~**S3 connection churn (item 0g, 2026-10-26).**~~ Resolved 2026-10-27 without a new mechanism: DuckDB 1.5.6 httpfs has
  `httpfs_connection_caching`; on by default through `arrowflight.s3.connectionCaching` (stage 2 item 0g approval), off
  restores the old behaviour. Original text: DuckDB's httpfs opens a new TCP connection for about every S3
  range read at 2+ threads (per-file-handle client cache, a new handle per row group and thread); each closed one
  holds a local port 60 s. Today: startup WARN + documented host workaround (`tcp_tw_reuse=1`, wider port range).
  Options needing your call: (1) turn `duckDbExternalFileCache` on by default for S3 data stores only (repeated
  reads need no connection; costs up to `duckDbMemoryLimit` of cache per live connection — the reason it is off);
  (2) an in-process HTTP forward proxy with pooled keep-alive connections for DuckDB's S3 reads (`http_proxy`,
  plain-HTTP endpoints only; HTTPS would tunnel 1:1 and gain nothing; touches the lockdown); (3) a pooled client
  in httpfs itself (upstream DuckDB, or our own build like hadoopfs). Recommendation: decide after the stand rerun
  with `tcp_tw_reuse=1`; if that is clean, keep (0) and document it as a deployment requirement.

- **(2026-10-26, item 0d follow-up) Faster detection of a crashed member?** With kill -9 / host gone, every
  Hazelcast map operation touching the dead member's partitions (heartbeat puts, getAll, ticket reservations)
  waits until the member is dropped: `hazelcast.max.no.heartbeat.seconds=10` (our default). Measured in one JVM
  with an iptables DROP: first plan 10.4 s, then ~10 ms. Side effect seen: a survivor's own heartbeat put can block
  as long, so other nodes briefly drop that live node as stale (back within 3 s; no wrong answers). Options: lower
  it to 5 s (risk: members dropped on GC pauses / busy runners), or plan from a local cluster snapshot refreshed by
  the heartbeat thread. Both change existing behaviour — maintainer's call. (2026-10-27: this is also 3-node S3 finding (c); only a
  vanished address waits — a refused port is detected in < 1 s. A deployment can already set
  `-Dhazelcast.max.no.heartbeat.seconds` on every node, now documented in START-NOTES.)

- **Item 9 (per-user identity): design proposal 2026-10-26 — please answer the questions at the end.** Today the
  embedded Ranger gate (`FLIGHT_AUTHORIZATION_PROVIDER=ranger`, service type `arrowflight`, schema/table policies)
  already decides per Flight peer identity on every call that names data (GetFlightInfo, DoGet re-check of the
  ticket's query, catalog listings, `arrowflight.table_statistics`). The gap: when the Flight client is a shared
  service (Trino coordinator + workers, StarRocks BEs, a gateway) the peer identity is that service's principal,
  so every end user gets the service's rights; and storage (HDFS, HMS) is always read as the server principal, so
  the cluster's own Ranger HDFS/Hive policies see only the server. Proposal in three phases, each opt-in and off
  by default (no change for existing deployments):
  - **A. Trusted-proxy impersonation (server only).** New settings `FLIGHT_IMPERSONATION_PROXIES=<principal or
    short name>,...` and optional `FLIGHT_IMPERSONATION_USERS` / `FLIGHT_IMPERSONATION_GROUPS` (allow lists, same
    idea as Hadoop's `hadoop.proxyuser.<svc>.users/groups`). A call may carry `x-flight-effective-user: <name>`;
    when the authenticated peer is a listed proxy and the target user/group is allowed, the effective user becomes
    the call's identity — implemented as a wrapper around the configured `CallHeaderAuthenticator`, so every
    existing `peerIdentity()` check uses it without further changes. The header from a non-proxy, or for a user
    outside the allow list, is rejected (`PERMISSION_DENIED`), never silently ignored. Ranger audit records the
    effective user and names the proxy in the request data; the server log line too. Partial mode: DoGet already
    re-checks with the caller's identity, so the connector's workers must send the same header on each endpoint
    call (connector work, for the coordinator); tickets stay unchanged (alternative: bind the effective user into
    the signed ticket — ticket format change, not proposed). Requires an identity-establishing provider (Kerberos
    or B); the static bearer token (identity `token`) cannot be a proxy, `FlightSecurity` already enforces that.
  - **B. JWT authentication provider** `FLIGHT_AUTH_PROVIDER=jwt` (TLS required): verifies signed JWTs (JWKS URL
    or public key file, required issuer and audience, clock skew limit, configurable user claim — `sub` or
    `preferred_username`); identity = that claim. Fits clients where users log in through OAuth2/OIDC and the
    client forwards the user's token (Trino with OAuth2 can pass it through); then no impersonation is needed.
    Library: nimbus-jose-jwt (already in the dependency tree through hadoop-auth) as a direct dependency at a
    current version. Session tokens of the Kerberos provider are unaffected.
  - **C. Storage-level identity (bigger, separate decision).** Read HDFS and query HMS as the effective user via
    Hadoop proxy users: the Java side (listing, footers, statistics) under `UserGroupInformation.createProxyUser
    (user, login).doAs`, the HMS client with `set_ugi` / SASL proxy; needs `hadoop.proxyuser.<server>.hosts/users`
    on the cluster. The hard part is DuckDB's hadoopfs reads: one DuckDB instance per worker thread with one
    libhdfs3 connection cache, so per-user reads need per-user connections (or an effective-user setting per
    query) — whether libhdfs3 supports a proxy user over Kerberos is unverified; plus every server cache (listing,
    footer, statistics, external file cache) must be keyed by user or filled only after the user's own check.
    Only worth it if the cluster's Ranger HDFS/Hive policies must be the single source of truth.
  Questions: (1) Which clients reach production and how do their users authenticate to them (Trino with
  Kerberos/LDAP/OAuth2, StarRocks, BI tools)? That picks A, B or both. (2) Is the embedded `arrowflight` Ranger
  service (schema/table policies on the server) enough, or must the cluster's HDFS/Hive Ranger policies decide per
  user (phase C)? (3) Header name `x-flight-effective-user` and reject-on-misuse OK? Proposal: implement A first
  (one session, plus connector header forwarding), B if (1) shows OAuth2/OIDC, C only on explicit request.

- Production versions (maintainer, 2026-10-25) vs our client side, not yet checked: the libs set carries the
  ZooKeeper 3.8.6 client (Hadoop 3.5.0's; talks to a 3.9.2 ensemble, SASL client code is the same line) and
  hadoop-client 3.5.0 against a Hadoop 3.1.3 cluster (HDFS RPC and SASL are wire-compatible across 3.x, but
  e.g. the 3.5 client's defaults — `dfs.client.*` timeouts, observer reads off — should be confirmed on the
  stand); the embedded Ranger evaluator is ranger-plugins-common 2.8.0 against a Ranger 2.4.0 admin (policy
  download REST). Should the libs set follow the cluster (ZooKeeper 3.9.x, or Hadoop 3.3.x client), or stay on
  Hadoop 3.5.0 unless the stand shows a problem? Proposal: stay, and test HA failover + Kerberos on the stand
  with release `server-1.0.0-c3b276054cc3` first.

- **Item 3 (Iceberg time travel): ANSWERED 2026-10-25 — yes, implement the proposed `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF` clause.** (proposal 2026-10-25:) Recommended: the
  SQL clause Trino and Spark use, after a catalog table name: `FROM ns.t FOR VERSION AS OF
  8213491011553364004` (snapshot ID) and `FOR TIMESTAMP AS OF TIMESTAMP '2026-10-01 00:00:00 UTC'`
  (latest snapshot committed at or before; a time zone is required, no server-local time). The
  server's parser takes the clause out before DuckDB and pins that snapshot for the query exactly as
  it pins the current one; tickets already carry the snapshot ID, so no ticket or header change, and
  partial mode works the same. An unknown snapshot ID or a time before the first snapshot is an
  error, never the current snapshot; data directory and Hive tables refuse the clause. Alternatives:
  (a) a `t@<snapshot>` name form (no grammar for clients, but clashes with quoting and Trino's Iceberg
  connector dropped it), (b) a session header such as `x-flight-iceberg-snapshot` (new header, one
  table per query). For the coordinator: the Trino plugin / StarRocks connector would have to
  forward the clause (or their own time-travel syntax translated to it). OK to implement the clause?

- Upstream's `.github/workflows/ci.yml` now runs only on manual dispatch (it ran on every push and Dependabot PR,
  failed, and doubled the minutes; dev-ci.yml covers the same checks). Revert the `on:` block if you want it back.
- Dependabot PRs (#4..#7 on this repo) no longer get CI. Close them or fold the bumps into item 1b?
- `duckDbMaxTempSize` (new, UPSTREAM-SYNC S3) is unset by default = DuckDB's cap of 90 % of free disk for every
  connection. Upstream defaults to 20GiB per server; ours is per connection. Set it on the stand (spill disk /
  expected concurrent connections), or want a default?
- `duckDbMemoryLimit` / `duckDbThreads` apply per DuckDB connection (one in-memory instance per worker thread), so a
  node can use limit × live connections (upstream hit an OOM kill this way and switched to one shared database,
  f5f11b3). We keep per-connection instances because catalog views are per connection; options: (a) document it and
  size the limit as node budget / expected concurrent connections, (b) per-query view names so a shared database becomes safe (bigger
  change). Which one?
- UPSTREAM-SYNC S4 on the stand: measure TPC-H SF10 (JDBC and Trino) with `DUCKDB_PRESERVE_INSERTION_ORDER=false`
  and `DUCKDB_STREAMING_BUFFER_SIZE=64MiB` (each alone and both) against the defaults. If they win, should they
  become the defaults? (The order audit found nothing relying on row order without ORDER BY; clients that read
  a plain `SELECT` in file order would see a different order.)
- GitHub Pages: the Actions list shows a `pages build and deployment` run on branch `gh-pages`
  (2026-10-24 18:50 UTC, success); no `gh-pages` branch exists now. CLAUDE.md wants no website: please
  check Settings → Pages is off (sessions cannot change repo settings).
- UPSTREAM-SYNC S6 on the stand: measure TPC-H SF10 partial mode (Trino, StarRocks) with
  `FLIGHT_ENDPOINTS_PER_SERVER=2` and `4` against 1. DuckDB already uses `duckDbThreads` per
  endpoint, and each extra endpoint takes another DuckDB connection (memory limit per connection), so
  a win is expected only where one client stream is the bottleneck. Keep default 1 unless it wins?
- For the coordinator (client repos): the server now answers `arrowflight.table_statistics`
  (README "Table statistics action"; upstream's StarRocks fork patch and `TableStats` parse it
  unchanged). Our Trino plugin / StarRocks connector could feed row counts and column bounds to their
  optimizers from it; `ndv` is always null so far. Want the background NDV estimate (upstream runs
  `approx_count_distinct` per column once per file set; costs a full column scan per table)?
- UPSTREAM-SYNC S10 on the stand (MinIO): compare listing + footer time of a 1000+ object data
  directory and SF10 lineitem through our S3 plugin vs upstream's s3a reader (9f66812) to find any
  win worth porting into our plugin (page size, footer read size). Cloud sessions have no MinIO.
- UPSTREAM-SYNC P3 on the stand (Spark, TPC-H SF10 with `FlightSessionCatalog`): run Q2/Q3/Q5/Q7
  with the read option `statistics.filterSelectivity=true` vs default and check the plans switch to
  broadcast joins without driver/executor memory trouble. If it wins, make it the default? (It is a
  heuristic, no column statistics; P4 cost gate decided after this.)
- UPSTREAM-SYNC S11 (Flight batch compression, LZ4/ZSTD IPC buffers) deferred: upstream's own benchmark was
  negative (LZ4) or mixed (ZSTD), it helps only on slow links, and every client must then decode compressed buffers.
  Is there a slow link (WAN client, cross-site StarRocks) that wants it? If so it becomes an opt-in setting.
- **(2026-10-26, 3-node S3 finding (b)) Reservation TTL of unread endpoints.** `CancelFlightInfo` now releases a
  plan's node-load reservations at once (additive). A client that drops a plan without cancelling still holds
  them 10 min (tickets carry no expiry). Options: (1) connectors (Trino plugin, StarRocks connector) send
  `CancelFlightInfo` when a query is abandoned / finished early (LIMIT) — for the coordinator; (2) a shorter
  reservation TTL (e.g. 2 min, or a new setting with the 10 min default kept); (3) both. Proposal: (1) plus an
  opt-in setting. Which? *2026-10-28 (core lane): the opt-in part is done (additive, default unchanged):
  `flightLoadReservationSeconds` (default 600, see Log); (1) stays with the coordinator, and a shorter default is
  still your call.*
- The stand findings (a)–(c) in Next steps (S3 outage read latency, unread plans keeping node load
  reservations up to 10 min, slow first plan after B5 on S3) are not numbered, so sessions keep going down the
  numbered list (1b next). Want one of them taken before 1b's remaining groups? (b) skews endpoint placement
  for ~5 min; none gives wrong results.
- Hazelcast phone-home is on: a started node tries to reach `phonehome.hazelcast.com` (version, cluster size;
  seen 2026-10-25 from the cloud sandbox, where the proxy refused it). Nothing in the config sets
  `hazelcast.phone.home.enabled=false`. Turn it off by default (no client-visible change)? Until then the stand
  can pass `-Dhazelcast.phone.home.enabled=false` or `HZ_PHONE_HOME_ENABLED=false`.
- Item 5 (config precedence, done 2026-10-25) changes which value wins when a setting is set twice:
  environment variables now beat `arrowflight.properties` (both the bundled one and one an operator puts on
  the class path) and `etc/plugins/<ns>.properties`. Before upgrading the stand/production, check the
  service environment for leftover variables that used to be ignored (most visible: `FLIGHT_RESULT_MODE`,
  `FLIGHT_ENDPOINT_BACKUP_LOCATIONS`, `FLIGHT_METRICS_ENABLED`, `DUCKDB_LOCKDOWN`). No wire change by itself.
- Upstream wire extensions (UPSTREAM-SYNC S7 `decimalWire=narrow`, S8 runtime IN/bloom filters in the ticket): want
  them (opt-in) for our StarRocks/Trino connectors? Both change what clients see/send; for the coordinator: upstream's
  StarRocks fork pushes runtime filters and partial aggregates (SUM cast to DOUBLE because integer SUM streams as
  DECIMAL(38,0)) to the server.

## Log

- 2026-10-23 (maintainer's local coordinator): repo created from local integration-3 (e9ef57b); heavy upstream
  workflows disabled; CI assets uploaded.
- 2026-10-23 (cloud session): item 1 CI done. `dev-ci.yml` added; first run green on c4ca0bf (run 39990624546: build
  5 min, server 642 tests / 2 skipped, client-core 149, spark 162, starrocks 7). Fixes needed for green:
  `SparkJoinIntegrationTest` moved from flight-server (no `flight` data source on its classpath, it always failed)
  to flight-spark; Hive tests need a UTF-8 JVM locale (set in the workflow). Package dispatch run 39991672183 did
  not reach the package job: `HiveCatalogTest.anOutageIsAnErrorNotAnEmptyAnswer` failed once (`schemas()` after the
  metastore proxy closed did not throw); 10 local runs pass. The test proxy had a race (a connection accepted while
  `close()` ran stayed open), fixed in HmsFixture (96b878a); root cause not confirmed: if that test fails again,
  root-cause it before other work. Package dispatch run 39993691816 on 96b878a green (build 5 min + package 3 min):
  pre-release `server-1.0.0-96b878a93be8` (linux jar 133 MB, plugins tar 40 MB, START-NOTES.md, SHA256SUMS).
- 2026-10-23 (cloud session): item 0 started. Triage of upstream's server-side work written to
  `docs/dev/UPSTREAM-SYNC.md` (S1..S12, T1..T2, decisions per row). Ported S1: `main` exits with status 1 when the
  start fails before serving or throws an `Error` (regression tests in `HadoopArrowFlightServerUnitTest`); CI run
  40005871418 on 379f72f green. S5 (shared DuckDB database) rejected as-is, question added to Open questions.
- 2026-10-23 (cloud session): item 0, UPSTREAM-SYNC S3 ported: setting `duckDbMaxTempSize` /
  `DUCKDB_MAX_TEMP_SIZE` sets `max_temp_directory_size` on every DuckDB connection (validated as a size, refused as a
  plugin setting, default unset). Tests in `DuckDbAdapterTest`, `ConfigAdapterTest`, `DuckDbSetupValidatorTest`.
  CI run 40022303101 on 2dae6ce green (~8 min).
- 2026-10-23 (cloud session): item 0, UPSTREAM-SYNC S4 ported as opt-in settings `duckDbPreserveInsertionOrder`
  (default true, strict true/false) and `duckDbStreamingBufferSize` (default unset), per connection, refused as
  plugin settings; tests in `ConfigAdapterTest`, `DuckDbAdapterTest`, `DuckDbSetupValidatorTest`. Order audit:
  CI runs 40036505609 / 40037380505 on branch `claude/s4-order-audit` (both settings forced on, audit only, not
  merged) failed only the 3 tests that assert the defaults / golden SET lines (server 649, client-core 149, spark
  162, starrocks 7, plugins green); EXPLAIN on DuckDB 1.4.5 shows the equality-delete LIMIT barrier still keeps
  filters above the scan. CI run 40037403277 on e984ff5 green.
- 2026-10-24 (cloud session): item 0, UPSTREAM-SYNC S6 ported as opt-in `endpointsPerServer` /
  `FLIGHT_ENDPOINTS_PER_SERVER` (default 1; below 1 refused): partial results split each node's files
  into up to N endpoints of similar size, each with its own backups and load accounting; queries
  with a single-node feature (OFFSET, HAVING, DISTINCT aggregates) and joins never split (upstream
  split them on a one-node cluster: wrong answers). Tests in `QueryPlannerTest`, `ConfigAdapterTest`.
  Commit 930e6db. Dev CI run 40046662476 could not start (2 attempts, no runner, see Open questions);
  full local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services`
  green instead (server 649 / 9 skipped — Iceberg ITs need the ci-assets extensions — client-core 149,
  spark 162, starrocks 7, plugins green).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40055199702 on 7d4cebe: failed
  in 2 s, no runner). Item 0, UPSTREAM-SYNC S9 ported as Flight action `arrowflight.table_statistics`
  (`TableStatisticsService`: footer row count, bounds, nulls, sizes for data-directory tables through
  the DataStore; catalog snapshot rows/size, upper bound with delete files; refused on a multi-node
  local-disk cluster; no NDV yet); T1 rejected in favour of it. Tests `TableStatisticsServiceTest`
  (vs DuckDB over the same files), `FlightSqlProducerTest.tableStatistics*`. Commit 89c9b95. Full local
  `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server
  660 / 9 skipped, client-core 149, spark 162, starrocks 7, plugins green).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40063344609 on 6bbc09b: 5 s,
  no runner). Item 0: UPSTREAM-SYNC S10 rejected as-is (upstream turns the file lockdown off for S3
  data dirs; speed comparison needs MinIO, moved to the stand), T2 ported: `flight-client-core` pool
  identity now hashes every client setting (a `crtVerify=false` client was reused for a verifying
  configuration, likewise trust store / routing / retries / timeout / allocation limit), schema and
  routing headers go with every call and the Kerberos refresh. Tests `ClientHeadersTest` (in-process
  Flight server), `ClientRetryTest.connectionIdentity*` (fail on the old code). Full local `clean
  verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 660 / 9
  skipped, client-core 154, spark 162, starrocks 7, plugins green).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40071167062 on fd6fb30: 5 s, no
  runner). Item 0, perf branch rows P1..P4 in UPSTREAM-SYNC: Q6/Q17 aggregate fixes (88c0a16) ours
  already, 49a5a5c benchmark-only, 482d24b ported to `flight-spark` (pushed global aggregate reports
  1 row; filter selectivity scaling behind read option `statistics.filterSelectivity`, default off;
  NOT of an unknown predicate keeps every row, upstream estimated 0), 7cf1544 deferred to the stand.
  Tests `ScanSelectivityTest`, `TableTest.estimates*`. Full local `clean verify checkstyle:check
  spotbugs:check -DexcludedGroups=perf,real-services` green on d264273 (server
  660 / 9 skipped, client-core 154, spark 173, starrocks 7, plugins green).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40079012105 on ce71eec and push
  run 40080400054 on d8237a1: 4 s each, no runner). Item 0: S11 (batch compression) deferred (Open
  questions); S12 ported and widened, closing Next step 6: query texts over 256 Ki chars stay out of
  the parse cache, the result-schema cache and the per-thread statement cache (which was already an
  LRU of `duckDbStatementCacheSize`); one uncached statement slot per thread; counters
  `arrowflight_query_cache_oversize_total` / `arrowflight_query_cache_evictions_total{cache}`. Tests
  in `ParquetQueryParserUnitTest`, `DuckDbAdapterTest`, `ExecutionServiceTest`, `MetricsServiceTest`.
  Commit d8237a1. Full local `clean verify checkstyle:check spotbugs:check
  -DexcludedGroups=perf,real-services` green (server 665 / 9 skipped, client-core 154, spark 173,
  starrocks 7, plugins green). Note: `spotbugs-exclude.xml` still matches the old package
  `net.surpin` (stale, harmless).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40086887735 on fb6e840: 3 s, no
  runner). Item 1b, first group (server): Hazelcast 5.6.0 → 5.7.0, Netty 4.2.9 → 4.2.19 under
  `netty-bom`, `netty-all` replaced by codec-http2 + handler-proxy + epoll (x86-64/ARM64); netty-all
  excluded from the provided Hadoop and test Spark deps, Spark's kqueue natives kept out of the jar
  (the BOM manages native modules to runtime scope). Shaded jar checked: no Redis/HAProxy/SMTP/STOMP/
  MQTT/XML/HTTP3/OCSP/DNS/kqueue/io_uring classes. `flight-spark` needed the same BOM (its tests failed
  with `NoSuchMethodError` in the epoll transport on mixed 4.1/4.2 modules). README: Hazelcast port
  must stay private. Test `DependencyFloorTest` (one Netty version >= 4.2.17, unused codecs absent,
  Hazelcast >= 5.7.0). Full local `clean verify checkstyle:check spotbugs:check
  -DexcludedGroups=perf,real-services` green (server 669 / 9 skipped, client-core 154, spark 173,
  starrocks 7, plugins green). Commit 69d50f8; its push run 40088691573 also failed in 3 s, no runner.
  Stand: run the 3-node kill tests once with this jar and
  restart all nodes together (no rolling upgrade 5.6 → 5.7 in Hazelcast open source).
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40094973520 on 1445f68: 3 s, no
  runner). Item 1b, client group: `flight-client-core` and `flight-starrocks` import `netty-bom` 4.2.19
  (they ran Arrow's 4.2.9 mixed with grpc-netty's 4.1.130 HTTP/2/http/socks/proxy/unix-common;
  tcnative 2.0.74 → 2.0.84); client-core's provided hadoop-client/hadoop-hdfs exclude `netty-all`
  (under the BOM its natives and codecs would become runtime deps of the connectors). Runtime
  classpath diff vs main: only the Netty versions change (+ codec-compression, − the 4.1 codec jar).
  `NettyFloorTest` in both modules (fails on the old poms). Full local `clean verify checkstyle:check
  spotbugs:check -DexcludedGroups=perf,real-services` green (server 669 / 9 skipped, client-core 156,
  spark 173, starrocks 9, plugins green). Commit d59b974; push run 40095535435 failed in 3 s, no runner.
- 2026-10-24 (cloud session): Dev CI still cannot start (dispatch run 40112719429 on e6ff83b: 3 s, no
  runner). Item 1b, Jackson group (commit fbb2aca): 2.15.3 (mixed with Arrow's 2.21.0 jsr310, Ranger's 2.17.2 JAX-RS)
  → one 2.21.8 under `jackson-bom` in flight-server, client-core, spark, starrocks (2.21 = Arrow 19's line;
  the BOM also lifts the Scala module of the test Spark, so the Spark tests run on it). The Spark connector's
  shaded jar relocates `com.fasterxml.jackson` to `pro.surpin.data.arrowflight.shaded.jackson` (checked: no
  class in the jar references the unrelocated package; service files relocated). Iceberg plugin bundles
  2.22.3 (Iceberg 1.12 brought 2.22.2). Floor tests `DependencyFloorTest.jackson*` and `JacksonFloorTest`
  (client-core, spark, starrocks, iceberg; the StarRocks and Iceberg ones fail on the old poms).
  `PluginLoadingTest` now expects the server's 2.21.8. Full local `clean verify checkstyle:check
  spotbugs:check -DexcludedGroups=perf,real-services` green (server 670 / 9 skipped, client-core 158,
  spark 175, starrocks 11, plugins green).
- 2026-10-24 (cloud session): Dev CI runs again (the Actions history restarted with the public repo;
  the earlier "cannot start" question is closed). Dispatch run 40139808951 on f354d38 was cancelled by
  the newer push run. Item 0a: hadoopfs DataNode timeout defaults 5000 / 15000 → 3000 / 10000
  (`AppConfig`, `arrowflight.properties`, startup warning hint, CHANGELOG; golden setup SQL and
  `ConfigAdapterTest` updated, their override cases moved to 4000 so they still differ from the default).
  Commit 732e238: push run 40140133221 green (build 6 min) — first CI run covering 89c9b95..fbb2aca too.
  Full local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green
  (server 670 / 9 skipped, client-core 158, spark 175, starrocks 11, plugins green). Note: `./mvnw` got
  HTTP 429 from Maven Central for the Maven 3.10.0 download; `/opt/maven` 3.9.11 works.
- 2026-10-25 (cloud session): item 1b, Parquet read path group (commit 6314b72): server Parquet 1.13.1 →
  1.18.1 (`parquet.version`), which brings aircompressor 0.21 → 2.0.3 and snappy-java 1.1.8.3 → 1.1.10.8
  (zstd-jni 1.5.0-1 → 1.5.7-15); the server only reads footers/statistics with it, data pages stay DuckDB's.
  Spark keeps its provided Parquet 1.13.1; plugins unaffected (Iceberg already on aircompressor 2.0.3).
  `DependencyFloorTest.parquetCodecsAreAtTheFloor` (fails on the old pom). Full local `clean verify
  checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 671 / 9 skipped,
  client-core 158, spark 175, starrocks 11, plugins green); push run 40148323187 green (6 min). Next: libthrift.
- 2026-10-25 (cloud session): item 1b, Hive plugin group (commit cf060fe): libthrift 0.9.3 → 0.24.0 for the
  metastore client (`TSocket` with a `TConfiguration` capping responses at 1 GiB like Hive 4 — libthrift's
  default 100 MB would refuse large partition lists; frames 16 MB as before; the read budget resets on every
  flush, so pooled connections do not run into it); `TFramedTransport` moved to `transport.layered`. Hive 3.1.3's
  generated classes and libfb303 0.9.3 run unchanged on it. The Hive 3.1.3 metastore server fails on libthrift
  0.14+ (`TFramedTransport$Factory` gone), so the test metastore now runs on 0.9.3 in a child-first class loader
  over target/fixture-libs in the plugin's tests too (`IsolatedHms`; the server's `HiveTestTables` already did):
  the tests are a new client against an old server. New tests in `HiveCatalogTest`: framed transport through a
  framing proxy (same snapshot as unframed), libthrift floor >= 0.24 and the 1 GiB cap, fixture on 0.9.3. Full
  local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 671 / 9
  skipped, client-core 158, spark 175, starrocks 11, hive 11, plugins green); push run 40156159318 green.
  Next: the runtime libs set (1b's last group).
- 2026-10-25 (cloud session): item 1b, runtime libs set (commit 4eaab05). Finding: the shaded jar never carried
  Hadoop (`provided`, "comes from the deployment"), so `java -jar` (README Quick Start, START-NOTES) failed with
  `NoClassDefFoundError: org/apache/hadoop/conf/Configuration`; the stand ran on its stale libs dir. The build now
  copies the provided closure (mediated against the jar's libraries: 58 jars, 42 MB, Hadoop 3.5.0, Jetty 9.4.58,
  no ZooKeeper / Netty 3 / log4j / BouncyCastle / second Netty-Jackson-protobuf) to `flight-server/target/libs`;
  the `package` dispatch publishes `flight-server-libs-<version>-<sha>.tar.zst` (`libs/` + DEPENDENCIES.txt +
  SHA256SUMS). New `LibsSetTest` (floors, one version per jar, child-JVM start on server classpath + libs
  reading Parquet, and a start without libs that must fail). README / START-NOTES start with
  `java -cp '<jar>:libs/*'`; START-NOTES' layout also fixed (`../plugins` beside the jar). Found on the way: the
  bundled properties shadow `-Darrowflight.*` too (added to item 5), Hazelcast phone-home is on (Open questions).
  Full local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 675
  / 9 skipped, client-core 158, spark 175, starrocks 11, hive 11, plugins green); push run 40163635118 cancelled by
  dispatch run 40163642740 (`package=true`) on the same commit: green, pre-release `server-1.0.0-4eaab052deaf`
  with the libs asset (38.9 MB). Next: item 2 (Iceberg equality deletes), unless the maintainer picks a stand
  finding (a)–(c) first.
- 2026-10-25 (cloud session): item 2, complete mode (commit 5466f86). Snapshots with equality deletes no longer go
  through iceberg_scan with every column read: `CatalogSources.deletesAppliedSource` reads the data files by field
  ID and applies the plan's delete files itself (ANTI JOIN per set of equality columns, IS NOT DISTINCT FROM; position
  deletes on `file_row_number` and the delete file's path normalised in SQL like `CatalogLocations.normalize`); data
  files with the same deletes share one read_parquet, a file with position deletes is its own UNION ALL branch.
  EXPLAIN on DuckDB 1.4.5: plain hash anti joins, the data scan projects only the used + equality columns and takes
  the query's filters. Deletion vectors, columns without field ID, dropped equality columns, a `file_row_number`
  column keep the old read. New `CatalogSourcesDeletesTest` (3000 rows, renamed column, pos deletes with `file:` /
  `file://` paths and rows of a file they do not apply to, equality deletes on 1 and 2 columns with nulls; answers
  computed in Java; fails with `=` instead of IS NOT DISTINCT FROM); `CatalogViewsIcebergSourceTest` updated. Local
  server tests green (681 / 9 skipped); push run 40170480666 green (incl. the Iceberg ITs on Iceberg-Java tables).
  Next: item 2 partial mode (see Next steps 2 (i)), then the stand timing (ii).
- 2026-10-25 (cloud session): item 2 (i), partial mode (commit f518695). Iceberg snapshots with position/equality
  deletes that `CatalogSources.deletesApplicable` covers (new; same checks `deletesAppliedSource` makes, they hold
  for every subset of files) are no longer answered completely in partial mode: `completeReason` lets them through,
  the plan spreads their files like any snapshot's (tickets unchanged: snapshot ID + location), and the executing
  node, which re-plans the pinned snapshot anyway, reads its ticket files with their delete files through
  `deletesAppliedSource` (`ExecutionService.catalogFilesSource`). Plans with delete files report records `-1`
  (recorded rows overcount). Deletion vectors, columns without field ID, dropped equality columns stay complete.
  Client-visible: such tables now give one endpoint per node in partial mode instead of one complete endpoint
  (same as every other catalog table; no ticket or header change). Tests: `CatalogSourcesDeletesTest` (each file
  alone with its own deletes adds up to the independent answer), `CatalogTablesTest` (reasons; plan in parts with
  unknown row count; DV still complete), `IcebergCatalogIntegrationTest` (Iceberg-Java table, hadoop + REST: located
  partial endpoint, a ticket per data file returns exactly that file's surviving rows, eq delete older than the
  second file leaves it alone; the iceberg_scan-workaround queries now also run partially). Local server verify:
  692 tests, only `LakeFsPluginTest` erred for the unbuilt lakeFS plugin in a single-module run (green after building
  it); Checkstyle/SpotBugs clean. CI: dispatch run 40178274322 green (the push had a [skip ci] head). Next: item 2 (ii)/(iii) are stand work; next code item
  is 3 (time travel; propose the form in Open questions first).
- 2026-10-25 (maintainer's local agent): single-node stand regression of release `server-1.0.0-4eaab052deaf`
  with the new libs set vs int7 — all checks pass, timings and memory equal (note under Next steps); new items 10
  (file:// catalog roots under an HDFS default FS, also in int7) and 11 (zookeeper / lz4-java absent from the set).
- 2026-10-25 (cloud session): item 3 needs the maintainer first: proposal for the time-travel form (SQL
  clause `FOR VERSION AS OF` / `FOR TIMESTAMP AS OF`) added to Open questions, no code. Item 4 done (commit
  a4d0e63): named S3 stores `arrowflight.s3.stores` / `arrowflight.s3.<name>.root` with their own endpoint,
  region, URL style and credentials (`FLIGHT_S3_<NAME>_ACCESS_KEY`, ...; never the main ones; CA file, TLS
  check, metadata cache and listing settings default to the main store's, since DuckDB holds them per
  connection), own DuckDB secret `flight_s3_<name>` scoped to the store root; `StoreRegistry` now refuses a
  second store only for the same provider *and* configuration name (SPI `DataStore.configName()`); a broken
  store list stops the start. Tests: plugin `S3NamedStoresTest` (names, longest root, settings view) and
  server `S3NamedStoresTest` (real s3 + iceberg plugins: Iceberg warehouse in a second bucket next to an S3
  data directory → two scoped secrets, locate per store; refusal names the remedy; missing credentials;
  secret as property refused unprinted). Found on the way: `s3a://` catalog roots never match S3 stores
  (new item 12). Full local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services`
  green (server 687 / 9 skipped, client-core 158, spark 175, starrocks 11, hive 11, plugins green); push
  run 40186896468 green. Next: item 3 once the form is confirmed, else item 5 (config precedence).
- 2026-10-25 (cloud session): item 3 still waits on the maintainer (Open questions). Item 5 done (commit 1da3703):
  configuration precedence is now every `-D` name (short key and `arrowflight.*` alias) > environment >
  `etc/plugins/<ns>.properties` > `arrowflight.properties` > default. Before, the bundled file hid environment
  variables (`FLIGHT_RESULT_MODE`, `FLIGHT_ENDPOINT_BACKUP_LOCATIONS`, `FLIGHT_METRICS_ENABLED`, `DUCKDB_*`,
  `FLIGHT_S3_REGION` via `s3Region`, ...) and the file's short key beat a `-Darrowflight.*` alias. `ConfigSource`
  (`lookup`, new `firstSystemProperty` / `firstEnvironment` / `firstFileProperty`) carries the order;
  `ConfigAdapter` reads through it (`getConfig(ConfigSource)`), `PropertiesPluginConfig` puts the plugin file
  between environment and bundled file; SPI `PluginConfig` Javadoc, README, properties comments updated. Tests:
  `ConfigAdapterTest` (env beats bundled file, every -D beats env/file, blanks fall through),
  `PropertiesPluginConfigTest` and `DuckDbExtensionsTest` rewritten to the new order, `LibsSetTest` now starts
  the child server with `-Darrowflight.metrics.enabled=false`. Upgrade note in CHANGELOG and Open questions.
  Full local `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server
  691 / 9 skipped, client-core 158, spark 175, starrocks 11, hive 11, plugins green); push run 40195045583
  green. Next: item 3 once the form is confirmed, else item 7 (Kerberos for the HMS client; 8/9 need the
  maintainer first) or items 10–12.
- 2026-10-25 (cloud session): item 11 done (commit c3b2760), taken before item 7 per the maintainer's note.
  Cause: Spark's test dependencies (zookeeper 3.6.3, org.lz4 1.8.0, curator 2.13.0) are nearer in the tree
  than Hadoop's, so ZooKeeper and lz4-java became test-only and left the libs set, and the shaded jar got
  curator-framework 2.13.0 next to curator-client 5.2.0. Fix: zookeeper 3.8.6 and at.yawk.lz4:lz4-java 1.10.4
  declared `provided` (Hadoop 3.5.0's versions, hadoop-project exclusions: no Netty, logback, slf4j, jline),
  Curator managed at 5.2.0, org.lz4 excluded from spark-core. Set: 62 jars. `LibsSetTest`: floors, one
  Curator version, link check of all hadoop-common / hdfs-client / hadoop-auth classes (left out: jsch for
  SFTP and ssh fencing, the protobuf-2.5 `ProtobufRpcEngine`), HA/Kerberos/ZK classes by name, `Lz4Codec`
  round trip; proven to fail with ZooKeeper and lz4-java removed from the set. Full local `clean verify
  checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 694 / 9 skipped,
  client-core 158, spark 175); push run 40204556893 green; package dispatch run 40205062825 green: pre-release `server-1.0.0-c3b276054cc3` (jar, plugins, `flight-server-libs-1.0.0-c3b276054cc3.tar.zst`) for the stand. Next: item 3 once the form is confirmed, else
  item 7 (Kerberos for the HMS client) or items 10, 12.
- 2026-10-25 (maintainer's local agent, stand): secure HA HDFS stand (KDC, ZooKeeper 3.9.2 SASL, Hadoop 3.1.3 HA + ZKFC,
  Ranger 2.4.0 HDFS plugin) and first smoke of 4eaab052deaf on it — see the note "Stand, secure HA HDFS" under Next steps
  (hadoopfs: no SASL data transfer, needs a ticket cache; forced short-circuit; libhdfs3 RPC timeouts for NameNode host loss).
- 2026-10-25 (cloud session): item 3 done (commit f652985), as approved: Iceberg time travel with `FOR VERSION AS
  OF <snapshot id | 'tag/branch'>` and `FOR TIMESTAMP AS OF TIMESTAMP '<time> <zone>'` (zone required; latest
  snapshot-log entry at or before). `TimeTravelClause` finds the clause (skips literals, quoted identifiers,
  comments, dollar quotes) and `CatalogViews.timeTravel` replaces each reference in complete mode with a read of
  that snapshot's own files, deletes and columns (never `iceberg_scan`, which reads the metadata file's current
  snapshot; snapshots not readable file by file are refused); the table name stays the alias unless the client
  gave one. Partial mode answers such queries completely (no ticket or header change). Errors: unknown/expired
  snapshot, unknown ref, time before the first commit, missing zone → INVALID_ARGUMENT; missing table →
  NOT_FOUND; data-directory and Hive tables refuse. Access checks, `readsOnlyCatalogTables` see the SQL with the
  clauses removed. SPI 1.2: `AsOf` + `Catalog.asOf` (default refused), iceberg plugin `spi=1.2` (needs a server
  of this build). Tests: `TimeTravelClauseTest`, `FlightAuthorizationTimeTravelTest`, plugin
  `IcebergTimeTravelTest` (id, tag, branch, instants, schema of the old snapshot, metadata cached before a
  commit), `IcebergCatalogIntegrationTest.timeTravelReadsTheFirstSnapshotWithItsColumns` (hadoop + REST,
  complete and partial, joins old vs current, deletes snapshot, refusals; runs in CI only: the ci-assets
  download is refused from the cloud sandbox). Local verify: server 699 tests, the last failure fixed and the
  touched tests rerun; push run 40214412156 green. Next: item 7 (Kerberos for the HMS client), or 10 / 12;
  item 3 follow-ups (a)-(c) are optional.
- 2026-10-25 (cloud): **item 0b done** (cd389ff). Root cause: `streamComplete` bound the parameter values to the
  cached statement, then called `streamSql`, whose parse check took `PARSE_CHECK_SQL` from the per-thread LRU; with
  `duckDbStatementCacheSize` 0 or 1 (clamped to 1) that closed the bound statement and the query text was prepared
  again without values → "Parameter count mismatch". Now `streamSql` = parse check + `streamPrepared`, and
  `streamComplete` calls `streamPrepared` with its bound statement (also saves a second parse check per
  complete query). Regression test `DuckDbAdapterTest.streamCompleteBindsParametersWithAnyStatementCacheSize`
  (sizes 0, 1, 2, 64; parameterized, plain, parameterized again, wrong value count) failed before the fix with the
  reported error. Local: DuckDbAdapterTest 87/87, checkstyle + spotbugs clean; push run 40222858195 green.
  Next: item 7 (Kerberos for the HMS client), or 10 / 12.
- 2026-10-25 (cloud): **item 7 done** (d326dd6): Kerberos (SASL/GSSAPI) for the Hive Metastore client, new
  `KerberosLogin` (JAAS Krb5LoginModule, keytab or ticket cache, renewal) and settings `metastorePrincipal`,
  `clientPrincipal`, `clientKeytab`, `clientTicketCache`, `saslQop` (additive; `authentication=none` unchanged).
  `KerberosMetastoreTest`: Kerby 2.0.3 KDC in the JVM (test scope), a `TSaslServerTransport` front as
  `hive/localhost` forwarding to the real Hive 3.1.3 test metastore; keytab login at auth-conf, ticket cache at
  auth / auth-int (catalog answers = plain metastore), unknown service principal, no common protection layer,
  missing cache, wrong keytab principal, plain client against SASL. Local: hive module 16/16 + checkstyle +
  spotbugs clean; push run 40232501858 green. Next: item 10 or 12 (8 needs the maintainer first, 9 design first).
- 2026-10-25 (cloud): **item 10 done** (67d809c): `StoreRegistry.CatalogStores.locate` opens a catalog location
  without a scheme as `file:<path>` (normalised `/wh`, `file:/wh`, `file:///wh`), so a local warehouse no longer
  resolves against a non-local `fs.defaultFS`; the data directory as a plain path is unchanged (follows
  `fs.defaultFS`). Regression test `CatalogRegistryTest.localWarehouseUnderANonLocalDefaultFileSystem` (viewfs
  default FS standing in for HDFS; four warehouse spellings; table files located in a local store) failed before the
  fix with the stand's error. Local: CatalogRegistryTest + StoreRegistryTest, checkstyle + spotbugs clean (local
  Maven: the wrapper's 3.10.0 download fails, `/opt/maven/bin/mvn` works); push run 40241864311 green.
  Next: item 12 (s3a/s3n catalog roots); 8 needs the maintainer first, 9 design first.
- 2026-10-26 (local perf campaign): `docs/dev/TUNING.md` (stand single node, HDFS, build 4eaab052deaf; CI screening on
  4eaab052deaf and c3b276054cc3); new item 13 (default changes). Storage HDFS vs S3 and 3-node runs with the best
  settings not measured yet (stand not available for valid measurements).
- 2026-10-26 (cloud session): item 0c done (60e888b): `duckDbThreads` default 4 in code (was 1) and in the bundled
  `arrowflight.properties` (was 2); unit test `ConfigAdapterTest.duckDbThreadsDefaultsToFourWithoutAnySetting`;
  CHANGELOG, TUNING.md, START-NOTES, user guides. Package dispatch run 40245198713 green (build + package; the push
  run 40245189332 was cancelled in its favour): pre-release `server-1.0.0-60e888bc26ec`. Stand: rerun with the new
  default where it ran 2. Next: item 1b (dependency security upgrades).
- 2026-10-26 (cloud session): item 12 done (514782d): `s3a://` / `s3n://` catalog locations are matched as
  `s3://` — `CatalogLocations.normalize`, the SQL `normalizedLocation` for position delete paths,
  `StoreRegistry.locate` and the iceberg plugin's `Locations.normalize` (an s3a warehouse used to stop the
  start; s3a files under an s3 root were hidden). Regression tests in `CatalogTablesTest`,
  `CatalogSourcesDeletesTest`, `S3NamedStoresTest`, `PluginPartsTest`. CI run 40251162808 green. Next
  numbered items: 8 (ask the maintainer first), 9 (design in Open questions first), 13 (proposals awaiting
  approval); stand checks listed per item.
- 2026-10-26 (cloud session): numbered items left are stand checks, 8 (ask first), 9 (design first) and 13
  (proposals), so: item 9 design written to Open questions (phase A trusted-proxy header
  `x-flight-effective-user`, B JWT provider, C storage-level identity; questions for the maintainer). Fixed
  secure-HA stand finding (c) (6b20c3a): `HadoopDataStoreProvider` keeps the deployment's
  `dfs.client.read.shortcircuit`, otherwise turns it on only with a `dfs.domain.socket.path` (was forced on and stopped
  the start without a socket); `HadoopDataStoreProviderTest`. CI run 40260783151 green. Stand: int7 HDFS with local
  DataNodes must still read short-circuit (socket path set). Next: answers to item 9 / 13, or the other unnumbered
  stand findings (secure HA (d)/(e), 3-node S3 (a)-(c)).
- 2026-10-26 (cloud session): item 0d done (8e755fb). Reproduced in one JVM (3 Hazelcast members, iptables DROP on
  the leaving member's port to mimic a gone container): after a member left, even gracefully, `entrySet` on the
  survivor took 10.3 s while key ops took ms; `ClusterService.allServerLoads` (every plan) used it. Now
  `getAll(memberUris)` (entrySet only when members carry no URI), and `fileLocations(true)` reads members'
  inventories by key on shared storage (local disks keep every inventory so a lost node's files fail the plan).
  Measured after the fix: 11 ms. Hazelcast's shutdown hook (TERMINATE = looks like a crash) disabled; the server's
  hook leaves gracefully, `hazelcast.graceful.shutdown.max.wait` 5 s (was 600 s: a graceful leave against an
  unreachable peer hung 363 s). Tests: `ClusterServiceTest` (key reads, inventories kept on local disks),
  `ClusterMemberLossIntegrationTest.survivorPlansAtOnceAfterAMemberLeft`, `HazelcastAdapterTest`. Crash case
  (10 s) → Open questions. CI run 40272329184 green. Next: answers to the Open questions (0d crash case, 9, 13) or the unnumbered stand findings.
- 2026-10-26 (cloud session): item 0e done (c71ee2e + golden 8b4ffe7). Measured with DuckDB 1.4.5 + the ci-assets
  httpfs against a local S3 stand-in (16 Parquet files, 352 range requests per query): httpfs opened 32 TCP
  connections at 1 thread, 144 at 8, 322 at 32 (keep-alive reuse collapses with threads), and against a
  refusing port its default retries (3 from 100 ms, backoff 4) gave up after 0.5 s; with 6 retries from 200 ms,
  backoff 2 a query rode out a 3 s refusal. The s3 plugin now sets `http_retries` / `http_retry_wait_ms` /
  `http_retry_backoff` (new settings `httpRetries` 6, `httpRetryWaitMs` 200, `httpRetryBackoff` 2, ~6 s in
  all; inherited by named stores; validator allowlist extended). Tests: `S3SettingsTest`, `S3DataStoreTest`,
  `S3NamedStoresTest`, `S3PluginTest`, golden `duckdb-setup.txt`, and
  `S3IntegrationTest.connectRefusalsAreRetried` (forwarder refuses connections 1.5 s during an 8-thread read;
  retries 0 fails as control). CI run 40282571105 red (golden file not updated), 40283144913 on 8b4ffe7 green.
  Root cause on the stand not confirmed (likely client ephemeral ports / endpoint limits from the connection
  churn) — stand check listed in item 0e. Next: stand rerun of 0e; answers to the Open questions (0d crash case,
  9, 13) or the unnumbered stand findings.
- 2026-10-26 (cloud session): item 0f done. Reproduced the stand error in a test JVM: a Flight server with 256 MiB
  direct memory streaming 1 MiB batches to 16 clients that read late fails every stream with "CANCELLED: Server
  sendMessage() failed with Error" (`OutOfMemoryError: Cannot reserve ... direct buffer memory` in gRPC's
  MessageFramer; peak direct 2.1 GB at `-XX:MaxDirectMemorySize=2g`, i.e. each stream filled its 256 MiB
  threshold). Some streams of such a server never finish (no error, no data) — likely what clients saw as hangs.
  Fix: new gRPC interceptor `OutboundBudget` (installed via the Flight builder's `grpc.builderConsumer`) caps
  each streaming call's onReady threshold at budget / open streams (min 1 MiB, max the requested
  `flightBackpressureThresholdBytes`, rebalanced when streams open/close; gRPC reads the threshold on every
  readiness check). New setting `flightOutboundBudgetBytes` (default 0 = MaxDirectMemorySize / 4, else heap /
  4); per-stream threshold default unchanged (13b stays a proposal). Measured: same 16 streams, budget 16 MiB,
  peak direct ~130 MB of 256 MiB, all rows; budget 8-32 MiB at 2 GB: 0.37-0.42 GB peak, all rows.
  Tests: `OutboundBudgetTest` (units + forked-JVM regression, also asserts the unbounded control fails),
  `ConfigAdapterTest`, `HadoopArrowFlightServerUnitTest`. CI run 40297852948 on dd31117 green.
  Next: stand rerun of 0f and 0e; answers to the Open questions (0d crash case, 9, 13).
- 2026-10-26 (cloud session): no numbered item open without a maintainer answer or a stand run (0d-0f, 1b, 2,
  item 0 stand measurements; 8, 9, 13 wait on Open questions), so took the secure HA stand finding (e). Hadoop
  IPC sends the NameNode exception stringified with its stack trace, which reached Flight clients as the error
  description. New gRPC interceptor `StackTraceTrimmer` (installed next to `OutboundBudget` in `grpcOptions`)
  drops Java frame lines (`at a.B.c(B.java:1)`, module/`app//` forms) and `... n more` from every closing
  status; message and `Caused by:` lines stay, multi-line DuckDB errors (Binder `LINE 1:` carets) are
  unchanged; `failureDescription` and the "Cannot read the table's files" text trim before the 1024-char cut.
  Server logs unchanged. Tests `StackTraceTrimmerTest` (incl. an in-process Flight server/client),
  `HadoopArrowFlightServerUnitTest`. Commit 5e573c1, CI run 40310036063 green. Next: stand reruns of 0e/0f; answers to the Open
  questions (0d crash case, 9, 13); other unnumbered findings (secure HA (b) ticket cache from the keytab,
  (d) libhdfs3 RPC timeouts as defaults = maintainer's call, 3-node S3 (b) reservation release, (c)).
- 2026-10-26 (cloud session): 3-node S3 stand finding (b) partly fixed (9168a44): Flight `CancelFlightInfo` (and Flight
  SQL `CancelQuery`, which Arrow maps to it) was `UNIMPLEMENTED`; now it resolves each endpoint's signed ticket and
  releases its node-load reservation at once (idempotent through the reservation key; running streams continue; a
  later read of the ticket releases nothing twice), answers `CANCELLED`, `INVALID_ARGUMENT` for unsigned tickets.
  Tests `FlightSqlProducerTest` (action wiring, tracked/untracked, forged and non-SQL tickets),
  `EndpointFailoverIntegrationTest.cancelFlightInfoReleasesTheLoadOfAnUnreadPlanAtOnce` (Flight client, real
  Hazelcast). README "Cancelling a plan". Local: those tests + checkstyle + spotbugs clean; CI run 40325762742 green.
  Clients that never cancel still hold reservations 10 min → Open questions (connectors should cancel; TTL).
  Next: stand reruns of 0e/0f; answers to the Open questions (0d crash case, 9, 13, reservation TTL); other
  unnumbered findings (secure HA (b) ticket cache from the keytab, (d) libhdfs3 RPC timeouts, 3-node S3 (c)).
- 2026-10-26 (cloud session): item 13(d) (ADBC "failed to update autocommit: ... Unimplemented"). ADBC's Go driver
  sends BeginTransaction only when its connect-time SqlInfo read decoded FLIGHT_SQL_SERVER_TRANSACTION as
  TRANSACTION/SAVEPOINT, so the client had read a wrong answer. Root cause found in Arrow Java (19.0.0, also arrow-java
  main): `ListVector`/`LargeListVector.getFieldBuffers` set `writerIndex(4/8)` on the offset buffer even when empty,
  and an unallocated vector's buffer is the allocation manager's process-wide empty `ArrowBuf`; every other empty
  vector sets it to 0, so concurrent streams serialize empty buffers with the wrong length (a CANCELLED stream with
  `IndexOutOfBoundsException` in `ArrowMessage.asInputStream`, or a header/body mismatch the client decodes shifted).
  Every SqlInfo answer has empty list/map union children. Fix: `EmptyListOffsets` wraps every DoGet listener
  (`FlightSqlProducer.getStream`) and allocates own offset buffers for empty list vectors before each batch;
  BeginTransaction stays UNIMPLEMENTED with a description + WARN line (to match on the stand). Repro:
  `FlightSqlProducerTest.concurrentClientsAllReadNoTransactionSupport` (16 clients x 25 SqlInfo reads over Flight)
  failed 3/3 without the guard, passes 3/3 with it; `EmptyListOffsetsTest`. Not reproduced against a locally started
  server with ADBC Go 1.8.0 / Python ADBC 1.13.0 (~13 000 concurrent connects, insecure and TLS+bearer, CPU
  load) — the stand rerun (13d in Next steps) decides. CI run 40348114333 on 4939fb7 green. Next: stand reruns of 0e/0f/13d; answers
  to the Open questions (0d crash case, 9, 13, reservation TTL); other unnumbered findings (secure HA (b) ticket cache
  from the keytab, (d) libhdfs3 RPC timeouts, 3-node S3 (c)).
- 2026-10-26 (cloud session): secure HA stand finding (d) (libhdfs3 NameNode RPC timeouts). The hadoopfs
  extension (v1.4.5-afc3, ci-assets) has settings only for DataNode connect/read and dead-node TTL, none for
  `rpc.client.*`, so the server cannot ship them as DuckDB defaults. Added (additive, log only):
  `HadoopArrowFlightServer.longHdfsRpcTimeouts` + startup WARN on HDFS naming each of
  `rpc.client.{connect.timeout,read.timeout,write.timeout,timeout}` LIBHDFS3_CONF leaves unset or > 60 s with the
  stand's value; values documented in `arrowflight.properties` and START-NOTES. Test
  `HadoopArrowFlightServerTest.reportsLongHdfsRpcTimeouts`. CI run 40362074150 on 8e0307f green. Note: the extension's
  `hdfs_dead_node_ttl_ms` is not exposed as a server setting yet (optional follow-up). Next: secure HA (b) (ticket
  cache from the keytab), 3-node S3 (c), and the stand reruns of 0e/0f/13d.
- 2026-10-26 (local perf campaign, final phase on 57d252b1437f, 3 rounds, HDFS threads 1/4/8, S3 4/8, 3 nodes 4/8 + two
  4eaab052deaf controls): `docs/dev/TUNING.md` final comparison (default 4 threads = balanced on HDFS, S3 and 3 nodes; same
  speed as 4eaab at 4). 0f confirmed fixed (0 failed reads in 6/6 rounds) and corrected (the node death was the harness
  memory guard); 0e heavy path fixed (SF10 JDBC 22/22 at 8 threads on S3); new 0g (S3 ephemeral-port exhaustion at 8 threads
  x 32 clients), 0h (3-node heavy4 +18 %, recheck); ADBC autocommit race still seen once on 57d252b1437f (before 4939fb7).
- 2026-10-26 (cloud session): item 0g (S3 ephemeral-port exhaustion). Cause measured with DuckDB 1.4.5 + the
  ci-assets httpfs against a counting HTTP server/forwarder: httpfs caches HTTP clients per open file handle only
  and at 2+ threads every row group read gets a new handle, so ~1 connection per range read (16 files x 4 row
  groups: 78 conns/96 requests per query at 4-16 threads, 32 at 1 thread; `http_keep_alive`, curl client,
  prefetch settings no help; metadata caches only save footers/HEADs). `duckDbExternalFileCache=true` makes a
  repeated query open 0 connections. Added (additive, log only): S3 plugin WARNs once at startup when
  `net.ipv4.tcp_tw_reuse` != 1 with port count and reads/s (`S3DataStoreProvider.ephemeralPortWarning`,
  `S3DataStoreProviderTest`); workaround in `arrowflight.properties` and START-NOTES; regression test
  `S3IntegrationTest.connectionsPerQueryAreBoundedAndCachedReadsOpenNone` (8 files x 4 row groups at 8 threads:
  39/31 connections for the first/repeated query, with the cache 40/0). Server-side fix -> Open questions
  ("S3 connection churn"). CI run 40399232182 on 9f7eb4f green. Next: 0h (stand recheck), stand rerun of 0g
  with `tcp_tw_reuse=1`, then secure HA (b) (ticket cache from the keytab), 3-node S3 (c).
- 2026-10-26 (cloud session): secure HA stand finding (b) (hadoopfs needs a ticket cache). libhdfs3 (afc3) reads
  only a ticket cache (`hadoop.security.kerberos.ticket.cache.path` in LIBHDFS3_CONF, else `KRB5CCNAME`, else the
  default). Added (additive, off unless set): `hdfsKerberosPrincipal` + `hdfsKerberosKeytab` (`HDFS_KERBEROS_*`,
  optional `hdfsKerberosTicketCache`) — `HdfsTicketCache` logs in from the keytab (JAAS), writes the TGT as a MIT
  file cache v4 (owner-only, atomic replace) before the data store opens, and logs in again at 80 % of the
  lifetime (retry every minute on failure; a failed first login stops the start); WARN when the cache is not the
  one the extension reads. Test `HdfsTicketCacheTest` (in-process Kerby KDC; the cache is read by the JDK, Kerby
  and MIT `klist`/`kvno`, which also gets a service ticket with it — verified locally; Dev CI now installs
  krb5-user so that case runs there too). CI run 40415521254 on 2b2cac8 green. Next: 0h (stand recheck), stand
  reruns (0g with `tcp_tw_reuse=1`, secure HA (b) without `kinit`), then 3-node S3 (c) (first plan after B5 waits
  9-10 s), optional: expose the extension's `hdfs_dead_node_ttl_ms` as a server setting.
- 2026-10-27 (cloud session): 3-node S3 stand finding (c) (first plan after B5 waits 9-10 s on S3, ~1 s on HDFS)
  explained, no code change. Measured in one JVM (doomed member on 127.0.0.2): crash with its port refusing ->
  member dropped and first plan's cluster ops done in ~0.35 s; crash with the address made silent (iptables DROP)
  -> 9.96 s = `hazelcast.max.no.heartbeat.seconds`. S3 and HDFS stores are both `shared` and plan through the same
  key lookups since 0d, so the storage is not the difference; how the nodes died is. Tests in
  `ClusterMemberLossIntegrationTest` (refused port < 5 s; vanished address with the timeout at 3 s via `-D` takes
  2-8 s — needs iptables as root or `sudo -n`, skipped otherwise); START-NOTES documents the window and the `-D`
  override. Decision on faster detection stays in Open questions (0d follow-up). CI run 40428800760 on 9934d3b
  green (server 764 tests / 2 skipped = the usual two; the iptables case runs on the runner via sudo -n).
  Next: 0h (stand recheck), stand reruns (0g with `tcp_tw_reuse=1`, secure HA (b) without `kinit`, B5 kill mode),
  optional: expose the extension's `hdfs_dead_node_ttl_ms` as a server setting; 3-node S3 (a) (S3 outage read
  latency) partly covered by 0e's retry settings.
- 2026-10-27 (maintainer's local agent): speed comparison upstream `main` dbacd8d / `feat/starrocks-native-integration`
  07631d7 vs ours 57d252b on the same single-node stand (3 rounds, same container/JVM/data/clients): results in
  `docs/dev/UPSTREAM-SYNC.md` "Speed comparison 2026-10-26". Upstream wrong answers (LIMIT ignored, decimal scale lost in q06,
  no AVG / prepared statements / parameters) disqualify it on JDBC TPC-H, heavy and small aggregates; upstream wins point/count
  latency, TPC-H SF1 via Trino and single-stream scan. Next steps 14-16 added.
- 2026-10-27 (cloud session): item 14, DuckDB 1.5.6 (`duckdb_jdbc` 1.5.6.0 in server, iceberg and hive modules;
  a442867, 27f583a). Behaviour differences found and handled: 1.5.6 shows a `file:///d/` root in allowed_directories
  as `/d/` (lockdown check's comparable form now drops `file:`; Iceberg/Hive ITs failed on it in CI run 40440676383),
  and stores a URI root whose scheme no loaded extension registers as a local path below the working directory
  (the check refuses it: fails closed; the server loads httpfs/hadoopfs before the lockdown, and the S3 ITs with
  httpfs pass); connect errors now read "Could not connect to server" (test wording). New test
  `LockdownCheckTest.acceptsFileUriRoots`. Dev CI takes `duckdb-extensions-v1.5.6.tar.zst` from ci-assets when
  present, else downloads httpfs/iceberg/avro v1.5.6 from extensions.duckdb.org (hadoopfs IT stays skipped). CI run
  40441645851 on 27f583a green; package run 40442729111 green: pre-release `server-1.0.0-27f583adccd7`. Next: coordinator adds
  the v1.5.6 extension set (with hadoopfs) to ci-assets and reruns the stand (item 14 Stand); then item 15.
- 2026-10-27 (maintainer's local agent): item 14 stand rerun (short): `server-1.0.0-27f583adccd7` (DuckDB 1.5.6, v1.5.6
  extension set, hadoopfs 51b7220-afc3 loads) vs 57d252b (1.4.5) vs upstream native 07631d7 (duckDbThreads 8), single-node
  HDFS stand, same tpch-only files and schema-qualified queries, 3 interleaved rounds, none discarded. TPC-H JDBC 22/22 PASS on
  27f583a and 57d252b (SF10 9e2af63e8711, SF1 de713f9eea2f). 27f583a vs 57d252b, default 4 threads: small JDBC p50/p95 c1
  18.1/33.4 vs 21.7/38.6 ms, c8 26.3/82.1 vs 27.0/69.6, c32 86.1/328 vs 76.0/354; ADBC c1 13.9/28.7 vs 16.5/34.6, c8 23.3/70.6
  vs 23.7/67.4, c32 77.7/298 vs 67.5/302; TPC-H SF1 1.66 vs 1.82 s, SF10 11.42 vs 11.96 s. c1 p50 of the classes upstream
  answers correctly (point_orders / point_lineitem / count_filter): ADBC 14.1/16.2/28.3 vs 19.6/24.5/33.9, upstream
  11.5/14.7/18.7 ms; JDBC 18.9/23.9/32.7 vs 24.5/30.5/37.3, upstream 22.0/22.8/18.9 ms. DuckDB 1.5.6 closes ~59 % of the
  small-query gap to upstream (sum of these classes, both clients): point lookups nearly closed, count_filter 25-37 %
  (rest = item 15). Upstream again ran out of memory under c8/c32 and returned wrong LIMIT / TPC-H answers.
- 2026-10-27 (cloud session): item 15 step 1 (775100b). Profiled a point query phase by phase with the new
  `PointQueryOverheadPerfTest` (tag `perf`, not in CI): complete mode did three DuckDB describes and four parse checks
  of the same text per JDBC/ADBC query. `DuckDbAdapter` now keeps one description (result + parameter schema) per
  (text, views snapshot identity), bounded to 1024 texts (metric label `describe`); the describe connection keeps its
  parse-check statement; `forgetParameters` uses `deleteAsync`. Local: point p50 14.0 -> 10.2 ms, c8 31 -> 22, c32 94
  -> 58 ms (plain DuckDB 1.7 ms); no wire, setting or answer change. Tests: `DuckDbAdapterTest.describeCompleteIsReused
  UntilTheViewsChange`, `ClusterServiceTest.forgetParametersDoesNotWait`. CI run 40453394028 green; package run
  40454083694 green: pre-release `server-1.0.0-775100bf923f`. Next: stand rerun of the small-query rounds on it
  (item 15 Stand); step 2 candidates listed in item 15 (partial-mode sample-file listing first).
- 2026-10-27 (cloud session): item 15 step 2 (part, 80ccac9). JFR of `PointQueryOverheadPerfTest`: every DoGet
  repeated the single-query parse check (json_serialize_sql) the describe had already done, built DEBUG-only
  arguments (`LogUtil.elapsedNanos` -> `String.format`) with DEBUG off, and compiled two regexes + looked up
  SHA-256 for the execution-path event. Now: `DuckDbAdapter` remembers accepted texts with their function/table
  names (1024 texts, metric label `parse_check`; refused names checked on every use, also ones plugins add
  later), debug arguments guarded, regex/digest reused (same event output). Local: complete point p50 ~13.1 ->
  11.9 ms (DoGet 6.2 -> 5.4), c32 ~78 -> 71 ms; partial unchanged apart from DoGet. No wire, setting, log-line or
  answer change. Tests: `DuckDbAdapterTest.parseCheckIsRememberedAndRefusedNamesAreCheckedAgain`,
  `ExecutionPathRecorderTest.digestIsStableAcrossRepeatedCalls`. CI run 40459493162 green; package run
  40460140236: green, pre-release `server-1.0.0-80ccac9d9de6`. Next: stand rerun (item 15 Stand) on this pre-release; then the remaining step 2
  candidates (a)-(b) or close item 15 on the stand numbers.
- 2026-10-27 (cloud session): item 15 step 2 (a) + (b). (a) 01cdd57: partial-mode describes bind against a sample
  file remembered per table for 30 s (one re-list when a describe cannot read it) instead of listing the table on
  every new query text. (b) 45fc0a9, approved by the maintainer in 10b6163: the per-DoGet `executionPath=` INFO line
  and evidence file are written by one background thread (same level/text, caller writes itself when 8192 are
  pending, drained at shutdown). Local `PointQueryOverheadPerfTest` (same session, noisy 4-core box): partial point
  p50 38.4 -> 12.5 -> 11.1 ms (prepare 28.5 -> 3.1), partial c8 97 -> 28 -> 24 ms; complete point 15.8 -> 15.1 ms,
  complete c32 90 -> 78 ms; plain DuckDB point 2.0 ms. No wire, setting, answer or log-text change. Tests:
  `ParquetAdapterTest.sampleFileIsRememberedUntilForgotten`, `ExecutionServiceTest.describeRetriesWithAFreshSampleFileAfterAReadError`
  / `describeDoesNotRetryAQueryError`, `ExecutionPathRecorderTest.eventsRecordedConcurrentlyAreAllWritten`. CI run
  40462267120 green (01cdd57); package run 40463504538 green on 45fc0a9: pre-release `server-1.0.0-45fc0a9e6e02`.
  Next: stand rerun (item 15 Stand) on this pre-release, then close item 15 and go on with stage 2 item 0g.
- 2026-10-27 (cloud session): item 15 step 3 (e46f28d). Server TIMING log of `PointQueryOverheadPerfTest`
  (complete point, c1): DoGet `execution.total` 3.6 ms (DuckDB to first batch 2.5 ms; plain DuckDB 1.9 ms),
  client-side DoGet 4.9 ms. Every complete-mode prepare got a statement id, so GetFlightInfo did a synchronous
  Hazelcast `get` for parameter values and close a delete even without parameters; now only a query with `?`
  parameters gets the id handle (others: the SQL text, as in partial mode). Local: close p50 1.15 -> 1.05 ms,
  info 2.4 -> 2.2 ms (one node; on a cluster the get is a network round trip). Only visible difference: a client
  that sends values to a query without parameters and keeps its first handle now runs it without them instead of
  getting a count-mismatch error (CHANGELOG). Test `FlightSqlProducerTest.onlyAQueryWithParametersHasAStatementId`.
  c8/c32: c32 p50 64-69 ms at 4 DuckDB threads, 57 at 2, 51 at 1 (local 4 cores) -> oversubscription (item 19).
  Package run 40467177476 (push run 40467155113 cancelled in its favour): build + package green, pre-release `server-1.0.0-e46f28dfdf09`. Next: stand rerun (item 15 Stand),
  then close item 15.
- 2026-10-27 (cloud session): item 15 waits for the stand (code complete; two sessions have passed since the priority
  note), so stage 2 item 0g. Measured on DuckDB 1.5.6 (`S3IntegrationTest`, counting forwarder, 8 files x 4 row
  groups, 8 threads): still 40 + 31 connections for two queries (80 requests). httpfs 1.5 has
  `httpfs_connection_caching` (default off); on: 8 + 0, every later query 0, a connection the endpoint cut is
  reopened and the answer stays right. 6acc9cc: new s3 setting `arrowflight.s3.connectionCaching` (default true,
  named stores and lakeFS inherit it; false = old behaviour), allowed by the setup validator; the `tcp_tw_reuse`
  startup WARN only with false; `s3=open` line names it. Tests: `S3IntegrationTest.connectionsPerQueryAreBoundedAnd
  CachedReadsOpenNone` (off / file cache / on + cut), `S3SettingsTest.connectionCachingFromTheConfiguration`,
  `S3DataStoreTest.duckDbConnectionCachingCanBeOff`, `S3DataStoreProviderTest.silentWhenConnectionsAreKept`, goldens.
  Local full `clean verify checkstyle:check spotbugs:check -DexcludedGroups=perf,real-services` green (server 774 / 3
  skipped). Package run 40470316519 (push run 40470310907 cancelled in its favour): build + package green,
  pre-release `server-1.0.0-6acc9cce0b26`. Next: stand rerun of 0g (see item 0g Stand) and item 15 Stand on this
  pre-release (it carries item 15 step 3 too); then item 17.
- 2026-10-27 (cloud session): item 15 still waits for the stand, so stage 2 item 17 (S3 read path). Findings (item 17
  in the stage 2 list): DuckDB 1.5.6 already caches HEAD + footer per connection (`parquet_metadata_cache` adds nothing:
  20 -> 12 requests for a repeated 4-file query either way), and has no size cap for the external file cache. Bug
  found on the way: after an S3 object is rewritten, the first query of each connection that had read it fails
  "ETag on reading file ... was initially ..." (with and without `connectionCaching`; the connection's next query reads
  the new file). 7562a5b: such a refusal before the listener started runs the query once more (INFO
  `duckdb=changedFileRetry`), after the first batch it still fails; no wire or setting change. Tests:
  `S3IntegrationTest.aQueryAfterAFileWasRewrittenReadsTheNewFile` (fails without the fix),
  `DuckDbAdapterTest.recognisesARewrittenRemoteFile`. Package run 40472888557 (push run 40472882410 cancelled in its
  favour): build + package green, pre-release `server-1.0.0-7562a5bdb7b9`. **Stand:** rewrite one S3 data file while the 32-client small-query step runs; expect no ETag
  errors at the clients and `duckdb=changedFileRetry` lines in the server log. Next: item 15 stand + close; item 17
  memory-bound design (Open questions candidate), listing cache, parallel range reads.
- 2026-10-27 (cloud session): item 15 still waits for the stand; item 17 continued (findings (iv)-(v) in the stage 2
  list). Listing: already cached in Java, DuckDB never lists. Range reads measured with a latency per request in the
  fake S3 (`FakeS3.latency`, new perf probe `S3ReadPathPerfTest`, 10 ms): with the plugin defaults a repeated query
  sends no HEAD and no footer read and one GET per row group (all columns), a pruned point query 2 GETs;
  `prefetch_all_parquet_files` changes nothing; `metadataCache=false` costs a HEAD + footer per file and query. No new
  setting; the pattern is pinned in CI by `S3IntegrationTest.repeatedQueriesReadOnlyTheRowGroupsTheyNeed` (cfe406b,
  test-only, no pre-release needed). CI run 40475972551 green (server 777 / 2 skipped). New Open question "S3 read cache
  with a memory bound" (options A loopback range cache in the plugin / B `cache_httpfs` / C document only). Next: item
  15 stand + close; item 17 waits for that decision, so item 18 (distributed complete mode) is the next stage 2 item.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete, two sessions passed since the
  priority note); item 17 waits for the cache decision, so stage 2 item 18 (distributed complete mode), step 1
  (895dc20): `CompleteAnswerMerge` (which shapes merge provably + DuckDB merge SQL) with `CompleteAnswerMergeTest`
  (17 shapes merged = DuckDB over all rows, names and types; refusals for LIMIT on aggregates, unselected GROUP BY
  columns, ORDER BY over inputs, HAVING/OFFSET/DISTINCT aggregates/avg/joins). Not wired in: no runtime change, no
  pre-release. CI run 40477705088 green. New Open question "Item 18: node-to-node calls" (peer identity under
  Ranger, inter-node TLS, failure rule) - step 2 waits for it. Next: item 15 stand + close; then, while 17 and 18
  wait for decisions, item 16 (single-stream scan opt-ins; stand measurement) or item 19.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete), so stage 2 item 17, option A step 1
  (84fec77, chosen by the maintainer in ab48098): opt-in node-wide S3 read cache. `arrowflight.s3.cacheMegabytes`
  (default 0 = off; JVM heap, refused above half of it) starts one 127.0.0.1-only HTTP endpoint in the s3 plugin;
  DuckDB's secret then points at it with a random per-store key (checked as SigV4, `S3SigV4`; the S3 credentials stay
  in Java), a key reads only its own data directory, listings are refused (501). GETs are answered from an LRU of
  1 MiB blocks keyed by bucket/key/ETag (`S3BlockCache`); misses read up to 64 blocks per GET with `If-Match`, so
  one answer never mixes object versions (412 -> new version, DuckDB refuses the change and the server's
  changedFileRetry runs the query again); HEADs always reach S3; versions are trusted `cacheCheckSeconds` (default
  10). Main and named stores; lakeFS not yet. Tests: `S3CacheEndpointTest` (SDK client signing in front, fake S3
  behind: hits, capacity, rewrites, refusals, ranges), `S3IntegrationTest.theReadCacheServesEveryConnectionOfTheNode`
  (DuckDB 1.5.6 httpfs through the cache: a second DuckDB instance reads 0 GETs from S3, answers right). FakeS3:
  content ETags and If-Match. Local: s3 plugin verify + checkstyle + spotbugs green, `S3IntegrationTest` 10/10 with httpfs 1.5.6. Package run
  40480315297 green (push run 40480303237 cancelled in its favour): pre-release `server-1.0.0-84fec772ec50`. Next: stand round
  (item 17 Stand), then 17 (a)-(d); Open question "S3 read cache follow-ups".
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete), 18 for its node-to-node decision,
  so item 17 (c) (8625e28): single flight in the S3 read cache. Concurrent GETs that miss the same 1 MiB block read
  it from S3 once; the others wait for that read (`S3CacheEndpoint.blocks`/`readOwn`, a per-block future map) and
  take its bytes or its failure; a request reads its own claimed blocks before it waits, so two requests never wait
  for each other; a refused If-Match fails every waiter, each looks the version up and the new version is read once
  again. `joined=` added to the `s3=cacheClosed` line. Tests (`S3CacheEndpointTest`, fake S3 with 300 ms latency,
  4 readers): one GET for 2 blocks (4 before the change), 2 GETs across a rewrite (8 before). Local s3 module 54/54 +
  checkstyle + spotbugs green. Package run 40491054544 green: pre-release `server-1.0.0-8625e28f08cd`. **Stand** (with
  the item 17 round): note `joined=` at the 32-client step with `cacheMegabytes=1024`. Next: item 15 stand + close;
  17 (b) lakeFS through the cache or (d) metrics; then item 16 / 19.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete; the priority note's two sessions have
  passed), 18 for its node-to-node decision, so item 17 (d) (b28fedf): S3 read cache metrics. New SPI 1.3
  (additive): `StoreContext.metrics()` returns `PluginMetrics` (default: publishes nothing); a plugin registers a
  `MetricSource` of unlabelled `arrowflight_*` `MetricSample`s (counter names end in `_total`), read on every scrape of
  `/metrics`; a name the server or another source already shows is left out, a throwing source is skipped. The shared
  cache endpoint registers at start and unregisters with its last route: `arrowflight_s3_cache_capacity_bytes`,
  `_used_bytes`, `_blocks`, `_hits_total`, `_misses_total`, `_evictions_total`, `_joined_total`, `_s3_reads_total`,
  `_s3_read_bytes_total`, `_s3_lookups_total`. s3 plugin descriptor `spi=1.3`. Tests:
  `MetricsServiceTest.exposesPluginMetricsWhileRegistered`, `S3CacheEndpointTest.metricsCountBlocksAndRequestsToS3` /
  `theSharedEndpointPublishesItsMetricsWhileItRuns`, `S3IntegrationTest.theReadCacheServesEveryConnectionOfTheNode`
  (hits on the endpoint), `SpiTest`. Local: spi + s3 module + server metrics/plugin/S3 tests, checkstyle, spotbugs
  green (S3IntegrationTest needs the httpfs extension: CI only). Package run 40507196974 (push run 40507189613
  superseded): build + package green (server 783 / 2 skipped), pre-release
  `server-1.0.0-b28fedf9edbf`. **Stand** (with the item 17 round): scrape `/metrics` during the
  32-client step with `cacheMegabytes=1024`, compare hits/misses/`s3_reads_total` with the `s3=cacheClosed` line.
  Next: item 15 stand + close; 17 (b) lakeFS through the cache; then item 16 / 19.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete), 18 for its node-to-node decision,
  so item 17 (b) (752e272): lakeFS through the read cache. New public `S3ReadCache` in the s3 plugin (opens a route
  from a namespace's `cacheMegabytes` / `cacheCheckSeconds`, contributes the cached secret); the s3 provider uses it,
  the lakefs provider opens a route for `s3://<repository>` (the DuckDB secret's scope; pinned commits are immutable
  keys). Plugins load in their own class loaders, so the lakefs cache is a separate instance: its log lines and
  metrics carry `lakefs` (`lakefs=cacheOpen`, `arrowflight_lakefs_cache_*`; the same names would be dropped as
  duplicates by `/metrics`); with both on, the two sizes together should stay below half of `-Xmx` (each is checked
  alone; documented in START-NOTES). Fix in both caches: a miss GET whose answer carries another ETag than the
  looked-up version is refused like a 412 (a gateway that ignores If-Match could otherwise mix versions within
  `cacheCheckSeconds`; `S3CacheEndpointTest.aStoreThatIgnoresIfMatchIsNeverMixedEither` fails without it). lakefs
  descriptor `spi=1.3`. Tests: `S3CacheEndpointTest` (+2), `LakeFsIntegrationTest.duckDbReadsThePinnedCommitThroughTheReadCache`
  (second connection 0 GETs to the gateway, moved branch read at its new commit, lakefs metrics; needs httpfs: CI).
  Local: s3 58 / lakefs 15 + checkstyle + spotbugs green, server LakeFs/S3/plugin/metrics tests 25 green. Package run
  40525341020 (push run 40525325992 cancelled in its favour): build + package green (server 784 / 2 skipped, the new
  lakeFS IT ran), pre-release `server-1.0.0-752e272b3ab6`. **Stand** (optional, with the item 17 round):
  lakeFS SF1 per commit with `arrowflight.lakefs.cacheMegabytes=1024` vs off. Next: item 15 stand + close; then item 16 / 19
  (17 (a) waits for the local-disk question).
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete), 16 is a stand measurement (S4 open
  question), 17 (a) waits for the local-disk question, 18 for node-to-node calls, so item 19 (04e5580): size-aware
  `duckDbThreads` default (approved in stage 2). Unset or 0 = `availableProcessors / 4`, clamped to 2..8 (container
  CPU limits count: Java 21 reads the cgroup quota); explicit values unchanged, negative refused at startup; bundled
  `arrowflight.properties` leaves it empty; new INFO line `duckdb=threads perConnection= availableProcessors=`. Basis:
  item 15's local c32 run (4 cores: p50 64-69 ms at 4 threads, 57 at 2) and TUNING's 4 as balanced on the stand's
  host size. Tests: `ConfigAdapterTest` (formula 1/4/11/12/16/32/128 cores, unset and 0 = formula, negative refused,
  bundled defaults). Local: ConfigAdapterTest, DuckDbAdapterTest, GoldenDuckDbSetupTest + checkstyle + spotbugs green.
  Package run 40536373045 (push run 40536363011 cancelled in its favour): build + package green, pre-release `server-1.0.0-04e558056068`. **Stand:** see stage 2 item 19.
  Next: item 15 stand + close; item 16 / 19 stand rounds; 17 (a) and 18 wait for answers.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete; the priority note's two sessions
  have passed), 16/0h are stand measurements, 17 (a) and 18 wait for answers, so item 2 (iii) (4e77c6b): position
  deletes over many data files. `CatalogSources.deletesAppliedSource` wrote one UNION ALL branch per data file with
  position deletes, each re-reading all its position delete files; after a MERGE (one delete file over many data
  files) that is O(files) branches and reads. Now data files with the same delete files are one `read_parquet`
  (`file_row_number = true`), anti-joined to the position deletes read once and mapped to the list index by a
  `VALUES (normalised location, i)` join on DuckDB 1.5's `file_index` virtual column; a single file (the partial-mode
  ticket read) and tables with a column named `file_index` keep the per-file SQL. Local (DuckDB 1.5.6, 500 files x
  2000 rows, one shared position delete file, `count/sum WHERE v = 3`): prepare 700-800 -> 17-21 ms, run 1200-1240 ->
  49-53 ms, same answer. Test: `CatalogSourcesDeletesTest.manyFilesSharingTheirDeletesReadInOneBranch` (40 files,
  `file:` and bare paths, deletes naming a file outside the plan, an equality delete, a subset, the `file_index`
  fallback; ids vs Java-computed). Local: CatalogSources/Catalog/Iceberg tests 44 green + checkstyle + spotbugs.
  Package run 40544759257 (push run 40544741781 cancelled in its favour): build + package green, pre-release
  `server-1.0.0-4e77c6bda59a`. **Stand:** item 2 Stand.
  Next: item 15 stand + close; stand rounds of 16 / 19 / 2; 17 (a) and 18 wait for answers.
- 2026-10-27 (cloud session): item 15 still waits for the stand, so stage-2 item 16 (single-stream scan opt-ins as
  defaults). New `ScanThroughputPerfTest` (tag `perf`, 166a093; numbers in `docs/dev/TUNING.md`): one client, full scan
  over Flight SQL, complete mode, DuckDB 1.5.6, 6 M rows / 8 files, 4 cores, variants in both orders. Answers equal in
  every variant; `duckDbPreserveInsertionOrder=false` is slower (8 threads 234-246 vs 346-367 MB/s, 4 threads -5..-10 %,
  same 92 batches, so inside DuckDB); `duckDbStreamingBufferSize=64MiB` +5-15 % (4/16 MiB noise). No default change;
  item 16 stays open for the stand round (see item 16). CI run 40565455791 green (no runtime change, no pre-release). Local Maven: the wrapper download got HTTP 429,
  system `mvn` 3.9.11 works.
  Next: item 15 stand + close; stand rounds of 16 / 19 / 2; 17 (a) and 18 wait for answers.
- 2026-10-27 (cloud session): item 15 still waits for the stand (code complete), 16/19/2/0h are stand rounds, 17 (a) and
  18 wait for answers, so optional item 3 (a) (b7be8d1): Iceberg time travel in partial mode in parts. A partial query
  that reads one catalog table with one `FOR VERSION/TIMESTAMP AS OF` clause and nothing else (no join, subquery, CTE,
  set operation: exactly one SELECT) is planned like a current-snapshot query: tickets carry the query without its
  clause and file entries of the travelled snapshot (its plan ID pins that snapshot's schema; executors already
  accepted any snapshot ID, so ticket format and older executors are unaffected); the partial describe binds against
  that snapshot (`ExecutionService.travelledSchema`), so the stream schema equals the FlightInfo schema (it did not
  before for an unaliased `count(*)`: complete describe says `count_star()`). Anything else, refused points and
  snapshots not readable file by file keep the complete answer and its errors. Test:
  `IcebergCatalogIntegrationTest.timeTravelInPartialModeIsReadInParts` (hadoop + REST: located endpoints, answers and
  columns = complete, deletes of the old snapshot applied file by file, joins/subquery/UNION/two clauses complete).
  Local: Iceberg IT + QueryPlanner/FlightSqlProducer/ExecutionService/TimeTravel tests (145) + checkstyle + spotbugs
  green (extensions from `ci-assets`; unpack the .tar.zst with python3.13 `zstandard`, no `zstd` binary here).
  Package run 40582448194 (push run 40582437183 cancelled in its favour): build + package green, pre-release
  `server-1.0.0-b7be8d166498`. **Stand (optional):** one Trino/StarRocks read of an Iceberg table `FOR VERSION AS OF`
  in partial mode (expect one endpoint per node, same answer as complete mode).
  Next: item 15 stand + close; stand rounds of 16 / 19 / 2; 17 (a) and 18 wait for answers; optional 3 (b)/(c).
- 2026-10-27 (cloud session): stage 3 item 20 step 1 - opt-in ZSTD compression of result streams (6ca7352). New
  middleware `StreamCompression` reads `arrow-compression` per call (none/zstd; unknown values and `lz4` are
  INVALID_ARGUMENT, never ignored) or the server default `flightCompression=none`; `CompressingStreamListener` puts
  a codec-aware unloader into Flight's stream listener after it started (Flight Java has no codec hook; the
  protected `unloader` field is set by reflection, plain batches if that ever fails). Batches below
  `flightCompressionMinBytes` (64 KiB) go plain; after 4 compressed batches shrinking less than 10 % the stream goes
  plain. Arrow's codec already sends a buffer raw when it does not shrink. New dependency `arrow-compression`
  (zstd-jni excluded, parquet's 1.5.7-15 kept; commons-compress 1.28.0 now compile scope). SpotBugs needed a
  REC_CATCH_EXCEPTION exclusion on `HadoopArrowFlightServer.start` (flagged once the middleware joined the builder
  chain; the catch-all log + exit is deliberate). Measured: commons-compress LZ4_FRAME is unusable (one 8 MiB buffer
  did not finish in 2 min; the first IT run took 554 s because of it) - lz4 deferred to step (b). Tests:
  `StreamCompressionTest` (codec names, header vs default, settings, large/small batches, IPC round trip, give-up)
  and `StreamCompressionIntegrationTest` (120k rows of mixed types incl. list/struct/decimal/NULLs: zstd answers =
  plain in partial and complete mode, compressed counter moves; no header / `none` stays plain; small answers plain;
  `gzip` refused). Local: those + ConfigAdapter/MetricsService/HadoopArrowFlightServer/FlightSqlProducer tests (98)
  + checkstyle + spotbugs green. CI: package run 40587941135 failed (`LibsSetTest`: arrow-compression's
  commons-compress pulled commons-io out of the provided libs set into the jar); fixed in 85aaf46 by excluding
  commons-compress (only Arrow's LZ4 codec needs it); package run 40589347178 green, pre-release
  `server-1.0.0-85aaf4604d9a`. No local throughput numbers yet
  (no netem here): **Stand / screening:** with the pre-release, a pyarrow or ADBC client sending
  `arrow-compression: zstd` at 10 ms / 1 Gbit vs plain (MB/s, server CPU); level 1 vs 3.
  Next: item 20 (b)-(f), then item 21.
- 2026-10-27 (cloud session): item 20 step (b) done (d22cdac): LZ4 stream compression. `arrow-compression: lz4`
  (`lz4_frame`, `lz4-frame`) and `flightCompression=lz4` were refused; new `Lz4FrameCodec` (Arrow LZ4_FRAME) writes
  standard LZ4 frames (independent 4 MiB blocks, no checksums) with lz4-java's JNI compressor straight between
  direct Arrow buffers; lz4-java comes from the runtime libs set (still `provided`, LibsSetTest unchanged), `lz4` is
  refused if it is missing. Frames checked both ways against commons-compress (what Java Flight clients decode
  with; it is already on the server's compile class path) and in `StreamCompressionIntegrationTest` (partial +
  complete). Local (4 cores, opt-in `StreamCompressionPerfTest`, 8 MiB of random longs 0..999, one thread): LZ4
  ~510 MB/s compress (ratio 2.6) vs ZSTD level 1 ~330 MB/s (ratio 5.0); a first version through
  `LZ4FrameOutputStream` + byte arrays did ~320 MB/s. Push run 40596424406 cancelled in favour of package run
  40596456091 (green: build 8 min + package 2 min), pre-release `server-1.0.0-d22cdaccb4e1`. **Screening:** lz4 vs
  zstd vs plain at 10 ms / 1 Gbit with a pyarrow/ADBC client (MB/s, server CPU). Next: item 20 (c)-(f), then item 21.
- 2026-10-27 (cloud session): item 20 step (c) done (ba4139a): Flight SQL session option `arrow-compression`.
  SetSessionOptions / GetSessionOptions / CloseSession were UNIMPLEMENTED (additive change; ListActions now lists
  them). New `FlightSessions` (own store, not Arrow's `ServerSessionMiddleware`: that one fails every call with
  NOT_FOUND when the cookie is unknown - after a restart, or a cookie the JDBC driver forwards to another cluster
  node - and never expires sessions). Ours: cookie `arrow_flight_session_id`, unknown/expired/other-identity
  cookies ignored (call runs with header or server default; compression is never a correctness option),
  sessions bound to `peerIdentity()`, `flightSessionIdleSeconds` (3600) and `flightSessionMax` (10000, LRU)
  per node. Only option `arrow-compression` (none/zstd/lz4, empty = unset); others INVALID_NAME, bad values
  INVALID_VALUE. Precedence: header > session > `flightCompression`. Sessions are node-local: a DoGet on another
  node gets the header/default codec (documented in README). Tests: `FlightSessionsTest` (cookie parsing,
  identity, expiry, LRU cap, close), `StreamCompressionTest` (precedence, settings),
  `StreamCompressionIntegrationTest.sessionOptionCompressesTheSessionsReads` (Java FlightSqlClient with cookie
  middleware: zstd answers = plain in both modes, header `none` wins, `gzip` INVALID_VALUE keeps zstd, `catalog`
  INVALID_NAME, CloseSession -> plain, stale cookie does not fail). Push run 40603753406 superseded by package run
  40603766088 (green), pre-release `server-1.0.0-ba4139a2eb93`. Next: item 20 (d)-(f), then item 21.
- 2026-10-27 (plugins lane, FYI core lane): CI run 40587941135 (head 6ca7352) is red on one test only,
  `LibsSetTest.setHoldsOneVersionPerLibraryAtTheFloors` ("commons-io missing"): with 6ca7352's `arrow-compression`
  dependency the server's provided libs set (`dependency:list -DincludeScope=provided`) loses commons-io 2.16.1 (62 -> 61
  entries, checked locally with the server pom of 600eb08 vs now, same hive pom). Not fixed by the plugins lane (core
  scope). Also seen once: `S3CacheEndpointTest.aChangedObjectFailsEveryWaiterAndIsReadAgainOnce` 3 GETs instead of 2
  (run 40586746160, timing; passes locally 3/3).
- 2026-10-27 (plugins lane, FYI core lane): core commit 08966aa - plugin descriptor `share` is now a list of `hadoop`
  and `arrow`; `share=arrow` makes `PluginClassLoader` take `org.apache.arrow.*` from the server (and refuses plugin
  jars that carry Arrow classes). Additive, existing descriptors unchanged; the hive plugin uses `share=hadoop,arrow`
  for its ORC reader (P1). The S3CacheEndpointTest timing note above did not recur in run 40589347178.
- 2026-10-27 (plugins lane, FYI core lane): 9c6267c - s3 read cache (`S3CacheEndpoint.blocks`) claims a missing
  span's blocks under one lock (suspected cause of the `S3CacheEndpointTest` GET-count flake; not reproduced
  locally). Run 40594636655 green.
- 2026-10-27 (plugins lane, FYI core lane): SPI 1.4 (6884223, additive: `ReadSpec.ArrowStream`, `ArrowScan`,
  `Catalog.exportArrowScan`) and core commit e3e22bf - new `catalog/ArrowStreamScans` (per-reference DuckDB Arrow
  streams), `SpiCatalog.exportArrowScan` delegation, `CatalogSources.filesSource` refuses `ArrowStream` snapshots.
  Not wired into execution yet; next plugins-lane step touches `ExecutionService` (partial path), `QueryPlanner`
  (`shipValues`) and the complete-mode reference rewrite next to `CatalogViews.timeTravel` - small, own commits.
- 2026-10-28 (plugins lane, FYI core lane): core commit (P1 step 2 (b) part 2 (1)) - partial mode reads catalog
  tables whose snapshot is `ReadSpec.ArrowStream`: `ExecutionService.readCatalogFiles` -> `streamArrowScan`
  (`ArrowStreamScans` on the thread's DuckDB connection, closed in `finally`), new `DuckDbAdapter.streamSqlOnce`
  (prepared per run, not cached, parse check not remembered, no changed-file retry), new
  `catalog/ArrowScanRequests` (columns + predicate hints), `shipsPartitionValues` used by `QueryPlanner` and
  `ticketFiles`, describe via `CatalogViews.declaredColumnsSource`. Parquet/Iceberg paths unchanged (only
  `partialSql` extracted). No plugin returns ArrowStream yet.
- 2026-10-28 (plugins lane, FYI core lane): core commit 53c4d71 (P1 step 2 (b) part 2 (2)) - complete mode reads
  catalog tables whose snapshot is `ReadSpec.ArrowStream`: no view for them (marker in `CatalogViews.refresh`); new
  `CatalogViews.arrowStreams(sql, scans)` rewrites their schema-qualified FROM references (new
  `services/TableReferences` on `TimeTravelClause`'s tokenizer, now package-visible) after `timeTravel`; new
  `DuckDbAdapter.streamCompleteOnce` (views applied, uncached prepare, `bindParameters` extracted from
  `streamComplete`); `ExecutionService.readComplete` / `completeSchema` / `completeParameterSchema` call it.
  Without such references the SQL and the path are unchanged (`ArrowStreamScans.close` no-op without streams).
- 2026-10-28 (cloud session): item 20 steps (d) and (e) done (23e36ae, no runtime change, no pre-release).
  (e) `CompressionClientsIntegrationTest` (integration tag): an in-process server, a mixed-type table (120k rows:
  bigint, int, nullable text, decimal, double, date, timestamp, bool, list, struct) read by
  `src/test/resources/python/compression_clients.py` through pyarrow Flight (C++; Flight SQL command encoded by
  hand) and the ADBC Flight SQL driver (Go; headers as `adbc.flight.sql.rpc.call_header.*`), each with no header,
  `none`, `zstd`, `lz4`, in partial and complete mode: answers equal the client's plain answer, and per client the
  server's compressed-batch counter rises (so both really asked and decoded). dev-ci.yml installs pyarrow 26.0.0 +
  adbc-driver-flightsql/-manager 1.13.0 in a venv and passes `-Dpython.it.executable`; without it the test is
  skipped. (d) START-NOTES: compression opt-in bullet + what our patched JDBC driver needs (bundle
  arrow-compression + zstd-jni (+ commons-compress) relocated like its Arrow classes with the codec factory
  service file merged; the driver already sends unknown URL properties as headers, so `?arrow-compression=zstd`
  is enough) - for the coordinator, the driver repo is not touched here. Push run 40609399809 green (server 831
  tests, 2 skipped as before = the new test ran). Next: item 20 (f), then item 21.
- 2026-10-28 (cloud session): item 20 step (f) done (cadd1ac + b492228), item 20 closed. The buffers of a large
  compressed batch are compressed side by side by the stream's thread plus up to `flightCompressionThreads` - 1
  helper threads shared by all streams (`StreamCompression.ParallelWork`, daemon pool, idle threads end after 30 s;
  only buffers >= 128 KiB earn a helper; largest first; the stream waits for all, so no extra batch is held and the
  outbound budget (0f) is unchanged; on a codec error every buffer is released and the error is thrown). Default
  0 = one thread per core, at most 8; 1 = serial as before; batches are byte for byte the serial ones. Only clients
  that ask for compression are affected (no wire or default change for others). Tests: `StreamCompressionTest`
  (parallel batch == serial batch for zstd and lz4 and decodes; failure releases all buffers; rejected helpers;
  settings), integration tests run the parallel path by default. New perf test `CompressionThroughputPerfTest`
  (one complete-mode stream, 3 M lineitem-like rows, best of 3; Arrow MB/s, process CPU, ratio) and manual
  workflow `compression-perf.yml` (unthrottled, then `tc netem delay 10ms rate 1gbit` on lo = 20 ms RTT). Run
  40613018399 on 4 cores, throttled: plain 90 MB/s, zstd 429 MB/s (serial and parallel equal: link-bound, ~88 MB/s
  on the wire), lz4 178; unthrottled: plain 640, zstd 473 serial -> 645 parallel, lz4 187 (Java client's
  commons-compress lz4 decoder is the bottleneck). Caveat: the synthetic data compresses 4.9x; real TPC-H lineitem
  will be lower, so the screening repo's number decides the 264 MB/s goal. Locally (4 cores, no netem) zstd 209 ->
  314 MB/s. Package run 40611555433 green (push run 40611545280 superseded), pre-release `server-1.0.0-cadd1aca9c23`;
  first perf run 40611557966 failed to fork (`surefire:test` skipped the JaCoCo argLine, fixed in b492228). Next: item 21.
- 2026-10-28 (cloud session): item 21 step 1 (881b7c6). New perf test `SmallQueryThroughputPerfTest` (1/8/32 clients,
  point lookup + filtered count via prepare/GetFlightInfo/DoGet/close; q/s, p50/p95, CPU per query by thread group).
  Profiled under `taskset -c 0,1` with JFR and per-phase thread-CPU probes (temporary, not committed; async-profiler
  was not allowed in the session). Breakdown and next steps in item 21. Cut: GetFlightInfo's registry + heartbeat
  reads on a one-member cluster (`ClusterService.alone()`, local member list), the Jackson tree of the per-DoGet
  execution-path event (hand-written, byte-equal to Jackson's text - test), `Mac.getInstance` per ticket (one per
  thread), `String.format` per binary qid (same ids - test). Local A/B twice, same session, JaCoCo off: c8 159/161 ->
  181/195 q/s, c32 218/227 -> 247/254 q/s, CPU/query c8 12.3 -> 10.4 ms. No wire, setting, answer or log-text
  change. Found: per-query DuckDB threads cannot adapt to load (`lock_configuration`) - Open question "Item 21 (b)";
  `duckDbThreads=1` is +9 % at c8 locally. Push run 40618147100 cancelled in favour of package run 40618153054
  (green), pre-release `server-1.0.0-881b7c62b373` for the screening repo (suggest also a round with
  `-DduckDbThreads=1`). Next: item 21 (c)/(d), or item 22 if the screening shows the gap closed.
- 2026-10-28 (cloud session): item 21 (d), measurement only. `SmallQueryThroughputPerfTest` got
  `-Dperf.client=statement` (plain GetFlightInfo + DoGet). Local, `taskset -c 0,1`, JaCoCo off: prepared c1/c8/c32
  118/276/317 q/s (CPU 12.4/6.7/6.0 ms per query), statement 135/316/350 (10.3/5.9/5.4). JFR (jcmd-started; the
  surefire fork never dumps on exit) + a standalone DuckDB JDBC bench: the Flight executor's ~4.5 ms per query is
  DuckDB prepare + execute + Arrow export (~4 ms, same as plain DuckDB) + the describe of the new text (~0.5 ms);
  no Java hot spot left. No server change; findings and the remaining levers in Open question "Item 21 (d)".
  Test-only change, push run 40622807155 green; no pre-release (no runtime change). Next: item 22 (one scan in 4-8 parallel streams) while the screening
  measures `server-1.0.0-881b7c62b373`.
- 2026-10-28 (cloud session): item 22 step 1 (e9f0fd3). New perf test `ParallelScanPerfTest`. Found on 2 cores:
  complete mode is always one stream (parallel endpoints need partial mode); per-GB server CPU grows with parallel
  endpoints because each runs its own DuckDB with `duckDbThreads` threads (plain DuckDB JDBC: 4 instances x 2 threads
  ~830 MB/s at 2.1-2.6 s CPU/GB, x 1 thread ~1270 MB/s at 1.5 s/GB). Added opt-in `duckDbThreadsUnderLoad`
  (default 0 = off; item 21 (b) option 3): a second, low-thread DuckDB connection per worker for DoGets that start
  while running DoGets x `duckDbThreads` > cores. Standalone server pinned to 2 cores, pyarrow client on 2 other cores,
  partial mode, 16 files / 6 M rows: 4 endpoints 712 -> 792 MB/s (server CPU -13 %), 8 endpoints 579 -> 611 (-6 %),
  1 stream unchanged. Zero-copy Flight writes inconclusive (follow-up (d)). Tests: `DuckDbAdapterTest` (switch only
  under load, back after; off when 0 or >= duckDbThreads), `ConfigAdapterTest`, `ThreadsUnderLoadIntegrationTest`
  (same answers in both modes with 4 parallel endpoints). Package run 40631441911 green on 1f600b9 (my commit + a
  plugins-lane test commit), pre-release `server-1.0.0-1f600b930eda`; push run 40630875352 and first package run
  40630892523 cancelled (concurrency group). Screening: one scan in 4/8 partial-mode endpoints
  (`endpointsPerServer`) with and without `-DduckDbThreadsUnderLoad=1`. Next: the maintainer's S3 small-query p95 bug
  (bug first), then item 22 (b)-(d).
- 2026-10-28 (cloud session): maintainer's bug first, S3 small-query p95 (4bb6441). Confirmed the suspect locally:
  `SmallQueryThroughputPerfTest` got `-Dperf.store=s3` (table on the fake S3 behind the real s3 plugin, latency per
  request `-Ds3.perf.latencyMs`); 4 cores, prepared point/count queries, 2 vs 4 DuckDB threads, twice each: at 2 ms
  c1 p95 48/47 vs 34/37 ms, c8 p95 76/79 vs 66/70; at 10 ms c1 107/107 vs 63/66, c8 122/125 vs 104/99; p50 about
  equal; c32 q/s 237-246 at 2 threads vs 184-207 at 4 (in-process fake S3 + clients saturate the CPU). Fix: with
  `duckDbThreads` unset/0 and `dataDir` on s3/s3a/s3n/lakefs the default is max(4, cores / 4), at most 8; local/HDFS
  and explicit values unchanged (`ConfigAdapterTest.duckDbThreadsDefaultKeepsFourOnObjectStores`). Also: unset
  `-Dperf.threads` in that perf test now means the server's default (was the helper's 1 thread). Package run
  40635098385 green, pre-release `server-1.0.0-4bb6441569be`; push run 40635080394 cancelled (concurrency group).
  Screening: S3 small queries c8/c32 vs `7562a5bdb7b9`, local disk unchanged. New Open question "S3 thread default".
  Next: item 22 (b)-(d) per stage 3 order (or 3b item 17 (e)).
- 2026-10-28 (plugins lane, FYI core lane): core commit d5d5466 (P1 step 2 (f)) - `ArrowScanRequests.columns` no
  longer takes a multiplication's `*` for `SELECT *` (Arrow-stream tables only, i.e. Hive ORC with
  `hive.orcTables`); stars that may select columns still read every column. Test `ArrowScanRequestsTest` 7/7.
- 2026-10-28 (cloud session): item 22 (c) (db66d64). Opt-in `duckDbProducingStreams` / `DUCKDB_PRODUCING_STREAMS`
  (default 0 = no cap): a fair semaphore (`ProducingStreamGate`) that a DoGet holds only while DuckDB executes its
  query or loads its next batch, released before the client/budget wait (`streamPrepared`, i.e. every DuckDB stream,
  both result modes); a waiting stream whose client cancels ends with CANCELLED. Found on the way: the test helper's
  `QueryPlanner` ignored `endpointsPerServer`, so in-process "endpoints" runs of `ParallelScanPerfTest` and
  `ThreadsUnderLoadIntegrationTest` were one stream (item 22 step 1's numbers came from the external-server pyarrow
  runs, so they stand); fixed, the integration tests assert the split. Local (4-core box, `taskset -c 0,1`,
  `duckDbThreads=2`, in-process client sharing the 2 cores, 6 M rows / 16 files, two rounds, median MB/s): off 4 ep
  352/346, 8 ep 310/330; value 1 326/339, 335/335; value 2 326/371, 381/397 (CPU 6.2/5.8 -> 5.0/4.9 s/GB). So value
  2 (= cores / duckDbThreads) closes the 8-vs-4 gap here; value 1 is neutral. Tests: `ProducingStreamGateTest`,
  `ProducingStreamsIntegrationTest` (same answers with cap 1 in both modes, plus one client reading 4 endpoints in
  turn on one thread), `ConfigAdapterTest`. My push run 40639577758 and package dispatch 40639585513 were cancelled
  by the plugins lane's pushes (concurrency group); their package run 40641171065 on 9506620 (contains db66d64) is
  green: pre-release `server-1.0.0-9506620bb170`. Screening: one partial-mode scan in 4/8 endpoints on 2 CPUs with
  `-DduckDbProducingStreams=2` (alone and with `-DduckDbThreadsUnderLoad=1`) vs `7562a5bdb7b9`. Next: item 22 (d)
  (zero-copy writes on the DuckDB stream path), or 3b item 17 (e).
- 2026-10-28 (maintainer, stand p45f, 3 rounds x 7, pnew method): 45fc0a9e6e02 vs 27f583adccd7 same session, HDFS t4: small c1 p50 JDBC 0.87 / ADBC 0.83, c8/c32 noise, SF10 JDBC 0.90, Trino/scan equal; S3 t8 SF10 22/22 x3 (ADBC c32 53-94 errors per round = item 0g port exhaustion on 45fc, which predates 6acc9cc connection caching; unchanged vs 27f5); 3 nodes heavy4 3.6 s vs 5.2 s (57d2) -> item 0h closed; 0 FAIL in 21 rounds (q18 Trino heap NO-RESULT on 3 nodes as before).
- 2026-10-28 (cloud session): item 17 (e), S3 read cache memory and large scans (99113c9). Cause of most of the extra
  RSS: each cached 1 MiB block was one `byte[]`, a humongous G1 object occupying a whole 2 MiB region at `-Xmx3g`
  (local check: 256 MiB of 1 MiB arrays = 512 MiB heap, in 256 KiB pieces = 256 MiB), so `cacheMegabytes=1024`
  held ~2 GiB and pushed the heap to `-Xmx`; each miss GET (up to 64 blocks) was also buffered whole by the SDK
  (`getObjectAsBytes`), copied by `asByteArray` and copied again per block. Fix: blocks in 256 KiB pieces, misses
  streamed from S3 into them (a store ignoring Range still answered right - new `FakeS3.ignoreRange`). Admission:
  measured on the fake S3 (lineitem-like, 2 x 1.2 M rows, DuckDB 1.5.6, 2/4/8 threads) that request size cannot
  tell scans from small queries - scans read column chunks of 2 KiB-3 MiB, a `SELECT *` point lookup one 4.5 MiB
  row group - so no size rule; instead opt-in `arrowflight.s3.cacheAdmission` / `arrowflight.lakefs.cacheAdmission`
  = `always` (default) | `reuse` (kept on a second miss within the last N not-kept names, N = cache blocks; metric
  `*_cache_not_admitted_total`). Not measured here: SF10 timing and real RSS (no stand). Tests:
  `S3CacheEndpointTest` (pieces, reuse admission with scans through a 4-block cache, ignore-Range),
  `S3IntegrationTest.readCacheAdmissionOnReuseKeepsWhatIsReadAgain`. Package run 40645727394 green, pre-release
  `server-1.0.0-99113c98c1c3`; push run 40645716991 cancelled (concurrency group). Screening: the cache run with
  `cacheMegabytes=1024` (RSS, SF10, repeated small queries) with `cacheAdmission` always and reuse vs off. New Open
  question "Read cache admission default". Next: item 22 (d) (zero-copy writes on a quiet runner) or item 18 step 2.
- 2026-10-28 (cloud session): item 22 (d) done (78a2720): opt-in `flightZeroCopyWrites` /
  `arrowflight.flight.zeroCopyWrites` / `FLIGHT_ZERO_COPY_WRITES` (default false, strict true/false). DuckDB result
  streams (`streamPrepared`, the only DuckDB stream path) call `setUseZeroCopy(true)` before start, so Flight wraps the
  exported batch buffers instead of copying them; checked in Arrow 19 that `ArrowMessage` retains them
  (`ArrowBufRetainingCompositeByteBuf`) and DuckDB's C-data import gives every batch new buffers, so a queued batch
  stays intact while the next is computed; the outbound budget still applies (gRPC on-ready threshold counts the
  bytes either way); a queued batch now sits in DuckDB's native memory instead of Netty direct buffers. Metadata and
  SqlInfo streams keep copying (they may reuse buffers; the global `arrow.flight.enable_zero_copy_write` stays unused).
  Tests: `ConfigAdapterTest`, `DuckDbAdapterTest.streamSqlUsesZeroCopyWritesOnlyWhenSet`,
  `ZeroCopyWritesIntegrationTest` (4 endpoints, batchSize 1024, readers pausing after the first batch, mixed types incl.
  lists/structs/decimals/nulls, partial + complete, plain + zstd: answers equal to a copying server). Local A/B
  (`ParallelScanPerfTest -Dperf.zeroCopyWrites`, `taskset -c 0,1`, in-process client on the same cores, 6 M rows,
  2 rounds x 3 runs): 1 stream 191/214 -> 193/228 MB/s, 4 endpoints 258/276 -> 250/264, 8 endpoints 243/234 ->
  245/268 at 8.05/8.34 -> 7.26/7.15 s CPU/GB - only 8 endpoints gains clearly, not a quiet runner. CI: my push run
  40651074736 and package dispatch 40651083243 were cancelled by the plugins lane's package dispatch 40651658732 on
  7f308a6 (concurrency group), which includes 78a2720 and is green (build + package): pre-release
  `server-1.0.0-7f308a6cdb4d` carries this change. Screening: `-DflightZeroCopyWrites=true` vs off at 1/4/8
  endpoints (MB/s, CPU, peak RSS). Next: item 18 step 2 (distributed complete mode).
- 2026-10-28 (plugins lane, FYI): core 6af7b87 - `FlightAuthenticationProvider.groups(identity)` (default none) and
  `RangerAuthorization.union`: Ranger's groups are the auth provider's groups plus the Hadoop group mapping (built-in
  providers add none, so unchanged); `ServerModule` got a 5-arg constructor (4-arg kept). Used by flight-auth-ldap
  group search (P2 step 2). Dev CI 40656572265 green, pre-release `server-1.0.0-e70d80bb7995`.
- 2026-10-28 (cloud session): maintainer's bug first, ADBC c8 tail (`4bb6441569be` vs `7562a5bdb7b9`). Not reproduced as
  a regression locally (4 cores: in-process `SmallQueryThroughputPerfTest` under `taskset -c 0,1`, 2 rounds x prepared
  and statement: new build better at p50/p95/p99, e.g. statement c8 p95 68.2/76.9 -> 60.5/62.6 ms; external server
  pinned to 2 cores, client on the other 2: statement c8 p95 61.9/54.0 -> 50.5/50.2, p99 78.8/71.4 -> 67.3/68.1).
  Added (4843cca, 4b47b0c, test/CI only): `-Dperf.server` / `-Dperf.dataDir`, p99 and max in that perf test; manual
  workflow `small-query-perf.yml` (baseline vs ref, each alone in a 2-CPU container by quota and pinned). Run
  40665245865 (statement client, 2 rounds): under `--cpus=2` both builds show a bimodal c8 distribution (p50 11-15 ms,
  p95 59-63 ms = CFS throttling stall), head p50 0.72-0.80x, p95 0.93-0.94x, q/s +22-29 %; pinned head p95 0.87-0.91x.
  So the screening's c8 p95 1.07 is the throttle stall's spread, not a server change; `duckDbThreads=4` changes nothing
  there. New Open question "Quota tails". Dev CI push run 40661672025 on 4843cca green; push run on 4b47b0c cancelled
  by the plugins lane, their dispatch 40665594250 on 1b3a7bb (contains it) green. No pre-release (no runtime change).
  Next: item 19b (3c, maintainer's new item) or the next stage-3 item per the order above.
- 2026-10-28 (lane 3 session): item 18 step 2 (lane 3 D1) merged into `main` (738d1e7): opt-in `distributedComplete`
  (default false) - complete answers of mergeable shapes are merged on the planning node from its partial endpoints,
  read from the nodes as the client's user (signed header `x-kestrel-internal-identity`, live members only). Core
  files touched: `FlightSqlProducer.getStreamStatement` (complete branch), `ExecutionService.readArrowParts`,
  `ClusterService.internalCallIdentity/liveServerUris`, `FlightSecurity.configure`, `HadoopArrowFlightServer`,
  `ServerComponent`, `CompleteAnswerMerge` (output names; ORDER BY qualified with `merged.`). Branch CI run
  40670031954 green. Details in `docs/dev/LANE3-STATUS.md`.
- 2026-10-28 (plugins lane, FYI): P4 step 1 - Hive text tables via the ArrowStream path, opt-in `hive.textTables`
  (c258adf, plugin only; core: one comment line in `arrowflight.properties`). Its push cancelled lane 3's dispatch
  40671772031 (738d1e7, same concurrency group); the plugins dispatch 40672085389 (package=true, includes 738d1e7)
  is green, pre-release `server-1.0.0-c258adf27dc9`.
- 2026-10-28 (cloud session): item 19b step 1 done (a9e43ca): DuckDB threads and memory by host size. New
  `HostLimits` (cores, container `memory.max` (cgroup v2, else v1) or the JVM's total memory, `-Xmx`, direct limit) and
  `DuckDbSizing`: with `duckDbMemoryLimit` unset each connection gets `memory_limit` = (memory - heap - direct - 15 %)
  / `duckDbMemoryConnections` (new, `DUCKDB_MEMORY_CONNECTIONS`, default cores / threads, at least 2), at least 1 GiB,
  at most 80 % of memory, written in MiB (DuckDB 1.5.6 accepts it, `DuckDbAdapterTest`); `duckDbMemoryLimit=none` =
  DuckDB's default as before. `duckDbThreads` default: cores / 4 in 2..16 (clamp was 8; S3/lakeFS >= 4), at most one
  per GiB of the connection limit (explicit or default), never below 2 - hosts up to 32 cores keep their thread count.
  Startup line `duckdb=sizing threads= memoryLimit= coreThreads= connections= budgetMiB= cores= memoryMiB= heapMiB=
  directMiB=`; the per-connection memoryLimit log is now debug. Profiles in `DuckDbSizingTest` (2c/6g -> 2 threads,
  1024MiB; 4c/16g -> 2, ~2.8 GiB; 16c/64g -> 4; 64c/512g -> 16, ~110 GiB; 64c/24g -> 3; unknown memory -> unset).
  Not measured locally (no perf change on <= 32 cores by threads; memory cap new everywhere). Push run 40673675988
  cancelled by the package dispatch 40673683569 (build + package green), pre-release `server-1.0.0-a9e43ca5e296`.
  Screening: TPC-H SF10 + load test on the 2c/6g container vs `7562a5bdb7b9` (1 GiB per connection now; see Open
  question "Item 19b expected connections"). Next: 19b step 2 (adaptive threads, opt-in) after the screening's
  numbers, or item 17 (a).
- 2026-10-28 (lane 3 session): D2 (a) merged into `main` (8d2006c): 3-node in-JVM test of distributed complete mode
  (`DistributedClusterIntegrationTest`, `CuttingRelay`; `TestFlightServerHelper` gains `hazelcastSeeds` and
  `sharedStorage`). Test only. CI 40681311340 green on `lane/distributed`. Details in `LANE3-STATUS.md`.
- 2026-10-28 (cloud session): 19b step 2 waits for the screening's numbers, so item 17 (a) (ea55a4f): disk tier of the
  S3 / lakeFS read cache, opt-in `arrowflight.<s3|lakefs>.cacheDiskPath` (absolute) + `cacheDiskMegabytes` (both, and
  `cacheMegabytes` > 0, else refused at start). `S3DiskCache`: blocks read from S3 also go to a write-behind queue (64
  blocks, dropped when full - a cache, never a wait) and one writer thread writes them as `<n>.blk` (tmp + atomic
  move) under `<path>/<kind>-cache/` (mode 700); LRU in bytes in an in-memory index with each file's CRC-32C; a block
  missing from memory is read from its file before S3 (in `readOwn`, after the single-flight claim, so concurrent
  misses still read once) and put back in memory; a damaged/short/deleted file is a miss (`errors`), never an answer.
  Files of an earlier run deleted at start, all at close; `<path>/<kind>-cache.lock` (tryLock) refuses a second
  server; WARN `cacheDiskSmall` when the file system has less free space than the cap. `cacheAdmission=reuse` gives
  the disk its own ghost list (cap / 1 MiB names). Metrics `arrowflight_<kind>_cache_disk_*` (10), `disk...=` in
  `cacheClosed`. Tests: `S3DiskCacheTest` (6: blocks dropped from memory come from disk with 0 GETs, damaged/deleted
  files read from S3 again, cap + LRU + oversize, lock/start-empty/foreign files kept, reuse admission, settings),
  `S3IntegrationTest.theReadCacheDiskTierServesWhatTheMemoryDropped` (DuckDB, 1 MiB memory + 64 MiB disk: repeated
  scan 0 GETs, files deleted at close; CI only - extensions.duckdb.org is blocked in the session). Not measured
  (no stand here). CI: my dispatches 40681442479 / 40681896929 / 40682559133 were cancelled by other lanes' pushes
  and dispatches (shared `dev-ci-main` concurrency group); the plugins lane's package run 40682965605 on 177dfe3
  (contains ea55a4f) green: server 907 tests / 2 skipped, pre-release `server-1.0.0-177dfe3e5716`. Stand/screening:
  see Next steps item 5. Next: 19b step 2 after the screening, or the stand rounds (items 15, 16, 19).
- 2026-10-28 (lane 3 session): D2 (b) + D2 (c) part 2 merged into `main` (ffcbabf, c7e436e): `DistributedCompletePerfTest`
  (`perf`), peer bytes / wait counters, and opt-in `distributedComplete` now fails over to an endpoint's backup
  locations before the single-node fallback. Only `DistributedComplete` and its tests changed. Details in
  `LANE3-STATUS.md`.
- 2026-10-28 (cloud session): item 19b step 2 done (fd9f62f): opt-in `duckDbThreadsWhenIdle` /
  `arrowflight.duckdb.threadsWhenIdle` / `DUCKDB_THREADS_WHEN_IDLE` (default 0 = off): each Flight worker opens on first
  use a further DuckDB connection with that many threads (capped at the cores; off when not above `duckDbThreads`); a
  DoGet that enters its query slot while no other runs on the node uses it to its end; later queries get
  `duckDbThreads`, or `duckDbThreadsUnderLoad` once the cores are taken (the "fewer under concurrency" half of step 2
  already existed). Same `memory_limit` as the other connections (README: ~1 GiB per thread, set
  `duckDbMemoryLimit` to match); startup line `duckdb=threads ... whenIdle=`, `DuckDbAdapter.queriesWhenIdle()`. Tests:
  `DuckDbAdapterTest` (alone -> 4 threads, next to it -> 2, third -> underLoad 1, cap/off rules), `ConfigAdapterTest`,
  `ThreadsUnderLoadIntegrationTest` (same answers off / under load / when idle / both, partial + complete). Not
  measured (no large host here); see item 3c for the stand. CI: push run 40691933422 cancelled by the catalogs lane's
  push; its run 40692394131 and my package dispatch 40693932375 on 207b74c failed in lane 3's
  `DistributedClusterIntegrationTest` (a different cut test each time, `mergedAnswers` 1 instead of 0): since D2 (c)
  part 2 a relay cut before the peer's schema fails over to a backup location and merges, which the two cut tests
  did not allow. Test-only fix 94ad610 (either exact outcome; merged only with `failovers() > 0`), passes locally
  3/3. **Lane 3: please check the fix matches your intent.** My push cancelled lane 3's package dispatch 40691235109;
  package run 40695407602 on 94ad610 (contains c7e436e and fd9f62f) green, pre-release `server-1.0.0-94ad61021d93`.
  Next: the screening's numbers (items 21/22/19b/17 (e)), then the stand rounds; no open code item left in stage 3.
- 2026-10-28 (cloud session): stage 3 has no open code step (all wait on the screening / stand), so backlog item 13 (c)
  (3042102): DuckDB's external file cache. Measured on DuckDB 1.5.6 (httpfs over a local HTTP range server and the
  fake S3): the cache lives in the connection's buffer pool and is evicted within `memory_limit` (200 MB limit, 330 MB
  read: 93-125 MiB resident; local files are not cached, only 256-byte header ranges). So since item 19b's default
  `memory_limit` it is bounded per connection; the node may hold that limit x live connections (an idle connection
  keeps its cache until it is closed). The stand's OOM kills were on builds without a default limit. Added: startup
  line `duckdb=externalFileCache perConnection= expectedConnections= expectedMiB= memoryMiB=` when the cache is on,
  WARN `duckdb=externalFileCacheUnbounded` with `duckDbMemoryLimit=none`; README / `arrowflight.properties` / TUNING
  text. Tests: `DuckDbSizingTest`, `S3IntegrationTest.theExternalFileCacheStaysWithinTheMemoryLimit` (64 MiB limit,
  8 x 30 MB files read twice: cache <= limit, the last file re-read without GETs; 3/3 locally). Default unchanged
  (off). Note: a 64 MiB limit OOMs a 4-thread scan of 8 such files with the cache on or off, so that is DuckDB's
  operator memory, not the cache. Dev CI push run 40702582891 green. No pre-release (log lines only).
  Tip for later sessions: S3/httpfs tests run in the session: download `ci-assets` asset
  `duckdb-extensions-v1.5.6.tar.zst` with curl from the release URL, extract it with Python `zstandard` (no zstd
  binary here), set `DUCKDB_HTTPFS_EXTENSION`, build `flight-plugin-s3` (`install -DskipTests`), then run the tests
  with `-DexcludedGroups=perf`.
  Next: the screening's numbers (items 21/22/19b/17 (e)), then the stand rounds; other code candidates: item 3 (c)
  (check `iceberg_scan(..., snapshot_from_id =>)` on 1.5.6 for the refused snapshots), item 1b libs pruning (risky
  without a stand: Ranger needs Jersey).
- 2026-10-28 (maintainer, laptop stand p19b): 19b step 1 measured vs 7562a5bdb7b9 under container limits (4c/8g, 8c/16g, 16c/24g, -Xmx3g, direct 2g; ADBC + raw Flight, HDFS SF10 + S3 pair, 3 rounds each, 0 OOM, 22/22). `duckdb=sizing` shows container cores/memory. Chosen threads 2/2/3, memory_limit 1024/2201/3942 MiB. SF10 17.95/17.94/13.43 s vs 10.71/10.73/9.92 (1.35-1.7x slower); 4 threads + 1 GiB limit 10.11 s (limit neutral, RSS unchanged 3.2-3.9 GB). t8/t16 SF10 -23/-20 % but small c8/c32 p50 1.6-3x worse, RSS +27 % at t16. -> bug-first note.
- 2026-10-28 (lane 3 session): D2 (c) part 1 merged into `main` (eb82020): `DistributedTwoProcessTlsTest`
  (`integration`, two server JVMs with TLS + token provider, distributed complete answers equal DuckDB's, merged from
  both nodes; no-token and forged internal identity refused). Core change, additive and small: optional
  `dataDirShared` / `FLIGHT_DATA_DIR_SHARED` (default false) declares a local data directory a mount every node reads
  (`HadoopDataStore` / `HadoopDataStoreProvider` / `StoreRegistry`); README + CHANGELOG. Lane 3 checked 94ad610 (the
  cut tests of `DistributedClusterIntegrationTest`): it matches the intent - a cut before the peer's schema fails
  over and merges, after it falls back, and the answer stays exact either way. Package run 40715095069 green,
  pre-release `server-1.0.0-2cfa23eb62f9`. Details in `LANE3-STATUS.md`.
- 2026-10-28 (cloud session): stage 3 still waits on the screening, so backlog item 3 (c) (411e804): Iceberg time
  travel to snapshots that cannot be read file by file (deletion vectors, renamed nested fields, columns without field
  ID, other `completeReason`s) is no longer refused: `CatalogViews.travelSource` reads them with
  `iceberg_scan('<metadata>', snapshot_from_id => <id>)` (equality deletes get the all-columns wrapper as for current
  snapshots), and `requireDeclaredColumns` refuses the snapshot unless DuckDB's DESCRIBE equals the snapshot's
  declared columns (names + `typeof(CAST(NULL AS <declared>))`, nested field names included) - never an answer with
  another schema. Checked on DuckDB 1.5.6: both snapshots of the `nested` fixture (before / after `st.b` -> `st.c`)
  read with their own field names, complete and partial mode, hadoop and REST catalogs
  (`IcebergCatalogIntegrationTest`, was an assertion that the clause is refused). Found while testing: the SPI's
  `snapshotId` is `<iceberg id>.<schema id>`, so the Iceberg id is parsed out (a decimal literal would be rounded at
  schema id >= 5); regression in `CatalogViewsIcebergSourceTest`. Not covered: deletion vectors (no v3 DV fixture;
  the current-snapshot views already rely on iceberg_scan for them) - stand check in item 3. Log line
  `views=icebergSnapshotRead`. CI: my push run 40710205300 and package dispatch 40710223962 were cancelled by other
  lanes' pushes (shared concurrency group); push run 40712744776 on 2cfa23e (contains 411e804) green, the package
  dispatch 40715095069 on 2cfa23e green, pre-release `server-1.0.0-2cfa23eb62f9`. Next: the screening's numbers
  (items 21/22/19b/17 (e)), then the stand rounds; code candidates: item 3 (b) (time travel for Iceberg tables in a
  Hive Metastore - plugin + SPI `TableFormat.asOf`, overlaps the plugins lane), item 1b libs pruning (needs a stand).
- 2026-10-28 (maintainer, CI build tracking 94ad61021d93): small S3 flag - ADBC c1 p95 1.08 / p99 1.09 vs 7562a5bdb7b9 in 3/3 rounds (p50 better); load +6-7 % at peak, +18-23 % at 128 clients; scan x8 1.18. Likely the same 19b thread count (fixed in 9efe670, floor 4); the screening re-measures the next pre-release - if the S3 c1 tail stays, treat it as a bug.
- 2026-10-28 (maintainer): the 15:41Z session fixed 19b (9efe670, Dev CI 40720127635 green, tpch-perf 40722015834: default 21.82 s vs -DduckDbThreads=4 21.38 s vs pre-fix 29.48 s) but ended without a pre-release and left LOCK held; package run 40736052279 dispatched on main by the maintainer, LOCK released.
- 2026-10-28 (lane 3 session): D3 step 1 merged into `main` (a110a22) - the item 0d crash Open question as the maintainer
  decided it (local view, `max.no.heartbeat` unchanged): the planner's cluster reads go through `ClusterView` (bounded
  1 s wait, last values read, a silent member's node left out of plans until it answers or is dropped). Core files:
  `ClusterService`, `HazelcastAdapter`, new `adapters/ClusterView`. Writes to a silent member's partitions still wait
  (D3 step 2). Details in `LANE3-STATUS.md`.
- 2026-10-28 (cloud session): stage 3 still waits on the screening, so backlog item 3 (b): Iceberg time travel for
  Iceberg tables registered in a Hive Metastore. SPI 1.5 (fa3dc0c, own commit): `TableFormat.asOf(table,
  metadataLocation, point)` (default refuses), delegated by `SpiTableFormat`. Plugins (27d9b32): `IcebergTableFormat`
  plans the snapshot with `TimeTravel.find` / `schemaOf` like the iceberg catalogs; `HiveCatalog.asOf` sends Iceberg
  tables to it (a snapshot ID is tried in the listed metadata file first, then the metastore's current one; tags,
  branches, instants always fresh) and refuses other Hive tables ("only Iceberg tables of the metastore keep snapshot
  history"); hive descriptor now `spi=1.5` (it was 1.1 while already using 1.4 methods). Test:
  `HiveCatalogIntegrationTest.icebergTablesOfTheMetastoreTravelInTime` (version and timestamp = DuckDB's
  `iceberg_scan` of the earlier metadata file, complete = partial, 2 rows fewer than now; unknown snapshot and a
  Parquet Hive table refused, both modes); ran locally with the ci-assets 1.5.6 extensions (Hive 8/8, Iceberg 12/12).
  CI: my package dispatch 40737948663 on 27d9b32 failed `PluginLoadingTest.newerSpiVersionsAreRefused` (it used
  1.5 as "newer"; now MAJOR.(MINOR+1), 929b544) and once `DistributedClusterIntegrationTest.startCluster` (Hazelcast
  port already in use - a port collision, not this change; lane 3: watch for a repeat); dispatch 40739820098 on 929b544
  was cancelled by lane 3's push; lane 3's package dispatch 40741178454 on a110a22 (contains all of the above) green,
  pre-release `server-1.0.0-a110a2279437`. Note for the coordinator: the maintainer's package dispatch 40736052279 (19b
  fix) was cancelled by a plugins-lane push (shared concurrency group); `server-1.0.0-a110a2279437` contains the 19b fix
  (9efe670) - measure that one for the 19b bug note. Next: the
  screening's numbers (items 21/22/19b/17 (e)) on that pre-release, then the stand rounds; code candidate: item 1b libs
  pruning (needs a stand).
- 2026-10-28 (plugins lane, FYI): SPI 1.6 (5ea70fe, additive): `Catalog.views(schema)` (default none) and
  `CatalogView(name, sql, sources, columns, fingerprint)`; the hive plugin (8410789, descriptor `spi=1.6`) lists
  simple Hive views under the opt-in `hive.views`. The server does not read them yet; the plugins lane's next step
  (P4 views part 3, see PLUGINS-STATUS.md) expands view references in `CatalogViews` before `timeTravel`, checks
  view sources in `requireQuery`, lists views in GetTables - small core commits, announced here.
- 2026-10-28 (cloud session, core lane): every numbered core item waits on the screening or the stand, so took the
  additive half of Open question "Reservation TTL of unread endpoints" (3-node S3 finding (b)): new setting
  `flightLoadReservationSeconds` / `FLIGHT_LOAD_RESERVATION_SECONDS` (default 600 = unchanged, below 1 refused) for the
  node-load reservations of planned endpoints, also when a backup node claims one (a29a0a4; tests in
  `ClusterServiceTest`, `ConfigAdapterTest`; README "Cancelling a plan", `arrowflight.properties`). Dev CI run
  40746317500 green. No pre-release (default unchanged). Stand (optional): 3-node S3 with
  `-DflightLoadReservationSeconds=120` - abandoned plans stop skewing placement after 2 min. Next: as before (the
  screening's numbers on `server-1.0.0-a110a2279437`, then the stand rounds; code candidate 1b libs pruning).
- 2026-10-28 (cloud session, core lane): item 21 continued. Found and fixed (936b2d7): since the 19b floor (4
  threads) `duckDbThreadsUnderLoad` moved every query of a 1-3 core node to the low-thread connection (running x 4 >
  cores already for one query), contrary to the README; now the switch needs another running query. Tests:
  `DuckDbAdapterTest.aQueryAloneKeepsItsThreadsWhenTheyExceedTheCores` (regression), `ThreadsUnderLoadIntegrationTest`
  holds a query running to reach the under-load path deterministically; `SmallQueryThroughputPerfTest` takes
  `-Dperf.threadsUnderLoad`. Local, 2 cores, prepared client: default c1/c8/c32 54.9/144/156 q/s,
  `-DduckDbThreadsUnderLoad=1` 54.7/173/211, `-DduckDbThreads=1` 55.1/170/210 (numbers in item 21 note and Open
  question "Item 21 (b)", which now proposes default 1 on <= 4 cores). Push run 40756863551 cancelled in favour of
  package run 40756881178 (green), pre-release `server-1.0.0-936b2d7c366c`. Screening: load test on it with and without
  `-DduckDbThreadsUnderLoad=1`. Next: maintainer queue (2) item 22, (3) 19b step 2, (4) item 16.
- 2026-10-28 (maintainer, CI build tracking 2cfa23eb62f9): local small p50 -22-28 %, scan x8 +15 %, cluster 22/22 with distributedComplete; small flag S3 TPC-H SF1 JDBC total 1.14 (rounds 1.21 1.05 1.14). 2cfa23e predates the 19b thread-floor fix (9efe670) - recheck on the next tracked build (a110a22 / 936b2d7); a bug only if it stays.
- 2026-10-28 (cloud session, core lane): maintainer's queue items (2)-(4), docs only (no runtime change, no CI run, no
  pre-release). (2) item 22: JFR of one partial-mode scan in 8 endpoints on 2 cores (`ParallelScanPerfTest`,
  in-process client): 91 % of the DoGet threads' native samples are DuckDB's own `getNextArrayStream`; the Java part
  (C-data import, Flight copy - the latter removable by `flightZeroCopyWrites`) is small, so no server-side Java cut
  is left. A/B of the opt-ins on this 4-core box (`taskset -c 0,1`, 3 runs each) was noise-bound: two default runs
  166-206 MB/s at 4/8 endpoints, `duckDbThreadsUnderLoad=1` 172/229, + `duckDbProducingStreams=2` 195/223, +
  `flightZeroCopyWrites` 231/198 - the screening's runs decide. The structural gap (one DuckDB thread pool per
  worker connection vs upstream's shared one) is now Open question "Item 22: one DuckDB scheduler" with an opt-in
  design. (3) 19b step 2 was already done (fd9f62f). (4) item 16 closed: no default change (see item 16). Local
  Maven note: `./mvnw` fails (Maven 3.10.0 download), `/opt/maven/bin/mvn` 3.9.11 works; `-DargLine=...` system
  properties do not reach the forked tests here, pass `-Dperf.*` directly on the mvn line. Next: the maintainer's
  answer on the item 22 question; meanwhile the screening's numbers and the stand rounds.
- 2026-10-28 (lane 3 session): D3 step 2b merged into `main` (9044653): no wait for a silent member when a backup node
  moves an endpoint's load reservation, when publishing/repairing the inventory and ticket secret (all-member maps),
  or when deregistering at stop. CI 40764754357 green on `lane/distributed`; package run 40766473788 green, pre-release
  `server-1.0.0-9044653333cd` (that dispatch cancelled the plugins lane's push run 40765524515 on c62e0bb; 9044653
  contains it). Details in `LANE3-STATUS.md`.
- 2026-10-28 (plugins lane, FYI core change): catalog views are now read (74cc484, 4ca22c3): `CatalogViews.catalogViews`
  expands schema-qualified view references before `timeTravel` in `ExecutionService`'s complete calls;
  `FlightSqlProducer.requireQuery(principal, query)` wraps every `authorization.requireQuery` call site and also checks
  each view's sources; the ticket path runs the checked text and skips `DistributedComplete` for views; partial requests
  of views get a complete endpoint (`completeAnswerReason`); GetTables lists `VIEW`s, GetTableTypes adds `VIEW` only when
  a catalog shows views. No change without a catalog that lists views (hive `hive.views`). Green in Dev CI run
  40766473788, pre-release `server-1.0.0-9044653333cd`.
- 2026-10-28 (cloud session, core lane): item 22 shared DuckDB step 1 (4075216): opt-in `duckDbSharedDatabase`
  (default false, nothing changes without it). One DuckDB per node, opened, set up (storage statements, secrets),
  locked down and `LockdownCheck`-verified once at startup; every worker session is a `duplicate()` connection to it
  with an attached `:memory:` catalog `flight_session_<n>` as its default, into which its catalog views go (so view
  versions of concurrent queries never mix; join views and Arrow streams were already connection-local TEMP views).
  `duckDbThreads` / `duckDbMemoryLimit` then size the node (unset = cores / whole DuckDB budget, 1 GiB floor, 80 %
  cap; `DuckDbSizing.shared`); `duckDbThreadsUnderLoad` / `duckDbThreadsWhenIdle` are off and
  `duckDbStreamingBufferSize` is ignored with a WARN (DuckDB 1.5.6: LOCAL-scope setting, frozen by
  `lock_configuration` before the sessions connect - checked: every other setting we set is GLOBAL and reaches the
  duplicates). A FATAL/INTERNAL error replaces the whole shared DuckDB; sessions move over on their next query. The
  describe connection is still one small DuckDB per worker (step (a)). Tests: `DuckDbSharedDatabaseTest` (one
  locked-down instance across threads, view isolation of 2 concurrent sessions at different versions, refusal of
  other sessions' catalogs, replacement, detach on thread end), `SharedDatabaseIntegrationTest` (scan in 4 parallel
  endpoints, ordered, aggregate, join: same answers on/off in both modes), `DuckDbSizingTest`, `ConfigAdapterTest`.
  `tpch-perf.yml` input `extra`: run 40774465682 (SF1, 4c/8g) 22/22 same answers with `-DduckDbSharedDatabase=true`,
  best total 1.89 s vs default 1.90 s. Dev CI: my package run 40774462240 and later ones were cancelled by the other
  lanes' pushes; push run 40776549317 green and package run 40778373787 green on 80aa61a (contains 4075216),
  pre-release `server-1.0.0-80aa61a15557`. **Security note:** what one session can reach of another in the shared
  instance - (1) other sessions' catalogs `flight_session_<n>`: only catalog views (the same node-wide data every
  session gets), and naming such a catalog or schema is refused by the parse check (`catalog_name` / `schema_name`
  of the serialized statement; complete and partial paths both run it); (2) TEMP views (join views, Arrow streams):
  connection-local in DuckDB, not reachable; (3) secrets: one set per node as before (each instance had the same
  ones), `duckdb_secrets()`/`which_secret` stay refused; (4) settings: `lock_configuration` holds for every
  connection (tested: `SET threads`, `SET enable_external_access` fail on a session), `allowed_directories` /
  `enable_external_access=false` are database-wide; (5) DDL/ATTACH: client text must parse as one read-only query
  (unchanged), so a client cannot create, drop or attach; (6) metadata: `duckdb_databases()` / `duckdb_views()` show
  other sessions' catalog names and view texts (same text as one's own views); (7) shared resources: memory and spill
  are one pool, so a heavy query can now press others' memory within the node limit (before: per-instance limits);
  query logs stay refused (`enable_logging` etc.). Not yet covered: a Ranger-on stand round (step (b)). Next: the
  screening measures the pre-release with the setting vs without; shared DuckDB steps (a)-(d) in Next steps.
- 2026-10-28 (cloud session, core lane): item 22 shared DuckDB step (a) (e751192): with `duckDbSharedDatabase` the
  describe connections (prepare / GetFlightInfo over empty views) are now connections to one node-wide describe
  DuckDB (1 thread, 256 MB, `enable_external_access=false`, locked - the same setup as the per-worker describe DuckDB
  before), each with an attached `:memory:` catalog `flight_session_<n>` for its empty views (refused in client SQL
  like the query catalogs), detached when the thread ends; an invalidated describe DuckDB is replaced as a whole
  (after a FATAL error both shared DuckDBs are replaced, the error does not tell which one failed). Deliberately not
  a catalog of the query DuckDB as the plan said: that one has file access (`allowed_directories`), so a describe of
  `read_parquet(...)` would read data at prepare time - here the describe still reads no files (tested). Off:
  unchanged. Tests: `DuckDbSharedDatabaseTest` (+2: concurrent describes at different view versions keep their own
  types, both catalogs in one describe DuckDB, no file access; replacement and detach on thread end). Dev CI package
  run 40782630486 green (my push run 40782608697 cancelled by it), pre-release `server-1.0.0-e75119218df7`.
  **Screening:** as for step 1 (`-DduckDbSharedDatabase=true` vs without), the describe change should not move
  numbers beyond fewer DuckDB instances per node. Next of the shared DuckDB: steps (b)-(d).
- 2026-10-28 (lane 3, FYI test helper change): test ports (256bddd): `TestFlightServerHelper` and the cluster /
  distributed tests take ports from the new `TestPorts.free()` (below the ephemeral range, distinct in the JVM)
  instead of `ServerSocket(0)`, so outgoing connections can no longer take a test server's port before it binds.
  New tests needing a free port should use it. Details in `LANE3-STATUS.md`.
- 2026-10-28 (cloud session, core lane): item 22 shared DuckDB step (c) (17f4eca + test fix 881bbf7).
  `streaming_buffer_size` is LOCAL in DuckDB 1.5.6. It cannot be set with SET GLOBAL, it is refused as a config
  option at open, `duplicate()` does not inherit it, and `lock_configuration` freezes it. So with
  `duckDbSharedDatabase` the shared DuckDB now opens `duckDbSharedBufferedConnections` (new optional setting, env
  `DUCKDB_SHARED_BUFFERED_CONNECTIONS`, default 64, 0 = ignore the buffer size as before) duplicates with the buffer
  set before the lockdown. They are locked like every other connection afterwards (tested). `BufferedConnections`
  lends them to worker sessions. When a session's thread ends, its connection comes back: catalog detached,
  temporary views dropped; if either fails, the connection is closed. Sessions beyond the pool get DuckDB's default
  buffer and one WARN `duckdb=sharedStreamingBuffer exhausted=true`. A replaced shared DuckDB gets a pool of its own,
  and the old pool closes. The startup line `duckdb=sharedDatabaseOpened` shows `bufferedConnections=` and
  `streamingBufferSize=`. Without `duckDbSharedDatabase` or `duckDbStreamingBufferSize` nothing changes. Tests:
  `DuckDbSharedDatabaseTest` (+3: buffer reaches pooled sessions, a further session gets the default, a connection
  comes back without temporary views or catalog; replacement; off cases) and `ConfigAdapterTest`.
  `SharedDatabaseIntegrationTest` now also runs with a 64KB buffer on 2 pooled connections for 4 parallel streams
  (same answers in both modes). Also fixed a test race: `awaitTermination` returned before the worker thread was
  dead, so `replacedDescribeDatabaseAndEndedThreads` failed once locally; the tests now join the threads. Dev CI
  package run 40789295791 green (my push run cancelled by it), pre-release `server-1.0.0-881bbf73e946`.
  **Screening:** 4/8-stream scans with `-DduckDbSharedDatabase=true -DduckDbStreamingBufferSize=64MiB` vs shared
  alone (item 16 found 64MiB within noise per DuckDB; shared mode may differ). Next: shared DuckDB steps (b) (stand)
  and (d) (decision); no other open core code step is known short of the maintainer's answers.
- 2026-10-28 (plugins lane): core commit 5e9ac98 (P5) - opt-in `plainFlightCommands` (`FLIGHT_PLAIN_COMMANDS`,
  default false = unchanged): `FlightSqlProducer` overrides `getFlightInfo` / `getSchema` for descriptors that are
  not Flight SQL commands (SQL text, or a path naming a table -> `SELECT * FROM schema.table`), through
  `requireQuery` and `flightInfoForQuery(..., complete)`; complete unless `x-flight-result-mode: partial`. New
  `adapters/PlainFlightCommands`; `HadoopArrowFlightServer` sets it before start. Dev CI also pulls a ClickHouse image
  (`-Dclickhouse.it.image`, failed pull = test skipped). Dev CI run 40789295791 green.
- 2026-10-29 (lane 4, core touch for the core lane): `QueryPlanner.catalogCompleteReason` now also catches
  RuntimeException from a catalog's `current()` (returns null; the partial planner reports the error with its
  status). Before, a table-level catalog error (e.g. the hive plugin's refused insert-only layout, now an
  IllegalArgumentException) escaped getFlightInfo as a message-less INTERNAL. Commit 63679fe, covered by
  `HiveInsertOnlyIntegrationTest`. See CATALOGS-STATUS.md Q3 addendum for the related CatalogViews behaviour.
- 2026-10-29 (cloud session, core lane): "Bug first" S3 heavy queries. `tpch-perf.yml` takes `store=s3` (f082b73: an
  rclone `serve s3` endpoint on the runner over the generated Parquet, real s3 plugin and httpfs from `ci-assets`,
  generated test keys). Run 40794647875 (SF10, 2 CPUs / 6 GB, -Xmx3g, direct 2g, baseline 7562a5b, extra
  `-DduckDbMemoryLimit=none`): default 283.8 s, threads4 282.5 s, 7562a5b 444.7 s, head without memory limit 443.9 s
  (best of 2; 22/22 answers equal). Not reproduced; the 19b per-connection memory limit is a 1.57x gain on S3 here,
  not the cause. No server change; open question "S3 screening setup" asks for the screening's S3 details.
- 2026-10-29 (cloud session, core lane): "Bug first" S3 heavy queries, latency A/B. `tpch-perf.yml` input
  `s3latency` (b9f03b0: prio qdisc + netem on lo, only packets to/from the S3 port, half the RTT each way). Run
  40806686740 (SF10, store=s3, +10 ms RTT, 2 CPUs / 6 GB, 1 round, baseline 7562a5b, extra
  `-DduckDbMemoryLimit=none`): 234.6 / 235.3 (threads4) / 236.0 (7562a5b) / 239.4 s (no limit), answers equal. Not
  reproduced with latency either; no server change. Open question "S3 screening setup" stays.
- 2026-10-29 (cloud session, core lane): "Bug first" S3 heavy queries with the screening's client. `tpch-perf.yml`
  input `client=adbc` (cd038f9, `tools/ci/tpch-adbc.py`, same output lines as TpchPerfTest, row counts checked). Runs
  40812542626 (SF1, check of the client: 24.66 / 24.59 / 24.55 s) and 40813188390 (SF10, store=s3, 2 CPUs / 6 GB, 1
  round, baseline 7562a5b): default 282.4 s, threads4 281.4 s, 7562a5b 283.0 s, 22/22 answers equal. Not reproduced;
  no server change. Open question "S3 screening setup" extended (where the screening's MinIO runs).
- 2026-10-29 (plugins lane, FYI): core 093d6a8 - `FlightAuthorizationProviderFactory.create(env, providerGroups)`
  default method (calls `create(env)`); `SecurityProviders` passes the authentication provider's groups to custom
  authorization providers. Additive, existing providers unchanged. For P6 (`ranger-hive`, see PLUGINS-STATUS.md).
- 2026-10-29 (maintainer, CI build tracking 881bbf73e946): opt-in duckDbSharedDatabase: scans x8 1.39, x4 vs upstream native 0.98 (gap closed), load peak 1.16 / c128 1.37-1.41, RSS +17-19 % on scans; default path same as 7562a5b; 9044653 S3 SF10 flag gone (0.96); new small flag S3 JDBC c8 p50 1.10 - same S3-small noise class core could not reproduce three times; no action unless it repeats with a clear pattern. Next for item 22: decide whether duckDbSharedDatabase can become the default (isolation/lockdown tests are in; needs a stand round and memory check).
- 2026-10-29 (cloud session, core lane): item 22 shared DuckDB memory check (maintainer's "needs a stand round and memory
  check"). `TpchPerfTest -Dperf.clients=N` / `tpch-perf.yml` input `clients` (cbdc14b): N concurrent clients per pass,
  each starting at another query, failures and wrong row counts reported per query; every configuration reports the
  container's cgroup `memory.peak`. Run 40819058399 (SF10, 2 CPUs / 6 GB, -Xmx3g, direct 2g, 4 clients, 1 measured
  pass): default (1024MiB per connection) 141.6 s, peak 3135 MiB; `-DduckDbSharedDatabase=true` (1024MiB for the node,
  2 threads) 136.4 s, peak 3367 MiB; no errors, 22/22 equal answers on all clients. Local scans (`ParallelScanPerfTest`
  against a separate server on 2 cores, 6 M rows, `-DduckDbMemoryLimit=1024MiB` both, NMT): peak RSS default/shared
  604/621 MB at 4 endpoints, 826/825 at 8; complete-mode clients x4 697/883 MB, x8 1244/1242 MB at 416/536 and
  364/576 MB/s; JVM-side memory equal - the extra peak is native and follows throughput. The screening's +17-19 % is
  within item 22's +25 % goal. No server change; Dev CI 40819051451 green. Default change still needs (b) + decision.
- 2026-10-29 (cloud session, core lane): item 20 follow-up, LZ4 decode for Java clients (7867822). No open core code
  item was left (stage-3 items wait on the stand / screening / maintainer), so took item 20's open follow-up: Java
  Flight clients decoded `arrow-compression: lz4` streams with commons-compress. New module `flight-codec-lz4`
  (`arrow-flight-codec-lz4`, arrow-vector and lz4-java provided): the server's `Lz4FrameCodec` moved there (public)
  plus `Lz4CodecFactory`, a `CompressionCodec$Factory` service provider offering LZ4_FRAME only (none without
  lz4-java, so Arrow falls back). Arrow picks the first factory per codec type in class path order: clients put the
  jar + lz4-java before `arrow-compression` (README, START-NOTES; the patched JDBC driver / Trino plugin bundle it -
  coordinator). Decode: frames of independent blocks without block checksums or dictionary (ours, commons-compress's
  with content checksum, lz4-java's with content size) go block by block with `LZ4SafeDecompressor` straight into the
  output ArrowBuf; block checksums, concatenated frames and anything else take the old lz4-java stream path. Header
  checksum, content size, content checksum and the announced length are checked (wrong ones fail). Server: shaded jar's
  service file lists our factory before `CommonsCompressionFactory` (also gives the server a working LZ4 decoder for
  uploads, which lacked commons-compress); compressed bytes unchanged. Local `Lz4DecodePerfTest` (perf, 8 MiB random
  small longs, ratio 1.93, 1 thread): ours 1965 MB/s, commons-compress 15 MB/s. Release asset
  `arrow-flight-codec-lz4-<version>.jar` added to the package job. Tests: `Lz4FrameCodecTest` (moved, +4: block path
  for own/commons frames, other writers' frames both paths, checksum/length failures, factory + service loader);
  server `StreamCompression*Test` green locally. Dev CI package run 40824399521 green (also covers the plugins lane's
  d1f0c78, whose own runs it cancelled), pre-release `server-1.0.0-786782219b1a` with the codec jar. **Coordinator:**
  bundle the jar in the patched JDBC driver / Java clients that ask for lz4 (START-NOTES). Next core code step: none
  known; the core lane waits on the stand round (b) / decision (d) of the shared DuckDB and the S3 screening answer.
- 2026-10-29 (lane 3, D8): core files touched (2a2b8e0): `HadoopArrowFlightServer.stop()` drains when the new optional
  `shutdownDrainSeconds` > 0 (default 0 = unchanged), `ClusterService.deregister()` (also used by `close()`). Found by
  the rolling-restart workflow `distributed-restart.yml`: a graceful stop cut running answers with `INTERNAL`. Default
  asked in `LANE3-STATUS.md` Q2. Pre-release `server-1.0.0-2a2b8e08191f`.
- 2026-10-29 (cloud session, core lane): item 22 shared DuckDB, per-user isolation (87cf330) - the last test on the
  maintainer's list before a default change. `SharedDatabaseAuthorizationIntegrationTest`: user A reads a granted
  table in a loop while user B (no grant) probes it by name, join, union, CTE, `read_parquet`/file path, DuckDB
  metadata functions and every `flight_session_<n>` catalog, on the shared DuckDB and per session, partial and
  complete: all refused (UNAUTHORIZED / INVALID_ARGUMENT, no rows, no data in error texts), both users' answers
  correct. `TestFlightServerHelper` gained `authorization(...)` and `password(...)` (basic login -> bearer, peer
  identity = user). Found and fixed: with any authorization provider, a query the table check cannot parse (`UNION`,
  unparsable text) escaped `FlightAuthorization.requireQuery` as a message-less INTERNAL with an ERROR stack; now
  INVALID_ARGUMENT with the parser's reason, as without authorization (still refused; `RangerAuthorizationTest`
  regression test). Dev CI run 40830188389 green; package run 40831727414 green, pre-release
  `server-1.0.0-85a790826156`. Left for (d): stand round (b) and the maintainer's decision. Next core code step: none
  known (S3 screening answer, shared-DuckDB stand round and decision pending).
- 2026-10-29 (lane 3, merged into `main`): `ClusterService` load reservations fixed (16edbb7) - concurrent identical
  queries shared one reservation key (deterministic tickets), one release found nothing and the node kept the bytes
  as load for good; a key now holds one reservation per planned endpoint (`LoadReservations`). `shutdownDrainSeconds`
  defaults to 20 s (d4a136f, Q2 of LANE3-STATUS). `TestFlightServerHelper` registers a node after its Flight server
  starts (as the server does). Details: `LANE3-STATUS.md` D9/D11.
- 2026-10-29 (plugins lane, core security fix, FYI): **authorization bypass through subqueries fixed** (own core
  commit). `FlightAuthorization.requireQuery` checked only the tables `ParquetQueryParser` names (the outer FROM /
  JOIN; the join regex misses quoted names), so with any policy provider a table read inside `IN (SELECT ...)`,
  `EXISTS (...)` or a scalar subquery, or joined as `"s"."t"`, was never checked and its rows were returned (found by
  the new `ranger-hive` end-to-end test: complete mode returned a denied table's rows; a scalar subquery in the select
  list leaked in partial mode too). Now: under a provider (not `AllowAllAuthorization`) a nested query is refused with
  INVALID_ARGUMENT (`TableReferences.nestedQuery`: a second SELECT, or a query word right after `(`; the parser's
  plain FROM wrapper still passes), and every table `TableReferences.find` names is checked as well
  (`ParquetQueryParser.checkedTables`). Behaviour change only for authorized deployments' subquery queries (they
  worked in complete mode before); a proper check of subquery tables (e.g. from DuckDB's `json_serialize_sql`, as the
  parse check already runs) would let them back in - core lane's call. Test `FlightAuthorizationSubqueryTest`.
- 2026-10-29 (maintainer, laptop stand p22s): item 22 shared DuckDB on 2a2b8e08191f vs off vs 7562a5b, server containers 4c/8g and 16c/24g (-Xmx3g, direct 2g), HDFS SF10, ADBC + raw Flight, 3 rounds, 22/22 equal answers, 0 errors/OOM. 4c/8g: shared TPC-H 11.19 vs 12.35 s (7562 9.81), small c8 p50 22 vs 34 ms, c8/c32 q/s +26 %, mixed (8 small + 2 heavy) small p50 47 vs 89 ms; node limit 1843 MiB full in heavy4/mixed, spill <= 435 MB. 16c/24g (shared threads=16): TPC-H 8.52 vs 11.10 s (7562 12.03), heavy 0.73-0.87x, but c1 p50 14.0 vs 11.5 ms, c8 p50 +16 %, mixed small p99 285 vs 190 ms, RSS +31 % (anon +66 %), CPU +14 %; raw scans 1/4/8 no gain. Isolation black-box: 0/56 cross-catalog reads, other TEMP views invisible, DDL/SET/secrets/logs refused; multi-user/Ranger not testable on the stand. **Maintainer decision: not the default yet.** Next for item 22: (1) a thread cap for the shared DuckDB on large nodes (e.g. min(cores, 8) by default, measure c1/c8 tails and mixed p99 at 16 cores); (2) step (b): multi-user + Ranger-filtered views isolation tests with shared mode in CI; (3) size the node memory limit with the +30-66 % native memory seen here. Then the stand re-runs shared vs off.
- 2026-10-29 (cloud session, core lane): subqueries under an authorization provider (b3bbcce) - the plugins lane's
  hand-off ("a proper check of subquery tables ... core lane's call"); no other core code item was open. New
  `QueryTables`: one small in-memory DuckDB (1 thread, 64MB, no external access, no extension autoload, locked
  config) serializes the text with `json_serialize_sql`; every `BASE_TABLE` of the tree is named (CTE names skipped
  only where in scope: a CTE sees itself and earlier CTEs, the body sees all, sibling subqueries do not), anything a
  check cannot name (`TABLE_FUNCTION`, `SHOW_REF`, catalog-qualified names, unknown `from_table` kinds) is refused;
  256-entry cache per text. `FlightAuthorization.requireQuery` uses it whenever `ParquetQueryParser.hasNestedQuery`
  (subquery, CTE, set operation; the plain FROM wrapper keeps the old path, plain queries unchanged and pay nothing).
  So `UNION`/`WITH`/`IN (SELECT ...)` run again for allowed callers (complete mode; partial mode still refuses
  nested queries) and are UNAUTHORIZED for others. Tests: `FlightAuthorizationSubqueryTest` (33 cases incl. CTE
  shadowing, sibling scopes, lateral, time travel, recursive CTE, table functions, DESCRIBE), `RangerAuthorizationTest`
  (UNION now checked), `RangerHiveFlightSqlTest` (restricted users UNAUTHORIZED, `tess` gets answers in complete
  mode); `SharedDatabaseAuthorizationIntegrationTest` unchanged and green. Dev CI package run 40845151877 green (build + package; the push run 40845149128 was superseded), pre-release `server-1.0.0-b3bbcce19996`. **Stand:** with `ranger`/`ranger-hive`, a subquery / CTE / UNION query by a user with and without access to the inner table. Next core code step:
  none known (S3 screening answer, shared-DuckDB stand round and decision pending).
- 2026-10-29 (cloud session, core lane, finish mode (1)): shared DuckDB thread cap (0e9b9b5d). New
  `duckDbSharedMaxThreads` / `DUCKDB_SHARED_MAX_THREADS` / `arrowflight.duckdb.sharedMaxThreads` (default 8, 0 = no
  cap, negative refused): with `duckDbSharedDatabase=true` and `duckDbThreads` unset the node DuckDB takes
  min(cores, cap) threads (16c stand: 8 instead of 16; 2c/4c unchanged). Default path unchanged (shared mode is
  opt-in). Tests `DuckDbSizingTest.sharedDatabaseThreadsAreCappedOnLargeNodes`, `ConfigAdapterTest`; README +
  CHANGELOG. CI: local `DuckDbSizingTest`/`ConfigAdapterTest` + Checkstyle/SpotBugs green; my package dispatches 40847576754
  and 40847783421 and push runs up to 40848268191 were cancelled by other lanes' pushes (concurrency group); push run
  40848841146 (head 8ed1a8dd, contains 0e9b9b5d) was still running at session end - next session: confirm it green;
  the pre-release for this change is the finish-mode (3) final `package=true` one.
- 2026-10-29 (plugins lane, FYI for the core lane, not fixed): a Flight SQL server started **second in one JVM**
  answers a partial-mode join with quoted names (`SELECT p.id FROM sales.products p JOIN "sales"."orders" t ON
  p.id = t.id`) with INVALID_ARGUMENT `Catalog Error: Table with name "sales.orders" does not exist because schema
  "sales" does not exist`; the first server in the JVM answers it. Reproduced in `flight-auth-ranger-hive` with two
  copies of `RangerHiveFlightSqlTest` (each passes alone; unquoted joins pass). Process-wide state suspected (not the
  parse cache, not `PluginRefusedFunctions`); a startup race is not ruled out. That module now forks one JVM per test
  class (46ef1517). An error, never wrong rows.
- 2026-10-29 (lane 4, core + SPI, FYI): **SPI 1.7** (64c03a9, additive): `TableSnapshot.credentials`
  (`StorageCredential`), old constructor kept, `TableSnapshot.withFiles`. **Core** (5efec89, 9e7bd88):
  `duckdb/TableSecrets` - `SpiCatalog` registers the credentials of every snapshot a catalog returns as
  `CREATE OR REPLACE TEMPORARY SECRET table_secret_*` scoped to the table's file directory below the catalog's
  roots (checked like `createSecret`, URL_COMPATIBILITY_MODE forced on), and `DuckDbAdapter.session()` brings
  each DuckDB (or the shared one, once) to the current set before a query; one volatile read when nothing changed,
  no effect without a catalog that returns credentials (only iceberg-rest with the new opt-in
  `vendedCredentials`, default false). Maintainer approved in CATALOGS-STATUS Q1. Dev CI run 40849577884 (head
  9e7bd88) failed only in `RangerHiveFlightSqlTest.restrictedTablesAreRefused:133`, flaky before these commits too
  (local: 1 of 5 runs on 46ef151 and on 9e7bd88); fixed meanwhile by the plugins lane (4d7c3fa).

- 2026-10-29 (plugins lane, FYI for core): authorization restriction hook (P6, maintainer's FINISH MODE go-ahead):
  core commits 52446bad (`FlightAuthorization.restrictsTables()` / `restrictTable` -> `TableRestriction`,
  `services/QueryRestrictions` rewrite of restricted table references after view expansion, restricted queries
  answered complete and re-derived at DoGet, `ExecutionService.tableColumns` / `DuckDbAdapter.describeColumns`,
  `FlightSqlProducer.checkQuery` in every query path) and 0e6bcb10 (`restrictTable` takes `List<ColumnSpec>`); SPI
  1.8 5d9e5c12 (`ColumnSpec.sourceType`, additive; hive plugin descriptor now `spi=1.8`). No change for providers
  that do not restrict (defaults). Tests `QueryRestrictionsTest`, `TableRestrictionIntegrationTest`.
- 2026-10-29 (cloud session, core, finish mode (2)+(3)): (3) consolidated settings table "Settings since 7562a5bdb7b9"
  in CHANGELOG + START-NOTES (e8cb1c78; 22 server settings incl. the changed defaults of `duckDbThreads`,
  `duckDbMemoryLimit`, `shutdownDrainSeconds`, 11 plugin settings incl. `iceberg-rest.vendedCredentials`, LDAP / JWT /
  ranger-hive env settings). (2) main CI red since 9e7bd88 (run 40849577884): `RangerHiveFlightSqlTest` partial-mode
  join `JOIN "sales"."orders" t` -> "schema sales does not exist". Root cause (also the plugins lane's "second server in
  one JVM" note): `ParquetQueryParser.extractJoinTables` took only bare `schema.table`, so a quoted table was neither
  given a join view nor rewritten and resolved only on a worker connection that still held the catalog views from an
  earlier complete query (thread-dependent, hence flaky). Fixed in 4d7c3fa3 (quoted name parts unquoted when
  extracted, matched bare or quoted when rewritten; regression test `ParquetQueryParserUnitTest.joinWithQuotedTableNames`).
  The module's `reuseForks=false` workaround (46ef1517) is no longer needed but harmless - left to the plugins lane.
  CI: my dispatches 40852025940 (cancelled, red base) and 40853247713 (cancelled by other lanes' pushes); push run
  40858061955 on c80d71cf (contains the fix) green. Final pre-release: plugins-lane dispatch 40860291863 on 146e675
  running at session end (see Next steps).
- 2026-10-29 (lane 4, core + SPI, FYI): **SPI 1.9** (14e86e09, additive): `DuckDbSetup.loadExtensionRefusingFunctions`
  (default throws UnsupportedOperationException). **Core** (22e90670): `DuckDbSetupValidator` marks that LOAD
  (`DuckDbSetupPlan.refusingStatements`, 6-argument constructor kept); `DuckDbAdapter.runStorageSetup` runs
  `SELECT DISTINCT lower(function_name) FROM duckdb_functions()` before and after it and adds the new names to
  `PluginRefusedFunctions`. Inactive until a plugin asks for it (none yet; the jdbc federation plugin will).
  Maintainer approved in CATALOGS-STATUS Q4 (b). Lane 4 also changed the iceberg plugin (af1fb7ff): manifests of
  tables with vended credentials are read with them (plugin only).
- 2026-10-29 (lane 4, core + SPI, FYI): **SPI 1.10** (f4bb3699, additive): `DuckDbSetup.attachDatabase` and
  `ReadSpec.AttachedTable` (own minor version: a 1.9 core would read such a snapshot as an empty declared-columns
  table). **Core** (04b60f7b): `DuckDbSetupValidator` attachments (secret + `ATTACH ... READ_ONLY`, name added to
  the refused names; the qualifier loop of `DuckDbAdapter.requireAllowedFunctions` now also keeps catalog / schema
  qualifiers in `PluginRefusedFunctions`), `LockdownCheck` accepts declared secrets without a scope,
  `CatalogViews.attachedSource` (views + `ExecutionService.catalogDescribeSource`), `CatalogTables.completeReason`
  ("is a table of an attached database"), `TableStatisticsService` (rows unknown). Inactive until a plugin returns
  `AttachedTable`. Maintainer approved in CATALOGS-STATUS Q4.
- 2026-10-29 (cloud session, core): main Dev CI was red at 3768feba (run 40865845870, `GoldenDuckDbSetupTest`: the
  new `SELECT name FROM duckdb_secrets()` startup query of 04b60f7b). Regenerated the golden (c75715ab) in parallel
  with lane 4's code fix a6a6c868 (query only when a secret has no scope, setup statements unchanged); reverted mine
  (6ddebf26), net change none. Main green at 1e7b43a4 (run 40868732917). Final `package=true` deferred: the
  catalogs lane was still active (see Next steps).
- 2026-10-29 13:00 (cloud session, core): checked the wrap-up condition - CATALOGS LANE DONE and PLUGINS LANE DONE
  written, LOCK-CATALOGS empty, main green at 1e7b43a4 (run 40868732917), and lane 4's `package=true` already published
  `server-1.0.0-1e7b43a4e0c7` from that commit (only `[skip ci]` docs since). No new dispatch needed; wrote
  "WRAP-UP DONE" at the top of Next steps. No code change, no CI run.
- 2026-10-29 (maintainer's local coordinator): JWT audience NPE reported by the clients repo (C1) fixed after WRAP-UP:
  `JwtSettings` / `JwtVerifier` pass null-tolerant sets to nimbus (the server jar carries nimbus 10.0.1, whose claims
  verifier calls `contains(null)`; unit tests ran on the module's 10.10 and did not see it). Test
  `JwtSettingsTest.setsAnswerContainsNull`. Final pre-release follows from this commit.
- 2026-10-29 (cloud session, core): **item 23 `resourceProfile`** (1a25c7e1): `ResourceProfile` (adapters) resolves
  `resourceProfile` / `arrowflight.resourceProfile` / `FLIGHT_RESOURCE_PROFILE` (`balanced` default = no change, the
  host is not even read; `speed`; anything else refuses to start). `speed` defaults live in a new `ConfigSource` layer
  (`withProfileDefaults`, read after `-D`, environment and plugin files, before `arrowflight.properties`;
  `ConfigSource.system()` applies it, `systemWithoutProfile()` does not; `PropertiesPluginConfig` reads it for the
  plugin caches). Startup line `resourceProfile profile=... key=value ... key=value(explicit)` (ServerModule). Tests
  `ResourceProfileTest` (4c/6g, 16c/32g, 64c/256g; explicit -D/env wins; explicit `duckDbSharedMaxThreads` keeps
  its cap; shared off keeps the per-connection memory limit; small heap leaves caches off). CHANGELOG + START-NOTES
  rows/section. CI: Dev CI 40937759137 (push) and 40941532522 (`package=true`, pre-release
  `server-1.0.0-1a25c7e13802`, 7 assets) green; TPC-H perf 40937773731 (local: speed = default) and 40939989610 (s3:
  speed 1.33x slower, 2x peak memory) - see Next steps item 23; isolation run 40945132304 (s3 cache off) dispatched.
- 2026-10-29 (cloud session, core lane): item 23 finished. Run 40945132304 showed the s3 read cache as the cause of
  `speed` being 1.33x slower on S3; d752a735 drops the s3/lakeFS read caches from `ResourceProfile.speed` (tests:
  caches stay 0 under speed; CHANGELOG/START-NOTES updated). Dev CI `package=true` 40951524580 green, pre-release
  `server-1.0.0-d752a7358a65`; tpch-perf 40951528634 (s3) default 388.40 s / speed 388.29 s, 22/22 same answers.
  "ITEM 23 DONE" written; core lane back to WRAP-UP DONE (no further items).
- 2026-10-30 (cloud session, core lane): item 23b, partial. eb1f15d4: `speed` shared DuckDB memory = balanced's node
  total (2 GiB on 2c/6g/-Xmx3g/direct 2g, was 1 GiB); OOM before the first batch reruns on a private balanced-sized
  DuckDB per thread; schema sent with the first batch. Dev CI 41050634698 green. 5ffcb9bf: `small-query-perf.yml`
  gains `store=s3` / `memory` / error check / log artifact. Runs 41050643434, 41052300882: balanced 0 errors, `speed`
  still fails S3 c32 (OOM at 2.0 GiB after a batch was sent; 13-108 rescued per step). Item stays open (Next steps).
- 2026-10-30 (cloud session, core lane): **item 23b done** (843e4ad5). Local repro of the speed S3 c32 OOM (perf test
  gains `-Dperf.shared=threads:limit`; test helper passes the shared sizing to S3 servers): `duckdb_memory()` ALLOCATOR
  2042 MiB = per-session prepared-statement caches (64 each, ~1 MiB per bound S3 scan). Node-wide statement budget for
  the shared DuckDB (limit / 8 / 1 MiB), `duckdb=sharedOutOfMemory` diagnostic log; tests
  `DuckDbAdapterTest.statementCachesKeepWithinANodeWideBudget`, `sharedStatementBudgetFollowsTheMemoryLimit`,
  `DuckDbSharedDatabaseTest.sessionsKeepTheirStatementsWithinTheNodeBudget`. Dev CI 41076937636 green; small-query-perf
  41076949440: speed 0 errors at c1/c8/c32 (c32 +60-70 % q/s, p99 -65 %), c1/c8 p95 still higher than balanced (Next
  steps). `package=true` 41079217638 green, pre-release `server-1.0.0-843e4ad5b610`. Also fixed two CHANGELOG list markers (`--`, missing `-`).
- 2026-10-30 (cloud session, core lane): item 23b follow-up (speed's S3 c1/c8 tail). b464b166: `small-query-perf.yml`
  `headOptions` takes several configurations separated by `;`. A/B run 41083790232 refuted the "too many threads"
  suspect (1 thread: c1 p95 ~100 ms) and showed 4 threads fix c1. f06b5834: `resourceProfile=speed` sets
  `duckDbThreads` = max(cores, balanced's threads per query), i.e. 4 on 2-3 cores; tests in `ResourceProfileTest`;
  CHANGELOG (Fixed) + START-NOTES row. Dev CI 41086317626 green; small-query-perf 41086327483 (s3, 6g, 2 CPUs) 0
  errors, speed c1 = balanced, c32 +54 % q/s; c8 p95 still ~1.2x balanced (Next steps). `package=true` run
  41088951155 green, pre-release `server-1.0.0-f06b5834e76e` (7 assets).
- 2026-10-30 (core session): speed's c8 p95 follow-up. small-query-perf 41092186152 (s3, 6g, 2 CPUs, 1 round, head
  10e7b743 + speed + `duckDbProducingStreams` 4/8): the cap leaves c8 p95 at 96-99 ms (speed alone 96, balanced 74)
  and cuts c32 from 262 to 190 / 140 q/s; `duckDbThreadsUnderLoad` is ignored in shared mode. No code change; the
  spread is accepted (see Next steps). 0 errors, 0 OOM retries in every configuration.
- 2026-11-02 (core session): ITEM 24 - `resourceProfile=speed` turns DuckDB's external file cache on with the shared
  DuckDB (518a2475); private OOM-retry DuckDB never caches. Dev CI 41453962047 green; tpch-perf 41453978726 (s3 SF10:
  283.6 -> 91.2 s, peak 1640 -> 3317 MiB of 6 GiB) and 41458186484 (local 40.0 -> 37.6 s); small-query-perf
  41453983213 (s3, 0 errors; c1 214 vs 43 q/s). Pre-release: dev-ci `package=true` 41459673523 green, pre-release `server-1.0.0-fca6512a8046` (7 assets); **egret:** re-measure speed vs balanced on it (S3 and HDFS). HDFS left to the stand (no HDFS store in CI).
- 2026-11-02 (core session): HDFS FIX DONE - root cause as the maintainer found: no hadoopfs in DuckDB (only
  `extensionDir` set); 1.5.6 then stores an `hdfs://` allowed directory as `<cwd>/hdfs:/...`. Fixes: hadoopfs resolved
  from `arrowflight.duckdb.extensionDir` for an `hdfs://` data dir (start stops if missing), balanced runs the lockdown
  check at startup whenever the lockdown has roots (behaviour change at startup only: a server that could not answer
  any query now refuses to start; golden setup file updated), the check names the missing extension, refused queries
  carry DuckDB's error instead of the JDBC pending-result wrapper, first refusal logged with its stack. Dev CI runs the
  hadoopfs tests with the real extension. Runs: Dev CI + package 41475681887 green (on branch `ci/core-hdfs-fix` =
  main c4cd985f, because pushes of the other lanes cancelled the main runs 41468406682 / 41469255718 / 41470097917;
  41471892625 / 41474082086 failed on runner libraries, fixed); service-cluster 41469353046 green (this dispatch
  cancelled lane 3's push run 41469126621 for c84f8065 - same concurrency group; mine built 2f307313, which contains
  it). Pre-release `server-1.0.0-c4cd985f37e3`. **Stand/egret:** re-run HA + Kerberos with only `extensionDir` set.
- 2026-11-02 (lane 3 session): for the core lane (hadoopfs owner), no correctness issue: in `service-cluster.yml` the
  servers never read HDFS short-circuit although it is configured (DataNode domain socket mounted, `LIBHDFS3_CONF`
  with `dfs.client.read.shortcircuit=true` + `dfs.domain.socket.path`): DataNode JMX `ReadBlockOpNumOps == BlocksRead`
  on all nodes (runs 41479189384, 41479197754). Lane 3 first checks whether the CI layout itself supports it
  (LANE3-STATUS D13 (a1)); if it does, it is hadoopfs/libhdfs3 config handling. Also: the cluster cells now load
  hadoopfs from `extensionDir` only and fail `server-1.0.0-fca6512a8046`, pass `server-1.0.0-c4cd985f37e3`.
- 2026-11-02 (lane 3 session): for the core lane (hadoopfs owner), follow-up of the line above, **not a correctness
  issue**: the CI layout supports short-circuit - a Java `hdfs dfs -cat` inside DataNode 1 of a block on that node
  adds no READ_BLOCK on the DataNode (`service-cluster.yml` probe, runs 41489637645, 41490875832, all 4 HDFS cells),
  while the servers in the same network namespace, with the same domain socket mounted and `LIBHDFS3_CONF` holding
  `dfs.client.read.shortcircuit=true` + `dfs.domain.socket.path=/var/run/hdfs-sockets/dn`, read every block over TCP
  (`ReadBlockOpNumOps >= BlocksRead` on all DataNodes). So hadoopfs/libhdfs3 does not read short-circuit (config not
  read from `LIBHDFS3_CONF`, local-node check, or the domain-socket path) - speed only. The cells now emit a
  `short-circuit unused` warning annotation (not a failure) until it reads short-circuit.
- 2026-11-02 (core session): bug first from the service matrix ranger cell fixed (48090377): the table check under an
  authorization provider names the tables of comma joins, FROM subqueries the text parse cannot flatten and `?`/`$n`
  queries with DuckDB's parse (`QueryTables`) and checks each; test `FlightAuthorizationTextParseTest`. service-security
  41488081427 all cells green (ranger 59/59 both profiles). Dev CI push runs 41488065203 / 41489637613 cancelled by lane 3
  pushes; Dev CI + `package=true` 41491152401 on `ci/core-authz-fix` (= main f8ba588a) green, pre-release
  `server-1.0.0-f8ba588a8295`. Next: item 25 core part (`service-hdfs.yml` + the package gate).
- 2026-11-02 (core session): item 25 core part done - `service-hdfs.yml` (HDFS plain / HA nameservice / HA + Kerberos
  with an MIT KDC, short-circuit configured, balanced + speed, TPC-H SF1 checked): runs 41497147537, 41500352375 6/6
  green; Dev CI `package=true` gate (`service-gate` job, `tools/ci/service-gate.sh`) verified with run 41498383883 on
  `ci/core-gate` = 57e05488 (dispatched and waited for service-cluster 41500347523, -hdfs 41500352375, -security
  41500357307, -stores 41500362497, all green), pre-release `server-1.0.0-57e054887f7a`. Note for all lanes: from now on a
  `package=true` run takes ~30 min longer (the service matrix) and fails if any service cell fails.
- 2026-11-03 (core session): item 26 done (hadoopfs short-circuit). Cause: hadoopfs's own `hdfs_shortcircuit` (default
  false) / `hdfs_domain_socket_path` (default empty) override LIBHDFS3_CONF and both are needed; reproduced locally
  (apache/hadoop 3.4.1 in docker). The server now fills them from LIBHDFS3_CONF, then the Hadoop config
  (`HdfsShortCircuit`, test `HdfsShortCircuitTest`), stops at start when `dfs.data.transfer.protection` is set and the
  node cannot read short-circuit. service-hdfs: new cell `ha-krb-sasl`, every cell checks short-circuit (~920 fd requests
  per cell; was 900 TCP block reads); 16 TCP blocks remain = the server's Java footer reads without native libhadoop (Open
  questions). Runs: service-hdfs 41577631525 8/8 green (41575267837 / 41576424084 failed on the first, too strict check
  and the summary's cell count); Dev CI 41575270685, 41577631438 green; `package=true` 41577668888 on `ci/core-sc` =
  25aa7eec (build retried once: `S3IntegrationTest.theExternalFileCacheStaysWithinTheMemoryLimit` "2 GETs for a cached
  file" failed once, passed on rerun - unrelated, watch for flakiness), gate dispatched service-cluster 41579846717,
  -security 41579850394, -stores 41579854352 (all green), pre-release `server-1.0.0-25aa7eec0f0f`. Next: item 27.
- 2026-11-03 (core session): item 27 done - `speed` offers `duckDbPreserveInsertionOrder=false` (413485ba, test
  `ResourceProfileTest.speedDropsTheInsertionOrderUnlessSet`); new manual workflow `scan-perf.yml` (S3 scan x1/x4/export vs
  upstream on one runner). scan-perf runs 41585815577, 41587292385, 41589080058 (with upstream 6e264c10: x1 1.05 -> 1.25,
  x4 0.90 -> 1.02 of upstream, same answers; 41585602654 failed on the short upstream SHA). Dev CI 41589351305 green;
  `package=true` 41591029319 on `ci/core-27` = 413485ba, gate service-cluster 41592454233, -hdfs 41592458259, -security
  41592462281, -stores 41592466574 all green, pre-release `server-1.0.0-413485ba80fd`. Stand rerun asked (Open questions).
- 2026-11-03 07:45 (core session): no open item in Next steps (all remaining items are stand checks or wait on Open
  questions); nothing changed, lock released. Dev CI on main last green 41589351305 (413485ba).
- 2026-11-03 (core session): item 28 done (docs only): START-NOTES libhadoop how-to (maintainer: document, do not bundle)
  and row order under `speed` (profile table + paragraph), CHANGELOG entry; Open question "Java client short-circuit"
  removed (answered). No code change, so no CI run and no pre-release (as the maintainer asked); dev CI on main last
  green 41589351305 (413485ba).
- 2026-11-03 (core session): item 29 part 1 (75e63681, dcc8f919): HDFS view setup reads first footers through the Java
  Hadoop client (`FooterStub`, local footer copy below the DuckDB temp root, described by DuckDB); a table that cannot
  be described is skipped with its reason instead of failing every query; `hdfs=shortCircuitOnly` warning reworded.
  Tests: `FooterStubTest` (types incl. decimal/timestamptz/nested/uuid/hive partitions identical to the file; bad,
  tiny, encrypted, escaping paths), `CatalogViewsTest` (hdfs store described from Java footers, bad table skipped,
  reason returned), `DuckDbAdapterTest.lockdownReadsFooterStubs`. Dev CI 41607831413 red (SpotBugs
  NP on `getParent()`, fixed), 41609483775 green; package 41612114451 green (service gate) -> pre-release
  `server-1.0.0-00e3e896b31e`. Open question added: non-local block reads under SASL (options). Next: item 29 part 2
  (planner routing to nodes holding every block, CI SASL cluster cell).
- 2026-11-03 (core session): item 29 part 2 done - planner sends files only to nodes holding every block under SASL
  (8ec89fe9), views bind on a file held whole + a typed erroring view for tables a node holds none of (ed7cd026), one
  failing view no longer fails the others (df3c23f1), partial-query schemas described on a readable sample / footer
  stub (5122cea1); new `service-hdfs` cell `sasl-cluster` (73970819, 56283139) and the Java footer bound raised to 3
  blocks per file and node (it had failed every cell since part 1: run 41614145511 - part 1's gate was not green as
  the earlier Log line said). Tests: `QueryPlannerTest` (whole-file routing, refusal naming files, complete check),
  `HadoopDataStoreTest` (intersection of block hosts, inventory), `CatalogViewsTest.wholeFileReadsBindViewsOnReadableFilesOnly`,
  `DuckDbAdapterTest.oneViewThatCannotBindLeavesTheOthers`, `ExecutionServiceTest.describeUsesAFooterStubForAFileThisNodeCannotRead`.
  Runs: service-hdfs 41618932346 / 41620914181 / 41623262313 red (view binding, footer bound, schema guess - all
  fixed), 41624568709 green 10/10; Dev CI 41620905057, 41624564049 green; package=true 41626441364 -> pre-release `server-1.0.0-5122cea1f045`.
  **Gate bug found and fixed (26f24f1e):** that run's gate reported service-cluster/-security/-stores as failed (no run
  on 5122cea1: my STATUS push had moved `main`), yet exited 0 - `ok` was set inside the piped summary (a subshell), so
  the gate never failed (also why part 1's red service-hdfs went unnoticed). The three were then run on `ci/core-29` =
  5122cea1: service-cluster 41628772790 (incl. hdfs-ha / loss), -security 41628777405, -stores 41628781826, all green;
  with service-hdfs 41624568709 the pre-release has passed the whole matrix. Lesson: while a package run waits, push
  nothing to its branch (or dispatch it on a `ci/core-*` branch). Lock released.
- 2026-11-03 (core session): item 30 part 1 (a523356e, 750fea75, ffdadd8a, 59d8b2e5): node-local copies of files no
  node holds whole on SASL HDFS (`LocalCopyCache`, settings `hdfsLocalCopyMaxBytes` default 32GiB / 0 = off and
  `hdfsLocalCopyThreads` 4 - additive, only where such queries failed before); planner treats such files as readable
  anywhere when copies are on; partial endpoints and joins copy the unreadable ticket files; a one-endpoint
  distributedComplete plan over files the receiving node lacks is read from the endpoint (it copies) instead of being
  refused; joins described on samples / Java footer stubs. Tests: `LocalCopyCacheTest` (keys, LRU, in-use pinning
  over the limit, file larger than the limit, one copy for concurrent queries, failed / short copy, Hive paths),
  `ExecutionServiceTest.ticketFilesThisNodeCannotReadAreReadFromALocalCopy` (DuckDB reads the copy),
  `.joinDescribeUsesFooterStubsForFilesThisNodeCannotRead`, `QueryPlannerTest.localCopiesPlanFilesWithoutAWholeFileHolder`,
  `ConfigAdapterTest.hdfsLocalCopiesDefaultTo32GiBAndTakeSizes`. Runs: service-hdfs 41639379768 red (complete split.t
  refused on a one-endpoint plan; join schema guessed utf8 on 2 nodes - both fixed in 750fea75), 41640582266 red only
  on the cell's TCP-read bound (320 > 312: the copy of split's 50 blocks; bound widened in ffdadd8a), 41641719428
  green 10/10 (sasl-cluster: TPC-H 22/22, split.t from copies in both modes on all 3 nodes + join in parts). That run
  logged copyMs = uptime (LogUtil.mark() is -1 without DEBUG): fixed in 59d8b2e5. Dev CI 41642899878 (59d8b2e5): all
  1112 server tests green, SpotBugs null-parent warning in `LocalCopyCache` -> 4df6f53c; Dev CI 41644812393 (4df6f53c)
  attempt 1: one flake, `EndpointFailoverIntegrationTest.ticketPlannedForAnotherNodeGivesTheSameAnswerAndMovesItsLoad`
  (load 1000, want 700; untouched code, green in the run before and 3/3 locally) - attempt 2 green.
  No `package=true` yet: item 30 is not done (part 2 list in Next steps). Lock released.
- 2026-11-03 (core session): item 30 part 2a (690becd9, 0ebb0171): a complete answer computed on a node lacking
  blocks of a table now reads that table from local copies (`ExecutionService.completeFromCopies`: tables named by
  DuckDB's parse, schema-qualified references rewritten to `read_parquet` over copies + files held whole; a missed
  reference refused naming the files) instead of being refused; additive (only where those queries failed before).
  Test `ExecutionServiceTest.completeAnswerReadsTablesThisNodeLacksBlocksOfFromLocalCopies` (comma join + IN subquery,
  answer checked in DuckDB; unchanged when every file is held or copies are off). sasl-cluster cell: TPC-H 22/22 over
  `spread` in complete mode on all 3 nodes (66/66 exact) + `split.t` join in complete mode. Runs: Dev CI 41656768520
  red (a producer test's mock returned null for the new call; stubbed), service-hdfs 41656768629 red only on the cell's
  TCP-read bound (434 > 312: whole-table copies; bound now counts copied MiB); Dev CI 41659194274 and service-hdfs
  41659194422 green. No `package=true` (item 30 not done: part 2b list in Next steps). Lock released.
- 2026-11-03 (core session): item 30 part 2b step 1 (d067e622, c00a0fba, 20392696, 94a45267): a partial-mode plain
  scan whose local copies exceed `hdfsLocalCopyMaxBytes` is read in batches that fit, each batch's copies released
  before the next is copied, all rows through one stream (`ConcatenatingStreamListener`); log `hdfs=copyBatches`.
  Disk use stays within the limit in a case where it used to grow past it; same rows. Other shapes unchanged. Tests:
  `ExecutionServiceTest.scanLargerThanTheCopyCacheIsReadInBatchesThatFit` (3 batches, one copy on disk at a time, all
  rows), `copyBatchesFitTheCacheLimit`, `onlyPlainScansAreConcatenatable`, `ConcatenatingStreamListenerTest`.
  sasl-cluster cell: schema `chunks` (all lineitem, 1 MiB blocks, replication 1) full scan + GROUP BY on every node
  in both modes; `speed` sets the cache to 3/4 of the smallest file + `endpointsPerServer=1` and requires
  `hdfs=copyBatches`. Runs: Dev CI 41667843285 (d067e622) red on a Maven Central plugin download (infra), its rerun
  cancelled by newer pushes; service-hdfs 41668129747 (c00a0fba) red only because no scan needed batches (each ticket
  held one file -> `endpointsPerServer=1`); service-hdfs 41669461010 (20392696) green 10/10 (speed: 6 batched scans,
  e.g. `batches=2 files=2 maxBytes=38839100`); Dev CI 41669461235 (20392696) red: `copyBatches` NPE with local copies
  off broke every plain scan -> 94a45267 + regression assertions; Dev CI 41671843220 (94a45267) green. Service-hdfs was
  not rerun on 94a45267: the fix only touches the copies-off path, and service-hdfs runs with copies on.
  No `package=true` (item 30 not done: aggregates/joins/complete over the cache, `hdfsLocalCopyDir`, `hdfs=reads`
  assertions left). Lock released.
- 2026-11-03 (cloud session, core): item 30 part 2b step 2 (b2630cfe): mergeable partial-mode aggregates over more than
  `hdfsLocalCopyMaxBytes` are answered per batch of copies and merged (`CollectedAnswers`, `ExecutionService.mergeable`
  / `mergeCopyBatches`); avg branch dropped (endpoint aggregates never carry avg). Tests:
  `ExecutionServiceTest.aggregateLargerThanTheCopyCacheIsMergedFromBatchesThatFit` (real DuckDB, 3 queries = DuckDB over
  all files, one copy on disk per batch, no fallback, no leaked Arrow memory), `onlyMergeableAggregatesAreAnsweredPerBatch`.
  sasl-cluster speed cell fails unless the chunks GROUP BY was merged from batches with no fallback. Runs on b2630cfe:
  Dev CI 41679739414 green, service-hdfs 41679739329 green 10/10 (sasl-cluster speed: 18 batched scans, 6 aggregates
  merged, 0 fallback), Catalogs CI 41679739422 green. No `package=true` (item 30 not done: joins / complete answers /
  other aggregates over the cache, `hdfsLocalCopyDir`, `hdfs=reads` assertions left). Lock released.
- 2026-11-03 (cloud session, core): item 30 part 2b, footer-answered `count(*)` (712047f8, 4c74c89f): a `count(*)`
  over all rows (no filter / GROUP BY / ORDER BY / LIMIT / DISTINCT, `ExecutionService.footerCountOnly`) is answered
  from the footers through the Java client without copying the files the node lacks blocks of; log `hdfs=reads ...
  localCopy=0 footerOnly=<n>`. Test `ExecutionServiceTest.footerAnsweredCountCopiesNothing` (real DuckDB, nothing in
  the copy directory, FOOTER_COUNT path). sasl-cluster cell: `count(*)` over `chunks` in both modes on every node
  (exact), and the cell now fails without `hdfs=reads` lines with local copies and footer-only count lines (both
  profiles: 18 footer-only, 102/121 with copies). Runs: service-hdfs 41687057123 green (712047f8); Dev CI 41687057083
  red (new test built the service without its AppConfig; test fixed in 4c74c89f), Dev CI 41689345981 green. No
  `package=true` (item 30 not done: other aggregates / joins / complete answers over the cache, `hdfsLocalCopyDir`,
  copy-directory peak bound left). Lock released.
- 2026-11-03 (cloud session, core): item 30 part 2b (3) `hdfsLocalCopyDir` (842f4a88): new optional setting
  (`arrowflight.hdfs.localCopyDir`, `HDFS_LOCAL_COPY_DIR`, absolute path) puts the node-local copies in a per-process
  `duckdb-<pid>-*` subdirectory there (same naming / dead-process cleanup as the DuckDB temp root), allow-listed in the
  DuckDB lockdown and expected by `LockdownCheck.verify(..., localCopyRoot, ...)`, deleted on close; unset or copies
  off = unchanged (additive). Tests: `LockdownCheckTest.acceptsALocalCopyDirectoryOnlyWhenDeclared`,
  `.adapterReadsLocalCopiesFromACustomDirectory` (locked-down read of a copy there, nothing next to it, stale dir
  removed at start, own dir removed on close), `ConfigAdapterTest.hdfsLocalCopyDirIsUnsetByDefaultAndMustBeAbsolute`.
  sasl-cluster balanced cell runs with `-DhdfsLocalCopyDir=/copies` (own mount per node) and fails unless every node
  copies there (3 of 3). Runs on 842f4a88: Dev CI 41696991827, service-hdfs 41696991867 (10/10), Catalogs CI
  41696991767, all green. New Open question: joins / non-mergeable complete answers whose copies exceed the cache.
  No `package=true` (item 30 not done: other aggregates, joins / complete over the cache, copy-directory peak bound).
  Lock released.
- 2026-11-03 (cloud session, core): item 30 part 2b step 3 (a4bbbab0): with copies over `hdfsLocalCopyMaxBytes`, an
  aggregate with LIMIT (batches answer it without ORDER BY / LIMIT: `CompleteAnswerMerge.partQuery` /
  `partsRefusal` / `mergePartsSql`; ORDER BY of output columns + LIMIT applied after the merge) and a scan with
  DISTINCT and/or LIMIT (`merge=rows`) are answered per batch of copies and merged on the node, like the mergeable
  aggregates. Tests: `CompleteAnswerMergeTest.aggregateWithLimitIsMergedFromUnlimitedPartAnswers`,
  `ExecutionServiceTest.aggregateLargerThanTheCopyCacheIsMergedFromBatchesThatFit` (+4 shapes; a per-batch LIMIT makes
  it fail: checked), `onlyMergeableQueriesAreAnsweredPerBatch`. sasl-cluster checks chunks GROUP BY ORDER BY LIMIT 3,
  DISTINCT and top-5 in both modes; speed: 9 aggregates + 12 DISTINCT/LIMIT scans merged from batches, 0 fallback.
  Runs on a4bbbab0: Dev CI 41707251465, service-hdfs 41707251290 (10/10), Catalogs CI 41707251341, all green. No
  `package=true` (item 30 not done: HAVING / DISTINCT aggregates / expressions, ORDER BY-only scans, joins / complete
  over the cache - Open question - and the copy-directory peak bound). Lock released.
- 2026-11-03 (cloud session, core): item 30 part 2b, copy-disk guard (336f9607): new optional setting
  `hdfsLocalCopyMinFreeBytes` (`arrowflight.hdfs.localCopyMinFreeBytes`, `HDFS_LOCAL_COPY_MIN_FREE_BYTES`, default
  1 GiB; only with local copies, which are not in any pre-release yet). `LocalCopyCache.acquire` sums a query's new
  copies first, evicts unused copies (also below the limit) for disk room, and refuses before starting any copy when
  free space minus copies in progress minus the new ones would drop below the reserve (`hdfs=localCopyNoSpace`, message
  names files, bytes needed / free / held by running queries); `room()` = min(cache limit, disk room) sizes the copy
  batches. Tests: `LocalCopyCacheTest` (refused before copying, eviction for disk room, copies in use kept, `room()`),
  `ConfigAdapterTest.hdfsLocalCopyMinFreeBytesDefaultsTo1GiBAndTakesSizes`; sasl-cluster cell requires the
  `minFreeBytes=` cache line and no `hdfs=localCopyNoSpace`. Runs on 336f9607: Dev CI 41715910689, service-hdfs
  41715910681 (10/10, both sasl-cluster cells), Catalogs CI 41715910716, all green. No `package=true` (item 30 not done). Lock released.
- 2026-11-03 late (cloud session, core): item 30 part 2b, small copy-disk CI stage + fix. `service-hdfs-cell.sh`
  sasl-cluster balanced ends with `smallDisk` (new `tools/ci/service-hdfs-smalldisk-check.py`): one server on dn1 with
  `hdfsLocalCopyDir` on a 62 MiB tmpfs (chunks.lineitem 198 MiB), scans / GROUP BY in parts must match, a complete join
  needing every copy must be answered or refused by the guard, tmpfs peak < size. First run (41724478510, 0418b441)
  failed: 2nd copy batch refused, `inUseBytes=0` but 52 MB still used - DuckDB's cached prepared statements keep read
  files open (reproduced with plain DuckDB JDBC 1.5.6), so evicted copies never freed their space. Fix 4a1d354f:
  `DuckDbAdapter.readsLocalCopies` - SQL naming the copy directory is prepared per run and closed (streamSql /
  streamComplete); regression test `DuckDbAdapterTest.streamSqlOverLocalCopiesKeepsNoFileOpen` (fails without the fix).
  Runs on 4a1d354f: Dev CI 41726874635, service-hdfs 41726885857 (10/10; small disk: 6 copy batches, join refused,
  peak 51941376 of 65011712 bytes), both green. No `package=true` (item 30 not done; local copies are in no pre-release
  yet). Lock released.
- 2026-11-04 (cloud session, core): item 30 part 2b, HAVING and DISTINCT aggregates over copy batches (e9cdd42a,
  5253945e). New `CopyBatchMerge` (server `services`): with copies over the cache / disk room, an aggregate with
  HAVING (plain count/sum/min/max, selected group columns, literals, AND/OR/NOT, comparisons, `+ - *`; batches answer
  without HAVING plus one extra column per aggregate the condition reads, the condition applied to the merged groups)
  and count/sum over DISTINCT values of one plain column (batches also group by it) are answered per batch and merged
  on the node; log `hdfs=copyBatches ... merge=rewrite`; other forms keep the old path. These shapes reach partial mode
  only on single-server clusters; avg is routed to complete mode and never takes this path. Tests:
  `CopyBatchMergeTest` (merge = direct DuckDB answer incl. types; refusals), `ExecutionServiceTest` batch test +3
  queries (per-batch HAVING would give no rows: checked by the bound), `onlyMergeableQueriesAreAnsweredPerBatch`.
  Small-disk stage checks HAVING + count(DISTINCT l_shipmode) over chunks.lineitem and requires `merge=rewrite`.
  Runs on e9cdd42a: service-hdfs 41769492301 green, Catalogs CI 41769492328 green, Dev CI 41769492302 red (one
  unused import, Checkstyle; tests green); Dev CI 41770973165 green on 5253945e. No `package=true` (item 30 not done:
  complete answers / joins over the copy room = Open question, ORDER BY-only scans). Lock released.
- 2026-11-04 (cloud session, core): ITEM 30 DONE. START-NOTES / CHANGELOG list the shapes batched over copies and the
  two known limits (joins / non-mergeable complete answers and ORDER BY-only scans need all copies at once, bounded by
  the free-disk guard). Dev CI `package=true` 41774819696 on `ci/core-item30` (= main d2313a9e): build, service gate
  (service-cluster 41776324282, -hdfs 41776328578, -security 41776332023, -stores 41776335441, all green) and package
  green; pre-release `server-1.0.0-d2313a9eb651`. Open question on item 30 kept (a hard bound below the free disk). Lock
  released.
- 2026-11-04 (cloud session, core): ITEM 31 PART 1 (`fa7f901a`). Silent 0-row joins fixed (unreadable-table view
  columns are the error itself; DuckDB folded joins on typed NULLs to empty), plain table names qualified with their
  one schema on SASL short-circuit-only stores before planning and in `completeFromCopies`, copy-disk refusal =
  RESOURCE_EXHAUSTED, `localCopyOverLimit` once per query. Tests: `TableReferencesTest` (+2: qualification, CTE /
  unknown / qualified names untouched), `CatalogViewsTest` (+1: 8 join/semi-join/count shapes fail instead of 0 rows),
  `LocalCopyCacheTest` (NoRoomException). CI on `fa7f901a`: Dev CI 41883760528 green, Service hdfs 41883760502 green
  (sasl-cluster balanced + speed: plain-name TPC-H 66/66 exact on 3 nodes, plain comma join 1500000 on every node,
  plain lineitem_p count/sum both modes), Catalogs CI 41883760547 green. No `package=true` (item 31 not done: (5)-(8)
  in Next steps). Open question added: honour the client's `SCHEMA` header for names in several schemas. Lock released.
- 2026-11-04 (cloud session, core): ITEM 31 PART 2 (`37cbf500`, CI stage `ea0f1d73`). (5) complete one-table queries
  whose copies do not fit are read as one partial-path ticket over all the table's files, copies in batches
  (`completeInCopyBatches`; only when the partial path describes the same columns; joins unchanged). (6) partial
  GROUP BY batching checked on the small copy disk with plain and qualified names - exact, stand refusal not
  reproduced. (8) small-disk stage: srvd now runs with `distributedComplete` at its default (false) and 6 complete
  queries (chunks scan / GROUP BY, `lineitem_p` count/sum, filtered count, GROUP BY, GROUP BY ORDER BY LIMIT, plain
  names) must log `hdfs=completeInCopyBatches` and be exact. Tests: `ExecutionServiceTest` +2 (`batchableComplete`,
  `sameColumns`). CI on `ea0f1d73`: Dev CI 41893438040, Service hdfs 41893438019 (small disk: complete in batches 6,
  peak 51.9 of 65.0 MB), Catalogs CI 41893438065 green; on `37cbf500`: Dev CI 41890561380, Service hdfs 41890561200.
  Package dispatch 41895426530 on `ea0f1d73` stopped at the service gate (main had moved, other service-*.yml not
  run on that sha); `package=true` re-dispatched on the commit carrying this line (find it under Dev CI
  workflow_dispatch runs; the gate dispatches the service matrix itself). Next: item 31 (7). Lock released.
- 2026-11-04 evening (core session): item 31 (7) done (`1f3866d2`): distributed complete endpoint streams read ahead
  only once the merge reads them (`PeerReadGate`), fixing the stand's direct-memory OOM of full scans with
  `distributedComplete=true` + speed. CI green: Dev CI 41902472862, Service hdfs 41902472585 (10/10; new sasl-cluster
  speed stage "low direct memory": 4 complete full scans of lineitem with 512 MiB direct, exact, no OOM; only 4
  endpoints in CI). The earlier package dispatch 41897670516 failed only at the service gate because this session's
  lock commit moved main. `package=true` dispatched on the unlock commit (Dev CI workflow_dispatch runs). Lock released.
- 2026-11-04 late (core session): item 31 `package=true` done: pre-release `server-1.0.0-8060179bce0c` from Dev CI
  41905031992 (build, service gate, package green; service runs on `8060179b`: cluster 41907447179, hdfs 41907451727,
  security 41907457509, stores 41907462979). No code change. Item 31 waits for the stand re-check. Lock released.
- 2026-11-05 (cloud session, core): no open item; checked egret's preliminary DO NOT SHIP on `8060179bce0c` against
  code and CI logs (`5c83dd13`). Copy-disk refusal: wire status is RESOURCE_EXHAUSTED, ADBC prints it as `INTERNAL:
  ... (ResourceExhausted; ...)` (harness reading; the CI small-disk check now requires `(ResourceExhausted;`).
  Complete answers that copy nothing now log `hdfs=reads ... localCopy=0`; file counts cover every table read.
  `ExecutionServiceTest` (completeAnswerReads... asserts the line). START-NOTES: small copy disks need a lower
  `hdfsLocalCopyMinFreeBytes`; Open question on that default. CI on `5c83dd13`: Dev CI 42005115898, Service hdfs
  42005115928 (small disk: join refused with ResourceExhausted), Catalogs CI 42005115931 green. No `package=true`
  (log-only change; item 31 waits for egret's final report / the stand). Lock released.
- 2026-11-05 (cloud session, core): ITEM 32 (`580dbdfa`, `23063397`, `04c70af7`). Default copy reserve relative
  (min(1 GiB, 10 % of the disk; maintainer's choice, Open question closed), cache line `reserve=default|set
  diskBytes=...`, WARN when the reserve is not below the disk; `hdfs=reads files=0 ... tables=none|unknown|endpoints=N`
  for complete answers reading no table / merged from peers. Tests: `ConfigAdapterTest` +1, `ExecutionServiceTest` +1.
  CI service hdfs: small disk with the default reserve, per-qid `hdfs=reads` check everywhere on SASL (first version
  called the check before its definition - fixed in `23063397`). Flake fix: `PeerReadGateTest.closingAnIdleFlightStreamEnds`
  leaked 8192 bytes once (Dev CI 42008636974; the server call thread still held a batch when the allocator closed; the
  test now waits for it). CI: Dev CI 42010391188 (`04c70af7`), Service hdfs 42010059761 (`23063397`, 12/12) and
  42008636957, Catalogs CI 42010059722 green. `package=true` dispatched on the unlock commit. Lock released.
  Package: pre-release `server-1.0.0-5f60db1ee304` from Dev CI 42012727794 (build, service gate, package green).
- 2026-11-05 (cloud session, core): **item 33** (maintainer 15:15). `a744ef50`: (C) copy disk filled up - reused copies
  were evictable while the same query made room for its new copies, then re-copied uncounted; now pinned first
  (`LocalCopyCacheTest.roomForNewCopiesNeverEvictsACopyTheSameQueryReuses`, `limitEvictionNeverEvicts...`), cached
  files first in merged batches; (A) complete batches with other column names renamed to the complete answer's
  (`RenamingStreamListenerTest`); (B) GROUP BY ordinals (`CopyBatchMergeTest.groupByOrdinalsNameTheirColumn` + a merged
  ordinal query); (E) parser log DEBUG. `75de58bc`: (D) distributedComplete skips subqueries
  (`DistributedCompleteMergeableTest`), sasl-cluster check for HdfsNetworkException. Behaviour note (requested by the
  maintainer): partial-mode `GROUP BY <ordinal>` is now answered in parts like `GROUP BY <column>`. CI: Dev CI
  42027060883, Service hdfs 42027060707 (12/12, new small-disk checks ok), Catalogs CI 42027060689 green; `package=true`
  Dev CI 42029413029 on `75de58bc` stopped at the service gate only because main had moved (service-cluster/security/
  stores not dispatched for an old sha); `package=true` re-dispatched on the unlock commit. Open: (E) partial q04 INTERNAL needs the stand's error text. Lock released.
- 2026-11-05 (cloud session, core): **item 33 (E)** - partial-mode q04 INTERNAL: the parser takes q04 as a one-table
  query of orders, so it was planned in parts and each endpoint read the EXISTS subquery's lineitem whole (fails on
  SASL short-circuit only). `aeb87cdf` + `9dbde204`: on short-circuit-only stores a partial query with a nested query
  (WHERE/FROM subquery, CTE, set operation) gets the complete answer (`QueryPlanner.nestedQueryCompleteReason`,
  `QueryPlannerTest.subqueriesOnWholeFileReadsGetTheCompleteAnswer`); other storage unchanged. `8e60638e`: copy
  refusals log `hdfs=reads ... copied=0 refused=noRoom` (`ExecutionServiceTest.copyRefusalLogsItsReads`). CI
  sasl-cluster: 14 TPC-H queries with subqueries in partial mode on every node, 42/42 exact (the first run on
  `aeb87cdf`, 42039028971, found q07/q08/q09/q13/q22's FROM subqueries still refused -> `9dbde204`). Dev CI
  42041121733, Service hdfs 42041126387 (12/12), Catalogs CI 42039029088 green. The earlier `package=true`
  42031858690 (on `bfe09a23`) was cancelled when this session's pushes started a newer Dev CI on main; `package=true`
  dispatched on the unlock commit. Lock released.
- 2026-11-05 (core lane): item 33 waits only for the stand. The `package=true` Dev CI 42043316941 on `50fe065a` is green
  (build, service gate: Service stores 42045656149, Service matrix (security) 42045649442, Service hdfs 42045642476,
  Service cluster 42045636399; package) -> pre-release `server-1.0.0-50fe065af50c`. No code change this session. Lock released.
- 2026-11-05 17:40Z (core lane): item 33 regression (egret check 4) analysed: no pin leak. The "in use" bytes of
  the refusal were the refused query's own reused copies. `18219b9c`: the refusal splits `reusedBytes` /
  `otherInUseBytes`, `hdfs=localCopyReleased inUseBytes=` per lease, a WARN reason when a complete query is not
  batched, and unit tests (20 sequential batched queries on a small disk -> `inUseBytes` 0; own vs other pins). The CI
  small-disk stage runs a complete sum -> DISTINCT -> GROUP BY 1, 2 sequence (13/13 complete batched,
  `otherInUseBytes=0`, release `inUseBytes=0`). Dev CI 42073731097 green, Service hdfs 42073730677 green (all
  cells). `package=true` dispatched on the unlock commit. Open: the stand's exact SQL for sp-group / sp-distinct /
  part-*-sp, plus the new log lines.
- 2026-11-05 18:30Z (core lane): item 33, the maintainer's exact egret SQL. `5b84e0a7`: every copy refusal of a
  complete answer logs `hdfs=completeInCopyBatches skipped tables= localCopy= copyBytes= reason=` (several declines
  were silent). `b9d279ab`: copy batches merge plain avg (via `AverageMerge`, exact for DECIMAL/integer) and several
  count(DISTINCT) columns (sp-group / sp-distinct); `CopyBatchMergeTest` +1, `ExecutionServiceTest` +2; CI small
  disk runs both exact queries over plain `lineitem_p` in complete mode (15 complete queries batched). First Service
  hdfs 42080311980 red only because the CI's pyarrow decimal mean rounds to scale 2 (server values right) ->
  `ed4b26d1`. CI on `ed4b26d1`: Dev CI 42082455680, Service hdfs 42082455107, Catalogs CI 42082455774 green. The
  previous session's `package=true` 42076153480 was cancelled (main moved). New Open question: bounded wait for copy
  room between tickets of one query (speed cells, partial `part-*-sp`). `package=true` dispatched on the unlock
  commit. Lock released.
- 2026-11-05 20:05Z (core lane): item 33 speed cells. `f53b9709`: new opt-in `hdfsLocalCopyRoomWaitMillis` (default 0 =
  refuse at once, unchanged): a ticket whose copies do not fit while other queries hold copies waits for a release,
  holding no copies meanwhile; `LocalCopyCacheTest` +4, `ConfigAdapterTest` +1; CI small disk gets a second server with
  `endpointsPerServer=4` running egret's partial `part-lineitem-sp` / `part-group-sp` 3x each. First Service hdfs
  42087909550 reproduced egret's refusals (each query: one ticket stalled for the full wait); `95d0234f` re-checks every
  second; `1e82115a` takes a jcmd thread dump in the stage (42093459677): waiting tickets woke each other in a
  notifyAll loop holding the cache lock (Dev CI 42093460272 red on the new 4-ticket regression test). `70ffac12`:
  unpin notifies only when a copy became unused. CI on `70ffac12`: Dev CI 42096491904, Catalogs CI 42096491894, Service
  hdfs 42096491844 green (attempt 2; attempt 1 `plain speed` died silently between docker run and the start check,
  unrelated) - speed cells exact, 18 waits, 0 refusals. The previous session's `package=true` 42084966934 failed its
  gate only because this session's lock commit moved main. `package=true` dispatched on the unlock commit. Lock released.
- 2026-11-05 21:30Z (core lane): the item 33 `package=true` Dev CI 42099508904 (on `5092f2c5`) failed in the build on
  the recurring flake `EndpointFailoverIntegrationTest.ticketPlannedForAnotherNodeGivesTheSameAnswerAndMovesItsLoad`
  (load 1000, want 700). Cause: the server moves an endpoint's load to the failover node in the background
  (`claimEndpointLoadLater`) and joins it only after the last batch, so the test's immediate check raced it.
  `bbc8e7c1`: the test waits up to 10 s for the handover (test only; Open question flake closed). Dev CI 42106064754
  green. `package=true` dispatched on the unlock commit. Lock released.
- 2026-11-05 21:45Z (cloud session, core lane): no code change. `package=true` Dev CI 42108450187 on `35c15ab2`
  green -> pre-release `server-1.0.0-35c15ab226b9` (item 33 complete in code/CI). Item 33 now waits only for the
  stand / egret re-check and the Open question on the `hdfsLocalCopyRoomWaitMillis` default; stopped early. Lock
  released.
- 2026-11-06 11:10Z (cloud session, core lane): item 34 (log hygiene) done in code/CI (`85293332`): partial planning
  refusals -> one WARN `query=refused mode=partial` line with its own qid + `hdfs=reads ... refused=partialPlan`;
  copy-disk refusals -> one WARN `result=noRoom` line, no stack. Tests `FlightSqlProducerTest.
  partialRefusalsLogOneWarnLineWithQueryIdAndReads`, `copyDiskRefusalLogsOneWarnLine`,
  `ExecutionServiceTest.refusedQueryLogsItsReadsLine`; small-disk CI stage asserts no NoRoomException stack. Dev CI
  42205205027, Service hdfs 42205205124, Catalogs CI 42205204951 green. `package=true` dispatched on the unlock
  commit; waits for the stand check. Lock released.
- 2026-11-06 11:45Z (core lane): item 34 package Dev CI 42207423706 (`deafc861`) green, pre-release
  `server-1.0.0-deafc861cce3`; nothing else open without the stand, no code change. Lock taken and released.
- 2026-11-06 14:40Z (core lane): item 35 done in code and CI (`2e128c2e`). Merges of distributedComplete take room in
  a node-wide budget of endpoint streams (`PeerStreamAdmission`; new settings `distributedCompletePeerStreams` and
  `distributedCompleteAdmissionWaitMillis`) and wait instead of failing. Arrow memory shortages are reported as
  RESOURCE_EXHAUSTED. Reproduced locally: before the change 16 + 32 concurrent failed 7/48; after it 48/48 and 56/56
  were exact. Dev CI 42228594645 (new step 48/48), Service cluster 42228613615, Service hdfs 42228617852, Catalogs CI
  42228594886 green. Open question added on the default budget. `package=true` dispatched on the unlock commit.
  Lock released.
- 2026-11-06 (core lane, cloud session 14:41-15:40Z): item 35 package run 42233371052 was cancelled (item 35 CI step
  compiled `duckdb==1.4.1` from source, 30-minute job timeout); fixed in `fd67ac4a` (1.5.6 wheel only, step timeout
  10 min); its package run 42238168755 built green, service gate failed only because `main` moved. Item 36 (3)
  (denials keep UNAUTHORIZED / PERMISSION_DENIED, one WARN line) and (5) (START-NOTES NameNode client settings) done
  in `4ca7be01`, Dev CI 42241541621 green (item 35 step 65 s). Item 36 (1), (2), (4) open, leads for (1) in Next
  steps. `package=true` dispatched on the unlock commit. Lock released.
- 2026-11-06 (cloud session, core lane): item 36 (1) part 1 in `ece08961`, Dev CI 42247203245 green. With local
  copies, DC merges open one endpoint per node at a time, so sibling endpoints of one node no longer hold copy room
  while they wait to be read (the cause of the stand's first `No room` refusal under `speed`). Copy-room refusals
  now count copies deleted while still open. The deleted-open leak is not reproduced: local DuckDB 1.5.6 checks
  rule out DuckDB holding files after close (see Next steps). The previous `package=true` run 42244135498 built
  green, but its service gate failed again because `main` moved. `package=true` dispatched on this unlock commit.
  Lock released.
- 2026-11-06 (cloud session, core lane): item 36. (1) CI stage "dc small disk" in the Service hdfs sasl-cluster speed
  cell (`9b9875c0`, Service hdfs 42255067021 green, 16/16 exact, no deleted-open copies): the stand's leak does not
  reproduce in CI with part 1. (2) keytab-only start: the krb5 `default_ccache_name` is read; a non-file default
  fails the start with the cause (`06e3c0e5`; changes start behaviour only where every HDFS read failed anyway, as the
  maintainer asked). (4) one-line refusal / failure log lines (`ba8b5d82`). Dev CI 42255936543 green. `package=true`
  dispatched on the unlock commit. Lock released.
- 2026-11-06 (cloud session, core lane): item 36 (4) rest (`e7b4bfa6`, Dev CI 42264944379 green): a query failing on a
  pool stopped by a node stop logs one WARN (`result=stopping`) and answers UNAVAILABLE instead of an ERROR stack
  and INTERNAL (status change for stop-time failures only, same as the drain's refusals); a stream starting during
  stop skips its cancel check; `pool=queueGrowth` at most once per 10 s with `peakQueued`/`suppressed` (new
  `IoPool`, refused tasks no longer counted active); `views=unreadableTable` INFO when local copies answer. "SQL
  twice" still needs a stand log line. `package=true` dispatched on the unlock commit. Lock released.
- 2026-11-06 18:40Z (cloud session, core lane): nothing to do but wait. Item 36 is packaged as pre-release
  `server-1.0.0-6384bc55b173` (package Dev CI 42267369022 green; service gate Service cluster 42269501072, hdfs
  42269586098, matrix (security) 42269591550, stores 42269597085 all green). Waiting for the stand rerun ((1) leak,
  (2) keytab start, (4) logs plus one log line for "SQL twice") and "ITEM 36 DONE". Lock released.
- 2026-11-07 (cloud session 03:40-05:40Z, core lane): item 37 (a)-(d) done in code and CI (`04637d9e`..`35d9420a`):
  storage denials PERMISSION_DENIED with one WARN (status change for storage refusals only, as the maintainer asked),
  failed views retried, refusal reason without SQL, `hdfs=noTicketCache` WARN, stop order through `StopGate` +
  Hadoop shutdown hook + own Flight executor. New Service hdfs stage (ha-krb / ha-krb-sasl balanced, HDFS
  permissions on) found two more bugs, fixed: one unreadable table failed the server's start; such a table stayed
  denied up to 60 s after its permission was back. Earlier stage runs 42336170913, 42337610848, 42338931140,
  42339761143, 42340849900 failed on those findings; final Dev CI 42342174052 and Service hdfs 42342173100 green.
  `package=true` dispatched on the unlock commit. Lock released.
- 2026-11-07 07:05Z (cloud session, core lane): orchestrator note on item 37 done. Pre-release
  `server-1.0.0-06c5adc7d7c9` published from branch `pkg/06c5adc7` (fixed commit, so `[skip ci]` pushes to `main` no
  longer fail the service-gate): Dev CI 42348141046, Service cluster 42348149036, hdfs 42348150642, security
  42348152343, stores 42348154085, all green. New `tools/ci/package-release.sh` does this in one command. Item 37 now
  waits for the stand. Lock released.
- 2026-11-07 18:40-19:30Z (cloud session, core lane): item 38 (1)-(4) in `b69660b9` (keyring/KCM ticket-cache hint
  via `klist -s`, drain waits for late gate calls and names cut ones, one-line / INFO-while-stopping fallback reason,
  START-NOTES stop log). Tests: HdfsTicketCacheTest (+2), ShutdownDrainTest (+2), LogUtilFirstLineTest. CI green:
  Dev CI 42403022881 (push), package run on `pkg/b69660b9`: Dev CI 42403052289, Service cluster 42403042241, hdfs
  42403044908, security 42403047248, stores 42403049750. Pre-release `server-1.0.0-b69660b9260a`. Item 38 waits for
  the stand. Lock released.
- 2026-11-09 12:43-13:20Z (cloud session, core lane): item 39 (a) part 1 (`ffe0b1d2`: ambiguous plain names are
  INVALID_ARGUMENT naming the schemas, setting `defaultSchema`) and, before the maintainer's lane split reached this
  session, item 39 (b) (`39f84617`: cgroup limit of the process's own cgroup and its parents, `memoryBudget` start
  line, Dev CI scope step; caveat: the runner's JDK already saw the scope limit). Dev CI 42620776092 green. Note for
  the plugins lane in PLUGINS-STATUS.md. Next: (a) part 2, per-session schema. Lock released.
- 2026-11-09 13:40Z (lane 3): ITEM 39(d) DONE `a952f415` on `main` (core files touched: `PeerStreamAdmission`,
  `DistributedComplete`, `HadoopArrowFlightServer` start line, Dev CI item 35 step). The dc merge budget now follows
  min(direct memory, Arrow allocator limit `arrowAllocatorLimitBytes`, 2 GiB default) - the cluster's 8g direct had
  admitted 64 streams into a 2 GiB allocator; one-row merges take no permits. Dev CI 42621419498 green on
  `lane/distributed` (2g and 8g direct, 48/48 exact each). No package run (core lane packages item 39). Details in
  LANE3-STATUS.md.
- 2026-11-09 13:45-14:35Z (cloud session, core lane): ITEM 39(a) DONE. Part 2 in `53647b1a` + `655bec3a`: per-session
  schema of plain names (session option / call header `schema`, a text rewrite checked by DuckDB's parse; additive,
  no change without the option or header). Dev CI 42628870401 failed on the new test only (it expected partial
  answers for a mixed-case name and a join with an unqualified name); test fixed, Dev CI 42630578494 green. Existing
  behaviour, not changed: partial answers find a table's files by its name as written (`FROM Orders` -> NOT_FOUND
  `Could not find Arrow schema`, case-sensitive paths) and need every name qualified. No package run yet: waits for 39 (c). Lock released.
- 2026-11-09 (lane 4, item 39 (c) part 1, merged from `fix/39c-point`): core change for the core lane to know -
  `CatalogViews.current()` is no longer one lock for every query: when the views are only old (same data version)
  one query refreshes them and the others use the views of before (`refreshIfDue()` keeps the old synchronized body;
  counter `servedDuringRefresh()`). New opt-in setting `duckDbParquetMetadataCache` (DuckDbAdapter.configureConnection).
  Workflow `hdfs-point-perf.yml` (lane 4 only). Dev CI 42623741690, 42632180687 (rebased on 655bec3a) green on the branch. Details: CATALOGS-STATUS Log.
- 2026-11-09 (lane 3, D15, merged 7c54dfde + ace241be): small core change for the core lane to know -
  `ExecutionService.qualifyAsResolved(query)` (the body of `qualifyPlainNames` without its HDFS short-circuit gate;
  `qualifyPlainNames` calls it). `DistributedComplete.stream` plans merges from it: with plain table names (TPC-H with
  `defaultSchema=tpch`) every dc query fell back to one node (`Name the table with its schema`). Service cluster
  speed-dc cells now also run TPC-H with plain names. Found there: the hdfs-ha failover bug above. Details: LANE3-STATUS Log.
- 2026-11-09 14:40-15:35Z (cloud session, core lane): HDFS NameNode failover bug (bug-first from lane 3, D16) fixed in
  `2429782f`. Cause from libhdfs3's source (ClickHouse fork, `NamenodeProxy.cpp`): its HA retry switches NameNode and
  tries again up to `dfs.client.failover.max.attempts` (15) times with no pause, so a `haadmin -failover` window with
  both NameNodes standby exhausts it in milliseconds. Fix in `DuckDbAdapter`: `retryOnStandby` runs a query again
  after 0.5/1/2/4/8 s when a standby refusal (`standbyNameNode`: "is not supported in state standby" /
  `StandbyException`) came before anything was sent - prepare, catalog view (`beforeSend` also reads failed-view
  reasons), or the stream before its first batch (found while testing: DuckDB's errors during `loadNextBatch` arrive
  as an Arrow `IOException`, not a `SQLException`). Never after a batch was sent; the once-only paths (registered
  Arrow streams) unchanged; no status code / setting / wire change. Log INFO `duckdb=standbyRetry run= delayMs=`,
  WARN `... result=failed`. Test `DuckDbStandbyRetryTest` (5: text, refused twice then answers, refused every run,
  refused in the stream before the first batch, refused after a batch = not run again). Dev CI 42638389703 green;
  Service cluster 42638482163 (dispatch on `main`) 13/13 green incl. hdfs-ha loss (ok 200, 0 errors) - but the cell
  was intermittent before and the job log has no server log, so one green run does not prove the retry fired; lane 3
  (D16) should watch the next runs. Not done: checkstyle/spotbugs only in CI (local plugin download failed offline;
  CI build job green). Item 39: (a), (b), (d) DONE; the core lane's `package=true` waits for (c) (catalogs lane, in progress).
- 2026-11-09 15:05-15:30Z (lane 3 session): D16 DONE 97a2b7bb - the standby retry of `2429782f` confirmed in the
  `service-cluster.yml` hdfs-ha loss cell (now two NameNode failovers + per-server `standbyRetry` counts): run
  42642657223 one refusal retried after 500 ms and answered, 0 errors; 42641106647 also green. Workflow only.
- 2026-11-09 18:40-18:50Z (cloud session, core lane): nothing taken. Item 39: (a), (b), (d) DONE; (c) still open on
  the catalogs lane (next there: file pruning by footer statistics; `LOCK-CATALOGS` 15:23:58Z, older than 150 min), so
  the core lane's `package=true` and "ITEM 39 DONE" still wait. Item 38 waits for the stand. Newest main Dev CI
  42641096583 (2b61650d) green. Lock released.
- 2026-11-09 19:03-19:50Z (lane 3 session): D13 (c) merged into `main` (74971b9a + 60c36431), CI/test only: the
  `service-cluster.yml` loss cells stream a slow merged scan across the node kill; runs 42680042903 + 42681427105 green,
  `peer lost ... retry` UNAVAILABLE seen 3 times, every retry exact. Details in `LANE3-STATUS.md`.
- 2026-11-09 19:40-19:50Z (cloud session, core lane): nothing taken. Item 39: (a), (b), (d) DONE; (c) still in
  progress on the catalogs lane (`LOCK-CATALOGS` 19:22:09Z, active), so `package=true` and "ITEM 39 DONE" still wait.
  Item 38 waits for the stand. Newest main Dev CI 42641096583 (2b61650d) green; later main commits are lane 3
  workflow/test changes (D13 (c), Service cluster 42680042903 + 42681427105 green). Lock released.
- 2026-11-09 (lane 4, item 39 (c) part 3, b0f82a47): core change for the core lane to know - `ExecutionService
  .readComplete` now passes the SQL through `CatalogViews.prunedFiles`: a plain single-table query over a directory
  table reads only the files its WHERE clause can match by footer min/max (`FileStatsPruner`); new setting
  `fileStatsPruningMaxFiles` (default 1024, 0 = off; Open question Q10 in CATALOGS-STATUS.md).
  `tools/ci/service-cluster-data.py` takes an optional 4th argument `mod|range` (default `mod`, unchanged for
  service-cluster / service-hdfs).
- 2026-11-09 20:03-20:40Z (lane 3 session): D13 (b) merged into `main` (3a595503 + dd9090a8), CI/test only: the
  `service-cluster.yml` `hdfs-ha loss` cell counts the reads each NameNode answered per failover window (queries
  after each failover reach the new active NameNode); Service cluster 42689843545 + 42691698496 green. Details in
  `LANE3-STATUS.md`.
- 2026-11-09 20:40-20:45Z (cloud session, core lane): nothing taken. Item 39: (a), (b), (d) DONE; (c) still in
  progress on the catalogs lane (`LOCK-CATALOGS` 20:21:07Z, active; parts 1-3 on `main`), so `package=true` and
  "ITEM 39 DONE" still wait. Item 38 waits for the stand. Newest main Dev CI 42690037660 (32ebda26, part 3) green.
- 2026-11-09 (catalogs lane): **ITEM 39(c) DONE bf72114c** - part 4 (file pruning also for aliased single-table
  queries; core files `CatalogViews`, test `FileStatsPrunerTest`). HDFS point perf 42689843600: NameNode opens per
  point-mix query ~20 -> ~11, q/s +3..15% on the CPU-bound cell. Item 39 can be packaged. Follow-ups and Q10/Q11 in
  `CATALOGS-STATUS.md`.
- 2026-11-10 03:40-05:25Z (cloud session, core lane): item 39 last step. The code was pushed by the previous
  session (877cf100: hadoopfs afc4 pinned in CI, `hdfsMetadataCacheTtlMs` default 30000 on hdfs://, Q11
  `duckDbExternalFileCache=true` on hdfs://), which left no Log line and `LOCK` set. On 877cf100: Dev CI 42700518633,
  Service hdfs 42700518331, Service cluster 42700518286, Catalogs CI 42700518131 green. HDFS point perf 42700537172
  (two runners): balanced c1 70.2 / 47.8 q/s with the TTL vs 57.0 / 41.4 with `-DhdfsMetadataCacheTtlMs=0`, NameNode
  opens per query 0.00 vs 10.8; c8 +20 %, c32 +16..25 %; without the file cache c1 56.5 / 44.2 q/s. Rewrite-in-place
  check `fresh=true` in all four variants: once the TTL is over the rewritten file is read. Within the TTL
  (`rightAfter`) balanced / speed / no-file-cache still answer from the old file, as the 30 s TTL allows;
  `-DhdfsMetadataCacheTtlMs=0` reads the new file at once. `package=true` NOT done: run 42751144566 (71959a39)
  failed in its service gate (Service hdfs 42752652430: KDC containers timed out in two Kerberos cells, then a re-run
  read the stale attempt-1 artifact; fresh run 42755619561 failed in a third Kerberos cell). Fix 98574893 (CI only):
  `service-hdfs-cell.sh` KDC apt with retries/timeouts, up to 3 tries, `kdc:` progress lines, wait up to 900 s; the
  result upload uses `overwrite: true`. Confirmed in Service hdfs 42757164355: ha-krb balanced `apt try 1 04:43:56`,
  `try 2 04:49:45`, `installed 04:53:01`, pass. `package=true` 42757195073 on `ci/core-39pkg` (98574893): build
  green after one re-run (curl reset on an asset); the gate failed because `docker build` of the
  `eclipse-temurin:17-jdk-focal` server images hit apt errors (`apt-get update ... did not complete`) in Service hdfs
  (ha speed, ha-krb-sasl speed), Service cluster 42759086361 (8 cells) and Service stores 42759093846 (mysql speed:
  `Commands out of sync` in q08, probably a separate flake). Service security 42759089892, Dev CI push 42757164357,
  Catalogs CI 42757164549 green. Next: re-dispatch `package=true`. If the mirror stays bad, give the
  server-image `docker build` steps the same apt retries (several workflows, maybe a shared helper). Lock released.
- 2026-11-10 05:40-06:40Z (cloud session, core lane): **ITEM 39 DONE.** CI only, two commits: `tools/ci/server-image.sh`
  (shared by Service hdfs / cluster / HDFS point perf: the focal server image with apt retries/timeouts, up to three
  `docker build` tries, `server-image:` lines) and an Ubuntu mirror fallback (Azure mirror first, archive.ubuntu.com
  second) for that image, the KDC container (`service-hdfs-cell.sh`, try 2) and Dev CI's hadoopfs library debs
  (`curl --retry-all-errors`), after `package=true` 42763755240 (90b3def5) failed fetching libssl1.1 from
  archive.ubuntu.com (connection reset). `package=true` 42764387193 (894afb9b) green: build, service gate (Service hdfs
  42764375265, cluster 42767259358, stores 42767268942, security 42767265035), pre-release `server-1.0.0-894afb9b48c4`.
  Dev CI push 42764375712, Catalogs CI 42764375651 green. No CHANGELOG line (no runtime change). Lock released.
- 2026-11-10 07:50Z (plugins lane, item 40(a), maintainer exception): `flight-server` core change d295fe36 -
  `resourceProfile=speed` sizes the shared DuckDB's default memory limit with the JVM reservation of Q-40a (C) (heap
  min(-Xmx, max(1 GiB, in use x 2)), direct min(direct, 1 GiB + 25 %)); `HostLimits.usedHeapBytes`, start log
  `memoryBudget ... usedHeapMiB=`; Dev CI step "speed's JVM reservation under memory pressure". Dev CI 42775184825
  green on `fix/40a-s3`. `balanced` unchanged. No `package=true` from this lane yet: the next pre-release should contain
  it for the gizmo wave (see PLUGINS-STATUS Open questions).
- 2026-11-10 06:41-07:52Z (core lane): ITEM 41 steps (1)-(3). `39edad76` afc6 default + `hdfsSaslDataTransfer` + CI
  topology `sasl-direct` (Dev CI 42770827832, Service cluster 42770827766, Catalogs CI 42770828168 green; Service hdfs
  42770827746 red only in sasl-direct: `extensionVersion=unknown`, the start's AppConfig is read before `--data-dir`);
  `14276f6b` fix + regression (`ConfigAdapter.duckDbHdfsExtension`; Service hdfs 42772689452: data exact, partial-mode
  subqueries / plain names fell back to generic partial rules); `68d2c866` `DataStore.saslPartialRules` keeps items 31 /
  33 (E) on the direct path (Dev CI 42774303168 green; Service hdfs 42774301990 red only in the item 32 per-query
  hdfs=reads check); `8766455b` sasl-direct skips that check (Service hdfs 42775949664 12/12 green, Catalogs CI
  42775949965 green; its Dev CI push run was cancelled by a later push, code identical to 42774303168). CHANGELOG +
  START-NOTES lines. `package=true` dispatched on `pkg/37bf9401` (= main incl. the plugins lane's d295fe36): runs
  listed in Next steps. Open question added (hdfs=reads on the direct path). Lock released.
- 2026-11-10 09:05Z (plugins lane, item 42, maintainer exception, core files): merged db35b57a into `main`.
  `ResourceProfile.speedMemoryBytes` caps speed's shared DuckDB limit at the DuckDB budget (`DuckDbSizing.withinBudget`);
  `CatalogViews.pruning` + `ExecutionService.completeFromCopies` / `completeInCopyBatches` prune point queries before
  the local-copy rewrite (SASL short-circuit-only nodes now log `views=prunedFiles`), `CopiedQuery.pruned` skips
  `requireReadableHere` in `FlightSqlProducer.streamComplete`; `service-hdfs-cell.sh` gains the `pointPruning` stage
  in the sasl cells. Details and Q-42 in `PLUGINS-STATUS.md`. Branch CI 42781954321 / 42781957575 green.
- 2026-11-10 (lane 4, item 40(b)): core file touched: `DuckDbAdapter.requireAllowedFunctions` (parse check name scan
  with `indexOf` instead of two regexes; same names, order and refusals), commit 48adb2ac. Details in
  `CATALOGS-STATUS.md`.
- 2026-11-10 (lane 4, bug-first for the core lane): Dev CI on main red since 004d844e ("older hadoopfs build no longer
  fails the start"; its own push run 42785235869 was cancelled): `GoldenDuckDbSetupTest
  .setupStatementsOfEveryStorageConfiguration` differs from `golden/duckdb-setup.txt` - the hdfs configs now record
  `QUERY SELECT extension_version FROM duckdb_extensions() ... 'hadoopfs'` + `QUERY SELECT name FROM duckdb_settings()
  WHERE name LIKE 'hdfs%'` and no longer `SET hdfs_connect_timeout_ms / hdfs_read_timeout_ms /
  hdfs_metadata_cache_ttl_ms` (the test's DuckDB has no hadoopfs, so the probe drops them). Reproduced locally (run
  42786787681, head 5fc352be); lane 4's 48adb2ac does not touch the setup statements (parse check only). Not touched by lane 4: either update
  the golden (`-Dgolden.update=true`) or make the test's fake report the hdfs settings so the SETs stay covered.
- 2026-11-10 (lane 3, item 43): merged into main at 502e295d (core files `DistributedComplete`, `PeerStreamAdmission`,
  `ConfigAdapter`, `HadoopArrowFlightServer`): dc point lookups computed on the planning node (new setting
  `distributedCompletePointLookups`, default `local`, Q4 in `LANE3-STATUS.md`), other small merges on probation
  without permits. Service cluster 42786623655, Dev CI 42786620428 green. For the core lane's next package.

- 2026-11-10 08:40-09:45Z (core lane): ITEM 41 DONE - package runs on `pkg/37bf9401` all green, pre-release
  `server-1.0.0-37bf9401d77c` (7 assets); branch deletion refused by the session's permissions (left for the maintainer).
  11:00 note: `004d844e` (DuckDB JDBC closes a statement on a refused SET -> look up the hadoopfs version / `hdfs*`
  settings first, WARN `hdfs=extensionTooOld`; DuckDbAdapterTest +1 real-DuckDB regression test) + `7b36459b`
  (golden setup test answers the lookups as afc6; Dev CI 42786787681 was red on it, lane 4 flagged it) -> Dev CI
  42789413482 green. `c48c78d9`: `sasl-direct` cell on `authentication,privacy` -> Service hdfs 42785951630 green
  (direct=true). `ci-assets` extension set refresh not done (shared asset change refused; sha of the rebuilt set in Next
  steps). 40(b) not DONE yet, so no cluster package. Lock released.
- 2026-11-10 (core lane, 09:43-10:35Z): item 41 follow-up (2): `hdfs=reads ... direct=true nodeLocal remote
  remoteBytes unknown` per query on the direct SASL path (`7e716797`; `a8ded50d` moves the complete-answer line into
  `completeFromCopies` after the plugins lane's Q-42 `15220a77` started pruning there), `sasl-direct` per-query check
  re-enabled in `service-hdfs-cell.sh`. Dev CI 42794847349 green; Service hdfs 42794862424 green (attempt 2, a
  setup flake on ha-krb-sasl balanced in attempt 1): 402/402 queries with a line, 841 remote files, unknown 0. 40(b)
  not DONE yet, so no cluster package. Lock released.
- 2026-11-10 10:41Z (core lane): nothing open but the cluster package, which waits for "ITEM 40(b) DONE" (catalogs
  lane, its lock held since 10:21Z); no code change, stopped early. Lock released.
- 2026-11-10 13:42Z (core lane): still waiting for "ITEM 40(b) DONE" (catalogs lane, lock held since 13:24Z, working on 40(b) after 3a01265e); no code change, stopped early. Lock released.
- 2026-11-10 16:10Z (lane 4): **ITEM 40(b) DONE 135e6dac** (catalogs lane; numbers in CATALOGS-STATUS.md: small
  query c1 p50 -10..15 % vs deafc861, HDFS point cell +2..6 % vs 894afb9b; Dev CI on main 42837979902 green). The
  core lane's package for the real cluster (maintainer 11:30) is unblocked.
- 2026-11-10 16:41-17:20Z (core lane): the build for the real cluster - Dev CI `package=true` 42857169249 on
  `pkg/2ff22144` (= main after ITEM 40(b) DONE) green with Service cluster 42860270956, hdfs 42860277541, security
  42860284292, stores 42860290386; pre-release `server-1.0.0-2ff221447b5d`. No code change. Lock released.
- 2026-11-10 20:42-20:55Z (core lane): no open item; looked at the orchestrator's balanced-OOM finding on
  `server-1.0.0-2ff221447b5d` (egret FRESH 42865250390): cause is Q-42(a)'s budget cap (128 MiB per connection on
  6 GiB / -Xmx3g / direct 2g), not a code bug. New Open question Q-43m with options (A proposed: speed's reservation
  for balanced's cap). No code change, no CI run. Lock released.
- 2026-11-10 21:45Z (core lane): no open core item. Q-43m answered by the maintainer's 00:05 note and fixed in the
  plugins lane as item 44 (2335ddc6: balanced cap from the 40(a) reservation, floor 512 MiB; tpch-perf 42903634429
  fix/44 balanced 22/22); marked answered here. Dev CI 42906724548 on main (a5bccf56) still running (plugins lane's).
  No code change, no CI run started. Lock released.
- 2026-11-11 03:40Z (plugins lane, FYI for the core lane): **item 44 (2) merged into `main`** (8ea12800, e75705c9):
  this is a small core change. New optional setting `hdfsAccessRecheckMs` (default 10000 on `hdfs://`). With it,
  `FlightSqlProducer.checkQuery` asks the NameNode about each table directory of a query at most every 10 s
  (`ExecutionService.recheckAccess` -> `ParquetAdapter.recheckAccess` -> `HadoopDataStore.checkReadable`, i.e.
  `FileSystem.access`), so a Ranger revoke is no longer hidden by the caches. Dev CI 42952000343 and Service hdfs
  42952002696 are green on `fix/44`. **ITEM 44 is complete (fix/44 merged).** Your morning `package=true` on `main`
  includes it.
- 2026-11-11 (core session, 03:45-04:55Z): maintainer's 00:45 morning build. hadoopfs `51b7220-afc8` made the CI /
  release default (29f1267b: `hadoopfs-pinned.sh` name + sha256, workflow comments, CHANGELOG); `fix/44` fully merged
  already. Dev CI `package=true` on `main` (42955017367) failed only at the service gate (`main` moved to the docs-only
  3fb1961f during the build); repackaged on `pkg/29f1267b`: Dev CI 42956935228 green, Service cluster 42955011424, hdfs
  42955011583, security 42958566480, stores 42958570049, Catalogs CI 42955011409 -> pre-release
  `server-1.0.0-29f1267b995f`. Gate note for later sessions: dispatch `package=true` on a `pkg/<sha>` branch from the
  start, since docs commits from other lanes move `main` during the ~20 min build.
- 2026-11-11 17:10Z (plugins lane, FYI): ITEM 46 merged into `main` (c96a1272; core files `DuckDbSizing`,
  `FlightSqlProducer`, `HdfsSaslDataTransfer`, `ServerModule`, `HadoopArrowFlightServer`). Runners could not resolve
  `*.ubuntu.com`: Dev CI, `tools/ci/server-image.sh` and the Service hdfs KDC container now fall back to
  `mirrors.kernel.org` (03cc8190, 74464701). Dev CI 43056505119, Service hdfs 43060538104 green on `fix/46`.
  Not packaged: the next `package=true` is the core lane's call.
- 2026-11-11 (core session, 17:44-18:25Z): no open core item; item 46 (plugins lane) was merged unpackaged, so
  `package=true` on `pkg/74464701`: Dev CI 43071198734, Service cluster 43074009015, security 43074016951, stores
  43074022598, hdfs 43064709693, Catalogs CI 43064709784 all green -> pre-release `server-1.0.0-74464701e372`.
- 2026-11-11 (core session, 18:40-18:50Z): no open core item. Q-40b-1 (catalogs lane, 2f31c071, pruning off by
  default for a local dataDir) is on `main` unpackaged; catalogs (item 47) and lane 3 (item 48) hold their locks, so
  the next `package=true` waits for their DONE lines. No code change; lock released.
- 2026-11-12 (lane 3): merged into `main` 97ad4f22: item 48 (dc filtered one-row aggregates over <= 4 pruned files
  computed locally, new setting `distributedCompleteLocalAggregateMaxFiles`) and Q3 (default `arrowAllocatorLimitBytes`
  = 75 % of direct memory, at least 256 MiB). Touches `ConfigAdapter`, `ServerModule`, `ExecutionService.prunedFilesHere`,
  `DistributedComplete`. Branch CI: Dev CI 43145794759, Service cluster 43145797836 green. `package=true` dispatched.
- 2026-11-12 (lane 4, item 47 = Q8, 2c169a53): core change for the core lane to know - new
  `server.duckdb.HiddenAttachments`; `DuckDbAdapter` creates its temp macros on every connection (shared, session,
  private) and `requireAllowedFunctions` refuses qualified metadata calls and `pragma_table_info` / `pragma_storage_info`
  / `pragma_show` / `pragma_metadata_info` - only while a plugin has attached a database (jdbc plugin); other setups
  unchanged. Dev CI 43147991919, Catalogs CI 43147994336 green. Unpackaged: for the next core package.
- 2026-11-12 (core session, 03:46-04:30Z): packaged `main` 2c169a53 (Q-40b-1, items 47, 48, Q3) on `pkg/2c169a53`:
  Dev CI 43150534816, Service cluster 43152195437, hdfs 43152198658, security 43152201884, stores 43152204958 green ->
  pre-release `server-1.0.0-2c169a53db3b`. Lane 3's package run on `main` (43147654545) was refused by the gate
  (`main` moved). No code change; lock released.
- 2026-11-15 (core session, 22:37-23:15Z): item 49(a) on `fix/49a`, merged into `main` (376c7ded): read-only SqlInfo
  DDL values (upstream 245281c), opt-in `streamTimingLog` line (upstream 1f3551f; additive setting, default off),
  upstream 3bb34ba not needed (S3 `connectionCaching` exists). Dev CI 43770907427 green. Wire note: SqlInfo
  `SQL_DDL_SCHEMA` / `SQL_DDL_TABLE` now false - a correction of advertised capabilities the maintainer's item asked
  for; no command changes. Next: none for the core lane; package once 49(b)-(d) are DONE / NOT NEEDED. Branch
  `fix/49a` can be deleted. Lock released.
- 2026-11-15 23:35Z (plugins lane): ITEM 49(b) DONE f0adaf52 - core change by the maintainer's exception:
  `services/CacheLimits` caps the metadata caches (footers 50 000, table schemas / sample files 4 096, file plans 1 024,
  table statistics 4 096; upstream fd3c76a1). Upstream's prepared-statement map and a5d6a43 (scan cancellation,
  `duckDbMaxConcurrentStreams`) NOT NEEDED: kestrel's handles are stateless and `ProducingStreamGate` + the DuckDB cancel
  watch already do more (reasons in `PLUGINS-STATUS.md`). Dev CI 43770929566 green on `fix/49b`. Runtime change:
  counts toward the 49(a)-(d) package.
- 2026-11-15 23:55Z (lane 3): ITEM 49(d) DONE 64d566cb - core change by the maintainer's exception: inventory
  refresh in `ClusterService` / `ServerModule`, new setting `fileInventoryRefreshSeconds` (see the note at the top).
  Dev CI 43772386973, Service cluster 43770896293 green on `fix/49d`. Runtime change: counts toward the 49 package.
- 2026-11-16 (core session, 00:19-00:45Z): packaged `main` 7ab48cd6 (item 49(a)-(d)) on `pkg/7ab48cd6`: Dev CI
  43779798629, Service cluster 43779843821, hdfs 43779846125, security 43779848053, stores 43779850715 green ->
  pre-release `server-1.0.0-7ab48cd6675c`. No code change; branch `pkg/7ab48cd6` can be deleted (delete refused with 403 in the session); lock released.
- 2026-11-16 (lane 3): ITEM 50 merged into `main` (7648bc7a, d2e27119): dc one-row aggregates / LIMIT <= 10 000 over
  <= `distributedCompleteLocalScanMaxBytes` (new, default 256 MiB) and unfiltered `count(*)` computed on the planning
  node; local dc paths on unshared dataDirs now require every inventory file held here. Touches `QueryPlanner`,
  `ExecutionService`, `DistributedComplete`, `dev-ci.yml` (item 35 step: point lookups `merge`). Details in LANE3-STATUS.md.
- 2026-11-16 (core session, 01:30-02:05Z): packaged `main` d2e27119 (item 50) on `pkg/d2e27119`: Dev CI 43786741509,
  Service cluster 43788205329, hdfs 43788208920, security 43788212571, stores 43788216221 green -> pre-release
  `server-1.0.0-d2e27119fda4`. No code change; lock released.
- 2026-11-16 (core session, 08:08-09:30Z): ITEM 51 (runtime join filters from the ticket, UPSTREAM-SYNC S8 ported):
  `RuntimeFilters` (decode ARF1/ARF2, condition), `ParquetQueryParser.withExtraCondition` / `sourceColumnOf`,
  `ExecutionService.readParquet(..., RuntimeFilters)`, `FlightSqlProducer.getStream` reads field 15. Tests
  `RuntimeFiltersTest`, `RuntimeFilterIntegrationTest` (TPC-H-shaped joins equal with and without the block, malformed
  refused), `ParquetQueryParserTest`, `FlightSqlProducerTest`. Dev CI 43830148409 failed (FlightSqlProducerTest stubs
  on the old overload; fixed 6f0aa5a0), Dev CI 43831943883 green; packaged on `pkg/6f0aa5a0` (43834254344, service runs
  43836555978 / 43836560693 / 43836564596 / 43836569443) -> `server-1.0.0-6f0aa5a026fa`. Q-51a added. Lock released.
- 2026-11-16 20:50Z (core lane): ITEM 51 DONE - marten SF10 ours vs ours_rf numbers on 6f0aa5a026fa written into
  Next steps (runs 43899589063 / 43899594632, 22/22, ~3 % order-corrected gain; q21 / q11 best). No code change, no CI
  run. Q-51a open. Lock released.
- 2026-11-17 15:30Z (core lane): ITEM 52(a) DONE 183a1775 - `memoryBudgetBytes` / `FLIGHT_MEMORY_BUDGET` overrides memory
  detection (`source=setting`), WARN `memoryBudget=unset` on host-sized starts > 64 GiB; HostLimitsBudgetTest (6).
  External file cache measured: fills to ~88 % of `memory_limit`, RSS ~1.45x it (numbers in Next steps). Dev CI
  44111204306 green. Q-52a added. No package (after 53-55). Lock released.
- 2026-11-17 15:45Z (plugins lane, core-lane note): item 53 changed a core default in `ResourceProfile` -
  `resourceProfile=balanced` now supplies `duckDbSharedDatabase=true` (7f53357e; numbers and Q-53 in PLUGINS-STATUS.md).
  `-DduckDbSharedDatabase=false` restores a DuckDB per connection.
- 2026-11-17 15:58Z (lane 3, core-lane note): item 55 (b) merged (b5c677a9): new opt-in `distributedAggregateMinBytes`
  (default 0 = off) - with `distributedComplete=false`, aggregates over >= that many bytes of files after footer pruning
  are merged across the nodes like dc; the server then starts the dc path (`DistributedComplete.aggregatesOnly`) and its
  internal-call authenticator. New Service cluster cell `speed-agg`. Default question: LANE3-STATUS Q5.
- 2026-11-17T16:10Z (lane 4, item 54, no core change): for item 52 - balanced (`connections=2 memoryLimit=1075MiB
  budgetMiB=3174`, -Xmx2g, direct 1g, 6 GiB container) was OOM-killed during 4 concurrent full lineitem SF5 scans on HDFS
  (HDFS point perf run 44116044127, runner a); balanced peaked at the 6144 MiB limit in every scan variant, speed at 1.9-2.3 GiB.
  Details in CATALOGS-STATUS.md item 54.
- 2026-11-17T18:45Z (core lane): nothing open - 52(a) DONE; the package waits for 52(b) / 55(c) (lane 6), 54 (lane 4),
  55(a) (lane 5); 53 and 55(b) DONE. Full run green: package Dev CI 44143892740 on `pkg/f4feb0d5` + Service cluster
  44146698684, hdfs 44146705728, security 44146711823, stores 44146719328 (main since then: CI tooling / docs only).
  Stopped early.
- 2026-11-17T19:10Z (lane 5, item 55 (a), core changes): merged into main dfaac51c - dc forwards plain-scan endpoint
  batches (`distributedCompleteForwardScans`), sizes its local decisions from the views' file list, and plans merged
  one-row aggregates / small LIMITs with one endpoint per node (`distributedCompleteSmallAnswerEndpointsPerNode`);
  `QueryPlanner.plan(query, maxEndpointsPerNode)` added. Full Dev CI 44154760020, package 44154778833 pending.
  Details in LANE5-STATUS.md.
- 2026-11-17 19:45Z (lane 6): item 52(b) merged (bdeda437): new setting `duckDbExternalFileCacheMaxBytes` caps the
  external file cache of the DuckDB-per-connection mode (recycles a connection above its share after a query); shared
  DuckDB unchanged. Default in Q-52b. Fast tier 44156451682 green, full Dev CI 44158521271 pending.
- 2026-11-17T19:50Z (core lane): nothing open. Package Dev CI 44154778833 (main dfaac51c) red in the item 35 step
  (`only 32 of 48 answers merged` - one-row answers now planned with one endpoint per node by 55 (a)); lane 5 has the
  fix on `fix/55a` (02b9dcc5), not merged yet. Full Dev CI 44158521271 (main bdeda437) still running. Stopped early.
- 2026-11-17T20:15Z (lane 5): merged `fix/55a` into main - item 35 step fixed (`distributedCompleteSmallAnswerEndpointsPerNode=0`
  on its one node; full Dev CI 44162578438 on main 4662fa4f green), `phasesUs=` on `distributedComplete=merged` lines,
  core `QueryPlanner`: on shared storage a member's published inventory is looked up once per member, not per plan
  (item 55 (a); fast tier 44163831594 green). Details in `LANE5-STATUS.md`.
- 2026-11-17T20:25Z (lane 6): item 55(c) step 1 merged (72edab3d + e3d14331): `ORDER BY <selected aggregate>` is rendered as
  its position, so dc and batches of copies merge such GROUP BYs (before: one node alone); aggregates kept on one node log
  `distributedComplete=single reason=...` at INFO. Full Dev CI 44169154810 pending. Details in LANE6-STATUS.md.
- 2026-11-17T20:45Z (core lane): nothing open (52(a) DONE; 52(b), 53, 54, 55 are in lanes 6, plugins, catalogs, 5/6).
  The red full Dev CI 44158521271 (bdeda437) is fixed: 44162578438 (4662fa4f) and 44166060698 (cf9f2d29) green;
  44169154810 (e3d14331, lane 6) still running. Package waits for 52(b), 54, 55(b)/(c). Stopped early.
- 2026-11-17T21:05Z (lane 6): item 55(c) step 2 merged (728b5df0): dc merges a GROUP BY on a selected expression (alias,
  ordinal or same expression; whitelisted deterministic operators only). Parser: new `SelectExpr.computed`,
  `ParquetQueryParser.mergeReason` (used by `CompleteAnswerMerge.refusal`; `completeAnswerReason` and so the partial mode
  unchanged), `aliasGroupKeys`; `DuckDbAdapter.buildDuckSqlWithFilter` renders computed keys. Fast tier 44174563888 green;
  full Dev CI 44175118886 (924baf8f) pending. Full 44169154810 (e3d14331) was green. Details in LANE6-STATUS.md.
- 2026-11-17T21:50Z (lane 6): item 55(c) step 3 merged (5b751015): `CopyBatchMerge` (batches of copies) refuses on
  `mergeReason`, so computed GROUP BY keys merge there; an alias key that may be a table column is refused (footer columns).
  Fast tier 44179162271 green; full Dev CI 44175118886 (924baf8f) was green. Details in LANE6-STATUS.md.
- 2026-11-17T21:50Z (lane 5): item 55 (a) merged into `main` 66b19368 (core `QueryPlanner`, `InternalCallAuthenticator`):
  merge plans reuse the cluster snapshot (`distributedCompleteClusterSnapshotMillis`, default 250), file plans are
  reloaded by one plan ahead of their 30 s expiry (all plans; no plan uses files older than before), optional
  `distributedCompleteMemberCheckMillis` (default 0, Q-55a-mc). Fast tier 44178948114 green; full Dev CI 44180696125
  pending. Details in LANE5-STATUS.md.
- 2026-11-17T22:56Z (lane 6): item 55(c) step 4 merged (549f00c9 + 8044fe75, core `ParquetQueryParser`, `AverageMerge`):
  dc and batches of copies merge a GROUP BY on an aliased `date_trunc('<part>', col)`; jOOQ's default dialect renders
  `date_trunc` as `trunc(x, null)` (part lost), so the key is rebuilt from its POSTGRES rendering. Full Dev CI 44194423955
  pending. Details in LANE6-STATUS.md.
- 2026-11-17T23:15Z (lane 5): item 55 (a) merged into `main` 49f44a18 (core `ClusterService`, `QueryPlanner`): a plan
  collects its load writes (`ClusterService.writeBatch()`) and writes the added load once per node (summed) with the
  endpoint reservations before it returns; same semantics, fewer writes. Fast tier 44194776591 green; full Dev CI
  44196365448 pending. Details in LANE5-STATUS.md.
- 2026-11-17T23:58Z (lane 6): item 55(c) step 5 merged (da895086, core `AverageMerge`): an aliased `date_trunc` GROUP BY
  key next to `avg` merges under dc (key rendered from the parse in the part query). Full Dev CI 44202588350 pending.
  Details in LANE6-STATUS.md.
- 2026-11-18T00:45Z (lane 6): item 55(c) step 6 merged (8ac047b3, core `ParquetQueryParser`, `AverageMerge`, `CopyBatchMerge`):
  aliased `strftime` / `time_bucket` GROUP BY keys merge under dc; jOOQ re-parses with unknown functions allowed only for
  these two, only inside computed keys (else unparsed as before). Details in LANE6-STATUS.md.
- 2026-11-18T00:30Z (lane 5): item 55 (a) merged into `main` 9866bb15 (core `ClusterService`, `QueryPlanner`): new
  optional `distributedCompleteMergeLoadTracking` (default true, Q-55a-nl); batch-collected load changes log as
  `batch.addLoad`. Fast tier 44201981927 green, full Dev CI 44203849956 green. Details in LANE5-STATUS.md.
- 2026-11-18T01:20Z (lane 6): the red full Dev CI 44207492475 (f06e6f25, "Cluster join timeout" line) failed only in
  SpotBugs on lane 6's step-6 code (all tests green); fixed in 6c8f66de (core `ParquetQueryParser`, null-safe function
  name). ITEM 55(c) DONE e8afe351: distributed-perf 44210800053 (SF5) shows dc GROUP BYs of the step 1-6 shapes merged
  (0.64-0.88 of speed on 1-CPU nodes) where c8896332 ran them on one node (= speed). Note for the core lane: that
  workflow's check expects every `on` answer merged, but the small-aggregate / point-lookup local decisions keep one
  older query on one node (18/21 already on 2026-11-17), so it stays red. LANE 6 DONE. Details in LANE6-STATUS.md.
- 2026-11-18T01:30Z (lane 5): item 55 (a) defaults per the maintainer's answers (`distributedCompleteMergeLoadTracking`
  false, `distributedCompleteMemberCheckMillis` 250; core `ConfigAdapter`). Red full Dev CI 44207492475 (`main`
  f06e6f25) was SpotBugs NP in `ParquetQueryParser` (lane 6 fixed it in 6c8f66de; the "Cluster join timeout" in that log
  is an expected exception of `HadoopArrowFlightServerUnitTest`). Full tier on `fix/55a` 44210325758 green, DC tail perf
  44210328551 (dc meets the item's goal on the CI cell). Details in LANE5-STATUS.md.
- 2026-11-18T01:20Z (core lane): Q-52a done (c9d9b4f4, maintainer's answer (2) + (3)): host-detected memory capped at
  4 GiB per available core (`memoryBudget source=host-capped`), default per-connection DuckDB limits = budget /
  connections / 1.5 (floors, reserved cap, `speed` unchanged; threads follow the lower limit). Local flight-server
  unit tests green (plugin-dir tests need `package`); full Dev CI 44211784971 green. No package (after 54, 55(a),
  55(c)). Lock released.
- 2026-11-18T01:40Z (lane 4, session 105): ITEM 54 DONE f1ad5b22 - Q54-1: `resourceProfile=balanced` defaults `duckDbPreserveInsertionOrder=false` on remote data dirs (core change, maintainer exception; golden `duckdb-setup.txt` updated in 5f02e5b3). Fast tier 44214318641 green; push Dev CI on main 44215691965. The core lane can package. Details in CATALOGS-STATUS.md.
- 2026-11-18T04:40Z (lane 5): package run 44231671868 (`package=true`, `pkg/5f02e5b3` = `main` 5f02e5b3) green;
  pre-release `server-1.0.0-5f02e5b35611` is the one for the maintainer's real-cluster rerun of item 55 (a) (includes
  the 55 (a) defaults a3a7f029, Q54-1 and Q-52a; goal p99 <= 1.5x speed, scans >= 0.9x). Details in LANE5-STATUS.md.
- 2026-11-18T04:50Z (core): no open core item. 54 / 55(c) are DONE; 55(a) waits for the maintainer's rerun on
  `server-1.0.0-5f02e5b35611` (lane 5's package 44231671868 on 5f02e5b3, the newest code commit; main Dev CI
  44215691965 green), so no separate core package. No code change. Lock taken and released.
- 2026-11-18T05:50Z (lane 3): item 56 merged (36f33023): merged dc plain scans open 2 endpoint streams per node at a time
  (`distributedCompleteScanStreamsPerNode`, 0 = old behaviour); Dev CI fast 44243247868 and Service cluster 44243265348
  green on `lane/distributed`. Needs a package for the stand rerun.
- 2026-11-18T06:40-06:50Z (core lane): item 56 (36f33023, lane 3) is code after 5f02e5b3, so the core lane packages:
  `package=true` dispatched on `pkg/36f33023` (run 44253203263, in progress at session end). Main full Dev CI for 56:
  44246657183 green. No code change this session.
- 2026-11-18T07:41-07:50Z (core lane): package 44253203263 green (services 44255135230 / 44255139047 / 44255142307 /
  44255146545) -> pre-release `server-1.0.0-36f3302321ba` (main 36f33023, item 56 + all earlier runtime changes). No
  code change; no open core item.
- 2026-11-18T12:52-13:45Z (core lane): item 57 fixed 06d6468b - q14 2x in balanced was Q54-1's dropped insertion order
  (DuckDB 1.5.6 slow on selective filters over remote Parquet without it); balanced keeps the order again; local S3 repro
  q14 scan 3.53 -> 1.95 s, q15 3.6 -> 2.2 s, full scan 4.5 -> 5.0 s. Regression test ResourceProfileTest
  `balancedKeepsTheInsertionOrderOnEveryDataDir`; local ResourceProfileTest / golden / DuckDbSharedDatabaseTest +
  Checkstyle green. Main full Dev CI 44311547842 and package 44311669381 (`pkg/06d6468b`) in progress at session end.
  New Q-57a (speed's order).
- 2026-11-18T13:40-13:55Z (core lane): item 57 packaged - main full Dev CI 44311547842 and package 44311669381 green
  (services 44314762330 / 44314767562 / 44314772794 / 44314777714) -> pre-release `server-1.0.0-06d6468b17c5`;
  `ITEM 57 DONE`. No code change; no open core item.
- 2026-11-27 (local implementation review): compared pinned GizmoSQL, Arrow Java and Ballista
  implementations. Prepared GetSchema now resolves embedded/cluster-held bindings like GetFlightInfo;
  invalid multirow parameter uploads are rejected before IPC serialization. Added four producer
  regressions and a real Flight/DuckDB schema-stream check. Removed a synthetic hidden attachment
  at test teardown to fix test-order contamination without changing the golden fixture or production
  registry. All 15 modules pass compile/Checkstyle/SpotBugs; default reactor reports 1,831 tests,
  zero failures/errors, six skipped; eight complete-answer integration tests pass separately.
  No throughput claim, remote push, production deployment or release replacement.
  Sources and rationale: [implementation review](IMPLEMENTATION-REVIEW-2026-11-27.md).
- 2026-11-27 (SQL lexer): valid nested block comments could expose an inner comment's tail
  to time-travel detection and wrongly reject a query before authorization. The block-comment
  scanner now tracks nesting depth. Regressions fail on the previous scanner; all 28 focused
  lexer/authorization/reference/restriction tests and module Checkstyle pass under Java 21.
  Full integration CI is required before merging these correctness fixes. The separate
  integer-literal performance experiment remains opt-in and is not part of this fix branch.
