# Cloud optimization screening

`optimization-screen.yml` compares two server revisions on the same GitHub-hosted
runner. It runs only by manual dispatch; it is separate
from Dev CI and does not publish a server release. Manual runs accept `source_ref`,
`baseline_ref`, candidate-only `variant_options`, paired `rounds`, seconds per step,
rising client counts and `cpu_mode=pinned|quota`. Defaults are three paired rounds,
15 seconds per step, clients 1/8/32, pinned CPUs and `heavy_every=0`; the common heavy
interval accepts 0 through 64. Set `heavy_every=8` explicitly for mixed load.
Common `warmup_mode=legacy|per-step` and `warmup_seconds=0..120` inputs apply to both
revisions and preflight. Their defaults retain the historical single eight-client
warmup for `max(3, seconds/3)` seconds; zero selects that automatic duration. A positive
duration overrides it. `per-step` warms the same concurrency immediately before each
measured step. These controls do not establish steady state; see
[warmup controls](WARMUP-CONTROLS.md) for labels, validation and interpretation.
The workflow runs the Python runner's unit tests before building or measuring.
Every dispatch starts one `custom` paired job with explicit options, empty by default.
There is no automatic literal/admission matrix or recurring benchmark on branch push.
Compare A/B ratios within a job; absolute values from different runners are not comparable.
Use a full 40-character commit SHA for explicit commit inputs; branch and tag names
are also accepted by the checkout action.

The safe server tree does not contain the rejected integer-literal execution rewrite
or join-only admission experiment. Their `arrowflight.experimental.*` properties are
effective only in the exact pinned research revisions that implement them; passing
such a property to this tree does not enable that removed code. Historical source
refs and explicit options remain available for reproducibility, not promotion.
See the [coercion rejection](LITERAL-COERCION-REJECTION-2026-11-27.md). Universal
producer caps also failed to establish a default improvement and are never selected
automatically. Existing `perf.producingStreams` remains an explicit harness option.

Each round alternates A/B, B/A, A/B. Both revisions use the candidate revision's exact
`SmallQueryThroughputPerfTest` and `PerfRunArtifacts` collector, including when the
baseline predates these collectors. Only these test files are overlaid on the baseline;
production code is built from each selected commit. The workflow packages only the
server reactor and its dependencies, without unit/perf tests, Checkstyle or SpotBugs;
normal fast branch CI and final full CI remain separate requirements before merging.

The data set is synthetic: 400,000 orders-like rows, four Parquet files, alternating
point lookup and filtered-count queries over Flight SQL. An unranked preflight writes
and warms the common data set before either ranked side. With `heavy_every=N` greater
than zero, every Nth query is a bounded count self-join on `o_custkey` (query kind 2),
whose expected count is `min(key, 5000) * 400`. The remaining queries alternate point
lookups (kind 0) and filtered counts (kind 1). The workload interval is passed as
`-Dperf.heavyEvery` to both A and B, including preflight, and recorded in `screen.json`.
It is rejected as a candidate-only option. Each dedicated container has
8 GiB memory and a four-processor JVM (`-Xmx2g`, direct-memory limit 1 GiB). Pinned mode
uses four logical CPUs; quota mode applies `--cpus=4`. Embedded clients and the server
share one JVM and CPU allocation, so process CPU/RSS measurements include both. These
are screening ratios; hosted-runner absolute QPS is not a production estimate.

Containers run as the runner's numeric UID/GID. Read-only passwd/group files retain the
image's system entries and add a synthetic screening identity when needed, so Hadoop's
native Unix login works even when that UID is absent from the image. Outputs and the
Maven cache remain owned by the runner; no host accounts or credentials are copied.

Candidate options are structured arguments, never shell-expanded. Only experimental
server properties, effective `duckDb*` settings, `resourceProfile`, `perf.producingStreams`,
`perf.threads`, `perf.threadsUnderLoad` and `perf.shared` are accepted.
The helper overrides `duckDbThreads*`, `duckDbShared*`, `duckDbMemoryLimit`,
`duckDbWarmConnections` and `duckDbGroups`, so the workflow rejects those ineffective
options. Use the corresponding `perf.*` properties; their actual values are recorded
by the harness. For example, `-Dperf.threads=4 -Dperf.shared=4:1GB` changes the shared
DuckDB thread count and limit.
`perf.warmupSeconds` and `perf.warmupMode` are rejected as candidate-only options.
Use the common workflow inputs so A and B receive identical warmup settings.
Never supply credentials, production host names or personal paths in public inputs.
For example, `-Dperf.producingStreams=2` screens admission control; associated `*-gate.txt`
files are retained automatically if the selected harness writes them.

Dispatches permit at most eight concurrency steps and twenty-five planned work
minutes, including every warmup, a thirty-second drain allowance for each warmup/measured
step and preflight, and setup allowances. The build/measurement step has a separate
35-minute timeout inside the 45-minute job, reserving ten minutes for publishing partial
artifacts if the work fails or exceeds its budget.
The limit leaves ten minutes for builds within that step. `screen.json` separately
records nominal configured workload seconds and the conservative planned-work bound.
The default dispatch still fits; longer per-step warmups can require fewer rounds or
client counts. Excessive combinations fail before starting containers; the existing
timeouts and upload reservation remain unchanged.

The answer gate compares rows, ordered value checksums, Arrow buffer bytes and batches
for every overlapping `(concurrency, client, sequence, query kind, key)` pair. The test
also asserts the known first value and row count. A failed gate prevents ranking.
Any raw row with `ok=0` prevents ranking, including execution/read errors and answer
mismatches; failed rows and partial attempts remain in the artifacts.
Caller interruption is honored even if a client future already completed or failed.
Cleanup temporarily clears a pending interrupt while stopping workers, restores the
flag afterward, and retains partial CSV output. Cleanup and artifact-write failures
are attached to an existing primary failure instead of replacing it. Historical
samples without the status column are accepted and explicitly labelled legacy in
their summary. New trials overlay the same status-aware harness on both revisions.
The aggregate summary reports median paired ratios for QPS, p95, p99 and CPU time/query.
Each query kind also retains its count, fraction of observed queries, QPS, p50, p95,
p99 and maximum latency in every trial's `summary.json`. Kind QPS uses the full step's
wall time, so the kind QPS values add up to the aggregate. The Markdown summary shows
observed A/B counts and shares plus per-kind paired ratios for counts, QPS and all four
latency metrics; `paired-ratios.json` retains every paired ratio and its median.
Missing kinds across A/B or rounds fail the comparison. Inspect the short-query tails
independently: aggregate QPS gains can conceal a short-query p95/p99/max regression.
A QPS gain with worse tails is a tradeoff, never promoted automatically.

## Optional native JAR inputs

The Python runner accepts paired `--baseline-native-jar` and `--candidate-native-jar`
paths. This is a local runner interface; the workflow does not yet download native
artifacts or expose these inputs. Both paths are mandatory together. The inputs must
be JARs with unique entries, one DuckDB driver entry and the Linux amd64 JNI payload.
Their exact JAR/native hashes and immutable snapshots are retained, along with
`readelf -h -V` output for each input library. The host and trial image must provide
`readelf`; failed or unreadable identities stop the comparison.

Native comparisons require two clean checkouts of the same server commit and no
candidate-only options. Both existing package builds run against the declared stock
dependency; compiled server and harness class hashes must match before any trial.
Only Surefire's runtime classpath changes: the stock DuckDB dependency is excluded
with `maven.test.dependency.excludes=org.duckdb:duckdb_jdbc`, and the requested JAR is
appended with `maven.test.additionalClasspath=/native/duckdb_jdbc.jar`. Both variants
use that identical read-only container mount path. No POM, dependency version or
shared Maven cache artifact is rewritten.

The optional `NativeJarIdentity` helper executes in the actual workload JVM before
the first warmup loop. It requires exactly one driver class resource, the requested
CodeSource path/JAR hash, the actual mapped JNI hash, and native version/source
`v1.5.6`/`069cc9f9b5`. It records the actual mapped libstdc++ file/hash and inspects
both mapped ELF files, rather than treating a compiler's linker script as a runtime.
Missing, ambiguous or unreadable mappings fail closed. An additional B identity-only
server start checks the common libstdc++ hash before any ranked A/B round, and skips
all warmup/measurement loops even with custom warmup controls. Every ranked fork must
match that same runtime identity. Each existing A-preflight/ranked fork reserves
forty additional seconds for the bounded ELF inspections; B's separate identity-only
start reserves sixty seconds including setup. These allowances count toward the
existing twenty-five-minute planned-work limit and can require fewer rounds/clients.
With no native inputs, no mount, override, identity probe, extra preflight
or budget reservation is added.

This gate establishes loaded identities, not complete native compatibility. Before
using it, all stock/GCC/Clang correctness smokes must pass in the actual chosen trial
runtime with identical signed extension bytes. GCC/Clang non-native JAR entries must
also match; stock/rebuilt Java bytecode differences remain a packaging confound unless
separately removed and revalidated. Those are external prerequisites, not checks this
runner has already performed. No compiler variant is adopted or ranked automatically.
The existing raw collectors, answer gates and scope limits remain: embedded client
CPU is included, Arrow buffer bytes are not wire bytes, startup stages do not prove
cold JNI-load time, and a configured warmup duration does not prove steady state.

Native-mode Markdown also names each A/B JAR and mapped JNI SHA-256 and the common
mapped libstdc++ SHA-256. `native-inputs/jdbc-class-entries.json` inventories every
JDBC `.class` entry name/hash from the immutable JAR snapshots, with sorted
unchanged/changed/A-only/B-only lists and counts. These differences are descriptive
and do not reject stock/rebuilt package controls. Resources, manifests and service
metadata are outside this class-only inventory. A compiler attribution requires
matching Java entries, control of other package differences and the external runtime
smokes; a whole-JAR variant result alone cannot supply that attribution. Legacy
Markdown receives no additional native section.

Concise phase-start messages appear in the Actions console; complete Maven logs stay
in each phase's artifact directory.

Every successful or failed attempt is uploaded for 30 days with SHA-256 checksums:

- all per-query samples, warm-up samples, wall times and p50/p95/p99/max summaries;
- typed answer checksums, rows, Arrow buffer bytes/batches and transfer MB/s;
- 100 ms JVM/process samples: RSS, heap, non-heap, direct/mapped buffers, GC and threads;
- JFR profiles, lifecycle stages, startup/first-query evidence, exact runtime flags,
  JDK/DuckDB versions, CPU inventory, image identity and source commit IDs;
- cgroup CPU, throttling, memory, process and I/O counters, container exit/OOM state;
- full build/test logs, Surefire reports, WARN/ERROR extracts and the original Parquet data.

Each already-created trial directory also retains `system-host-before.json` and
`system-host-after.json`: runner `/proc/meminfo` (MemTotal/Available), `/proc/stat`,
CPU/memory/I/O PSI, root/output filesystem capacity, and selected safe Docker-daemon
capacity/driver fields. The container wrapper writes `system-container-before.txt`
and `system-container-after.txt` around Maven, including the same kernel files and
`/sys/fs/cgroup/{cpu,memory,io}.pressure`, plus cgroup CPU/affinity, memory, process
and I/O counters. In particular, `memory.peak` retains the container's high-water
mark when supported, including the final snapshot after the child exits and before
the container exits. It includes the container's Maven/JVM/page-cache memory and
is distinct from sampled `memory.current` or process RSS. This includes build and
preflight attempts; caller-supplied snapshot paths remain explicit overrides.
No JVM raw-output file or directory is pre-created by these snapshots; the Java
100 ms collector remains unchanged.

Each optional file read retains its own status and scope. `runner_host` and
`container_kernel_hostwide` data include work beyond the benchmark; only
`container_cgroup` pressure is scoped to that container. CPU iowait/steal counters
are cumulative `SC_CLK_TCK` values; PSI averages are percentages and totals are
microseconds. Capacity describes the runner filesystems or Docker daemon, not a
per-container disk reservation. No environment or broad daemon configuration is
dumped. Unsupported files and diagnostic errors do not affect ranking gates.

The wrapper preserves the child exit status and forwards TERM/INT while retaining
the existing outer cleanup and artifact checksumming. GNU coreutils `env` restores
default INT/QUIT dispositions before starting the child, avoiding the ignored INT
inherited by ordinary asynchronous shell commands. A forced container kill can
prevent the after snapshot; the before snapshot and prior samples remain intact.
These counters support future scheduling/memory correlation, not server-only CPU,
per-query stall or wire-byte attribution. Historical runs are not rerun for them.

Full-scan, TPC-H, real-service, distributed/failover and external-client experiments
remain separate workloads. They are not implied by passing this small-query screen.
Download artifacts before their retention expires when a run is used for a decision.

## Hosted dependency cache

Dev CI and this screening controller pass the committed, credential-free
`tools/ci/maven-central-cache.xml` through Maven's explicit `--settings` option.
Its active profile adds Google's documented shared Central cache for release
dependencies and plugins. The implicit Central repository stays configured;
existing local-cache origin metadata is not rewritten or deleted. There is no
mirror replacement, forced update, version substitution or extra retry loop.
[Maven repository ordering](https://maven.apache.org/guides/mini/guide-multiple-repositories.html)
puts settings repositories before POM/Super-POM repositories;
[cache origin rules](https://maven.apache.org/resolver/local-repository.html)
explain why the original repository remains relevant to cached artifacts.
The cache endpoint is listed in [Google's documentation](https://docs.cloud.google.com/docs/buildpacks/java#google-cloud-hosted-maven-central-mirror).

Every container invocation retains a separate copy of the controller's exact
settings bytes in its output. The active controller file is mounted read-only
from outside every writable guest mount; an overlapping location is refused.
Source-role settings are not selected,
so both A/B roles, builds, preflights and ranked trials use the same repository
configuration. Dev CI retains the committed settings, actual wrapper Maven version
and initial clean-plugin cache file inventory alongside its machine summary. User
settings, credentials and proxy configuration are not copied into these artifacts.
Actual resolution success and download sources must be assessed from hosted logs;
configuration alone does not establish connectivity or cache completeness.

The initial [local-pruning FAST attempt](https://github.com/C0fuge/kestrel/actions/runs/47222745540)
failed resolving the clean-plugin 3.5.0 POM with Central HTTP 429 before compiling
or running tests. Its original raw and missing-test result remain retained. The
shared cache addresses dependency traffic rather than increasing retries, following
[Central's rate-limit guidance](https://central.sonatype.org/faq/429-error/).
It does not cover Maven Wrapper's own distribution download. A new exact green
FAST is still required before any A/B; this infrastructure failure is not a test
pass or a performance result.
