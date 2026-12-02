# Prepared-image whole-JAR distribution screen

The [completed distribution evaluation](NATIVE-DISTRIBUTION-EVALUATION-2026-12-02.md)
retains stock after the GCC screen and Clang confirmation; short-query tails
prevented adopting the modest aggregate Clang improvement.

The manual `Prepared image whole-JAR distribution screen` workflow verifies the
successful all-three-variant correctness run `46785896002`/attempt1, artifact
`15559935577` (SHA `18caad14ac3292a28ff21e182a04a8d4dcb351ab8702039071332392aa060245`).
Its separately pinned native-control checkout is `152c5d03`; both measured server
checkouts are exactly `fcb8fd28`. Native branch sources are not merged into the
server. Every retained correctness slot, upstream/cancellation gate, cleanup and
prepared JDK/native runtime identity is replayed as data validation before any
timing container starts. Preparation archive/config/layer checks and loading reuse
those pinned controls, following empty-daemon classic overlay2 setup. No native
engine, image or APT dependency transaction is repeated.

The default `screen` profile is fixed: stock versus GCC, one paired round, ten seconds at
each of1/8/32 clients, one bounded heavy query every four queries, three-second
per-step warmups, pinned four-CPU affinity, identical server options. The91 Java
class entries are byte-identical across stock/GCC/Clang, but distribution manifests
and native platform-member sets differ. Results describe a **whole-JAR
distribution screen**, not compiler-only attribution or dependency adoption.
The optional `candidate_variant` workflow choice / `--candidate-variant` CLI choice
accepts only `gcc` or `clang`, defaulting to `gcc`. It selects the corresponding
already-verified JAR and descriptive label; the baseline stays stock, every other
profile setting stays fixed, and the choice is recorded in result/failure metadata.

The `profile` workflow choice / `--profile` CLI choice accepts only `screen`
(default) or `confirmation`. Confirmation runs three alternating paired rounds
(AB/BA/AB), fifteen seconds at each of8/32 clients, the same three-second per-step
warmups, heavy-every-four workload, pinned four CPUs and empty variant options.
It changes no image, source, correctness or runtime pin. Candidate choice remains
independent and defaults to GCC; choose `candidate_variant=clang` explicitly to
confirm the Clang screen. The selected profile name and complete frozen settings
are recorded in both result and failure metadata.

`optimization-screen.py` adds an optional `--prepared-image-id` hook. Its verified
Python caller must also supply a bounded executor, expected mapped runtime hash
and private Maven cache; missing context fails closed. Legacy invocations retain
the existing mutable-tag workflow and execution behavior. Prepared invocation
skips pulling, checks the exact loaded ID, uses `--pull=never` and synthetic Unix
identity files. The explicit expected prepared libstdc++ hash
`1fd75fe70354a416d75aef22bcae68c47bd25d20e2d0568c30b1a9838cf62f11`
reaches the first A identity gate before warmup, then every subsequent fork.

The adapter preserves the existing command/harness, same compiled server/class
checks, answer checksums, warmup plan and metrics collectors. It bounds builds,
query trials and Docker exec polls. The default screen retains its1320-second
controller allowance and25-minute work step (40-minute job). Confirmation keeps
the optimizer's1500-second admission limit:1146 planned measurement seconds plus
seven40-second identity allowances and60 seconds for the separate B preflight
is1486 seconds. Its controller allows3300 seconds, covering two600-second build
caps, those1486 seconds and614 seconds shared setup/collection headroom; actual
per-trial caps also include the original24-second setup allowance. The controller
inherits the pinned timeout/check implementation with accurate deadline metadata.
The confirmation work step is58 minutes, leaving180 seconds beyond the controller;
its75-minute job also reserves time for setup, the separate three-minute always-run
cleanup and artifact upload. These are common deadlines, not per-command extensions. Four CPU IDs,
8 GiB/no-swap and1024 processes are verified in the actual container and required
before/after cgroup frames, with zero OOM events. Native correctness used a
different2-CPU/10-GiB envelope; its success is a prerequisite, not proof of these
performance resource declarations. Fresh nonce/image/container-ID ownership is
recorded before start. Client timeout still stops the owned daemon container,
retains logs/state, verifies stopped state and removes only that exact task.
Always-run finalization can recover recorded trials after controller interruption.

Raw per-query/warmup samples, p50/p95/p99/max/QPS by concurrency and query kind,
answers, Arrow bytes/batches, startup/first-query data, CPU/RSS/heap/direct memory,
GC/JFR, native identities, cgroups, hardware/JDK flags and complete WARN/ERROR logs
remain in the output artifact. Embedded clients share the JVM/CPUs; this is not a
production QPS or independent full-scan/TPC-H result. Original large ZIP/tar inputs
stay in task work storage; their immutable metadata/digests and the replay verdict
are retained. Preserve required output locally before its30-day artifact expiry.
