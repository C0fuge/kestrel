# Retained native comparison profiles

The manual `Read retained native comparison profiles` workflow reads only the six
ranked JFR recordings from confirmation run `46793940211`/attempt 1, source
`eaf04284c95f4d0e325a97fb5b5f5260f9157024`. Its original artifact is `15562189841`,
123147970 bytes, SHA256
`50c76ab51d8b729705652db250b94b0395be9f4c20d4f2587179c4661c19cfdd`.
It does not run queries, load DuckDB/JNI, install packages, rebuild an engine or
image, or repeat the performance comparison.

Separately pinned screen controls `eaf04284` replay the existing correctness proof
through native controls `152c5d03` and load their exact prepared image
`sha256:0a986ba46b753e2ae2b629d45586b54b16556b68fbcf700a2c0469301bceabf9`.
The original confirmation ZIP is checked against its GitHub metadata, complete
final/raw manifests, source/profile/class/native/answer/cleanup gates, and named
recording headers. Only named recordings and metric tables enter read-only task
work storage. They are never extracted wholesale or included in the new artifact.
The new artifact records original recording hashes, lengths and query counts.

One fresh nonce/image/container-ID-owned guest parses those files using the image's
JDK 21.0.12+8. It has a read-only root, two CPUs, 4 GiB/no swap, 256 pids, no network,
all capabilities dropped and a bounded writable `/tmp`. No host credentials,
caches or extra runtime paths are mounted. The attached reader is capped at seven
minutes within a common 1200-second work budget; a 25-minute step leaves cleanup
reserve and an always-run finalizer recovers only this exact owned container.
Java source-mode parsing, stdout and stderr stay inside that execution boundary;
the host only validates data and computes summaries.

`RetainedJfrReader.java` emits compressed JSONL with each selected event's original
time, duration, thread, allocation class/weight and every recorded frame, including
frame type, Java/non-Java status and recording truncation. Unknown non-Java method
metadata remains explicit. Allocation/execution/native-entry samples, parks,
monitors, sleeps, GC and safepoints are selected. All other events contribute type
counts only: payload fields are never accessed or emitted. The source performance
recordings may contain private initialization events because their harness used
the standard profile configuration. Those event payloads and original binary JFRs
are not republished. The separate native smoke's existing private-event gate is
unchanged.

The Python summary checks extracted event counts against the reader's complete
type counts, rejects unknown/private payload types and malformed/missing required
fields, and separates server executor threads, embedded clients and other threads.
It retains top leaves/application frames, sampled allocation weights/classes,
recorded event-duration sums, stackless/truncated counts and missing event kinds.
No observed event does not establish zero waiting or CPU cost. Recordings include
initialization and warmups; they are not aligned to measured query phases. Samples
are not CPU percentages, allocation weights are estimates, and overlapping event
durations are neither CPU time nor elapsed wall time. JNI entry stacks do not give
native symbol stacks or complete DuckDB worker CPU attribution. The raw selected
JSONL, exact reader source, manifests, provenance, logs and summary are retained.
