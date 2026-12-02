# Native correctness in the prepared benchmark image

The manual `Exact prepared image native correctness` workflow reuses preparation
run `46782179713`/attempt1/source `472061df`, artifact `15557659074`, and image
config `sha256:0a986ba46b753e2ae2b629d45586b54b16556b68fbcf700a2c0469301bceabf9`.
The adapter pins the artifact ZIP and Docker tar SHA/size, verifies all preparation
files and unchanged package/JDK/seven-runtime-role proofs, and requires completed
owned-container cleanup. It verifies the Docker archive and all ten diff IDs
before loading it into the empty classic overlay2 daemon. The loaded exact config,
platform, layers and runtime configuration must match. No image, engine or tooling
package is rebuilt, installed or selected again.

Original compiler artifact `15230328996` and signed Avro/httpfs/Iceberg assets use
the existing retained-input, source/compiler, JAR/JNI, manifest and child-byte
checks. GCC, stock and Clang run sequentially through the existing eight smoke
slots, three upstream checks, cancellation/readiness/reuse and native limits.
GCC alone writes the common Parquet corpus; later guests mount it read-only.
All three variants must pass. Whole-JAR class/resource differences remain visible.

Java21, javac, JFR, Maven, Python, GNU time and readelf execute inside the retained
image, including ELF inspection and the mapped-runtime verifier. Guests have a
read-only root filesystem/control/input mounts, a bounded writable `/tmp`, task
outputs, synthetic identity and no host credentials, HOME/cache or Docker socket
mounts. Numeric runner ownership and guest-only Maven/user-home paths permit new
dependency downloads into the ephemeral container without host cache access.
Each owned guest is created with `--pull=never` and the exact image ID, two CPUs,
10 GiB/no-swap and 1024 processes. The reused cgroup schema's legacy scope label is
`compiler_container_cgroup_v2`; the actual phase is `smoke`, with the same exact
resource limits and additional zero-OOM checks. These labels do not imply an
engine compilation took place.

Guest runtime proof binds the actual main-smoke JVM's executable, JDK mappings,
JNI and required native runtime roles to the preparation hashes. Libdl/libpthread
may be explicitly unmapped under merged glibc; that does not prove they were
loaded. All raw process maps, source/config identities, query samples, logs,
resources, JFR/GC, upstream/cancellation evidence and failures are retained.
Host CPU/pressure frames include the controller and embedded work, so correctness
timings do not establish production throughput or compiler performance.

The common work budget is22 minutes. Timeout/interruption stops the exact
nonce/image-bound container, verifies stopped state, retains complete container
console and bind-mounted results, then removes that task container only. The
always-run finalizer uses separate retained command prefixes and recovers owned
work after controller interruption; hard runner/daemon loss still limits retention
to best effort.

The `native-image-smoke-<run>-<attempt>` artifact contains new raw observations,
selected immutable preparation proof and all fetched metadata/digests; a separate
backend artifact retains daemon setup proof. Large original ZIP/tar downloads stay
in the task work directory instead of being nested repeatedly into result assets.
They remain identified by their original retained artifact IDs and SHA values.
Both output artifacts retain30 days; preserve required raw evidence locally before
expiry. Success establishes only these correctness gates in this exact image. It
does not rank native compilers, adopt a new dependency or run a benchmark.
