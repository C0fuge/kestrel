# Arrow prefix dependency artifact proof

This manual hosted workflow investigates per-record-batch protobuf scratch allocation.
It performs no benchmark and changes no server source, server POM, native engine or
published dependency. The server continues to use its existing Arrow dependency.

A branch/path-scoped push trigger registers this experimental workflow in GitHub.
Its job is skipped on push; artifact work runs only on workflow_dispatch.

The source is Apache Arrow Java 19.0.0 commit
b410fb26d01c7cefc4c6e3443a53562164001371. Published binary, source archive and POM
are pinned by SHA-256. The protobuf runtime is explicitly 4.34.1. Original source
and classfile major 55 are required before compilation.

The patch changes only the local protobuf scratch size in ArrowMessage.asInputStream.
Non-null application metadata and IPC headers above 4096 bytes keep the existing
4096-byte scratch buffer. Small headers without application metadata use a bounded
header/tag/uint32-length size. The byte-array stream, all writes and copies, record
body buffers, padding, reference counts and zero-copy/copying paths stay unchanged.
No schema/message cache or data-size limit is introduced. The arithmetic is entered
only for a header length at most 4096, so adding its tags and at most five uint32
length bytes cannot overflow int. Large headers never enter that addition. The real
protobuf codec vector checks one-to-five-byte uint32 encodings without allocating
giant bodies; this is not a claim that a multi-gigabyte Arrow batch was tested.

The first hosted attempt stopped before any wire tests: compiling the unmodified
source with javac 21 and --release 11 changed the original six-class nest graph.
The original SDK manifest declares Build-Jdk-Spec 17. The workflow now uses a
pinned Temurin 17 compiler with --release 11 for both SDK variants, preserving the
original bytecode target. The unchanged Maven image, fixture compiler and all three
fixture runtime JVMs remain Java 21. Annotation processing is disabled explicitly.
If the source-matched compiler major still changes any required graph or ABI, the
proof refuses the artifact; it does not rewrite class metadata to pass a gate.

The compiler is Eclipse Temurin GA 17.0.21.1+2 for Linux x64, downloaded only on the
hosted runner from its official immutable release asset. The 193630735-byte archive
has SHA-256 0b0ac5eab6db6abaec68c9913bcddb31321e5da411c45073d520d9c125e6f7b4.
Its original release metadata is independently pinned by length and SHA-256.
Both compressed archive and original metadata, download receipts, release fields,
binary hashes and complete extracted-file inventory are retained as raw evidence.
Extraction derives one actual root; it does not assume an unobserved archive-root
name. It refuses escaping/ambiguous paths, special or sparse files, privileged
permissions, link ancestors, dangling/cyclic links and links that escape after
symlink expansion. Files are extracted in archive order with sanitized permissions;
ownership and extended attributes are not applied. The limits are 10000 members,
256 MiB per file and 1 GiB expanded payload. Download and extraction each have a
180-second work bound. A Linux wall timer interrupts blocking compiler-download
reads at the deadline; the download socket also has a separate 15-second timeout.
The extracted compiler cache is task-specific, separate from raw evidence and
mounted read-only at /compiler17. It never replaces the image's Java installation.
Actual compiler version, release platform/vendor and executable hashes are checked
before use inside the guest. The full compressed archive retains bundled notices.

The workflow downloads dependencies into a task-specific Maven repository and makes
two derived full JARs: recompiled unmodified control and patched. Every original
JAR entry is preserved except ArrowMessage.class; an explicit proof-provenance
entry is added. Original nested classes, manifests, module/native/platform/service
resources, license and notices stay byte-identical. Every generated class must have
the original ABI, target and inner/nest graph; javap independently checks the outer
signature. Signed JARs are refused rather than silently invalidated.

The published original, recompiled control and patched JAR each run in a separate
JVM with a single selected flight-core JAR. All other dependency files remain the
same. The fixture checks its actual class/JAR hash and unique class resource,
performs real serialization and lifetime/failure checks, and retains full wire
bytes. Matching parsed messages or a positive test count alone are insufficient:
all 65 named cases in six categories and all 58 complete wire outputs must match
the pinned inventory and agree between the three variants. Empty wire files are
valid for omitted empty proto3 metadata fields. Every case must return its
allocator to zero; primitive-only uint32 coverage is labelled separately.
Each JVM also retains class-load logs. The actual CodedOutputStream provider must
be the pinned protobuf 4.34.1 JAR, rather than merely a file present among resolved
dependencies; its JAR and class hashes are retained. Missing, duplicate or wrong
providers are refused.

Java, javac, Maven and the fixture run only inside one dedicated GitHub-hosted
container, limited to two CPUs, 6 GiB/no swap and 256 pids. No Docker socket,
credentials or shared cache is mounted inside it. Cleanup is bound to the exact
container ID, image and nonce. Docker's explicit not-found message is accepted with
either prefix capitalization, including the first runner's lowercase spelling;
the inspected target remains an exact, case-sensitive match. Daemon/network errors
and messages for another target remain failures. Commands, stdout/stderr/status, original artifacts,
sources/patches, full runtime dependencies, dependency/effective-POM evidence,
class graphs, JDK/image and resource snapshots, wire outputs, failure and
exit/OOM/removal records are retained and SHA-sealed. Optional kernel counters
retain their own availability status. The isolated Maven plugin cache is separate
from the raw artifact directory and is not published.

This is an experimental artifact/wire/lifetime proof, not a server distribution.
Derived JARs retain original coordinate metadata for comparison and are never
installed over a shared Maven GAV or published. Before server integration, a distinct
experimental GAV with a frozen reviewed consumer POM is required. Arrow's inherited
project-version BOM references must not redirect other Arrow modules.
Exactly one dependency/class resource, unchanged API/platform coverage and concrete
packaged-server hashes must be proved again. The fixture's normal OutputStream tests
copying/retaining behavior but does not establish gRPC fast buffer append:
transport_fast_append_tested, consumer_model_ready, server_integrated and
distribution_ready deliberately remain false here.

## Retained hosted result

[Run 46822613563](https://github.com/C0fuge/kestrel/actions/runs/46822613563),
attempt 1, tested source `4cca98381a6d97f76f4eb66b56015b6575023c75` successfully.
Artifact 15576731288 is 222478848 bytes with SHA-256
`54d3ea9dddd15728c856efad1b094eb1c7a17b5732088b215b49854a5a2ae045`.
Independent review verified all 417 sealed files, archive CRC and GitHub digest,
the six collector hashes, compiler archive and actual runtime providers.

All three variants passed 65 cases and emitted 58 complete wire outputs each:
195 case executions and 174 full wire files, byte-identical across variants.
Every case returned its allocator to zero. The unmodified control reproduced all
six original class files byte-for-byte. The selected patched JAR changed only
the outer ArrowMessage class and added proof provenance; original nested classes
and every other upstream entry remained exact. Compilation and fixture execution
used the verified JDK 17 and JDK 21 installations respectively.

All 28 work/cleanup commands exited zero. The final inspect exited one with an
exact-target not-found response, confirming removal of the owned container.
Its main exit was zero and OOMKilled was false. The first failed attempt remains
retained separately; its evidence was not replaced.

This establishes the stated artifact/wire/lifetime scope only. The standalone
fixture resolved gRPC 1.79.0 and mixed Netty 4.2.9/4.1.130 modules; the server
manages gRPC 1.84.2 and Netty 4.2.19. A distinct frozen consumer model, server-mediated
dependency equivalence and actual gRPC append/lifetime proof must precede any
performance comparison. No benchmark or readiness promotion follows from this run.
