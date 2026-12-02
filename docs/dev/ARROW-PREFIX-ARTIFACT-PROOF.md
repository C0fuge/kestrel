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

The workflow downloads dependencies into a task-specific Maven repository, builds
the outer class with Java 11 bytecode using a pinned Java 21 Maven image, and makes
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
container ID, image and nonce. Commands, stdout/stderr/status, original artifacts,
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
