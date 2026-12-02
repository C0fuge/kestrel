# Arrow prefix consumer and transport proof

This manual hosted experiment reuses the already verified SDK artifacts from run
46822613563, source 4cca98381a6d97f76f4eb66b56015b6575023c75. The entire original
artifact ZIP, every raw SHA seal and all three SDK JAR hashes are verified before
reuse. There is no SDK recompilation or separate compiler download. The original
65-case/58-wire fixture and source patch remain unchanged.

The earlier artifact proof used a standalone dependency graph with gRPC 1.79 and
Netty 4.2.9 plus older gRPC transitives. This experiment instead collects the actual
external runtime graph from the baseline server POM at
fcb8fd28b8a8e532371246fe3adaa19f29a93363. Its selected gRPC 1.84.2, relevant Netty
4.2.19 and protobuf-java 4.34.1 identities are checked explicitly. The server source
is mounted read-only. Server application classes and a release package are neither
built nor executed.

Original reactor POM bytes are registered as descriptors only in a dedicated Maven
repository, with exact source and hash receipts. No fake reactor JARs are created.
Maven collects the actual original and experimental server dependency trees and
effective models. A separate empty copy project materializes only selected external
runtime JARs, including their original classifiers; Spark/test JARs are not downloaded
for execution. Maven may read test-scope descriptor metadata while collecting a
project model. An inability to collect the real reactor graph is a retained failure,
not permission to approximate it with flattened server dependency management.

The published SDK's own effective consumer POM is captured separately. A parentless
experimental POM preserves its literal direct dependencies and inherited dependency
management, including scope, optional status, type, classifier and exclusions. Test
and provided consumer metadata remains present even though it is not part of this
runtime. Unresolved expressions, ranges, mutable versions, system paths and unknown
consumer fields are refused. Parent/build/repository/deployment sections are not
copied. Freezing literal Arrow 19 versions prevents inherited project-version BOM
references from redirecting the other Arrow modules.

Control and patched artifacts use distinct task-local
proof.experimental.arrow:flight-core-prefix coordinates. Nothing replaces the
published org.apache.arrow:flight-core:19.0.0 coordinate in a shared cache, and nothing
is deployed. Generated experimental server-POM copies substitute only the selected
core dependency and exclude the original from remaining dependency paths. Global
arrow.version, Flight SQL, vector, memory, C Data and JDBC versions remain unchanged.
Actual selected external coordinates, scopes, optional states and every JAR byte
must agree across published/control/patched, except the selected core GAV/JAR.
Runtime classpaths retain the same normalized coordinate order, including the core
position. Their full ordered paths and hashes are retained. Actual resolved parent,
BOM and plugin POM bytes, Maven version and activated profiles are saved as evidence;
resolver settings and credentials are excluded.
Internal reactor coordinates must also agree and are explicitly not executed.

Each role runs the unchanged complete wire/lifetime fixture independently on this
mediated external graph. A separate fixed transport fixture uses real MessageFramer,
NettyWritableBuffer and the Netty allocator. Positive append probes verify the actual
return value of the upstream AddWritableBuffer API against the real framer output;
record and dictionary fixtures check Arrow ownership while sink buffers are held,
input/message owners close and the sink later releases its buffers. Copying, known
length, fallback, occupied-output, dispose, rejected-write and consecutive-flush
cases have separate assertions. Complete uncompressed gRPC frames, payload hashes,
partial bytes and allocator/refcount results are retained. The Python controller
independently parses each complete frame and checks its length and payload hashes.

The unique test helper in io.grpc.netty uses normal package access to the actual
upstream allocator and WritableBuffer byte accessor. It replaces no dependency
class and uses no new reflection, instrumentation or custom classloader. The upstream
Arrow helper itself uses reflection internally; its original implementation is
unchanged. Actual JVM class-load sources and unique resource inventories bind
ArrowMessage, AddWritableBuffer, CodedOutputStream, MessageFramer, NettyWritableBuffer
and ByteBuf to the selected JAR and class hashes. Pinned official gRPC source archives
and individual source hashes are retained as provenance.

This proves the tested MessageFramer append branch, not a socket transfer. A real
packaged server with an external client remains a separate gate. Even on success,
consumer_model_ready stays false until independent review of the generated frozen
POM bytes; server_integrated and distribution_ready remain false. A later private
review record may approve that exact model without rewriting the original result.
There is no benchmark, deployment, production-POM edit or release adoption here.

Java, javac and Maven run only inside one dedicated GitHub-hosted container with the
unchanged pinned Java 21 image, two CPUs, 6 GiB/no swap and 256 pids. Source and SDK
inputs are read-only; no GitHub credentials, Docker socket or shared Maven cache is
mounted into the guest. The host-only artifact download step receives the read-only
Actions token. The existing nonce/image/ID-bound cleanup, independent cleanup reserve,
interruption finalizer, optional kernel counters and full raw SHA seal are reused.
If interruption prevents the normal resolved-POM snapshot, finalization first stops
and seals the original owned attempt. Missing metadata is then copied read-only from
only its exact nonce-bound sibling cache into a separate owned model-recovery
sidecar. That sidecar binds the original seal hash, retains a non-readiness receipt
and has its own seal. Original results, finalization records, model receipts and
seals are never rewritten. Existing partial snapshots resume only when all existing
bytes agree; symlinks, wrong cache paths and conflicting files are refused. No Maven,
JVM, dependency resolution or original work restarts during this recovery.
The branch/path push trigger registers the workflow with its runtime job skipped;
only workflow_dispatch executes this bounded proof.

## Retained result and model review

[Run 46827609340](https://github.com/C0fuge/kestrel/actions/runs/46827609340),
attempt 1, tested source `2840a38dc9b1061bac96e19af1bd29bf9f2b1d93` successfully.
Artifact 15578122547 is 726282149 bytes with SHA-256
`89d1626da4d4c42ef1129c04d4f49d65ef34662181b318677b5f029f3a840726`.
Independent review verified all 1730 main raw hashes, six collector hashes,
GitHub digest/CRC, all 345 selected runtime JAR hashes and actual providers.
The 852 retained resolver POMs preserve parent/BOM provenance.

All three roles passed 65 original and 31 transport cases each: 288 executions.
The 174 complete plain wire files, 87 complete framed streams and six labelled
partial files agreed across roles. Positive append succeeded; disabled and
occupied-output probes used the asserted fallback. Retaining record buffers
survived closing both message and stream, then reached zero after sink release.
The owned container exited zero without OOM and its removal was independently
confirmed. Socket transport and server application classes were not exercised.

Root and independent reviews approved the exact generated consumer contracts:
32 direct dependencies and 220 management entries, with original licenses and all
scope/type/classifier/optional/exclusion fields preserved. The control POM SHA-256
is `2b405afd8f1149126537658ae652e3c382148cf32016abdd1d798ea69062f050`;
the patched POM SHA-256 is
`f5c36cb74fe7185e073ef3b1e5e4028dad6f4cdd4437abced83d00e3c19de1ab`.
These literal models and the original selected runtime manifest are frozen beside
the fixture inputs. `reviewed-consumer.json` binds their reviewed source artifact
and hashes. All 115 selected external artifacts and normalized classpath order
agreed, apart from the selected core GAV/JAR.

This subsequent review approves only those exact consumer models on the tested
external graph. The original runtime result correctly retains its then-pending
review flag and has not been rewritten. Actual server packaging, provided-library
closure and separate network client correctness remain separate gates. There is
no benchmark, main dependency change, distribution approval or deployment.
