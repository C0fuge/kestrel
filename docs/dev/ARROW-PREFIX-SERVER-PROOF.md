# Arrow prefix actual packaged server proof

This manual hosted gate builds two isolated server packages and checks real
loopback Flight SQL with a separate unchanged client JVM. It performs no benchmark,
SDK compilation, native engine build, image rebuild, deployment or release adoption.
The production source and POMs remain unchanged.

The source baseline is fcb8fd28b8a8e532371246fe3adaa19f29a93363. Published original,
byte-identical control and patched SDK artifacts already passed the separate
artifact and consumer graph proofs. This gate therefore builds control and patched
only, with the reviewed literal consumer POMs and distinct task-local experimental
GAVs. The same published-original 115-JAR external graph supplies the client in
every run. The old complete SDK and consumer archives remain retained separately;
this artifact records their exact GitHub/run/archive/seal identities and selected
input bytes without repeatedly nesting the old large archives.

The full tracked source archive is retained and expanded into two task-owned build
copies. Only each copy's local flight-server POM receives the reviewed SDK
substitution and original-core exclusions. Its relative parent resolves to its own
actual copied reactor. Global arrow.version and every Java/resource/other POM input
remain unchanged. No source directory, build cache or GAV outside this task is used.

Both ordinary reactor package builds keep test compilation and required test-JAR
attachments while skipping test execution. They use the unchanged packaging plugins
and do not select a native/platform-pruning profile. Runtime coordinates/JAR hashes
must match the reviewed external graph; provided dependencies are collected anew
and their actual target/libs coordinates, filenames and whole bytes must match
between roles. Compiled application class bytes must also match.

Provided selection uses the actual complete resolved dependency tree without a
scope filter, retaining that JSON before selecting nodes whose effective scope is
provided. Every direct provided coordinate in the actual effective server POM must
appear in that selection; an empty or incomplete closure still fails. The pinned
[Maven Dependency Plugin 3.8.1 tree documentation](https://maven.apache.org/plugins-archives/maven-dependency-plugin-3.8.1/tree-mojo.html)
defines an omitted scope as including dependencies from all scopes.
Each selected coordinate is bound to the hash and size of its already resolved
ordinary JAR in the nonce-owned Maven repository; retained provided libraries must
match those bytes. This check performs no additional dependency resolution.

The actual shaded JARs are compared entry-by-entry. Only ArrowMessage's outer class,
the exact SDK proof provenance and the actual generated server Maven POM may differ.
Generated comment differences in three explicitly named server/SPI/LZ4 Maven
pom.properties files are accepted only when their complete literal GAV fields match
the corresponding unchanged reactor coordinates. Every other packaged class,
platform, native, service and resource byte must agree. Each ordinary non-module-info
core SDK class and ordinary SDK resource must additionally match its selected input
JAR, preventing a common wrong change in both packages. Exact module-info.class
descriptors are explicitly excluded from SDK identity containment in a merged
classpath JAR. SDK service-provider lines must remain in merged service files.
Original selected SDK JARs preserve their manifest and legal material in full;
ordinary manifest/legal aggregation by unchanged Maven plugins is compared between
the actual server packages.

One narrow patched regression run requires the exact sixteen named methods in
CompleteAnswerIntegrationTest, DuckDbDictionaryStreamTest and
PreparedStatementSchemaTest. XML test counts alone are insufficient. Surefire writes
XML, text and dumps directly into retained raw. An explicit link is permitted only
from the empty nonce-owned disposable build target to the exact guest raw report
directory; no raw or source input is linked. A nonempty or unknown target is refused.
This preserves partial reports on normal failure or interruption without a rerun.

One external client fixture generates a small deterministic Parquet dataset once,
then launches each real package with zero-copy writes false and true: four server
JVMs in total. The server classpath contains only its selected shaded JAR and sorted
provided libraries. It contains no target/classes, server-runtime.classpath, test,
fixture or probe classes. The client classpath contains only the unique client
fixture and unchanged published-original external libraries. Fixed named cases
check literal values/nulls, empty and multi-batch results, delayed reading, prepared
rebinding/schema, encoded and decoded dictionaries, cancellation/reuse and an error
followed by reuse. Raw metadata remains retained; no unsupported footer-presence or
server cancellation-acknowledgement claim is inferred from a client request.

Class-load logs and unique provider inventories bind actual server and client
classes. Server protobuf/gRPC/Netty/driver bytes must match their reviewed source
JAR classes, and application provider bytes must match the actual compiled source
classes. Actual live server PID/start/argv, native mappings and mapped ELF hashes
are captured before shutdown; the JNI hash must match the unchanged stock resource,
and mapped runtime roles must agree across all four launches.

The fixture owns each exact child Process and requests bounded graceful SIGTERM.
An observed server child exit 0 or 143 is accepted only with the request, completed
shutdown hook, no forced termination and no allocator-leak evidence. An unsolicited
exit or forced cleanup fails the trial. A numeric server allocator-zero measurement
is not claimed. This child status is distinct from the owned controller container's
required exit zero, OOM false, stop/removal and exact post-removal absence.

Java, javac and Maven run only inside the same pinned Java 21 image in a dedicated
two-CPU, 6-GiB/no-swap, 256-pid container. Source/selected SDK inputs are read-only;
the separate nonce-owned build workspace is writable and is not uploaded as an
unbounded cache. Original source, actual packages/dependencies, class/resource
inventories, models/BOMs/profiles, all commands, test reports, client/server logs,
cases, native evidence and optional kernel counters are retained and SHA-sealed.
Reviewed lifecycle, exact nonce/image/ID cleanup, independent cleanup reserve and
interrupted model-retention sidecar are reused. Credentials are host-download-only.

Package bytes, provided libraries and packaging dependency listings are retained
before graph validation and marked unverified until the existing gates pass.
Failed package commands also retain available partial outputs. After an interrupted
controller, finalize-only first proves owned cleanup, then captures missing build
outputs in a separate package-recovery sidecar bound to the nonce, image and
original raw seal. It preserves the original seal and grants no correctness or
distribution readiness. Normal unchanged complete snapshots are not duplicated.

Even on success, server_integrated remains false for main and distribution_ready
remains false. The explicit isolated_package_tested and network_transport_tested
flags describe only this gate. A later fixed control/patched A/B requires independent
review of these actual package/network artifacts and retains all metrics/raw; no
performance or adoption step is automatically dispatched here.

The first packaged-server attempt, [46834989322](https://github.com/C0fuge/kestrel/actions/runs/46834989322),
built the control package successfully but stopped before regression tests or network
launches: Maven's `tree -Dscope=provided` output contained only the root project.
The empty-closure check rejected it. This is a dependency-collection failure; it
does not establish an SDK or transport failure. Command logs, model inputs and
cleanup evidence were retained, but the produced control package was outside the
uploaded raw directory when collection failed. The owned container exited zero,
was not OOM-killed and was removed. No benchmark ran.

The [corrected package attempt](https://github.com/C0fuge/kestrel/actions/runs/46837812151)
passed all sixteen named regression methods. Independent audit verified 1,959
sealed raw files, both 59,217-entry packages with exactly the three permitted
differences, 515 ordinary SDK classes per package, 487 equal compiled application
classes and 62 selected provided coordinates per role. Every retained provided JAR
matches its selected repository hash and size. Complete package bytes are retained.
The first network launch passed six cases, including all 131,073 Parquet rows over
129 batches, then failed the empty-enum fixture's full-domain assumption. The other
launches were not reached. Child shutdown and controller cleanup passed.

The pinned [schema importer](https://github.com/apache/arrow-java/blob/b410fb26d01c7cefc4c6e3443a53562164001371/c/src/main/java/org/apache/arrow/c/SchemaImporter.java)
creates a typed empty dictionary, and the [stream reader](https://github.com/apache/arrow-java/blob/b410fb26d01c7cefc4c6e3443a53562164001371/c/src/main/java/org/apache/arrow/c/ArrowArrayStreamReader.java)
loads values only when an array is available. That source chain supports an empty
dictionary for this schema-only result; it does not reconstruct the SQL enum
catalog. The failed artifact did not retain the actual dictionary values, so it
does not directly establish their contents. The corrected oracle requires exactly
one typed empty dictionary, encoded Utf8/unsigned-eight-bit schema and zero rows,
batches and nulls. The populated case still requires exactly a, b and null with
the complete two-value dictionary. Answer/provider observations are now saved before
schema and case assertions. Each client launch also exercises the same oracle with
two valid observations and ten invalid observations before its ten live cases.

The follow-up network replay consumes the exact audited artifact and rechecks its
seal, package equivalence, SDK containment, source/class ledgers, provided selection
and sixteen prior XML methods. Those prior tests remain explicitly attributed to
their original run. The packages, external client dependencies and deterministic
data are mounted read-only from a fresh owned input cache; only the corrected
external fixture is compiled. No package, SDK or native build, Maven resolution or
data generation is repeated. Four new ten-case network launches must satisfy the
same provider, native, data, allocator and owned-process checks. New raw retains
exact upstream archive/member identities and all new observations without nesting
the earlier large archive. Network success and any subsequent performance work
remain subject to independent review.

The [retained-package network replay](https://github.com/C0fuge/kestrel/actions/runs/46841885013)
passed all four launches and forty live cases. Independent audit verified 339
sealed files, all 572 consumed prior members, all eight current input hashes and
524,292 individually checked Parquet rows. Each launch directly retained the empty
Utf8 dictionary with zero values, the populated domain, prepared answers, a
1,024-row cancellation prefix followed by answer 91, and INVALID_ARGUMENT followed
by answer 93. All forty canonical case observations agree across roles and modes.
Each launch passed the two-positive/ten-negative live-oracle regression.

Actual class-load logs bind ten server and two original-client providers per
launch. Stock JNI and the eight named readable ELF roles agree; raw maps additionally
retain an unlinked temporary Netty epoll library whose actual ELF hash is unavailable.
Its packaged native resource bytes remain fixed. This is not a claim of complete
loaded-native ELF coverage. All four requested child exits were 143 with completed
shutdown hooks and no forced exit or allocator-leak evidence. Client allocator
counts were zero; controller exit zero, no OOM and exact removal were verified.
The sixteen focused methods remain results of the prior package run.

This establishes the reviewed isolated package/network correctness prerequisite
for one bounded paired screen. It does not establish a performance benefit,
production throughput, main integration or distribution readiness.

The subsequent [paired screen](ARROW-PREFIX-PAIRED-SCREEN.md) completed with all
answer checks passing. Completion QPS fell in both pairs at all three tested
concurrencies, while server CPU/query and aggregate p95/p99 increased. The
experimental candidate is rejected; the control and main dependencies remain.
