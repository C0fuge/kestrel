package org.apache.arrow.flight;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.CodedOutputStream;
import io.grpc.internal.MessageFramer;
import io.netty.buffer.ByteBuf;
import java.io.BufferedWriter;
import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.io.PrintWriter;
import java.io.StringWriter;
import java.math.BigDecimal;
import java.math.BigInteger;
import java.net.InetAddress;
import java.net.JarURLConnection;
import java.net.ServerSocket;
import java.net.URL;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.HashSet;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.TimeUnit;
import java.util.jar.JarFile;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BigIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;
import org.apache.arrow.vector.util.Text;
import org.apache.arrow.flight.sql.FlightSqlClient;

/** Checks a real shaded server in an owned child JVM with an unchanged external client. */
public final class PrefixPackagedClient {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final String MAIN = "pro.surpin.data.arrowflight.server.HadoopArrowFlightServer";
    private static final String STARTED = "Server Arrow Flight SQL started";
    private static final String STOPPED = "Flight SQL shutdown completed; owned Flight workers returned";
    private static final String TABLE = "proof.events";
    private static final long ROWS = 131073;
    private static final long SUM = 8590000128L;
    private static final long NULLS = 7711;
    private static final List<String> CASES = List.of("statement-types-and-nulls", "empty-result-schema",
            "parquet-multibatch-delayed-read", "typed-prepared-rebind", "untyped-prepared-schema",
            "encoded-enum-null-values", "empty-encoded-enum", "decoded-nested-enum",
            "active-partial-cancel-and-reuse", "runtime-error-and-reuse");
    private final Path output;
    private final List<Map<String, Object>> cases = new ArrayList<>();
    private final CallOption[] complete = options(false);
    private final CallOption[] decoded = options(true);
    private FlightClient client;
    private FlightSqlClient sql;
    private RootAllocator allocator;

    /**
     * Binds one exclusive evidence directory.
     *
     * @param output evidence directory
     */
    private PrefixPackagedClient(Path output) {
        this.output = output;
    }

    /**
     * Generates fixed data or checks one owned packaged-server launch from a literal plan.
     *
     * @param args one JSON plan path
     * @throws Exception on a plan, correctness, ownership or cleanup failure
     */
    public static void main(String[] args) throws Exception {
        require(args.length == 1, "Expected one literal JSON plan path");
        Path planPath = regular(Path.of(args[0]));
        require(Files.size(planPath) <= 1024 * 1024, "Excessive plan size");
        JsonNode plan = JSON.readTree(planPath.toFile());
        require(plan.isObject(), "Expected a JSON object plan");
        Path output = Path.of(string(plan, "output_dir")).toAbsolutePath().normalize();
        rejectLinks(output);
        Files.createDirectory(output);
        Files.createDirectory(output.resolve("cases"));
        Files.createDirectory(output.resolve("transcripts"));
        Files.createDirectory(output.resolve("metadata"));
        Files.copy(planPath, output.resolve("plan.json"));
        try {
            require(string(plan, "java_runtime").equals(System.getProperty("java.runtime.version")),
                    "Actual Java runtime differs");
            PrefixPackagedClient fixture = new PrefixPackagedClient(output);
            if ("generate".equals(plan.path("mode").asText("run"))) {
                fixture.generate(plan);
            } else if ("generate-screen".equals(plan.path("mode").asText())) {
                PrefixPairedLoad.generate(plan, output);
                save(output.resolve("driver-provider.json"), provider(org.duckdb.DuckDBDriver.class));
                save(output.resolve("native-generation.json"), nativeMappings(ProcessHandle.current().pid(),
                        output.resolve("generator-maps.log"), plan.get("expected_native_sha256")));
            } else {
                require(Set.of("run", "screen").contains(plan.path("mode").asText("run")), "Unknown fixture mode");
                fixture.run(plan);
            }
        } catch (Exception | Error failure) {
            save(output.resolve("failure.json"), failure(failure));
            throw failure;
        }
    }

    /**
     * Generates and independently checks one small Parquet input using the unmodified stock driver.
     *
     * @param plan generation plan
     * @throws Exception on generation or input verification failure
     */
    private void generate(JsonNode plan) throws Exception {
        Path data = Path.of(string(plan, "data_dir")).toAbsolutePath().normalize();
        rejectLinks(data);
        Files.createDirectory(data);
        Path folder = Files.createDirectories(data.resolve("proof/events"));
        Path parquet = folder.resolve("part-0.parquet");
        String generation = "COPY (SELECT i::BIGINT AS id, CASE WHEN i % 17 = 0 THEN NULL "
                + "ELSE i * 3 END::BIGINT AS v, ('row-' || (i % 101))::VARCHAR AS label "
                + "FROM range(131073) t(i)) TO '" + quote(parquet.toString())
                + "' (FORMAT PARQUET, COMPRESSION ZSTD)";
        List<String> statements = new ArrayList<>();
        statements.add("SET threads=1");
        statements.add(generation);
        Map<String, Object> versions = new LinkedHashMap<>();
        try (java.sql.Connection connection = java.sql.DriverManager.getConnection("jdbc:duckdb:");
                java.sql.Statement statement = connection.createStatement()) {
            try (java.sql.ResultSet result = statement.executeQuery("SELECT version()")) {
                require(result.next(), "Missing stock DuckDB version");
                require("v1.5.6".equals(result.getString(1)), "Stock DuckDB version differs");
                versions.put("version", result.getString(1));
            }
            versions.put("jdbc_driver_version", connection.getMetaData().getDriverVersion());
            for (String command : statements) {
                statement.execute(command);
            }
            String check = "SELECT count(*), sum(id), count(*) - count(v) FROM read_parquet('"
                    + quote(parquet.toString()) + "')";
            statements.add(check);
            try (java.sql.ResultSet result = statement.executeQuery(check)) {
                require(result.next() && result.getLong(1) == ROWS && result.getLong(2) == SUM
                        && result.getLong(3) == NULLS && !result.next(), "Generated Parquet oracle differs");
            }
            save(output.resolve("native-generation.json"), nativeMappings(ProcessHandle.current().pid(),
                    output.resolve("generator-maps.log"), null));
        }
        Files.writeString(output.resolve("generation.sql"), String.join(";\n", statements) + ";\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        Map<String, Object> file = map("relative_path", "proof/events/part-0.parquet",
                "bytes", Files.size(parquet), "sha256", digest(parquet));
        Map<String, Object> manifest = map("schema_version", 1, "rows", ROWS, "id_sum", SUM,
                "nulls", NULLS, "files", List.of(file), "generation_sql", generation, "versions", versions,
                "driver_provider", provider(org.duckdb.DuckDBDriver.class));
        save(data.resolve("data-manifest.json"), manifest);
        save(output.resolve("summary.json"), map("ok", true, "mode", "generate", "benchmark_run", false,
                "rows", ROWS, "id_sum", SUM, "nulls", NULLS, "data_manifest_sha256",
                digest(data.resolve("data-manifest.json")), "files", List.of(file), "versions", versions));
    }

    /**
     * Runs the fixed client cases while owning exactly one separate packaged server process.
     *
     * @param plan checked launch and identity plan
     * @throws Exception on any observed failure
     */
    private void run(JsonNode plan) throws Exception {
        String role = string(plan, "role");
        require(Set.of("control", "patched").contains(role), "Unknown role");
        require(plan.path("zero_copy").isBoolean(), "Missing boolean write mode");
        boolean zeroCopy = plan.get("zero_copy").asBoolean();
        boolean screen = "screen".equals(plan.path("mode").asText());
        Path data = regular(Path.of(string(plan, "data_dir")).resolve("data-manifest.json")).getParent();
        String dataHash = verifyData(data, string(plan, "data_manifest_sha256"));
        Path serverJar = regular(Path.of(string(plan, "server_jar")));
        require(digest(serverJar).equals(hash(plan, "server_jar_sha256")), "Actual server package differs");
        List<String> classpath = serverClasspath(plan, serverJar);
        require(MAIN.equals(plan.path("server_main").asText(MAIN)), "Unexpected server main class");
        require(jarClass(serverJar, "org/apache/arrow/flight/ArrowMessage.class").equals(
                hash(plan, "expected_server_class_sha256")), "Packaged Arrow outer class differs");
        Map<String, Object> clientProviders = clientProviders();
        Map<?, ?> core = (Map<?, ?>) clientProviders.get("org.apache.arrow.flight.ArrowMessage");
        require(hash(plan, "client_expected_core_jar_sha256").equals(core.get("jar_sha256")),
                "Client core JAR differs");
        require(hash(plan, "client_expected_core_class_sha256").equals(core.get("class_sha256")),
                "Client core class differs");
        save(output.resolve("client-providers.json"), clientProviders);
        require(Collections.list(PrefixPackagedClient.class.getClassLoader().getResources(
                MAIN.replace('.', '/') + ".class")).isEmpty(), "Server app class leaked into client classpath");
        int port = freePort();
        int hazelcastPort = freePort();
        while (hazelcastPort == port) {
            hazelcastPort = freePort();
        }
        Path serverLog = output.resolve("server.log");
        Path classLog = output.resolve("server-classes.log");
        if (plan.has("server_class_log")) {
            require(Path.of(string(plan, "server_class_log")).toAbsolutePath().normalize().equals(classLog),
                    "Server class-load log escapes this launch");
        }
        List<String> command = new ArrayList<>(serverCommand(classpath, data, port, hazelcastPort, zeroCopy, classLog));
        if (screen) {
            command.addAll(1, List.of("-XX:NativeMemoryTracking=summary", "-XX:FlightRecorderOptions=stackdepth=128",
                    "-XX:StartFlightRecording=name=screen,filename=" + output.resolve("server.jfr")
                    + ",settings=profile,dumponexit=true"));
        }
        save(output.resolve("server-argv.json"), command);
        Process server = null;
        Throwable failed = null;
        Map<String, Object> process = new LinkedHashMap<>();
        Map<String, Object> nativeState = null;
        Map<String, Object> screenResult = null;
        Thread shutdownHook = null;
        long after = -1;
        long startedNs = System.nanoTime();
        try {
            ProcessBuilder builder = new ProcessBuilder(command);
            builder.directory(Files.createDirectory(output.resolve("server-work")).toFile());
            builder.environment().keySet().removeIf(key -> key.startsWith("FLIGHT_") || key.startsWith("DUCKDB_")
                    || key.startsWith("HADOOP_") || Set.of("CLASSPATH", "JAVA_TOOL_OPTIONS", "JDK_JAVA_OPTIONS",
                    "JAVA_OPTS", "MAVEN_OPTS").contains(key));
            builder.environment().put("FLIGHT_ALLOW_INSECURE", "true");
            builder.environment().put("LANG", "C.UTF-8");
            builder.redirectErrorStream(true).redirectOutput(serverLog.toFile());
            server = builder.start();
            process.putAll(map("pid", server.pid(), "start_instant", server.info().startInstant()
                    .orElseThrow(() -> new IllegalStateException("Missing owned child start instant")).toString(),
                    "argv", command, "server_classpath_entries", classpath,
                    "server_jar_sha256", digest(serverJar), "requested_termination", false, "forced", false));
            save(output.resolve("server-process-start.json"), process);
            if (screen) {
                Process owned = server;
                shutdownHook = new Thread(() -> {
                    try {
                        if (owned.isAlive()) {
                            save(output.resolve("interrupted-server-process.json"), stop(owned, serverLog));
                        }
                    } catch (Exception failure) {
                        try {
                            save(output.resolve("interrupted-server-cleanup-failure.json"), failure(failure));
                        } catch (Exception suppressed) {
                            failure.addSuppressed(suppressed);
                        }
                    }
                }, "owned-screen-server-shutdown");
                Runtime.getRuntime().addShutdownHook(shutdownHook);
            }
            waitStarted(server, serverLog);
            process.put("startup_ms", TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNs));
            allocator = new RootAllocator(512L << 20);
            client = FlightClient.builder(allocator, Location.forGrpcInsecure("127.0.0.1", port)).build();
            sql = new FlightSqlClient(client);
            if (screen) {
                save(output.resolve("first-query.json"), PrefixPairedLoad.firstQuery(sql, complete));
            }
            runCases();
            require(cases.stream().map(row -> row.get("name")).toList().equals(CASES), "Case inventory differs");
            if (screen) {
                Map<String, Object> beforeNative = nativeMappings(server.pid(), output.resolve("server-maps-before-warmup.log"),
                        plan.get("expected_native_sha256"));
                save(output.resolve("before-warmup-identity.json"), map("ok", true, "pid", server.pid(),
                        "server_start", process.get("start_instant"), "server_jar_sha256", digest(serverJar),
                        "server_providers", beforeWarmupProviders(classLog, serverJar), "native", beforeNative,
                        "extra_mapped_files", visibleNativeMappings(output.resolve("server-maps-before-warmup.log")),
                        "verified_before_warmup", true, "nano_time", System.nanoTime()));
                screenResult = PrefixPairedLoad.run(sql, complete, server, allocator, output, data, plan.path("screen"));
            }
            verifyData(data, dataHash);
        } catch (Exception | Error failure) {
            failed = failure;
        } finally {
            if (sql != null) {
                try {
                    sql.close();
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
            } else if (client != null) {
                try {
                    client.close();
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
            }
            if (allocator != null) {
                after = allocator.getAllocatedMemory();
                try {
                    require(after == 0, "Client allocator retained bytes: " + after);
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
                try {
                    allocator.close();
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
            }
            if (server != null) {
                try {
                    require(server.isAlive(), "Packaged server exited before requested termination");
                    require(process.get("start_instant").equals(server.info().startInstant().orElseThrow().toString()),
                            "Owned child start identity changed");
                    nativeState = nativeMappings(server.pid(), output.resolve("server-maps-before-stop.log"),
                            plan.get("expected_native_sha256"));
                    save(output.resolve("native-before-stop.json"), nativeState);
                    if (screen) {
                        save(output.resolve("extra-native-before-stop.json"),
                                visibleNativeMappings(output.resolve("server-maps-before-stop.log")));
                    }
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
                try {
                    process.putAll(stop(server, serverLog));
                    save(output.resolve("server-process.json"), process);
                    require(Boolean.TRUE.equals(process.get("requested_termination"))
                            && Boolean.FALSE.equals(process.get("forced"))
                            && Boolean.TRUE.equals(process.get("shutdown_hook_completed"))
                            && Set.of(0, 143).contains(process.get("exit_code")),
                            "Owned server did not stop gracefully after requested SIGTERM");
                } catch (Exception | Error failure) {
                    failed = retain(failed, failure);
                }
            }
            if (shutdownHook != null) {
                try {
                    Runtime.getRuntime().removeShutdownHook(shutdownHook);
                } catch (IllegalStateException shuttingDown) {
                    // The already registered hook keeps ownership during JVM shutdown.
                }
            }
            try {
                save(output.resolve("summary.json"), map("ok", failed == null, "role", role, "zero_copy", zeroCopy,
                        "case_count", cases.size(), "expected_case_count", CASES.size(), "cases", cases,
                        "allocator_after", after, "client_allocator_after", after, "network_transport_tested",
                        client != null && !cases.isEmpty(),
                        "isolated_package_tested", failed == null, "benchmark_run", screen, "screen", screenResult,
                        "server_integrated", false,
                        "distribution_ready", false, "data_manifest_sha256", dataHash,
                        "client_providers", clientProviders, "server_process", process, "native", nativeState,
                        "server_allocator_zero_instrumented", false,
                        "scope", screen ? "Separate client and exact shaded server bounded screening; no production QPS or adoption"
                                : "Separate unchanged client and exact shaded server JVM; local one-node correctness only"));
            } catch (Exception | Error failure) {
                failed = retain(failed, failure);
            }
        }
        rethrow(failed);
    }

    /**
     * Binds actual critical child class-load records before any screening warmup.
     * @param log actual child class-load log
     * @param serverJar selected immutable package
     * @return source and class identities
     * @throws Exception on absent, duplicate or wrong class providers
     */
    private static Map<String, Object> beforeWarmupProviders(Path log, Path serverJar) throws Exception {
        List<String> lines = Files.readAllLines(log);
        Map<String, Object> result = new LinkedHashMap<>();
        for (String name : List.of("org.apache.arrow.flight.ArrowMessage", "com.google.protobuf.CodedOutputStream",
                "org.apache.arrow.flight.grpc.AddWritableBuffer", "io.grpc.internal.MessageFramer",
                "io.grpc.netty.NettyWritableBuffer", "io.netty.buffer.ByteBuf", "org.duckdb.DuckDBDriver", MAIN,
                "pro.surpin.data.arrowflight.server.adapters.FlightSqlProducer",
                "pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter")) {
            String marker = " " + name + " source: ";
            List<String> matches = lines.stream().filter(line -> line.contains(marker)).toList();
            require(matches.size() == 1, "Missing or duplicate pre-warmup class-load record: " + name);
            String uri = matches.get(0).substring(matches.get(0).indexOf(marker) + marker.length()).strip();
            Path actual = regular(Path.of(java.net.URI.create(uri)));
            require(actual.equals(serverJar), "Pre-warmup class loaded from a different package: " + name);
            result.put(name, map("source_jar", actual.toString(), "jar_sha256", digest(actual),
                    "class_sha256", jarClass(actual, name.replace('.', '/') + ".class")));
        }
        return result;
    }

    /**
     * Describes all visible native mappings without inventing hashes for deleted files.
     * @param maps exact owned child mapping observation
     * @return visible ELF identities and explicit unavailable states
     * @throws Exception on map evidence failure
     */
    private static List<Map<String, Object>> visibleNativeMappings(Path maps) throws Exception {
        Set<String> names = new java.util.TreeSet<>();
        for (String line : Files.readAllLines(maps)) {
            String[] parts = line.split("\\s+", 6);
            if (parts.length == 6 && parts[5].startsWith("/")) {
                names.add(parts[5]);
            }
        }
        List<Map<String, Object>> result = new ArrayList<>();
        for (String name : names) {
            if (name.endsWith(" (deleted)")) {
                result.add(map("path", name, "status", "unavailable", "reason", "mapping file was unlinked"));
                continue;
            }
            try {
                Path file = Path.of(name).toRealPath();
                if (!Files.isRegularFile(file)) {
                    continue;
                }
                try (InputStream input = Files.newInputStream(file)) {
                    if (!Arrays.equals(input.readNBytes(4), new byte[] {0x7f, 'E', 'L', 'F'})) {
                        continue;
                    }
                }
                result.add(map("path", name, "status", "mapped", "sha256", digest(file), "bytes", Files.size(file)));
            } catch (Exception failure) {
                result.add(map("path", name, "status", "unavailable", "reason", failure.toString()));
            }
        }
        return result;
    }

    /**
     * Runs all named network cases and preserves the first failing case before propagating it.
     *
     * @throws Exception on any failed case
     */
    private void runCases() throws Exception {
        enumOracleRegression();
        check(CASES.get(0), this::types);
        check(CASES.get(1), this::empty);
        check(CASES.get(2), this::multibatch);
        check(CASES.get(3), this::typedPrepared);
        check(CASES.get(4), this::untypedPrepared);
        check(CASES.get(5), () -> enumValues(false));
        check(CASES.get(6), () -> enumValues(true));
        check(CASES.get(7), this::decodedNested);
        check(CASES.get(8), this::cancelReuse);
        check(CASES.get(9), this::errorReuse);
    }

    /**
     * Checks scalar values, nulls and all public statement schema surfaces.
     *
     * @return checked observations
     * @throws Exception on a value or schema mismatch
     */
    private Map<String, Object> types() throws Exception {
        String query = "SELECT id,label,flag,amount,payload,moment FROM (VALUES "
                + "(0,7::BIGINT,'alpha'::VARCHAR,true::BOOLEAN,12.50::DECIMAL(8,2),from_hex('00ff'),"
                + "TIMESTAMP '2026-01-02 03:04:05'),"
                + "(1,NULL::BIGINT,NULL::VARCHAR,NULL::BOOLEAN,NULL::DECIMAL(8,2),NULL::BLOB,NULL::TIMESTAMP))"
                + " t(ord,id,label,flag,amount,payload,moment) ORDER BY ord";
        Answer answer = statement(CASES.get(0), query, complete, false, null);
        require(answer.rows().equals(Arrays.asList(Arrays.asList(7L, "alpha", true, "12.50", "hex:00ff",
                "2026-01-02T03:04:05"), Arrays.asList(null, null, null, null, null, null))), "Scalar/null values differ");
        List<Field> fields = answer.schema().getFields();
        require(fields.size() == 6 && fields.get(0).getType().equals(new ArrowType.Int(64, true))
                && fields.get(1).getType().equals(ArrowType.Utf8.INSTANCE)
                && fields.get(2).getType().equals(ArrowType.Bool.INSTANCE)
                && fields.get(3).getType().equals(new ArrowType.Decimal(8, 2, 128))
                && fields.get(4).getType().equals(ArrowType.Binary.INSTANCE)
                && fields.get(5).getType().equals(new ArrowType.Timestamp(
                        org.apache.arrow.vector.types.TimeUnit.MICROSECOND, null)),
                "Scalar types differ");
        return evidence(answer);
    }

    /**
     * Checks that an empty answer retains independently expected columns.
     *
     * @return checked observations
     * @throws Exception on a row or schema mismatch
     */
    private Map<String, Object> empty() throws Exception {
        Answer answer = statement(CASES.get(1), "SELECT 7::BIGINT AS id, 'empty'::VARCHAR AS label WHERE false",
                complete, false, null);
        require(answer.rowCount() == 0 && answer.schema().getFields().size() == 2
                && answer.schema().getFields().get(0).getType().equals(new ArrowType.Int(64, true))
                && answer.schema().getFields().get(1).getType().equals(ArrowType.Utf8.INSTANCE), "Empty schema differs");
        return evidence(answer);
    }

    /**
     * Checks every ordered Parquet row after a bounded delayed consumer start.
     *
     * @return checked observations
     * @throws Exception on a row, count or batch mismatch
     */
    private Map<String, Object> multibatch() throws Exception {
        Answer answer = statement(CASES.get(2), "SELECT id,v,label FROM " + TABLE + " ORDER BY id",
                complete, true, (index, row) -> {
                    require(row.size() == 3 && Long.valueOf(index).equals(row.get(0)), "Ordered id differs");
                    require((index % 17 == 0 ? row.get(1) == null : Long.valueOf(index * 3).equals(row.get(1))),
                            "Nullable value differs");
                    require(("row-" + index % 101).equals(row.get(2)), "Parquet label differs");
                });
        require(answer.rowCount() == ROWS && answer.checksum() == SUM && answer.nulls() == NULLS
                && answer.batches() > 1, "Parquet literal count/checksum/null/batch oracle differs");
        Map<String, Object> result = evidence(answer);
        result.put("every_row_checked", true);
        result.put("consumer_delay_ms", 150);
        return result;
    }

    /**
     * Checks two distinct bindings of one typed prepared statement.
     *
     * @return checked observations
     * @throws Exception on a parameter or answer mismatch
     */
    private Map<String, Object> typedPrepared() throws Exception {
        List<Map<String, Object>> bindings = new ArrayList<>();
        try (FlightSqlClient.PreparedStatement prepared = sql.prepare(
                "SELECT count(*) AS n FROM " + TABLE + " WHERE id >= ?", complete)) {
            Schema parameters = prepared.getParameterSchema();
            require(parameters.getFields().size() == 1
                    && parameters.getFields().get(0).getType().equals(new ArrowType.Int(64, true)),
                    "Typed prepared parameter schema differs");
            Schema described = prepared.fetchSchema(complete).getSchema();
            require(described.equals(prepared.getResultSetSchema()), "Typed prepared initial schemas differ");
            VectorSchemaRoot values = VectorSchemaRoot.create(parameters, allocator);
            prepared.setParameters(values);
            for (long value : new long[] {1, 131070}) {
                ((BigIntVector) values.getVector(0)).setSafe(0, value);
                values.setRowCount(1);
                FlightInfo info = prepared.execute(complete);
                require(info.getSchema().equals(described), "Typed execute schema differs");
                Answer answer = read(CASES.get(3) + "-" + value, info, complete, false, null);
                require(answer.rows().equals(List.of(List.of(ROWS - value))), "Typed prepared value was not rebound");
                bindings.add(map("bound", value, "answer", evidence(answer)));
            }
            return map("parameter_schema", parameters.toJson(), "initial_result_schema", described.toJson(),
                    "bindings", bindings);
        }
    }

    /**
     * Preserves the initial untyped UTF8 contract and checks numeric bound execution independently.
     *
     * @return checked observations
     * @throws Exception on a schema or answer mismatch
     */
    private Map<String, Object> untypedPrepared() throws Exception {
        try (FlightSqlClient.PreparedStatement prepared = sql.prepare("SELECT ? AS v", complete)) {
            require(prepared.getParameterSchema().getFields().size() == 1
                    && prepared.getParameterSchema().getFields().get(0).getType().equals(ArrowType.Utf8.INSTANCE)
                    && prepared.getResultSetSchema().getFields().get(0).getType().equals(ArrowType.Utf8.INSTANCE)
                    && prepared.fetchSchema(complete).getSchema().equals(prepared.getResultSetSchema()),
                    "Initial untyped UTF8 contract differs");
            Schema before = prepared.getResultSetSchema();
            Schema numeric = new Schema(List.of(Field.nullable("p", new ArrowType.Int(64, true))));
            VectorSchemaRoot values = VectorSchemaRoot.create(numeric, allocator);
            prepared.setParameters(values);
            ((BigIntVector) values.getVector(0)).setSafe(0, 42L);
            values.setRowCount(1);
            FlightInfo info = prepared.execute(complete);
            require(info.getSchema().getFields().get(0).getType().equals(new ArrowType.Int(64, true)),
                    "Bound numeric FlightInfo schema differs");
            Answer answer = read(CASES.get(4), info, complete, false, null);
            require(answer.rows().equals(List.of(List.of(42L))), "Bound numeric result differs");
            return map("initial_schema", before.toJson(), "bound_schema", info.getSchema().toJson(),
                    "cached_schema_mutation_required", false, "answer", evidence(answer));
        }
    }

    /**
     * Checks encoded enum values and dictionaries, including an empty result.
     *
     * @param empty whether no rows are requested
     * @return checked observations
     * @throws Exception on a dictionary or answer mismatch
     */
    private Map<String, Object> enumValues(boolean empty) throws Exception {
        String name = CASES.get(empty ? 6 : 5);
        String query = empty ? "SELECT 'a'::ENUM('a','b') AS e WHERE false"
                : "SELECT CASE i WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE NULL END::ENUM('a','b') AS e"
                + " FROM range(3) t(i) ORDER BY i";
        Answer answer = statement(name, query, complete, false, null);
        checkEnumAnswer(answer, empty);
        return evidence(answer);
    }

    /**
     * Checks the pinned empty-stream dictionary and the literal populated enum domain.
     *
     * @param answer independent consumed observations
     * @param empty whether no rows were requested
     */
    private static void checkEnumAnswer(Answer answer, boolean empty) {
        require(answer.encoded() && answer.schema().getFields().size() == 1,
                "Encoded enum schema is missing");
        Field field = answer.schema().getFields().get(0);
        require(field.getName().equals("e") && field.isNullable()
                && field.getType().equals(ArrowType.Utf8.INSTANCE) && field.getChildren().isEmpty()
                && field.getDictionary() != null
                && field.getDictionary().getIndexType().equals(new ArrowType.Int(8, false)),
                "Enum value/index schema differs");
        List<List<Object>> expected = empty ? List.of()
                : Arrays.asList(List.of("a"), List.of("b"), Collections.singletonList(null));
        require(answer.rows().equals(expected) && answer.rowCount() == expected.size()
                && answer.nulls() == (empty ? 0 : 1) && (empty ? answer.batches() == 0 : answer.batches() > 0),
                "Enum label/null or row/batch counts differ");
        require(answer.dictionaries().size() == 1, "Enum provider dictionary count differs");
        Map<String, Object> dictionary = answer.dictionaries().get(0);
        List<String> domain = empty ? List.of() : List.of("a", "b");
        require(dictionary.get("id").equals(field.getDictionary().getId())
                && dictionary.get("value_type").equals(ArrowType.Utf8.INSTANCE.toString())
                && dictionary.get("value_count").equals(domain.size())
                && dictionary.get("values").equals(domain), "Enum domain dictionary differs");
    }

    /**
     * Exercises the live enum oracle with valid observations and independent invalid examples.
     *
     * @throws Exception on an oracle or evidence failure
     */
    private void enumOracleRegression() throws Exception {
        Schema schema = new Schema(List.of(new Field("e", new FieldType(true, ArrowType.Utf8.INSTANCE,
                new DictionaryEncoding(0, false, new ArrowType.Int(8, false)), null), List.of())));
        List<Map<String, Object>> emptyDictionary = List.of(map("id", 0L, "value_type", "Utf8",
                "value_count", 0, "values", List.of()));
        List<Map<String, Object>> populatedDictionary = List.of(map("id", 0L, "value_type", "Utf8",
                "value_count", 2, "values", List.of("a", "b")));
        List<List<Object>> populatedRows = Arrays.asList(List.of("a"), List.of("b"), Collections.singletonList(null));
        Answer empty = new Answer(schema, List.of(), 0, 0, 0, 0, List.of(), emptyDictionary, true);
        Answer populated = new Answer(schema, populatedRows, 1, 3, 0, 1, List.of(), populatedDictionary, true);
        checkEnumAnswer(empty, true);
        checkEnumAnswer(populated, false);
        List<Answer> invalidEmpty = List.of(
                new Answer(schema, List.of(), 0, 0, 0, 0, List.of(), List.of(), true),
                new Answer(new Schema(List.of(Field.nullable("e", ArrowType.Utf8.INSTANCE))), List.of(),
                        0, 0, 0, 0, List.of(), emptyDictionary, true),
                new Answer(schema, List.of(), 0, 0, 0, 0, List.of(), List.of(map("id", 0L,
                        "value_type", "Int", "value_count", 0, "values", List.of())), true),
                new Answer(schema, List.of(), 0, 0, 0, 0, List.of(), populatedDictionary, true),
                new Answer(schema, List.of(List.of("a")), 1, 1, 0, 0, List.of(), emptyDictionary, true),
                new Answer(schema, List.of(), 1, 0, 0, 0, List.of(), emptyDictionary, true),
                new Answer(schema, List.of(), 0, 1, 0, 0, List.of(), emptyDictionary, true),
                new Answer(schema, List.of(), 0, 0, 0, 1, List.of(), emptyDictionary, true));
        List<String> refused = new ArrayList<>();
        List<String> names = List.of("missing-provider", "missing-encoding", "wrong-value-type",
                "unexpected-empty-domain", "unexpected-empty-row", "unexpected-empty-batch",
                "unexpected-empty-row-count", "unexpected-empty-null-count");
        for (int index = 0; index < invalidEmpty.size(); index++) {
            refusesEnumAnswer(invalidEmpty.get(index), true);
            refused.add(names.get(index));
        }
        refusesEnumAnswer(new Answer(schema, populatedRows, 1, 3, 0, 1, List.of(), emptyDictionary, true), false);
        refused.add("missing-populated-domain");
        refusesEnumAnswer(new Answer(schema, populatedRows, 1, 3, 0, 1, List.of(), List.of(map("id", 0L,
                "value_type", "Utf8", "value_count", 2, "values", List.of("b", "a"))), true), false);
        refused.add("wrong-populated-domain");
        save(output.resolve("enum-oracle-regression.json"), map("ok", true, "valid_examples", 2,
                "refused_examples", refused, "oracle", "same checkEnumAnswer used by actual network cases",
                "scope", "Pure independent observations; actual network cases remain required"));
    }

    /**
     * Requires rejection of one invalid enum observation by the live oracle.
     *
     * @param answer invalid observations
     * @param empty whether the query is empty
     */
    private static void refusesEnumAnswer(Answer answer, boolean empty) {
        boolean refused = false;
        try {
            checkEnumAnswer(answer, empty);
        } catch (AssertionError expected) {
            refused = true;
        }
        require(refused, "Enum oracle accepted an invalid regression observation");
    }

    /**
     * Checks the public decoded representation for nested enum, empty-list and null values.
     *
     * @return checked observations
     * @throws Exception on a dictionary or answer mismatch
     */
    private Map<String, Object> decodedNested() throws Exception {
        String query = "SELECT CASE i WHEN 0 THEN ['a'::ENUM('a','b'),NULL] WHEN 1 THEN [] ELSE NULL END"
                + " AS e FROM range(3) t(i) ORDER BY i";
        Answer answer = statement(CASES.get(7), query, decoded, false, null);
        require(!answer.encoded() && !containsDictionary(answer.schema().getFields()),
                "Decoded nested schema retained a dictionary");
        require(answer.rows().equals(Arrays.asList(Collections.singletonList(Arrays.asList("a", null)),
                Collections.singletonList(List.of()), Collections.singletonList(null))), "Decoded nested values differ");
        return evidence(answer);
    }

    /**
     * Cancels an incomplete stream after actual data, then verifies literal reuse on the same connection.
     *
     * @return checked observations
     * @throws Exception on a data, cancellation or reuse failure
     */
    private Map<String, Object> cancelReuse() throws Exception {
        String query = "SELECT id, repeat('x',1024) AS payload FROM " + TABLE + " ORDER BY id";
        FlightInfo info = sql.execute(query, complete);
        require(info.getEndpoints().size() == 1, "Cancellation query endpoint differs");
        long count;
        String schema;
        try (FlightStream stream = client.getStream(info.getEndpoints().get(0).getTicket(), complete)) {
            require(stream.next(), "Cancellation stream produced no data batch");
            VectorSchemaRoot root = stream.getRoot();
            count = root.getRowCount();
            require(count > 0 && count < ROWS, "Cancellation did not interrupt a partial answer");
            schema = root.getSchema().toJson();
            try (BufferedWriter transcript = Files.newBufferedWriter(output.resolve("transcripts")
                    .resolve(CASES.get(8) + ".jsonl"), StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW)) {
                for (int index = 0; index < count; index++) {
                    List<Object> row = row(root, index, stream.getDictionaryProvider());
                    require(Long.valueOf(index).equals(row.get(0)) && "x".repeat(1024).equals(row.get(1)),
                            "Cancellation prefix row differs");
                    transcript.write(JSON.writeValueAsString(row));
                    transcript.newLine();
                }
            }
            stream.cancel("Owned packaged correctness fixture completed its partial-read case", null);
        }
        Answer reuse = statement(CASES.get(8) + "-reuse", "SELECT 91::BIGINT AS answer", complete, false, null);
        require(reuse.rows().equals(List.of(List.of(91L))), "Connection reuse after cancellation differs");
        return map("partial_rows", count, "expected_total_rows", ROWS, "partial_schema", schema,
                "client_cancel_requested", true, "backend_acknowledgement_claimed", false,
                "same_connection_reused", true, "reuse", evidence(reuse));
    }

    /**
     * Checks the runtime error code and a literal subsequent answer on the same connection.
     *
     * @return checked observations
     * @throws Exception on an error-code or reuse mismatch
     */
    private Map<String, Object> errorReuse() throws Exception {
        FlightRuntimeException observed = null;
        try {
            FlightInfo info = sql.execute("SELECT CAST(v AS INTEGER) FROM (VALUES ('x')) t(v)", complete);
            read(CASES.get(9) + "-expected-error", info, complete, false, null);
        } catch (FlightRuntimeException expected) {
            observed = expected;
        }
        require(observed != null && observed.status().code() == FlightStatusCode.INVALID_ARGUMENT,
                "Runtime failure was not INVALID_ARGUMENT");
        Answer answer = statement(CASES.get(9) + "-reuse", "SELECT 93::BIGINT AS answer", complete, false, null);
        require(answer.rows().equals(List.of(List.of(93L))), "Connection reuse after query error differs");
        return map("observed_status", observed.status().code().name(), "observed_message", observed.getMessage(),
                "same_connection_reused", true, "reuse", evidence(answer));
    }

    /**
     * Compares GetExecuteSchema, GetFlightInfo and the actual stream while reading one statement.
     *
     * @param name evidence name
     * @param query SQL text
     * @param options request options
     * @param delay whether to delay reading
     * @param oracle optional per-row oracle
     * @return checked answer
     * @throws Exception on any request or equality failure
     */
    private Answer statement(String name, String query, CallOption[] options, boolean delay, RowOracle oracle)
            throws Exception {
        Schema described = sql.getExecuteSchema(query, options).getSchema();
        FlightInfo info = sql.execute(query, options);
        require(described.equals(info.getSchema()), "GetExecuteSchema and FlightInfo differ: " + name);
        Answer answer = read(name, info, options, delay, oracle);
        require(described.equals(answer.schema()), "Statement metadata and stream schema differ: " + name);
        save(output.resolve("transcripts").resolve(name + "-request.json"),
                map("sql", query, "schema", described.toJson(), "flight_info_schema", info.getSchema().toJson()));
        return answer;
    }

    /**
     * Fully consumes one answer, validating every row and retaining all values and metadata snapshots.
     *
     * @param name evidence name
     * @param info planned answer
     * @param options request options
     * @param delay whether to delay the consumer
     * @param oracle optional per-row oracle
     * @return consumed answer
     * @throws Exception on a transport, metadata or oracle failure
     */
    private Answer read(String name, FlightInfo info, CallOption[] options, boolean delay, RowOracle oracle)
            throws Exception {
        require(name.matches("[a-z0-9_-]+"), "Unsafe transcript name");
        require(info.getEndpoints().size() == 1, "Complete query did not produce exactly one endpoint");
        List<List<Object>> rows = new ArrayList<>();
        List<Map<String, Object>> metadata = new ArrayList<>();
        long count = 0, checksum = 0, nulls = 0;
        int batches = 0;
        Answer answer;
        List<Map<String, Object>> dictionaries;
        boolean encoded;
        try (BufferedWriter transcript = Files.newBufferedWriter(output.resolve("transcripts").resolve(name + ".jsonl"),
                    StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
                FlightStream stream = client.getStream(info.getEndpoints().get(0).getTicket(), options)) {
            if (delay) {
                Thread.sleep(150);
            }
            while (stream.next()) {
                VectorSchemaRoot root = stream.getRoot();
                if (root.getRowCount() > 0) {
                    batches++;
                }
                for (int index = 0; index < root.getRowCount(); index++) {
                    List<Object> values = row(root, index, stream.getDictionaryProvider());
                    if (oracle != null) {
                        oracle.check(count, values);
                    } else {
                        require(count < 1024, "Unexpected unbounded small-answer transcript");
                        rows.add(values);
                    }
                    transcript.write(JSON.writeValueAsString(values));
                    transcript.newLine();
                    if (!values.isEmpty() && values.get(0) instanceof Number number) {
                        checksum += number.longValue();
                    }
                    nulls += values.stream().filter(java.util.Objects::isNull).count();
                    count++;
                }
                observeMetadata(name, metadata, stream.getLatestMetadata());
            }
            observeMetadata(name, metadata, stream.getLatestMetadata());
            Schema memory = stream.getRoot().getSchema();
            encoded = containsDictionary(memory.getFields());
            dictionaries = dictionaries(memory.getFields(), stream.getDictionaryProvider());
            Set<Long> ids = new HashSet<>();
            Schema messageSchema = new Schema(memory.getFields().stream().map(field -> DictionaryUtility.toMessageFormat(
                    field, stream.getDictionaryProvider(), ids)).toList(), memory.getCustomMetadata());
            answer = new Answer(messageSchema, rows, batches, count, checksum, nulls, metadata, dictionaries, encoded);
            save(output.resolve("transcripts").resolve(name + "-answer.json"), evidence(answer));
            require(info.getSchema().equals(messageSchema), "FlightInfo and actual stream schema differ: " + name);
        }
        return answer;
    }

    /**
     * Copies one metadata observation without assuming a timing footer or normalizing its opaque bytes.
     *
     * @param name transcript name
     * @param observations observed snapshots
     * @param metadata borrowed metadata
     * @throws Exception on an evidence-write failure
     */
    private void observeMetadata(String name, List<Map<String, Object>> observations, ArrowBuf metadata)
            throws Exception {
        if (metadata == null || metadata.readableBytes() == 0) {
            return;
        }
        require(metadata.readableBytes() <= 4L * 1024 * 1024, "Excessive application metadata");
        byte[] bytes = new byte[(int) metadata.readableBytes()];
        metadata.getBytes(metadata.readerIndex(), bytes);
        String file = name + "-" + observations.size() + ".bin";
        Files.write(output.resolve("metadata").resolve(file), bytes, StandardOpenOption.CREATE_NEW);
        observations.add(map("file", file, "bytes", bytes.length, "sha256", digest(bytes),
                "scope", "borrowed application-metadata observation; may repeat the latest value"));
    }

    /**
     * Reads one logical row using the transported dictionary provider.
     *
     * @param root current Arrow batch
     * @param index row index
     * @param provider received dictionaries
     * @return immutable-independent logical values
     */
    private static List<Object> row(VectorSchemaRoot root, int index, DictionaryProvider provider) {
        List<Object> values = new ArrayList<>();
        for (FieldVector vector : root.getFieldVectors()) {
            values.add(value(vector.getField(), vector.getObject(index), provider));
        }
        return values;
    }

    /**
     * Resolves dictionary indexes and nested collections without accessing released Arrow buffers.
     *
     * @param field field metadata
     * @param raw current value
     * @param provider received dictionaries
     * @return independent logical value
     */
    private static Object value(Field field, Object raw, DictionaryProvider provider) {
        if (raw == null) {
            return null;
        }
        if (field.getDictionary() != null) {
            Dictionary dictionary = provider.lookup(field.getDictionary().getId());
            require(dictionary != null && raw instanceof Number, "Missing dictionary/index for " + field.getName());
            int index = ((Number) raw).intValue();
            require(index >= 0 && index < dictionary.getVector().getValueCount(), "Dictionary index is out of range");
            return plain(dictionary.getVector().getObject(index));
        }
        if (raw instanceof List<?> list) {
            require(field.getChildren().size() == 1, "Unexpected nested list schema");
            List<Object> result = new ArrayList<>();
            for (Object item : list) {
                result.add(value(field.getChildren().get(0), item, provider));
            }
            return result;
        }
        return plain(raw);
    }

    /**
     * Copies the scalar forms used by fixed literal oracles.
     *
     * @param raw current Arrow value
     * @return independent canonical scalar
     */
    private static Object plain(Object raw) {
        if (raw == null || raw instanceof Boolean) {
            return raw;
        }
        if (raw instanceof byte[] bytes) {
            return "hex:" + HexFormat.of().formatHex(bytes);
        }
        if (raw instanceof BigDecimal decimal) {
            return decimal.toPlainString();
        }
        if (raw instanceof BigInteger integer) {
            return integer.toString();
        }
        if (raw instanceof Number number) {
            return number.longValue();
        }
        if (raw instanceof Text || raw instanceof CharSequence || raw instanceof java.time.temporal.TemporalAccessor) {
            return raw.toString();
        }
        throw new AssertionError("Unexpected fixed-oracle value type: " + raw.getClass().getName());
    }

    /**
     * Captures every transported dictionary domain once.
     *
     * @param fields current fields
     * @param provider received provider
     * @return independent dictionary observations
     */
    private static List<Map<String, Object>> dictionaries(List<Field> fields, DictionaryProvider provider) {
        List<Map<String, Object>> result = new ArrayList<>();
        Set<Long> ids = new HashSet<>();
        collectDictionaries(fields, provider, ids, result);
        return result;
    }

    /**
     * Visits dictionary metadata recursively.
     *
     * @param fields fields to inspect
     * @param provider received provider
     * @param ids already captured ids
     * @param result captured dictionaries
     */
    private static void collectDictionaries(List<Field> fields, DictionaryProvider provider, Set<Long> ids,
            List<Map<String, Object>> result) {
        for (Field field : fields) {
            if (field.getDictionary() != null && ids.add(field.getDictionary().getId())) {
                Dictionary dictionary = provider.lookup(field.getDictionary().getId());
                require(dictionary != null, "Transported dictionary is missing even for empty data");
                List<Object> values = new ArrayList<>();
                for (int index = 0; index < dictionary.getVector().getValueCount(); index++) {
                    values.add(plain(dictionary.getVector().getObject(index)));
                }
                result.add(map("id", field.getDictionary().getId(), "values", values,
                        "value_type", dictionary.getVector().getField().getType().toString(),
                        "value_count", dictionary.getVector().getValueCount(),
                        "value_schema", dictionary.getVector().getField().toString()));
            }
            collectDictionaries(field.getChildren(), provider, ids, result);
        }
    }

    /**
     * Finds dictionary encodings recursively.
     *
     * @param fields fields to inspect
     * @return whether any dictionary remains
     */
    private static boolean containsDictionary(List<Field> fields) {
        return fields.stream().anyMatch(field -> field.getDictionary() != null
                || containsDictionary(field.getChildren()));
    }

    /**
     * Preserves one case result or its failure before returning to the caller.
     *
     * @param name fixed case name
     * @param action checked case
     * @throws Exception on a case failure
     */
    private void check(String name, CheckedCase action) throws Exception {
        Map<String, Object> result = map("name", name, "ok", false);
        long before = allocator.getAllocatedMemory();
        Throwable failed = null;
        try {
            result.putAll(action.run());
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (allocator.getAllocatedMemory() != before && System.nanoTime() < deadline) {
                Thread.sleep(10);
            }
            require(allocator.getAllocatedMemory() == before, "Case retained client allocator bytes: " + name);
            result.put("allocator_after", allocator.getAllocatedMemory());
            result.put("ok", true);
        } catch (Exception | Error failure) {
            failed = failure;
            result.put("error", failure(failure));
            result.put("allocator_after", allocator.getAllocatedMemory());
        }
        cases.add(result);
        try {
            save(output.resolve("cases").resolve(name + ".json"), result);
        } catch (Exception | Error failure) {
            failed = retain(failed, failure);
        }
        rethrow(failed);
    }

    /**
     * Constructs complete-result request options and the explicit decoded representation when requested.
     *
     * @param decode whether dictionaries are decoded
     * @return literal options
     */
    private static CallOption[] options(boolean decode) {
        FlightCallHeaders headers = new FlightCallHeaders();
        headers.insert("x-flight-result-mode", "complete");
        if (decode) {
            headers.insert("x-flight-dictionary-mode", "decoded");
        }
        return new CallOption[] {new HeaderCallOption(headers), CallOptions.timeout(30, java.util.concurrent.TimeUnit.SECONDS)};
    }

    /**
     * Builds the only permitted server classpath from regular explicit paths.
     *
     * @param plan launch plan
     * @param serverJar selected package
     * @return validated classpath entries
     * @throws Exception on an invalid classpath
     */
    private static List<String> serverClasspath(JsonNode plan, Path serverJar) throws Exception {
        JsonNode entries = plan.get("server_classpath_entries");
        require(entries != null && entries.isArray() && entries.size() > 1, "Missing explicit package/libs classpath");
        List<String> result = new ArrayList<>();
        for (JsonNode entry : entries) {
            require(entry.isTextual() && !entry.asText().contains("*"), "Nonliteral classpath entry");
            Path path = regular(Path.of(entry.asText()));
            require(path.getFileName().toString().endsWith(".jar"), "Non-JAR server classpath entry");
            require(!result.contains(path.toString()), "Duplicate server classpath entry");
            result.add(path.toString());
        }
        require(result.get(0).equals(serverJar.toString()), "Selected shaded package is not first");
        List<String> libs = result.subList(1, result.size());
        require(libs.equals(libs.stream().sorted().toList()), "Provided libraries are not sorted");
        Path parent = Path.of(libs.get(0)).getParent();
        require(parent.equals(serverJar.getParent().resolve("libs")), "Provided libraries are not beside the selected package");
        require(libs.stream().allMatch(item -> Path.of(item).getParent().equals(parent)), "Mixed provided-lib directories");
        try (var files = Files.list(parent)) {
            List<String> actual = files.filter(path -> path.getFileName().toString().endsWith(".jar"))
                    .map(path -> path.toAbsolutePath().normalize().toString()).sorted().toList();
            require(actual.equals(libs), "Provided-lib inventory omits or adds JARs");
        }
        return result;
    }

    /**
     * Builds a bounded single-node command without injecting the client or test classes.
     *
     * @param classpath exact package and provided libs
     * @param data fixed data directory
     * @param port Flight port
     * @param hazelcastPort owned one-node cluster port
     * @param zeroCopy write mode
     * @param classLog child class-load log
     * @return literal process arguments
     */
    private List<String> serverCommand(List<String> classpath, Path data, int port, int hazelcastPort,
            boolean zeroCopy, Path classLog) {
        return List.of(Path.of(System.getProperty("java.home"), "bin/java").toString(),
                "-Xmx768m", "-XX:MaxDirectMemorySize=1g", "-Duser.home=/tmp",
                "--add-opens=java.base/java.lang=ALL-UNNAMED", "--add-opens=java.base/java.nio=ALL-UNNAMED",
                "--add-opens=java.base/java.util=ALL-UNNAMED", "--add-opens=java.base/sun.nio.ch=ALL-UNNAMED",
                "-Dio.netty.tryReflectionSetAccessible=true", "-Dhazelcast.phone.home.enabled=false",
                "-Darrowflight.metrics.enabled=false", "-DresultMode=complete", "-DresourceProfile=balanced",
                "-DbatchSize=1024", "-DduckDbThreads=1", "-DflightZeroCopyWrites=" + zeroCopy,
                "-DduckDbTempDirectory=" + output.resolve("server-tmp"),
                "-Xlog:class+load=info:file=" + classLog + ":time,uptime,level,tags",
                "-Xlog:gc*:file=" + output.resolve("server-gc.log") + ":time,uptime,level,tags",
                "-cp", String.join(File.pathSeparator, classpath), MAIN,
                "--data-dir", data.toString(), "--localhost", "127.0.0.1", "--hosts", "127.0.0.1:" + hazelcastPort,
                "--port", Integer.toString(port), "--hazelcast-port", Integer.toString(hazelcastPort),
                "--metrics-enabled", "false");
    }

    /**
     * Waits for this process's known startup marker under a fixed deadline.
     *
     * @param server owned child
     * @param log child log
     * @throws Exception on early exit, interruption or timeout
     */
    private static void waitStarted(Process server, Path log) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(90);
        while (System.nanoTime() < deadline) {
            require(server.isAlive(), "Owned server exited during startup");
            if (Files.exists(log) && Files.readString(log).contains(STARTED)) {
                return;
            }
            Thread.sleep(100);
        }
        throw new AssertionError("Owned server did not announce startup before deadline");
    }

    /**
     * Requests graceful termination of only this owned Process and preserves forced cleanup as failure evidence.
     *
     * @param server owned process
     * @param log child log
     * @return complete termination observations
     * @throws Exception on evidence-read failure
     */
    private static Map<String, Object> stop(Process server, Path log) throws Exception {
        boolean alive = server.isAlive();
        boolean interrupted = Thread.interrupted();
        boolean forced = false;
        try {
            if (alive) {
                server.destroy();
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
                while (server.isAlive() && System.nanoTime() < deadline) {
                    try {
                        server.waitFor(100, java.util.concurrent.TimeUnit.MILLISECONDS);
                    } catch (InterruptedException signal) {
                        interrupted = true;
                    }
                }
                if (server.isAlive()) {
                    forced = true;
                    server.destroyForcibly();
                    long forcedDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
                    while (server.isAlive() && System.nanoTime() < forcedDeadline) {
                        try {
                            server.waitFor(100, java.util.concurrent.TimeUnit.MILLISECONDS);
                        } catch (InterruptedException signal) {
                            interrupted = true;
                        }
                    }
                }
            }
            String text = Files.exists(log) ? Files.readString(log) : "";
            boolean leak = text.contains("Memory was leaked") || text.contains("closed with outstanding buffers")
                    || text.contains("Allocator[ROOT] closed with outstanding");
            return map("requested_termination", alive, "unrequested_exit", !alive, "forced", forced,
                    "exit_code", server.isAlive() ? null : server.exitValue(), "alive_after_cleanup", server.isAlive(),
                    "shutdown_hook_completed", text.contains(STOPPED) && !leak, "allocator_leak_log_observed", leak,
                    "interrupt_preserved", interrupted, "termination_scope", "exact owned Process.destroy SIGTERM");
        } finally {
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /**
     * Reads actual mapped ELF files from the exact live process before termination.
     *
     * @param pid owned process id
     * @param destination full maps evidence
     * @param expected optional role hashes
     * @return per-role observed native identities
     * @throws Exception on unavailable required evidence or a hash mismatch
     */
    private static Map<String, Object> nativeMappings(long pid, Path destination, JsonNode expected) throws Exception {
        require(expected == null || expected.isObject(), "Expected native role hashes must be an object");
        String maps = Files.readString(Path.of("/proc", Long.toString(pid), "maps"));
        Files.writeString(destination, maps, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        Map<String, Set<String>> paths = new LinkedHashMap<>();
        for (String role : List.of("duckdb", "libstdcxx", "libc", "libm", "libgcc", "libpthread", "libdl", "loader")) {
            paths.put(role, new HashSet<>());
        }
        for (String line : maps.lines().toList()) {
            String[] parts = line.split("\\s+", 6);
            if (parts.length != 6 || !parts[5].startsWith("/")) {
                continue;
            }
            String name = parts[5];
            String role = name.contains("/libduckdb_java") ? "duckdb"
                    : name.contains("/libstdc++.so") ? "libstdcxx"
                    : name.contains("/libc.so") ? "libc" : name.contains("/libm.so") ? "libm"
                    : name.contains("/libgcc_s.so") ? "libgcc" : name.contains("/libpthread.so") ? "libpthread"
                    : name.contains("/libdl.so") ? "libdl" : name.contains("/ld-linux") ? "loader" : null;
            if (role != null) {
                paths.get(role).add(name);
            }
        }
        Map<String, Object> result = map("pid", pid, "maps_sha256", digest(maps.getBytes(StandardCharsets.UTF_8)),
                "scope", "Actual owned live process mappings; absent optional ELF roles are explicit");
        Map<String, Object> roles = new LinkedHashMap<>();
        for (var entry : paths.entrySet()) {
            String role = entry.getKey();
            Set<String> names = entry.getValue();
            if (names.isEmpty()) {
                require(!Set.of("duckdb", "libstdcxx").contains(role), "Required mapped role is unavailable: " + role);
                roles.put(role, map("status", "unmapped"));
                continue;
            }
            require(names.size() == 1, "Ambiguous mapped role: " + role);
            String name = names.iterator().next();
            require(!name.endsWith(" (deleted)"), "Mapped native file was deleted before observation: " + role);
            Path file = Path.of(name).toRealPath();
            require(Files.isRegularFile(file) && Files.isReadable(file), "Mapped native file is unreadable: " + role);
            try (InputStream input = Files.newInputStream(file)) {
                require(Arrays.equals(input.readNBytes(4), new byte[] {0x7f, 'E', 'L', 'F'}), "Mapped file is not ELF");
            }
            String hash = digest(file);
            if (expected != null && expected.has(role)) {
                require(expected.get(role).isTextual() && expected.get(role).asText().equals(hash),
                        "Mapped native role hash differs: " + role);
            }
            roles.put(role, map("status", "mapped", "path", file.toString(), "sha256", hash,
                    "bytes", Files.size(file)));
        }
        result.put("roles", roles);
        return result;
    }

    /**
     * Checks unchanged deterministic input files on every launch.
     *
     * @param data dataset directory
     * @param expected expected manifest hash
     * @return manifest hash
     * @throws Exception on an input mismatch
     */
    private static String verifyData(Path data, String expected) throws Exception {
        Path file = regular(data.resolve("data-manifest.json"));
        require(expected.matches("[a-f0-9]{64}") && digest(file).equals(expected), "Dataset manifest differs");
        JsonNode manifest = JSON.readTree(file.toFile());
        require(manifest.path("rows").asLong() == ROWS && manifest.path("id_sum").asLong() == SUM
                && manifest.path("nulls").asLong() == NULLS && manifest.path("files").size() == 1,
                "Dataset literal oracle differs");
        JsonNode entry = manifest.get("files").get(0);
        require("proof/events/part-0.parquet".equals(entry.path("relative_path").asText()), "Unexpected dataset path");
        Path parquet = regular(data.resolve("proof/events/part-0.parquet"));
        require(Files.size(parquet) == entry.path("bytes").asLong()
                && digest(parquet).equals(entry.path("sha256").asText()), "Parquet bytes changed");
        return expected;
    }

    /**
     * Records unique original client code providers without injecting target classes.
     *
     * @return selected provider identities
     * @throws Exception on a duplicate or unavailable provider
     */
    private static Map<String, Object> clientProviders() throws Exception {
        Map<String, Object> result = new LinkedHashMap<>();
        for (Class<?> type : List.of(ArrowMessage.class, CodedOutputStream.class, MessageFramer.class,
                ByteBuf.class, FlightSqlClient.class)) {
            result.put(type.getName(), provider(type));
        }
        result.put("io.grpc.netty.NettyWritableBuffer", resourceProvider("io.grpc.netty.NettyWritableBuffer"));
        return result;
    }

    /**
     * Binds a directly referenced loaded class to its only JAR resource.
     *
     * @param type actual class
     * @return provider identity
     * @throws Exception on a resource or code-source mismatch
     */
    private static Map<String, Object> provider(Class<?> type) throws Exception {
        Map<String, Object> result = resourceProvider(type.getName());
        Path actual = regular(Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI()));
        require(actual.toString().equals(result.get("jar_path")), "CodeSource differs from unique class resource");
        result.put("direct_class_reference", true);
        return result;
    }

    /**
     * Hashes one unique class resource while leaving actual class-load attestation to the JVM log.
     *
     * @param name binary class name
     * @return resource and JAR identities
     * @throws Exception on a duplicate or non-JAR provider
     */
    private static Map<String, Object> resourceProvider(String name) throws Exception {
        String entry = name.replace('.', '/') + ".class";
        Enumeration<URL> resources = PrefixPackagedClient.class.getClassLoader().getResources(entry);
        List<URL> values = Collections.list(resources);
        require(values.size() == 1 && "jar".equals(values.get(0).getProtocol()), "Missing/duplicate client class " + name);
        JarURLConnection connection = (JarURLConnection) values.get(0).openConnection();
        connection.setUseCaches(false);
        Path jar = regular(Path.of(connection.getJarFileURL().toURI()));
        return map("class", name, "resource_count", 1, "jar_path", jar.toString(), "jar_sha256", digest(jar),
                "class_sha256", jarClass(jar, entry), "provider", jar.toUri().toString(),
                "actual_class_load_log_required", true);
    }

    /**
     * Hashes exactly one bounded class entry.
     *
     * @param jar selected JAR
     * @param entry class entry
     * @return class digest
     * @throws Exception on missing or excessive class bytes
     */
    private static String jarClass(Path jar, String entry) throws Exception {
        try (JarFile file = new JarFile(jar.toFile())) {
            var value = file.getJarEntry(entry);
            require(value != null && value.getSize() > 0 && value.getSize() <= 2 * 1024 * 1024, "Missing/excessive class");
            try (InputStream input = file.getInputStream(value)) {
                return digest(input);
            }
        }
    }

    /**
     * Reserves an unused loopback port until immediately before child creation.
     *
     * @return available port
     * @throws IOException on socket failure
     */
    private static int freePort() throws IOException {
        try (ServerSocket socket = new ServerSocket(0, 0, InetAddress.getLoopbackAddress())) {
            return socket.getLocalPort();
        }
    }

    /**
     * Rejects symbolic ancestors of an owned path.
     *
     * @param path path to inspect
     */
    private static void rejectLinks(Path path) {
        for (Path current = path; current != null; current = current.getParent()) {
            require(!Files.isSymbolicLink(current), "Linked fixture path is refused");
        }
    }

    /**
     * Validates an existing regular file without symbolic ancestors.
     *
     * @param path input file
     * @return canonical file
     * @throws IOException on an unavailable path
     */
    private static Path regular(Path path) throws IOException {
        Path absolute = path.toAbsolutePath().normalize();
        rejectLinks(absolute);
        require(Files.isRegularFile(absolute), "Required regular file is unavailable: " + absolute);
        return absolute.toRealPath();
    }

    /**
     * Reads one required nonempty string.
     *
     * @param node literal plan
     * @param field field name
     * @return string value
     */
    private static String string(JsonNode node, String field) {
        require(node.path(field).isTextual() && !node.get(field).asText().isBlank(), "Missing plan field " + field);
        String value = node.get(field).asText();
        require(value.chars().noneMatch(character -> character < 32), "Control character in plan field " + field);
        return value;
    }

    /**
     * Reads one lowercase SHA-256 string.
     *
     * @param node literal plan
     * @param field field name
     * @return hash value
     */
    private static String hash(JsonNode node, String field) {
        String value = string(node, field);
        require(value.matches("[a-f0-9]{64}"), "Invalid plan hash " + field);
        return value;
    }

    /**
     * Quotes one task-owned path for a literal DuckDB string.
     *
     * @param value path text
     * @return escaped SQL text
     */
    private static String quote(String value) {
        return value.replace("'", "''");
    }

    /**
     * Hashes a regular file without retaining its bytes in memory.
     *
     * @param path file to read
     * @return lowercase digest
     * @throws Exception on a read or digest failure
     */
    private static String digest(Path path) throws Exception {
        try (InputStream input = Files.newInputStream(path)) {
            return digest(input);
        }
    }

    /**
     * Hashes one input stream.
     *
     * @param input borrowed stream
     * @return lowercase digest
     * @throws Exception on a read or digest failure
     */
    private static String digest(InputStream input) throws Exception {
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[65536];
        int count;
        while ((count = input.read(buffer)) != -1) {
            hash.update(buffer, 0, count);
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /**
     * Hashes independent bytes.
     *
     * @param bytes input bytes
     * @return lowercase digest
     * @throws Exception on a digest failure
     */
    private static String digest(byte[] bytes) throws Exception {
        return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
    }

    /**
     * Preserves one JSON evidence file exclusively.
     *
     * @param path output file
     * @param value evidence value
     * @throws IOException on an output failure
     */
    private static void save(Path path, Object value) throws IOException {
        Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }

    /**
     * Builds a nullable insertion-ordered evidence object.
     *
     * @param values alternating string keys and values
     * @return evidence object
     */
    private static Map<String, Object> map(Object... values) {
        require(values.length % 2 == 0, "Odd evidence map arity");
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < values.length; index += 2) {
            require(values[index] instanceof String && !result.containsKey(values[index]), "Invalid/duplicate evidence key");
            result.put((String) values[index], values[index + 1]);
        }
        return result;
    }

    /**
     * Describes a consumed answer without retaining borrowed buffers.
     *
     * @param answer consumed answer
     * @return evidence object
     */
    private static Map<String, Object> evidence(Answer answer) {
        return map("schema", answer.schema().toJson(), "rows", answer.rows(), "row_count", answer.rowCount(),
                "batches", answer.batches(), "first_column_sum", answer.checksum(), "nulls", answer.nulls(),
                "metadata_observations", answer.metadata(), "dictionaries", answer.dictionaries(),
                "encoded", answer.encoded());
    }

    /**
     * Preserves full error and suppressed-error diagnostics.
     *
     * @param error observed failure
     * @return structured diagnostics
     */
    private static Map<String, Object> failure(Throwable error) {
        StringWriter stack = new StringWriter();
        error.printStackTrace(new PrintWriter(stack));
        return map("type", error.getClass().getName(), "message", error.getMessage(), "stack", stack.toString());
    }

    /**
     * Keeps the first failure and every distinct later cleanup failure.
     *
     * @param first earlier failure
     * @param next additional failure
     * @return retained failure
     */
    private static Throwable retain(Throwable first, Throwable next) {
        if (first == null) {
            return next;
        }
        if (first != next) {
            first.addSuppressed(next);
        }
        return first;
    }

    /**
     * Propagates an observed failure after evidence and cleanup complete.
     *
     * @param error observed failure or null
     * @throws Exception when a checked failure was observed
     */
    private static void rethrow(Throwable error) throws Exception {
        if (error instanceof Exception exception) {
            throw exception;
        }
        if (error instanceof Error failure) {
            throw failure;
        }
    }

    /**
     * Requires one concrete correctness invariant.
     *
     * @param condition invariant result
     * @param message failure detail
     */
    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Holds independent values and metadata after the stream closes.
     *
     * @param schema logical message schema
     * @param rows small-answer values
     * @param batches nonempty batches
     * @param rowCount number of consumed rows
     * @param checksum sum of numeric first-column values
     * @param nulls number of null scalar values
     * @param metadata application-metadata snapshots
     * @param dictionaries transported dictionary domains
     * @param encoded whether actual stream fields contained dictionary encoding
     */
    private record Answer(Schema schema, List<List<Object>> rows, int batches, long rowCount, long checksum,
            long nulls, List<Map<String, Object>> metadata, List<Map<String, Object>> dictionaries, boolean encoded) {
    }

    /** Performs one named checked case. */
    @FunctionalInterface
    private interface CheckedCase {
        /**
         * Runs the case.
         *
         * @return independent observations
         * @throws Exception on a case failure
         */
        Map<String, Object> run() throws Exception;
    }

    /** Checks one independent expected row. */
    @FunctionalInterface
    private interface RowOracle {
        /**
         * Checks an ordered row.
         *
         * @param index zero-based row index
         * @param values logical values
         * @throws Exception on a mismatch
         */
        void check(long index, List<Object> values) throws Exception;
    }
}
