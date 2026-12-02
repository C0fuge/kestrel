package org.apache.arrow.flight;

import com.fasterxml.jackson.databind.JsonNode;
import com.fasterxml.jackson.databind.ObjectMapper;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.sql.DriverManager;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicLong;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.FloatingPointPrecision;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.util.Text;

/** Executes the fixed external mixed workload while retaining complete raw observations. */
final class PrefixPairedLoad {
    private static final ObjectMapper JSON = new ObjectMapper();
    private static final long ROWS = 400000;
    private static volatile ActivePhase active;
    private static final String HEADER = "phase,measured,clients,client,sequence,kind,key,start_ns,end_ns,elapsed_ns,"
            + "prepare_ns,info_ns,first_batch_ns,read_ns,close_ns,rows,first,checksum,expected_checksum,bytes,batches,ok,error\n";

    /** Prevents construction of this static workload helper. */
    private PrefixPairedLoad() { }

    /**
     * Copies the proved correctness table and generates the exact existing screening table once.
     * @param plan literal generation plan
     * @param output exclusive generator evidence directory
     * @return the generated table manifest
     * @throws Exception on path, data or oracle failure
     */
    static Map<String, Object> generate(JsonNode plan, Path output) throws Exception {
        Path data = Path.of(plan.path("data_dir").asText()).toAbsolutePath().normalize();
        Path prior = Path.of(plan.path("correctness_data_dir").asText()).toAbsolutePath().normalize();
        require(Files.isDirectory(data) && !Files.isSymbolicLink(data), "Missing ordinary screen data mount");
        try (var files = Files.list(data)) {
            require(files.findAny().isEmpty(), "Screen data mount must be empty");
        }
        JsonNode proof = JSON.readTree(prior.resolve("data-manifest.json").toFile());
        require(proof.path("rows").asLong() == 131073 && proof.path("id_sum").asLong() == 8590000128L
                && proof.path("nulls").asLong() == 7711 && proof.path("files").size() == 1,
                "Prior correctness dataset oracle differs");
        Path proofFile = prior.resolve("proof/events/part-0.parquet");
        require(!Files.isSymbolicLink(proofFile) && digest(proofFile).equals(proof.get("files").get(0).path("sha256").asText()),
                "Prior correctness data differs");
        Files.createDirectories(data.resolve("proof/events"));
        Files.copy(proofFile, data.resolve("proof/events/part-0.parquet"));
        Files.copy(prior.resolve("data-manifest.json"), data.resolve("data-manifest.json"));
        Path table = Files.createDirectories(data.resolve("s/orders"));
        List<String> sql = new ArrayList<>();
        List<Map<String, Object>> files = new ArrayList<>();
        Map<String, Object> versions = new LinkedHashMap<>();
        try (var connection = DriverManager.getConnection("jdbc:duckdb:"); var statement = connection.createStatement()) {
            statement.execute("SET threads=1");
            try (var result = statement.executeQuery("SELECT version()")) {
                require(result.next() && "v1.5.6".equals(result.getString(1)), "Unexpected dataset driver version");
                versions.put("duckdb", result.getString(1));
            }
            versions.put("jdbc_driver", connection.getMetaData().getDriverVersion());
            versions.put("java_runtime", System.getProperty("java.runtime.version"));
            for (int part = 0; part < 4; part++) {
                Path parquet = table.resolve("part-" + part + ".parquet");
                String command = "COPY (SELECT i AS o_orderkey, i % 1000 AS o_custkey, (i * 7 % 100000) / 10.0"
                        + " AS o_totalprice, 'comment ' || i AS o_comment FROM range(" + (part * ROWS / 4)
                        + ", " + ((part + 1) * ROWS / 4) + ") t(i)) TO '" + quote(parquet.toString())
                        + "' (FORMAT parquet, ROW_GROUP_SIZE 25000)";
                statement.execute(command);
                sql.add(command);
                files.add(map("relative_path", "s/orders/part-" + part + ".parquet",
                        "bytes", Files.size(parquet), "sha256", digest(parquet)));
            }
            String check = "SELECT count(*),sum(o_orderkey),sum(o_custkey),count(*)-count(o_totalprice)"
                    + " FROM read_parquet('" + quote(table.toString()) + "/*.parquet')";
            sql.add(check);
            try (var result = statement.executeQuery(check)) {
                require(result.next() && result.getLong(1) == ROWS && result.getLong(2) == 79999800000L
                        && result.getLong(3) == 199800000L && result.getLong(4) == 0 && !result.next(),
                        "Generated screening table literal oracle differs");
            }
        }
        Map<String, Object> manifest = map("schema_version", 1, "screen_table", "s.orders", "rows", ROWS,
                "files", files, "versions", versions, "generation_sql", sql,
                "correctness_table", map("name", "proof.events", "rows", 131073,
                        "manifest_sha256", digest(data.resolve("data-manifest.json"))),
                "scope", "400000 screening rows plus separate unchanged 131073-row correctness table");
        save(data.resolve("screen-manifest.json"), manifest);
        Files.writeString(output.resolve("generation.sql"), String.join(";\n", sql) + ";\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
        save(output.resolve("summary.json"), map("ok", true, "mode", "generate-screen", "benchmark_run", false,
                "screen_manifest_sha256", digest(data.resolve("screen-manifest.json")), "manifest", manifest));
        return manifest;
    }

    /**
     * Measures the first literal query before correctness cases and warmup.
     * @param client unchanged external client
     * @param options complete-answer headers
     * @return independently checked startup-query observations
     * @throws Exception on any RPC or answer failure
     */
    static Map<String, Object> firstQuery(FlightSqlClient client, CallOption[] options) throws Exception {
        long start = System.nanoTime();
        long rows = 0;
        FlightInfo info = client.execute("SELECT 1::BIGINT AS answer", options);
        for (FlightEndpoint endpoint : info.getEndpoints()) {
            try (FlightStream stream = client.getStream(endpoint.getTicket(), options)) {
                while (stream.next()) {
                    var root = stream.getRoot();
                    for (int row = 0; row < root.getRowCount(); row++) {
                        require(Long.valueOf(1).equals(root.getVector(0).getObject(row)), "First literal answer differs");
                        rows++;
                    }
                }
            }
        }
        require(rows == 1, "First literal row count differs");
        return map("ok", true, "sql", "SELECT 1::BIGINT AS answer", "elapsed_ns", System.nanoTime() - start,
                "start_ns", start, "scope", "First execute and fully drained DoGet, before fixed cases and warmup");
    }

    /**
     * Executes all six bounded phases and preserves every admitted sample even on failure.
     * @param client unchanged external client
     * @param options complete-answer headers
     * @param server exact owned child
     * @param allocator client Arrow allocator
     * @param output exclusive trial output
     * @param data shared immutable data directory
     * @param settings literal fixed profile
     * @return screening result
     * @throws Exception on profile, oracle, runtime or evidence failure
     */
    static Map<String, Object> run(FlightSqlClient client, CallOption[] options, Process server,
            RootAllocator allocator, Path output, Path data, JsonNode settings) throws Exception {
        require(settings.path("clients").toString().equals("[1,8,32]")
                && settings.path("warmup_seconds").asInt() == 20 && settings.path("seconds").asInt() == 15
                && settings.path("heavy_every").asInt() == 4, "Screen profile differs from fixed plan");
        verifyScreenData(data);
        oracleRegression(output);
        List<Map<String, Object>> phases = new ArrayList<>();
        Thread hook = new Thread(() -> {
            ActivePhase phase = active;
            if (phase != null) {
                try {
                    long[] retained = writeBuffers(output.resolve("interrupted-samples-" + phase.label() + ".csv"),
                            phase.buffers(), phase.deadline().get());
                    save(output.resolve("interrupted-screen.json"), map("phase", phase.label(), "samples", retained,
                            "epoch_ns", PrefixProcessMetrics.epochNs(), "work_restarted", false,
                            "scope", "Complete atomic rows available when client shutdown was requested"));
                } catch (Exception ignored) {
                    // Previously flushed phase and resource files remain in owned raw.
                }
            }
        }, "screen-buffer-retention");
        Runtime.getRuntime().addShutdownHook(hook);
        Throwable failed = null;
        Map<String, Object> result = new LinkedHashMap<>();
        try (PrefixProcessMetrics metrics = new PrefixProcessMetrics(server, allocator, output)) {
            diagnostic(output, server.pid(), "server-nmt-before", "VM.native_memory", "summary");
            diagnostic(output, ProcessHandle.current().pid(), "client-nmt-before", "VM.native_memory", "summary");
            for (int clients : new int[] {1, 8, 32}) {
                step(client, options, metrics, output, clients, 20, false, phases);
                step(client, options, metrics, output, clients, 15, true, phases);
            }
            verifyScreenData(data);
        } catch (Exception | Error failure) {
            failed = failure;
            throw failure;
        } finally {
            try {
                Runtime.getRuntime().removeShutdownHook(hook);
            } catch (IllegalStateException shuttingDown) {
                // The already registered hook preserves the in-flight buffers.
            }
            diagnostic(output, server.pid(), "server-nmt-after", "VM.native_memory", "summary");
            diagnostic(output, ProcessHandle.current().pid(), "client-nmt-after", "VM.native_memory", "summary");
            diagnostic(output, server.pid(), "server-jfr-final", "JFR.dump", "name=screen",
                    "filename=" + output.resolve("server-final.jfr"));
            save(output.resolve("phases.json"), phases);
            result.putAll(map("ok", failed == null, "clients", List.of(1, 8, 32),
                    "warmup_seconds", 20, "seconds", 15, "heavy_every", 4, "workload_rows", ROWS,
                    "phases", phases, "latency_population", "All admitted and drained queries, including late completions",
                    "cpu_scope", "Separate process deltas span admission start through drain; client includes metric sampling",
                    "bytes_scope", "Logical Arrow vector buffers; kernel loopback counters retained separately",
                    "scan_throughput", "No physical scan MB/s attribution; raw process/cgroup IO retained",
                    "tpch", "not part of this bounded workload", "benchmark_run", true,
                    "samples", "samples-<phase>.csv",
                    "admitted", phases.stream().mapToLong(phase -> ((Number) phase.get("admitted")).longValue()).sum(),
                    "errors", phases.stream().mapToLong(phase -> ((Number) phase.get("errors")).longValue()).sum(),
                    "measured_admitted", phases.stream().filter(phase -> Boolean.TRUE.equals(phase.get("measured")))
                            .mapToLong(phase -> ((Number) phase.get("admitted")).longValue()).sum()));
            save(output.resolve("screen-summary.json"), result);
        }
        return result;
    }

    /**
     * Runs one admission window and drains outstanding queries under a separate deadline.
     * @param client external client
     * @param options complete-answer headers
     * @param metrics separate process counters
     * @param output trial output
     * @param clients concurrent workers
     * @param seconds admission duration
     * @param measured whether this phase is ranked
     * @param phases retained phase records
     * @throws Exception on query, timeout or evidence failure
     */
    private static void step(FlightSqlClient client, CallOption[] options, PrefixProcessMetrics metrics,
            Path output, int clients, int seconds, boolean measured, List<Map<String, Object>> phases) throws Exception {
        String label = (measured ? "measure-c" : "warmup-c") + clients;
        var pool = Executors.newFixedThreadPool(clients);
        CountDownLatch ready = new CountDownLatch(clients), go = new CountDownLatch(1);
        AtomicLong start = new AtomicLong(), deadline = new AtomicLong();
        List<StringBuilder> buffers = new ArrayList<>();
        active = new ActivePhase(label, buffers, deadline);
        List<Future<long[]>> futures = new ArrayList<>();
        Map<String, Object> cpuBefore = null, cpuAfter;
        long epoch = 0, drained = 0;
        long admitted = 0, inside = 0, late = 0, errors = 0;
        Throwable failed = null;
        try {
            for (int worker = 0; worker < clients; worker++) {
                int id = worker;
                StringBuilder buffer = new StringBuilder(HEADER);
                synchronized (buffers) {
                    buffers.add(buffer);
                }
                futures.add(pool.submit(() -> {
                    long total = 0, inWindow = 0, afterWindow = 0;
                    ready.countDown();
                    go.await();
                    for (int sequence = 0; ; sequence++) {
                        long begin = System.nanoTime();
                        if (begin >= deadline.get()) {
                            break;
                        }
                        long key = Math.floorMod(((long) id * 100003 + sequence) * 7919, ROWS);
                        Query query = query(sequence, id, key);
                        long[] values = new long[] {-1, -1, -1, -1, -1, -1, -1, -1, 0, 0};
                        String error = "";
                        Throwable problem = null;
                        try {
                            execute(client, options, query, begin, values);
                        } catch (Exception | Error failure) {
                            error = failure.getClass().getName();
                            problem = failure;
                        }
                        long end = System.nanoTime();
                        synchronized (buffer) {
                            buffer.append(label).append(',').append(measured ? 1 : 0).append(',').append(clients)
                                    .append(',').append(id).append(',').append(sequence).append(',').append(query.kind())
                                    .append(',').append(key).append(',').append(begin).append(',').append(end)
                                    .append(',').append(end - begin);
                            for (int index = 0; index < 8; index++) {
                                buffer.append(',').append(values[index]);
                            }
                            buffer.append(',').append(expectedChecksum(query)).append(',').append(values[8])
                                    .append(',').append(values[9]).append(',').append(problem == null ? 1 : 0)
                                    .append(',').append(error).append('\n');
                        }
                        total++;
                        if (end <= deadline.get()) {
                            inWindow++;
                        } else {
                            afterWindow++;
                        }
                        if (problem instanceof Exception exception) {
                            throw exception;
                        }
                        if (problem instanceof Error errorValue) {
                            throw errorValue;
                        }
                    }
                    return new long[] {total, inWindow, afterWindow};
                }));
            }
            require(ready.await(20, TimeUnit.SECONDS), "Load workers did not become ready");
            cpuBefore = metrics.cpu();
            epoch = PrefixProcessMetrics.epochNs();
            start.set(System.nanoTime());
            deadline.set(start.get() + seconds * 1_000_000_000L);
            go.countDown();
            for (Future<long[]> future : futures) {
                long[] count = future.get(Math.max(1, deadline.get() + TimeUnit.SECONDS.toNanos(30) - System.nanoTime()),
                        TimeUnit.NANOSECONDS);
                admitted += count[0];
                inside += count[1];
                late += count[2];
            }
        } catch (Exception | Error failure) {
            failed = failure;
            errors++;
            throw failure;
        } finally {
            try {
                go.countDown();
                pool.shutdownNow();
                boolean terminated;
                try {
                    terminated = pool.awaitTermination(30, TimeUnit.SECONDS);
                } catch (InterruptedException interrupted) {
                    Thread.currentThread().interrupt();
                    terminated = false;
                }
                drained = System.nanoTime();
                cpuAfter = metrics.cpu();
                long endEpoch = PrefixProcessMetrics.epochNs();
                long[] retained = writeBuffers(output.resolve("samples-" + label + ".csv"), buffers, deadline.get());
                admitted = retained[0];
                inside = retained[1];
                late = retained[2];
                errors = retained[3];
                Map<String, Object> phase = map("label", label, "measured", measured, "clients", clients,
                        "requested_seconds", seconds, "admission_start_ns", start.get(),
                        "admission_deadline_ns", deadline.get(), "drain_end_ns", drained,
                        "start_epoch_ns", epoch, "end_epoch_ns", endEpoch, "cpu_before", cpuBefore, "cpu_after", cpuAfter,
                        "admitted", admitted, "completed_in_window", inside, "completed_after_deadline", late,
                        "errors", errors, "failure_observed", failed != null, "workers_terminated", terminated,
                        "window_seconds", seconds, "drain_seconds", (drained - start.get()) / 1e9,
                        "ok", failed == null && terminated);
                phases.add(phase);
                save(output.resolve("phase-" + label + ".json"), phase);
                active = null;
                if (!terminated && failed == null) {
                    throw new IllegalStateException("Load workers did not terminate after bounded drain");
                }
            } catch (Exception | Error retentionFailure) {
                if (failed == null) {
                    throw retentionFailure;
                }
                failed.addSuppressed(retentionFailure);
            }
        }
    }

    /**
     * Executes one fully checked prepared request while retaining partial timing counters.
     * @param client original client
     * @param options complete headers
     * @param query deterministic query
     * @param start request start
     * @param values prepare/info/first/read/close/rows/first/checksum/bytes/batches
     * @throws Exception on RPC or oracle failure
     */
    private static void execute(FlightSqlClient client, CallOption[] options, Query query, long start, long[] values)
            throws Exception {
        long preparedAt = start, infoAt = start, readAt = start;
        FlightSqlClient.PreparedStatement prepared = null;
        try {
            prepared = client.prepare(query.sql(), options);
            preparedAt = System.nanoTime();
            values[0] = preparedAt - start;
            FlightInfo info = prepared.execute(options);
            infoAt = System.nanoTime();
            values[1] = infoAt - preparedAt;
            long rows = 0, first = -1, checksum = 1, bytes = 0, batches = 0;
            for (FlightEndpoint endpoint : info.getEndpoints()) {
                try (FlightStream stream = client.getStream(endpoint.getTicket(), options)) {
                    while (stream.next()) {
                        if (values[2] == -1) {
                            values[2] = System.nanoTime() - start;
                        }
                        VectorSchemaRoot root = stream.getRoot();
                        validateSchema(root, query.kind());
                        for (FieldVector vector : root.getFieldVectors()) {
                            bytes += vector.getBufferSize();
                        }
                        values[8] = bytes;
                        values[9] = batches + 1;
                        for (int row = 0; row < root.getRowCount(); row++) {
                            List<Object> actual = new ArrayList<>();
                            for (FieldVector vector : root.getFieldVectors()) {
                                Object value = vector.getObject(row);
                                actual.add(value instanceof Text ? value.toString() : value);
                                checksum = 31 * checksum + (value == null ? 0 : value.toString().hashCode());
                            }
                            if (rows == 0 && !actual.isEmpty() && actual.get(0) instanceof Number number) {
                                first = number.longValue();
                            }
                            rows++;
                            values[5] = rows;
                            values[6] = first;
                            values[7] = checksum;
                            values[8] = bytes;
                            values[9] = batches + 1;
                            checkTuple(query, actual);
                        }
                        batches++;
                    }
                }
            }
            readAt = System.nanoTime();
            values[3] = readAt - infoAt;
            values[5] = rows;
            values[6] = first;
            values[7] = checksum;
            values[8] = bytes;
            values[9] = batches;
            require(rows == 1 && first == query.expectedFirst() && checksum == expectedChecksum(query)
                    && batches > 0, "Independent count, first value or full checksum differs");
        } finally {
            if (prepared != null) {
                long closing = System.nanoTime();
                prepared.close(options);
                values[4] = System.nanoTime() - closing;
            }
        }
    }

    /**
     * Selects the exact phased legacy point/count/join workload.
     * @param sequence per-worker sequence
     * @param worker worker id
     * @param key stable key
     * @return exact legacy mixed query
     */
    private static Query query(int sequence, int worker, long key) {
        long slot = (long) sequence + worker;
        if (Math.floorMod(slot, 4) == 3) {
            long bound = Math.min(key, 5000);
            return new Query(2, key, "SELECT count(*) FROM s.orders a JOIN s.orders b"
                    + " ON a.o_custkey = b.o_custkey WHERE a.o_orderkey < " + bound, bound * (ROWS / 1000));
        }
        long smallSlot = slot - slot / 4;
        return (smallSlot & 1) == 0 ? new Query(0, key, "SELECT * FROM s.orders WHERE o_orderkey = " + key, key)
                : new Query(1, key, "SELECT count(*) FROM s.orders WHERE o_orderkey < " + key, key);
    }

    /**
     * Builds the full deterministic point-row oracle.
     * @param key existing key
     * @return every literal point value with the generated SQL types
     */
    private static List<Object> point(long key) {
        return List.of(key, key % 1000, (key * 7 % 100000) / 10.0, "comment " + key);
    }

    /**
     * Folds every expected scalar using the legacy signed-long string checksum.
     * @param query fixed query
     * @return independent signed-long legacy string hash
     */
    private static long expectedChecksum(Query query) {
        long checksum = 1;
        for (Object value : query.kind() == 0 ? point(query.key()) : List.of(query.expectedFirst())) {
            checksum = 31 * checksum + value.toString().hashCode();
        }
        return checksum;
    }

    /**
     * Checks every consumed scalar against its independent literal oracle.
     * @param query deterministic request
     * @param actual independently consumed response tuple
     */
    private static void checkTuple(Query query, List<Object> actual) {
        List<Object> expected = query.kind() == 0 ? point(query.key()) : List.of(query.expectedFirst());
        if (!actual.equals(expected)) {
            throw new AssertionError("Independent full response tuple differs; actual=" + actual + "; expected=" + expected);
        }
    }

    /**
     * Writes only complete atomic sample rows after the measured query drain.
     * @param path exclusive CSV path
     * @param buffers per-worker complete-row buffers
     * @param deadline admission deadline
     * @return admitted, in-window, late and failed sample counts
     * @throws Exception on malformed samples or evidence writes
     */
    private static long[] writeBuffers(Path path, List<StringBuilder> buffers, long deadline) throws Exception {
        long[] counts = new long[4];
        try (var writer = Files.newBufferedWriter(path, StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW)) {
            writer.write(HEADER);
            List<StringBuilder> snapshot;
            synchronized (buffers) {
                snapshot = List.copyOf(buffers);
            }
            for (StringBuilder buffer : snapshot) {
                String contents;
                synchronized (buffer) {
                    contents = buffer.toString().substring(HEADER.length());
                }
                writer.write(contents);
                for (String line : contents.split("\\n")) {
                    if (line.isEmpty()) {
                        continue;
                    }
                    String[] fields = line.split(",", -1);
                    require(fields.length == 23, "Incomplete retained sample row");
                    counts[0]++;
                    counts[Long.parseLong(fields[8]) <= deadline ? 1 : 2]++;
                    if (!"1".equals(fields[21])) {
                        counts[3]++;
                    }
                }
            }
        }
        return counts;
    }

    /**
     * Checks the physical scalar types before interpreting response values.
     * @param root actual batch
     * @param kind query kind
     */
    private static void validateSchema(VectorSchemaRoot root, int kind) {
        var fields = root.getSchema().getFields();
        require(fields.size() == (kind == 0 ? 4 : 1), "Screen field count differs");
        require(fields.get(0).getType().equals(new ArrowType.Int(64, true)), "Screen numeric type differs");
        if (kind == 0) {
            require(fields.stream().map(field -> field.getName()).toList()
                    .equals(List.of("o_orderkey", "o_custkey", "o_totalprice", "o_comment"))
                    && fields.get(1).getType().equals(new ArrowType.Int(64, true))
                    && fields.get(2).getType().equals(new ArrowType.FloatingPoint(FloatingPointPrecision.DOUBLE))
                    && fields.get(3).getType().equals(ArrowType.Utf8.INSTANCE), "Point field schema differs");
        }
    }

    /**
     * Exercises live tuple assertions with literal positive and corrupted examples.
     * @param output trial output
     * @throws Exception on a regression or evidence failure
     */
    private static void oracleRegression(Path output) throws Exception {
        require(point(399999).equals(List.of(399999L, 999L, 9999.3, "comment 399999")), "Point literal regression differs");
        require(query(3, 0, 1234).kind() == 2 && query(3, 0, 1234).expectedFirst() == 493600,
                "Heavy literal regression differs");
        require(query(1, 0, 99).kind() == 1 && query(1, 0, 99).expectedFirst() == 99,
                "Count literal regression differs");
        Query pointQuery = query(0, 0, 17);
        checkTuple(pointQuery, List.of(17L, 17L, 11.9, "comment 17"));
        List<List<Object>> invalid = List.of(List.of(18L, 17L, 11.9, "comment 17"),
                List.of(17L, 18L, 11.9, "comment 17"), List.of(17L, 17L, 12.0, "comment 17"),
                List.of(17L, 17L, 11.9, "wrong"), java.util.Arrays.asList(17L, 17L, null, "comment 17"),
                List.of(17L, 17L, "11.9", "comment 17"), List.of(17L, 17L, 11.9));
        for (List<Object> actual : invalid) {
            boolean refused = false;
            try {
                checkTuple(pointQuery, actual);
            } catch (AssertionError expected) {
                refused = true;
            }
            require(refused, "Live point oracle accepted an invalid literal example");
        }
        Query countQuery = query(1, 0, 99);
        Query joinQuery = query(3, 0, 1234);
        checkTuple(countQuery, List.of(99L));
        checkTuple(joinQuery, List.of(493600L));
        List<Query> scalarQueries = List.of(countQuery, countQuery, joinQuery, joinQuery);
        List<List<Object>> invalidScalar = List.of(List.of(100L), List.of("99"), List.of(493599L),
                java.util.Arrays.asList((Object) null));
        for (int index = 0; index < scalarQueries.size(); index++) {
            boolean refused = false;
            try {
                checkTuple(scalarQueries.get(index), invalidScalar.get(index));
            } catch (AssertionError expected) {
                refused = true;
            }
            require(refused, "Live scalar oracle accepted an invalid literal example");
        }
        save(output.resolve("screen-oracle-regression.json"), map("ok", true,
                "scope", "Same live full-tuple oracle rejects corrupted id/customer/price/comment/null/type/fieldcount",
                "point_fields", 4, "invalid_point_examples", invalid.size(), "invalid_scalar_examples", invalidScalar.size()));
    }

    /**
     * Verifies each of the four immutable screening Parquet inputs.
     * @param data immutable screen dataset
     * @throws Exception on any changed or missing file
     */
    private static void verifyScreenData(Path data) throws Exception {
        JsonNode manifest = JSON.readTree(data.resolve("screen-manifest.json").toFile());
        require(manifest.path("rows").asLong() == ROWS && manifest.path("files").size() == 4,
                "Screen table manifest differs");
        java.util.Set<String> names = new java.util.HashSet<>();
        for (JsonNode file : manifest.get("files")) {
            String relative = file.path("relative_path").asText();
            require(relative.matches("s/orders/part-[0-3]\\.parquet") && names.add(relative), "Unexpected or duplicate screen data path");
            Path path = data.resolve(relative);
            require(!Files.isSymbolicLink(path) && Files.size(path) == file.path("bytes").asLong()
                    && digest(path).equals(file.path("sha256").asText()), "Screen table bytes differ");
        }
    }

    /**
     * Retains bounded owned-JVM diagnostic command output outside measurement phases.
     * @param output trial output
     * @param pid owned pid
     * @param label unique diagnostic label
     * @param arguments jcmd arguments
     */
    private static void diagnostic(Path output, long pid, String label, String... arguments) {
        try {
            List<String> command = new ArrayList<>(List.of(Path.of(System.getProperty("java.home"), "bin/jcmd").toString(),
                    Long.toString(pid)));
            command.addAll(List.of(arguments));
            Process process = new ProcessBuilder(command).redirectErrorStream(true)
                    .redirectOutput(output.resolve(label + ".txt").toFile()).start();
            boolean completed = process.waitFor(15, TimeUnit.SECONDS);
            if (!completed) {
                process.destroyForcibly();
                process.waitFor(5, TimeUnit.SECONDS);
            }
            save(output.resolve(label + "-status.json"), map("command", command, "completed", completed,
                    "exit_code", completed ? process.exitValue() : null));
        } catch (Exception failure) {
            try {
                save(output.resolve(label + "-status.json"), map("status", "unavailable", "reason", failure.toString()));
            } catch (Exception suppressed) {
                failure.addSuppressed(suppressed);
            }
        }
    }

    /**
     * Hashes an ordinary immutable input file.
     * @param path ordinary input
     * @return SHA-256
     * @throws Exception on read failure
     */
    private static String digest(Path path) throws Exception {
        try (var input = Files.newInputStream(path)) {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(input.readAllBytes()));
        }
    }

    /**
     * Escapes one path for a literal SQL string.
     * @param value SQL path literal
     * @return quoted content
     */
    private static String quote(String value) {
        return value.replace("'", "''");
    }

    /**
     * Rejects a failed workload or evidence invariant.
     * @param condition required invariant
     * @param message failure description
     */
    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /**
     * Builds an insertion-ordered evidence object.
     * @param values alternating keys and values
     * @return ordered metadata
     */
    private static Map<String, Object> map(Object... values) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < values.length; index += 2) {
            result.put((String) values[index], values[index + 1]);
        }
        return result;
    }

    /**
     * Preserves one exclusive structured evidence file.
     * @param path new output
     * @param value metadata
     * @throws Exception on evidence failure
     */
    private static void save(Path path, Object value) throws Exception {
        Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }

    /**
     * Retains the current complete-row buffers for interruption recovery.
     * @param label active phase name
     * @param buffers atomic worker buffers
     * @param deadline admission deadline
     */
    private record ActivePhase(String label, List<StringBuilder> buffers, AtomicLong deadline) { }

    /**
     * Binds one deterministic SQL request to its literal answer.
     * @param kind point/count/join kind
     * @param key stable key
     * @param sql complete SQL
     * @param expectedFirst literal first value
     */
    private record Query(int kind, long key, String sql, long expectedFirst) { }
}
