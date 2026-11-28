package pro.surpin.data.arrowflight.server.adapters;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.CallOption;
import org.apache.arrow.flight.FlightCallHeaders;
import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.HeaderCallOption;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.FlightSqlClient;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.server.duckdb.DuckDbSetupPlan;
import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.model.HandleState;
import pro.surpin.data.arrowflight.server.model.QueryPlan;
import pro.surpin.data.arrowflight.server.services.CatalogViews;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.services.MetadataService;
import pro.surpin.data.arrowflight.server.services.QueryPlanner;

import java.nio.charset.StandardCharsets;
import java.sql.DriverManager;
import java.sql.ResultSet;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.HashSet;
import java.util.List;
import java.util.Map;
import java.util.Properties;
import java.util.TreeMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.eq;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Checks native dictionary representations through actual Flight and unmodified JDBC clients. */
@Tag("unit")
class DecodedDictionaryResultsTest {
    private static final String ENUM_SQL = "SELECT CASE i WHEN 0 THEN 'a' WHEN 1 THEN 'b' ELSE NULL END"
            + "::ENUM('a','b') AS e FROM range(3) t(i) ORDER BY i";

    /**
     * Checks every query metadata boundary and nested data in both result modes and write settings.
     *
     * @throws Exception on native execution, transport or teardown failure
     */
    @Test
    void nativeResultsAndAllQueryMetadataAgree() throws Exception {
        List<Case> cases = List.of(new Case(ENUM_SQL, List.of("\"a\"", "\"b\"", "null")),
                new Case("SELECT CASE i WHEN 0 THEN ['a'::ENUM('a','b'),NULL] WHEN 1 THEN [] ELSE NULL END"
                        + " AS e FROM range(3) t(i) ORDER BY i", List.of("[\"a\",null]", "[]", "null")),
                new Case("SELECT CASE i WHEN 0 THEN {'label':'a'::ENUM('a','b'),"
                        + "'labels':['b'::ENUM('a','b'),NULL]} ELSE NULL END AS e FROM range(2) t(i)",
                        List.of("{\"label\":\"a\",\"labels\":[\"b\",null]}", "null")),
                new Case("SELECT [['a'::ENUM('a','b'),NULL],[]] AS e", List.of("[[\"a\",null],[]]")),
                new Case("SELECT map(['key'],['b'::ENUM('a','b')]) AS e",
                        List.of("[{\"key\":\"key\",\"value\":\"b\"}]")),
                new Case("SELECT array_value('a'::ENUM('a','b'),NULL::ENUM('a','b')) AS e", List.of("[\"a\",null]")),
                new Case("SELECT ['a'::ENUM('a','b'),NULL] AS e WHERE false", List.of()));
        for (String mode : List.of("complete", "partial")) {
            for (boolean zeroCopy : new boolean[]{false, true}) {
                for (Case input : cases) {
                    try (var fixture = new Fixture(input.sql(), mode, zeroCopy, false)) {
                        check(fixture, input, false);
                        check(fixture, input, true);
                    }
                }
            }
        }
    }

    /**
     * Checks a partial request answered completely still describes decoded output.
     *
     * @throws Exception on execution or teardown failure
     */
    @Test
    void completeFallbackKeepsItsRequestedRepresentation() throws Exception {
        try (var fixture = new Fixture(ENUM_SQL, "partial", true, false)) {
            fixture.complete = true;
            when(fixture.planner.nestedQueryCompleteReason(ENUM_SQL)).thenReturn("synthetic complete fallback");
            check(fixture, new Case(ENUM_SQL, List.of("\"a\"", "\"b\"", "null")), true);
            verify(fixture.planner, org.mockito.Mockito.atLeastOnce()).planComplete(ENUM_SQL, null);
        }
    }

    /**
     * Checks simultaneous clients cannot change each other's result representations.
     *
     * @throws Exception on execution or teardown failure
     */
    @Test
    void concurrentEncodedAndDecodedClientsRemainIsolated() throws Exception {
        try (var fixture = new Fixture(ENUM_SQL, "complete", true, false)) {
            ExecutorService clients = Executors.newFixedThreadPool(2);
            CountDownLatch ready = new CountDownLatch(2);
            try {
                List<java.util.concurrent.Future<?>> calls = new ArrayList<>();
                for (boolean decoded : new boolean[]{false, true}) {
                    calls.add(clients.submit(() -> {
                        ready.countDown();
                        assertTrue(ready.await(5, TimeUnit.SECONDS));
                        check(fixture, new Case(ENUM_SQL, List.of("\"a\"", "\"b\"", "null")), decoded);
                        return null;
                    }));
                }
                for (var call : calls) {
                    call.get(15, TimeUnit.SECONDS);
                }
            } finally {
                clients.shutdownNow();
                assertTrue(clients.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * Checks actual JDBC19 getters receive enum labels through a distinct endpoint server.
     *
     * @throws Exception on JDBC execution or teardown failure
     */
    @Test
    void jdbcUrlPropertyDecodesLabelsAndListElements() throws Exception {
        Class<?> driver = Class.forName("org.apache.arrow.driver.jdbc.ArrowFlightJdbcDriver");
        var jar = java.nio.file.Path.of(driver.getProtectionDomain().getCodeSource().getLocation().toURI());
        var digest = java.security.MessageDigest.getInstance("SHA-256");
        try (var input = new java.security.DigestInputStream(java.nio.file.Files.newInputStream(jar), digest)) {
            input.transferTo(java.io.OutputStream.nullOutputStream());
        }
        System.out.println("Dictionary JDBC client artifact=" + jar.getFileName() + " sha256="
                + java.util.HexFormat.of().formatHex(digest.digest()));
        for (Case input : List.of(new Case(ENUM_SQL, Arrays.asList("a", "b", null)),
                new Case("SELECT ['a'::ENUM('a','b'),NULL] AS e", List.of("[a, null]")))) {
            try (var fixture = new Fixture(input.sql(), "complete", true, true)) {
                Properties settings = new Properties();
                settings.setProperty("useEncryption", "false");
                settings.setProperty("threadPoolSize", "1");
                settings.setProperty("useClientCache", "false");
                String url = "jdbc:arrow-flight-sql://localhost:" + fixture.server.getPort()
                        + "?x-flight-dictionary-mode=decoded";
                try (var connection = DriverManager.getConnection(url, settings);
                        var prepared = connection.prepareStatement(input.sql())) {
                    assertEquals("19.0.0", connection.getMetaData().getDriverVersion());
                    try (ResultSet rows = prepared.executeQuery()) {
                        assertJdbcRows(input, rows);
                    }
                    try (var statement = connection.createStatement(); ResultSet rows = statement.executeQuery(input.sql())) {
                        assertJdbcRows(input, rows);
                    }
                }
                assertTrue(fixture.endpointReads.get() >= 2, "DoGet used the separate endpoint");
            }
        }
    }

    /**
     * Checks cancellation reaches an active native enum stream and releases its decoded buffers.
     *
     * @throws Exception on transport or teardown failure
     */
    @Test
    void activeFlightCancellationReleasesDecodedResults() throws Exception {
        String sql = "SELECT 'a'::ENUM('a','b') AS e FROM range(1000000)";
        try (var fixture = new Fixture(sql, "complete", true, false)) {
            var options = options("complete", true);
            try (var stream = fixture.client.getStream(fixture.ticket, options)) {
                assertTrue(stream.next(), "native data arrived before cancellation");
                assertEquals("a", stream.getRoot().getVector(0).getObject(0).toString());
                stream.cancel("synthetic fixture cancellation", null);
            }
            assertTrue(fixture.finished.await(5, TimeUnit.SECONDS), "active producer stopped");
            assertTrue(fixture.cancelled.get(), "native producer saw the final listener's cancellation");
        }
    }

    /**
     * Checks decoded nested batches traverse the actual offset guard and selected compression codec.
     *
     * @throws Exception on native transfer, decompression or teardown failure
     */
    @Test
    void decodedNestedBatchesUseSelectedCompressionCodecs() throws Exception {
        String label = "a".repeat(2048);
        String other = "b".repeat(2048);
        String type = "ENUM('" + label + "','" + other + "')";
        String sql = "SELECT CASE i WHEN 0 THEN [['" + label + "'::" + type + ",NULL],[]]"
                + " WHEN 1 THEN [] WHEN 2 THEN NULL ELSE [['" + other + "'::" + type + "] ,NULL] END"
                + " AS e FROM range(4) t(i) ORDER BY i";
        List<String> expected = List.of("[[\"" + label + "\",null],[]]", "[]", "null",
                "[[\"" + other + "\"],null]");
        for (StreamCompression.Codec codec : List.of(StreamCompression.Codec.LZ4, StreamCompression.Codec.ZSTD)) {
            try (var fixture = new Fixture(sql, "complete", true, false)) {
                var factory = new StreamCompression.Factory(
                        new StreamCompression.Settings(StreamCompression.Codec.NONE, 1, 0, 1));
                var selected = new AtomicReference<StreamCompression.Codec>();
                var returned = new CountDownLatch(1);
                var forwarding = new org.apache.arrow.flight.NoOpFlightProducer() {
                    @Override
                    public void getStream(FlightProducer.CallContext context, Ticket ticket,
                            FlightProducer.ServerStreamListener listener) {
                        try {
                            fixture.producer.getStream(context, ticket, listener);
                        } finally {
                            returned.countDown();
                        }
                    }
                };
                FlightCallHeaders headers = new FlightCallHeaders();
                headers.insert(ResultModeMiddleware.HEADER, "complete");
                headers.insert(ResultModeMiddleware.DICTIONARY_MODE_HEADER, "decoded");
                headers.insert(StreamCompression.HEADER, codec.name().toLowerCase(java.util.Locale.ROOT));
                var option = new HeaderCallOption(headers);
                Schema advertised = fixture.sqlClient.getExecuteSchema(sql, option).getSchema();
                long before = pro.surpin.data.arrowflight.server.metrics.CompressionMetrics.compressedBatches();
                var clientType = codec == StreamCompression.Codec.LZ4
                        ? org.apache.arrow.vector.compression.CompressionUtil.CodecType.LZ4_FRAME
                        : org.apache.arrow.vector.compression.CompressionUtil.CodecType.ZSTD;
                var clientCodec = org.apache.arrow.vector.compression.CompressionCodec.Factory.INSTANCE
                        .createCodec(clientType);
                try (var server = FlightServer.builder(fixture.allocator,
                        Location.forGrpcInsecure("localhost", 0), forwarding)
                        .middleware(ResultModeMiddleware.KEY, new ResultModeMiddleware.Factory())
                        .middleware(StreamCompression.KEY, (info, incoming, context) -> {
                            var middleware = factory.onCallStarted(info, incoming, context);
                            if (info.method() == org.apache.arrow.flight.FlightMethod.DO_GET) {
                                selected.set(middleware.codec());
                            }
                            return middleware;
                        }).build().start();
                        var client = FlightClient.builder(fixture.allocator,
                                Location.forGrpcInsecure("localhost", server.getPort())).build();
                        var stream = client.getStream(fixture.ticket, option)) {
                    assertTrue(returned.await(5, TimeUnit.SECONDS), "producer and converter scopes returned");
                    int batches = 0;
                    List<String> actual = new ArrayList<>();
                    while (stream.next()) {
                        batches++;
                        assertEquals(1, stream.getRoot().getRowCount(), "one-row native export batches");
                        assertEquals(advertised, stream.getSchema());
                        assertFalse(hasDictionary(stream.getSchema().getFields()));
                        actual.add(canonical(stream.getRoot().getVector(0).getObject(0)));
                    }
                    assertEquals(4, batches);
                    assertEquals(expected, actual);
                    assertEquals(codec, selected.get());
                    long compressed = pro.surpin.data.arrowflight.server.metrics.CompressionMetrics
                            .compressedBatches() - before;
                    assertTrue(compressed > 0, "the selected codec compressed actual batches");
                    System.out.println("Decoded compression codec=" + codec + " compressed_batches=" + compressed
                            + " received_batches=" + batches + " client_codec=" + clientCodec.getClass().getName());
                }
            }
        }
    }

    /**
     * Checks delayed consumers retain all batches after the actual decoder scope has returned.
     *
     * @throws Exception on native transfer or teardown failure
     */
    @Test
    void delayedConsumerReadsAfterProducerAndDecoderReturn() throws Exception {
        try (var fixture = new Fixture(ENUM_SQL, "complete", true, false)) {
            var returned = new CountDownLatch(1);
            var forwarding = new org.apache.arrow.flight.NoOpFlightProducer() {
                @Override
                public void getStream(FlightProducer.CallContext context, Ticket ticket,
                        FlightProducer.ServerStreamListener listener) {
                    try {
                        fixture.producer.getStream(context, ticket, listener);
                    } finally {
                        returned.countDown();
                    }
                }
            };
            try (var server = FlightServer.builder(fixture.allocator,
                    Location.forGrpcInsecure("localhost", 0), forwarding)
                    .middleware(ResultModeMiddleware.KEY, new ResultModeMiddleware.Factory()).build().start();
                    var client = FlightClient.builder(fixture.allocator,
                            Location.forGrpcInsecure("localhost", server.getPort())).build();
                    var stream = client.getStream(fixture.ticket, options("complete", true))) {
                assertTrue(returned.await(5, TimeUnit.SECONDS), "the actual producer scope has closed");
                List<String> actual = new ArrayList<>();
                while (stream.next()) {
                    assertFalse(hasDictionary(stream.getSchema().getFields()));
                    for (int i = 0; i < stream.getRoot().getRowCount(); i++) {
                        actual.add(canonical(stream.getRoot().getVector(0).getObject(i)));
                    }
                }
                assertEquals(List.of("\"a\"", "\"b\"", "null"), actual);
            }
        }
    }

    /**
     * Checks the real native producer waits for readiness before decoding or sending a batch.
     *
     * @throws Exception on native execution or teardown failure
     */
    @Test
    void readinessGateWaitsBeforeDecodedBatchSend() throws Exception {
        try (var fixture = new Fixture(ENUM_SQL, "complete", true, false)) {
            var delegate = mock(FlightProducer.ServerStreamListener.class);
            var ready = new AtomicBoolean();
            var cancelled = new AtomicBoolean();
            var readyHandler = new AtomicReference<Runnable>();
            var cancelHandler = new AtomicReference<Runnable>();
            var root = new AtomicReference<org.apache.arrow.vector.VectorSchemaRoot>();
            var started = new CountDownLatch(1);
            List<String> values = new ArrayList<>();
            when(delegate.isReady()).thenAnswer(call -> ready.get());
            when(delegate.isCancelled()).thenAnswer(call -> cancelled.get());
            doAnswer(call -> {
                readyHandler.set(call.getArgument(0));
                return null;
            })
                    .when(delegate).setOnReadyHandler(any());
            doAnswer(call -> {
                cancelHandler.set(call.getArgument(0));
                return null;
            })
                    .when(delegate).setOnCancelHandler(any());
            doAnswer(call -> {
                root.set(call.getArgument(0));
                started.countDown();
                return null;
            }).when(delegate).start(any(), isNull(), any());
            doAnswer(call -> {
                values.add(canonical(root.get().getVector(0).getObject(0)));
                return null;
            }).when(delegate).putNext();
            var worker = Executors.newSingleThreadExecutor();
            java.util.concurrent.Future<?> task = null;
            try {
                task = worker.submit(() -> {
                    try (var listener = new DecodedDictionaries(delegate, fixture.allocator)) {
                        fixture.adapter.streamSql(fixture.allocator, ENUM_SQL, listener, true);
                        listener.completed();
                    }
                    return null;
                });
                assertTrue(started.await(5, TimeUnit.SECONDS));
                var waiting = task;
                assertThrows(java.util.concurrent.TimeoutException.class,
                        () -> waiting.get(50, TimeUnit.MILLISECONDS));
                verify(delegate, org.mockito.Mockito.never()).putNext();
                ready.set(true);
                readyHandler.get().run();
                task.get(5, TimeUnit.SECONDS);
                assertEquals(List.of("\"a\"", "\"b\"", "null"), values);
                verify(delegate).completed();
            } finally {
                cancelled.set(true);
                if (cancelHandler.get() != null) {
                    cancelHandler.get().run();
                }
                if (task != null && !task.isDone()) {
                    task.cancel(true);
                }
                worker.shutdownNow();
                assertTrue(worker.awaitTermination(5, TimeUnit.SECONDS));
            }
        }
    }

    /**
     * Compares all metadata surfaces and the real stream for one request representation.
     *
     * @param fixture isolated native server
     * @param input fixed query and expected values
     * @param decoded whether to request decoded output
     * @throws Exception on execution or transfer failure
     */
    private static void check(Fixture fixture, Case input, boolean decoded) throws Exception {
        CallOption option = options(fixture.mode, decoded);
        try (var prepared = fixture.sqlClient.prepare(input.sql(), option)) {
            List<Schema> metadata = List.of(fixture.sqlClient.getExecuteSchema(input.sql(), option).getSchema(),
                    fixture.sqlClient.execute(input.sql(), option).getSchemaOptional().orElseThrow(),
                    prepared.getResultSetSchema(), prepared.fetchSchema(option).getSchema(),
                    prepared.execute(option).getSchemaOptional().orElseThrow(),
                    fixture.client.getSchema(FlightDescriptor.command(input.sql().getBytes(StandardCharsets.UTF_8)),
                            option).getSchema(),
                    fixture.client.getInfo(FlightDescriptor.command(input.sql().getBytes(StandardCharsets.UTF_8)),
                            option).getSchemaOptional().orElseThrow());
            List<String> actual = new ArrayList<>();
            int count = 0;
            try (var stream = fixture.client.getStream(fixture.ticket, option)) {
                while (stream.next()) {
                    var root = stream.getRoot();
                    count += root.getRowCount();
                    if (decoded) {
                        for (int i = 0; i < root.getRowCount(); i++) {
                            actual.add(canonical(root.getVector(0).getObject(i)));
                        }
                    }
                }
                Schema wire = stream.getSchema();
                if (!decoded) {
                    var ids = new HashSet<Long>();
                    wire = new Schema(wire.getFields().stream().map(field -> DictionaryUtility.toMessageFormat(
                            field, stream.getDictionaryProvider(), ids)).toList(), wire.getCustomMetadata());
                }
                assertEquals(!decoded, hasDictionary(wire.getFields()), "mode matched actual wire schema");
                for (Schema schema : metadata) {
                    assertEquals(wire, schema, "all statement/prepared/plain metadata agrees with DoGet");
                }
            }
            assertEquals(input.expected().size(), count);
            if (decoded) {
                assertEquals(input.expected(), actual);
            }
        }
    }

    /**
     * Checks real JDBC getters against independently specified labels or array contents.
     *
     * @param input query and expected JDBC values
     * @param rows actual unmodified driver result
     * @throws Exception on JDBC failure
     */
    private static void assertJdbcRows(Case input, ResultSet rows) throws Exception {
        List<String> actual = new ArrayList<>();
        while (rows.next()) {
            String text = rows.getString(1);
            Object object = rows.getObject(1);
            boolean wasNull = rows.wasNull();
            if (object instanceof java.sql.Array array) {
                actual.add(Arrays.deepToString((Object[]) array.getArray()));
                array.free();
                assertEquals("[\"a\",null]", text);
            } else {
                actual.add(object == null ? null : object.toString());
                assertEquals(object, text);
            }
            assertEquals(object == null, wasNull);
        }
        assertEquals(input.expected(), actual);
    }

    /**
     * Constructs one request's representation and result-mode options.
     *
     * @param mode complete or partial answer
     * @param decoded whether dictionaries should be decoded
     * @return transport option
     */
    private static CallOption options(String mode, boolean decoded) {
        FlightCallHeaders headers = new FlightCallHeaders();
        headers.insert(ResultModeMiddleware.HEADER, mode);
        if (decoded) {
            headers.insert(ResultModeMiddleware.DICTIONARY_MODE_HEADER, "decoded");
        }
        return new HeaderCallOption(headers);
    }

    /**
     * Checks dictionary markers at any nesting depth.
     *
     * @param fields fields to inspect
     * @return true when any field is dictionary encoded
     */
    private static boolean hasDictionary(List<Field> fields) {
        return fields.stream().anyMatch(field -> field.getDictionary() != null || hasDictionary(field.getChildren()));
    }

    /**
     * Normalizes tiny expected values without using the implementation's decoder.
     *
     * @param value plain Arrow value
     * @return stable representation
     */
    private static String canonical(Object value) {
        if (value == null) {
            return "null";
        }
        if (value instanceof List<?> values) {
            return "[" + String.join(",", values.stream().map(DecodedDictionaryResultsTest::canonical).toList()) + "]";
        }
        if (value instanceof Map<?, ?> values) {
            Map<String, Object> sorted = new TreeMap<>();
            values.forEach((key, item) -> sorted.put(key.toString(), item));
            return "{" + String.join(",", sorted.entrySet().stream()
                    .map(entry -> "\"" + entry.getKey() + "\":" + canonical(entry.getValue())).toList()) + "}";
        }
        return value instanceof Number || value instanceof Boolean ? value.toString() : "\"" + value + "\"";
    }

    /**
     * Stores one fixed fixture and independently specified values.
     *
     * @param sql native query
     * @param expected expected values
     */
    private record Case(String sql, List<String> expected) { }

    /** Owns a real native adapter and transport with fixed-input mocked planning services. */
    private static final class Fixture implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(64L << 20);
        private final ExecutorService pool = Executors.newSingleThreadExecutor();
        private final DuckDbAdapter adapter;
        private final ExecutionService execution = mock(ExecutionService.class);
        private final QueryPlanner planner = mock(QueryPlanner.class);
        private final ClusterService cluster = mock(ClusterService.class);
        private final FlightSqlProducer producer;
        private final FlightServer endpoint;
        private final FlightServer server;
        private final FlightClient client;
        private final FlightSqlClient sqlClient;
        private final Ticket ticket;
        private final String mode;
        private volatile boolean complete;
        private final CountDownLatch finished = new CountDownLatch(1);
        private final AtomicBoolean cancelled = new AtomicBoolean();
        private final java.util.concurrent.atomic.AtomicInteger endpointReads = new java.util.concurrent.atomic.AtomicInteger();

        /**
         * Opens the fixed native query through complete or partial transport dispatch.
         *
         * @param sql fixed native query
         * @param mode complete or partial mode
         * @param zeroCopy whether the adapter requests zero-copy writes
         * @param separateEndpoint whether DoGet should use a second server location
         * @throws Exception on setup failure
         */
        Fixture(String sql, String mode, boolean zeroCopy, boolean separateEndpoint) throws Exception {
            this.mode = mode;
            complete = mode.equals("complete");
            adapter = new DuckDbAdapter(config(), pool, DuckDbSetupPlan.of(List.of(), List.of()),
                    0, 0, 1, new ProducingStreamGate(0), zeroCopy);
            var views = new CatalogViews.Snapshot(1, List.of(), List.of(), List.of());
            when(execution.completeSchema(eq(allocator), eq(sql), isNull()))
                    .thenAnswer(call -> adapter.describeComplete(allocator, sql, views));
            when(execution.completeParameterSchema(sql)).thenReturn(new Schema(List.of()));
            when(execution.resultSchema(allocator, sql)).thenAnswer(call -> adapter.describeSql(allocator, sql));
            when(execution.completeFromCopies(eq(sql), any())).thenReturn(new ExecutionService.CopiedQuery(sql, null));
            doAnswer(call -> {
                FlightProducer.ServerStreamListener listener = call.getArgument(3);
                try {
                    adapter.streamSql(allocator, sql, listener, true);
                } finally {
                    cancelled.set(listener.isCancelled());
                    finished.countDown();
                }
                return null;
            }).when(execution).readComplete(eq(allocator), eq(sql), isNull(), any(), eq(true), anyBoolean());
            doAnswer(call -> {
                adapter.streamSql(allocator, sql, call.getArgument(3), true);
                return null;
            }).when(execution).readParquet(eq(allocator), eq(sql), any(String[].class), any(), eq(true), any());
            when(cluster.resolveEndpointHandle(any())).thenAnswer(call -> new HandleState(sql,
                    new String[0], null, 0, false, complete));
            ticket = new Ticket(Any.pack(FlightSql.TicketStatementQuery.newBuilder()
                    .setStatementHandle(ByteString.copyFromUtf8("decoded-enum-fixture")).build()).toByteArray());
            producer = new FlightSqlProducer(null, allocator, mock(MetadataService.class),
                    planner, execution, cluster, "complete");
            producer.acceptPlainCommands(true);
            endpoint = separateEndpoint ? FlightServer.builder(allocator,
                    Location.forGrpcInsecure("localhost", 0), producer)
                    .middleware(ResultModeMiddleware.KEY, new ResultModeMiddleware.Factory())
                    .middleware(org.apache.arrow.flight.FlightServerMiddleware.Key.of("endpoint-read"),
                            (info, headers, context) -> {
                                if (info.method() == org.apache.arrow.flight.FlightMethod.DO_GET) {
                                    endpointReads.incrementAndGet();
                                }
                                return new ResultModeMiddleware(null, false);
                            }).build().start() : null;
            var plan = new QueryPlan(List.of(separateEndpoint
                    ? new FlightEndpoint(ticket, Location.forGrpcInsecure("localhost", endpoint.getPort()))
                    : new FlightEndpoint(ticket)), -1, -1);
            when(planner.planComplete(eq(sql), isNull())).thenReturn(plan);
            when(planner.plan(sql)).thenReturn(plan);
            server = FlightServer.builder(allocator, Location.forGrpcInsecure("localhost", 0), producer)
                    .middleware(ResultModeMiddleware.KEY, new ResultModeMiddleware.Factory()).build().start();
            client = FlightClient.builder(allocator, Location.forGrpcInsecure("localhost", server.getPort())).build();
            sqlClient = new FlightSqlClient(client);
        }

        @Override
        public void close() throws Exception {
            try {
                org.apache.arrow.util.AutoCloseables.close(sqlClient, client, server, endpoint, producer, adapter);
            } finally {
                pool.shutdownNow();
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
                assertEquals(0, allocator.getAllocatedMemory(), "transport and decoded buffers were released");
                allocator.close();
            }
        }
    }

    /**
     * Creates the bounded one-thread native configuration with one-row export batches.
     *
     * @return isolated adapter configuration
     */
    private static AppConfig config() {
        return new AppConfig(1, 1, 1, 131072, 0, 1, 1,
                null, false, null, null, null, null, "128MB", false,
                64L << 20, 1048576, 67108864, 5000L, null, null,
                32010, 5701, 60, 3, 1000, 30000, true, false, 4, System.getProperty("java.io.tmpdir"), null,
                "complete", true, true);
    }
}
