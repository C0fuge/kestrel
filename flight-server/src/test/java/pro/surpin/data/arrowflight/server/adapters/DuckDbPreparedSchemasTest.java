package pro.surpin.data.arrowflight.server.adapters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotSame;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.sql.DriverManager;
import java.sql.SQLException;
import java.util.List;
import java.util.Set;
import java.util.concurrent.Executors;

import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import pro.surpin.data.arrowflight.server.duckdb.PluginRefusedFunctions;
import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.services.CatalogViews;
import pro.surpin.data.arrowflight.server.services.QueryCacheLimits;

/** Checks paired prepared metadata keeps probing, invalidation and refusal behavior. */
@Tag("unit")
class DuckDbPreparedSchemasTest {

    /**
     * Reuses the existing pair until the current views change.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void cachedPairKeepsBothSchemasAndInvalidatesWithViews() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            String sql = "SELECT id FROM s.t WHERE id = ?";
            var first = adapter.describePreparedSchemas(allocator, sql, views);
            assertEquals(1, first.parameters().getFields().size());
            assertEquals(new ArrowType.Int(32, true), first.result().getFields().get(0).getType());
            assertSame(first, adapter.describePreparedSchemas(allocator, sql, views));
            assertSame(first.result(), adapter.describeComplete(allocator, sql, views));
            assertSame(first.parameters(), adapter.describeParameters(sql, views));
            assertEquals(1, adapter.describeRuns());

            var after = adapter.describePreparedSchemas(allocator, sql, views(2, "VARCHAR"));
            assertNotSame(first, after);
            assertEquals(ArrowType.Utf8.INSTANCE, after.result().getFields().get(0).getType());
            assertEquals(2, adapter.describeRuns());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Returns both schemas for oversized SQL while keeping it out of the cache.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void oversizedQueryReturnsBothSchemasWithoutCaching() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            String sql = "SELECT ? AS v /*" + "x".repeat(QueryCacheLimits.MAX_CACHED_QUERY_CHARS) + "*/";
            var first = adapter.describePreparedSchemas(allocator, sql, views);
            var second = adapter.describePreparedSchemas(allocator, sql, views);
            assertNotSame(first, second);
            assertEquals(first, second);
            assertEquals(1, first.parameters().getFields().size());
            assertEquals(ArrowType.Utf8.INSTANCE, first.result().getFields().get(0).getType());
            assertEquals(2, adapter.describeRuns());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Preserves parameterless, typed, untyped and numeric-probe schemas.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void parameterFormsUseTheExistingProbeRules() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            assertTrue(adapter.describePreparedSchemas(allocator, "SELECT 1 AS v", views)
                    .parameters().getFields().isEmpty());
            var untyped = adapter.describePreparedSchemas(allocator, "SELECT ? AS v", views);
            assertEquals(ArrowType.Utf8.INSTANCE, untyped.result().getFields().get(0).getType());
            for (String sql : List.of("SELECT CAST(? AS INTEGER) AS v", "SELECT ? + 1 AS v",
                    "SELECT CAST(?::VARCHAR AS INTEGER) + 1 AS v")) {
                var schemas = adapter.describePreparedSchemas(allocator, sql, views);
                assertEquals(1, schemas.parameters().getFields().size(), sql);
                assertEquals(1, schemas.result().getFields().size(), sql);
                assertSame(schemas.parameters(), adapter.describeParameters(sql, views));
            }
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Preserves the JDBC driver's named-parameter refusal for null-bound metadata probes.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void namedParameterMetadataKeepsTheJdbcRefusal() throws Exception {
        String namedSql = "SELECT CAST($named AS INTEGER) AS v";
        try (var connection = DriverManager.getConnection("jdbc:duckdb:")) {
            try (var positional = connection.prepareStatement("SELECT CAST(? AS INTEGER) AS v")) {
                assertEquals(1, positional.getParameterMetaData().getParameterCount());
                positional.setObject(1, null);
                try (var result = positional.executeQuery()) {
                    assertTrue(result.next());
                    assertNull(result.getObject(1));
                }
            }
            try (var named = connection.prepareStatement(namedSql)) {
                assertEquals(1, named.getParameterMetaData().getParameterCount());
                SQLException refused = assertThrows(SQLException.class, () -> {
                    named.setObject(1, null);
                    try (var result = named.executeQuery()) {
                        result.next();
                    }
                });
                assertTrue(refused.getMessage().contains("named"), refused.getMessage());
            }
        }

        var pool = Executors.newSingleThreadExecutor();
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            SQLException paired = assertThrows(SQLException.class,
                    () -> adapter.describePreparedSchemas(allocator, namedSql, views));
            assertTrue(paired.getMessage().contains("named"), paired.getMessage());
            SQLException legacy = assertThrows(SQLException.class,
                    () -> adapter.describeComplete(allocator, namedSql, views));
            assertTrue(legacy.getMessage().contains("named"), legacy.getMessage());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Rechecks refused names on a cached pair and rejects mutating or multiple statements.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void cachedPairStillChecksRefusals() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        String sql = "WITH prepared_metadata_refusal AS (SELECT id FROM s.t)"
                + " SELECT id FROM prepared_metadata_refusal WHERE id = ?";
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            adapter.describePreparedSchemas(allocator, sql, views);
            PluginRefusedFunctions.addAll(Set.of("prepared_metadata_refusal"));
            IllegalArgumentException revoked = assertThrows(IllegalArgumentException.class,
                    () -> adapter.describePreparedSchemas(allocator, sql, views));
            assertTrue(revoked.getMessage().contains("prepared_metadata_refusal"));
            for (String refused : List.of("DROP VIEW s.t", "SELECT 1; SELECT 2")) {
                assertThrows(Exception.class,
                        () -> adapter.describePreparedSchemas(allocator, refused, views), refused);
            }
            assertEquals(1, adapter.describePreparedSchemas(allocator, "SELECT id FROM s.t", views)
                    .result().getFields().size());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Keeps bound-value descriptions independent from the cached unbound metadata pair.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void boundDescriptionsDoNotReplaceTheUnboundPair() throws Exception {
        var pool = Executors.newSingleThreadExecutor();
        try (var allocator = new RootAllocator(); var adapter = new DuckDbAdapter(config(), pool)) {
            var views = views(1, "INTEGER");
            String sql = "SELECT ? AS v";
            var unbound = adapter.describePreparedSchemas(allocator, sql, views);
            var bound = adapter.describeComplete(allocator, sql, List.of(42L), views);
            assertEquals(new ArrowType.Int(64, true), bound.getFields().get(0).getType());
            assertSame(unbound, adapter.describePreparedSchemas(allocator, sql, views));
            assertEquals(ArrowType.Utf8.INSTANCE, unbound.result().getFields().get(0).getType());
            assertEquals(1, adapter.describeRuns());
        } finally {
            pool.shutdownNow();
        }
    }

    /**
     * Makes fixed view definitions without reading table data.
     *
     * @param version snapshot version
     * @param type id column type
     * @return current data and empty views
     */
    private static CatalogViews.Snapshot views(long version, String type) {
        List<String> statements = List.of("CREATE SCHEMA IF NOT EXISTS s",
                "CREATE OR REPLACE VIEW s.t AS SELECT CAST(NULL AS " + type + ") AS id WHERE false");
        return new CatalogViews.Snapshot(version, statements, statements,
                List.of("DROP VIEW IF EXISTS s.t"));
    }

    /**
     * Makes an isolated single-thread adapter configuration.
     *
     * @return test configuration
     */
    private static AppConfig config() {
        return new AppConfig(1, 1, 1, 131072, 0, 1, 1,
                null, false, null, null, null, null, "128MB", false,
                64L << 20, 1048576, 67108864, 5000L, null, null,
                32010, 5701, 60, 3, 1000, 30000, true, false, 4, System.getProperty("java.io.tmpdir"), null,
                "complete", true, true);
    }
}
