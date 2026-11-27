package pro.surpin.data.arrowflight.server.services;

import java.io.ByteArrayInputStream;
import java.io.IOException;
import java.lang.management.ManagementFactory;
import java.lang.reflect.Field;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.Set;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.parquet.io.DelegatingSeekableInputStream;
import org.apache.parquet.io.InputFile;
import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;
import pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter;
import pro.surpin.data.arrowflight.server.adapters.ParquetAdapter;
import pro.surpin.data.arrowflight.server.duckdb.DuckDbSetupPlan;
import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.storage.DataStore;
import pro.surpin.data.arrowflight.server.storage.LocalCopyCache;
import pro.surpin.data.arrowflight.spi.storage.DataFile;

import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Verifies the execution service owns its lazy copy cache without owning its shared I/O pool. */
@Tag("unit")
class ExecutionServiceCopyLifecycleTest {
    @TempDir
    Path directory;
    private final Map<String, String> saved = new LinkedHashMap<>();

    /** Configures a tiny isolated one-worker cache. */
    @BeforeEach
    void configure() {
        for (var entry : Map.of("hdfsLocalCopyMaxBytes", "1024", "hdfsLocalCopyMinFreeBytes", "0",
                "hdfsLocalCopyThreads", "1", "hdfsLocalCopyRoomWaitMillis", "100").entrySet()) {
            saved.put(entry.getKey(), System.getProperty(entry.getKey()));
            System.setProperty(entry.getKey(), entry.getValue());
        }
    }

    /** Restores only the properties this fixture changed. */
    @AfterEach
    void restore() {
        saved.forEach((key, value) -> {
            if (value == null) {
                System.clearProperty(key);
            } else {
                System.setProperty(key, value);
            }
        });
    }

    /**
     * Checks closing an unused service neither creates a cache nor owns its borrowed executor.
     *
     * @throws Exception on fixture failure
     */
    @Test
    void closeBeforeUseIsTerminalAndDoesNotCreateCache() throws Exception {
        try (Fixture fixture = new Fixture(directory)) {
            Path root = fixture.adapter.localCopyRoot();
            fixture.service.close();
            fixture.service.close();
            assertNull(field(fixture.service, "localCopyCache"));
            assertFalse(Files.exists(root));
            assertThrows(IOException.class, () -> cache(fixture.service));
            assertFalse(fixture.borrowed.isShutdown());
            assertTrue(fixture.borrowed.submit(() -> true).get(1, TimeUnit.SECONDS));
        }
    }

    /**
     * Checks a copy whose cancelled caller ended cannot recreate the adapter's deleted temp root.
     *
     * @throws Exception on fixture failure
     */
    @Test
    void closeStopsLateCopyAfterCancelledRequester() throws Exception {
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        CountDownLatch sourceClosed = new CountDownLatch(1);
        CountDownLatch requestEnded = new CountDownLatch(1);
        AtomicReference<Throwable> error = new AtomicReference<>();
        AtomicBoolean interrupted = new AtomicBoolean();
        try (Fixture fixture = new Fixture(directory)) {
            InputFile input = mock(InputFile.class);
            DataStore store = mock(DataStore.class);
            DataFile file = new DataFile("s/t/data.parquet", "fixture:///s/t/data.parquet", 3, 1, Set.of());
            when(fixture.parquet.dataStore()).thenReturn(store);
            when(store.inputFile(file)).thenReturn(input);
            when(input.newStream()).thenAnswer(call -> {
                entered.countDown();
                while (release.getCount() != 0) {
                    try {
                        release.await();
                    } catch (InterruptedException ignored) {
                        // Models a source open that finishes after cancellation and cache close.
                    }
                }
                return new DelegatingSeekableInputStream(new ByteArrayInputStream(new byte[] {7, 8, 9})) {
                    @Override
                    public long getPos() {
                        return 0;
                    }
                    @Override
                    public void seek(long position) throws IOException {
                        throw new IOException("Unused seek");
                    }
                    @Override
                    public void close() throws IOException {
                        super.close();
                        sourceClosed.countDown();
                    }
                };
            });
            Method copies = ExecutionService.class.getDeclaredMethod("copies", List.class, int.class);
            copies.setAccessible(true);
            Thread requester = new Thread(() -> {
                try {
                    Object result = copies.invoke(fixture.service, List.of(file), 1);
                    if (result instanceof AutoCloseable lease) {
                        lease.close();
                    }
                    error.set(new AssertionError("Cancelled acquisition succeeded"));
                } catch (InvocationTargetException e) {
                    error.set(e.getCause());
                    interrupted.set(Thread.currentThread().isInterrupted());
                } catch (Exception e) {
                    error.set(e);
                } finally {
                    requestEnded.countDown();
                }
            }, "owned-cache-requester");
            ExecutorService pool = null;
            try {
                requester.start();
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                LocalCopyCache owned = (LocalCopyCache) field(fixture.service, "localCopyCache");
                pool = (ExecutorService) field(owned, "copyPool");
                requester.interrupt();
                assertTrue(requestEnded.await(5, TimeUnit.SECONDS));
                requester.join(1000);
                assertFalse(requester.isAlive());
                assertInstanceOf(IOException.class, error.get());
                assertTrue(interrupted.get());
                assertFalse(pool.isShutdown(), "request cancellation alone does not close the independent copier");
                Path root = fixture.adapter.localCopyRoot();
                fixture.service.close();
                assertTrue(pool.isShutdown());
                assertThrows(IOException.class, () -> owned.acquire(List.of()));
                fixture.closeAdapter();
                assertFalse(Files.exists(root));
                release.countDown();
                assertTrue(sourceClosed.await(5, TimeUnit.SECONDS));
                assertTrue(pool.awaitTermination(5, TimeUnit.SECONDS));
                assertFalse(Files.exists(root), "late source open must not recreate or publish below the removed root");
                assertTrue(fixture.borrowed.submit(() -> true).get(1, TimeUnit.SECONDS));
            } finally {
                release.countDown();
                requester.interrupt();
                requester.join(5000);
                assertFalse(requester.isAlive());
                LocalCopyCache owned = (LocalCopyCache) field(fixture.service, "localCopyCache");
                fixture.service.close();
                if (owned != null) {
                    ExecutorService ownedPool = (ExecutorService) field(owned, "copyPool");
                    assertTrue(ownedPool.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }
    }

    /**
     * Checks close waits for an in-progress lazy creation and releases that exact cache.
     *
     * @throws Exception on fixture failure
     */
    @Test
    void closeSerializesWithLazyCreation() throws Exception {
        CountDownLatch creating = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        AtomicReference<Thread> creatorThread = new AtomicReference<>();
        AtomicReference<Thread> closerThread = new AtomicReference<>();
        ExecutorService tasks = Executors.newFixedThreadPool(2);
        try (Fixture fixture = new Fixture(directory)) {
            when(fixture.parquet.dataStore()).thenAnswer(call -> {
                creating.countDown();
                assertTrue(release.await(5, TimeUnit.SECONDS));
                return mock(DataStore.class);
            });
            Future<LocalCopyCache> made = tasks.submit(() -> {
                creatorThread.set(Thread.currentThread());
                return cache(fixture.service);
            });
            try {
                assertTrue(creating.await(5, TimeUnit.SECONDS));
                Future<?> closed = tasks.submit(() -> {
                    closerThread.set(Thread.currentThread());
                    fixture.service.close();
                });
                long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                boolean blockedOnService = false;
                while (System.nanoTime() < deadline && !blockedOnService) {
                    Thread closer = closerThread.get();
                    var info = closer == null ? null
                            : ManagementFactory.getThreadMXBean().getThreadInfo(closer.threadId());
                    blockedOnService = info != null && info.getThreadState() == Thread.State.BLOCKED
                            && info.getLockOwnerId() == creatorThread.get().threadId()
                            && info.getLockInfo() != null
                            && info.getLockInfo().getIdentityHashCode() == System.identityHashCode(fixture.service);
                    Thread.onSpinWait();
                }
                assertTrue(blockedOnService, "close must wait for the exact service monitor held during creation");
                release.countDown();
                LocalCopyCache owned = made.get(5, TimeUnit.SECONDS);
                closed.get(5, TimeUnit.SECONDS);
                assertNotNull(owned);
                assertTrue(((ExecutorService) field(owned, "copyPool")).isShutdown());
                assertThrows(IOException.class, () -> cache(fixture.service));
                assertFalse(fixture.borrowed.isShutdown());
            } finally {
                release.countDown();
            }
        } finally {
            tasks.shutdownNow();
            assertTrue(tasks.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /**
     * Resolves the actual lazy service cache and unwraps its checked failure.
     *
     * @param service fixture execution service
     * @return owned cache
     * @throws Exception on service refusal or reflection failure
     */
    private static LocalCopyCache cache(ExecutionService service) throws Exception {
        Method method = ExecutionService.class.getDeclaredMethod("localCopyCache");
        method.setAccessible(true);
        try {
            return (LocalCopyCache) method.invoke(service);
        } catch (InvocationTargetException e) {
            throw (Exception) e.getCause();
        }
    }

    /**
     * Reads one exact task-owned resource.
     *
     * @param instance fixture owner
     * @param name private field name
     * @return field value
     * @throws Exception on reflection failure
     */
    private static Object field(Object instance, String name) throws Exception {
        Field field = instance.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field.get(instance);
    }

    /** Owns only the tiny native adapter, execution service and borrowed fixture executor. */
    private static final class Fixture implements AutoCloseable {
        private final ExecutorService borrowed = Executors.newSingleThreadExecutor();
        private final ParquetAdapter parquet = mock(ParquetAdapter.class);
        private final DuckDbAdapter adapter;
        private final ExecutionService service;
        private boolean adapterClosed;

        /**
         * Creates isolated native dependencies.
         *
         * @param directory fixture temp directory
         */
        private Fixture(Path directory) {
            var config = new AppConfig(1, 1, 1, 131072, 0, 1, 1,
                    null, false, null, null, null, null, "128MB", false,
                    64L << 20, 1048576, 67108864, 5000L, null, null,
                    32010, 5701, 60, 3, 1000, 30000, true, false, 4, directory.toString(), null,
                    "complete", true, true);
            adapter = new DuckDbAdapter(config, borrowed, DuckDbSetupPlan.of(List.of(), List.of()));
            service = new ExecutionService(parquet, adapter, mock(MetadataService.class), config, borrowed);
        }

        @Override
        public void close() throws Exception {
            try {
                service.close();
            } finally {
                try {
                    closeAdapter();
                } finally {
                    borrowed.shutdownNow();
                    assertTrue(borrowed.awaitTermination(5, TimeUnit.SECONDS));
                }
            }
        }

        /** Closes this fixture's adapter at most once. */
        private void closeAdapter() {
            if (!adapterClosed) {
                adapter.close();
                adapterClosed = true;
            }
        }
    }
}
