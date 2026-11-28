package pro.surpin.data.arrowflight.server.services;

import java.io.IOException;
import java.lang.reflect.InvocationTargetException;
import java.util.ArrayList;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.Callable;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;

import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter;
import pro.surpin.data.arrowflight.server.adapters.ParquetAdapter;
import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.model.ExecutionPathTracker;
import pro.surpin.data.arrowflight.server.storage.DataStore;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyBoolean;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doReturn;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/** Checks aggregation task cancellation through actual control flow and scripted real worker futures. */
@Tag("unit")
class FooterFutureCancellationTest {
    /** Checks empty statistics cancel unused tasks before fallback while retaining worker ownership. */
    @Test
    void missingStatsCancelsSiblingBeforeFallbackWithoutClaimingTermination() throws Exception {
        try (var fixture = new Fixture("stats-empty")) {
            fixture.request();
            assertTrue(fixture.fallback.get());
            fixture.assertCancelled(1);
            assertTrue(fixture.cancelObserved.await(5, TimeUnit.SECONDS));
            assertEquals(1, fixture.workerReturned.getCount(), "cancelled Future is not worker termination");
            System.out.println("FOOTER_CANCELLATION stats=fallback request_returned=true sibling_cancelled=true"
                    + " cancelled_future_done=true worker_returned=false");
        }
    }

    /** Checks one count failure cancels its already submitted sibling task. */
    @Test
    void countFailureCancelsSibling() throws Exception {
        try (var fixture = new Fixture("count-failure")) {
            Throwable error = org.junit.jupiter.api.Assertions.assertThrows(Exception.class, fixture::request);
            assertTrue(error instanceof java.util.concurrent.ExecutionException);
            fixture.assertCancelled(1);
            System.out.println("FOOTER_CANCELLATION count=failed sibling_cancelled=true");
        }
    }

    /** Checks request interruption cancels submitted futures without claiming worker quiescence. */
    @Test
    void interruptedCountCancelsSubmittedTasks() throws Exception {
        try (var fixture = new Fixture("count-interrupt")) {
            AtomicReference<Throwable> failure = new AtomicReference<>();
            CountDownLatch returned = new CountDownLatch(1);
            Thread request = new Thread(() -> {
                try {
                    fixture.request();
                } catch (Throwable error) {
                    failure.set(error);
                } finally {
                    returned.countDown();
                }
            }, "footer-owned-request");
            request.start();
            try {
                assertTrue(fixture.bothStarted.await(5, TimeUnit.SECONDS));
                request.interrupt();
                assertTrue(returned.await(5, TimeUnit.SECONDS));
                assertTrue(failure.get() instanceof InterruptedException);
                fixture.assertCancelled(0);
                fixture.assertCancelled(1);
                System.out.println("FOOTER_CANCELLATION count=interrupted request_returned=true futures_cancelled=2 workers_returned=false");
            } finally {
                fixture.release.countDown();
                request.join(5000);
                assertFalse(request.isAlive());
            }
        }
    }

    /** Checks a rejected second submission cancels the already accepted first future. */
    @Test
    void rejectedSubmissionCancelsAcceptedTask() throws Exception {
        try (var fixture = new Fixture("count-rejected")) {
            org.junit.jupiter.api.Assertions.assertThrows(RejectedExecutionException.class, fixture::request);
            fixture.assertCancelled(0);
            System.out.println("FOOTER_CANCELLATION count=submission_rejected accepted_future_cancelled=true");
        }
    }

    /** Confirms complete successful count aggregation consumes both futures and emits the exact total. */
    @Test
    void successfulCountConsumesBothFuturesAndEmitsFive() throws Exception {
        try (var fixture = new Fixture("count-success")) {
            fixture.request();
            assertEquals(5L, fixture.answer.get());
            assertTrue(fixture.futures.stream().allMatch(Future::isDone));
            assertFalse(fixture.fallback.get());
            assertTrue(fixture.futures.stream().noneMatch(Future::isCancelled));
            System.out.println("FOOTER_CANCELLATION count=success exact_total=5 futures_complete=2");
        }
    }

    /** Retains the original get error and both cancellation failures while cancelling later siblings. */
    @Test
    void originalFailureKeepsDistinctCleanupErrorsAndAttemptsRemainingCancellation() throws Exception {
        try (var fixture = new Fixture("count-cleanup")) {
            var failure = org.junit.jupiter.api.Assertions.assertThrows(
                    java.util.concurrent.ExecutionException.class, fixture::request);
            org.junit.jupiter.api.Assertions.assertSame(fixture.firstProblem, failure.getCause());
            assertEquals(List.of(fixture.cleanupProblems.get(0)), List.of(failure.getSuppressed()));
            assertEquals(List.of(fixture.cleanupProblems.get(1)),
                    List.of(fixture.cleanupProblems.get(0).getSuppressed()));
            assertEquals(List.of(1, 2), fixture.cancelAttempts);
            fixture.assertCancelled(3);
            System.out.println("FOOTER_CANCELLATION original_failure_preserved=true cleanup_suppressed=2 later_sibling_cancelled=true");
        }
    }

    /** Confirms successful footer statistics still merge both results and emit the exact minimum. */
    @Test
    void successfulStatsConsumeBothFuturesAndEmitTwo() throws Exception {
        try (var fixture = new Fixture("stats-success")) {
            fixture.request();
            assertEquals(2L, fixture.answer.get());
            assertTrue(fixture.futures.stream().allMatch(Future::isDone));
            assertTrue(fixture.futures.stream().noneMatch(Future::isCancelled));
            assertFalse(fixture.fallback.get());
            System.out.println("FOOTER_CANCELLATION stats=success exact_minimum=2 futures_complete=2");
        }
    }

    /** Owns stand-in task workers; the aggregation service only borrows their scripted submission API. */
    private static final class Fixture implements AutoCloseable {
        private final ExecutorService workers;
        private final ExecutorService borrowed = mock(ExecutorService.class);
        private final CountDownLatch bothStarted;
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch workerReturned = new CountDownLatch(1);
        private final CountDownLatch cancelObserved = new CountDownLatch(1);
        private final List<Future<?>> futures = new ArrayList<>();
        private final AtomicBoolean fallback = new AtomicBoolean();
        private final IOException firstProblem = new IOException("controlled first footer failure");
        private final List<RuntimeException> cleanupProblems = List.of(
                new IllegalStateException("first cancellation failure"),
                new IllegalArgumentException("second cancellation failure"));
        private final List<Integer> cancelAttempts = new java.util.concurrent.CopyOnWriteArrayList<>();
        private final AtomicReference<Long> answer = new AtomicReference<>();
        private final RootAllocator allocator = new RootAllocator(1L << 20);
        private final ExecutionService service;
        private final FlightProducer.ServerStreamListener listener = mock(FlightProducer.ServerStreamListener.class);
        private final String mode;

        /**
         * Scripts real futures at the borrowed executor boundary, without executing Parquet or native IO.
         *
         * @param mode one deterministic failure or success case
         * @throws Exception on mock setup failure
         */
        Fixture(String mode) throws Exception {
            this.mode = mode;
            workers = Executors.newFixedThreadPool(mode.equals("count-cleanup") ? 4 : 2);
            bothStarted = new CountDownLatch(mode.equals("count-cleanup") ? 4 : 2);
            ParquetAdapter parquet = mock(ParquetAdapter.class);
            DuckDbAdapter duck = mock(DuckDbAdapter.class);
            AppConfig config = mock(AppConfig.class);
            when(config.flightListenerReadyTimeoutMillis()).thenReturn(1000L);
            Schema schema = new Schema(List.of(Field.nullable("v", new ArrowType.Int(64, true))));
            when(parquet.dataStore()).thenReturn(mock(DataStore.class));
            when(parquet.getTableSchema("s", "t")).thenReturn(schema);
            when(listener.isReady()).thenReturn(true);
            service = spy(new ExecutionService(parquet, duck, mock(MetadataService.class), config, borrowed));
            doReturn(schema).when(service).resultSchema(any(), anyString());
            doAnswer(call -> {
                if (mode.equals("stats-empty")) {
                    assertTrue(futures.get(1).isCancelled(), "sibling cancelled before fallback starts");
                }
                fallback.set(true);
                return null;
            }).when(duck).streamSql(any(), anyString(), any(), anyBoolean());
            AtomicReference<VectorSchemaRoot> root = new AtomicReference<>();
            doAnswer(call -> {
                root.set(call.getArgument(0));
                return null;
            }).when(listener).start(any());
            doAnswer(call -> {
                assertEquals(1, root.get().getRowCount());
                answer.set(((Number) root.get().getVector(0).getObject(0)).longValue());
                return null;
            }).when(listener).putNext();
            when(borrowed.submit(org.mockito.ArgumentMatchers.<Callable<Object>>any())).thenAnswer(call -> {
                int index = futures.size();
                if (mode.equals("count-rejected") && index == 1) {
                    assertTrue(bothStarted.await(5, TimeUnit.SECONDS));
                    throw new RejectedExecutionException("controlled second submission");
                }
                Future<Object> future = workers.submit(() -> scriptedTask(index));
                Future<Object> exposed = future;
                if (mode.equals("count-cleanup") && (index == 1 || index == 2)) {
                    exposed = mock(Future.class, org.mockito.AdditionalAnswers.delegatesTo(future));
                    doAnswer(cancellation -> {
                        cancelAttempts.add(index);
                        throw cleanupProblems.get(index - 1);
                    }).when(exposed).cancel(true);
                }
                futures.add(exposed);
                return exposed;
            });
            if (mode.equals("count-rejected")) {
                bothStarted.countDown();
            }
        }

        /**
         * Models footer completion or held IO independently from the actual aggregation loop.
         *
         * @param index ordered footer task
         * @return scripted footer result
         * @throws Exception on controlled failure or an unmet latch
         */
        private Object scriptedTask(int index) throws Exception {
            bothStarted.countDown();
            assertTrue(bothStarted.await(5, TimeUnit.SECONDS));
            if (mode.equals("stats-success")) {
                return Optional.of(new Object[]{index == 0 ? 2L : 3L});
            }
            if (mode.equals("count-success")) {
                return index == 0 ? 2L : 3L;
            }
            if (index == 0 && mode.equals("stats-empty")) {
                return Optional.empty();
            }
            if (index == 0 && (mode.equals("count-failure") || mode.equals("count-cleanup"))) {
                throw firstProblem;
            }
            try {
                boolean done = false;
                while (!done) {
                    try {
                        done = release.await(10, TimeUnit.SECONDS);
                        assertTrue(done, "controlled task released");
                    } catch (InterruptedException error) {
                        cancelObserved.countDown();
                    }
                }
                return 3L;
            } finally {
                workerReturned.countDown();
            }
        }

        /**
         * Calls the exact private production aggregation method rather than a copied loop.
         *
         * @throws Exception on the original aggregation failure
         */
        private void request() throws Exception {
            String query = mode.startsWith("stats") ? "SELECT min(v) FROM s.t" : "SELECT count(*) FROM s.t";
            var method = ExecutionService.class.getDeclaredMethod("executeAggregation",
                    org.apache.arrow.memory.BufferAllocator.class, String.class, ParquetQueryParser.class,
                    List.class, List.class, FlightProducer.ServerStreamListener.class, boolean.class,
                    ExecutionPathTracker.class);
            method.setAccessible(true);
            try {
                List<String> files = mode.equals("count-cleanup") ? List.of("a", "b", "c", "d") : List.of("a", "b");
                method.invoke(service, allocator, query, ParquetQueryParser.parse(query), files,
                        files, listener, true, new ExecutionPathTracker());
            } catch (InvocationTargetException wrapper) {
                if (wrapper.getCause() instanceof Exception error) {
                    throw error;
                }
                throw (Error) wrapper.getCause();
            }
        }

        /**
         * Checks task ownership before releasing any diagnostic worker.
         *
         * @param index submitted future
         */
        private void assertCancelled(int index) {
            assertTrue(futures.get(index).isDone());
            assertTrue(futures.get(index).isCancelled());
            assertEquals(1, workerReturned.getCount());
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            workers.shutdown();
            try {
                assertTrue(workers.awaitTermination(5, TimeUnit.SECONDS));
            } finally {
                workers.shutdownNow();
                service.close();
                assertEquals(0, allocator.getAllocatedMemory());
                allocator.close();
            }
            org.mockito.Mockito.verify(borrowed, org.mockito.Mockito.never()).shutdown();
            org.mockito.Mockito.verify(borrowed, org.mockito.Mockito.never()).shutdownNow();
            String maps = java.nio.file.Files.readString(java.nio.file.Path.of("/proc/self/maps"));
            assertFalse(maps.contains("libduckdb") || maps.contains("hadoopfs.duckdb_extension"));
            System.out.println("FOOTER_CANCELLATION cleanup_workers_terminated=true root_bytes=0 native_engine=false");
        }
    }
}
