package pro.surpin.data.arrowflight.server;

import java.lang.reflect.Field;
import java.util.List;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.arrow.flight.FlightClient;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpFlightProducer;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.storage.StoreRegistry;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.spy;
import static org.mockito.Mockito.when;

/** Diagnoses actual stop ordering with real transport and an explicitly held synchronous producer. */
@Tag("unit")
class ProductionStopReturnOrderTest {
    /** Retains dependencies while an exact owned Flight worker returns after a zero-budget caller. */
    @Test
    void disabledDrainDefersDependenciesUntilProducerReturn() throws Exception {
        try (var fixture = new Fixture(0)) {
            fixture.readCompletedAnswer();
            assertFalse(fixture.owner.awaitStop(0, TimeUnit.NANOSECONDS));
            assertTrue(fixture.server.awaitTermination(5, TimeUnit.SECONDS));
            assertFalse(fixture.returned.get());
            assertFalse(fixture.owner.stopAsync().toCompletableFuture().isDone());
            assertTrue(fixture.closes.isEmpty());
            assertTrue(fixture.allocator.getAllocatedMemory() > 0);
            fixture.release.countDown();
            fixture.owner.stopAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(List.of("execution:true", "adapter:true", "store:true", "allocator:true"), fixture.closes);
            System.out.println("STOP_SAFETY drain=disabled pending_retained=true late_return_cleanup_once=true");
        }
    }

    /** Concurrent callers and a cancelled copied future cannot duplicate or cancel shared cleanup. */
    @Test
    void repeatedConcurrentCallersShareCleanupAndIgnoreCopiedCancellation() throws Exception {
        try (var fixture = new Fixture(0)) {
            fixture.readCompletedAnswer();
            var shared = fixture.owner.stopAsync();
            var copied = shared.toCompletableFuture();
            assertTrue(copied.cancel(true));
            var callers = Executors.newFixedThreadPool(2);
            try {
                var calls = java.util.stream.IntStream.range(0, 6)
                        .mapToObj(i -> callers.submit(fixture.owner::stopAsync)).toList();
                for (var call : calls) {
                    assertSame(shared, call.get(5, TimeUnit.SECONDS));
                }
            } finally {
                callers.shutdownNow();
                assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
            }
            assertTrue(fixture.closes.isEmpty());
            fixture.release.countDown();
            shared.toCompletableFuture().get(5, TimeUnit.SECONDS);
            fixture.owner.stop();
            assertEquals(4, fixture.closes.size());
        }
    }

    /** A blocked dependent close stays pending and is not retried by concurrent stop callers. */
    @Test
    void blockedDependentCloseKeepsCompletionPendingAndRunsOnlyOnce() throws Exception {
        try (var fixture = new Fixture(0)) {
            fixture.readCompletedAnswer();
            var closeEntered = new CountDownLatch(1);
            var closeReleased = new CountDownLatch(1);
            var attempts = new java.util.concurrent.atomic.AtomicInteger();
            doAnswer(call -> {
                fixture.closes.add("execution:" + fixture.returned.get());
                attempts.incrementAndGet();
                closeEntered.countDown();
                assertTrue(closeReleased.await(5, TimeUnit.SECONDS), "dependent close barrier released");
                return null;
            }).when(fixture.execution).close();
            var shared = fixture.owner.stopAsync();
            fixture.release.countDown();
            try {
                assertTrue(closeEntered.await(5, TimeUnit.SECONDS), "coordinator entered dependent close");
                assertTrue(fixture.returned.get(), "Flight scope returned before dependent close");
                assertFalse(fixture.owner.awaitStop(0, TimeUnit.NANOSECONDS));
                assertFalse(shared.toCompletableFuture().isDone());
                var callers = Executors.newFixedThreadPool(2);
                try {
                    var calls = java.util.stream.IntStream.range(0, 4)
                            .mapToObj(i -> callers.submit(() -> fixture.owner.awaitStop(0, TimeUnit.NANOSECONDS)))
                            .toList();
                    for (var call : calls) {
                        assertFalse(call.get(5, TimeUnit.SECONDS));
                    }
                    assertSame(shared, fixture.owner.stopAsync());
                } finally {
                    callers.shutdownNow();
                    assertTrue(callers.awaitTermination(5, TimeUnit.SECONDS));
                }
                assertEquals(1, attempts.get());
                assertEquals(List.of("execution:true"), fixture.closes);
                assertFalse(shared.toCompletableFuture().isDone());
                System.out.println("STOP_BLOCKED_CLOSE pending=true attempts=1 later_dependencies_closed=false");
            } finally {
                closeReleased.countDown();
            }
            shared.toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(1, attempts.get());
            assertEquals(List.of("execution:true", "adapter:true", "store:true", "allocator:true"), fixture.closes);
            System.out.println("STOP_BLOCKED_CLOSE released=true completion=success attempts=1");
        }
    }

    /** An interrupted waiter retains its flag without cancelling another caller's eventual cleanup. */
    @Test
    void interruptedWaiterLeavesSharedCleanupAlive() throws Exception {
        try (var fixture = new Fixture(0)) {
            fixture.readCompletedAnswer();
            try {
                Thread.currentThread().interrupt();
                assertFalse(fixture.owner.awaitStop(5, TimeUnit.SECONDS));
                assertTrue(Thread.currentThread().isInterrupted());
            } finally {
                Thread.interrupted();
            }
            assertFalse(fixture.owner.stopAsync().toCompletableFuture().isDone());
            assertTrue(fixture.closes.isEmpty());
            fixture.release.countDown();
            fixture.owner.stopAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(4, fixture.closes.size());
        }
    }

    /** Close failures and a later coordinator interruption preserve every subsequent safe close attempt. */
    @Test
    void closeFailuresRemainPrimaryAndSuppressedWithoutSkippingLaterCloses() throws Exception {
        try (var fixture = new Fixture(0)) {
            fixture.readCompletedAnswer();
            RuntimeException first = new IllegalStateException("first execution close");
            InterruptedException interrupted = new InterruptedException("later authorization close");
            RuntimeException last = new IllegalArgumentException("last adapter close");
            doAnswer(call -> {
                fixture.closes.add("execution:" + fixture.returned.get());
                throw first;
            }).when(fixture.execution).close();
            doAnswer(call -> {
                throw interrupted;
            }).when(fixture.authorization).close();
            doAnswer(call -> {
                fixture.closes.add("adapter:" + fixture.returned.get());
                throw last;
            }).when(fixture.adapter).close();
            var completion = fixture.owner.stopAsync().toCompletableFuture();
            fixture.release.countDown();
            var failed = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> completion.get(5, TimeUnit.SECONDS));
            assertSame(first, failed.getCause());
            assertEquals(List.of(interrupted, last), List.of(first.getSuppressed()));
            assertEquals(List.of("execution:true", "adapter:true", "store:true", "allocator:true"), fixture.closes);
        }
    }

    /** Drain and metrics errors still stop real transport before deferred dependency cleanup. */
    @Test
    void earlyStageFailuresDoNotSkipTransportShutdown() throws Exception {
        try (var fixture = new Fixture(5)) {
            fixture.readCompletedAnswer();
            var metrics = mock(pro.surpin.data.arrowflight.server.metrics.MetricsService.class);
            RuntimeException first = new IllegalStateException("metrics close");
            RuntimeException later = new IllegalStateException("cluster deregister");
            doAnswer(call -> {
                throw first;
            }).when(metrics).close();
            doAnswer(call -> {
                throw later;
            }).when(fixture.cluster).deregister();
            field(fixture.owner, "metricsService").set(fixture.owner, metrics);
            var completion = fixture.owner.stopAsync().toCompletableFuture();
            assertTrue(fixture.server.awaitTermination(5, TimeUnit.SECONDS));
            assertTrue(fixture.closes.isEmpty());
            fixture.release.countDown();
            var failed = assertThrows(java.util.concurrent.ExecutionException.class,
                    () -> completion.get(5, TimeUnit.SECONDS));
            assertSame(first, failed.getCause());
            assertEquals(List.of(later), List.of(first.getSuppressed()));
            assertEquals(4, fixture.closes.size());
        }
    }

    /** A never-started owner stops its eager executor and cannot restart or start twice. */
    @Test
    void noComponentStopAndSingleUseStartupAreExplicit() throws Exception {
        var owner = new HadoopArrowFlightServer();
        var executor = (ExecutorService) field(owner, "flightExecutor").get(owner);
        try {
            owner.stopAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(executor.isTerminated());
            assertThrows(IllegalStateException.class, () -> owner.start());
            owner.stop();
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /** A real early initialization failure releases the handoff without opening native services. */
    @Test
    void failedInitializationReleasesStartupHandoff() throws Exception {
        var owner = new HadoopArrowFlightServer();
        var executor = (ExecutorService) field(owner, "flightExecutor").get(owner);
        try {
            assertThrows(NumberFormatException.class, () -> owner.start("--port", "invalid-port"));
            owner.stopAsync().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertTrue(executor.isTerminated());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
        }
    }

    /** A late startup publication is inspected only after initialization's explicit handoff. */
    @Test
    void stopDuringStartupWaitsForHandoffWithoutClosingLateResources() throws Exception {
        try (var fixture = new Fixture(0)) {
            Object lateComponent = field(fixture.owner, "component").get(fixture.owner);
            field(fixture.owner, "component").set(fixture.owner, null);
            fixture.owner.beginStartup();
            assertThrows(IllegalStateException.class, fixture.owner::beginStartup);
            var completion = fixture.owner.stopAsync().toCompletableFuture();
            assertTrue(fixture.gateClosed.await(5, TimeUnit.SECONDS));
            assertFalse(completion.isDone());
            assertTrue(fixture.closes.isEmpty());
            field(fixture.owner, "component").set(fixture.owner, lateComponent);
            fixture.owner.finishStartup();
            completion.get(5, TimeUnit.SECONDS);
            assertEquals(4, fixture.closes.size());
        }
    }

    /** Confirms successful gated drain preserves the synchronous producer-return boundary. */
    @Test
    void successfulGatedDrainWaitsForProducerReturn() throws Exception {
        try (var fixture = new Fixture(5)) {
            fixture.readCompletedAnswer();
            Future<?> stopping = fixture.coordinator.submit(fixture.owner::stop);
            assertTrue(fixture.gateClosed.await(5, TimeUnit.SECONDS), "actual stop entered gated drain");
            assertEquals(1, fixture.gate.running());
            assertFalse(fixture.returned.get());
            assertFalse(stopping.isDone());
            assertTrue(fixture.closes.isEmpty());
            fixture.release.countDown();
            assertTrue(fixture.producerReturned.await(5, TimeUnit.SECONDS));
            stopping.get(5, TimeUnit.SECONDS);
            assertEquals(0, fixture.gate.running());
            assertEquals(List.of("execution:true", "adapter:true", "store:true", "allocator:true"), fixture.closes);
            assertTrue(fixture.flightExecutor.awaitTermination(5, TimeUnit.SECONDS));
            System.out.println("STOP_ORDER drain=gated producer_returned=true gate_running=0 closes=" + fixture.closes);
        }
    }

    /** Owns only this diagnostic's real transport, buffers and exact executor threads. */
    private static final class Fixture implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(8L << 20);
        private final HadoopArrowFlightServer owner = new HadoopArrowFlightServer();
        private final ExecutorService flightExecutor;
        private final ExecutorService coordinator = Executors.newSingleThreadExecutor();
        private final CountDownLatch terminalSent = new CountDownLatch(1);
        private final CountDownLatch release = new CountDownLatch(1);
        private final CountDownLatch producerReturned = new CountDownLatch(1);
        private final CountDownLatch gateClosed = new CountDownLatch(1);
        private final AtomicBoolean returned = new AtomicBoolean();
        private final List<String> closes = new CopyOnWriteArrayList<>();
        private final ExecutionService execution = mock(ExecutionService.class);
        private final DuckDbAdapter adapter = mock(DuckDbAdapter.class);
        private final FlightAuthorization authorization = mock(FlightAuthorization.class);
        private final ClusterService cluster = mock(ClusterService.class);
        private final StopGate gate;
        private final FlightServer server;
        private final FlightClient client;
        private final String previousDrain = System.getProperty("shutdownDrainSeconds");
        private final Logger logger = Logger.getLogger("io.grpc.netty");
        private final Level previousLevel = logger.getLevel();

        /**
         * Injects real transport and exact owner executor, with observational dependent-close mocks.
         *
         * @param drainSeconds existing production drain configuration
         * @throws Exception on setup failure
         */
        Fixture(int drainSeconds) throws Exception {
            System.setProperty("shutdownDrainSeconds", Integer.toString(drainSeconds));
            flightExecutor = (ExecutorService) field(owner, "flightExecutor").get(owner);
            gate = spy((StopGate) field(owner, "stopGate").get(owner));
            doAnswer(call -> {
                call.callRealMethod();
                gateClosed.countDown();
                return null;
            }).when(gate).close();
            field(owner, "stopGate").set(owner, gate);
            var store = mock(StoreRegistry.class);
            var observedAllocator = mock(BufferAllocator.class);
            doAnswer(call -> {
                closes.add("execution:" + returned.get());
                return null;
            }).when(execution).close();
            doAnswer(call -> {
                closes.add("adapter:" + returned.get());
                return null;
            }).when(adapter).close();
            doAnswer(call -> {
                closes.add("store:" + returned.get());
                return null;
            }).when(store).close();
            doAnswer(call -> {
                closes.add("allocator:" + returned.get());
                return null;
            }).when(observedAllocator).close();
            var component = mock(ServerComponent.class);
            when(component.executionService()).thenReturn(execution);
            when(component.duckDb()).thenReturn(adapter);
            when(component.storeRegistry()).thenReturn(store);
            when(component.allocator()).thenReturn(observedAllocator);
            when(component.authorization()).thenReturn(authorization);
            when(component.clusterService()).thenReturn(cluster);
            field(owner, "component").set(owner, component);
            var producer = new NoOpFlightProducer() {
                @Override
                public void getStream(FlightProducer.CallContext context, Ticket ticket,
                        FlightProducer.ServerStreamListener listener) {
                    try (var child = allocator.newChildAllocator("held-stop-order", 0, 1L << 20);
                            var root = VectorSchemaRoot.of(new IntVector("v", child))) {
                        IntVector vector = (IntVector) root.getVector(0);
                        vector.allocateNew(1);
                        vector.setSafe(0, 123);
                        root.setRowCount(1);
                        listener.start(root);
                        listener.putNext();
                        listener.completed();
                        terminalSent.countDown();
                        assertTrue(release.await(10, TimeUnit.SECONDS), "producer-return barrier released");
                    } catch (InterruptedException error) {
                        Thread.currentThread().interrupt();
                        throw new AssertionError("controlled producer interrupted", error);
                    } finally {
                        returned.set(true);
                        producerReturned.countDown();
                    }
                }
            };
            server = FlightServer.builder(allocator, Location.forGrpcInsecure("localhost", 0), producer)
                    .executor(flightExecutor)
                    .transportHint("grpc.builderConsumer",
                            (java.util.function.Consumer<io.grpc.netty.NettyServerBuilder>) builder -> builder.intercept(gate))
                    .build().start();
            field(owner, "server").set(owner, server);
            client = FlightClient.builder(allocator, Location.forGrpcInsecure("localhost", server.getPort())).build();
        }

        /**
         * Checks exact one-batch values and terminal response while the producer owner is still held.
         *
         * @throws Exception on transport or oracle failure
         */
        private void readCompletedAnswer() throws Exception {
            try (var stream = client.getStream(new Ticket(new byte[] {1}))) {
                assertTrue(stream.next());
                assertEquals(1, stream.getRoot().getRowCount());
                assertEquals("v", stream.getRoot().getSchema().getFields().get(0).getName());
                assertEquals(123, stream.getRoot().getVector(0).getObject(0));
                assertFalse(stream.next(), "exactly one batch and successful terminal response");
            }
            assertTrue(terminalSent.await(5, TimeUnit.SECONDS));
            assertFalse(returned.get());
            assertEquals(1, gate.running(), "terminal callback remains serialized behind held DoGet");
        }

        @Override
        public void close() throws Exception {
            release.countDown();
            Throwable first = null;
            boolean interrupted = Thread.interrupted();
            for (AutoCloseable action : List.<AutoCloseable>of(
                    () -> owner.stopAsync().handle((value, failure) -> null).toCompletableFuture().get(5, TimeUnit.SECONDS),
                    client::close, server::close,
                    () -> stop(flightExecutor), () -> stop(coordinator),
                    () -> assertEquals(0, allocator.getAllocatedMemory(), "all real fixture buffers released"),
                    allocator::close)) {
                try {
                    action.close();
                } catch (Exception | Error error) {
                    interrupted |= error instanceof InterruptedException;
                    if (first == null) {
                        first = error;
                    } else if (first != error) {
                        first.addSuppressed(error);
                    }
                }
            }
            logger.setLevel(previousLevel);
            if (previousDrain == null) {
                System.clearProperty("shutdownDrainSeconds");
            } else {
                System.setProperty("shutdownDrainSeconds", previousDrain);
            }
            if (interrupted) {
                Thread.currentThread().interrupt();
            }
            if (first instanceof Exception error) {
                throw error;
            }
            if (first instanceof Error error) {
                throw error;
            }
            String maps = java.nio.file.Files.readString(java.nio.file.Path.of("/proc/self/maps"));
            assertFalse(maps.contains("libduckdb") || maps.contains("hadoopfs.duckdb_extension"));
            System.out.println("STOP_ORDER cleanup_root_bytes=0 duckdb_native_mapped=false");
        }

        /**
         * Stops one exact owned pool, joining with a deadline.
         *
         * @param executor exact fixture-owned executor
         * @throws InterruptedException on interrupted join
         */
        private static void stop(ExecutorService executor) throws InterruptedException {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS), "owned worker terminated");
        }
    }

    /**
     * Opens an existing owner field without changing production lifecycle code.
     *
     * @param owner isolated owner instance
     * @param name field name
     * @return accessible field
     * @throws Exception on reflection failure
     */
    private static Field field(Object owner, String name) throws Exception {
        Field field = owner.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
