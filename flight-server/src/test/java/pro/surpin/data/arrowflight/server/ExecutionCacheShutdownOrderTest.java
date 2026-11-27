package pro.surpin.data.arrowflight.server;

import java.lang.reflect.Field;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.logging.Level;
import java.util.logging.Logger;

import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.memory.BufferAllocator;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import pro.surpin.data.arrowflight.server.adapters.DuckDbAdapter;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.DistributedComplete;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.storage.StoreRegistry;

import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.Mockito.inOrder;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.when;

/** Checks production stop closes query-owned copies before their adapter and stores. */
@Tag("unit")
class ExecutionCacheShutdownOrderTest {
    /**
     * Checks cache teardown follows transport termination and precedes temp and storage teardown.
     *
     * @throws Exception on fixture setup or teardown failure
     */
    @Test
    void stopClosesCacheBetweenTransportAndAdapter() throws Exception {
        String oldDrain = System.getProperty("shutdownDrainSeconds");
        Logger logger = Logger.getLogger("io.grpc.netty");
        Level oldLevel = logger.getLevel();
        HadoopArrowFlightServer owner = new HadoopArrowFlightServer();
        ExecutorService executor = (ExecutorService) field(owner, "flightExecutor").get(owner);
        FlightServer flight = mock(FlightServer.class);
        ServerComponent component = mock(ServerComponent.class);
        DistributedComplete distributed = mock(DistributedComplete.class);
        ExecutionService execution = mock(ExecutionService.class);
        DuckDbAdapter adapter = mock(DuckDbAdapter.class);
        StoreRegistry stores = mock(StoreRegistry.class);
        when(component.executionService()).thenReturn(execution);
        when(component.duckDb()).thenReturn(adapter);
        when(component.storeRegistry()).thenReturn(stores);
        when(component.authorization()).thenReturn(mock(FlightAuthorization.class));
        when(component.clusterService()).thenReturn(mock(ClusterService.class));
        when(component.allocator()).thenReturn(mock(BufferAllocator.class));
        field(owner, "server").set(owner, flight);
        field(owner, "component").set(owner, component);
        field(owner, "distributedComplete").set(owner, distributed);
        try {
            System.setProperty("shutdownDrainSeconds", "0");
            owner.stop();
            var ordered = inOrder(flight, distributed, execution, adapter, stores);
            ordered.verify(flight).shutdown();
            ordered.verify(flight).close();
            ordered.verify(distributed).close();
            ordered.verify(execution).close();
            ordered.verify(adapter).close();
            ordered.verify(stores).close();
            assertTrue(executor.isShutdown());
        } finally {
            executor.shutdownNow();
            assertTrue(executor.awaitTermination(5, TimeUnit.SECONDS));
            logger.setLevel(oldLevel);
            if (oldDrain == null) {
                System.clearProperty("shutdownDrainSeconds");
            } else {
                System.setProperty("shutdownDrainSeconds", oldDrain);
            }
        }
    }

    /**
     * Resolves one field of the isolated server fixture.
     *
     * @param instance fixture owner
     * @param name private field name
     * @return accessible fixture field
     * @throws Exception on reflection failure
     */
    private static Field field(Object instance, String name) throws Exception {
        Field field = instance.getClass().getDeclaredField(name);
        field.setAccessible(true);
        return field;
    }
}
