package pro.surpin.data.arrowflight.server.adapters;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.anyString;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.never;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

import java.io.IOException;
import java.io.UncheckedIOException;
import java.util.List;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.FlightStatusCode;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;

import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.services.MetadataService;
import pro.surpin.data.arrowflight.server.services.QueryPlanner;

/** Checks a complete prepare consumes one metadata pair and preserves refusal statuses. */
@Tag("unit")
class PreparedMetadataTest {

    /**
     * Uses one paired description and keeps parameter bytes and the parameterized handle.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void completePrepareUsesOneMetadataPair() throws Exception {
        String sql = "SELECT id FROM s.t WHERE id = ?";
        var allocator = mock(BufferAllocator.class);
        var execution = mock(ExecutionService.class);
        Schema result = new Schema(List.of(Field.nullable("id", new ArrowType.Int(64, true))));
        Schema parameters = new Schema(List.of(Field.nullable("parameter_1", new ArrowType.Int(32, true))));
        when(execution.completePreparedSchemas(allocator, sql))
                .thenReturn(new DuckDbAdapter.PreparedSchemas(result, parameters));
        @SuppressWarnings("unchecked")
        FlightProducer.StreamListener<Result> listener = mock(FlightProducer.StreamListener.class);
        try (var producer = producer(allocator, execution)) {
            producer.createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest.newBuilder()
                    .setQuery(sql).build(), null, listener);
            var response = ArgumentCaptor.forClass(Result.class);
            verify(listener).onNext(response.capture());
            var prepared = Any.parseFrom(response.getValue().getBody())
                    .unpack(FlightSql.ActionCreatePreparedStatementResult.class);
            assertEquals(result, Schema.deserializeMessage(prepared.getDatasetSchema().asReadOnlyByteBuffer()));
            assertEquals(ByteString.copyFrom(parameters.serializeAsMessage()), prepared.getParameterSchema());
            var handle = QueryParameters.parseHandle(prepared.getPreparedStatementHandle());
            assertEquals(sql, handle.sql());
            assertNotNull(handle.statementId());
            verify(execution).completePreparedSchemas(allocator, sql);
            verify(execution, never()).completeSchema(any(), anyString(), any());
            verify(execution, never()).completeParameterSchema(anyString());
            verify(listener).onCompleted();
        }
    }

    /**
     * Maps paired failures to the same statuses as the existing complete describe calls.
     *
     * @throws Exception on metadata or fixture failure
     */
    @Test
    void pairedFailuresKeepCompleteDescribeStatuses() throws Exception {
        List<RuntimeException> failures = List.of(
                new IllegalArgumentException("Binder Error: unknown column"),
                new IllegalArgumentException("Catalog Error: missing table"),
                new UncheckedIOException(new IOException("catalog unavailable")),
                new IllegalStateException("unexpected failure"));
        List<FlightStatusCode> statuses = List.of(FlightStatusCode.INVALID_ARGUMENT, FlightStatusCode.NOT_FOUND,
                FlightStatusCode.UNAVAILABLE, FlightStatusCode.INTERNAL);
        for (int i = 0; i < failures.size(); i++) {
            var allocator = mock(BufferAllocator.class);
            var execution = mock(ExecutionService.class);
            when(execution.completePreparedSchemas(allocator, "SELECT 1")).thenThrow(failures.get(i));
            @SuppressWarnings("unchecked")
            FlightProducer.StreamListener<Result> listener = mock(FlightProducer.StreamListener.class);
            try (var producer = producer(allocator, execution)) {
                producer.createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest.newBuilder()
                        .setQuery("SELECT 1").build(), null, listener);
                var error = ArgumentCaptor.forClass(Throwable.class);
                verify(listener).onError(error.capture());
                FlightRuntimeException failure = assertInstanceOf(FlightRuntimeException.class, error.getValue());
                assertEquals(statuses.get(i), failure.status().code());
                verify(listener, never()).onNext(any());
                verify(listener, never()).onCompleted();
            }
        }
    }

    /**
     * Makes a complete-mode producer without opening a transport server.
     *
     * @param allocator mock allocator
     * @param execution description service
     * @return producer
     */
    private static FlightSqlProducer producer(BufferAllocator allocator, ExecutionService execution) {
        return new FlightSqlProducer(null, allocator, mock(MetadataService.class), mock(QueryPlanner.class),
                execution, mock(ClusterService.class), "complete");
    }
}
