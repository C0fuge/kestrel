package pro.surpin.data.arrowflight.server.adapters;

import com.google.protobuf.Any;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;
import org.mockito.ArgumentCaptor;
import pro.surpin.data.arrowflight.server.model.QueryPlan;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.services.MetadataService;
import pro.surpin.data.arrowflight.server.services.QueryPlanner;

import java.util.List;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Checks decoded metadata preserves bound parameters and the prepared upload schema. */
@Tag("unit")
class DecodedDictionaryBoundSchemaTest {
    private static final String SQL = "SELECT ?::ENUM('a','b') AS label";

    /**
     * Checks bound values reach schema inference and planning unchanged in decoded mode.
     *
     * @throws Exception on producer cleanup failure
     */
    @Test
    void boundPreparedMetadataRetainsParameters() throws Exception {
        var allocator = mock(BufferAllocator.class);
        var execution = mock(ExecutionService.class);
        var planner = mock(QueryPlanner.class);
        var context = context();
        Schema result = result();
        byte[] values = {1, 2, 3};
        when(execution.completeSchema(allocator, SQL, values)).thenReturn(result);
        when(planner.planComplete(SQL, values)).thenReturn(new QueryPlan(List.of(), -1, -1));
        var command = FlightSql.CommandPreparedStatementQuery.newBuilder()
                .setPreparedStatementHandle(QueryParameters.boundHandle(SQL, values)).build();
        try (var producer = new FlightSqlProducer(null, allocator, mock(MetadataService.class), planner,
                execution, mock(ClusterService.class), "complete")) {
            Schema schema = producer.getSchemaPreparedStatement(command, context,
                    FlightDescriptor.command(Any.pack(command).toByteArray())).getSchema();
            Schema info = producer.getFlightInfoPreparedStatement(command, context,
                    FlightDescriptor.command(Any.pack(command).toByteArray())).getSchemaOptional().orElseThrow();
            assertNull(schema.getFields().get(0).getDictionary());
            assertEquals(schema, info);
            assertEquals(ArrowType.Utf8.INSTANCE, schema.getFields().get(0).getType());
            assertNotNull(result.getFields().get(0).getDictionary(), "cached logical schema remains encoded");
            verify(execution, org.mockito.Mockito.times(2)).completeSchema(allocator, SQL, values);
            verify(planner).planComplete(SQL, values);
        }
    }

    /**
     * Checks prepared creation decodes only dataset_schema and preserves parameter_schema bytes.
     *
     * @throws Exception on protocol parsing or cleanup failure
     */
    @Test
    void creationLeavesParameterSchemaUntouched() throws Exception {
        var allocator = mock(BufferAllocator.class);
        var execution = mock(ExecutionService.class);
        Schema parameters = new Schema(List.of(Field.nullable("parameter", new ArrowType.Int(32, true))));
        when(execution.completeSchema(allocator, SQL, null)).thenReturn(result());
        when(execution.completeParameterSchema(SQL)).thenReturn(parameters);
        @SuppressWarnings("unchecked")
        FlightProducer.StreamListener<Result> listener = mock(FlightProducer.StreamListener.class);
        try (var producer = new FlightSqlProducer(null, allocator, mock(MetadataService.class),
                mock(QueryPlanner.class), execution, mock(ClusterService.class), "complete")) {
            producer.createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest.newBuilder()
                    .setQuery(SQL).build(), context(), listener);
            var captured = ArgumentCaptor.forClass(Result.class);
            verify(listener).onNext(captured.capture());
            var result = Any.parseFrom(captured.getValue().getBody())
                    .unpack(FlightSql.ActionCreatePreparedStatementResult.class);
            assertEquals(com.google.protobuf.ByteString.copyFrom(parameters.serializeAsMessage()),
                    result.getParameterSchema());
            Schema dataset = Schema.deserializeMessage(result.getDatasetSchema().asReadOnlyByteBuffer());
            assertNull(dataset.getFields().get(0).getDictionary());
            verify(listener).onCompleted();
        }
    }

    /**
     * Creates one explicit decoded call context.
     *
     * @return context carrying only this request's representation
     */
    private static FlightProducer.CallContext context() {
        var context = mock(FlightProducer.CallContext.class);
        when(context.getMiddleware(ResultModeMiddleware.KEY))
                .thenReturn(new ResultModeMiddleware(null, false, null, true));
        return context;
    }

    /**
     * Creates the immutable logical dictionary value schema.
     *
     * @return enum result metadata
     */
    private static Schema result() {
        return new Schema(List.of(new Field("label", new FieldType(true, ArrowType.Utf8.INSTANCE,
                new DictionaryEncoding(1, false, new ArrowType.Int(8, false))), List.of())));
    }
}
