package pro.surpin.data.arrowflight.server.adapters;

import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.IntVector;
import org.apache.arrow.vector.VarCharVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.DictionaryEncoding;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.junit.jupiter.api.Tag;
import org.junit.jupiter.api.Test;

import java.util.List;
import java.util.Map;
import java.util.concurrent.atomic.AtomicReference;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.mockito.ArgumentMatchers.any;
import static org.mockito.ArgumentMatchers.isNull;
import static org.mockito.Mockito.doAnswer;
import static org.mockito.Mockito.doThrow;
import static org.mockito.Mockito.mock;
import static org.mockito.Mockito.verify;
import static org.mockito.Mockito.when;

/** Checks recursive result buffer ownership, dictionary values and listener semantics. */
@Tag("unit")
class DecodedDictionariesTest {
    /** Checks logical fields retain names, metadata and nullability when encodings are removed. */
    @Test
    void preservesLogicalSchema() {
        var encoding = new DictionaryEncoding(43, true, new ArrowType.Int(8, false));
        Field value = new Field("label", new FieldType(true, ArrowType.Utf8.INSTANCE, encoding,
                Map.of("field-key", "field-value")), List.of());
        Schema source = new Schema(List.of(new Field("nested", FieldType.nullable(ArrowType.List.INSTANCE),
                List.of(value))), Map.of("schema-key", "schema-value"));
        Schema decoded = DecodedDictionaries.schema(source);
        Field child = decoded.getFields().get(0).getChildren().get(0);
        assertNull(child.getDictionary());
        assertEquals(value.getName(), child.getName());
        assertEquals(value.getType(), child.getType());
        assertEquals(value.getMetadata(), child.getMetadata());
        assertEquals(value.isNullable(), child.isNullable());
        assertEquals(source.getCustomMetadata(), decoded.getCustomMetadata());
        assertNotNull(source.getFields().get(0).getChildren().get(0).getDictionary());
        assertSame(decoded, DecodedDictionaries.schema(decoded));
    }

    /** Checks the plain root and every nondata listener operation are forwarded unchanged. */
    @Test
    void forwardsPlainStreamAndFlowControl() {
        try (var allocator = new RootAllocator(1L << 20);
                var root = VectorSchemaRoot.create(new Schema(List.of(Field.nullable("n",
                        new ArrowType.Int(32, true)))), allocator)) {
            var delegate = mock(FlightProducer.ServerStreamListener.class);
            var provider = mock(DictionaryProvider.class);
            Runnable ready = () -> { };
            Runnable cancel = () -> { };
            var failure = new IllegalStateException("synthetic failure");
            when(delegate.isReady()).thenReturn(true);
            when(delegate.isCancelled()).thenReturn(true);
            try (var listener = new DecodedDictionaries(delegate, allocator);
                    ArrowBuf metadata = allocator.buffer(1)) {
                listener.setUseZeroCopy(true);
                listener.start(root, provider, IpcOption.DEFAULT);
                listener.setOnReadyHandler(ready);
                listener.setOnCancelHandler(cancel);
                assertTrue(listener.isReady());
                assertTrue(listener.isCancelled());
                listener.putNext();
                listener.putNext(metadata);
                listener.putMetadata(metadata);
                listener.error(failure);
                listener.completed();
                verify(delegate).start(root, provider, IpcOption.DEFAULT);
                verify(delegate).setUseZeroCopy(true);
                verify(delegate).setOnReadyHandler(ready);
                verify(delegate).setOnCancelHandler(cancel);
                verify(delegate).putNext();
                verify(delegate).putNext(metadata);
                verify(delegate).putMetadata(metadata);
                verify(delegate).error(failure);
                verify(delegate).completed();
            }
            root.getVector(0).allocateNew();
            assertTrue(root.getVector(0).getValueCapacity() > 0, "borrowed root remains usable");
        }
    }

    /** Checks names and both kinds of null survive live dictionary replacement across batches. */
    @Test
    void decodesValuesAndReplacementWithoutMutatingSource() {
        try (var fixture = new Fixture(false)) {
            var delegate = mock(FlightProducer.ServerStreamListener.class);
            AtomicReference<VectorSchemaRoot> sent = new AtomicReference<>();
            doAnswer(call -> {
                sent.set(call.getArgument(0));
                return null;
            })
                    .when(delegate).start(any(), isNull(), any());
            try (var listener = new DecodedDictionaries(delegate, fixture.allocator)) {
                listener.setUseZeroCopy(true);
                listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT);
                listener.setUseZeroCopy(true);
                listener.putNext();
                var output = sent.get();
                assertEquals("original", output.getSchema().getFields().get(0).getName());
                assertEquals(Map.of("field-key", "field-value"), output.getSchema().getFields().get(0).getMetadata());
                assertEquals(fixture.root.getSchema().getCustomMetadata(), output.getSchema().getCustomMetadata());
                assertEquals("a", output.getVector(0).getObject(0).toString());
                assertNull(output.getVector(0).getObject(1), "null dictionary value");
                assertNull(output.getVector(0).getObject(2), "null index");
                assertNotNull(fixture.root.getVector(0).getField().getDictionary());
                try (var replacement = new VarCharVector("new-values", fixture.allocator)) {
                    replacement.allocateNew();
                    replacement.setSafe(0, new byte[]{'b'});
                    replacement.setNull(1);
                    replacement.setValueCount(2);
                    fixture.provider.put(new Dictionary(replacement, fixture.encoding));
                    listener.putNext();
                    assertEquals("b", output.getVector(0).getObject(0).toString());
                    fixture.provider.put(new Dictionary(fixture.values, fixture.encoding));
                }
                verify(delegate, org.mockito.Mockito.times(2)).setUseZeroCopy(false);
                assertNull(output.getSchema().getFields().get(0).getDictionary());
            }
        }
    }

    /** Checks invalid positive and negative indices are rejected without leaking output buffers. */
    @Test
    void rejectsOutOfRangeIndices() {
        for (boolean signed : new boolean[]{false, true}) {
            try (var fixture = new Fixture(signed);
                    var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                            fixture.allocator)) {
                listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT);
                ((BaseIntVector) fixture.root.getVector(0)).setWithPossibleTruncate(0, signed ? -1 : 2);
                assertThrows(IllegalArgumentException.class, listener::putNext);
            }
        }
    }

    /** Checks a missing provider and a missing dictionary fail before starting output. */
    @Test
    void rejectsMissingDictionaries() {
        try (var fixture = new Fixture(false)) {
            try (var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                    fixture.allocator)) {
                assertThrows(IllegalArgumentException.class,
                        () -> listener.start(fixture.root, null, IpcOption.DEFAULT));
            }
            try (var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                    fixture.allocator)) {
                var failure = assertThrows(IllegalArgumentException.class,
                        () -> listener.start(fixture.root, mock(DictionaryProvider.class), IpcOption.DEFAULT));
                assertTrue(failure.getMessage().toLowerCase(java.util.Locale.ROOT).contains("dictionary"));
                assertTrue(fixture.allocator.getChildAllocators().isEmpty());
            }
        }
    }

    /** Checks a dictionary disappearing after start is diagnosed without leaking the previous batch. */
    @Test
    void rejectsDictionaryRemovedAfterStart() {
        try (var fixture = new Fixture(false)) {
            var provider = mock(DictionaryProvider.class);
            var current = new AtomicReference<>(new Dictionary(fixture.values, fixture.encoding));
            when(provider.lookup(43)).thenAnswer(call -> current.get());
            try (var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                    fixture.allocator)) {
                listener.start(fixture.root, provider, IpcOption.DEFAULT);
                listener.putNext();
                current.set(null);
                assertEquals("Result dictionary is missing",
                        assertThrows(IllegalArgumentException.class, listener::putNext).getMessage());
            }
        }
    }

    /** Checks a changed dictionary value type is refused before incompatible buffers are loaded. */
    @Test
    void rejectsChangingValueType() {
        try (var fixture = new Fixture(false);
                var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                        fixture.allocator);
                var replacement = new IntVector("changed-type", fixture.allocator)) {
            listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT);
            replacement.allocateNew();
            replacement.setSafe(0, 7);
            replacement.setSafe(1, 8);
            replacement.setValueCount(2);
            fixture.provider.put(new Dictionary(replacement, fixture.encoding));
            assertThrows(IllegalArgumentException.class, listener::putNext);
            fixture.provider.put(new Dictionary(fixture.values, fixture.encoding));
        }
    }

    /** Checks failing transport start and data send both retain the error and release owned buffers. */
    @Test
    void closesAfterTransportFailures() {
        for (boolean start : new boolean[]{true, false}) {
            try (var fixture = new Fixture(false)) {
                var delegate = mock(FlightProducer.ServerStreamListener.class);
                var failure = new IllegalStateException("synthetic transport failure");
                if (start) {
                    doThrow(failure).when(delegate).start(any(), isNull(), any());
                } else {
                    doThrow(failure).when(delegate).putNext();
                }
                try (var listener = new DecodedDictionaries(delegate, fixture.allocator)) {
                    if (start) {
                        assertSame(failure, assertThrows(IllegalStateException.class,
                                () -> listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT)));
                    } else {
                        listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT);
                        assertSame(failure, assertThrows(IllegalStateException.class, listener::putNext));
                    }
                }
            }
        }
    }

    /** Checks stream lifetime is singular and target cleanup is idempotent. */
    @Test
    void rejectsRepeatedStartAndUseAfterClose() {
        try (var fixture = new Fixture(false)) {
            var listener = new DecodedDictionaries(mock(FlightProducer.ServerStreamListener.class),
                    fixture.allocator);
            assertThrows(IllegalStateException.class, listener::putNext);
            listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT);
            assertThrows(IllegalStateException.class,
                    () -> listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT));
            listener.putNext();
            listener.close();
            listener.close();
            assertThrows(IllegalStateException.class, listener::putNext);
            assertThrows(IllegalStateException.class,
                    () -> listener.start(fixture.root, fixture.provider, IpcOption.DEFAULT));
        }
    }

    /** Owns one synthetic encoded result and its differently named value vector. */
    private static final class Fixture implements AutoCloseable {
        private final RootAllocator allocator = new RootAllocator(4L << 20);
        private final DictionaryEncoding encoding;
        private final VectorSchemaRoot root;
        private final VarCharVector values;
        private final DictionaryProvider.MapDictionaryProvider provider;

        /**
         * Creates nullable dictionary values and indices in a bounded allocator.
         *
         * @param signed whether indices use signed Int32 rather than UInt8
         */
        Fixture(boolean signed) {
            var type = new ArrowType.Int(signed ? 32 : 8, signed);
            encoding = new DictionaryEncoding(43, true, type);
            var field = new Field("original", new FieldType(true, type, encoding,
                    Map.of("field-key", "field-value")), List.of());
            root = VectorSchemaRoot.create(new Schema(List.of(field), Map.of("schema-key", "schema-value")),
                    allocator);
            values = new VarCharVector("different-dictionary-name", allocator);
            values.allocateNew();
            values.setSafe(0, new byte[]{'a'});
            values.setNull(1);
            values.setValueCount(2);
            provider = new DictionaryProvider.MapDictionaryProvider(new Dictionary(values, encoding));
            var indices = (BaseIntVector) root.getVector(0);
            root.getVector(0).allocateNew();
            indices.setWithPossibleTruncate(0, 0);
            indices.setWithPossibleTruncate(1, 1);
            root.getVector(0).setNull(2);
            root.setRowCount(3);
        }

        @Override
        public void close() {
            root.close();
            provider.close();
            values.close();
            assertEquals(0, allocator.getAllocatedMemory(), "all owned vectors released");
            allocator.close();
        }
    }
}
