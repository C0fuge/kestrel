package pro.surpin.data.arrowflight.server.adapters;

import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.BaseIntVector;
import org.apache.arrow.vector.FieldVector;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.dictionary.Dictionary;
import org.apache.arrow.vector.dictionary.DictionaryEncoder;
import org.apache.arrow.vector.dictionary.DictionaryProvider;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;
import org.apache.arrow.vector.util.DictionaryUtility;

import java.util.HashSet;
import java.util.List;
import java.util.Set;

/** Sends explicitly requested query results with dictionary values in ordinary Arrow vectors. */
final class DecodedDictionaries implements FlightProducer.ServerStreamListener, AutoCloseable {
    private final FlightProducer.ServerStreamListener delegate;
    private final BufferAllocator allocator;
    private VectorSchemaRoot source;
    private DictionaryProvider dictionaries;
    private VectorSchemaRoot output;
    private BufferAllocator outputAllocator;
    private boolean started;
    private boolean closed;

    /**
     * Creates the scoped final stream converter.
     *
     * @param delegate final offset guard and transport listener
     * @param allocator parent allocator for owned result buffers
     */
    DecodedDictionaries(FlightProducer.ServerStreamListener delegate, BufferAllocator allocator) {
        this.delegate = delegate;
        this.allocator = allocator;
    }

    /**
     * Removes dictionary encodings from an already message-format result schema.
     *
     * @param schema schema with dictionary value types
     * @return original schema when plain, otherwise its decoded representation
     */
    static Schema schema(Schema schema) {
        if (schema.getFields().stream().noneMatch(DictionaryUtility::needConvertToMessageFormat)) {
            return schema;
        }
        return new Schema(schema.getFields().stream().map(DecodedDictionaries::field).toList(),
                schema.getCustomMetadata());
    }

    /**
     * Retains a message field's name, value type and metadata without its encoding.
     *
     * @param field message-format field
     * @return decoded field
     */
    private static Field field(Field field) {
        return new Field(field.getName(), new FieldType(field.isNullable(), field.getType(), null,
                field.getMetadata()), field.getChildren().stream().map(DecodedDictionaries::field).toList());
    }

    @Override
    public void start(VectorSchemaRoot root, DictionaryProvider provider, IpcOption option) {
        requireOpen();
        if (started) {
            throw new IllegalStateException("Flight result stream was already started");
        }
        started = true;
        source = root;
        dictionaries = provider;
        if (root.getSchema().getFields().stream().noneMatch(DictionaryUtility::needConvertToMessageFormat)) {
            delegate.start(root, provider, option);
            return;
        }
        if (provider == null) {
            throw new IllegalArgumentException("Result dictionary provider is missing");
        }
        Set<Long> ids = new HashSet<>();
        Schema message = new Schema(root.getSchema().getFields().stream()
                .map(value -> DictionaryUtility.toMessageFormat(value, provider, ids)).toList(),
                root.getSchema().getCustomMetadata());
        outputAllocator = allocator.newChildAllocator("decoded-dictionaries", 0, allocator.getLimit());
        output = VectorSchemaRoot.create(schema(message), outputAllocator);
        delegate.setUseZeroCopy(false);
        delegate.start(output, null, option);
    }

    @Override
    public void putNext() {
        load();
        delegate.putNext();
    }

    @Override
    public void putNext(ArrowBuf metadata) {
        load();
        delegate.putNext(metadata);
    }

    /** Loads one owned decoded batch before its ordinary IPC send. */
    private void load() {
        requireOpen();
        if (!started) {
            throw new IllegalStateException("Flight result stream has not started");
        }
        if (output == null) {
            return;
        }
        output.clear();
        for (int i = 0; i < source.getFieldVectors().size(); i++) {
            load(source.getVector(i), output.getVector(i), dictionaries, outputAllocator);
        }
        output.setRowCount(source.getRowCount());
    }

    /**
     * Retains one node's buffers and recursively decodes its dictionary children.
     *
     * @param source borrowed source vector
     * @param target vector defined by the original output field
     * @param provider live dictionaries for this batch
     * @param allocator owner of decoded value buffers
     */
    private static void load(FieldVector source, FieldVector target, DictionaryProvider provider,
            BufferAllocator allocator) {
        if (source.getField().getDictionary() != null) {
            Dictionary dictionary = provider == null ? null
                    : provider.lookup(source.getField().getDictionary().getId());
            if (dictionary == null) {
                throw new IllegalArgumentException("Result dictionary is missing");
            }
            if (!(source instanceof BaseIntVector indices)) {
                throw new IllegalArgumentException("Result dictionary indices are not integers");
            }
            for (int i = 0; i < indices.getValueCount(); i++) {
                if (!indices.isNull(i)) {
                    long index = indices.getValueAsLong(i);
                    if (index < 0 || index >= dictionary.getVector().getValueCount()) {
                        throw new IllegalArgumentException("Result dictionary index is out of bounds");
                    }
                }
            }
            try (FieldVector decoded = (FieldVector) DictionaryEncoder.decode(source, dictionary, allocator)) {
                load(decoded, target, provider, allocator);
            }
            return;
        }
        List<FieldVector> sourceChildren = source.getChildrenFromFields();
        List<FieldVector> targetChildren = target.getChildrenFromFields();
        if (!source.getField().getType().equals(target.getField().getType())
                || sourceChildren.size() != targetChildren.size()) {
            throw new IllegalArgumentException("Result dictionary value type changed");
        }
        target.loadFieldBuffers(new ArrowFieldNode(source.getValueCount(), source.getNullCount()),
                source.getFieldBuffers());
        for (int i = 0; i < sourceChildren.size(); i++) {
            load(sourceChildren.get(i), targetChildren.get(i), provider, allocator);
        }
    }

    @Override
    public boolean isReady() {
        return delegate.isReady();
    }

    @Override
    public boolean isCancelled() {
        return delegate.isCancelled();
    }

    @Override
    public void setOnReadyHandler(Runnable handler) {
        delegate.setOnReadyHandler(handler);
    }

    @Override
    public void setOnCancelHandler(Runnable handler) {
        delegate.setOnCancelHandler(handler);
    }

    @Override
    public void setUseZeroCopy(boolean enabled) {
        delegate.setUseZeroCopy(output == null && enabled);
    }

    @Override
    public void putMetadata(ArrowBuf metadata) {
        delegate.putMetadata(metadata);
    }

    @Override
    public void error(Throwable error) {
        delegate.error(error);
    }

    @Override
    public void completed() {
        delegate.completed();
    }

    /** Rejects an attempt to reuse released result buffers. */
    private void requireOpen() {
        if (closed) {
            throw new IllegalStateException("Flight result stream was closed");
        }
    }

    @Override
    public void close() {
        if (closed) {
            return;
        }
        closed = true;
        RuntimeException first = null;
        try {
            if (output != null) {
                output.close();
            }
        } catch (RuntimeException error) {
            first = error;
        }
        try {
            if (outputAllocator != null) {
                outputAllocator.close();
            }
        } catch (RuntimeException error) {
            if (first == null) {
                first = error;
            } else if (first != error) {
                first.addSuppressed(error);
            }
        }
        if (first != null) {
            throw first;
        }
    }
}
