package org.apache.arrow.flight;

import com.google.protobuf.ByteString;
import com.google.protobuf.CodedInputStream;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Drainable;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Collections;
import java.util.Enumeration;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.flight.impl.Flight.FlightDescriptor;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.MetadataVersion;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/** Checks Flight wire contents and Arrow ownership in an isolated artifact classpath. */
public final class PrefixWireProof {
    private static final String RESOURCE = "org/apache/arrow/flight/ArrowMessage.class";
    private static final int EXPECTED_CASES = 65;
    private static final int EXPECTED_WIRES = 58;
    private static final IpcOption V4 = new IpcOption(false, MetadataVersion.V4);
    private final Path output;
    private final List<Map<String, Object>> cases = new ArrayList<>();
    private int wires;

    /**
     * Creates one fixture run.
     *
     * @param output output directory
     */
    private PrefixWireProof(Path output) {
        this.output = output;
    }

    /**
     * Runs the independent artifact proof.
     *
     * @param args output directory, JAR hash, outer-class hash and variant label
     * @throws Exception on an identity, protocol, ownership or output failure
     */
    public static void main(String[] args) throws Exception {
        require(args.length == 4, "Expected output directory, JAR hash, class hash and variant");
        require(args[1].matches("[0-9a-f]{64}"), "Invalid expected JAR hash");
        require(args[2].matches("[0-9a-f]{64}"), "Invalid expected class hash");
        require(args[3].matches("[A-Za-z0-9._-]{1,64}"), "Invalid variant label");
        Map<String, Object> identity = identity(args[1], args[2], args[3]);
        Path output = Path.of(args[0]);
        Files.createDirectories(output);
        Files.createDirectory(output.resolve("wires"));
        PrefixWireProof proof = new PrefixWireProof(output);
        long remaining;
        try (RootAllocator allocator = new RootAllocator(128L * 1024 * 1024)) {
            proof.run(allocator);
            remaining = allocator.getAllocatedMemory();
            require(remaining == 0, "Root allocator retained bytes: " + remaining);
        }
        require(proof.cases.size() == EXPECTED_CASES, "Unexpected case inventory");
        require(proof.wires == EXPECTED_WIRES, "Unexpected wire inventory");
        Map<String, Object> summary = map("ok", true, "schema_version", 1,
                "case_count", proof.cases.size(), "wire_case_count", proof.wires,
                "cases", proof.cases, "allocator_after", remaining, "resource_count", 1,
                    "transport_fast_append_tested", false,
                    "large_uint32_body_allocated", false,
                "scope", "ArrowMessage retained-buffer paths and copying OutputStream fallback; no gRPC transport",
                "identity", identity);
        writeJson(output.resolve("summary.json"), summary);
        System.out.println(json(summary));
    }

    /**
     * Runs the fixed protocol and lifetime inventory.
     *
     * @param root root allocator
     * @throws Exception on a fixture failure
     */
    private void run(BufferAllocator root) throws Exception {
        for (boolean retaining : new boolean[] {false, true}) {
            String suffix = retaining ? "-retaining" : "-copy";
            record(root, "record-base" + suffix, 3, 1, new int[] {1, 21}, false,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, 0);
            record(root, "record-empty" + suffix, 0, 0, new int[0], false,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, 0);
            record(root, "record-null-array" + suffix, 3, 1, new int[0], false,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, 0);
            for (int length : new int[] {120, 121, 16376, 16377}) {
                record(root, "record-body-" + length + suffix, 1, 1, new int[] {0, length}, false,
                        "null", retaining, Mode.READ, IpcOption.DEFAULT, 0);
            }
            record(root, "record-header-small" + suffix, 0, 220, new int[0], false,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, -1);
            record(root, "record-header-large" + suffix, 0, 300, new int[0], false,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, 1);
            for (String metadata : new String[] {
                    "zero-capacity", "zero-readable", "127", "128", "5000", "16383", "16384", "window"}) {
                record(root, "record-metadata-" + metadata + suffix, 3, 1, new int[] {1, 21}, false,
                        metadata, retaining, Mode.READ, IpcOption.DEFAULT, 0);
            }
            record(root, "record-body-window" + suffix, 3, 1, new int[] {1, 21}, true,
                    "null", retaining, Mode.READ, IpcOption.DEFAULT, 0);
            record(root, "record-v4" + suffix, 3, 1, new int[] {1, 21}, false,
                    "null", retaining, Mode.READ, V4, 0);
            for (Mode mode : new Mode[] {Mode.DRAIN, Mode.PARTIAL, Mode.PARTIAL_CLOSE,
                    Mode.FAIL, Mode.CANCEL}) {
                record(root, "record-" + mode.name().toLowerCase(java.util.Locale.ROOT) + suffix,
                        3, 1, new int[] {1, 21}, false, "null", retaining, mode, IpcOption.DEFAULT, 0);
            }
        }
        record(root, "record-delayed-origin-close-retaining", 3, 1, new int[] {1, 21}, false,
                "window", true, Mode.DELAYED, IpcOption.DEFAULT, 0);
        dictionary(root, false);
        dictionary(root, true);
        schema(root, "schema-empty", new Schema(Collections.emptyList()), IpcOption.DEFAULT);
        Schema rich = new Schema(Arrays.asList(
                new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null),
                new Field("label", FieldType.nullable(ArrowType.Utf8.INSTANCE), null)),
                Collections.singletonMap("fixture", "prefix-wire"));
        schema(root, "schema-rich", rich, IpcOption.DEFAULT);
        schema(root, "schema-v4", rich, V4);
        descriptor(root);
        for (String metadata : new String[] {
                "null", "zero-capacity", "zero-readable", "127", "128", "5000", "16383", "16384", "window"}) {
            metadata(root, metadata);
        }
        uint32Boundaries();
    }

    /**
     * Checks one record message and its owners.
     *
     * @param root root allocator
     * @param name case name
     * @param rows record count
     * @param nodes field-node count
     * @param lengths readable body buffer lengths
     * @param sliced whether body buffers have nonzero reader indices
     * @param metadata metadata specification
     * @param retaining whether Arrow backing buffers are retained for delayed writes
     * @param mode consumption mode
     * @param option IPC version option
     * @param headerSide negative for a header below the cap, positive for above, or zero
     * @throws Exception on a fixture failure
     */
    private void record(BufferAllocator root, String name, int rows, int nodes, int[] lengths,
            boolean sliced, String metadata, boolean retaining, Mode mode, IpcOption option,
            int headerSide) throws Exception {
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024)) {
            BatchData data = batch(allocator, rows, nodes, lengths, sliced);
            Metadata meta = metadataBuffer(allocator, metadata);
            ArrowMessage message = new ArrowMessage(data.batch, meta.buffer, retaining, option);
            byte[] header = header(message);
            require(headerSide == 0 || (headerSide < 0 ? header.length <= 4096 : header.length > 4096),
                    name + " did not cross the intended header boundary");
            FlightData logical = logical(null, header, meta.bytes, data.body);
            Map<String, Object> refs = new LinkedHashMap<>();
            InputStream stream = null;
            boolean messageClosed = false;
            byte[] wire = null;
            byte[] prefix = null;
            try {
                references(data.buffers, 1, name + " after message");
                refs.put("message", referenceCounts(data.buffers));
                if (mode != Mode.CANCEL) {
                    stream = ArrowMessage.createMarshaller(allocator).stream(message);
                    references(data.buffers, retaining ? 2 : 1, name + " after stream");
                    refs.put("stream", referenceCounts(data.buffers));
                    meta.indicesUnchanged();
                    if (mode == Mode.DELAYED) {
                        require(retaining, "Delayed origin close requires a retaining composite");
                        messageClosed = true;
                        message.close();
                        references(data.buffers, 1, name + " after early message close");
                        refs.put("origin_closed", referenceCounts(data.buffers));
                        meta.released();
                    }
                    if (mode == Mode.DRAIN) {
                        require(stream instanceof Drainable, "Record stream is not Drainable");
                        ByteArrayOutputStream sink = new ByteArrayOutputStream();
                        int drained = ((Drainable) stream).drainTo(sink);
                        wire = sink.toByteArray();
                        require(drained == wire.length, "Incorrect drained byte count");
                    } else if (mode == Mode.FAIL) {
                        require(stream instanceof Drainable, "Record stream is not Drainable");
                        FailingSink sink = new FailingSink(17);
                        boolean failed = false;
                        try {
                            ((Drainable) stream).drainTo(sink);
                        } catch (IOException expected) {
                            require("synthetic sink failure".equals(expected.getMessage()),
                                    "Unexpected sink failure");
                            failed = true;
                        }
                        require(failed, "Throwing sink was not observed");
                        prefix = sink.bytes.toByteArray();
                        require(prefix.length == 17, "Incorrect partial sink length");
                        require(Arrays.equals(prefix, Arrays.copyOf(logical.toByteArray(), 17)),
                                "Incorrect bytes before sink failure");
                    } else if (mode == Mode.PARTIAL_CLOSE) {
                        prefix = stream.readNBytes(7);
                        require(prefix.length == 7, "Partial close did not consume its prefix");
                        require(Arrays.equals(prefix, Arrays.copyOf(logical.toByteArray(), 7)),
                                "Incorrect bytes before partial close");
                    } else if (mode == Mode.PARTIAL) {
                        ByteArrayOutputStream sink = new ByteArrayOutputStream();
                        byte[] first = stream.readNBytes(7);
                        require(first.length == 7, "Partial read did not consume its prefix");
                        sink.write(first);
                        sink.write(stream.readAllBytes());
                        wire = sink.toByteArray();
                    } else {
                        wire = stream.readAllBytes();
                    }
                    InputStream completed = stream;
                    stream = null;
                    completed.close();
                    references(data.buffers, messageClosed ? 0 : 1, name + " after stream close");
                    refs.put("stream_closed", referenceCounts(data.buffers));
                    if (!messageClosed) {
                        meta.indicesUnchanged();
                    }
                }
            } finally {
                try {
                    if (stream != null) {
                        stream.close();
                    }
                } finally {
                    if (!messageClosed) {
                        message.close();
                    }
                }
            }
            references(data.buffers, 0, name + " released");
            refs.put("released", referenceCounts(data.buffers));
            meta.released();
            Map<String, Object> result = map("name", name, "category", "record",
                    "mode", mode.name(), "zero_copy", retaining, "references", refs,
                    "header_bytes", header.length, "body_bytes", data.body.length,
                    "app_metadata_bytes", meta.bytes.length, "wire_complete", wire != null);
            if (wire != null) {
                checkWire(allocator, name, wire, logical, ArrowMessage.HeaderType.RECORD_BATCH, null);
                saveWire(name, wire, result);
            } else if (prefix != null) {
                result.put("prefix_bytes", prefix.length);
                result.put("prefix_sha256", digest(prefix));
            }
            require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
            result.put("allocator_after", 0);
            cases.add(result);
        }
    }

    /**
     * Checks independently owned dictionary message buffers.
     *
     * @param root root allocator
     * @param delta whether this is a dictionary delta
     * @throws Exception on a fixture failure
     */
    private void dictionary(BufferAllocator root, boolean delta) throws Exception {
        String name = delta ? "dictionary-delta" : "dictionary-base";
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024)) {
            BatchData data = batch(allocator, 3, 1, new int[] {1, 21}, false);
            ArrowDictionaryBatch dictionary = new ArrowDictionaryBatch(73, data.batch, delta);
            byte[] wire;
            FlightData expected;
            try {
                try (ArrowMessage message = new ArrowMessage(dictionary, IpcOption.DEFAULT)) {
                    references(data.buffers, 2, name + " dictionary retain");
                    expected = logical(null, header(message), new byte[0], data.body);
                    try (InputStream stream = ArrowMessage.createMarshaller(allocator).stream(message)) {
                        references(data.buffers, 2, name + " copy stream");
                        require(stream instanceof Drainable, "Dictionary stream is not Drainable");
                        ByteArrayOutputStream sink = new ByteArrayOutputStream();
                        int count = ((Drainable) stream).drainTo(sink);
                        wire = sink.toByteArray();
                        require(count == wire.length, "Incorrect dictionary drain length");
                    }
                }
                references(data.buffers, 1, name + " dictionary still owned");
            } finally {
                dictionary.close();
            }
            references(data.buffers, 0, name + " released");
            checkWire(allocator, name, wire, expected, ArrowMessage.HeaderType.DICTIONARY_BATCH, null);
            Map<String, Object> result = map("name", name, "category", "dictionary",
                    "delta", delta, "dictionary_id", 73, "wire_complete", true);
            saveWire(name, wire, result);
            require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
            result.put("allocator_after", 0);
            cases.add(result);
        }
    }

    /**
     * Checks schema and descriptor serialization.
     *
     * @param root root allocator
     * @param name case name
     * @param schema schema
     * @param option IPC version option
     * @throws Exception on a fixture failure
     */
    private void schema(BufferAllocator root, String name, Schema schema, IpcOption option) throws Exception {
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024)) {
            FlightDescriptor descriptor = pathDescriptor();
            byte[] wire;
            FlightData expected;
            try (ArrowMessage message = new ArrowMessage(descriptor, schema, option)) {
                expected = logical(descriptor, header(message), new byte[0], new byte[0]);
                try (InputStream stream = ArrowMessage.createMarshaller(allocator).stream(message)) {
                    wire = stream.readAllBytes();
                }
            }
            checkWire(allocator, name, wire, expected, ArrowMessage.HeaderType.SCHEMA, schema);
            Map<String, Object> result = map("name", name, "category", "schema", "wire_complete", true);
            saveWire(name, wire, result);
            require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
            result.put("allocator_after", 0);
            cases.add(result);
        }
    }

    /**
     * Checks a descriptor-only message.
     *
     * @param root root allocator
     * @throws Exception on a fixture failure
     */
    private void descriptor(BufferAllocator root) throws Exception {
        String name = "descriptor-only";
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024)) {
            FlightDescriptor descriptor = pathDescriptor();
            byte[] wire;
            try (ArrowMessage message = new ArrowMessage(descriptor);
                    InputStream stream = ArrowMessage.createMarshaller(allocator).stream(message)) {
                wire = stream.readAllBytes();
            }
            checkWire(allocator, name, wire, logical(descriptor, new byte[0], new byte[0], new byte[0]),
                    ArrowMessage.HeaderType.NONE, null);
            Map<String, Object> result = map("name", name, "category", "descriptor", "wire_complete", true);
            saveWire(name, wire, result);
            require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
            result.put("allocator_after", 0);
            cases.add(result);
        }
    }

    /**
     * Checks one metadata-only message after releasing its original Arrow owner.
     *
     * @param root root allocator
     * @param specification metadata specification
     * @throws Exception on a fixture failure
     */
    private void metadata(BufferAllocator root, String specification) throws Exception {
        String name = "metadata-only-" + specification;
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024)) {
            Metadata meta = metadataBuffer(allocator, specification);
            ArrowMessage message = new ArrowMessage(meta.buffer);
            InputStream stream = null;
            boolean closed = false;
            byte[] wire;
            try {
                stream = ArrowMessage.createMarshaller(allocator).stream(message);
                meta.indicesUnchanged();
                closed = true;
                message.close();
                meta.released();
                wire = stream.readAllBytes();
            } finally {
                try {
                    if (stream != null) {
                        stream.close();
                    }
                } finally {
                    if (!closed) {
                        message.close();
                    }
                }
            }
            checkWire(allocator, name, wire, logical(null, new byte[0], meta.bytes, new byte[0]),
                    ArrowMessage.HeaderType.NONE, null);
            Map<String, Object> result = map("name", name, "category", "metadata-only",
                    "app_metadata_bytes", meta.bytes.length, "wire_complete", true);
            saveWire(name, wire, result);
            require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
            result.put("allocator_after", 0);
            cases.add(result);
        }
    }

    /**
     * Builds real record-batch metadata and transfers its retained buffers to a message caller.
     *
     * @param allocator buffer allocator
     * @param rows record count
     * @param nodes field-node count
     * @param lengths readable buffer lengths
     * @param sliced whether buffers have nonzero reader indices
     * @return the batch, live buffers and expected padded body
     */
    private static BatchData batch(BufferAllocator allocator, int rows, int nodes, int[] lengths,
            boolean sliced) {
        List<ArrowBuf> buffers = new ArrayList<>();
        List<ArrowBuf> counted = new ArrayList<>();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        try {
            for (int index = 0; index < lengths.length; index++) {
                int length = lengths[index];
                int prefix = sliced && length > 0 ? 3 : 0;
                ArrowBuf buffer = allocator.buffer(length + prefix);
                buffers.add(buffer);
                byte[] bytes = pattern(length, index + 11);
                buffer.setBytes(prefix, bytes);
                buffer.writerIndex(prefix + length);
                buffer.readerIndex(prefix);
                if (buffer.capacity() > 0) {
                    counted.add(buffer);
                }
                body.write(bytes, 0, bytes.length);
                for (int padding = (8 - length % 8) % 8; padding > 0; padding--) {
                    body.write(0);
                }
            }
            List<ArrowFieldNode> fields = new ArrayList<>();
            for (int index = 0; index < nodes; index++) {
                fields.add(new ArrowFieldNode(rows, lengths.length == 0 ? rows : 0));
            }
            ArrowRecordBatch batch = new ArrowRecordBatch(rows, fields, buffers);
            return new BatchData(batch, counted, body.toByteArray());
        } finally {
            // The public batch constructor retained every buffer. Its reference is transferred
            // to ArrowMessage, matching OutboundStreamListenerImpl; never close that batch again.
            for (ArrowBuf buffer : buffers) {
                buffer.close();
            }
        }
    }

    /**
     * Allocates one metadata shape without changing its reader and writer indices later.
     *
     * @param allocator allocator
     * @param specification shape name
     * @return owned metadata and its expected readable bytes
     */
    private static Metadata metadataBuffer(BufferAllocator allocator, String specification) {
        if ("null".equals(specification)) {
            return new Metadata(null, new byte[0]);
        }
        int length;
        int start = 0;
        int capacity;
        switch (specification) {
            case "zero-capacity": length = 0; capacity = 0; break;
            case "zero-readable": length = 0; start = 5; capacity = 32; break;
            case "window": length = 127; start = 3; capacity = 145; break;
            default: length = Integer.parseInt(specification); capacity = length; break;
        }
        ArrowBuf buffer = allocator.buffer(capacity);
        byte[] bytes = pattern(length, 71);
        buffer.setBytes(start, bytes);
        buffer.writerIndex(start + length);
        buffer.readerIndex(start);
        return new Metadata(buffer, bytes);
    }

    /**
     * Reads a metadata snapshot without advancing the message's ByteBuffer.
     *
     * @param message message
     * @return serialized IPC header bytes
     */
    private static byte[] header(ArrowMessage message) {
        ByteBuffer view = message.asSchemaMessage().getMessageBuffer().duplicate();
        byte[] bytes = new byte[message.asSchemaMessage().bytesAfterMessage()];
        view.get(bytes);
        return bytes;
    }

    /**
     * Checks the existing protobuf uint32 primitive without allocating enormous Arrow bodies.
     *
     * @throws IOException on an encoding or decoding failure
     */
    private void uint32Boundaries() throws IOException {
        int[] values = {0, 1, 127, 128, 16383, 16384, 2097151, 2097152,
                268435455, 268435456, Integer.MAX_VALUE, -1};
        int[] lengths = {1, 1, 1, 2, 2, 3, 3, 4, 4, 5, 5, 5};
        List<Map<String, Object>> vectors = new ArrayList<>();
        for (int index = 0; index < values.length; index++) {
            ByteArrayOutputStream sink = new ByteArrayOutputStream();
            CodedOutputStream encoder = CodedOutputStream.newInstance(sink);
            encoder.writeUInt32NoTag(values[index]);
            encoder.flush();
            byte[] bytes = sink.toByteArray();
            require(bytes.length == lengths[index], "Unexpected uint32 encoded length");
            require(CodedOutputStream.computeUInt32SizeNoTag(values[index]) == lengths[index],
                    "Unexpected uint32 size bound");
            CodedInputStream decoder = CodedInputStream.newInstance(bytes);
            require(decoder.readUInt32() == values[index] && decoder.isAtEnd(),
                    "Uint32 primitive did not round trip");
            vectors.add(map("unsigned_value", Integer.toUnsignedLong(values[index]),
                    "encoded_bytes", bytes.length, "hex", hex(bytes)));
        }
        cases.add(map("name", "uint32-varint-boundaries", "category", "protobuf-primitive",
                "wire_complete", false, "allocator_after", 0, "vectors", vectors,
                "scope", "Upstream protobuf primitive; no large Arrow body allocation"));
    }

    /**
     * Creates independently generated logical FlightData contents.
     *
     * @param descriptor optional descriptor
     * @param header IPC header
     * @param metadata application metadata
     * @param body padded body bytes
     * @return expected protobuf value
     */
    private static FlightData logical(FlightDescriptor descriptor, byte[] header, byte[] metadata,
            byte[] body) {
        FlightData.Builder expected = FlightData.newBuilder()
                .setDataHeader(ByteString.copyFrom(header))
                .setAppMetadata(ByteString.copyFrom(metadata))
                .setDataBody(ByteString.copyFrom(body));
        if (descriptor != null) {
            expected.setFlightDescriptor(descriptor);
        }
        return expected.build();
    }

    /**
     * Checks protobuf contents and the real Arrow frame decoder's ownership.
     *
     * @param allocator allocator
     * @param name case name
     * @param wire full wire bytes
     * @param expected expected protobuf contents
     * @param type expected Arrow header type
     * @param schema expected schema when applicable
     * @throws Exception on a decode or ownership failure
     */
    private static void checkWire(BufferAllocator allocator, String name, byte[] wire,
            FlightData expected, ArrowMessage.HeaderType type, Schema schema) throws Exception {
        require(FlightData.parseFrom(wire).equals(expected), name + " protobuf contents differ");
        long before = allocator.getAllocatedMemory();
        try (ArrowMessage decoded = ArrowMessage.createMarshaller(allocator)
                .parse(new ByteArrayInputStream(wire))) {
            require(decoded.getMessageType() == type, name + " decoded header type differs");
            if (expected.hasFlightDescriptor()) {
                require(expected.getFlightDescriptor().equals(decoded.getDescriptor()),
                        name + " descriptor differs");
            } else {
                require(decoded.getDescriptor() == null, name + " unexpected descriptor");
            }
            ArrowBuf metadata = decoded.getApplicationMetadata();
            byte[] metadataBytes = metadata == null ? new byte[0] : readable(metadata);
            require(Arrays.equals(metadataBytes, expected.getAppMetadata().toByteArray()),
                    name + " decoded metadata differs");
            if (type == ArrowMessage.HeaderType.SCHEMA) {
                require(schema.equals(decoded.asSchema()), name + " schema differs");
            }
            ByteArrayOutputStream body = new ByteArrayOutputStream();
            int bodyBuffers = 0;
            for (ArrowBuf buffer : decoded.getBufs()) {
                byte[] bytes = readable(buffer);
                body.write(bytes, 0, bytes.length);
                bodyBuffers++;
            }
            boolean batch = type == ArrowMessage.HeaderType.RECORD_BATCH
                    || type == ArrowMessage.HeaderType.DICTIONARY_BATCH;
            require(bodyBuffers == (batch ? 1 : 0), name + " unexpected decoded body buffer count");
            require(Arrays.equals(body.toByteArray(), expected.getDataBody().toByteArray()),
                    name + " decoded body differs");
        }
        require(allocator.getAllocatedMemory() == before, name + " decoder retained allocator bytes");
    }

    /**
     * Saves full emitted bytes for comparison with both independent control artifacts.
     *
     * @param name case name
     * @param wire full message bytes
     * @param result case summary
     * @throws IOException on an output failure
     */
    private void saveWire(String name, byte[] wire, Map<String, Object> result) throws IOException {
        Files.write(output.resolve("wires").resolve(name + ".bin"), wire, StandardOpenOption.CREATE_NEW);
        result.put("wire_bytes", wire.length);
        result.put("wire_sha256", digest(wire));
        wires++;
    }

    /**
     * Checks live references of nonempty owned buffers.
     *
     * @param buffers buffers
     * @param expected expected reference count
     * @param label diagnostic label
     */
    private static void references(List<ArrowBuf> buffers, int expected, String label) {
        for (ArrowBuf buffer : buffers) {
            require(buffer.getReferenceManager().getRefCount() == expected, label + " reference count differs");
        }
    }

    /**
     * Captures reference counts without reading released memory.
     *
     * @param buffers nonempty buffers
     * @return reference counts
     */
    private static List<Integer> referenceCounts(List<ArrowBuf> buffers) {
        List<Integer> values = new ArrayList<>();
        for (ArrowBuf buffer : buffers) {
            values.add(buffer.getReferenceManager().getRefCount());
        }
        return values;
    }

    /**
     * Copies the readable window without changing Arrow reader indices.
     *
     * @param buffer buffer
     * @return readable bytes
     */
    private static byte[] readable(ArrowBuf buffer) {
        byte[] bytes = new byte[Math.toIntExact(buffer.readableBytes())];
        buffer.nioBuffer().duplicate().get(bytes);
        return bytes;
    }

    /**
     * Creates deterministic synthetic bytes.
     *
     * @param length byte count
     * @param seed byte seed
     * @return contents
     */
    private static byte[] pattern(int length, int seed) {
        byte[] bytes = new byte[length];
        for (int index = 0; index < length; index++) {
            bytes[index] = (byte) (seed + index * 29);
        }
        return bytes;
    }

    /**
     * Creates a deterministic protobuf descriptor.
     *
     * @return path descriptor
     */
    private static FlightDescriptor pathDescriptor() {
        return FlightDescriptor.newBuilder().setType(FlightDescriptor.DescriptorType.PATH)
                .addPath("prefix-proof").addPath("synthetic").build();
    }

    /**
     * Verifies one loaded core JAR and outer-class resource without reflection.
     *
     * @param jarHash expected JAR hash
     * @param classHash expected outer-class hash
     * @param variant variant label
     * @return sanitized runtime identity
     * @throws Exception on an identity failure
     */
    private static Map<String, Object> identity(String jarHash, String classHash, String variant)
            throws Exception {
        Enumeration<URL> resources = ArrowMessage.class.getClassLoader().getResources(RESOURCE);
        require(resources.hasMoreElements(), "ArrowMessage resource is absent");
        URL resource = resources.nextElement();
        require(!resources.hasMoreElements(), "ArrowMessage has multiple class resources");
        require(resource.openConnection() instanceof JarURLConnection, "ArrowMessage is not in a JAR");
        Path jar = Path.of(ArrowMessage.class.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path resourceJar = Path.of(((JarURLConnection) resource.openConnection()).getJarFileURL().toURI());
        require(Files.isRegularFile(jar) && Files.isSameFile(jar, resourceJar), "Loaded JAR identity differs");
        String actualJar;
        try (InputStream stream = Files.newInputStream(jar)) {
            actualJar = digest(stream);
        }
        String actualClass;
        try (InputStream stream = resource.openStream()) {
            actualClass = digest(stream);
        }
        require(jarHash.equals(actualJar), "Loaded JAR digest differs");
        require(classHash.equals(actualClass), "Loaded outer-class digest differs");
        return map("variant", variant, "jar_basename", jar.getFileName().toString(),
                "jar_sha256", actualJar, "outer_class_sha256", actualClass,
                "java_version", System.getProperty("java.runtime.version"), "resource_count", 1);
    }

    /**
     * Hashes a byte array.
     *
     * @param bytes bytes
     * @return lowercase SHA-256
     */
    private static String digest(byte[] bytes) {
        try {
            MessageDigest digest = MessageDigest.getInstance("SHA-256");
            return hex(digest.digest(bytes));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /**
     * Hashes a stream.
     *
     * @param stream stream
     * @return lowercase SHA-256
     * @throws Exception on a digest or read failure
     */
    private static String digest(InputStream stream) throws Exception {
        MessageDigest digest = MessageDigest.getInstance("SHA-256");
        byte[] buffer = new byte[8192];
        int count;
        while ((count = stream.read(buffer)) != -1) {
            digest.update(buffer, 0, count);
        }
        return hex(digest.digest());
    }

    /**
     * Encodes bytes as lowercase hexadecimal.
     *
     * @param bytes bytes
     * @return hexadecimal text
     */
    private static String hex(byte[] bytes) {
        StringBuilder text = new StringBuilder(bytes.length * 2);
        char[] alphabet = "0123456789abcdef".toCharArray();
        for (byte value : bytes) {
            text.append(alphabet[(value & 255) >>> 4]).append(alphabet[value & 15]);
        }
        return text.toString();
    }

    /**
     * Builds an ordered JSON object.
     *
     * @param entries alternating keys and values
     * @return object
     */
    private static Map<String, Object> map(Object... entries) {
        require(entries.length % 2 == 0, "Invalid object entries");
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < entries.length; index += 2) {
            require(result.put((String) entries[index], entries[index + 1]) == null, "Duplicate object key");
        }
        return result;
    }

    /**
     * Writes an exclusive JSON summary.
     *
     * @param path output path
     * @param value value
     * @throws IOException on an output failure
     */
    private static void writeJson(Path path, Object value) throws IOException {
        Files.writeString(path, json(value) + "\n", StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }

    /**
     * Encodes fixture values as JSON.
     *
     * @param value JSON-compatible value
     * @return JSON text
     */
    private static String json(Object value) {
        if (value == null || value instanceof Boolean || value instanceof Number) {
            return String.valueOf(value);
        }
        if (value instanceof Map<?, ?>) {
            StringBuilder result = new StringBuilder("{");
            for (Map.Entry<?, ?> entry : ((Map<?, ?>) value).entrySet()) {
                if (result.length() > 1) {
                    result.append(',');
                }
                result.append(json(entry.getKey())).append(':').append(json(entry.getValue()));
            }
            return result.append('}').toString();
        }
        if (value instanceof Iterable<?>) {
            StringBuilder result = new StringBuilder("[");
            for (Object item : (Iterable<?>) value) {
                if (result.length() > 1) {
                    result.append(',');
                }
                result.append(json(item));
            }
            return result.append(']').toString();
        }
        require(value instanceof String, "Unsupported JSON value");
        String text = (String) value;
        StringBuilder result = new StringBuilder("\"");
        for (int index = 0; index < text.length(); index++) {
            char symbol = text.charAt(index);
            switch (symbol) {
                case '"': result.append("\\\""); break;
                case '\\': result.append("\\\\"); break;
                case '\n': result.append("\\n"); break;
                case '\r': result.append("\\r"); break;
                case '\t': result.append("\\t"); break;
                default:
                    require(symbol >= 32, "Unsupported JSON control character");
                    result.append(symbol);
            }
        }
        return result.append('"').toString();
    }

    /**
     * Fails an assertion regardless of JVM assertion flags.
     *
     * @param condition condition
     * @param message diagnostic message
     */
    private static void require(boolean condition, String message) {
        if (!condition) {
            throw new AssertionError(message);
        }
    }

    /** Defines the valid consumption and cancellation paths. */
    private enum Mode { READ, DRAIN, PARTIAL, PARTIAL_CLOSE, FAIL, CANCEL, DELAYED }

    /** Holds a batch whose retained references are transferred to ArrowMessage. */
    private static final class BatchData {
        private final ArrowRecordBatch batch;
        private final List<ArrowBuf> buffers;
        private final byte[] body;

        /**
         * Captures one transferred batch.
         *
         * @param batch batch
         * @param buffers nonempty buffers
         * @param body expected padded body
         */
        private BatchData(ArrowRecordBatch batch, List<ArrowBuf> buffers, byte[] body) {
            this.batch = batch;
            this.buffers = buffers;
            this.body = body;
        }
    }

    /** Holds an application metadata owner and its original readable window. */
    private static final class Metadata {
        private final ArrowBuf buffer;
        private final byte[] bytes;
        private final long reader;
        private final long writer;
        private final boolean counted;

        /**
         * Captures one metadata owner.
         *
         * @param buffer optional buffer
         * @param bytes expected readable bytes
         */
        private Metadata(ArrowBuf buffer, byte[] bytes) {
            this.buffer = buffer;
            this.bytes = bytes;
            this.reader = buffer == null ? 0 : buffer.readerIndex();
            this.writer = buffer == null ? 0 : buffer.writerIndex();
            this.counted = buffer != null && buffer.capacity() > 0;
        }

        /** Checks the original metadata window while its owner is alive. */
        private void indicesUnchanged() {
            if (buffer != null) {
                require(buffer.readerIndex() == reader && buffer.writerIndex() == writer,
                        "Metadata indices changed");
            }
        }

        /** Checks release without imposing a reference count on the no-op empty manager. */
        private void released() {
            if (counted) {
                require(buffer.getReferenceManager().getRefCount() == 0, "Metadata was not released");
            }
        }
    }

    /** Captures a deterministic prefix before throwing a synthetic write failure. */
    private static final class FailingSink extends OutputStream {
        private final int limit;
        private final ByteArrayOutputStream bytes = new ByteArrayOutputStream();

        /**
         * Creates a bounded failing sink.
         *
         * @param limit bytes accepted before failure
         */
        private FailingSink(int limit) {
            this.limit = limit;
        }

        @Override
        public void write(int value) throws IOException {
            if (bytes.size() == limit) {
                throw new IOException("synthetic sink failure");
            }
            bytes.write(value);
        }
    }
}
