package org.apache.arrow.flight;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.google.protobuf.ByteString;
import com.google.protobuf.CodedOutputStream;
import io.grpc.Drainable;
import io.grpc.KnownLength;
import io.grpc.internal.MessageFramer;
import io.grpc.internal.StatsTraceContext;
import io.grpc.internal.WritableBuffer;
import io.grpc.netty.PrefixWritableBufferProbe;
import io.netty.buffer.ByteBuf;
import io.netty.buffer.Unpooled;
import java.io.ByteArrayInputStream;
import java.io.ByteArrayOutputStream;
import java.io.IOException;
import java.io.InputStream;
import java.io.OutputStream;
import java.net.JarURLConnection;
import java.net.URL;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.security.MessageDigest;
import java.util.ArrayList;
import java.util.Arrays;
import java.util.Enumeration;
import java.util.HexFormat;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import org.apache.arrow.flight.grpc.AddWritableBuffer;
import org.apache.arrow.flight.impl.Flight.FlightData;
import org.apache.arrow.memory.ArrowBuf;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.memory.RootAllocator;
import org.apache.arrow.vector.ipc.message.ArrowDictionaryBatch;
import org.apache.arrow.vector.ipc.message.ArrowFieldNode;
import org.apache.arrow.vector.ipc.message.ArrowRecordBatch;
import org.apache.arrow.vector.ipc.message.IpcOption;
import org.apache.arrow.vector.types.pojo.ArrowType;
import org.apache.arrow.vector.types.pojo.Field;
import org.apache.arrow.vector.types.pojo.FieldType;
import org.apache.arrow.vector.types.pojo.Schema;

/** Checks actual gRPC framing, buffer append and Arrow lifetimes on the selected dependency graph. */
public final class PrefixGrpcTransportProof {
    private static final String CHAIN = "io.grpc.internal.MessageFramer$BufferChainOutputStream";
    private static final int EXPECTED_CASES = 31;
    private static final int EXPECTED_WIRES = 29;
    private final Path output;
    private final List<Map<String, Object>> cases = new ArrayList<>();
    private int wires;

    /**
     * Creates one isolated proof run.
     *
     * @param output output directory
     */
    private PrefixGrpcTransportProof(Path output) {
        this.output = output;
    }

    /**
     * Runs the fixed transport inventory.
     *
     * @param args output directory, core JAR hash, outer-class hash and role
     * @throws Exception on an identity, framing, ownership or output failure
     */
    public static void main(String[] args) throws Exception {
        require(args.length == 4, "Expected output directory, core JAR hash, class hash and role");
        require(args[1].matches("[0-9a-f]{64}") && args[2].matches("[0-9a-f]{64}"), "Invalid hash");
        require(args[3].matches("[A-Za-z0-9._-]{1,64}"), "Invalid role");
        Map<String, Object> identity = provider(ArrowMessage.class);
        require(args[1].equals(identity.get("jar_sha256")), "Actual core JAR differs");
        require(args[2].equals(identity.get("class_sha256")), "Actual outer class differs");
        identity.put("variant", args[3]);
        Map<String, Object> providers = new LinkedHashMap<>();
        for (Class<?> type : new Class<?>[] {ArrowMessage.class, AddWritableBuffer.class,
                MessageFramer.class, PrefixWritableBufferProbe.providerClass(), ByteBuf.class,
                CodedOutputStream.class}) {
            providers.put(type.getName(), provider(type));
        }
        Path output = Path.of(args[0]);
        Files.createDirectories(output);
        Files.createDirectory(output.resolve("wires"));
        Files.createDirectory(output.resolve("partial"));
        PrefixGrpcTransportProof proof = new PrefixGrpcTransportProof(output);
        try (RootAllocator root = new RootAllocator(128L * 1024 * 1024)) {
            proof.run(root);
            require(root.getAllocatedMemory() == 0, "Root allocator retained bytes");
        }
        require(proof.cases.size() == EXPECTED_CASES && proof.wires == EXPECTED_WIRES,
                "Unexpected transport inventory");
        Map<String, Object> summary = map("ok", true, "schema_version", 1, "role", args[3],
                "case_count", proof.cases.size(), "wire_case_count", proof.wires, "cases", proof.cases,
                "allocator_after", 0, "resource_count", 1, "identity", identity, "providers", providers,
                "transport_fast_append_tested", true, "network_transport_tested", false,
                "server_integrated", false, "scope", "Actual MessageFramer and Netty buffers; no socket or server package");
        Files.writeString(output.resolve("summary.json"),
                new ObjectMapper().writerWithDefaultPrettyPrinter().writeValueAsString(summary) + "\n",
                StandardOpenOption.CREATE_NEW);
        System.out.println(new ObjectMapper().writeValueAsString(summary));
    }

    /**
     * Runs append probes and the fixed Arrow message shapes.
     *
     * @param root allocator
     * @throws Exception on any proof failure
     */
    private void run(BufferAllocator root) throws Exception {
        probe(root, "append-enabled-empty", true, false);
        probe(root, "append-disabled", false, false);
        probe(root, "append-occupied", true, true);
        for (boolean retaining : new boolean[] {false, true}) {
            for (String shape : new String[] {"base", "empty", "body-121", "body-16377",
                    "header-small", "header-large", "metadata-empty", "metadata-window", "metadata-large"}) {
                record(root, "record-" + shape + (retaining ? "-retaining" : "-copy"), shape, retaining);
            }
        }
        disposed(root, false);
        disposed(root, true);
        consecutive(root);
        dictionary(root, false);
        dictionary(root, true);
        known(root, "schema-rich", "schema");
        for (String shape : new String[] {"null", "empty", "window", "large"}) {
            known(root, "metadata-only-" + shape, shape);
        }
    }

    /**
     * Proves append availability and both documented fallback conditions on a real callback target.
     *
     * @param root allocator
     * @param name case name
     * @param enabled whether append is enabled
     * @param occupied whether a preceding write makes the current buffer nonempty
     * @throws Exception on a framing or reference failure
     */
    private void probe(BufferAllocator root, String name, boolean enabled, boolean occupied) throws Exception {
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 1024 * 1024);
                FrameSink sink = new FrameSink()) {
            ByteBuf buffer = Unpooled.wrappedBuffer(pattern(127, 31));
            AppendInput input = new AppendInput(buffer, enabled, occupied);
            MessageFramer framer = framer(sink);
            boolean ownerReleased = false;
            try {
                framer.writePayload(input);
                require(CHAIN.equals(input.target), "Probe did not receive the actual gRPC chain");
                require(input.appended == (enabled && !occupied), "Unexpected append branch");
                require(buffer.refCnt() == (input.appended ? 2 : 1), "Append ownership differs");
                buffer.release();
                ownerReleased = true;
                require(buffer.refCnt() == (input.appended ? 1 : 0), "Probe owner release differs");
                framer.close();
                byte[] expected = pattern(127, 31);
                if (occupied) {
                    byte[] prefixed = new byte[expected.length + 1];
                    prefixed[0] = 9;
                    System.arraycopy(expected, 0, prefixed, 1, expected.length);
                    expected = prefixed;
                }
                byte[] wire = sink.bytes();
                List<byte[]> payloads = frames(wire);
                require(payloads.size() == 1 && Arrays.equals(payloads.get(0), expected), "Probe frame differs");
                sink.close();
                require(buffer.refCnt() == 0, "Transport retained the probe buffer");
                Map<String, Object> result = result(name, "append-probe", true);
                result.putAll(map("append_requested", enabled, "current_occupied", occupied,
                        "append_returned", input.appended, "target_class", input.target, "frame_count", 1));
                saveWire(name, wire, result);
                require(allocator.getAllocatedMemory() == 0, "Probe allocator retained bytes");
                cases.add(result);
            } finally {
                framer.dispose();
                sink.close();
                if (!ownerReleased) {
                    buffer.release();
                }
            }
        }
    }

    /**
     * Checks one actual Arrow record through the real framer.
     *
     * @param root allocator
     * @param name case name
     * @param shape record shape
     * @param retaining whether Arrow zero-copy ownership is requested
     * @throws Exception on a framing, oracle or ownership failure
     */
    private void record(BufferAllocator root, String name, String shape, boolean retaining) throws Exception {
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024);
                Bundle bundle = recordMessage(allocator, shape, retaining);
                FrameSink sink = new FrameSink()) {
            MessageFramer framer = framer(sink);
            TrackingInput input = new TrackingInput(ArrowMessage.createMarshaller(allocator).stream(bundle.message));
            try {
                require(!(input.delegate instanceof KnownLength), "Record unexpectedly has a known-length stream");
                framer.writePayload(input);
                require(input.calls == 1 && CHAIN.equals(input.target), "Arrow did not drain to the actual gRPC chain");
                input.close();
                bundle.close();
                requireReferences(bundle.buffers, retaining ? 1 : 0);
                List<Integer> held = references(bundle.buffers);
                framer.close();
                byte[] wire = sink.bytes();
                checkFrames(allocator, wire, List.of(bundle.expected), List.of(ArrowMessage.HeaderType.RECORD_BATCH));
                sink.close();
                requireReferences(bundle.buffers, 0);
                require(allocator.getAllocatedMemory() == 0, name + " retained allocator bytes");
                Map<String, Object> result = result(name, "record", true);
                result.putAll(map("zero_copy", retaining, "target_class", input.target, "drain_calls", input.calls,
                        "after_message_and_stream_close", held, "after_sink_release", references(bundle.buffers),
                        "frame_count", 1, "header_bytes", bundle.expected.getDataHeader().size(),
                        "body_bytes", bundle.expected.getDataBody().size(),
                        "app_metadata_bytes", bundle.expected.getAppMetadata().size()));
                saveWire(name, wire, result);
                cases.add(result);
            } finally {
                try {
                    input.close();
                } finally {
                    framer.dispose();
                }
            }
        }
    }

    /**
     * Checks actual framer disposal and rejection without violating the sink contract.
     *
     * @param root allocator
     * @param reject whether disposal precedes the write
     * @throws Exception on a rejection or ownership failure
     */
    private void disposed(BufferAllocator root, boolean reject) throws Exception {
        String name = reject ? "reject-after-dispose-retaining" : "dispose-before-flush-retaining";
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024);
                Bundle bundle = recordMessage(allocator, "base", true);
                FrameSink sink = new FrameSink()) {
            MessageFramer framer = framer(sink);
            TrackingInput input = new TrackingInput(ArrowMessage.createMarshaller(allocator).stream(bundle.message));
            try {
                if (reject) {
                    framer.dispose();
                    boolean refused = false;
                    try {
                        framer.writePayload(input);
                    } catch (IllegalStateException expected) {
                        refused = true;
                    }
                    require(refused && input.calls == 0, "Disposed framer consumed an Arrow payload");
                } else {
                    framer.writePayload(input);
                    require(input.calls == 1 && CHAIN.equals(input.target), "Disposal case missed real chain");
                }
                input.close();
                bundle.close();
                requireReferences(bundle.buffers, reject ? 0 : 1);
                framer.dispose();
                requireReferences(bundle.buffers, 0);
                byte[] partial = sink.bytes();
                require(partial.length == (reject ? 0 : 5), "Unexpected bytes retained before flush");
                Files.write(output.resolve("partial").resolve(name + ".bin"), partial, StandardOpenOption.CREATE_NEW);
                sink.close();
                require(allocator.getAllocatedMemory() == 0, "Disposed framer retained Arrow bytes");
                Map<String, Object> result = result(name, "lifetime", false);
                result.putAll(map("write_rejected", reject, "drain_calls", input.calls,
                        "partial_bytes", partial.length, "partial_sha256", digest(partial),
                        "after_release", references(bundle.buffers)));
                cases.add(result);
            } finally {
                try {
                    input.close();
                } finally {
                    framer.dispose();
                }
            }
        }
    }

    /**
     * Checks two actual retained messages with a transport flush between payloads.
     *
     * @param root allocator
     * @throws Exception on a framing or ownership failure
     */
    private void consecutive(BufferAllocator root) throws Exception {
        String name = "consecutive-flush-retaining";
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024);
                Bundle first = recordMessage(allocator, "base", true);
                Bundle second = recordMessage(allocator, "metadata-window", true);
                FrameSink sink = new FrameSink()) {
            MessageFramer framer = framer(sink);
            try {
                for (Bundle bundle : List.of(first, second)) {
                    try (TrackingInput input = new TrackingInput(ArrowMessage.createMarshaller(allocator).stream(bundle.message))) {
                        framer.writePayload(input);
                        require(input.calls == 1 && CHAIN.equals(input.target), "Consecutive message missed real chain");
                    }
                    bundle.close();
                    requireReferences(bundle.buffers, 1);
                    framer.flush();
                }
                framer.close();
                byte[] wire = sink.bytes();
                checkFrames(allocator, wire, List.of(first.expected, second.expected),
                        List.of(ArrowMessage.HeaderType.RECORD_BATCH, ArrowMessage.HeaderType.RECORD_BATCH));
                sink.close();
                requireReferences(first.buffers, 0);
                requireReferences(second.buffers, 0);
                require(allocator.getAllocatedMemory() == 0, "Consecutive messages retained bytes");
                Map<String, Object> result = result(name, "lifetime", true);
                result.putAll(map("frame_count", 2, "flush_between_messages", true,
                        "after_release_first", references(first.buffers), "after_release_second", references(second.buffers)));
                saveWire(name, wire, result);
                cases.add(result);
            } finally {
                framer.dispose();
            }
        }
    }

    /**
     * Checks a dictionary's independent owner and real copying transport path.
     *
     * @param root allocator
     * @param delta whether this is a dictionary delta
     * @throws Exception on a framing or ownership failure
     */
    private void dictionary(BufferAllocator root, boolean delta) throws Exception {
        String name = delta ? "dictionary-delta" : "dictionary-base";
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024);
                FrameSink sink = new FrameSink()) {
            Batch batch = batch(allocator, 3, 1, new int[] {1, 21});
            try (ArrowDictionaryBatch owner = new ArrowDictionaryBatch(73, batch.batch, delta)) {
                ArrowMessage message = new ArrowMessage(owner, IpcOption.DEFAULT);
                FlightData expected = logical(header(message), new byte[0], batch.body);
                try (Bundle bundle = new Bundle(message, batch.buffers, expected);
                        TrackingInput input = new TrackingInput(ArrowMessage.createMarshaller(allocator).stream(message))) {
                    MessageFramer framer = framer(sink);
                    try {
                        framer.writePayload(input);
                        require(input.calls == 1 && CHAIN.equals(input.target), "Dictionary missed the real gRPC chain");
                        input.close();
                        bundle.close();
                        requireReferences(batch.buffers, 1);
                        framer.close();
                        byte[] wire = sink.bytes();
                        checkFrames(allocator, wire, List.of(expected), List.of(ArrowMessage.HeaderType.DICTIONARY_BATCH));
                        sink.close();
                        Map<String, Object> result = result(name, "dictionary", true);
                        result.putAll(map("delta", delta, "frame_count", 1, "zero_copy", false));
                        saveWire(name, wire, result);
                        cases.add(result);
                    } finally {
                        framer.dispose();
                    }
                }
            }
            requireReferences(batch.buffers, 0);
            require(allocator.getAllocatedMemory() == 0, "Dictionary owner retained bytes");
        }
    }

    /**
     * Checks schema and metadata through their original known-length protobuf streams.
     *
     * @param root allocator
     * @param name case name
     * @param shape schema or metadata shape
     * @throws Exception on a framing or ownership failure
     */
    private void known(BufferAllocator root, String name, String shape) throws Exception {
        try (BufferAllocator allocator = root.newChildAllocator(name, 0, 16L * 1024 * 1024);
                FrameSink sink = new FrameSink()) {
            boolean schema = "schema".equals(shape);
            ArrowBuf metadata = schema ? null : metadata(allocator, shape);
            Schema fields = new Schema(List.of(new Field("id", FieldType.nullable(new ArrowType.Int(32, true)), null)));
            ArrowMessage message = schema ? new ArrowMessage(null, fields, IpcOption.DEFAULT) : new ArrowMessage(metadata);
            byte[] expectedMetadata = metadata == null ? new byte[0] : readable(metadata);
            FlightData expected = logical(schema ? header(message) : new byte[0], expectedMetadata, new byte[0]);
            try (message; InputStream input = ArrowMessage.createMarshaller(allocator).stream(message)) {
                require(input instanceof KnownLength, "Schema/metadata lost its original known-length path");
                MessageFramer framer = framer(sink);
                try {
                    framer.writePayload(input);
                    framer.flush();
                    framer.close();
                    byte[] wire = sink.bytes();
                    checkFrames(allocator, wire, List.of(expected),
                            List.of(schema ? ArrowMessage.HeaderType.SCHEMA : ArrowMessage.HeaderType.NONE));
                    Map<String, Object> result = result(name, schema ? "schema" : "metadata-only", true);
                    result.putAll(map("known_length", true, "append_claimed", false, "frame_count", 1));
                    saveWire(name, wire, result);
                    cases.add(result);
                } finally {
                    framer.dispose();
                }
            }
            sink.close();
            require(allocator.getAllocatedMemory() == 0, "Known-length message retained bytes");
        }
    }

    /**
     * Creates a real record and its independent logical contents.
     *
     * @param allocator allocator
     * @param shape record shape
     * @param retaining whether to retain Arrow backing for transport
     * @return owned record bundle
     */
    private static Bundle recordMessage(BufferAllocator allocator, String shape, boolean retaining) {
        int[] lengths = switch (shape) {
            case "empty", "header-small", "header-large" -> new int[0];
            case "body-121" -> new int[] {0, 121};
            case "body-16377" -> new int[] {0, 16377};
            default -> new int[] {1, 21};
        };
        int nodes = "header-small".equals(shape) ? 220 : "header-large".equals(shape) ? 300 : 1;
        int rows = "empty".equals(shape) || nodes > 1 ? 0 : 3;
        if ("empty".equals(shape)) {
            nodes = 0;
        }
        Batch batch = batch(allocator, rows, nodes, lengths);
        ArrowBuf metadata = switch (shape) {
            case "metadata-empty" -> metadata(allocator, "empty");
            case "metadata-window" -> metadata(allocator, "window");
            case "metadata-large" -> metadata(allocator, "large");
            default -> null;
        };
        try {
            ArrowMessage message = new ArrowMessage(batch.batch, metadata, retaining, IpcOption.DEFAULT);
            byte[] header = header(message);
            require(!"header-small".equals(shape) || header.length <= 4096, "Small header is above cap");
            require(!"header-large".equals(shape) || header.length > 4096, "Large header is below cap");
            FlightData expected = logical(header, metadata == null ? new byte[0] : readable(metadata), batch.body);
            return new Bundle(message, batch.buffers, expected);
        } catch (RuntimeException | Error failure) {
            batch.batch.close();
            if (metadata != null) {
                metadata.close();
            }
            throw failure;
        }
    }

    /**
     * Creates batch buffers whose retained references transfer to the message.
     *
     * @param allocator allocator
     * @param rows number of rows
     * @param nodes number of field nodes
     * @param lengths body buffer lengths
     * @return batch, counted owners and padded literal body
     */
    private static Batch batch(BufferAllocator allocator, int rows, int nodes, int[] lengths) {
        List<ArrowBuf> buffers = new ArrayList<>();
        List<ArrowBuf> counted = new ArrayList<>();
        ByteArrayOutputStream body = new ByteArrayOutputStream();
        try {
            for (int index = 0; index < lengths.length; index++) {
                ArrowBuf buffer = allocator.buffer(lengths[index]);
                buffers.add(buffer);
                byte[] bytes = pattern(lengths[index], index + 11);
                buffer.setBytes(0, bytes);
                buffer.writerIndex(bytes.length);
                if (buffer.capacity() > 0) {
                    counted.add(buffer);
                }
                body.writeBytes(bytes);
                for (int pad = (8 - bytes.length % 8) % 8; pad > 0; pad--) {
                    body.write(0);
                }
            }
            List<ArrowFieldNode> fields = new ArrayList<>();
            for (int index = 0; index < nodes; index++) {
                fields.add(new ArrowFieldNode(rows, lengths.length == 0 ? rows : 0));
            }
            return new Batch(new ArrowRecordBatch(rows, fields, buffers), counted, body.toByteArray());
        } finally {
            for (ArrowBuf buffer : buffers) {
                buffer.close();
            }
        }
    }

    /**
     * Allocates one metadata shape with a deterministic readable window.
     *
     * @param allocator allocator
     * @param shape null, empty, window or large shape
     * @return owned metadata or null
     */
    private static ArrowBuf metadata(BufferAllocator allocator, String shape) {
        if ("null".equals(shape)) {
            return null;
        }
        int length = "empty".equals(shape) ? 0 : "window".equals(shape) ? 127 : 5000;
        int start = "window".equals(shape) ? 3 : 0;
        ArrowBuf buffer = allocator.buffer(length + start);
        buffer.setBytes(start, pattern(length, 71));
        buffer.writerIndex(start + length);
        buffer.readerIndex(start);
        return buffer;
    }

    /**
     * Reads a message header without advancing its indices.
     *
     * @param message message
     * @return header bytes
     */
    private static byte[] header(ArrowMessage message) {
        ByteBuffer view = message.asSchemaMessage().getMessageBuffer().duplicate();
        byte[] bytes = new byte[message.asSchemaMessage().bytesAfterMessage()];
        view.get(bytes);
        return bytes;
    }

    /**
     * Creates the literal protobuf oracle.
     *
     * @param header header bytes
     * @param metadata metadata bytes
     * @param body padded body bytes
     * @return expected protobuf value
     */
    private static FlightData logical(byte[] header, byte[] metadata, byte[] body) {
        return FlightData.newBuilder().setDataHeader(ByteString.copyFrom(header))
                .setAppMetadata(ByteString.copyFrom(metadata)).setDataBody(ByteString.copyFrom(body)).build();
    }

    /**
     * Checks gRPC lengths and each real protobuf and Arrow decoder result.
     *
     * @param allocator allocator
     * @param wire full framed byte stream
     * @param expected logical messages
     * @param types expected Arrow header types
     * @throws Exception on a decode or ownership failure
     */
    private static void checkFrames(BufferAllocator allocator, byte[] wire, List<FlightData> expected,
            List<ArrowMessage.HeaderType> types) throws Exception {
        List<byte[]> payloads = frames(wire);
        require(payloads.size() == expected.size(), "gRPC frame count differs");
        for (int index = 0; index < payloads.size(); index++) {
            FlightData actual = FlightData.parseFrom(payloads.get(index));
            require(actual.equals(expected.get(index)), "FlightData oracle differs");
            long before = allocator.getAllocatedMemory();
            try (ArrowMessage decoded = ArrowMessage.createMarshaller(allocator)
                    .parse(new ByteArrayInputStream(payloads.get(index)))) {
                require(decoded.getMessageType() == types.get(index), "Decoded Arrow type differs");
                ArrowBuf metadata = decoded.getApplicationMetadata();
                require(Arrays.equals(metadata == null ? new byte[0] : readable(metadata),
                        expected.get(index).getAppMetadata().toByteArray()), "Decoded metadata differs");
                ByteArrayOutputStream body = new ByteArrayOutputStream();
                for (ArrowBuf buffer : decoded.getBufs()) {
                    body.writeBytes(readable(buffer));
                }
                require(Arrays.equals(body.toByteArray(), expected.get(index).getDataBody().toByteArray()),
                        "Decoded body differs");
            }
            require(allocator.getAllocatedMemory() == before, "Arrow decoder retained bytes");
        }
    }

    /**
     * Splits complete uncompressed gRPC frames without ignoring trailing bytes.
     *
     * @param wire full stream
     * @return payloads
     */
    private static List<byte[]> frames(byte[] wire) {
        List<byte[]> result = new ArrayList<>();
        int offset = 0;
        while (offset < wire.length) {
            require(wire.length - offset >= 5 && wire[offset] == 0, "Incomplete or compressed gRPC header");
            int length = ByteBuffer.wrap(wire, offset + 1, 4).getInt();
            require(length >= 0 && length <= wire.length - offset - 5, "Invalid gRPC payload length");
            result.add(Arrays.copyOfRange(wire, offset + 5, offset + 5 + length));
            offset += 5 + length;
        }
        return result;
    }

    /**
     * Creates the actual upstream framer with the actual Netty allocator.
     *
     * @param sink owned frame receiver
     * @return framer
     */
    private static MessageFramer framer(FrameSink sink) {
        MessageFramer framer = new MessageFramer(sink, PrefixWritableBufferProbe.allocator(), StatsTraceContext.NOOP);
        framer.setMessageCompression(false);
        framer.setMaxOutboundMessageSize(1024 * 1024);
        return framer;
    }

    /**
     * Saves every byte of one complete framed stream.
     *
     * @param name case name
     * @param wire framed bytes
     * @param result case summary
     * @throws IOException on an output failure
     */
    private void saveWire(String name, byte[] wire, Map<String, Object> result) throws IOException {
        Files.write(output.resolve("wires").resolve(name + ".bin"), wire, StandardOpenOption.CREATE_NEW);
        result.put("wire_bytes", wire.length);
        result.put("wire_sha256", digest(wire));
        List<String> hashes = new ArrayList<>();
        for (byte[] payload : frames(wire)) {
            hashes.add(digest(payload));
        }
        result.put("payload_sha256", hashes);
        wires++;
    }

    /**
     * Creates a passed case record after its ownership assertions.
     *
     * @param name case name
     * @param category category
     * @param wire whether complete bytes are retained
     * @return case record
     */
    private static Map<String, Object> result(String name, String category, boolean wire) {
        return map("name", name, "category", category, "ok", true, "allocator_after", 0, "wire_complete", wire);
    }

    /**
     * Checks counted Arrow reference managers without reading released memory.
     *
     * @param buffers counted buffers
     * @param expected exact count
     */
    private static void requireReferences(List<ArrowBuf> buffers, int expected) {
        for (ArrowBuf buffer : buffers) {
            require(buffer.getReferenceManager().getRefCount() == expected, "Arrow reference count differs");
        }
    }

    /**
     * Copies counted reference values without dereferencing their data.
     *
     * @param buffers counted buffers
     * @return counts
     */
    private static List<Integer> references(List<ArrowBuf> buffers) {
        List<Integer> values = new ArrayList<>();
        for (ArrowBuf buffer : buffers) {
            values.add(buffer.getReferenceManager().getRefCount());
        }
        return values;
    }

    /**
     * Copies one readable Arrow window without advancing it.
     *
     * @param buffer buffer
     * @return bytes
     */
    private static byte[] readable(ArrowBuf buffer) {
        byte[] bytes = new byte[Math.toIntExact(buffer.readableBytes())];
        buffer.nioBuffer().duplicate().get(bytes);
        return bytes;
    }

    /**
     * Creates literal deterministic fixture bytes.
     *
     * @param length byte count
     * @param seed initial byte seed
     * @return bytes
     */
    private static byte[] pattern(int length, int seed) {
        byte[] bytes = new byte[length];
        for (int index = 0; index < length; index++) {
            bytes[index] = (byte) (seed + index * 29);
        }
        return bytes;
    }

    /**
     * Verifies one unambiguous loaded JAR provider and class resource.
     *
     * @param type actual loaded class
     * @return provider hashes and resource count
     * @throws Exception on an identity or digest failure
     */
    private static Map<String, Object> provider(Class<?> type) throws Exception {
        String name = type.getName().replace('.', '/') + ".class";
        Enumeration<URL> resources = type.getClassLoader().getResources(name);
        require(resources.hasMoreElements(), "Provider resource absent: " + name);
        URL resource = resources.nextElement();
        require(!resources.hasMoreElements(), "Duplicate provider resource: " + name);
        require(resource.openConnection() instanceof JarURLConnection, "Provider is not a JAR: " + name);
        Path jar = Path.of(type.getProtectionDomain().getCodeSource().getLocation().toURI());
        Path resourceJar = Path.of(((JarURLConnection) resource.openConnection()).getJarFileURL().toURI());
        require(Files.isRegularFile(jar) && Files.isSameFile(jar, resourceJar), "Provider location differs");
        String jarHash;
        String classHash;
        try (InputStream input = Files.newInputStream(jar)) {
            jarHash = digest(input);
        }
        try (InputStream input = resource.openStream()) {
            classHash = digest(input);
        }
        return map("class", type.getName(), "resource_count", 1, "jar_basename", jar.getFileName().toString(),
                "jar_sha256", jarHash, "class_sha256", classHash,
                "java_version", System.getProperty("java.runtime.version"));
    }

    /**
     * Hashes a byte sequence.
     *
     * @param bytes bytes
     * @return lowercase SHA-256
     */
    private static String digest(byte[] bytes) {
        try {
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(bytes));
        } catch (java.security.NoSuchAlgorithmException impossible) {
            throw new IllegalStateException(impossible);
        }
    }

    /**
     * Hashes a provider stream.
     *
     * @param input input
     * @return lowercase SHA-256
     * @throws Exception on a read or digest failure
     */
    private static String digest(InputStream input) throws Exception {
        MessageDigest hash = MessageDigest.getInstance("SHA-256");
        byte[] block = new byte[8192];
        int count;
        while ((count = input.read(block)) != -1) {
            hash.update(block, 0, count);
        }
        return HexFormat.of().formatHex(hash.digest());
    }

    /**
     * Builds one ordered JSON object.
     *
     * @param entries alternating keys and values
     * @return map
     */
    private static Map<String, Object> map(Object... entries) {
        require(entries.length % 2 == 0, "Unpaired map entries");
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < entries.length; index += 2) {
            require(result.put((String) entries[index], entries[index + 1]) == null, "Duplicate map entry");
        }
        return result;
    }

    /**
     * Refuses a failed assertion regardless of JVM assertion flags.
     *
     * @param value expected condition
     * @param message diagnostic
     */
    private static void require(boolean value, String message) {
        if (!value) {
            throw new AssertionError(message);
        }
    }

    /** Holds one transferred record owner and its independent oracle. */
    private static final class Bundle implements AutoCloseable {
        private final ArrowMessage message;
        private final List<ArrowBuf> buffers;
        private final FlightData expected;
        private boolean closed;

        /**
         * Captures a transferred record owner.
         *
         * @param message message
         * @param buffers counted buffers
         * @param expected logical oracle
         */
        private Bundle(ArrowMessage message, List<ArrowBuf> buffers, FlightData expected) {
            this.message = message;
            this.buffers = buffers;
            this.expected = expected;
        }

        @Override
        public void close() throws Exception {
            if (!closed) {
                closed = true;
                message.close();
            }
        }
    }

    /** Holds a batch whose retained references transfer exactly once to a message. */
    private static final class Batch {
        private final ArrowRecordBatch batch;
        private final List<ArrowBuf> buffers;
        private final byte[] body;

        /**
         * Captures batch construction results.
         *
         * @param batch batch owner
         * @param buffers counted buffers
         * @param body literal body
         */
        private Batch(ArrowRecordBatch batch, List<ArrowBuf> buffers, byte[] body) {
            this.batch = batch;
            this.buffers = buffers;
            this.body = body;
        }
    }

    /** Receives actual transport buffers and defers their release until the simulated sink finishes. */
    private static final class FrameSink implements MessageFramer.Sink, AutoCloseable {
        private final List<WritableBuffer> buffers = new ArrayList<>();

        @Override
        public void deliverFrame(WritableBuffer buffer, boolean endOfStream, boolean flush, int messages) {
            if (buffer != null) {
                buffers.add(buffer);
            }
        }

        /**
         * Copies all delivered transport bytes while retaining their owners.
         *
         * @return bytes in delivery order
         */
        private byte[] bytes() {
            ByteArrayOutputStream bytes = new ByteArrayOutputStream();
            for (WritableBuffer buffer : buffers) {
                bytes.writeBytes(PrefixWritableBufferProbe.bytes(buffer));
            }
            return bytes.toByteArray();
        }

        @Override
        public void close() {
            for (WritableBuffer buffer : buffers) {
                buffer.release();
            }
            buffers.clear();
        }
    }

    /** Observes the real drain callback without changing the unknown-length Arrow payload. */
    private static final class TrackingInput extends InputStream implements Drainable {
        private final InputStream delegate;
        private int calls;
        private String target;
        private boolean closed;

        /**
         * Wraps an actual Drainable Arrow stream.
         *
         * @param delegate actual stream
         */
        private TrackingInput(InputStream delegate) {
            require(delegate instanceof Drainable && !(delegate instanceof KnownLength), "Unexpected Arrow stream type");
            this.delegate = delegate;
        }

        @Override
        public int read() throws IOException {
            return delegate.read();
        }

        @Override
        public int drainTo(OutputStream output) throws IOException {
            calls++;
            target = output.getClass().getName();
            return ((Drainable) delegate).drainTo(output);
        }

        @Override
        public void close() throws IOException {
            if (!closed) {
                closed = true;
                delegate.close();
            }
        }
    }

    /** Exercises the public append API using a separate literal payload on a real callback target. */
    private static final class AppendInput extends InputStream implements Drainable {
        private final ByteBuf buffer;
        private final boolean enabled;
        private final boolean occupied;
        private boolean appended;
        private String target;

        /**
         * Captures one separately owned probe payload.
         *
         * @param buffer probe owner
         * @param enabled append request
         * @param occupied whether a preceding byte fills the current buffer
         */
        private AppendInput(ByteBuf buffer, boolean enabled, boolean occupied) {
            this.buffer = buffer;
            this.enabled = enabled;
            this.occupied = occupied;
        }

        @Override
        public int read() {
            throw new AssertionError("Framer did not use Drainable");
        }

        @Override
        public int drainTo(OutputStream output) throws IOException {
            target = output.getClass().getName();
            if (occupied) {
                output.write(9);
            }
            appended = AddWritableBuffer.add(buffer, output, enabled);
            return buffer.readableBytes() + (occupied ? 1 : 0);
        }
    }
}
