import java.io.BufferedWriter;
import java.io.IOException;
import java.io.OutputStreamWriter;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.LinkedHashMap;
import java.util.Map;
import java.util.Set;
import java.util.zip.GZIPOutputStream;
import jdk.jfr.consumer.RecordedEvent;
import jdk.jfr.consumer.RecordedFrame;
import jdk.jfr.consumer.RecordedMethod;
import jdk.jfr.consumer.RecordedStackTrace;
import jdk.jfr.consumer.RecordedThread;
import jdk.jfr.consumer.RecordingFile;

/** Reads selected events and every recorded frame without executing recorded application code. */
public final class RetainedJfrReader {
    private static final Set<String> SELECTED = Set.of("jdk.ExecutionSample", "jdk.NativeMethodSample",
            "jdk.ObjectAllocationSample", "jdk.ThreadPark", "jdk.JavaMonitorEnter", "jdk.JavaMonitorWait",
            "jdk.ThreadSleep", "jdk.GarbageCollection", "jdk.SafepointBegin", "jdk.SafepointEnd");

    /** Prevents construction of this command line utility. */
    private RetainedJfrReader() { }

    /** Encodes a string as JSON without emitting raw control characters.
     * @param value source string
     * @return encoded JSON string
     */
    static String quoted(String value) {
        if (value == null) {
            return "null";
        }
        StringBuilder text = new StringBuilder("\"");
        for (char c : value.toCharArray()) {
            if (c == '\\' || c == '"') {
                text.append('\\').append(c);
            } else if (c < 32) {
                text.append(String.format("\\u%04x", (int) c));
            } else {
                text.append(c);
            }
        }
        return text.append('"').toString();
    }

    /** Writes one compact event with its complete recorded stack.
     * @param event selected event
     * @param out compressed text destination
     * @throws IOException if the output cannot be written
     */
    static void event(RecordedEvent event, BufferedWriter out) throws IOException {
        String type = event.getEventType().getName();
        String field = type.equals("jdk.ExecutionSample") || type.equals("jdk.NativeMethodSample")
                ? "sampledThread" : "eventThread";
        RecordedThread thread = event.hasField(field) ? event.getThread(field) : null;
        StringBuilder line = new StringBuilder("{\"type\":").append(quoted(type))
                .append(",\"time\":").append(quoted(event.getStartTime().toString()))
                .append(",\"duration_ns\":").append(event.getDuration().toNanos())
                .append(",\"thread\":").append(quoted(thread == null || thread.getJavaName() == null
                        ? "unknown" : thread.getJavaName()));
        if (type.equals("jdk.ObjectAllocationSample")) {
            line.append(",\"class\":").append(quoted(event.getClass("objectClass").getName()))
                    .append(",\"weight\":").append(event.getLong("weight"));
        }
        RecordedStackTrace stack = event.getStackTrace();
        line.append(",\"stack_present\":").append(stack != null)
                .append(",\"truncated\":").append(stack != null && stack.isTruncated()).append(",\"frames\":[");
        if (stack != null) {
            boolean first = true;
            for (RecordedFrame frame : stack.getFrames()) {
                if (!first) {
                    line.append(',');
                }
                first = false;
                RecordedMethod method = frame.isJavaFrame() ? frame.getMethod() : null;
                boolean known = method != null && method.getType() != null;
                line.append("{\"method\":").append(quoted(known
                        ? method.getType().getName() + "." + method.getName() : null))
                        .append(",\"descriptor\":").append(quoted(known ? method.getDescriptor() : null))
                        .append(",\"line\":").append(frame.getLineNumber())
                        .append(",\"java_frame\":").append(frame.isJavaFrame())
                        .append(",\"frame_type\":").append(quoted(frame.getType())).append('}');
            }
        }
        out.write(line.append("]}\n").toString());
    }

    /** Extracts one immutable recording and its observed event counts.
     * @param input original JFR file
     * @param output new derived output folder
     * @throws IOException if a recording or output cannot be read
     */
    static void extract(Path input, Path output) throws IOException {
        Files.createDirectory(output);
        Map<String, Long> counts = new LinkedHashMap<>();
        try (RecordingFile recording = new RecordingFile(input);
             BufferedWriter out = new BufferedWriter(new OutputStreamWriter(new GZIPOutputStream(
                     Files.newOutputStream(output.resolve("events.jsonl.gz"))), StandardCharsets.UTF_8))) {
            while (recording.hasMoreEvents()) {
                RecordedEvent event = recording.readEvent();
                String type = event.getEventType().getName();
                counts.merge(type, 1L, Long::sum);
                if (SELECTED.contains(type)) {
                    event(event, out);
                }
            }
        }
        StringBuilder metadata = new StringBuilder("{\"observed_event_counts\":{");
        boolean first = true;
        for (Map.Entry<String, Long> entry : counts.entrySet()) {
            if (!first) {
                metadata.append(',');
            }
            first = false;
            metadata.append(quoted(entry.getKey())).append(':').append(entry.getValue());
        }
        Files.writeString(output.resolve("reader.json"), metadata.append("}}\n"), StandardCharsets.UTF_8);
    }

    /** Reads only the six named retained recordings inside the isolated analysis guest.
     * @param args read only recording directory and writable derived directory
     * @throws IOException if an input or output cannot be read
     */
    public static void main(String[] args) throws IOException {
        if (args.length != 2 || !System.getProperty("java.runtime.version").equals("21.0.12+8-LTS")) {
            throw new IllegalArgumentException("Expected two paths and the pinned JDK runtime");
        }
        for (int round = 1; round <= 3; round++) {
            for (String side : new String[]{"A", "B"}) {
                String label = "r" + round + "-" + side;
                extract(Path.of(args[0], label, "profile.jfr"), Path.of(args[1], label));
            }
        }
    }
}
