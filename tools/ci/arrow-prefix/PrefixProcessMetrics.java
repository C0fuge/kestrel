package org.apache.arrow.flight;

import com.fasterxml.jackson.databind.ObjectMapper;
import com.sun.tools.attach.VirtualMachine;
import java.io.BufferedWriter;
import java.lang.management.BufferPoolMXBean;
import java.lang.management.GarbageCollectorMXBean;
import java.lang.management.ManagementFactory;
import java.lang.management.MemoryMXBean;
import java.lang.management.MemoryUsage;
import java.lang.management.ThreadMXBean;
import java.nio.charset.StandardCharsets;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.StandardOpenOption;
import java.time.Instant;
import java.util.ArrayList;
import java.util.LinkedHashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import javax.management.MBeanServerConnection;
import javax.management.remote.JMXConnector;
import javax.management.remote.JMXConnectorFactory;
import javax.management.remote.JMXServiceURL;
import org.apache.arrow.memory.RootAllocator;

/** Samples only the exact owned server and this client without query-thread file writes. */
final class PrefixProcessMetrics implements AutoCloseable {
    private static final ObjectMapper JSON = new ObjectMapper();
    private final Process server;
    private final Instant serverStart;
    private final RootAllocator allocator;
    private final Path output;
    private final BufferedWriter writer;
    private final ScheduledExecutorService scheduler;
    private JMXConnector connector;
    private MBeanServerConnection remote;
    private Map<String, Object> remoteStatus;
    private long samples;
    private Throwable samplingFailure;

    /**
     * Binds sampling to the still-live child and records local-management availability.
     * @param server exact owned child
     * @param allocator client Arrow allocator
     * @param output exclusive trial output
     * @throws Exception on mandatory output or ownership failure
     */
    PrefixProcessMetrics(Process server, RootAllocator allocator, Path output) throws Exception {
        this.server = server;
        this.serverStart = server.info().startInstant().orElseThrow();
        this.allocator = allocator;
        this.output = output;
        verifyOwner();
        writer = Files.newBufferedWriter(output.resolve("resources.jsonl"), StandardCharsets.UTF_8,
                StandardOpenOption.CREATE_NEW);
        try {
            VirtualMachine vm = VirtualMachine.attach(Long.toString(server.pid()));
            String address;
            try {
                address = vm.startLocalManagementAgent();
            } finally {
                vm.detach();
            }
            connector = JMXConnectorFactory.connect(new JMXServiceURL(address));
            remote = connector.getMBeanServerConnection();
            remoteStatus = map("status", "available", "method", "owned-child public attach local management agent");
        } catch (Exception failure) {
            remoteStatus = unavailable(failure);
        }
        save(output.resolve("management-availability.json"), map("server_pid", server.pid(),
                "server_start", serverStart.toString(), "server_jmx", remoteStatus,
                "scope", "NIO buffer pools are not a measurement of every Arrow or native allocation"));
        scheduler = Executors.newSingleThreadScheduledExecutor(r -> {
            Thread thread = new Thread(r, "screen-resource-sampler");
            thread.setDaemon(true);
            return thread;
        });
        sample();
        scheduler.scheduleWithFixedDelay(() -> {
            try {
                sample();
            } catch (Throwable failure) {
                samplingFailure = failure;
            }
        }, 1, 1, TimeUnit.SECONDS);
    }

    /**
     * Captures process CPU counters at an admission or drain boundary.
     * @return cumulative counters and their precision scope
     */
    Map<String, Object> cpu() {
        long client = ProcessHandle.current().info().totalCpuDuration().map(java.time.Duration::toNanos).orElse(-1L);
        try {
            verifyOwner();
            return map("status", "available", "epoch_ns", epochNs(), "nano_time", System.nanoTime(),
                    "client_cpu_ns", client,
                    "server_cpu_ns", server.info().totalCpuDuration().map(java.time.Duration::toNanos).orElse(-1L),
                    "unavailable_sentinel", -1,
                    "source", "ProcessHandle cumulative process CPU, all threads; -1 is unsupported; platform accuracy applies");
        } catch (Exception failure) {
            return map("status", "unavailable", "epoch_ns", epochNs(), "nano_time", System.nanoTime(),
                    "client_cpu_ns", client, "server_cpu_ns", -1, "unavailable_sentinel", -1, "reason", failure.toString());
        }
    }

    /**
     * Captures a timestamped raw resource snapshot outside the timed query loop.
     * @throws Exception on required evidence writes
     */
    private synchronized void sample() throws Exception {
        verifyOwner();
        long start = System.nanoTime();
        Map<String, Object> record = map("sample", samples++, "epoch_ns", epochNs(), "nano_time", start,
                "server_pid", server.pid(), "client_pid", ProcessHandle.current().pid(),
                "server_start", serverStart.toString(), "client_arrow_allocated_bytes", allocator.getAllocatedMemory(),
                "client", process(ProcessHandle.current().pid()), "server", process(server.pid()),
                "client_jvm", jvm(null), "server_jvm", remote == null ? remoteStatus : jvm(remote),
                "cgroup", cgroup(), "network", read(Path.of("/proc/net/dev")), "system", system());
        record.put("sampling_duration_ns", System.nanoTime() - start);
        writer.write(JSON.writeValueAsString(record));
        writer.newLine();
        writer.flush();
    }

    /**
     * Captures readable process files and descriptor targets without environment data.
     * @param pid owned process id
     * @return raw files with explicit unavailable states
     */
    private static Map<String, Object> process(long pid) {
        Path root = Path.of("/proc", Long.toString(pid));
        Map<String, Object> result = new LinkedHashMap<>();
        for (String name : List.of("status", "stat", "io", "smaps_rollup", "sched", "schedstat", "limits", "maps", "cgroup")) {
            result.put(name, read(root.resolve(name)));
        }
        try (var files = Files.list(root.resolve("fd"))) {
            List<Map<String, Object>> descriptors = new ArrayList<>();
            for (Path file : files.sorted().toList()) {
                try {
                    descriptors.add(map("fd", file.getFileName().toString(), "target", Files.readSymbolicLink(file).toString()));
                } catch (Exception failure) {
                    descriptors.add(map("fd", file.getFileName().toString(), "observation", unavailable(failure)));
                }
            }
            result.put("descriptors", descriptors);
        } catch (Exception failure) {
            result.put("descriptors", unavailable(failure));
        }
        return result;
    }

    /**
     * Captures every ordinary readable top-level unified-cgroup counter.
     * @return raw counter observations
     */
    private static Map<String, Object> cgroup() {
        Map<String, Object> result = new LinkedHashMap<>();
        try (var files = Files.list(Path.of("/sys/fs/cgroup"))) {
            for (Path path : files.sorted().filter(Files::isRegularFile).limit(256).toList()) {
                result.put(path.getFileName().toString(), read(path));
            }
        } catch (Exception failure) {
            result.put("availability", unavailable(failure));
        }
        return result;
    }

    /**
     * Captures available system load, memory, IO, frequency and pressure observations.
     * @return raw system files with explicit read availability
     */
    private static Map<String, Object> system() {
        Map<String, Object> result = new LinkedHashMap<>();
        for (String name : List.of("stat", "meminfo", "vmstat", "loadavg", "uptime", "diskstats", "cpuinfo",
                "pressure/cpu", "pressure/memory", "pressure/io")) {
            result.put(name, read(Path.of("/proc", name)));
        }
        return result;
    }

    /**
     * Captures heap, nonheap, NIO buffer pools, GC and thread counts through public platform beans.
     * @param connection owned remote connection or null for this JVM
     * @return sampled JVM metrics
     */
    private static Map<String, Object> jvm(MBeanServerConnection connection) {
        try {
            MemoryMXBean memory = connection == null ? ManagementFactory.getMemoryMXBean()
                    : ManagementFactory.newPlatformMXBeanProxy(connection, ManagementFactory.MEMORY_MXBEAN_NAME, MemoryMXBean.class);
            ThreadMXBean threads = connection == null ? ManagementFactory.getThreadMXBean()
                    : ManagementFactory.newPlatformMXBeanProxy(connection, ManagementFactory.THREAD_MXBEAN_NAME, ThreadMXBean.class);
            List<BufferPoolMXBean> pools = connection == null ? ManagementFactory.getPlatformMXBeans(BufferPoolMXBean.class)
                    : ManagementFactory.getPlatformMXBeans(connection, BufferPoolMXBean.class);
            List<GarbageCollectorMXBean> collectors = connection == null ? ManagementFactory.getGarbageCollectorMXBeans()
                    : ManagementFactory.getPlatformMXBeans(connection, GarbageCollectorMXBean.class);
            Map<String, Object> buffers = new LinkedHashMap<>();
            for (BufferPoolMXBean pool : pools) {
                buffers.put(pool.getName(), map("count", pool.getCount(), "memory_used", pool.getMemoryUsed(),
                        "capacity", pool.getTotalCapacity()));
            }
            Map<String, Object> gc = new LinkedHashMap<>();
            for (GarbageCollectorMXBean collector : collectors) {
                gc.put(collector.getName(), map("count", collector.getCollectionCount(), "time_ms", collector.getCollectionTime()));
            }
            return map("status", "available", "undefined_counter_sentinel", -1,
                    "sentinel_scope", "Standard MXBean unsupported or undefined counters are -1; zero remains an observed value",
                    "heap", usage(memory.getHeapMemoryUsage()),
                    "nonheap", usage(memory.getNonHeapMemoryUsage()), "buffer_pools", buffers, "gc", gc,
                    "thread_count", threads.getThreadCount(), "peak_thread_count", threads.getPeakThreadCount(),
                    "total_started_threads", threads.getTotalStartedThreadCount(), "daemon_threads", threads.getDaemonThreadCount());
        } catch (Exception failure) {
            return unavailable(failure);
        }
    }

    /**
     * Captures every field of a public memory-usage value.
     * @param usage public usage value
     * @return byte counters
     */
    private static Map<String, Object> usage(MemoryUsage usage) {
        return map("init", usage.getInit(), "used", usage.getUsed(), "committed", usage.getCommitted(), "max", usage.getMax());
    }

    /**
     * Reads a bounded proc or cgroup file while preserving read failures.
     * @param path fixed diagnostic path
     * @return text or unavailable evidence
     */
    private static Map<String, Object> read(Path path) {
        try (var input = Files.newInputStream(path)) {
            byte[] data = input.readNBytes(1024 * 1024 + 1);
            if (data.length > 1024 * 1024) {
                return map("status", "unavailable", "reason", "diagnostic file exceeds one MiB");
            }
            return map("status", "available", "text", new String(data, StandardCharsets.UTF_8));
        } catch (Exception failure) {
            return unavailable(failure);
        }
    }

    /**
     * Ensures every sample still describes the same owned child.
     */
    private void verifyOwner() {
        if (!server.isAlive() || !server.info().startInstant().orElseThrow().equals(serverStart)) {
            throw new IllegalStateException("Owned child identity or liveness changed during metrics");
        }
    }

    /**
     * Flushes a final live-child observation and closes the sampler before child shutdown.
     * @throws Exception on sampling or output failure
     */
    @Override
    public void close() throws Exception {
        scheduler.shutdownNow();
        boolean interrupted = false;
        boolean terminated = false;
        try {
            terminated = scheduler.awaitTermination(15, TimeUnit.SECONDS);
        } catch (InterruptedException stopped) {
            interrupted = true;
        }
        try {
            if (terminated) {
                sample();
            }
            if (!terminated || samplingFailure != null) {
                throw new IllegalStateException("Resource sampling did not finish normally", samplingFailure);
            }
        } finally {
            try {
                writer.close();
            } finally {
                if (connector != null) {
                    connector.close();
                }
                save(output.resolve("resource-summary.json"), map("samples", samples,
                        "server_jmx", remoteStatus, "interval_seconds", 1, "sampler_terminated", terminated,
                        "logical_scope", "Separate process/JVM observations; container counters and loopback include both processes",
                        "server_arrow_allocator_instrumented", false,
                        "network_scope", "Raw /proc/net/dev loopback counters include RPC metadata, setup and both endpoint directions"));
                if (interrupted) {
                    Thread.currentThread().interrupt();
                }
            }
        }
    }

    /**
     * Captures a wall-clock marker with its actual clock resolution.
     * @return an epoch marker with the clock's actual resolution
     */
    static long epochNs() {
        Instant now = Instant.now();
        return now.getEpochSecond() * 1_000_000_000L + now.getNano();
    }

    /**
     * Describes an unavailable optional observation without inventing a zero value.
     * @param failure observed exception
     * @return explicit unavailable evidence
     */
    private static Map<String, Object> unavailable(Exception failure) {
        return map("status", "unavailable", "error_type", failure.getClass().getName(), "reason", failure.toString());
    }

    /**
     * Builds an insertion-ordered observation object.
     * @param values alternating keys and values
     * @return an ordered metadata object
     */
    private static Map<String, Object> map(Object... values) {
        Map<String, Object> result = new LinkedHashMap<>();
        for (int index = 0; index < values.length; index += 2) {
            result.put((String) values[index], values[index + 1]);
        }
        return result;
    }

    /**
     * Preserves one exclusive structured evidence record.
     * @param path new output path
     * @param value metadata
     * @throws Exception on write failure
     */
    private static void save(Path path, Object value) throws Exception {
        Files.writeString(path, JSON.writerWithDefaultPrettyPrinter().writeValueAsString(value) + "\n",
                StandardCharsets.UTF_8, StandardOpenOption.CREATE_NEW);
    }
}
