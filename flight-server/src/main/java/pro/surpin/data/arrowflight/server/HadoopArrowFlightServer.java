package pro.surpin.data.arrowflight.server;

import com.hazelcast.cluster.MembershipAdapter;
import com.hazelcast.cluster.MembershipEvent;
import com.hazelcast.core.HazelcastInstance;
import org.apache.arrow.flight.FlightServer;
import org.apache.arrow.flight.Location;
import org.apache.hadoop.conf.Configuration;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;

import java.io.File;
import java.io.IOException;
import java.io.InputStream;
import java.util.Arrays;
import java.util.Properties;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.locks.Condition;
import java.util.concurrent.locks.ReentrantLock;
import java.util.function.IntSupplier;

import pro.surpin.data.arrowflight.server.adapters.ResultModeMiddleware;
import pro.surpin.data.arrowflight.server.adapters.FlightSessions;
import pro.surpin.data.arrowflight.server.adapters.StreamCompression;
import pro.surpin.data.arrowflight.server.adapters.ConfigAdapter;
import pro.surpin.data.arrowflight.server.adapters.OutboundBudget;
import pro.surpin.data.arrowflight.server.adapters.StackTraceTrimmer;
import pro.surpin.data.arrowflight.server.adapters.InternalCallAuthenticator;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.DistributedComplete;
import pro.surpin.data.arrowflight.server.services.InternalCallIdentity;
import pro.surpin.data.arrowflight.server.services.PeerStreamAdmission;
import pro.surpin.data.arrowflight.server.metrics.MetricsService;
import pro.surpin.data.arrowflight.server.model.AppConfig;
import pro.surpin.data.arrowflight.server.plugin.ConfigSource;
import pro.surpin.data.arrowflight.server.storage.DataStore;
import pro.surpin.data.arrowflight.server.storage.HadoopDataStore;

/**
 * Main entry point for the Hadoop Arrow Flight SQL server.
 * Uses Dagger for dependency injection and manages the Flight server lifecycle.
 */
public class HadoopArrowFlightServer {

    /** Shortest interval between client keepalive pings the server accepts. */
    static final long KEEPALIVE_PERMIT_SECONDS = 5;
    private static final String DEFAULT_LOG_LEVEL_PROPERTY = "org.slf4j.simpleLogger.defaultLogLevel";

    static {
        initLogLevel();
    }

    private static final Logger LOGGER = LoggerFactory.getLogger(HadoopArrowFlightServer.class);

    /** Least wait for the gate's count after the Flight server ended (item 38 (2)). */
    private static final long END_GRACE_NANOS = TimeUnit.SECONDS.toNanos(1);

    /**
     * Initializes SLF4J log level from properties, system properties, or env var.
     */
    private static void initLogLevel() {
        Properties props = new Properties();
        try (InputStream input = HadoopArrowFlightServer.class.getClassLoader()
                .getResourceAsStream("arrowflight.properties")) {
            if (input != null) {
                props.load(input);
            }
        } catch (IOException e) {
            throw new ExceptionInInitializerError(e);
        }
        for (String key : new String[]{"logLevel", "arrowflight.log.level"}) {
            String v = System.getProperty(key);
            if (v != null && !v.isBlank()) {
                System.setProperty(DEFAULT_LOG_LEVEL_PROPERTY, v.trim());
                return;
            }
        }
        String env = System.getenv("LOGGING_LEVEL");
        if (env != null && !env.isBlank()) {
            System.setProperty(DEFAULT_LOG_LEVEL_PROPERTY, env.trim());
            return;
        }
        for (String key : new String[]{"logLevel", "arrowflight.log.level"}) {
            String v = props.getProperty(key);
            if (v != null && !v.isBlank()) {
                System.setProperty(DEFAULT_LOG_LEVEL_PROPERTY, v.trim());
                return;
            }
        }
    }

    private FlightServer server;
    private ServerComponent component;
    private MetricsService metricsService;
    private FlightSecurity flightSecurity;
    private HdfsTicketCache hdfsTicketCache;
    private DistributedComplete distributedComplete;
    /** Refuses new queries while the server stops and counts the running calls (item 37 (b)). */
    private final StopGate stopGate = new StopGate();
    /** gRPC's Netty logger, kept so its level set at stop stays (JUL holds loggers weakly). */
    private java.util.logging.Logger grpcNettyLogger;
    /**
     * Executor of the Flight server's calls, owned here (item 37 (b)): FlightServer.shutdown()
     * would shut its own executor down while calls still run, so their callbacks were refused
     * (RejectedExecutionException) and their streams reset (RST_STREAM INTERNAL_ERROR). This one
     * is shut down only once the server has terminated.
     */
    private final java.util.concurrent.ExecutorService flightExecutor =
            java.util.concurrent.Executors.newCachedThreadPool(new java.util.concurrent.ThreadFactory() {
                private final java.util.concurrent.atomic.AtomicInteger next =
                        new java.util.concurrent.atomic.AtomicInteger();

                @Override
                public Thread newThread(Runnable r) {
                    return new Thread(r, "flight-server-default-executor-" + next.getAndIncrement());
                }
            });

    /** Serializes only lifecycle claims; no startup I/O or close runs under this monitor. */
    private final Object lifecycle = new Object();
    private boolean startupClaimed;
    private volatile boolean stopRequested;
    private java.util.concurrent.CompletableFuture<Void> startupFinished =
            java.util.concurrent.CompletableFuture.completedFuture(null);
    private final java.util.concurrent.CompletableFuture<Void> stopCompletion =
            new java.util.concurrent.CompletableFuture<>();
    private final java.util.concurrent.CompletionStage<Void> stopView = stopCompletion.minimalCompletionStage();
    private volatile String shutdownPhase = "not-requested";

    /**
     * Reads the stream compression settings and logs them.
     *
     * @return middleware factory choosing each call's codec
     * @throws IllegalArgumentException for an unknown codec or a value out of range
     */
    private static StreamCompression.Factory streamCompression() {
        StreamCompression.Settings settings = ConfigAdapter.streamCompression();
        LOGGER.info("Flight stream compression: default {} (clients choose with the {} header),"
                + " zstd level {}, batches below {} bytes plain", settings.defaultCodec(),
                StreamCompression.HEADER, settings.zstdLevel(), settings.minBatchBytes());
        return new StreamCompression.Factory(settings);
    }

    /**
     * Starts the server with command-line arguments.
     *
     * @param args CLI arguments including data, Flight, cluster, and metrics settings
     */
    public void start(String... args) {
        beginStartup();
        try {
            startOwned(args);
        } catch (StartupStopped stopped) {
            LOGGER.info("Startup stopped before serving");
        } finally {
            finishStartup();
        }
    }

    /**
     * Initializes this single startup attempt, handing resources off before the serving wait.
     *
     * @param args command-line startup configuration
     */
    private void startOwned(String[] args) {
        requireStartupRunning();
        AppConfig config = ConfigAdapter.getConfig();
        String dataDirectory = getArgValue(args, "--data-dir", config.dataDir());
        int port = Integer.parseInt(
                getArgValue(args, "--port", String.valueOf(config.port())));
        String hosts = getArgValue(args, "--hosts", "0.0.0.0");
        String localhost = getArgValue(args, "--localhost", "localhost");
        String storageHost = getArgValue(args, "--storage-host", localhost);
        int hazelcastPort = Integer.parseInt(
                getArgValue(args, "--hazelcast-port", String.valueOf(config.hazelcastPort())));
        int metricsPort = Integer.parseInt(getArgValue(args, "--metrics-port", "9404"));
        boolean metricsEnabled = Boolean.parseBoolean(getArgValue(args, "--metrics-enabled",
                String.valueOf(config.metricsEnabled())));
        requireStartupRunning();
        flightSecurity = FlightSecurity.fromEnvironment();

        // Generate default host list from numServers if --hosts not explicitly set
        String hostsRaw = getArgValue(args, "--hosts", null);
        if (hostsRaw == null && config.numServers() > 1) {
            String[] defaultHosts = new String[config.numServers()];
            for (int i = 0; i < defaultHosts.length; i++) {
                defaultHosts[i] = "flight-server-" + (i + 1);
            }
            hosts = String.join(",", defaultHosts);
            LOGGER.info("Generated --hosts from numServers={}: {}", config.numServers(), hosts);
        }

        // Push CLI overrides into system properties so ConfigAdapter picks them up
        System.setProperty("dataDir", dataDirectory);
        System.setProperty("port", String.valueOf(port));
        System.setProperty("hazelcastPort", String.valueOf(hazelcastPort));

        LOGGER.info("Starting Hadoop Arrow Flight SQL server...");
        LOGGER.info("Data Directory: {}", dataDirectory);
        LOGGER.info("Hosts: {}", hosts);
        LOGGER.info("Local storage host: {}", storageHost);
        LOGGER.info("Port: {}", port);

        Configuration hadoopConfig = new Configuration();
        try {
            flightSecurity.initializeAuthentication(hadoopConfig);
        } catch (IOException e) {
            throw new IllegalStateException("Unable to initialize Flight authentication", e);
        }
        // Before the data store opens: the hadoopfs extension reads only a ticket cache.
        hdfsTicketCache = HdfsTicketCache.start(ConfigSource.system(),
                libhdfs3Properties(System.getenv("LIBHDFS3_CONF"))).orElse(null);
        String[] hazelcastHosts = hosts.split(",");

        // Create Dagger component with runtime parameters
        requireStartupRunning();
        component = DaggerServerComponent.builder()
                .serverModule(new ServerModule(hazelcastHosts,
                        flightSecurity.location(localhost, port).getUri().toString(),
                        storageHost, hadoopConfig, flightSecurity.authentication()::groups))
                .build();

        // Opens the data directory before joining the cluster: storage this build cannot read
        // fails here, with its reason, instead of after every node has joined.
        requireStartupRunning();
        DataStore store = component.dataStore();
        LOGGER.info("Storage: kind={} shared={} locality={}",
                store.kind(), store.shared(), store.hasLocality());
        if ("hdfs".equals(store.kind())) {
            if (hdfsTicketCache == null) {
                // No keytab login of the server's own: the extension needs a ticket from kinit.
                HdfsTicketCache.missingTicketCache(ConfigSource.system(),
                        libhdfs3Properties(System.getenv("LIBHDFS3_CONF"))).ifPresent(LOGGER::warn);
            }
            HdfsShortCircuit.Settings shortCircuit = HdfsShortCircuit.resolve(
                    config.duckDbHdfsShortcircuit(), config.duckDbHdfsDomainSocketPath(),
                    libhdfs3Properties(System.getenv("LIBHDFS3_CONF")), hadoopConfig);
            LOGGER.info("hdfs=shortCircuit {}", shortCircuit.describe());
            boolean saslDirect = false;
            if (shortCircuit.transferProtection() != null) {
                // Item 41: hadoopfs 51b7220-afc6+ speaks SASL data transfer on the read path.
                HdfsSaslDataTransfer.Decision sasl = HdfsSaslDataTransfer.decide(
                        HdfsSaslDataTransfer.mode(ConfigSource.system()),
                        // Not config's value: it was read before --data-dir set dataDir, and the
                        // extension is looked up in extensionDir only for an hdfs:// data dir.
                        HdfsSaslDataTransfer.extensionVersion(hdfsExtensionFile()),
                        libhdfs3Properties(System.getenv("LIBHDFS3_CONF")));
                saslDirect = sasl.direct();
                if (store instanceof HadoopDataStore hadoopStore) {
                    // Partial-mode answers stay as on the short-circuit-only path (item 41).
                    hadoopStore.setSaslCluster(true);
                }
                LOGGER.info("hdfs=saslDataTransfer {} transferProtection={} {}{}", sasl.describe(),
                        shortCircuit.transferProtection(), HdfsSaslDataTransfer.requestedSecurity(
                                libhdfs3Properties(System.getenv("LIBHDFS3_CONF"))), saslDirect
                                ? ": DuckDB reads blocks of any DataNode over SASL data transfer;"
                                        + " files are planned to any node, no node-local copies"
                                : "");
            }
            java.util.Optional<String> unreadable = saslDirect ? java.util.Optional.empty()
                    : HdfsShortCircuit.unreadable(shortCircuit);
            if (unreadable.isPresent()) {
                // Every query would fail on its first block read: stop here, with the reason.
                throw new IllegalStateException(unreadable.get());
            }
            if (shortCircuit.enabled() && !HdfsShortCircuit.socketPresent(shortCircuit.socketPath())) {
                LOGGER.warn("hdfs=shortCircuitSocketMissing socket={}: DuckDB reads every block over TCP"
                        + " on this node", shortCircuit.socketPath());
            } else if (shortCircuit.transferProtection() != null && !saslDirect) {
                if (store instanceof HadoopDataStore hadoopStore) {
                    hadoopStore.setWholeFileReadsOnly(true);
                }
                LOGGER.warn("hdfs=shortCircuitOnly transferProtection={}: table schemas (Parquet"
                        + " footers) are read through the Java Hadoop client, which speaks SASL; DuckDB"
                        + " (hadoopfs) reads data only short-circuit, so this node reads only files"
                        + " that have every block on its own DataNode. Queries in parts send each file"
                        + " to a node holding all its blocks; {}; a complete answer on a node missing"
                        + " some of its files fails naming the files", shortCircuit.transferProtection(),
                        pro.surpin.data.arrowflight.server.adapters.ConfigAdapter.hdfsLocalCopyMaxBytes() > 0
                                ? "a file no live node holds whole is copied whole through the Java"
                                        + " client to a node-local cache (hdfsLocalCopyMaxBytes="
                                        + pro.surpin.data.arrowflight.server.adapters.ConfigAdapter
                                                .hdfsLocalCopyMaxBytes() + ") and read there"
                                : "a file no live node holds whole fails naming it"
                                        + " (hdfsLocalCopyMaxBytes=0)");
            }
            LOGGER.info("HDFS DataNode timeouts set in DuckDB: connect={} read={} (0 = left to the"
                    + " hadoopfs extension / LIBHDFS3_CONF)", config.duckDbHdfsConnectTimeoutMs(),
                    config.duckDbHdfsReadTimeoutMs());
            // Only a timeout the server leaves to the extension comes from LIBHDFS3_CONF.
            for (String problem : longHdfsTimeouts(System.getenv("LIBHDFS3_CONF"),
                    config.duckDbHdfsConnectTimeoutMs() <= 0, config.duckDbHdfsReadTimeoutMs() <= 0)) {
                LOGGER.warn("{}: DuckDB reads from a DataNode that vanished wait that long, on every node."
                        + " Set duckDbHdfsConnectTimeoutMs / duckDbHdfsReadTimeoutMs, or a few seconds"
                        + " in the LIBHDFS3_CONF file (e.g. 3000 / 10000).", problem);
            }
            java.util.List<String> rpc = longHdfsRpcTimeouts(System.getenv("LIBHDFS3_CONF"));
            if (!rpc.isEmpty()) {
                LOGGER.warn("{}: a query whose NameNode host vanished (crash, failover) can hang that long."
                        + " Set them in the LIBHDFS3_CONF file, with rpc.client.connect.retry=2.",
                        String.join("; ", rpc));
            }
        }
        String nameEncoding = System.getProperty("sun.jnu.encoding", "");
        if (!"UTF-8".equalsIgnoreCase(nameEncoding)) {
            // Java reads file names in the locale's encoding: other names are skipped silently.
            LOGGER.warn("File names are read as {}, not UTF-8: files whose names are not ASCII are"
                    + " skipped. Start the server with a UTF-8 locale (LANG=C.UTF-8).", nameEncoding);
        }

        requireStartupRunning();
        // Wait for cluster nodes (single-node skip)
        if (hazelcastHosts.length > 1) {
            waitForCluster(hazelcastHosts, config.hazelcastClusterJoinTimeoutSec());
        }

        OutboundBudget outboundBudget = outboundBudget(config);
        try {
            // Increase HTTP/2 initial flow control window from default 64KB to 1MB.
            // Allows server to send larger Arrow batches without waiting for WINDOW_UPDATE.
            System.setProperty("grpc.netty.server.flowControlWindow", "1048576");

            Location location = flightSecurity.location(localhost, port);
            java.util.function.Consumer<io.grpc.netty.NettyServerBuilder> grpc = grpcOptions(outboundBudget)
                    .andThen(builder -> builder.intercept(stopGate));
            InternalCallIdentity internal = null;
            long aggregateMinBytes = ConfigAdapter.distributedComplete() ? 0
                    : ConfigAdapter.distributedAggregateMinBytes(ConfigSource.system());
            if (ConfigAdapter.distributedComplete() || aggregateMinBytes > 0) {
                internal = startDistributedComplete(aggregateMinBytes);
                ClusterService cluster = component.clusterService();
                int memberCheckMillis = ConfigAdapter.distributedCompleteMemberCheckMillis(ConfigSource.system());
                if (memberCheckMillis > 0) {
                    LOGGER.info("distributedComplete internal calls: a live member's address is remembered for {} ms",
                            memberCheckMillis);
                }
                grpc = grpc.andThen(builder -> builder.intercept(InternalCallAuthenticator.memberAddressCheck(
                        cluster::liveServerUris, memberCheckMillis)));
            }
            boolean plainCommands = ConfigAdapter.plainFlightCommands();
            component.producer().acceptPlainCommands(plainCommands);
            if (plainCommands) {
                LOGGER.info("plainFlightCommands=true: plain Flight descriptors (SQL text commands, table"
                        + " paths) are read as queries, with the same authentication and authorization");
            }
            server = flightSecurity.configure(FlightServer.builder(
                    component.allocator(),
                    location,
                    component.producer())
                    .maxInboundMessageSize(config.grpcMaxInboundMessageSize())
                    .backpressureThreshold(config.flightBackpressureThresholdBytes())
                    .executor(flightExecutor)
                    .middleware(ResultModeMiddleware.KEY, new ResultModeMiddleware.Factory())
                    .middleware(StreamCompression.KEY, streamCompression())
                    .middleware(FlightSessions.KEY, ConfigAdapter.flightSessions().factory())
                    .transportHint("grpc.builderConsumer", grpc), internal)
                    .build();
            LOGGER.info("Default result mode: {}; metadata endpoint location: {}; Flight security: {}",
                    config.resultMode(), config.metadataEndpointLocation(), flightSecurity);
            LOGGER.info("Flight outbound budget: {} bytes shared by all streams (per stream at most {},"
                    + " at least {})", outboundBudget.budgetBytes(),
                    config.flightBackpressureThresholdBytes(), OutboundBudget.MIN_STREAM_BYTES);
            requireStartupRunning();
            server.start();
            requireStartupRunning();
            // Only now may other nodes send clients here.
            component.clusterService().register();
            requireStartupRunning();

            LOGGER.info("Server Arrow Flight SQL started on {}", location);
            if (metricsEnabled) {
                metricsService = new MetricsService(metricsPort);
                metricsService.start();
                LOGGER.info("Prometheus metrics started on 0.0.0.0:{}", metricsPort);
            } else {
                LOGGER.info("Prometheus metrics are disabled");
            }

            requireStartupRunning();
            addShutdownHook(() -> {
                LOGGER.info("Shutting down server...");
                stop();
            });

            finishStartup();
            server.awaitTermination();
        } catch (StartupStopped e) {
            throw e;
        } catch (Exception e) {
            LOGGER.error("Error starting server", e);
            System.exit(1);
        }
    }

    /** Starts one bounded caller wait; cleanup continues independently if owned work is still running. */
    public void stop() {
        awaitStop((long) ConfigAdapter.shutdownDrainSeconds() + 30L, TimeUnit.SECONDS);
    }

    /**
     * Starts exact-once shutdown and exposes read-only completion without transferring cancellation ownership.
     *
     * @return read-only outcome; successful completion follows owned Flight-worker return and cleanup
     *         attempts, while exceptional completion does not prove quiescence or closed resources
     */
    public java.util.concurrent.CompletionStage<Void> stopAsync() {
        java.util.concurrent.CompletableFuture<Void> startup;
        synchronized (lifecycle) {
            if (stopRequested) {
                return stopView;
            }
            stopRequested = true;
            startup = startupFinished;
            if (startupClaimed && !startup.isDone()) {
                // A racing startup may still publish its transport; refuse its new planning calls.
                stopGate.close();
            }
            shutdownPhase = "waiting-for-startup";
        }
        try {
            Thread coordinator = new Thread(() -> coordinateStop(startup), "flight-server-stop");
            coordinator.setDaemon(false);
            coordinator.start();
        } catch (RuntimeException | Error failure) {
            shutdownPhase = "failed";
            stopCompletion.completeExceptionally(failure);
        }
        return stopView;
    }

    /**
     * Waits only this caller's budget; timing out or interrupting never cancels shared cleanup.
     *
     * @param timeout caller wait budget
     * @param unit budget unit
     * @return true if cleanup completed, including a recorded exceptional completion
     */
    boolean awaitStop(long timeout, TimeUnit unit) {
        stopAsync();
        try {
            stopCompletion.get(timeout, unit);
            return true;
        } catch (java.util.concurrent.TimeoutException pending) {
            LOGGER.warn("shutdownPending=true phase={}", shutdownPhase);
            return false;
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            LOGGER.warn("shutdownPending=true phase={} callerInterrupted=true", shutdownPhase);
            return false;
        } catch (java.util.concurrent.ExecutionException failure) {
            LOGGER.error("Shutdown completed with cleanup failures", failure.getCause());
            return true;
        }
    }

    /** Claims single-use startup without holding the lifecycle monitor across initialization. */
    void beginStartup() {
        synchronized (lifecycle) {
            if (startupClaimed || stopRequested) {
                throw new IllegalStateException("Server startup is single-use and cannot follow stop");
            }
            startupClaimed = true;
            startupFinished = new java.util.concurrent.CompletableFuture<>();
        }
    }

    /** Publishes all startup acquisitions before shutdown may inspect them; safe to call twice. */
    void finishStartup() {
        java.util.concurrent.CompletableFuture<Void> finished;
        synchronized (lifecycle) {
            finished = startupFinished;
        }
        finished.complete(null);
    }

    /** Refuses further startup publication milestones after a concurrent stop request. */
    private void requireStartupRunning() {
        if (stopRequested) {
            throw new StartupStopped();
        }
    }

    /** Signals an intentional concurrent stop separately from a fatal startup failure. */
    private static final class StartupStopped extends RuntimeException { }

    /**
     * Waits for actual owned execution boundaries before attempting dependent cleanup once.
     *
     * @param startup handoff of the single startup attempt, or an already completed empty handoff
     */
    private void coordinateStop(java.util.concurrent.CompletableFuture<Void> startup) {
        ShutdownFailures failures = new ShutdownFailures();
        try {
            startup.join();
            if (metricsService != null) {
                failures.attempt(metricsService::close);
                metricsService = null;
            }
            shutdownPhase = "stopping-transport";
            if (server != null) {
                grpcNettyLogger = java.util.logging.Logger.getLogger("io.grpc.netty");
                grpcNettyLogger.setLevel(java.util.logging.Level.SEVERE);
                failures.attempt(() -> {
                    int seconds = ConfigAdapter.shutdownDrainSeconds();
                    if (seconds > 0 && component != null) {
                        drain(server, component.clusterService(), stopGate, seconds);
                    }
                });
                failures.captureInterrupt();
                // Continue transport shutdown even when metrics, drain or deregistration failed.
                failures.attempt(server::shutdown);
                failures.attempt(server::close);
                failures.captureInterrupt();
                boolean terminated = false;
                while (!terminated) {
                    try {
                        server.awaitTermination();
                        terminated = true;
                    } catch (InterruptedException interrupted) {
                        failures.record(interrupted);
                    }
                }
            }
            shutdownPhase = "waiting-for-flight";
            flightExecutor.shutdown();
            while (!flightExecutor.isTerminated()) {
                try {
                    flightExecutor.awaitTermination(1, TimeUnit.DAYS);
                } catch (InterruptedException interrupted) {
                    failures.record(interrupted);
                }
            }
            shutdownPhase = "closing-dependencies";
            if (distributedComplete != null) {
                failures.attempt(distributedComplete::close);
                distributedComplete = null;
            }
            if (component != null) {
                failures.attempt(() -> component.executionService().close());
                failures.attempt(() -> component.authorization().close());
                failures.attempt(() -> component.duckDb().close());
                failures.attempt(() -> component.storeRegistry().close());
                failures.attempt(() -> component.clusterService().close());
                failures.attempt(() -> component.allocator().close());
            }
            if (hdfsTicketCache != null) {
                failures.attempt(hdfsTicketCache::close);
                hdfsTicketCache = null;
            }
            if (flightSecurity != null) {
                failures.attempt(flightSecurity::close);
                flightSecurity = null;
            }
        } catch (RuntimeException | Error unexpected) {
            failures.record(unexpected);
        } finally {
            shutdownPhase = failures.first == null ? "closed" : "failed";
            if (failures.first == null) {
                LOGGER.info("Flight SQL shutdown completed; owned Flight workers returned");
                stopCompletion.complete(null);
            } else {
                stopCompletion.completeExceptionally(failures.first);
            }
            if (failures.interrupted) {
                Thread.currentThread().interrupt();
            }
        }
    }

    /** Accumulates distinct close errors while keeping later safe cleanup waits usable. */
    private static final class ShutdownFailures {
        private Throwable first;
        private boolean interrupted;

        /**
         * Attempts one safe cleanup stage.
         *
         * @param action one already ordered shutdown action
         */
        private void attempt(AutoCloseable action) {
            try {
                action.close();
            } catch (Exception | Error failure) {
                record(failure);
            }
            captureInterrupt();
        }

        /**
         * Retains a distinct later error without replacing the primary.
         *
         * @param failure shutdown error
         */
        private void record(Throwable failure) {
            interrupted |= failure instanceof InterruptedException;
            if (first == null) {
                first = failure;
            } else if (first != failure && java.util.Arrays.stream(first.getSuppressed()).noneMatch(e -> e == failure)) {
                first.addSuppressed(failure);
            }
        }

        /** Clears consumed coordinator interrupts until all safe cleanup stages have run. */
        private void captureInterrupt() {
            if (Thread.interrupted()) {
                record(new InterruptedException("Shutdown coordinator interrupted"));
            }
        }
    }

    /**
     * Drains a stopping server (shutdownDrainSeconds): takes it out of the cluster's pool, refuses
     * new calls ({@code UNAVAILABLE}) and waits for the running ones.
     *
     * @param server  Flight server
     * @param cluster cluster service of the server
     * @param seconds longest wait for the running calls
     * @return true when every running call ended in time
     */
    static boolean drain(FlightServer server, ClusterService cluster, int seconds) {
        return drain(server, cluster, null, seconds);
    }

    /**
     * Drains a stopping server in this order (item 37 (b)): takes it out of the cluster's pool,
     * answers new queries {@code UNAVAILABLE 'The server is stopping; retry the query'} through
     * the gate while the server still accepts calls, waits for the running calls, and only then
     * shuts the Flight server down; without a gate the server shuts down at once and refuses new
     * calls at the transport.
     *
     * @param server  Flight server
     * @param cluster cluster service of the server
     * @param gate    the server's stop gate, or null
     * @param seconds longest wait for the running calls
     * @return true when every running call ended in time
     */
    static boolean drain(FlightServer server, ClusterService cluster, StopGate gate, int seconds) {
        long t0 = System.nanoTime();
        long deadline = t0 + TimeUnit.SECONDS.toNanos(seconds);
        cluster.deregister();
        boolean drained;
        try {
            if (gate != null) {
                gate.close();
                LOGGER.info("shutdownDrain=started runningCalls={} (new queries are answered UNAVAILABLE)",
                        gate.running());
                gate.awaitIdle(deadline - System.nanoTime(), TimeUnit.NANOSECONDS);
            }
            server.shutdown();
            drained = server.awaitTermination(Math.max(0, deadline - System.nanoTime()),
                    TimeUnit.NANOSECONDS);
            if (gate != null) {
                // A DoGet may start between the gate's idle and the shutdown, and a call's end
                // reaches the gate on the call executor after its transport ended (item 38 (2)):
                // wait for those too, at least a short grace past the deadline.
                drained &= gate.awaitIdle(Math.max(deadline - System.nanoTime(), END_GRACE_NANOS),
                        TimeUnit.NANOSECONDS);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            drained = false;
        }
        if (gate == null) {
            LOGGER.info("shutdownDrain={} after {} ms (at most {} s)", drained ? "done" : "timeout",
                    (System.nanoTime() - t0) / 1_000_000, seconds);
        } else if (gate.running() == 0) {
            LOGGER.info("shutdownDrain={} after {} ms (at most {} s) refusedQueries={} runningCalls=0",
                    drained ? "done" : "timeout", (System.nanoTime() - t0) / 1_000_000, seconds,
                    gate.refused());
        } else {
            LOGGER.warn("shutdownDrain=timeout after {} ms (at most {} s) refusedQueries={} runningCalls={}"
                    + " methods={}: these calls are cut", (System.nanoTime() - t0) / 1_000_000, seconds,
                    gate.refused(), gate.running(), gate.runningMethods());
        }
        return drained;
    }

    /**
     * Registers the server's stop with Hadoop's shutdown hooks, ahead of Hadoop's own hook that
     * closes every cached FileSystem (item 37 (b)): JVM shutdown hooks run at the same time, so
     * running queries met "IOException: Filesystem closed" during the drain. Without Hadoop on
     * the class path, a plain JVM hook.
     *
     * @param stop the stop
     */
    static void addShutdownHook(Runnable stop) {
        try {
            long timeoutSeconds = ConfigAdapter.shutdownDrainSeconds() + 30L;
            org.apache.hadoop.util.ShutdownHookManager.get().addShutdownHook(stop,
                    org.apache.hadoop.fs.FileSystem.SHUTDOWN_HOOK_PRIORITY + 20, timeoutSeconds,
                    TimeUnit.SECONDS);
        } catch (NoClassDefFoundError e) {
            Runtime.getRuntime().addShutdownHook(new Thread(stop, "flight-shutdown"));
        }
    }

    /**
     * Lets the producer merge complete answers from endpoint answers read from the nodes
     * (distributedComplete); peer clients trust distributedCompleteTrustedCertificates, else this
     * node's own certificate. With distributedAggregateMinBytes alone only big aggregates are
     * merged (item 55).
     *
     * @param aggregateMinBytes 0 under distributedComplete, else the least bytes after pruning of
     *        a merged aggregate
     * @return checker of the signed identities of node-to-node calls
     */
    private InternalCallIdentity startDistributedComplete(long aggregateMinBytes) {
        String trusted = ConfigAdapter.distributedCompleteTrustedCertificates(ConfigSource.system());
        File certificates = trusted != null ? new File(trusted) : flightSecurity.certificate();
        int configured = ConfigAdapter.distributedCompletePeerStreams(ConfigSource.system());
        long direct = OutboundBudget.maxDirectMemory();
        long allocatorLimit = PeerStreamAdmission.effectiveLimit(component.allocator());
        PeerStreamAdmission admission = new PeerStreamAdmission(configured > 0 ? configured
                : PeerStreamAdmission.defaultPermits(direct, allocatorLimit),
                ConfigAdapter.distributedCompleteAdmissionWaitMillis(ConfigSource.system()));
        // The peer streams are read into the Arrow allocator: its limit (arrowAllocatorLimitBytes,
        // default 2 GiB) bounds them even when direct memory is larger (item 39 (d)).
        LOGGER.info("distributedComplete peer streams: {} ({}), a merge waits at most {} ms for room;"
                + " one-row merges are not counted", admission.permits(), configured > 0 ? "set"
                : "one per 128 MiB of min(direct memory " + (direct >> 20) + " MiB, Arrow allocator limit "
                        + (allocatorLimit >> 20) + " MiB)",
                ConfigAdapter.distributedCompleteAdmissionWaitMillis(ConfigSource.system()));
        distributedComplete = new DistributedComplete(component.queryPlanner(),
                component.clusterService(), component.executionService(), component.allocator(),
                DistributedComplete.clientFactory(component.allocator(), certificates), admission);
        boolean pointLookupsLocal = ConfigAdapter.distributedCompletePointLookupsLocal(ConfigSource.system());
        distributedComplete.pointLookupsLocal(pointLookupsLocal);
        int aggregateFiles = ConfigAdapter.distributedCompleteLocalAggregateMaxFiles(ConfigSource.system());
        distributedComplete.localAggregateMaxFiles(aggregateFiles);
        long scanBytes = ConfigAdapter.distributedCompleteLocalScanMaxBytes(ConfigSource.system());
        distributedComplete.localScanMaxBytes(scanBytes);
        boolean forwardScans = ConfigAdapter.distributedCompleteForwardScans(ConfigSource.system());
        distributedComplete.forwardScans(forwardScans);
        int scanStreams = ConfigAdapter.distributedCompleteScanStreamsPerNode(ConfigSource.system());
        distributedComplete.scanStreamsPerNode(scanStreams);
        int smallEndpoints = ConfigAdapter.distributedCompleteSmallAnswerEndpointsPerNode(ConfigSource.system());
        distributedComplete.smallAnswerEndpointsPerNode(smallEndpoints);
        int snapshotMillis = ConfigAdapter.distributedCompleteClusterSnapshotMillis(ConfigSource.system());
        component.queryPlanner().mergeClusterSnapshotMillis(snapshotMillis);
        boolean mergeLoad = ConfigAdapter.distributedCompleteMergeLoadTracking(ConfigSource.system());
        component.queryPlanner().mergeLoadTracking(mergeLoad);
        if (!mergeLoad) {
            LOGGER.info("distributedComplete merge plans keep their load on this node (not in the cluster maps)");
        }
        LOGGER.info("distributedComplete merge plans reuse the cluster's live servers and loads for {} ms",
                snapshotMillis);
        LOGGER.info("distributedComplete one-row aggregates and small LIMITs: {} endpoints per node",
                smallEndpoints == 0 ? "endpointsPerServer" : Integer.toString(smallEndpoints));
        LOGGER.info("distributedComplete plain scans: {}; endpoint streams per node: {}", forwardScans
                ? "endpoint batches forwarded as they are" : "merged through DuckDB",
                scanStreams == 0 ? "all at once" : scanStreams + " at a time");
        LOGGER.info("distributedComplete point lookups: {}", pointLookupsLocal
                ? "local (computed on the planning node when it can read the files); filtered one-row"
                        + " aggregates: local when footer pruning keeps <= " + aggregateFiles + " files"
                        + "; one-row aggregates and LIMIT <= 10000 queries: local when their files after"
                        + " pruning have <= " + (scanBytes >> 20) + " MiB; unfiltered count(*): local"
                : "merge (on probation: no permits until 16 MiB read)");
        distributedComplete.aggregatesOnly(aggregateMinBytes);
        if (aggregateMinBytes > 0) {
            LOGGER.info("distributedAggregateMinBytes={} MiB: complete answers of aggregates over at least"
                    + " this many bytes after footer pruning are merged across the nodes, all other queries"
                    + " computed on the receiving node", aggregateMinBytes >> 20);
        }
        component.producer().useDistributedComplete(distributedComplete);
        LOGGER.warn("{}: complete answers are merged from endpoint answers read"
                + " from the nodes as the client's user; the cluster's ticket secret now allows"
                + " impersonating any user from a live member's address - protect it like a keytab",
                aggregateMinBytes > 0 ? "distributedAggregateMinBytes" : "distributedComplete=true");
        return component.clusterService().internalCallIdentity();
    }

    /**
     * Combines the gRPC Netty builder settings of the server: keepalive permit, outbound budget
     * and the removal of stack frames from error texts sent to clients.
     *
     * @param outboundBudget budget shared by all Flight streams
     * @return gRPC Netty server builder customizer
     */
    static java.util.function.Consumer<io.grpc.netty.NettyServerBuilder> grpcOptions(
            OutboundBudget outboundBudget) {
        return keepAlivePermit().andThen(builder -> builder.intercept(outboundBudget)
                .intercept(new StackTraceTrimmer()));
    }

    /**
     * Creates the outbound byte budget all Flight streams of this server share.
     *
     * @param config server configuration
     * @return the configured budget, else one derived from the direct memory limit
     */
    static OutboundBudget outboundBudget(AppConfig config) {
        long configured = config.flightOutboundBudgetBytes();
        return new OutboundBudget(configured > 0 ? configured : OutboundBudget.defaultBudgetBytes());
    }

    /**
     * Lets clients send HTTP/2 keepalive pings as often as every
     * {@value #KEEPALIVE_PERMIT_SECONDS} seconds, also on idle connections. Clients use them to
     * notice a node that vanished without closing its connections (host or address gone) within
     * seconds, and read from a backup location instead; gRPC's default (one ping per 5 minutes)
     * closes the connection of such a client, and every stream on it, after a few pings.
     *
     * @return gRPC Netty server builder customizer
     */
    static java.util.function.Consumer<io.grpc.netty.NettyServerBuilder> keepAlivePermit() {
        return builder -> builder
                .permitKeepAliveTime(KEEPALIVE_PERMIT_SECONDS, TimeUnit.SECONDS)
                .permitKeepAliveWithoutCalls(true);
    }

    /**
     * Waits for all Hazelcast cluster nodes to connect.
     * @param hosts expected host addresses
     * @param timeoutSec max wait time in seconds
     * @throws IllegalStateException if timeout reached or interrupted
     */
    private void waitForCluster(String[] hosts, int timeoutSec) {
        HazelcastInstance hazelcast = component.clusterService().getHazelcastInstance();
        long t = System.nanoTime();
        ReentrantLock membershipLock = new ReentrantLock();
        Condition membershipChanged = membershipLock.newCondition();

        LOGGER.info("Waiting up to {}s for {} nodes to connect (hosts: {})",
                timeoutSec, hosts.length, Arrays.toString(hosts));

        java.util.UUID listenerId = hazelcast.getCluster().addMembershipListener(
                new MembershipAdapter() {
                    @Override
                    public void memberAdded(MembershipEvent e) {
                        membershipLock.lock();
                        try {
                            membershipChanged.signalAll();
                        } finally {
                            membershipLock.unlock();
                        }
                    }
                });

        try {
            boolean joined = awaitMemberCount(
                    () -> hazelcast.getCluster().getMembers().size(),
                    membershipLock, membershipChanged, hosts.length,
                    TimeUnit.SECONDS.toMillis(timeoutSec));
            if (!joined) {
                long elapsed = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - t);
                int connected = hazelcast.getCluster().getMembers().size();
                String msg = String.format(
                        "Cluster join timeout after %ds: only %d of %d nodes connected. "
                                + "Expected hosts: %s.",
                        elapsed, connected, hosts.length, Arrays.toString(hosts));
                LOGGER.error(msg);
                throw new IllegalStateException(msg);
            }
        } catch (InterruptedException e) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException("Interrupted while waiting for cluster join", e);
        } finally {
            hazelcast.getCluster().removeMembershipListener(listenerId);
        }

        LogUtil.logTiming(t, "cluster.waitForMembers", "expected=" + hosts.length);
        long totalSec = TimeUnit.NANOSECONDS.toSeconds(System.nanoTime() - t);
        LOGGER.info("All {} nodes connected in {}s. Initializing...", hosts.length, totalSec);
    }

    /**
     * Waits until a changing member count reaches the expected value.
     *
     * @param memberCount current member-count supplier
     * @param lock lock guarding membership-change signals
     * @param membershipChanged condition signalled after membership changes
     * @param expected expected member count
     * @param timeoutMillis maximum wait time in milliseconds
     * @return true when expected count is reached, false on timeout
     * @throws InterruptedException if waiting is interrupted
     * @throws IllegalArgumentException if expected count or timeout is not positive
     */
    static boolean awaitMemberCount(IntSupplier memberCount, ReentrantLock lock,
            Condition membershipChanged, int expected, long timeoutMillis)
            throws InterruptedException {
        if (expected <= 0 || timeoutMillis <= 0) {
            throw new IllegalArgumentException(
                    "Expected member count and timeout must be positive");
        }

        long remainingNanos = TimeUnit.MILLISECONDS.toNanos(timeoutMillis);
        lock.lockInterruptibly();
        try {
            while (memberCount.getAsInt() < expected) {
                if (remainingNanos <= 0) {
                    return false;
                }
                remainingNanos = membershipChanged.awaitNanos(remainingNanos);
            }
            return true;
        } finally {
            lock.unlock();
        }
    }

    /**
     * Gets the value of a named CLI argument.
     * @param args CLI arguments array
     * @param key argument name
     * @param defaultValue default if not found
     * @return argument value or default
     */
    private String getArgValue(String[] args, String key, String defaultValue) {
        for (int i = 0; i < args.length; i++) {
            if (args[i].equals(key) && i + 1 < args.length) {
                return args[i + 1];
            }
        }
        return defaultValue;
    }

    /**
     * Main entry point.
     *
     * @param args CLI arguments
     * @throws Exception on startup failure
     */
    public static void main(String... args) throws Exception {
        HadoopArrowFlightServer server = new HadoopArrowFlightServer();
        if (!startOrReport(() -> server.start(args))) {
            System.exit(1);
        }
    }

    /**
     * Runs the server start and logs a failure instead of throwing it. Hazelcast and gRPC threads
     * are not daemons, so a start that fails before it serves (storage that cannot be opened, a
     * cluster join timeout) would otherwise leave a process that never becomes ready.
     *
     * @param start server start
     * @return true when the start returned normally, false when it failed
     */
    static boolean startOrReport(Runnable start) {
        try {
            start.run();
            return true;
        } catch (RuntimeException | Error e) {
            LOGGER.error("The server failed to start", e);
            return false;
        }
    }

    /** Longest libhdfs3 connect / read timeout, in ms, that keeps a vanished DataNode from stalling reads. */
    private static final long HDFS_TIMEOUT_LIMIT_MILLIS = 60_000;

    /**
     * Finds libhdfs3 timeouts that let DuckDB's HDFS reads wait minutes for a DataNode that has gone
     * away: the library defaults to a 600 s connect and a 3600 s read timeout.
     *
     * @param confPath the LIBHDFS3_CONF file, or null
     * @return one line per timeout that is unset or longer than a minute
     */
    static java.util.List<String> longHdfsTimeouts(String confPath) {
        return longHdfsTimeouts(confPath, true, true);
    }

    /**
     * Finds libhdfs3 timeouts that let DuckDB's HDFS reads wait minutes, among those that come
     * from the LIBHDFS3_CONF file: a timeout the server sets in DuckDB wins over the file.
     *
     * @param confPath the LIBHDFS3_CONF file, or null
     * @param connect whether the connect timeout comes from the file
     * @param read whether the read timeout comes from the file
     * @return one line per checked timeout that is unset or longer than a minute
     */
    static java.util.List<String> longHdfsTimeouts(String confPath, boolean connect, boolean read) {
        java.util.List<String> problems = new java.util.ArrayList<>();
        if (!connect && !read) {
            return problems;
        }
        java.util.Map<String, String> props = libhdfs3Properties(confPath);
        java.util.List<String> keys = new java.util.ArrayList<>();
        if (connect) {
            keys.add("input.connect.timeout");
        }
        if (read) {
            keys.add("input.read.timeout");
        }
        for (String key : keys) {
            String value = props.get(key);
            long millis;
            try {
                millis = value == null ? -1 : Long.parseLong(value);
            } catch (NumberFormatException e) {
                millis = -1;
            }
            if (millis <= 0 || millis > HDFS_TIMEOUT_LIMIT_MILLIS) {
                problems.add("libhdfs3 " + key + " is "
                        + (value == null ? "not set (library default: minutes)" : value + " ms"));
            }
        }
        return problems;
    }

    /** libhdfs3 NameNode RPC timeouts and the values tested on the secure HA stand (host crash, failover). */
    private static final java.util.Map<String, Long> HDFS_RPC_TIMEOUTS = java.util.Map.of(
            "rpc.client.connect.timeout", 5_000L,
            "rpc.client.read.timeout", 15_000L,
            "rpc.client.write.timeout", 15_000L,
            "rpc.client.timeout", 20_000L);

    /**
     * Finds libhdfs3 NameNode RPC timeouts that let a query wait minutes when the active NameNode
     * host disappears: the library defaults to a 600 s connect and 3600 s read, write and call
     * timeouts, and the hadoopfs extension has no setting for them.
     *
     * @param confPath the LIBHDFS3_CONF file, or null
     * @return one line per RPC timeout that is unset or longer than a minute, in name order
     */
    static java.util.List<String> longHdfsRpcTimeouts(String confPath) {
        java.util.Map<String, String> props = libhdfs3Properties(confPath);
        java.util.List<String> problems = new java.util.ArrayList<>();
        for (String key : new java.util.TreeSet<>(HDFS_RPC_TIMEOUTS.keySet())) {
            String value = props.get(key);
            long millis;
            try {
                millis = value == null ? -1 : Long.parseLong(value);
            } catch (NumberFormatException e) {
                millis = -1;
            }
            if (millis <= 0 || millis > HDFS_TIMEOUT_LIMIT_MILLIS) {
                problems.add("libhdfs3 " + key + " is "
                        + (value == null ? "not set (library default: minutes)" : value + " ms")
                        + ", e.g. " + HDFS_RPC_TIMEOUTS.get(key));
            }
        }
        return problems;
    }

    /**
     * Returns the hadoopfs extension file DuckDB loads, resolved with the command line's data dir.
     *
     * @return file, or null when none is configured
     */
    static java.nio.file.Path hdfsExtensionFile() {
        String file = ConfigAdapter.duckDbHdfsExtension(ConfigSource.system());
        return file == null ? null : java.nio.file.Path.of(file);
    }

    /**
     * Reads the name/value properties of a libhdfs3 configuration file.
     *
     * @param confPath the LIBHDFS3_CONF file, or null
     * @return the properties; empty when the path is unset or the file cannot be read
     */
    static java.util.Map<String, String> libhdfs3Properties(String confPath) {
        java.util.Map<String, String> props = new java.util.HashMap<>();
        if (confPath != null && !confPath.isBlank()) {
            try {
                javax.xml.parsers.DocumentBuilderFactory factory =
                        javax.xml.parsers.DocumentBuilderFactory.newInstance();
                factory.setFeature("http://apache.org/xml/features/disallow-doctype-decl", true);
                org.w3c.dom.NodeList list = factory.newDocumentBuilder()
                        .parse(new java.io.File(confPath)).getElementsByTagName("property");
                for (int i = 0; i < list.getLength(); i++) {
                    org.w3c.dom.Element property = (org.w3c.dom.Element) list.item(i);
                    org.w3c.dom.NodeList names = property.getElementsByTagName("name");
                    org.w3c.dom.NodeList values = property.getElementsByTagName("value");
                    if (names.getLength() > 0 && values.getLength() > 0) {
                        props.put(names.item(0).getTextContent().trim(),
                                values.item(0).getTextContent().trim());
                    }
                }
            } catch (Exception e) {
                LOGGER.warn("Cannot read LIBHDFS3_CONF {}: {}", confPath, e.getMessage());
            }
        }
        return props;
    }
}
