package pro.surpin.data.arrowflight.server.adapters;

import com.google.protobuf.Any;
import com.google.protobuf.ByteString;
import com.google.protobuf.Message;
import com.google.protobuf.ProtocolStringList;
import org.apache.arrow.flight.Action;
import org.apache.arrow.flight.ActionType;
import org.apache.arrow.flight.CallStatus;
import org.apache.arrow.flight.CloseSessionRequest;
import org.apache.arrow.flight.CloseSessionResult;
import org.apache.arrow.flight.FlightConstants;
import org.apache.arrow.flight.FlightDescriptor;
import org.apache.arrow.flight.FlightEndpoint;
import org.apache.arrow.flight.FlightInfo;
import org.apache.arrow.flight.FlightProducer;
import org.apache.arrow.flight.FlightRuntimeException;
import org.apache.arrow.flight.GetSessionOptionsRequest;
import org.apache.arrow.flight.GetSessionOptionsResult;
import org.apache.arrow.flight.Location;
import org.apache.arrow.flight.NoOpSessionOptionValueVisitor;
import org.apache.arrow.flight.Result;
import org.apache.arrow.flight.SchemaResult;
import org.apache.arrow.flight.SessionOptionValue;
import org.apache.arrow.flight.SetSessionOptionsRequest;
import org.apache.arrow.flight.SetSessionOptionsResult;
import org.apache.arrow.flight.Ticket;
import org.apache.arrow.flight.sql.BasicFlightSqlProducer;
import org.apache.arrow.flight.sql.SqlInfoBuilder;
import org.apache.arrow.flight.sql.impl.FlightSql;
import org.apache.arrow.memory.BufferAllocator;
import org.apache.arrow.vector.VectorSchemaRoot;
import org.apache.arrow.vector.types.pojo.Schema;
import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import pro.surpin.data.arrowflight.server.duckdb.DuckDbErrors;
import pro.surpin.data.arrowflight.server.LogUtil;
import pro.surpin.data.arrowflight.spi.catalog.CatalogView;
import pro.surpin.data.arrowflight.spi.catalog.TableName;
import pro.surpin.data.arrowflight.server.AllowAllAuthorization;
import pro.surpin.data.arrowflight.server.FlightAuthorization;
import org.slf4j.MDC;

import java.io.IOException;
import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Map;
import java.util.concurrent.TimeUnit;

import pro.surpin.data.arrowflight.server.model.ExecutionPath;
import pro.surpin.data.arrowflight.server.model.HandleState;
import pro.surpin.data.arrowflight.server.model.ExecutionPathTracker;
import pro.surpin.data.arrowflight.server.model.QueryPlan;
import pro.surpin.data.arrowflight.server.metrics.ExecutionPathRecorder;
import pro.surpin.data.arrowflight.server.metrics.MetricsService;
import pro.surpin.data.arrowflight.server.services.CatalogViews;
import pro.surpin.data.arrowflight.server.services.RuntimeFilters;
import pro.surpin.data.arrowflight.server.services.QueryRestrictions;
import pro.surpin.data.arrowflight.server.services.ClusterService;
import pro.surpin.data.arrowflight.server.services.DistributedComplete;
import pro.surpin.data.arrowflight.server.services.ExecutionService;
import pro.surpin.data.arrowflight.server.services.MetadataService;
import pro.surpin.data.arrowflight.server.services.QueryPlanner;
import pro.surpin.data.arrowflight.server.services.TableStatisticsService;

import static com.google.protobuf.ByteString.copyFrom;
import static java.util.UUID.randomUUID;

/**
 * Flight SQL producer that handles metadata and query execution requests.
 */
public final class FlightSqlProducer extends BasicFlightSqlProducer implements AutoCloseable {

    private static final Logger LOGGER = LoggerFactory.getLogger(FlightSqlProducer.class);

    /** Whether this node logged a refused query's failure with its stack already. */
    private final java.util.concurrent.atomic.AtomicBoolean refusalStackLogged =
            new java.util.concurrent.atomic.AtomicBoolean();
    /** Counts stream executions, for query ids in the log. */
    private static final java.util.concurrent.atomic.AtomicLong EXECUTIONS = new java.util.concurrent.atomic.AtomicLong();
    /** Flight SQL session option naming the schema of plain table names (item 39 (a)). */
    static final String SESSION_SCHEMA = "schema";
    private static final String SCHEMA_NOT_FOUND_MESSAGE = "Could not find Arrow schema for query";
    /** Description of the BeginTransaction refusal. */
    static final String TRANSACTIONS_UNSUPPORTED = "This server has no transactions (SqlInfo"
            + " FLIGHT_SQL_SERVER_TRANSACTION = NONE); use autocommit";

    /** Location of metadata endpoints; null = none, the client reads over its own connection. */
    private final Location metadataLocation;
    private final BufferAllocator allocator;
    private final MetadataService metadataService;
    private final QueryPlanner queryPlanner;
    private final ExecutionService executionService;
    private final ClusterService clusterService;
    private final SqlInfoBuilder sqlInfoBuilder;
    private final FlightAuthorization authorization;
    /** Merges complete answers from endpoint answers (distributedComplete); null when off. */
    private volatile DistributedComplete distributedComplete;
    /** Whether plain Flight descriptors (SQL text commands, table paths) are read (plainFlightCommands). */
    private volatile boolean plainCommands;
    private final String defaultResultMode;
    private final java.util.Set<Integer> knownSqlInfo;

    /**
     * @param location server location; unused, endpoints of metadata calls carry no location
     * @param allocator Arrow buffer allocator
     * @param metadataService metadata lookup service
     * @param queryPlanner query planning and endpoint determination
     * @param executionService query execution service
     * @param clusterService cluster state management
     */
    public FlightSqlProducer(Location location, BufferAllocator allocator,
            MetadataService metadataService, QueryPlanner queryPlanner,
            ExecutionService executionService, ClusterService clusterService) {
        this(location, allocator, metadataService, queryPlanner,
                executionService, clusterService, new AllowAllAuthorization());
    }

    /**
     * Creates a producer with authorization enforcement.
     *
     * @param location server location; metadata endpoints carry no location
     * @param allocator Arrow buffer allocator
     * @param metadataService metadata lookup service
     * @param queryPlanner query planning service
     * @param executionService query execution service
     * @param clusterService cluster state management
     * @param authorization authorization evaluator
     */
    public FlightSqlProducer(Location location, BufferAllocator allocator,
            MetadataService metadataService, QueryPlanner queryPlanner,
            ExecutionService executionService, ClusterService clusterService,
            FlightAuthorization authorization) {
        this(location, allocator, metadataService, queryPlanner, executionService,
                clusterService, authorization, "partial");
    }

    /**
     * Creates the producer with the result mode clients get when they do not ask for one.
     *
     * @param location server location; metadata endpoints carry no location
     * @param allocator Arrow buffer allocator
     * @param metadataService metadata lookup service
     * @param queryPlanner query planning and endpoint determination
     * @param executionService query execution service
     * @param clusterService cluster state management
     * @param defaultResultMode {@code complete} or {@code partial}
     */
    @SuppressWarnings("java:S107") // Dependencies of the producer, wired in one place.
    public FlightSqlProducer(Location location, BufferAllocator allocator,
            MetadataService metadataService, QueryPlanner queryPlanner,
            ExecutionService executionService, ClusterService clusterService,
            String defaultResultMode) {
        this(location, allocator, metadataService, queryPlanner, executionService,
                clusterService, new AllowAllAuthorization(), defaultResultMode);
    }

    /**
     * Creates the producer with authorization and a default result mode.
     *
     * @param location server location; metadata endpoints carry no location
     * @param allocator Arrow buffer allocator
     * @param metadataService metadata lookup service
     * @param queryPlanner query planning and endpoint determination
     * @param executionService query execution service
     * @param clusterService cluster state management
     * @param authorization authorization evaluator
     * @param defaultResultMode {@code complete} or {@code partial}
     */
    @SuppressWarnings("java:S107") // Dependencies of the producer, wired in one place.
    public FlightSqlProducer(Location location, BufferAllocator allocator,
            MetadataService metadataService, QueryPlanner queryPlanner,
            ExecutionService executionService, ClusterService clusterService,
            FlightAuthorization authorization, String defaultResultMode) {
        this(location, allocator, metadataService, queryPlanner, executionService,
                clusterService, authorization, defaultResultMode, false);
    }

    /**
     * Creates the producer with authorization, a default result mode and the choice of where
     * clients read metadata from.
     *
     * @param location server location (the advertised URI)
     * @param allocator Arrow buffer allocator
     * @param metadataService metadata lookup service
     * @param queryPlanner query planning and endpoint determination
     * @param executionService query execution service
     * @param clusterService cluster state management
     * @param authorization authorization evaluator
     * @param defaultResultMode {@code complete} or {@code partial}
     * @param advertiseMetadataLocation true: metadata endpoints carry {@code location};
     *                                  false: no location, the client reads them over the
     *                                  connection it already has
     */
    @SuppressWarnings({"java:S107", "checkstyle:ParameterNumber"}) // Wired in one place.
    public FlightSqlProducer(Location location, BufferAllocator allocator,
            MetadataService metadataService, QueryPlanner queryPlanner,
            ExecutionService executionService, ClusterService clusterService,
            FlightAuthorization authorization, String defaultResultMode,
            boolean advertiseMetadataLocation) {
        this.defaultResultMode = defaultResultMode == null ? "partial" : defaultResultMode.trim();
        this.metadataLocation = advertiseMetadataLocation ? location : null;
        this.allocator = allocator;
        this.metadataService = metadataService;
        this.queryPlanner = queryPlanner;
        this.executionService = executionService;
        this.clusterService = clusterService;
        this.authorization = authorization;

        this.sqlInfoBuilder = new SqlInfoBuilder();
        sqlInfoBuilder
                .withFlightSqlServerName("Hadoop-Arrow-Parquet Source")
                .withFlightSqlServerVersion("0.0.1")
                .withFlightSqlServerArrowVersion("0.0.1")
                .withFlightSqlServerReadOnly(true)
                .withFlightSqlServerSql(true)
                .withFlightSqlServerSubstrait(false)
                .withFlightSqlServerTransaction(
                        FlightSql.SqlSupportedTransaction.SQL_SUPPORTED_TRANSACTION_NONE)
                // Read-only server: no CREATE / DROP of catalogs, schemas or tables over Flight SQL.
                .withSqlDdlCatalog(false)
                .withSqlDdlSchema(false)
                .withSqlDdlTable(false)
                .withSqlIdentifierCase(
                        FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_LOWERCASE)
                .withSqlQuotedIdentifierCase(
                        FlightSql.SqlSupportedCaseSensitivity.SQL_CASE_SENSITIVITY_UNKNOWN)
                .withSqlAllTablesAreSelectable(true)
                .withSqlNullOrdering(FlightSql.SqlNullOrdering.SQL_NULLS_SORTED_AT_END)
                .withSqlIdentifierQuoteChar("\"")
                .withSqlMaxColumnsInTable(1000);
        this.knownSqlInfo = knownSqlInfo(sqlInfoBuilder);
    }

    /**
     * Lists the SqlInfo ids the builder has a value for, by sending them all to a recorder.
     *
     * @param builder configured SqlInfo builder
     * @return ids with a value
     */
    private static java.util.Set<Integer> knownSqlInfo(SqlInfoBuilder builder) {
        java.util.Set<Integer> ids = new java.util.HashSet<>();
        FlightProducer.ServerStreamListener recorder = (FlightProducer.ServerStreamListener)
                java.lang.reflect.Proxy.newProxyInstance(
                        FlightSqlProducer.class.getClassLoader(),
                        new Class<?>[] {FlightProducer.ServerStreamListener.class},
                        (proxy, method, args) -> {
                            if (method.getName().equals("start")
                                    && args[0] instanceof VectorSchemaRoot root) {
                                org.apache.arrow.vector.UInt4Vector names =
                                        (org.apache.arrow.vector.UInt4Vector) root.getVector(0);
                                for (int row = 0; row < root.getRowCount(); row++) {
                                    ids.add(names.get(row));
                                }
                            }
                            return method.getReturnType() == boolean.class ? Boolean.FALSE : null;
                        });
        builder.send(List.of(), recorder);
        return java.util.Set.copyOf(ids);
    }

    /**
     * Answers the table statistics action (JSON {schema, table, columns}) and passes every other
     * action to the Flight SQL handling.
     *
     * @param context authenticated call context
     * @param action requested action
     * @param listener result listener
     */
    @Override
    public void doAction(FlightProducer.CallContext context, Action action,
            FlightProducer.StreamListener<Result> listener) {
        if (!TableStatisticsService.ACTION.equals(action.getType())) {
            super.doAction(context, action, listener);
            return;
        }
        try {
            TableStatisticsService.Request request =
                    TableStatisticsService.parseRequest(action.getBody());
            if (request.schema() == null || request.schema().isEmpty()
                    || request.table() == null || request.table().isEmpty()) {
                throw new IllegalArgumentException("Name the schema and the table");
            }
            ParquetAdapter.validateName(request.schema());
            ParquetAdapter.validateName(request.table());
            if (checkQuery(context == null ? null : context.peerIdentity(),
                    "SELECT * FROM " + request.schema() + "." + request.table()).restricted()) {
                // Statistics would show values of filtered rows and masked columns.
                throw CallStatus.UNAUTHORIZED.withDescription("Schema or table access denied")
                        .toRuntimeException();
            }
            TableStatisticsService.TableStatistics statistics = queryPlanner.tableStatistics(
                    request.schema(), request.table(), request.columns());
            listener.onNext(new Result(TableStatisticsService.toJson(statistics)
                    .getBytes(StandardCharsets.UTF_8)));
            listener.onCompleted();
        } catch (FlightRuntimeException e) {
            listener.onError(e);
        } catch (java.io.FileNotFoundException e) {
            listener.onError(CallStatus.NOT_FOUND.withDescription(e.getMessage()).toRuntimeException());
        } catch (IllegalArgumentException e) {
            listener.onError(CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage())
                    .toRuntimeException());
        } catch (IllegalStateException e) {
            listener.onError(CallStatus.UNIMPLEMENTED.withDescription(e.getMessage())
                    .toRuntimeException());
        } catch (IOException | RuntimeException e) {
            LOGGER.warn("node={} statistics=failed error='{}'", LogUtil.node(), e.toString());
            listener.onError(CallStatus.INTERNAL.withDescription("Table statistics failed: "
                    + e.getMessage()).withCause(e).toRuntimeException());
        }
    }

    /**
     * Lists the Flight SQL actions and the table statistics action.
     *
     * @param context call context
     * @param listener action type listener
     */
    @Override
    public void listActions(FlightProducer.CallContext context,
            FlightProducer.StreamListener<ActionType> listener) {
        super.listActions(context, new FlightProducer.StreamListener<>() {
            @Override
            public void onNext(ActionType value) {
                listener.onNext(value);
            }

            @Override
            public void onError(Throwable t) {
                listener.onError(t);
            }

            @Override
            public void onCompleted() {
                listener.onNext(FlightConstants.SET_SESSION_OPTIONS);
                listener.onNext(FlightConstants.GET_SESSION_OPTIONS);
                listener.onNext(FlightConstants.CLOSE_SESSION);
                listener.onNext(new ActionType(TableStatisticsService.ACTION,
                        "Table statistics for an optimizer: JSON {schema, table, columns}"));
                listener.onCompleted();
            }
        });
    }

    /**
     * Answers CancelFlightInfo for a plan the client will not read (or not read to the end): the
     * node-load reservations of its endpoints are released at once instead of after their 10-minute
     * expiry, so later plans place endpoints by the load that is really running. Streams already
     * running are not stopped (the client stops them by closing them); a ticket read after the
     * cancel still answers, without tracked load.
     *
     * @param request the FlightInfo to cancel
     * @param context call context
     * @param listener receives CANCELLED, or INVALID_ARGUMENT for a ticket this server did not issue
     */
    @Override
    public void cancelFlightInfo(org.apache.arrow.flight.CancelFlightInfoRequest request,
            FlightProducer.CallContext context,
            FlightProducer.StreamListener<org.apache.arrow.flight.CancelStatus> listener) {
        int tracked = 0;
        try {
            for (FlightEndpoint endpoint : request.getInfo().getEndpoints()) {
                byte[] handle = statementHandle(endpoint.getTicket());
                if (handle == null) {
                    continue;
                }
                HandleState state = clusterService.resolveEndpointHandle(handle);
                if (state != null && state.loadTracked()) {
                    clusterService.releaseEndpointLoad(handle, state);
                    tracked++;
                }
            }
        } catch (IllegalArgumentException e) {
            listener.onError(CallStatus.INVALID_ARGUMENT
                    .withDescription("Invalid Flight endpoint ticket").withCause(e)
                    .toRuntimeException());
            return;
        }
        LOGGER.info("node={} cancelFlightInfo endpoints={} tracked={}", LogUtil.node(),
                request.getInfo().getEndpoints().size(), tracked);
        listener.onNext(org.apache.arrow.flight.CancelStatus.CANCELLED);
        listener.onCompleted();
    }

    /**
     * Lets complete answers be merged from the answers of their partial-mode endpoints, read
     * from the cluster's nodes (opt-in {@code distributedComplete}).
     *
     * @param distributed the distributed path, or null to compute complete answers alone
     */
    public void useDistributedComplete(DistributedComplete distributed) {
        this.distributedComplete = distributed;
    }

    /**
     * Lets generic Flight clients query with plain descriptors (opt-in {@code plainFlightCommands}):
     * a command holding SQL text, or a path naming a table; see {@link PlainFlightCommands}.
     *
     * @param accept true to read plain descriptors, false to refuse them as before
     */
    public void acceptPlainCommands(boolean accept) {
        this.plainCommands = accept;
    }

    /**
     * Plans a query given as a plain descriptor when those are accepted, and passes every other
     * descriptor to the Flight SQL handling.
     *
     * @param context call context
     * @param descriptor request descriptor
     * @return result schema with the endpoints to read it from
     */
    @Override
    public FlightInfo getFlightInfo(FlightProducer.CallContext context, FlightDescriptor descriptor) {
        String plain = plainQuery(descriptor);
        if (plain == null) {
            return super.getFlightInfo(context, descriptor);
        }
        String query = withSessionSchema(plain, context);
        String user = context == null ? null : context.peerIdentity();
        boolean restricted = checkQuery(user, query).restricted();
        LOGGER.info("node={} query=plainDescriptor user={} query='{}'", LogUtil.node(), user, query);
        return flightInfoForQuery(query, null, descriptor, context,
                restricted || plainCompleteAnswer(context));
    }

    /**
     * Describes a query given as a plain descriptor when those are accepted, and passes every
     * other descriptor to the Flight SQL handling.
     *
     * @param context call context
     * @param descriptor request descriptor
     * @return result schema
     */
    @Override
    public SchemaResult getSchema(FlightProducer.CallContext context, FlightDescriptor descriptor) {
        String plain = plainQuery(descriptor);
        if (plain == null) {
            return super.getSchema(context, descriptor);
        }
        String query = withSessionSchema(plain, context);
        boolean restricted = checkQuery(context == null ? null : context.peerIdentity(), query)
                .restricted();
        return new SchemaResult(schemaForClient(restricted || plainCompleteAnswer(context)
                ? completeSchemaFor(query) : schemaForQuery(query), context));
    }

    /**
     * Returns the query of a plain descriptor.
     *
     * @param descriptor request descriptor
     * @return query, or null for a Flight SQL command or when plain descriptors are not accepted
     * @throws FlightRuntimeException INVALID_ARGUMENT for a plain descriptor that names no query
     */
    private String plainQuery(FlightDescriptor descriptor) {
        if (!plainCommands || descriptor == null) {
            return null;
        }
        try {
            return PlainFlightCommands.query(descriptor);
        } catch (IllegalArgumentException e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e).toRuntimeException();
        }
    }

    /**
     * Describes this call's query-result representation without changing cached schemas.
     *
     * @param schema message-format query result schema
     * @param context call context
     * @return schema matching the requested result representation
     */
    private static Schema schemaForClient(Schema schema, FlightProducer.CallContext context) {
        return decodedDictionaries(context) ? DecodedDictionaries.schema(schema) : schema;
    }

    /**
     * Reads this call's explicit dictionary representation request.
     *
     * @param context call context, or null
     * @return true for decoded query results
     */
    private static boolean decodedDictionaries(FlightProducer.CallContext context) {
        ResultModeMiddleware middleware = context == null ? null : context.getMiddleware(ResultModeMiddleware.KEY);
        return middleware != null && middleware.decodedDictionaries();
    }

    /**
     * Tells whether a plain-descriptor call gets the complete answer: yes unless the client asks
     * for partial results in its header, since a generic client does not merge partial answers.
     *
     * @param context call context, or null
     * @return true for complete-answer mode
     */
    private static boolean plainCompleteAnswer(FlightProducer.CallContext context) {
        ResultModeMiddleware middleware = context == null ? null : context.getMiddleware(ResultModeMiddleware.KEY);
        String requested = middleware == null ? null : middleware.requested();
        return requested == null || requested.isBlank() || !"partial".equalsIgnoreCase(requested.trim());
    }

    /**
     * Serves a ticket; every batch is sent with own offset buffers for its empty list vectors
     * (see {@link EmptyListOffsets}), so concurrent streams cannot corrupt each other's batches.
     *
     * @param context call context
     * @param ticket ticket to read
     * @param listener stream listener
     */
    @Override
    public void getStream(FlightProducer.CallContext context, Ticket ticket,
            FlightProducer.ServerStreamListener listener) {
        StreamCompression compression = context.getMiddleware(StreamCompression.KEY);
        FlightProducer.ServerStreamListener sending =
                compression == null ? listener : compression.wrap(listener, sessionCodec(context));
        FlightProducer.ServerStreamListener guarded = EmptyListOffsets.guard(sending);
        if (decodedDictionaries(context)) {
            try (DecodedDictionaries decoded = new DecodedDictionaries(guarded, allocator)) {
                getStream(ticket, context, decoded);
            }
        } else {
            getStream(ticket, context, guarded);
        }
    }

    /**
     * Dispatches a ticket through the final request-scoped result listener.
     *
     * @param ticket ticket to read
     * @param context call context
     * @param guarded final representation and transport listener
     */
    private void getStream(Ticket ticket, FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener guarded) {
        Any withFilters = runtimeFilterTicket(ticket);
        if (withFilters != null) {
            RuntimeFilters filters;
            FlightSql.TicketStatementQuery statement;
            try {
                List<ByteString> blocks = withFilters.getUnknownFields()
                        .getField(RuntimeFilters.TICKET_FIELD).getLengthDelimitedList();
                if (blocks.size() != 1) {
                    throw new IllegalArgumentException(blocks.size() + " blocks in one ticket");
                }
                filters = RuntimeFilters.decode(blocks.get(0).toByteArray());
                statement = withFilters.unpack(FlightSql.TicketStatementQuery.class);
            } catch (IllegalArgumentException | com.google.protobuf.InvalidProtocolBufferException e) {
                LOGGER.info("node={} runtimeFilters=refused error='{}'", LogUtil.node(), e.getMessage());
                guarded.error(CallStatus.INVALID_ARGUMENT
                        .withDescription("Invalid runtime filter block: " + e.getMessage())
                        .toRuntimeException());
                return;
            }
            getStreamStatement(statement, context, guarded, filters);
            return;
        }
        super.getStream(context, ticket, guarded);
    }

    /**
     * Finds a statement ticket that carries a join runtime filter block (protobuf field
     * {@link RuntimeFilters#TICKET_FIELD} of the ticket's {@code Any}, item 51). The signed
     * statement handle inside is untouched: the block only narrows what the ticket returns.
     *
     * @param ticket ticket to read
     * @return the ticket's message, or null for a ticket without a block (or not a statement)
     */
    static Any runtimeFilterTicket(Ticket ticket) {
        try {
            Any any = Any.parseFrom(ticket.getBytes());
            if (!any.getUnknownFields().hasField(RuntimeFilters.TICKET_FIELD)
                    || !any.is(FlightSql.TicketStatementQuery.class)) {
                return null;
            }
            return any.getUnknownFields().getField(RuntimeFilters.TICKET_FIELD)
                    .getLengthDelimitedList().isEmpty() ? null : any;
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            // Not a protobuf ticket: the default handling reports it.
            return null;
        }
    }

    /**
     * Returns the stream codec the call's Flight SQL session asked for.
     *
     * @param context call context
     * @return codec, or null when the call has no session or its session sets none
     */
    private static StreamCompression.Codec sessionCodec(FlightProducer.CallContext context) {
        FlightSessions.Call call = context.getMiddleware(FlightSessions.KEY);
        FlightSessions.Session session = call == null ? null : call.session(context.peerIdentity());
        SessionOptionValue value = session == null ? null : session.option(StreamCompression.HEADER);
        return value == null ? null : StreamCompression.parse(stringOption(value));
    }

    /**
     * Reads a string session option value.
     *
     * @param value option value
     * @return the string, or null for any other type
     */
    private static String stringOption(SessionOptionValue value) {
        return value.acceptVisitor(new NoOpSessionOptionValueVisitor<String>() {
            @Override
            public String visit(String text) {
                return text;
            }
        });
    }

    /**
     * Sets Flight SQL session options: {@code arrow-compression} (none, zstd or lz4: the stream
     * codec of the session's DoGet calls without the header) and {@code schema} (the schema of
     * table names its queries write without one, item 39 (a)); an empty value unsets an option. Sessions live on this node only (cookie {@code arrow_flight_session_id}).
     *
     * @param request options to set
     * @param context call context
     * @param listener receives the per-option errors (INVALID_NAME, INVALID_VALUE)
     */
    @Override
    public void setSessionOptions(SetSessionOptionsRequest request, FlightProducer.CallContext context,
            FlightProducer.StreamListener<SetSessionOptionsResult> listener) {
        FlightSessions.Call call = context.getMiddleware(FlightSessions.KEY);
        if (call == null) {
            listener.onError(CallStatus.UNIMPLEMENTED.withDescription("Flight SQL sessions are off")
                    .toRuntimeException());
            return;
        }
        Map<String, SetSessionOptionsResult.Error> errors = new java.util.HashMap<>();
        Map<String, SessionOptionValue> accepted = new java.util.HashMap<>();
        for (Map.Entry<String, SessionOptionValue> option : request.getSessionOptions().entrySet()) {
            if (SESSION_SCHEMA.equals(option.getKey())) {
                SetSessionOptionsResult.ErrorValue refused = checkSessionSchema(option.getValue());
                if (refused == null) {
                    accepted.put(option.getKey(), option.getValue().isEmpty() ? null : option.getValue());
                } else {
                    errors.put(option.getKey(), new SetSessionOptionsResult.Error(refused));
                }
                continue;
            }
            if (!StreamCompression.HEADER.equals(option.getKey())) {
                errors.put(option.getKey(),
                        new SetSessionOptionsResult.Error(SetSessionOptionsResult.ErrorValue.INVALID_NAME));
                continue;
            }
            SessionOptionValue value = option.getValue();
            if (value.isEmpty()) {
                accepted.put(option.getKey(), null);
                continue;
            }
            String text = stringOption(value);
            try {
                if (text == null) {
                    throw new IllegalArgumentException("not a string");
                }
                StreamCompression.parse(text);
                accepted.put(option.getKey(), value);
            } catch (IllegalArgumentException e) {
                errors.put(option.getKey(),
                        new SetSessionOptionsResult.Error(SetSessionOptionsResult.ErrorValue.INVALID_VALUE));
            }
        }
        boolean setsValue = accepted.values().stream().anyMatch(java.util.Objects::nonNull);
        FlightSessions.Session session = setsValue ? call.sessionOrCreate(context.peerIdentity())
                : call.session(context.peerIdentity());
        if (session != null) {
            accepted.forEach(session::set);
        }
        LOGGER.info("node={} setSessionOptions set={} errors={}", LogUtil.node(), accepted.keySet(),
                errors.keySet());
        listener.onNext(new SetSessionOptionsResult(errors));
        listener.onCompleted();
    }

    /**
     * Checks a value of the session option {@code schema}: a schema of the data store, or empty.
     *
     * @param value option value
     * @return null when accepted, INVALID_VALUE for a non-string or unknown schema, ERROR when
     *         the schemas cannot be listed
     */
    private SetSessionOptionsResult.ErrorValue checkSessionSchema(SessionOptionValue value) {
        if (value.isEmpty()) {
            return null;
        }
        String text = stringOption(value);
        if (text == null || text.isBlank()) {
            return SetSessionOptionsResult.ErrorValue.INVALID_VALUE;
        }
        try {
            if (executionService.knownSchema(text) == null) {
                LOGGER.info("node={} setSessionOptions schema={} refused=unknownSchema",
                        LogUtil.node(), text.strip());
                return SetSessionOptionsResult.ErrorValue.INVALID_VALUE;
            }
            return null;
        } catch (java.io.UncheckedIOException e) {
            LOGGER.warn("node={} setSessionOptions schema={} error='{}'", LogUtil.node(),
                    text.strip(), e.getCause().getMessage());
            return SetSessionOptionsResult.ErrorValue.ERROR;
        }
    }

    /**
     * Returns the options of the call's Flight SQL session (none without a session).
     *
     * @param request request
     * @param context call context
     * @param listener receives the options
     */
    @Override
    public void getSessionOptions(GetSessionOptionsRequest request, FlightProducer.CallContext context,
            FlightProducer.StreamListener<GetSessionOptionsResult> listener) {
        FlightSessions.Call call = context.getMiddleware(FlightSessions.KEY);
        FlightSessions.Session session = call == null ? null : call.session(context.peerIdentity());
        listener.onNext(new GetSessionOptionsResult(session == null ? Map.of() : session.options()));
        listener.onCompleted();
    }

    /**
     * Closes the call's Flight SQL session.
     *
     * @param request request
     * @param context call context
     * @param listener receives CLOSED, or NOT_FOUND when the call has no session
     */
    @Override
    public void closeSession(CloseSessionRequest request, FlightProducer.CallContext context,
            FlightProducer.StreamListener<CloseSessionResult> listener) {
        FlightSessions.Call call = context.getMiddleware(FlightSessions.KEY);
        try {
            if (call == null) {
                throw CallStatus.NOT_FOUND.withDescription("No Flight SQL session for this call")
                        .toRuntimeException();
            }
            call.close(context.peerIdentity());
        } catch (FlightRuntimeException e) {
            listener.onError(e);
            return;
        }
        listener.onNext(new CloseSessionResult(CloseSessionResult.Status.CLOSED));
        listener.onCompleted();
    }

    /**
     * Refuses BeginTransaction as UNIMPLEMENTED with a description and a log line: SqlInfo
     * advertises no transactions, so a client that still asks read another answer than this
     * server sent, and the log line lets that be matched to the client's error.
     *
     * @param request transaction request
     * @param context call context
     * @param listener receives the UNIMPLEMENTED error
     */
    @Override
    public void beginTransaction(FlightSql.ActionBeginTransactionRequest request,
            FlightProducer.CallContext context,
            FlightProducer.StreamListener<FlightSql.ActionBeginTransactionResult> listener) {
        LOGGER.warn("node={} beginTransaction refused peer='{}': SqlInfo FLIGHT_SQL_SERVER_TRANSACTION"
                + " is NONE", LogUtil.node(), context == null ? null : context.peerIdentity());
        listener.onError(CallStatus.UNIMPLEMENTED.withDescription(TRANSACTIONS_UNSUPPORTED)
                .toRuntimeException());
    }

    /**
     * Reads the statement handle out of a statement ticket.
     *
     * @param ticket endpoint ticket
     * @return handle bytes, or null for a ticket that is not a statement query
     * @throws IllegalArgumentException when the ticket is not a packed Flight SQL command
     */
    static byte[] statementHandle(Ticket ticket) {
        try {
            Any any = Any.parseFrom(ticket.getBytes());
            if (!any.is(FlightSql.TicketStatementQuery.class)) {
                return null;
            }
            return any.unpack(FlightSql.TicketStatementQuery.class).getStatementHandle().toByteArray();
        } catch (com.google.protobuf.InvalidProtocolBufferException e) {
            throw new IllegalArgumentException("Not a Flight SQL ticket", e);
        }
    }

    @Override
    public void getStreamStatement(FlightSql.TicketStatementQuery ticket,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        getStreamStatement(ticket, context, listener, RuntimeFilters.NONE);
    }

    /**
     * Streams a statement ticket, narrowed by the client's join runtime filters.
     *
     * @param ticket statement ticket
     * @param context call context
     * @param listener stream listener
     * @param runtimeFilters the filters sent with the ticket, or {@link RuntimeFilters#NONE}
     */
    private void getStreamStatement(FlightSql.TicketStatementQuery ticket,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener, RuntimeFilters runtimeFilters) {
        final ByteString handle = ticket.getStatementHandle();
        // Equal queries have equal tickets; the sequence number tells their executions apart.
        String qid = qid(handle) + "-" + Long.toString(EXECUTIONS.incrementAndGet(), 36);
        long tGet = LogUtil.mark();
        HandleState state;
        try {
            state = clusterService.resolveEndpointHandle(handle.toByteArray());
        } catch (IllegalArgumentException e) {
            listener.error(CallStatus.UNAUTHENTICATED
                    .withDescription("Invalid Flight endpoint ticket")
                    .withCause(e).toRuntimeException());
            return;
        }
        LogUtil.logTiming(tGet, "execution.getHandle");
        if (state == null) {
            LOGGER.error("qid={} No HandleState found", qid);
            listener.error(new IllegalStateException("No HandleState found for qid=" + qid));
            return;
        }

        String query = state.query();
        String[] filePaths = state.complete() ? new String[0] : state.filePaths();
        if (filePaths == null) {
            LOGGER.error("qid={} No file paths in handle state", qid);
            listener.error(new IllegalStateException("No file paths for qid=" + qid));
            return;
        }

        String serverUri = state.serverUri() != null ? state.serverUri() : "local";
        java.util.concurrent.CompletableFuture<Void> loadClaim = null;
        if (clusterService.plannedElsewhere(state)) {
            // A backup location: the client could not reach the planned node.
            LOGGER.info("qid={} node={} execution=failover planned={} files={}",
                    qid, LogUtil.node(), serverUri, filePaths.length);
            loadClaim = clusterService.claimEndpointLoadLater(handle.toByteArray(), state);
        }
        long bytes = state.bytes();
        long tExec = LogUtil.mark();
        long executionStartNanos = System.nanoTime();
        LogUtil.setQid(qid);
        LOGGER.debug("qid={} node={} thread={} execution=start server={} files={} bytes={} endpoint={} query='{}'",
                qid, LogUtil.node(), Thread.currentThread().getName(),
                serverUri, filePaths.length, bytes, qid, query);

        MDC.put("qid", qid);
        MetricsService.QueryObservation observation =
                MetricsService.observeQuery(bytes);
        ExecutionPathTracker pathTracker = new ExecutionPathTracker();
        boolean success = false;
        String failureReason = null;
        try (DuckDbAdapter.QuerySlot slot = executionService.enterQuery()) {
            String user = context == null ? null : context.peerIdentity();
            QueryRestrictions.Result checked = checkQuery(user, query);
            String expanded = checked.sql();
            if (checked.restricted() && !state.complete()) {
                // Planned in parts before a restriction applied: never read unrestricted.
                throw CallStatus.UNAUTHORIZED.withDescription("Schema or table access denied")
                        .toRuntimeException();
            }
            if (state.complete()) {
                pathTracker.select(ExecutionPath.COMPLETE_ANSWER);
                DistributedComplete distributed = distributedComplete;
                // A query of catalog views runs as checked: its views replaced by their queries.
                if (distributed == null || state.parameters() != null || !expanded.equals(query)
                        || !distributed.stream(query, user, listener)) {
                    streamComplete(allocator, query, expanded, state, listener, pathTracker);
                }
            } else if (runtimeFilters.isEmpty()) {
                executionService.readParquet(
                        allocator, query, filePaths, listener, true, pathTracker);
            } else {
                executionService.readParquet(
                        allocator, query, filePaths, listener, true, pathTracker, runtimeFilters);
            }
            listener.completed();
            success = true;
            LogUtil.logTiming(tExec, "execution.total", "files=" + filePaths.length);
            long elapsed = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - executionStartNanos);
            LOGGER.debug("qid={} node={} thread={} execution=completed server={} elapsedMs={} files={} result=completed query='{}'",
                    qid, LogUtil.node(), Thread.currentThread().getName(),
                    serverUri, elapsed, filePaths.length, query);
        } catch (Exception e) {
            observation.markFailed();
            LogUtil.logTiming(tExec, "execution.failed", "files=" + filePaths.length);
            long elapsed = TimeUnit.NANOSECONDS.toMillis(
                    System.nanoTime() - executionStartNanos);
            String failure = e instanceof IllegalArgumentException ? e.getMessage() : failureDescription(e);
            failureReason = failure;
            boolean cancelled = e instanceof FlightRuntimeException fe
                    && fe.status().code() == org.apache.arrow.flight.FlightStatusCode.CANCELLED;
            pro.surpin.data.arrowflight.server.storage.LocalCopyCache.NoRoomException noRoom =
                    pro.surpin.data.arrowflight.server.storage.LocalCopyCache.NoRoomException.in(e);
            String memory = memoryShortage(e);
            FlightRuntimeException denied = memory == null ? denial(e) : null;
            String stopping = denied == null && memory == null && noRoom == null ? stopping(e) : null;
            if (denied != null) {
                // Access denied: the client's permissions, not a server fault (item 36 (3)).
                String storage = storageDenial(denied.getCause());
                failureReason = storage == null ? denied.status().description() : "storage: " + storage;
                LOGGER.warn("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result=denied error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, LogUtil.oneLine(failureReason));
            } else if (memory != null) {
                // Direct memory ran short (item 35): RESOURCE_EXHAUSTED, one line, no stack.
                failureReason = memory;
                LOGGER.warn("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result=resourceExhausted error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, LogUtil.oneLine(memory));
            } else if (noRoom != null) {
                // The copy disk is full for now: an expected RESOURCE_EXHAUSTED, one line, no stack.
                failureReason = String.valueOf(noRoom.getMessage());
                LOGGER.warn("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result=noRoom error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, LogUtil.oneLine(failureReason));
            } else if (stopping != null) {
                // The node stops while the query runs (item 36 (4)): one line, no stack.
                failureReason = stopping;
                LOGGER.warn("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result=stopping error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, stopping);
            } else if (cancelled || e instanceof IllegalArgumentException) {
                // The client went away, or its query or values are wrong: not a server fault.
                LOGGER.info("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result={} error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, cancelled ? "cancelled" : "rejected",
                        LogUtil.oneLine(failure));
            } else {
                LOGGER.error("qid={} node={} thread={} execution=failed server={} elapsedMs={} files={} result=failed error='{}'",
                        qid, LogUtil.node(), Thread.currentThread().getName(),
                        serverUri, elapsed, filePaths.length, LogUtil.oneLine(failure), e);
            }
            if (denied != null) {
                listener.error(denied);
            } else if (stopping != null) {
                listener.error(CallStatus.UNAVAILABLE.withDescription(stopping)
                        .withCause(e).toRuntimeException());
            } else if (memory != null && !(e instanceof FlightRuntimeException)) {
                // Not the client's fault (Arrow reports its memory limit as a bad argument).
                listener.error(CallStatus.RESOURCE_EXHAUSTED.withDescription(memory)
                        .withCause(e).toRuntimeException());
            } else if (e instanceof FlightRuntimeException flightException) {
                listener.error(flightException);
            } else if (e instanceof IllegalArgumentException) {
                listener.error(CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage())
                        .withCause(e).toRuntimeException());
            } else if (noRoom != null) {
                // The node's copy disk is full for now: a resource limit, not a server fault.
                listener.error(CallStatus.RESOURCE_EXHAUSTED.withDescription(noRoom.getMessage())
                        .withCause(e).toRuntimeException());
            } else {
                listener.error(CallStatus.INTERNAL
                        .withDescription(failure)
                        .withCause(e)
                        .toRuntimeException());
            }
        } finally {
            observation.executionPath(pathTracker.path());
            ExecutionPathRecorder.recordEvent(
                    qid, query, pathTracker, success, failureReason);
            observation.close();
            MDC.remove("qid");
            LogUtil.setQid(null);
            if (loadClaim != null) {
                // The client has its answer already; release only what the claim moved here.
                loadClaim.join();
            }
            clusterService.releaseEndpointLoad(handle.toByteArray(), state);
        }
    }

    /** Arrow's text when an allocation would pass its memory limit. */
    private static final java.util.regex.Pattern ARROW_MEMORY_LIMIT =
            java.util.regex.Pattern.compile("Unable to allocate buffer of size \\d+ due to memory limit[^\\n]*");

    /**
     * Finds a shortage of Arrow memory among the causes of a failure (item 35): Arrow's
     * {@link org.apache.arrow.memory.OutOfMemoryException}, or its message carried in another
     * exception's text (a stream reader wraps it in an IllegalArgumentException, DuckDB in a
     * SQLException); a RESOURCE_EXHAUSTED status counts as one too.
     *
     * @param e failure
     * @return description for the client, or null when memory did not run short
     */
    static String memoryShortage(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof FlightRuntimeException flight
                    && flight.status().code() == org.apache.arrow.flight.FlightStatusCode.RESOURCE_EXHAUSTED) {
                return flight.getMessage();
            }
            if (t instanceof org.apache.arrow.memory.OutOfMemoryException) {
                return "The node ran out of Arrow memory: " + t.getMessage() + "; retry later";
            }
            java.util.regex.Matcher matcher = ARROW_MEMORY_LIMIT.matcher(String.valueOf(t.getMessage()));
            if (matcher.find()) {
                return "The node ran out of Arrow memory: " + matcher.group() + "; retry later";
            }
        }
        return null;
    }

    /**
     * Finds an access denial (an UNAUTHORIZED status, PERMISSION_DENIED on the wire) among the
     * causes of a failure, so a denial raised under another call is not reported as INTERNAL
     * (item 36 (3)).
     *
     * @param e failure
     * @return the denial, or null when the failure is not one
     */
    static FlightRuntimeException denial(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof FlightRuntimeException flight
                    && flight.status().code() == org.apache.arrow.flight.FlightStatusCode.UNAUTHORIZED) {
                return flight;
            }
        }
        if (storageDenial(e) != null) {
            // The storage refused the server's read (Ranger / HDFS permissions, item 37 (a)): the
            // client is told it may not read the table; the log line names the storage's reason.
            return CallStatus.UNAUTHORIZED.withDescription(STORAGE_DENIED_MESSAGE).withCause(e)
                    .toRuntimeException();
        }
        return null;
    }

    /** What a client is told when the storage refuses to read a table's files. */
    static final String STORAGE_DENIED_MESSAGE =
            "Schema or table access denied: the storage refused to read the table's files";

    /** A storage's permission denial in an error text (HDFS, DuckDB's IO errors, local files). */
    private static final java.util.regex.Pattern PERMISSION_DENIED_TEXT =
            java.util.regex.Pattern.compile("Permission denied", java.util.regex.Pattern.CASE_INSENSITIVE);

    /**
     * Finds a storage's refusal to read files among the causes of a failure (item 37 (a)):
     * Java's {@code AccessDeniedException}, or a "Permission denied" text in a storage or DuckDB
     * error: Hadoop's {@code AccessControlException}, the {@code RemoteException} that carries
     * it from the NameNode (both IOExceptions), an HDFS read through the hadoopfs extension.
     *
     * @param e failure
     * @return the storage's reason on one line, or null when the failure is not one
     */
    static String storageDenial(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof FlightRuntimeException) {
                continue;
            }
            String message = String.valueOf(t.getMessage());
            // Hadoop's AccessControlException (an IOException) also reports a failed Kerberos
            // login ("Client cannot authenticate via ..."): a server fault, not the client's
            // permissions, so only its "Permission denied" text counts.
            boolean storageError = t instanceof IOException || t instanceof java.sql.SQLException
                    || message.contains("IO Error");
            if (t instanceof java.nio.file.AccessDeniedException
                    || storageError && PERMISSION_DENIED_TEXT.matcher(message).find()) {
                return t.getClass().getSimpleName() + ": "
                        + LogUtil.oneLine(DuckDbErrors.errorLine(message));
            }
        }
        return null;
    }

    /** What a client is told when a query fails because the node stops under it. */
    static final String STOPPING_MESSAGE = pro.surpin.data.arrowflight.server.StopGate.STOPPING_MESSAGE;

    /**
     * Finds a task refused by a stopped thread pool among the causes of a failure: the node
     * stops while the query runs (item 36 (4)), which is no server fault and needs no stack.
     *
     * @param e failure
     * @return description for the client, or null when the failure is not one
     */
    static String stopping(Throwable e) {
        for (Throwable t = e; t != null; t = t.getCause() == t ? null : t.getCause()) {
            if (t instanceof java.util.concurrent.RejectedExecutionException) {
                return STOPPING_MESSAGE;
            }
        }
        return null;
    }

    /**
     * Maps a failure to read the schemas or a table's catalog while a query is resolved: a
     * storage's permission denial (Ranger / HDFS, e.g. listing a table's directory for a plain
     * name via {@code defaultSchema}) is UNAUTHORIZED with the generic denial text and a
     * {@code result=denied} WARN, without the storage's paths (item 44 (3)); anything else stays
     * UNAVAILABLE.
     *
     * @param e     failure
     * @param query client SQL or table name, for the log
     * @return status to throw
     */
    static FlightRuntimeException unavailableOrDenied(java.io.UncheckedIOException e, String query) {
        FlightRuntimeException denied = denial(e);
        if (denied != null) {
            logDenial(denied, query);
            return denied;
        }
        return CallStatus.UNAVAILABLE.withDescription(e.getCause().getMessage()).withCause(e).toRuntimeException();
    }

    /**
     * Logs an access denial as one WARN line, without a stack (item 36 (3)), under the query's id
     * or, while a query is planned before it has one, under an id of its own (item 46 (2)).
     *
     * @param denial the denial
     * @param query client SQL
     */
    static void logDenial(FlightRuntimeException denial, String query) {
        String storage = storageDenial(denial.getCause());
        String qid = LogUtil.qid() != null ? LogUtil.qid()
                : qid(copyFrom(randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
        LOGGER.warn("qid={} node={} query=denied result=denied reason='{}' query='{}'", qid,
                LogUtil.node(),
                storage == null ? denial.status().description() : "storage: " + storage,
                LogUtil.oneLine(query));
    }

    private static boolean isFileNotFound(Throwable e) {
        Throwable cause = e;
        while (cause != null) {
            if (cause instanceof java.io.FileNotFoundException) {
                return true;
            }
            cause = cause.getCause();
        }
        return false;
    }

    /**
     * Finds the outermost storage error with a message in a failure's causes.
     *
     * @param failure failure
     * @return the I/O exception, or null when the failure has none
     */
    private static IOException storageFailure(Throwable failure) {
        for (Throwable cause = failure; cause != null; cause = cause.getCause()) {
            if (cause instanceof IOException io && io.getMessage() != null
                    && !io.getMessage().isBlank()) {
                return io;
            }
            if (cause.getCause() == cause) {
                break;
            }
        }
        return null;
    }

    static String failureDescription(Throwable failure) {
        List<Throwable> chain = new java.util.ArrayList<>();
        for (Throwable t = failure; t != null && chain.size() < 32;
                t = t.getCause() == t ? null : t.getCause()) {
            chain.add(t);
        }
        Throwable root = chain.get(chain.size() - 1);
        String rootText = root.getMessage();
        if (rootText == null || rootText.isBlank()) {
            // e.g. ConnectException/UnresolvedAddressException without text under the store's
            // "lakeFS API GET ... not reachable": name the deepest cause that explains it.
            for (int i = chain.size() - 2; i >= 0; i--) {
                String text = chain.get(i).getMessage();
                if (text != null && !text.isBlank()) {
                    root = chain.get(i);
                    break;
                }
            }
        } else {
            // A storage IOException that repeats the root's text adds context ("lakeFS API GET
            // <uri> failed, lakeFS not reachable: HttpConnectTimeoutException HTTP connect timed
            // out"): prefer the deepest such wrapper over the bare root. Messages that are only
            // the cause's toString() (new RuntimeException(cause)) add nothing.
            for (int i = chain.size() - 2; i >= 0; i--) {
                Throwable t = chain.get(i);
                String text = t.getMessage();
                if (t instanceof IOException && text != null
                        && text.length() > rootText.length() && text.contains(rootText)
                        && !text.equals(chain.get(i + 1).toString())) {
                    root = chain.get(i);
                    break;
                }
            }
        }
        String message = StackTraceTrimmer.trim(root.getMessage());
        String description = "Query execution failed: " + root.getClass().getSimpleName();
        if (message != null && !message.isBlank()) {
            description += ": " + message;
        }
        return description.length() <= 1024 ? description : description.substring(0, 1024);
    }

    @Override
    public FlightInfo getFlightInfoStatement(FlightSql.CommandStatementQuery command,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        long t = LogUtil.mark();
        ByteString handle = copyFrom(randomUUID().toString().getBytes(StandardCharsets.UTF_8));
        String query = withSessionSchema(command.getQuery(), context);
        String qid = qid(handle);
        // A denial while the query is checked logs this query's id (item 46 (2)).
        String previous = LogUtil.qid();
        LogUtil.setQid(qid);
        boolean restricted;
        try {
            restricted = checkQuery(context == null ? null : context.peerIdentity(), query).restricted();
        } finally {
            LogUtil.setQid(previous);
        }
        LogUtil.logTiming(t, "schema.resolveQuery", "qid=" + qid);
        return flightInfoForQuery(query, null, descriptor, context,
                restricted || completeAnswer(context));
    }

    /**
     * Requires access to every table a query reads: the tables it names and, for each catalog
     * view it names, every table and view that view reads (a view never gives more access than
     * its tables give); then applies the provider's row filters and column masks ({@link QueryRestrictions}); a
     * restricted query is always answered complete by this node.
     *
     * @param principal caller identity, or null
     * @param query client SQL
     * @return the query with its catalog views replaced by their queries and its restricted
     *         tables by their allowed rows and values (the query itself when there is neither)
     * @throws FlightRuntimeException UNAUTHORIZED when a table may not be read, INVALID_ARGUMENT
     *         when a view cannot be read as written, UNAVAILABLE when the schemas cannot be listed
     */
    private QueryRestrictions.Result checkQuery(String principal, String query) {
        authorization.requireQuery(principal, query);
        CatalogViews.Expanded expanded;
        try {
            expanded = executionService.catalogViews(query);
        } catch (IllegalArgumentException e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e)
                    .toRuntimeException();
        } catch (java.io.UncheckedIOException e) {
            throw unavailableOrDenied(e, query);
        }
        if (expanded == null || expanded.sources().isEmpty()) {
            recheckStorageAccess(query);
            return QueryRestrictions.apply(principal, query, authorization, this::tableColumns);
        }
        for (TableName source : expanded.sources()) {
            if (!authorization.canReadTable(principal, source.schema(), source.table())) {
                LOGGER.info("node={} query=denied reason='view source {}.{}'", LogUtil.node(),
                        source.schema(), source.table());
                throw CallStatus.UNAUTHORIZED.withDescription("Schema or table access denied")
                        .toRuntimeException();
            }
        }
        recheckStorageAccess(expanded.sql());
        return QueryRestrictions.apply(principal, expanded.sql(), authorization, this::tableColumns);
    }

    /**
     * Asks the storage again, at most every {@code hdfsAccessRecheckMs} per table, whether the
     * server may read the query's tables (item 44 (2)), so a revoke is not hidden by caches.
     *
     * @param sql SQL to run, with its catalog views expanded
     * @throws FlightRuntimeException UNAUTHORIZED when the storage denies a table
     */
    private void recheckStorageAccess(String sql) {
        try {
            executionService.recheckAccess(sql);
        } catch (java.io.UncheckedIOException e) {
            throw unavailableOrDenied(e, sql);
        }
    }

    /**
     * Describes a table's columns for a restriction.
     *
     * @param schema schema name
     * @param table table name
     * @return columns in table order
     * @throws FlightRuntimeException NOT_FOUND for an unknown table, INVALID_ARGUMENT when DuckDB
     *         cannot read it, UNAVAILABLE when its catalog cannot be read
     */
    private List<pro.surpin.data.arrowflight.spi.catalog.ColumnSpec> tableColumns(String schema,
            String table) {
        try {
            return executionService.tableColumns(schema, table);
        } catch (IllegalArgumentException e) {
            String message = String.valueOf(e.getMessage());
            CallStatus status = message.startsWith("Catalog Error")
                    ? CallStatus.NOT_FOUND : CallStatus.INVALID_ARGUMENT;
            throw status.withDescription(message).withCause(e).toRuntimeException();
        } catch (java.io.UncheckedIOException e) {
            throw unavailableOrDenied(e, schema + "." + table);
        }
    }

    /**
     * Tells whether a call gets the complete answer from one node: the client's header decides,
     * otherwise the configured default.
     *
     * @param context call context, or null
     * @return true for complete-answer mode
     */
    private boolean completeAnswer(FlightProducer.CallContext context) {
        String requested = null;
        if (context != null) {
            ResultModeMiddleware middleware = context.getMiddleware(ResultModeMiddleware.KEY);
            requested = middleware == null ? null : middleware.requested();
        }
        String mode = requested == null || requested.isBlank() ? defaultResultMode : requested;
        return "complete".equalsIgnoreCase(mode.trim());
    }

    /**
     * Tells whether the client of a call tries an endpoint's locations in order.
     *
     * @param context call context, or null
     * @return true when the client said so in its headers
     */
    private static boolean locationFailover(FlightProducer.CallContext context) {
        if (context == null) {
            return false;
        }
        ResultModeMiddleware middleware = context.getMiddleware(ResultModeMiddleware.KEY);
        return middleware != null && middleware.locationFailover();
    }

    /**
     * Describes the complete answer to a client's query.
     *
     * @param query client SQL
     * @return result schema
     * @throws FlightRuntimeException INVALID_ARGUMENT for refused or invalid SQL, NOT_FOUND for
     *         an unknown table
     */
    private Schema completeSchemaFor(String query) {
        return completeSchemaFor(query, null);
    }

    /**
     * Describes the complete answer to a client's query with parameter values.
     *
     * @param query client SQL
     * @param parameters one-row Arrow IPC stream with the values, or null
     * @return result schema
     */
    private Schema completeSchemaFor(String query, byte[] parameters) {
        return describeComplete(query, () -> executionService.completeSchema(allocator, query, parameters));
    }

    /**
     * Describes the result and parameters of a client's query in complete-answer mode.
     *
     * @param query client SQL
     * @return result and parameter schemas
     * @throws FlightRuntimeException as {@link #completeSchemaFor(String)} does
     */
    private DuckDbAdapter.PreparedSchemas completePreparedSchemasFor(String query) {
        return describeComplete(query, () -> executionService.completePreparedSchemas(allocator, query));
    }

    /**
     * Runs a describe call and maps its failures to Flight statuses.
     *
     * @param <T> metadata returned by the describe call
     * @param query client SQL, for the log
     * @param describe the call
     * @return its metadata
     */
    private <T> T describeComplete(String query, java.util.function.Supplier<T> describe) {
        try {
            return describe.get();
        } catch (IllegalArgumentException e) {
            String message = String.valueOf(e.getMessage());
            String reason = DuckDbErrors.errorLine(message);
            if (e.getCause() != null && refusalStackLogged.compareAndSet(false, true)) {
                // The first refusal on a node shows where it came from (a storage error under
                // DuckDB, a missing extension); later ones log their reason only.
                LOGGER.warn("node={} query=refused reason='{}' query='{}' first=true", LogUtil.node(),
                        LogUtil.oneLine(reason), LogUtil.oneLine(query), e);
            } else {
                LOGGER.info("node={} query=refused reason='{}' query='{}'", LogUtil.node(),
                        LogUtil.oneLine(reason), LogUtil.oneLine(query));
            }
            CallStatus status = message.startsWith("Catalog Error")
                    ? CallStatus.NOT_FOUND : CallStatus.INVALID_ARGUMENT;
            throw status.withDescription(message).withCause(e).toRuntimeException();
        } catch (java.io.UncheckedIOException e) {
            FlightRuntimeException denied = denial(e);
            if (denied != null) {
                // A table whose first file the storage refused (item 37 (a)).
                logDenial(denied, query);
                throw denied;
            }
            // A table catalog (Hive Metastore, Iceberg REST) cannot be read now.
            LOGGER.warn("node={} query=catalogUnavailable error='{}' query='{}'", LogUtil.node(),
                    e.getCause().getMessage(), query);
            throw CallStatus.UNAVAILABLE.withDescription(e.getCause().getMessage()).withCause(e)
                    .toRuntimeException();
        } catch (RuntimeException e) {
            FlightRuntimeException denied = denial(e);
            if (denied != null) {
                logDenial(denied, query);
                throw denied;
            }
            String stopping = stopping(e);
            if (stopping != null) {
                LOGGER.warn("node={} query=failed reason='{}' query='{}'", LogUtil.node(), stopping,
                        LogUtil.oneLine(query));
                throw CallStatus.UNAVAILABLE.withDescription(stopping).withCause(e).toRuntimeException();
            }
            LOGGER.error("Error describing query: {}", query, e);
            throw CallStatus.INTERNAL.withDescription(failureDescription(e))
                    .withCause(e).toRuntimeException();
        }
    }

    /**
     * Writes the call's schema in front of the plain table names of a query (item 39 (a)): the
     * {@code schema} header, else the {@code schema} option of the call's Flight SQL session
     * ({@link ExecutionService#qualifyForSchema(String, String)}).
     *
     * @param query client SQL
     * @param context call context, or null
     * @return the qualified query, or the query itself when the call names no schema
     * @throws FlightRuntimeException INVALID_ARGUMENT for an unknown schema or a name of that
     *         schema that cannot be qualified, UNAVAILABLE when the schemas cannot be listed
     */
    private String withSessionSchema(String query, FlightProducer.CallContext context) {
        String schema = callSchema(context);
        if (schema == null || query == null) {
            return query;
        }
        try {
            return executionService.qualifyForSchema(query, schema);
        } catch (IllegalArgumentException e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e)
                    .toRuntimeException();
        } catch (java.io.UncheckedIOException e) {
            throw unavailableOrDenied(e, query);
        }
    }

    /**
     * Returns the schema a call names for plain table names: its {@code schema} header, else
     * the {@code schema} option of its Flight SQL session.
     *
     * @param context call context, or null
     * @return schema name, or null for none
     */
    private static String callSchema(FlightProducer.CallContext context) {
        if (context == null) {
            return null;
        }
        ResultModeMiddleware headers = context.getMiddleware(ResultModeMiddleware.KEY);
        if (headers != null && headers.schema() != null) {
            return headers.schema();
        }
        FlightSessions.Call call = context.getMiddleware(FlightSessions.KEY);
        FlightSessions.Session session = call == null ? null : call.session(context.peerIdentity());
        SessionOptionValue value = session == null ? null : session.option(SESSION_SCHEMA);
        String text = value == null ? null : stringOption(value);
        return text == null || text.isBlank() ? null : text.strip();
    }

    /**
     * Writes the schema in front of the plain table names of a query on HDFS read short-circuit
     * only ({@link ExecutionService#qualifyPlainNames(String)}).
     *
     * @param query client SQL
     * @return the qualified query, or the query itself
     * @throws FlightRuntimeException UNAVAILABLE when the schemas cannot be listed
     */
    private String qualifiedPlainNames(String query) {
        try {
            String qualified = executionService.qualifyPlainNames(query);
            return qualified == null ? query : qualified;
        } catch (java.io.UncheckedIOException e) {
            throw unavailableOrDenied(e, query);
        }
    }

    /**
     * Plans a query with parameter values in the given result mode and describes its result.
     *
     * @param query SQL query
     * @param parameters one-row Arrow IPC stream with the values, or null
     * @param descriptor flight descriptor of the request
     * @param context call context
     * @param complete true for the complete answer, false for partial answers per endpoint
     * @return result schema with the endpoints to read it from
     */
    private FlightInfo flightInfoForQuery(String clientQuery, byte[] parameters,
            FlightDescriptor descriptor, FlightProducer.CallContext context, boolean complete) {
        // On SASL DataNodes plain table names get their schema before anything is planned, so
        // that tickets, locality checks and local copies name the tables read (item 31).
        String query = qualifiedPlainNames(clientQuery);
        if (complete) {
            Schema schema = schemaForClient(completeSchemaFor(query, parameters), context);
            try {
                return new FlightInfo(schema, descriptor,
                        queryPlanner.planComplete(query, parameters).endpoints(), -1, -1);
            } catch (IllegalStateException e) {
                throw CallStatus.UNIMPLEMENTED.withDescription(e.getMessage()).withCause(e).toRuntimeException();
            }
        }
        if (parameters != null) {
            throw CallStatus.INVALID_ARGUMENT
                    .withDescription("Parameters need complete answers; do not ask for partial results")
                    .toRuntimeException();
        }
        String completeReason = completeAnswerReason(query);
        if (completeReason != null) {
            return completeFlightInfo(query, descriptor, completeReason, context);
        }
        Schema arrowSchema = schemaForClient(schemaForQuery(query), context);
        try {
            // A client that tries locations in order may also get this node as a backup.
            QueryPlan plan = locationFailover(context)
                    ? queryPlanner.plan(query, true) : queryPlanner.plan(query);
            return new FlightInfo(arrowSchema, descriptor, plan.endpoints(),
                    plan.totalBytes(), plan.totalRecords());
        } catch (IllegalArgumentException e) {
            logPartialRefusal(query, String.valueOf(e.getMessage()));
            throw CallStatus.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .withCause(e).toRuntimeException();
        } catch (IOException e) {
            FlightRuntimeException denied = denial(e);
            if (denied != null) {
                // The storage refused to list the table's files (item 37 (a)).
                logDenial(denied, query);
                throw denied;
            }
            // Name the cause: cluster state the client may wait out (UNAVAILABLE), a table
            // without files (NOT_FOUND), anything else (INTERNAL).
            String message = String.valueOf(e.getMessage());
            LOGGER.warn("Unable to plan query '{}': {}", query, message);
            CallStatus status = message.contains("No live Flight")
                    || message.contains("Metastore unavailable")
                    || message.contains("catalog unavailable")
                    || message.contains("registry is empty")
                    || message.contains("have not published")
                    ? CallStatus.UNAVAILABLE
                    : message.startsWith("No distributed Parquet files found")
                            ? CallStatus.NOT_FOUND : CallStatus.INTERNAL;
            throw status.withDescription("Unable to plan Flight query: " + message)
                    .withCause(e).toRuntimeException();
        }
    }

    /**
     * Tells why a query asked for in parts gets its complete answer instead: each endpoint
     * answers for its own files only, and some queries cannot be computed that way (see
     * {@code ParquetQueryParser.completeAnswerReason}), and queries of catalog tables whose
     * snapshot has delete files or other files that cannot be read one by one, and queries with
     * time-travel queries other than reads of one catalog table whose earlier snapshot can be
     * read file by file, and queries with a nested query on HDFS read short-circuit only.
     *
     * @param query client SQL
     * @return reason, or null when endpoints answer for their own files (also for SQL the parser
     *         rejects: the partial path reports that error)
     */
    private String completeAnswerReason(String query) {
        if (namesCatalogView(query)) {
            return "the query reads a catalog view";
        }
        if (pro.surpin.data.arrowflight.server.services.TimeTravelClause.present(query)) {
            // Endpoints read the snapshot their file entries name: one table, read in parts.
            return queryPlanner.travelledTable(query) != null ? null
                    : "the query reads an earlier snapshot (FOR VERSION/TIMESTAMP AS OF)";
        }
        // Subqueries on SASL DataNodes: a part would read the subquery's table whole.
        String reason = queryPlanner.nestedQueryCompleteReason(query);
        if (reason != null) {
            return reason;
        }
        try {
            reason = pro.surpin.data.arrowflight.server.services.ParquetQueryParser.parse(query)
                    .completeAnswerReason;
        } catch (RuntimeException e) {
            return null;
        }
        // Catalog tables (Iceberg) whose files cannot be read one by one, and their joins.
        return reason != null ? reason : queryPlanner.catalogCompleteReason(query);
    }

    /**
     * Tells whether a query names a view of a catalog; such a view has no files of its own, so
     * its answer is always computed by one node.
     *
     * @param query client SQL
     * @return true when it names one, or when its views cannot be replaced (the complete path
     *         reports why)
     */
    private boolean namesCatalogView(String query) {
        try {
            CatalogViews.Expanded expanded = executionService.catalogViews(query);
            return expanded != null && !expanded.sources().isEmpty();
        } catch (RuntimeException e) {
            return true;
        }
    }

    /**
     * Plans the complete answer to a query asked for in parts that endpoints cannot compute.
     * One endpoint returns the whole answer, so a client that merges parts still gets the right
     * result; a cluster that keeps its files on local disks refuses the query.
     *
     * @param query client SQL
     * @param descriptor flight descriptor of the request
     * @param reason why the query cannot be answered in parts
     * @param context call context
     * @return complete-answer plan
     * @throws FlightRuntimeException INVALID_ARGUMENT when no node can read every file
     */
    private FlightInfo completeFlightInfo(String query, FlightDescriptor descriptor, String reason,
            FlightProducer.CallContext context) {
        QueryPlan plan;
        try {
            plan = queryPlanner.planComplete(query, null);
        } catch (IllegalStateException e) {
            String why = String.valueOf(e.getMessage());
            int hint = why.indexOf(" Ask for partial results");
            String description = reason + ", so the query needs one node to see all rows; "
                    + (hint > 0 ? why.substring(0, hint) : why);
            logPartialRefusal(query, description);
            throw CallStatus.INVALID_ARGUMENT
                    .withDescription(description)
                    .withCause(e).toRuntimeException();
        }
        LOGGER.info("node={} query=answeredCompletely mode=partial reason='{}' query='{}'",
                LogUtil.node(), reason, query);
        return new FlightInfo(schemaForClient(completeSchemaFor(query), context), descriptor,
                plan.endpoints(), -1, -1);
    }

    /**
     * Logs a query refused while it is planned in parts (SQL the partial path cannot read, a
     * feature endpoints cannot answer for their own files): one WARN line without a stack, as
     * the refusal is the client's error, under a query id of its own, and the query's
     * {@code hdfs=reads} line ({@code refused=partialPlan}), so every refused query has both.
     *
     * @param query client SQL
     * @param reason what the client is told
     */
    private void logPartialRefusal(String query, String reason) {
        String qid = qid(copyFrom(randomUUID().toString().getBytes(StandardCharsets.UTF_8)));
        String previous = LogUtil.qid();
        LogUtil.setQid(qid);
        try {
            LOGGER.warn("qid={} node={} query=refused mode=partial reason='{}' query='{}'", qid,
                    LogUtil.node(), LogUtil.oneLine(reason), LogUtil.oneLine(query));
            executionService.logRefusedReads("partialPlan");
        } finally {
            LogUtil.setQid(previous);
        }
    }

    /**
     * Returns the schema of the batches a query streams.
     *
     * @param query SQL query
     * @return result schema
     * @throws FlightRuntimeException INVALID_ARGUMENT for SQL the server cannot run, NOT_FOUND
     *         for an unknown table
     */
    private Schema schemaForQuery(String clientQuery) {
        String query = qualifiedPlainNames(clientQuery);
        if (pro.surpin.data.arrowflight.server.services.TimeTravelClause.present(query)) {
            // Read in parts: describe as the endpoints stream it, with the earlier snapshot's
            // columns; otherwise planned as a complete answer.
            QueryPlanner.TravelledTable travelled = queryPlanner.travelledTable(query);
            return travelled == null ? completeSchemaFor(query) : describeComplete(query,
                    () -> executionService.travelledSchema(allocator, travelled.parsed(),
                            travelled.resolved()));
        }
        if (completeAnswerReason(query) != null) {
            // Planned as a complete answer (see completeFlightInfo): describe that answer.
            return completeSchemaFor(query);
        }
        Schema arrowSchema;
        try {
            arrowSchema = executionService.resultSchema(allocator, query);
        } catch (IllegalArgumentException e) {
            throw CallStatus.INVALID_ARGUMENT
                    .withDescription(e.getMessage())
                    .withCause(e).toRuntimeException();
        } catch (ExecutionService.CatalogUnavailableException e) {
            FlightRuntimeException denied = denial(e);
            if (denied != null) {
                // A table whose first file the storage refused (item 37 (a)).
                logDenial(denied, query);
                throw denied;
            }
            // A table catalog (Hive Metastore, Iceberg REST) cannot be read now.
            LOGGER.warn("node={} schema=catalogUnavailable error='{}' query='{}'", LogUtil.node(),
                    e.getCause().getMessage(), query);
            throw CallStatus.UNAVAILABLE.withDescription(e.getCause().getMessage()).withCause(e)
                    .toRuntimeException();
        } catch (Exception e) {
            String message = String.valueOf(e.getMessage());
            if (message.startsWith("Invalid SQL query")) {
                // SQL the partial path cannot read (e.g. several tables): the client's error.
                String description = failureDescription(e);
                logPartialRefusal(query, description);
                throw CallStatus.INVALID_ARGUMENT
                        .withDescription(description)
                        .withCause(e).toRuntimeException();
            }
            FlightRuntimeException denied = denial(e);
            if (denied != null) {
                logDenial(denied, query);
                throw denied;
            }
            String stopping = stopping(e);
            if (stopping != null) {
                LOGGER.warn("node={} schema=failed reason='{}' query='{}'", LogUtil.node(), stopping,
                        LogUtil.oneLine(query));
                throw CallStatus.UNAVAILABLE.withDescription(stopping).withCause(e).toRuntimeException();
            }
            LOGGER.error("Error getting Arrow schema for query: {}", query, e);
            if (isFileNotFound(e)) {
                throw CallStatus.NOT_FOUND
                        .withDescription(SCHEMA_NOT_FOUND_MESSAGE)
                        .withCause(e).toRuntimeException();
            }
            IOException storage = storageFailure(e);
            if (storage != null) {
                // Listing or footer reads failed (store or lakeFS unreachable, refused): say so.
                String why = "Cannot read the table's files: "
                        + StackTraceTrimmer.trim(storage.getMessage());
                throw CallStatus.UNAVAILABLE
                        .withDescription(why.length() <= 1024 ? why : why.substring(0, 1024))
                        .withCause(e).toRuntimeException();
            }
            throw CallStatus.INTERNAL
                    .withDescription("Error getting Arrow schema for query")
                    .withCause(e).toRuntimeException();
        }

        if (arrowSchema == null || arrowSchema.getFields().isEmpty()) {
            LOGGER.error("Arrow schema not found for query: {}", query);
            throw CallStatus.NOT_FOUND
                    .withDescription(SCHEMA_NOT_FOUND_MESSAGE)
                    .toRuntimeException();
        }
        return arrowSchema;
    }

    // ── Prepared statements ──────────────────────────────────────────────
    // Stock Flight SQL clients (JDBC, ADBC) run every query as a prepared statement. The handle
    // is the SQL text itself: nothing is kept on the server, so any node can serve the later
    // calls and nothing leaks when a client never closes a statement.

    @Override
    public void createPreparedStatement(FlightSql.ActionCreatePreparedStatementRequest request,
            FlightProducer.CallContext context, FlightProducer.StreamListener<Result> listener) {
        try {
            String query = withSessionSchema(request.getQuery(), context);
            boolean complete = checkQuery(context == null ? null : context.peerIdentity(), query)
                    .restricted() || completeAnswer(context);
            Schema arrowSchema;
            Schema parameterSchema;
            if (complete) {
                DuckDbAdapter.PreparedSchemas schemas = completePreparedSchemasFor(query);
                arrowSchema = schemaForClient(schemas.result(), context);
                parameterSchema = schemas.parameters();
            } else {
                arrowSchema = schemaForClient(schemaForQuery(query), context);
                parameterSchema = new Schema(List.of());
            }
            FlightSql.ActionCreatePreparedStatementResult result =
                    FlightSql.ActionCreatePreparedStatementResult.newBuilder()
                            .setPreparedStatementHandle(preparedHandle(query, parameterSchema))
                            .setDatasetSchema(copyFrom(arrowSchema.serializeAsMessage()))
                            .setParameterSchema(copyFrom(parameterSchema.serializeAsMessage()))
                            .build();
            listener.onNext(new Result(Any.pack(result).toByteArray()));
            listener.onCompleted();
        } catch (FlightRuntimeException e) {
            listener.onError(e);
        } catch (RuntimeException e) {
            listener.onError(CallStatus.INTERNAL
                    .withDescription(failureDescription(e)).withCause(e).toRuntimeException());
        }
    }

    /**
     * Makes the handle of a new prepared statement. Only a query with parameters gets an id:
     * values can be sent for it only, and without an id neither GetFlightInfo nor close has to
     * look the statement up in the cluster.
     *
     * @param query client SQL
     * @param parameterSchema the query's parameters; empty in partial mode
     * @return statement handle
     */
    private static ByteString preparedHandle(String query, Schema parameterSchema) {
        return parameterSchema.getFields().isEmpty() ? ByteString.copyFromUtf8(query)
                : QueryParameters.statementHandle(query);
    }

    @Override
    public void closePreparedStatement(FlightSql.ActionClosePreparedStatementRequest request,
            FlightProducer.CallContext context, FlightProducer.StreamListener<Result> listener) {
        try {
            String id = QueryParameters.parseHandle(request.getPreparedStatementHandle()).statementId();
            if (id != null) {
                clusterService.forgetParameters(id);
            }
        } catch (RuntimeException e) {
            LOGGER.debug("Could not drop the parameter values of a closed statement", e);
        }
        listener.onCompleted();
    }

    /**
     * Takes the parameter values of a prepared statement. Nothing is kept: the answer is a new
     * handle that carries the SQL and the values, which the client uses from then on.
     */
    @Override
    public Runnable acceptPutPreparedStatementQuery(FlightSql.CommandPreparedStatementQuery command,
            FlightProducer.CallContext context, org.apache.arrow.flight.FlightStream flightStream,
            FlightProducer.StreamListener<org.apache.arrow.flight.PutResult> ackStream) {
        return () -> {
            try {
                QueryParameters.Handle prepared = parseHandle(command.getPreparedStatementHandle());
                String sql = prepared.sql();
                byte[] values = null;
                int rows = 0;
                while (flightStream.next()) {
                    VectorSchemaRoot root = flightStream.getRoot();
                    rows += root.getRowCount();
                    if (rows > 1) {
                        throw CallStatus.INVALID_ARGUMENT
                                .withDescription("Exactly one set of parameter values is supported, got " + rows)
                                .toRuntimeException();
                    }
                    if (root.getRowCount() > 0) {
                        values = QueryParameters.serialize(root);
                    }
                }
                if (prepared.statementId() != null) {
                    // For clients that go on using the handle they have. An empty upload drops
                    // earlier values, so that they are not reused silently.
                    if (values != null) {
                        clusterService.rememberParameters(prepared.statementId(), values);
                    } else {
                        clusterService.forgetParameters(prepared.statementId());
                    }
                }
                ByteString handle;
                if (values != null) {
                    handle = QueryParameters.boundHandle(sql, values);
                } else if (prepared.parameters() != null) {
                    // A handle that carries values, sent with none: the statement without them.
                    handle = QueryParameters.statementHandle(sql);
                } else {
                    handle = command.getPreparedStatementHandle();
                }
                byte[] result = FlightSql.DoPutPreparedStatementResult.newBuilder()
                        .setPreparedStatementHandle(handle).build().toByteArray();
                try (org.apache.arrow.memory.ArrowBuf buffer = allocator.buffer(result.length)) {
                    buffer.writeBytes(result);
                    ackStream.onNext(org.apache.arrow.flight.PutResult.metadata(buffer));
                }
                ackStream.onCompleted();
            } catch (FlightRuntimeException e) {
                ackStream.onError(e);
            } catch (Exception e) {
                ackStream.onError(CallStatus.INVALID_ARGUMENT.withDescription(failureDescription(e))
                        .withCause(e).toRuntimeException());
            }
        };
    }

    @Override
    public FlightInfo getFlightInfoPreparedStatement(
            FlightSql.CommandPreparedStatementQuery command,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        QueryParameters.Handle handle = parseHandle(command.getPreparedStatementHandle());
        byte[] parameters = preparedParameters(handle);
        boolean restricted = checkQuery(context == null ? null : context.peerIdentity(),
                handle.sql()).restricted();
        return flightInfoForQuery(handle.sql(), parameters, descriptor, context,
                restricted || completeAnswer(context));
    }

    /**
     * Reads a prepared statement handle sent by a client.
     *
     * @param handle statement handle
     * @return SQL and values
     * @throws FlightRuntimeException INVALID_ARGUMENT for a malformed handle
     */
    private static QueryParameters.Handle parseHandle(ByteString handle) {
        try {
            return QueryParameters.parseHandle(handle);
        } catch (IllegalArgumentException e) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(e.getMessage()).withCause(e).toRuntimeException();
        }
    }

    /**
     * Resolves the values used by both prepared query planning and schema inference.
     *
     * @param handle parsed statement handle
     * @return embedded or cluster-held values, or null when unbound
     */
    private byte[] preparedParameters(QueryParameters.Handle handle) {
        byte[] parameters = handle.parameters();
        return parameters == null && handle.statementId() != null
                ? clusterService.recallParameters(handle.statementId()) : parameters;
    }

    @Override
    public SchemaResult getSchemaPreparedStatement(
            FlightSql.CommandPreparedStatementQuery command,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        QueryParameters.Handle handle = parseHandle(command.getPreparedStatementHandle());
        String query = handle.sql();
        boolean restricted = checkQuery(context == null ? null : context.peerIdentity(), query)
                .restricted();
        return new SchemaResult(schemaForClient(restricted || completeAnswer(context)
                ? completeSchemaFor(query, preparedParameters(handle)) : schemaForQuery(query), context));
    }

    @Override
    public SchemaResult getSchemaStatement(FlightSql.CommandStatementQuery command,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        String query = withSessionSchema(command.getQuery(), context);
        boolean restricted = checkQuery(context == null ? null : context.peerIdentity(), query)
                .restricted();
        LOGGER.debug("getSchemaStatement: {}", query);
        return new SchemaResult(schemaForClient(restricted || completeAnswer(context)
                ? completeSchemaFor(query) : schemaForQuery(query), context));
    }

    @Override
    protected <T extends Message> List<FlightEndpoint> determineEndpoints(
            T request, FlightDescriptor descriptor, Schema schema) {
        long t = LogUtil.mark();
        try {
            if (request instanceof FlightSql.TicketStatementQuery ticketQuery) {
                long tGet = LogUtil.mark();
                final ByteString handle = ticketQuery.getStatementHandle();
                HandleState state = clusterService.getHandle(handle.toStringUtf8());
                LogUtil.logTiming(tGet, "planning.getHandle");
                if (state == null) {
                    throw CallStatus.NOT_FOUND
                            .withDescription("No handle state found")
                            .toRuntimeException();
                }
                String query = state.query();
                List<FlightEndpoint> endpoints = queryPlanner.determineEndpoints(query);
                LogUtil.logTiming(t, "planning.determineEndpoints", "endpoints=" + endpoints.size());
                return endpoints;
            } else {
                // Without a location the client reads metadata over the connection it already
                // has, whatever name or address it reached this server by; a stock JDBC driver
                // opens a new connection (and TLS handshake) for every advertised location.
                Ticket ticket = new Ticket(Any.pack(request).toByteArray());
                return List.of(metadataLocation == null
                        ? new FlightEndpoint(ticket)
                        : new FlightEndpoint(ticket, metadataLocation));
            }
        } catch (IOException e) {
            throw new RuntimeException(e);
        }
    }

    // ── Metadata handlers ────────────────────────────────────────────────

    @Override
    public FlightInfo getFlightInfoSqlInfo(FlightSql.CommandGetSqlInfo request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        return getFlightInfoForSchema(request, descriptor,
                org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_SQL_INFO_SCHEMA);
    }

    @Override
    public void getStreamSqlInfo(FlightSql.CommandGetSqlInfo command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        // Clients ask for ids this server has no value for (drivers probe many at connect);
        // those are left out of the answer instead of failing the whole call.
        List<Integer> requested = command.getInfoList();
        List<Integer> known = requested.stream().filter(knownSqlInfo::contains).toList();
        if (!requested.isEmpty() && known.isEmpty()) {
            sendEmpty(org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_SQL_INFO_SCHEMA,
                    listener);
            return;
        }
        this.sqlInfoBuilder.send(known, listener);
    }

    @Override
    public FlightInfo getFlightInfoCatalogs(FlightSql.CommandGetCatalogs request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        return getFlightInfoForSchema(request, descriptor,
                org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_CATALOGS_SCHEMA);
    }

    @Override
    public void getStreamCatalogs(FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        try (VectorSchemaRoot root = metadataService.getCatalogsRoot(allocator)) {
            listener.start(root);
            listener.putNext();
            listener.completed();
        }
    }

    @Override
    public FlightInfo getFlightInfoSchemas(FlightSql.CommandGetDbSchemas request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        return getFlightInfoForSchema(request, descriptor,
                org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_SCHEMAS_SCHEMA);
    }

    @Override
    public void getStreamSchemas(FlightSql.CommandGetDbSchemas command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        final String catalog = command.hasCatalog() ? command.getCatalog() : null;
        final String schemaFilterPattern = command.hasDbSchemaFilterPattern()
                ? command.getDbSchemaFilterPattern() : null;
        boolean errored = false;

        try {
            Map<String, String> schemas =
                    metadataService.getSchemas(schemaFilterPattern);
            try (VectorSchemaRoot root = metadataService.getSchemasRoot(
                    schemas.keySet().stream()
                            .filter(name -> authorization.canSeeSchema(
                                    context == null ? null : context.peerIdentity(), name))
                            .toList(), allocator)) {
                listener.start(root);
                listener.putNext();
            }
        } catch (IOException e) {
            LOGGER.error("Failed to getStreamSchemas", e);
            listener.error(e);
            errored = true;
        } finally {
            if (!errored) {
                listener.completed();
            }
        }
    }

    @Override
    public FlightInfo getFlightInfoTableTypes(FlightSql.CommandGetTableTypes request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        return getFlightInfoForSchema(request, descriptor,
                org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_TABLE_TYPES_SCHEMA);
    }

    @Override
    public void getStreamTableTypes(FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        boolean withViews;
        try {
            withViews = !catalogViewList().isEmpty();
        } catch (RuntimeException e) {
            LOGGER.warn("node={} getTableTypes=viewsUnknown error='{}'", LogUtil.node(),
                    e.getMessage());
            withViews = false;
        }
        try (VectorSchemaRoot root = metadataService.getTableTypesRoot(allocator, withViews)) {
            listener.start(root);
            listener.putNext();
            listener.completed();
        }
    }

    @Override
    public FlightInfo getFlightInfoTables(FlightSql.CommandGetTables request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        Schema schemaToUse = org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_TABLES_SCHEMA;
        if (!request.getIncludeSchema()) {
            schemaToUse = org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_TABLES_SCHEMA_NO_SCHEMA;
        }
        return getFlightInfoForSchema(request, descriptor, schemaToUse);
    }

    @Override
    @SuppressWarnings("java:S3776")
    public void getStreamTables(FlightSql.CommandGetTables command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        final String catalog = command.hasCatalog() ? command.getCatalog() : null;
        final String schemaFilterPattern = command.hasDbSchemaFilterPattern()
                ? command.getDbSchemaFilterPattern() : null;
        final String tableFilterPattern = command.hasTableNameFilterPattern()
                ? command.getTableNameFilterPattern() : null;

        // JDBC tools ask for several table types at once ("TABLE", "VIEW", ...) and for
        // catalogs they made up; a request that cannot match anything gets an empty answer.
        final ProtocolStringList tableTypesList = command.getTableTypesList();
        boolean knownCatalog = catalog == null || catalog.isEmpty()
                || MetadataService.CATALOG_NAME.equalsIgnoreCase(catalog);
        boolean tablesWanted = knownCatalog && (tableTypesList.isEmpty() || tableTypesList
                .stream().anyMatch(MetadataService.TABLE_TYPE::equalsIgnoreCase));
        boolean viewsWanted = knownCatalog && (tableTypesList.isEmpty() || tableTypesList
                .stream().anyMatch(MetadataService.VIEW_TYPE::equalsIgnoreCase));
        String principal = context == null ? null : context.peerIdentity();

        Map<String, Map<String, Schema>> tables = new java.util.LinkedHashMap<>();
        java.util.Set<String> views = new java.util.HashSet<>();
        try {
            Map<String, List<CatalogView>> catalogViews = viewsWanted ? catalogViewList()
                    : Map.of();
            boolean canMatch = tablesWanted || !catalogViews.isEmpty();
            for (Map.Entry<String, String> schemaEntry : !canMatch
                    ? java.util.Set.<Map.Entry<String, String>>of()
                    : metadataService.getSchemas(schemaFilterPattern).entrySet()) {
                if (!authorization.canSeeSchema(
                        context == null ? null : context.peerIdentity(), schemaEntry.getKey())) {
                    continue;
                }
                Map<String, Schema> tablesForSchema = new java.util.LinkedHashMap<>();
                tables.put(schemaEntry.getKey(), tablesForSchema);
                for (Map.Entry<String, String> tableEntry : !tablesWanted
                        ? java.util.Set.<Map.Entry<String, String>>of()
                        : metadataService.getTables(schemaEntry.getKey(), tableFilterPattern)
                                .entrySet()) {
                    if (!authorization.canReadTable(
                            context == null ? null : context.peerIdentity(),
                            schemaEntry.getKey(), tableEntry.getKey())) {
                        continue;
                    }
                    Schema schema = command.getIncludeSchema()
                            ? tableSchema(schemaEntry.getKey(), tableEntry.getKey())
                            : null;
                    tablesForSchema.put(tableEntry.getKey(), schema);
                }
                java.util.function.Predicate<String> nameMatches =
                        MetadataService.createLikePredicate(tableFilterPattern);
                for (CatalogView view : catalogViews.getOrDefault(schemaEntry.getKey(),
                        List.of())) {
                    if (!nameMatches.test(view.name())
                            || tablesForSchema.containsKey(view.name())) {
                        continue;
                    }
                    Schema schema = listedView(principal, schemaEntry.getKey(), view.name(),
                            command.getIncludeSchema());
                    if (schema != null) {
                        tablesForSchema.put(view.name(), command.getIncludeSchema() ? schema
                                : null);
                        views.add(schemaEntry.getKey() + "\u0000" + view.name());
                    }
                }
            }
        } catch (IOException e) {
            LOGGER.error("Failed to getStreamTables", e);
            listener.error(e);
            return;
        } catch (java.io.UncheckedIOException e) {
            // A catalog (Hive Metastore, Iceberg REST) cannot be read: say so, never list less.
            LOGGER.warn("node={} getTables=catalogUnavailable error='{}'", LogUtil.node(),
                    e.getMessage());
            listener.error(CallStatus.UNAVAILABLE.withDescription(e.getMessage()).withCause(e)
                    .toRuntimeException());
            return;
        }

        boolean errored = false;
        try (VectorSchemaRoot root = metadataService.getTablesRoot(
                tables, views, allocator, command.getIncludeSchema(),
                schemaFilterPattern, tableFilterPattern)) {
            listener.start(root);
            listener.putNext();
        } catch (Exception e) {
            LOGGER.error("Failed to getStreamTables", e);
            listener.error(e);
            errored = true;
        } finally {
            if (!errored) {
                listener.completed();
            }
        }
    }

    @Override
    public FlightInfo getFlightInfoTypeInfo(FlightSql.CommandGetXdbcTypeInfo request,
            FlightProducer.CallContext context, FlightDescriptor descriptor) {
        return getFlightInfoForSchema(request, descriptor,
                org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_TYPE_INFO_SCHEMA);
    }

    @Override
    public void getStreamTypeInfo(FlightSql.CommandGetXdbcTypeInfo request,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        try (VectorSchemaRoot root = metadataService.getTypeInfoRoot(request, allocator)) {
            listener.start(root);
            listener.putNext();
            listener.completed();
        }
    }

    /**
     * Lists the views of every catalog schema.
     *
     * @return schema name to its views; empty without catalogs
     */
    private Map<String, List<CatalogView>> catalogViewList() {
        Map<String, List<CatalogView>> views = executionService.catalogViewList();
        return views == null ? Map.of() : views;
    }

    /**
     * Checks that a caller may read a view, the view and every table it reads, and describes it.
     *
     * @param principal caller identity, or null
     * @param schema schema name
     * @param view view name
     * @param describe whether to describe its columns
     * @return the view's columns (an empty schema when not described), or null when the caller
     *         may not read it or it cannot be read now (logged)
     */
    private Schema listedView(String principal, String schema, String view, boolean describe) {
        String selectAll = "SELECT * FROM " + DuckDbAdapter.quoteIdentifier(schema) + "."
                + DuckDbAdapter.quoteIdentifier(view);
        try {
            if (!authorization.canReadTable(principal, schema, view)) {
                return null;
            }
            CatalogViews.Expanded expanded = executionService.catalogViews(selectAll);
            for (TableName source : expanded.sources()) {
                if (!authorization.canReadTable(principal, source.schema(), source.table())) {
                    return null;
                }
            }
            return describe ? executionService.completeSchema(allocator, selectAll)
                    : new Schema(List.of());
        } catch (IllegalArgumentException | IllegalStateException e) {
            LOGGER.info("node={} getTables=viewSkipped view={}.{} reason='{}'", LogUtil.node(),
                    schema, view, e.getMessage());
            return null;
        }
    }

    /**
     * Describes a table the way a query of it returns its columns. The Parquet footer schema lists
     * nested columns as their leaves ({@code s.a}, {@code l.list.element}), which no query can
     * select; clients that build queries from the column list would fail on them.
     *
     * @param schema schema name
     * @param table table name
     * @return column schema of {@code SELECT *} from the table
     */
    private Schema tableSchema(String schema, String table) {
        String selectAll = "SELECT * FROM " + DuckDbAdapter.quoteIdentifier(schema) + "."
                + DuckDbAdapter.quoteIdentifier(table);
        try {
            // Metadata calls carry no mode of their own: describe the columns the way the
            // default mode returns them (both modes widen unsigned integers alike).
            return "complete".equalsIgnoreCase(defaultResultMode)
                    ? executionService.completeSchema(allocator, selectAll)
                    : executionService.resultSchema(allocator, selectAll);
        } catch (RuntimeException e) {
            LOGGER.debug("Table {}.{} described from its Parquet footer: {}",
                    schema, table, e.getMessage());
            return executionService.footerTableSchema(schema, table);
        }
    }

    // The tables have no keys; clients that ask (JDBC metadata, BI tools) get empty answers.

    @Override
    public void getStreamPrimaryKeys(FlightSql.CommandGetPrimaryKeys command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        sendEmpty(org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_PRIMARY_KEYS_SCHEMA,
                listener);
    }

    @Override
    public void getStreamExportedKeys(FlightSql.CommandGetExportedKeys command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        sendEmpty(org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_EXPORTED_KEYS_SCHEMA,
                listener);
    }

    @Override
    public void getStreamImportedKeys(FlightSql.CommandGetImportedKeys command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        sendEmpty(org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_IMPORTED_KEYS_SCHEMA,
                listener);
    }

    @Override
    public void getStreamCrossReference(FlightSql.CommandGetCrossReference command,
            FlightProducer.CallContext context,
            FlightProducer.ServerStreamListener listener) {
        sendEmpty(org.apache.arrow.flight.sql.FlightSqlProducer.Schemas.GET_CROSS_REFERENCE_SCHEMA,
                listener);
    }

    /**
     * Sends a result that has a schema and no rows.
     *
     * @param schema result schema
     * @param listener Flight stream listener
     */
    private void sendEmpty(Schema schema, FlightProducer.ServerStreamListener listener) {
        try (VectorSchemaRoot root = VectorSchemaRoot.create(schema, allocator)) {
            listener.start(root);
            listener.completed();
        }
    }

    @Override
    public void close() throws Exception {
        // Dependencies and allocator are owned and closed by the server bootstrap.
    }

    /**
     * Makes a short query identifier for log lines.
     *
     * @param handle ticket handle as ByteString
     * @return the first 8 characters of a text handle, or 8 hex digits of a binary one
     */
    static String qid(ByteString handle) {
        String raw = handle.toStringUtf8();
        String head = raw.length() >= 8 ? raw.substring(0, 8) : raw;
        if (head.chars().allMatch(c -> c == '-' || Character.isLetterOrDigit(c) && c < 128)) {
            return head;
        }
        // Same text as String.format("%08x", ...), which costs more than the rest of this method.
        return java.util.HexFormat.of().toHexDigits(java.util.Arrays.hashCode(handle.toByteArray()));
    }

    /**
     * @param request protobuf request message
     * @param descriptor flight descriptor
     * @param schema Arrow schema for the response
     * @return FlightInfo with determined endpoints
     */
    private <T extends Message> FlightInfo getFlightInfoForSchema(
            T request, FlightDescriptor descriptor, Schema schema) {
        final List<FlightEndpoint> endpoints = determineEndpoints(request, descriptor, schema);
        return new FlightInfo(schema, descriptor, endpoints, -1, -1);
    }

    /**
     * Streams a complete answer on this node: in batches of copies when its one table's copies
     * do not fit at once, else over every file (copied where this node lacks blocks).
     *
     * @param allocator   Arrow buffer allocator
     * @param query       client SQL
     * @param expanded    SQL with restrictions and catalog views applied
     * @param state       the ticket's state
     * @param listener    Flight stream listener
     * @param pathTracker runtime execution-path tracker
     * @throws Exception on copy or execution failure
     */
    private void streamComplete(BufferAllocator allocator, String query, String expanded,
            HandleState state, FlightProducer.ServerStreamListener listener,
            ExecutionPathTracker pathTracker) throws Exception {
        String notBatched;
        if (state.parameters() != null) {
            notBatched = "the statement has parameter values";
        } else {
            ExecutionService.CopyBatches batches = executionService.completeInCopyBatches(
                    allocator, expanded, listener, pathTracker);
            if (batches != null && batches.streamed()) {
                return;
            }
            notBatched = batches == null ? null : batches.notBatched();
        }
        try (ExecutionService.CopiedQuery copied =
                executionService.completeFromCopies(expanded, notBatched)) {
            if (!copied.copied() && !copied.pruned()) {
                requireReadableHere(query);
            }
            executionService.readComplete(allocator, copied.sql(), state.parameters(),
                    listener, true, copied.pruningDone());
        }
    }

    /**
     * Refuses a complete answer this node would compute from files it cannot read: on HDFS
     * read short-circuit only (SASL DataNodes), DuckDB reads only files with every block on the
     * node's own DataNode, and a missing block would fail later as "Connection reset".
     *
     * @param query client SQL
     * @throws org.apache.arrow.flight.FlightRuntimeException INVALID_ARGUMENT naming the files
     */
    private void requireReadableHere(String query) {
        List<String> unreadable = queryPlanner.filesNotReadableHere(query);
        if (!unreadable.isEmpty()) {
            throw CallStatus.INVALID_ARGUMENT.withDescription(QueryPlanner.unreadableFilesMessage(
                    unreadable, "a complete answer is computed on the node that receives the query,"
                    + " and this node lacks blocks of")
                    + "; ask for partial results (header x-flight-result-mode: partial), set"
                    + " distributedComplete=true, or send the query to a node that holds them")
                    .toRuntimeException();
        }
    }
}
