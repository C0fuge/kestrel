# Hadoop Arrow Flight SQL Server

[![CI](https://github.com/VadimSurpin/arrow-flight-server/actions/workflows/ci.yml/badge.svg)](https://github.com/VadimSurpin/arrow-flight-server/actions/workflows/ci.yml)
[![Coveralls](https://coveralls.io/repos/github/VadimSurpin/arrow-flight-server/badge.svg)](https://coveralls.io/github/VadimSurpin/arrow-flight-server)
[![Jacoco Report](https://VadimSurpin.github.io/arrow-flight-server/jacoco/jacoco.svg)](https://VadimSurpin.github.io/arrow-flight-server/jacoco/)
[![Benchmark Pages](https://github.com/VadimSurpin/arrow-flight-server/actions/workflows/benchmark-pages.yml/badge.svg)](https://github.com/VadimSurpin/arrow-flight-server/actions/workflows/benchmark-pages.yml)
[![Benchmark Dashboard](https://img.shields.io/badge/Benchmarks-GitHub_Pages-blue)](https://VadimSurpin.github.io/arrow-flight-server/)
[![License](https://img.shields.io/badge/License-Apache_2.0-blue.svg)](LICENSE)

The public benchmark dashboard opens the curated, schema-valid TPC-H matrix
(Q1, Q6, and Q14; SF 0.1 and 1; 1, 3, and 8 Flight nodes). All-query,
diagnostic, and historical runs are available from its separate exploratory
page and are never mixed into curated charts or conclusions.

High-performance **Arrow Flight SQL** server for analytical queries on Parquet data. Built for teams running SQL over large Parquet datasets in distributed environments (HDFS, S3, local FS).

- **GA**: `SELECT` with `WHERE`, `GROUP BY`, `INNER JOIN`, aggregations (`COUNT`, `SUM`, `MIN`, `MAX`), distributed processing with data locality.
- **Experimental**: Cross-type join auto-coercion (e.g. `INT32 = INT64`, `BOOL = INT8`), Spark DataSource V2 writer path.

---

## Quick Start (Local)

```bash
git clone https://github.com/VadimSurpin/arrow-flight-server.git
cd arrow-flight-server

# Build (Java 21 required for build and run — Netty 4.2 + Arrow fail on JDK 24+; Maven Wrapper included)
./mvnw package -DskipTests

# Start a single-node server with test data. Hadoop is not in the shaded jar (the deployment supplies it):
# the build copies the Hadoop client libraries it needs to flight-server/target/libs.
FLIGHT_ALLOW_INSECURE=true java \
    -cp "flight-server/target/arrow-flight-server-1.0.0-shaded.jar:flight-server/target/libs/*" \
    pro.surpin.data.arrowflight.server.HadoopArrowFlightServer \
    --data-dir flight-server/src/test/resources/test_db \
    --localhost 127.0.0.1 \
    --port 32010 \
    --hosts 127.0.0.1
```

The development server is now listening on `grpc+tcp://127.0.0.1:32010`. Verify with the Spark client:

The Maven reactor builds four modules: `flight-server` contains the server,
`flight-client-core` contains the engine-neutral Flight SQL client (connection,
pushdown expressions and SQL rendering, scan planning, stream reading, write
statements), `flight-spark` contains the Spark DataSource V2 adapter, and
`flight-starrocks` contains Java metadata code plus a separate C++ Flight scan
reader. Supply `flight-spark/target/arrow-flight-spark-connector-1.0.0-shaded.jar`
to Spark with `--jars`. The connector JAR includes the client core and its other
non-Spark dependencies; Spark 3.5 supplies its own Spark libraries. Docker
packages the server and Spark connector JARs.

```scala
spark.read
  .format("flight")
  .option("host", "127.0.0.1")
  .option("port", "32010")
  .option("user", "test")
  .option("password", "test")
  .option("table", "SELECT count(*) FROM test_schema.test_table")
  .load()
  .show()
```

Full build and test instructions: **[User Guide — Build and Test](docs/user_guides/build-test-and-scripts.md)**.

The StarRocks module's build and upstream integration steps are in
[flight-starrocks](flight-starrocks/README.md).

For a deployed server, provide `FLIGHT_TLS_CERT` and `FLIGHT_TLS_KEY` as paths to a PEM certificate and private key, plus a strong `FLIGHT_BEARER_TOKEN`. The server then advertises `grpc+tls` and rejects requests without that bearer token. Pass the same token to clients with `bearerToken` and enable TLS. Without these settings, startup fails unless `FLIGHT_ALLOW_INSECURE=true` is explicitly set for an isolated development environment. The benchmark Compose file uses that development setting and publishes Flight ports on host loopback only.

For Kerberos authentication and Apache Ranger schema/table policies, see [Kerberos and Ranger setup](docs/security/kerberos-ranger.md).

Authentication and authorization providers can be selected or extended independently; see [Security providers](docs/security/providers.md). The optional `ranger-hive` provider enforces the cluster's Hive Ranger policies, including column masks and row filters.

---

## Docker Quick Start

A full 8-service cluster orchestrated via `docker-compose.yml` — Spark master, 2 workers, 3 Flight servers, data generator, and a test client.

```bash
# Start the cluster (generates test data automatically)
docker compose up -d

# Run a test query
docker compose --profile test up spark-client
```

| Service | Port | Role |
| :--- | :--- | :--- |
| `flight-server-1` | 32010 | Flight SQL node 1 |
| `flight-server-2` | 32011 → 32010 | Flight SQL node 2 |
| `flight-server-3` | 32012 → 32010 | Flight SQL node 3 |
| `spark-master` | 7077, 8080 | Spark cluster master |
| `spark-worker-1` | 8081 | Spark worker |
| `spark-worker-2` | 8082 | Spark worker |
| `grafana` | 3000 | Benchmark dashboard (`observability` profile) |
| `prometheus` | 9090 | Metrics storage (`observability` profile) |
| `data-generator` | — | Generates and distributes test Parquet files |
| `spark-client` | — | Profiled (`--profile test`), runs `query_flight.py` |

**Dockerfile**: Multi-stage — `maven:3.9.9-eclipse-temurin-21` build and `eclipse-temurin:21-jre-jammy` runtime with Hadoop 3.3.6 and Spark 3.5.9 bundled. DuckDB opens assigned Parquet files and exports results as Arrow batches.

---

## Usage

### Remote Grafana over SSH

Start the observability stack on the Linux server:

```bash
docker compose --profile observability up -d \
  prometheus grafana node-exporter cadvisor
```

If the server exposes only an SSH port, create a tunnel from a terminal on the
local computer and keep that terminal open:

```bash
ssh -L 13000:127.0.0.1:3000 \
  -p 30105 ssamokhin@84.237.52.100
```

Then open the provisioned dashboard in the local browser:

```text
http://localhost:13000/d/arrowflight-benchmark
```

Replace the SSH user, address, and port with values for another server. The
Grafana port does not need to be exposed publicly when the SSH tunnel is used.

### Server Parameters

| Parameter | Description | Default |
| :--- | :--- | :--- |
| `--data-dir` | Directory containing Parquet files | `/data/parquet` |
| `--port` | Flight SQL server port | `32010` |
| `--hosts` | Comma-separated Hazelcast cluster node IPs | `0.0.0.0` |
| `--localhost` | Local IP to bind the server | `localhost` |
| `--hazelcast-port` | Hazelcast communication port | `5701` |

The server waits up to `hazelcastClusterJoinTimeoutSec` (default 60 s) for all `--hosts` nodes to join, then fails with an error. Single-node mode (`--hosts` with one host) skips the wait.

The Hazelcast port has no authentication or TLS of its own (Hazelcast open source): any process that reaches it can
join or act as a member and read the cluster state, including the ticket secret. Keep it on a private network and
firewall it to the `--hosts` nodes; never expose it beyond them. The server runs Hazelcast 5.7.0 or later (5.6.0 had
advisories on the member port).

### Spark Connector

Register as the `flight` format:

```scala
val df = spark.read
  .format("flight")
  .option("host", "localhost")
  .option("port", "32010")
  .option("user", "test-user")
  .option("bearerToken", "test-token")
  .option("table", "SELECT * FROM test_schema.test_table")
  .load()
```

Additional options: `tls.*` for TLS, `default.schema`, `routing.tag`/`routing.queue` for workload management, `partition.*` for parallel reads, `statistics.filterSelectivity=true` to report scan sizes scaled by the estimated selectivity of the pushed filters (heuristic, default off; a pushed global aggregate always reports one row).

### Java Client API

`Client.java` provides a low-level Flight SQL client:

- `fetch(query)` — execute and materialize result
- `fetchStreaming(query, callback)` — stream via `BatchCallback`
- `getQueryEndpoints(query)` — get Flight endpoints
- `execute(sql)` / `executeUpdate(sql)` — arbitrary statements

Supports exponential backoff retry, connection pooling, TLS, BasicAuth and Bearer token authentication.

---

## Benchmark: Arrow Flight vs Direct HDFS Parquet

All 22 TPC-H queries compared across two read paths:

- **Arrow Flight** — Spark reads via `FlightSource`; DuckDB executes the query server-side and streams Arrow IPC batches back over gRPC.
- **Direct** — Spark reads Parquet files from HDFS directly using the native Spark Parquet reader.

### Experiment Setup

| Component | Detail |
| :--- | :--- |
| **Runner** | GitHub Actions `ubuntu-latest` (2 vCPU, 7 GB RAM) |
| **Scale factor** | TPC-H SF=1 (~1 GB) |
| **HDFS cluster** | 1 NameNode + 3 DataNodes (`server-node-{1,2,3}`) |
| **Flight cluster** | 3 Arrow Flight servers, one co-located with each DataNode |
| **Spark cluster** | 1 master + 3 workers (`ci-worker-{1,2,3}`) on **separate** containers |
| **Key design choice** | Spark workers are isolated from DataNodes — direct HDFS reads always traverse the Docker bridge network. Neither path has data locality. This eliminates the bias present in co-located single-node benchmarks. |
| **Pushdown** | Filter, column-projection, and partial-aggregate pushdown into DuckDB (requires `spark.sql.ansi.enabled=true` and the `FlightSessionCatalog` V2 catalog) |
| **HDFS replication** | 1 (data generation: DuckDB → HDFS via Hadoop client) |
| **Repetitions** | 3 timed runs after 1 warmup, per query per engine |
| **Batch size** | 65 536 rows per Arrow IPC batch |

### Results — SF=1 (all 22 queries)

> Speedup = Direct avg / Flight avg; > 1.0 means Arrow Flight is faster. Times are 3-run averages in ms. Sub-second queries carry high relative variance on the 2-vCPU runner.

| Q | Pattern | Flight (ms) | Direct (ms) | Speedup |
|:-:|:--- |--:|--:|:-:|
| Q1 | Full `lineitem` scan + GROUP BY | 460 | 774 | 1.69x 🚀 |
| Q2 | 5-table join + correlated subquery | 1522 | 1443 | 0.95x 🐢 |
| Q3 | 3-table join + top-10 | 2503 | 1802 | 0.72x 🐢 |
| Q4 | `orders` + EXISTS semi-join | 1263 | 1346 | 1.07x 🚀 |
| Q5 | 6-table join, regional revenue | 2933 | 3104 | 1.06x 🚀 |
| Q6 | Selective filter + SUM on `lineitem` | 313 | 318 | 1.02x |
| Q7 | Nation self-join, bilateral shipping | 1914 | 1616 | 0.84x 🐢 |
| Q8 | Nation self-join, market share | 1127 | 2665 | 2.37x 🚀 |
| Q9 | 6-table join, profit by part | 2290 | 7019 | **3.06x** 🚀 |
| Q10 | Returns by customer + nation | 2961 | 3869 | 1.31x 🚀 |
| Q11 | Stock HAVING + correlated subquery | 693 | 549 | 0.79x 🐢 |
| Q12 | Shipmode + date range on `lineitem` | 570 | 4489 | **7.88x** 🚀 |
| Q13 | Customer distribution, LEFT JOIN | 1251 | 1094 | 0.87x 🐢 |
| Q14 | Promo revenue, `lineitem × part` | 195 | 356 | 1.82x 🚀 |
| Q15 | Top supplier (inlined view) | 423 | 693 | 1.64x 🚀 |
| Q16 | Part/supplier COUNT DISTINCT | 340 | 399 | 1.17x 🚀 |
| Q17 | Small-qty revenue, correlated subquery | 1731 | 1542 | 0.89x 🐢 |
| Q18 | Large-volume customer, subquery | 12502 | 10241 | 0.82x 🐢 |
| Q19 | Multi-brand discount revenue | 235 | 463 | 1.97x 🚀 |
| Q20 | Potential promo, nested subquery | 740 | 711 | 0.96x |
| Q21 | EXISTS / NOT EXISTS anti-join | 8171 | 13101 | 1.60x 🚀 |
| Q22 | Phone-code subquery, NOT EXISTS | 1211 | 2957 | 2.44x 🚀 |
| **Score** | | | | **Flight 13 / Tie 2 / Direct 7** |

### Key Findings

**Partial-aggregate + filter pushdown makes Flight the faster path on the majority of TPC-H.** Each Flight server runs the pushed filter and partial aggregate in DuckDB over its own HDFS shard and returns only the reduced result; Spark merges across the 3 servers. Flight wins 13 of 22 queries.

- **Dramatic wins from aggregation/selective filters:** Q12 (7.88×, `l_shipmode IN (…)` + date range collapses to two rows), Q9 (3.06×), Q22 (2.44×), Q8 (2.37×), Q19 (1.97×), Q1 (1.69×) — DuckDB returns far fewer bytes than the raw Parquet blocks Spark would otherwise pull.
- **Direct still wins on some joins:** Q3, Q7, Q13, and correlated-subquery-heavy Q11/Q17 — multi-table joins where Spark's distributed execution across 3 workers, reading raw Parquet, beats routing every table scan through Flight. Because the Flight scan reports raw (pre-pushdown) table sizes, Spark plans these as shuffle-heavy sort-merge joins; the read option `statistics.filterSelectivity=true` reports post-pushdown sizes (heuristic selectivity of the pushed filters) so Spark can broadcast the filtered dimensions; not yet measured here.
- **Q6 is a wash (1.02×):** its filter is already highly selective, so pushing the aggregate on top adds DuckDB compute without saving meaningful transfer — a case for gating aggregate pushdown on estimated post-filter size.
- **Sub-second queries** (Q6, Q14–Q16, Q19, Q20) carry high relative variance on the constrained runner; treat their ratios as indicative.

---

## Execution Flow

1. **Client** sends SQL via `GetFlightInfo`.
2. **Flight Adapter** parses the query, resolves the cached Arrow schema, and distributes cached file assignments considering locality.
3. Returns `FlightInfo` with endpoints, signed self-contained tickets, and Parquet byte/row estimates.
4. **Client** calls `DoGet` for each endpoint (passing the Ticket).
5. On each node, **Flight Adapter** verifies the ticket and restores its query and file list locally.
6. **Execution Service** uses a Parquet-footer fast path when possible, otherwise executes through DuckDB and streams results as `VectorSchemaRoot`.
7. **Client** receives and processes data.

---

## CI / CD

PR checks (`.github/workflows/ci.yml`) enforce on every pull request:
- `build-server` / `build-client` — compilation via `mvn compile -pl flight-server` / `mvn compile -pl flight-spark -am`
- `lint` — Checkstyle violations and SpotBugs errors via `mvn compile checkstyle:check spotbugs:check`
- `integration` — integration + spark + smoke tests via `mvn test -P integration`
- `coverage` — JaCoCo coverage with per-file table in PR comments and detailed HTML report on GitHub Pages

**Run tests locally**:
```bash
./mvnw test                  # unit (excludes integration/spark/perf/smoke)
./mvnw test -P integration   # integration + spark + smoke
./mvnw test -P perf          # performance benchmarks
```

---

## Configuration

Configuration resolves in this order: **JVM property** (`-D`, the short key and its `arrowflight.*` alias) →
**environment variable** (where the setting has one) → **`etc/plugins/<ns>.properties`** (plugin keys) →
**`arrowflight.properties`** (bundled defaults) → **default**. Blank values count as unset.

Key properties (see `AppConfig.java` / `ConfigAdapter.java` for the full list):

| Area | Key Properties |
| :--- | :--- |
| DuckDB | `memoryBudgetBytes`, `fileStatsPruningMaxFiles`, `batchSize`, `duckDbThreads`, `duckDbGroups`, `duckDbWarmConnections`, `duckDbMemoryLimit`, `duckDbMemoryConnections`, `duckDbStreamResults`, `duckDbExternalFileCache`, `duckDbExternalFileCacheMaxBytes`, `duckDbParquetMetadataCache`, `hdfsMetadataCacheTtlMs`, `hdfsAccessRecheckMs`, `duckDbStatementCacheSize`, `duckDbTempDirectory`, `duckDbMaxTempSize`, `duckDbPreserveInsertionOrder`, `duckDbStreamingBufferSize`, `duckDbThreadsUnderLoad`, `duckDbProducingStreams`, `duckDbSharedDatabase`, `duckDbSharedBufferedConnections`, `duckDbSharedMaxThreads` |
| Access | `authToken` (or the `FLIGHT_AUTH_TOKEN` environment variable); empty = no check |
| Answers | `resultMode` (`FLIGHT_RESULT_MODE`): `complete` (default) or `partial`, see below; `widenUnsignedTypes`; `duckDbLockdown` |
| I/O | `ioParallelism`, `ioParallelismMinThreads`, `ioFileBufferSize` |
| Flight/gRPC | `grpcMaxInboundMessageSize`, `flightBackpressureThresholdBytes`, `flightListenerReadyTimeoutMs`, `flightOutboundBudgetBytes`, `flightZeroCopyWrites`, `streamTimingLog`, `flightCompression`, `flightCompressionLevel`, `flightCompressionMinBytes`, `flightCompressionThreads`, `flightSessionIdleSeconds`, `flightSessionMax` |
| Client | `client.maxRetries`, `client.retryBackoffMs`, `client.connectTimeoutMs` |
| Hazelcast | `hazelcastClusterJoinTimeoutSec` |
| Cluster | `dataDirShared`, `endpointBackupLocations`, `endpointsPerServer`, `distributedComplete`, `distributedCompleteTrustedCertificates`, `distributedCompletePeerStreams`, `distributedCompleteAdmissionWaitMillis`, `distributedCompletePointLookups`, `distributedCompleteLocalAggregateMaxFiles`, `distributedCompleteLocalScanMaxBytes`, `distributedAggregateMinBytes`, `distributedCompleteForwardScans`, `distributedCompleteScanStreamsPerNode`, `distributedCompleteSmallAnswerEndpointsPerNode`, `distributedCompleteClusterSnapshotMillis`, `distributedCompleteMergeLoadTracking`, `distributedCompleteMemberCheckMillis`, `fileInventoryRefreshSeconds`, `flightLoadReservationSeconds`, `shutdownDrainSeconds` |

Every worker connection is a DuckDB instance of its own. Unless set, `duckDbThreads` and
`duckDbMemoryLimit` follow the host: the DuckDB budget is the memory of the container (cgroup
`memory.max`) or machine (at most 4 GiB per available core, see below) minus `-Xmx`, the direct memory limit
and 15 % headroom; each connection gets budget / `duckDbMemoryConnections` / 1.5 (`DUCKDB_MEMORY_CONNECTIONS`,
default cores / threads, at least 2, where threads here count as cores / 4 between 2 and 16; the 1.5 leaves room
for DuckDB's resident memory above its `memory_limit`, measured ~1.45x) as `memory_limit`, at least
1 GiB and at most 80 % of the memory, but never more than its share (budget / connections) of the budget left by
what the JVM really uses (heap min(-Xmx, max(1 GiB, 2 x heap in use)), direct min(limit, 1 GiB + 25 %)), and never
less than 512 MiB (items 44, 46: the connections' limits add up within that budget; only the 512 MiB floor can
exceed it, then a WARN `duckdb=memoryLimitAboveJvmLimits`; `duckdb=sizing` shows that budget as `budgetMiB` and
the one left by the full `-Xmx` and direct limit as `limitsBudgetMiB`); threads are cores / 4 between 4 and 16, and above 4 at most
one per GiB of that limit (fewer than 4 made TPC-H SF10 1.35-1.7x slower on 4-16 core hosts). `duckDbMemoryLimit=none` leaves DuckDB's own default (80 % of
the memory per instance); explicit values always win. The startup line `duckdb=sizing` lists the
inputs and the chosen values.

`memoryBudgetBytes` (`FLIGHT_MEMORY_BUDGET`, e.g. `48g`, `48GiB` or bytes; unset = detect) is the memory the server
may use: it replaces the cgroup / machine memory above for every resource profile, so DuckDB's limits and with them
its external file cache are sized from it (startup line `memoryBudget source=setting`). Set it when the server shares a
big machine without a cgroup memory limit (e.g. a `systemd-run --user --scope -p MemoryMax=...` scope on cgroup v1
gets no memory controller). Without a setting or a cgroup limit, the machine's memory counts as at most 4 GiB per
core available to the JVM (16 pinned cores of a 754 GB host: 64 GiB; startup line `memoryBudget source=host-capped`);
a start sized from more than 64 GiB that way logs one WARN `memoryBudget=unset`.
DuckDB's resident memory can exceed the sum of its `memory_limit`s by about half again (allocator, file cache held
in each connection's pool): the default per-connection limits leave that room (budget / connections / 1.5); an
explicit `memoryBudgetBytes` or `duckDbMemoryLimit` should too. `speed`'s one node-wide DuckDB is sized as before.

`fileStatsPruningMaxFiles` (default 1024, 0 = off): a complete answer of a plain single-table query over a directory
table reads only the Parquet files whose footer min/max of signed integer and date columns its WHERE clause can match
(`=`, `<`, `<=`, `>`, `>=`, `BETWEEN`, `IN` with literals, under AND / OR), with or without a table alias
(`FROM s.t x WHERE x.k = 5`); other filters read every file as before.
Footers are read once per file version through the store; tables with more files than the bound are not pruned.
Unset, the setting prunes only stores whose file opens are remote (HDFS, S3 / lakeFS, plugin stores, a `dataDirShared`
mount); a local, unshared `dataDir` is read through its views, where pruning cost more than the page-cache reads it
saved. Any given value (also `1024`) applies to every store.

`duckDbParquetMetadataCache=true` (default false) lets every DuckDB keep the Parquet footers it read, so repeated
point queries do not read and parse every file's footer again. DuckDB reads a footer again only when the file system
reports a newer modification time for the file; whether the hadoopfs extension reports one is not checked yet, so
keep it off where files are rewritten in place.

`duckDbExternalFileCache=true` (default false; true with an `hdfs://` data dir, Q11) lets DuckDB keep file data
read through an extension (S3, HDFS) in memory. DuckDB 1.5.6 keeps that cache inside each connection's `memory_limit` and
evicts it like any other buffer, but an idle connection keeps what it cached until it is closed,
so a node may hold up to `memory_limit` times its live DuckDB connections (one per Flight worker
thread that ran a query, plus the `duckDbThreadsUnderLoad` / `duckDbThreadsWhenIdle` ones). With
the cache on the startup line `duckdb=externalFileCache` names the per-connection bound; with
`duckDbMemoryLimit=none` (80 % of the memory per connection) the server WARNs
`duckdb=externalFileCacheUnbounded` - the setup that got servers OOM-killed on the stand. In this DuckDB-per-connection mode
`duckDbExternalFileCacheMaxBytes` (`DUCKDB_EXTERNAL_FILE_CACHE_MAX`, `8g`, `8GiB` or bytes; unset = a quarter of the
DuckDB budget, at most 8 GiB; `0` = no cap) bounds what the connections keep after their queries (item 52 (b)): split
over the expected connections (startup line `duckdb=externalFileCacheCap shareMiB=`), a connection whose cache exceeds
its share when a query ends (checked at most once a second per connection) is closed and the thread's next query opens
a fresh DuckDB (`duckdb=fileCacheRecycled cacheMiB=`). The `memory_limit` still bounds the cache while a query runs.
DuckDB's `lock_configuration` (`duckDbLockdown`) refuses `SET enable_external_file_cache` at run time, hence closing. For a
node-wide bound on S3 / lakeFS use the plugins' read cache (`arrowflight.s3.cacheMegabytes`). With
`duckDbSharedDatabase=true` (and so under `resourceProfile=speed`, which turns the cache on there) all sessions share
one buffer pool: the cache stays within the one node-wide `memory_limit` (startup line `duckdb=externalFileCache
nodeWide=<limit> ... bound=sharedMemoryLimit`), and the private DuckDB a query moves to after running out of memory
keeps no cache. On an `hdfs://` data dir the cache is on by default in every profile: each per-thread DuckDB
otherwise asked the DataNode for the short-circuit file descriptors again (~5-6 times per point query; with the cache
0-0.2 and +10..15 % q/s); the hadoopfs build 51b7220-afc4 reports real modification times, so a file rewritten in
place is read again. `hdfsMetadataCacheTtlMs` (`HDFS_METADATA_CACHE_TTL_MS`, default 30000 on `hdfs://`, else 0 =
off) sets how long that build keeps file statuses and located blocks (`hdfs_metadata_cache_ttl_ms`) before asking
the NameNode again; a rewritten file may be seen with its old status for up to that long.
`hdfsAccessRecheckMs` (`arrowflight.hdfs.accessRecheckMs`, `HDFS_ACCESS_RECHECK_MS`, default 10000 on `hdfs://`,
else 0 = off) bounds how long a revoked permission (Ranger, HDFS ACLs) stays unseen: with the listing, plan and
metadata caches a repeat query makes no NameNode call, so each query asks the NameNode (`access`, READ_EXECUTE on the
table directory) for every data-directory table it reads that was not allowed within that interval. A denial is
answered UNAUTHORIZED (`Schema or table access denied: ...`), without the HDFS path; a NameNode that does not answer
does not fail the query. A revoke is then seen after Ranger's own policy refresh plus at most this interval.

`duckDbThreadsUnderLoad` (`DUCKDB_THREADS_UNDER_LOAD`, default 0 = off) gives every Flight worker a
second DuckDB connection with that many threads (opened on first use, so up to one more DuckDB per
worker). A DoGet that starts while the running DoGets times `duckDbThreads` exceed the node's cores
runs on it; a query alone on the node keeps all `duckDbThreads`. With 2 cores, `duckDbThreads=2` and
`duckDbThreadsUnderLoad=1`, parallel partial-mode endpoints of one scan (`endpointsPerServer` 4-8) or
concurrent queries then share the cores instead of starting two threads each. Values not below
`duckDbThreads` keep it off.

`duckDbThreadsWhenIdle` (`DUCKDB_THREADS_WHEN_IDLE`, default 0 = off) gives every Flight worker a
further DuckDB connection with that many threads (at most the cores; opened on first use, so up to
one more DuckDB per worker). A DoGet that starts while no other DoGet runs on the node runs on it and
keeps those threads to its end, even when other queries start meanwhile (they get `duckDbThreads`,
or `duckDbThreadsUnderLoad` once the cores are taken). Meant for big hosts whose default
`duckDbThreads` (cores / 4) leaves a lone heavy query most of the cores idle, e.g. 16 cores:
`duckDbThreadsWhenIdle=16`. The connection has the same `memory_limit` as the others; DuckDB wants
about 1 GiB per thread for joins and aggregates, so set `duckDbMemoryLimit` to match. Values not
above `duckDbThreads` keep it off.

`duckDbProducingStreams` (`DUCKDB_PRODUCING_STREAMS`, default 0 = no cap) lets at most that many
Flight streams of a node be inside DuckDB at once, running their query or computing their next
batch; the others wait their turn in arrival order. A stream waiting for its client or the outbound
budget holds no turn, so a client may read endpoints in any order. Try cores / `duckDbThreads`
(e.g. 1-2 on 2 cores) for many parallel endpoints on few cores; a long aggregation holds its turn
until its first batch, so keep it off for mixed workloads with heavy queries.

`duckDbSharedDatabase` (`DUCKDB_SHARED_DATABASE`, default true under both resource profiles since item 53; the bundled
file's `false` applies only without a profile default) runs every Flight worker's
connection on one DuckDB of the node instead of one DuckDB per connection: one thread pool sized to
the node, so N parallel streams share the cores instead of starting N x `duckDbThreads` threads, and
one `memory_limit` for the node. The storage setup, secrets and lockdown run once at startup (and
are checked as before); `duckDbThreads` and `duckDbMemoryLimit` then mean the node's threads and
memory (unset = the cores, at most `duckDbSharedMaxThreads` (`DUCKDB_SHARED_MAX_THREADS`, default 8,
0 = no cap), and the whole DuckDB budget, at least 1 GiB unless the budget left by what the JVM really uses is
smaller (then that budget, at least 512 MiB, with a WARN `duckdb=memoryLimitBelowFloor`; under `speed` the
floor is 128 MiB), at most 80 % of the memory);
`duckDbThreadsUnderLoad` and `duckDbThreadsWhenIdle` are ignored with a WARN.
`duckDbStreamingBufferSize` is a per-connection DuckDB setting that the lockdown freezes, so with it
`duckDbSharedBufferedConnections` (`DUCKDB_SHARED_BUFFERED_CONNECTIONS`, default 64) connections are
opened with that buffer before the lockdown and lent to the worker connections (given back, without
their temporary views and catalog, when a worker thread ends); further workers get DuckDB's default
buffer (one WARN `duckdb=sharedStreamingBuffer exhausted=true`); 0 ignores the setting. Each connection keeps the catalog
views in an in-memory catalog of its own (`flight_session_<n>`, made its default), so view versions
of concurrent queries do not mix; client SQL naming such a catalog or schema is refused. Queries are
described (prepare, GetFlightInfo) in a second node-wide DuckDB that reads no files (1 thread,
256 MB, external access off, as the per-connection describe DuckDB before), again in a catalog of
its own per connection. The startup line `duckdb=sharedDatabaseOpened` shows the sizing. Default of
`resourceProfile=balanced` since item 53: with a DuckDB per Flight thread every client added an instance
with its own threads, caches and memory limit, and point-query throughput fell as clients grew (16-core
cluster: 142 q/s at c8, 28 at c128, RSS 22 GB). `-DduckDbSharedDatabase=false` restores a DuckDB per
connection, where `duckDbThreads` / `duckDbMemoryLimit` are per connection again.

`flightBackpressureThresholdBytes` is the most a single Flight stream queues for a slow client;
`flightOutboundBudgetBytes` (default 0 = a quarter of the JVM's direct memory limit,
`-XX:MaxDirectMemorySize`, else the heap limit) is what all open streams of a node queue together:
each stream gets budget / open streams (at least 1 MiB, at most the per-stream threshold) and waits
for its client beyond that. Many concurrent scans then slow down instead of running the node out of
direct memory (streams CANCELLED "Server sendMessage() failed with Error", container killed).

`plainFlightCommands` (`FLIGHT_PLAIN_COMMANDS`, default false) lets generic Flight clients that do not
speak Flight SQL query the server: `GetFlightInfo` / `GetSchema` with a command descriptor holding UTF-8 SQL
text, or with a path descriptor naming a table (`schema.table`, plain identifiers, read as
`SELECT * FROM schema.table`), then `DoGet` on the returned tickets. Flight SQL commands are told apart by their
protobuf type and keep their handling. Authentication and Ranger checks are those of Flight SQL queries. The
answer is complete (a generic client does not merge partial answers) unless the client sends
`x-flight-result-mode: partial`. Example, ClickHouse: `SELECT * FROM arrowFlight('host:port', 'sales.orders',
'user', 'password')` (path) or with `SET arrow_flight_request_descriptor_type = 'command'` (SQL text); ClickHouse
reads every endpoint over its own connection. DuckDB's community `airport` extension (`airport_take_flight`) is
not supported: it gets the schema, but reads rows only through its own `endpoints` action, which the server does
not implement, so its query fails with `Unrecognized request: endpoints` (use DuckDB's ADBC Flight SQL path instead).

`distributedComplete` (`FLIGHT_DISTRIBUTED_COMPLETE`, default false) lets the node that answers a
complete-mode query compute it with the cluster: it plans the query in parts as partial mode does, reads
every part from its node with a Flight DoGet as the client's user, and merges the parts in its own DuckDB.
Only query shapes whose merge is exact are distributed (one table; plain columns, `count`/`sum`/`min`/`max`,
plain `avg` - the parts answer `sum` and `count`, the merge divides as DuckDB's `avg` does, so DECIMAL and integer
averages are bit-identical while the unscaled sum stays below 2^53 and may differ in the last bit beyond it, as
floating-point averages and sums may -, `GROUP BY` of selected columns, `DISTINCT`, `ORDER BY` over output columns, `LIMIT` except on aggregates;
no parameters, no time travel; a table named without its schema is planned as the table DuckDB reads for it on the
answering node) and only when the plan has at least two parts; the answer has the same
columns as on one node. Every other query, and any refusal or peer failure before the first batch reaches
the client, keeps the single-node path; a failure after the first batch fails the query: with `UNAVAILABLE`
("peer lost during distributed complete answer; retry") when a part's stream ended with `UNAVAILABLE` or a
transport error (a node lost or restarting; a retry plans without it), else with `INTERNAL`. Node-to-node calls
carry the client's user in a header signed with the cluster's ticket secret, accepted only from the
addresses of live cluster members and only by nodes with the setting on (set it on every node). **With the
setting on, the ticket secret allows impersonating any user from a member's address: protect the cluster
(Hazelcast) network and the nodes like a keytab.** Over TLS a node trusts its peers with the PEM file
`distributedCompleteTrustedCertificates` (`FLIGHT_DISTRIBUTED_COMPLETE_TRUSTED_CERTS`), by default its own
`FLIGHT_TLS_CERT` (nodes sharing one certificate, or a chain that includes the issuing CA). Each merge
holds its parts' streams open, and every open stream holds batches in direct memory. So the merges of a node
share `distributedCompletePeerStreams` streams (`FLIGHT_DISTRIBUTED_COMPLETE_PEER_STREAMS`, default one per
128 MiB of the smaller of direct memory and the Arrow allocator limit `arrowAllocatorLimitBytes`, at least 2; that limit, `arrowflight.arrow.allocatorLimitBytes`, defaults
to 75 % of the JVM's direct memory, at least 256 MiB, and the start line `arrowAllocator limitMiB=... source=directMemory|set`
shows it; it was a fixed 2 GiB before 2026-11-11). A
merge takes room for all its parts before it opens them, and waits in arrival order while other merges hold the
room; one-row merges (aggregates without GROUP BY and DISTINCT) take none and never wait. Point lookups (a
filter with `column = literal` and no OR, without aggregation or with a one-row aggregate such as a filtered
count) are computed by the planning node alone when it can read their files (`distributedCompletePointLookups=local`, the default,
`FLIGHT_DISTRIBUTED_COMPLETE_POINT_LOOKUPS`); with `merge`, or when the node cannot read the files, they are
merged on probation, as are queries with a LIMIT of at most 10 000 rows and no aggregate. With `local`, a one-row
aggregate with any other WHERE clause (e.g. `count(*)` / `sum(...)` over a key or date range, no GROUP BY) is computed
by the planning node too when footer pruning (`fileStatsPruningMaxFiles`) leaves at most
`distributedCompleteLocalAggregateMaxFiles` files of its table (`FLIGHT_DISTRIBUTED_COMPLETE_LOCAL_AGGREGATE_MAX_FILES`,
default 4, 0 merges them all), all readable on that node. Also with `local` (2026-11-16), any one-row aggregate (with or
without WHERE, e.g. a `sum` over a date range that prunes nothing) and any LIMIT of at most 10 000 rows without aggregate
(e.g. `ORDER BY ... LIMIT 10`) is computed by the planning node when its table's files, after footer pruning, add up to
at most `distributedCompleteLocalScanMaxBytes` (`FLIGHT_DISTRIBUTED_COMPLETE_LOCAL_SCAN_MAX_BYTES`, default 256 MiB,
DuckDB units such as `1GiB` or bytes, 0 turns this rule off), and an unfiltered `count(*)` at any size (DuckDB answers
it from the footers' row counts). All of these need every file readable on that node and, on local unshared data
directories, held by it (the node inventories name no file of the table on another node). A merged plain scan (no aggregate, DISTINCT, ORDER BY, LIMIT or OFFSET) sends the endpoints' batches to the client as they are, without reading them through DuckDB on the planning node, when their columns match the complete answer's (`distributedCompleteForwardScans`, `FLIGHT_DISTRIBUTED_COMPLETE_FORWARD_SCANS`, default true; false merges them through DuckDB as before; item 55 (a)). Such a merge reads its endpoint answers one after the other and keeps at most two endpoint streams per node open (computing) at a time, the next one opened once one has been read, so that concurrent full scans do not fill DuckDB's memory with scans waiting for their reader (`distributedCompleteScanStreamsPerNode`, `FLIGHT_DISTRIBUTED_COMPLETE_SCAN_STREAMS_PER_NODE`, default 2; 0 opens them all at once as before; item 56). A merged one-row aggregate (no GROUP BY, no DISTINCT) or LIMIT query of at most 10 000 rows without aggregation is planned with at most one endpoint per node, whose DuckDB reads all that node's files in one statement (`distributedCompleteSmallAnswerEndpointsPerNode`, `FLIGHT_DISTRIBUTED_COMPLETE_SMALL_ANSWER_ENDPOINTS_PER_NODE`, default 1; 0 = `endpointsPerServer` as for every other query; item 55 (a)). The plans of a merge reuse the live servers and loads read from the cluster maps for 250 ms, adding the load this node planned since (`distributedCompleteClusterSnapshotMillis`, `FLIGHT_DISTRIBUTED_COMPLETE_CLUSTER_SNAPSHOT_MILLIS`; 0 reads them for every plan; item 55 (a)); a node that stopped within that time is planned and failed over as one that stops right after planning. The plans of a merge write no load reservations or added load to the cluster maps and release nothing after the merge; their load counts only in this node's snapshot, so the other nodes' plans do not see it (`distributedCompleteMergeLoadTracking`, `FLIGHT_DISTRIBUTED_COMPLETE_MERGE_LOAD_TRACKING`, default false since 2026-11-18; true writes them as client plans do; item 55 (a)). Node-to-node calls are admitted only from the addresses of live members, read from the cluster maps; `distributedCompleteMemberCheckMillis` (`FLIGHT_DISTRIBUTED_COMPLETE_MEMBER_CHECK_MILLIS`, default 250 since 2026-11-18; 0 = every call) remembers an admitted address for that many milliseconds (refused addresses are checked on every call, the signed identity header on every call regardless). Probation merges run without room until they have read more than 16 MiB of part answers (at most eight such
merges per stream, at least 32, at once; more wait as usual). After `distributedCompleteAdmissionWaitMillis` (default 300000)
it is refused with `RESOURCE_EXHAUSTED`, which a client may retry. Any Arrow memory shortage is reported as
`RESOURCE_EXHAUSTED`.

With `distributedComplete=false`, `distributedAggregateMinBytes` (`FLIGHT_DISTRIBUTED_AGGREGATE_MIN_BYTES`, added
2026-11-17, item 55; DuckDB units such as `8GiB` or bytes, default 0 = off) merges the complete answer of an aggregate
(with or without GROUP BY, also `avg`) whose table's files, after footer pruning, add up to at least this size from
endpoint answers computed on the nodes, exactly as `distributedComplete` does; every other query (no aggregate, smaller
files, joins, catalog tables) is computed on the node that received it as before. Set it on every node: it turns on the
same node-to-node calls (and the same ticket-secret warning) as `distributedComplete`, whose other settings apply to the
merged aggregates. Start line `distributedAggregateMinBytes=... MiB`; debug line `distributedAggregate=local reason=...`.

`fileInventoryRefreshSeconds` (`FLIGHT_FILE_INVENTORY_REFRESH_SECONDS`, default 30, 0 = only at start; added 2026-11-15)
is how often a node lists its data directory again and publishes its Parquet file inventory to the cluster when it
changed. Plans on local, unshared data directories take their files from these inventories, so a file written on a
node after its start is now planned (it was left out until the node restarted) and a removed one no longer is. On
shared storage the plan's files always come from the store's listing; the inventory gives the reading node. Write
files aside and rename them into place, so a listing never sees half a file. A stopped node's inventory stays
published, so its files fail plans instead of leaving answers.

`shutdownDrainSeconds` (`FLIGHT_SHUTDOWN_DRAIN_SECONDS`, default 20, was 0 before 2026-10-29) drains a node that is stopped (SIGTERM,
`docker stop`, a rolling restart): it first leaves the cluster's pool (other nodes stop planning on it), then answers
new queries with `UNAVAILABLE 'The server is stopping; retry the query'` (clients retry on another node,
partial-mode clients read the endpoint's next location; DoGet calls of queries already planned on it still run)
and waits up to that many seconds for its running calls; only then it shuts the Flight server down and closes
DuckDB, its cluster member and Hadoop's FileSystems (the stop runs as a Hadoop shutdown hook ahead of Hadoop's own
`FileSystem` close); a node without running answers stops at once. With 0 the node stops at once and the answers it is still
sending fail with `INTERNAL` (an HTTP/2 stream reset), which clients do not retry. Keep it below the stop timeout of
the service manager: Kubernetes' grace period is 30 s; `docker stop` waits only 10 s by default, so use `docker stop
-t 25` (or more), or `--stop-timeout` on the container.

Successful `stopAsync()` completion follows actual owned Flight-worker return and once-only dependent
cleanup attempts. Exceptional completion reports failure and does not prove quiescence or closed resources. `stop()` waits at most `shutdownDrainSeconds + 30` seconds (the existing hook budget);
a pending call retains dependencies and an owner coordinator finishes cleanup after late workers return.
An interrupted or timed-out caller does not cancel that shared cleanup. The coordinator is non-daemon
for manual shutdown; JVM/process shutdown deadlines can still prevent eventual Java cleanup. This is
a Flight-scope guarantee: detached shared/copy/inventory I/O and partially acquired lazy Dagger resources
retain their existing lifecycle limitations. A stopped instance cannot be restarted.

`flightZeroCopyWrites` (`FLIGHT_ZERO_COPY_WRITES`, default false) lets gRPC send the buffers of DuckDB
result batches as they are instead of copying each batch into its own buffers first (DuckDB exports every
batch into new buffers, which gRPC keeps until it has written them; other streams - metadata, SqlInfo -
always copy). It saves one copy of every byte sent; a batch waiting for its client then stays in DuckDB's
native memory instead of Netty's direct buffers, still bounded by the outbound budget above.

`streamTimingLog` (`arrowflight.log.streamTiming`, `STREAM_TIMING_LOG`, default false) writes one INFO line per
finished DuckDB result stream, so the slow endpoints of a query can be placed on a timeline:
`qid=... node=... streamTiming startMs=<epoch ms> executeMs= firstBatchMs= totalMs= duckMs= sendMs= backpressureMs=
rows= batches= sql='<first 80 characters>'` (`executeMs` = gate wait, execute and Arrow export; `firstBatchMs` -1
without rows; declared secret values redacted). Off by default, as it adds a line per query.

Query-result dictionaries are preserved by default. The stock Arrow Flight SQL JDBC19 driver reads
physical dictionary indices instead of ENUM labels, including labels inside lists. An explicit
`x-flight-dictionary-mode: decoded` call header requests ordinary value vectors and matching statement,
prepared and plain-descriptor metadata. JDBC forwards the same URL property, for example
`jdbc:arrow-flight-sql://localhost:32010?useEncryption=false&x-flight-dictionary-mode=decoded`.
Set it consistently for all calls and deploy this support on every endpoint node. Missing headers and
`encoded` preserve the existing representation; unknown or multiple values are refused. Actual decoded
dictionary streams use additional per-batch Arrow value buffers and ordinary IPC copies even when zero-copy
writes are configured. Plain streams keep their existing path. Producer buffer counters retain their
existing meaning; they do not measure post-decoder buffers or network bytes. Parameter upload schemas and internal dictionary merge restrictions are unchanged;
this option does not implement additional JDBC accessors for every Arrow complex type. The unmodified
JDBC19 test client is staged separately and runs in bounded child JVMs, outside the server and parent test
classpaths.

Result streams can be sent with Arrow IPC body compression (Zstandard or LZ4 frames) for slow links. It is
off unless asked: a client sends the call header `arrow-compression: zstd` or `lz4` (or `none`) on its DoGet
calls, and must be able to decode compressed batches (pyarrow, ADBC C++/Go - both checked in CI by
`CompressionClientsIntegrationTest`; Java Flight with
`arrow-compression` and `zstd-jni` for zstd, and for lz4 our `arrow-flight-codec-lz4` jar with lz4-java (or
Arrow's own `commons-compress` codec, which decodes at a few MB/s to ~180 MB/s) on its class path; the stock Flight
SQL JDBC driver cannot). `flightCompression=zstd` (or `lz4`) makes it the default for calls without the
header, which breaks clients without the codec. `flightCompressionLevel` (default 1) is the Zstandard level;
LZ4 has no level and costs less CPU per byte for a lower ratio. The release asset
`arrow-flight-codec-lz4-<version>.jar` (module `flight-codec-lz4`) is the server's LZ4 codec as an Arrow codec
factory (service provider): a Java client puts it and `lz4-java` (`at.yawk.lz4:lz4-java` or `org.lz4:lz4-java`)
on its class path *before* `arrow-compression`, because Arrow takes the first factory per codec in class path
order; it then decodes LZ4 at ~2 GB/s per thread (`Lz4DecodePerfTest`). The server compresses LZ4 with lz4-java from
the runtime libs set (`libs/`); without it `lz4` is refused. Batches with fewer than
`flightCompressionMinBytes` body bytes (default 65536) go plain, and a stream whose first 4 compressed batches
do not shrink by a tenth sends the rest plain. The buffers (columns) of a large batch are compressed side by side
by the stream's thread and up to `flightCompressionThreads` - 1 helper threads shared by all streams (default 0 =
one thread per core, at most 8; 1 = the stream's thread only); the bytes sent are the same either way. Any other header value is refused with INVALID_ARGUMENT. Counters
`arrowflight_flight_compressed_batches_total`, `arrowflight_flight_compression_{input,output}_bytes_total`,
`_plain_batches_total` and `_given_up_streams_total` are on `/metrics`.

Instead of the header, a Flight SQL client can set the session option `arrow-compression` (`none`, `zstd`,
`lz4`; an empty value unsets it) with SetSessionOptions: the server answers with the cookie
`arrow_flight_session_id`, and the session's DoGet calls that carry the cookie and no header get that codec
(header, then session option, then `flightCompression`). Other option names are answered INVALID_NAME, bad
values INVALID_VALUE (the old value stays); GetSessionOptions and CloseSession work as in the specification.
Sessions live on the node that created them: a cookie a node does not know (another node of the cluster, a
restart, an expired or closed session, another user's session) is ignored instead of failing the call, so
those reads use the header or the server default. A session unused for `flightSessionIdleSeconds` (default
3600) is dropped, and a node keeps at most `flightSessionMax` (default 10000), dropping the least recently
used. Before, the three session actions were UNIMPLEMENTED.

### Complete and partial answers

- **complete** (default): the node that receives a query runs the whole SQL in DuckDB over views
  of all tables and returns one endpoint with the complete answer. Any single read-only query
  DuckDB accepts works: subqueries, `WITH`, `UNION`, window functions, any aggregate. A table can
  be named without its schema when no other schema has a table of that name, or when
  `defaultSchema` (`FLIGHT_DEFAULT_SCHEMA`, default unset) names one of the schemas that have it;
  otherwise such a name is refused `INVALID_ARGUMENT: Table orders exists in schemas orders, tpch:
  qualify it ...` (never "does not exist"). A client can also name the schema of such names per
  session or per call: Flight SQL session option `schema`, or call header `schema` (JDBC URL
  property `schema=tpch`); it goes before `defaultSchema`. This is what stock
  JDBC/ODBC/ADBC drivers and BI tools need on a cluster. It needs storage every node can read
  (HDFS, S3); a cluster on local disks refuses it. A local data directory that every node mounts
  (NFS and the like, the same files at the same path) can be declared shared with `dataDirShared=true`
  (`FLIGHT_DATA_DIR_SHARED`, default false); a directory that differs between nodes would then give
  answers that miss files.
- **partial**: one endpoint per node with the part computed from that node's files; the client
  merges. `endpointsPerServer` (`FLIGHT_ENDPOINTS_PER_SERVER`, default 1) splits a node's files
  into up to that many endpoints of similar size, each with its own backup locations, so a client
  can read one node over several streams; queries that need every row in one place (OFFSET,
  HAVING, DISTINCT aggregates) and joins keep one endpoint. The Trino and Spark connectors ask for it with the header
  `x-flight-result-mode: partial`. A query whose select list has anything but columns and plain
  `count`/`sum`/`min`/`max` (`CAST(sum(x) AS ...)`, `avg(x)`, `x + 1`, an aggregate with `FILTER`
  or `OVER`), or that groups by an expression, gets the complete answer as one endpoint instead,
  since its parts could not be merged; a cluster on local disks refuses it.

Unsigned integer columns are shown and streamed as the next wider signed type in both modes
(uint64 as `decimal128(20,0)`) unless `widenUnsignedTypes=false`.

Only one statement per request is accepted in complete mode, checked by DuckDB's parser before
anything runs: `SELECT`, `WITH`, `VALUES`, `FROM`, `TABLE`, `DESCRIBE`, `SHOW`, `SUMMARIZE`. With
`duckDbLockdown=true` (default) DuckDB reads only the data directory and its spill directory,
installs and loads no extensions by itself, and its settings cannot be changed. A client cancel
interrupts the query in DuckDB.

### Table statistics action

A client's optimizer can ask for a table's statistics without planning a query (no ticket, no
node load) with the Flight action `arrowflight.table_statistics`, body JSON
`{"schema": "tpch", "table": "lineitem", "columns": ["l_orderkey"]}` (`columns` empty or missing =
all). The answer is one JSON result:
`{"rows": 6001215, "rowsExact": true, "bytes": 234567, "files": 4, "columns": {"l_orderkey":
{"min": 1.0, "max": 6000000.0, "nulls": 0, "bytes": 48000000, "ndv": null}}}`. Bounds are numbers
(decimals by value, dates as epoch days, timestamps as epoch seconds; strings and other types:
`null`); `nulls` is -1 when a footer lacks it; `ndv` is not estimated yet (always `null`). Tables
of the data directory are read from their Parquet footers (cached per file set); catalog tables
report only the row count and size of their current snapshot, and with delete files `rows` is an
upper bound (`rowsExact: false`). Access is checked like `SELECT * FROM schema.table`. A cluster
that keeps its files on local disks refuses it (`UNIMPLEMENTED`) when several nodes are live;
an unknown table is `NOT_FOUND`. Same action name and request as upstream da6a357.

### Cancelling a plan

A client that will not read (all of) a plan's endpoints should send Flight's `CancelFlightInfo`
action (Flight SQL's older `CancelQuery` maps to it) with the `FlightInfo`: in a cluster, planning
reserves each endpoint's bytes as load on its node, and an endpoint that is never read keeps that
reservation for `flightLoadReservationSeconds` (`FLIGHT_LOAD_RESERVATION_SECONDS`, default 600 = 10
minutes), steering later plans away from the node. The cancel releases the
reservations of the plan's endpoints at once and answers `CANCELLED`; repeating it does nothing more.
Streams already running are not stopped (close them), and a ticket read after the cancel still
answers. A ticket the server did not sign is `INVALID_ARGUMENT`.

For clients that drop plans without cancelling, a shorter `flightLoadReservationSeconds` (e.g. 120)
frees the node sooner. The reservation also covers the stream while it runs, so an endpoint read for
longer than this stops counting as its node's load once the time has passed (it still answers in
full); set it above the time from planning to the end of your longest endpoint read. Set the same
value on every node: the node that plans an endpoint sets its reservation, a backup node that runs it
instead sets it again.

### Iceberg time travel

A query can read an earlier snapshot of an Iceberg catalog table (iceberg-hadoop, iceberg-rest, and
Iceberg tables registered in a Hive Metastore) with the clause Trino and Spark use, right after the table name:

```sql
SELECT * FROM ice.events FOR VERSION AS OF 8213491011553364004;          -- snapshot ID
SELECT * FROM ice.events FOR VERSION AS OF 'release-1';                  -- tag or branch
SELECT count(*) FROM ice.events
  FOR TIMESTAMP AS OF TIMESTAMP '2026-10-01 00:00:00 UTC' e;             -- latest commit at or before
```

The timestamp needs a time zone (`UTC`, `Z`, `+03:00`, `Europe/Vienna`; never the server's local
time) and picks the latest entry of the table's snapshot log committed at or before it. The
snapshot is read with its own data files, deletes and columns (the schema it was written with,
e.g. before a rename), and a query may read several snapshots of one table (`FROM t c JOIN t FOR
VERSION AS OF 1 o ON ...`). An unknown or expired snapshot ID, an unknown tag, or a time before
the first commit is an error (`INVALID_ARGUMENT`), never the current snapshot; a missing table is
`NOT_FOUND`. Tables of the data directory and Hive tables other than Iceberg refuse the clause. For an
Iceberg table of a Hive Metastore, a snapshot ID is looked up in the metadata file the catalog listed
(then in the metastore's current one), a tag, branch or time always in the metastore's current one. A snapshot whose files cannot be read one by one (deletion
vectors, renamed nested fields) is read by DuckDB's `iceberg_scan(..., snapshot_from_id => ...)`,
as the current snapshot of such a table is, and only when DuckDB reads it with the snapshot's own
columns (names and types, nested fields included); otherwise the clause is refused (log line
`views=icebergSnapshotRead` when this path is used). Access is checked like a read of the table itself. In partial
mode a query that reads one table and nothing else (no join, subquery, set operation or second
clause) is answered in parts like a query of the current snapshot: each endpoint reads files of
the earlier snapshot, with its columns and deletes; any other such query gets its complete answer
(one endpoint, logged as `answeredCompletely`). The
clause needs no header or ticket change.

---

## Features

| Feature | Status |
| :--- | :--- |
| `SELECT` with projection | Supported |
| `WHERE` filtering (server-side via DuckDB) | Supported |
| `COUNT`, `SUM`, `MIN`, `MAX` | Supported |
| `COUNT(DISTINCT col)` | Supported |
| `GROUP BY` | Supported (requires client-side merge) |
| `INNER JOIN` | Supported (DuckDB server-side + Spark fallback) |
| Cross-type join coercion (INT32/INT64, FLOAT/DOUBLE, BOOL/INT8) | Experimental |
| `ORDER BY` | Supported per endpoint: exact on one node, per-node order across several |
| `LIMIT` | Supported per endpoint: exact on one node, at most `LIMIT` rows from each node across several |
| `OFFSET` | Supported on one node; refused when several nodes serve the table |
| Prepared statements | Supported (what stock Flight SQL JDBC/ADBC drivers use); `?` parameters in complete mode |
| Access token (Bearer, or Basic with the token as password) | Supported, off by default |
| Subqueries, `WITH`, `UNION`, window functions | Supported in complete mode |
| Write (`INSERT` / `TRUNCATE`) | Experimental (Spark-side only) |
| Info commands (schemas, tables, types) | Supported |
| Distributed processing with data locality | Supported |

## Limitations

**Server-side (Flight SQL):**
- Partial mode: no subqueries; expressions only inside aggregates (other select expressions are
  answered completely by one node, see above).
  `ORDER BY`, `LIMIT` and `GROUP BY` are applied by every node to its own files; with more than
  one node the client merges: re-sort, re-limit, combine groups.
- Statement parameters (`?`) work in complete mode only, one set of values per execution.
- Complete mode: `EXPLAIN` and `PIVOT` are refused.

**Spark-side (DataSource V2 connector):**
- `ORDER BY` and `LIMIT` work — Spark applies them after reading from Flight.
- Write support (`INSERT`, `TRUNCATE`) is experimental, limited to Spark DataSource V2 writer path.

---

## Tech Stack

| Technology | Role |
| :--- | :--- |
| **Arrow Flight SQL** | Transport protocol and client API |
| **Apache Spark** | Client-side join execution, data generation |
| **jOOQ** | SQL parsing |
| **Hazelcast** | Distributed cache, node registry, coordination |
| **Hadoop FileSystem** | HDFS / S3 / local FS access |
| **DuckDB** | Parquet scanning, filtering, aggregation and server-side joins |

---

## Documentation

| Document | Description |
| :--- | :--- |
| **[Architecture — Query Execution](docs/architecture/sql-query-execution-flow.md)** | Full query lifecycle: parsing, endpoint routing, footer fast path and DuckDB execution |
| **[Architecture — Parquet Storage](docs/architecture/hadoop-parquet-storage.md)** | Storage model, Hadoop FS abstraction, block locality, file discovery |
| **[ADR](docs/adr/)** | Architecture Decision Records for distribution and benchmark strategy |
| **[User Guide — Build & Test](docs/user_guides/build-test-and-scripts.md)** | Build profiles, unit/integration/perf test commands and `run.sh` usage |
| **[BenchBase Spark — Linux](docs/user_guides/benchbase-spark-linux.ru.md)** | Russian guide for selected TPC-H queries and Flight-vs-Direct comparison runs |
