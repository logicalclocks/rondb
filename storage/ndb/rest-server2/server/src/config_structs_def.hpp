/*
 * Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

/*
 * NOTE:
 * -----
 * When updating the default setting of a config variable, ensure that you also
 * set the same default in init_defaults.go in the test_go directory.
 *
 * These class definitions for configuration are wrapped in macros so they can
 * be used for several things:
 * 1) Define the class
 * 2) Define the default constructor
 * 3) Define a function for validating an instance
 * 4) Define a JSON parser for the class
 * 5) Define a JSON printer for the class
 *
 * Macros used:
 * CLASS(Name, Contents) for class definition
 * CM(Datatype, Variablename, JSONKeyname, init expression, docstring) for data
 *     member included in parsing and printing
 * ALIAS(ActualVariableName, ActualJSONKeyname, AliasJSONKeyname) for aliases,
 *     e.g. for backward compatibility
 * PROBLEM(condition, message) for validation
 * CLASSDEFS(Contents) for all other class definition content
 * VECTOR(Datatype) to indicate that a vector of this datatype will be used
 *
 * These macros should be defined before and undefined after including this
 * file.
 *
 * In order to be able to define all classes without having to first declare
 * them, the class definitions are in depth-first, deepest-first order.
 * I.e., something like:
 *   define_class_including_dependencies(class) {
 *     for ( element : variables_in(class) ) {
 *       if ( not_declared(datatype(element)) ) {
 *         define_class_including_dependencies(datatype(element));
 *       }
 *     }
 *     define_one_class(class);
 *   }
 *   define_class_including_dependencies(AllConfigs);
 */
#include <ndb_types.h>
#include "common.h"
#include "rondb.h"

// todo Add docstring for all CM()

CLASS
(Internal,
 CM(Uint32, maxHttpReqSize, MaxHttpReqSize, 1024 * 1024,
    "The maximum HTTP body size for REST requests, in bytes. Must be at least"
    " 256. This is also installed as the HTTP server's client body limit"
    " (requests above it are refused with 413 before assembly), and it sizes"
    " the per-REST-thread JSON parse buffers, so NumThreads * MaxHttpReqSize"
    " bytes are reserved (not resident until used).")
 CM(Uint32, maxBlobTextValueBytes, MaxBlobTextValueBytes, 2 * 1024 * 1024,
    "Largest BLOB or TEXT value, in stored bytes, that a read returns. An"
    " operation that reads a larger value fails with HTTP 413 naming the"
    " column, without reading it; in a batch only that operation fails."
    " 0 = no limit (the response pool still bounds a value).")
 CM(Uint32, maxRespSize, MaxRespSize, 64 * 1024 * 1024,
    "The maximum HTTP response body size RDRS will build, in bytes;"
    " 0 = unlimited. Currently enforced on the /ronsql endpoint, whose"
    " responses can grow with the query's result set; a capped query fails"
    " with a clear error instead of exhausting server memory.")
 CM(Uint32, schemaCacheTTLSecs, SchemaCacheTTLSecs, 10,
    "Seconds before a cached per-table index list (the RonSQL schema"
    " cache) is refreshed from the NDB dictionary. The refresh is what"
    " makes newly CREATED indexes visible to a warm RDRS: index creation"
    " does not bump the base table's schema version, so version checks"
    " alone never detect them (drops self-heal via schema errors)."
    " 0 = never expire (refresh only on schema-version change or"
    " schema-error invalidation).")
 CM(Uint32, scanRespBufferSize, ScanRespBufferSize, 256 * 1024,
    "Initial buffer reservation for scan response JSON, in bytes. The buffer"
    " will grow automatically if the response exceeds this size.")
 CM(bool, scanTimingEnabled, ScanTimingEnabled, false,
    "Enable scan timing metrics collection. When enabled, records per-scan"
    " timing breakdown and maintains a slow scan buffer for diagnostics.")
 CM(Uint32, slowScanThresholdUs, SlowScanThresholdUs, 10000,
    "Threshold in microseconds for recording slow scans. Scans exceeding this"
    " threshold are recorded in the slow scan buffer. Default is 10000 (10ms).")
 CM(Uint32, slowScanBufferSize, SlowScanBufferSize, 1000,
    "Maximum number of slow scan entries to keep in the circular buffer.")
 CM(Uint32, preAllocatedBuffers, PreAllocatedBuffers, 128,
    "Buffers of each kind (request and response) mapped at startup and kept"
    " when the pool shrinks after an idle period.")
 CM(bool, disableTransparentHugePages, DisableTransparentHugePages, true,
    "Opt rdrs2 out of transparent huge pages (prctl PR_SET_THP_DISABLE)."
    " On nodes with THP set to always, khugepaged collapses rdrs2's sparse"
    " memory into resident 2 MiB pages until an idle pod reaches its memory"
    " limit. The opt-out is made at startup, before the configuration is"
    " read; false undoes it once the configuration is read.")
 CM(Uint32, maxBuffers, MaxBuffers, 0,
    "Cap on the buffers of each kind the pool may hold. 0 derives the cap"
    " from BufferPoolSharePercent and the memory limit the process runs"
    " under (cgroup v2 memory.max, cgroup v1 memory.limit_in_bytes, else"
    " physical RAM). A request that needs a buffer past the cap is answered"
    " with HTTP 503.")
 CM(Uint32, bufferPoolSharePercent, BufferPoolSharePercent, 50,
    "Share of the memory limit the two buffer pools, together with the JSON"
    " responses written from them, may grow to when MaxBuffers is 0; it"
    " sets the cap, nothing is reserved. Each buffer pair is charged 7/3 of"
    " its size for its response. The rest is left for the parse buffers, the"
    " NDB API, the process itself and response bodies already handed to the"
    " HTTP server (not counted), so limits below 2 GiB leave too little room"
    " and are warned about at startup. 2 GiB suits typical traffic;"
    " workloads that read large batches of wide rows or many feature groups"
    " need more, or concurrent requests get HTTP 503 while a batch holds"
    " the pool.")
 CM(Uint32, bufferShrinkAfterS, BufferShrinkAfterS, 300,
    "Seconds a pool must have been idle (free buffers above"
    " PreAllocatedBuffers unused) before the surplus is unmapped. 0 disables"
    " shrinking. Five minutes by default, so a pool that serves bursts a few"
    " minutes apart keeps its buffers instead of remapping them each time.")
 CM(Uint32, startReserveOverride, StartReserveOverride, 0,
    "Testing knob. Overrides the computed start reserve, the free space a"
    " buffer must have before a new response or operation request may start"
    " in it. 0 = computed, otherwise at least the 36-byte response header."
    " Lowering it only causes responses to be rewritten in a fresh buffer;"
    " it cannot make a result wrong. Raising it above the"
    " buffer size gives every operation its own buffer and can exhaust the"
    " pool (HTTP 503).")
 CM(Uint32, maxOperationsPerBatchRequest, MaxOperationsPerBatchRequest, 4096,
    "Maximum number of operations in one batch request: operations of a"
    " batch pk-read, pk-write or pk-delete, entries of a batch feature store"
    " request (each entry reads every feature group of the feature view). A"
    " larger batch is rejected with HTTP 413 while it is parsed, before any"
    " buffer is taken. 4096 is the batch size the Go REST server accepted."
    " MaxHttpReqSize also bounds a batch: at its 1 MiB default, about 4000"
    " batch pk-read operations of 250 bytes fit in one body. Batches are"
    " packed into the shared buffer pool, so the cap does not bound memory;"
    " the pool does. A batch of wide rows can take most of the pool on its"
    " own and leave concurrent requests with HTTP 503: for workloads that"
    " read large batches, raise the memory limit beyond 2 GiB.")
 CM(Uint32, maxOperationsPerNdbExecute, MaxOperationsPerNdbExecute, 256,
    "Most operations of a batch request in flight to NDB at a time. With"
    " one transaction per operation (UseSingleTransaction false, the"
    " default), more are sent each time half of them have completed. With"
    " one transaction per batch, the operations sent in one execute round"
    " (up to 50 more in the last round). Not a cap on the batch request;"
    " see MaxOperationsPerBatchRequest.")
 CM(Uint32, maxBytesPerNdbExecute, MaxBytesPerNdbExecute, 1048576,
    "Most bytes of rows a batch request has in flight to NDB at a time,"
    " next to MaxOperationsPerNdbExecute: fewer reads are sent at once when"
    " rows are large, so that a batch cannot fill the data nodes' send"
    " buffers towards this server (8 MB by default, shared by every"
    " request). A read is charged the declared maximum of the columns it"
    " reads until rows of its feature group (or table) have been read, then"
    " their actual size plus a quarter. At least one read is always in"
    " flight. Also bounds the rounds of a batch read in one transaction.")
 CM(Uint32, operationIdMaxSize, OperationIDMaxSize, 256,
    "Maximum length of operation ID strings.")
 CM(Uint32, featureStoreScanDefaultLimit, FeatureStoreScanDefaultLimit, 1000,
    "Number of feature vectors a feature_store_scan request returns when the"
    " request omits the limit field.")
 CM(Uint32, featureStoreScanMaxLimit, FeatureStoreScanMaxLimit, 10000,
    "Upper bound on the limit field of a feature_store_scan request and on"
    " the number of primary-key branches of its fast path. Larger requests"
    " are rejected with 400.")
 CM(Uint32, featureStoreScanBatchSize, FeatureStoreScanBatchSize, 256,
    "Number of root feature-group rows per pk_batch_read round-trip when a"
    " feature_store_scan request fans out to the joined feature groups.")
 CM(std::string, featureStoreScanTableScanPolicy,
    FeatureStoreScanTableScanPolicy, "reject",
    "Whether a feature_store_scan request may scan the whole online table of"
    " the root feature group (a request without an index whose filters are"
    " not primary-key equalities, or an index range with no bounds)."
    " reject = never, such requests get 400 (the default);"
    " request = only when the request sets options.allowTableScan to true;"
    " allow = always. Case-insensitive.")
 //todo warn (preallocatedbuffers == 0, "preAllocatedBuffers should be > 0")
 PROBLEM(maxHttpReqSize < 256, "MaxHttpReqSize should be >= 256")
 PROBLEM(maxRespSize != 0 && maxRespSize < 65536,
         "MaxRespSize should be 0 (unlimited) or >= 65536")
 PROBLEM(maxOperationsPerBatchRequest == 0,
         "MaxOperationsPerBatchRequest must be > 0")
 PROBLEM(bufferPoolSharePercent < 1 || bufferPoolSharePercent > 90,
         "BufferPoolSharePercent must be between 1 and 90")
 PROBLEM(maxBuffers != 0 && maxBuffers < preAllocatedBuffers,
         "MaxBuffers must be >= PreAllocatedBuffers")
 PROBLEM(maxBuffers != 0 && maxBuffers < 2,
         "MaxBuffers must allow at least two buffers")
 PROBLEM(operationIdMaxSize > MAX_OPERATION_ID_RESERVE,
         "OperationIDMaxSize must be <= 4096")
 /* A response view starts with an unchecked header write; below that size
  * the remaining-capacity arithmetic would underflow. */
 PROBLEM(startReserveOverride != 0 &&
         startReserveOverride < PK_RESP_HEADER_END,
         "StartReserveOverride must be 0 or >= 36")
 PROBLEM(scanRespBufferSize < 1024, "ScanRespBufferSize should be >= 1024")
 PROBLEM(maxOperationsPerNdbExecute > 512,
         "MaxOperationsPerNdbExecute should be <= 512")
 PROBLEM(maxOperationsPerNdbExecute < 50,
         "MaxOperationsPerNdbExecute should be >= 50")
 PROBLEM(maxBytesPerNdbExecute < 65536,
         "MaxBytesPerNdbExecute should be >= 65536")
 PROBLEM(maxBytesPerNdbExecute > 67108864,
         "MaxBytesPerNdbExecute should be <= 67108864")
 PROBLEM(featureStoreScanDefaultLimit < 1,
         "FeatureStoreScanDefaultLimit should be >= 1")
 PROBLEM(featureStoreScanMaxLimit < featureStoreScanDefaultLimit,
         "FeatureStoreScanMaxLimit should be >= FeatureStoreScanDefaultLimit")
 PROBLEM(featureStoreScanBatchSize < 1,
         "FeatureStoreScanBatchSize should be >= 1")
 PROBLEM(!Internal::parseTableScanPolicy(featureStoreScanTableScanPolicy, nullptr),
         "FeatureStoreScanTableScanPolicy should be reject, request or allow")

 CLASSDEFS
 (
  enum class TableScanPolicy { REJECT, REQUEST, ALLOW };
  static bool parseTableScanPolicy(const std::string &spec, TableScanPolicy *out);

  TableScanPolicy tableScanPolicy() const;
 )
)

CLASS
(REST,
 CM(bool, enable, Enable, true, "Whether to enable the REST server.")
 CM(bool, useCompression, UseCompression, true, "Whether to send response gzip compressed")
 CM(std::string, serverIP, ServerIP, "0.0.0.0", "The IP address to listen on.")
 CM(Uint16, serverPort, ServerPort, 4406, "TCP port to listen on.")
 CM(unsigned, numThreads, NumThreads, 64,
    "Number of threads handling REST requests.")
 CM(bool, healthRequiresAuth, HealthRequiresAuth, false,
    "Set to true to require authentication for the health endpoint on the"
    " main port (ServerPort). The probe port (ProbePort) never"
    " authenticates, so this setting is rejected at startup unless"
    " ProbeEnable is false; see ProbeEnable.")
 ALIAS(healthRequiresAuth, HealthRequiresAuth, HealthRequiresAPIKey)
 CM(bool, pingRequiresAuth, PingRequiresAuth, false,
    "Set to true to require authentication for the ping endpoint on the"
    " main port (ServerPort). The probe port (ProbePort) never"
    " authenticates, so this setting is rejected at startup unless"
    " ProbeEnable is false; see ProbeEnable.")
 ALIAS(pingRequiresAuth, PingRequiresAuth, PingRequiresAPIKey)
 CM(bool, useSingleTransaction, UseSingleTransaction, false,
    "Whether a batch runs in one transaction, for feature store requests and"
    " for batch requests without the field useSingleTransaction. true runs"
    " the operations in one transaction, in the order of the request; an"
    " insert of a row that exists rolls back all of them. false"
    " (the default) gives every operation its own transaction: they are"
    " independent of each other and have no order, also when two of them"
    " write the same row. The reads of a batch are then coordinated by the"
    " data nodes that own them instead of one transaction coordinator; that"
    " makes large batches faster. A batch with BLOB or TEXT columns always"
    " uses one transaction.")
 CM(unsigned, maxKeepaliveRequests, MaxKeepaliveRequests, 0,
    "Maximum number of requests served over one keep-alive connection on"
    " the main port before the server closes it; 0 (the default) disables"
    " the limit. A Kubernetes Service balances per TCP connection, not per"
    " request, so long-lived pooled connections stick to whichever pod they"
    " first landed on - after a fleet restart the first-ready pod keeps"
    " most of the load forever. With a limit, every close forces the client"
    " to reconnect and be re-balanced, and the busiest pod sheds"
    " connections fastest, so skew levels out on its own. Does not apply to"
    " the probe port.")
 CM(unsigned, idleConnectionTimeoutS, IdleConnectionTimeoutS, 0,
    "Seconds a keep-alive connection on the main port may sit idle before"
    " the server closes it; 0 (the default) keeps the built-in 60 second"
    " timeout. Complements MaxKeepaliveRequests for clients that hold"
    " connections open but send rarely. Does not apply to the probe port.")
 CM(bool, probeEnable, ProbeEnable, true,
    "Whether to serve ping and health on a dedicated probe port. The probe"
    " port runs on its own thread so it keeps answering while every request"
    " thread is busy or blocked, which is what Kubernetes probes need. The"
    " auth contract: the probe port is ALWAYS unauthenticated - API-key"
    " validation reads RonDB and can stall for tens of seconds - while the"
    " main port (ServerPort) endpoints honour PingRequiresAuth and"
    " HealthRequiresAuth. Combining ProbeEnable with either of those flags"
    " (with UseHopsworksAPIKeys) is therefore rejected at startup: if"
    " authenticated ping or health is required, set this to false and use"
    " the main port, accepting that its endpoints share the request"
    " threads. Ping on the probe port answers 503 until the main port"
    " accepts connections and 200 forever after, so a Kubernetes startup"
    " probe can use it with main-port semantics.")
 CM(Uint16, probePort, ProbePort, 4407,
    "TCP port of the dedicated probe listener (see ProbeEnable). Serves only"
    " GET/HEAD of the ping and health endpoints, always without"
    " authentication. TLS mirrors the main REST listener, except a client"
    " certificate is never required.")
 CM(std::string, uploadPath, UploadPath, "",
    "Directory for the HTTP server's temporary request-body files: at"
    " startup it creates 256 subdirectories under <UploadPath>/tmp and any"
    " request body larger than the in-memory limit is buffered in a file"
    " there. Empty (the default) keeps the built-in location, ./uploads"
    " relative to the working directory. Set this to a writable directory"
    " when the working directory is not writable, otherwise startup logs"
    " 256 'Permission denied' errors and oversized request bodies are"
    " silently read as empty.")
 PROBLEM(enable && serverIP.empty(), "REST server IP cannot be empty")
 PROBLEM(serverPort == 0, "REST server port cannot be zero")
 PROBLEM(enable && probeEnable && probePort == 0,
         "REST probe port cannot be zero when ProbeEnable is set")
 PROBLEM(enable && probeEnable && probePort == serverPort,
         "REST probe port must differ from the REST server port")
 PROBLEM(numThreads < RDRS_MIN_NUM_THREADS,
         "Number of REST threads cannot be less than "
         MACRO_TO_STRING_CONSTANT(RDRS_MIN_NUM_THREADS))
 PROBLEM(numThreads > 991, "Number of REST threads too high")
)

CLASS
(RonSQLConfig,
 CM(unsigned, numThreads, NumThreads, 16,
    "Number of RonSQL worker threads. A /ronsql request is parsed and"
    " authorized on the REST thread that received it and then executed by"
    " one of these workers, each with its own NDB object, so a long"
    " statement does not stall the other connections of that REST thread."
    " It is also the number of RonSQL statements this server executes at"
    " once. 0 executes the statements on the REST threads (no pool).")
 CM(unsigned, maxQueuedRequests, MaxQueuedRequests, 1024,
    "Maximum number of /ronsql requests waiting for a RonSQL worker. A"
    " request arriving when the queue is full fails at once with 503 and"
    " error class 'resource' (temporary; retry later).")
 CM(bool, dynamicFirstMatch, DynamicFirstMatch, true,
    "Dynamic first match for a statement without the DYN_FIRST_MATCH"
    " hint. A NOT EXISTS joined to its inner table, when the inner table"
    " is not partitioned by the join key, sends each batch of keys to one"
    " fragment first and to the other fragments only the keys it did not"
    " match: fewer index probes, one more round per batch. false sends"
    " every key to every fragment at once. DYN_FIRST_MATCH = 0 or 1"
    " decides for one statement.")
 CM(Uint32, defaultStatementTimeoutMs, DefaultStatementTimeoutMs, 600000,
    "The statement timeout of a RonSQL request without an"
    " X-RonSQL-Timeout-Ms header (or with 0), in milliseconds. It counts"
    " from when the server accepts the request, so time in the queue"
    " counts. A statement past it is answered with 504 and error class"
    " 'timeout', and stops at its next wait for the data nodes. Also the"
    " timeout of the statements of the MySQL protocol endpoint. A"
    " statement that runs longer than REST.IdleConnectionTimeoutS (60 s"
    " when 0) loses its connection before then.")
 CM(Uint32, maxStatementTimeoutMs, MaxStatementTimeoutMs, 600000,
    "The largest statement timeout an X-RonSQL-Timeout-Ms request header"
    " may ask for, in milliseconds. A request asking for more is answered"
    " with 400 and error class 'limit'.")
 PROBLEM(numThreads > 991, "Number of RonSQL threads too high")
 PROBLEM(numThreads > 0 && maxQueuedRequests == 0,
         "RonSQL.MaxQueuedRequests must be at least 1 when"
         " RonSQL.NumThreads is not 0")
 PROBLEM(maxStatementTimeoutMs == 0,
         "RonSQL.MaxStatementTimeoutMs cannot be 0: every RonSQL statement"
         " has a timeout")
 PROBLEM(defaultStatementTimeoutMs == 0,
         "RonSQL.DefaultStatementTimeoutMs cannot be 0: every RonSQL"
         " statement has a timeout")
 PROBLEM(defaultStatementTimeoutMs > maxStatementTimeoutMs,
         "RonSQL.DefaultStatementTimeoutMs cannot be above"
         " RonSQL.MaxStatementTimeoutMs")
)

CLASS
(RondisDatabaseConfig,
 CM(int, index, Index, -1, // Set the default to an illegal value as a hack to
                           // make this field mandatory.
    "The name of the database, in the form of an integer. The first database is"
    " named 0.")
 CM(bool, fastHcount, FastHCOUNT, false, "Whether to optimize for HCOUNT")
 CM(bool, optimizeSmallValues, OptimizeSmallValues, true,
    "Whether to optimize for small values")
 CM(std::string, mode, Mode, "RONDB",
    "Database mode."
    " COMPATIBLE = todo add description."
    " CLUSTER = todo add description."
    " RONDB = todo add description."
    )
 CM(bool, dirtyIncrDecr, DirtyINCRDECR, false,
    "Whether to use dirty write for INCR and DECR")
 PROBLEM(mode != "COMPATIBLE" && mode != "CLUSTER" && mode != "RONDB",
         "Invalid rondis database mode")
 CLASSDEFS
 (
  RondisDatabaseConfig(int index)
  : index(index),
    fastHcount(false),
    mode("RONDB")
  {}
 )
)

VECTOR(RondisDatabaseConfig)

#define TO_STRING_CONSTANT(x) TO_STRING_CONSTANT_(x)
#define TO_STRING_CONSTANT_(x) #x

CLASS
(RondisConfig,
 CM(bool, enable, Enable, false, "Whether to enable the Rondis server.")
 CM(std::string, serverIP, ServerIP, "0.0.0.0", "The IP address to listen on.")
 CM(Uint16, serverPort, ServerPort, 6379, "TCP port to listen on.")
 CM(unsigned, numThreads, NumThreads, 16, "Number of rondis threads.")
 CM(unsigned, numDatabases, NumDatabases, 1, "Number of rondis databases.")
 CM(std::vector<RondisDatabaseConfig>, databases, Databases,
    {RondisDatabaseConfig(0)},
    "Database-specific configuration.")
 CM(bool, createTables, CreateTables, true,
    "Whether to create Rondis databases and tables on startup if they don't exist.")
 CM(bool, requireTablesOnStartup, RequireTablesOnStartup, true,
    "Whether to require Rondis tables to exist on startup. Set to false for MTR tests "
    "where tables are created by the test itself.")
 CM(std::string, mysqlHost, MySQLHost, "localhost",
    "The MySQL server host for creating Rondis tables.")
 CM(Uint16, mysqlPort, MySQLPort, 3306,
    "The MySQL server port for creating Rondis tables.")
 CM(std::string, mysqlUser, MySQLUser, "root",
    "The MySQL user for creating Rondis tables.")
 CM(std::string, mysqlPassword, MySQLPassword, "",
    "The MySQL password for creating Rondis tables.")
 PROBLEM(serverIP.empty(), "Rondis server IP cannot be empty")
 PROBLEM(serverPort == 0, "Rondis server port cannot be zero.")
 PROBLEM(numThreads == 0, "Number of rondis threads cannot be zero.")
 PROBLEM(numThreads < RONDIS_MAX_CONNECTIONS,
         "Number of worker threads must be at least "
         TO_STRING_CONSTANT(RONDIS_MAX_CONNECTIONS))
 PROBLEM(numThreads > 991, "Number of rondis threads too high")
 PROBLEM(numDatabases == 0, "Number of rondis databases cannot be zero.")
 PROBLEM(numDatabases > MAX_NUM_DATABASES,
         "Number of rondis databases too high")
 PROBLEM(databases.size() != numDatabases,
         "Rondis.NumDatabases must match the length of Rondis.Databases")
 PROBLEM(value.hasIndexProblem(),
         "The indexes in rondis database configurations must start at 0 and"
         " increment by 1")
 CLASSDEFS
 (
  bool hasIndexProblem() {
   for (int i = 0; (long unsigned)i < databases.size(); i++) {
    if (databases[i].index != i) {
     return true;
    }
   }
   return false;
  }
 )
)

CLASS
(GRPC,
 CM(bool, enable, Enable, false, "Whether to enable the gRPC server.")
 CM(std::string, serverIP, ServerIP, "0.0.0.0", "The IP address to listen on.")
 CM(Uint16, serverPort, ServerPort, 5406, "TCP port to listen on.")
 PROBLEM(enable, "gRPC not supported")
)

CLASS
(Mgmd,
 CM(std::string, IP, IP, "localhost", "The IP address for an ndb_mgmd server.")
 CM(Uint16, port, Port, 1186 , "The TCP port for an ndb_mgmd server.")
 PROBLEM(IP.empty(), "the Management server IP cannot be empty")
 PROBLEM(port == 0, "the Management server port cannot be zero")
)

VECTOR(Mgmd)

VECTOR(Uint32)

CLASS
(RonDB,
 CM(std::vector<Mgmd>, Mgmds, Mgmds, {Mgmd()},
    "An array of ndb_mgmd servers in use by the cluster.")
 CM(Uint32, connectionPoolSize, ConnectionPoolSize, 1,
    "Number of RonDB cluster connections used to access data.")
 CM(std::vector<Uint32>, nodeIDs, NodeIDs, {},
    "An array of ConnectionPoolSize or zero length. Each element is a RonDB"
    " node ID, forcing the corresponding connection to be assigned to a"
    " specific node ID. If length is zero, node IDs are instead assigned by"
    " RonDB.")
 CM(Uint32, connectionRetries, ConnectionRetries, 5,
    "Connection retry attempts.")
 CM(Uint32, connectionRetryDelayInSec, ConnectionRetryDelayInSec, 5,
    "After a failed connection attempt, wait this number of seconds before"
    " trying again.")
 CM(std::string, tlsSearchPath, TLSSearchPath, "",
    "List of directories, separated by ':', with the TLS key and certificate of"
    " this server for its connections to the management server and the data"
    " nodes. Corresponds to --ndb-tls-search-path of the other NDB programs."
    " If empty, the connection to the management server never uses TLS.")
 CM(std::string, mgmTLS, MgmTLS, "relaxed",
    "Whether the connection to the management server has to use TLS."
    " relaxed = use TLS if both sides have a certificate;"
    " strict = fail without TLS. Corresponds to --ndb-mgm-tls. Needs"
    " TLSSearchPath.")
 CM(Uint32, opRetryOnTransientErrorsCount, OpRetryOnTransientErrorsCount, 3,
    "Transient error retry count.")
 CM(Uint32, opRetryInitialDelayInMS, OpRetryInitialDelayInMS, 500,
    "Transient error initial delay.")
 CM(Uint32, opRetryJitterInMS, OpRetryJitterInMS, 100, "")
 PROBLEM(Mgmds.empty(), "at least one Management server has to be defined")
 PROBLEM(Mgmds.size() > 1,
         "we do not support specifying more than one Management server yet")
 PROBLEM(connectionPoolSize < 1,
         ".RonDB.ConnectionPoolSize must be at least 1.")
 PROBLEM(connectionPoolSize > 8,
         "wrong connection pool size. Currently at most 8 RonDB connections for"
         " data are supported.")
 PROBLEM(mgmTLS != "relaxed" && mgmTLS != "strict",
         "MgmTLS has to be relaxed or strict")
 PROBLEM(mgmTLS == "strict" && tlsSearchPath.empty(),
         "MgmTLS strict needs a TLSSearchPath")
 PROBLEM(nodeIDs.size() != connectionPoolSize && nodeIDs.size() != 0,
         "wrong number of NodeIDs. The number of node ids must match the"
         " connection pool size or be 0 (in which case the node ids are"
         " selected by RonDB")
 CLASSDEFS
 (
  std::string generate_Mgmd_connect_string();
 )
)

CLASS
(RonDBMeta,
 CM(std::vector<Mgmd>, Mgmds, Mgmds, {Mgmd()},
    "An array of ndb_mgmd servers in use by the cluster.")
 CM(Uint32, connectionPoolSize, ConnectionPoolSize, 0,
    "Number of RonDB cluster connections used to access metadata. If set to 0,"
    " then the first RonDB cluster connection for data will be used for"
    " metadata as well.")
 CM(std::vector<Uint32>, nodeIDs, NodeIDs, {},
    "An array of ConnectionPoolSize or zero length. Each element is a RonDB"
    " node ID, forcing the corresponding connection to be assigned to a"
    " specific node ID. If length is zero, node IDs are instead assigned by"
    " RonDB.")
 CM(Uint32, connectionRetries, ConnectionRetries, 5,
    "Connection retry attempts.")
 CM(Uint32, connectionRetryDelayInSec, ConnectionRetryDelayInSec, 5,
    "After a failed connection attempt, wait this number of seconds before"
    " trying again.")
 CM(std::string, tlsSearchPath, TLSSearchPath, "",
    "List of directories, separated by ':', with the TLS key and certificate of"
    " this server for its connections to the management server and the data"
    " nodes. Corresponds to --ndb-tls-search-path of the other NDB programs."
    " If empty, the connection to the management server never uses TLS.")
 CM(std::string, mgmTLS, MgmTLS, "relaxed",
    "Whether the connection to the management server has to use TLS."
    " relaxed = use TLS if both sides have a certificate;"
    " strict = fail without TLS. Corresponds to --ndb-mgm-tls. Needs"
    " TLSSearchPath.")
 CM(Uint32, opRetryOnTransientErrorsCount, OpRetryOnTransientErrorsCount, 3,
    "Transient error retry count.")
 CM(Uint32, opRetryInitialDelayInMS, OpRetryInitialDelayInMS, 500,
    "Transient error initial delay.")
 CM(Uint32, opRetryJitterInMS, OpRetryJitterInMS, 100, "")
 PROBLEM(Mgmds.empty() && connectionPoolSize > 1,
         "Unless .RonDBMeta.ConnectionPoolSize is 0, at least one Management"
         " server has to be defined")
 PROBLEM(Mgmds.size() > 1,
         "we do not support specifying more than one Management server yet")
 PROBLEM(connectionPoolSize > 1,
         "wrong connection pool size. Currently only 0 or 1 RonDB connections"
         " for metadata are supported")
 PROBLEM(mgmTLS != "relaxed" && mgmTLS != "strict",
         "MgmTLS has to be relaxed or strict")
 PROBLEM(mgmTLS == "strict" && tlsSearchPath.empty(),
         "MgmTLS strict needs a TLSSearchPath")
 PROBLEM(nodeIDs.size() != connectionPoolSize && nodeIDs.size() != 0,
         "wrong number of NodeIDs. The number of node ids must match the"
         " connection pool size or be 0 (in which case the node ids are"
         " selected by RonDB")
 CLASSDEFS
 (
  std::string generate_Mgmd_connect_string();
 )
)

CLASS
(TestParameters,
 CM(std::string, clientCertFile, ClientCertFile, "",
    "Example client certificate used for testing")
 CM(std::string, clientKeyFile, ClientKeyFile, "",
    "Example client private key used for testing")
)

CLASS
(TLS,
 CM(bool, enableTLS, EnableTLS, false,
    "Whether to enable TLS for the REST server")
 CM(bool, requireClientCert, RequireClientCert, false,
    "Whether to require REST clients to provide a client certificate")
 ALIAS(requireClientCert, RequireClientCert, RequireAndVerifyClientCert)
 CM(std::string, certificateFile, CertificateFile, "",
    "Path to the server certificate file")
 CM(std::string, privateKeyFile, PrivateKeyFile, "",
    "Path to the private key corresponding to the server certificate")
 CM(std::string, rootCACertFile, RootCACertFile, "",
    "Path to the CA certificate used to sign the server certificate. Client"
    " certificates are verified against it when `RequireClientCert` is set")
 CM(TestParameters, testParameters, TestParameters, TestParameters(),
    "Parameters used for testing TLS. rdrs2 will not use these settings.")
 PROBLEM(enableTLS && (certificateFile.empty() ||
         privateKeyFile.empty()),
         "cannot enable TLS if `CertificateFile` or `PrivateKeyFile` is"
         " not set")
 PROBLEM(!enableTLS && requireClientCert,
         "cannot require client certificates if TLS is not enabled")
 PROBLEM(requireClientCert && rootCACertFile.empty(),
         "cannot require client certificates if `RootCACertFile` is not set")
)

CLASS
(APIKey,
 CM(bool, useHopsworksAPIKeys, UseHopsworksAPIKeys, true,
    "Whether to allow authentication via Hopsworks API keys")
 CM(Uint32, cacheRefreshIntervalMS, CacheRefreshIntervalMS, 180000, "")
 CM(Uint32, preloadThreads, PreloadThreads, 3,
    "Number of threads for parallel API key preloading at startup")
 PROBLEM(cacheRefreshIntervalMS <= 0,
         "cache refresh interval must be greater than 0")
 PROBLEM(preloadThreads <= 0,
         "preload threads must be greater than 0")
)

CLASS
(Security,
 CM(bool, insecureAllowAll, InsecureAllowAll, false,
    "WARNING, INSECURE! Authorize everyone to do everything, even"
    " without authentication")
 CM(TLS, tls, TLS, TLS(), "")
 CM(APIKey, apiKey, APIKey, APIKey(), "")
 PROBLEM(insecureAllowAll && apiKey.useHopsworksAPIKeys,
         "When .Security.InsecureAllowAll is set,"
         " .Security.APIKey.UseHopsworksAPIKeys must be turned off")
 PROBLEM(!insecureAllowAll && !apiKey.useHopsworksAPIKeys,
         "When all authentication methods are turned off,"
         " .Security.InsecureAllowAll must be set. (The only authentication"
         " method supported in this version is"
         " .Security.APIKey.UseHopsworksAPIKeys)")
)

CLASS
(FeatureStoreMetadataCache,
 CM(Uint32, preloadThreads, PreloadThreads, 3,
    "Number of threads for parallel feature view preloading at startup")
 PROBLEM(preloadThreads <= 0,
         "preload threads must be greater than 0")
)

CLASS
(FeatureStore,
 CM(FeatureStoreMetadataCache, featureStoreMetadataCache, FeatureStoreMetadataCache, FeatureStoreMetadataCache(), "")
 CM(unsigned, decodeThreads, DecodeThreads, 8,
    "Helper threads that decode the rows of one batch feature-vector"
    " or feature store scan request in parallel, to cut its latency (Avro"
    " decoding of complex features dominates large batches). The request thread always works"
    " too and helpers only join it, so a request is never slower than"
    " decoding serially. 8 gives most of the latency gain on 8 to 32"
    " cores; more helpers add little latency gain and, on a saturated"
    " server, cost throughput (16 or 32 on 32 cores: about 10 percent)."
    " 0 decodes every request on its own thread.")
 CM(bool, nativeAvroDecoder, NativeAvroDecoder, true,
    "Decode the Avro values of complex features (array, map, struct) with"
    " the native C++ decoder. A value it declines (malformed data, among"
    " others) is decoded by the Go layer when that gives the same JSON for"
    " the schema, and fails otherwise. false uses only the Go layer, as"
    " before the native decoder existed: Avro map features are then not"
    " supported, and a decimal inside a complex feature is returned as the"
    " base64 of its unscaled bytes.")
 PROBLEM(decodeThreads > 256, "Number of feature store decode threads too high")
)

CLASS
(TTLPurge,
 CM(bool, enable, Enable, true,
    "Whether this RDRS node runs the TTL purge worker. Purging can also be"
    " enabled/disabled at runtime via the /ttl-purge/config REST API; this"
    " setting provides the state at startup.")
 CM(std::string, activeWindow, ActiveWindow, "",
    "Daily TTL purge active window in UTC, formatted \"HH:MM-HH:MM\", e.g."
    " \"03:00-05:00\". The window may wrap past midnight (start > end)."
    " Purging only runs inside the window. Empty means no window: purging"
    " runs around the clock. A valid cluster-wide window in"
    " mysql.ttl_purge_ctrl (ctrl_id 2/3) takes precedence over this setting.")
 CM(bool, readRequiresAuth, ReadRequiresAuth, false,
    "Set to true to require an API key with the ADMIN scope, owned by a"
    " Hopsworks administrator, for the GET endpoints of /ttl-purge. They name"
    " the databases and tables of all projects. false (the default) answers"
    " them without a key, which the Hopsworks versions that read them without"
    " one need. PUT /ttl-purge/config always requires such a key when API keys"
    " are in use, whatever this setting is.")
 PROBLEM(value.hasActiveWindowProblem(),
         ".TTLPurge.ActiveWindow must be \"HH:MM-HH:MM\" (UTC, hours 00-23,"
         " minutes 00-59, start != end) or empty")
 CLASSDEFS
 (
  // Parse a "HH:MM-HH:MM" window spec into minutes since UTC midnight.
  // Returns false (outputs untouched) for an empty or malformed spec.
  static bool parseActiveWindow(const std::string &spec,
                                Int32 *start_min,
                                Int32 *end_min);
  bool hasActiveWindowProblem() const;
 )
)

CLASS
(LogConfig,
 CM(std::string, level, Level, "warn", "")
 CM(std::string, filePath, FilePath, "", "")
 CM(int, maxSizeMb, MaxSizeMb, 100, "")
 CM(int, maxBackups, MaxBackups, 10, "")
 CM(int, maxAge, MaxAge, 30, "")
 CM(bool, logQueries, LogQueries, false, "Not used.")
 // TODO implement validation
)

CLASS
(MySQLServer,
 CM(std::string, IP, IP, "localhost",
    "The IP or hostname for the MySQL server.")
 CM(Uint16, port, Port, 13001, "The TCP port for the MySQL server.")
 PROBLEM(IP.empty(), "the MySQL server IP cannot be empty")
 PROBLEM(port == 0, "the MySQL server port cannot be empty")
)

VECTOR(MySQLServer)

CLASS
(MySQL,
 CM(std::vector<MySQLServer>, servers, Servers, {MySQLServer()},
    "An array of objects, each describing one MySQL server in the cluster.")
 CM(std::string, user, User, "root",
    "The username to use for connecting to the MySQL servers.")
 CM(std::string, password, Password, "",
    "The password to use for connecting to the MySQL servers.")
 CLASSDEFS
 (
  std::string generate_mysqld_connect_string();
 )
 PROBLEM(servers.empty(), "at least one MySQL server has to be defined")
 PROBLEM(servers.size() > 1,
         "we do not support specifying more than one MySQL server yet")
 PROBLEM(user.empty(), "the MySQL user cannot be empty")
)

CLASS
(Testing,
 CM(MySQL, mySQL, MySQL, MySQL(),
    "An object describing the connection to a MySQL cluster used to store"
    " data.")
 CM(MySQL, mySQLMetadataCluster, MySQLMetadataCluster, MySQL(),
    "An object describing the connection to a MySQL cluster used to store"
    " metadata. It has the same schema as .Testing.MySQL.")
)

CLASS
(MySQLRouterConfig,
 CM(bool, enable, Enable, false, "Whether to enable the MySQL protocol router.")
 CM(std::string, serverIP, ServerIP, "0.0.0.0", "The IP address to listen on.")
 CM(Uint16, serverPort, ServerPort, 3307, "TCP port to listen on for MySQL protocol.")
 CM(unsigned, numThreads, NumThreads, 4, "Number of MySQL router worker threads.")
 CM(std::string, backendHost, BackendHost, "127.0.0.1", "Backend mysqld host.")
 CM(Uint16, backendPort, BackendPort, 3306, "Backend mysqld port.")
 CM(bool, debugLogging, DebugLogging, false,
    "Log each SQL statement with its routing decision (PROXY, RONSQL, FALLBACK).")
 PROBLEM(serverIP.empty(), "MySQL router server IP cannot be empty")
 PROBLEM(serverPort == 0, "MySQL router server port cannot be zero.")
 PROBLEM(numThreads == 0, "Number of MySQL router threads cannot be zero.")
 PROBLEM(numThreads > 128, "Number of MySQL router threads too high")
 PROBLEM(backendHost.empty(), "MySQL router backend host cannot be empty")
 PROBLEM(backendPort == 0, "MySQL router backend port cannot be zero.")
 )

CLASS
(RateLimit,
 CM(bool, enable, Enable, false,
    "Set to true to tag NDB transactions with a rate limit identity so that"
    " the data nodes enforce USER rate limits. The data nodes must also run"
    " with ActivateRateLimits, and an identity with no provisioned USER"
    " entity runs unmetered. Currently applies to REST requests only;"
    " Rondis traffic is never tagged.")
 CM(std::string, identity, Identity, "apikey",
    "Identity type used for rate limiting."
    " Currently only 'apikey' (the API key of the request) is supported.")
 CM(bool, fullApiKey, FullAPIKey, false,
    "Set to true to use the full API key as the rate limit identity."
    " By default only the API key prefix is used.")
 PROBLEM(identity != "apikey",
         ".RateLimit.Identity only supports 'apikey'")
)

CLASS
(AllConfigs,
 CM(Internal, internal, Internal, Internal(), "")
 CM(std::string, pidfile, PIDFile, "",
    "Path to .pid file. The process ID will be written on startup, and the file"
    " will be deleted on exit.")
 CM(RateLimit, rateLimit, RateLimit, RateLimit(),
    "USER rate limiting policy for this server's NDB traffic (RONDB-978).")
 CM(REST, rest, REST, REST(), "REST server settings.")
 CM(RonSQLConfig, ronsql, RonSQL, RonSQLConfig(),
    "RonSQL execution settings for the /ronsql REST endpoint.")
 CM(RondisConfig, rondis, Rondis, RondisConfig(),
    "An object describing configuration for the rondis server")
 CM(GRPC, grpc, GRPC, GRPC(),
    "gRPC server settings. gRPC is currently not supported.")
 CM(RonDB, ronDB, RonDB, RonDB(),
    "An object describing the connection to a RonDB cluster used to store"
    " data.")
 CM(RonDBMeta, ronDBMetadataCluster, RonDBMetadataCluster, RonDBMeta(),
    "An object describing the connection to a RonDB cluster used to store"
    " metadata. It has the same schema as .RonDB. If it is not present in the"
    " config file, then it will be set to .RonDB")
 CM(Security, security, Security, Security(), "")
 CM(FeatureStore, featureStore, FeatureStore, FeatureStore(), "")
 CM(TTLPurge, ttlPurge, TTLPurge, TTLPurge(), "TTL purge worker settings.")
 CM(LogConfig, log, Log, LogConfig(), "")
 CM(Testing, testing, Testing, Testing(),
    "Connetivity necessary for testing. rdrs2 will validate but not use these"
    " settings.")
 CM(MySQLRouterConfig, mysqlRouter, MySQLRouter, MySQLRouterConfig(),
    "An object describing configuration for the MySQL protocol router")
 PROBLEM(security.insecureAllowAll && rest.healthRequiresAuth,
         "Combining .Security.InsecureAllowAll and"
         " .REST.HealthRequiresAuth is not allowed")
 PROBLEM(security.insecureAllowAll && rest.pingRequiresAuth,
         "Combining .Security.InsecureAllowAll and"
         " .REST.PingRequiresAuth is not allowed")
 PROBLEM(security.insecureAllowAll && ttlPurge.readRequiresAuth,
         "Combining .Security.InsecureAllowAll and"
         " .TTLPurge.ReadRequiresAuth is not allowed")
 /*
 The identity is derived from the request's Hopsworks API key, and every
 endpoint only computes one inside its useHopsworksAPIKeys branch. Without
 API keys no identity is ever produced, so rate limiting would silently do
 nothing rather than fail.
 */
 PROBLEM(rateLimit.enable && !security.apiKey.useHopsworksAPIKeys,
         ".RateLimit.Enable requires .Security.APIKey.UseHopsworksAPIKeys:"
         " the identity is derived from the request's API key, so without"
         " API keys no request would be rate limited")
 /* The probe listener only runs with REST enabled (main.cc), so its rules
  * are moot, and must not reject a config, when REST is disabled. */
 PROBLEM(rest.enable && rest.probeEnable && rondis.enable &&
         rest.probePort == rondis.serverPort,
         ".REST.ProbePort must differ from .Rondis.ServerPort")
 PROBLEM(rest.enable && rest.probeEnable &&
         security.apiKey.useHopsworksAPIKeys &&
         (rest.pingRequiresAuth || rest.healthRequiresAuth),
         ".REST.ProbeEnable cannot be combined with PingRequiresAuth or"
         " HealthRequiresAuth: the probe port serves ping and health WITHOUT"
         " authentication, because API-key validation reads RonDB and can"
         " stall for tens of seconds - exactly what a probe endpoint must"
         " never do. Set .REST.ProbeEnable=false to keep authenticated"
         " ping/health on the main port.")
 CLASSDEFS
 (
  static AllConfigs get_all();
  static RS_Status set_all(AllConfigs);
  static RS_Status set_from_file(const std::string &);
  static RS_Status init(std::string configFile);
 )
)
