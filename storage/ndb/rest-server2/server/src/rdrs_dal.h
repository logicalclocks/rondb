/*
 * Copyright (c) 2023, 2026, Hopsworks and/or its affiliates.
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

#ifdef __cplusplus
extern "C" {
#endif

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_DAL_H_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_DAL_H_

#include <stdbool.h>
#include <stdint.h>

typedef enum HTTP_CODE {
  SUCCESS           = 200,
  CLIENT_ERROR      = 400,
  AUTH_ERROR        = 401,
  NOT_FOUND         = 404,
  CONFLICT          = 409,
  PAYLOAD_TOO_LARGE = 413,
  TOO_MANY_REQUESTS = 429,
  // RONDB-1124 B2: a statement cancelled because its client went away.
  // Never sent (the client is gone); the code nginx logs for it.
  CLIENT_CLOSED_REQUEST = 499,
  SERVER_ERROR      = 500,
  SERVICE_UNAVAILABLE = 503,
  // RONDB-1124 B2: a RonSQL statement passed its deadline.
  GATEWAY_TIMEOUT   = 504
} HTTP_CODE;

// Status
#define RS_STATUS_MSG_LEN       256
#define RS_STATUS_FILE_NAME_LEN 256
typedef struct RS_Status {
  // rest server return code. 200 for successful operation
  HTTP_CODE http_code;
  int status;                       // NdbError.ndberror_status_enum
  int classification;               // NdbError.ndberror_classification_enum
  int code;                         // NdbError.code / ERROR_CODE
  int mysql_code;                   // NdbError.mysql_code
  char message[RS_STATUS_MSG_LEN];  // error message.
  int err_line_no;                  // error line number
  char err_file_name[RS_STATUS_FILE_NAME_LEN];  // error file name.
} RS_Status;

// Log Message
#define RS_LOG_MSG_LEN 256
typedef struct RS_LOG_MSG {
  int level;  // log level
  char message[RS_LOG_MSG_LEN];
} RS_LOG_MSG;

// Data return type. You can change the return type for the column data
// int/floats/decimal are returned as JSON Number type (default),
// varchar/char are returned as strings (default) and varbinary as base64
// (default)
// Right now only default return type is supported
typedef enum DataReturnType {
  DEFAULT_DRT = 1,
  // BASE64 = 2;

  __MAX_TYPE_NOT_A_DRT = 1
} DataReturnType;

// Buffer that contain request or response objects
typedef struct RS_Buffer {
  char *buffer;       // Buffer
  unsigned int size;  // Buffer size
} RS_Buffer;

typedef RS_Buffer *pRS_Buffer;

typedef enum STATE { CONNECTED, CONNECTING, DISCONNECTED } STATE;

// RonDB stats
typedef struct RonDB_Stats {
  unsigned int ndb_objects_created;
  unsigned int ndb_objects_deleted;
  unsigned int ndb_objects_count;
  unsigned int ndb_objects_available;
  STATE connection_state;
  unsigned char is_shutdown;
  unsigned char is_shutting_down;
  unsigned char is_reconnection_in_progress;
} RonDB_Stats;

/**
 * Initialize RonDB Client API
 */
RS_Status init(unsigned numThreads, unsigned int num_data_connections);

/**
 * Start the reconnection watchdog. Call once, after every connection has
 * been added: losing every data node strands the NDB API until a full
 * reconnection runs, and the watchdog is what runs it on a server that is
 * not serving requests.
 */
RS_Status start_reconnect_watchdog();

/**
 * Connect to RonDB Cluster
 */
RS_Status add_data_connection(const char *connection_string,
                              unsigned int connection_pool_size,
                              unsigned int *node_ids,
                              unsigned int node_ids_len,
                              unsigned int connection_retries,
                              unsigned int connection_retry_delay_in_sec,
                              const char *tls_search_path,
                              bool mgm_tls_strict);

/**
 * Connect to RonDB Cluster containing metadata
 */
RS_Status add_metadata_connection(const char *connection_string,
                                  unsigned int connection_pool_size,
                                  unsigned int *node_ids,
                                  unsigned int node_ids_len,
                                  unsigned int connection_retries,
                                  unsigned int connection_retry_delay_in_sec,
                                  const char *tls_search_path,
                                  bool mgm_tls_strict);

/**
 * Set operation retry properties
 */
RS_Status set_data_cluster_op_retry_props(const unsigned int retry_cont,
                                          const unsigned int rety_initial_delay,
                                          const unsigned int jitter);

/**
 * Set operation retry properties for metadata cluster
 */
RS_Status set_metadata_cluster_op_retry_props(
  const unsigned int retry_cont,
  const unsigned int rety_initial_delay,
  const unsigned int jitter);

/**
 * First step of the process shutdown: stop starting RonDB reconnections,
 * and stop one in progress. A no-op until the connection pool is fully
 * initialized. Idempotent.
 */
RS_Status stop_reconnecting();

/**
 * Shutdown connection
 */
RS_Status shutdown_connection();

/**
 * Batched primary key read operation
 * Also used for single key read operation
 *
 * The process to handle REST API calls are the following:
 * 1. Receive the request in Drogon, Drogon calls callback
 *
 * 2. Parse JSON request with references into the JSON buffer
 *   - This requires no copying except handling the extra padding
 *   - the JSON parser requires.
 * This step is different for each endpoint since the request protocol
 * differs for the endpoints.
 *
 * 3. Create NDB backend request from parsed JSON request.
 *   - This copies information about databases, tables and columns
 *   - and primary key values into a request buffer.
 * The request buffer created by this is input to the below function.
 *
 * 4. The request is turned into NDB API request where the return
 *   data is copied into an NdbRecord allocated by ArenaMalloc.
 *
 * 5. The actual request to RonDB data nodes is executed.
 *   - Data is copied from receive messages into the NdbRecord row.
 *
 * 6. The JSON response requires changing the data to fit a text-based
 *   protocol. This means that the response is prepared in the response
 *   buffer.
 *   - This step involves copying, but also conversion to Base64-encoding
 *     and conversion from number to strings and other conversions.
 *
 * 7. The final step is to convert the response into a proper JSON
 *  response according to the protocol of the endpoint. This step is
 *  different for all of our endpoints since each endpoint defines its
 *  own protocol.
 *    - This step involves one more step of copying to ensure we add
 *    - JSON {, }, CR, "," and quotation marks according to the protocol.
 *
 * We will also need to track if messages become so long that they require
 * a streaming protocol.
 */
/* RONDB-1144: responses are written into the buffers of the caller's
 * chain, which grows when a blob or text value spills (see
 * buffer_chain.hpp). Declared as an opaque struct so this header stays
 * valid C. */
struct RS_BufferChain;
/* Optional: told as the responses are written (batch_progress.hpp). */
struct RS_BatchProgress;
/* Optional: one per request, the learned row size of its feature group
 * that the read window's byte cap charges it from and learns into
 * (read_window.hpp); nullptr entries allowed. */
struct RS_RowSizeHint;
RS_Status pk_batch_read(void *amalloc,
                        unsigned int no_req,
                        bool is_batch,
                        RS_Buffer *req_buffs,
                        struct RS_BufferChain *resp_chain,
                        unsigned int threadIndex,
                        const char *rate_limit_identity,
                        unsigned int rate_limit_identity_len,
                        bool use_single_transaction,
                        const void *op_filters = nullptr,
                        struct RS_BatchProgress *progress = nullptr,
                        struct RS_RowSizeHint *const *row_size_hints =
                          nullptr);

/**
 * Batched primary key delete operation
 * Also used for single key delete operation
 */
RS_Status pk_batch_delete(void *amalloc,
                          unsigned int no_req,
                          bool is_batch,
                          RS_Buffer *req_buffs,
                          struct RS_BufferChain *resp_chain,
                          unsigned int threadIndex,
                          const char *rate_limit_identity,
                          unsigned int rate_limit_identity_len,
                          bool use_single_transaction);

/**
 * Batched primary key write operation
 * Also used for single key write operation
 */
RS_Status pk_batch_write(void *amalloc,
                         unsigned int no_req,
                         bool is_batch,
                         RS_Buffer *req_buffs,
                         struct RS_BufferChain *resp_chain,
                         unsigned int threadIndex,
                         const char *rate_limit_identity,
                         unsigned int rate_limit_identity_len,
                         bool use_single_transaction);

/**
 * RonSQL query
 */
struct RonSQLExecParams; /*
                             * struct RonSQLExecParams is defined in
                             * "storage/ndb/src/ronsql/RonSQLCommon.hpp" but we
                             * can't include a .hpp file here.
                             */
RS_Status ronsql_dal(const char* database,
                     struct RonSQLExecParams*,
                     unsigned int threadIndex);

/**
 * Returns statistis about RonDB connection
 */
RS_Status get_rondb_stats(RonDB_Stats *stats);

/**
 * Least number of data nodes in STARTED state or single-user mode, and
 * version-compatible (as reported through
 * Ndb_cluster_connection::get_no_ready(); nodes that are connected but
 * still starting do not count) across the data cluster connections.
 * 0 or -1 means requests cannot be served. Any value > 0 means the
 * cluster is operational: a node is only STARTED inside a viable cluster,
 * since losing a whole node group shuts down the surviving nodes too.
 *
 * There is no separate "cluster up" NDB API: get_no_ready() counts the
 * same alive-node set that TransporterFacade::get_an_alive_node() scans,
 * which is the serving path's own node-selection predicate (its 0 return
 * is what produces error 4009). So > 0 here is exactly "the NDB API will
 * attempt to serve requests".
 */
int get_num_ready_data_nodes();

void* get_rdrs_ndb_object(int thread_index);
void return_rdrs_ndb_object(void *ndb_object, int thread_index);

class ScanReadParams;
struct ScanPhaseTiming;
class ScanRowSink;
RS_Status scan_read(ScanReadParams& scan_params, unsigned int threadIndex,
                    void* json_string_buf,
                    const char *rate_limit_identity,
                    unsigned int rate_limit_identity_len,
                    uint64_t* rows_fetched_out = nullptr,
                    ScanPhaseTiming* timing = nullptr);

/*
 * Same scan as scan_read(), but every fetched row is handed to `sink`
 * instead of being serialized to JSON.
 */
RS_Status scan_read_rows(ScanReadParams& scan_params, unsigned int threadIndex,
                         ScanRowSink* sink,
                         const char *rate_limit_identity,
                         unsigned int rate_limit_identity_len,
                         uint64_t* rows_fetched_out = nullptr,
                         ScanPhaseTiming* timing = nullptr);

#endif

#ifdef __cplusplus
}
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_DAL_H_
