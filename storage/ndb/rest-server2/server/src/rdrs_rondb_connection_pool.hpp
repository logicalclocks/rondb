/*
 * Copyright (C) 2023, 2025 Hopsworks and/or its affiliates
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_POOL_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_POOL_

#include "rdrs_dal.h"
#include "rdrs_rondb_connection.hpp"
#include "constants.hpp"

#include <NdbCondition.h>
#include "NdbThread.h"

class alignas(64) ThreadContext {
 public:
  ThreadContext();
  ~ThreadContext();

  NdbMutex *m_thread_context_mutex;
  bool m_is_shutdown;
  bool m_is_ndb_object_in_use;
  Ndb *m_ndb_object;
  /* Connection generation m_ndb_object was handed out under; if the
   * connection has reconnected since, the object must not be reused. */
  Uint64 m_generation;
  void init_thread_context();
};

class RDRSRonDBConnectionPool {
  /* How often the reconnection watchdog re-checks whether the cluster is
   * reachable, in milliseconds. Short enough that a REST server rejoins
   * the cluster promptly after a cluster restart, long enough that the
   * check itself - an uncontended lock plus get_no_ready() per connection - is
   * free. A reconnection attempt is far longer than this interval, and
   * Reconnect() is idempotent, so the interval does not pace retries. */
  static constexpr Uint32 RECONNECT_WATCHDOG_INTERVAL_MS = 5000;

 private:
  RDRSRonDBConnection **dataConnections;
  RDRSRonDBConnection *metadataConnection;
  ThreadContext **m_thread_context;
  Uint32 m_num_threads;
  Uint32 m_num_data_connections;
  bool is_shutdown = true;

  /* Reconnection watchdog thread; see ReconnectWatchdogJob(). Guarded by
   * m_watchdog_sleep_lock: the flag is also the wake-up condition, so the
   * thread never sleeps out a shutdown. */
  NdbThread *m_watchdog_thread;
  NdbMutex *m_watchdog_sleep_lock;
  NdbCondition *m_watchdog_sleep_cond;
  bool m_watchdog_stopped;

  /**
   * Start reconnection of a data connection (idempotent) and hand its
   * idle thread-cached Ndb objects back so the teardown does not wait for
   * objects nobody would return. In-use objects are handed back by
   * ReturnNdbObject via the generation check.
   */
  void TriggerReconnect(Uint32 connection);

  /**
   * Reconnection watchdog. Losing every data node strands the NDB API in
   * a state only a full reconnection recovers from, and every other
   * trigger for that reconnection sits on the request path. A REST server
   * that is idle across the outage - which under Kubernetes is every
   * unhealthy server, because the readiness gate removes it from the
   * Service the moment /health reports 503 - would otherwise never
   * reconnect, and stay unhealthy for the life of the process.
   *
   * So poll the same predicate /health reports on, and drive the
   * reconnection from here when no data node is reachable. Triggering is
   * idempotent and skipped while a reconnection is already running, so a
   * cluster that stays down costs one attempt at a time, not one per
   * tick.
   */
  static void *_ReconnectWatchdogJob(void *arg);
  void ReconnectWatchdogJob();

  /**
   * Stop the watchdog and join it. Idempotent, and safe when the watchdog
   * was never started.
   */
  void StopReconnectWatchdog();

 public:
  static const Uint32 kNoTTLPurgeThreads = 2;
  RDRSRonDBConnectionPool();
  ~RDRSRonDBConnectionPool();

  void shutdown();

  /**
   * @brief First step of the process shutdown: no connection starts a
   * reconnection from now on, and one in progress stops connecting. See
   * RDRSRonDBConnection::StopReconnecting(). Call only on a pool whose
   * connections have all been added. Idempotent.
   */
  void StopReconnecting();

  /**
   * @brief Start the reconnection watchdog.
   *
   * Call once, after every connection has been added. Recovery from a
   * total cluster outage depends on it: see ReconnectWatchdogJob().
   */
  void StartReconnectWatchdog();

  /**
   * @brief Init RonDB Client API
   *
   * @return RS_Status A struct representing the status of the operation:
   *
   */
  RS_Status Init(Uint32, Uint32);

  /**
   * @brief Adds a connection to the RonDB Cluster.
   *
   * This function allows you to add a connection(s) to a RonDB Cluster.
   * The connection(s) can be used to read both data and metatdata from
   * RonDB cluster(s)
   *
   * @param connection_string A C-style string representing the connection
   *   string.
   * @param connection_pool_size The size of the connection pool for this
   *  connection. Currently you can have only one connection in the pool.
   * @param node_ids An array of node IDs to associate with this connection.
   * @param node_ids_len The length of the 'node_ids' array.
   * @param connection_retries The maximum number of connection retries
   *   in case of failure.
   * @param connection_retry_delay_in_sec The delay in seconds between
   *   connection retry attempts.
   * @param tls_search_path Directories with the TLS key and certificate, or
   *   an empty string to connect without TLS.
   * @param mgm_tls_strict Fail if the management server connection has no TLS.
   *
   * @return RS_Status A struct representing the status of the operation:
   *
   * @note The function will block during connection establishment
   */
  RS_Status AddConnections(const char *connection_string,
                           Uint32 connection_pool_size,
                           Uint32 *node_ids,
                           Uint32 node_ids_len,
                           Uint32 connection_retries,
                           Uint32 connection_retry_delay_in_sec,
                           const char *tls_search_path,
                           bool mgm_tls_strict);

  /**
   * @brief Adds a connection to the RonDB Cluster.
   *
   * This function allows you to add a connection(s) to a RonDB Cluster.
   * These are dedicated connection(s) for reading metadata. If metadata
   * connection(s) are defined then the connection added using
   * @ref AddConnection() will only be used for reading data.
   *
   * @param connection_string A C-style string representing the connection
   *   string.
   * @param connection_pool_size The size of the connection pool for this
   *   connection. Currently you can have only one connection in the pool.
   * @param node_ids An array of node IDs to associate with this connection.
   * @param node_ids_len The length of the 'node_ids' array.
   * @param connection_retries The maximum number of connection retries in
   *   case of failure.
   * @param connection_retry_delay_in_sec The delay in seconds between
   *   connection retry attempts.
   * @param tls_search_path Directories with the TLS key and certificate, or
   *   an empty string to connect without TLS.
   * @param mgm_tls_strict Fail if the management server connection has no TLS.
   *
   * @return RS_Status A struct representing the status of the operation:
   *
   * @note The function will block during connection establishment
   */
  RS_Status AddMetaConnections(const char *connection_string,
                                Uint32 connection_pool_size,
                                Uint32 *node_ids,
                                Uint32 node_ids_len,
                                Uint32 connection_retries,
                                Uint32 connection_retry_delay_in_sec,
                                const char *tls_search_path,
                                bool mgm_tls_strict);
  /**
   * @brief Get ndb object for data operation
   *
   * @param ndb_object Ndb object
   * @param threadIndex Thread to use the Ndb object
   *
   * @return RS_Status A struct representing the status of the operation:
   */
  RS_Status GetNdbObject(Ndb **ndb_object,
                         Uint32 threadIndex);

  // Get the specific NdbObject to the TTL schema watcher
  RS_Status GetTTLSchemaWatcherNdbObject(Ndb **ndb_object) {
    static_assert(RDRS_MIN_NUM_THREADS >= 2);
    return GetNdbObject(ndb_object, m_num_threads - 2);
  }

  // Get the specific NdbObject to the TTL purge worker
  RS_Status GetTTLPurgeWorkerNdbObject(Ndb **ndb_object) {
    static_assert(RDRS_MIN_NUM_THREADS >= 1);
    return GetNdbObject(ndb_object, m_num_threads - 1);
  }
  /**
   * @brief Return NDB Object back to the pool
   *
   * @param ndb_object Ndb object
   * @param threadIndex Thread that used the Ndb object
   *
   * @return RS_Status A struct representing the status of the operation:
   */
  RS_Status ReturnNdbObject(Ndb *ndb_object,
                            RS_Status *status,
                            Uint32 threadIndex);

  RS_Status ReturnTTLSchemaWatcherNdbObject(Ndb *ndb_object,
                                     RS_Status *status) {
    return ReturnNdbObject(ndb_object, status, m_num_threads - 2);
  }

  RS_Status ReturnTTLPurgeWorkerNdbObject(Ndb *ndb_object,
                                          RS_Status *status) {
    return ReturnNdbObject(ndb_object, status, m_num_threads - 1);
  }
  /**
   * @brief Get ndb object for metadata operation
   *
   * @param ndb_object Ndb object
   *
   * @return RS_Status A struct representing the status of the operation:
   */
  RS_Status GetMetadataNdbObject(Ndb **ndb_object);

  /**
   * @brief Return NDB Object back to the pool
   *
   * @param ndb_object Ndb object
   * @param status Status
   *
   * @return RS_Status A struct representing the status of the operation:
   */
  RS_Status ReturnMetadataNdbObject(Ndb *ndb_object, RS_Status *status);

  /**
   * @brief Get connection statistis
   *
   * @return RonDB_Stats
   */
  RonDB_Stats GetStats();

  /**
   * @brief Reconnection generation of a data connection.
   *
   * Bumped every time a reconnection of that connection starts.
   * Observability for tests and debugging.
   */
  Uint64 GetDataConnectionGeneration(Uint32 connection) {
    return dataConnections[connection]->GetGeneration();
  }

  /**
   * @brief Least number of reachable data nodes across the data
   * connections. 0 or -1 means requests cannot be served.
   */
  int GetMinReadyDataNodes();
};
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_POOL_
