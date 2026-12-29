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

#include "rdrs_rondb_connection_pool.hpp"
#include "ndb_api_helper.hpp"
#include "ndb_global.h"
#include "error_strings.h"
#include "status.hpp"

#include <algorithm>
#include <climits>

#include <util/require.h>
#include <EventLogger.hpp>
// Internal NDB dictionary impl: the stale-object purge is an internal
// optimization with no public NdbDictionary API, so drive it through the
// impl accessor rather than exposing it on NdbDictionary::Dictionary.
#include "NdbDictionaryImpl.hpp"

extern EventLogger *g_eventLogger;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_POOL 1
#endif

#ifdef DEBUG_POOL
#define DEB_POOL(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_POOL(...) do { } while (0)
#endif

static void check_startup(bool x) {
  if (!x) {
    g_eventLogger->info("Failure to allocate memory during startup of"
                        " rdrs2, failing");
    require(false);
  }
}

static void failed_rondb_connect(RS_Status status) {
  g_eventLogger->error(
    "Failed to start, failed connect to RonDB, status.code: %u, message: %s",
    status.code, status.message);
  /* Writes out what the log thread still has, which abort() would lose */
  g_eventLogger->stopAsync();
  require(false);
}

ThreadContext::ThreadContext() {
  m_thread_context_mutex = NdbMutex_Create();
  check_startup(m_thread_context_mutex != nullptr);
  m_is_shutdown = false;
  m_is_ndb_object_in_use = false;
  m_ndb_object = nullptr;
  m_generation = 0;
}

ThreadContext::~ThreadContext() {
  NdbMutex_Destroy(m_thread_context_mutex);
}

RDRSRonDBConnectionPool::RDRSRonDBConnectionPool() {
  is_shutdown = false;
  m_num_threads = 0;
  m_num_data_connections = 0;
  dataConnections = nullptr;
  metadataConnection = nullptr;
  m_watchdog_thread = nullptr;
  /* Stopped until StartReconnectWatchdog() runs, so a shutdown before the
   * watchdog was ever started finds nothing to stop. */
  m_watchdog_stopped = true;
  m_watchdog_sleep_lock = NdbMutex_Create();
  check_startup(m_watchdog_sleep_lock != nullptr);
  m_watchdog_sleep_cond = NdbCondition_Create();
  check_startup(m_watchdog_sleep_cond != nullptr);
}

RDRSRonDBConnectionPool::~RDRSRonDBConnectionPool() {
  /* shutdown() has already joined the watchdog, so nothing is waiting on
   * these any more. */
  require(m_watchdog_thread == nullptr);
  NdbCondition_Destroy(m_watchdog_sleep_cond);
  NdbMutex_Destroy(m_watchdog_sleep_lock);
}

void *RDRSRonDBConnectionPool::_ReconnectWatchdogJob(void *arg) {
  ((RDRSRonDBConnectionPool *)arg)->ReconnectWatchdogJob();
  return nullptr;
}

void RDRSRonDBConnectionPool::ReconnectWatchdogJob() {
  while (true) {
    {
      NdbMutex_Lock(m_watchdog_sleep_lock);
      if (!m_watchdog_stopped) {
        NdbCondition_WaitTimeout(m_watchdog_sleep_cond,
                                 m_watchdog_sleep_lock,
                                 RECONNECT_WATCHDOG_INTERVAL_MS);
      }
      const bool stopped = m_watchdog_stopped;
      NdbMutex_Unlock(m_watchdog_sleep_lock);
      if (stopped) {
        return;
      }
    }
    /* Per connection: each one has its own Ndb_cluster_connection and is
     * stranded, or not, on its own. */
    for (Uint32 i = 0; i < m_num_data_connections; i++) {
      if (!dataConnections[i]->IsStranded()) {
        continue;
      }
      g_eventLogger->info(
        "Reconnection watchdog: data connection %u has lost every data node"
        " and cannot recover on its own. Triggering reconnection.", i);
      TriggerReconnect(i);
    }
    if (metadataConnection != dataConnections[0] &&
        metadataConnection->IsStranded()) {
      /* A dedicated metadata cluster: no thread-cached Ndb objects to
       * reclaim, so reconnect the connection directly rather than through
       * TriggerReconnect(), which only addresses data connections. */
      g_eventLogger->info(
        "Reconnection watchdog: the metadata connection has lost every data"
        " node and cannot recover on its own. Triggering reconnection.");
      metadataConnection->Reconnect();
    }
  }
}

void RDRSRonDBConnectionPool::StartReconnectWatchdog() {
  require(m_watchdog_thread == nullptr);
  {
    NdbMutex_Lock(m_watchdog_sleep_lock);
    m_watchdog_stopped = false;
    NdbMutex_Unlock(m_watchdog_sleep_lock);
  }
  m_watchdog_thread =
    NdbThread_Create(RDRSRonDBConnectionPool::_ReconnectWatchdogJob,
                     (NDB_THREAD_ARG *)this,
                     0, "ReconnectWatchdog",
                     NDB_THREAD_PRIO_MEAN);
  check_startup(m_watchdog_thread != nullptr);
}

void RDRSRonDBConnectionPool::StopReconnectWatchdog() {
  {
    NdbMutex_Lock(m_watchdog_sleep_lock);
    m_watchdog_stopped = true;
    NdbCondition_Signal(m_watchdog_sleep_cond);
    NdbMutex_Unlock(m_watchdog_sleep_lock);
  }
  if (m_watchdog_thread != nullptr) {
    void *thread_status = nullptr;
    NdbThread_WaitFor(m_watchdog_thread, &thread_status);
    NdbThread_Destroy(&m_watchdog_thread);
    m_watchdog_thread = nullptr;
  }
}

void RDRSRonDBConnectionPool::StopReconnecting() {
  for (Uint32 i = 0; i < m_num_data_connections; i++) {
    dataConnections[i]->StopReconnecting();
  }
  if (metadataConnection != nullptr &&
      metadataConnection != dataConnections[0]) {
    metadataConnection->StopReconnecting();
  }
}

void RDRSRonDBConnectionPool::shutdown() {
  /* Before is_shutdown is published and the connections are deleted: the
   * watchdog dereferences them on every tick. */
  StopReconnectWatchdog();
  is_shutdown = true;
  if (m_thread_context != nullptr) {
    for (Uint32 i = 0; i < m_num_threads; i++) {
      ThreadContext *thread_context = m_thread_context[i];
      if (thread_context != nullptr) {
        NdbMutex_Lock(thread_context->m_thread_context_mutex);
        thread_context->m_is_shutdown = true;
        Ndb *ndb_object = thread_context->m_ndb_object;
        if (thread_context->m_is_ndb_object_in_use == false &&
            ndb_object != nullptr) {
          thread_context->m_ndb_object = nullptr;
          NdbMutex_Unlock(thread_context->m_thread_context_mutex);
          RS_Status status = RS_OK;
          Uint32 connection = i % m_num_data_connections;
          dataConnections[connection]->ReturnNDBObjectToPool(ndb_object,
                                                             &status);
        } else {
          NdbMutex_Unlock(thread_context->m_thread_context_mutex);
        }
        delete thread_context;
      }
    }
    free(m_thread_context);
    m_thread_context = nullptr;
  }
  if (metadataConnection != dataConnections[0]) {
    /* We did not borrow a data connection for meta data connection, so we need
     * to shut it down separately.
     */
    metadataConnection->Shutdown(true);
    delete metadataConnection;
  }
  metadataConnection = nullptr;
  if (dataConnections != nullptr) {
    for (Uint32 i = 0; i < m_num_data_connections; i++) {
      dataConnections[i]->Shutdown(true);
      delete dataConnections[i];
    }
    free(dataConnections);
    dataConnections = nullptr;
  }
}

RS_Status RDRSRonDBConnectionPool::Init(Uint32 numThreads,
                                        Uint32 numClusterConnections) {
  m_num_threads = numThreads;
  m_num_data_connections = numClusterConnections;

  m_thread_context = (ThreadContext**)
    malloc(sizeof(ThreadContext*) * m_num_threads);
  check_startup(m_thread_context != nullptr);
  memset(m_thread_context, 0, sizeof(ThreadContext*) * m_num_threads);

  dataConnections = (RDRSRonDBConnection**)
    malloc(sizeof(RDRSRonDBConnection**) * m_num_data_connections);
  check_startup(dataConnections != nullptr);
  memset(dataConnections,
         0,
         sizeof(RDRSRonDBConnection**) * m_num_data_connections);

  for (Uint32 i = 0; i < m_num_threads; i++) {
    m_thread_context[i] = new ThreadContext();
    check_startup(m_thread_context[i] != nullptr);
  }
  return RS_OK;
}

RS_Status RDRSRonDBConnectionPool::AddConnections(
  const char *connection_string,
  Uint32 connection_pool_size,
  Uint32 *node_ids,
  Uint32 node_ids_len,
  Uint32 connection_retries,
  Uint32 connection_retry_delay_in_sec,
  const char *tls_search_path,
  bool mgm_tls_strict) {

  if (connection_pool_size == 0) {
    g_eventLogger->error("At least one RonDB data connection is required, "
                         "failed startup of REST API Server");
    require(false);
  }
  require(connection_pool_size == m_num_data_connections);
  require(node_ids_len == 0 || node_ids_len == m_num_data_connections);
  for (Uint32 i = 0; i < connection_pool_size; i++) {
    Uint32 node_id = 0;
    if (node_ids_len > 0)
      node_id = node_ids[i];
    dataConnections[i] = new RDRSRonDBConnection(connection_string,
                                                 node_id,
                                                 connection_retries,
                                                 connection_retry_delay_in_sec,
                                                 tls_search_path,
                                                 mgm_tls_strict);
  }
  for (Uint32 i = 0; i < connection_pool_size; i++) {
    RS_Status status = dataConnections[i]->Connect();
    if (unlikely(status.http_code != SUCCESS)) {
      failed_rondb_connect(status);
      return status;
    }
  }
  return RS_OK;
}

RS_Status RDRSRonDBConnectionPool::AddMetaConnections(
  const char *connection_string,
  Uint32 connection_pool_size,
  Uint32 *node_ids,
  Uint32 node_ids_len,
  Uint32 connection_retries,
  Uint32 connection_retry_delay_in_sec,
  const char *tls_search_path,
  bool mgm_tls_strict) {

  if (connection_pool_size == 0) {
    g_eventLogger->info(
      "No metadata cluster connection provided, we will use one of "
      "the data connections instead");
    metadataConnection = dataConnections[0];
    return RS_OK;
  }
  if (connection_pool_size > 1) {
    g_eventLogger->error("Only 1 metadata connection is supported");
    require(false);
  }
  Uint32 node_id = 0;
  if (node_ids_len > 0)
    node_id = node_ids[0];
  metadataConnection = new RDRSRonDBConnection(connection_string,
                                               node_id,
                                               connection_retries,
                                               connection_retry_delay_in_sec,
                                               tls_search_path,
                                               mgm_tls_strict);
  RS_Status status   = metadataConnection->Connect();
  if (unlikely(status.http_code != SUCCESS)) {
    failed_rondb_connect(status);
    return status;
  }
  return RS_OK;
}

RS_Status RDRSRonDBConnectionPool::GetNdbObject(Ndb **ndb_object,
                                                Uint32 threadIndex) {
  /* shutdown() deletes the thread contexts before it shuts the
   * connections down; do not touch them once it has started. */
  if (unlikely(is_shutdown)) {
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_CONNECTION_SHUTDOWN)));
  }
  ThreadContext *thread_context = m_thread_context[threadIndex];
  require(threadIndex < m_num_threads);
  NdbMutex_Lock(thread_context->m_thread_context_mutex);
  DEB_POOL("GetNdbObject(%u), in_use: %u",
           threadIndex, thread_context->m_is_ndb_object_in_use);
  if (likely(thread_context->m_is_shutdown == false &&
             thread_context->m_is_ndb_object_in_use == false &&
             thread_context->m_ndb_object != nullptr)) {
    /**
     * This is by far the most common path through the code. We are not
     * shutting down, the Ndb object isn't in use and it exists. We only
     * allocate the Ndb object normally on the first interaction.
     */
    *ndb_object = thread_context->m_ndb_object;
    thread_context->m_is_ndb_object_in_use = true;
    NdbMutex_Unlock(m_thread_context[threadIndex]->m_thread_context_mutex);
    /**
     * Request boundary: the previous request on this Ndb object has
     * completed, so no dictionary pointers from it are in use any more.
     * Release the stale dictionary objects parked by schema changes so
     * they do not accumulate on this long-lived Ndb (memory optimization;
     * safety does not depend on it - see
     * NdbDictionaryImpl::park_stale_object).
     */
    NdbDictionaryImpl::getImpl(*(*ndb_object)->getDictionary())
      .releaseStaleTableReferences();
    DEB_POOL("GetNdbObject(%u), success", threadIndex);
    return RS_OK;
  }
  require(thread_context->m_is_ndb_object_in_use == false);
  if (thread_context->m_is_shutdown) {
    NdbMutex_Unlock(thread_context->m_thread_context_mutex);
    DEB_POOL("GetNdbObject(%u), fail shutdown", threadIndex);
    return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_CONNECTION_SHUTDOWN)));
  }
  NdbMutex_Unlock(thread_context->m_thread_context_mutex);
  Uint32 connection = threadIndex % m_num_data_connections;
  /* Read the generation BEFORE acquiring: a reconnection bumps the
   * generation before GetNdbObject starts failing, so an object acquired
   * concurrently with a starting reconnection carries the older stamp and
   * ReturnNdbObject hands it back to the connection instead of caching a
   * pointer the teardown is waiting for. */
  Uint64 generation = dataConnections[connection]->GetGeneration();
  RS_Status status = dataConnections[connection]->GetNdbObject(ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    DEB_POOL("GetNdbObject(%u), fail get", threadIndex);
    return status;
  }
  NdbMutex_Lock(thread_context->m_thread_context_mutex);
  thread_context->m_ndb_object = *ndb_object;
  thread_context->m_generation = generation;
  thread_context->m_is_ndb_object_in_use = true;
  NdbMutex_Unlock(thread_context->m_thread_context_mutex);
  DEB_POOL("GetNdbObject(%u), success get", threadIndex);
  return RS_OK;
}

void RDRSRonDBConnectionPool::TriggerReconnect(Uint32 connection) {
  if (unlikely(is_shutdown)) {
    /* The thread contexts are being (or have been) deleted, and there is
     * no point in reconnecting a pool that is going away. */
    return;
  }
  /* Idempotent: logs and returns if a reconnection is already running.
   * Bumps the connection generation before its teardown starts. */
  dataConnections[connection]->Reconnect();
  /* Hand idle thread-cached Ndb objects back to the connection: the
   * teardown waits for every created object to return, and an idle cached
   * object would only be returned when its thread happens to serve
   * another request. */
  Uint64 generation = dataConnections[connection]->GetGeneration();
  for (Uint32 i = connection; i < m_num_threads;
       i += m_num_data_connections) {
    ThreadContext *thread_context = m_thread_context[i];
    Ndb *cached = nullptr;
    NdbMutex_Lock(thread_context->m_thread_context_mutex);
    if (thread_context->m_is_ndb_object_in_use == false &&
        thread_context->m_ndb_object != nullptr &&
        thread_context->m_generation != generation) {
      cached = thread_context->m_ndb_object;
      thread_context->m_ndb_object = nullptr;
    }
    NdbMutex_Unlock(thread_context->m_thread_context_mutex);
    if (cached != nullptr) {
      dataConnections[connection]->ReturnNDBObjectToPool(cached, nullptr);
    }
  }
}

RS_Status RDRSRonDBConnectionPool::ReturnNdbObject(Ndb *ndb_object,
                                                   RS_Status *status,
                                                   Uint32 threadIndex) {
  if (unlikely(ndb_object == nullptr)) {
    /* The TTL threads' error path returns both of their objects even when
     * one of the Gets failed; there is nothing to hand back then. */
    return RS_OK;
  }
  Uint32 connection = threadIndex % m_num_data_connections;
  if (unlikely(is_shutdown)) {
    /* The thread contexts are being deleted; hand the object straight
     * back to its connection, which is shut down after the contexts. */
    dataConnections[connection]->ReturnNDBObjectToPool(ndb_object, status);
    return RS_OK;
  }
  /* A cluster-unavailability error makes every Ndb object of this
   * connection unusable. Start the reconnection BEFORE deciding whether
   * to cache: the generation bump makes the check below hand this object
   * back instead of caching a pointer into the torn-down connection. */
  if (unlikely(status != nullptr && status->http_code != SUCCESS &&
               ndb_error_cluster_unavailable(status->code))) {
    TriggerReconnect(connection);
  }
  ThreadContext *thread_context = m_thread_context[threadIndex];
  NdbMutex_Lock(thread_context->m_thread_context_mutex);
  DEB_POOL("ReturnNdbObject(%u), in_use: %u",
           threadIndex, thread_context->m_is_ndb_object_in_use);
  if (thread_context->m_is_shutdown == false &&
      thread_context->m_generation ==
        dataConnections[connection]->GetGeneration()) {
    require(ndb_object == thread_context->m_ndb_object);
    require(thread_context->m_is_ndb_object_in_use);
    thread_context->m_is_ndb_object_in_use = false;
    NdbMutex_Unlock(thread_context->m_thread_context_mutex);
    return RS_OK;
  }
  /* Shutting down, or the connection reconnected while this object was in
   * use: return the Ndb object so the teardown can account for it. */
  thread_context->m_is_ndb_object_in_use = false;
  thread_context->m_ndb_object = nullptr;
  NdbMutex_Unlock(thread_context->m_thread_context_mutex);
  dataConnections[connection]->ReturnNDBObjectToPool(ndb_object, status);
  return RS_OK;
}

RS_Status RDRSRonDBConnectionPool::GetMetadataNdbObject(Ndb **ndb_object) {
  RS_Status status = metadataConnection->GetNdbObject(ndb_object);
  if (likely(status.http_code == SUCCESS)) {
    /* Request boundary - see GetNdbObject */
    NdbDictionaryImpl::getImpl(*(*ndb_object)->getDictionary())
      .releaseStaleTableReferences();
  }
  return status;
}

RS_Status RDRSRonDBConnectionPool::ReturnMetadataNdbObject(Ndb *ndb_object,
                                                           RS_Status *status) {
  if (unlikely(status != nullptr && status->http_code != SUCCESS &&
               ndb_error_cluster_unavailable(status->code) &&
               metadataConnection == dataConnections[0])) {
    /* The metadata connection is a borrowed data connection: reconnect
     * through the pool so idle thread-cached objects are reclaimed too.
     * The connection-level trigger below then sees the reconnection
     * already in progress and does nothing. */
    TriggerReconnect(0);
  }
  metadataConnection->ReturnNDBObjectToPool(ndb_object, status);
  return RS_OK;
}

int RDRSRonDBConnectionPool::GetMinReadyDataNodes() {
  int min_ready = INT_MAX;
  for (Uint32 i = 0; i < m_num_data_connections; i++) {
    int ready = dataConnections[i]->GetNumReadyDataNodes();
    min_ready = std::min(min_ready, ready);
  }
  if (metadataConnection != dataConnections[0]) {
    /* A separate metadata cluster serves API-key validation and feature
     * store metadata; requests cannot be served without it either. */
    min_ready = std::min(min_ready,
                         metadataConnection->GetNumReadyDataNodes());
  }
  return min_ready == INT_MAX ? -1 : min_ready;
}

RonDB_Stats RDRSRonDBConnectionPool::GetStats() {
  // TODO FIXME Do not merge stats
  RonDB_Stats metadataConnectionStats;
  metadataConnection->GetStats(metadataConnectionStats);
  RonDB_Stats merged_stats = metadataConnectionStats;

  for (Uint32 i = 0; i < m_num_data_connections; i++) {
    RonDB_Stats dataConnectionStats;
    dataConnections[i]->GetStats(dataConnectionStats);
    merged_stats.ndb_objects_available +=
      dataConnectionStats.ndb_objects_available;
    merged_stats.ndb_objects_count +=
        dataConnectionStats.ndb_objects_count;
    merged_stats.ndb_objects_deleted +=
        dataConnectionStats.ndb_objects_deleted;
    merged_stats.ndb_objects_created +=
        dataConnectionStats.ndb_objects_created;

    merged_stats.connection_state =
      dataConnectionStats.connection_state >
        merged_stats.connection_state
          ? dataConnectionStats.connection_state
          : merged_stats.connection_state;

    merged_stats.is_reconnection_in_progress |=
      dataConnectionStats.is_reconnection_in_progress;

    merged_stats.is_shutdown |=
      dataConnectionStats.is_shutdown;

    merged_stats.is_shutting_down |=
      dataConnectionStats.is_shutting_down;
  }
  return merged_stats;
}
