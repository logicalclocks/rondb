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

#include "rdrs_rondb_connection.hpp"
#include "ndb_api_helper.hpp"
#include "status.hpp"
#include "error_strings.h"
#include "logger.hpp"

#include <algorithm>
#include <cstddef>
#include <cstring>
#include <iostream>
#include <string>
#include <thread>
#include <NdbThread.h>
#include <NdbTick.h>
#include <NdbSleep.h>
#include <mgmapi_config_parameters.h>
#include <ndb_global.h>
#include <util/require.h>

RDRSRonDBConnection::RDRSRonDBConnection(const char *connection_string,
                                         Uint32 node_id,
                                         Uint32 connection_retries,
                                         Uint32 connection_retry_delay_in_sec,
                                         const char *tls_search_path,
                                         bool mgm_tls_strict)
    : m_tls_search_path(tls_search_path), m_mgm_tls_strict(mgm_tls_strict) {
  require(magic == 0);

  connectionMutex = NdbMutex_Create();
  connectionInfoMutex = NdbMutex_Create();
  probeConnectionMutex = NdbMutex_Create();
  stats.ndb_objects_available = 0;
  stats.ndb_objects_count = 0;
  stats.ndb_objects_created = 0;
  stats.ndb_objects_deleted = 0;
  stats.is_reconnection_in_progress = false;
  stats.is_shutdown = false;
  stats.is_shutting_down = false;
  stats.connection_state = DISCONNECTED;

  size_t connection_string_len = strlen(connection_string);
  this->connection_string =
    reinterpret_cast<char *>(malloc(connection_string_len + 1));
  std::strncpy(this->connection_string,
               connection_string,
               connection_string_len + 1);
  this->connection_string[connection_string_len] = '\0';
  this->m_node_id = node_id;
  this->connection_retries = connection_retries;
  this->connection_retry_delay_in_sec = connection_retry_delay_in_sec;

  ndbConnection = nullptr;
  probeConnection = nullptr;
  m_connect_count_last_healthy = 0;
  reconnectionThread = nullptr;

  magic = expectedMagic;
}

RS_Status RDRSRonDBConnection::Connect() {
  checkMagic();

  {
    NdbMutex_Lock(connectionInfoMutex);
    if (unlikely(stats.is_shutdown || stats.is_shutting_down)) {
      NdbMutex_Unlock(connectionInfoMutex);
      return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_CONNECTION_SHUTDOWN)));
    }
    if (unlikely(m_stop_reconnecting)) {
      NdbMutex_Unlock(connectionInfoMutex);
      rdrs_logger::info(std::string("Not connecting to ") +
                        connection_string + ": shutdown in progress.");
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_RONDB_SHUTDOWN_IN_PROGRESS)));
    }
    require(stats.connection_state != CONNECTED);
    NdbMutex_Unlock(connectionInfoMutex);
  }
  rdrs_logger::info(std::string("Connecting to ") + connection_string);
  {
    NdbMutex_Lock(connectionMutex);
    require(ndbConnection == nullptr);
    int retCode = 0;
    bool stopped = false;
    ndbConnection = new Ndb_cluster_connection(connection_string, m_node_id);
    if (!m_tls_search_path.empty()) {
      /* Without this call the connection to the management server never asks
       * for TLS, whatever certificates there are. */
      ndbConnection->configure_tls(
        m_tls_search_path.c_str(),
        m_mgm_tls_strict ? CLIENT_TLS_STRICT : CLIENT_TLS_RELAXED);
    }
    /* Baseline for IsStranded(), taken before anything can move it: after
     * wait_until_ready() returns, the ClusterMgr thread may already have
     * lost the last data node and bumped the counter, and a baseline read
     * then would absorb that loss - CONNECTED with no reachable node and
     * equal counters, which is the stranded state made undetectable. */
    NdbMutex_Lock(probeConnectionMutex);
    m_connect_count_last_healthy = ndbConnection->get_connect_count();
    NdbMutex_Unlock(probeConnectionMutex);
    retCode = ConnectToMgmd(&stopped);
    if (unlikely(stopped)) {
      NdbMutex_Unlock(connectionMutex);
      rdrs_logger::info(std::string("Stopped connecting to ") +
                        connection_string + ": shutdown in progress.");
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_RONDB_SHUTDOWN_IN_PROGRESS)));
    }
    if (unlikely(retCode != 0)) {
      RS_Status status = RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_RONDB_MGM_CONNECT_FAILED))
        + std::string(" RetCode: ") + std::to_string(retCode)
        + std::string(" Latest Error Msg: ")
        + std::string(ndbConnection->get_latest_error_msg())
        + (m_tls_search_path.empty() ? std::string() :
           std::string(". TLSSearchPath: ") + m_tls_search_path));
      NdbMutex_Unlock(connectionMutex);
      return status;
    }
    if (!m_tls_search_path.empty()) {
      const char *certificate = ndbConnection->get_tls_certificate_path();
      if (certificate != nullptr) {
        rdrs_logger::info(std::string("TLS certificate for the connections to"
                                      " RonDB: ") + certificate);
      } else {
        rdrs_logger::warn(std::string("No usable TLS certificate for the"
                                      " connections to RonDB in ") +
                          m_tls_search_path);
      }
    }
    retCode = WaitUntilReady(&stopped);
    if (unlikely(stopped)) {
      NdbMutex_Unlock(connectionMutex);
      rdrs_logger::info(std::string("Stopped waiting for the data nodes of ") +
                        connection_string + ": shutdown in progress.");
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_RONDB_SHUTDOWN_IN_PROGRESS)));
    }
    if (retCode == 1) {
      // Partial availability: at least one data node is connected but not all.
      // This is acceptable - the cluster can serve requests with partial nodes.
      rdrs_logger::warn(
        "Not all data nodes are connected, but at least one is available. "
        "Proceeding with partial cluster availability.");
    } else if (retCode != 0) {
      RS_Status status = RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_CLUSTER_NOT_READY)) +
        std::string(" RetCode: ") + std::to_string(retCode) +
        std::string(" Lastest Error: ") +
        std::to_string(ndbConnection->get_latest_error()) +
        std::string(" Lastest Error Msg: ") +
        std::string(ndbConnection->get_latest_error_msg()));
      NdbMutex_Unlock(connectionMutex);
      return status;
    }
    /* Fully up: let the probes see it. */
    NdbMutex_Lock(probeConnectionMutex);
    probeConnection = ndbConnection;
    NdbMutex_Unlock(probeConnectionMutex);
    NdbMutex_Unlock(connectionMutex);
  }
  {
    NdbMutex_Lock(connectionInfoMutex);
    stats.connection_state = CONNECTED;
    NdbMutex_Unlock(connectionInfoMutex);
  }
  rdrs_logger::info("RonDB connection and object pool initialized");
  return RS_OK;
}

bool RDRSRonDBConnection::IsStopping() const {
  return m_stop_reconnecting.load(std::memory_order_acquire) ||
         stats.is_shutting_down || stats.is_shutdown;
}

void RDRSRonDBConnection::StopReconnecting() {
  m_stop_reconnecting.store(true, std::memory_order_release);
}

int RDRSRonDBConnection::ConnectToMgmd(bool *stopped) {
  *stopped = false;
  /* As connect(connection_retries, connection_retry_delay_in_sec, 0): one
   * attempt plus connection_retries retries, connection_retry_delay_in_sec
   * apart; a negative count retries forever. connect() returns 0 when
   * connected, 1 on an error worth retrying and -1 on one that is not. */
  const int retries = static_cast<int>(connection_retries);
  for (int attempt = 0;; attempt++) {
    if (IsStopping()) {
      *stopped = true;
      return 1;
    }
    const int ret = ndbConnection->connect(0, 0, 0);
    if (ret != 1) {
      return ret;
    }
    if (retries >= 0 && attempt >= retries) {
      return ret;
    }
    for (Uint32 ms = 0; ms < connection_retry_delay_in_sec * 1000; ms += 100) {
      if (IsStopping()) {
        *stopped = true;
        return ret;
      }
      NdbSleep_MilliSleep(100);
    }
  }
}

int RDRSRonDBConnection::WaitUntilReady(bool *stopped) {
  *stopped = false;
  /* As wait_until_ready(30, 30): up to 30 s for the first data node, then
   * up to 30 s more for the others. The wait for the first node is made a
   * second at a time so that a shutdown can stop it; once a node is up,
   * the call that found it waits for the others as before. */
  int ret = -1;
  for (int second = 0; second < 30; second++) {
    if (IsStopping()) {
      *stopped = true;
      return -1;
    }
    ret = ndbConnection->wait_until_ready(1, 30);
    if (ret >= 0) {
      return ret;
    }
  }
  return ret;
}

RDRSRonDBConnection::~RDRSRonDBConnection() {
  checkMagic();

  {
    NdbMutex_Lock(connectionMutex);
    NdbMutex_Lock(connectionInfoMutex);
    require(stats.ndb_objects_created == stats.ndb_objects_deleted);
    require(stats.ndb_objects_count == 0);
    require(stats.ndb_objects_available == 0);
    require(stats.connection_state == DISCONNECTED);
    require(stats.is_shutdown);
    require(!stats.is_shutting_down);
    require(!stats.is_reconnection_in_progress);
    require(ndbConnection == nullptr);
    require(probeConnection == nullptr);
    require(reconnectionThread == nullptr);
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
  }

  magic = 0;

  NdbMutex_Destroy(connectionMutex);
  NdbMutex_Destroy(connectionInfoMutex);
  NdbMutex_Destroy(probeConnectionMutex);
}

RS_Status RDRSRonDBConnection::GetNdbObject(Ndb **ndb_object) {

  {
    bool is_shutdown;
    bool reconnection_in_progress;
    STATE connection_state = DISCONNECTED;
    {
      NdbMutex_Lock(connectionInfoMutex);
      is_shutdown = stats.is_shutdown || stats.is_shutting_down;
      reconnection_in_progress = stats.is_reconnection_in_progress;
      connection_state = stats.connection_state;
      NdbMutex_Unlock(connectionInfoMutex);
    }
    if (unlikely(is_shutdown)) {
      rdrs_logger::error(std::string(
        rdrsErrorMessage(ERROR_PROGRAMMING_CONNECTION_SHUTDOWN)));
      return RS_SERVER_ERROR(std::string(
        rdrsErrorMessage(ERROR_PROGRAMMING_CONNECTION_SHUTDOWN)));
    }
    /* Also refuse to hand out objects while a reconnection is in
     * progress: the teardown is waiting for all objects to return before
     * it deletes them together with the cluster connection. */
    if (unlikely(connection_state != CONNECTED || reconnection_in_progress)) {
      if (!reconnection_in_progress) {
        // If previous reconnection attempts have failed then
        // restart the reconnection process
        rdrs_logger::debug("GetNdbObject triggered reconnection");
        Reconnect();
      }
      rdrs_logger::warn(std::string(
        rdrsErrorMessage(ERROR_RONDB_CONNECTION_CLOSED)) + 
                           std::string(" Connection State: ") +
                           std::to_string(connection_state) +
                           std::string(" Reconnection State: ") +
                           std::to_string(reconnection_in_progress));
      return RS_SERVER_ERROR(std::string(
        rdrsErrorMessage(ERROR_RONDB_CONNECTION_CLOSED)));
    }
  }
  {
    NdbMutex_Lock(connectionMutex);
    NdbMutex_Lock(connectionInfoMutex);
    /* Re-validate under the locks: the state check above dropped its lock,
     * and a reconnection teardown may have started - or already deleted
     * ndbConnection - in between. Creating an Ndb object from a deleted
     * (or null) cluster connection is a use-after-free. */
    if (unlikely(stats.is_shutdown || stats.is_shutting_down ||
                 stats.is_reconnection_in_progress ||
                 stats.connection_state != CONNECTED ||
                 ndbConnection == nullptr)) {
      NdbMutex_Unlock(connectionMutex);
      NdbMutex_Unlock(connectionInfoMutex);
      return RS_SERVER_ERROR(std::string(
        rdrsErrorMessage(ERROR_RONDB_CONNECTION_CLOSED)));
    }
    if (unlikely(availableNdbObjects.empty())) {
      *ndb_object = new Ndb(ndbConnection);
      int retCode = (*ndb_object)->init(RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS);
      if (unlikely(retCode != 0)) {
        /* Do not track the failed object: the caller never returns it, so
         * counting it would make every later teardown wait for an object
         * that cannot come back. */
        delete *ndb_object;
        *ndb_object = nullptr;
        NdbMutex_Unlock(connectionMutex);
        NdbMutex_Unlock(connectionInfoMutex);
        return RS_SERVER_ERROR(
              std::string(rdrsErrorMessage(ERROR_NDB_OBJECT_INIT_FAILED)) +
              std::string(" RetCode: ") + std::to_string(retCode));
      }
      stats.ndb_objects_created++;
      stats.ndb_objects_count++;
      allAvailableNdbObjects.push_back(*ndb_object);
    } else {
      *ndb_object = availableNdbObjects.front();
      availableNdbObjects.pop_front();
      stats.ndb_objects_available = availableNdbObjects.size();
    }
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    return RS_OK;
  }
}

void RDRSRonDBConnection::ReturnNDBObjectToPool(Ndb *ndb_object,
                                                RS_Status *status) {
  {
    NdbMutex_Lock(connectionMutex);
    /* If the object is not tracked any more, a reconnection teardown timed
     * out waiting for it and already deleted it. Pushing the dangling
     * pointer would hand it out again later; drop it instead. */
    bool tracked = std::find(allAvailableNdbObjects.begin(),
                             allAvailableNdbObjects.end(),
                             ndb_object) != allAvailableNdbObjects.end();
    if (likely(tracked)) {
      availableNdbObjects.push_back(ndb_object);
      stats.ndb_objects_available = availableNdbObjects.size();
    }
    NdbMutex_Unlock(connectionMutex);
    if (unlikely(!tracked)) {
      rdrs_logger::error(
        "Returned NDB object is no longer tracked by the connection pool."
        " It was deleted by a reconnection. Dropping it.");
    }
  }
  if (unlikely(status != nullptr && status->http_code != SUCCESS)) {
    /* Reconnect only when this API node has lost every data node. Errors
     * on a cluster that is still reachable - single node failure,
     * timeout, overload, single user mode - must not tear down the
     * connection: long-lived event subscribers (TTL schema watcher, cache
     * watchers) only release their Ndb objects on TE_CLUSTER_FAILURE, and
     * the teardown waits for every object. */
    if (ndb_error_cluster_unavailable(status->code)) {
      rdrs_logger::error(
        "Detected connection loss. Triggering reconnection.");
      Reconnect();
    }
  }
}

int RDRSRonDBConnection::GetNumReadyDataNodes() {
  /* Health probes call this and must never wait on a rebuild or on request
   * traffic, so connectionMutex is off limits here: it is held for tens of
   * seconds across Connect()/Shutdown(), and on the request path by every
   * metadata Ndb acquisition and return. The state fields are atomics -
   * read them lock-free - and the cluster connection is reached through
   * probeConnection, whose mutex is only ever held for a pointer
   * assignment or by another probe (see its declaration). */
  {
    const bool unavailable = stats.is_shutdown || stats.is_shutting_down ||
                             stats.is_reconnection_in_progress ||
                             stats.connection_state != CONNECTED;
    if (unlikely(unavailable)) {
      return 0;
    }
  }
  /* probeConnection is null whenever the connection is not fully up, also
   * when a rebuild started right after the state check above. */
  int ready = 0;
  NdbMutex_Lock(probeConnectionMutex);
  if (likely(probeConnection != nullptr)) {
    ready = probeConnection->get_no_ready();
  }
  NdbMutex_Unlock(probeConnectionMutex);
  return ready;
}

bool RDRSRonDBConnection::IsStranded() {
  {
    /* Lock-free reads; see the stats declaration. */
    const bool going_away = IsStopping();
    const bool reconnecting = stats.is_reconnection_in_progress;
    const bool connected = stats.connection_state == CONNECTED;
    if (going_away || reconnecting) {
      return false;
    }
    if (!connected) {
      /* DISCONNECTED with no reconnection running: the previous attempt's
       * Connect() failed and cleared is_reconnection_in_progress. The same
       * state makes GetNdbObject() start a fresh attempt on the next
       * request; on an idle server this is the only place that will. */
      return true;
    }
  }
  /* Same discipline as GetNumReadyDataNodes(): never connectionMutex. No
   * published connection means a rebuild is under way, which is not the
   * stranded state. */
  bool stranded = false;
  NdbMutex_Lock(probeConnectionMutex);
  if (likely(probeConnection != nullptr)) {
    const Uint32 connect_count = probeConnection->get_connect_count();
    if (probeConnection->get_no_ready() > 0) {
      /* Reachable nodes: whatever losses the counter records are behind
       * us - either none happened, or the dictionary cache was empty at
       * the time and the NDB API reconnected by itself. Move the baseline
       * up so that recovered loss is not remembered as a mismatch and
       * later misread, during some transient zero-ready moment of a
       * partial outage, as a reason to tear down a connection that is
       * fine. */
      m_connect_count_last_healthy = connect_count;
    } else {
      /* Nothing reachable. On its own that cannot tell a partial outage in
       * progress (which the NDB API rides out) from a total one -
       * get_no_ready() has no node-group awareness. The counter can: it
       * moves only when the last node is lost. Moved since we last saw a
       * healthy node, and still nothing back, is exactly the parked
       * state. */
      stranded = connect_count != m_connect_count_last_healthy;
    }
  }
  NdbMutex_Unlock(probeConnectionMutex);
  return stranded;
}

void RDRSRonDBConnection::GetStats(RonDB_Stats &ret) {
  /* No mutex: health probes call this and must never wait (see the stats
   * declaration). ndb_objects_available is maintained at the list mutation
   * sites, so no list access is needed here. */
  ret.ndb_objects_created = stats.ndb_objects_created;
  ret.ndb_objects_deleted = stats.ndb_objects_deleted;
  ret.ndb_objects_count = stats.ndb_objects_count;
  ret.ndb_objects_available = stats.ndb_objects_available;
  ret.connection_state = stats.connection_state;
  ret.is_shutdown = stats.is_shutdown;
  ret.is_shutting_down = stats.is_shutting_down;
  ret.is_reconnection_in_progress = stats.is_reconnection_in_progress;
}

RS_Status RDRSRonDBConnection::Shutdown(bool end) {
  checkMagic();

  if (end) {
    // We are shutting down for good
    NdbMutex_Lock(connectionInfoMutex);
    stats.is_shutting_down = true;
    NdbMutex_Unlock(connectionInfoMutex);
  }

  // Wait for all NDB objects to return
  const NDB_TICKS startTime = NdbTick_getCurrentTicks();
  Uint64 msElapsed = 0;
  bool allNDBObjectsAccountedFor = false;
  do {
    size_t expectedSize = 0;
    Uint32 sizeGot = 0;
    {
      NdbMutex_Lock(connectionMutex);
      NdbMutex_Lock(connectionInfoMutex);
      sizeGot      = availableNdbObjects.size();
      expectedSize = stats.ndb_objects_created;
      NdbMutex_Unlock(connectionMutex);
      NdbMutex_Unlock(connectionInfoMutex);
    }
    if (expectedSize != sizeGot) {
      rdrs_logger::warn(
        "Waiting for all NDB objects to return before shutdown."
        " Expected Size: " + std::to_string(expectedSize) +
        " Have: " + std::to_string(sizeGot));
      NdbSleep_MilliSleep(500);
    } else {
      allNDBObjectsAccountedFor = true;
      break;
    }
    const NDB_TICKS now = NdbTick_getCurrentTicks();
    msElapsed = NdbTick_Elapsed(startTime, now).milliSec();
  } while (msElapsed < 120 * 1000);
  if (!allNDBObjectsAccountedFor) {
    rdrs_logger::error("Timed out waiting for all NDB objects.");
  } else {
    rdrs_logger::info(
      "All NDB objects are accounted for. Total objects: " +
      std::to_string(stats.ndb_objects_created));
  }

  if (end) {
    // Wait for reconnection thread to exit
    const NDB_TICKS rtStartTime = NdbTick_getCurrentTicks();
    Uint64 rtMsElapsed = 0;
    bool rtRunning;
    do {
      {
        NdbMutex_Lock(connectionInfoMutex);
        rtRunning = stats.is_reconnection_in_progress;
        NdbMutex_Unlock(connectionInfoMutex);
      }
      if (rtRunning) {
        rdrs_logger::warn(
          "Waiting for reconnection thread to exit.");
        NdbSleep_MilliSleep(500);
      } else {
        break;
      }
      const NDB_TICKS now = NdbTick_getCurrentTicks();
      rtMsElapsed = NdbTick_Elapsed(rtStartTime, now).milliSec();
    } while (rtMsElapsed < 300 * 1000);
    if (rtRunning) {
      rdrs_logger::error("Timed out waiting for reconnection thread to exit. "
                         "Proceeding with shutdown, which could cause a crash.");
    } else {
      rdrs_logger::info(
        "Reconnection thread has exited. Proceeding with shutdown.");
    }
    {
      NdbMutex_Lock(connectionMutex);
      if (reconnectionThread != nullptr) {
        void *thread_status = nullptr;
        NdbThread_WaitFor(reconnectionThread, &thread_status);
        NdbThread_Destroy(&reconnectionThread);
        reconnectionThread = nullptr;
      }
      NdbMutex_Unlock(connectionMutex);
    }
  }

  rdrs_logger::info("Shutting down RonDB connection and NDB object pool");
  {
    NdbMutex_Lock(connectionInfoMutex);
    stats.connection_state = DISCONNECTED;
    NdbMutex_Unlock(connectionInfoMutex);
  }
  {
    NdbMutex_Lock(connectionMutex);
    NdbMutex_Lock(connectionInfoMutex);
    /* Delete only the Ndb objects that were handed back. An object still
     * held by a thread that missed the wait deadline above is leaked
     * instead: deleting it under its holder is a use-after-free, and a
     * leaked object's address can never be recycled into a new Ndb
     * object, so a very late return is dropped by the tracked-check in
     * ReturnNDBObjectToPool rather than corrupting the new pool.
     *
     * Leaking the object is not by itself sufficient, because the cluster
     * connection is deleted further down and a leaked object still holds a
     * reference to it (NdbImpl::m_ndb_cluster_connection). Not missing the
     * deadline therefore rests on one invariant: a reconnection only ever
     * starts on total data-node loss (see ndb_error_cluster_unavailable),
     * and that is precisely the event that wakes every blocked NDB caller,
     * so every holder returns within seconds. Do NOT add an API that forces
     * a reconnection while the cluster is healthy - a long scan would then
     * outlive the deadline. If the two errors logged below ever show up in
     * a real log, this invariant has been broken. */
    Uint32 leakedObjects = 0;
    while (allAvailableNdbObjects.size() > 0) {
      Ndb *ndb_object = allAvailableNdbObjects.front();
      allAvailableNdbObjects.pop_front();
      bool returned = std::find(availableNdbObjects.begin(),
                                availableNdbObjects.end(),
                                ndb_object) != availableNdbObjects.end();
      if (likely(returned)) {
        delete ndb_object;
      } else {
        leakedObjects++;
      }
    }
    availableNdbObjects.clear();
    allAvailableNdbObjects.clear();

    // Clean up stats
    stats.ndb_objects_available = 0;
    stats.ndb_objects_count = 0;
    stats.ndb_objects_created = 0;
    stats.ndb_objects_deleted = 0;
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    if (unlikely(leakedObjects > 0)) {
      rdrs_logger::error(
        "Leaked " + std::to_string(leakedObjects) +
        " NDB object(s) still held by their users at teardown time.");
    }
  }
  {
    NdbMutex_Lock(connectionMutex);
    /* Take the connection away from the probes first. Once this unlock
     * returns no probe is inside it and none can enter, so the delete
     * below - which can take a long time - runs without holding the
     * probes' mutex. */
    NdbMutex_Lock(probeConnectionMutex);
    probeConnection = nullptr;
    NdbMutex_Unlock(probeConnectionMutex);
    // Delete connection
    try {
      rdrs_logger::debug("delete ndbconnection");
      delete ndbConnection;
    } catch (...) {
      rdrs_logger::warn("Exception in Shutdown");
    }
    ndbConnection = nullptr;
    NdbMutex_Unlock(connectionMutex);
  }
  {
    NdbMutex_Lock(connectionMutex);
    NdbMutex_Lock(connectionInfoMutex);
    if (end) {
      stats.is_shutdown = true;
      stats.is_shutting_down = false;
      free(connection_string);
      if (reconnectionThread != nullptr) {
        void *thread_status = nullptr;
        NdbThread_WaitFor(reconnectionThread, &thread_status);
        NdbThread_Destroy(&reconnectionThread);
        reconnectionThread = nullptr;
      }
    }
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    rdrs_logger::info("RonDB connection and NDB object pool shutdown");
    return RS_OK;
  }
}

RS_Status RDRSRonDBConnection::ReconnectHandler() {
  checkMagic();

  {
    NdbMutex_Lock(connectionInfoMutex);
    require(stats.is_reconnection_in_progress);
    NdbMutex_Unlock(connectionInfoMutex);
  }
  RS_Status status = Shutdown(false);
  if (status.http_code != SUCCESS) {
    NdbMutex_Lock(connectionInfoMutex);
    stats.is_reconnection_in_progress = false;
    NdbMutex_Unlock(connectionInfoMutex);
    return RS_SERVER_ERROR(
      "Reconnection. Shutdown failed. " + std::string("code: ") +
      std::to_string(status.code) + std::string(" Classification: ") +
      std::to_string(status.classification) + std::string(" Msg: ") +
      std::string(status.message));
  }
  status = Connect();
  if (status.http_code != SUCCESS) {
    NdbMutex_Lock(connectionInfoMutex);
    stats.is_reconnection_in_progress = false;
    NdbMutex_Unlock(connectionInfoMutex);
    return RS_SERVER_ERROR(
      "Reconnection. Connection failed. " + std::string("code: ") +
      std::to_string(status.code) + std::string(" Classification: ") +
      std::to_string(status.classification) + std::string(" Msg: ") +
      std::string(status.message));
  }
  NdbMutex_Lock(connectionInfoMutex);
  stats.is_reconnection_in_progress = false;
  NdbMutex_Unlock(connectionInfoMutex);
  return RS_OK;
}

static void *reconnect_thread_wrapper(void *arg) {
  errno = 0;
  rdrs_logger::info("Reconnection thread has started running.");
  RDRSRonDBConnection *rdrsRonDBConnection = (RDRSRonDBConnection *)arg;
  rdrsRonDBConnection->ReconnectHandler();
  return NULL;
}

static constexpr int MAX_RECONNECT_LISTENERS = 4;
static RDRSRonDBConnection::ReconnectListener
  g_reconnectListeners[MAX_RECONNECT_LISTENERS];
static std::atomic<int> g_numReconnectListeners{0};

void RDRSRonDBConnection::RegisterReconnectListener(
  ReconnectListener listener) {
  int idx = g_numReconnectListeners.load(std::memory_order_acquire);
  /* Idempotent: the caches re-register on every start (the C++ tests
   * start/stop them many times per process). */
  for (int i = 0; i < idx; i++) {
    if (g_reconnectListeners[i] == listener) {
      return;
    }
  }
  require(idx < MAX_RECONNECT_LISTENERS);
  g_reconnectListeners[idx] = listener;
  g_numReconnectListeners.store(idx + 1, std::memory_order_release);
}

static void notifyReconnectListeners() {
  int cnt = g_numReconnectListeners.load(std::memory_order_acquire);
  for (int i = 0; i < cnt; i++) {
    g_reconnectListeners[i]();
  }
}

// Note it is only public for testing
RS_Status RDRSRonDBConnection::Reconnect() {
  checkMagic();

  NdbMutex_Lock(connectionMutex);
  NdbMutex_Lock(connectionInfoMutex);
  if (stats.is_reconnection_in_progress) {
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    rdrs_logger::info(
      "Ignoring RonDB reconnection request. A reconnection request is"
      " already in progress.");
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_RONDB_RECONNECTION_IN_PROGRESS)));
  }
  if (IsStopping()) {
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    rdrs_logger::info(
      "Ignoring RonDB reconnection request during shutdown.");
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_RONDB_SHUTDOWN_IN_PROGRESS)));
  }
  stats.is_reconnection_in_progress = true;
  /* From this point on GetNdbObject() refuses to hand out objects, so any
   * object stamped with an older generation belongs to the connection
   * being torn down and must go back to the pool instead of a cache. */
  m_generation.fetch_add(1, std::memory_order_acq_rel);
  // clean previous failed/completed reconnection thread
  if (reconnectionThread != nullptr) {
    /* The previous handler has cleared is_reconnection_in_progress but its
     * thread may still be exiting; join before freeing the handle. */
    void *thread_status = nullptr;
    NdbThread_WaitFor(reconnectionThread, &thread_status);
    NdbThread_Destroy(&reconnectionThread);
    reconnectionThread = nullptr;
  }
  reconnectionThread = NdbThread_Create(reconnect_thread_wrapper,
                                        (NDB_THREAD_ARG *)this,
                                        0, // default stack size
                                        "reconnection_thread",
                                        NDB_THREAD_PRIO_MEAN);
  if (unlikely(reconnectionThread == nullptr)) {
    /* No thread will run the handler, so nothing would ever clear
     * is_reconnection_in_progress - and while it is set, GetNdbObject
     * refuses to hand out objects, /health reports unhealthy and
     * Shutdown(true) waits its full 300s. That would wedge the server
     * permanently on a transient thread-creation failure. Clear the flag so
     * the next cluster-unavailability status starts a fresh attempt.
     *
     * The generation bump above is deliberately NOT undone: it is monotonic
     * and other threads may already have read it. The only consequence is
     * that objects acquired under the previous generation are handed back to
     * the connection once instead of being re-cached.
     *
     * Returning before notifyReconnectListeners() as well: no teardown is
     * waiting for the watchers' Ndb objects, so making them drop their
     * event subscriptions would be pointless churn. */
    stats.is_reconnection_in_progress = false;
    NdbMutex_Unlock(connectionMutex);
    NdbMutex_Unlock(connectionInfoMutex);
    rdrs_logger::error(
      std::string(rdrsErrorMessage(ERROR_RONDB_RECONNECT_THREAD_FAILED)));
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_RONDB_RECONNECT_THREAD_FAILED)));
  }
  NdbMutex_Unlock(connectionMutex);
  NdbMutex_Unlock(connectionInfoMutex);
  /* Ask long-lived Ndb object holders (cache event watchers) to release
   * their objects so the teardown's wait-for-objects converges. Called
   * after unlocking: listeners only set atomic flags, but must not run
   * under our mutexes. */
  notifyReconnectListeners();
  return RS_OK;
}
