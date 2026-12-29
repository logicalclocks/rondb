/*
 * Copyright (C) 2023, 2025 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_

#include "rdrs_dal.h"

#include <atomic>
#include <list>
#include <mutex>
#include <string>
#include <NdbApi.hpp>
#include <NdbMutex.h>
#include <util/require.h>

class RDRSRonDBConnection {
  static constexpr int MAX_PARALLEL_KEY_OPS = 1024;
  static constexpr Uint32 expectedMagic = 0x52b5cb03;

 private:
  Uint32 magic = 0;
  /* connectionMutex protects everything except stats. connectionInfoMutex
   * serializes stats WRITERS (multi-field transitions such as the
   * shutdown/reconnection handshakes stay mutually exclusive). When used in
   * combination, order of (un)locking is
   * 1) connectionMutex
   * 2) connectionInfoMutex
   *
   * stats READS need no mutex: every field is individually atomic, because
   * health probes read them and both mutexes are held for unbounded time
   * elsewhere - connectionMutex across Connect()/Shutdown() rebuilds, and
   * connectionInfoMutex across GetNdbObject()'s Ndb creation and Shutdown()'s
   * object teardown. A lock-free read may straddle a multi-field transition;
   * a health probe tolerates that. */
  NdbMutex *connectionMutex;
  NdbMutex *connectionInfoMutex;
  /* Same fields as the public RonDB_Stats (rdrs_dal.h), each atomic. Kept as
   * ONE copy - written in place by the existing code paths - rather than a
   * mutex-protected struct mirrored into atomics, so no writer can forget
   * the mirror. ndb_objects_available is maintained at the list mutation
   * sites (under connectionMutex), not recomputed from the list on read:
   * reading availableNdbObjects.size() outside connectionMutex is a race. */
  struct AtomicRonDBStats {
    std::atomic<unsigned int> ndb_objects_created{0};
    std::atomic<unsigned int> ndb_objects_deleted{0};
    std::atomic<unsigned int> ndb_objects_count{0};
    std::atomic<unsigned int> ndb_objects_available{0};
    std::atomic<STATE> connection_state{DISCONNECTED};
    std::atomic<bool> is_shutdown{false};
    std::atomic<bool> is_shutting_down{false};
    std::atomic<bool> is_reconnection_in_progress{false};
  };
  AtomicRonDBStats stats;

  Ndb_cluster_connection *ndbConnection;
  /* The probes' view of ndbConnection: GetNumReadyDataNodes() and
   * IsStranded() read the cluster connection through this pointer, under
   * probeConnectionMutex, and never take connectionMutex. That mutex is on
   * the request path - every metadata Ndb acquisition and return takes it -
   * so a probe that try-locks it starves under load and has to guess, which
   * is how a healthy but busy server came to answer /health with 503.
   *
   * Set by Connect() once the connection is fully up, cleared by Shutdown()
   * before the connection is deleted. probeConnectionMutex is a leaf: it is
   * taken inside connectionMutex, never the other way round, and every
   * holder keeps it for a pointer assignment or for one get_no_ready()
   * call. A probe can therefore lock it without ever waiting on a rebuild
   * or on request traffic. */
  NdbMutex *probeConnectionMutex;
  Ndb_cluster_connection *probeConnection;
  /* Ndb_cluster_connection::get_connect_count() as of the last time this
   * connection was seen with a reachable data node. The NDB API bumps that
   * counter exactly when this API node loses its last data node, so a
   * value that has moved since is a full loss with nothing back yet.
   * Captured before connect() - the counter cannot have moved on an
   * object no thread has started for - and advanced by IsStranded()
   * whenever it observes ready nodes, so a loss the NDB API recovered from
   * on its own does not linger as a mismatch. Protected by
   * probeConnectionMutex. */
  Uint32 m_connect_count_last_healthy;
  char *connection_string;
  Uint32 m_node_id;
  std::string m_tls_search_path;
  bool m_mgm_tls_strict;
  Uint32 connection_retries;
  Uint32 connection_retry_delay_in_sec;
  struct NdbThread *reconnectionThread;

  // This is a list of NDB objects that are available for use.
  // When a  user request an NDB object then we return an
  // NDB object from this list. When a user returns the
  // NDB object then we put it back in this list
  std::list<Ndb *> availableNdbObjects;

  // This a list of all the NDB objects whether the objects
  // are in use or not
  std::list<Ndb *> allAvailableNdbObjects;

  /* Incremented every time a reconnection starts. Ndb objects handed out
   * under an older generation belong to a connection that is being (or has
   * been) torn down and must be returned to the pool, never reused. */
  std::atomic<Uint64> m_generation{0};

  /* Set by StopReconnecting() when the process shutdown starts: from then
   * on no reconnection starts, and a Connect() in progress stops trying. */
  std::atomic<bool> m_stop_reconnecting{false};

  inline void checkMagic() { require(magic == expectedMagic); }

  /* True once the process shutdown has started: StopReconnecting() or
   * Shutdown(true). Lock-free. */
  bool IsStopping() const;

  /* The connect() and wait_until_ready() calls of Connect(), with the same
   * retries and timeouts, but made in steps that check IsStopping() in
   * between. Connect() holds connectionMutex throughout, so a reconnection
   * that was still trying when the shutdown started would otherwise keep
   * Shutdown(true) waiting for all of its attempts. Each returns the NDB
   * API's return code, and sets *stopped when the shutdown cut it short. */
  int ConnectToMgmd(bool *stopped);
  int WaitUntilReady(bool *stopped);

 public:
  RDRSRonDBConnection(const char *connection_string,
                      Uint32 node_id,
                      Uint32 connection_retries,
                      Uint32 connection_retry_delay_in_sec,
                      const char *tls_search_path,
                      bool mgm_tls_strict);
  ~RDRSRonDBConnection();

  /**
   * Connect to RonDB
   *
   * @return Status
   */
  RS_Status Connect();

  /**
   * Returns Ndb object
   *
   * New NDB object will be created if all
   * existing NDB Objects are in use
   *
   * @return Status and NDB object
   */
  RS_Status GetNdbObject(Ndb **ndb_object);

  /**
   * Return resource back to the pool.
   *
   * @param ndb_object Ndb object
   * @param status Status of last operation performed using this ndb object.
   *        It can be null
   */
  void ReturnNDBObjectToPool(Ndb *ndb_object, RS_Status *status);

  /**
   * Get status. Lock-free: safe from any thread at any time, including
   * while a rebuild holds the connection mutexes. Fields are read
   * individually, so the snapshot may straddle a transition in progress.
   */
  void GetStats(RonDB_Stats&);

  /**
   * Reconnection generation of this connection. Compare with the value
   * captured when an Ndb object was handed out to detect that the object
   * belongs to a torn-down connection.
   */
  Uint64 GetGeneration() const {
    return m_generation.load(std::memory_order_acquire);
  }

  /**
   * Number of data nodes this connection can currently reach.
   * 0 means the cluster cannot serve requests; -1 means there is no
   * usable cluster connection at all.
   */
  int GetNumReadyDataNodes();

  /**
   * Whether this connection needs a full reconnection that nothing is yet
   * running. True when a previous reconnection attempt failed and was
   * abandoned, or when the NDB API has lost every data node since it was
   * last seen with a reachable one and still reaches none: losing the last node
   * parks the NDB API in CS_waiting_for_clean_cache, where it will not
   * reconnect on its own while this process holds Ndb objects, so only
   * Reconnect() recovers it. A partial outage - some data node still
   * reachable - is not stranded: the NDB API recovers from that by itself,
   * and rebuilding would tear down a working connection.
   *
   * Unlike GetNumReadyDataNodes(), an unreadable state answers false: this
   * feeds a watchdog, and for a watchdog a spurious rebuild is the
   * expensive mistake.
   */
  bool IsStranded();

  /**
   * Callback invoked whenever a reconnection starts (any connection).
   * Long-lived Ndb object holders - the cache event watchers, which may
   * otherwise sit in pollEvents() forever if TE_CLUSTER_FAILURE is never
   * delivered - use this to release their objects so the reconnection
   * teardown converges instead of timing out and deleting Ndb objects
   * with live event operations. Listeners must be cheap and non-blocking
   * (typically: set an atomic flag).
   */
  typedef void (*ReconnectListener)();
  static void RegisterReconnectListener(ReconnectListener listener);

  /**
   * First step of the process shutdown, before the request handlers,
   * caches and background threads are stopped: no reconnection starts
   * from now on, and one in progress stops connecting. Without this, a
   * reconnection started when the cluster went away just before the
   * shutdown (the watchdog does that, and mtr stops the cluster first)
   * kept retrying against a management server that was already gone,
   * holding connectionMutex, and the shutdown waited for it until the
   * process was killed. Idempotent; lock-free.
   */
  void StopReconnecting();

  /**
   * Starts reconnection thread which calls the ReconnectHandler
   * Note: This is only made public for testing.
   *
   */
  RS_Status Reconnect();

  /**
   * Reconnection Handler
   *
   */
  RS_Status ReconnectHandler();

  /**
   * Purge. Delete all Ndb objects and shutdown connection
   * @param end If true then it will also free the memory
   * used to store nodeIds and connection string
   *
   * @return RS_Status
   */
  RS_Status Shutdown(bool end);
};
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_RDRS_RONDB_CONNECTION_
