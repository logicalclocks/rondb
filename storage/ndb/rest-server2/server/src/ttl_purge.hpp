/*
 * Copyright (C) 2024, 2026 Hopsworks and/or its affiliates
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_TTL_PURGE_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_TTL_PURGE_HPP_

#include <atomic>
#include <mutex>
#include <shared_mutex>
#include <thread>
#include <string>
#include <map>
#include <vector>
#include <cstdint>
#include <ctime>

#include <NdbApi.hpp>
#include <ndb_limits.h>
#include "NdbThread.h"

// Configuration structure for TTL purge
// Lock strategy: Use shared_mutex for config access
// - Purge worker: reads config once at start of each round (shared_lock)
// - API: reads with shared_lock, writes with unique_lock
// This minimizes contention: one brief shared_lock per ~1.5s round
struct TTLPurgeConfig {
  bool enabled = true;
  Uint32 min_batch_size = 5;
  Uint32 max_batch_size = 50;
  Uint32 sleep_interval_ms = 1500;
  // Periodic re-list interval (seconds) used by the schema watcher to discover
  // TTL tables created out-of-band (ndb_restore into a live cluster, NdbAPI /
  // ClusterJ) that emit no ndb_schema event, and to prune tables dropped the
  // same way. 0 disables periodic reconciliation. See SchemaWatcherJob.
  Uint32 reconcile_interval_sec = 30;
  // Per-node default daily purge active window (minutes since UTC midnight,
  // -1/-1 = none), seeded from the config file (.TTLPurge.ActiveWindow) and
  // changeable via the REST config API. A valid cluster-wide window in
  // mysql.ttl_purge_ctrl takes precedence over these.
  Int32 active_window_start_min = -1;
  Int32 active_window_end_min = -1;
};

// Runtime status for TTL purge
struct TTLPurgeStatus {
  enum class State {
    kStopped,       // Not started yet
    kRunning,       // Actively purging
    kPaused,        // Enabled but temporarily paused (e.g., no TTL tables)
    kDisabled,      // Disabled via config
    kOutsideWindow, // Enabled but outside the daily purge active window
    kError          // Error state
  };
  State state = State::kStopped;
  bool schema_watcher_running = false;
  bool purge_worker_running = false;
  std::string current_table;     // "db/table" being processed
  Uint32 current_partition = 0;
  // Effective daily purge active window, minutes since UTC midnight;
  // -1/-1 when no (valid) window is configured.
  Int32 active_window_start_min = -1;
  Int32 active_window_end_min = -1;
  // Where the effective window comes from: "" (none), "config" (per-node
  // config file / REST config API) or "ttl_purge_ctrl" (cluster-wide table)
  std::string active_window_source;
};

// Metrics for TTL purge
struct TTLPurgeMetrics {
  Uint32 tables_count = 0;
  Uint64 rows_purged_total = 0;
  Uint64 rows_purged_last_round = 0;
  Uint64 last_round_duration_ms = 0;
  Uint64 last_purge_time_epoch_ms = 0;  // Unix timestamp in milliseconds
  Uint64 rounds_completed = 0;
};

// Per-table metrics
struct TTLTableMetrics {
  std::string database;
  std::string table;
  Int32 table_id = 0;
  Uint32 ttl_sec = 0;
  Uint32 ttl_column_no = 0;
  // Units per second of a BIGINT TTL column, which holds units since 1970.
  // 0 when the TTL column is a DATETIME or TIMESTAMP.
  Uint32 ttl_units_per_sec = 0;
  Uint32 current_partition = 0;
  Uint32 partition_count = 0;
  Uint32 current_batch_size = 0;
  Uint64 rows_purged = 0;
  Uint64 last_purge_time_epoch_ms = 0;
};

class TTLPurger {
 public:
  /*
   * The schema watcher's OWN event on mysql.ndb_schema, shared by all rdrs
   * instances and never dropped by them. It must not be mysqld's
   * "REPL$mysql/ndb_schema": subscribers of that event are schema
   * distribution participants, and an NDB API client subscribing without
   * the global schema lock can be counted as a participant for a schema op
   * whose row then falls before its start epoch - the op waits out
   * ndb_schema_dist_timeout (120 s) for an ack that never comes. On a
   * separate event the watcher still sees every ndb_schema change but no
   * coordinator ever waits for it; the TTL cache is eventually consistent.
   */
  static constexpr const char* kSchemaEventName = "RDRS_TTL$mysql/ndb_schema";
  static constexpr const char* kSystemDBName = "mysql";
  static constexpr const char* kSchemaTableName = "ndb_schema";
  static constexpr const char* kTTLPurgeNodesTabName = "ttl_purge_nodes";

  /*
   * mysql.ttl_purge_ctrl is an optional, admin-created NDB table
   * (ctrl_id INT PRIMARY KEY, value INT) holding cluster-wide purge control
   * settings. Every purge worker re-reads all rows once per round, so a
   * plain SQL UPDATE takes effect within ~one round on every RDRS node:
   *   ctrl_id 1: purge window (lag) in seconds -- an expired row only
   *              becomes purgeable once it has been expired at least this
   *              long.
   *   ctrl_id 2: daily purge active-window start, minutes since UTC midnight
   *   ctrl_id 3: daily purge active-window end, minutes since UTC midnight
   * Rows 2 and 3 define the daily [start, end) interval -- wrapping past
   * midnight when start > end -- outside which the purge worker idles.
   * Both must be present and valid (0..1439, start != end) for the window
   * to take effect; otherwise the ctrl window is ignored and any per-node
   * config window (.TTLPurge.ActiveWindow / REST config API) still applies
   * -- with neither, purging runs around the clock as before.
   * In sharded mode an idle (out-of-window) node also stops refreshing its
   * mysql.ttl_purge_nodes lease, leaves the active set after kLeaseSeconds
   * and its partitions redistribute to in-window nodes.
   */
  static constexpr const char* kTTLPurgeCtrlTabName = "ttl_purge_ctrl";
  static constexpr const char* kPurgeCtrlKey = "ctrl_id";
  static constexpr const char* kPurgeCtrlValue = "value";
  static constexpr int kPurgeCtrlPurgeWindowId = 1;
  static constexpr int kPurgeCtrlActiveWinStartId = 2;
  static constexpr int kPurgeCtrlActiveWinEndId = 3;
  static constexpr Int32 kMinutesPerDay = 1440;

  static constexpr const char* kTTLPurgeIndexName = "ttl_index";
  static constexpr int kNoEventCol = 10;
  static constexpr int kLeaseSeconds = 20;
  static constexpr Uint32 kPurgeThresholdTime = 1000000;  // 1 second
  static constexpr int kMaxTrxRetryTimes = 10;
  // Default config values
  static constexpr Uint32 kDefaultMinBatchSize = 5;
  static constexpr Uint32 kDefaultMaxBatchSize = 50;
  static constexpr Uint32 kDefaultSleepIntervalMs = 1500;
  static constexpr Uint32 kBatchSizePerIncr = 5;
  // A scan returns at most the API node's BatchSize rows at once, this many
  // by default. A larger batch would never be full.
  static constexpr Uint32 kMaxScanBatchSize = DEF_BATCH_SIZE;
  // Full batches in a row a table purges from one partition before it moves
  // to the next one. Keeps a partition whose rows expire faster than they are
  // purged from holding up the table's other partitions.
  static constexpr Uint32 kMaxFullBatchesPerPartition = 1000;
  static constexpr Uint32 kDisabledCheckIntervalMs = 2000;
  static constexpr Uint32 kDefaultReconcileIntervalSec = 30;
  static constexpr const char* kEventColNames[kNoEventCol] = {
    "db",
    "name",
    "slock",
    "query",
    "node_id",
    "epoch",
    "id",
    "version",
    "type",
    "schema_op_id"
  };
  bool Init();
  static TTLPurger* CreateTTLPurger();
  bool Run();
  ~TTLPurger();
  void SchemaWatcherJob();
  void PurgeWorkerJob();

  /**
   * Ask the schema watcher to release its two Ndb objects (and its event
   * subscription) and then resubscribe. Called from the connection-level
   * reconnect listener: a reconnection teardown waits for every Ndb object
   * to be handed back, and these two are held for the whole watcher run.
   * Cheap and non-blocking - it only sets an atomic flag that the watcher
   * loop checks once per poll iteration.
   */
  void force_reconnect() { force_reconnect_ = true; }

  // Config getters/setters (thread-safe)
  TTLPurgeConfig GetConfig() const;
  void SetConfig(const TTLPurgeConfig& config);
  bool IsEnabled() const;
  void SetEnabled(bool enabled);

  // Status and metrics getters (thread-safe)
  TTLPurgeStatus GetStatus() const;
  TTLPurgeMetrics GetMetrics() const;
  // Paginated table metrics - fixed cost regardless of total tables
  std::vector<TTLTableMetrics> GetTableMetrics(Uint32 offset, Uint32 limit,
                                               Uint32* total) const;
  // Get single table metrics, returns false if not found
  bool GetTableMetrics(const std::string& db, const std::string& table,
                       TTLTableMetrics* out) const;

 private:
  TTLPurger();
  static void* _SchemaWatcherJob(void* arg);
  static void* _PurgeWorkerJob(void* arg);
  Ndb* watcher_ndb_;
  Ndb* worker_ndb_;
  std::atomic<bool> exit_;
  /* Set by the reconnect listener, consumed by the schema watcher loop:
   * unlike exit_ this only restarts the watcher (release, then resubscribe),
   * it does not stop it. */
  std::atomic<bool> force_reconnect_;

  typedef struct TTLInfo {
    Int32 table_id = 0;
    Uint32 ttl_sec = 0;
    Uint32 col_no = 0;
    // Units per second of a BIGINT TTL column, 0 for DATETIME and TIMESTAMP
    // (NdbDictionary::Table::getTTLUnitsPerSec)
    Uint32 units_per_sec = 0;
    Uint32 part_id = {0};                       // Only valid in local ttl cache
    Uint32 batch_size = {kDefaultMinBatchSize}; // Only valid in local ttl cache
    bool part_id_offset_applied = {false};      // Only valid in local ttl cache
    // Full batches in a row from part_id. Only valid in local ttl cache
    Uint32 full_batches = {0};
  } TTLInfo;
  // TTL table cache (protected by mutex_)
  // Schema watcher: updates on DDL events
  // Purge worker: copies to local cache at start of round
  std::map<std::string, TTLInfo> ttl_cache_;
  std::mutex mutex_;
  std::atomic<bool> cache_updated_;

  /*
   * LOCK ORDER (to avoid deadlocks):
   *   mutex_ → table_metrics_mutex_ → metrics_mutex_
   *
   * When acquiring multiple locks, always follow this order.
   * Current usage patterns:
   *   - Schema watcher: mutex_ → table_metrics_mutex_ (in UpdateLocalCache)
   *   - Purge worker (cache copy): mutex_ → metrics_mutex_
   *   - Purge worker (UpdateRoundMetrics): table_metrics_mutex_ → metrics_mutex_
   *   - API threads: individual locks only (no nesting)
   *
   * NEVER acquire mutex_ while holding table_metrics_mutex_ or metrics_mutex_.
   */
  bool UpdateLocalCache(const std::string& db,
                        const std::string& table,
                        const NdbDictionary::Table* tab);
  bool UpdateLocalCache(const std::string& db,
                        const std::string& table,
                        const std::string& new_table,
                        const NdbDictionary::Table* tab);

  // Outcome of a per-table dictionary fetch during discovery (init scan or
  // periodic reconcile). A single unreadable table must not stall all purging.
  enum class FetchResult {
    kOk,         // table fetched (*out set)
    kSkipTable,  // permanent/not-found failure: skip this table, keep going
    kRestart     // temporary/system failure (connection/overload): restart watcher
  };
  // setDatabaseName(db)+getTable(table) with failure classification, so a
  // broken/vanished table is skipped rather than aborting the whole scan.
  // Shared by the init scan and ReconcileTables.
  FetchResult FetchTableForDiscovery(Ndb* ndb,
                                     NdbDictionary::Dictionary* dict,
                                     const std::string& db,
                                     const std::string& table,
                                     const NdbDictionary::Table** out);
  // Periodic re-list: adds out-of-band-created TTL tables and prunes
  // out-of-band-dropped ones (neither emits an ndb_schema event). Runs on the
  // schema watcher thread; mutates ttl_cache_ under mutex_. Returns kRestart
  // if a temporary/system failure means the watcher should re-initialize.
  enum class ReconcileResult { kOk, kRestart };
  ReconcileResult ReconcileTables(NdbDictionary::Dictionary* dict);
  static char* GetEventName(
                        NdbDictionary::Event::TableEvent event_type,
                        char* name_buf);
  bool DropDBLocalCache(const std::string& db_str,
                        NdbDictionary::Dictionary* dict);

  std::atomic<bool> purge_worker_asks_for_retry_;
  bool schema_watcher_running_;
  NdbThread* schema_watcher_;

  bool GetShard(Int32* shard, Int32* n_purge_nodes, bool update_objects);
  // Cluster-wide purge control settings from mysql.ttl_purge_ctrl (see the
  // ctrl_id documentation above). Missing table/rows leave the defaults.
  // win_*_min hold the values as read (possibly invalid); use
  // HasActiveWindow() before acting on them.
  struct PurgeCtrlSettings {
    Uint32 purge_lag_sec = 0;
    Int32 win_start_min = -1;
    Int32 win_end_min = -1;
  };
  // Reads all ctrl rows in one transaction; logs value changes (settings
  // must carry the previous round's values in).
  bool GetPurgeCtrl(PurgeCtrlSettings* settings, bool update_objects);
  // True iff start/end define a usable daily window.
  static bool HasActiveWindow(Int32 start_min, Int32 end_min);
  // True when now_utc falls inside the daily [start, end) window; a window
  // with start > end wraps past midnight.
  static bool InActiveWindow(Int32 start_min, Int32 end_min, time_t now_utc);
  // minus_sec lets callers encode a past instant (now - minus_sec). The TTL
  // purge scan passes ttl_sec + purge_window to obtain the expiry threshold.
  static Int64 GetNow(unsigned char* encoded_now, bool timestamp,
                      Uint64 minus_sec = 0);
  bool UpdateLease(const unsigned char* encoded_now);
  bool IsNodeAlive(const unsigned char* encoded_last_active);
  Uint32 AdjustBatchSize(Uint32 curr_batch_size,
                         Uint32 deleted_rows,
                         Uint64 used_time,
                         Uint32 min_batch,
                         Uint32 max_batch);
  bool purge_worker_running_;
  NdbThread* purge_worker_;
  std::atomic<bool> purge_worker_exit_;
  std::map<Int32, std::map<Uint32, Int64>> purged_pos_;

  // Config (protected by config_mutex_)
  // Use shared_mutex: multiple readers (API GET, purge worker) can proceed
  // concurrently, only writers (API PUT) need exclusive access
  mutable std::shared_mutex config_mutex_;
  TTLPurgeConfig config_;

  // Status and global metrics (protected by metrics_mutex_)
  // Separate from config to avoid contention
  // API: copy out with shared_lock, build JSON outside lock
  // Purge worker: accumulate locally, update once per round with unique_lock
  mutable std::shared_mutex metrics_mutex_;
  TTLPurgeStatus status_;
  TTLPurgeMetrics metrics_;

  // Per-table metrics (protected by table_metrics_mutex_)
  // Purge worker: accumulate locally, update once per round
  mutable std::shared_mutex table_metrics_mutex_;
  std::map<std::string, TTLTableMetrics> table_metrics_;

  // Helper methods for updating status/metrics from worker threads
  void UpdateStatus(TTLPurgeStatus::State state);
  void UpdateCurrentTable(const std::string& table, Uint32 partition);
  // Publish the effective active window for the status API (-1/-1 = unset)
  void UpdateActiveWindowStatus(Int32 start_min, Int32 end_min,
                                const char* source);
  // Update all metrics at once at end of round (single lock acquisition)
  void UpdateRoundMetrics(Uint64 rows_purged_this_round, Uint64 duration_ms,
                          const std::map<std::string, TTLTableMetrics>& table_updates);
  // Cleanup stale table metrics
  void RemoveTableMetrics(const std::string& key);      // "db/table"
  void RemoveDBTableMetrics(const std::string& db);     // All tables in db
  // Update TTL fields in table_metrics_ (for immediate API visibility on ALTER)
  void UpdateTableMetricsTTL(const std::string& key, Uint32 ttl_sec,
                             Uint32 ttl_col_no, Uint32 ttl_units_per_sec);
};

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_TTL_PURGE_HPP_
