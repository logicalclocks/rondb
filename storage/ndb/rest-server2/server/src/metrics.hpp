/*
 * Copyright (C) 2024, 2025 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_METRICS_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_METRICS_HPP_

#include "rdrs_dal.h"

#include <drogon/drogon.h>
#include <drogon/HttpSimpleController.h>
#include <ndb_types.h>
#include <NdbTick.h>

#include <atomic>

// Classes for Updating the endpoints stats
class PkReadEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;

 public:
  PkReadEndPointMetricsUpdater(drogon::HttpResponsePtr response);

  ~PkReadEndPointMetricsUpdater();
};

class FsReadEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;

 public:
  FsReadEndPointMetricsUpdater(drogon::HttpResponsePtr response);

  ~FsReadEndPointMetricsUpdater();
};

class BatchPkReadEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint32 m_key_requests;

 public:
  BatchPkReadEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_key_requests(Uint32 key_requests);

  ~BatchPkReadEndPointMetricsUpdater();
};

class BatchPkDeleteEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint32 m_key_requests;

 public:
  BatchPkDeleteEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_key_requests(Uint32 key_requests);

  ~BatchPkDeleteEndPointMetricsUpdater();
};

class BatchPkWriteEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint32 m_key_requests;

 public:
  BatchPkWriteEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_key_requests(Uint32 key_requests);

  ~BatchPkWriteEndPointMetricsUpdater();
};

class BatchFsReadEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint32 m_key_requests;

 public:
  BatchFsReadEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_key_requests(Uint32 key_requests);

  ~BatchFsReadEndPointMetricsUpdater();
};

/*
 * RONDB-1124 (ronsql_release_plan.md B2): a /ronsql request is answered
 * by its worker or, at its deadline, by the deadline watcher, and can end
 * long after that answer (a worker in the close of a scan).  So the
 * updater records the response the client got and when (responded()),
 * from acceptance (construction).  A request that ended without an
 * answer, its client gone, counts as a 4xx (499).
 */
class RonSQLEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  NDB_TICKS m_end_time;

 public:
  RonSQLEndPointMetricsUpdater();
  void responded(const drogon::HttpResponsePtr &response);

  ~RonSQLEndPointMetricsUpdater();
};

class IndexScanEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint64 m_rows_fetched;

 public:
  IndexScanEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_rows_fetched(Uint64 rows_fetched);

  ~IndexScanEndPointMetricsUpdater();
};

class FeatureStoreScanEndPointMetricsUpdater {
 private:
  drogon::HttpResponsePtr m_response;
  NDB_TICKS m_start_time;
  Uint64 m_rows_fetched;
  Uint32 m_key_requests;
  bool m_fast_path;

 public:
  FeatureStoreScanEndPointMetricsUpdater(drogon::HttpResponsePtr response);
  void set_rows_fetched(Uint64 rows_fetched);
  void set_key_requests(Uint32 key_requests);
  void set_fast_path(bool fast_path);

  ~FeatureStoreScanEndPointMetricsUpdater();
};

class RondisEndPointMetricsUpdater {
 private:
  NDB_TICKS m_start_time;

 public:
  RondisEndPointMetricsUpdater();
  ~RondisEndPointMetricsUpdater();
};

class PingEndPointMetricsUpdater {
 public:
  PingEndPointMetricsUpdater();

  ~PingEndPointMetricsUpdater();
};

class HealthEndPointMetricsUpdater {
 public:
  HealthEndPointMetricsUpdater();

  ~HealthEndPointMetricsUpdater();
};

class MetricsEndPointMetricsUpdater {
 public:
  MetricsEndPointMetricsUpdater();

  ~MetricsEndPointMetricsUpdater();
};


namespace rdrs_metrics {

void initMetrics();
void writeMetrics(drogon::HttpResponsePtr resp);
void setRonDBStats();

/* RONDB-1144: the share of a cumulative total's growth that this caller
 * reports. Moves last up to total when total is larger and returns the
 * difference, else returns 0 and leaves last alone. last only ever grows,
 * so concurrent /metrics scrapes claim disjoint parts of the growth and a
 * counter fed by the result counts every event exactly once, even when a
 * scrape holds an older total than another. */
Int64 claim_counter_delta(std::atomic<Int64> &last, Int64 total);

}  // namespace rdrs_metrics

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_METRICS_HPP_
