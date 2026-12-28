/*
 * Copyright (C) 2025 Hopsworks and/or its affiliates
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

#include "ttl_purge_ctrl.hpp"
#include "admin_auth.hpp"
#include "config_structs.hpp"

#include <cstdio>
#include <cstring>
#include <drogon/HttpTypes.h>
#include <simdjson.h>
#include <EventLogger.hpp>

#include <rapidjson/document.h>
#include <rapidjson/writer.h>
#include <rapidjson/stringbuffer.h>

extern EventLogger *g_eventLogger;

// Helper to check if TTL purger is available
static bool checkPurgerAvailable(
    drogon::HttpResponsePtr &resp,
    std::function<void(const drogon::HttpResponsePtr &)> &callback) {
  if (g_ttl_purger == nullptr) {
    resp->setBody("{\"error\": \"TTL purger not initialized\"}");
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
    resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
    callback(resp);
    return false;
  }
  return true;
}

// The check for the GET endpoints. They are open unless configured otherwise,
// see .TTLPurge.ReadRequiresAuth. Returns false when it has answered the
// request, as requireAdmin() does.
static bool checkReadAccess(
    const drogon::HttpRequestPtr &req,
    const drogon::HttpResponsePtr &resp,
    const std::function<void(const drogon::HttpResponsePtr &)> &callback) {
  return !globalConfigs.ttlPurge.readRequiresAuth ||
         requireAdmin(req, resp, callback);
}

const char* TTLPurgeCtrl::stateToString(TTLPurgeStatus::State state) {
  switch (state) {
    case TTLPurgeStatus::State::kStopped:
      return "stopped";
    case TTLPurgeStatus::State::kRunning:
      return "running";
    case TTLPurgeStatus::State::kPaused:
      return "paused";
    case TTLPurgeStatus::State::kDisabled:
      return "disabled";
    case TTLPurgeStatus::State::kOutsideWindow:
      return "outside_window";
    case TTLPurgeStatus::State::kError:
      return "error";
    default:
      return "unknown";
  }
}

// "HH:MM-HH:MM" (UTC) for a configured daily active window, "" when unset
// (or out of the 0..1439 minutes-of-day range)
static std::string activeWindowToString(Int32 start_min, Int32 end_min) {
  if (start_min < 0 || start_min >= 1440 || end_min < 0 || end_min >= 1440) {
    return "";
  }
  char buf[32];
  snprintf(buf, sizeof(buf), "%02d:%02d-%02d:%02d",
           start_min / 60, start_min % 60, end_min / 60, end_min % 60);
  return buf;
}

std::string TTLPurgeCtrl::configToJson(const TTLPurgeConfig &config) {
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  doc.AddMember("enabled", config.enabled, allocator);
  doc.AddMember("min_batch_size", config.min_batch_size, allocator);
  doc.AddMember("max_batch_size", config.max_batch_size, allocator);
  doc.AddMember("sleep_interval_ms", config.sleep_interval_ms, allocator);
  doc.AddMember("reconcile_interval_sec", config.reconcile_interval_sec,
                allocator);
  std::string active_window = activeWindowToString(
      config.active_window_start_min, config.active_window_end_min);
  doc.AddMember("active_window",
      rapidjson::Value(active_window.c_str(), allocator), allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);
  return buffer.GetString();
}

std::string TTLPurgeCtrl::statusToJson(const TTLPurgeStatus &status) {
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  doc.AddMember("state",
      rapidjson::Value(stateToString(status.state), allocator), allocator);
  doc.AddMember("schema_watcher_running", status.schema_watcher_running,
                allocator);
  doc.AddMember("purge_worker_running", status.purge_worker_running, allocator);
  doc.AddMember("current_table",
      rapidjson::Value(status.current_table.c_str(), allocator), allocator);
  doc.AddMember("current_partition", status.current_partition, allocator);
  std::string active_window = activeWindowToString(
      status.active_window_start_min, status.active_window_end_min);
  doc.AddMember("active_window",
      rapidjson::Value(active_window.c_str(), allocator), allocator);
  doc.AddMember("active_window_source",
      rapidjson::Value(status.active_window_source.c_str(), allocator),
      allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);
  return buffer.GetString();
}

std::string TTLPurgeCtrl::metricsToJson(const TTLPurgeMetrics &metrics) {
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  doc.AddMember("tables_count", metrics.tables_count, allocator);
  doc.AddMember("rows_purged_total", (uint64_t)metrics.rows_purged_total,
                allocator);
  doc.AddMember("rows_purged_last_round",
                (uint64_t)metrics.rows_purged_last_round, allocator);
  doc.AddMember("last_round_duration_ms",
                (uint64_t)metrics.last_round_duration_ms, allocator);
  doc.AddMember("last_purge_time_epoch_ms",
                (uint64_t)metrics.last_purge_time_epoch_ms, allocator);
  doc.AddMember("rounds_completed", (uint64_t)metrics.rounds_completed,
                allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);
  return buffer.GetString();
}

std::string TTLPurgeCtrl::tableMetricsToJson(const TTLTableMetrics &table) {
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  doc.AddMember("database",
      rapidjson::Value(table.database.c_str(), allocator), allocator);
  doc.AddMember("table",
      rapidjson::Value(table.table.c_str(), allocator), allocator);
  doc.AddMember("table_id", table.table_id, allocator);
  doc.AddMember("ttl_sec", table.ttl_sec, allocator);
  doc.AddMember("ttl_column_no", table.ttl_column_no, allocator);
  doc.AddMember("ttl_units_per_sec", table.ttl_units_per_sec, allocator);
  doc.AddMember("current_partition", table.current_partition, allocator);
  doc.AddMember("partition_count", table.partition_count, allocator);
  doc.AddMember("current_batch_size", table.current_batch_size, allocator);
  doc.AddMember("rows_purged", (uint64_t)table.rows_purged, allocator);
  doc.AddMember("last_purge_time_epoch_ms",
                (uint64_t)table.last_purge_time_epoch_ms, allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);
  return buffer.GetString();
}

void TTLPurgeCtrl::getAll(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  TTLPurgeConfig config = g_ttl_purger->GetConfig();
  TTLPurgeStatus status = g_ttl_purger->GetStatus();
  TTLPurgeMetrics metrics = g_ttl_purger->GetMetrics();

  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  // Config object
  rapidjson::Value configObj(rapidjson::kObjectType);
  configObj.AddMember("enabled", config.enabled, allocator);
  configObj.AddMember("min_batch_size", config.min_batch_size, allocator);
  configObj.AddMember("max_batch_size", config.max_batch_size, allocator);
  configObj.AddMember("sleep_interval_ms", config.sleep_interval_ms, allocator);
  configObj.AddMember("reconcile_interval_sec", config.reconcile_interval_sec,
                      allocator);
  std::string config_active_window = activeWindowToString(
      config.active_window_start_min, config.active_window_end_min);
  configObj.AddMember("active_window",
      rapidjson::Value(config_active_window.c_str(), allocator), allocator);
  doc.AddMember("config", configObj, allocator);

  // Status object
  rapidjson::Value statusObj(rapidjson::kObjectType);
  statusObj.AddMember("state",
      rapidjson::Value(stateToString(status.state), allocator), allocator);
  statusObj.AddMember("schema_watcher_running", status.schema_watcher_running,
                      allocator);
  statusObj.AddMember("purge_worker_running", status.purge_worker_running,
                      allocator);
  statusObj.AddMember("current_table",
      rapidjson::Value(status.current_table.c_str(), allocator), allocator);
  statusObj.AddMember("current_partition", status.current_partition, allocator);
  std::string active_window = activeWindowToString(
      status.active_window_start_min, status.active_window_end_min);
  statusObj.AddMember("active_window",
      rapidjson::Value(active_window.c_str(), allocator), allocator);
  statusObj.AddMember("active_window_source",
      rapidjson::Value(status.active_window_source.c_str(), allocator),
      allocator);
  doc.AddMember("status", statusObj, allocator);

  // Metrics object
  rapidjson::Value metricsObj(rapidjson::kObjectType);
  metricsObj.AddMember("tables_count", metrics.tables_count, allocator);
  metricsObj.AddMember("rows_purged_total", (uint64_t)metrics.rows_purged_total,
                       allocator);
  metricsObj.AddMember("rows_purged_last_round",
                       (uint64_t)metrics.rows_purged_last_round, allocator);
  metricsObj.AddMember("last_round_duration_ms",
                       (uint64_t)metrics.last_round_duration_ms, allocator);
  metricsObj.AddMember("last_purge_time_epoch_ms",
                       (uint64_t)metrics.last_purge_time_epoch_ms, allocator);
  metricsObj.AddMember("rounds_completed", (uint64_t)metrics.rounds_completed,
                       allocator);
  doc.AddMember("metrics", metricsObj, allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);

  resp->setBody(buffer.GetString());
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::getConfig(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  TTLPurgeConfig config = g_ttl_purger->GetConfig();
  resp->setBody(configToJson(config));
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::updateConfig(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!requireAdmin(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  // Parse JSON body
  const std::string &body = std::string(req->getBody());
  if (body.empty()) {
    resp->setBody("{\"error\": \"Request body is empty\"}");
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  // Get current config and update with provided values
  TTLPurgeConfig config = g_ttl_purger->GetConfig();

  // Parse using simdjson
  simdjson::ondemand::parser parser;
  simdjson::padded_string padded_body(body);
  auto doc = parser.iterate(padded_body);
  if (doc.error()) {
    resp->setBody("{\"error\": \"Invalid JSON\"}");
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  // A value of the wrong type rejects the whole request: ignoring it would
  // answer 200 to a change that was not made
  std::string error;
  auto parseUint32 = [&error](auto value, const char *name, Uint32 *out) {
    auto val = value.get_uint64();
    if (val.error() || val.value_unsafe() > UINT32_MAX) {
      error = std::string(name) + " must be an integer from 0 to 4294967295";
      return;
    }
    *out = static_cast<Uint32>(val.value_unsafe());
  };
  try {
    auto obj = doc.get_object();
    for (auto field : obj) {
      std::string_view key = field.unescaped_key();
      if (key == "enabled") {
        auto val = field.value().get_bool();
        if (val.error()) {
          error = "enabled must be true or false";
        } else {
          config.enabled = val.value();
        }
      } else if (key == "min_batch_size") {
        parseUint32(field.value(), "min_batch_size", &config.min_batch_size);
      } else if (key == "max_batch_size") {
        parseUint32(field.value(), "max_batch_size", &config.max_batch_size);
      } else if (key == "sleep_interval_ms") {
        parseUint32(field.value(), "sleep_interval_ms",
                    &config.sleep_interval_ms);
      } else if (key == "reconcile_interval_sec") {
        // 0 legitimately disables periodic reconciliation
        parseUint32(field.value(), "reconcile_interval_sec",
                    &config.reconcile_interval_sec);
      } else if (key == "active_window") {
        auto val = field.value().get_string();
        bool bad = val.error();
        if (!bad) {
          std::string spec(val.value());
          if (spec.empty()) {
            // Clear the per-node window: purge around the clock (unless a
            // cluster-wide window in mysql.ttl_purge_ctrl overrides)
            config.active_window_start_min = -1;
            config.active_window_end_min = -1;
          } else {
            bad = !TTLPurge::parseActiveWindow(
                spec, &config.active_window_start_min,
                &config.active_window_end_min);
          }
        }
        if (bad) {
          error = "active_window must be a string \"HH:MM-HH:MM\" (UTC) or "
                  "empty";
        }
      }
      if (!error.empty()) {
        break;
      }
    }
  } catch (...) {
    error = "Failed to parse JSON";
  }
  if (!error.empty()) {
    sendJsonError(resp, callback, drogon::HttpStatusCode::k400BadRequest, error);
    return;
  }

  // Validate config
  if (config.min_batch_size < 1) {
    config.min_batch_size = 1;
  }
  if (config.max_batch_size < config.min_batch_size) {
    config.max_batch_size = config.min_batch_size;
  }
  if (config.sleep_interval_ms < 100) {
    config.sleep_interval_ms = 100;
  }
  // At most one day. The purge worker computes the sleep as a signed int,
  // which a larger value could overflow.
  if (config.sleep_interval_ms > 86400U * 1000) {
    config.sleep_interval_ms = 86400U * 1000;
  }
  if (config.reconcile_interval_sec > 86400) {
    config.reconcile_interval_sec = 86400;
  }

  // Apply config
  g_ttl_purger->SetConfig(config);

  // Return updated config using RapidJSON
  rapidjson::Document respDoc;
  respDoc.SetObject();
  auto& allocator = respDoc.GetAllocator();

  respDoc.AddMember("message",
      rapidjson::Value("Configuration updated", allocator), allocator);

  rapidjson::Value configObj(rapidjson::kObjectType);
  configObj.AddMember("enabled", config.enabled, allocator);
  configObj.AddMember("min_batch_size", config.min_batch_size, allocator);
  configObj.AddMember("max_batch_size", config.max_batch_size, allocator);
  configObj.AddMember("sleep_interval_ms", config.sleep_interval_ms, allocator);
  configObj.AddMember("reconcile_interval_sec", config.reconcile_interval_sec,
                      allocator);
  std::string resp_active_window = activeWindowToString(
      config.active_window_start_min, config.active_window_end_min);
  configObj.AddMember("active_window",
      rapidjson::Value(resp_active_window.c_str(), allocator), allocator);
  respDoc.AddMember("config", configObj, allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  respDoc.Accept(writer);

  resp->setBody(buffer.GetString());
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::getStatus(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  TTLPurgeStatus status = g_ttl_purger->GetStatus();
  resp->setBody(statusToJson(status));
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::getMetrics(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  TTLPurgeMetrics metrics = g_ttl_purger->GetMetrics();
  resp->setBody(metricsToJson(metrics));
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::getTables(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  // Get pagination parameters
  Uint32 offset = 0;
  Uint32 limit = 20;

  auto offsetParam = req->getParameter("offset");
  auto limitParam = req->getParameter("limit");

  if (!offsetParam.empty()) {
    try {
      offset = static_cast<Uint32>(std::stoul(offsetParam));
    } catch (...) {
      // Keep default
    }
  }
  if (!limitParam.empty()) {
    try {
      limit = static_cast<Uint32>(std::stoul(limitParam));
      if (limit > 100) limit = 100;  // Max 100 per page
      if (limit < 1) limit = 1;
    } catch (...) {
      // Keep default
    }
  }

  // Paginated fetch - only copies requested page, fixed cost
  Uint32 total = 0;
  std::vector<TTLTableMetrics> tables =
      g_ttl_purger->GetTableMetrics(offset, limit, &total);

  // Build JSON response (outside lock)
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  doc.AddMember("total", total, allocator);
  doc.AddMember("offset", offset, allocator);
  doc.AddMember("limit", limit, allocator);

  rapidjson::Value tablesArray(rapidjson::kArrayType);

  for (const auto& t : tables) {
    rapidjson::Value tableObj(rapidjson::kObjectType);

    tableObj.AddMember("database",
        rapidjson::Value(t.database.c_str(), allocator), allocator);
    tableObj.AddMember("table",
        rapidjson::Value(t.table.c_str(), allocator), allocator);
    tableObj.AddMember("table_id", t.table_id, allocator);
    tableObj.AddMember("ttl_sec", t.ttl_sec, allocator);
    tableObj.AddMember("ttl_column_no", t.ttl_column_no, allocator);
    tableObj.AddMember("ttl_units_per_sec", t.ttl_units_per_sec, allocator);
    tableObj.AddMember("current_partition", t.current_partition, allocator);
    tableObj.AddMember("partition_count", t.partition_count, allocator);
    tableObj.AddMember("current_batch_size", t.current_batch_size, allocator);
    tableObj.AddMember("rows_purged", (uint64_t)t.rows_purged, allocator);
    tableObj.AddMember("last_purge_time_epoch_ms",
                       (uint64_t)t.last_purge_time_epoch_ms, allocator);

    tablesArray.PushBack(tableObj, allocator);
  }

  doc.AddMember("tables", tablesArray, allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);

  resp->setBody(buffer.GetString());
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

void TTLPurgeCtrl::getTable(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback,
    const std::string &db,
    const std::string &table) {
  auto resp = drogon::HttpResponse::newHttpResponse();

  if (!checkReadAccess(req, resp, callback) ||
      !checkPurgerAvailable(resp, callback)) {
    return;
  }

  // Direct lookup - O(log n), copies only single entry
  TTLTableMetrics t;
  if (g_ttl_purger->GetTableMetrics(db, table, &t)) {
    // Build JSON response (outside lock)
    resp->setBody(tableMetricsToJson(t));
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
    resp->setStatusCode(drogon::HttpStatusCode::k200OK);
    callback(resp);
    return;
  }

  // Not found
  rapidjson::Document doc;
  doc.SetObject();
  auto& allocator = doc.GetAllocator();

  std::string errMsg = "Table " + db + "." + table + " not found";
  doc.AddMember("error", rapidjson::Value(errMsg.c_str(), allocator), allocator);

  rapidjson::StringBuffer buffer;
  rapidjson::Writer<rapidjson::StringBuffer> writer(buffer);
  doc.Accept(writer);

  resp->setBody(buffer.GetString());
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setStatusCode(drogon::HttpStatusCode::k404NotFound);
  callback(resp);
}
