/*
 * Copyright (c) 2024, 2025, Hopsworks and/or its affiliates.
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

#include "ronsql_ctrl.hpp"
#include "capped_ostream.hpp"
#include "error_strings.h"
#include "rdrs_dal.hpp"
#include "json_parser.hpp"
#include <drogon/HttpTypes.h>
#include "storage/ndb/src/ronsql/RonSQLPreparer.hpp"
#include "db_operations/ronsql/ronsql_operation.hpp"
#include "storage/ndb/src/ronsql/RonSQLPerf.hpp"
#include "api_key.hpp"
#include "rate_limit.hpp"
#include <metrics.hpp>
#include "storage/ndb/src/ronsql/RdrsSchemaCache.hpp"
#include "ronsql_avro.hpp"
#include "ronsql_worker_pool.hpp"
#include <atomic>
#include <cstdio>
#include <map>
#include <memory>
#include <mutex>
#include <sstream>
#include <strings.h>
#include <NdbTick.h>

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_SQL_CTRL 1
#endif

#ifdef DEBUG_SQL_CTRL
#define DEB(...) do { \
  printf(__VA_ARGS__); \
  fflush(stdout); \
} while (0)
#define DEB_TRACE() do { \
  printf("ronsql_ctrl.cpp:%d\n", __LINE__); \
  fflush(stdout); \
} while (0)
#else
#define DEB(...) do { } while (0)
#define DEB_TRACE() do { } while (0)
#endif

using std::endl;

#ifdef RONSQL_PHASE_STATS
#define RONSQL_PHASES_HEADER "x-ronsql-phases"

/*
 * The x-ronsql-phases response header is opt-in: a client asks for it by
 * sending an x-ronsql-phases request header with any value other than "0"
 * or "false" (e.g. "x-ronsql-phases: 1").  Without it no phase timings are
 * captured (RonSQLExecParams::phase_stats stays NULL) and no header is
 * returned.
 */
/*
 * RONDB-1124 (ronsql_release_plan.md B2): the statement timeout a /ronsql
 * request asks for, in an X-RonSQL-Timeout-Ms request header (drogon
 * gives header names in lower case).  A header, not a body field: an RDRS
 * without this change answers an unknown body field with 400, but ignores
 * an unknown header.
 *  - Absent, empty or 0: RonSQL.DefaultStatementTimeoutMs.
 *  - A decimal number of milliseconds up to RonSQL.MaxStatementTimeoutMs.
 *  - Anything else fails the request with 400: class "limit" above the
 *    maximum (not clamped), "semantic" for a value that is not a number.
 */
#define RONSQL_TIMEOUT_HEADER "x-ronsql-timeout-ms"

static bool ronsql_request_timeout_ms(const drogon::HttpRequestPtr &req,
                                      Uint32 *timeout_ms,
                                      RonSQLErrorClass *cls,
                                      std::string *what) {
  const Uint32 max_ms = globalConfigs.ronsql.maxStatementTimeoutMs;
  const std::string &value = req->getHeader(RONSQL_TIMEOUT_HEADER);
  Uint64 ms = 0;
  for (size_t i = 0; i < value.size(); i++) {
    const char c = value[i];
    if (c < '0' || c > '9') {
      *cls = RonSQLErrorClass::SEMANTIC;
      *what = "The X-RonSQL-Timeout-Ms header must be a decimal number of "
              "milliseconds, not '" + value + "'.";
      return false;
    }
    ms = ms * 10 + Uint64(c - '0');
    if (ms > Uint64(max_ms)) {
      *cls = RonSQLErrorClass::LIMIT;
      *what = "The X-RonSQL-Timeout-Ms header asks for " + value +
              " ms, more than RonSQL.MaxStatementTimeoutMs (" +
              std::to_string(max_ms) + " ms).";
      return false;
    }
  }
  *timeout_ms = (ms == 0) ? globalConfigs.ronsql.defaultStatementTimeoutMs
                          : Uint32(ms);
  return true;
}

static bool ronsql_phases_requested(const drogon::HttpRequestPtr &req) {
  const std::string &value = req->getHeader(RONSQL_PHASES_HEADER);
  if (value.empty() || value == "0") return false;
  return strcasecmp(value.c_str(), "false") != 0;
}

/*
 * Serialize per-request phase timings for the x-ronsql-phases response
 * header.  All values are microseconds (last ronsql_op attempt); rows is
 * the drained row count, attempts the ronsql_op attempt count and fetched
 * the rows the NDB API received.  queue is the time the request waited
 * for a RonSQL worker, loop the REST (IO loop) thread that received it and
 * worker the RonSQL worker that ran it (from 1; 0 = ran on the IO loop,
 * RonSQL.NumThreads = 0).  close is the time spent closing scans, the
 * pushed query and the transaction (part of execute; an early scan close
 * waits for the data nodes).  retry_ndb is the NDB error code that made
 * the last retry (0 when attempts=1, or for a retry without an NDB code),
 * so a test that asserts attempts=1 can say why a retry happened.  Field
 * order and names are pinned by
 * mysql-test/suite/ronsql/t/ronsql_phase_stats and parsed by
 * tools/rondb-cli (ronsql_bench.go); a new field goes last.
 */
static std::string ronsql_phase_stats_header(const RonSQLPhaseStats& s,
                                             Uint64 queue_us,
                                             Uint32 loop,
                                             Uint32 worker) {
  char buf[512];
  snprintf(buf, sizeof(buf),
           "parse=%llu,analyze=%llu,load=%llu,plan=%llu,compile=%llu,"
           "prepare=%llu,subquery=%llu,ndbprep=%llu,send=%llu,"
           "firstbatch=%llu,drain=%llu,print=%llu,execute=%llu,"
           "rows=%llu,attempts=%u,fetched=%llu,"
           "queue=%llu,loop=%u,worker=%u,close=%llu,retry_ndb=%u",
           (unsigned long long)s.parse_us,
           (unsigned long long)s.analyze_us,
           (unsigned long long)s.load_us,
           (unsigned long long)s.plan_us,
           (unsigned long long)s.compile_us,
           (unsigned long long)s.prepare_us,
           (unsigned long long)s.subquery_us,
           (unsigned long long)s.ndbprep_us,
           (unsigned long long)s.send_us,
           (unsigned long long)s.firstbatch_us,
           (unsigned long long)s.drain_us,
           (unsigned long long)s.print_us,
           (unsigned long long)s.execute_us,
           (unsigned long long)s.rows_drained,
           (unsigned)s.attempts,
           (unsigned long long)s.rows_fetched,
           (unsigned long long)queue_us,
           (unsigned)loop,
           (unsigned)worker,
           (unsigned long long)s.close_us,
           (unsigned)s.retry_ndb);
  return std::string(buf);
}
#endif  // RONSQL_PHASE_STATS

namespace {
/*
 * RONDB-1124 (ronsql_release_plan.md B2): what a /ronsql request shares
 * with the deadline watcher of the RonSQL worker pool, which may answer it
 * first: the drogon callback, the flag that says it was called, the
 * statement's cancel flag (RonSQLExecParams::cancel) and the metrics of
 * the response the client got.  The request holds it, the watcher a weak
 * reference.  Whoever answers first (send() exchanges the flag) is the
 * one the client hears: the worker with the statement's result or error,
 * or the watcher with 504 at the deadline, while the worker still waits
 * for the data nodes (in the close of a scan, say) and then finishes the
 * cleanup without being heard.
 */
class RonSQLAnswer final : public RonSQLWorkerPool::Deadline {
 public:
  explicit RonSQLAnswer(
      std::function<void(const drogon::HttpResponsePtr &)> &&fn)
      : m_fn(std::move(fn)) {}
  // Hand resp to drogon, unless the request was answered already.  To a
  // client that went away it is dropped; the metrics count it as 499.
  void send(const drogon::HttpResponsePtr &resp) {
    if (m_answered.exchange(true, std::memory_order_acq_rel)) return;
    if (!m_client_gone.load(std::memory_order_acquire)) {
      m_metrics.responded(resp);
    }
    m_fn(resp);
  }
  bool answered() const { return m_answered.load(std::memory_order_acquire); }
  // The watcher: cancel the statement and answer 504.
  void deadline_passed() override;
  // B2.6: the connection of the request closed (the client went away, or
  // the idle close): cancel the statement.
  void connection_lost() {
    m_client_gone.store(true, std::memory_order_release);
    cancel.store(true, std::memory_order_release);
  }

  std::atomic<bool> cancel{false};
  // Set by the worker when it starts the statement, so the 504 can say
  // whether it waited in the queue.
  std::atomic<bool> started{false};
  // The statement's timeout, set before the deadline is registered.
  Uint32 timeout_ms = 0;

 private:
  std::function<void(const drogon::HttpResponsePtr &)> m_fn;
  std::atomic<bool> m_answered{false};
  std::atomic<bool> m_client_gone{false};
  // The latency from acceptance and the status class of the response the
  // client got, recorded when the last reference goes.
  RonSQLEndPointMetricsUpdater m_metrics;
};

/*
 * RONDB-1124 (ronsql_release_plan.md B2.6): the pending /ronsql requests
 * of each connection, so that a client that goes away cancels its
 * statements: the queued ones are dropped, the running ones stop at their
 * next wait for the data nodes (4044).
 *
 * Why not ask the connection: drogon's response callback holds the
 * connection strongly, so a weak_ptr to it never expires while the
 * request is pending, and its state is written by the IO loop without
 * synchronisation.  Instead drogon calls ronsql_connection_event() on the
 * IO loop when a connection closes (app().setConnectionCallback in
 * main.cc), and the requests of that connection are found here.
 *
 * Keyed by the connection's address.  Its reuse is no danger: the request
 * removes its entry when it is destroyed, and until then its callback
 * keeps the connection alive.  A multimap, as pipelined requests share a
 * connection.  An entry is only ever removed by its request.
 */
class RonSQLConnectionRegistry {
 public:
  typedef std::multimap<const trantor::TcpConnection *,
                        std::weak_ptr<RonSQLAnswer>>
      Map;
  Map::iterator add(const trantor::TcpConnection *conn,
                    const std::shared_ptr<RonSQLAnswer> &answer) {
    std::lock_guard<std::mutex> guard(m_mutex);
    m_entries.fetch_add(1, std::memory_order_relaxed);
    return m_map.emplace(conn, std::weak_ptr<RonSQLAnswer>(answer));
  }
  void remove(Map::iterator entry) {
    std::lock_guard<std::mutex> guard(m_mutex);
    m_map.erase(entry);
    m_entries.fetch_sub(1, std::memory_order_relaxed);
  }
  void disconnected(const trantor::TcpConnection *conn) {
    // Every connection of every endpoint closes through here.
    if (m_entries.load(std::memory_order_relaxed) == 0) return;
    std::lock_guard<std::mutex> guard(m_mutex);
    std::pair<Map::iterator, Map::iterator> range = m_map.equal_range(conn);
    for (Map::iterator it = range.first; it != range.second; ++it) {
      std::shared_ptr<RonSQLAnswer> answer = it->second.lock();
      if (answer != nullptr) answer->connection_lost();
    }
  }

 private:
  std::mutex m_mutex;
  Map m_map;
  std::atomic<Uint32> m_entries{0};
};

RonSQLConnectionRegistry g_ronsql_connections;

void RonSQLAnswer::deadline_passed() {
  cancel.store(true, std::memory_order_release);
  if (answered()) return;
  std::ostringstream body;
  body << "[timeout] The statement exceeded its timeout of " << timeout_ms
       << " ms";
  if (started.load(std::memory_order_acquire)) {
    body << ". It is cancelled, and stops at its next wait for the data "
            "nodes.\n";
  } else {
    body << " while it waited for one of the RonSQL.NumThreads = "
         << g_ronsql_worker_pool->num_workers()
         << " RonSQL workers, so it did not run.\n";
  }
  drogon::HttpResponsePtr resp = drogon::HttpResponse::newHttpResponse();
  resp->setStatusCode(static_cast<drogon::HttpStatusCode>(GATEWAY_TIMEOUT));
  resp->setContentTypeCodeAndCustomString(
    drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
  resp->addHeader("X-RonSQL-Error-Class", "timeout");
  resp->setBody(body.str());
  send(resp);
}

/* The drogon callback of a request, through its answer. */
class ResponseCallback {
 public:
  explicit ResponseCallback(const std::shared_ptr<RonSQLAnswer> &answer)
      : m_answer(answer) {}
  void operator()(const drogon::HttpResponsePtr &resp) {
    m_answer->send(resp);
  }
  bool called() const { return m_answer->answered(); }

 private:
  std::shared_ptr<RonSQLAnswer> m_answer;
};

/*
 * One /ronsql request, from the moment the controller accepts it until its
 * response is handed to drogon (m3_run6_plan.md B2).  RonSQLCtrl::ronsql
 * fills it on the IO loop (parse, validate, authorize); execute() runs the
 * statement and answers, on a RonSQL worker or, with RonSQL.NumThreads = 0,
 * on the IO loop.  params points into the members (sql_buffer into
 * amalloc, the two streams, operation_id into reqStruct,
 * rate_limit_identity into rl_identity, phase_stats), so a request never
 * moves: it lives on the heap and changes hands as a pointer.  The drogon
 * callback may be called from any thread; drogon queues the send onto the
 * connection's IO loop.
 */
class RonSQLRequest final : public RonSQLWorkerPool::Job {
 public:
  RonSQLRequest(std::function<void(const drogon::HttpResponsePtr &)> &&cb,
                Uint32 loop)
      : resp(drogon::HttpResponse::newHttpResponse()),
        answer(std::make_shared<RonSQLAnswer>(std::move(cb))),
        callback(answer),
        amalloc(RonSQLExecParams::ARENA_MALLOC_PAGE_SIZE),
        out_stream(globalConfigs.internal.maxRespSize),
        loop_index(loop) {}
  ~RonSQLRequest() override {
    if (deadline_watched) g_ronsql_worker_pool->remove_deadline(deadline_id);
    if (connection_watched) g_ronsql_connections.remove(connection_entry);
  }

  void run(Uint32 worker_no, Uint32 ndb_thread_index,
           Uint64 queue_us) override {
    answer->started.store(true, std::memory_order_release);
    worker = worker_no;
    queue_wait_us = queue_us;
    try {
      execute(ndb_thread_index);
    }
    catch (std::exception& e) {
      /* On the IO loop drogon's exception handler answered such a failure
       * with 500; on a worker the request has to do it itself. */
      if (!callback.called()) {
        err_stream << "[internal] Caught exception: " << e.what() << "\n";
        resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
        resp->setContentTypeCodeAndCustomString(
          drogon::CT_TEXT_PLAIN,
          "content-type: text/plain; charset=utf-8; \r\n");
        resp->addHeader("X-RonSQL-Error-Class", "internal");
        resp->setBody(err_stream.str());
        callback(resp);
      }
    }
  }
  void cancel() override {
    reply_unavailable("RDRS is shutting down, retry on another server");
  }
  // B2: answered at its deadline (or cancelled) while it waited.
  bool dropped() const override {
    return answer->cancel.load(std::memory_order_acquire);
  }

  // Run the statement with the Ndb object of ndb_thread_index and answer.
  void execute(Uint32 ndb_thread_index);
  // Answer 503 with the temporary error class "resource".
  void reply_unavailable(const std::string &why);
  // Answer a permanent error of class cls before the statement ran: the
  // status of the class, the "[<class>]" prefix and X-RonSQL-Error-Class.
  void reply_permanent(RonSQLErrorClass cls, const std::string &what);

  drogon::HttpResponsePtr resp;
  // B2: shared with the deadline watcher; also records the metrics.
  std::shared_ptr<RonSQLAnswer> answer;
  ResponseCallback callback;
  // B2: the deadline registered with the RonSQL worker pool.
  RonSQLWorkerPool::DeadlineId deadline_id;
  bool deadline_watched = false;
  // B2.6: the entry of the request in g_ronsql_connections.
  RonSQLConnectionRegistry::Map::iterator connection_entry;
  bool connection_watched = false;
  RonSQLParams reqStruct;
  ArenaMalloc amalloc;
  RonSQLExecParams params;
#ifdef RONSQL_PHASE_STATS
  RonSQLPhaseStats phase_stats;
#endif
  // AVRO() decoding (RONDB-1135); holds the prepared columns' schemas
  // until the request is done.
  RdrsRonSQLAvroDecoder avro_decoder;
  // Internal.MaxRespSize bounds the accumulated response body
  // (0 = unlimited).  The engine's printers never inspect stream state,
  // so past the cap the drain keeps running with writes silently
  // no-oped (bounded memory); the exceeded() check after ronsql_dal
  // converts that into a clean error.  The controller-written JSON
  // prologue/epilogue go through the same stream, so the cap covers
  // the whole body.
  CappedOStream out_stream;
  std::ostringstream err_stream;
  bool do_explain = false;
  // Rate limit identity (RONDB-978); outlives ronsql_dal.
  std::string rl_identity;
  const Uint32 loop_index;  // REST thread that received the request
  Uint32 worker = 0;        // RonSQL worker, 0 = executed on the IO loop
  Uint64 queue_wait_us = 0;
};

void RonSQLRequest::reply_unavailable(const std::string &why) {
  err_stream << "[resource] " << rdrsErrorMessage(ERROR_RONSQL_TEMPORARY)
             << ": " << why << ".\n";
  resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
  resp->setContentTypeCodeAndCustomString(
    drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
  resp->addHeader("X-RonSQL-Error-Class", "resource");
  resp->setBody(err_stream.str());
  callback(resp);
}

void RonSQLRequest::reply_permanent(RonSQLErrorClass cls,
                                    const std::string &what) {
  const char *cls_name = ronsql_error_class_name(cls);
  err_stream << "[" << cls_name << "] Caught exception: " << what << "\n";
  resp->setStatusCode(static_cast<drogon::HttpStatusCode>(
      ronsql_http_code_for(cls, what.c_str())));
  resp->setContentTypeCodeAndCustomString(
    drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
  resp->addHeader("X-RonSQL-Error-Class", cls_name);
  resp->setBody(err_stream.str());
  callback(resp);
}
}  // namespace

/*
 * RONDB-1124 B2.6: drogon's connection callback (main.cc).  A closed
 * connection cancels its pending /ronsql statements.
 */
void ronsql_connection_event(const trantor::TcpConnectionPtr &conn) {
  if (conn->disconnected()) {
    g_ronsql_connections.disconnected(conn.get());
  }
}

void RonSQLCtrl::ronsql(
  const drogon::HttpRequestPtr &req,
  std::function<void(const drogon::HttpResponsePtr &)> &&callback_in) {

  // RONDB-1124 B2: the statement's clock starts here, when the request
  // is accepted, so the time it waits for a RonSQL worker counts.
  const Uint64 accepted_ms = NdbTick_CurrentMillisecond();
  size_t currentThreadIndex = drogon::app().getCurrentThreadIndex();
  std::unique_ptr<RonSQLRequest> request = std::make_unique<RonSQLRequest>(
      std::move(callback_in), (Uint32)currentThreadIndex);
  // What used to live on this stack frame is owned by the request.
  drogon::HttpResponsePtr &resp = request->resp;
  auto &callback = request->callback;
  if (currentThreadIndex >= globalConfigs.rest.numThreads) {
    resp->setBody("Too many threads");
    resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
    callback(resp);
    DEB_TRACE();
    return;
  }
  {
    // RONDB-1124 B2: the statement timeout (X-RonSQL-Timeout-Ms).
    Uint32 timeout_ms = 0;
    RonSQLErrorClass cls = RonSQLErrorClass::INTERNAL;
    std::string what;
    if (!ronsql_request_timeout_ms(req, &timeout_ms, &cls, &what)) {
      request->reply_permanent(cls, what);
      DEB_TRACE();
      return;
    }
    request->params.timeout_ms = timeout_ms;
    request->params.deadline_ms = accepted_ms + timeout_ms;
    // B2: the statement is cancelled at its deadline (the watcher) or,
    // later, when its client goes away.
    request->answer->timeout_ms = timeout_ms;
    request->params.cancel = &request->answer->cancel;
  }
  JSONParser& jsonParser = jsonParsers[currentThreadIndex];

  // Store it to the first string buffer
  const char *json_str = req->getBody().data();
  DEB("JSON REQUEST: %s", json_str);

  size_t length        = req->getBody().length();
  if (length > globalConfigs.internal.maxHttpReqSize) {
    resp->setBody("Request too large");
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    DEB_TRACE();
    return;
  }
  memcpy(jsonParser.get_buffer().get(), json_str, length);

  RonSQLParams &reqStruct = request->reqStruct;

  RS_Status status = jsonParser.ronsql_parse(
      simdjson::padded_string_view(
        jsonParser.get_buffer().get(),
        length,
        globalConfigs.internal.maxHttpReqSize + simdjson::SIMDJSON_PADDING),
      reqStruct);

  if (static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK) {
    resp->setBody(std::string(status.message));
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    DEB_TRACE();
    return;
  }

  RonSQLExecParams &params = request->params;
  /* Restored after the 26.05 upmerge dropped it (the cache itself and
   * its main.cc lifecycle survived; only this handoff was lost, so
   * every query paid the ~400 µs listIndexes() slow path). */
  params.schema_cache = g_schema_cache;
  params.avro_decoder = &request->avro_decoder;
  // X-7: the body (out_stream, set below) is sent only after the
  // statement is done, so ronsql_op may rewind it to retry the statement
  // after it wrote output.
  params.rewindable_out_stream = &request->out_stream;
#ifdef RONSQL_PHASE_STATS
  // Capture phase timings only for a client that asked for them; a NULL
  // sink also tells RonSQLRequest::execute to omit the response header.
  if (ronsql_phases_requested(req)) {
    params.phase_stats = &request->phase_stats;
  }
#endif

  std::string& database = reqStruct.database;
  status = ronsql_validate_database_name(database);
  if (static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK) {
    resp->setBody(std::string(status.message));
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    DEB_TRACE();
    return;
  }

  std::ostringstream &err_stream = request->err_stream;
  status = ronsql_validate_and_init_params(reqStruct,
                                           params,
                                           &request->out_stream,
                                           &err_stream,
                                           &request->amalloc,
                                           &request->do_explain);
  if (static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK) {
    resp->setBody(std::string(status.message));
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    DEB_TRACE();
    return;
  }

  if (globalConfigs.security.apiKey.useHopsworksAPIKeys) {
    auto api_key = req->getHeader(API_KEY_NAME_LOWER_CASE);
    /*
     * Parse the query (no NDB access) to learn every table it reads -
     * FROM, JOIN, CTE bodies and subqueries - and the columns it reads from
     * each, then authorize each table against the caller's grants using
     * the same ladder as the other endpoints: full database, whole table
     * or column subset. A parse failure is reported like an execution-time
     * parse failure; the schema is never touched before authorization
     * succeeds.
     */
    try {
      RonSQLPreparer parser(params,
                            RonSQLPreparer::ParseOnly{database.c_str()});
      const DynamicArray<LexCString>& tables = parser.get_accessed_tables();
      const DynamicArray<RonSQLPreparer::AccessedColumn>& accessed_columns =
        parser.get_accessed_columns();
      std::vector<std::vector<std::string_view>> columns(tables.size());
      for (Uint32 i = 0; i < accessed_columns.size(); i++) {
        const RonSQLPreparer::AccessedColumn& col = accessed_columns[i];
        columns[col.table_idx].push_back(
          std::string_view(col.column.str, col.column.len));
      }
      std::vector<TableAccessRequest> accessReqs;
      accessReqs.reserve(tables.size() + 1);
      for (Uint32 i = 0; i < tables.size(); i++) {
        TableAccessRequest accessReq;
        accessReq.db = database;
        accessReq.table = std::string_view(tables[i].str, tables[i].len);
        accessReq.columns = &columns[i];
        accessReqs.push_back(accessReq);
      }
      if (accessReqs.empty()) {
        // A statement that parses always reads a table; should one not,
        // fail closed: only full-database access admits it.
        TableAccessRequest accessReq;
        accessReq.db = database;
        accessReqs.push_back(accessReq);
      }
      status = authenticate(api_key, accessReqs);
    }
    catch (RonSQLPermanentError& e) {
      /*
       * RONDB-1124: a parse-time rejection (a syntax error, an unsupported
       * construct the parser already knows) carries its class like an
       * execution-time one: status by class, "[<class>]" prefix and the
       * X-RonSQL-Error-Class header.
       */
      request->reply_permanent(e.error_class(), e.what());
      DEB_TRACE();
      return;
    }
    catch (std::exception& e) {
      err_stream << "[internal] Caught exception: " << e.what() << "\n";
      resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
      resp->setContentTypeCodeAndCustomString(
        drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
      resp->addHeader("X-RonSQL-Error-Class", "internal");
      resp->setBody(err_stream.str());
      callback(resp);
      DEB_TRACE();
      return;
    }
    if (static_cast<drogon::HttpStatusCode>(status.http_code) !=
          drogon::HttpStatusCode::k200OK) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode((drogon::HttpStatusCode)status.http_code);
      callback(resp);
      DEB_TRACE();
      return;
    }
    // Tag the executor's transactions with the rate limit identity
    // (RONDB-978).
    std::string &rl_identity = request->rl_identity;
    rl_identity = get_rate_limit_identity(api_key);
    if (!rl_identity.empty()) {
      params.rate_limit_identity = rl_identity.c_str();
      params.rate_limit_identity_len = (Uint32)rl_identity.size();
    }
  }

  if (g_ronsql_worker_pool == nullptr) {
    // RonSQL.NumThreads = 0: execute on this IO loop with its Ndb object.
    request->execute((Uint32)currentThreadIndex);
    return;
  }
  /*
   * RONDB-1124 B2: watch the deadline, so that the client gets its 504 at
   * the deadline even while the statement waits for the data nodes or in
   * the queue.  Before the submit: the request is not ours afterwards.
   * The request removes it when it is destroyed, also if it is rejected.
   */
  request->deadline_id = g_ronsql_worker_pool->add_deadline(
      request->params.deadline_ms, request->answer);
  request->deadline_watched = true;
  /*
   * B2.6: cancel the statement if its connection closes before it ends.
   * On the IO loop of the connection, which writes its state: a client
   * already gone cancels it now.
   */
  {
    const trantor::TcpConnectionPtr conn = req->getConnectionPtr().lock();
    if (conn != nullptr) {
      request->connection_entry =
          g_ronsql_connections.add(conn.get(), request->answer);
      request->connection_watched = true;
    }
    if (conn == nullptr || conn->disconnected()) {
      request->answer->connection_lost();
    }
  }
  /*
   * Hand the statement to a RonSQL worker, so that it does not stall the
   * other connections of this IO loop (m3_run6_plan.md B2).  Once queued,
   * the request must not be touched here any more: a worker may already
   * have answered and destroyed it.
   */
  std::unique_ptr<RonSQLWorkerPool::Job> job = std::move(request);
  RonSQLWorkerPool::SubmitResult result = g_ronsql_worker_pool->submit(job);
  if (result == RonSQLWorkerPool::SubmitResult::OK) {
    return;
  }
  RonSQLRequest *rejected = static_cast<RonSQLRequest *>(job.get());
  if (result == RonSQLWorkerPool::SubmitResult::QUEUE_FULL) {
    rejected->reply_unavailable(
        "too many RonSQL requests are waiting (RonSQL.MaxQueuedRequests = " +
        std::to_string(g_ronsql_worker_pool->max_queued()) +
        "), retry later");
  } else {
    rejected->cancel();
  }
  DEB_TRACE();
}

void RonSQLRequest::execute(Uint32 ndb_thread_index) {
  std::string& database = reqStruct.database;
  RS_Status status;
  bool json_output = params.output_format ==
                       RonSQLExecParams::OutputFormat::JSON ||
                     params.output_format ==
                       RonSQLExecParams::OutputFormat::JSON_ASCII;
  if (json_output) {
    if (reqStruct.operationId.empty()) {
      out_stream << "{\"data\":\n";
    }
    else {
      // The parser has decoded the JSON string, so escape it again.
      out_stream << "{\"operationId\": \"";
      ronsql_print_json_string(out_stream,
                               reqStruct.operationId.data(),
                               reqStruct.operationId.size(),
                               params.output_format);
      out_stream << "\",\n\"data\":\n";
    }
  }

  DEB_TRACE();
  status = ronsql_dal(database.c_str(),
                      &params,
                      ndb_thread_index);
  DEB_TRACE();

  if (json_output) {
    out_stream << "}\n";
  }

  // RONDB-1124 B4: RonSQL stops a statement whose output reaches the
  // cap (ronsql_check_output) with a 413 of its own.
  const bool stopped_at_cap =
      out_stream.exceeded() && status.http_code == PAYLOAD_TOO_LARGE;
  if (out_stream.exceeded() &&
      (static_cast<drogon::HttpStatusCode>(status.http_code) ==
         drogon::HttpStatusCode::k200OK ||
       stopped_at_cap)) {
    // Internal.MaxRespSize exceeded: the accumulated body was capped
    // (writes past the cap were dropped), so the partial output is
    // useless — discard it and fail cleanly.  A genuine execution
    // error takes precedence below instead.  The result exceeds a
    // configured limit, so this is the class "limit" and 413 like any
    // other too-large result, not a server failure (500).  Since
    // RONDB-1124 B4 RonSQL stops the statement at the next row after
    // the cap, and the message says so; a statement whose last rows
    // passed the cap ends normally and gets the message without it.
    DEB_TRACE();
    std::ostringstream msg;
    msg << "[limit] " << rdrsErrorMessage(ERROR_RESPONSE_TOO_LARGE)
        << " (Internal.MaxRespSize = "
        << globalConfigs.internal.maxRespSize
        << " bytes). Narrow the query or add LIMIT, or raise"
           " Internal.MaxRespSize in the RDRS configuration.";
    if (stopped_at_cap) {
      msg << " The statement was stopped when the response reached"
             " the limit.";
    }
    msg << "\n";
    resp->setStatusCode(
        static_cast<drogon::HttpStatusCode>(PAYLOAD_TOO_LARGE));
    resp->setContentTypeCodeAndCustomString(
      drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
    resp->addHeader("X-RonSQL-Error-Class", "limit");
    resp->setBody(msg.str());
    callback(resp);
    DEB_TRACE();
    return;
  }

  std::string out_str = out_stream.take();
  std::string err_str = err_stream.str();
  if (static_cast<drogon::HttpStatusCode>(status.http_code) ==
      drogon::HttpStatusCode::k200OK) {
#ifdef VM_TRACE
    assert(!out_str.empty() ||
           params.output_format ==
             RonSQLExecParams::OutputFormat::TEXT_NOHEADER ||
           // headers are never printed for empty result sets
           params.output_format == RonSQLExecParams::OutputFormat::TEXT
           );
#endif
    switch (params.output_format) {
    case RonSQLExecParams::OutputFormat::JSON:
      resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
      break;
    case RonSQLExecParams::OutputFormat::JSON_ASCII:
      /*
       * Although JSON is described as a text-based format, it requires the
       * UTF-8 encoding [1]. Since one cannot choose a text encoding, it may
       * be considered a binary format. Indeed, the application/json media
       * type is registerd as a binary format [2], and therefore has no
       * charset parameter. Despite this, many servers supply a
       * `charset=utf-8` parameter, including drogon [3]. The intention behind
       * RonSQLExecParams::OutputFormat::JSON_ASCII is to provide a format that
       * only uses ASCII characters, so we communicate this using a
       * `charset=US-ASCII` parameter. This may help a RonSQL aware client to
       * confirm ASCII-only content. It is not expected to cause any trouble for
       * unaware clients, as a compliant client should ignore the charset
       * parameter altogether and use utf-8 to decode the JSON object, which
       * will work since UTF-8 is backwards compatible with ASCII.
       *
       * [1] https://www.rfc-editor.org/rfc/rfc8259#section-8.1
       * [2] https://www.iana.org/assignments/media-types/application/json
       * [3] mimeTypeDatabase_ in
       *     ../../extra/drogon/drogon-<VERSION>/lib/src/HttpUtils.cc
       */
      resp->setContentTypeCodeAndCustomString(
        drogon::CT_APPLICATION_JSON,
        "content-type: application/json; charset=US-ASCII\r\n");
      break;
    case RonSQLExecParams::OutputFormat::TEXT:
      [[fallthrough]];
    case RonSQLExecParams::OutputFormat::TEXT_NOHEADER:
      if (do_explain) {
        /*
         * The text/plain media type technically requires CRLF line endings.
         * This output instead uses Unix line endings (LF). There seems to be
         * no way to specify this in the content type.
         */
        resp->setContentTypeCodeAndCustomString
          (drogon::CT_TEXT_PLAIN,
           "content-type: text/plain; charset=utf-8\r\n");
      }
      else {
        /*
         * The text/tab-separated-values media type [1] is unfortunately a
         * little lack-luster. It has no mechanism to specify whether a header
         * row is present, and also requires an "Encoding type" parameters
         * without describing it. Here we do the best we can by using the
         * parameter definitions from the specification for the text/csv media
         * type [2] instead.
         *
   * [1] https://www.iana.org/assignments/media-types/text/tab-separated-values
         * [2] https://www.iana.org/assignments/media-types/text/csv
         */
        resp->setContentTypeCodeAndCustomString
          (drogon::CT_CUSTOM,
           params.output_format == RonSQLExecParams::OutputFormat::TEXT
           ? "content-type: text/tab-separated-values; charset=utf-8;"
             " header=present\r\n"
           : "content-type: text/tab-separated-values; charset=utf-8;"
             " header=absent\r\n"
           );
      }
      break;
    default:
      /*
       * X-14: unreachable, ronsql_validate_and_init_params sets one of the
       * four formats above.  Fail the request as an internal error, as
       * ronsql_op does, instead of stopping RDRS.
       */
      DEB_TRACE();
      resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
      resp->setContentTypeCodeAndCustomString(
        drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
      resp->addHeader("X-RonSQL-Error-Class", "internal");
      resp->setBody("[internal] The RonSQL output format is unknown."
                    " Please report a bug.\n");
      callback(resp);
      return;
    }
    DEB_TRACE();
#ifdef RONSQL_PHASE_STATS
    if (params.phase_stats != nullptr) {
      resp->addHeader(RONSQL_PHASES_HEADER,
                      ronsql_phase_stats_header(phase_stats, queue_wait_us,
                                                loop_index, worker));
    }
#endif
    // Move — out_str came from CappedOStream::take(), avoiding one of
    // the full-body copies of the old ostringstream flow.
    resp->setBody(std::move(out_str));
    resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  }
  else {
    DEB_TRACE();
    /*
     * RONDB-1124: ronsql_op chooses the status from the error class - 400
     * (syntax / semantic / unsupported), 413 (too large), 429 (rate limit,
     * RONDB-978), 503 (resource, exhausted retries), 500 (internal) - and
     * exports the class and NDB error code for the headers below, so
     * clients, load balancers and alerting can tell a client mistake from
     * a server failure without parsing the body.  The body stays the
     * text/plain diagnostic, now prefixed with "[<class>]".
     */
    drogon::HttpStatusCode code =
        static_cast<drogon::HttpStatusCode>(status.http_code);
    switch (status.http_code) {
    case CLIENT_ERROR:
    case PAYLOAD_TOO_LARGE:
    case TOO_MANY_REQUESTS:
    case SERVICE_UNAVAILABLE:
    case GATEWAY_TIMEOUT:  // RONDB-1124 B2: class "timeout"
    case SERVER_ERROR:
      break;
    default:
      code = drogon::HttpStatusCode::k500InternalServerError;
    }
    resp->setStatusCode(code);
    resp->setContentTypeCodeAndCustomString(
      drogon::CT_TEXT_PLAIN, "content-type: text/plain; charset=utf-8; \r\n");
    if (params.error_class != nullptr) {
      resp->addHeader("X-RonSQL-Error-Class", params.error_class);
    }
    if (params.error_ndb_code != 0) {
      resp->addHeader("X-RonSQL-NDB-Error", std::to_string(params.error_ndb_code));
    }
    DEB_TRACE();
    resp->setBody(err_str);
  }
  DEB_TRACE();
  callback(resp);
  DEB_TRACE();
}

RS_Status ronsql_validate_database_name(std::string& database) {
  RS_Status status = validate_db_identifier(database);
  if (status.http_code != static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    if (status.code == ERROR_EMPTY_IDENTIFIER) {
      return CRS_Status(static_cast<HTTP_CODE>(
        drogon::HttpStatusCode::k400BadRequest),
        ERROR_EMPTY_IDENTIFIER, std::string(rdrsErrorMessage(ERROR_MIN_DB))).status;
    }
    if (status.code == ERROR_IDENTIFIER_TOO_LONG) {
      return CRS_Status(static_cast<HTTP_CODE>(
        drogon::HttpStatusCode::k400BadRequest),
        ERROR_MAX_DB, std::string(rdrsErrorMessage(ERROR_MAX_DB))).status;
    }
    if (status.code == ERROR_INVALID_IDENTIFIER) {
      return CRS_Status(static_cast<HTTP_CODE>(
        drogon::HttpStatusCode::k400BadRequest),
        ERROR_INVALID_IDENTIFIER, std::string(rdrsErrorMessage(ERROR_INVALID_DB_NAME))).status;
    }
    return CRS_Status(static_cast<HTTP_CODE>(
      drogon::HttpStatusCode::k400BadRequest),
      ERROR_INVALID_DB_NAME,
      (std::string(rdrsErrorMessage(ERROR_INVALID_DB_NAME)) + "; error: " + status.message).c_str()).status;
  }
  return RS_OK;
}

RS_Status ronsql_validate_and_init_params(RonSQLParams& req,
                                          RonSQLExecParams& ep,
                                          std::ostream* out_stream,
                                          std::ostringstream* err_stream,
                                          ArenaMalloc* amalloc,
                                          bool* do_explain) {
  // req.query -> ep.sql_buffer and ep.sql_len
  assert(amalloc != NULL);
  // todo-ronsql what if length is not in bytes?
  ep.sql_len = req.query.length();
  assert(ep.sql_buffer == NULL);
  ep.sql_buffer = amalloc->alloc<char>(ep.sql_len + 2);
  if(unlikely(!ep.sql_buffer)) {
    return RS_SERVER_ERROR("Out of memory");
  }
  memcpy(ep.sql_buffer, req.query.c_str(), req.query.length());
  ep.sql_buffer[ep.sql_len++] = '\0';
  ep.sql_buffer[ep.sql_len++] = '\0';
  // amalloc -> ep.amalloc
  assert(ep.amalloc == NULL);
  ep.amalloc = amalloc;
  // req.explainMode -> ep.explain_mode
  if (req.explainMode == "ALLOW") {
    ep.explain_mode = RonSQLExecParams::ExplainMode::ALLOW;
  }
  else if (req.explainMode == "FORBID") {
    ep.explain_mode = RonSQLExecParams::ExplainMode::FORBID;
  }
  else if (req.explainMode == "REQUIRE") {
    ep.explain_mode = RonSQLExecParams::ExplainMode::REQUIRE;
  }
  else if (req.explainMode == "REMOVE") {
    ep.explain_mode = RonSQLExecParams::ExplainMode::REMOVE;
  }
  else if (req.explainMode == "FORCE") {
    ep.explain_mode = RonSQLExecParams::ExplainMode::FORCE;
  }
  else {
    return RS_CLIENT_ERROR("Invalid explainMode");
  }
  // RonSQL.DynamicFirstMatch -> ep.dynamic_first_match, for a statement
  // without the DYN_FIRST_MATCH hint
  ep.dynamic_first_match = globalConfigs.ronsql.dynamicFirstMatch;
  // out_stream -> ep.out_stream
  assert(ep.out_stream == NULL);
  assert(out_stream != NULL);
  ep.out_stream = out_stream;
  // req.outputFormat -> ep.output_format
  if (req.outputFormat == "JSON") {
    ep.output_format = RonSQLExecParams::OutputFormat::JSON;
  }
  else if (req.outputFormat == "JSON_ASCII") {
    ep.output_format = RonSQLExecParams::OutputFormat::JSON_ASCII;
  }
  else if (req.outputFormat == "TEXT") {
    ep.output_format = RonSQLExecParams::OutputFormat::TEXT;
  }
  else if (req.outputFormat == "TEXT_NOHEADER") {
    ep.output_format = RonSQLExecParams::OutputFormat::TEXT_NOHEADER;
  }
  else {
    return RS_CLIENT_ERROR("Invalid outputFormat");
  }
  // err_stream -> ep.err_stream
  assert(ep.err_stream == NULL);
  assert(err_stream != NULL);
  ep.err_stream = err_stream;
  // req.operationId -> ep.operation_id
  RS_Status status = validate_operation_id(req.operationId);
  if (status.http_code !=
        static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK))
    return CRS_Status(static_cast<HTTP_CODE>(
      drogon::HttpStatusCode::k400BadRequest),
      ERROR_INVALID_OPERATION_ID,
      (std::string(rdrsErrorMessage(ERROR_INVALID_OPERATION_ID)) + "; error: " + status.message).c_str()).status;
  if (!req.operationId.empty()) {
    ep.operation_id = req.operationId.c_str();
    if (ep.output_format == RonSQLExecParams::OutputFormat::TEXT)
      return RS_CLIENT_ERROR(
        "operationId not supported with output format TEXT");
    if (ep.output_format == RonSQLExecParams::OutputFormat::TEXT_NOHEADER)
      return RS_CLIENT_ERROR(
        "operationId not supported with output format TEXT_NOHEADER");
  }
  // do_explain -> ep.do_explain
  assert(do_explain != NULL);
  ep.do_explain = do_explain;
  // Everything ok
  return RS_OK;
}
