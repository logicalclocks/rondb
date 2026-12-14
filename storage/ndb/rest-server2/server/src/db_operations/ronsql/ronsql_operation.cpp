/*
 * Copyright (c) 2024, 2024, Hopsworks and/or its affiliates.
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

#include "ronsql_operation.hpp"
#include <cstring>
#include "src/capped_ostream.hpp"
#include "src/error_strings.h"
#include "storage/ndb/src/ronsql/RonSQLPreparer.hpp"
#include "storage/ndb/plugin/ndb_sleep.h"

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_RONSQL_OP 1
#endif

#ifdef DEBUG_RONSQL_OP
#define DEB_TRACE() do { \
  printf("ronsql_operation.cpp:%d\n", __LINE__); \
  fflush(stdout); \
} while (0)
#else
#define DEB_TRACE() do { } while (0)
#endif

#include "storage/ndb/src/ronsql/RonSQLPerf.hpp"

/*
 * X-14: a failure of ronsql_op that no RonSQL exception describes gets the
 * response of a RonSQLPermanentError of class INTERNAL (HTTP 500, error class
 * "internal", " Please report a bug." appended), so that RDRS goes on serving
 * other requests.
 */
static RS_Status ronsql_op_internal_error(RonSQLExecParams& params,
                                          const char* msg,
                                          int line) {
  const RonSQLErrorClass cls = RonSQLErrorClass::INTERNAL;
  const char* cls_name = ronsql_error_class_name(cls);
  const std::string what = std::string(msg) + " Please report a bug.";
  *params.err_stream << "[" << cls_name << "] " << what << "\n";
  params.error_class = cls_name;
  params.error_ndb_code = 0;
  return __RS_ERROR(ronsql_http_code_for(cls, what.c_str()), -1, -1, 0, -1,
                    std::string(rdrsErrorMessage(ERROR_RONSQL_PERMANENT)) +
                    " [" + cls_name + "] Detail: " + what,
                    line, __MYFILENAME__);
}

HTTP_CODE ronsql_http_code_for(RonSQLErrorClass cls, const char* what) {
  switch (cls) {
  case RonSQLErrorClass::SYNTAX:
  case RonSQLErrorClass::SEMANTIC:
  case RonSQLErrorClass::UNSUPPORTED:
    return CLIENT_ERROR;
  case RonSQLErrorClass::LIMIT:
    return (what != nullptr &&
            (strstr(what, "result too large") != nullptr ||
             strstr(what, "Response too large") != nullptr))
               ? PAYLOAD_TOO_LARGE : CLIENT_ERROR;
  case RonSQLErrorClass::RESOURCE:
    return SERVICE_UNAVAILABLE;
  case RonSQLErrorClass::INTERNAL:
    return SERVER_ERROR;
  case RonSQLErrorClass::TIMEOUT:
    return GATEWAY_TIMEOUT;  // RONDB-1124 B2
  case RonSQLErrorClass::CANCELLED:
    return CLIENT_CLOSED_REQUEST;  // RONDB-1124 B2
  }
  return SERVER_ERROR;
}

/*
 * RONDB-1124: the error class chooses the HTTP status.  Syntax, semantic
 * and unsupported errors are the client's (400); a result or request that
 * exceeds a size limit is 413; other limits are 400; an exhausted resource
 * is 503; a statement past its deadline is 504; an internal error stays
 * 500.  The class name prefixes the message and is exported through
 * params.error_class for the X-RonSQL-Error-Class header.
 */
static RS_Status ronsql_op_permanent_error(RonSQLExecParams& params,
                                           const RonSQLPermanentError& e,
                                           int line) {
  const char* cls = e.error_class_name();
  *params.err_stream << "[" << cls << "] Caught exception: " << e.what()
                     << "\n";
  params.error_class = cls;
  params.error_ndb_code = e.ndb_error_code();
  const HTTP_CODE http = ronsql_http_code_for(e.error_class(), e.what());
  return __RS_ERROR(http, -1, -1, e.ndb_error_code(), -1,
                    std::string(rdrsErrorMessage(ERROR_RONSQL_PERMANENT)) +
                    " [" + cls + "] Detail: " + e.what(),
                    line, __MYFILENAME__);
}

RS_Status ronsql_op(RonSQLExecParams& params) {
  std::basic_ostream<char>& err = *params.err_stream;
  static int max_attempts = 10;
  int retry_sleep_ms = 10;
  /*
   * X-7: RDRS sends the response body only after ronsql_op returns, so
   * the output of a failed attempt can be taken back.  Each retry rewinds
   * the buffer to its size before the first attempt (the JSON prologue
   * that ronsql_ctrl.cpp wrote stays), and output_discardable keeps a
   * temporary error retryable after the statement wrote output: the ",od"
   * rule is for ronsql_cli, whose stdout cannot be taken back.  A buffer
   * already over its cap is left alone: a statement that succeeds is
   * answered 413 whatever it writes, and a rewind would forget that.
   */
  CappedOStream* rewind_out = params.rewindable_out_stream;
  if (rewind_out != nullptr && rewind_out->exceeded()) {
    rewind_out = nullptr;
  }
  const size_t rewind_size = rewind_out != nullptr ? rewind_out->size() : 0;
  if (rewind_out != nullptr) {
    params.output_discardable = true;
  }
  // RONDB-1124 B3: the attempts that ran out of query memory, which have a
  // budget of their own (ronsql_is_query_memory_error).
  int memory_attempts = 0;
  for (int attempt = 0; attempt < max_attempts; attempt++) {
    bool is_last_attempt = attempt == max_attempts - 1;
    try {
      // RONDB-1124 B2: no attempt starts past the deadline or after a
      // cancel (the first one may have waited in the queue).
      ronsql_check_statement_limits(params);
      // Phase stats are last-attempt-wins: each attempt overwrites the
      // previous attempt's values; attempts records how many ran.
      STAT_COUNT(params.phase_stats, attempts, (Uint32)(attempt + 1));
      PERF_TS(t_total);
      STAT_TS(params.phase_stats, s_total);
#ifdef RONSQL_PHASE_STATS
      // Rows fetched (m3_run6_plan.md C3): the Ndb client statistic is
      // per Ndb object, and this request owns params.ndb, so the delta
      // across the attempt is this attempt's rows.
      const Uint64 s_fetched_start =
          (params.phase_stats != nullptr && params.ndb != nullptr)
              ? params.ndb->getClientStat(Ndb::ReadRowCount)
              : 0;
#endif
      RonSQLPreparer executor(params);
      PERF_TS(t_prepare_end);
      PERF_LOG("prepare (constructor)", t_total, t_prepare_end);
      STAT_TS(params.phase_stats, s_prepare_end);
      STAT_SET(params.phase_stats, prepare_us, s_total, s_prepare_end);

      DEB_TRACE();
      executor.execute();
      PERF_TS(t_exec_end);
      PERF_LOG("execute", t_prepare_end, t_exec_end);
      PERF_LOG("total (ronsql_op)", t_total, t_exec_end);
      STAT_TS(params.phase_stats, s_exec_end);
      STAT_SET(params.phase_stats, execute_us, s_prepare_end, s_exec_end);
#ifdef RONSQL_PHASE_STATS
      if (params.phase_stats != nullptr && params.ndb != nullptr) {
        params.phase_stats->rows_fetched =
            params.ndb->getClientStat(Ndb::ReadRowCount) - s_fetched_start;
      }
#endif

      DEB_TRACE();
      return RS_OK;
    }
    catch (RonSQLRateLimitError& e) {
      /*
       * RONDB-978: the caller is over its USER rate limit. Report it with the
       * same HTTP code the pk-read and scan endpoints use for the identical
       * kernel rejection (429 via __RONDB_ERROR_CODE_HTTP_CODE) instead of a
       * 500, and do not retry - the client-side backoff window outlives our
       * retry budget, so a retry would only add load to an overflowing bucket.
       */
      DEB_TRACE();
      err << "Caught RonSQLRateLimitError: " << e.what() << "\n";
      return __RS_ERROR(__RONDB_ERROR_CODE_HTTP_CODE(e.get_ndb_error_code()),
                        -1,
                        -1,
                        e.get_ndb_error_code(),
                        -1,
                        std::string(rdrsErrorMessage(ERROR_RONSQL_RATE_LIMIT)),
                        __LINE__,
                        __MYFILENAME__);
    }
    catch (RonSQLRetryableError& e) {
      DEB_TRACE();
      // Why this attempt is retried (or, on the last one, why the retries
      // ran out), for the x-ronsql-phases header.
      STAT_COUNT(params.phase_stats, retry_ndb,
                 (Uint32)(e.ndb_error_code() > 0 ? e.ndb_error_code() : 0));
      if (ronsql_is_query_memory_error(e.ndb_error_code()) &&
          ++memory_attempts >= RONSQL_QUERY_MEMORY_ATTEMPTS) {
        /*
         * RONDB-1124 B3: out of query memory again.  A statement that needs
         * more query memory than the data nodes have fails the same way
         * on every attempt and takes the free memory from every other
         * query each time, so it gets one retry, not nine.
         */
        const std::string msg =
            ronsql_query_memory_message(e.ndb_error_code(), memory_attempts);
        err << "[resource] " << msg << " Detail: " << e.what() << ".\n";
        params.error_class = "resource";
        params.error_ndb_code = e.ndb_error_code();
        return __RS_ERROR(SERVICE_UNAVAILABLE, -1, -1, e.ndb_error_code(), -1,
                          msg + " Detail: " + e.what(),
                          __LINE__, __MYFILENAME__);
      }
      /*
       * RONDB-1124 B2: the sleep before the retry, with the jitter of
       * ndb_retry_sleep() (up to twice retry_sleep_ms).  A temporary error
       * past the deadline, or one whose retry would start past it, is a
       * timeout, and a cancelled statement is not retried: the client gets
       * its answer at once, with the temporary error's code.
       */
      const unsigned sleep_ms =
          unsigned(retry_sleep_ms) + 5 * (rand() % (retry_sleep_ms / 5));
      RonSQLErrorClass limit_class;
      if (ronsql_statement_limit_passed(params,
                                        is_last_attempt ? 0 : sleep_ms,
                                        &limit_class)) {
        const RonSQLPermanentError limit_error(
            limit_class,
            ronsql_statement_limit_message(limit_class, params.timeout_ms) +
                " The last of its " + std::to_string(attempt + 1) +
                " attempts failed with a temporary error: " + e.what(),
            e.ndb_error_code());
        return ronsql_op_permanent_error(params, limit_error, __LINE__);
      }
      if (is_last_attempt) {
        /*
         * RONDB-1124: an exhausted retry budget is "try again later", not a
         * server bug: 503 Service Unavailable (was 500).
         */
        err << "[resource] Caught RonSQLRetryableError after " << max_attempts
            << " attempts: " << e.what() << ".\n";
        params.error_class = "resource";
        /*
         * X-8: the last attempt's NDB error, for X-RonSQL-NDB-Error and
         * for ReturnNdbObject, which reconnects after 4009, 4035 and 4040
         * (ndb_error_cluster_unavailable).  These are retried now, so
         * the code must survive the retries.
         */
        params.error_ndb_code = e.ndb_error_code();
        return __RS_ERROR(SERVICE_UNAVAILABLE, -1, -1,
                          e.ndb_error_code() != 0 ? e.ndb_error_code() : -1,
                          -1,
                          std::string(rdrsErrorMessage(ERROR_RONSQL_TEMPORARY)) +
                          " Detail: " + e.what(),
                          __LINE__, __MYFILENAME__);
      }
      if (rewind_out != nullptr) {
        /*
         * X-7: drop what this attempt wrote; the next one writes the
         * result again.  An attempt that went over the cap is retried
         * too: truncate() clears the flag, and the retry is capped on its
         * own (413 if it overflows again, as without the error).
         */
        rewind_out->truncate(rewind_size);
      }
      ndb_milli_sleep(sleep_ms);
      retry_sleep_ms = std::min(retry_sleep_ms * 2, 1000);
    }
    catch (RonSQLPermanentError& e) {
      return ronsql_op_permanent_error(params, e, __LINE__);
    }
    catch (...) {
      /*
       * X-14: the preparer turns every exception into one of the three types
       * above (handle_ronsql_exception), so only an exception thrown while it
       * handles another, a std::bad_alloc from the heap say, gets here. Fail
       * the request, not RDRS.
       */
      DEB_TRACE();
      return ronsql_op_internal_error(
          params, "An unexpected exception reached ronsql_op.", __LINE__);
    }
  }
  // Unreachable: every arm returns on the last attempt.
  DEB_TRACE();
  return ronsql_op_internal_error(
      params, "ronsql_op ran out of attempts without a result.", __LINE__);
}
