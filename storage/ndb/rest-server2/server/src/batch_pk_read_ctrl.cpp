/*
 * Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.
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

#include "batch_pk_read_ctrl.hpp"
#include "json_parser.hpp"
#include "encoding.hpp"
#include "buffer_manager.hpp"
#include "buffer_chain.hpp"
#include "pk_data_structs.hpp"
#include "api_key.hpp"
#include "src/constants.hpp"
#include "rate_limit.hpp"
#include "name_groups.hpp"
#include "metrics.hpp"
#include "error_strings.h"

#include <algorithm>
#include <cstring>
#include <map>
#include <vector>
#include <drogon/HttpTypes.h>
#include <iostream>
#include <memory>
#include <new>
#include <simdjson.h>
#include <EventLogger.hpp>
#include <ArenaMalloc.hpp>
#include <util/require.h>

extern EventLogger *g_eventLogger;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_BPK_CTRL 1
#endif

#ifdef DEBUG_BPK_CTRL
#define DEB_BPK_CTRL(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_BPK_CTRL(...) do { } while (0)
#endif


void BatchPKReadCtrl::batchPKRead(
  const drogon::HttpRequestPtr &req,
  std::function<void(const drogon::HttpResponsePtr &)> &&callback) {

  drogon::HttpResponsePtr resp = drogon::HttpResponse::newHttpResponse();
  BatchPkReadEndPointMetricsUpdater metricsUpdater(resp);
  bool use_compressed = globalConfigs.rest.useCompression;

  size_t currentThreadIndex = drogon::app().getCurrentThreadIndex();
  if (unlikely(currentThreadIndex >= globalConfigs.rest.numThreads)) {
    resp->setBody("Too many threads");
    resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
    callback(resp);
    return;
  }
  JSONParser& jsonParser = jsonParsers[currentThreadIndex];

  // Store it to the first string buffer
  const char *json_str = req->getBody().data();
#ifdef DEBUG_BPK_CTRL
  printf("\n\n JSON REQUEST: \n %s \n", json_str);
#endif
  size_t length = req->getBody().length();
  if (unlikely(length > globalConfigs.internal.maxHttpReqSize)) {
    auto resp = drogon::HttpResponse::newHttpResponse();
    resp->setBody("Request too large");
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  jsonParser.copy_request(json_str, length);

  std::vector<PKReadParams> reqStructs;

  RS_Status status = jsonParser.batch_parse(
      simdjson::padded_string_view(jsonParser.get_buffer().get(), length,
                                   globalConfigs.internal.maxHttpReqSize +
                                   simdjson::SIMDJSON_PADDING),
      reqStructs);

  if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
      drogon::HttpStatusCode::k200OK)) {
    resp->setBody(std::string(status.message));
    /* The parser answers 400 for malformed input and 413 for a batch over
     * MaxOperationsPerBatchRequest (RONDB-1144); pass its code through. */
    resp->setStatusCode(
      static_cast<drogon::HttpStatusCode>(status.http_code));
    callback(resp);
    return;
  }
  // Validate
  std::unordered_map<std::string_view, bool> db_map;
  std::unordered_map<std::string, bool> table_map;
  std::unordered_map<std::string_view, bool> column_map;

  for (auto reqStruct : reqStructs) {
    std::string_view &db = reqStruct.path.db;
    std::string &table = reqStruct.path.table;
    db_map[db] = true;
    table_map[table] = true;
    for (auto readColumn: reqStruct.readColumns) {
      std::string_view &column = readColumn.column;
      column_map[column] = true;
    }
    for (auto filter: reqStruct.filters) {
      std::string_view column = filter.column;
      column_map[column] = true;
    }
  }
  for (auto it = db_map.begin(); it != db_map.end(); ++it) {
    auto db = it->first;
    status = validate_db_identifier(db);
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }
  for (auto it = table_map.begin(); it != table_map.end(); ++it) {
    const std::string &table = it->first;
    const std::string_view table_view = table;
    status = validate_db_identifier(table_view);
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }
  for (auto it = column_map.begin(); it != column_map.end(); ++it) {
    auto column = it->first;
    status = validate_column(column);
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }
  for (auto reqStruct : reqStructs) {
    if (reqStruct.filters.size() > 1) {
      status = reqStruct.validate_columns();
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
          drogon::HttpStatusCode::k200OK)) {
        resp->setBody(std::string(status.message));
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
    }
    status = validate_operation_id(reqStruct.operationId);
    if (unlikely(status.http_code != static_cast<HTTP_CODE>(
          drogon::HttpStatusCode::k200OK))) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }

  ArenaMalloc amalloc(256 * 1024);
  // Authenticate
  // The distinct identities the operations bill to, in first-seen order,
  // and per operation the index of its identity, set only when there is
  // more than one identity (a batch over one identity needs no per-op
  // index). Every array lives in the request's arena.
  RS_RateLimitIdentities rl_identities{};
  if (likely(globalConfigs.security.apiKey.useHopsworksAPIKeys)) {
    const std::string &api_key = req->getHeader(API_KEY_NAME_LOWER_CASE);
    // One access request per (db, table) of the batch. An operation with
    // no explicit read columns returns the whole row, so that table needs
    // a whole-table grant; otherwise the read and filter columns of all
    // operations on the table are checked.
    struct TableColumns {
      bool whole_row = false;
      std::vector<std::string_view> columns;
    };
    std::map<std::pair<std::string_view, std::string_view>,
             TableColumns> table_accesses;
    for (auto &reqStruct : reqStructs) {
      TableColumns &access =
        table_accesses[{reqStruct.path.db, reqStruct.path.table}];
      if (reqStruct.readColumns.empty()) {
        access.whole_row = true;
        continue;
      }
      for (auto &readColumn : reqStruct.readColumns) {
        access.columns.push_back(readColumn.column);
      }
      for (auto &filter : reqStruct.filters) {
        access.columns.push_back(filter.column);
      }
    }
    std::vector<TableAccessRequest> accessReqs;
    accessReqs.reserve(table_accesses.size());
    for (auto &entry : table_accesses) {
      TableAccessRequest accessReq;
      accessReq.db = entry.first.first;
      accessReq.table = entry.first.second;
      accessReq.columns = entry.second.whole_row ? nullptr
                                                 : &entry.second.columns;
      accessReqs.push_back(accessReq);
    }
    // A batch may mix databases but a transaction carries one identity, so
    // each operation is billed to the identity its own database resolves
    // to and pk_batch_read runs the operations of each identity in
    // transactions of their own. Billing the whole batch to the first
    // operation's database would let a caller meter reads of a capped
    // project under an uncapped, or unmetered, project listed first.
    // dbs holds the batch's distinct databases in first-seen order and
    // op_db each operation's index into it.
    const Uint32 noOps = (Uint32)reqStructs.size();
    RateLimitIdentity *dbs = amalloc.alloc<RateLimitIdentity>(noOps);
    Uint32 *op_db = amalloc.alloc<Uint32>(noOps);
    std::string_view *keys = amalloc.alloc<std::string_view>(noOps);
    Uint32 *slots = amalloc.alloc<Uint32>(name_group_slots(noOps));
    const char **names = amalloc.alloc<const char *>(noOps);
    unsigned int *lens = amalloc.alloc<unsigned int>(noOps);
    unsigned int *db_identity = amalloc.alloc<unsigned int>(noOps);
    unsigned int *op_identity = amalloc.alloc<unsigned int>(noOps);
    if (unlikely(dbs == nullptr || op_db == nullptr || keys == nullptr ||
                 slots == nullptr || names == nullptr || lens == nullptr ||
                 db_identity == nullptr || op_identity == nullptr)) {
      resp->setBody(
        std::string(rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
      resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
      callback(resp);
      return;
    }
    for (Uint32 i = 0; i < noOps; i++) {
      keys[i] = reqStructs[i].path.db;
    }
    const Uint32 num_dbs = group_names(keys, noOps, op_db, slots);
    for (Uint32 i = 0, next = 0; i < noOps; i++) {
      if (op_db[i] == next) {
        dbs[next++] = RateLimitIdentity{keys[i]};
      }
    }
    RateLimitIdentities rlIdentities{dbs, num_dbs};
    status = authenticate(api_key, accessReqs, &rlIdentities);
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode((drogon::HttpStatusCode)status.http_code);
      callback(resp);
      return;
    }
    // keys now holds each distinct database's identity, which
    // authenticate set in dbs.
    for (Uint32 d = 0; d < num_dbs; d++) {
      keys[d] = get_rate_limit_identity(api_key, dbs[d]);
    }
    const unsigned int num_identities =
      group_names(keys, num_dbs, db_identity, slots);
    for (Uint32 d = 0, next = 0; d < num_dbs; d++) {
      if (db_identity[d] == next) {
        names[next] = keys[d].data();
        lens[next] = (unsigned int)keys[d].size();
        next++;
      }
    }
    if (num_identities > 1 || (num_identities == 1 && lens[0] != 0)) {
      rl_identities.names = names;
      rl_identities.lens = lens;
      rl_identities.num = num_identities;
      if (num_identities > 1) {
        for (Uint32 i = 0; i < noOps; i++) {
          op_identity[i] = db_identity[op_db[i]];
        }
        rl_identities.op_identity = op_identity;
      }
    }
  }
  // Execute
  {
    auto noOps = reqStructs.size();
    /* RONDB-1144: every buffer this request takes lives in these chains
     * and is returned when they go out of scope. */
    RS_BufferChain req_chain(RS_BufferChain::REQ, noOps);
    RS_BufferChain resp_chain(RS_BufferChain::RESP, noOps);
    status = req_chain.take_first();
    if (likely(status.http_code == SUCCESS)) {
      status = resp_chain.take_first();
    }
    if (unlikely(status.http_code != SUCCESS)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
      callback(resp);
      return;
    }
    for (Uint32 i = 0; i < noOps; i++) {
      if (i > 0) {
        status = req_chain.next_op_view(
            i, native_request_upper_bound(reqStructs[i]));
        if (unlikely(status.http_code != SUCCESS)) {
          resp->setBody(std::string(status.message));
          resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
          callback(resp);
          return;
        }
      }
      RS_Buffer &view = req_chain.views()[i];
      DEB_BPK_CTRL("Request view %u: %p, size: %u", i, view.buffer, view.size);
      Uint32 consumed = 0;
      status = create_native_request(reqStructs[i], view, consumed);
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
          drogon::HttpStatusCode::k200OK)) {
        resp->setBody(std::string(status.message));
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
      /* The view's size becomes the operation request's length, as the
       * NDB layer expects; the chain keeps the real buffer size. */
      view.size = reinterpret_cast<Uint32 *>(view.buffer)[PK_REQ_LENGTH_IDX];
      req_chain.advance(consumed);
    }

    metricsUpdater.set_key_requests(noOps);

    // pk_batch_read
    status = pk_batch_read(&amalloc,
                           noOps,
                           true,
                           req_chain.views(),
                           &resp_chain,
                           currentThreadIndex,
                           &rl_identities);

    resp->setStatusCode(static_cast<drogon::HttpStatusCode>(status.http_code));

    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
        drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
    } else {
      if (use_compressed) {
        resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
      } else {
        resp->setContentTypeCode(drogon::CT_APPLICATION_OCTET_STREAM);
      }
      // convert resp to json
      std::vector<PKReadResponseJSON> responses;
      size_t calc_size_json = 20; // Batch overhead
      for (unsigned int i = 0; i < noOps; i++) {
        PKReadResponseJSON response;
        RS_Status read_status =
          process_pkread_response(&amalloc,
                                  resp_chain,
                                  i,
                                  &req_chain.views()[i],
                                  response);
        /* An internal error (it names a file) leaves the columns unset, so
         * nothing can be serialised; an operation status such as 404 can. */
        if (unlikely(read_status.err_file_name[0] != '\0')) {
          resp->setStatusCode(
            static_cast<drogon::HttpStatusCode>(read_status.http_code));
          resp->setBody(std::string(read_status.message));
          callback(resp);
          return;
        }
        calc_size_json += response.getSizeJson();
        responses.push_back(response);
      }
      /* RONDB-1144: the JSON is written straight into the response body,
       * so one copy of it exists next to the pool buffers it is read from;
       * the buffer pool's cap counts on that (see derive_max_buffers). */
      std::string json;
      try {
        json.resize(calc_size_json);
      } catch (const std::bad_alloc &) {
        resp->setBody("Malloc failure");
        resp->setStatusCode(drogon::HttpStatusCode::k500InternalServerError);
        callback(resp);
        return;
      }
      size_t size_json;
      PKReadResponseJSON::batch_to_string(responses, json.data(), size_json);
      json.resize(size_json);
#ifdef DEBUG_BPK_CTRL
      printf("Response string: len: %u, calc_len: %u: %s",
        (Uint32)size_json,
        (Uint32)calc_size_json,
        json.c_str());
#endif
      resp->setBody(std::move(json));
    }
    callback(resp);
  }
}
