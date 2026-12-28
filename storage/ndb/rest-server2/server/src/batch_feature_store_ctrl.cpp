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

#include "batch_feature_store_ctrl.hpp"
#include "buffer_manager.hpp"
#include "buffer_chain.hpp"
#include "constants.hpp"
#include "encoding.hpp"
#include "error_response.hpp"
#include "feature_store_ctrl.hpp"
#include "feature_store_data_structs.hpp"
#include "feature_store_error_code.hpp"
#include "json_parser.hpp"
#include "metadata.hpp"
#include "pk_data_structs.hpp"
#include "rate_limit.hpp"
#include "metrics.hpp"
#include "parallel_for.hpp"
#include "batch_progress.hpp"
#include "logger.hpp"

#include <drogon/HttpTypes.h>
#include <algorithm>
#include <atomic>
#include <exception>
#include <memory>
#include <simdjson.h>
#include <string>
#include <tuple>
#include <unordered_map>
#include <vector>
#include <EventLogger.hpp>
#include <ArenaMalloc.hpp>
#include <util/require.h>

extern EventLogger *g_eventLogger;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_BFS_CTRL 1
#endif

#ifdef DEBUG_BFS_CTRL
#define DEB_BFS_CTRL(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_BFS_CTRL(...) do { } while (0)
#endif

namespace {

/*
 * Decodes the entries of a batch feature request while NDB still reads the
 * later ones. pk_batch_read writes the responses of the operations in order
 * as their reads complete and calls ready(); their responses are parsed
 * here, on the request thread, and every entry whose reads are all in is
 * handed to the decode helpers, which work while the request thread goes
 * back to waiting for NDB. The operations of entry i are
 * [entryOpEnd[i-1], entryOpEnd[i]): getBatchPkReadParamsMultipleEntries
 * builds them in entry order.
 */
class EntryDecoder : public RS_BatchProgress {
 public:
  EntryDecoder(ArenaMalloc *amalloc,
               const RS_BufferChain &respChain,
               RS_Buffer *reqViews,
               BatchResponseJSON &responses,
               const std::vector<Uint32> &entryOpEnd,
               const std::vector<std::unordered_map<std::string,
                 std::vector<char>>> &entries,
               const metadata::FeatureViewMetadata &featureView,
               std::vector<feature_store_data_structs::FeatureStatus>
                 &batchStatus,
               std::vector<std::vector<
                 feature_store_data_structs::DetailedStatus>> &detailedStatus,
               bool includeDetailedStatus)
      : m_amalloc(amalloc), m_respChain(respChain), m_reqViews(reqViews),
        m_responses(responses), m_entryOpEnd(entryOpEnd), m_entries(entries),
        m_featureView(featureView), m_batchStatus(batchStatus),
        m_detailedStatus(detailedStatus),
        m_includeDetailedStatus(includeDetailedStatus),
        m_features(entries.size()), m_compressed(entries.size(), 1) {
    /* 0 (a small batch, or a feature view without complex features):
     * submit() decodes on the request thread, between the polls of NDB. */
    m_maxHelpers = FeatureDecodeHelpers(entries.size(), featureView);
  }

  ~EntryDecoder() override { waitAllNoThrow(); }

  void restart() override {
    if (unlikely(rdrs_test_fail_batch_while_decoding())) {
      const Uint32 still = pending();
      if (still > 0) {
        rdrs_logger::warn("RDRS_TEST_FAIL_BATCH_WHILE_DECODING: the retry "
                          "waits for " +
                          std::to_string(still) + " entries still decoding");
      }
    }
    waitAllNoThrow();
    m_processed = 0;
    m_nextEntry = 0;
    m_decoded.store(0, std::memory_order_relaxed);
    m_failed = false;
    m_exception = nullptr;
  }

  void ready(Uint32 done) override {
    if (m_failed) return;
    /* This runs inside pk_batch_read: an exception (out of memory) must
     * not unwind through it, or the NDB object and its transactions are
     * never given back. finish() rethrows it. */
    RS_Status status;
    try {
      status = process_responses(m_amalloc, m_respChain, m_reqViews,
                                 m_processed, done, m_responses);
    } catch (...) {
      if (m_exception == nullptr) m_exception = std::current_exception();
      m_failed = true;
      return;
    }
    if (unlikely(status.err_file_name[0] != '\0')) {
      m_failed = true;
      m_error = status;
      return;
    }
    m_processed = done;
    std::size_t end = m_nextEntry;
    while (end < m_entryOpEnd.size() && m_entryOpEnd[end] <= done) end++;
    if (end == m_nextEntry) return;
    const std::size_t first = m_nextEntry;
    m_nextEntry = end;
    auto decodeRange = [this, first](std::size_t b, std::size_t e) {
      decode(first + b, first + e);
      m_decoded.fetch_add(e - b, std::memory_order_relaxed);
    };
    /* As above: finish() rethrows an exception, after pk_batch_read
     * returned, where decoding used to throw. The task's slot is allocated
     * before the task is submitted: a submitted task that is not in
     * m_tasks would run on after this decoder is gone. Every task shares
     * the first one's helpers, so m_maxHelpers caps the request. */
    try {
      m_tasks.emplace_back();
      m_tasks.back() = rdrs_parallel::submit(end - first, kFeatureDecodeGrain,
                                             decodeRange, m_maxHelpers,
                                             m_firstTask);
      if (m_firstTask == nullptr) m_firstTask = m_tasks.back();
    } catch (...) {
      if (m_exception == nullptr) m_exception = std::current_exception();
    }
  }

  Uint32 pending() const override {
    return static_cast<Uint32>(
      m_nextEntry - m_decoded.load(std::memory_order_relaxed));
  }

  /* After pk_batch_read succeeded: wait for the decoding still running and
   * hand over the feature values. */
  RS_Status finish(std::vector<std::vector<std::vector<char>>> &features,
                   bool &use_compressed) {
    for (auto &task : m_tasks) rdrs_parallel::wait(task);
    m_tasks.clear();
    m_firstTask = nullptr;
    if (m_exception != nullptr) std::rethrow_exception(m_exception);
    if (m_failed) return m_error;
    for (char compressed : m_compressed) {
      if (!compressed) use_compressed = false;
    }
    features = std::move(m_features);
    return CRS_Status::SUCCESS.status;
  }

 private:
  void waitAllNoThrow() {
    for (auto &task : m_tasks) {
      try {
        rdrs_parallel::wait(task);
      } catch (...) {
      }
    }
    m_tasks.clear();
    m_firstTask = nullptr;
  }

  /* Each entry writes only its own slots. */
  void decode(std::size_t begin, std::size_t end) {
    for (std::size_t i = begin; i < end; ++i) {
      const Uint32 opBegin = i == 0 ? 0 : m_entryOpEnd[i - 1];
      const Uint32 opEnd = m_entryOpEnd[i];
      std::vector<PKReadResponseWithCodeJSON> subResponses;
      subResponses.reserve(opEnd - opBegin);
      for (Uint32 op = opBegin; op < opEnd; op++) {
        PKReadResponseWithCodeJSON &response = m_responses.SubResponse(op);
        std::string_view operationId = response.getBody().getOperationID();
        // Skip invalid/uninitialized responses (e.g., when spine FGs are
        // skipped)
        if (operationId.empty()) continue;
        /* "<entry>|<feature group key>": keep the feature group key */
        response.setOperationId(
            operationId.substr(operationId.find(SEQUENCE_SEPARATOR) + 1));
        subResponses.push_back(std::move(response));
      }
      if (subResponses.empty()) continue;
      bool compressed = true;
      auto result = GetFeatureValues(subResponses, m_entries[i], m_featureView,
                                     m_includeDetailedStatus, compressed);
      m_features[i] = std::move(std::get<0>(result));
      m_batchStatus[i] = std::get<1>(result);
      if (m_includeDetailedStatus) {
        m_detailedStatus[i] = std::move(std::get<2>(result));
      }
      m_compressed[i] = compressed;
    }
  }

  ArenaMalloc *m_amalloc;
  const RS_BufferChain &m_respChain;
  RS_Buffer *m_reqViews;
  BatchResponseJSON &m_responses;
  const std::vector<Uint32> &m_entryOpEnd;
  const std::vector<std::unordered_map<std::string, std::vector<char>>>
    &m_entries;
  const metadata::FeatureViewMetadata &m_featureView;
  std::vector<feature_store_data_structs::FeatureStatus> &m_batchStatus;
  std::vector<std::vector<feature_store_data_structs::DetailedStatus>>
    &m_detailedStatus;
  const bool m_includeDetailedStatus;
  std::vector<std::vector<std::vector<char>>> m_features;
  std::vector<char> m_compressed;
  std::size_t m_maxHelpers = 0;
  Uint32 m_processed = 0;       // responses parsed: [0, m_processed)
  std::size_t m_nextEntry = 0;  // entries handed to decoding
  std::atomic<std::size_t> m_decoded{0};  // of those, entries decoded
  bool m_failed = false;
  RS_Status m_error = CRS_Status::SUCCESS.status;
  std::exception_ptr m_exception;
  std::vector<rdrs_parallel::Task> m_tasks;
  rdrs_parallel::Task m_firstTask;  // the first task given to the helpers
};

}  // namespace

void BatchFeatureStoreCtrl::batch_featureStore(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback) {

  /**
   * Processing a Feature Store REST API request goes through a pipeline.
   * It is very similar to the handling of non-batched requests, but has
   * some handling that requires handling multiple values.
   *
   * The pipeline steps are:
   * 1. Receive the HTTP request from Drogon
   * 2. Parse the JSON request using simdjson
   * 3. Get the Feature Store metadata from the FS metadata cache
   * 4. Validate the primary keys
   * 5. Validate the passed features (Optional)
   * 6. Validate the Hopsworks API key in API Key cache
   * 7. Get and validate the columns to read
   * 8. Prepare the HTTP response packet
   * 9. Perform the batched PK read
   * 10. Process the response
   * 11. Convert response to JSON
   * 12. Get Feature values
   * 13. Fill passed features into response
   * 14. Callback to Drogon to send response HTTP packet
   */

  bool use_compressed = globalConfigs.rest.useCompression;
  drogon::HttpResponsePtr resp = drogon::HttpResponse::newHttpResponse();
  BatchFsReadEndPointMetricsUpdater metricsUpdater(resp);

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
  DEB_BFS_CTRL("\n\n JSON REQUEST: \n %s \n", json_str);
  size_t length = req->getBody().length();
  if (unlikely(length > globalConfigs.internal.maxHttpReqSize)) {
    auto resp = drogon::HttpResponse::newHttpResponse();
    resp->setBody("Request too large");
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  jsonParser.copy_request(json_str, length);

  feature_store_data_structs::BatchFeatureStoreRequest reqStruct;
  auto status = jsonParser.batch_feature_store_parse(
      simdjson::padded_string_view(jsonParser.get_buffer().get(), length,
                                   globalConfigs.internal.maxHttpReqSize +
                                   simdjson::SIMDJSON_PADDING),
      reqStruct);

  if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                 drogon::HttpStatusCode::k200OK)) {
    resp->setBody(std::string(std::string("Error:") + status.message));
    /* 400 for malformed input, 413 for a batch over
     * MaxOperationsPerBatchRequest (RONDB-1144); pass the parser's code
     * through. */
    resp->setStatusCode(
      static_cast<drogon::HttpStatusCode>(status.http_code));
    callback(resp);
    return;
  }
  // Validate
  // Complete validation is delegated to Execute()
  // check if requested fv and fs exist
  char *metadata_cache_entry = nullptr;
  auto [metadata, err] =
    metadata::FeatureViewMetadataCache_Get(
      reqStruct.featureStoreName,
      reqStruct.featureViewName,
      reqStruct.featureViewVersion,
      &metadata_cache_entry);

  CacheEntryRefCounter cache_entry_ref_counter(metadata_cache_entry);

  if (unlikely(err != nullptr)) {
    resp->setBody(err->Error());
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  
  if (unlikely(reqStruct.entries.empty())) {
    resp->setBody(NO_PRIMARY_KEY_GIVEN->GetReason());
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  if (unlikely(!reqStruct.passedFeatures.empty() &&
      reqStruct.entries.size() != reqStruct.passedFeatures.size())) {
    resp->setBody(INCORRECT_PASSED_FEATURE->NewMessage(
      "Length of passed feature does not equal to that of the entries "
      "provided in the request.")
                      ->GetMessage());
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  // Authenticate
  std::string rl_identity;
  if (likely(globalConfigs.security.apiKey.useHopsworksAPIKeys)) {
    auto api_key = req->getHeader(API_KEY_NAME_LOWER_CASE);
    if (unlikely(err != nullptr)) {
      resp->setBody(err->Error());
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
    // Validate access to the FV's store and to every constituent feature
    // group's table/columns (shared and restricted grants included)
    auto status = authenticate(api_key, *metadata);
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                   drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(status.message));
      resp->setStatusCode((drogon::HttpStatusCode)status.http_code);
      callback(resp);
      return;
    }
    rl_identity = get_rate_limit_identity(api_key);
  }

  // Execute
  auto featureStatus =
      std::vector<feature_store_data_structs::FeatureStatus>(
        reqStruct.entries.size());
  auto detailedStatus =
    std::vector<std::vector<feature_store_data_structs::DetailedStatus>>();

  if (reqStruct.GetOptions().includeDetailedStatus) {
    detailedStatus =
      std::vector<std::vector<feature_store_data_structs::DetailedStatus>>(
        reqStruct.entries.size());
  }
  auto numPassed = checkFeatureStatus(reqStruct, *metadata, featureStatus);
  std::vector<Uint32> templateOfParam;
  std::vector<Uint32> entryOpEnd;
  auto readParams =
    getBatchPkReadParamsMultipleEntries(*metadata,
                                        reqStruct.entries,
                                        featureStatus,
                                        &templateOfParam,
                                        &entryOpEnd);
  auto fsResp = feature_store_data_structs::BatchFeatureStoreResponse();

  auto features = std::vector<std::vector<std::vector<char>>>();
  auto noOps    = readParams.size();
  ArenaMalloc amalloc(256 * 1024);
  /* RONDB-1144: every buffer this request takes lives in these chains
   * and is returned when they go out of scope. */
  RS_BufferChain req_chain(RS_BufferChain::REQ, noOps);
  RS_BufferChain resp_chain(RS_BufferChain::RESP, noOps);
  if (unlikely(noOps != 0)) {
    /* Validate batch pkread. validate() depends only on the database,
     * table, read columns, filter columns and operation id. The reads of
     * one feature group share all but the filter columns (which keys an
     * entry gave) and the operation id, so a read whose filter columns
     * match an already validated read of its feature group needs only its
     * operation id checked. */
    std::vector<std::vector<std::string_view>> validatedFilters(
        readParams.empty() ? 0 : 1 + *std::max_element(
            templateOfParam.begin(), templateOfParam.end()));
    std::vector<bool> templateValidated(validatedFilters.size(), false);
    for (size_t p = 0; p < readParams.size(); p++) {
      auto &readParam = readParams[p];
      const Uint32 t = templateOfParam[p];
      bool sameFilters = templateValidated[t] &&
          validatedFilters[t].size() == readParam.filters.size();
      for (size_t f = 0; sameFilters && f < readParam.filters.size(); f++) {
        sameFilters = validatedFilters[t][f] == readParam.filters[f].column;
      }
      if (sameFilters) {
        status = validate_operation_id(readParam.operationId);
      }
      if (!sameFilters || status.http_code != SUCCESS) {
        // The request is always a POST, but not set in request parameters
        status = readParam.validate();
        if (status.http_code == SUCCESS) {
          templateValidated[t] = true;
          validatedFilters[t].clear();
          for (const auto &filter : readParam.filters) {
            validatedFilters[t].push_back(filter.column);
          }
        }
      }
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                     drogon::HttpStatusCode::k200OK)) {
        resp->setBody(
            TranslateRonDbError(drogon::HttpStatusCode::k400BadRequest,
                                status.message)->Error());
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
    }
    auto dbResponseIntf = getPkReadResponseJson(numPassed, *metadata);
    // Execute batch pkread
    status = req_chain.take_first();
    if (likely(status.http_code == SUCCESS)) {
      status = resp_chain.take_first();
    }
    if (unlikely(status.http_code != SUCCESS)) {
      resp->setBody(SERVICE_TEMPORARILY_UNAVAILABLE->NewMessage(
        status.message)->Error());
      resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
      callback(resp);
      return;
    }
    for (Uint32 i = 0; i < noOps; i++) {
      if (i > 0) {
        status = req_chain.next_op_view(
            i, native_request_upper_bound(readParams[i]));
        if (unlikely(status.http_code != SUCCESS)) {
          resp->setBody(SERVICE_TEMPORARILY_UNAVAILABLE->NewMessage(
            status.message)->Error());
          resp->setStatusCode(drogon::HttpStatusCode::k503ServiceUnavailable);
          callback(resp);
          return;
        }
      }
      RS_Buffer &view = req_chain.views()[i];
      Uint32 consumed = 0;
      status = create_native_request(readParams[i], view, consumed);
      if (static_cast<drogon::HttpStatusCode>(status.http_code) !=
            drogon::HttpStatusCode::k200OK) {
        resp->setBody(std::string(status.message));
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
      view.size = reinterpret_cast<Uint32 *>(view.buffer)[PK_REQ_LENGTH_IDX];
      req_chain.advance(consumed);
    }
    metricsUpdater.set_key_requests(noOps);
    /* Decodes the entries as their reads complete; declared after the
     * chains, so that it waits for its decoding before they are freed. */
    EntryDecoder decoder(&amalloc, resp_chain, req_chain.views(),
                         dbResponseIntf, entryOpEnd, reqStruct.entries,
                         *metadata, featureStatus, detailedStatus,
                         reqStruct.GetOptions().includeDetailedStatus);
    // pk_batch_read
    const std::vector<RS_RowSizeHint *> rowSizeHints =
      GetRowSizeHints(readParams);
    status = pk_batch_read((void*)&amalloc,
                           noOps,
                           true,
                           req_chain.views(),
                           &resp_chain,
                           currentThreadIndex,
                           rl_identity.empty() ? nullptr : rl_identity.c_str(),
                           (unsigned int)rl_identity.size(),
                           globalConfigs.rest.useSingleTransaction,
                           nullptr,
                           &decoder,
                           rowSizeHints.data());
    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                   drogon::HttpStatusCode::k200OK)) {
      DEB_BFS_CTRL("pk_batch_read failed: http_code: %u, message: %s",
                    status.http_code, status.message);
      auto fsError = TranslateRonDbError(status.http_code, status.message);
      resp->setBody(fsError->Error());
      resp->setStatusCode(
        static_cast<drogon::HttpStatusCode>(fsError->GetStatus()));
      callback(resp);
      return;
    }
    status = decoder.finish(features, use_compressed);
    if (unlikely(status.err_file_name[0] != '\0')) {
      auto fsError = TranslateRonDbError(status.http_code, status.message);
      resp->setBody(fsError->Error());
      resp->setStatusCode(
        static_cast<drogon::HttpStatusCode>(fsError->GetStatus()));
      callback(resp);
      return;
    }
  } else {
    /* Nothing to read: every entry is in error, or all feature groups are
     * spine, collected or aggregated. The entity keys still come from the
     * entries, and the passed features need a full-size vector per entry. */
    features.resize(reqStruct.entries.size());
    for (size_t i = 0; i < features.size(); i++) {
      if (featureStatus[i] !=
            feature_store_data_structs::FeatureStatus::Error) {
        features[i] = std::get<0>(GetFeatureValues(
          {}, reqStruct.entries[i], *metadata, false, use_compressed));
      }
    }
  }
  fillPassedFeaturesMultipleEntries(features,
                                    reqStruct.passedFeatures,
                                    metadata->prefixFeaturesLookup,
                                    metadata->featureIndexLookup,
                                    featureStatus);

  // Set status for spine and computed FGs
  fixUnreadFGStatus(metadata, featureStatus);

  fsResp.status = featureStatus;
  fsResp.features = std::move(features);
  fsResp.metadata = GetFeatureMetadata(metadata, reqStruct.metadataRequest);

  // return detailed response 
  if (reqStruct.GetOptions().includeDetailedStatus) {
    fsResp.detailedStatus =  detailedStatus;
  }

  // JSON either way; use_compressed only decides whether Drogon may gzip it.
  resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  resp->setAllowCompression(use_compressed);
  std::string fsRespStr = std::move(fsResp).to_string();
  DEB_BFS_CTRL("JSON response: %s", fsRespStr.c_str());
  resp->setBody(std::move(fsRespStr));
  resp->setStatusCode(drogon::HttpStatusCode::k200OK);
  callback(resp);
}

unsigned checkFeatureStatus(
  const feature_store_data_structs::BatchFeatureStoreRequest &fsReq,
  const metadata::FeatureViewMetadata &metadata,
  std::vector<feature_store_data_structs::FeatureStatus> &status) {
  auto cnt = std::unordered_map<unsigned, bool>();
  for (unsigned i = 0; i < fsReq.entries.size(); ++i) {
    if (ValidatePrimaryKey(fsReq.entries[i],
                           metadata.validPrimayKeys) != nullptr ||
        ValidateComputedKeys(fsReq.entries[i], metadata) != nullptr) {
      status[i] = feature_store_data_structs::FeatureStatus::Error;
      cnt[i]    = true;
    }
  }
  if (!fsReq.passedFeatures.empty() &&
      fsReq.GetOptions().validatePassedFeatures) {
    for (unsigned i = 0; i < fsReq.passedFeatures.size(); ++i) {
      if (ValidatePassedFeatures(fsReq.passedFeatures[i],
                                 metadata.prefixFeaturesLookup) !=
          nullptr) {
        status[i] = feature_store_data_structs::FeatureStatus::Error;
        cnt[i]    = true;
      }
    }
  }
  return status.size() - cnt.size();
}

std::vector<PKReadParams> getBatchPkReadParamsMultipleEntries(
    const metadata::FeatureViewMetadata &metadata,
    const std::vector<std::unordered_map<std::string,
    std::vector<char>>> &entries,
    std::vector<feature_store_data_structs::FeatureStatus> &status,
    std::vector<Uint32> *templateOfParam,
    std::vector<Uint32> *entryOpEnd) {
  /* The feature-group parts of each read are the same for every entry:
   * build them once per request. */
  const std::vector<PKReadTemplate> templates = GetPkReadTemplates(metadata);
  auto batchReadParams = std::vector<PKReadParams>();
  batchReadParams.reserve(templates.size() * entries.size());
  for (unsigned i = 0; i < entries.size(); ++i) {
    if (status[i] != feature_store_data_structs::FeatureStatus::Error) {
      const std::string prefix = std::to_string(i) + SEQUENCE_SEPARATOR;
      for (Uint32 t = 0; t < templates.size(); t++) {
        PKReadParams param = GetPkReadParams(templates[t], entries[i]);
        param.operationId.insert(0, prefix);
        batchReadParams.push_back(std::move(param));
        if (templateOfParam != nullptr) templateOfParam->push_back(t);
      }
    }
    if (entryOpEnd != nullptr) {
      entryOpEnd->push_back(static_cast<Uint32>(batchReadParams.size()));
    }
  }
  return batchReadParams;
}

BatchResponseJSON
  getPkReadResponseJson(int numEntries,
                        const metadata::FeatureViewMetadata &metadata) {
  auto response = BatchResponseJSON();
  int readFGCount = 0;
  for (const auto &fgFeature : metadata.featureGroupFeatures) {
    if (fgFeature.isRead()) {
      readFGCount++;
    }
  }
  response.Init(readFGCount * numEntries);
  return response;
}

void fillPassedFeaturesMultipleEntries(
    std::vector<std::vector<std::vector<char>>> &features,
    const std::vector<std::unordered_map<std::string, std::vector<char>>> &passedFeatures,
    std::unordered_map<std::string, std::vector<metadata::FeatureMetadata>> &featureMetadata,
    std::unordered_map<std::string, int> &indexLookup,
    const std::vector<feature_store_data_structs::FeatureStatus> &status) {
  if (!passedFeatures.empty() && !passedFeatures.empty()) {
    for (unsigned i = 0; i < features.size(); ++i) {
      if (status[i] != feature_store_data_structs::FeatureStatus::Error) {
        FillPassedFeatures(features[i],
                           passedFeatures[i],
                           featureMetadata,
                           indexLookup);
      }
    }
  }
}

void fixUnreadFGStatus(
    const metadata::FeatureViewMetadata *fvMetadata,
    std::vector<feature_store_data_structs::FeatureStatus> &status) {

  if (fvMetadata->hasUnreadFeatureGroups()) {
    for (unsigned i = 0; i < status.size(); ++i) {
      if (status[i] != feature_store_data_structs::FeatureStatus::Error) {
        // set status to MISSING if not already set to some error
        status[i] = feature_store_data_structs::FeatureStatus::Missing;
      }
    }
  }
}
