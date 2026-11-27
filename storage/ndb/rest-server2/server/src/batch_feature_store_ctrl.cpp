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
#include "feature_store_ctrl.hpp"
#include "feature_store_data_structs.hpp"
#include "feature_store_error_code.hpp"
#include "json_parser.hpp"
#include "metadata.hpp"
#include "pk_data_structs.hpp"
#include "rate_limit.hpp"
#include "metrics.hpp"
#include "parallel_for.hpp"
#include "parallel_gzip.hpp"

#include <drogon/HttpTypes.h>
#include <algorithm>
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
  auto readParams =
    getBatchPkReadParamsMultipleEntries(*metadata,
                                        reqStruct.entries,
                                        featureStatus,
                                        &templateOfParam);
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
    // pk_batch_read
    status = pk_batch_read((void*)&amalloc,
                           noOps,
                           true,
                           req_chain.views(),
                           &resp_chain,
                           currentThreadIndex,
                           rl_identity.empty() ? nullptr : rl_identity.c_str(),
                           (unsigned int)rl_identity.size());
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
    status = process_responses(&amalloc,
                               resp_chain,
                               req_chain.views(),
                               noOps,
                               dbResponseIntf);
    if (unlikely(status.err_file_name[0] != '\0')) {
      auto fsError = TranslateRonDbError(status.http_code, status.message);
      resp->setBody(fsError->Error());
      resp->setStatusCode(
        static_cast<drogon::HttpStatusCode>(fsError->GetStatus()));
      callback(resp);
      return;
    }
    std::tie(features, err) = getFeatureValuesMultipleEntries(
        dbResponseIntf,
        reqStruct.entries,
        *metadata,
        featureStatus,
        detailedStatus,
        reqStruct.GetOptions().includeDetailedStatus,
        use_compressed);
    if (unlikely(err != nullptr)) {
      resp->setBody(err->Error());
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  } else {
    auto emptyFeatures =
      std::vector<std::vector<std::vector<char>>>(reqStruct.entries.size());
    features = emptyFeatures;
    noOps = 0;
  }
  fillPassedFeaturesMultipleEntries(features,
                                    reqStruct.passedFeatures,
                                    metadata->prefixFeaturesLookup,
                                    metadata->featureIndexLookup,
                                    featureStatus);

  //Set status for spine FG
  fixSpineFGStatus(metadata, featureStatus);

  fsResp.status = featureStatus;
  fsResp.features = std::move(features);
  fsResp.metadata = GetFeatureMetadata(metadata, reqStruct.metadataRequest);

  // return detailed response 
  if (reqStruct.GetOptions().includeDetailedStatus) {
    fsResp.detailedStatus =  detailedStatus;
  }

  std::string fsRespStr = std::move(fsResp).to_string();
  DEB_BFS_CTRL("JSON response: %s", fsRespStr.c_str());
  /* drogon gzips JSON responses itself, single-threaded at the default
   * level; responses with complex features are sent as octet-stream to
   * skip that (RONDB-813). The parallel gzip is fast enough for them. */
  if (rdrs_gzip::maybe_compress(req, resp, fsRespStr) || use_compressed) {
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
  } else {
    resp->setContentTypeCode(drogon::CT_APPLICATION_OCTET_STREAM);
  }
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
                           metadata.validPrimayKeys) != nullptr) {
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

/* Below this many entries a batch is decoded on the request thread: waking
 * helpers costs more than it saves. */
static constexpr std::size_t kParallelMinEntries = 4;
/* At most one decode helper per this many entries (16 rows of 512-element
 * arrays are about 0.2 ms of Avro decoding), so a helper is woken only
 * when it has enough work to pay for the wakeup. */
static constexpr std::size_t kRowsPerHelper = 16;

std::tuple<std::vector<std::vector<std::vector<char>>>,
                       std::shared_ptr<RestErrorCode>>
getFeatureValuesMultipleEntries(
  BatchResponseJSON &batchResponse,
  const std::vector<std::unordered_map<std::string,
  std::vector<char>>> &entries,
  const metadata::FeatureViewMetadata &featureView,
  std::vector<feature_store_data_structs::FeatureStatus> &batchStatus,
  std::vector<std::vector<
    feature_store_data_structs::DetailedStatus>> &detailedStatus,
  bool includeDetailedStatus,
  bool &use_compressed) {
  auto rondbBatchResult =
    std::vector<std::vector<PKReadResponseWithCodeJSON>>(batchStatus.size());
  auto batchResult =
    std::vector<std::vector<std::vector<char>>>(batchStatus.size());
  for (auto &response : batchResponse.getResult()) {
    std::string_view operationId = response.getBody().getOperationID();
    // Skip invalid/uninitialized responses (e.g., when spine FGs are skipped)
    if (operationId.empty()) {
      continue;
    }
    Uint32 separatorPos = operationId.find(SEQUENCE_SEPARATOR);
    std::string_view splitOperationIdFirst =
      operationId.substr(0, separatorPos);
    std::string_view splitOperationIdSecond =
      operationId.substr(separatorPos + 1);
    int seqNum = 0;
    try {
      std::string splitString =
        std::string(splitOperationIdFirst.data(), splitOperationIdFirst.size());
      seqNum = std::stoi(splitString);
    } catch (...) {
      return std::make_tuple(std::vector<std::vector<std::vector<char>>>(),
                             std::make_shared<RestErrorCode>(
                               "Failed to parse sequence number.",
                               static_cast<int>(
                                 drogon::k500InternalServerError)));
    }
    response.setOperationId(splitOperationIdSecond);
    rondbBatchResult[seqNum].push_back(response);
  }

  /* The entries are independent: decode them in parallel to cut the
   * latency of large batches (Avro decoding dominates). Each entry writes
   * only its own slots; use_compressed is reduced afterwards. A feature
   * view without complex features has too little work per entry to gain,
   * and would only take CPU from other requests under load. */
  const std::size_t numEntries = rondbBatchResult.size();
  std::vector<char> entryCompressed(numEntries, 1);
  auto decodeEntries = [&](std::size_t begin, std::size_t end) {
    for (std::size_t i = begin; i < end; ++i) {
      if (rondbBatchResult[i].empty()) continue;
      bool compressed = true;
      auto result = GetFeatureValues(rondbBatchResult[i], entries[i],
                                     featureView, includeDetailedStatus,
                                     compressed);
      batchResult[i] = std::move(std::get<0>(result));
      batchStatus[i] = std::get<1>(result);
      if (includeDetailedStatus) {
        detailedStatus[i] = std::move(std::get<2>(result));
      }
      entryCompressed[i] = compressed;
    }
  };
  if (numEntries >= kParallelMinEntries &&
      !featureView.complexFeatures.empty() && rdrs_parallel::helpers() > 0) {
    /* At most one helper per kRowsPerHelper entries, so a medium batch
     * leaves helpers to other requests; about four chunks per participating
     * thread, for balance when rows differ in size or a helper starts
     * late. */
    const std::size_t maxHelpers = std::min<std::size_t>(
        rdrs_parallel::helpers(),
        std::max<std::size_t>(1, numEntries / kRowsPerHelper));
    const std::size_t parts = 4 * (maxHelpers + 1);
    rdrs_parallel::parallel_for(numEntries, (numEntries + parts - 1) / parts,
                                decodeEntries, maxHelpers);
  } else {
    decodeEntries(0, numEntries);
  }
  for (std::size_t i = 0; i < numEntries; ++i) {
    if (!entryCompressed[i]) use_compressed = false;
  }
  return {std::move(batchResult), nullptr};
}

std::vector<PKReadParams> getBatchPkReadParamsMultipleEntries(
    const metadata::FeatureViewMetadata &metadata,
    const std::vector<std::unordered_map<std::string,
    std::vector<char>>> &entries,
    std::vector<feature_store_data_structs::FeatureStatus> &status,
    std::vector<Uint32> *templateOfParam) {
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
  }
  return batchReadParams;
}

BatchResponseJSON
  getPkReadResponseJson(int numEntries,
                        const metadata::FeatureViewMetadata &metadata) {
  auto response = BatchResponseJSON();
  // Count non-spine feature groups
  int nonSpineFGCount = 0;
  for (const auto &fgFeature : metadata.featureGroupFeatures) {
    if (!fgFeature.isSpine()) {
      nonSpineFGCount++;
    }
  }
  response.Init(nonSpineFGCount * numEntries);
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

void fixSpineFGStatus(
    const metadata::FeatureViewMetadata *fvMetadata,
    std::vector<feature_store_data_structs::FeatureStatus> &status) {

  if (fvMetadata->hasSpine) {
    for (unsigned i = 0; i < status.size(); ++i) {
      if (status[i] != feature_store_data_structs::FeatureStatus::Error) {
        // set status to MISSING if not already set to some error
        status[i] = feature_store_data_structs::FeatureStatus::Missing;
      }
    }
  }
}
