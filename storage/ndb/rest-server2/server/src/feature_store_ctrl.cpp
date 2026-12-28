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

#include "feature_store_ctrl.hpp"
#include "feature_store_data_structs.hpp"
#include "feature_store_error_code.hpp"
#include "feature_util.hpp"
#include "json_parser.hpp"
#include "encoding.hpp"
#include "error_response.hpp"
#include "buffer_manager.hpp"
#include "buffer_chain.hpp"
#include "pk_data_structs.hpp"
#include "api_key.hpp"
#include "rate_limit.hpp"
#include "rdrs_dal.hpp"
#include "src/constants.hpp"
#include "metadata.hpp"
#include "error_strings.h"
#include "metrics.hpp"
#include "parallel_for.hpp"

#include <cerrno>
#include <cstddef>
#include <cstdlib>
#include <cstring>
#include <drogon/HttpTypes.h>
#include <iostream>
#include <memory>
#include <regex>
#include <simdjson.h>
#include <string>
#include <unordered_map>
#include <vector>
#include <EventLogger.hpp>
#include <algorithm>
#include <ArenaMalloc.hpp>
#include <util/require.h>

extern EventLogger *g_eventLogger;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_FS_CTRL 1
#endif

#ifdef DEBUG_FS_CTRL
#define DEB_FS_CTRL(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_FS_CTRL(...) do { } while (0)
#endif


std::shared_ptr<RestErrorCode>
  ValidatePrimaryKey(const std::unordered_map<std::string,
                     std::vector<char>> &entries,
                     const std::unordered_map<
                       std::string, bool> &validPrimaryKeys) {
  // Data type check of primary key will be delegated to rondb.
  if (entries.empty()) {
    return std::make_shared<RestErrorCode>(
      *INCORRECT_PRIMARY_KEY->NewMessage("No entries found"));
  }
  for (const auto &entry : entries) {
    const std::string &featureName = entry.first;
    if (validPrimaryKeys.find(featureName) == validPrimaryKeys.end()) {
      return std::make_shared<RestErrorCode>(
        *INCORRECT_PRIMARY_KEY->NewMessage(
          "Provided primary key `" + featureName +
          "` does not belong to the set of primary keys."));
    }
  }
  return nullptr;
}

std::shared_ptr<RestErrorCode> ValidateComputedKeys(
    const std::unordered_map<std::string, std::vector<char>> &entries,
    const metadata::FeatureViewMetadata &metadata) {
  for (const metadata::ComputedKey &key : metadata.computedKeys) {
    auto it = entries.end();
    for (const std::string &name : key.entryNames) {
      it = entries.find(name);
      if (it != entries.end()) {
        break;
      }
    }
    if (it == entries.end()) {
      continue;
    }
    // As a read does it: copy_ndb_str_to_buffer, then set_col_value.
    std::vector<char> value = it->second;
    bool valid = true;
    if (value.size() >= 2 && value.front() == '"' && value.back() == '"') {
      valid = Unquote(value).http_code == SUCCESS;
    }
    if (valid) {
      const std::string text(value.begin(), value.end());
      char *parsed = nullptr;
      errno = 0;
      const Int64 number = strtoll(text.c_str(), &parsed, 10);
      valid = *parsed == '\0' && errno == 0 &&
              number >= key.min && number <= key.max;
    }
    if (unlikely(!valid)) {
      return WRONG_DATA_TYPE->NewMessage(
        "Primary key '" + key.column + "' should be in '" + key.type +
        "' format.");
    }
  }
  return nullptr;
}

std::shared_ptr<RestErrorCode> ValidatePassedFeatures(
    const std::unordered_map<std::string, std::vector<char>> &passedFeatures,
    const std::unordered_map<std::string,
      std::vector<metadata::FeatureMetadata>> &features) {
  for (const auto &passedFeature : passedFeatures) {
    const std::string &featureName = passedFeature.first;
    const std::vector<char> &value = passedFeature.second;
    auto featuresIt                = features.find(featureName);
    if (featuresIt == features.end()) {
      return std::make_shared<RestErrorCode>(
          *FEATURE_NOT_EXIST->NewMessage(
            "Feature `" + featureName +
            "` does not exist in the feature view or it is a label "
            "which cannot be a passed feature."));
    }
    for (const auto &feature : featuresIt->second) {
      auto err = ValidateFeatureType(value, feature.type);
      if (err) {
        return std::make_shared<RestErrorCode>(err);
      }
    }
  }
  return nullptr;
}

std::shared_ptr<RestErrorCode>
  ValidateFeatureType(const std::vector<char> &feature,
                      const std::string &featureType) {
  std::string got;
  std::shared_ptr<RestErrorCode> err;
  std::tie(got, err) = getJsonType(feature);
  if (err) {
    return std::make_shared<RestErrorCode>(*INCORRECT_FEATURE_VALUE->NewMessage(
        "Provided value " + std::string(feature.begin(), feature.end()) +
        " is not in correct JSON format. " + err->ToString()));
  }
  std::string expected = mapFeatureTypeToJsonType(featureType);
  if (got != expected) {
    return std::make_shared<RestErrorCode>(*WRONG_DATA_TYPE->NewMessage(
      "Got: '" + got + "', expected: '" + expected +
      "' (offline type: " + featureType + ")"));
  }
  return nullptr;
}

std::string mapFeatureTypeToJsonType(const std::string &featureType) {
  if (featureType == "boolean") {
    return JSON_BOOLEAN;
  }
  if (featureType == "tinyint" ||
      featureType == "int" ||
      featureType == "smallint" ||
      featureType == "bigint" ||
      featureType == "float" ||
      featureType == "double" ||
      featureType == "decimal") {
    return JSON_NUMBER;
  }
  if (featureType == "date" ||
      featureType == "string" ||
      featureType == "binary" ||
      featureType == "timestamp") {
    return JSON_STRING;
  }
  return JSON_OTHER;
}

std::tuple<std::string, std::shared_ptr<RestErrorCode>>
getJsonType(const std::vector<char> &jsonString) {
  simdjson::dom::parser parser;
  simdjson::dom::element element;
  auto error = parser.parse(std::string(jsonString.begin(),
                            jsonString.end())).get(element);
  if (error != 0U) {
    return std::make_tuple("",
      std::make_shared<RestErrorCode>(
        *INCORRECT_FEATURE_VALUE->NewMessage("Failed to parse JSON.")));
  }
  if (element.is<double>()) {
    return std::make_tuple(JSON_NUMBER, nullptr);
  }
  if (element.is<std::string_view>()) {
    return std::make_tuple(JSON_STRING, nullptr);
  }
  if (element.is<bool>()) {
    return std::make_tuple(JSON_BOOLEAN, nullptr);
  }
  if (element.is_null()) {
    return std::make_tuple(JSON_NIL, nullptr);
  }
  return std::make_tuple(JSON_OTHER, nullptr);
}

std::shared_ptr<RestErrorCode>
  checkRondbResponse(const BatchResponseJSON &rondbResp) {
  for (const auto &result : rondbResp.getResult()) {
    if (result.getBody().getStatusCode() != drogon::k200OK &&
        result.getBody().getStatusCode() != drogon::k404NotFound) {
      return TranslateRonDbError(
        static_cast<int>(result.getBody().getStatusCode()),
        result.getMessage());
    }
  }
  return nullptr;
}

std::vector<feature_store_data_structs::FeatureMetadata>
  GetFeatureMetadata(
    const metadata::FeatureViewMetadata *metadata,
    const feature_store_data_structs::MetadataRequest &metaRequest) {
  auto featureMetadataArray =
    std::vector<feature_store_data_structs::FeatureMetadata>(
      metadata->numOfFeatures);
  for (const auto &[featureKey, prefixFeaturesLookup] :
       metadata->prefixFeaturesLookup) {
    for (const auto &featureMetadata : prefixFeaturesLookup) {
      if (auto it =
          metadata->featureIndexLookup.find(
            GetFeatureIndexKeyByFeature(featureMetadata));
          it != metadata->featureIndexLookup.end()) {
        auto featureMetadataResp =
          feature_store_data_structs::FeatureMetadata();
        if (metaRequest.featureName.has_value() &&
            metaRequest.featureName.value()) {
          featureMetadataResp.name = featureKey;
        }
        if (metaRequest.featureType.has_value() &&
            metaRequest.featureType.value()) {
          featureMetadataResp.type = featureMetadata.type;
        }
        (featureMetadataArray)[it->second] = featureMetadataResp;
      }
    }
  }
  return featureMetadataArray;
}

std::shared_ptr<RestErrorCode>
  TranslateRonDbError(int code, const std::string &err) {
  std::shared_ptr<RestErrorCode> fsError;
  if (err.find(std::string(rdrsErrorMessage(ERROR_WRONG_DATA_TYPE))) 
      != std::string::npos) {  // Wrong data type.
    std::regex regex(R"regex(Expecting (\w+)\. Column: (\w+))regex");
    std::smatch match;
    if (std::regex_search(err, match, regex)) {
      std::string dataType   = match[1].str();
      std::string columnName = match[2].str();
      fsError = WRONG_DATA_TYPE->NewMessage(
        "Primary key '" + columnName + "' should be in '" +
        dataType + "' format.");
      DEB_FS_CTRL("Wrong data type ++");
    } else {
      DEB_FS_CTRL("Wrong data type");
      fsError = WRONG_DATA_TYPE;
    }
  } else if (err.find(std::string(rdrsErrorMessage(ERROR_WRONG_PRIMARY_KEY_COLUMN))) != std::string::npos ||
     err.find(std::string(rdrsErrorMessage(ERROR_COLUMN_NOT_EXIST))) != std::string::npos) {
    DEB_FS_CTRL("Wrong pk or column not exist");
    // "Column does not exist."
  // "Wrong primay-key column."
    fsError = INCORRECT_PRIMARY_KEY->NewMessage(err);
  } else if (err.find(std::string(rdrsErrorMessage(ERROR_WRONG_PRIMARY_KEY_COUNT))) != std::string::npos) {
    DEB_FS_CTRL("Wrong number of pk columns");
    // "Wrong number of primary-key columns.")
    fsError = nullptr;
    //fsError = INCORRECT_PRIMARY_KEY->NewMessage(err);
    // Missing entry can happen and users can fill up missing features
    // by passed featues
  } else {
    if (code == drogon::k400BadRequest) {
      DEB_FS_CTRL("BAD INPUT");
      fsError = READ_FROM_DB_FAIL_BAD_INPUT->NewMessage(err);
    } else if (code == drogon::k429TooManyRequests) {
      /* Rate limit rejections (RONDB-978) keep their 429 status */
      DEB_FS_CTRL("RATE LIMITED");
      fsError = RATE_LIMIT_EXCEEDED->NewMessage(err);
    } else if (code == drogon::k413RequestEntityTooLarge) {
      /* A BLOB or TEXT value above MaxBlobTextValueBytes (RONDB-1144). */
      DEB_FS_CTRL("VALUE TOO LARGE");
      fsError = FEATURE_VALUE_TOO_LARGE->NewMessage(err);
    } else if (code == drogon::k503ServiceUnavailable) {
      /* A full buffer pool (RONDB-1144) is overload, not a failed read:
       * keep the 503 wherever the pool ran dry, including a value that
       * spills while the batch is read. */
      DEB_FS_CTRL("SERVICE UNAVAILABLE");
      fsError = SERVICE_TEMPORARILY_UNAVAILABLE->NewMessage(err);
    } else {
      DEB_FS_CTRL("FAILED");
      fsError = READ_FROM_DB_FAIL->NewMessage(err);
    }
  }
  return fsError;
}

/* Below this many entries feature values are decoded on the request
 * thread: waking helpers costs more than it saves. */
static constexpr std::size_t kParallelMinEntries = 4;
/* At most one decode helper per this many entries (16 rows of 512-element
 * arrays are about 0.2 ms of Avro decoding), so a helper is woken only
 * when it has enough work to pay for the wakeup. */
static constexpr std::size_t kRowsPerHelper = 16;

std::size_t FeatureDecodeHelpers(
  std::size_t entries,
  const metadata::FeatureViewMetadata &featureView) {
  /* At most one helper per kRowsPerHelper entries, so a medium batch
   * leaves helpers to other requests. A feature view without complex
   * features has too little work per entry to gain, and would only take
   * CPU from other requests under load. */
  if (entries < kParallelMinEntries || featureView.complexFeatures.empty()) {
    return 0;
  }
  return std::min<std::size_t>(
    rdrs_parallel::helpers(),
    std::max<std::size_t>(1, entries / kRowsPerHelper));
}

std::tuple<std::vector<std::vector<char>>,
 feature_store_data_structs::FeatureStatus,
   std::vector<feature_store_data_structs::DetailedStatus>,
   std::shared_ptr<RestErrorCode>>
  GetFeatureValues(const std::vector<PKReadResponseWithCodeJSON> &ronDbResult,
                   const std::unordered_map<std::string,
                     std::vector<char>> &entries,
                   const metadata::FeatureViewMetadata &featureView,
                   bool includeDetailedStatus,
                   bool & use_compressed) {
  auto featureValues = std::vector<std::vector<char>>(
    featureView.numOfFeatures);
  feature_store_data_structs::FeatureStatus status =
    feature_store_data_structs::FeatureStatus::Complete;
  auto arrDetailedStatus =
    std::vector<feature_store_data_structs::DetailedStatus>();
  arrDetailedStatus.reserve(ronDbResult.size());
  std::shared_ptr<RestErrorCode> err;
  for (const auto &response : ronDbResult) {
    std::string operationId = response.getBody().getOperationIdString();
    if (includeDetailedStatus) {
      auto fgInt = 0;
      auto separatorPos = operationId.find('|');
      auto splitOperationIdFirst = operationId.substr(0, separatorPos);
      auto splitOperationIdSecond = operationId.substr(separatorPos + 1);
      try {
        fgInt = std::stoi(splitOperationIdSecond);
      } catch (...) {
        fgInt = -1;
      }
      feature_store_data_structs::DetailedStatus tmp{};
      tmp.featureGroupId = fgInt;
      tmp.httpStatus     = response.getBody().getStatusCode();
      arrDetailedStatus.push_back(tmp);
    }
    if (response.getBody().getStatusCode() == drogon::k404NotFound) {
      status = feature_store_data_structs::FeatureStatus::Missing;
    } else if (response.getBody().getStatusCode() == drogon::k400BadRequest) {
      if (response.getMessage().find(std::string(rdrsErrorMessage(ERROR_WRONG_PRIMARY_KEY_COUNT))) !=
          std::string::npos)
        // "Wrong number of primary-key columns."
        status = feature_store_data_structs::FeatureStatus::Missing;
        // Missing entry can happen and
        // users can fill up missing
        // features by passed featues
      else {
        status = feature_store_data_structs::FeatureStatus::Error;
      }
    } else if (response.getBody().getStatusCode() != drogon::k200OK) {
      status = feature_store_data_structs::FeatureStatus::Error;
    } else {
      Uint32 numValues = response.getBody().getNumValues();
      for (Uint32 i = 0; i < numValues; i++) {
        std::string featureName = response.getBody().getNameString(i);
        std::string featureIndexKey = metadata::GetFeatureIndexKeyByFgIndexKey(
          operationId, featureName);
        if (auto it = featureView.featureIndexLookup.find(featureIndexKey);
          it != featureView.featureIndexLookup.end()) {
          auto decoderIt = featureView.complexFeatures.find(featureIndexKey);
          /* A NULL complex feature is null, not an Avro value: decoding the
           * text null failed the whole entry. */
          if (decoderIt != featureView.complexFeatures.end() &&
              !response.getBody().isNullValue(i)) {
            std::vector<Uint8> value = response.getBody().getComplexValue(i);
            auto deserResult =
              DeserialiseComplexFeature(value, decoderIt->second);
            if (std::get<0>(deserResult) != nullptr) { // error state
              status = feature_store_data_structs::FeatureStatus::Error;
              err = DESERIALISE_FEATURE_FAIL->NewMessage(
                "Feature name: " + featureName + "; " +
              std::get<0>(deserResult)->Error());
            } else {
              use_compressed = false;
              (featureValues)[it->second] =
                std::move(std::get<1>(deserResult));
            }
          } else {
            (featureValues)[it->second] =
              response.getBody().getValueArray(i);
          }
        }
      }
    }
  }

  // Fill in primary key value from request into the vector
  // If multiple matched entries are found, the priority of the entry
  //follows the order in `GetBatchPkReadParams` i.e required entry > entry
  // with prefix > entry without prefix Reason why it has to loop all
  // entries for each `*JoinKeyMap` is to make sure the value are filled in
  // according to the priority. Otherwise the lower priority one can
  // overwrite the previous assigned entry if the later entry exists only
  // in the lower priority map. Check
  // `Test_GetFeatureVector_TestCorrectPkValue*` for more detail.
  for (const auto &entry : entries) {
    std::string featureName = entry.first;
    auto value              = entry.second;
    // Get all join key linked to the provided feature name without prefix
    if (auto joinKeysWithoutPrefixIt = featureView.joinKeyMap.find(featureName);
        joinKeysWithoutPrefixIt != featureView.joinKeyMap.end()) {
      FillPrimaryKey(featureView,
                     featureValues,
                     joinKeysWithoutPrefixIt->second,
                     value);
    }
  }

  for (const auto &entry : entries) {
    std::string featureName = entry.first;
    auto value = entry.second;
    // Get all join key linked to the provided feature name with prefix.
    // Entry with prefix is prioritised and the value overwrites the
    // previous assignment if available.
    if (auto joinKeysWithPrefixIt =
        featureView.prefixJoinKeyMap.find(featureName);
      joinKeysWithPrefixIt != featureView.prefixJoinKeyMap.end()) {
      FillPrimaryKey(featureView,
                     featureValues,
                     joinKeysWithPrefixIt->second,
                     value);
    }
  }

  for (const auto &entry : entries) {
    std::string featureName = entry.first;
    auto value              = entry.second;
    // Get all join key linked to the provided feature name with prefix.
    // Entry in RequiredJoinKeyMap is prioritised and the value overwrites
    // the previous assignment if available.
    if (auto joinKeysRequiredIt =
        featureView.requiredJoinKeyMap.find(featureName);
      joinKeysRequiredIt != featureView.requiredJoinKeyMap.end()) {
      FillPrimaryKey(featureView,
                     featureValues,
                     joinKeysRequiredIt->second,
                     value);
    }
  }
  return {std::move(featureValues), status, std::move(arrDetailedStatus), err};
}

void FillPrimaryKey(
  const metadata::FeatureViewMetadata &featureView,
  std::vector<std::vector<char>> &featureValues,
  const std::vector<std::string> &joinKeys, const std::vector<char> &value) {
  std::string indexKey;
  // Get all join key linked to the provided feature name
  for (const auto &joinKey : joinKeys) {
    // Check if the join key are valid feature
    if (auto prefixFeaturesLookupsIt =
        featureView.prefixFeaturesLookup.find(joinKey);
      prefixFeaturesLookupsIt != featureView.prefixFeaturesLookup.end()) {
      for (const auto &prefixFeaturesLookup : prefixFeaturesLookupsIt->second) {
        indexKey = metadata::GetFeatureIndexKeyByFeature(prefixFeaturesLookup);
        // Get the index of the feature
        auto it = featureView.featureIndexLookup.find(indexKey);
        if (it != featureView.featureIndexLookup.end()) {
          (featureValues)[it->second] = value;
        }
      }
    }
  }
}

std::vector<PKReadTemplate>
GetPkReadTemplates(const metadata::FeatureViewMetadata &metadata) {
  std::vector<PKReadTemplate> templates;
  for (const auto &fgFeature : metadata.featureGroupFeatures) {
    if (!fgFeature.isRead()) {
      continue;
    }
    PKReadTemplate t;
    t.fgFeature = &fgFeature;
    t.db = fgFeature.featureStoreName;
    t.table = fgFeature.featureGroupName + "_" +
              std::to_string(fgFeature.featureGroupVersion);
    for (const auto &feature : fgFeature.features) {
      if (metadata.primaryKeyMap.find(
            metadata::GetServingKey(feature.joinIndex, feature.name)) ==
          metadata.primaryKeyMap.end()) {
        PKReadReadColumn readCol;
        readCol.column = feature.name;
        t.columns.push_back(readCol);
      }
    }
    t.operationId = metadata::GetFeatureGroupKeyByTDFeature(fgFeature);
    templates.push_back(std::move(t));
  }
  return templates;
}

PKReadParams
GetPkReadParams(
  const PKReadTemplate &t,
  const std::unordered_map<std::string, std::vector<char>> &entries) {
  const auto &fgFeature = *t.fgFeature;
  std::vector<PKReadFilter> filters;
  filters.reserve(fgFeature.primaryKeyMap.size());
  for (const auto &servingKey : fgFeature.primaryKeyMap) {
    DEB_FS_CTRL("servingKey.featureName: %s, servingKey.requiredEntry: %s"
                ", servingKey.prefix: %s",
                servingKey.featureName.c_str(),
                servingKey.requiredEntry.c_str(),
                servingKey.prefix.c_str());
    // Fill in value of required entry as original entry may not be required.
    // Then fall back to the feature name with prefix, and then to the raw
    // feature name so as to be consistent with the python client.
    auto it = entries.find(servingKey.requiredEntry);
    if (it == entries.end()) {
      it = entries.find(servingKey.prefix + servingKey.featureName);
    }
    if (it == entries.end()) {
      it = entries.find(servingKey.featureName);
    }
    if (it == entries.end()) {
      DEB_FS_CTRL("No filter added");
      continue;
    }
    PKReadFilter &filter = filters.emplace_back();
    filter.column = servingKey.featureName;
    filter.value = it->second;
    DEB_FS_CTRL("Add filter on column %s", std::string(filter.column).c_str());
  }
  auto param = PKReadParams();
  param.path.db = t.db;
  param.path.table = t.table;
  param.filters = std::move(filters);
  param.readColumns = t.columns;
  param.operationId = t.operationId;
  param.rowSizeHint = fgFeature.rowSizeHint.get();
  DEB_FS_CTRL("Add PKReadParams: %s", param.to_string().c_str());
  return param;
}

std::vector<RS_RowSizeHint *>
GetRowSizeHints(const std::vector<PKReadParams> &readParams) {
  std::vector<RS_RowSizeHint *> hints;
  hints.reserve(readParams.size());
  for (const PKReadParams &param : readParams) {
    hints.push_back(param.rowSizeHint);
  }
  return hints;
}

std::vector<PKReadParams>
GetBatchPkReadParams(
  const metadata::FeatureViewMetadata &metadata,
  const std::unordered_map<std::string, std::vector<char>> &entries) {
  auto batchReadParams = std::vector<PKReadParams>();
  for (const auto &t : GetPkReadTemplates(metadata)) {
    batchReadParams.push_back(GetPkReadParams(t, entries));
  }
  return batchReadParams;
}

BatchResponseJSON
getPkReadResponseJSON(const metadata::FeatureViewMetadata &metadata) {
  auto response = BatchResponseJSON();
  int readFGCount = 0;
  for (const auto &fgFeature : metadata.featureGroupFeatures) {
    if (fgFeature.isRead()) {
      readFGCount++;
    }
  }
  response.setResult(std::vector<PKReadResponseWithCodeJSON>(readFGCount));
  return response;
}

void FillPassedFeatures(
  std::vector<std::vector<char>> &features,
  const std::unordered_map<std::string, std::vector<char>> &passedFeatures,
  std::unordered_map<std::string,
    std::vector<metadata::FeatureMetadata>> featureMetadataMap,
  const std::unordered_map<std::string, int> &indexLookup) {
  if (!passedFeatures.empty()) {
    for (const auto &[featureName, passFeature] : passedFeatures) {
      auto featureMetadatas = featureMetadataMap[featureName];
      for (const auto &featureMetadata : featureMetadatas) {
        std::string lookupKey = GetFeatureIndexKeyByFeature(featureMetadata);
        if (auto it = indexLookup.find(lookupKey); it != indexLookup.end()) {
          features[it->second] = passFeature;
        }
      }
    }
  }
}

RS_Status process_responses(ArenaMalloc *amalloc,
                            const RS_BufferChain &resp_chain,
                            RS_Buffer *req_views,
                            Uint32 noOps,
                            BatchResponseJSON &response) {
  return process_responses(amalloc, resp_chain, req_views, 0, noOps,
                           response);
}

RS_Status process_responses(ArenaMalloc *amalloc,
                            const RS_BufferChain &resp_chain,
                            RS_Buffer *req_views,
                            Uint32 first,
                            Uint32 last,
                            BatchResponseJSON &response) {
  for (unsigned int i = first; i < last; i++) {
    auto pkReadResponseWithCode = BatchResponseJSON::CreateNewSubResponse();
    auto pkReadResponse = pkReadResponseWithCode.getBody();

    auto subRespStatus =
      process_pkread_response(amalloc,
                              resp_chain,
                              i,
                              &req_views[i],
                              pkReadResponse);
    if (!(subRespStatus.err_file_name[0] == '\0')) {
      std::cerr << "Error: " << subRespStatus.err_file_name << std::endl;
      return subRespStatus;
    }
    pkReadResponseWithCode.setBody(pkReadResponse);
    pkReadResponseWithCode.setMessage(subRespStatus.message);
    response.AddSubResponse(i, pkReadResponseWithCode);
  }
  return CRS_Status::SUCCESS.status;
}

void FeatureStoreCtrl::featureStore(
  const drogon::HttpRequestPtr &req,
  std::function<void(const drogon::HttpResponsePtr &)> &&callback) {

  /**
   * Processing a Feature Store REST API request goes through a pipeline.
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
  FsReadEndPointMetricsUpdater metricsUpdater(resp);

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
  DEB_FS_CTRL("\n\n JSON REQUEST: \n %s \n", json_str);
  size_t length        = req->getBody().length();
  if (unlikely(length > globalConfigs.internal.maxHttpReqSize)) {
    auto resp = drogon::HttpResponse::newHttpResponse();
    resp->setBody("Request too large");
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }
  DEB_FS_CTRL("Parse Feature Store request");
  jsonParser.copy_request(json_str, length);
  feature_store_data_structs::FeatureStoreRequest reqStruct;
  {
    RS_Status status = jsonParser.feature_store_parse(
      simdjson::padded_string_view(
        jsonParser.get_buffer().get(),
        length,
        globalConfigs.internal.maxHttpReqSize + simdjson::SIMDJSON_PADDING),
        reqStruct);

    if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                   drogon::HttpStatusCode::k200OK)) {
      resp->setBody(std::string(std::string("Error:") + status.message));
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }
  // Get metadata for Feature Store request
  char *metadata_cache_entry = nullptr;
  DEB_FS_CTRL("Get metadata for Feature Store request");
  auto [metadata, err] =
    metadata::FeatureViewMetadataCache_Get(reqStruct.featureStoreName,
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
#ifdef DEBUG_FS_CTRL
  auto feature_stores = metadata->featureStoreNames;
  for (const auto &db : feature_stores) {
    g_eventLogger->info("FS_STORE: ptr: %p, str: %s",
                        db.data(), std::string(db).c_str());
  }
#endif
  /* Authenticate before the checks below: their errors tell which serving
   * keys and features the view has. */
  DEB_FS_CTRL("Authenticate Feature Store request");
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
  DEB_FS_CTRL("Validate PK for Feature Store request");
  auto err1 = ValidatePrimaryKey(reqStruct.entries, metadata->validPrimayKeys);
  if (unlikely(err1 != nullptr)) {
    resp->setBody(err1->Error());
    resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
    callback(resp);
    return;
  }

  if (reqStruct.GetOptions().validatePassedFeatures) {
    DEB_FS_CTRL("Validate Passed features for Feature Store request");
    auto err2 = ValidatePassedFeatures(reqStruct.passedFeatures,
                                       metadata->prefixFeaturesLookup);
    if (unlikely(err2 != nullptr)) {
      resp->setBody(err2->Error());
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
  }
  // metadata is a structured binding, which [&] may capture only from C++20.
  auto respond = [&, metadata = metadata](
    const std::vector<PKReadResponseWithCodeJSON> &ronDbResult) {
    DEB_FS_CTRL("Get Feature values for  Feature Store request");
    auto [features, status, detailedStatus, fsErr] =
        GetFeatureValues(ronDbResult,
                         reqStruct.entries, *metadata,
                         reqStruct.GetOptions().includeDetailedStatus,
                         use_compressed);
    if (unlikely(fsErr != nullptr)) {
      resp->setBody(fsErr->Error());
      resp->setStatusCode(drogon::k500InternalServerError);
      callback(resp);
      return;
    }

    DEB_FS_CTRL("Fill Passed Feature values for  Feature Store request");
    auto fsResp = feature_store_data_structs::FeatureStoreResponse();
    FillPassedFeatures(features,
                       reqStruct.passedFeatures,
                       metadata->prefixFeaturesLookup,
                       metadata->featureIndexLookup);

    if (metadata->hasUnreadFeatureGroups()) {
      if (status == feature_store_data_structs::FeatureStatus::Complete) {
        status = feature_store_data_structs::FeatureStatus::Missing;
      }
    }

    fsResp.features = std::move(features);
    fsResp.status = status;
    if (reqStruct.metadataRequest.featureName ||
        reqStruct.metadataRequest.featureType) {
      fsResp.metadata = GetFeatureMetadata(metadata, reqStruct.metadataRequest);
    }
    if (reqStruct.GetOptions().includeDetailedStatus) {
      fsResp.detailedStatus = detailedStatus;
    }
    DEB_FS_CTRL("Send response for  Feature Store request");
    // JSON either way; use_compressed only decides whether Drogon may gzip it.
    resp->setContentTypeCode(drogon::CT_APPLICATION_JSON);
    resp->setAllowCompression(use_compressed);
    std::string respBody = std::move(fsResp).to_string();
#ifdef DEBUG_FS_CTRL
    printf("JSON response: %s\n", respBody.c_str());
#endif
    resp->setBody(std::move(respBody));
    resp->setStatusCode(drogon::HttpStatusCode::k200OK);
    callback(resp);
  };
  auto keyErr = ValidateComputedKeys(reqStruct.entries, *metadata);
  if (unlikely(keyErr != nullptr)) {
    resp->setBody(keyErr->Error());
    resp->setStatusCode(
      static_cast<drogon::HttpStatusCode>(keyErr->GetStatus()));
    callback(resp);
    return;
  }
  ArenaMalloc amalloc(64 * 1024);
  // Execute
  {
    DEB_FS_CTRL("Get Batch PK Read Params for Feature Store request");
    auto readParams = GetBatchPkReadParams(*metadata, reqStruct.entries);
    // Perform batch pk read
    auto noOps = readParams.size();
    if (unlikely(noOps == 0U && metadata->hasComputed)) {
      respond({});
      return;
    }
    if (unlikely(noOps == 0U)) {
      auto fsError =
        INCORRECT_PRIMARY_KEY->NewMessage("Feature store does not exist");
      resp->setBody(fsError->Error());
      resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
      callback(resp);
      return;
    }
    // Validate
    DEB_FS_CTRL("Validate Batch PK Read Params for Feature Store request");
    for (auto &readParam : readParams) {

      RS_Status status = readParam.validate();
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                     drogon::HttpStatusCode::k200OK)) {
        DEB_FS_CTRL("Failed Validate Batch PK Read Params: %s, code: %d",
                    status.message, status.code);
        auto fsError =
          TranslateRonDbError(drogon::k400BadRequest, status.message);
        resp->setBody(fsError->Error());
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
    }
    auto dbResponseIntf = getPkReadResponseJSON(*metadata);
    /* RONDB-1144: every buffer this request takes lives in these chains
     * and is returned when they go out of scope. */
    RS_BufferChain req_chain(RS_BufferChain::REQ, noOps);
    RS_BufferChain resp_chain(RS_BufferChain::RESP, noOps);
    {
      RS_Status status = req_chain.take_first();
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
    }
    for (Uint32 i = 0; i < noOps; i++) {
      RS_Status status = CRS_Status::SUCCESS.status;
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
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                     drogon::HttpStatusCode::k200OK)) {
        resp->setBody(std::string(status.message));
        resp->setStatusCode(drogon::HttpStatusCode::k400BadRequest);
        callback(resp);
        return;
      }
      view.size = reinterpret_cast<Uint32 *>(view.buffer)[PK_REQ_LENGTH_IDX];
      req_chain.advance(consumed);
    }
    // pk_batch_read
    {
      DEB_FS_CTRL("Perform Batch PK Read for Feature Store request");
      const std::vector<RS_RowSizeHint *> rowSizeHints =
        GetRowSizeHints(readParams);
      RS_Status status = pk_batch_read((void*)&amalloc,
                                       noOps,
                                       true,
                                       req_chain.views(),
                                       &resp_chain,
                                       currentThreadIndex,
                                       rl_identity.empty() ? nullptr
                                                           : rl_identity.c_str(),
                                       (unsigned int)rl_identity.size(),
                                       globalConfigs.rest.useSingleTransaction,
                                       nullptr,
                                       nullptr,
                                       rowSizeHints.data());
      if (unlikely(static_cast<drogon::HttpStatusCode>(status.http_code) !=
                   drogon::HttpStatusCode::k200OK)) {
        DEB_FS_CTRL("pk_batch_read failed: http_code: %u, message: %s",
                    status.http_code, status.message);
        auto fsError = TranslateRonDbError(status.http_code, status.message);
        resp->setBody(fsError->Error());
        resp->setStatusCode(
          static_cast<drogon::HttpStatusCode>(fsError->GetStatus()));
        callback(resp);
        return;
      }
    }
    {
      DEB_FS_CTRL("Process Batch PK Read response for Feature Store request");
      RS_Status status = process_responses(&amalloc,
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
    }
    // convert resp to json
    DEB_FS_CTRL("Response to JSON for  Feature Store request");
    std::vector<PKReadResponseWithCodeJSON> responses =
      dbResponseIntf.getResult();
    auto rondbResp = std::make_shared<BatchResponseJSON>();
    rondbResp->setResult(responses);
    auto fsError = checkRondbResponse(*rondbResp);
    if (unlikely(fsError != nullptr)) {
      resp->setBody(fsError->Error());
      resp->setStatusCode(
        static_cast<drogon::HttpStatusCode>(fsError->GetStatus()));
      callback(resp);
      return;
    }
    respond(rondbResp->getResult());
  }
}
