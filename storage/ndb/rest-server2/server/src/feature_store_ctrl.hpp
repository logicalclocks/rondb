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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_CTRL_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_CTRL_HPP_

#include "metadata.hpp"
#include "rdrs_dal.h"
#include "constants.hpp"
#include "feature_store_data_structs.hpp"
#include "operations_feature_store.hpp"
#include "feature_store_error_code.hpp"
#include "pk_data_structs.hpp"
#include "fs_cache.hpp"
#include <ArenaMalloc.hpp>

#include <drogon/drogon.h>
#include <drogon/HttpSimpleController.h>

const std::string JSON_NUMBER  = "NUMBER";
const std::string JSON_STRING  = "STRING";
const std::string JSON_BOOLEAN = "BOOLEAN";
const std::string JSON_NIL     = "NIL";
const std::string JSON_OTHER   = "OTHER";

class FeatureStoreCtrl : public drogon::HttpController<FeatureStoreCtrl> {
 public:
  METHOD_LIST_BEGIN
  ADD_METHOD_TO(FeatureStoreCtrl::featureStore,
                FEATURE_STORE_PATH,
                drogon::Post);
  ADD_METHOD_TO(FeatureStoreCtrl::featureStore,
                FEATURE_STORE_PATH_V2,
                drogon::Post);
  METHOD_LIST_END

  static void featureStore(
    const drogon::HttpRequestPtr &req,
    std::function<void(const drogon::HttpResponsePtr &)> &&callback);
};

std::shared_ptr<RestErrorCode>
ValidatePrimaryKey(
  const std::unordered_map<std::string, std::vector<char>> &entries,
  const std::unordered_map<std::string, bool> &validPrimaryKeys);

/* The data type check that RonDB makes for the key of a feature group it
 * reads, for the integer entity keys of the computed feature groups, but with
 * the range of the offline type, see addComputedKey. Returns the same error. */
std::shared_ptr<RestErrorCode> ValidateComputedKeys(
  const std::unordered_map<std::string, std::vector<char>> &entries,
  const metadata::FeatureViewMetadata &metadata);

std::shared_ptr<RestErrorCode> ValidatePassedFeatures(
  const std::unordered_map<std::string, std::vector<char>> &passedFeatures,
  const std::unordered_map<std::string,
    std::vector<metadata::FeatureMetadata>> &features);

std::shared_ptr<RestErrorCode> ValidateFeatureType(
  const std::vector<char> &feature,
  const std::string &featureType);

std::string mapFeatureTypeToJsonType(const std::string &featureType);

std::tuple<std::string, std::shared_ptr<RestErrorCode>>
getJsonType(const std::vector<char> &jsonString);

std::shared_ptr<RestErrorCode>
checkRondbResponse(const BatchResponseJSON &rondbResp);

std::vector<feature_store_data_structs::FeatureMetadata>
GetFeatureMetadata(
  const metadata::FeatureViewMetadata *metadata,
  const feature_store_data_structs::MetadataRequest &metaRequest);

std::shared_ptr<RestErrorCode>
TranslateRonDbError(int code, const std::string &err);

std::tuple<std::vector<std::vector<char>>,
  feature_store_data_structs::FeatureStatus,
  std::vector<feature_store_data_structs::DetailedStatus>,
  std::shared_ptr<RestErrorCode>>
GetFeatureValues(
  const std::vector<PKReadResponseWithCodeJSON> &ronDbResult,
  const std::unordered_map<std::string,
  std::vector<char>> &entries,
  const metadata::FeatureViewMetadata &featureView,
  bool includeDetailedStatus,
  bool & use_compressed);

/* Entries per chunk when the feature values of many entries are decoded
 * on the rdrs_parallel helpers. */
constexpr std::size_t kFeatureDecodeGrain = 8;

/* How many rdrs_parallel helpers may decode (GetFeatureValues) the feature
 * values of `entries` entries of `featureView` at once; 0 = decode them on
 * the request thread. */
std::size_t FeatureDecodeHelpers(
  std::size_t entries,
  const metadata::FeatureViewMetadata &featureView);

std::vector<PKReadParams>
GetBatchPkReadParams(
  const metadata::FeatureViewMetadata &metadata,
  const std::unordered_map<std::string,
  std::vector<char>> &entries);

/* The parts of a feature group's PK read that do not depend on the entry:
 * built once per request, then GetPkReadParams adds an entry's key
 * filters. GetBatchPkReadParams is the two together. */
struct PKReadTemplate {
  const metadata::FeatureGroupFeatures *fgFeature;
  std::string_view db;
  std::string table;
  std::vector<PKReadReadColumn> columns;
  std::string operationId;
};

std::vector<PKReadTemplate>
GetPkReadTemplates(const metadata::FeatureViewMetadata &metadata);

/* The learned row size of each read's feature group, for pk_batch_read:
 * the read window's byte cap charges each read from it. */
std::vector<RS_RowSizeHint *>
GetRowSizeHints(const std::vector<PKReadParams> &readParams);

PKReadParams
GetPkReadParams(
  const PKReadTemplate &t,
  const std::unordered_map<std::string, std::vector<char>> &entries);

void FillPassedFeatures(
  std::vector<std::vector<char>> &features,
  const std::unordered_map<std::string,
  std::vector<char>> &passedFeatures,
  std::unordered_map<std::string,
  std::vector<metadata::FeatureMetadata>> featureMetadataMap,
  const std::unordered_map<std::string, int> &indexLookup);

struct RS_BufferChain;
RS_Status process_responses(
  ArenaMalloc*,
  const RS_BufferChain &resp_chain,
  RS_Buffer *req_views,
  Uint32 noOps,
  BatchResponseJSON &response);
/* The same for operations [first, last) only. */
RS_Status process_responses(ArenaMalloc *amalloc,
                            const RS_BufferChain &resp_chain,
                            RS_Buffer *req_views,
                            Uint32 first,
                            Uint32 last,
                            BatchResponseJSON &response);

void FillPrimaryKey(
  const metadata::FeatureViewMetadata &featureView,
  std::vector<std::vector<char>> &featureValues,
  const std::vector<std::string> &joinKeys, const std::vector<char> &value);

class CacheEntryRefCounter {
  public:
  CacheEntryRefCounter(char *cache_entry) {
    m_cache_entry = cache_entry;
  }
  ~CacheEntryRefCounter() {
    if (m_cache_entry)
      fs_cache_dec_ref_count(m_cache_entry);
  }
  char *m_cache_entry;
};
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_CTRL_HPP_
