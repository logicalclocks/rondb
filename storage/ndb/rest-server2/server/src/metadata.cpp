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

#include "metadata.hpp"
#include "api_key.hpp"
#include "error_strings.h"
#include "ndb_types.h"
#include "operations_feature_store.hpp"
#include "rdrs_dal.hpp"
#include "fs_cache.hpp"

#include <algorithm>
#include <optional>
#include <tuple>
#include <atomic>
#include <cstdint>
#include <unordered_set>
#include <util/require.h>
#include <EventLogger.hpp>

extern EventLogger *g_eventLogger;

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_MD_CACHE 1
#define INFO_MD_CACHE 1
#endif

#ifdef DEBUG_MD_CACHE
#define DEB_MD_CACHE(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_MD_CACHE(...) do { } while (0)
#endif

#ifdef INFO_MD_CACHE
#define INF_MD_CACHE(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define INF_MD_CACHE(...) do { } while (0)
#endif

namespace metadata {

bool FeatureMetadata::isComplex() const {
  static const std::unordered_map<std::string, bool> complexFeature{
      {"MAP", true}, {"ARRAY", true}, {"STRUCT", true}, {"UNIONTYPE", true}};
  std::string baseType = type.substr(0, type.find('<'));
  std::transform(baseType.begin(), baseType.end(), baseType.begin(), ::toupper);
  return complexFeature.count(baseType) > 0 && complexFeature.at(baseType);
}

namespace {
std::atomic<bool> g_nativeDecoderEnabled{true};
std::atomic<bool> g_failNativeDecodeForTests{false};

/* Decode failures and fallbacks are logged, but per kind at the 1st, 2nd,
 * 4th, 8th, ... occurrence only, with the running count: a feature with
 * corrupt data is read on every request, and logging each one would flood
 * the log and slow the request path. */
std::atomic<std::uint64_t> g_nativeDeclines{0};    // fell back to Go
std::atomic<std::uint64_t> g_decodeFailures{0};    // no JSON at all

/* The schema of one feature: the record wrapper names the feature group
 * and the feature (FeatureGroupAvroSchema::getAvroSchema). */
std::string schemaForLog(const std::string &schemaJson) {
  constexpr std::size_t kMax = 300;
  if (schemaJson.size() <= kMax) return schemaJson;
  return schemaJson.substr(0, kMax) + "...";
}

void logAvro(bool error, const std::string &msg) {
  if (g_eventLogger == nullptr) return;  // unit tests without ndb_init()
  if (error) {
    g_eventLogger->error("%s", msg.c_str());
  } else {
    g_eventLogger->warning("%s", msg.c_str());
  }
}

/* True at the 1st, 2nd, 4th, 8th, ... call for this counter. */
bool logThisOne(std::atomic<std::uint64_t> &counter, std::uint64_t &count) {
  count = counter.fetch_add(1, std::memory_order_relaxed) + 1;
  return (count & (count - 1)) == 0;
}
}  // namespace

void AvroDecoder::setNativeDecoderEnabled(bool enabled) {
  g_nativeDecoderEnabled.store(enabled);
}

void AvroDecoder::failNativeDecodeForTests(bool fail) {
  g_failNativeDecodeForTests.store(fail);
}

AvroDecoder::AvroDecoder() = default;

AvroDecoder::~AvroDecoder() {
}

void AvroDecoder::unregister_with_go_layer() {
  // unregister_schema
  if (schemaID != -1) {
    DEB_MD_CACHE("Removing Schemd %s. ID: %d from the golang layer",
      schemaStr, schemaID);
    unregister_schema(schemaID);
    schemaID = -1;
  }
}

RS_Status AvroDecoder::register_with_go_layer() {
  nativeSchema = g_nativeDecoderEnabled.load()
                     ? avrojson::compile(schemaJson)
                     : nullptr;
  if (g_nativeDecoderEnabled.load() && nativeSchema == nullptr) {
    logAvro(false, "Native Avro decoder: schema not supported, the Go layer "
                   "decodes this feature (slower): " +
                   schemaForLog(schemaJson));
  }
  GoString goString;
  goString.p = schemaJson.c_str();
  goString.n = schemaJson.length();
  ErrorCode err = register_schema(goString, &this->schemaID);
  if (err != NO_ERROR) {
    this->schemaID = -1;
    /* The Go layer rejects some schemas Hopsworks generates (map<string,_>);
     * the native transcoder alone serves those. */
    if (nativeSchema != nullptr) return CRS_Status::SUCCESS.status;
    logAvro(true, "Avro schema supported by neither the native decoder nor "
                  "the Go layer (" + std::string(rdrsErrorMessage(err)) +
                  "); this feature cannot be read: " +
                  schemaForLog(schemaJson));
    return CRS_Status(HTTP_CODE::SERVER_ERROR, std::string(rdrsErrorMessage(err))).status;
  }

  return CRS_Status::SUCCESS.status;
}

//typedef struct { void *data; GoInt len; GoInt cap; } GoSlice;
std::pair<RS_Status, std::optional<std::vector<char>>>
  AvroDecoder::decode(std::vector<Uint8> &inData) const {
  if (nativeSchema != nullptr) {
    std::vector<char> json;
    json.reserve(inData.size() * 3 + 16);
    bool tooLarge = false;
    if (likely(!g_failNativeDecodeForTests.load(std::memory_order_relaxed)) &&
        likely(avrojson::transcode(*nativeSchema, inData.data(),
                                   inData.size(), json, &tooLarge))) {
      return {CRS_Status::SUCCESS.status, std::move(json)};
    }
    /* Malformed data, or a value no JSON represents. The Go layer is a valid
     * second opinion only where its output is defined to be the same, and
     * never for a value whose JSON would exceed the output limit: that
     * would only move the memory blow-up into Go. */
    std::uint64_t count = 0;
    if (tooLarge || schemaID < 0 || !avrojson::sameAsGo(*nativeSchema)) {
      if (logThisOne(g_decodeFailures, count)) {
        logAvro(true, std::string("Native Avro decoder failed on a value of ") +
                      std::to_string(inData.size()) + " bytes (" +
                      (tooLarge ? "its JSON would exceed the output limit"
                                : "malformed, or not representable") +
                      ") and the Go layer cannot decode this schema; the "
                      "request fails (" + std::to_string(count) +
                      " such failures so far). Schema: " +
                      schemaForLog(schemaJson));
      }
      return {CRS_Status(HTTP_CODE::SERVER_ERROR,
                         "Failed to decode the Avro value of a complex feature")
                  .status,
              std::nullopt};
    }
    if (logThisOne(g_nativeDeclines, count)) {
      logAvro(false, "Native Avro decoder declined a value of " +
                     std::to_string(inData.size()) + " bytes (malformed, or "
                     "not representable); the Go layer decodes it (" +
                     std::to_string(count) + " such values so far). Schema: " +
                     schemaForLog(schemaJson));
    }
  }
  return decodeWithGo(inData);
}

std::pair<RS_Status, std::optional<std::vector<char>>>
  AvroDecoder::decodeWithGo(const std::vector<Uint8> &inData) const {
  if (schemaID < 0) {
    return {CRS_Status(HTTP_CODE::SERVER_ERROR,
                       "The Go layer does not support this Avro schema")
                .status,
            std::nullopt};
  }

  GoSlice goSlice ;
  goSlice.data = (void*)inData.data();
  goSlice.len = inData.size();
  goSlice.cap = inData.size(); 

  char *out = nullptr;
  Int32 outLen = 0;

  ErrorCode err = unmarshal_avro(schemaID, goSlice, &out, &outLen);
  if ( err != NO_ERROR ){
    std::uint64_t count = 0;
    if (logThisOne(g_decodeFailures, count)) {
      logAvro(true, "Go layer failed to decode an Avro value of " +
                    std::to_string(inData.size()) + " bytes (" +
                    std::string(rdrsErrorMessage(err)) + "); the request "
                    "fails (" + std::to_string(count) + " such failures so "
                    "far). Schema: " + schemaForLog(schemaJson));
    }
    return {CRS_Status(HTTP_CODE::SERVER_ERROR, std::string(rdrsErrorMessage(err))).status, std::nullopt};
  }

  std::vector<char> jsonString(out, out + outLen);
  free(out);
  return {CRS_Status::SUCCESS.status, jsonString};
}

RS_Status AvroDecoder::decode(const Uint8 *data,
                              size_t len,
                              std::string &json) const {
  GoSlice goSlice;
  // The Go side only reads the input.
  goSlice.data = const_cast<Uint8 *>(data);
  goSlice.len = len;
  goSlice.cap = len;

  char *out = nullptr;
  Int32 outLen = 0;

  ErrorCode err = unmarshal_avro(schemaID, goSlice, &out, &outLen);
  if (err != NO_ERROR) {
    return CRS_Status(HTTP_CODE::SERVER_ERROR,
                      std::string(rdrsErrorMessage(err))).status;
  }
  json.assign(out, outLen);
  free(out);
  return CRS_Status::SUCCESS.status;
}

/* The key helpers below run per row and per feature on the request path:
 * build them by concatenation, not std::ostringstream, whose construction
 * (locale and facet lookups) cost about a fifth of rdrs2's CPU there. */
std::string getFeatureGroupServingKey(int joinIndex, int featureGroupId) {
  std::string key = std::to_string(joinIndex);
  key += '|';
  key += std::to_string(featureGroupId);
  return key;
}

std::string GetServingKey(int joinIndex, const std::string &featureName) {
  std::string key = std::to_string(joinIndex);
  key += '|';
  key += featureName;
  return key;
}

std::string getFeatureGroupIndexKey(int joinIndex, int fgId) {
  std::string key = std::to_string(joinIndex);
  key += '|';
  key += std::to_string(fgId);
  return key;
}

std::string GetFeatureGroupKeyByFeature(const FeatureMetadata &feature) {
  return getFeatureGroupIndexKey(feature.joinIndex, feature.featureGroupId);
}

std::string GetFeatureGroupKeyByTDFeature(const FeatureGroupFeatures &feature) {
  return getFeatureGroupIndexKey(feature.joinIndex, feature.featureGroupId);
}

std::string GetFeatureIndexKeyByFgIndexKey(const std::string &fgKey,
                                           const std::string &featureName) {
  std::string key;
  key.reserve(fgKey.size() + 1 + featureName.size());
  key += fgKey;
  key += '|';
  key += featureName;
  return key;
}

std::string getFeatureIndexKey(int joinIndex, int fgId, const std::string &f) {
  return GetFeatureIndexKeyByFgIndexKey(getFeatureGroupIndexKey(joinIndex, fgId), f);
}

std::string GetFeatureIndexKeyByFeature(const FeatureMetadata &feature) {
  return getFeatureIndexKey(feature.joinIndex, feature.featureGroupId, feature.name);
}

/*
 * Populate the feature_store_scan fields of a FeatureViewMetadata: locate
 * the root feature group and decide whether the view is a star schema.
 * Computed once per cache entry.
 */
static void computeRootFgInfo(FeatureViewMetadata *md) {
  md->rootFgIndex = -1;
  md->isStarSchema = false;

  for (size_t i = 0; i < md->featureGroupFeatures.size(); i++) {
    if (md->featureGroupFeatures[i].joinIndex == 0) {
      md->rootFgIndex = static_cast<int>(i);
      break;
    }
  }
  if (md->rootFgIndex < 0) {
    return;
  }
  const FeatureGroupFeatures &root = md->featureGroupFeatures[md->rootFgIndex];
  if (root.primaryKeyMap.empty()) {
    return;
  }

  /* Every joined serving key must be derivable from the root row: not
   * required, and joined on (requiredEntry) a root serving key. */
  std::unordered_set<std::string> rootEntryNames;
  for (const ServingKey &sk : root.primaryKeyMap) {
    for (const std::string &name : ServingKeyEntryNames(sk)) {
      rootEntryNames.insert(name);
    }
  }

  for (size_t i = 0; i < md->featureGroupFeatures.size(); i++) {
    if (static_cast<int>(i) == md->rootFgIndex) {
      continue;
    }
    const FeatureGroupFeatures &fg = md->featureGroupFeatures[i];
    if (fg.isSpine()) {
      /* Spine feature groups are never read; they do not constrain the join */
      continue;
    }
    /* A computed feature group is not read either, but it does constrain the
     * join: the client reads it with RonSQL and needs its entity key, which
     * a scan can only take from the root row. */
    if (fg.primaryKeyMap.empty()) {
      return;
    }
    for (const ServingKey &sk : fg.primaryKeyMap) {
      const std::string &joinColumn =
        sk.requiredEntry.empty() ? sk.featureName : sk.requiredEntry;
      if (sk.required || rootEntryNames.count(joinColumn) == 0) {
        return;
      }
    }
  }
  md->isStarSchema = true;
}

std::vector<std::string> ServingKeyEntryNames(const ServingKey &key) {
  std::vector<std::string> names;
  for (const std::string &n : {key.requiredEntry,
                               key.prefix + key.featureName,
                               key.featureName}) {
    if (!n.empty() &&
        std::find(names.begin(), names.end(), n) == names.end()) {
      names.push_back(n);
    }
  }
  return names;
}

/* Adds feature to keys if it is an integer entity key of its computed
 * feature group. The range comes from the offline type, the only one in the
 * metadata of the view. A read uses the type of the online column, so if that
 * one is wider, a read accepts keys that are refused here. */
static void addComputedKey(const FeatureGroupFeatures &fg,
                           const FeatureMetadata &feature,
                           std::vector<ComputedKey> &keys) {
  ComputedKey key;
  if (feature.type == "tinyint") {
    key.type = "TINYINT";
    key.min = INT8_MIN;
    key.max = INT8_MAX;
  } else if (feature.type == "smallint") {
    key.type = "SMALLINT";
    key.min = INT16_MIN;
    key.max = INT16_MAX;
  } else if (feature.type == "int") {
    key.type = "INT";
    key.min = INT32_MIN;
    key.max = INT32_MAX;
  } else if (feature.type == "bigint") {
    key.type = "BIGINT";
    key.min = INT64_MIN;
    key.max = INT64_MAX;
  } else {
    return;
  }
  for (const ServingKey &servingKey : fg.primaryKeyMap) {
    if (servingKey.featureName == feature.name) {
      key.entryNames = ServingKeyEntryNames(servingKey);
      key.column = servingKey.featureName;
      keys.push_back(std::move(key));
      return;
    }
  }
}

std::tuple<FeatureViewMetadata*, RS_Status>
newFeatureViewMetadata(const std::string &featureStoreName,
                       int featureStoreId,
                       const std::string &featureViewName,
                       int featureViewId,
                       int featureViewVersion,
                       const std::vector<FeatureMetadata> &features,
                       const std::vector<ServingKey> &servingKeys) {
  std::unordered_map<std::string, bool> validPrimaryKeysMap;
  std::unordered_map<std::string, ServingKey> primaryKeyMap;
  std::unordered_map<std::string, std::vector<ServingKey>> fgPrimaryKeyMap;
  std::unordered_map<std::string, std::vector<std::string>> prefixJoinKeyMap;
  std::unordered_map<std::string, std::vector<std::string>> joinKeyMap;
  std::unordered_map<std::string, std::vector<std::string>> requiredJoinKeyMap;
  // key: serving key prefix + fname
  std::unordered_map<std::string, ServingKey> servingKeyMap;

  for (const auto &key : servingKeys) {
    servingKeyMap[key.prefix + key.featureName] = key;
  }
  for (const auto &key : servingKeys) {
    // std::cout << key.to_string() << std::endl;
    std::string prefixFeatureName = key.prefix + key.featureName;
    validPrimaryKeysMap[prefixFeatureName] = true;
    validPrimaryKeysMap[key.featureName] = true;

    prefixJoinKeyMap[prefixFeatureName].emplace_back(prefixFeatureName);
    joinKeyMap[key.featureName].emplace_back(prefixFeatureName);

    if (key.required) {
      requiredJoinKeyMap[prefixFeatureName].push_back(prefixFeatureName);
    } else {
      if (!key.requiredEntry.empty()) {
        requiredJoinKeyMap[key.joinOn].push_back(prefixFeatureName);
      }
    }
    primaryKeyMap[GetServingKey(key.joinIndex, key.featureName)] = key;
    std::string fgKey =
      getFeatureGroupServingKey(key.joinIndex, key.featureGroupId);
    fgPrimaryKeyMap[fgKey].push_back(key);
  }
  std::unordered_map<std::string, std::vector<FeatureMetadata>> prefixColumns;
  std::unordered_map<std::string, std::vector<FeatureMetadata>> fgFeatures;
  for (const auto &feature : features) {
    if (feature.label)
      continue;

    auto prefixFeatureName = feature.prefix + feature.name;
    prefixColumns[prefixFeatureName].emplace_back(feature);
    std::string featureKey =
      getFeatureGroupIndexKey(feature.joinIndex, feature.featureGroupId);
    fgFeatures[featureKey].push_back(feature);
  }

  auto fgFeaturesArray = std::vector<FeatureGroupFeatures>();
  for (auto &kvp : fgFeatures) {
    auto featureValue = kvp.second;
    auto feature      = featureValue.front();

    auto fgFeature = FeatureGroupFeatures();
    fgFeature.featureStoreName = feature.featureStoreName;
    fgFeature.featureStoreId = feature.featureStoreId;
    fgFeature.featureGroupName = feature.featureGroupName;
    fgFeature.featureGroupVersion = feature.featureGroupVersion;
    fgFeature.featureGroupId = feature.featureGroupId;
    fgFeature.onDemandFeatureGroupID = feature.onDemandFeatureGroupID;
    fgFeature.spine = feature.spine;
    fgFeature.computed = feature.computed;
    fgFeature.features = featureValue;
    // std::cout << "fgFeature: " << fgFeature.to_string() << std::endl;

    auto fgServingKey =
      getFeatureGroupServingKey(feature.joinIndex, feature.featureGroupId);
    // std::cout << "fgServingKey: " << fgServingKey << std::endl;
    auto it = fgPrimaryKeyMap.find(fgServingKey);
    // std::cout << "fgPrimaryKeyMap: " << std::endl;
    // for (const auto &key : fgPrimaryKeyMap) {
    //   std::cout << key.first << " : ";
    //   for (const auto &k : key.second) {
    //     std::cout << k.to_string() << " ";
    //   }
    //   std::cout << std::endl;
    // }
    if (it != fgPrimaryKeyMap.end()) {
      fgFeature.primaryKeyMap = it->second;
      // std::cout << "fgFeature.primaryKeyMap: " <<
      // fgFeature.primaryKeyMap.size() << std::endl;
    }
    fgFeature.joinIndex = feature.joinIndex;
    fgFeaturesArray.push_back(fgFeature);
  }
  // Sort features by index and populate feature index lookup
  auto sortedFeatures = features;
  std::sort(sortedFeatures.begin(),
            sortedFeatures.end(),
            [](const FeatureMetadata &a,
            const FeatureMetadata &b) { return a.index < b.index; });

  auto featureIndex = std::unordered_map<std::string, int>();
  int featureCount  = 0;
  for (const auto &feature : sortedFeatures) {
    if (feature.label)
      continue;

    std::string featureIndexKey   = GetFeatureIndexKeyByFeature(feature);
    featureIndex[featureIndexKey] = featureCount++;
  }
  bool hasSpine = false;
  bool hasComputed = false;
  std::vector<ComputedKey> computedKeys;
  auto complexFeatures = std::unordered_map<std::string, AvroDecoder>();
  auto fgSchemaCache = std::unordered_map<int, FeatureGroupAvroSchema>();
  int projectId = 0;
  FeatureGroupAvroSchema newFgSchema;
  std::string schema;
  AvroDecoder codec;
  RS_Status status;
  for (const auto &fgFeature : fgFeaturesArray) {
    for (const auto &feature : fgFeature.features) {

      if (feature.isSpine()) {
        hasSpine = true;
      }

      if (feature.computed) {
        hasComputed = true;
        addComputedKey(fgFeature, feature, computedKeys);
      }

      if (feature.isComplex() && fgFeature.isRead()) {
        auto it = fgSchemaCache.find(feature.featureGroupId);
        if (it == fgSchemaCache.end()) {
          std::tie(projectId, status) =
            GetProjectID(fgFeature.featureStoreId);
          if (status.http_code !=
              static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
            return {nullptr, status};
          }
          // TODO logger
          std::tie(newFgSchema, status) = GetFeatureGroupAvroSchema(
              fgFeature.featureGroupName,
              fgFeature.featureGroupVersion,
              projectId);
          if (status.http_code !=
              static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
            return {nullptr, status};
          }

          fgSchemaCache[feature.featureGroupId] = newFgSchema;
        }
        std::tie(schema, status) =
          fgSchemaCache[feature.featureGroupId].getSchemaByFeatureName(
            feature.name);
        if (status.http_code !=
            static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
          return {nullptr, status};
        }
        codec = AvroDecoder(schema);
        status = codec.register_with_go_layer();
        if (status.http_code !=
            static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
          return {nullptr, status};
        }

        auto featureIndexKey = GetFeatureIndexKeyByFeature(feature);
        complexFeatures[featureIndexKey] = codec;
      }
    }
  }
  FeatureViewMetadata *metadata = new FeatureViewMetadata();
  metadata->featureStoreName = featureStoreName;
  auto fsNames = std::vector<std::string_view>();
  auto fsNameMap = std::unordered_map<std::string, bool>();
  metadata->featureGroupFeatures = fgFeaturesArray;

  for (const auto &fgf : metadata->featureGroupFeatures) {
    if (!fsNameMap[fgf.featureStoreName]) {
      const std::string_view &fsName = fgf.featureStoreName;
      DEB_MD_CACHE("fsName: ptr: %p, str: %s, from: %s",
                   fsName.data(),
                   std::string(fsName).c_str(),
                   fgf.featureStoreName.c_str());
      fsNames.push_back(fsName);
      fsNameMap[fgf.featureStoreName] = true;
    }
  }

  if (!fsNameMap[metadata->featureStoreName]) {
    const std::string_view fsName = metadata->featureStoreName;
    fsNames.push_back(fsName);
    fsNameMap[metadata->featureStoreName] = true;
  }
  auto numOfFeature = featureIndex.size();

  metadata->featureStoreId = featureStoreId;
  metadata->featureViewName = featureViewName;
  metadata->featureViewId = featureViewId;
  metadata->featureViewVersion = featureViewVersion;
  metadata->prefixFeaturesLookup = prefixColumns;
  metadata->numOfFeatures = numOfFeature;
  metadata->featureIndexLookup = featureIndex;
  metadata->featureStoreNames = fsNames;
  metadata->primaryKeyMap = primaryKeyMap;
  metadata->validPrimayKeys = validPrimaryKeysMap;
  metadata->prefixJoinKeyMap = prefixJoinKeyMap;
  metadata->requiredJoinKeyMap = requiredJoinKeyMap;
  metadata->joinKeyMap = joinKeyMap;
  metadata->complexFeatures = complexFeatures;
  metadata->hasSpine = hasSpine;
  metadata->hasComputed = hasComputed;
  metadata->computedKeys = std::move(computedKeys);
  computeRootFgInfo(metadata);
  return {metadata, CRS_Status::SUCCESS.status};
}

std::string getFeatureViewCacheKey(const std::string &featureStoreName,
                                   const std::string &featureViewName,
                                   int featureViewVersion) {
  std::string key;
  key.reserve(featureStoreName.size() + featureViewName.size() + 16);
  key += featureStoreName;
  key += '|';
  key += featureViewName;
  key += '|';
  key += std::to_string(featureViewVersion);
  return key;
}

std::tuple<FeatureViewMetadata*, std::shared_ptr<RestErrorCode>>
  GetFeatureViewMetadata(const std::string &featureStoreName,
                         const std::string &featureViewName,
                         int featureViewVersion) {
  RS_Status status;
  int fsID = 0;
  std::tie(fsID, status) = GetFeatureStoreID(featureStoreName);
  if (status.http_code !=
      static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    if (std::string(status.message).find(ERROR_NOT_FOUND) !=
          std::string::npos) {
      return {nullptr,
              std::make_shared<RestErrorCode>(FS_NOT_EXIST)};
    }
    return
      {nullptr,
      std::make_shared<RestErrorCode>(
        FS_READ_FAIL->NewMessage(status.message))};
  }

  int fvID = 0;
  std::tie(fvID, status) =
    GetFeatureViewID(fsID, featureViewName, featureViewVersion);
  if (status.http_code !=
      static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    if (std::string(status.message).find(ERROR_NOT_FOUND) !=
          std::string::npos) {
      return {nullptr,
              std::make_shared<RestErrorCode>(FV_NOT_EXIST)};
    }
    return
      {nullptr,
       std::make_shared<RestErrorCode>(
         FV_READ_FAIL->NewMessage(status.message))};
  }
  std::unordered_map<int, TrainingDatasetJoin> joinIdToJoin;
  std::vector<TrainingDatasetJoin> tdJoins;
  std::tie(tdJoins, status) = GetTrainingDatasetJoinData(fvID);
  if (status.http_code !=
        static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    if (std::string(status.message).find(ERROR_NOT_FOUND) !=
          std::string::npos) {
      return {nullptr,
              std::make_shared<RestErrorCode>(FG_NOT_EXIST->NewMessage(
                "Feature view may contain deleted feature groups."))};
    }
    return {nullptr,
            std::make_shared<RestErrorCode>(
              TD_JOIN_READ_FAIL->NewMessage(status.message))};
  }
  for (const auto &tdj : tdJoins) {
    joinIdToJoin[tdj.id] = tdj;
  }
  std::vector<TrainingDatasetFeature> tdfs;
  std::tie(tdfs, status) = GetTrainingDatasetFeature(fvID);
  if (status.http_code !=
        static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    if (std::string(status.message).find(ERROR_NOT_FOUND) !=
          std::string::npos) {
      return {nullptr,
              std::make_shared<RestErrorCode>(
                FG_NOT_EXIST->NewMessage(
                  "Feature view may contain deleted feature groups."))};
    }
    return {nullptr,
            std::make_shared<RestErrorCode>(
              TD_FEATURE_READ_FAIL->NewMessage(status.message))};
  }
  std::vector<FeatureMetadata> features(tdfs.size());
  std::unordered_map<int, std::string> fsIdToName;
  std::unordered_map<int, FeatureGroup> fgCache;
  for (size_t i = 0; i < tdfs.size(); ++i) {
    const auto &tdf = tdfs[i];
    if (tdf.featureGroupID == 0) {
      return {nullptr,
              std::make_shared<RestErrorCode>(FG_NOT_EXIST->NewMessage(
                "Cannot get the feature group of feature `" + tdf.name +
                           "`. Check if the feature group still exists."))};
    }
    FeatureGroup featureGroup;
    if (fgCache.find(tdf.featureGroupID) != fgCache.end()) {
      featureGroup = fgCache[tdf.featureGroupID];
    } else {
      std::tie(featureGroup, status) = GetFeatureGroupData(tdf.featureGroupID);
      if (status.http_code !=
            static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
        if (std::string(status.message).find(ERROR_NOT_FOUND)!=
              std::string::npos) {
          return {nullptr,
                  std::make_shared<RestErrorCode>(FG_NOT_EXIST)};
        }
        return {nullptr,
                std::make_shared<RestErrorCode>(
                  FG_READ_FAIL->NewMessage(status.message))};
      }
    }
    auto feature = FeatureMetadata();
    if (fsIdToName.find(featureGroup.featureStoreId) != fsIdToName.end()) {
      feature.featureStoreName = fsIdToName[featureGroup.featureStoreId];
    } else {
      std::tie(feature.featureStoreName, status) =
        GetFeatureStoreName(featureGroup.featureStoreId);
      fsIdToName[featureGroup.featureStoreId] = feature.featureStoreName;
      if (status.http_code !=
            static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
        if (std::string(status.message).find(ERROR_NOT_FOUND) !=
              std::string::npos) {
          return {nullptr,
                  std::make_shared<RestErrorCode>(FS_NOT_EXIST)};
        }
        return {nullptr,
                std::make_shared<RestErrorCode>(
                  FS_READ_FAIL->NewMessage(status.message))};
      }
    }
    feature.featureGroupName = featureGroup.name;
    feature.featureGroupVersion = featureGroup.version;
    feature.featureGroupId = tdf.featureGroupID;
    feature.featureStoreId = featureGroup.featureStoreId;
    feature.onDemandFeatureGroupID = featureGroup.onDemandFeatureGroupID;
    feature.spine = featureGroup.spine;
    feature.id = tdf.featureID;
    feature.name = tdf.name;
    feature.type = tdf.type;
    feature.index = tdf.idx;
    feature.label = tdf.label == 1;
    feature.prefix = joinIdToJoin[tdf.tdJoinID].prefix;
    feature.joinIndex = joinIdToJoin[tdf.tdJoinID].index;
    feature.computed = joinIdToJoin[tdf.tdJoinID].computed;
    features[i] = feature;
  }
  std::vector<ServingKey> servingKeys;
  std::tie(servingKeys, status) = GetServingKeys(fvID);
  if (status.http_code !=
        static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    return {nullptr,
            std::make_shared<RestErrorCode>(
              FV_READ_FAIL->NewMessage("Failed to read serving keys."))};
  }
  DEB_MD_CACHE("Create new FeatureViewMetadata for FS: ptr: %p, str: %s",
               featureStoreName.c_str(), featureStoreName.c_str());
  FeatureViewMetadata *featureViewMetadata;
  std::tie(featureViewMetadata, status) = newFeatureViewMetadata(
      featureStoreName,
      fsID,
      featureViewName,
      fvID,
      featureViewVersion,
      features,
      servingKeys);
  if (status.http_code !=
        static_cast<HTTP_CODE>(drogon::HttpStatusCode::k200OK)) {
    return {nullptr,
            std::make_shared<RestErrorCode>(
              FV_READ_FAIL->NewMessage(status.message))};
  }
  return {featureViewMetadata, nullptr};
  //return {std::make_shared<FeatureViewMetadata>(featureViewMetadata), nullptr};
}

std::tuple<FeatureViewMetadata*, std::shared_ptr<RestErrorCode>>
  FeatureViewMetadataCache_Get(const std::string &featureStoreName,
                               const std::string &featureViewName,
                               int featureViewVersion,
                               const std::string *apiKey,
                               RS_Status *authStatus,
                               char **metadata_cache_entry) {
  std::string fvCacheKey =
      getFeatureViewCacheKey(featureStoreName,
                             featureViewName,
                             featureViewVersion);
  *authStatus = CRS_Status::SUCCESS.status;
  FSCacheEntry *entry = nullptr;
  auto cache_metadata =
    fs_metadata_cache_get(fvCacheKey, &entry, apiKey == nullptr);
  if (cache_metadata == nullptr && apiKey != nullptr) {
    // Not in the cache, or an error is. There is no metadata to check the
    // access with, but the error must not tell a caller without access to the
    // feature store what exists in it, or whether it exists.
    TableAccessRequest storeReq;
    storeReq.db = featureStoreName;
    storeReq.metadata_only = true;
    *authStatus =
      authenticate(*apiKey, std::vector<TableAccessRequest>{storeReq});
    if (authStatus->http_code != HTTP_CODE::SUCCESS) {
      *metadata_cache_entry = (char*)entry;
      return {nullptr, nullptr};
    }
    if (entry == nullptr) {
      cache_metadata = fs_metadata_cache_get(fvCacheKey, &entry);
    }
  }
  *metadata_cache_entry = (char*)entry;
  if (entry == nullptr) {
    require(cache_metadata == nullptr);
    DEB_MD_CACHE("Cached Key failed with FETCH_METADATA_FROM_CACHE_FAIL");
    return {nullptr, FETCH_METADATA_FROM_CACHE_FAIL};
  } else if (entry->m_errorCode != nullptr) {
    DEB_MD_CACHE("Cached Key %s failed with error: %s",
                 entry->m_key.c_str(),
                 entry->m_errorCode->ToString().c_str());
    return {nullptr, entry->m_errorCode};
  }
  if (!cache_metadata) {
    DEB_MD_CACHE("Failed retrieve from cache, now retrieve from RonDB");
    FeatureViewMetadata *metadata;
    std::shared_ptr<RestErrorCode> errorCode;
    std::tie(metadata, errorCode) =
        GetFeatureViewMetadata(featureStoreName,
                               featureViewName,
                               featureViewVersion);
    if (errorCode) {
      DEB_MD_CACHE("Key %s failed with error",
                   entry->m_key.c_str());
      fs_metadata_update_cache(nullptr, entry, errorCode);
      return {nullptr, errorCode};
    }
    fs_metadata_update_cache(metadata, entry, nullptr);
    cache_metadata = metadata;
  }
  if (apiKey != nullptr) {
    // Access to the feature store, and to the features and the primary key of
    // every feature group
    *authStatus = authenticate(*apiKey, *cache_metadata);
    if (authStatus->http_code != HTTP_CODE::SUCCESS) {
      return {nullptr, nullptr};
    }
  }
  return {cache_metadata, nullptr};
}
} // namespace metadata
