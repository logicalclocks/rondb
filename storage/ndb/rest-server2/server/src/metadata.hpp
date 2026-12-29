/*
 * Copyright (C) 2024 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_METADATA_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_METADATA_HPP_

#include "avro_json.hpp"
#include "operations_feature_store.hpp"
#include "constants.hpp"
#include "read_window.hpp"
#include "feature_store_error_code.hpp"
#include <ndb_types.h>

#include <string>
#include <vector>
#include <unordered_map>
#include <memory>
#include <sstream>
#include <optional>
#include <avro.h>

namespace metadata {

struct FeatureMetadata {
  std::string featureStoreName;
  std::string featureGroupName;
  int featureGroupVersion;
  int featureGroupId;
  int featureStoreId;
  int onDemandFeatureGroupID;
  bool spine;
  int id;
  std::string name;
  std::string type;
  int index;
  bool label;
  std::string prefix;
  int joinIndex;
  /* The feature belongs to a collected or aggregated join (FSTORE-2059).
   * Hopsworks computes such features from several rows of the feature group:
   * apart from the entity key they are not columns of its online table. The
   * client reads them with RonSQL, here they are null. */
  bool computed = false;

  bool isComplex() const;
  bool isSpine() const {
    return spine;
  }
  std::string to_string() const {
    std::ostringstream oss;
    oss << "FeatureMetadata {"
        << "\n  featureStoreName: " << featureStoreName
        << "\n  featureGroupName: " << featureGroupName
        << "\n  featureGroupVersion: " << featureGroupVersion
        << "\n  featureGroupId: " << featureGroupId
        << "\n  id: " << id << "\n  name: " << name
        << "\n  type: " << type << "\n  index: " << index
        << "\n  label: " << label << "\n  joinIndex: "
        << joinIndex << "\n  isComplex: " << isComplex() << "\n}";
    return oss.str();
  }
};

/* An integer entity key of a computed feature group that is also a feature
 * of the view. Its value goes from the request into the feature vector
 * without a read, so RonDB does not check it. */
struct ComputedKey {
  std::vector<std::string> entryNames;  // see ServingKeyEntryNames
  std::string column;
  const char *type;
  Int64 min;
  Int64 max;
};

struct FeatureGroupFeatures {
  std::string featureStoreName;
  int featureStoreId;
  std::string featureGroupName;
  int featureGroupVersion;
  int featureGroupId;
  int joinIndex;
  int onDemandFeatureGroupID;
  bool spine;
  bool computed = false;  // see FeatureMetadata
  std::vector<FeatureMetadata> features;
  std::vector<ServingKey> primaryKeyMap;
  /* The learned size of a row of this feature group's table, which the
   * read window's byte cap charges its reads from (read_window.hpp).
   * Kept for the life of this metadata, across requests; shared by its
   * copies. */
  std::shared_ptr<RS_RowSizeHint> rowSizeHint =
    std::make_shared<RS_RowSizeHint>();

  bool isSpine() const {
    return spine;
  }
  // Is a row of the online table read for each feature vector?
  bool isRead() const {
    return !spine && !computed;
  }
  std::string to_string() const {
    std::ostringstream oss;
    oss << "FeatureGroupFeatures {"
        << "\n  featureStoreName: " << featureStoreName
        << "\n  featureStoreId: " << featureStoreId
        << "\n  featureGroupName: " << featureGroupName
        << "\n  featureGroupVersion: " << featureGroupVersion
        << "\n  featureGroupId: " << featureGroupId
        << "\n  joinIndex: " << joinIndex << "\n  features: [";
    for (const auto &feature : features) {
      oss << "\n    " << feature.to_string();
    }
    oss << "\n  ]"
        << "\n  primaryKeyMap: [";
    for (const auto &key : primaryKeyMap) {
      oss << "\n    " << key.to_string();
    }
    oss << "\n  ]"
        << "\n}";
    return oss.str();
  }
};

class AvroDecoder {
 private:
  std::string schemaJson;
  int64_t schemaID = -1;  // -1: not registered with the Go layer
  /* Native transcoder for this schema (avro_json.hpp), or null when the
   * schema is outside its subset. Immutable once built, shared by copies. */
  std::shared_ptr<const avrojson::Node> nativeSchema;

 public:
  AvroDecoder();
  ~AvroDecoder();

  AvroDecoder(const AvroDecoder& other)
      : schemaJson(other.schemaJson), schemaID(other.schemaID),
        nativeSchema(other.nativeSchema) {}

  AvroDecoder& operator=(const AvroDecoder& other) {
    if (this != &other) {
      schemaID = other.schemaID;
      schemaJson = other.schemaJson;
      nativeSchema = other.nativeSchema;
    }
    return *this;
  }

  bool hasNativeDecoder() const { return nativeSchema != nullptr; }

  /* FeatureStore.NativeAvroDecoder: when false, decoders registered after
   * the call use only the Go layer. Set once at startup. */
  static void setNativeDecoderEnabled(bool enabled);

  /* Tests only: make the native decoder decline every value, as it would
   * a value it cannot reproduce, to exercise the fallback in decode(). */
  static void failNativeDecodeForTests(bool fail);

  /* The Go layer alone: the reference decode, and the fallback of decode(). */
  std::pair<RS_Status, std::optional<std::vector<char>>>
    decodeWithGo(const std::vector<Uint8> &inData) const;

  RS_Status register_with_go_layer();
  void unregister_with_go_layer();

  explicit AvroDecoder(const std::string &schemaStr): schemaJson(schemaStr), schemaID(-1){}

  // Decode binary data into a GenericDatum
  std::pair<RS_Status, std::optional<std::vector<char>>> 
    decode(std::vector<Uint8> &inData) const;

  // Decode len bytes at data, replacing json with the JSON text of the
  // value (RonSQL AVRO(), RONDB-1135).
  RS_Status decode(const Uint8 *data, size_t len, std::string &json) const;

  std::string to_string() const {
    std::ostringstream oss;
    oss << "AvroDecoder {"
        << "\n  schema: " << schemaJson << ",\n"
        << "\n  id: " << schemaID << "\n}";
    return oss.str();
  }
};

struct FeatureViewMetadata {
  std::string featureStoreName;
  int featureStoreId;
  std::string featureViewName;
  int featureViewId;
  int featureViewVersion;
  // Feature view can be created with multiple features of the same
  // name without prefix.
  // Each prefix column can map to multiple features
  std::unordered_map<std::string, std::vector<FeatureMetadata>>
      prefixFeaturesLookup;
  // key: prefix + fName, label are excluded
  std::vector<FeatureGroupFeatures> featureGroupFeatures;
  // label are excluded
  std::vector<std::string_view> featureStoreNames;
  // List of all feature store used by feature view
  // including shared feature store
  int numOfFeatures;
  std::unordered_map<std::string, int>
      featureIndexLookup;
  // key: joinIndex + fgId + fName, label are excluded. joinIndex is needed
  // because of self-join
  // serving key doc:
  // https://hopsworks.atlassian.net/wiki/spaces/FST/pages/173342721/
  // How+to+resolve+the+set+of+serving+key+in+get+feature+vector
  // key: join index + feature name.Used for constructing rondb request.
  std::unordered_map<std::string, ServingKey>
      primaryKeyMap;
  // key: serving-key-prefix + fName, fName. Used for pk validation.
  std::unordered_map<std::string, bool>
      validPrimayKeys;
  // key: serving-key-prefix + fName, value: list of feature which join on
  // the key. Used for filling in pk value.
  std::unordered_map<std::string, std::vector<std::string>>
    prefixJoinKeyMap;
  // key: fName, value: list of feature which join on the key.
  // Used for filling in pk value.
  std::unordered_map<std::string, std::vector<std::string>>
    joinKeyMap;
  // key: serving-key-prefix + fName, value: list of feature which join on
  // the key. Used for filling in pk value.
  std::unordered_map<std::string, std::vector<std::string>>
    requiredJoinKeyMap;
  // key: joinIndex + fgId + fName, label are excluded. joinIndex is needed
  // because of self-join
  std::unordered_map<std::string, AvroDecoder> complexFeatures;
  // Does this FV contains spine FGs
  bool hasSpine;
  // Does this FV contain computed FGs, see FeatureMetadata
  bool hasComputed = false;
  std::vector<ComputedKey> computedKeys;
  /* Spine and computed feature groups get their values outside RDRS: no
   * vector of such a view is COMPLETE. */
  bool hasUnreadFeatureGroups() const {
    return hasSpine || hasComputed;
  }
  // Position in featureGroupFeatures of the root feature group. The vector
  // is built from an unordered_map, so this is not necessarily 0.
  int rootFgIndex = -1;
  bool isStarSchema = false;

  std::string to_string() const {
    std::ostringstream oss;
    oss << "FeatureViewMetadata {"
        << "\n  featureStoreName: " << featureStoreName
        << "\n  featureStoreId: " << featureStoreId
        << "\n  featureViewName: " << featureViewName
        << "\n  featureViewId: " << featureViewId
        << "\n  featureViewVersion: " << featureViewVersion
        << "\n  prefixFeaturesLookup: {";

    for (const auto &[key, value] : prefixFeaturesLookup) {
      oss << "\n    " << key << ": ";
      oss << "\n    ";
      for (const auto &feature : value) {
        oss << feature.to_string();
      }
    }

    oss << "\n  }"
        << "\n  featureGroupFeatures: [";

    for (const auto &fgf : featureGroupFeatures) {
      oss << "\n    " << fgf.to_string();
    }

    oss << "\n  ]"
        << "\n  featureStoreNames: [";

    for (const auto &name : featureStoreNames) {
      oss << "\n    " << name;
    }

    oss << "\n  ]"
        << "\n  numOfFeatures: "
        << numOfFeatures << "\n  featureIndexLookup: {";

    for (const auto &[key, value] : featureIndexLookup) {
      oss << "\n    " << key << ": " << value;
    }

    oss << "\n  }"
        << "\n  primaryKeyMap: {";

    for (const auto &[key, value] : primaryKeyMap) {
      oss << "\n    " << key << ": " << value.to_string();
    }

    oss << "\n  }"
        << "\n  prefixPrimaryKeyMap: {";

    oss << "\n  }"
        << "\n  joinKeyMap: {";

    for (const auto &[key, value] : joinKeyMap) {
      oss << "\n    " << key << ": [";
      for (const auto &v : value) {
        oss << "\n      " << v;
      }
      oss << "\n    ]";
    }

    oss << "\n  }"
        << "\n  complexFeatures: {";

    for (const auto &[key, value] : complexFeatures) {
      oss << "\n    " << key << ": " << value.to_string();
    }

    oss << "\n  }"
        << "\n}";

    return oss.str();
  }
};

std::string getFeatureGroupServingKey(int joinIndex, int featureGroupId);
std::string GetServingKey(int joinIndex, const std::string &featureName);
std::string getFeatureGroupIndexKey(int joinIndex, int fgId);
std::string GetFeatureGroupKeyByFeature(const FeatureMetadata &feature);
std::string GetFeatureGroupKeyByTDFeature(const FeatureGroupFeatures &feature);
std::string GetFeatureIndexKeyByFgIndexKey(const std::string &fgKey,
                                           const std::string &featureName);
std::string getFeatureIndexKey(int joinIndex, int fgId, const std::string &f);
std::string GetFeatureIndexKeyByFeature(const FeatureMetadata &feature);
/* Names under which a client may pass the value of a serving key in an
 * entries map (requiredEntry, prefix + name, name; non-empty, deduplicated).
 * GetBatchPkReadParams resolves a serving key through these in that order. */
std::vector<std::string> ServingKeyEntryNames(const ServingKey &key);

std::tuple<FeatureViewMetadata*, RS_Status>
newFeatureViewMetadata(const std::string &featureStoreName,
                       int featureStoreId,
                       const std::string &featureViewName,
                       int featureViewId,
                       int featureViewVersion,
                       const std::vector<FeatureMetadata> &features,
                       const std::vector<ServingKey> &servingKeys);

std::string getFeatureViewCacheKey(const std::string &featureStoreName,
                                   const std::string &featureViewName,
                                   int featureViewVersion);
std::tuple<FeatureViewMetadata*, std::shared_ptr<RestErrorCode>>
GetFeatureViewMetadata(const std::string &featureStoreName,
                       const std::string &featureViewName,
                       int featureViewVersion);

/* Metadata from the cache, or loaded from RonDB when it is not there, for a
 * request that may read the feature view with its API key. *authStatus is the
 * result of that check. When it failed both parts of the result are null, and
 * the response must be that status alone: what the metadata or its error says
 * is not for the caller to know.
 *
 * Metadata is returned only when the key has access to all that the feature
 * view serves. An error, such as that the feature view does not exist, is
 * returned only when the key has access to the feature store, and the same is
 * needed to make the server load the metadata and add an entry to the cache.
 * A feature store that does not exist is therefore answered like one that the
 * key has no access to.
 *
 * *metadata_cache_entry must be released with fs_cache_dec_ref_count() also
 * when the check failed, unless it is null. apiKey is null when API keys are
 * not used, and then nothing is checked. */
std::tuple<FeatureViewMetadata*, std::shared_ptr<RestErrorCode>>
FeatureViewMetadataCache_Get(const std::string &featureStoreName,
                        const std::string &featureViewName,
                        int featureViewVersion,
                        const std::string *apiKey,
                        RS_Status *authStatus,
                        char** metadata_cache_entry);
}  // namespace metadata

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_METADATA_HPP_
