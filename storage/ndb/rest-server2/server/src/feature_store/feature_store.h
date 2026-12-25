/*
 * Copyright (C) 2023, 2024, 2025 Hopsworks AB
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

#ifdef __cplusplus
extern "C" {
#endif

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_FEATURE_STORE_H_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_FEATURE_STORE_H_

#include "../rdrs_dal.h"
#include "../rdrs_const.h"

typedef struct Training_Dataset_Feature {
  int feature_id;
  int training_dataset;
  int feature_group_id;
  char name[TRAINING_DATASET_FEATURE_NAME_SIZE];
  char data_type[TRAINING_DATASET_FEATURE_TYPE_SIZE];
  int td_join_id;
  int idx;
  int label;
  int transformation_function_id;
  int feature_view_id;
} Training_Dataset_Feature;

typedef struct Training_Dataset_Join {
  int id;
  char prefix[TRAINING_DATASET_JOIN_PREFIX_SIZE];
  int idx;
  int computed;  // collect_n or agg_spec is set
} Training_Dataset_Join;

typedef struct Feature_Group {
  int feature_store_id;
  char name[FEATURE_GROUP_NAME_SIZE];
  int version;
  int online_enabled;
  int num_pk;
  int on_demand_feature_group_id; 
} Feature_Group;

typedef struct Serving_Key {
  int feature_group_id;
  char feature_name[SERVING_KEY_FEATURE_NAME_SIZE];
  char prefix[SERVING_KEY_JOIN_PREFIX_SIZE];
  int required;
  char join_on[SERVING_KEY_JOIN_ON_SIZE];
  int join_index;
} Serving_Key;

typedef struct OnDemandFeatureGroup {
  signed char spine;
} OnDemandFeatureGroup;

/**
 * Find project ID using the feature store name
 * SELECT project_id FROM feature_store WHERE id = feature_store_id
 */
RS_Status find_project_id(const int feature_store_id, int *project_id);

/**
 * Find feature store ID using the feature store name
 * SELECT id AS feature_store_id FROM feature_store WHERE _name = {feature_store_name}
 */
RS_Status find_feature_store_id(const char *feature_store_name, int *feature_store_id);

/**
 * Find feature view ID using the feature store id
 * SELECT id AS feature_view_id FROM feature_view WHERE name = {feature_view_name} AND version =
 * {feature_view_version} AND feature_store_id = {feature_store_id}
 */
RS_Status find_feature_view_id(int feature_store_id, const char *feature_view_name,
                               int feature_view_version, int *feature_view_id);

/**
 * Find training dataset join data
 * SELECT id AS td_join_id, feature_group AS feature_group_id, prefix FROM training_dataset_join
 * WHERE feature_view_id = {feature_view_id}
 */
RS_Status find_training_dataset_join_data(int feature_view_id, Training_Dataset_Join **tdjs,
                                          int *tdjs_size);

/**
 * Find feature group data
 * SELECT name, online_enabled, feature_store_id, version FROM feature_group WHERE id =
 * {feature_group_id}
 */
RS_Status find_feature_group_data(int feature_group_id, Feature_Group *fg);

/**
 * Find feature store data
 * SELECT name FROM feature_store WHERE id = {feature_store_id}
 */
RS_Status find_feature_store_data(int feature_store_id, char *name);

/**
 * Find training_dataset_feature
 * SELECT * from training_dataset_feature  WHERE feature_view_id = {feature_view_id}
 */
RS_Status find_training_dataset_data(int feature_view_id, Training_Dataset_Feature **tdf,
                                     int *tdf_size);

/**
 * Find serving_key_data
 * SELECT * from serving_key  WHERE feature_view_id = {feature_view_id}
 */
RS_Status find_serving_key_data(int feature_view_id, Serving_Key **serving_keys,
                                     int *sk_size);

/**
 * Find schemas
 * SELECT schema_id, version from subjects WHERE project_id = {project_id} AND subject = "{subject_name}" 
 * get the schema id of the max version
 * SELECT schema from schemas  WHERE id = {schema_id}
 */
RS_Status find_feature_group_schema(const char *subject_name, int project_id, char **schema /*out. freed by glang*/);

/**
 * Find on_demand_feature_group
 * SELECT spine from  on_demand_feature_group where id = {id}
 */
RS_Status find_on_demand_feature_group(int id, OnDemandFeatureGroup *odfg);

typedef struct Feature_View_Entry {
  int id;
  char name[FEATURE_VIEW_NAME_SIZE];
  int feature_store_id;
  int version;
} Feature_View_Entry;

/**
 * Find all feature views (full table scan)
 * SELECT id, name, feature_store_id, version FROM feature_view
 */
RS_Status find_all_feature_views(Feature_View_Entry **entries, int *count);

#endif
#ifdef __cplusplus
}
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_FEATURE_STORE_FEATURE_STORE_H_
