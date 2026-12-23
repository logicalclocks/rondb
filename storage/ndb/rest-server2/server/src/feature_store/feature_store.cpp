/*
 * Copyright (C) 2023, 2024,2025 Hopsworks AB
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

#include "src/feature_store/feature_store.h"
#include "my_compiler.h"

#include <tuple>
#include <unistd.h>

#include <cstring>
#include <string>
#include <vector>

#include "NdbBlob.hpp"
#include "NdbRecAttr.hpp"
#include "src/db_operations/pk/common.hpp"
#include "src/error_strings.h"
#include "src/logger.hpp"
#include "src/ndb_api_helper.hpp"
#include "src/rdrs_const.h"
#include "src/rdrs_rondb_connection_pool.hpp"
#include "src/retry_handler.hpp"
#include "src/status.hpp"

// RonDB connection pool
extern RDRSRonDBConnectionPool *rdrsRonDBConnectionPool;


RS_Status find_project_id_int(Ndb *ndb_object, 
                              const int feature_store_id,
                              Int32 *project_id) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbOperation *ndb_op;

  RS_Status status = select_table(ndb_object, HOPSWORKS, FEATURE_STORE, &table_dict);
  if (status.http_code != SUCCESS) {
    return status;
  }

  status = start_transaction(ndb_object, &tx);
  if (status.http_code != SUCCESS) {
    return status;
  }

  status = get_op(ndb_object, tx, FEATURE_STORE, &ndb_op);
  if (status.http_code != SUCCESS) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  status = read_tuple(ndb_object, ndb_op);
  if (status.http_code != SUCCESS) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  if (ndb_op->equal("id", feature_store_id) != 0) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_EQUAL_FAILED)));
  }

  NdbRecAttr *projct_id_attr = ndb_op->getValue("project_id", nullptr);
  if (projct_id_attr == nullptr) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }

  if (tx->execute(NdbTransaction::Commit) != 0) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }

  status = check_read_tuple(ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  *project_id = projct_id_attr->int32_value();

  ndb_object->closeTransaction(tx);

  return RS_OK;
}

RS_Status find_project_id(const int feature_store_id, Int32 *project_id) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_project_id_int(ndb_object, feature_store_id, project_id);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_STORE)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_feature_store_id_int(Ndb *ndb_object,
                                    const char *feature_store_name,
                                    int *feature_store_id) {
  NdbError ndb_err;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  FEATURE_STORE,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_scan_op(ndb_object, tx, "feature_store", &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *name_col;
  status = get_column(table_dict, "name", &name_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int name_col_id = name_col->getColumnNo();
  std::string filter_value;
  if (unlikely(!varchar_filter_value(name_col->getArrayType(),
                                     (Uint32)name_col->getSizeInBytes(),
                                     feature_store_name,
                                     &filter_value))) {
    ndb_object->closeTransaction(tx);
    return RS_CLIENT_ERROR("Wrong length of column name");
  }

  NdbScanFilter filter(scan_op);
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                          name_col_id,
                          filter_value.data(),
                          (Uint32)filter_value.size()) < 0 ||
               filter.end() < 0)) {
    ndb_err = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  NdbRecAttr *id = scan_op->getValue("id");
  if (unlikely(id == nullptr)) {
    ndb_err = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_err = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  bool check   = 0;
  Uint32 count = 0;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      if (unlikely(count > 1)) {
        ndb_object->closeTransaction(tx);
        return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
            std::string(" Expecting single ID"));
      }
      count++;
      *feature_store_id = id->int32_value();
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Project ID. Fn find_feature_store_id_int");
  }
  if (unlikely(count == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  return RS_OK;
}

/**
 * Find feature store ID using the feature store name
 * SELECT id AS feature_store_id FROM feature_store WHERE _name =
 * {feature_store_name}
 */
RS_Status find_feature_store_id(const char *feature_store_name,
                                int *feature_store_id) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_feature_store_id_int(ndb_object,
                                       feature_store_name,
                                       feature_store_id);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_STORE)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_feature_view_id_int(Ndb *ndb_object,
                                   int feature_store_id,
                                   const char *feature_view_name,
                                   int feature_view_version,
                                   int *feature_view_id) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  FEATURE_VIEW,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_scan_op(ndb_object, tx, "feature_view", &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *name_col;
  status = get_column(table_dict, "name", &name_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int name_col_id = name_col->getColumnNo();
  std::string filter_value;
  if (unlikely(!varchar_filter_value(name_col->getArrayType(),
                                     (Uint32)name_col->getSizeInBytes(),
                                     feature_view_name,
                                     &filter_value))) {
    ndb_object->closeTransaction(tx);
    return RS_CLIENT_ERROR("Wrong length of column name");
  }

  NdbScanFilter filter(scan_op);
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                          name_col_id,
                          filter_value.data(),
                          (Uint32)filter_value.size()) < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  // version
  const NdbDictionary::Column *version_col;
  status = get_column(table_dict, "version", &version_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int version_col_id = version_col->getColumnNo();
  Uint32 version_col_size = (Uint32)version_col->getSizeInBytes();
  if (unlikely(filter.cmp(NdbScanFilter::COND_EQ,
                          version_col_id,
                          &feature_view_version,
                          version_col_size) < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  // feature store id
  const NdbDictionary::Column *fs_id_col;
  status = get_column(table_dict, "feature_store_id", &fs_id_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int fs_id_col_id = fs_id_col->getColumnNo();
  Uint32 fs_id_col_size = (Uint32)fs_id_col->getSizeInBytes();

  if (unlikely(filter.cmp(NdbScanFilter::COND_EQ,
                          fs_id_col_id,
                          &feature_store_id,
                          fs_id_col_size) < 0 ||
               filter.end() < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  NdbRecAttr *id_attr = scan_op->getValue("id");
  if (unlikely(id_attr == nullptr)) {
    ndb_error = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  bool check = 0;
  Uint32 count = 0;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      if (unlikely(count > 1)) {
        ndb_object->closeTransaction(tx);
        return RS_SERVER_ERROR(
          std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
          std::string(" Expecting single ID"));
      }
      count++;
      *feature_view_id = id_attr->int32_value();
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Project ID. Fn find_feature_store_id_int");
  }
  if (unlikely(count == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  return RS_OK;
}

/**
 * Find feature view ID using the feature store id
 * SELECT id AS feature_view_id FROM feature_view WHERE name =
 * {feature_view_name} AND version = {feature_view_version} AND feature_store_id
 * = {feature_store_id}
 */
RS_Status find_feature_view_id(int feature_store_id,
                               const char *feature_view_name,
                               int feature_view_version,
                               int *feature_view_id) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_feature_view_id_int(ndb_object,
                                      feature_store_id,
                                      feature_view_name,
                                      feature_view_version,
                                      feature_view_id);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_VIEW)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_training_dataset_join_data_int(Ndb *ndb_object,
                                              int feature_view_id,
                                              Training_Dataset_Join **tdjs,
                                              int *tdjs_size) {
  NdbError ndb_err;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  TRAINING_DATASET_JOIN,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  const char* index_name = "tdj_feature_view_fk";
  status = get_index_scan_op(ndb_object,
                             tx,
                             table_dict,
                             index_name,
                             &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *fv_id_col;
  status = get_column(table_dict, "feature_view_id", &fv_id_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int fv_id_col_id = fv_id_col->getColumnNo();
  Uint32 fv_id_col_size = (Uint32)fv_id_col->getSizeInBytes();

  NdbScanFilter filter(scan_op);
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                          fv_id_col_id,
                          &feature_view_id,
                          fv_id_col_size) < 0 ||
               filter.end() < 0)) {
    ndb_err = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  NdbRecAttr *td_join_id_attr = scan_op->getValue("id", nullptr);
  NdbRecAttr *prefix_attr = scan_op->getValue("prefix", nullptr);
  assert(TRAINING_DATASET_JOIN_PREFIX_SIZE ==
    (Uint32)table_dict->getColumn("prefix")->getSizeInBytes());
  NdbRecAttr *idx_attr = scan_op->getValue("idx", nullptr);
  if (unlikely(td_join_id_attr == nullptr ||
               prefix_attr == nullptr ||
               idx_attr == nullptr)) {
    ndb_err = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_err = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_err, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  bool check = 0;
  std::vector<Training_Dataset_Join> tdjsv;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      Training_Dataset_Join tdj;
      tdj.id  = td_join_id_attr->int32_value();
      tdj.idx = idx_attr->int32_value();

      if (prefix_attr->isNULL()) {
        tdj.prefix[0] = '\0';
      } else {
        Uint32 prefix_attr_bytes;
        const char *prefix_data_start = nullptr;
        if (unlikely(GetByteArray(prefix_attr,
                                  &prefix_data_start,
                                  &prefix_attr_bytes) != 0)) {
          ndb_object->closeTransaction(tx);
          return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
        }
        if (unlikely(!copy_string_value(tdj.prefix, sizeof(tdj.prefix),
                                        prefix_data_start, prefix_attr_bytes))) {
          ndb_object->closeTransaction(tx);
          return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
        }
      }
      tdjsv.push_back(tdj);
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Project ID. Fn find_project_id_int");
  }
  if (unlikely(tdjsv.size() == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  *tdjs_size = tdjsv.size();
  void *ptr = (Training_Dataset_Join *)malloc(tdjsv.size() *
              sizeof(Training_Dataset_Join));
  *tdjs = (Training_Dataset_Join *)ptr;
  for (Uint64 i = 0; i < tdjsv.size(); i++) {
    (*tdjs + i)->id  = tdjsv[i].id;
    (*tdjs + i)->idx = tdjsv[i].idx;
    memcpy((*tdjs + i)->prefix, tdjsv[i].prefix,
           strlen(tdjsv[i].prefix) + 1);  // +1 or '\0'
  }
  tdjsv.clear();
  return RS_OK;
}

/**
 * Find training dataset join data
 * SELECT id AS td_join_id, feature_group AS feature_group_id, prefix FROM
 * training_dataset_join WHERE feature_view_id = {feature_view_id}
 */
RS_Status find_training_dataset_join_data(int feature_view_id,
                                          Training_Dataset_Join **tdjs,
                                          int *tdjs_size) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_training_dataset_join_data_int(ndb_object,
                                                 feature_view_id,
                                                 tdjs,
                                                 tdjs_size);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, TRAINING_DATASET_JOIN)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_feature_group_data_int(Ndb *ndb_object,
                                      int feature_group_id,
                                      Feature_Group *fg) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbOperation *ndb_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  FEATURE_GROUP,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_op(ndb_object, tx, FEATURE_GROUP, &ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuple(ndb_object, ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  if (unlikely(ndb_op->equal("id", feature_group_id) != 0)) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_EQUAL_FAILED)));
  }
  NdbRecAttr *online_enabled_attr = nullptr;
  // In hopsworks 3.1, there is no column `online_enabled`.
  // This is a workaround for customer using hopsworks 3.1.
  if (table_dict->getColumn("online_enabled") != nullptr) {
    online_enabled_attr = ndb_op->getValue("online_enabled", nullptr);
    if (unlikely(online_enabled_attr == nullptr)) {
      ndb_error = ndb_op->getNdbError();
      ndb_object->closeTransaction(tx);
      return RS_RONDB_SERVER_ERROR(ndb_error, 
          std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
    }
  }
  NdbRecAttr *feature_store_id_attr =
    ndb_op->getValue("feature_store_id", nullptr);
  NdbRecAttr *feature_group_version_attr = ndb_op->getValue("version", nullptr);
  NdbRecAttr *on_demand_feature_group_id_attr =
      ndb_op->getValue("on_demand_feature_group_id", nullptr);
  NdbRecAttr *cached_feature_group_id_attr =
    ndb_op->getValue("cached_feature_group_id", nullptr);
  NdbRecAttr *stream_feature_group_id_attr =
    ndb_op->getValue("stream_feature_group_id", nullptr);
  NdbRecAttr *name_attr = ndb_op->getValue("name", nullptr);
  assert(FEATURE_GROUP_NAME_SIZE ==
         (Uint32)table_dict->getColumn("name")->getSizeInBytes());

  if (unlikely(name_attr == nullptr ||
               feature_store_id_attr == nullptr ||
               feature_group_version_attr == nullptr ||
               on_demand_feature_group_id_attr == nullptr ||
               cached_feature_group_id_attr == nullptr ||
               stream_feature_group_id_attr == nullptr)) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::Commit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  status = check_read_tuple(ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  if (online_enabled_attr == nullptr || online_enabled_attr->isNULL()) {
    // This is due to incompatible schema, assume online enabled.
    fg->online_enabled = 1;
  } else {
    fg->online_enabled = online_enabled_attr->u_8_value();
  }
  fg->feature_store_id = feature_store_id_attr->int32_value();
  fg->version = feature_group_version_attr->int32_value();
  
  if (on_demand_feature_group_id_attr->isNULL()) {
    fg->on_demand_feature_group_id = 0;
  } else {
    fg->on_demand_feature_group_id = on_demand_feature_group_id_attr->int32_value();
  }

  Uint32 name_attr_bytes;
  const char *name_attr_start = nullptr;
  if (unlikely(GetByteArray(
        name_attr, &name_attr_start, &name_attr_bytes) != 0)) {
    ndb_object->closeTransaction(tx);
    return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(!copy_string_value(fg->name, sizeof(fg->name),
                                  name_attr_start, name_attr_bytes))) {
    ndb_object->closeTransaction(tx);
    return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
  }
  ndb_object->closeTransaction(tx);
  return RS_OK;
}

/**
 * Find feature group data
 * SELECT name, online_enabled, feature_store_id FROM feature_group WHERE id =
 * {feature_group_id}
 */
RS_Status find_feature_group_data(int feature_group_id, Feature_Group *fg) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_feature_group_data_int(ndb_object, feature_group_id, fg);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_GROUP)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_training_dataset_data_int(Ndb *ndb_object,
                                         int feature_view_id,
                                         Training_Dataset_Feature **tdfs,
                                         int *tdfs_size) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  TRAINING_DATASET_FEATURE,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  const char* index_name = "tdf_feature_view_fk";
  status = get_index_scan_op(ndb_object,
                             tx,
                             table_dict,
                             index_name,
                             &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *fv_id_col;
  status = get_column(table_dict, "feature_view_id", &fv_id_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int fv_id_col_id = fv_id_col->getColumnNo();
  Uint32 fv_id_col_size = (Uint32)fv_id_col->getSizeInBytes();

  NdbScanFilter filter(scan_op);
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                         fv_id_col_id,
                         &feature_view_id,
                         fv_id_col_size) < 0 ||
               filter.end() < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  assert(TRAINING_DATASET_FEATURE_NAME_SIZE ==
    (Uint32)table_dict->getColumn("name")->getSizeInBytes());
  assert(TRAINING_DATASET_FEATURE_TYPE_SIZE ==
    (Uint32)table_dict->getColumn("type")->getSizeInBytes());
  NdbRecAttr *feature_id_attr = scan_op->getValue("id", nullptr);
  NdbRecAttr *training_dataset_attr =
    scan_op->getValue("training_dataset", nullptr);
  NdbRecAttr *feature_group_id_attr =
    scan_op->getValue("feature_group", nullptr);
  NdbRecAttr *name_attr = scan_op->getValue("name", nullptr);
  NdbRecAttr *type_attr = scan_op->getValue("type", nullptr);
  NdbRecAttr *td_join_id_attr = scan_op->getValue("td_join", nullptr);
  NdbRecAttr *idx_attr = scan_op->getValue("idx", nullptr);
  NdbRecAttr *label_attr = scan_op->getValue("label", nullptr);
  NdbRecAttr *feature_view_id_attr =
    scan_op->getValue("feature_view_id", nullptr);

  if (unlikely(feature_id_attr == nullptr ||
               training_dataset_attr == nullptr ||
               feature_group_id_attr == nullptr ||
               name_attr == nullptr ||
               type_attr == nullptr ||
               td_join_id_attr == nullptr ||
               idx_attr == nullptr ||
               label_attr == nullptr ||
               feature_view_id_attr == nullptr)) {
    ndb_error = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  std::vector<Training_Dataset_Feature> tdfsv;
  bool check = 0;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      Training_Dataset_Feature tdf;
      tdf.feature_id = feature_id_attr->int32_value();
      tdf.training_dataset = training_dataset_attr->int32_value();
      tdf.feature_group_id = feature_group_id_attr->int32_value();
      tdf.td_join_id = td_join_id_attr->int32_value();
      tdf.idx = idx_attr->int32_value();
      tdf.label = label_attr->int32_value();
      tdf.feature_view_id = feature_view_id_attr->int32_value();

      // name
      Uint32 name_attr_bytes;
      const char *name_attr_start = nullptr;
      if (unlikely(GetByteArray(
            name_attr, &name_attr_start, &name_attr_bytes) != 0)) {
        ndb_object->closeTransaction(tx);
        return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
      }
      if (unlikely(!copy_string_value(tdf.name, sizeof(tdf.name),
                                      name_attr_start, name_attr_bytes))) {
        ndb_object->closeTransaction(tx);
        return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
      }
      // type
      Uint32 type_attr_bytes;
      const char *type_attr_start = nullptr;
      if (unlikely(GetByteArray(
            type_attr, &type_attr_start, &type_attr_bytes) != 0)) {
        ndb_object->closeTransaction(tx);
        return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
      }
      if (unlikely(!copy_string_value(tdf.data_type, sizeof(tdf.data_type),
                                      type_attr_start, type_attr_bytes))) {
        ndb_object->closeTransaction(tx);
        return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
      }
      tdfsv.push_back(tdf);
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Project ID. Fn find_project_id_int");
  }
  if (unlikely(tdfsv.size() == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  *tdfs_size = tdfsv.size();
  void *ptr = (Training_Dataset_Feature *)malloc(tdfsv.size() *
               sizeof(Training_Dataset_Feature));
  *tdfs = (Training_Dataset_Feature *)ptr;
  for (Uint64 i = 0; i < tdfsv.size(); i++) {
    (*tdfs + i)->feature_id = tdfsv[i].feature_id;
    (*tdfs + i)->training_dataset = tdfsv[i].training_dataset;
    (*tdfs + i)->feature_group_id = tdfsv[i].feature_group_id;
    (*tdfs + i)->td_join_id  = tdfsv[i].td_join_id;
    (*tdfs + i)->idx = tdfsv[i].idx;
    (*tdfs + i)->label = tdfsv[i].label;
    (*tdfs + i)->transformation_function_id = tdfsv[i].transformation_function_id;
    (*tdfs + i)->feature_view_id = tdfsv[i].feature_view_id;
    memcpy((*tdfs + i)->name, tdfsv[i].name,
           strlen(tdfsv[i].name) + 1);  // +1 for '\0'
    memcpy((*tdfs + i)->data_type, tdfsv[i].data_type,
           strlen(tdfsv[i].data_type) + 1);  // +1 for '\0'
  }
  tdfsv.clear();
  return RS_OK;
}

/**
 * Find training_dataset_feature
 * SELECT * from training_dataset_feature  WHERE feature_view_id =
 * {feature_view_id}
 */
RS_Status find_training_dataset_data(int feature_view_id,
                                     Training_Dataset_Feature **tdf,
                                     int *tdf_size) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_training_dataset_data_int(ndb_object,
                                            feature_view_id,
                                            tdf,
                                            tdf_size); 
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, TRAINING_DATASET_FEATURE)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_feature_store_data_int(Ndb *ndb_object,
                                      int feature_store_id,
                                      char *name /*FEATURE_STORE_NAME_SIZE*/) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbOperation *ndb_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  FEATURE_STORE,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_op(ndb_object, tx, FEATURE_STORE, &ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuple(ndb_object, ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  if (unlikely(ndb_op->equal("id", feature_store_id) != 0)) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_SET_EQUAL_FAILED)));
  }
  NdbRecAttr *name_attr = ndb_op->getValue("name", nullptr);
  assert(FEATURE_STORE_NAME_SIZE ==
         (Uint32)table_dict->getColumn("name")->getSizeInBytes());

  if (unlikely(name_attr == nullptr)) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::Commit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  status = check_read_tuple(ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  Uint32 name_attr_bytes;
  const char *name_attr_start = nullptr;
  if (unlikely(GetByteArray(
        name_attr, &name_attr_start, &name_attr_bytes) != 0)) {
    ndb_object->closeTransaction(tx);
    return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(!copy_string_value(name, FEATURE_STORE_NAME_SIZE,
                                  name_attr_start, name_attr_bytes))) {
    ndb_object->closeTransaction(tx);
    return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
  }
  ndb_object->closeTransaction(tx);
  return RS_OK;
}

/**
 * Find feature store data
 * SELECT name FROM feature_store WHERE id = {feature_store_id}
 */
RS_Status find_feature_store_data(int feature_store_id, char *name) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_feature_store_data_int(ndb_object,
                                         feature_store_id,
                                         name);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_STORE)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_serving_key_data_int(Ndb *ndb_object,
                                    int feature_view_id,
                                    Serving_Key **serving_keys,
                                    int *sk_size) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  SERVING_KEY,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  const char* index_name = "feature_view_id";
  status = get_index_scan_op(ndb_object,
                             tx,
                             table_dict,
                             index_name,
                             &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *fv_id_col;
  status = get_column(table_dict, "feature_view_id", &fv_id_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int fv_id_col_id = fv_id_col->getColumnNo();
  Uint32 fv_id_col_size = (Uint32)fv_id_col->getSizeInBytes();

  NdbScanFilter filter(scan_op);
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                          fv_id_col_id,
                          &feature_view_id,
                          fv_id_col_size) < 0 ||
               filter.end() < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  assert(SERVING_KEY_FEATURE_NAME_SIZE ==
    (Uint32)table_dict->getColumn("feature_name")->getSizeInBytes());
  assert(SERVING_KEY_JOIN_PREFIX_SIZE ==
    (Uint32)table_dict->getColumn("prefix")->getSizeInBytes());
  assert(SERVING_KEY_JOIN_ON_SIZE ==
    (Uint32)table_dict->getColumn("join_on")->getSizeInBytes());
  NdbRecAttr *feature_group_id_attr =
    scan_op->getValue("feature_group_id", nullptr);
  NdbRecAttr *feature_name_attr = scan_op->getValue("feature_name", nullptr);
  NdbRecAttr *prefix_attr = scan_op->getValue("prefix", nullptr);
  NdbRecAttr *required_attr = scan_op->getValue("required", nullptr);
  NdbRecAttr *join_on_attr = scan_op->getValue("join_on", nullptr);
  NdbRecAttr *join_index_attr = scan_op->getValue("join_index", nullptr);

  if (unlikely(feature_group_id_attr == nullptr ||
               feature_name_attr == nullptr ||
               prefix_attr == nullptr ||
               required_attr == nullptr ||
               join_on_attr == nullptr ||
               join_index_attr == nullptr)) {
    ndb_error = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  std::vector<Serving_Key> serving_keys_vec;
  bool check = 0;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      Serving_Key serving_key;
      serving_key.feature_group_id = feature_group_id_attr->int32_value();
      serving_key.required = required_attr->int32_value();
      serving_key.join_index = join_index_attr->int32_value();

      // feature name
      Uint32 feature_name_attr_bytes;
      const char *feature_name_attr_start = nullptr;
      if (unlikely(GetByteArray(feature_name_attr,
                                &feature_name_attr_start,
                                &feature_name_attr_bytes) != 0)) {
        ndb_object->closeTransaction(tx);
        return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
      }
      if (unlikely(!copy_string_value(serving_key.feature_name, sizeof(serving_key.feature_name),
                                      feature_name_attr_start, feature_name_attr_bytes))) {
        ndb_object->closeTransaction(tx);
        return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
      }

      // prefix
      if (prefix_attr->isNULL()) {
        serving_key.prefix[0] = '\0';
      } else {
        Uint32 prefix_attr_bytes;
        const char *prefix_attr_start = nullptr;

        if (unlikely(GetByteArray(prefix_attr,
                                  &prefix_attr_start,
                                  &prefix_attr_bytes) != 0)) {
          ndb_object->closeTransaction(tx);
          return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
        }
        if (unlikely(!copy_string_value(serving_key.prefix, sizeof(serving_key.prefix),
                                        prefix_attr_start, prefix_attr_bytes))) {
          ndb_object->closeTransaction(tx);
          return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
        }
      }
      // join on
      if (join_on_attr->isNULL()) {
        serving_key.join_on[0] = '\0';
      } else {
        Uint32 join_on_attr_bytes;
        const char *join_on_attr_start = nullptr;

        if (unlikely(GetByteArray(join_on_attr,
                                  &join_on_attr_start,
                                  &join_on_attr_bytes) != 0)) {
          ndb_object->closeTransaction(tx);
          return RS_CLIENT_ERROR(std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
        }
        if (unlikely(!copy_string_value(serving_key.join_on, sizeof(serving_key.join_on),
                                        join_on_attr_start, join_on_attr_bytes))) {
          ndb_object->closeTransaction(tx);
          return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)));
        }
      }
      serving_keys_vec.push_back(serving_key);
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Serving Key. Fn find_serving_key_data_int");
  }
  if (unlikely(serving_keys_vec.size() == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  *sk_size = serving_keys_vec.size();
  void *ptr =
    (Serving_Key *)malloc(serving_keys_vec.size() * sizeof(Serving_Key));
  *serving_keys = (Serving_Key *)ptr;
  for (Uint64 i = 0; i < serving_keys_vec.size(); i++) {
    (*serving_keys + i)->feature_group_id =
      serving_keys_vec[i].feature_group_id;
    (*serving_keys + i)->required = serving_keys_vec[i].required;
    (*serving_keys + i)->join_index = serving_keys_vec[i].join_index;
    memcpy((*serving_keys + i)->feature_name,
           serving_keys_vec[i].feature_name,
           strlen(serving_keys_vec[i].feature_name) + 1);  // +1 for '\0'
    memcpy((*serving_keys + i)->prefix,
           serving_keys_vec[i].prefix,
           strlen(serving_keys_vec[i].prefix) + 1);  // +1 for '\0'
    memcpy((*serving_keys + i)->join_on,
           serving_keys_vec[i].join_on,
           strlen(serving_keys_vec[i].join_on) + 1);  // +1 for '\0'
  }
  serving_keys_vec.clear();
  return RS_OK;
}

/**
 * Find serving_key_data
 * SELECT * from serving_key  WHERE feature_view_id = {feature_view_id}
 */
RS_Status find_serving_key_data(int feature_view_id,
                                Serving_Key **serving_keys,
                                int *sk_size) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_serving_key_data_int(ndb_object,
                                       feature_view_id,
                                       serving_keys,
                                       sk_size); 
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, SERVING_KEY)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

RS_Status find_feature_group_schema_id_int(Ndb *ndb_object,
                                           const char *subject_name,
                                           int project_id,
                                           int *schema_id) {
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scan_op;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  SUBJECTS,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_scan_op(ndb_object, tx, "subjects", &scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuples(ndb_object, scan_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  const NdbDictionary::Column *subject_col;
  status = get_column(table_dict, "subject", &subject_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int subject_col_id = subject_col->getColumnNo();
  std::string filter_value;
  if (unlikely(!varchar_filter_value(subject_col->getArrayType(),
                                     (Uint32)subject_col->getSizeInBytes(),
                                     subject_name,
                                     &filter_value))) {
    ndb_object->closeTransaction(tx);
    return RS_CLIENT_ERROR("Wrong length of column name");
  }
  NdbScanFilter filter(scan_op);

  // subject
  if (unlikely(filter.begin(NdbScanFilter::AND) < 0 ||
               filter.cmp(NdbScanFilter::COND_EQ,
                          subject_col_id,
                          filter_value.data(),
                          (Uint32)filter_value.size()) < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  // project id
  const NdbDictionary::Column *proj_id_col;
  status = get_column(table_dict, "project_id", &proj_id_col);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  int proj_id_col_id = proj_id_col->getColumnNo();
  Uint32 proj_id_col_size = (Uint32)proj_id_col->getSizeInBytes();
  if (unlikely(filter.cmp(NdbScanFilter::COND_EQ,
                          proj_id_col_id,
                          &project_id,
                          proj_id_col_size) < 0 ||
               filter.end() < 0)) {
    ndb_error = filter.getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_SET_FILTER_FAILED)));
  }
  NdbRecAttr *schema_id_attr = scan_op->getValue("schema_id");
  NdbRecAttr *version_attr = scan_op->getValue("version");
  if (unlikely(schema_id_attr == nullptr ||
               version_attr == nullptr)) {
    ndb_error = scan_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  bool check   = 0;
  Int32 max_version = 0;
  Uint32 count = 0;
  while ((check = scan_op->nextResult(true)) == 0) {
    do {
      // get schema id of max version number
      count++;
      if (version_attr->int32_value() > max_version) {
        *schema_id = schema_id_attr->int32_value();
        max_version = version_attr->int32_value();
      }
    } while ((check = scan_op->nextResult(false)) == 0);
  }
  NdbError error = scan_op->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Schema ID. Fn find_feature_group_schema_id_int");
  }
  if (unlikely(count == 0)) {
    return RS_CLIENT_404_ERROR();
  }
  return RS_OK;
}

RS_Status find_feature_group_schema_int(Ndb *ndb_object,
                                        const char *subject_name,
                                        int project_id,
                                        char **schema) {
  int schema_id;
  RS_Status status = find_feature_group_schema_id_int(ndb_object,
                                                      subject_name,
                                                      project_id,
                                                      &schema_id);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbOperation *ndb_op;
  status = select_table(ndb_object, HOPSWORKS, SCHEMAS, &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = get_op(ndb_object, tx, SCHEMAS, &ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  status = read_tuple(ndb_object, ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }
  if (unlikely(ndb_op->equal("id", schema_id) != 0)) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_SET_EQUAL_FAILED)));
  }

  NdbBlob *schema_blob = ndb_op->getBlobHandle("schema");
  if (schema_blob == nullptr) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }

  if (tx->execute(NdbTransaction::NoCommit) != 0) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  status = check_read_tuple(ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  Uint64 length = 0;
  if (schema_blob->getLength(length) == -1) {
    ndb_object->closeTransaction(tx);
    return RS_SERVER_ERROR(std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) +
                           std::string(" Reading column length failed.") +
                           std::string(" Column: ") +
                           std::string(schema_blob->getColumn()->getName()) +
                           " Type: " + std::to_string(schema_blob->getColumn()->getType()));
  }

  Uint64 chunk      = 0;
  Uint64 total_read = 0;
  *schema           = (char *)malloc(length + 1); // +1 for \0 
  char *tmp_buffer  = static_cast<char *>(*schema);

  for (chunk = 0; chunk < (length / (BLOB_MAX_FETCH_SIZE)) + 1; chunk++) {
    Uint64 pos   = chunk * BLOB_MAX_FETCH_SIZE;
    Uint32 bytes = BLOB_MAX_FETCH_SIZE;  // NOTE this is bytes to read and also bytes read.
    if (pos + bytes > length) {
      bytes = length - pos;
    }

    if (bytes != 0) {
      if (-1 == schema_blob->setPos(pos)) {
        /* This function is retried on temporary errors: free the schema
         * buffer (the retry mallocs a fresh one) and close the
         * transaction, or every retried attempt leaks both. */
        free(*schema);
        *schema = nullptr;
        ndb_object->closeTransaction(tx);
        return RS_RONDB_SERVER_ERROR(
            schema_blob->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) +
            std::string(" Failed to set read position.") + std::string(" Column: ") +
            std::string(schema_blob->getColumn()->getName()) +
            " Type: " + std::to_string(schema_blob->getColumn()->getType()));
      }

      if (schema_blob->readData(tmp_buffer, bytes /*to read, also bytes read*/) == -1) {
        free(*schema);
        *schema = nullptr;
        ndb_object->closeTransaction(tx);
        return RS_RONDB_SERVER_ERROR(
            schema_blob->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) +
            std::string(" Read data failed .") + std::string(" Column: ") +
            std::string(schema_blob->getColumn()->getName()) +
            " Type: " + std::to_string(schema_blob->getColumn()->getType()) +
            " Position: " + std::to_string(pos));
      }

      if (bytes > 0) {
        total_read += bytes;
        tmp_buffer += bytes;
      }
    }
  }
  assert(total_read == length);
  (*schema)[total_read] = '\0';

  ndb_object->closeTransaction(tx);

  return RS_OK;
}

/**
 * Find schemas
 * SELECT schema_id, version from subjects WHERE project_id = {project_id} AND
 *   subject = "{subject_name}"
 * get the schema id of the max version
 * SELECT schema from schemas  WHERE id = {schema_id}
 */
RS_Status find_feature_group_schema(const char *subject_name,
                                    int project_id,
                                    char **schema) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_feature_group_schema_int(ndb_object,
                                           subject_name,
                                           project_id,
                                           schema);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, SCHEMAS)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

//-------------------------------------------------------------------------------------------------

RS_Status find_all_feature_views_int(Ndb *ndb_object,
                                     Feature_View_Entry **entries,
                                     int *count) {
  NdbError err;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbScanOperation *scanOp;

  RS_Status status = select_table(ndb_object,
                                  HOPSWORKS,
                                  FEATURE_VIEW,
                                  &table_dict);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  status = start_transaction(ndb_object, &tx);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  scanOp = tx->getNdbScanOperation(table_dict);
  if (unlikely(scanOp == nullptr)) {
    err = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(err,
      std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(scanOp->readTuples(NdbOperation::LM_CommittedRead) != 0)) {
    err = scanOp->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(err,
      std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }

  NdbRecAttr *id_attr = scanOp->getValue("id");
  NdbRecAttr *name_attr = scanOp->getValue("name");
  NdbRecAttr *fs_id_attr = scanOp->getValue("feature_store_id");
  NdbRecAttr *version_attr = scanOp->getValue("version");

  if (unlikely(id_attr == nullptr ||
               name_attr == nullptr ||
               fs_id_attr == nullptr ||
               version_attr == nullptr)) {
    err = scanOp->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(err,
      std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }
  if (unlikely(tx->execute(NdbTransaction::NoCommit) != 0)) {
    err = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(err,
      std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }
  bool check;
  std::vector<Feature_View_Entry> fvs;
  while ((check = scanOp->nextResult(true)) == 0) {
    do {
      Feature_View_Entry fv;
      fv.id = id_attr->int32_value();
      fv.feature_store_id = fs_id_attr->int32_value();
      fv.version = version_attr->int32_value();

      Uint32 name_bytes;
      const char *name_start = nullptr;
      if (unlikely(GetByteArray(
                     name_attr, &name_start, &name_bytes) != 0)) {
        ndb_object->closeTransaction(tx);
        return RS_CLIENT_ERROR(
          std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
      }
      Uint32 copy_len = name_bytes < (Uint32)(FEATURE_VIEW_NAME_SIZE - 1)
                          ? name_bytes : (Uint32)(FEATURE_VIEW_NAME_SIZE - 1);
      memcpy(fv.name, name_start, copy_len);
      fv.name[copy_len] = '\0';

      fvs.push_back(fv);
    } while ((check = scanOp->nextResult(false)) == 0);
  }
  NdbError error = scanOp->getNdbError();
  ndb_object->closeTransaction(tx);
  if (unlikely(error.code != 4120 /*Scan already complete*/)) {
    return RS_RONDB_SERVER_ERROR(
      error, "Failed Reading Feature Views. Fn find_all_feature_views_int");
  }
  *count = (int)fvs.size();
  if (fvs.size() == 0) {
    *entries = nullptr;
    return RS_OK;
  }
  *entries = (Feature_View_Entry *)malloc(
    fvs.size() * sizeof(Feature_View_Entry));
  if (unlikely(*entries == nullptr)) {
    return RS_CLIENT_ERROR(
      std::string("Out of memory allocating feature view entries"));
  }
  for (size_t i = 0; i < fvs.size(); i++) {
    (*entries)[i] = fvs[i];
  }
  return RS_OK;
}

RS_Status find_all_feature_views(Feature_View_Entry **entries, int *count) {
  Ndb *ndb_object = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  METADATA_OP_RETRY_HANDLER(
    status = find_all_feature_views_int(ndb_object, entries, count);
    HandleSchemaErrors(ndb_object,
                       status,
                       {std::make_tuple(HOPSWORKS, FEATURE_VIEW)});
  )
  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);
  return status;
}

//-------------------------------------------------------------------------------------------------

RS_Status find_on_demand_feature_group_int(Ndb *ndb_object, int id, OnDemandFeatureGroup *odfg) {

  NdbError ndb_error;
  const NdbDictionary::Table *table_dict;
  NdbTransaction *tx;
  NdbOperation *ndb_op;

  RS_Status status = select_table(ndb_object, HOPSWORKS, ON_DEMAND_FEATURE_GROUP, &table_dict);
  if (status.http_code != SUCCESS) {
    return status;
  }

  status = start_transaction(ndb_object, &tx);
  if (status.http_code != SUCCESS) {
    return status;
  }

  status = get_op(ndb_object, tx, ON_DEMAND_FEATURE_GROUP, &ndb_op);
  if (status.http_code != SUCCESS) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  status = read_tuple(ndb_object, ndb_op);
  if (status.http_code != SUCCESS) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  if (ndb_op->equal("id", id) != 0) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_SET_EQUAL_FAILED)));
  }

  NdbRecAttr *spine_attr = ndb_op->getValue("spine", nullptr);

  if (spine_attr == nullptr) {
    ndb_error = ndb_op->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
  }

  if (tx->execute(NdbTransaction::Commit) != 0) {
    ndb_error = tx->getNdbError();
    ndb_object->closeTransaction(tx);
    return RS_RONDB_SERVER_ERROR(ndb_error, 
        std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
  }

  status = check_read_tuple(ndb_op);
  if (unlikely(status.http_code != SUCCESS)) {
    ndb_object->closeTransaction(tx);
    return status;
  }

  odfg->spine = spine_attr->int8_value();
  
  ndb_object->closeTransaction(tx);

  return RS_OK;
}

//-------------------------------------------------------------------------------------------------

/**
 * Find on_demand_feature_group
 * SELECT spine from  on_demand_feature_group where id = {id}
 */
RS_Status find_on_demand_feature_group(int id, OnDemandFeatureGroup *odfg) {
  Ndb *ndb_object  = nullptr;
  RS_Status status = rdrsRonDBConnectionPool->GetMetadataNdbObject(&ndb_object);
  if (status.http_code != SUCCESS) {
    return status;
  }
  /* clang-format off */
  METADATA_OP_RETRY_HANDLER(
    status = find_on_demand_feature_group_int(ndb_object, id, odfg);
    HandleSchemaErrors(ndb_object, status,
                       {std::make_tuple(HOPSWORKS, ON_DEMAND_FEATURE_GROUP)});
  )
  /* clang-format on */

  rdrsRonDBConnectionPool->ReturnMetadataNdbObject(ndb_object, &status);

  return status;
}
