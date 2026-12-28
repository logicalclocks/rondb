/*
 * Copyright (C) 2023 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_NDB_API_HELPER_H_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_NDB_API_HELPER_H_

#include "rdrs_dal.h"

#include <NdbApi.hpp>
#include <string>

/**
 * Clear the dictionary's sticky error. Call before a getTable() whose
 * error will be used to classify a failure: the NDB API never resets it
 * on entry, and pooled Ndb objects keep it across unrelated requests.
 */
void ndb_dict_clear_error(const NdbDictionary::Dictionary *dict);

/**
 * Classify a dictionary lookup failure (getTable() returned nullptr).
 * Returns true when the dictionary positively reports that the object does
 * not exist. Returns false when the lookup itself failed (e.g. no data
 * node was available to answer) and the object may well exist, in which
 * case the failure must be reported as a server error, never as 404.
 *
 * @param dict_error_code dict->getNdbError().code after the failed lookup
 */
bool ndb_dict_object_missing(int dict_error_code);

/**
 * True for NdbError codes meaning this API node has lost connectivity to
 * every data node - the states only a full reconnection of the cluster
 * connection can recover from. Used to trigger reconnection; states with
 * alive data nodes (single node failure, nodes stopping, single user
 * mode, version mismatch) must not tear the connection down.
 */
bool ndb_error_cluster_unavailable(int error_code);

RS_Status start_transaction(Ndb *ndb_object, NdbTransaction **tx);

RS_Status select_table(Ndb *ndb_object,
                       const char *database_str,
                       const char *table_str,
                       const NdbDictionary::Table **table_dict);

RS_Status get_index_scan_op(Ndb *ndb_object,
                            NdbTransaction *tx,
                            const NdbDictionary::Table *table_dict,
                            const char *index_name,
                            NdbScanOperation **scanOp);

RS_Status get_scan_op(Ndb *ndb_object,
                      NdbTransaction *tx,
                      const char *table_name,
                      NdbScanOperation **scanOp);

RS_Status get_op(Ndb *ndb_object,
                 NdbTransaction *tx,
                 const char *table_name,
                 NdbOperation **ndbOp);

/**
 * Look up a column that the server needs in a Hopsworks table. getColumn()
 * returns nullptr when the table does not have it, which means that the
 * schema is not one this server knows: a server error, like a missing table
 * in select_table().
 */
RS_Status get_column(const NdbDictionary::Table *table_dict,
                     const char *column_str,
                     const NdbDictionary::Column **column);

/**
 * Make the value to compare a VARCHAR column with in a scan filter: the
 * length of the string, in as many bytes as the column uses for it, and the
 * string. The array type and the size are those of the column in the table,
 * not the sizes in rdrs_const.h, so that a column which Hopsworks has made
 * wider works too. Returns false if the string is too long for the column.
 */
bool varchar_filter_value(NdbDictionary::Column::ArrayType array_type,
                          Uint32 column_size,
                          const char *str,
                          std::string *value);

/**
 * Copy a string that was read from a table to a buffer, and null-terminate it.
 * Returns false if it does not fit, which means that the column is wider than
 * the size in rdrs_const.h.
 */
bool copy_string_value(char *buffer,
                       size_t buffer_size,
                       const char *value,
                       Uint32 value_len);

/**
 * Compare an integer column with a value, in a scan filter and in the key of an
 * operation. The NDB API reads as many bytes of the value as the column in the
 * table has, whatever the type of the value. With a 32-bit value and a column
 * that Hopsworks has made wider, that is 4 bytes too many. 64 bits are enough
 * for an integer column of any size, as our hosts are little-endian. Both
 * return 0 if successful, -1 otherwise.
 */
int filter_eq_int(NdbScanFilter *filter, int col_id, Int64 value);

int equal_int(NdbOperation *ndbOp, const char *column_str, Int64 value);

/**
 * The value of an INT column that may be NULL: 0 if it is, which is not the id
 * of anything in the Hopsworks tables. In a scan, int32_value() is then the
 * value of an earlier row, as the NDB API leaves that in place for a NULL.
 */
Int32 int32_or_zero(const NdbRecAttr *attr);

/* Both read the last committed version of the rows, without locking them. The
 * exception is a read of a blob, for which the NDB API takes a shared lock. */
RS_Status read_tuples(Ndb *ndb_object, NdbScanOperation *scanOp);

RS_Status read_tuple(Ndb *ndb_object, NdbOperation *ndbOp);

/**
 * The result of a single-row read, after a successful execute(): SUCCESS,
 * NOT_FOUND when the row does not exist, or the error. A read that fails does
 * not fail execute(), the error is only on the operation, and the values then
 * look like those of a row of zeros and empty strings.
 */
RS_Status check_read_tuple(const NdbOperation *ndbOp);

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_NDB_API_HELPER_H_
