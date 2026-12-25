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

#include "pkr_operation.hpp"
#include "NdbBlob.hpp"
#include <cstdlib>
#include "NdbOperation.hpp"
#include "NdbRecAttr.hpp"
#include "NdbTransaction.hpp"
#include "src/db_operations/pk/common.hpp"
#include "src/db_operations/pk/pkr_request.hpp"
#include "src/db_operations/pk/pkr_response.hpp"
#include "src/buffer_manager.hpp"
#include "src/error_strings.h"
#include "src/pk_data_structs.hpp"
#include "src/logger.hpp"
#include "src/ndb_api_helper.hpp"
#include "src/rdrs_const.h"
#include "src/status.hpp"
#include "src/mystring.hpp"
#include "my_compiler.h"
#include "src/rdrs_dal.h"
#include "src/rdrs_rondb_connection.hpp"
#include "src/time_util.hpp"
#include "encoding.hpp"

#include <memory>
#include <new>
#include <mysql_time.h>
#include <mysql/strings/m_ctype.h>
#include <algorithm>
#include <tuple>
#include <utility>
#include <my_base.h>
#include <storage/ndb/include/ndbapi/NdbDictionary.hpp>
#include <kernel/ndb_limits.h>
#include "buffer_sizes.hpp"
#include "src/buffer_chain.hpp"
#include <ArenaMalloc.hpp>
#include <util/require.h>
#include "my_byteorder.h"
#include <my_time.h>
#include <libbase64.h>
#include <EventLogger.hpp>

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_NDB_BE 1
//#define DEBUG_NDB_BE_ERR 1
#endif

#ifdef DEBUG_NDB_BE
#define DEB_NDB_BE(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_NDB_BE(...) do { } while (0)
#endif

#ifdef DEBUG_NDB_BE_ERR
#define DEB_NDB_BE_ERR(...) do { g_eventLogger->info(__VA_ARGS__); } while (0)
#else
#define DEB_NDB_BE_ERR(...) do { } while (0)
#endif

BatchKeyOperations::BatchKeyOperations()
  : m_numOperations(0),
    m_key_ops(nullptr),
    m_isSuccess(false),
    m_op_filters(nullptr),
    m_progress(nullptr),
    m_resp_chain(nullptr),
    m_written(0),
    m_found(true) {
}

BatchKeyOperations::~BatchKeyOperations() {
  for (Uint32 i = 0; i < m_numOperations; i++) {
    KeyOperation *key_op = &m_key_ops[i];
    if (!m_isSuccess) {
      PKRRequest *req = &key_op->m_req;
      req->resetReadColumns();
    }
    if (key_op->m_interpreted_code != nullptr) {
      delete key_op->m_interpreted_code;
      key_op->m_interpreted_code = nullptr;
    }
  }
}

static const RowSizeLayout *build_row_size(ArenaMalloc *amalloc,
                                           const KeyOperation *key_op);
static bool same_read_columns(const KeyOperation *a, const KeyOperation *b);

RS_Status
BatchKeyOperations::init_batch_operations(ArenaMalloc *amalloc,
                                          Uint32 numOps,
                                          bool is_batch,
                                          RS_Buffer *reqBuffer,
                                          Ndb *ndb_object) {
  RS_Status status = RS_OK;
  m_isSuccess = false;
  m_isBatch = is_batch;
  m_ndb_object = ndb_object;
  /* Counted up as each operation's request is constructed below: the
   * destructor iterates m_numOperations calling into m_req, and an early
   * error return must not make it touch unconstructed entries. */
  m_numOperations = 0;
  m_num_sent_operations = 0;
  m_num_groups = 0;
  m_groups = nullptr;
  m_single_transaction = globalConfigs.rest.useSingleTransaction;
  m_key_ops = amalloc->alloc<KeyOperation>(numOps);
  if (unlikely(m_key_ops == nullptr)) {
    RS_Status error = RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
    return error;
  }
  Uint32 num_groups = std::max(1u, m_identities->num);
  m_groups = amalloc->alloc<IdentityGroup>(num_groups);
  if (unlikely(m_groups == nullptr)) {
    RS_Status error = RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
    return error;
  }
  for (Uint32 g = 0; g < num_groups; g++) {
    m_groups[g].m_trans = nullptr;
    m_groups[g].m_num_sent = 0;
    m_groups[g].m_user_id_known = false;
  }
  m_num_groups = num_groups;
  DEB_NDB_BE("m_key_ops: %p, sizeof(KeyOperation): %u",
             m_key_ops, (Uint32)sizeof(KeyOperation));
  /* The operations of a batch read few distinct tables (a batch feature
   * request: one per feature group). Look each up in the dictionary once,
   * and set the catalog only when the database changes. The names point
   * into the request buffers, which outlive this batch. */
  struct TableLookup {
    std::string_view db;
    std::string_view table;
    const NdbDictionary::Table *dict;
  };
  static constexpr Uint32 kTableLookups = 8;
  TableLookup table_lookups[kTableLookups];
  /* The distinct sets of columns read so far (the first kColumnSetHints): the
   * reads of each share one row layout and, unless the caller gave them a
   * hint, one learned row size. The size learned for some columns of a
   * table says nothing about others, so it is not shared beyond them. */
  struct ColumnSet {
    const KeyOperation *first;
    RS_RowSizeHint *hint;
  };
  ColumnSet column_sets[kColumnSetHints];
  Uint32 num_column_sets = 0;
  /* The last read sized and the hint of its columns: consecutive reads
   * mostly read the same ones. */
  const KeyOperation *prev_sized = nullptr;
  RS_RowSizeHint *prev_set_hint = nullptr;
  Uint32 num_table_lookups = 0;
  std::string_view catalog;
  bool catalog_set = false;
  for (Uint32 i = 0; i < numOps; i++) {
    KeyOperation *key_op = &m_key_ops[i];
    key_op->m_ndbTransaction = nullptr;
    key_op->m_ndbOperation = nullptr;
    key_op->m_done = false;
    key_op->m_declared_bytes = 0;
    key_op->m_charge = 0;
    key_op->m_hint = nullptr;
    key_op->m_owner = this;
    key_op->m_row_size = nullptr;
    new (&key_op->m_op_error) NdbError();
    key_op->m_interpreted_code = nullptr;
    key_op->m_filter = (m_op_filters != nullptr && m_op_filters[i] != nullptr)
      ? &m_op_filters[i] : nullptr;
    PKRRequest *req = new (&key_op->m_req) PKRRequest(&reqBuffer[i]);
    m_numOperations = i + 1;
    const std::string_view req_db(req->DB());
    const std::string_view req_table(req->Table());
    const NdbDictionary::Table *tableDict = nullptr;
    for (Uint32 k = 0; k < num_table_lookups; k++) {
      if (table_lookups[k].db == req_db && table_lookups[k].table == req_table) {
        tableDict = table_lookups[k].dict;
        break;
      }
    }
    if (tableDict == nullptr) {
      if (!catalog_set || catalog != req_db) {
        catalog_set = false;
        if (unlikely(ndb_object->setCatalogName(req->DB()) != 0)) {
          RS_Status err = RS_CLIENT_404_WITH_MSG_ERROR(
            std::string(rdrsErrorMessage(ERROR_DB_TABLE_NOT_EXIST)) +
            std::string(" Database: ") +
            std::string(req->DB()) + " Table: " + req->Table());
          if (m_isBatch) {
            req->MarkInvalidOp(err);
            continue;
          }
          return err;
        }
        catalog = req_db;
        catalog_set = true;
      }
      const NdbDictionary::Dictionary *dict = ndb_object->getDictionary();
      ndb_dict_clear_error(dict);
      tableDict = dict->getTable(req->Table());
      DEB_NDB_BE("Request on DB: %s, Table: %s, op: %u, reqBuffer: %p",
        req->DB(), req->Table(), i, reqBuffer[i].buffer);
      if (unlikely(tableDict == nullptr)) {
        if (unlikely(!ndb_dict_object_missing(dict->getNdbError().code))) {
          /* The dictionary lookup itself failed (e.g. no data node was
           * available to answer). Reporting 404 here would make a cluster
           * outage indistinguishable from a missing row, so fail the whole
           * batch with the real NDB error. */
          return RS_RONDB_SERVER_ERROR(dict->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_TABLE_METADATA_READ_FAILED)) +
            std::string(" Database: ") + std::string(req->DB()) +
            std::string(" Table: ") + req->Table());
        }
        RS_Status err = RS_CLIENT_404_WITH_MSG_ERROR(
          std::string(rdrsErrorMessage(ERROR_DB_TABLE_NOT_EXIST)) +
          std::string(" Database: ") + std::string(req->DB()) +
          std::string(" Table: ") + req->Table());
        if (m_isBatch) {
          req->MarkInvalidOp(err);
          continue;
        }
        return err;
      }
      if (num_table_lookups < kTableLookups) {
        table_lookups[num_table_lookups++] = {req_db, req_table, tableDict};
      }
    }
    key_op->m_tableDict = tableDict;
    Uint32 numPrimaryKeys = (Uint32)tableDict->getNoOfPrimaryKeys();
    Uint32 numColumns = (Uint32)tableDict->getNoOfColumns();
    Uint32 numReadColumns = req->ReadColumnsCount();
    const NdbRecord *ndb_record = tableDict->getDefaultRecord();
    key_op->m_ndb_record = ndb_record;
    key_op->m_num_pk_columns = numPrimaryKeys;
    key_op->m_num_table_columns = numColumns;
    key_op->m_num_read_columns = numReadColumns;
    key_op->m_blob_handles = nullptr;
    if (unlikely(numPrimaryKeys != req->PKColumnsCount())) {
      DEB_NDB_BE("numPrimaryKeys: %u, reqPKKeys: %u",
        numPrimaryKeys, req->PKColumnsCount());
      RS_Status err =
        RS_CLIENT_ERROR(
        std::string(rdrsErrorMessage(ERROR_WRONG_PRIMARY_KEY_COUNT)) + 
        std::string(" Expecting: ") + std::to_string(numPrimaryKeys) +
        " Got: " + std::to_string(req->PKColumnsCount()));
      if (m_isBatch) {
        req->MarkInvalidOp(err);
        continue;
      }
      return err;
    }
    if (unlikely(numColumns < req->ReadColumnsCount())) {
      status = RS_CLIENT_ERROR(
          std::string(rdrsErrorMessage(ERROR_TOO_MANY_COLUMNS)));
      req->MarkInvalidOp(status);
      return status;
    }
    Uint32 num_bitmap_words = (numColumns + 31) / 32;
    Uint32 num_bitmap_bytes = 4 * num_bitmap_words;
    Uint8* bitmap_words = (Uint8*)amalloc->alloc_bytes(num_bitmap_bytes, 4);
    key_op->m_bitmap_read_columns = bitmap_words;
    Uint32 row_len = NdbDictionary::getRecordRowLength(ndb_record);
    Uint32 row_len_aligned = ((row_len + 7) / 8) * 8;
    Uint8* row = (Uint8*)amalloc->alloc_bytes(row_len_aligned, 8);
    /* Zero what is read before NDB writes it: the key columns (set below
     * and sent as the key) and the null bits. Not the whole row: its
     * length is the maximum of every column (a varbinary(20000) feature
     * makes it 20 KB) while a read fills only the actual values, and
     * zeroing it was most of the time spent setting up a large batch. */
    if (likely(row != nullptr)) {
      for (Uint32 c = 0; c < numColumns; c++) {
        const NdbDictionary::Column *col = tableDict->getColumn((int)c);
        if (col->getNullable()) {
          Uint32 null_byte;
          Uint32 null_bit;
          if (NdbDictionary::getNullBitOffset(ndb_record, c, null_byte,
                                              null_bit)) {
            row[null_byte] = 0;
          }
        }
      }
    }
    key_op->m_row = row;
    const NdbDictionary::Column **pkCols = (const NdbDictionary::Column**)
      amalloc->alloc_bytes(numPrimaryKeys * sizeof(NdbDictionary::Column*), 8);
    key_op->m_pkColumns = pkCols;
    const NdbDictionary::Column **readCols = nullptr;
    if (numReadColumns != 0) {
      readCols = (const NdbDictionary::Column**)
        amalloc->alloc_bytes(numReadColumns *
          sizeof(NdbDictionary::Column*), 8);
    } else {
      readCols = (const NdbDictionary::Column**)
        amalloc->alloc_bytes(numColumns *
          sizeof(NdbDictionary::Column*), 8);
    }
    key_op->m_readColumns = readCols;
    if (unlikely(bitmap_words == nullptr ||
                 pkCols == nullptr ||
                 readCols == nullptr ||
                 row == nullptr)) {
      status = RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
      return status;
    }
    Uint32 pk_bitmap_words[MAX_ATTRIBUTES_IN_TABLE/32];
    memset(bitmap_words, 0, num_bitmap_bytes);
    memset(pk_bitmap_words, 0, num_bitmap_bytes);
    Uint32 failed = 0;
    Uint32 j = 0;
    DEB_NDB_BE("Start setting up %u primary keys", numPrimaryKeys);
    for (; j < numPrimaryKeys; j++) {
      std::string_view pk_name(req->PKName(j), req->PKNameLen(j));
      const NdbDictionary::Column *pk_col =
        tableDict->getColumn(pk_name);
      if (unlikely(pk_col == nullptr || !pk_col->getPrimaryKey())) {
        failed = 1;
        break;
      }
      Uint32 col_id = pk_col->getColumnNo();
      Uint32 col_word = col_id / 32;
      Uint32 col_bit = col_id & 31;
      Uint32 col_bit_value = (pk_bitmap_words[col_word] >> col_bit) & 1;
      if (unlikely(col_bit_value != 0)) {
        failed = 2;
      }
      Uint32 word = pk_bitmap_words[col_word];
      Uint32 bit_value = 1 << col_bit;
      word |= bit_value;
      pk_bitmap_words[col_word] = word;
      key_op->m_pkColumns[j] = pk_col;
      Uint32 pk_offset;
      if (likely(NdbDictionary::getOffset(ndb_record, col_id, pk_offset))) {
        memset(row + pk_offset, 0, pk_col->getSizeInBytesForRecord());
      }
    }
    if (unlikely(failed != 0)) {
      RS_Status err;
      if (failed == 1) {
        err = RS_CLIENT_ERROR(
          std::string(rdrsErrorMessage(ERROR_WRONG_PRIMARY_KEY_COLUMN)) + 
          " " + std::string(req->PKName(j)));
      } else {
        err = RS_CLIENT_ERROR(
          std::string(rdrsErrorMessage(ERROR_SET_PK_MULTIPLE)) + 
          std::string(req->PKName(j)));
      }
      if (m_isBatch) {
        req->MarkInvalidOp(err);
        continue;
      }
      return err;
    }
    bool use_blob_values = false;
    if (numReadColumns != 0) {
      j = 0;
      DEB_NDB_BE("Start reading numReadColumns: %u", numReadColumns);
      for (; j < numReadColumns; j++) {
        std::string_view col_name(req->ReadColumnName(j),
                                  req->ReadColumnNameLen(j));
        const NdbDictionary::Column *read_col =
          tableDict->getColumn(col_name);
        DEB_NDB_BE("Try to find column %s, with len: %u",
          col_name.data(), (Uint32)col_name.size());
        if (unlikely(read_col == nullptr)) {
          failed = 1;
          DEB_NDB_BE_ERR("Failed to find column %s", col_name.data());
          break;
        }
        Uint32 col_id = read_col->getColumnNo();
        Uint32 col_word = col_id / 8;
        Uint32 col_bit = col_id & 7;
        Uint32 col_bit_value = (bitmap_words[col_word] >> col_bit) & 1;
        if (unlikely(col_bit_value != 0)) {
          failed = 2;
          break;
        }
        Uint32 word = bitmap_words[col_word];
        Uint32 bit_value = 1 << col_bit;
        word |= bit_value;
        bitmap_words[col_word] = word;
        key_op->m_readColumns[j] = read_col;
        if (unlikely(use_blob_values == false &&
                     (read_col->getType() == NdbDictionary::Column::Blob ||
                      read_col->getType() == NdbDictionary::Column::Text))) {
          use_blob_values = true;
          m_single_transaction = true;
          key_op->m_blob_handles = (NdbBlob**)
            amalloc->alloc_bytes(sizeof(NdbBlob*) * numReadColumns, 8);
          if (unlikely(key_op->m_blob_handles == nullptr)) {
            return RS_SERVER_ERROR(
                std::string(
                  rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
          }
          DEB_NDB_BE("Allocating memory at %p for"
                     " m_key_ops[%u].m_blob_handles",
                     m_key_ops[i].m_blob_handles, i);
        }
      }
      if (unlikely(failed != 0)) {
        RS_Status err;
        if (failed == 1) {
          err = RS_CLIENT_404_WITH_MSG_ERROR(
            std::string(rdrsErrorMessage(ERROR_COLUMN_NOT_EXIST)) + 
            std::string(" Database: ") + std::string(req->DB()) + 
            std::string(" Table: ") + std::string(req->Table()) +
            std::string(" Column: ") + std::string(req->ReadColumnName(j)));
        } else {
          err = RS_CLIENT_ERROR(
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
            std::string(req->ReadColumnName(j)));
        }
        if (m_isBatch) {
          req->MarkInvalidOp(err);
          continue;
        }
        return err;
      }
    } else {
      /**
       * When we arrive here we have not received any column names from
       * the JSON request. It is too early to fill them in here since it
       * is possible that the schema changes between now and a retry
       * attempt. Thus we fill in this information in create_response
       * instead.
       */
      DEB_NDB_BE("Start reading all columns: %u", numColumns);
      bool use_blob_values = false;
      for (Uint32 k = 0; k < numColumns; k++) {
        const NdbDictionary::Column *read_col = tableDict->getColumn(k);
        key_op->m_readColumns[k] = read_col;
        DEB_NDB_BE("Read column, id: %u, name: %s", k, read_col->getName());
        if (unlikely(!use_blob_values &&
                     (read_col->getType() == NdbDictionary::Column::Blob ||
                      read_col->getType() == NdbDictionary::Column::Text))) {
          if (use_blob_values == false) {
            use_blob_values = true;
            m_single_transaction = true;
            /* One per column read: all of them (numReadColumns is 0). */
            key_op->m_blob_handles = (NdbBlob**)
              amalloc->alloc_bytes(sizeof(NdbBlob*) * numColumns, 8);
            if (unlikely(key_op->m_blob_handles == nullptr)) {
              return RS_SERVER_ERROR(
                  std::string(
                    rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
            }
            DEB_NDB_BE("(2)Allocating memory at %p for"
                       " m_key_ops[%u].m_blob_handles",
                       m_key_ops[i].m_blob_handles, i);
          }
        }
      }
      Uint32* bitmap_words32 = (Uint32*)bitmap_words;
      for (j = 0; j < num_bitmap_words; j++) {
        bitmap_words32[j] = 0xFFFFFFFF;
      }
      key_op->m_num_read_columns = numColumns;
    }
    /* Without a hint from the caller, a read learns into the hint of its
     * set of columns, kept for this batch only; none once column_sets is
     * full: it is charged its declared size. */
    RS_RowSizeHint *set_hint = nullptr;
    const KeyOperation *same = nullptr;
    if (prev_sized != nullptr && same_read_columns(prev_sized, key_op)) {
      same = prev_sized;
      set_hint = prev_set_hint;
    } else {
      for (Uint32 k = 0; k < num_column_sets; k++) {
        if (same_read_columns(column_sets[k].first, key_op)) {
          same = column_sets[k].first;
          set_hint = column_sets[k].hint;
          break;
        }
      }
    }
    if (same != nullptr) {
      key_op->m_row_size = same->m_row_size;
    } else {
      key_op->m_row_size = build_row_size(amalloc, key_op);
      if (unlikely(key_op->m_row_size == nullptr)) {
        return RS_SERVER_ERROR(
          std::string(rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
      }
      if (num_column_sets < kColumnSetHints) {
        set_hint = &m_column_set_hints[num_column_sets];
        set_hint->bytes.store(0, std::memory_order_relaxed);
        column_sets[num_column_sets++] = {key_op, set_hint};
      }
    }
    prev_sized = key_op;
    prev_set_hint = set_hint;
    key_op->m_hint = (m_op_hints != nullptr && m_op_hints[i] != nullptr)
                       ? m_op_hints[i] : set_hint;
    key_op->m_declared_bytes = key_op->m_row_size->declared_bytes;
  }
  /* RONDB-1158: in single-transaction mode each identity keeps its own
   * transaction open until the batch ends, and the Ndb object can have
   * MAX_PARALLEL_KEY_OPS open, so more identities would fail part way
   * through the batch with NDB error 4006. Checked here, before any
   * transaction starts, since a BLOB or TEXT read above switches the
   * batch to single-transaction mode. */
  const Uint32 max_groups = RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS;
  if (unlikely(m_single_transaction && num_groups > max_groups)) {
    return RS_CLIENT_ERROR(
      std::string(rdrsErrorMessage(ERROR_TOO_MANY_BATCH_IDENTITIES)) +
      " Got: " + std::to_string(num_groups) +
      ", max: " + std::to_string(max_groups));
  }
  return status;
}

/* What a read returns per column: an AttributeHeader word and the value,
 * NULL none. A BLOB/TEXT column returns its inline part with the row;
 * its parts are read in later executes, of which one part is counted.
 * Worked out once per table and read columns, so that sizing a row that
 * was read only looks at its bytes. nullptr if out of memory. */
static const RowSizeLayout *build_row_size(ArenaMalloc *amalloc,
                                           const KeyOperation *key_op) {
  RowSizeLayout *layout =
    (RowSizeLayout *)amalloc->alloc_bytes(sizeof(RowSizeLayout), 8);
  RowSizeColumn *columns = (RowSizeColumn *)amalloc->alloc_bytes(
    std::max<Uint32>(1, key_op->m_num_read_columns) * sizeof(RowSizeColumn),
    8);
  if (unlikely(layout == nullptr || columns == nullptr)) return nullptr;
  Uint64 fixed = 0;
  Uint64 declared = 0;
  Uint32 n = 0;
  for (Uint32 c = 0; c < key_op->m_num_read_columns; c++) {
    const NdbDictionary::Column *col = key_op->m_readColumns[c];
    if (unlikely(col == nullptr)) continue;
    fixed += rdrs_read_window::kColumnHeaderBytes;
    declared += rdrs_read_window::kColumnHeaderBytes;
    const NdbDictionary::Column::Type type = col->getType();
    if (unlikely(type == NdbDictionary::Column::Blob ||
                 type == NdbDictionary::Column::Text)) {
      const Uint32 blob = (Uint32)std::max(0, col->getInlineSize()) +
                          (Uint32)std::max(0, col->getPartSize());
      fixed += blob;
      declared += blob;
      continue;
    }
    const Uint32 max_bytes = (Uint32)std::max(0, col->getSizeInBytes());
    declared += max_bytes;
    const Uint32 attrId = (Uint32)col->getColumnNo();
    RowSizeColumn rc{};
    rc.max_bytes = max_bytes;
    Uint32 null_byte = 0;
    Uint32 null_bit = 0;
    if (col->getNullable() &&
        NdbDictionary::getNullBitOffset(key_op->m_ndb_record, attrId,
                                        null_byte, null_bit)) {
      rc.null_byte = null_byte;
      rc.null_mask = (Uint8)(1u << null_bit);
    }
    Uint32 offset = 0;
    if (likely(NdbDictionary::getOffset(key_op->m_ndb_record, attrId,
                                        offset))) {
      rc.offset = offset;
      switch (col->getArrayType()) {
      case NdbDictionary::Column::ArrayTypeShortVar: rc.len_bytes = 1; break;
      case NdbDictionary::Column::ArrayTypeMediumVar: rc.len_bytes = 2; break;
      default: break;
      }
    }
    if (rc.null_mask == 0 && rc.len_bytes == 0) {
      fixed += max_bytes;  // always its declared size
      continue;
    }
    columns[n++] = rc;
  }
  layout->fixed_bytes = (Uint32)std::min<Uint64>(fixed, 0xFFFFFFFF);
  layout->declared_bytes = (Uint32)std::min<Uint64>(declared, 0xFFFFFFFF);
  layout->num_columns = n;
  layout->columns = columns;
  return layout;
}

/* Whether two reads return the same columns of the same table. */
static bool same_read_columns(const KeyOperation *a, const KeyOperation *b) {
  if (a->m_ndb_record != b->m_ndb_record ||
      a->m_num_read_columns != b->m_num_read_columns) {
    return false;
  }
  for (Uint32 c = 0; c < a->m_num_read_columns; c++) {
    if (a->m_readColumns[c] != b->m_readColumns[c]) return false;
  }
  return true;
}

Uint32 BatchKeyOperations::declared_bytes(const KeyOperation *key_op) {
  return key_op->m_row_size == nullptr ? 0
                                       : key_op->m_row_size->declared_bytes;
}

Uint32 BatchKeyOperations::actual_bytes(const KeyOperation *key_op) {
  const RowSizeLayout *layout = key_op->m_row_size;
  if (unlikely(layout == nullptr)) return 0;
  const Uint8 *row = key_op->m_row;
  Uint64 bytes = layout->fixed_bytes;
  for (Uint32 c = 0; c < layout->num_columns; c++) {
    const RowSizeColumn &rc = layout->columns[c];
    if (rc.null_mask != 0 && (row[rc.null_byte] & rc.null_mask) != 0) {
      continue;
    }
    switch (rc.len_bytes) {
    case 1:
      bytes += 1 + row[rc.offset];
      break;
    case 2:
      bytes += 2 + row[rc.offset] + 256 * (Uint32)row[rc.offset + 1];
      break;
    default:
      bytes += rc.max_bytes;
      break;
    }
  }
  return (Uint32)std::min<Uint64>(bytes, 0xFFFFFFFF);
}

void BatchKeyOperations::read_completed(KeyOperation *key_op) {
  m_bytes_in_flight -= std::min<Uint64>(m_bytes_in_flight, key_op->m_charge);
  key_op->m_charge = 0;
  /* A read that found no row (or failed) says nothing about row sizes. */
  if (key_op->m_hint != nullptr && key_op->m_ndbOperation != nullptr &&
      key_op->m_ndbOperation->getNdbError().code == 0) {
    rdrs_read_window::note(key_op->m_hint, actual_bytes(key_op));
  }
}

Uint32 BatchKeyOperations::take_reads(Uint32 first, Uint32 limit,
                                      Uint64 budget, bool must_send) {
  bool sent_one = false;
  for (Uint32 i = first; i < limit; i++) {
    KeyOperation *key_op = &m_key_ops[i];
    if (unlikely(key_op->m_req.IsInvalidOp())) continue;
    const Uint32 learned = key_op->m_hint == nullptr ? 0 :
      key_op->m_hint->bytes.load(std::memory_order_relaxed);
    const Uint32 charge =
      rdrs_read_window::charge(key_op->m_declared_bytes, learned);
    if (m_bytes_in_flight + charge > budget && !(must_send && !sent_one)) {
      rdrs_read_window::g_byte_cap_holds.fetch_add(
        1, std::memory_order_relaxed);
      return i;
    }
    key_op->m_charge = charge;
    m_bytes_in_flight += charge;
    sent_one = true;
  }
  return limit;
}

RS_Status BatchKeyOperations::setup_primary_keys() {
  for (Uint32 opIdx = 0; opIdx < m_numOperations; opIdx++) {
    // this sub operation can not be processed
    KeyOperation *key_op = &m_key_ops[opIdx];
    PKRRequest *req = &key_op->m_req;
    if (unlikely(req->IsInvalidOp())) {
      continue;
    }
    Uint32 numPrimaryKeys = key_op->m_num_pk_columns;
    for (Uint32 colIdx = 0; colIdx < numPrimaryKeys; colIdx++) {
      RS_Status status =
        set_operation_pk_col(key_op->m_pkColumns[colIdx],
                             req,
                             key_op->m_row,
                             key_op->m_ndb_record,
                             colIdx);
      DEB_NDB_BE("First words of row is: 0x%x, op: %u",
                 *(Uint32*)key_op->m_row, opIdx);
      if (unlikely(status.http_code != SUCCESS)) {
        if (m_isBatch) {
          req->MarkInvalidOp(status);
        } else {
          return status;
        }
      }
    }
  }
  return RS_OK;
}

/**
 * RONDB-978: tag a freshly started transaction with the rate limit
 * identity operation opIdx bills to. The data nodes meter usage per
 * identity and reject new transactions when the rate limit is exhausted;
 * during the overload backoff window setUserId itself fails with the rate
 * overflow error (mapped to HTTP 429). Transactions left open on failure
 * are closed by handle_ndb_error() -> close_transaction().
 *
 * Only the identity's first transaction of the request looks the name up
 * and checks the backoff window; the later ones take the id it got.
 */
RS_Status BatchKeyOperations::set_transaction_user_id(
  NdbTransaction *transaction, Uint32 opIdx) {
  if (m_identities->num == 0) {
    return RS_OK;
  }
  Uint32 identity = identity_of(opIdx);
  Uint32 len = m_identities->lens[identity];
  if (len == 0) {
    return RS_OK;
  }
  IdentityGroup *group = &m_groups[identity];
  if (group->m_user_id_known) {
    transaction->setUserId(m_identities->names[identity], len,
                           group->m_user_id, group->m_user_id_version);
    return RS_OK;
  }
  if (unlikely(transaction->setUserId(m_identities->names[identity],
                                      len) != 0)) {
    return RS_RONDB_SERVER_ERROR(transaction->getNdbError(),
      std::string(rdrsErrorMessage(ERROR_TRANSACTION_START_FAILED)));
  }
  transaction->getUserId(group->m_user_id, group->m_user_id_version);
  group->m_user_id_known = true;
  return RS_OK;
}

RS_Status BatchKeyOperations::setup_transactions() {
  Uint32 tmp[MAX_KEY_SIZE_IN_WORDS * MAX_XFRM_MULTIPLY];
  char *buf = (char *)&tmp[0];
  if (unlikely(m_single_transaction)) {
    /* One transaction per identity, started by the identity's first valid
     * operation and kept across the loops of the batch. */
    for (Uint32 i = m_first_key; i < m_last_key; i++) {
      KeyOperation *key_op = &m_key_ops[i];
      if (key_op->m_req.IsInvalidOp()) {
        continue;
      }
      IdentityGroup *group = &m_groups[identity_of(i)];
      if (group->m_trans == nullptr) {
        group->m_trans = m_ndb_object->startTransaction(
          key_op->m_ndb_record,
          (const char*)key_op->m_row,
          buf,
          sizeof(tmp));
        if (unlikely(group->m_trans == nullptr)) {
          return RS_RONDB_SERVER_ERROR(m_ndb_object->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_TRANSACTION_START_FAILED)));
        }
        RS_Status status = set_transaction_user_id(group->m_trans, i);
        if (unlikely(status.http_code != SUCCESS)) {
          return status;
        }
      }
      key_op->m_ndbTransaction = group->m_trans;
    }
  } else {
    for (Uint32 i = m_first_key; i < m_last_key; i++) {
      KeyOperation *key_op = &m_key_ops[i];
      PKRRequest *req = &key_op->m_req;
      if (req->IsInvalidOp()) {
        continue;
      }
      key_op->m_ndbTransaction = m_ndb_object->startTransaction(
        key_op->m_ndb_record,
        (const char*)key_op->m_row,
        buf,
        sizeof(tmp));
      if (unlikely(key_op->m_ndbTransaction == nullptr)) {
        return RS_RONDB_SERVER_ERROR(m_ndb_object->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_TRANSACTION_START_FAILED)));
      }
      RS_Status status = set_transaction_user_id(key_op->m_ndbTransaction, i);
      if (unlikely(status.http_code != SUCCESS)) {
        return status;
      }
    }
  }
  return RS_OK;
}

std::atomic<Uint64> rdrs_read_window::g_byte_cap_holds{0};

/* Called from sendPollNdb on the request thread when the transaction of
 * one operation has completed, successfully or not. */
static void operation_completed(int, NdbTransaction *, void *op) {
  KeyOperation *key_op = static_cast<KeyOperation *>(op);
  key_op->m_done = true;
  key_op->m_owner->read_completed(key_op);
}

/**
 * Set up read operation
 *
 * @return status
 */
RS_Status BatchKeyOperations::setup_read_operations() {
  for (Uint32 opIdx = m_first_key; opIdx < m_last_key; opIdx++) {
    KeyOperation *key_op = &m_key_ops[opIdx];
    PKRRequest *req = &key_op->m_req;
    if (unlikely(req->IsInvalidOp())) {
      continue;
    }
    NdbTransaction *trans = key_op->m_ndbTransaction;
    require(trans);
    DEB_NDB_BE("readTuple: read_columns[%u]: 0x%x,0x%x",
              opIdx,
              key_op->m_bitmap_read_columns[0],
              key_op->m_bitmap_read_columns[1]);
    NdbOperation::OperationOptions opts;
    std::memset(&opts, 0, sizeof(opts));
    opts.optionsPresent |= NdbOperation::OperationOptions::OO_BATCH_SAFE_FLAG;
    if (unlikely(key_op->m_filter != nullptr)) {
      std::shared_ptr<FilterNode> &filter_root =
        *const_cast<std::shared_ptr<FilterNode>*>(key_op->m_filter);
      if (key_op->m_interpreted_code != nullptr) {
        delete key_op->m_interpreted_code;
        key_op->m_interpreted_code = nullptr;
      }
      ClearFilterColumns(filter_root);
      RS_Status filter_status = BindFilterColumns(filter_root,
                                                  key_op->m_tableDict);
      if (unlikely(filter_status.http_code != SUCCESS)) {
        return filter_status;
      }
      NdbInterpretedCode *code = new NdbInterpretedCode(*key_op->m_ndb_record);
      key_op->m_interpreted_code = code;
      NdbScanFilter scan_filter(code);
      filter_status = CompileFilterProgram(filter_root, scan_filter);
      if (unlikely(filter_status.http_code != SUCCESS)) {
        return filter_status;
      }
      opts.optionsPresent |= NdbOperation::OperationOptions::OO_INTERPRETED;
      opts.interpretedCode = code;
    }
    const NdbOperation *operation = trans->readTuple(
      key_op->m_ndb_record,
      (const char*)key_op->m_row,
      key_op->m_ndb_record,
      (char*)key_op->m_row,
      NdbOperation::LM_CommittedRead,
      key_op->m_bitmap_read_columns,
      &opts,
      sizeof(opts));
    if (unlikely(operation == nullptr)) {
      return RS_RONDB_SERVER_ERROR(trans->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_READ_OPERATION_FAILED)));
    }
    key_op->m_ndbOperation = operation;
    if (unlikely(key_op->m_blob_handles != nullptr)) {
      for (Uint32 colIdx = 0;
           colIdx < key_op->m_num_read_columns;
           colIdx++) {
        const NdbDictionary::Column *col =
          key_op->m_readColumns[colIdx];
        if (unlikely(col->getType() == NdbDictionary::Column::Blob ||
                     col->getType() == NdbDictionary::Column::Text)) {
          key_op->m_blob_handles[colIdx] =
            operation->getBlobHandle(col->getName());
          DEB_NDB_BE("Blob handle for %s in op %u in col: %u is %p",
            col->getName(),
            opIdx,
            colIdx,
            key_op->m_blob_handles[colIdx]);
          if (unlikely(key_op->m_blob_handles[colIdx] == nullptr)) {
            return RS_SERVER_ERROR(std::string(
              rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
          }
        } else {
          DEB_NDB_BE("No Blob handle for %s in op %u in col: %u",
            col->getName(), opIdx, colIdx);
          key_op->m_blob_handles[colIdx] = nullptr;
        }
      }
    }
    if (likely(!m_single_transaction)) {
      trans->executeAsynchPrepare(NdbTransaction::Commit,
                                  &operation_completed,
                                  (void*)key_op);
    } else {
      m_groups[identity_of(opIdx)].m_num_sent++;
    }
    m_num_sent_operations++;
  }
  return RS_OK;
}

RS_Status BatchKeyOperations::execute() {
  if (m_num_sent_operations > 0) {
    if (unlikely(m_single_transaction)) {
      for (Uint32 g = 0; g < m_num_groups; g++) {
        IdentityGroup *group = &m_groups[g];
        if (group->m_num_sent == 0) {
          continue;
        }
        group->m_num_sent = 0;
        if (unlikely(group->m_trans->execute(NdbTransaction::NoCommit) != 0)) {
          return RS_RONDB_SERVER_ERROR(group->m_trans->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
        }
      }
    } else {
      if (m_ndb_object->sendPollNdb(
          WAITFOR_RESPONSE_TIMEOUT, m_num_sent_operations) <
            (int)m_num_sent_operations) {
        return RS_RONDB_SERVER_ERROR(
          m_ndb_object->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
      }
    }
  }
  return RS_OK;
}

/**
 * Read the operations of a batch, one transaction each, keeping up to
 * MaxOperationsPerNdbExecute of them and MaxBytesPerNdbExecute of their
 * rows (estimated, see read_window.hpp) in flight: when half of those
 * have completed, the next ones are sent. The data nodes and the network then
 * stay busy, instead of idling while each round of reads completes before
 * the next one is sent. All on this thread and its Ndb object.
 *
 * An Ndb object has at most 1024 transactions, fewer than a batch can
 * have operations. So the batch is read in chunks of at most
 * kMaxOpenTransactions: once a chunk's reads have completed, each keeps
 * its outcome and the chunk's transactions are closed.
 */
RS_Status BatchKeyOperations::read_windowed() {
  /* Half of the 1024 transactions an Ndb object is initialised with
   * (RDRSRonDBConnection::MAX_PARALLEL_KEY_OPS), and no less than the
   * largest MaxOperationsPerNdbExecute. */
  static constexpr Uint32 kMaxOpenTransactions = 512;
  const Uint32 window = std::min<Uint32>(
    kMaxOpenTransactions,
    std::max<Uint32>(2, globalConfigs.internal.maxOperationsPerNdbExecute));
  const Uint64 budget = globalConfigs.internal.maxBytesPerNdbExecute;
  m_bytes_in_flight = 0;
  for (Uint32 chunk_first = 0; chunk_first < m_numOperations;
       chunk_first += kMaxOpenTransactions) {
    const Uint32 chunk_last =
      std::min(m_numOperations, chunk_first + kMaxOpenTransactions);
    /* Start the chunk's transactions before any read is in flight:
     * startTransaction() can wait for the data node (to seize a
     * transaction record), and the Ndb object must not wait synchronously
     * while asynchronous transactions are outstanding. */
    m_first_key = chunk_first;
    m_last_key = chunk_last;
    RS_Status status = setup_transactions();
    if (unlikely(status.http_code != SUCCESS)) return status;
    m_last_key = chunk_first;
    Uint32 in_flight = 0;
    /* An error while reads are in flight: let them complete before the
     * caller closes their transactions. Closing a transaction with an
     * outstanding asynchronous read frees its receivers while the data
     * nodes still send it rows: "Received TRANSID_AI with wrong magic
     * number", then a crash. Prepared but unsent reads (setup_read_
     * operations() failed part way) are sent and waited for too. A poll
     * that times out with nothing done gives up. */
    auto fail = [&](RS_Status error) {
      Uint32 outstanding = in_flight + m_num_sent_operations;
      while (outstanding > 0) {
        const int completed = m_ndb_object->sendPollNdb(
          WAITFOR_RESPONSE_TIMEOUT, (int)outstanding);
        if (completed <= 0) break;
        outstanding -= std::min<Uint32>(outstanding, (Uint32)completed);
      }
      m_num_sent_operations = 0;
      return error;
    };
    while (m_last_key < chunk_last || in_flight > 0) {
      if (m_last_key < chunk_last && in_flight <= window / 2 &&
          m_bytes_in_flight <= budget / 2) {
        m_first_key = m_last_key;
        m_last_key = take_reads(
          m_first_key,
          std::min(chunk_last, m_first_key + (window - in_flight)),
          budget, in_flight == 0);
        m_num_sent_operations = 0;
        status = setup_read_operations();
        if (unlikely(status.http_code != SUCCESS)) return fail(status);
        in_flight += m_num_sent_operations;
        m_num_sent_operations = 0;
        if (in_flight == 0) continue;  // only invalid operations so far
      }
      /* Wait until at most half the window is in flight, or for the rest
       * once the chunk is sent. sendPollNdb() first sends the prepared
       * operations. One poll can return fewer than asked for: it only
       * waits for transactions still in its sent list, not for those that
       * already completed but were not collected yet. So poll until the
       * target is reached; only a poll that times out with nothing done
       * is an error. */
      const Uint32 target = m_last_key < chunk_last
                              ? std::min(in_flight - 1, window / 2)
                              : 0;
      /* Also until at most half the bytes are in flight, while there are
       * reads left to send. */
      while (in_flight > target ||
             (in_flight > 0 && m_last_key < chunk_last &&
              m_bytes_in_flight > budget / 2)) {
        const int completed = m_ndb_object->sendPollNdb(
          WAITFOR_RESPONSE_TIMEOUT,
          (int)std::max<Uint32>(1, in_flight > target ? in_flight - target
                                                      : 1));
        if (unlikely(completed <= 0)) {
          return RS_RONDB_SERVER_ERROR(
            m_ndb_object->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
        }
        in_flight -= std::min<Uint32>(in_flight, (Uint32)completed);
      }
      /* While the reads still in flight arrive, write the responses of
       * those that completed, so that the caller can start on them. */
      if (m_progress != nullptr) {
        status = write_ready_responses(false);
        if (unlikely(status.http_code != SUCCESS)) return fail(status);
      }
    }
    /* Every read of the chunk has completed. Keep each outcome and close
     * the transactions, newest first (see close_transaction()). The rows
     * are in m_row, which the transaction does not own. A transaction
     * that failed without an error on its operation (an abort reported
     * for the transaction only) fails the read. */
    for (Uint32 i = chunk_last; i-- > chunk_first;) {
      KeyOperation *key_op = &m_key_ops[i];
      if (key_op->m_ndbTransaction == nullptr) continue;
      if (likely(key_op->m_ndbOperation != nullptr)) {
        key_op->m_op_error = key_op->m_ndbOperation->getNdbError();
      }
      if (unlikely(key_op->m_op_error.code == 0 &&
                   key_op->m_ndbTransaction->getNdbError().code != 0)) {
        key_op->m_op_error = key_op->m_ndbTransaction->getNdbError();
      }
      m_ndb_object->closeTransaction(key_op->m_ndbTransaction);
      key_op->m_ndbTransaction = nullptr;
      key_op->m_ndbOperation = nullptr;
    }
  }
  m_num_sent_operations = 0;
  return RS_OK;
}

RS_Status BatchKeyOperations::create_response(RS_BufferChain &chain) {
  RS_Status status = create_responses(chain, 0, m_numOperations);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  if (unlikely(!m_found && !m_isBatch)) {
    return RS_CLIENT_404_ERROR();
  }
  return RS_OK;
}

/* Write the responses of operations [first, last) into the chain, in
 * order: first is 0 or where the previous call stopped. */
RS_Status BatchKeyOperations::create_responses(RS_BufferChain &chain,
                                               Uint32 first, Uint32 last) {
  /* A retried attempt (DATA_OP_RETRY_HANDLER) rebuilds every response from
   * scratch: give back the buffers the previous attempt grew the chain by
   * and start again at the first one. */
  if (first == 0) {
    chain.reset_to_first_buffer();
  }
  Uint32 response_length = 0;
  for (Uint32 i = first; i < last; i++) {
    if (i > 0) {
      RS_Status status = chain.next_op_view(i);
      if (unlikely(status.http_code != SUCCESS)) {
        return status;  // 503: pool exhausted
      }
    }
    KeyOperation *key_op = &m_key_ops[i];
    /* Rule 5 (RONDB-1144): the start reserve is a computed bound. If a
     * response still overflows the room it was given and it did not start
     * at the beginning of its buffer, write it again from the beginning of
     * a fresh buffer. A response that overflows a whole buffer fails. */
    for (Uint32 attempt = 0;; attempt++) {
      PKRResponse *resp =
        new (&key_op->m_resp) PKRResponse(chain.view(i), &chain, i);
      RS_Status status = write_response(i, resp, m_found, response_length);
      if (likely(!resp->Overflowed())) {
        if (unlikely(status.http_code != SUCCESS)) {
          return status;
        }
        break;
      }
      require(!resp->Spilled());
      if (attempt > 0 || chain.starts_at_offset_zero(i)) {
        return status;
      }
      rsBufferArrayManager.note_resp_retry();
      /* addReadColumns moved the request's length; undo before the second
       * pass rebuilds the column names. */
      key_op->m_req.resetReadColumns();
      status = chain.restart_op_in_fresh_buffer(i);
      if (unlikely(status.http_code != SUCCESS)) {
        return status;  // 503: pool exhausted
      }
    }
  }
  return RS_OK;
}

bool rdrs_test_fail_batch_while_decoding() {
  static const bool on =
    std::getenv("RDRS_TEST_FAIL_BATCH_WHILE_DECODING") != nullptr;
  return on;
}

RS_Status BatchKeyOperations::write_ready_responses(bool all) {
  Uint32 ready = m_written;
  while (ready < m_numOperations &&
         (all || m_key_ops[ready].m_done ||
          m_key_ops[ready].m_req.IsInvalidOp())) {
    ready++;
  }
  if (ready == m_written) {
    return RS_OK;
  }
  RS_Status status = create_responses(*m_resp_chain, m_written, ready);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  m_written = ready;
  m_progress->ready(ready);
  if (unlikely(m_fail_while_decoding) && ready < m_numOperations) {
    const Uint32 pending = m_progress->pending();
    if (pending > 0) {
      m_fail_while_decoding = false;
      rdrs_logger::warn("RDRS_TEST_FAIL_BATCH_WHILE_DECODING: failing the "
                        "read at " +
                        std::to_string(ready) + "/" +
                        std::to_string(m_numOperations) +
                        " operations, " + std::to_string(pending) +
                        " entries still decoding");
      NdbError error;
      error.status = NdbError::TemporaryError;
      error.classification = NdbError::TimeoutExpired;
      error.code = 266;
      error.mysql_code = -1;
      error.message = "Injected by RDRS_TEST_FAIL_BATCH_WHILE_DECODING";
      return RS_RONDB_SERVER_ERROR(
        error, std::string(rdrsErrorMessage(ERROR_TRANSACTION_EXEC_FAILED)));
    }
  }
  return RS_OK;
}

RS_Status BatchKeyOperations::write_response(Uint32 i, PKRResponse *resp,
                                             bool &found,
                                             Uint32 &response_length) {
  KeyOperation *key_op = &m_key_ops[i];
  PKRRequest *req = &key_op->m_req;
  const NdbOperation *op = key_op->m_ndbOperation;
  RS_Status status = resp->SetOperationID(req->OperationId());
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  if (unlikely(req->IsInvalidOp())) {
    status = resp->SetStatus(req->GetError().http_code,
                             req->GetError().message);
    if (unlikely(status.http_code != SUCCESS)) {
      return status;
    }
    resp->Close(response_length);
    return RS_OK;
  }
  status = resp->SetNoOfColumns(key_op->m_num_read_columns);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  if (req->ReadColumnsCount() == 0) {
    DEB_NDB_BE("Build request when all columns requested");
    Uint32 numColumns = key_op->m_num_table_columns;
    if (unlikely(!req->addReadColumns(numColumns))) {
      return RS_SERVER_ERROR(std::string(
        rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
    }
    for (Uint32 k = 0; k < numColumns; k++) {
      const NdbDictionary::Column *read_col =
        key_op->m_tableDict->getColumn(k);
      if (unlikely(req->addReadColumnName(k,
                                 read_col->getName(),
                                 DEFAULT_DRT))) {
        return RS_SERVER_ERROR(std::string(
          rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
      }
    }
  }
  /* With one transaction per operation the transaction is closed once
   * its chunk of reads completed, and its outcome is kept in m_op_error.
   * A response written before that (as reads complete) takes the same
   * outcome from the open transaction: an abort reported on the
   * transaction only (a rate limited read, among others) fails the read. */
  NdbError op_error =
    op != nullptr ? op->getNdbError() : key_op->m_op_error;
  if (op != nullptr && !m_single_transaction && op_error.code == 0 &&
      key_op->m_ndbTransaction != nullptr &&
      key_op->m_ndbTransaction->getNdbError().code != 0) {
    op_error = key_op->m_ndbTransaction->getNdbError();
  }
  found = true;
  if (likely(op_error.classification == NdbError::NoError)) {
    /* A BLOB or TEXT value above MaxBlobTextValueBytes fails this
     * operation alone, before any of its columns is written. */
    RS_Status size_status = key_op->check_value_sizes();
    if (unlikely(size_status.http_code != SUCCESS)) {
      status = resp->SetStatus(size_status.http_code, size_status.message);
      if (unlikely(status.http_code != SUCCESS)) {
        return status;
      }
      resp->Close(response_length);
      return m_isBatch ? RS_OK : size_status;
    }
    status = resp->SetStatus(SUCCESS, "OK");
  } else if (op_error.classification == NdbError::NoDataFound) {
    found = false;
    status = resp->SetStatus(NOT_FOUND, "NOT Found");
  } else {
    //  immediately fail the entire batch
    resp->SetStatus(SERVER_ERROR, op_error.message);
    resp->Close(response_length);
    return RS_RONDB_SERVER_ERROR(
      op_error, std::string("SubOperation ") +
      std::string(req->OperationId()
                  ? req->OperationId()
                  : "(Unidentified Operation)") +
      std::string(" failed"));
  }
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  if (likely(found)) {
    // iterate over all columns
    RS_Status ret = key_op->append_op_recs(resp, req);
    if (unlikely(ret.http_code != SUCCESS)) {
      return ret;
    }
  }
  resp->Close(response_length);
  return RS_OK;
}

static inline bool is_spillable(const NdbDictionary::Column *col) {
  const NdbDictionary::Column::Type type = col->getType();
  return type == NdbDictionary::Column::Blob ||
         type == NdbDictionary::Column::Text;
}

RS_Status KeyOperation::check_value_sizes() const {
  const Uint32 limit = globalConfigs.internal.maxBlobTextValueBytes;
  if (limit == 0) {
    return RS_OK;
  }
  for (Uint32 colIdx = 0; colIdx < m_num_read_columns; colIdx++) {
    if (!is_spillable(m_readColumns[colIdx])) {
      continue;
    }
    /* NDB knows the length once the operation has executed. A NULL value,
     * or a handle that cannot report its length, is left to
     * write_col_to_resp, which writes the null or reports the error. */
    NdbBlob *blobHandle = m_blob_handles[colIdx];
    int isNull = 0;
    Uint64 length = 0;
    if (blobHandle->getNull(isNull) != 0 || isNull ||
        blobHandle->getLength(length) != 0) {
      continue;
    }
    if (length > limit) {
      const std::string msg =
        std::string("Column ") + m_readColumns[colIdx]->getName() +
        " holds " + std::to_string(length) +
        " bytes, more than MaxBlobTextValueBytes (" + std::to_string(limit) +
        ")";
      return __RS_ERROR(static_cast<HTTP_CODE>(413), -1, -1, -1, -1,
                        msg.c_str(), __LINE__, __MYFILENAME__);
    }
  }
  return RS_OK;
}

RS_Status KeyOperation::append_op_recs(PKRResponse *resp,
                                       PKRRequest *req) {
  /* Rule 4 (RONDB-1144): bounded values first so the whole fixed part
   * sits in the home buffer, then the blob and text values, which may
   * spill into continuation buffers. Column table entries keep request
   * order through SetSlot. */
  for (int pass = 0; pass < 2; pass++) {
    for (Uint32 colIdx = 0; colIdx < m_num_read_columns; colIdx++) {
      if (is_spillable(m_readColumns[colIdx]) != (pass == 1)) {
        continue;
      }
      resp->SetSlot(colIdx);
      RS_Status ret = write_col_to_resp(colIdx, resp, req);
      if (unlikely(ret.http_code != SUCCESS)) {
        DEB_NDB_BE("Failed with colIdx: %u, code: %u, message: %s",
          colIdx, ret.http_code, ret.message);
        return ret;
      }
    }
  }
  return RS_OK;
}

static inline void my_unpack_date(MYSQL_TIME *l_time, const void *d) {
  uchar b[4];
  memcpy(b, d, 3);
  b[3] = 0;
  uint w = (uint)uint3korr(b);
  l_time->day = (w & 31);
  w >>= 5;
  l_time->month = (w & 15);
  w >>= 4;
  l_time->year = w;
  l_time->time_type = MYSQL_TIMESTAMP_DATE;
}

RS_Status KeyOperation::write_col_to_resp(Uint32 colIdx,
                                          PKRResponse *response,
                                          PKRRequest *request) {
  const NdbDictionary::Column *col = m_readColumns[colIdx];
  const NdbRecord *ndb_record = m_ndb_record;
  const char *col_name = col->getName();
  Uint32 col_id = col->getColumnNo();
  Uint8 *row = m_row;
  // Only check null bits for columns that are actually nullable
  if (col->getNullable()) {
    Uint32 null_byte_offset;
    Uint32 null_bit_in_byte;
    bool null_value = NdbDictionary::getNullBitOffset(
      ndb_record, col_id, null_byte_offset, null_bit_in_byte);
    if (null_value) {
      Uint8 null_byte = row[null_byte_offset];
      Uint8 null_bit_value = (null_byte >> null_bit_in_byte) & 1;
      if (null_bit_value) {
        DEB_NDB_BE("Column %s is null", col_name);
        return response->SetColumnDataNull();
      }
    }
  }
  Uint32 offset;
  bool ret = NdbDictionary::getOffset(ndb_record, col_id, offset);
  require(ret);
  Uint8 *col_ptr = row + offset;
  DEB_NDB_BE("Column %s with col_id: %u is not null, offset: %u, type: %u",
             col_name, col_id, offset, col->getType());
  switch (col->getType()) {
  case NdbDictionary::Column::Undefined: {
    ///< 4 bytes + 0-3 fraction
    return RS_CLIENT_ERROR(std::string(
      rdrsErrorMessage(ERROR_UNDEFINED_DATA_TYPE)) + 
        std::string(" Column: ") + std::string(col_name));
  }
  case NdbDictionary::Column::Tinyint: {
    ///< 8 bit. 1 byte signed integer, can be used in array
    return response->Append_i8(*(Int8*)col_ptr);
  }
  case NdbDictionary::Column::Tinyunsigned: {
    ///< 8 bit. 1 byte unsigned integer, can be used in array
    return response->Append_iu8(*(Uint8*)col_ptr);
  }
  case NdbDictionary::Column::Smallint: {
    ///< 16 bit. 2 byte signed integer, can be used in array
    Int16 i16;
    memcpy(&i16, col_ptr, sizeof(Int16));
    return response->Append_i16(i16);
  }
  case NdbDictionary::Column::Smallunsigned: {
    Uint16 u16;
    memcpy(&u16, col_ptr, sizeof(Uint16));
    ///< 16 bit. 2 byte unsigned integer, can be used in array
    return response->Append_iu16(u16);
  }
  case NdbDictionary::Column::Mediumint: {
    ///< 24 bit. 3 byte signed integer, can be used in array
    return response->Append_i24(sint3korr(col_ptr));
  }
  case NdbDictionary::Column::Mediumunsigned: {
    ///< 24 bit. 3 byte unsigned integer, can be used in array
    return response->Append_iu24(uint3korr(col_ptr));
  }
  case NdbDictionary::Column::Int: {
    ///< 32 bit. 4 byte signed integer, can be used in array
    Int32 i32;
    memcpy(&i32, col_ptr, sizeof(Int32));
    return response->Append_i32(i32);
  }
  case NdbDictionary::Column::Unsigned: {
    ///< 32 bit. 4 byte unsigned integer, can be used in array
    Uint32 u32;
    memcpy(&u32, col_ptr, sizeof(Uint32));
    return response->Append_iu32(u32);
  }
  case NdbDictionary::Column::Bigint: {
    ///< 64 bit. 8 byte signed integer, can be used in array
    Int64 i64;
    memcpy(&i64, col_ptr, sizeof(Int64));
    return response->Append_i64(i64);
  }
  case NdbDictionary::Column::Bigunsigned: {
    ///< 64 Bit. 8 byte signed integer, can be used in array
    Uint64 u64;
    memcpy(&u64, col_ptr, sizeof(Uint64));
    return response->Append_iu64(u64);
  }
  case NdbDictionary::Column::Float: {
    ///< 32-bit float. 4 bytes float, can be used in array
    float f32;
    memcpy(&f32, col_ptr, sizeof(float));
    return response->Append_f32(f32);
  }
  case NdbDictionary::Column::Double: {
    ///< 64-bit float. 8 byte float, can be used in array
    double d64;
    memcpy(&d64, col_ptr, sizeof(double));
    return response->Append_d64(d64);
  }
  case NdbDictionary::Column::Olddecimal: {
    ///< MySQL < 5.0 signed decimal,  Precision, Scale
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
      std::string(" Column: ") + std::string(col_name) +
      " Type: " + std::to_string(col->getType()));
  }
  case NdbDictionary::Column::Olddecimalunsigned: {
    ///< MySQL < 5.0 signed decimal,  Precision, Scale
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) +
      std::string(" Column: ") + std::string(col_name) +
      " Type: " + std::to_string(col->getType()));
  }
  case NdbDictionary::Column::Decimal:
    ///< MySQL >= 5.0 signed decimal,  Precision, Scale
    [[fallthrough]];
  case NdbDictionary::Column::Decimalunsigned: {
    return response->Append_decimal(col_ptr,
                                    col->getSizeInBytesForRecord(),
                                    col->getPrecision(),
                                    col->getScale());
  }
  case NdbDictionary::Column::Char:
    ///< Len. A fixed array of 1-byte chars
    [[fallthrough]];
  case NdbDictionary::Column::Varchar:
    ///< Length bytes: 1, Max: 255
    [[fallthrough]];
  case NdbDictionary::Column::Longvarchar: {
    ///< Length bytes: 2, little-endian
    const char *dataStart = nullptr;
    const NdbDictionary::Column::ArrayType arrayType =
      col->getArrayType();
    Uint32 attrBytes = col->getLength();
    switch (arrayType) {
    case NdbDictionary::Column::ArrayTypeFixed:
      /**
       *  No prefix length is stored in aRef. Data starts from aRef's first byte
       *  data might be padded with blank or null bytes to fill the whole column
       */
      dataStart = (const char*)col_ptr;
      break;
    case NdbDictionary::Column::ArrayTypeShortVar:
      /**
       * First byte of aRef has the length of data stored
       *  Data starts from second byte of aRef
       */
      dataStart = (const char*)(col_ptr + 1);
      attrBytes = static_cast<Uint8>(col_ptr[0]);
      break;
    case NdbDictionary::Column::ArrayTypeMediumVar:
      /**
       * First two bytes of aRef has the length of data stored
       * Data starts from third byte of aRef
       */
      dataStart = (const char*)(col_ptr + 2);
      attrBytes = static_cast<Uint8>(col_ptr[1]) * 256 +
                  static_cast<Uint8>(col_ptr[0]);
      break;
    default:
      return RS_CLIENT_ERROR(std::string(
        rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
    }
    return response->Append_char(dataStart,
                                 attrBytes,
                                 col->getCharset(),
                                 col->getType() == NdbDictionary::Column::Char);
  }
  case NdbDictionary::Column::Binary:
    [[fallthrough]];
  case NdbDictionary::Column::Varbinary:
    ///< Length bytes: 1, Max: 255
    [[fallthrough]];
  case NdbDictionary::Column::Longvarbinary: {
    ///< Length bytes: 2, little-endian
    const char *dataStart = nullptr;
    const NdbDictionary::Column::ArrayType arrayType =
      col->getArrayType();
    Uint32 attrBytes = col->getLength();
    switch (arrayType) {
    case NdbDictionary::Column::ArrayTypeFixed:
      /**
       *  No prefix length is stored in aRef. Data starts from aRef's first byte
       *  data might be padded with blank or null bytes to fill the whole column
       */
      dataStart = (const char*)col_ptr;
      break;
    case NdbDictionary::Column::ArrayTypeShortVar:
      /**
       * First byte of aRef has the length of data stored
       *  Data starts from second byte of aRef
       */
      dataStart = (const char*)(col_ptr + 1);
      attrBytes = static_cast<Uint8>(col_ptr[0]);
      break;
    case NdbDictionary::Column::ArrayTypeMediumVar:
      /**
       * First two bytes of aRef has the length of data stored
       * Data starts from third byte of aRef
       */
      dataStart = (const char*)(col_ptr + 2);
      attrBytes = static_cast<Uint8>(col_ptr[1]) * 256 +
                  static_cast<Uint8>(col_ptr[0]);
      break;
    default:
      return RS_CLIENT_ERROR(std::string(
        rdrsErrorMessage(ERROR_UNABLE_TO_READ_DATA)));
    }
    if (unlikely(attrBytes > MAX_ROW_BYTES)) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_TOO_LARGE_ROWS)) +
        std::string(" DB: ") + std::string(request->DB()) +
        " Table: " + std::string(request->Table()));
    }
    DEB_NDB_BE("dataStart: %p, len: %u", dataStart, attrBytes);
    return response->Append_bin(dataStart, attrBytes, RDRS_BINARY_DATATYPE);
  }
  case NdbDictionary::Column::Datetime: {
    ///< Precision down to 1 sec (sizeof(Datetime) == 8 bytes )
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
      std::string(" Column: ") + std::string(col_name) +
      " Type: " + std::to_string(col->getType()));
  }
  case NdbDictionary::Column::Date: {
    ///< Precision down to 1 day(sizeof(Date) == 4 bytes )
    MYSQL_TIME lTime;
    my_unpack_date(&lTime, (char*)col_ptr);
    char to[MAX_DATE_STRING_REP_LENGTH];
    int len = my_date_to_str(lTime, to);
    return response->SetColumnData(to, RDRS_DATETIME_DATATYPE, len);
  }
  case NdbDictionary::Column::Blob: {
    ///< Binary large object (see NdbBlob)
    /// Treat it as binary data
    require(m_blob_handles[colIdx] != nullptr);
    NdbBlob *blobHandle = m_blob_handles[colIdx];
    Uint64 length = 0;
    int isNull = 0;
    if (unlikely(blobHandle->getNull(isNull) != 0)) {
      return RS_RONDB_SERVER_ERROR(
        blobHandle->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
          std::string(" Failed to check NULL of ") +
          std::string(" Column: ") + std::string(col_name) +
          " Type: " + std::to_string(col->getType()));
    }
    if (isNull) {
      if (unlikely(blobHandle->getLength(length) != 0)) {
        return RS_RONDB_SERVER_ERROR(
          blobHandle->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) +
          std::string(" NULL column has size != 0 ") +
          std::string(" Column: ") + std::string(col_name) +
          " Type: " + std::to_string(col->getType()));
      }
      return response->SetColumnDataNull();
    }
    if (blobHandle->getLength(length) == -1) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
        std::string(" Reading column length failed.") +
          std::string(" Column: ") + std::string(col_name) +
          " Type: " + std::to_string(col->getType()));
    }
    DEB_NDB_BE("Read col_name: %s, BLOB of length: %llu", col_name, length);
    /* RONDB-1144: the raw bytes go into the response in 32 KiB chunks and
     * continue into the next buffer of the chain when the current one is
     * full; base64 happens later in the JSON stage. The column entry holds
     * the total length and the offset of the first byte. */
    if (unlikely(length > 0xFFFFFFFFULL - response->CurrentVirtualOffset())) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_TOO_LARGE_ROWS)) +
        std::string(" Column: ") + std::string(col_name));
    }
    RS_Status raw_status = response->BeginRawColumn(RDRS_BINARY_DATATYPE);
    if (unlikely(raw_status.http_code != SUCCESS)) {
      return raw_status;
    }
    Uint64 chunk = 0;
    Uint64 total_read = 0;
    char buffer[BLOB_MAX_FETCH_SIZE];

    for (chunk = 0; chunk < (length / (BLOB_MAX_FETCH_SIZE)) + 1; chunk++) {
      Uint64 pos = chunk * BLOB_MAX_FETCH_SIZE;
      // NOTE this is bytes to read and also bytes read.
      Uint32 bytes = BLOB_MAX_FETCH_SIZE;
      if (pos + bytes > length) {
        bytes = length - pos;
      }
      if (bytes != 0) {
        if (unlikely(-1 == blobHandle->setPos(pos))) {
          return RS_RONDB_SERVER_ERROR(
            blobHandle->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
            std::string(" Failed to set read position.") +
            std::string(" Column: ") + std::string(col_name) +
            " Type: " + std::to_string(col->getType()));
        }
        if (blobHandle->readData(buffer,
                                 bytes /*to read, also bytes read*/) == -1) {
          return RS_RONDB_SERVER_ERROR(
            blobHandle->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
            std::string(" Read data failed .") +
            std::string(" Column: ") + std::string(col_name) +
            " Type: " + std::to_string(col->getType()) +
            " Position: " + std::to_string(pos));
        }
        if (bytes > 0) {
          total_read += bytes;
          raw_status = response->AppendRawWithSpill(buffer, bytes);
          if (unlikely(raw_status.http_code != SUCCESS)) {
            return raw_status;
          }
        }
      }
    }
    if (total_read != length) {
      return RS_RONDB_SERVER_ERROR(
        blobHandle->getNdbError(),
        std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
        std::string(" Not all of the data was read.") +
        std::string(" Column: ") + std::string(col_name) +
        " Expected to read: " + std::to_string(length) +
        " bytes. Read: " + std::to_string(total_read));
    }
    response->SetBlobLen(colIdx, static_cast<Uint32>(total_read));
    DEB_NDB_BE("Written a blob of total len: %u",
      (Uint32)total_read);
    return RS_OK;
  }
  case NdbDictionary::Column::Text: {
    ///< Text blob
    require(m_blob_handles[colIdx] != nullptr);
    NdbBlob *blobHandle = m_blob_handles[colIdx];
    Uint64 length = 0;
    int isNull = 0;
    if (unlikely(blobHandle->getNull(isNull) != 0)) {
      return RS_RONDB_SERVER_ERROR(
        blobHandle->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
          std::string(" Failed to check NULL of ") +
          std::string(" Column: ") + std::string(col_name) +
          " Type: " + std::to_string(col->getType()));
    }
    if (isNull) {
      if (unlikely(blobHandle->getLength(length) != 0)) {
        return RS_RONDB_SERVER_ERROR(
          blobHandle->getNdbError(),
          std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
          std::string(" NULL column has size != 0 ") +
          std::string(" Column: ") + std::string(col_name) +
          " Type: " + std::to_string(col->getType()));
      }
      return response->SetColumnDataNull();
    }
    if (blobHandle->getLength(length) == -1) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
        std::string(" Reading column length failed.") +
        std::string(" Column: ") + std::string(col_name) +
        " Type: " + std::to_string(col->getType()));
    }
    DEB_NDB_BE("Read col_name: %s, TEXT of length: %llu", col_name, length);
    /* RONDB-1144: a TEXT value is converted to utf8mb4 and JSON-escaped
     * before it is stored, and both steps need the whole value, so the raw
     * bytes are read into a staging buffer first. It cannot be the
     * response buffer any more (the value may be larger than what is left
     * there and spill), and it is local to this branch rather than in the
     * request's arena so its bytes are freed as soon as the escaped copy
     * has been written, not at the end of the request. The escaped result
     * goes in like a blob, through AppendRawWithSpill, continuing into the
     * next buffer of the chain when needed. */
    if (unlikely(length > 0xFFFFFFFFULL - 1)) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_TOO_LARGE_ROWS)) +
        std::string(" Column: ") + std::string(col_name));
    }
    /* The escaped value is at least length / mbminlen bytes and all of it
     * goes into the response pool. A value the pool can never hold is
     * refused here, as a blob of that size would be, before the staging
     * and conversion buffers (several times its size) are allocated. */
    RS_Status pool_status = RS_BufferChain::check_pool_can_hold(
      length / col->getCharset()->mbminlen);
    if (unlikely(pool_status.http_code != SUCCESS)) {
      return pool_status;
    }
    std::unique_ptr<char[]> staging_buffer(
      new (std::nothrow) char[static_cast<size_t>(length)]);
    char *staging = staging_buffer.get();
    if (unlikely(staging == nullptr)) {
      return RS_SERVER_ERROR(std::string(
        rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
    }
    char *tmpBuffer = staging;
    Uint64 chunk = 0;
    Uint64 total_read = 0;
    for (chunk = 0; chunk < (length / (BLOB_MAX_FETCH_SIZE)) + 1; chunk++) {
      Uint64 pos   = chunk * BLOB_MAX_FETCH_SIZE;
      // NOTE this is bytes to read and also bytes read.
      Uint32 bytes = BLOB_MAX_FETCH_SIZE;
      if (pos + bytes > length) {
        bytes = length - pos;
      }
      if (bytes != 0) {
        if (-1 == blobHandle->setPos(pos)) {
          return RS_RONDB_SERVER_ERROR(
            blobHandle->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
            std::string(" Failed to set read position.") +
            std::string(" Column: ") + std::string(col_name) +
            " Type: " + std::to_string(col->getType()));
        }
        if (blobHandle->readData(tmpBuffer,
                                 bytes /*to read, also bytes read*/) == -1) {
          return RS_RONDB_SERVER_ERROR(
            blobHandle->getNdbError(),
            std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
            std::string(" Read data failed .") +
            std::string(" Column: ") + std::string(col_name) +
            " Type: " + std::to_string(col->getType()) +
            " Position: " + std::to_string(pos));
        }
        if (bytes > 0) {
          tmpBuffer += bytes;  // move the pointer forward
          total_read += bytes;
        }
      }
    }
    if (unlikely(total_read != length)) {
      return RS_RONDB_SERVER_ERROR(
        blobHandle->getNdbError(),
        std::string(rdrsErrorMessage(ERROR_COLUMN_READ_FAILED)) + 
        std::string(" Not all of the data was read.") +
        std::string(" Column: ") + std::string(col_name) +
        " Expected to read: " + std::to_string(length) +
        " bytes. Read: " + std::to_string(total_read));
    }
    std::string escaped;
    RS_Status text_status = response->FormatChar(staging,
                                                 static_cast<Uint32>(length),
                                                 col->getCharset(),
                                                 escaped);
    if (unlikely(text_status.http_code != SUCCESS)) {
      return text_status;
    }
    /* Escaping can grow the value up to MAX_TEXT_EXPANSION times, so the
     * raw-length check above does not bound the escaped size. */
    if (unlikely(escaped.size() >
                 0xFFFFFFFFULL - response->CurrentVirtualOffset())) {
      return RS_SERVER_ERROR(
        std::string(rdrsErrorMessage(ERROR_TOO_LARGE_ROWS)) +
        std::string(" Column: ") + std::string(col_name));
    }
    text_status = response->BeginRawColumn(RDRS_STRING_DATATYPE);
    if (unlikely(text_status.http_code != SUCCESS)) {
      return text_status;
    }
    text_status = response->AppendRawWithSpill(
      escaped.data(), static_cast<Uint32>(escaped.size()));
    if (unlikely(text_status.http_code != SUCCESS)) {
      return text_status;
    }
    response->SetBlobLen(colIdx, static_cast<Uint32>(escaped.size()));
    return RS_OK;
  }
  case NdbDictionary::Column::Bit: {
    Uint32 len = col->getLength();
    Uint32 words = len / 8;
    Uint32 bits_used_in_last_word = len % 8;
    Uint32 last_mask = 0xFF;
    if (bits_used_in_last_word != 0) {
      words += 1;
      last_mask = ((1 << bits_used_in_last_word) - 1);
    }
    require(words <= BIT_MAX_SIZE_IN_BYTES);
    // change endieness
    col_ptr[words - 1] &= last_mask;
    int i = 0;
    char reversed[BIT_MAX_SIZE_IN_BYTES];
    for (int j = words - 1; j >= 0; j--) {
      reversed[i++] = (char)col_ptr[j];
    }
    DEB_NDB_BE("BIT:col_name: %s, col_ptr[words - 1] = %x, outlen: %u",
               col_name,
               col_ptr[words - 1],
               Uint32(words));
    return response->Append_bin(reversed, words, RDRS_BIT_DATATYPE);
  }
  case NdbDictionary::Column::Time: {
    ///< Time without date
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
      std::string(" Column: ") + std::string(col_name) +
      " Type: " + std::to_string(col->getType()));
  }
  case NdbDictionary::Column::Year: {
    ///< Year 1901-2155 (1 byte)
    Int32 year = (uint)(1900 + col_ptr[0]);
    return response->Append_i32(year);
  }
  case NdbDictionary::Column::Timestamp: {
    ///< Unix time
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
      std::string(" Column: ") +
      std::string(col_name) +
      " Type: " + std::to_string(col->getType()));
  }
  ///**
  // * Time types in MySQL 5.6 add microsecond fraction.
  // * One should use setPrecision(x) to set number of fractional
  // * digits (x = 0-6, default 0).  Data formats are as in MySQL
  // * and must use correct byte length.  NDB does not check data
  // * itself since any values can be compared as binary strings.
  // */
  case NdbDictionary::Column::Time2: {
    ///< 3 bytes + 0-3 fraction
    return response->Append_time2((const unsigned char *)col_ptr,
                                  col->getPrecision());
  }
  case NdbDictionary::Column::Datetime2: {
    ///< 5 bytes plus 0-3 fraction
    return response->Append_datetime2((const unsigned char *)col_ptr,
                                      col->getPrecision());
  }
  case NdbDictionary::Column::Timestamp2: {
    ///< 4 bytes + 0-3 fraction
    char to[MAX_DATE_STRING_REP_LENGTH];
    int len = timestamp2_to_str((const unsigned char *)col_ptr,
                                col->getPrecision(), to);
    return response->SetColumnData(to, RDRS_DATETIME_DATATYPE, len);
  }
  }
  return RS_SERVER_ERROR(
    std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUG)) + 
    std::string(" Column: ") + std::string(col_name) +
    " Type: " + std::to_string(col->getType()));
}

void BatchKeyOperations::close_transaction() {
  if (unlikely(m_single_transaction)) {
    for (Uint32 g = 0; g < m_num_groups; g++) {
      if (m_groups[g].m_trans != nullptr) {
        m_ndb_object->closeTransaction(m_groups[g].m_trans);
      }
    }
  } else {
    /* Newest first: Ndb keeps its open transactions in a list with the
     * newest at the head, and closeTransaction() searches that list from
     * the head. Closing in start order made closing a batch O(n^2). */
    for (Uint32 i = m_numOperations; i-- > 0;) {
      if (m_key_ops[i].m_ndbTransaction != nullptr) {
        m_ndb_object->closeTransaction(m_key_ops[i].m_ndbTransaction);
      }
    }
  }
}

RS_Status BatchKeyOperations::perform_operation(
  ArenaMalloc *amalloc,
  Uint32 numOperations,
  bool is_batch,
  RS_Buffer *reqBuffer,
  RS_BufferChain &resp_chain,
  Ndb *ndb_object,
  const RS_RateLimitIdentities *identities,
  const void *op_filters,
  RS_BatchProgress *progress,
  RS_RowSizeHint *const *op_hints) {

  m_progress = progress;
  m_op_hints = op_hints;
  m_resp_chain = &resp_chain;
  m_written = 0;
  m_found = true;
  if (progress != nullptr) {
    progress->restart();
  }
  m_identities = identities;
  m_op_filters =
    static_cast<const std::shared_ptr<FilterNode>*>(op_filters);
  DEB_NDB_BE("init_batch_operations");
  RS_Status status = init_batch_operations(
    amalloc,
    numOperations,
    is_batch,
    reqBuffer,
    ndb_object);
  if (unlikely(status.http_code != SUCCESS)) {
    handle_ndb_error(status);
    return status;
  }
  DEB_NDB_BE("setup_primary_keys");
  status = setup_primary_keys();
  if (unlikely(status.http_code != SUCCESS)) {
    handle_ndb_error(status);
    return status;
  }
  m_first_key = 0;
  m_last_key = 0;
  if (likely(!m_single_transaction)) {
    DEB_NDB_BE("read_windowed");
    status = read_windowed();
    if (unlikely(status.http_code != SUCCESS)) {
      handle_ndb_error(status);
      return status;
    }
  }
  Uint32 last_key = 0;
  static const Uint32 min_keys_for_last_loop = 50;
  /* One transaction for the whole batch: execute it in rounds. */
  while (m_single_transaction && m_last_key < m_numOperations) {
    /**
     * Handle loop of operations.
     * 1. Use MaxOperationsPerNdbExecute as a suggested maximum batch size
     *    although not
     *    a hard limit. Preferrably this should be e.g. 128 and is configurable
     * 2. We are allowed to add up to 50 operations to this batch size for the
     *    last loop. The reason for this is to avoid a weird situation where we
     *    have MaxOperationsPerNdbExecute and need to send 129 operations. In this case it is
     *    preferrable to run all operations in one loop to avoid that the second
     *    loop only runs one operation. We set the minimum operations to handle
     *    in one loop to 50 as a hard coded constant here.
     * 3. NDB API can handle at most 1024 transactions in parallel and this is
     *    already way too much, we will set the maximum MaxOperationsPerNdbExecute to e.g.
     *    512 to avoid even coming close to this. Experiments have shown that
     *    optimal batch size is around 100 operations. Thus we set the default
     *    to 128.
     */
    Uint32 numOps = m_numOperations;
    Uint32 start = m_first_key;
    Uint32 max_keys = globalConfigs.internal.maxOperationsPerNdbExecute;
    Uint32 keys_this_loop = std::min(max_keys, (numOps - start));
    last_key += keys_this_loop;
    Uint32 remaining_keys = numOps - last_key;
    if (last_key < numOps &&
        remaining_keys < min_keys_for_last_loop) {
      last_key += remaining_keys;
    }
    /* No more of the rows than MaxBytesPerNdbExecute in one round. */
    m_bytes_in_flight = 0;
    last_key = take_reads(start, last_key,
                          globalConfigs.internal.maxBytesPerNdbExecute,
                          true);
    m_last_key = last_key;

    DEB_NDB_BE("setup_transactions");
    status = setup_transactions();
    if (unlikely(status.http_code != SUCCESS)) {
      handle_ndb_error(status);
      return status;
    }
    DEB_NDB_BE("setup_read_operations");
    status = setup_read_operations();
    if (unlikely(status.http_code != SUCCESS)) {
      handle_ndb_error(status);
      return status;
    }
    DEB_NDB_BE("execute");
    status = execute();
    if (unlikely(status.http_code != SUCCESS)) {
      handle_ndb_error(status);
      return status;
    }
    for (Uint32 i = m_first_key; i < m_last_key; i++) {
      if (likely(!m_key_ops[i].m_req.IsInvalidOp())) {
        read_completed(&m_key_ops[i]);
      }
    }
    m_first_key = m_last_key;
    m_num_sent_operations = 0;
  }
  DEB_NDB_BE("create_response");
  if (m_progress != nullptr) {
    status = write_ready_responses(true);
    if (likely(status.http_code == SUCCESS) &&
        unlikely(!m_found && !m_isBatch)) {
      status = RS_CLIENT_404_ERROR();
    }
  } else {
    status = create_response(resp_chain);
  }
  if (unlikely(status.http_code != SUCCESS)) {
    handle_ndb_error(status);
    return status;
  }
  DEB_NDB_BE("close_transaction");
  close_transaction();

  m_isSuccess = true;

  return RS_OK;
}

RS_Status BatchKeyOperations::handle_ndb_error(RS_Status status) {
  /*
   * Close the transactions BEFORE unloading any schema. Closing a
   * transaction with outstanding async operations polls the transporter
   * (waiting for TC_RELEASE confirms), and late TRANSID_AI row signals for
   * this batch are delivered and unpacked during that poll. The unpack
   * dereferences the NdbRecord owned by the cached NdbTableImpl, so the
   * dictionary objects must still be alive at that point - unloading first
   * frees them and the receive path asserts in NdbReceiver::unpackNdbRecord
   * (or reads freed memory in release builds).
   */
  close_transaction();

  // schema errors
  if (UnloadSchema(status)) {
    // no idea which sub-operation threw the error
    // unload all tables used in this operation
    std::list<std::tuple<std::string, std::string>> tables;
    std::unordered_map<std::string, bool> tablesMap;
    for (Uint32 i = 0; i < m_numOperations; i++) {
      PKRRequest *req = &m_key_ops[i].m_req;
      const char *db = req->DB();
      const char *table = req->Table();
      std::string key(std::string(db) + "|" + std::string(table));
      if (tablesMap.count(key) == 0) {
        tables.push_back(std::make_tuple(std::string(db),
                         std::string(table)));
        tablesMap[key] = true;
      }
    }
    HandleSchemaErrors(m_ndb_object, status, tables);
  }
  return RS_OK;
}
