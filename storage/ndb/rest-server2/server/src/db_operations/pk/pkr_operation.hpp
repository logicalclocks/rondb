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
 
#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PKR_OPERATION_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PKR_OPERATION_HPP_

#include "src/batch_progress.hpp"
#include "src/read_window.hpp"
#include "pkr_request.hpp"
#include "pkr_response.hpp"
#include "common.hpp"
#include "src/rdrs_dal.h"

#include <memory>
#include <stdint.h>
#include <string>
#include <unordered_map>
#include <vector>
#include <NdbApi.hpp>
#include <ArenaMalloc.hpp>

struct RS_BufferChain;

class FilterNode;
class BatchKeyOperations;

/* How to size the row a read returned (the read window's byte cap,
 * read_window.hpp) by looking only at its bytes: what the row returns
 * whatever its values, and the columns whose size depends on them. */
struct RowSizeColumn {
  Uint32 offset;     // of the value in the row
  Uint32 max_bytes;  // the value when it has no length prefix
  Uint32 null_byte;  // its NULL flag, when null_mask != 0
  Uint8 null_mask;
  Uint8 len_bytes;   // 1 or 2: its length prefix; 0: max_bytes
};
struct RowSizeLayout {
  Uint32 fixed_bytes;
  Uint32 declared_bytes;
  Uint32 num_columns;
  const RowSizeColumn *columns;
};

struct KeyOperation {
  Uint32 m_num_pk_columns;
  Uint32 m_num_read_columns;
  Uint32 m_num_table_columns;
  Uint8 *m_bitmap_read_columns;
  Uint8 *m_row;
  NdbTransaction *m_ndbTransaction;
  const NdbOperation *m_ndbOperation;
  /* Its transaction completed (one transaction per operation). */
  bool m_done;
  /* Outcome of the read once its transaction is closed early
   * (one transaction per operation); m_ndbOperation is then nullptr. */
  NdbError m_op_error;
  /* The read window's byte cap (read_window.hpp): the declared maximum
   * of the columns this read returns, how to size its row once read,
   * what it is charged while in flight,
   * the learned row size it is charged from and learns into (nullptr:
   * charged the declared size), and the batch whose bytes in flight it
   * counts in. */
  Uint32 m_declared_bytes;
  const RowSizeLayout *m_row_size;
  Uint32 m_charge;
  RS_RowSizeHint *m_hint;
  BatchKeyOperations *m_owner;
  const NdbDictionary::Table *m_tableDict;
  const NdbDictionary::Column **m_pkColumns;
  const NdbDictionary::Column **m_readColumns;
  NdbBlob **m_blob_handles;
  const NdbRecord *m_ndb_record;
  const std::shared_ptr<FilterNode> *m_filter;
  NdbInterpretedCode *m_interpreted_code;
  PKRRequest m_req;
  PKRResponse m_resp;
  RS_Status check_value_sizes() const;
  RS_Status append_op_recs(PKRResponse *resp, PKRRequest *req);
  RS_Status write_col_to_resp(Uint32 colIdx,
                              PKRResponse *resp,
                              PKRRequest *req);
};

class BatchKeyOperations {
 private:
  Uint32 m_numOperations;
  Ndb *m_ndb_object;
  bool m_isBatch;
  bool m_single_transaction;
  struct KeyOperation *m_key_ops;
  Uint32 m_num_sent_operations;
  Uint32 m_first_key;
  Uint32 m_last_key;
  bool m_isSuccess;
  /* RONDB-1158: the identities the operations bill to; num 0 = untagged.
   * In single-transaction mode the operations of one identity share a
   * transaction, m_groups[identity], across the loops of the batch.
   * Otherwise the first transaction of an identity looks its user id up
   * by name and the identity's later transactions reuse that id: each
   * lookup takes the user id cache's process-wide mutex. */
  const RS_RateLimitIdentities *m_identities;
  struct IdentityGroup {
    NdbTransaction *m_trans;
    Uint32 m_num_sent;
    bool m_user_id_known;
    Uint32 m_user_id;
    Uint32 m_user_id_version;
  };
  IdentityGroup *m_groups;
  Uint32 m_num_groups;
  Uint32 identity_of(Uint32 opIdx) const {
    return m_identities->op_identity == nullptr
      ? 0 : m_identities->op_identity[opIdx];
  }
  const std::shared_ptr<FilterNode> *m_op_filters;
  /* Told as responses are written; nullptr writes them all at the end. */
  RS_BatchProgress *m_progress;
  RS_BufferChain *m_resp_chain;
  /* Operations [0, m_written) have their response written. */
  Uint32 m_written;
  bool m_found;
  /* rdrs_test_fail_batch_while_decoding() (batch_progress.hpp): fail
   * this attempt once entries handed to m_progress are still pending. */
  bool m_fail_while_decoding = false;
  /* The read window's byte cap (read_window.hpp). Per-operation learned
   * row sizes from the caller (a feature group's, nullptr entries
   * allowed), or nullptr. Without one an operation learns into a hint of
   * its set of read columns kept for this batch only. */
  RS_RowSizeHint *const *m_op_hints = nullptr;
  static constexpr Uint32 kColumnSetHints = 8;
  RS_RowSizeHint m_column_set_hints[kColumnSetHints];
  /* Sum of m_charge over the reads in flight. */
  Uint64 m_bytes_in_flight = 0;
  /* The end of the reads from `first` (at most to `limit`) that fit the
   * byte cap, each charged; at least one valid read when `must_send`. */
  Uint32 take_reads(Uint32 first, Uint32 limit, Uint64 budget,
                    bool must_send);

 public:
   BatchKeyOperations();
   ~BatchKeyOperations();
   /* Test-only fault injection, set on the first attempt of a batch read:
    * see rdrs_test_fail_batch_while_decoding() in batch_progress.hpp. */
   void fail_while_decoding() { m_fail_while_decoding = true; }
   RS_Status perform_operation(ArenaMalloc*,
                               Uint32 numOps,
                               bool is_batch,
                               RS_Buffer *reqBuffer,
                               RS_BufferChain &resp_chain,
                               Ndb *ndb_object,
                               const RS_RateLimitIdentities *identities,
                               const void *op_filters = nullptr,
                               RS_BatchProgress *progress = nullptr,
                               RS_RowSizeHint *const *op_hints = nullptr);
   RS_Status init_batch_operations(ArenaMalloc*,
                                   Uint32,
                                   bool is_batch,
                                   RS_Buffer *reqBuffer,
                                   Ndb *ndb_object);
   RS_Status set_transaction_user_id(NdbTransaction *transaction,
                                     Uint32 opIdx);
   RS_Status setup_primary_keys();
   RS_Status setup_transactions();
   RS_Status setup_read_operations();
   RS_Status execute();
   RS_Status read_windowed();
   /* A read's transaction completed (operation_completed): release its
    * charge and learn its row size. */
   void read_completed(KeyOperation *key_op);
   /* The bytes of the row a completed read returned, counted as
    * m_declared_bytes counts its maximum. */
   static Uint32 actual_bytes(const KeyOperation *key_op);
   static Uint32 declared_bytes(const KeyOperation *key_op);
   /* RONDB-1144: responses are written into the chain's buffers; a
    * response that overflows a shared buffer is rewritten in a fresh one. */
   RS_Status create_response(RS_BufferChain &resp_chain);
   RS_Status create_responses(RS_BufferChain &resp_chain, Uint32 first,
                              Uint32 last);
   /* Write the responses of the operations whose reads completed, in
    * order (all of them when `all`), and tell m_progress. */
   RS_Status write_ready_responses(bool all);
   RS_Status write_response(Uint32 index, PKRResponse *resp, bool &found,
                            Uint32 &response_length);
   RS_Status append_op_recs(Uint32);
   void close_transaction();
   RS_Status abort_request();
   RS_Status handle_ndb_error(RS_Status);
};
#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PKR_OPERATION_HPP_
