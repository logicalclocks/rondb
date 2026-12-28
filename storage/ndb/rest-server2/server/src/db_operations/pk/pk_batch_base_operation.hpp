/*
 * Copyright (C) 2023, 2026 Hopsworks AB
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

#ifndef STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PK_BATCH_BASE_OPERATION_HPP_
#define STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PK_BATCH_BASE_OPERATION_HPP_

#include "pk_base_operation.hpp"
#include "src/rdrs_dal.h"

struct RS_BufferChain;

#include <NdbApi.hpp>
#include <ArenaMalloc.hpp>

/**
 * Base class for batch operations (read and delete).
 * Contains common member variables and shared method implementations.
 */
class BaseBatchOperations {
 protected:
  Uint32 m_numOperations;
  Ndb *m_ndb_object;
  RS_Buffer *m_reqBuffer;
  bool m_isBatch;
  bool m_single_transaction;
  bool m_user_rate_limits;
  Uint32 m_num_sent_operations;
  /* The operations of the current round, as indexes in the batch. */
  Uint32 *m_round_ops;
  Uint32 m_num_round_ops;
  /* The first operation of the batch that no round has run yet. */
  Uint32 m_next_op;
  bool m_isSuccess;
  bool m_rerun_repeats_work = false;

  // Virtual methods that derived classes must implement
  virtual BaseKeyOperation* get_key_op(Uint32 i) = 0;
  virtual RS_Status allocate_key_ops(ArenaMalloc*, Uint32) = 0;
  // Looks up the columns that only writes or deletes have, for the
  // operations from first up to, not including, last
  virtual RS_Status setup_columns(ArenaMalloc*, Uint32 first, Uint32 last) = 0;
  // Defines the NDB operations of the current round on their transactions.
  // One without a transaction is skipped, unless there is a single one.
  virtual RS_Status setup_operations(ArenaMalloc*) = 0;
  virtual bool supports_blobs() const { return false; }
  virtual bool supports_read_all_columns() const { return false; }
  virtual NdbTransaction::ExecType get_single_transaction_exec_type() const {
    return NdbTransaction::Commit;  // Default for delete operations
  }

  // Shared implementations
  RS_Status init_batch_operations(ArenaMalloc *amalloc,
                                  Uint32 numOps,
                                  bool is_batch,
                                  RS_Buffer *reqBuffer,
                                  Ndb *ndb_object,
                                  bool use_single_transaction);

  RS_Status init_operations(ArenaMalloc *amalloc, Uint32 first, Uint32 last);
  RS_Status setup_primary_keys(Uint32 first, Uint32 last);
  bool set_user_id(BaseKeyOperation *key_op,
                   const char *rate_limit_identity,
                   Uint32 rate_limit_identity_len);
  RS_Status setup_transactions(const char *rate_limit_identity,
                               Uint32 rate_limit_identity_len);
  RS_Status execute();
  RS_Status run_operations(ArenaMalloc *amalloc,
                           const char *rate_limit_identity,
                           Uint32 rate_limit_identity_len);
  void add_next_operations();
  Uint32 finish_operations();
  RS_Status reload_changed_tables(ArenaMalloc *amalloc);
  /* RONDB-1144: responses are placed in the caller's chain (rule 2, the
   * start reserve) and rewritten in a fresh buffer when one overflows
   * (rule 5); see buffer_chain.hpp. */
  RS_Status create_response(RS_BufferChain &chain);
  RS_Status write_response(Uint32 i, PKRResponse *resp, bool &found,
                           Uint32 &response_length);
  void close_transaction();
  RS_Status handle_ndb_error(RS_Status status);

 public:
  /* An operation of this attempt may have committed, or has used up its own
   * retries: the request as a whole must not run again. */
  bool rerun_repeats_work() const { return m_rerun_repeats_work; }
  BaseBatchOperations();
  virtual ~BaseBatchOperations();
};

#endif  // STORAGE_NDB_REST_SERVER2_SERVER_SRC_DB_OPERATIONS_PK_PK_BATCH_BASE_OPERATION_HPP_
