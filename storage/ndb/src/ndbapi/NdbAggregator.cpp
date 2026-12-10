/*
 * Copyright (c) 2024, 2026, Hopsworks and/or its affiliates.
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.

 * This program is also distributed with certain software (including
 * but not limited to OpenSSL) that is licensed under separate terms,
 * as designated in a particular file or component or in included license
 * documentation.  The authors of MySQL hereby grant you an additional
 * permission to link the program and your derivative works with the
 * separately licensed software that they have included with MySQL.

 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License, version 2.0, for more details.

 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
 */

#include "NdbAggregator.hpp"
#include "AttributeHeader.hpp"
#include "../../src/ndbapi/NdbDictionaryImpl.hpp"
#include <simsimd/simsimd.h>
#include <NdbSqlUtil.hpp>
#include <my_dbug.h>
#include <util/rondb_hash.hpp>
#include "mysql/strings/m_ctype.h"
#include <algorithm>
#include <cmath>
#include <utility>

#if (defined(VM_TRACE) || defined(ERROR_INSERT))
//#define DEBUG_NDBAGGREGATOR 1
//#define DEBUG_JOIN_AGG_API 1
#endif

#ifdef DEBUG_JOIN_AGG_API
#define DEB_JOIN_AGG_API(...) do {      \
  fprintf(stderr, __VA_ARGS__);         \
  fflush(stderr);                       \
} while (0)
#else
#define DEB_JOIN_AGG_API(...) do { } while (0)
#endif

#ifdef DEBUG_NDBAGGREGATOR
#define DEB_TRACE() do { \
  printf("NdbAggregator.cpp:%d\n", __LINE__); \
  fflush(stdout); \
} while (0)
#define DEB(...) do { \
  printf(__VA_ARGS__); \
  fflush(stdout); \
} while (0)
#else
#define DEB_TRACE() do { } while (0)
#define DEB(...) do { } while (0)
#endif

#define PROGRAM_HEADER_SIZE 8
#define RESULT_HEADER_SIZE 3
#define RESULT_ITEM_HEADER_SIZE 1

// Encode a column type into a kOpLoadCol instruction word's type field.
// The type is 6 bits: the low 5 bits sit at instruction bits 21-25 (the
// historical position), and the most-significant 6th bit sits at bit 20
// (previously unused).  Every type that existed before DATETIME2 (32) /
// TIMESTAMP2 (33) is <= 31, so its bit 20 is 0 and the word is byte-identical
// to the old 5-bit encoding — backward compatible.  Mirrors the kernel's
// AggInterpreterBase::decodeLoadColType.
static inline Uint32 encodeLoadColType(Uint32 type) {
  return ((type & 0x1F) << 21) | (((type >> 5) & 0x1) << 20);
}

bool
GBHashEntryCmp::operator()(const GBHashEntry &n1,
                           const GBHashEntry &n2) const {
  if (ctx == nullptr || ctx->n_cols == 0 || ctx->all_binary_cmp) {
    /* Binary comparison: safe when no group-by column has a charset or
       is a FLOAT / DOUBLE, since binary identity then equals semantic
       identity. */
    Uint32 len = n1.len < n2.len ? n1.len : n2.len;
    int ret = memcmp(n1.ptr, n2.ptr, len);
    if (ret == 0) {
      return n1.len < n2.len;
    }
    return ret < 0;
  }

  const char *p1 = n1.ptr;
  const char *p2 = n2.ptr;
  [[maybe_unused]] const char *end1 = n1.ptr + n1.len;
  [[maybe_unused]] const char *end2 = n2.ptr + n2.len;

  for (Uint32 i = 0; i < ctx->n_cols; i++) {
    assert(p1 + sizeof(Uint32) <= end1);
    assert(p2 + sizeof(Uint32) <= end2);
    const AttributeHeader ah1(*(const Uint32 *)p1);
    const AttributeHeader ah2(*(const Uint32 *)p2);

    bool null1 = ah1.isNULL();
    bool null2 = ah2.isNULL();
    if (null1 && null2) {
      p1 += sizeof(Uint32);
      p2 += sizeof(Uint32);
      continue;
    }
    if (null1) return true;   /* NULL < non-NULL */
    if (null2) return false;

    const char *data1 = p1 + sizeof(Uint32);
    const char *data2 = p2 + sizeof(Uint32);
    Uint32 byteSize1 = ah1.getByteSize();
    Uint32 byteSize2 = ah2.getByteSize();

    /* A linked column without metadata has type Undefined, which has no
     * comparison method: compare its bytes. */
    NdbSqlUtil::Cmp* cmp =
        NdbSqlUtil::getType(ctx->col_meta[i].typeId).m_cmp;
    int ret;
    if (cmp != nullptr) {
      ret = cmp(ctx->col_meta[i].cs, data1, byteSize1, data2, byteSize2);
    } else {
      ret = memcmp(data1, data2,
                   byteSize1 < byteSize2 ? byteSize1 : byteSize2);
      if (ret == 0 && byteSize1 != byteSize2) {
        ret = byteSize1 < byteSize2 ? -1 : 1;
      }
    }
    if (ret != 0) {
      return ret < 0;
    }

    /* Advance past header + word-aligned data */
    p1 += sizeof(Uint32) + ah1.getDataSize() * sizeof(Uint32);
    p2 += sizeof(Uint32) + ah2.getDataSize() * sizeof(Uint32);
  }
  return false;  /* All columns equal */
}

NdbAggregator::NdbAggregator(const NdbDictionary::Table* table) :
  table_impl_(nullptr),
  uses_group_key_substr_(false), gb_substr_words_added_(false),
  uses_group_key_extract_(false), gb_extract_words_added_(false),
  n_gb_cols_(0), n_agg_results_(0),
  agg_results_(nullptr), result_pos_(0), gb_cmp_(nullptr),
  gb_float_keys_(false),
  finalized_(false), finished_(false),
  reusable_program_(false),
  curr_prog_pos_(PROGRAM_HEADER_SIZE),
  instructions_length_(PROGRAM_HEADER_SIZE),
  result_record_fetched_(false),
  gb_key_bytes_(0),
  gb_key_bytes_typical_(0),
  typical_record_bytes_((RESULT_HEADER_SIZE + RESULT_ITEM_HEADER_SIZE) *
                        sizeof(Uint32)),
  disk_columns_(false),
  uses_wide_type_(false),
  single_row_mode_(false),
  vec_top_n_(0), vec_result_(nullptr),
  userAttrs_(nullptr), n_userAttrs_(0),
  results_prepared_(false), results_left_(0),
  type_(kAggregation) {
    if (table != nullptr) {
      table_impl_ = & NdbTableImpl::getImpl(*table);
    }
    memset(agg_ops_, kOpUnknown, MAX_AGGREGATION_OP_SIZE * 4);
    vec_result_final_.clear();
    memset(gb_columns_, 0, sizeof(gb_columns_));
    memset(gb_substr_pos_, 0, sizeof(gb_substr_pos_));
    memset(gb_substr_len_, 0, sizeof(gb_substr_len_));
    memset(gb_extract_unit_, 0, sizeof(gb_extract_unit_));
    memset(reg_columns_, 0, sizeof(reg_columns_));
    memset(agg_columns_, 0, sizeof(agg_columns_));
    memset(agg_arm_bytes_, 0, sizeof(agg_arm_bytes_));
    memset(reg_types_, NDB_TYPE_UNDEFINED, sizeof(reg_types_));
    /* Finalize fills col_meta only for columns with metadata; the others
     * stay Undefined / no charset (byte comparison). */
    memset(&gb_cmp_ctx_, 0, sizeof(gb_cmp_ctx_));
}

NdbAggregator::~NdbAggregator() {
  // Phase I.6 (F.2-K.5d): release any string MIN/MAX val_ptr buffers
  // owned by this aggregator before tearing down the slot arrays.
  if (agg_results_ != nullptr) {
    freeStringSlots(agg_results_, n_agg_results_);
  }
  delete[] agg_results_;
  for (const MergeGroup& g : groups_) {
    AggResItem* slots = reinterpret_cast<AggResItem*>(g.rec + g.key_len);
    freeStringSlots(slots, n_agg_results_);
    delete[] g.rec;
  }
  if (vec_result_) {
    while (!vec_result_->empty()) {
      delete vec_result_->top();
      vec_result_->pop();
    }
    delete vec_result_;
  }
  for (Uint32 i = 0; i < vec_result_final_.size(); i++) {
    delete vec_result_final_[i];
  }
}

void NdbAggregator::initForResults(const Uint32 *programBuffer,
                                   Uint32 programLen,
                                   const NdbDictionary::Column *const *gbColumns,
                                   Uint32 nGbColumns,
                                   const NdbDictionary::Column *const *aggColumns,
                                   Uint32 nAggColumns) {
  assert(programLen >= PROGRAM_HEADER_SIZE);
  // Word 1: (n_gb_cols << 16) | n_agg_results
  n_gb_cols_ = programBuffer[1] >> 16;
  n_agg_results_ = programBuffer[1] & 0xFFFF;

  // Allocate agg_results for non-GROUP-BY case
  if (n_gb_cols_ == 0 && agg_results_ == nullptr && n_agg_results_ > 0) {
    agg_results_ = new AggResItem[n_agg_results_];
    for (Uint32 i = 0; i < n_agg_results_; i++) {
      agg_results_[i].type = NDB_TYPE_UNDEFINED;
      agg_results_[i].value.val_int64 = 0;
      agg_results_[i].is_unsigned = false;
      agg_results_[i].is_null = true;
    }
  }

  // Store GROUP BY column definitions for FetchGroupbyColumn().
  memset(gb_columns_, 0, sizeof(gb_columns_));
  if (gbColumns != nullptr) {
    for (Uint32 i = 0; i < nGbColumns && i < MAX_AGG_N_GROUPBY_COLS; i++) {
      gb_columns_[i] = gbColumns[i];
    }
  }
  memset(reg_columns_, 0, sizeof(reg_columns_));
  memset(agg_columns_, 0, sizeof(agg_columns_));
  memset(agg_arm_bytes_, 0, sizeof(agg_arm_bytes_));
  memset(reg_types_, NDB_TYPE_UNDEFINED, sizeof(reg_types_));
  if (aggColumns != nullptr) {
    for (Uint32 i = 0; i < nAggColumns && i < MAX_AGG_N_RESULTS; i++) {
      agg_columns_[i] = aggColumns[i];
    }
  }

  // Record the aggregate function of each slot, which the merge of the
  // partial results and the COUNT NULL->0 fixup use, and the SUBSTRING a
  // GROUP BY key is of its column (kOpGroupKeySubstr) or the part of the
  // date in it (kOpGroupKeyExtract), which the comparison of the keys
  // and FetchGroupbyColumn() use.  Instructions
  // start at PROGRAM_HEADER_SIZE + n_gb_cols_.  Step over the operand
  // words of each instruction: a constant's data word can look like any
  // opcode (E-1).
  memset(gb_substr_pos_, 0, sizeof(gb_substr_pos_));
  memset(gb_substr_len_, 0, sizeof(gb_substr_len_));
  uses_group_key_substr_ = false;
  memset(gb_extract_unit_, 0, sizeof(gb_extract_unit_));
  uses_group_key_extract_ = false;
  Uint32 pos = PROGRAM_HEADER_SIZE + n_gb_cols_;
  while (pos < programLen) {
    const Uint32 word = programBuffer[pos];
    const Uint32 op = aggProgramOp(word);
    if (aggIsSlotOp(op)) {
      Uint32 agg_id = word & 0xFFFF;
      if (agg_id < MAX_AGG_N_RESULTS) {
        agg_ops_[agg_id] = (InterpreterOp)op;
      }
    } else if (op == kOpGroupKeySubstr) {
      const Uint32 gb_index = aggGroupKeySubstrIndex(word);
      if (gb_index < n_gb_cols_ && gb_index < MAX_AGG_N_GROUPBY_COLS) {
        const Uint16 part_value = Uint16(aggGroupKeySubstrValue(word));
        if (aggGroupKeySubstrPart(word) == AGG_GB_SUBSTR_PART_POS) {
          gb_substr_pos_[gb_index] = part_value;
          uses_group_key_substr_ = true;
        } else {
          gb_substr_len_[gb_index] = part_value;
        }
      }
    } else if (op == kOpGroupKeyExtract) {
      const Uint32 gb_index = aggGroupKeyExtractIndex(word);
      if (gb_index < n_gb_cols_ && gb_index < MAX_AGG_N_GROUPBY_COLS &&
          aggGroupKeyExtractUnit(word) != AGG_GB_EXTRACT_NONE) {
        gb_extract_unit_[gb_index] = Uint16(aggGroupKeyExtractUnit(word));
        uses_group_key_extract_ = true;
      }
    }
    pos += aggInstructionWords(word);
  }

  // Partial groups merge under the GROUP BY keys' comparison, as for an
  // aggregator built by Finalize.
  if (n_gb_cols_ > 0 && n_gb_cols_ <= MAX_AGG_N_GROUPBY_COLS) {
    setupGroupByCompare();
  }

  finalized_ = true;
}

void NdbAggregator::resolveStringSlots(AggResItem* slots, Uint32 n_slots,
                                        const char* appended_region) {
  const char* p = appended_region;
  for (Uint32 i = 0; i < n_slots; i++) {
    Uint32 t = slots[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) && !slots[i].is_null) {
      const Uint32 byte_size = *reinterpret_cast<const Uint32*>(p);
      p += sizeof(Uint32);
      const Uint32 prefix = (t == NDB_TYPE_CHAR) ? 0
                          : (t == NDB_TYPE_VARCHAR) ? 1 : 2;
      // Mirror the kernel layout so data_str() can decode the same
      // way: [Uint16 payload_len][Uint16 capacity][prefix+payload],
      // total alloc rounded to a multiple of 16 (min 16).
      Uint32 alloc_size = (4 + byte_size + 15) & ~15U;
      if (alloc_size < 16) alloc_size = 16;
      char* dst = new char[alloc_size];
      Uint16* hdr = reinterpret_cast<Uint16*>(dst);
      hdr[0] = static_cast<Uint16>(byte_size - prefix);  // payload_len
      hdr[1] = static_cast<Uint16>(alloc_size - 4);      // capacity
      memcpy(dst + 4, p, byte_size);
      slots[i].value.val_ptr = dst;
      // Advance past the Uint32-padded payload.
      p += (byte_size + 3) & ~3U;
    }
  }
}

void NdbAggregator::freeStringSlots(AggResItem* slots, Uint32 n_slots) {
  for (Uint32 i = 0; i < n_slots; i++) {
    Uint32 t = slots[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) &&
        slots[i].value.val_ptr != nullptr) {
      delete[] static_cast<char*>(slots[i].value.val_ptr);
    }
  }
}

bool NdbAggregator::isStringType(Uint32 type) const {
  return type == NDB_TYPE_CHAR ||
         type == NDB_TYPE_VARCHAR ||
         type == NDB_TYPE_LONGVARCHAR;
}

bool NdbAggregator::isTemporalType(Uint32 type) const {
  return type == NDB_TYPE_DATE ||
         type == NDB_TYPE_YEAR ||
         type == NDB_TYPE_DATETIME2 ||
         type == NDB_TYPE_TIME2 ||
         type == NDB_TYPE_TIMESTAMP2;
}

void NdbAggregator::clearStringSlot(AggResItem *slot) const {
  if (slot != nullptr && isStringType(slot->type) &&
      slot->value.val_ptr != nullptr) {
    delete[] static_cast<char*>(slot->value.val_ptr);
    slot->value.val_ptr = nullptr;
  }
}

void NdbAggregator::assignStringSlot(AggResItem *dst,
                                     const AggResItem *src) const {
  clearStringSlot(dst);
  *dst = *src;
}

int NdbAggregator::compareStringSlots(const AggResItem *lhs,
                                      const AggResItem *rhs,
                                      Uint32 agg_id) const {
  const NdbDictionary::Column *col =
      (agg_id < MAX_AGG_N_RESULTS) ? agg_columns_[agg_id] : nullptr;
  assert(col != nullptr);
  const char *lhs_buf = static_cast<const char*>(lhs->value.val_ptr);
  const char *rhs_buf = static_cast<const char*>(rhs->value.val_ptr);
  const Uint16 lhs_payload_len =
      *reinterpret_cast<const Uint16*>(lhs_buf);
  const Uint16 rhs_payload_len =
      *reinterpret_cast<const Uint16*>(rhs_buf);
  const Uint32 prefix = (lhs->type == NDB_TYPE_CHAR) ? 0 :
                        (lhs->type == NDB_TYPE_VARCHAR) ? 1 : 2;
  const Uint32 lhs_len = prefix + lhs_payload_len;
  const Uint32 rhs_len = prefix + rhs_payload_len;
  /* A CASE's arms can be CHAR columns of different sizes */
  NdbSqlUtil::Cmp* const cmp_fn = NdbSqlUtil::getStringResultCmp(lhs->type);
  return (*cmp_fn)(col->getCharset(),
                   lhs_buf + 4, lhs_len,
                   rhs_buf + 4, rhs_len);
}

void NdbAggregator::mergeStringSlot(AggResItem *dst,
                                    const AggResItem *src,
                                    Uint32 agg_id) {
  if (src->type == NDB_TYPE_UNDEFINED || src->is_null) {
    return;
  }
  if (dst->type == NDB_TYPE_UNDEFINED || dst->is_null) {
    assignStringSlot(dst, src);
    return;
  }
  const int cmp = compareStringSlots(src, dst, agg_id);
  const Uint32 op = agg_ops_[agg_id];
  const bool isMax =
      op == kOpMax || op == kOpMaxBigint || op == kOpMaxDouble;
  const bool replace = isMax ? (cmp > 0) : (cmp < 0);
  if (replace) {
    assignStringSlot(dst, src);
  }
}

/* Debug fault injection at the numeric-merge boundary can exercise
 * error propagation independently of the supplied numeric values. */
static Int32 mergeNumericResult(AggResItem* dst, const AggResItem& src,
                                Uint32 op) {
  DBUG_EXECUTE_IF("ndb_agg_merge_error", {
    if (op == kOpSum || op == kOpSumBigint || op == kOpSumDouble)
      return 1860;
  });
  return aggMergeNumericSlot(dst, src, op);
}

void NdbAggregator::fixupCountSlots(AggResItem* slots) const {
  // RONDB-831: COUNT() over zero rows should result in 0, not NULL.
  // Therefore, replace NULLs/UNDEFINED with 0 for all COUNT results.
  for (Uint32 i = 0; i < n_agg_results_; i++) {
    if (agg_ops_[i] == kOpCount) {
      AggResItem* item = slots + i;
      if (item->is_null || item->type == NDB_TYPE_UNDEFINED) {
        item->type = NDB_TYPE_BIGINT;
        item->is_unsigned = 1;
        item->is_null = false;
        item->value.val_uint64 = 0;
      }
    }
  }
}

// Phase I.6 (F.2-K.5d): release any string val_ptr buffers in `owned`
// that the merge did not transfer into `dst`.  A first-contribution slot
// has its val_ptr handed off by assignment; for those, the pointers
// compare equal and the buffer is kept.
void NdbAggregator::freeUntransferredStrings(AggResItem* owned,
                                             const AggResItem* dst) const {
  for (Uint32 i = 0; i < n_agg_results_; i++) {
    const Uint32 t = owned[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) &&
        owned[i].value.val_ptr != nullptr &&
        owned[i].value.val_ptr != dst[i].value.val_ptr) {
      delete[] static_cast<char*>(owned[i].value.val_ptr);
    }
  }
}

Int32 NdbAggregator::mergeGroupSlots(AggResItem* dst, const AggResItem* src,
                                     AggResItem* owned_src) {
  Int32 merge_error = 0;
  for (Uint32 i = 0; i < n_agg_results_; i++) {
    DEB_TRACE();
    // Handle NDB_TYPE_UNDEFINED and NULL cases before merging.
    // Mirrors kernel mergeAccumulators() logic.
    if (src[i].type == NDB_TYPE_UNDEFINED) {
      continue;
    }
    if (isStringType(src[i].type)) {
      mergeStringSlot(&dst[i], &src[i], i);
      continue;
    }
    if (dst[i].type == NDB_TYPE_UNDEFINED) {
      dst[i] = src[i];
      continue;
    }
    if (src[i].is_null) {
      DEB_TRACE();
      continue;
    }
    if (dst[i].is_null) {
      DEB_TRACE();
      dst[i] = src[i];
      continue;
    }
    // Both sides are non-null numeric partials.  Mixed BIGINT
    // signedness (or BIGINT-vs-DOUBLE) between a group's partials
    // is legitimate when CASE arms differ in type and different
    // nodes' rows took different arms — merge with the shared
    // signedness/promotion-correct helper (see mergeScalarSlots and
    // NdbAggregationCommon.hpp; big-06 finding).
    assert((src[i].type == NDB_TYPE_BIGINT ||
            src[i].type == NDB_TYPE_DOUBLE) &&
           (dst[i].type == NDB_TYPE_BIGINT ||
            dst[i].type == NDB_TYPE_DOUBLE));
    DEB_TRACE();
    merge_error = mergeNumericResult(&dst[i], src[i], agg_ops_[i]);
    if (merge_error != 0) break;
  }
  // Release every owned string, including slots not visited after a
  // failed numeric merge, before returning the NDB error.
  if (owned_src != nullptr) {
    freeUntransferredStrings(owned_src, dst);
  }
  return merge_error;
}

Int32 NdbAggregator::mergeScalarSlots(const AggResItem* src,
                                      AggResItem* owned_src) {
  assert(agg_results_ != nullptr);
  AggResItem* dst = agg_results_;
  Int32 merge_error = 0;
  for (Uint32 i = 0; i < n_agg_results_; i++) {
    DEB_TRACE();
    // Phase I.6: allow CHAR / VARCHAR / Longvarchar through the
    // per-slot type check and merge them with charset-aware compare.
    const bool is_string_type =
        (src[i].type == NDB_TYPE_CHAR ||
         src[i].type == NDB_TYPE_VARCHAR ||
         src[i].type == NDB_TYPE_LONGVARCHAR);
    if (is_string_type) {
      mergeStringSlot(&dst[i], &src[i], i);
    } else if (src[i].type == NDB_TYPE_UNDEFINED || src[i].is_null) {
      // Empty/NULL partial slot (e.g. a node whose scan fed no rows)
      // contributes nothing.
      DEB_TRACE();
    } else if (dst[i].type == NDB_TYPE_UNDEFINED || dst[i].is_null) {
      DEB_TRACE();
      dst[i] = src[i];
    } else {
      DEB_TRACE();
      // Both slots non-null numeric partials.  They may legitimately
      // disagree in BIGINT signedness — or BIGINT-vs-DOUBLE — when a
      // CASE expression's arms differ in type and different nodes'
      // rows took different arms (big-06: the old assert here
      // rejected exactly that and aborted the RDRS process at 8
      // nodes).  aggMergeNumericSlot applies the same signedness-OR
      // / value-domain / DOUBLE-promotion rules, including checked
      // BIGINT SUM shared with the distributed merger.
      assert((src[i].type == NDB_TYPE_BIGINT ||
              src[i].type == NDB_TYPE_DOUBLE) &&
             (dst[i].type == NDB_TYPE_BIGINT ||
              dst[i].type == NDB_TYPE_DOUBLE));
      merge_error = mergeNumericResult(&dst[i], src[i], agg_ops_[i]);
      if (merge_error != 0) break;
    }
  }
  // As in the grouped path, clean up owned strings before failing.
  if (owned_src != nullptr) {
    freeUntransferredStrings(owned_src, dst);
  }
  return merge_error;
}

void NdbAggregator::copyStringSlots(AggResItem* slots, Uint32 n_slots) {
  for (Uint32 i = 0; i < n_slots; i++) {
    const Uint32 t = slots[i].type;
    if (t != NDB_TYPE_CHAR && t != NDB_TYPE_VARCHAR &&
        t != NDB_TYPE_LONGVARCHAR) {
      continue;
    }
    if (slots[i].is_null || slots[i].value.val_ptr == nullptr) {
      // Never let a NULL slot's pointer reach a free.
      assert(slots[i].is_null);
      slots[i].value.val_ptr = nullptr;
      continue;
    }
    const char* src = static_cast<const char*>(slots[i].value.val_ptr);
    const Uint16 payload_len = *reinterpret_cast<const Uint16*>(src);
    const Uint32 prefix = (t == NDB_TYPE_CHAR) ? 0
                        : (t == NDB_TYPE_VARCHAR) ? 1 : 2;
    const Uint32 byte_size = prefix + payload_len;
    // Same layout and allocation rounding as resolveStringSlots.
    Uint32 alloc_size = (4 + byte_size + 15) & ~15U;
    if (alloc_size < 16) alloc_size = 16;
    char* dst = new char[alloc_size];
    Uint16* hdr = reinterpret_cast<Uint16*>(dst);
    hdr[0] = payload_len;
    hdr[1] = static_cast<Uint16>(alloc_size - 4);
    memcpy(dst + 4, src + 4, byte_size);
    slots[i].value.val_ptr = dst;
  }
}

// Folds one column's hash into a GROUP BY key hash.
static inline Uint64 foldGroupHash(Uint64 hash, Uint64 col_hash) {
  return hash ^ (col_hash + 0x9e3779b97f4a7c15ULL + (hash << 6) +
                 (hash >> 2));
}

// The splitmix64 finalizer: spreads every input bit over both the index
// bits (low) and the tag (high 32 bits) of a group_slots_ entry.
static inline Uint64 mixGroupHash(Uint64 h) {
  h ^= h >> 30;
  h *= 0xbf58476d1ce4e5b9ULL;
  h ^= h >> 27;
  h *= 0x94d049bb133111ebULL;
  h ^= h >> 31;
  return h;
}

// Places group number g in the first free slot of its probe sequence.
static inline void placeGroupSlot(std::vector<Uint64>& slots, Uint64 hash,
                                  Uint32 g) {
  const Uint64 mask = slots.size() - 1;
  Uint64 i = hash & mask;
  while (slots[i] != 0) {
    i = (i + 1) & mask;
  }
  slots[i] = (hash & 0xFFFFFFFF00000000ULL) | (Uint64(g) + 1);
}

void NdbAggregator::setupGroupByCompare() {
  /* GROUP BY keys compare and hash as bytes unless a column needs the
   * comparison of its type: a string with a collation, whose values that
   * are equal under it are one group although their bytes and lengths
   * differ (E-5), or a FLOAT or DOUBLE, whose -0.0 and 0.0 are one group
   * (Q-7).  A linked column without metadata compares as bytes. */
  gb_cmp_ctx_.n_cols = n_gb_cols_;
  bool all_binary = true;
  gb_float_keys_ = false;
  for (Uint32 i = 0; i < n_gb_cols_; i++) {
    const NdbDictionary::Column* col = gb_columns_[i];
    if (col == nullptr) {
      gb_cmp_ctx_.col_meta[i].typeId = NDB_TYPE_UNDEFINED;
      gb_cmp_ctx_.col_meta[i].cs = nullptr;
      continue;
    }
    /* A key that is a SUBSTRING of its column (GroupBySubstr) is a
     * VARCHAR or LONGVARCHAR in the column's collation, and one that is
     * a part of the date in its column (GroupByExtract) an UNSIGNED. */
    Uint32 type_id = 0;
    Uint32 declared = 0;
    groupByKeyType(i, &type_id, &declared);
    gb_cmp_ctx_.col_meta[i].typeId = type_id;
    gb_cmp_ctx_.col_meta[i].cs = col->getCharset();
    if (type_id == NDB_TYPE_FLOAT || type_id == NDB_TYPE_DOUBLE) {
      gb_float_keys_ = true;
      all_binary = false;
    } else if (col->getCharset() != nullptr) {
      all_binary = false;
    }
  }
  gb_cmp_ctx_.all_binary_cmp = all_binary;
  gb_cmp_ = &gb_cmp_ctx_;
}

void NdbAggregator::preferPositiveZero(char* group_key,
                                       const char* key) const {
  /* -0.0 and 0.0 are one FLOAT / DOUBLE group, which keeps the value of
   * the partial that created it.  MySQL shows a group's value from one
   * of its rows: show 0.0 once any partial has it, -0.0 only when all
   * have -0.0.  The two keys are equal under GBHashEntryCmp, so their
   * columns line up and differ here only in the sign of a zero. */
  if (!gb_float_keys_) {
    return;
  }
  char* p1 = group_key;
  const char* p2 = key;
  for (Uint32 i = 0; i < gb_cmp_->n_cols; i++) {
    const AttributeHeader ah1(*reinterpret_cast<const Uint32*>(p1));
    const AttributeHeader ah2(*reinterpret_cast<const Uint32*>(p2));
    char* data1 = p1 + sizeof(Uint32);
    const char* data2 = p2 + sizeof(Uint32);
    if (!ah1.isNULL() && !ah2.isNULL()) {
      switch (gb_cmp_->col_meta[i].typeId) {
        case NdbSqlUtil::Type::Float: {
          float v1, v2;
          memcpy(&v1, data1, sizeof(v1));
          memcpy(&v2, data2, sizeof(v2));
          if (std::signbit(v1) && !std::signbit(v2)) {
            memcpy(data1, &v2, sizeof(v2));
          }
          break;
        }
        case NdbSqlUtil::Type::Double: {
          double v1, v2;
          memcpy(&v1, data1, sizeof(v1));
          memcpy(&v2, data2, sizeof(v2));
          if (std::signbit(v1) && !std::signbit(v2)) {
            memcpy(data1, &v2, sizeof(v2));
          }
          break;
        }
        default:
          break;
      }
    }
    p1 += sizeof(Uint32) + ah1.getDataSize() * sizeof(Uint32);
    p2 += sizeof(Uint32) + ah2.getDataSize() * sizeof(Uint32);
  }
}

Uint64 NdbAggregator::hashGroupKey(const char* key, Uint32 key_len) const {
  if (gb_cmp_ == nullptr || gb_cmp_->n_cols == 0 || gb_cmp_->all_binary_cmp) {
    return rondb_xxhash_std(key, key_len);
  }
  /* Keys that GBHashEntryCmp finds equal must hash alike: a string with
   * a charset hashes by its collation's hash_sort (after the trailing
   * space strip cmpChar does for a NO_PAD CHAR), a float or double -0.0
   * as 0.0, a NULL as one constant, and every other value by its bytes. */
  const char* p = key;
  [[maybe_unused]] const char* end = key + key_len;
  Uint64 hash = 0;
  for (Uint32 i = 0; i < gb_cmp_->n_cols; i++) {
    assert(p + sizeof(Uint32) <= end);
    const AttributeHeader ah(*reinterpret_cast<const Uint32*>(p));
    if (ah.isNULL()) {
      hash = foldGroupHash(hash, 0xdeadbeefdeadbeefULL);
      p += sizeof(Uint32);
      continue;
    }
    const char* data = p + sizeof(Uint32);
    const Uint32 byte_size = ah.getByteSize();
    const Uint32 type_id = gb_cmp_->col_meta[i].typeId;
    const CHARSET_INFO* cs = gb_cmp_->col_meta[i].cs;
    Uint64 col_hash;
    switch (type_id) {
      case NdbSqlUtil::Type::Char:
      case NdbSqlUtil::Type::Varchar:
      case NdbSqlUtil::Type::Longvarchar:
      case NdbSqlUtil::Type::Varbinary:
      case NdbSqlUtil::Type::Longvarbinary: {
        Uint32 lb = 0;
        Uint32 len = byte_size;
        if (!NdbSqlUtil::get_var_length(type_id, data, byte_size, lb, len)) {
          lb = 0;
          len = byte_size;
        }
        const char* src = data + lb;
        if (cs == nullptr) {
          col_hash = rondb_xxhash_std(src, len);
          break;
        }
        if (type_id == NdbSqlUtil::Type::Char && cs->pad_attribute == NO_PAD) {
          len = static_cast<Uint32>(cs->cset->lengthsp(cs, src, len));
        }
        // The seeds the server's hash_sort callers use.
        uint64_t nr1 = 1;
        uint64_t nr2 = 4;
        if (cs->coll->hash_sort != nullptr) {
          cs->coll->hash_sort(cs, reinterpret_cast<const uint8_t*>(src), len,
                              &nr1, &nr2);
        }
        col_hash = nr1;
        break;
      }
      case NdbSqlUtil::Type::Float: {
        float v;
        memcpy(&v, data, sizeof(v));
        if (v == 0.0f) v = 0.0f;
        col_hash = rondb_xxhash_std(reinterpret_cast<const char*>(&v),
                                    sizeof(v));
        break;
      }
      case NdbSqlUtil::Type::Double: {
        double v;
        memcpy(&v, data, sizeof(v));
        if (v == 0.0) v = 0.0;
        col_hash = rondb_xxhash_std(reinterpret_cast<const char*>(&v),
                                    sizeof(v));
        break;
      }
      default:
        col_hash = rondb_xxhash_std(data, byte_size);
        break;
    }
    hash = foldGroupHash(hash, col_hash);
    p += sizeof(Uint32) + ah.getDataSize() * sizeof(Uint32);
  }
  return mixGroupHash(hash);
}

bool NdbAggregator::groupKeysEqual(const char* k1, Uint32 len1,
                                   const char* k2, Uint32 len2) const {
  if (gb_cmp_ == nullptr || gb_cmp_->n_cols == 0 || gb_cmp_->all_binary_cmp) {
    return len1 == len2 && memcmp(k1, k2, len1) == 0;
  }
  const GBHashEntryCmp cmp(gb_cmp_);
  const GBHashEntry e1{const_cast<char*>(k1), len1};
  const GBHashEntry e2{const_cast<char*>(k2), len2};
  return !cmp(e1, e2) && !cmp(e2, e1);
}

AggResItem* NdbAggregator::findGroup(const char* key, Uint32 key_len,
                                     Uint64 hash, char** group_key) const {
  if (group_slots_.empty()) {
    return nullptr;
  }
  const Uint64 mask = group_slots_.size() - 1;
  const Uint64 tag = hash >> 32;
  for (Uint64 i = hash & mask; ; i = (i + 1) & mask) {
    const Uint64 slot = group_slots_[i];
    if (slot == 0) {
      return nullptr;
    }
    if ((slot >> 32) == tag) {
      const MergeGroup& g = groups_[static_cast<Uint32>(slot) - 1];
      if (groupKeysEqual(key, key_len, g.rec, g.key_len)) {
        if (group_key != nullptr) {
          *group_key = g.rec;
        }
        return reinterpret_cast<AggResItem*>(g.rec + g.key_len);
      }
    }
  }
}

void NdbAggregator::insertGroup(char* rec, Uint32 key_len, Uint32 aggs_len,
                                Uint64 hash) {
  // At most half the slots in use keeps the probe sequences short.
  if ((groups_.size() + 1) * 2 > group_slots_.size()) {
    growGroupIndex();
  }
  const Uint32 g = static_cast<Uint32>(groups_.size());
  groups_.push_back(MergeGroup{rec, key_len, aggs_len, hash});
  placeGroupSlot(group_slots_, hash, g);
}

void NdbAggregator::growGroupIndex() {
  const size_t n_slots =
      group_slots_.empty() ? 64 : group_slots_.size() * 2;
  group_slots_.assign(n_slots, 0);
  groups_.reserve(n_slots / 2);
  for (Uint32 g = 0; g < groups_.size(); g++) {
    placeGroupSlot(group_slots_, groups_[g].hash, g);
  }
}

Int32 NdbAggregator::MergeLocalGroup(const char* gb_key, Uint32 gb_len,
                                     const AggResItem* items) {
  assert(finalized_);
  assert((n_gb_cols_ == 0) == (gb_key == nullptr));
  assert(gb_len % 4 == 0);
  assert(n_agg_results_ <= MAX_AGG_N_RESULTS);
  // A private copy whose string buffers belong to this merge, exactly
  // like a wire partial after resolveStringSlots.
  AggResItem local[MAX_AGG_N_RESULTS];
  memcpy(local, items, n_agg_results_ * sizeof(AggResItem));
  copyStringSlots(local, n_agg_results_);
  if (n_gb_cols_ == 0) {
    return mergeScalarSlots(local, local);
  }
  const Uint64 hash = hashGroupKey(gb_key, gb_len);
  char* group_key = nullptr;
  AggResItem* slots = findGroup(gb_key, gb_len, hash, &group_key);
  if (slots != nullptr) {
    preferPositiveZero(group_key, gb_key);
    return mergeGroupSlots(slots, local, local);
  }
  // A new group: one block holding the key and the slots, as ProcessRes
  // allocates it; the slots take over the string buffers.
  const Uint32 agg_array_len = n_agg_results_ * sizeof(AggResItem);
  char* agg_rec = new char[gb_len + agg_array_len];
  memcpy(agg_rec, gb_key, gb_len);
  memcpy(agg_rec + gb_len, local, agg_array_len);
  fixupCountSlots(reinterpret_cast<AggResItem*>(agg_rec + gb_len));
  insertGroup(agg_rec, gb_len, agg_array_len, hash);
  return 0;
}

Int32 NdbAggregator::ProcessRes(char* buf) {
#ifdef DEBUG_NDBAGGREGATOR
  {
    int dynamic_dispatch = simsimd_uses_dynamic_dispatch();
    simsimd_metric_kind_t kind = simsimd_metric_l2sq_k;
    simsimd_datatype_t datatype = simsimd_datatype_f32_k;

    simsimd_kernel_punned_t result = 0;
    simsimd_capability_t c = simsimd_cap_serial_k;
    simsimd_capability_t supported = simsimd_capabilities();
    simsimd_capability_t allowed = simsimd_cap_any_k;
    simsimd_find_kernel_punned(kind, datatype, supported, allowed, &result, &c);

    fprintf(stderr, "use_dynamic_dispatch: %d, capabilities: %d, choose: [%p, %d]\n",
            dynamic_dispatch, supported, result, c);
  }
#endif
  DEB_TRACE();
  if (buf != nullptr) {
    DEB_TRACE();
  }
  DEB_TRACE();
  // PA related
  // Aggregation result
  assert(buf != nullptr);
  Uint32 parse_pos = 0;
  const Uint32* data_buf = (const Uint32*)buf;

  // Phase I.6 (F.2-K.5d): peek the marker word.  AGG_RESULT means
  // raw AggResItem arrays (today's format).  AGG_CHAR_RESULT means
  // each per-group AggResItem array is followed by an appended
  // string-payload region; resolve those into local val_ptr buffers
  // before the merge code reads slot values.
  AttributeHeader marker_ah(data_buf[parse_pos++]);
  const Uint32 marker_id = marker_ah.getAttributeId();
  assert(marker_id == AttributeHeader::AGG_RESULT ||
         marker_id == AttributeHeader::AGG_CHAR_RESULT);
  const bool wire_has_strings =
      (marker_id == AttributeHeader::AGG_CHAR_RESULT);

#ifdef DEBUG_JOIN_AGG_API
  DEB_JOIN_AGG_API("[AGG_API] ProcessRes begin: marker=0x%x "
                   "wire_has_strings=%u first_words=0x%x 0x%x 0x%x 0x%x\n",
                   marker_id, wire_has_strings ? 1 : 0,
                   data_buf[0], data_buf[1], data_buf[2], data_buf[3]);
#endif

  Uint32 n_gb_cols = data_buf[parse_pos] >> 16;
  Uint32 n_agg_results = data_buf[parse_pos++] & 0xFFFF;
  assert(n_gb_cols == n_gb_cols_);
  assert(n_agg_results == n_agg_results_);
  Uint32 n_res_items = data_buf[parse_pos++];

  AggResItem* agg_res_ptr = nullptr;
  DEB_TRACE();
  if (n_gb_cols) {
    DEB_TRACE();
    char* agg_rec = nullptr;
    // const AttributeHeader* header = nullptr;
    for (Uint32 rowNo = 0; rowNo < n_res_items; rowNo++) {
      DEB_TRACE();
      bool need_merge = false;
      Uint32 gb_cols_len = data_buf[parse_pos] >> 16;
      Uint32 agg_res_len = data_buf[parse_pos++] & 0xFFFF;

      const char* gb_key =
          reinterpret_cast<const char*>(&data_buf[parse_pos]);
      const Uint64 gb_hash = hashGroupKey(gb_key, gb_cols_len);
      char* found_key = nullptr;
      AggResItem* found = findGroup(gb_key, gb_cols_len, gb_hash, &found_key);
#ifdef DEBUG_JOIN_AGG_API
      const Uint32 key_words = (gb_cols_len + 3) >> 2;
      const Uint32 key0 = key_words > 0 ? data_buf[parse_pos] : 0;
      const Uint32 key1 = key_words > 1 ? data_buf[parse_pos + 1] : 0;
      const AggResItem* wire_res = reinterpret_cast<const AggResItem*>(
          &data_buf[parse_pos + (gb_cols_len >> 2)]);
      const AggResItem& agg0 = wire_res[0];

      DEB_JOIN_AGG_API("[AGG_API] ProcessRes row: rowNo=%u parse_pos=%u "
                       "gb_cols_len=%u agg_res_len=%u key_words=%u "
                       "key[0]=0x%x key[1]=0x%x action=%s "
                       "agg0_type=%u agg0_unsigned=%u agg0_null=%u "
                       "agg0_i64=%lld agg0_u64=%llu groups=%zu\n",
                       rowNo, parse_pos, gb_cols_len, agg_res_len,
                       key_words, key0, key1,
                       found != nullptr ? "merge" : "insert",
                       agg0.type, agg0.is_unsigned, agg0.is_null,
                       (long long)agg0.value.val_int64,
                       (unsigned long long)agg0.value.val_uint64,
                       groups_.size());
#endif
      if (found != nullptr) {
        preferPositiveZero(found_key, gb_key);
        agg_res_ptr = found;
        need_merge = true;
#ifdef DEBUG_JOIN_AGG_API
        DEB_JOIN_AGG_API("[AGG_API] ProcessRes merging: rowNo=%u "
                         "key[0]=0x%x key[1]=0x%x agg_ptr=%p\n",
                         rowNo, key0, key1, static_cast<void*>(agg_res_ptr));
#endif
      } else {
        // For AGG_CHAR_RESULT, agg_res_len includes both the
        // AggResItem array and the appended string-payload region.
        assert(wire_has_strings ||
               n_agg_results * sizeof(AggResItem) == agg_res_len);
        agg_rec = new char[gb_cols_len + agg_res_len];
        memcpy(agg_rec, reinterpret_cast<const char*>(&data_buf[parse_pos]),
            gb_cols_len + agg_res_len);
        const Uint32 agg_array_len = n_agg_results * sizeof(AggResItem);
        GBHashEntry new_aggs{agg_rec + gb_cols_len, agg_array_len};

        // Phase I.6 (F.2-K.5d): replace each string slot's wire
        // val_ptr (zero) with a freshly-allocated local buffer
        // mirroring the kernel layout.  The appended region within
        // agg_rec is read once and then unused — the live winner
        // bytes live in the per-slot allocation.
        if (wire_has_strings) {
          AggResItem* slots = reinterpret_cast<AggResItem*>(new_aggs.ptr);
          const char* appended = new_aggs.ptr + agg_array_len;
          resolveStringSlots(slots, n_agg_results, appended);
        }

        fixupCountSlots(reinterpret_cast<AggResItem*>(new_aggs.ptr));

        insertGroup(agg_rec, gb_cols_len, agg_array_len, gb_hash);
        agg_res_ptr = reinterpret_cast<AggResItem*>(new_aggs.ptr);
#ifdef DEBUG_JOIN_AGG_API
        DEB_JOIN_AGG_API("[AGG_API] ProcessRes inserted: rowNo=%u "
                         "key[0]=0x%x key[1]=0x%x groups=%zu "
                         "agg_ptr=%p\n",
                         rowNo, key0, key1, groups_.size(),
                         static_cast<void*>(agg_res_ptr));
#endif
      }
      DEB_TRACE();

      // For AGG_CHAR_RESULT, agg_res_len includes the appended
      // string-payload region; the array is still n_agg_results × 16
      // bytes at the start.
      assert(wire_has_strings ||
             agg_res_len == n_agg_results * sizeof(AggResItem));
      const AggResItem* res = reinterpret_cast<const AggResItem*>(
                           &data_buf[parse_pos + (gb_cols_len >> 2)]);
      AggResItem local_res[MAX_AGG_N_RESULTS];
      if (need_merge && wire_has_strings) {
        memcpy(local_res, res, n_agg_results * sizeof(AggResItem));
        const Uint32 agg_array_len = n_agg_results * sizeof(AggResItem);
        const char* appended =
            reinterpret_cast<const char*>(res) + agg_array_len;
        resolveStringSlots(local_res, n_agg_results, appended);
        res = local_res;
      }
      if (need_merge) {
        DEB_TRACE();
        const Int32 merge_error = mergeGroupSlots(
            agg_res_ptr, res, wire_has_strings ? local_res : nullptr);
        if (merge_error != 0) return -merge_error;
      }
#if defined(PA_CHECK) && !defined(NDEBUG)
      {
        DEB_TRACE();
        /*
         * PA related
         * Validation
         */
        Uint32 pos = parse_pos;
        for (Uint32 i = 0; i < n_gb_cols_; i++) {
          DEB("[i: %d, n_gb_cols_: %u, pos: %u\n", i, n_gb_cols_, pos);
          AttributeHeader ah(data_buf[pos]);
          DEB("[id: %u, sizeB: %u, sizeW: %u, gb_len: %u, "
              "res_len: %u, value: %p]\n",
              ah.getAttributeId(), ah.getByteSize(),
              ah.getDataSize(), gb_cols_len, agg_res_len,
              agg_res_ptr);
          assert(ah.getDataPtr() != &data_buf[pos]);
          static_assert(sizeof(AttributeHeader) % sizeof(Int32) == 0,
              "AttributeHeader size must be divisible by Int32 size");
          pos += sizeof(AttributeHeader) / sizeof(Int32) + ah.getDataSize();
          DEB_TRACE();
          if (i == gb_cols_len - 1) {
            DEB_TRACE();
            assert(pos == gb_cols_len);
          }
          DEB_TRACE();
        }
      }
#endif // PA_CHECK && !NDEBUG
      parse_pos += ((gb_cols_len + agg_res_len) >> 2);
#ifdef DEBUG_JOIN_AGG_API
      DEB_JOIN_AGG_API("[AGG_API] ProcessRes row done: rowNo=%u "
                       "next_parse_pos=%u key[0]=0x%x key[1]=0x%x\n",
                       rowNo, parse_pos, key0, key1);
#endif
    }
  } else {
    DEB_TRACE();
    Uint32 gb_cols_len = data_buf[parse_pos] >> 16;
    Uint32 agg_res_len = data_buf[parse_pos++] & 0xFFFF;
    assert(gb_cols_len == 0);
    // Get rid of warning in release-binary
    (void)gb_cols_len;
    // For AGG_CHAR_RESULT, agg_res_len includes the appended
    // string-payload region after the AggResItem array.
    assert(wire_has_strings ||
           agg_res_len == n_agg_results_ * sizeof(AggResItem));
    assert(agg_results_ != nullptr);
    const AggResItem* res = reinterpret_cast<const AggResItem*>(
                         &data_buf[parse_pos/* + (gb_cols_len >> 2)*/]);

    // Phase I.6 (F.2-K.5d): for AGG_CHAR_RESULT, deep-copy res to a
    // local buffer and fix up each string slot's val_ptr (zero on
    // the wire) to point to a freshly-allocated local buffer.  The
    // first-contribution merge step in mergeScalarSlots (`dst[i] =
    // src[i]` when the slot is NULL / UNDEFINED) then transfers ownership
    // of the val_ptr to agg_results_; any val_ptrs that were not
    // transferred are released there.
    AggResItem local_res[MAX_AGG_N_RESULTS];
    if (wire_has_strings) {
      memcpy(local_res, res, n_agg_results_ * sizeof(AggResItem));
      const Uint32 array_bytes = n_agg_results_ * sizeof(AggResItem);
      const char* appended =
          reinterpret_cast<const char*>(res) + array_bytes;
      resolveStringSlots(local_res, n_agg_results_, appended);
      res = local_res;
    }

    const Int32 merge_error =
        mergeScalarSlots(res, wire_has_strings ? local_res : nullptr);
    if (merge_error != 0) return -merge_error;
    DEB_TRACE();
    parse_pos += ((/*gb_cols_len + */agg_res_len) >> 2);
  }
  DEB_TRACE();
#ifdef DEBUG_JOIN_AGG_API
  DEB_JOIN_AGG_API("[AGG_API] ProcessRes end: final_parse_pos=%u "
                   "n_res_items=%u n_gb_cols=%u n_agg_results=%u\n",
                   parse_pos, n_res_items, n_gb_cols, n_agg_results);
#endif
  return parse_pos;
}

bool NdbAggregator::TypeSupported(NdbDictionary::Column::Type type) {
  switch(type) {
    case NdbDictionary::Column::Tinyint:
    case NdbDictionary::Column::Tinyunsigned:
    case NdbDictionary::Column::Smallint:
    case NdbDictionary::Column::Smallunsigned:
    case NdbDictionary::Column::Mediumint:
    case NdbDictionary::Column::Mediumunsigned:
    case NdbDictionary::Column::Int:
    case NdbDictionary::Column::Unsigned:
    case NdbDictionary::Column::Bigint:
    case NdbDictionary::Column::Bigunsigned:
    case NdbDictionary::Column::Float:
    case NdbDictionary::Column::Double:
    case NdbDictionary::Column::Decimal:
    case NdbDictionary::Column::Decimalunsigned:
    // Phase I.6 (F.2 + F.3): kernel-side MIN/MAX over CHAR / VARCHAR /
    // Longvarchar is wired via the AggResItem.value.val_ptr per-(group,
    // slot) state and the AGG_CHAR_RESULT wire format.  LoadColumn /
    // Max / Min on these types are accepted; LoadColumn-then-Sum is
    // still a kernel-side error (no Sum-over-string semantics).
    case NdbDictionary::Column::Char:
    case NdbDictionary::Column::Varchar:
    case NdbDictionary::Column::Longvarchar:
    // D17 + temporal extension: MIN/MAX over DATE / YEAR / DATETIME2 /
    // TIME2.  The kernel reads each column's native packed value as an
    // unsigned integer and returns a Bigunsigned result (see
    // AggInterpreterBase); RonSQL decodes it for display.  SUM/AVG over
    // these is rejected separately (see Sum()).  TIMESTAMP2's epoch ordering
    // is absolute, so MIN/MAX is exact; RonSQL applies the session timezone
    // (UTC) at display.
    case NdbDictionary::Column::Date:
    case NdbDictionary::Column::Year:
    case NdbDictionary::Column::Datetime2:
    case NdbDictionary::Column::Time2:
    case NdbDictionary::Column::Timestamp2:
      return true;
    default:
      return false;
  }
}

bool NdbAggregator::LoadColumn(const char* name, Uint32 reg_id) {
  if (name == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(name);
  if (col == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  NdbDictionary::Column::Type type = col->getType();
  if (!TypeSupported(type)) {
    SetError(kErrUnSupportedColumn);
    return false;
  }
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }

  Int32 col_id = col->getAttrId();
  assert((col_id & 0xFFFF0000) == 0);
  if (!HasRoom(2)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadCol) << 26 |
    encodeLoadColType(type) |
    (reg_id & 0x0F) << 16 |
    (col_id & 0xFFFF);
  reg_columns_[reg_id] = col;
  reg_types_[reg_id] = type;
  // Wide (6-bit) column type → kOpLoadCol sets bit 20; the scan-send path
  // gates emission on ndbd_support_agg_wide_type.
  if (((Uint32)type) > 0x1F) uses_wide_type_ = true;

  /*
   * For decimal, use 1 more byte to take precision/scale
   * info.
   */
  if (type == NdbDictionary::Column::Decimal ||
      type == NdbDictionary::Column::Decimalunsigned) {
    assert((col->getPrecision() & 0xFFFFFF00) == 0);
    assert((col->getScale() & 0xFFFFFF00) == 0);
    Int32 decimal_info = col->getPrecision() << 16 |
                           col->getScale();
    int4store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              decimal_info);
    curr_prog_pos_++;
  }

  return true;
}

bool NdbAggregator::LoadColumn(Int32 col_id, Uint32 reg_id) {
  const NdbDictionary::Column* col = table_impl_->getColumn(col_id);
  if (col == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  NdbDictionary::Column::Type type = col->getType();
  if (!TypeSupported(type)) {
    SetError(kErrUnSupportedColumn);
    return false;
  }
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }

  assert((col_id & 0xFFFF0000) == 0);
  if (!HasRoom(2)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadCol) << 26 |
    encodeLoadColType(type) |
    (reg_id & 0x0F) << 16 |
    (col_id & 0xFFFF);
  reg_columns_[reg_id] = col;
  reg_types_[reg_id] = type;
  // Wide (6-bit) column type → kOpLoadCol sets bit 20; the scan-send path
  // gates emission on ndbd_support_agg_wide_type.
  if (((Uint32)type) > 0x1F) uses_wide_type_ = true;
  /*
   * For decimal, use 1 more byte to take precision/scale
   * info.
   */
  if (type == NdbDictionary::Column::Decimal ||
      type == NdbDictionary::Column::Decimalunsigned) {
    assert((col->getPrecision() & 0xFFFFFF00) == 0);
    assert((col->getScale() & 0xFFFFFF00) == 0);
    Int32 decimal_info = col->getPrecision() << 16 |
                           col->getScale();
    int4store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              decimal_info);
    curr_prog_pos_++;
  }

  return true;
}

bool NdbAggregator::LoadLinkedColumn(Uint32 position, Uint32 reg_id,
                                     const NdbDictionary::Column *col) {
  if (col == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  NdbDictionary::Column::Type type = col->getType();
  if (!TypeSupported(type)) {
    SetError(kErrUnSupportedColumn);
    return false;
  }
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }

  Uint32 col_id = AGG_LINKED_COL_FLAG | position;
  if (!HasRoom(2)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadCol) << 26 |
    encodeLoadColType(type) |
    (reg_id & 0x0F) << 16 |
    col_id;
  reg_columns_[reg_id] = col;
  reg_types_[reg_id] = type;
  // Wide (6-bit) column type → kOpLoadCol sets bit 20; the scan-send path
  // gates emission on ndbd_support_agg_wide_type.
  if (((Uint32)type) > 0x1F) uses_wide_type_ = true;

  if (type == NdbDictionary::Column::Decimal ||
      type == NdbDictionary::Column::Decimalunsigned) {
    Int32 decimal_info = col->getPrecision() << 16 |
                           col->getScale();
    int4store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              decimal_info);
    curr_prog_pos_++;
  }

  return true;
}

bool NdbAggregator::LoadUint64(Uint64 value, Uint32 reg_id) {
  /* reg_id indexes reg_columns_ and reg_types_ below */
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (!HasRoom(3)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadConst) << 26 |
    (NDB_TYPE_BIGUNSIGNED & 0x1F) << 21 |
    (reg_id & 0x0F) << 16 |
    0;
  int8store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              value);
  curr_prog_pos_ += 2;
  reg_columns_[reg_id] = nullptr;
  reg_types_[reg_id] = NDB_TYPE_BIGUNSIGNED;
  return true;
}

bool NdbAggregator::LoadInt64(Int64 value, Uint32 reg_id) {
  /* reg_id indexes reg_columns_ and reg_types_ below */
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (!HasRoom(3)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadConst) << 26 |
    (NDB_TYPE_BIGINT & 0x1F) << 21 |
    (reg_id & 0x0F) << 16 |
    0;
  int8store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              value);
  curr_prog_pos_ += 2;
  reg_columns_[reg_id] = nullptr;
  reg_types_[reg_id] = NDB_TYPE_BIGINT;
  return true;
}

bool NdbAggregator::LoadDouble(double value, Uint32 reg_id) {
  /* reg_id indexes reg_columns_ and reg_types_ below */
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (!HasRoom(3)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLoadConst) << 26 |
    (NDB_TYPE_DOUBLE & 0x1F) << 21 |
    (reg_id & 0x0F) << 16 |
    0;
  float8store(reinterpret_cast<char*>(&buffer_[curr_prog_pos_]),
              value);
  curr_prog_pos_ += 2;
  reg_columns_[reg_id] = nullptr;
  reg_types_[reg_id] = NDB_TYPE_DOUBLE;
  return true;
}

bool NdbAggregator::CheckRegs(Uint32 reg_1, Uint32 reg_2) {
  if (reg_1 >= kRegTotal || reg_2 >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }

  return true;
}

bool NdbAggregator::CheckArithmetic(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckRegs(reg_1, reg_2)) {
    return false;
  }
  /* reg_types_ holds the type of the last load into each register, in
   * program order; Mov copies it.  Arithmetic leaves reg_types_[reg_1]
   * as it is: the left operand's type, which past this check is not a
   * string, and stays a temporal type for a temporal operand, so that
   * Sum and Avg still refuse SUM(date_col + 1). */
  if (isStringType(reg_types_[reg_1]) || isStringType(reg_types_[reg_2])) {
    SetError(kErrStringArithmetic);
    return false;
  }
  return true;
}

bool NdbAggregator::HasRoom(Uint32 words) {
  /* Finalize() rejects an aggregation program of MAX_AGG_PROGRAM_WORD_SIZE
   * words or more, but only once it is written: stop at the end of
   * buffer_ instead of writing past it. */
  if (curr_prog_pos_ + words > sizeof(buffer_) / sizeof(buffer_[0])) {
    SetError(kErrTooBigProgram);
    return false;
  }
  return true;
}

bool NdbAggregator::HasGroupByRoom() {
  /* gb_columns_ and gb_col_ids_ hold MAX_AGG_N_GROUPBY_COLS entries, and
   * Finalize() rejects that many GROUP BY columns too. */
  if (n_gb_cols_ >= MAX_AGG_N_GROUPBY_COLS) {
    SetError(kErrTooManyGroupbyCols);
    return false;
  }
  return HasRoom(1);
}

bool NdbAggregator::Mov(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckRegs(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMov) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;
  reg_columns_[reg_1] = reg_columns_[reg_2];
  reg_types_[reg_1] = reg_types_[reg_2];

  return true;
}

bool NdbAggregator::Add(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpPlus) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::Minus(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMinus) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::Mul(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMul) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::Div(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpDiv) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::DivInt(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpDivInt) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::Mod(Uint32 reg_1, Uint32 reg_2) {
  if (!CheckArithmetic(reg_1, reg_2)) {
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMod) << 26 |
    (reg_1 & 0x0F) << 12 |
    (reg_2 & 0x0F) << 8;

  return true;
}

bool NdbAggregator::CheckAggAndReg(Uint32 agg_id, Uint32 reg_id) {
  if (agg_id >= MAX_AGGREGATION_OP_SIZE) {
    SetError(kErrInvalidAggNo);
    return false;
  }

  if (agg_ops_[agg_id] != kOpUnknown) {
    SetError(kErrAggNoUsed);
    return false;
  }
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  return true;
}

bool NdbAggregator::Sum(Uint32 agg_id, Uint32 reg_id) {
  if (!CheckAggAndReg(agg_id, reg_id)) {
    return false;
  }
  if (isStringType(reg_types_[reg_id])) {
    SetError(kErrUnsupportedStringOperation);
    return false;
  }
  // D17 + temporal: SUM/AVG over DATE/YEAR/DATETIME/TIME is meaningless —
  // only MIN/MAX/COUNT.
  if (isTemporalType(reg_types_[reg_id])) {
    SetError(kErrUnsupportedTemporalOperation);
    return false;
  }

  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpSum) << 26 |
    (reg_id & 0x0F) << 16 |
    agg_id;

  agg_ops_[agg_id] = kOpSum;
  agg_columns_[agg_id] = reg_columns_[reg_id];
  n_agg_results_++;

  return true;
}

bool NdbAggregator::Max(Uint32 agg_id, Uint32 reg_id) {
  if (!CheckAggAndReg(agg_id, reg_id)) {
    return false;
  }

  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMax) << 26 |
    (reg_id & 0x0F) << 16 |
    agg_id;

  agg_ops_[agg_id] = kOpMax;
  agg_columns_[agg_id] = reg_columns_[reg_id];
  n_agg_results_++;

  return true;
}

bool NdbAggregator::Min(Uint32 agg_id, Uint32 reg_id) {
  if (!CheckAggAndReg(agg_id, reg_id)) {
    return false;
  }

  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpMin) << 26 |
    (reg_id & 0x0F) << 16 |
    agg_id;

  agg_ops_[agg_id] = kOpMin;
  agg_columns_[agg_id] = reg_columns_[reg_id];
  n_agg_results_++;

  return true;
}

bool NdbAggregator::Count(Uint32 agg_id, Uint32 reg_id) {
  if (!CheckAggAndReg(agg_id, reg_id)) {
    return false;
  }

  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpCount) << 26 |
    (reg_id & 0x0F) << 16 |
    agg_id;

  agg_ops_[agg_id] = kOpCount;
  agg_columns_[agg_id] = reg_columns_[reg_id];
  n_agg_results_++;

  return true;
}

bool NdbAggregator::Avg(Uint32 agg_id, Uint32 reg_id) {
  /* AVG(x) as one program word (cte_avg_plan.md).  The kernel
   * interpreter expands it: SUM into this visible slot plus COUNT into
   * a hidden companion it allocates beyond n_agg_results_, merged and
   * redistributed as ordinary commutative slots, divided into a DOUBLE
   * (count == 0 => NULL) on the owner once the CTE redistribute
   * completes.  v1 is CTE aggregators only — the API-side result/merge
   * paths of plain join aggregation never see the finalized DOUBLE, so
   * use Sum+Count slots there and divide client-side instead. */
  if (!CheckAggAndReg(agg_id, reg_id)) {
    return false;
  }
  if (isStringType(reg_types_[reg_id])) {
    SetError(kErrUnsupportedStringOperation);
    return false;
  }
  /* Same envelope as Sum: AVG over DATE/YEAR/DATETIME/TIME is
   * meaningless — only MIN/MAX/COUNT. */
  if (isTemporalType(reg_types_[reg_id])) {
    SetError(kErrUnsupportedTemporalOperation);
    return false;
  }

  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpAvg) << 26 |
    (reg_id & 0x0F) << 16 |
    agg_id;

  agg_ops_[agg_id] = kOpAvg;
  agg_columns_[agg_id] = reg_columns_[reg_id];
  n_agg_results_++;

  return true;
}

bool NdbAggregator::OrderBy(Uint32 idx, bool is_agg_result,
                            bool descending) {
  /* ORDER BY trailer entry for a CTE aggregation program
   * (cte_orderby_limit_plan.md).  Declarative: no per-row work; the
   * kernel parses it at Init and applies it with Limit() during the
   * owner-side top-N finalize.  idx is a GROUP BY column position
   * (is_agg_result == false) or a visible aggregate slot index
   * (is_agg_result == true); range-checked kernel-side against the
   * finalized program. */
  if (idx > 0xFFFF) {
    SetError(kErrInvalidAggNo);
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpOrderBy) << 26 |
    (is_agg_result ? 1u : 0u) << 25 |
    (descending ? 1u : 0u) << 24 |
    (idx & 0xFFFF);
  return true;
}

bool NdbAggregator::Limit(Uint32 n) {
  /* LIMIT trailer entry: cap the CTE result to n groups, selected
   * under the OrderBy() spec (or arbitrarily without one).  Capped at
   * 2^26 - 1 by the single-word encoding. */
  if (n > 0x03FFFFFF) {
    SetError(kErrInvalidAggNo);
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpLimit) << 26 |
    (n & 0x03FFFFFF);
  return true;
}

bool NdbAggregator::DropZeroCountGroups(Uint32 agg_id) {
  /* Empty-group trailer for a grouped CTE aggregation program (D-4):
   * the owner node erases every group whose COUNT in slot agg_id is 0
   * after the CTE redistribute, before the groups become visible.
   * agg_id must already be a Count() slot.  Declarative: no per-row
   * work. */
  if (agg_id >= MAX_AGGREGATION_OP_SIZE || agg_ops_[agg_id] != kOpCount) {
    SetError(kErrInvalidAggNo);
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
    (kOpDropZeroCount) << 26 |
    (agg_id & 0xFFFF);
  return true;
}

/* The bytes typical_record_bytes() counts for a value of a column of
 * type `type` whose declared size, length prefix included, is
 * `declared`: a variable-length string at most kTypicalStringBytes past
 * its length prefix, any other value (CHAR and BINARY are sent at their
 * declared size) at its declared size. */
static Uint32 typicalValueBytes(Uint32 type, Uint32 declared) {
  Uint32 prefix = 0;
  switch (type) {
    case NdbDictionary::Column::Varchar:
    case NdbDictionary::Column::Varbinary:
      prefix = 1;
      break;
    case NdbDictionary::Column::Longvarchar:
    case NdbDictionary::Column::Longvarbinary:
      prefix = 2;
      break;
    default:
      return declared;
  }
  const Uint32 typical = prefix + NdbAggregator::kTypicalStringBytes;
  return declared < typical ? declared : typical;
}

void NdbAggregator::addGroupByKeyBytes(Uint32 type, Uint32 declared) {
  const Uint32 typical = typicalValueBytes(type, declared);
  gb_key_bytes_ += sizeof(AttributeHeader) + ((declared + 3) & ~3U);
  gb_key_bytes_typical_ += sizeof(AttributeHeader) + ((typical + 3) & ~3U);
}

void NdbAggregator::groupByKeyType(Uint32 i, Uint32* type,
                                   Uint32* declared) const {
  const NdbDictionary::Column* col = gb_columns_[i];
  *type = static_cast<Uint32>(col->getType());
  *declared = static_cast<Uint32>(col->getSizeInBytes());
  if (gb_substr_pos_[i] != 0) {
    /* The rule the data node uses for the key (publishGBTypes).  A
     * column that cannot have a SUBSTRING came with a program given to
     * initForResults, and keeps its own type. */
    NdbSqlUtil::SubstrType key_type;
    if (NdbSqlUtil::substr_result_type(*type, *declared, col->getCharset(),
                                       gb_substr_len_[i], &key_type)) {
      *type = key_type.typeId;
      *declared = key_type.lb + key_type.maxPayload;
    }
  } else if (gb_extract_unit_[i] != AGG_GB_EXTRACT_NONE &&
             *type == NDB_TYPE_DATE) {
    /* The rule the data node uses for the key (publishGBTypes).  A
     * column that is not a DATE came with a program given to
     * initForResults, and keeps its own type. */
    *type = NDB_TYPE_UNSIGNED;
    *declared = sizeof(Uint32);
  }
}

bool NdbAggregator::groupBySubstrColumn(const NdbDictionary::Column* col,
                                        Uint32 col_id, Uint32 pos,
                                        Uint32 len) {
  if (pos == 0 || pos > 0xFFFF || len > 0xFFFF) {
    SetError(kErrSubstrRange);
    return false;
  }
  NdbSqlUtil::SubstrType key_type;
  if (!NdbSqlUtil::substr_result_type(
          static_cast<Uint32>(col->getType()),
          static_cast<Uint32>(col->getSizeInBytes()), col->getCharset(),
          len, &key_type)) {
    SetError(kErrSubstrColumn);
    return false;
  }
  if (!HasGroupByRoom()) return false;
  /* The GROUP BY word names the column.  Finalize() adds the
   * kOpGroupKeySubstr words: the GROUP BY words of all columns come
   * first in the program. */
  buffer_[curr_prog_pos_++] =
      (col_id << 16) | (col->getType() & AGG_GB_COL_TYPE_MASK);

  gb_col_ids_[n_gb_cols_] = col_id;
  gb_columns_[n_gb_cols_] = col;
  gb_substr_pos_[n_gb_cols_] = static_cast<Uint16>(pos);
  gb_substr_len_[n_gb_cols_] = static_cast<Uint16>(len);
  uses_group_key_substr_ = true;
  n_gb_cols_++;
  addGroupByKeyBytes(key_type.typeId, key_type.lb + key_type.maxPayload);

  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }
  return true;
}

bool NdbAggregator::GroupBySubstr(const char* name, Uint32 pos, Uint32 len) {
  if (name == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(name);
  if (col == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  return groupBySubstrColumn(col, static_cast<Uint32>(col->getAttrId()), pos,
                             len);
}

bool NdbAggregator::GroupBySubstr(Int32 col_id, Uint32 pos, Uint32 len) {
  if (col_id & AGG_LINKED_COL_FLAG) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(col_id);
  if (col == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  return groupBySubstrColumn(col, static_cast<Uint32>(col->getAttrId()), pos,
                             len);
}

bool NdbAggregator::GroupByLinkedSubstr(Uint32 position,
                                        const NdbDictionary::Column *parentCol,
                                        Uint32 pos, Uint32 len) {
  if (parentCol == nullptr || position >= AGG_LINKED_COL_FLAG) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  return groupBySubstrColumn(parentCol, position | AGG_LINKED_COL_FLAG, pos,
                             len);
}

bool NdbAggregator::groupByExtractColumn(const NdbDictionary::Column* col,
                                         Uint32 col_id, Uint32 unit) {
  if (unit != AGG_GB_EXTRACT_YEAR) {
    SetError(kErrExtractUnit);
    return false;
  }
  if (col->getType() != NdbDictionary::Column::Date) {
    SetError(kErrExtractColumn);
    return false;
  }
  if (!HasGroupByRoom()) return false;
  /* The GROUP BY word names the column.  Finalize() adds the
   * kOpGroupKeyExtract word: the GROUP BY words of all columns come
   * first in the program. */
  buffer_[curr_prog_pos_++] =
      (col_id << 16) | (col->getType() & AGG_GB_COL_TYPE_MASK);

  gb_col_ids_[n_gb_cols_] = col_id;
  gb_columns_[n_gb_cols_] = col;
  gb_extract_unit_[n_gb_cols_] = static_cast<Uint16>(unit);
  uses_group_key_extract_ = true;
  n_gb_cols_++;
  addGroupByKeyBytes(NDB_TYPE_UNSIGNED, sizeof(Uint32));

  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }
  return true;
}

bool NdbAggregator::GroupByExtract(const char* name, Uint32 unit) {
  if (name == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(name);
  if (col == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  return groupByExtractColumn(col, static_cast<Uint32>(col->getAttrId()),
                              unit);
}

bool NdbAggregator::GroupByExtract(Int32 col_id, Uint32 unit) {
  if (col_id & AGG_LINKED_COL_FLAG) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(col_id);
  if (col == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  return groupByExtractColumn(col, static_cast<Uint32>(col->getAttrId()),
                              unit);
}

bool NdbAggregator::GroupByLinkedExtract(
    Uint32 position, const NdbDictionary::Column *parentCol, Uint32 unit) {
  if (parentCol == nullptr || position >= AGG_LINKED_COL_FLAG) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  return groupByExtractColumn(parentCol, position | AGG_LINKED_COL_FLAG,
                              unit);
}

bool NdbAggregator::GroupBy(const char* name) {
  if (name == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(name);
  if (col == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  NdbDictionary::Column::Type type = col->getType();
  if (type == NdbDictionary::Column::Blob ||
      type == NdbDictionary::Column::Text) {
    SetError(kErrUnSupportedColumn);
    return false;
  }
  Int32 col_id = col->getAttrId();
  if (!HasGroupByRoom()) return false;
  buffer_[curr_prog_pos_++] =
      (col_id << 16) | (col->getType() & AGG_GB_COL_TYPE_MASK);

  addGroupByKeyBytes(col->getType(),
                     static_cast<Uint32>(col->getSizeInBytes()));

  gb_col_ids_[n_gb_cols_] = col_id;
  gb_columns_[n_gb_cols_] = col;
  n_gb_cols_++;

  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }

  return true;
}

bool NdbAggregator::GroupBy(Int32 col_id) {
  if (col_id & AGG_LINKED_COL_FLAG) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  const Int32 raw_col_id = col_id & ~AGG_LINKED_COL_FLAG;

  const NdbDictionary::Column* col = table_impl_->getColumn(raw_col_id);
  if (col == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  if (col != nullptr) {
    NdbDictionary::Column::Type type = col->getType();
    if (type == NdbDictionary::Column::Blob ||
        type == NdbDictionary::Column::Text) {
      SetError(kErrUnSupportedColumn);
      return false;
    }
  }

  if (!HasGroupByRoom()) return false;
  buffer_[curr_prog_pos_++] = raw_col_id << 16;

  addGroupByKeyBytes(col->getType(),
                     static_cast<Uint32>(col->getSizeInBytes()));
  if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }

  gb_columns_[n_gb_cols_] = col;
  n_gb_cols_++;

  return true;
}

bool NdbAggregator::GroupByLinked(Uint32 position,
                                  const NdbDictionary::Column *parentCol) {
  if (parentCol == nullptr) {
    SetError(kErrInvalidColumnId);
    return false;
  }
  /* As GroupBy(): a BLOB or TEXT column cannot be a group key. */
  NdbDictionary::Column::Type type = parentCol->getType();
  if (type == NdbDictionary::Column::Blob ||
      type == NdbDictionary::Column::Text) {
    SetError(kErrUnSupportedColumn);
    return false;
  }
  Uint32 col_id = position | AGG_LINKED_COL_FLAG;
  if (!HasGroupByRoom()) return false;
  buffer_[curr_prog_pos_++] =
      (col_id << 16) | (parentCol->getType() & AGG_GB_COL_TYPE_MASK);

  addGroupByKeyBytes(parentCol->getType(),
                     static_cast<Uint32>(parentCol->getSizeInBytes()));
  if (parentCol->getStorageType() == NDB_STORAGETYPE_DISK) {
    disk_columns_ = true;
  }

  gb_columns_[n_gb_cols_] = parentCol;
  n_gb_cols_++;
  return true;
}

bool NdbAggregator::EmbeddedInterp(Uint32 embedded_length) {
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
      (kOpEmbeddedInterp << 26) | (embedded_length & 0xFFFF);
  return true;
}

bool NdbAggregator::EmitEmbeddedWord(Uint32 word) {
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] = word;
  return true;
}

bool NdbAggregator::Skip(Uint32 skip_count) {
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] = (kOpSkip << 26) | (skip_count & 0xFFFF);
  return true;
}

bool NdbAggregator::SetRegNull(Uint32 reg_id) {
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
      (kOpSetRegNull << 26) | ((reg_id & 0x0F) << 16);
  return true;
}

bool NdbAggregator::RepeatAgg(Uint32 agg_id, Uint32 reg_id) {
  if (agg_id >= MAX_AGGREGATION_OP_SIZE) {
    SetError(kErrInvalidAggNo);
    return false;
  }
  if (agg_ops_[agg_id] == kOpUnknown) {
    SetError(kErrAggNoUsed);
    return false;
  }
  if (reg_id >= kRegTotal) {
    SetError(kErrInvalidRegNo);
    return false;
  }
  /* A later CASE arm updates the slot of the first arm with the same
   * aggregate, so it gets the type checks of that aggregate: SUM and AVG
   * refuse a string or temporal value, as Sum() and Avg() do.  A string
   * MIN / MAX slot holds a pointer to the data node's copy of the value,
   * compared in the type and collation of the column, so the arms must
   * all be strings of one type and collation, or none of them a string.
   * CHAR arms may differ in size: string results compare with
   * NdbSqlUtil::getStringResultCmp, which takes two CHAR lengths. */
  const Uint32 op = agg_ops_[agg_id];
  const Uint32 type = reg_types_[reg_id];
  if (op == kOpSum || op == kOpAvg) {
    if (isStringType(type)) {
      SetError(kErrUnsupportedStringOperation);
      return false;
    }
    if (isTemporalType(type)) {
      SetError(kErrUnsupportedTemporalOperation);
      return false;
    }
  } else if (op == kOpMin || op == kOpMax) {
    const NdbDictionary::Column* first = agg_columns_[agg_id];
    const NdbDictionary::Column* col = reg_columns_[reg_id];
    const bool first_is_string =
        first != nullptr && isStringType(first->getType());
    if (first_is_string != isStringType(type) ||
        (first_is_string &&
         (col == nullptr || col->getType() != first->getType() ||
          col->getCharset() != first->getCharset()))) {
      SetError(kErrMixedStringCaseArms);
      return false;
    }
    /* The slot keeps the value of whichever arm wins, so Finalize counts
     * its string result at the widest arm. */
    if (first_is_string) {
      const Uint32 bytes = static_cast<Uint32>(col->getSizeInBytes());
      if (bytes > agg_arm_bytes_[agg_id]) {
        agg_arm_bytes_[agg_id] = bytes;
      }
    }
  }
  if (!HasRoom(1)) return false;
  buffer_[curr_prog_pos_++] =
      (agg_ops_[agg_id]) << 26 | (reg_id & 0x0F) << 16 | agg_id;
  return true;
}

bool NdbAggregator::Finalize() {
  if (curr_prog_pos_ == PROGRAM_HEADER_SIZE) {
    SetError(kErrEmptyProgram);
    return false;
  }
  if (finalized_) {
    SetError(kErrAlreadyFinalized);
    return false;
  }
  if (uses_group_key_substr_ && !gb_substr_words_added_) {
    /* GroupBySubstr: tell the data node which keys are a SUBSTRING of
     * their column.  The words are declarative, so they may follow the
     * instructions; once only, should Finalize() fail and run again. */
    for (Uint32 i = 0; i < n_gb_cols_; i++) {
      if (gb_substr_pos_[i] == 0) {
        continue;
      }
      if (!HasRoom(2)) return false;
      buffer_[curr_prog_pos_++] = aggGroupKeySubstrWord(
          AGG_GB_SUBSTR_PART_POS, i, gb_substr_pos_[i]);
      if (gb_substr_len_[i] != 0) {
        buffer_[curr_prog_pos_++] = aggGroupKeySubstrWord(
            AGG_GB_SUBSTR_PART_LEN, i, gb_substr_len_[i]);
      }
    }
    gb_substr_words_added_ = true;
  }
  if (uses_group_key_extract_ && !gb_extract_words_added_) {
    /* GroupByExtract: tell the data node which keys are a part of the
     * date in their column, as for a SUBSTRING above. */
    for (Uint32 i = 0; i < n_gb_cols_; i++) {
      if (gb_extract_unit_[i] == AGG_GB_EXTRACT_NONE) {
        continue;
      }
      if (!HasRoom(1)) return false;
      buffer_[curr_prog_pos_++] =
          aggGroupKeyExtractWord(i, gb_extract_unit_[i]);
    }
    gb_extract_words_added_ = true;
  }
  instructions_length_ = curr_prog_pos_;
  if (instructions_length_ >= MAX_AGG_PROGRAM_WORD_SIZE) {
    SetError(kErrTooBigProgram);
    return false;
  }

  buffer_[0] = (0x0721) << 16 | curr_prog_pos_;
  buffer_[1] = n_gb_cols_ << 16 | n_agg_results_;
  buffer_[2] = PUSHDOWN_AGGREGATION_VERSION;

  // prog[3] carries the flag bits (AGG_PROG_FLAG_*); [4..7] reserved 0.
  buffer_[3] = reusable_program_ ? AGG_PROG_FLAG_REUSABLE : 0;
  buffer_[4] = 0;
  buffer_[5] = 0;
  buffer_[6] = 0;
  buffer_[7] = 0;

  if (n_gb_cols_) {
    if (n_gb_cols_ >= MAX_AGG_N_GROUPBY_COLS) {
      SetError(kErrTooManyGroupbyCols);
      return false;
    }
    setupGroupByCompare();
  }
  if (single_row_mode_ && (n_agg_results_ != 0 || n_gb_cols_ == 0)) {
    /* The single-row CTE projection contract is GROUP BY columns only:
     * at least one projected column and zero aggregate slots. */
    SetError(n_gb_cols_ == 0 ? kErrEmptyProgram : kErrTooManyAggResult);
    return false;
  }
  if (n_agg_results_ == 0) {
    if (!single_row_mode_) {
      SetError(kErrEmptyAggResult);
      return false;
    }
    /* Single-row CTE projection program: the materialized "group" IS
     * the row (key-only group record); there are no aggregate slots
     * and hence no result-side accumulator array. */
  } else if (n_agg_results_ >= MAX_AGG_N_RESULTS) {
    SetError(kErrTooManyAggResult);
    return false;
  } else {
    agg_results_ = new AggResItem[n_agg_results_];
    Uint32 i = 0;
    while (i < n_agg_results_) {
      if (agg_ops_[i] == kOpCount) {
        agg_results_[i].type = NDB_TYPE_BIGINT;
        agg_results_[i].is_unsigned = 1;
        agg_results_[i].is_null = false;
        agg_results_[i].value.val_uint64 = 0;
      } else {
        agg_results_[i].type = NDB_TYPE_UNDEFINED;
        agg_results_[i].is_unsigned = false;
        agg_results_[i].is_null = true;
        agg_results_[i].value.val_int64 = 0;
      }
      i++;
    }
  }

  // The values of one group: the fixed slots, then for each string
  // MIN/MAX a length word and the padded column value.
  // getSizeInBytes() includes VARCHAR length prefixes.  A MIN/MAX over a
  // CASE counts at its widest arm (agg_arm_bytes_), whichever arm wins.
  Uint32 value_bytes = sizeof(AggResItem) * n_agg_results_;
  Uint32 value_bytes_typical = value_bytes;
  for (Uint32 i = 0; i < n_agg_results_; i++) {
    const NdbDictionary::Column *col = agg_columns_[i];
    if ((agg_ops_[i] == kOpMin || agg_ops_[i] == kOpMax) &&
        col != nullptr && isStringType(col->getType())) {
      Uint32 bytes = static_cast<Uint32>(col->getSizeInBytes());
      if (bytes < agg_arm_bytes_[i]) {
        bytes = agg_arm_bytes_[i];
      }
      const Uint32 typical = typicalValueBytes(col->getType(), bytes);
      value_bytes += sizeof(Uint32) + ((bytes + 3) & ~3U);
      value_bytes_typical += sizeof(Uint32) + ((typical + 3) & ~3U);
    }
  }

  // A result record carries a group's key and values with 16-bit byte
  // lengths, so a group whose key or values can need more, at the
  // declared column sizes, could not be sent: the data node would fail
  // the query when it met one.  A group larger than the data node's
  // batch target (MAX_AGG_RESULT_BATCH_BYTES) is sent in a record of its
  // own, and the API's receive buffers grow to take it.  The data node
  // keeps a group's key and slots in one 32 KB query memory chunk and
  // fails an actual group that does not fit with 1873, a permanent
  // error; declared sizes cannot tell that, so it is not checked here
  // (a GROUP BY key declared over 32 KB usually holds short values).
  // No memory to release here: the destructor does it.
  if (gb_key_bytes_ > MAX_AGG_GROUP_KEY_BYTES) {
    SetError(kErrTooBigGroupKey);
    return false;
  }
  if (value_bytes > MAX_AGG_GROUP_VALUE_BYTES) {
    SetError(kErrTooBigResult);
    return false;
  }
  typical_record_bytes_ =
      (RESULT_HEADER_SIZE + RESULT_ITEM_HEADER_SIZE) * sizeof(Uint32) +
      gb_key_bytes_typical_ + value_bytes_typical;
  finalized_ = true;
  return true;
}

void NdbAggregator::PrepareResults() {
  if (n_gb_cols_) {
    /* The groups in GBHashEntryCmp order, as the std::map this merge
     * replaced returned them.  With byte comparison an 8-byte prefix of
     * the key, read big-endian, orders like memcmp; equal prefixes fall
     * back to the full comparison. */
    const GBHashEntryCmp cmp(gb_cmp_);
    const Uint32 n = static_cast<Uint32>(groups_.size());
    result_order_.resize(n);
    for (Uint32 i = 0; i < n; i++) result_order_[i] = i;
    const bool binary = gb_cmp_ == nullptr || gb_cmp_->n_cols == 0 ||
                        gb_cmp_->all_binary_cmp;
    if (binary) {
      std::vector<std::pair<Uint64, Uint32>> keyed(n);
      for (Uint32 i = 0; i < n; i++) {
        const MergeGroup& g = groups_[i];
        Uint64 prefix = 0;
        const Uint32 len = g.key_len < 8 ? g.key_len : 8;
        for (Uint32 b = 0; b < len; b++) {
          prefix |= Uint64(static_cast<unsigned char>(g.rec[b]))
                    << (56 - 8 * b);
        }
        keyed[i] = std::make_pair(prefix, i);
      }
      std::sort(keyed.begin(), keyed.end(),
                [&](const std::pair<Uint64, Uint32>& a,
                    const std::pair<Uint64, Uint32>& b) {
                  if (a.first != b.first) return a.first < b.first;
                  return cmp(group_key(a.second), group_key(b.second));
                });
      for (Uint32 i = 0; i < n; i++) result_order_[i] = keyed[i].second;
    } else {
      std::sort(result_order_.begin(), result_order_.end(),
                [&](Uint32 a, Uint32 b) {
                  return cmp(group_key(a), group_key(b));
                });
    }
    result_pos_ = 0;
  } else if (agg_results_ != nullptr) {
    // RONDB-831 (scalar analog): COUNT() over zero rows must read 0, not
    // NULL.  The GROUP BY path applies this fixup at group-insert time
    // (see the "RONDB-831" block in iterate()); the scalar (no-GROUP-BY)
    // result record is simply the pre-initialised agg_results_ array,
    // whose every slot starts is_null=true.  When the kernel sends no
    // scalar group at all — e.g. a main scalar aggregation reading an
    // EMPTY CTE_SCAN that materialised to zero rows (D16) — that NULL
    // state survives to FetchResultRecord.  SUM / MIN / MAX correctly
    // surface NULL on empty input, but COUNT must surface 0.
    for (Uint32 i = 0; i < n_agg_results_; i++) {
      if (agg_ops_[i] == kOpCount &&
          (agg_results_[i].is_null ||
           agg_results_[i].type == NDB_TYPE_UNDEFINED)) {
        agg_results_[i].type = NDB_TYPE_BIGINT;
        agg_results_[i].is_unsigned = 1;
        agg_results_[i].is_null = false;
        agg_results_[i].value.val_uint64 = 0;
      }
    }
  }
  finished_ = true;
}

NdbAggregator::ResultRecord NdbAggregator::FetchResultRecord() {
  assert(finished_);
  if (!finished_) {
    return ResultRecord(nullptr, {nullptr, 0}, {nullptr, 0}, true);
  }

  if (n_gb_cols_) {
    if (result_pos_ < result_order_.size()) {
      const Uint32 g = result_order_[result_pos_++];
      return ResultRecord(this, group_key(g), group_result(g), false);
    }
  } else {
    if (!result_record_fetched_) {
      result_record_fetched_ = true;
      return ResultRecord(this, {nullptr, 0},
          {reinterpret_cast<char*>(agg_results_),
           static_cast<Uint32>(n_agg_results_ * sizeof(AggResItem))},
                          false);
    }
  }
  return ResultRecord(nullptr, {nullptr, 0}, {nullptr, 0}, true);
}

NdbAggregator::Column NdbAggregator::ResultRecord::FetchGroupbyColumn() {
  if (aggregator_->n_gb_cols() == 0) {
    return Column(0, NdbDictionary::Column::Undefined,
                  0, true, nullptr, true);
  }
  if (curr_group_pos_ == group_records_.len) {
    return Column(0, NdbDictionary::Column::Undefined,
                  0, true, nullptr, true);
  }
  assert(curr_group_pos_ < group_records_.len);
  AttributeHeader header(
      *reinterpret_cast<Uint32*>(group_records_.ptr + curr_group_pos_));
  curr_group_pos_ += sizeof(AttributeHeader);

  Uint32 id = header.getAttributeId();
  Uint32 byte_size = header.getByteSize();

  /* Determine column type.  gb_columns_[] has the authoritative column
     definition for each GROUP BY column — for local columns it points
     into the leaf table's dictionary, for linked columns it points into
     the ancestor table's dictionary (set via GroupByLinked / initForResults).
     Fall back to leaf table lookup only when gb_columns_ is not set. */
  Uint32 gb_idx = curr_gb_col_index_++;
  const NdbDictionary::Column *gb_col =
      (gb_idx < MAX_AGG_N_GROUPBY_COLS)
          ? aggregator_->gb_columns_[gb_idx] : nullptr;
  NdbDictionary::Column::Type type;
  if (gb_col != nullptr) {
    /* The type of the key: the column's, a Varchar / Longvarchar when
     * the key is a SUBSTRING of the column (GroupBySubstr), or an
     * Unsigned when it is a part of its date (GroupByExtract). */
    Uint32 key_type = 0;
    Uint32 declared = 0;
    aggregator_->groupByKeyType(gb_idx, &key_type, &declared);
    type = static_cast<NdbDictionary::Column::Type>(key_type);
  } else {
    const NdbDictionary::Column *col =
        aggregator_->table_impl()->getColumn(id);
    type = (col != nullptr) ? col->getType()
                            : NdbDictionary::Column::Undefined;
  }

  bool is_null = header.isNULL();
  Uint32 word_size = header.getDataSize() * sizeof(Int32);
  char* ptr = is_null ? nullptr : group_records_.ptr + curr_group_pos_;
  if (is_null) {
    assert(byte_size == 0 && ptr == nullptr);
  }

  Column column(id, type, byte_size, is_null, ptr, false);
  curr_group_pos_ += word_size;
  return column;
}

NdbAggregator::Result NdbAggregator::ResultRecord::FetchAggregationResult() {
  if (curr_result_pos_ == result_records_.len) {
    return Result(nullptr, true);
  }
  assert(curr_result_pos_ < result_records_.len);
  Result result(
      reinterpret_cast<AggResItem*>(result_records_.ptr + curr_result_pos_),
      false);
  curr_result_pos_ += sizeof(AggResItem);

  return result;
}

#define sint3korr(A)  ((Int32) ((((Uint8) (A)[2]) & 128) ? \
                                  (((Uint32) 255L << 24) | \
                                  (((Uint32) (Uint8) (A)[2]) << 16) |\
                                  (((Uint32) (Uint8) (A)[1]) << 8) | \
                                   ((Uint32) (Uint8) (A)[0])) : \
                                 (((Uint32) (Uint8) (A)[2]) << 16) |\
                                 (((Uint32) (Uint8) (A)[1]) << 8) | \
                                  ((Uint32) (Uint8) (A)[0])))

#define uint3korr(A)  (Uint32) (((Uint32) ((Uint8) (A)[0])) +\
                                  (((Uint32) ((Uint8) (A)[1])) << 8) +\
                                  (((Uint32) ((Uint8) (A)[2])) << 16))

Int32 NdbAggregator::Column::data_medium() {
	return sint3korr(ptr_);
}
Uint32 NdbAggregator::Column::data_umedium() {
	return uint3korr(ptr_);
}
bool NdbAggregator::VectorSearch(const char* name,
                                 const float* vec, Uint32 dims,
                                 Uint32 top_n) {
  buffer_[1] = n_gb_cols_ << 16 | n_agg_results_;
  buffer_[2] = PUSHDOWN_AGGREGATION_VERSION;

  buffer_[3] = 0x80000000;

  Uint32 type = 0;
  Uint32 metric = 0;
  buffer_[4] = ((type & 0xFF) << 24) | ((metric & 0xFF) << 16) | (dims & 0xFFFF);

  if (name == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  const NdbDictionary::Column* col = table_impl_->getColumn(name);
  if (col == nullptr) {
    SetError(kErrInvalidColumnName);
    return false;
  }
  NdbDictionary::Column::Type col_type = col->getType();
  if (col_type != NDB_TYPE_LONGVARBINARY) {
    SetError(kErrUnSupportedColumn);
    return false;
  }

  // if (col->getStorageType() == NDB_STORAGETYPE_DISK) {
  //   disk_columns_ = true;
  // }

  Int32 col_id = col->getAttrId();
  assert((col_id & 0xFFFF0000) == 0);
  Uint32 vec_size_in_bytes = dims * sizeof(float);
  buffer_[5] = ((col_id & 0xFFFF) << 16) | (top_n & 0xFFFF);
  buffer_[6] = vec_size_in_bytes;
  curr_prog_pos_ = 7;

  if (curr_prog_pos_ + dims >= MAX_VEC_SEARCH_PROGRAM_WORD_SIZE) {
    SetError(kErrTooBigProgram);
    return false;
  }

  memcpy(&buffer_[curr_prog_pos_], vec, dims * sizeof(float));
  curr_prog_pos_ += dims;

  // 0x0721: magic number identifying this as a pushdown aggregation program
  buffer_[0] = (0x0721) << 16 | curr_prog_pos_;

  instructions_length_ = curr_prog_pos_;
  vec_top_n_ = top_n;
  if (vec_result_) {
    while (!vec_result_->empty()) {
      VectorSearchResult* ptr = vec_result_->top();
      vec_result_->pop();
      delete ptr;
    }
    delete vec_result_;
    vec_result_ = nullptr;
  }
  vec_result_ = new std::priority_queue<VectorSearchResult*,
    std::vector<VectorSearchResult*>,
    ByDistance>;
  type_ = kVectorSearch;
  finalized_ = true;
  return true;
}

bool NdbAggregator::VecProcessRes(NdbRecAttr** userAttrs, Uint32 n_userAttrs,
                                  NdbRecAttr* vecDistanceAttr) {
  // fprintf(stderr, "  Receive a result from 1 fragment, "
  //         "pk: %d, distance: %lf, n_userAttrs: %u\n",
  //     (userAttrs[0])->int32_value(), vecDistanceAttr->double_value(),
  //     n_userAttrs);

  VectorSearchResult* result = new VectorSearchResult(
                                   vecDistanceAttr->double_value(),
                                   n_userAttrs, userAttrs);
  vec_result_->push(result);
  if (vec_result_->size() > vec_top_n_) {
    delete vec_result_->top();
    vec_result_->pop();
  }
  return true;
}

bool NdbAggregator::VecPrepareResults(NdbRecAttr** userAttrs, Uint32 n_userAttrs) {
  while (!vec_result_->empty()) {
    VectorSearchResult* result = vec_result_->top();
    vec_result_final_.push_back(result);
    vec_result_->pop();
  }
  userAttrs_ = userAttrs;
  n_userAttrs_ = n_userAttrs;
  results_prepared_ = true;
  results_left_ = vec_result_final_.size();
  return true;
}

bool NdbAggregator::VecFetchNextResult() {
  if (results_prepared_ && results_left_ > 0) {
    VectorSearchResult* result = vec_result_final_[results_left_ - 1];
    for (Uint32 i = 0; i < n_userAttrs_; i++) {
      userAttrs_[i] =  result->attrs_[i];
    }
    results_left_--;
    return true;
  } else {
    return false;
  }
}
