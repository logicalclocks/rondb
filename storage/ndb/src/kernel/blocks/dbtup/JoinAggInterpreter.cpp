/*
 * Copyright (c) 2025, 2026, Hopsworks and/or its affiliates.
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.
 *
 * This program is also distributed with certain software (including
 * but not limited to OpenSSL) that is licensed under separate terms,
 * as designated in a particular file or component or in included license
 * documentation.  The authors of MySQL hereby grant you an additional
 * permission to link the program and your derivative works with the
 * separately licensed software that they have included with MySQL.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License, version 2.0, for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
 */

#include <algorithm>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <utility>

#define DBTUP_C
#include "signaldata/TransIdAI.hpp"
#include "include/my_byteorder.h"
#include "JoinAggInterpreter.hpp"
#include "DbtupJitGlue.hpp"
#include "InterpreterCommonOp.hpp"
#include "TypedRegisterOps.hpp"
#include "util/require.h"
#include "decimal.h"
#include "Dbtup.hpp"
#include <CteLinkedAttr.hpp>
#include "my_sys.h"
#include "../dblqh/Dblqh.hpp"
#include "../dblqh/JoinAggregationState.hpp"
#include <NdbSqlUtil.hpp>
#include <Interpreter.hpp>

#define JAM_FILE_ID 568
// ATTR_READ_BUF_WORD_SIZE + g_attr_read_buf_len_ /
// g_result_header_size_ / g_result_header_size_per_group_ moved to
// AggInterpreterBase in Step 3a-A.

/*
 * Debug macros
 */
#if (defined(VM_TRACE) || defined(ERROR_INSERT))
#undef DEBUG_PA_INTERP
#define DEBUG_AGG 1
//#define DEBUG_CTE 1
#endif
#define DEBUG_PA_INTERP_PART_ID 0

#ifdef DEBUG_CTE
#define DEB_CTE(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_CTE(arglist) do { } while (0)
#endif

#ifdef DEBUG_AGG
#define DEB_AGG(arglist) do { g_eventLogger->info arglist ; } while (0)
#else
#define DEB_AGG(arglist) do { } while (0)
#endif

#ifdef DEBUG_PA_INTERP
#define PA_INTERP_TRACE(part_id, format, ...) \
  do {\
    if ((part_id == DEBUG_PA_INTERP_PART_ID)) {\
      g_eventLogger->info("[PA_INTERP_TRACE] " format, ##__VA_ARGS__); \
    }\
  } while (0)
#else
#define PA_INTERP_TRACE(part_id, format, ...) {}
#endif

/*
 * Numeric / type aggregation kernels (TypeSupported, IsUnsigned,
 * AlignedType, PrintValue, Sum/SumBigint/SumDouble, Max/MaxBigint/MaxDouble,
 * Min/MinBigint/MinDouble, Count) live in the shared base class
 * AggInterpreterBase (AggInterpreterBase.{hpp,cpp}) and are reached here via
 * inherited name lookup.  See agg_interpreter_unification_plan.md, Step 1.
 */

static void extractAggOps(const Uint32* prog, Uint32 prog_len,
                          Uint32 agg_prog_start_pos,
                          Uint8* agg_ops, Uint32 n_agg_results,
                          const Uint16* avg_hidden_map,
                          Uint32 n_visible_results);

bool JoinAggInterpreter::Init(const Uint32* prog) {
  if (m_inited) {
    return true;
  }
  require(prog != nullptr);

  /* Step 3 Cand-A: peek the program header.  A malformed header fails
   * Init.  Version mismatch returns true without setting m_inited so
   * ProcessRec rejects on entry. */
  bool compatible = true;
  if (!peekProgramHeader(prog, &compatible)) return false;
  if (!compatible) return true;

  /* m_buf_block carve.  m_prog_buf right-sized to m_prog_len,
   * m_gb_cols_buf / m_gb_types right-sized to m_n_gb_cols (skipped
   * when n_gb_cols == 0).  m_agg_results_buf and m_cached_agg_ops
   * stay MAX-sized: setTotalAggResults can override m_n_agg_results
   * upward after Init for multi-leaf queries, and the buffers must
   * still fit.  m_gb_map_buf is always allocated (JoinAgg needs
   * scalar-CTE redistribute paths to land entries even with
   * n_gb_cols == 0).  The program words are followed by its
   * instruction-start bitmap.  The header counts are not checked yet:
   * n_gb_cols is bounded here, a program with larger counts is rejected
   * right below. */
  if (m_buf_block == nullptr) {
    /* Tail layout: [Uint16 avg-hidden map, MAX entries] then
     * [Uint8 cached-agg-ops, MAX entries].  The Uint16 array comes
     * first so its 2-byte alignment is inherited from the block. */
    char* tail = initBufBlock(
        /*prog_words=*/m_prog_len + insnStartWords(m_prog_len),
        /*n_gb_cols_alloc=*/
        std::min(m_n_gb_cols, Uint32(MAX_AGG_N_GROUPBY_COLS)),
        /*n_agg_results_alloc=*/MAX_AGG_N_RESULTS,
        /*alloc_gb_map=*/true,
        /*extra_tail_bytes=*/MAX_AGG_N_RESULTS *
            (sizeof(Uint16) + sizeof(Uint8)));
    if (tail == nullptr) {
      g_eventLogger->error("Alloc mem for JoinAggInterpreter buffers failed");
      return false;
    }
    require((reinterpret_cast<uintptr_t>(tail) & 1) == 0);
    m_avg_hidden_map = reinterpret_cast<Uint16*>(tail);
    m_cached_agg_ops = reinterpret_cast<Uint8*>(
        tail + MAX_AGG_N_RESULTS * sizeof(Uint16));
  }
  if (!checkInitProgram(prog, "JoinAggInterpreter")) {
    return false;
  }

  /* Common post-allocation steps. */
  initSharedAfterAlloc(prog);

  /* kOpAvg hidden-slot assignment (cte_avg_plan.md).  Walk the agg
   * program once: each kOpAvg's visible dst slot gets a hidden COUNT
   * companion appended AFTER the header's slot count, so visible
   * positions stay stable for every position-indexed consumer.
   * m_n_agg_results becomes the TOTAL (layout / merge / redistribute
   * width); m_n_visible_results (set by initSharedAfterAlloc) keeps
   * the header count for the CTE emission paths. */
  for (Uint32 i = 0; i < MAX_AGG_N_RESULTS; i++) {
    m_avg_hidden_map[i] = AVG_NO_HIDDEN;
  }
  {
    Uint32 n_avg = 0;
    Uint32 scan_pos = m_agg_prog_start_pos;
    bool bad_avg = false;
    while (scan_pos < m_prog_len) {
      Uint32 word = m_prog[scan_pos++];
      Uint8 op = (word & 0xFC000000) >> 26;
      switch (op) {
        case kOpAvg: {
          Uint32 dst = word & 0x0000FFFF;
          if (dst >= m_n_visible_results ||
              m_avg_hidden_map[dst] != AVG_NO_HIDDEN ||
              m_n_visible_results + n_avg >= MAX_AGG_N_RESULTS) {
            bad_avg = true;
            break;
          }
          m_avg_hidden_map[dst] = (Uint16)(m_n_visible_results + n_avg);
          n_avg++;
          break;
        }
        case kOpOrderBy: {
          /* ORDER BY trailer entry (cte_orderby_limit_plan.md). */
          if (m_n_order_cols >= MAX_ORDER_COLS) {
            bad_avg = true;
            break;
          }
          OrderCol& oc = m_order_spec[m_n_order_cols];
          oc.is_agg = (word >> 25) & 1;
          oc.desc = (word >> 24) & 1;
          oc.idx = (Uint16)(word & 0xFFFF);
          if ((oc.is_agg && oc.idx >= m_n_visible_results) ||
              (!oc.is_agg && oc.idx >= m_n_gb_cols)) {
            bad_avg = true;
            break;
          }
          m_n_order_cols++;
          break;
        }
        case kOpLimit:
          /* LIMIT trailer entry.  Last one wins (the API emits one). */
          m_limit = word & 0x03FFFFFF;
          m_has_limit = true;
          break;
        case kOpDropZeroCount:
          /* Empty-group trailer entry (D-4): a visible COUNT slot,
           * checked to be a COUNT below. */
          if ((word & 0xFFFF) >= m_n_visible_results) {
            bad_avg = true;
            break;
          }
          m_drop_zero_slot = word & 0xFFFF;
          m_has_drop_zero = true;
          break;
        case kOpLoadCol: {
          Uint32 type = decodeLoadColType(word);
          if (type == NDB_TYPE_DECIMAL ||
              type == NDB_TYPE_DECIMALUNSIGNED) scan_pos++;
          break;
        }
        case kOpLoadConst:
          scan_pos += 2;
          break;
        case kOpEmbeddedInterp: {
          Uint32 emb_len = word & 0xFFFF;
          scan_pos += emb_len;
          break;
        }
        default:
          break;
      }
      if (bad_avg) break;
    }
    if (bad_avg) {
      g_eventLogger->error(
          "JoinAggInterpreter::Init: invalid kOpAvg program "
          "(dst out of range, duplicate dst, or slot cap exceeded)");
      return false;
    }
    if (n_avg > 0) {
      m_n_hidden_slots = n_avg;
      /* Extend the slot array with the hidden companions, initialised
       * like initSharedAfterAlloc does for the visible ones.  The
       * buffers are MAX-sized, so no reallocation. */
      for (Uint32 i = m_n_agg_results;
           i < m_n_agg_results + n_avg; i++) {
        m_agg_results[i].type = NDB_TYPE_UNDEFINED;
        m_agg_results[i].value.val_int64 = 0;
        m_agg_results[i].is_unsigned = false;
        m_agg_results[i].is_null = true;
      }
      m_n_agg_results += n_avg;
    }
  }

  /* Phase I.17: scalar aggregate (no GROUP BY) over empty input
   * must emit COUNT = 0 (not NULL) per MySQL semantics.  The
   * Count() handler at JoinAggInterpreter.cpp:522 lazy-initialises
   * a COUNT slot on the first row, which never runs on empty
   * input.  Pre-initialise every COUNT slot here so the scalar
   * emit path in Dblqh::cteScanEmitResults sees value=0,
   * is_null=false even when no rows were processed.  SUM / MIN /
   * MAX slots stay is_null=true to surface NULL on empty input.
   *
   * The walk below is intentionally targeted at kOpCount only —
   * cheaper than the full extractAggOps cache and runs once per
   * Init.  Other opcodes' length encoding mirrors extractAggOps. */
  if (m_n_gb_cols == 0 && m_n_agg_results > 0) {
    Uint32 scan_pos = m_agg_prog_start_pos;
    while (scan_pos < m_prog_len) {
      Uint32 word = m_prog[scan_pos++];
      Uint8 op = (word & 0xFC000000) >> 26;
      switch (op) {
        case kOpCount: {
          Uint32 agg_index = word & 0x0000FFFF;
          if (agg_index < m_n_agg_results) {
            m_agg_results[agg_index].type = NDB_TYPE_BIGINT;
            m_agg_results[agg_index].value.val_uint64 = 0;
            m_agg_results[agg_index].is_unsigned = true;
            m_agg_results[agg_index].is_null = false;
          }
          break;
        }
        case kOpAvg: {
          /* Scalar AVG over empty input: pre-init the hidden COUNT
           * companion to 0 so the finalize divide sees count == 0 and
           * yields NULL (MySQL AVG-over-empty).  The visible SUM slot
           * stays NULL like other SUM slots. */
          Uint32 dst = word & 0x0000FFFF;
          if (dst < m_n_visible_results &&
              m_avg_hidden_map[dst] != AVG_NO_HIDDEN) {
            AggResItem* c = &m_agg_results[m_avg_hidden_map[dst]];
            c->type = NDB_TYPE_BIGINT;
            c->value.val_uint64 = 0;
            c->is_unsigned = true;
            c->is_null = false;
          }
          break;
        }
        case kOpLoadCol: {
          Uint32 type = decodeLoadColType(word);
          if (type == NDB_TYPE_DECIMAL ||
              type == NDB_TYPE_DECIMALUNSIGNED) scan_pos++;
          break;
        }
        case kOpLoadConst:
          scan_pos += 2;
          break;
        case kOpEmbeddedInterp: {
          Uint32 emb_len = word & 0xFFFF;
          scan_pos += emb_len;
          break;
        }
        default:
          break;
      }
    }
  }

  /* A new group's COUNT slots start at 0 too: ProcessRec's group
   * prologue reads the per-slot ops cached here.  The interpreter's
   * Count() sets a COUNT slot on the group's first row even when the
   * value is NULL, but the JIT branches over COUNT on a NULL column
   * (nb_convert_loads in ndb_jit_bridge.c), so a group whose values
   * were all NULL kept an undefined slot, and a CTE consumer read
   * COUNT(col) as NULL instead of 0.  The API maps an undefined COUNT
   * to 0 (RONDB-831), but CTE results never pass through the API.
   * Multi-leaf programs overwrite the cache with the combined layout
   * in cacheMultiLeafAggOps.  m_agg_ops_cached stays false: the leaf
   * switch reads it as the multi-leaf marker, and the merge-time
   * extraction recomputes the same ops. */
  if (m_n_gb_cols > 0) {
    extractAggOps(m_prog, m_prog_len, m_agg_prog_start_pos,
                  m_cached_agg_ops, m_n_agg_results,
                  m_avg_hidden_map, m_n_visible_results);
    /* The empty-group trailer erases a group whose slot holds 0: only
     * a COUNT says that no row reached the group (D-4). */
    if (m_has_drop_zero && m_cached_agg_ops[m_drop_zero_slot] != kOpCount) {
      g_eventLogger->error(
          "JoinAggInterpreter::Init: kOpDropZeroCount names slot %u, "
          "which is not a COUNT", m_drop_zero_slot);
      return false;
    }
  }
  return true;
}

/**
 * setTotalAggResults — override m_n_agg_results for multi-leaf.
 *
 * Must be called after Init() but before any rows are processed.
 * Sets the total accumulator count across all leaves so hash map entries
 * and the non-GROUP-BY accumulator array are sized for the full combined
 * layout. Also re-initializes the non-GROUP-BY accumulator slots.
 */
void JoinAggInterpreter::setTotalAggResults(Uint32 total) {
  require(m_inited);
  require(m_processed_rows == 0);
  require(total <= MAX_AGG_N_RESULTS);
  /* Multi-leaf and kOpAvg hidden slots do not combine (multi-leaf is
   * the merged select-list-subquery path; CTE programs are single-leaf).
   * The override would clobber the hidden-slot layout. */
  require(m_n_hidden_slots == 0);
  m_n_agg_results = total;
  m_n_visible_results = total;

  // Re-initialize the non-GROUP-BY accumulator array for the new total
  m_agg_results = m_agg_results_buf;
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    m_agg_results[i].type = NDB_TYPE_UNDEFINED;
    m_agg_results[i].value.val_int64 = 0;
    m_agg_results[i].is_unsigned = false;
    m_agg_results[i].is_null = true;
  }
}

/* Divide one slot array's AVG pairs in place (cte_avg_plan.md).
 * Sum slots accumulate as BIGINT (signed/unsigned) or DOUBLE; the
 * result is always DOUBLE.  count == 0 / NULL, or a NULL sum, yields
 * NULL — MySQL's AVG over empty or all-NULL input. */
static void finalizeAvgSlotArray(AggResItem* slots,
                                 const Uint16* avg_hidden_map,
                                 Uint32 n_visible_results) {
  for (Uint32 dst = 0; dst < n_visible_results; dst++) {
    const Uint16 hid = avg_hidden_map[dst];
    if (hid == AggInterpreterBase::AVG_NO_HIDDEN) continue;
    const AggResItem& cnt = slots[hid];
    AggResItem* sum = &slots[dst];
    double result = 0.0;
    bool is_null = true;
    if (!cnt.is_null && cnt.value.val_uint64 > 0 && !sum->is_null) {
      double s;
      if (sum->type == NDB_TYPE_DOUBLE) {
        s = sum->value.val_double;
      } else if (sum->is_unsigned) {
        s = static_cast<double>(sum->value.val_uint64);
      } else {
        s = static_cast<double>(sum->value.val_int64);
      }
      result = s / static_cast<double>(cnt.value.val_uint64);
      is_null = false;
    }
    sum->type = NDB_TYPE_DOUBLE;
    sum->value.val_double = result;
    sum->is_unsigned = false;
    sum->is_null = is_null;
  }
}

bool JoinAggInterpreter::finalizeAvgSlotsSlice(Uint32 max_groups) {
  if (m_n_hidden_slots == 0 || m_avg_finalized) {
    return true;
  }

  if (m_n_gb_cols == 0) {
    /* Scalar: a single record — no slicing needed. */
    if (m_agg_results != nullptr) {
      finalizeAvgSlotArray(m_agg_results, m_avg_hidden_map,
                           m_n_visible_results);
    }
    m_avg_finalized = true;
    m_avg_finalizing = false;
    return true;
  }

  if (m_gb_map == nullptr) {
    m_avg_finalized = true;
    m_avg_finalizing = false;
    return true;
  }

  /* Resume from the saved cursor, or start from the beginning.  The
   * hash table is immutable for the whole FINAL_REP..CTE_READY window,
   * so iteratorAt is safe across CONTINUEB slices. */
  JoinGBHashTable::Iterator it;
  if (!m_avg_finalizing) {
    m_avg_finalizing = true;
    it = m_gb_map->begin();
  } else {
    it = m_gb_map->iteratorAt(m_avg_fin_bucket, m_avg_fin_raw);
  }

  Uint32 processed = 0;
  while (it.valid()) {
    if (processed >= max_groups) {
      /* Save the cursor; the caller schedules the next slice. */
      m_avg_fin_bucket = it.bucket();
      m_avg_fin_raw = it.raw();
      return false;
    }
    AggResItem* slots =
        reinterpret_cast<AggResItem*>(it.data() + it.keyLen());
    finalizeAvgSlotArray(slots, m_avg_hidden_map, m_n_visible_results);
    processed++;
    m_gb_map->next(it);
  }

  m_avg_finalized = true;
  m_avg_finalizing = false;
  return true;
}

/* Compare one GROUP BY key entry per side.  Entries are
 * AttributeHeader-framed ([AH word][data words]); walk to entry
 * `col_idx` on each side independently (VARCHAR entries differ in
 * size between groups). */
static const Uint32* keyEntryAt(const char* data, Uint32 key_len,
                                Uint32 col_idx) {
  const Uint32* p = reinterpret_cast<const Uint32*>(data);
  const Uint32* end = p + (key_len >> 2);
  Uint32 i = 0;
  while (p < end) {
    const Uint32 words = 1 + AttributeHeader::getDataSize(*p);
    if (unlikely(words > Uint32(end - p))) {
      return nullptr;  // The entry runs past the key
    }
    if (i == col_idx) return p;
    p += words;
    i++;
  }
  return nullptr;
}

const GBColTypeInfo* JoinAggInterpreter::orderGroupByType(
    const OrderCol& oc) const {
  if (oc.is_agg || !m_gb_types_inited || oc.idx >= m_n_gb_cols) {
    return nullptr;
  }
  const GBColTypeInfo* const type = &m_gb_types[oc.idx];
  if (unlikely(type->cmpFn == nullptr)) {
    return nullptr;
  }
  return type;
}

int JoinAggInterpreter::compareGroupsByOrderSpec(
    const char* a_data, Uint32 a_key_len,
    const char* b_data, Uint32 b_key_len) const {
  for (Uint32 c = 0; c < m_n_order_cols; c++) {
    const OrderCol& oc = m_order_spec[c];
    int r = 0;
    if (!oc.is_agg) {
      const Uint32* ea = keyEntryAt(a_data, a_key_len, oc.idx);
      const Uint32* eb = keyEntryAt(b_data, b_key_len, oc.idx);
      if (ea == nullptr || eb == nullptr) continue;  /* defensive */
      const AttributeHeader aha(*ea);
      const AttributeHeader ahb(*eb);
      const bool na = aha.isNULL();
      const bool nb = ahb.isNULL();
      const GBColTypeInfo* const type = orderGroupByType(oc);
      if (na || nb) {
        /* MySQL: NULLs order first ascending. */
        r = (na && nb) ? 0 : (na ? -1 : 1);
      } else if (type != nullptr &&
                 likely(NdbSqlUtil::check_compare_values(
                     type->typeId, ea + 1, aha.getByteSize(),
                     eb + 1, ahb.getByteSize()))) {
        /* checkGroupKey let only values the compare function takes
         * become a group: a VARCHAR length prefix past its value failed
         * cmpVarchar's require, a NaN DOUBLE cmpDouble's, in any data
         * node.  Two of them that it cannot compare with each other
         * (DECIMAL or BINARY values of two sizes) order as equal. */
        r = (*type->cmpFn)(type->cs,
                           ea + 1, aha.getByteSize(),
                           eb + 1, ahb.getByteSize());
      } else {
        /* No type (orderGroupByType: the types not initialised, no
         * rows processed), or two values the compare function cannot
         * take together: order as equal.  This sets only the order of
         * the groups, never which groups there are. */
        r = 0;
      }
    } else {
      const AggResItem* sa = reinterpret_cast<const AggResItem*>(
          a_data + a_key_len) + oc.idx;
      const AggResItem* sb = reinterpret_cast<const AggResItem*>(
          b_data + b_key_len) + oc.idx;
      const bool na = sa->is_null || sa->type == NDB_TYPE_UNDEFINED;
      const bool nb = sb->is_null || sb->type == NDB_TYPE_UNDEFINED;
      if (na || nb) {
        r = (na && nb) ? 0 : (na ? -1 : 1);
      } else if (sa->type == NDB_TYPE_DOUBLE ||
                 sb->type == NDB_TYPE_DOUBLE) {
        const double va = (sa->type == NDB_TYPE_DOUBLE)
            ? sa->value.val_double
            : (sa->is_unsigned
                   ? static_cast<double>(sa->value.val_uint64)
                   : static_cast<double>(sa->value.val_int64));
        const double vb = (sb->type == NDB_TYPE_DOUBLE)
            ? sb->value.val_double
            : (sb->is_unsigned
                   ? static_cast<double>(sb->value.val_uint64)
                   : static_cast<double>(sb->value.val_int64));
        r = (va < vb) ? -1 : (va > vb) ? 1 : 0;
      } else if (sa->is_unsigned == sb->is_unsigned) {
        if (sa->is_unsigned) {
          r = (sa->value.val_uint64 < sb->value.val_uint64) ? -1
              : (sa->value.val_uint64 > sb->value.val_uint64) ? 1 : 0;
        } else {
          r = (sa->value.val_int64 < sb->value.val_int64) ? -1
              : (sa->value.val_int64 > sb->value.val_int64) ? 1 : 0;
        }
      } else {
        /* Mixed signedness (SUM can flip per group): a negative
         * signed side orders below any unsigned value. */
        const AggResItem* su = sa->is_unsigned ? sa : sb;
        const AggResItem* si = sa->is_unsigned ? sb : sa;
        int ru;
        if (si->value.val_int64 < 0) {
          ru = 1;  /* unsigned > negative signed */
        } else {
          const Uint64 ui = static_cast<Uint64>(si->value.val_int64);
          ru = (su->value.val_uint64 > ui) ? 1
               : (su->value.val_uint64 < ui) ? -1 : 0;
        }
        r = (su == sa) ? ru : -ru;
      }
    }
    if (oc.desc) r = -r;
    if (r != 0) return r;
  }
  return 0;
}

bool JoinAggInterpreter::checkGroupKey(const char* key,
                                       Uint32 key_len) const {
  if (unlikely(!m_gb_map->checkKey(key, key_len))) {
    return false;
  }
  for (Uint32 c = 0; c < m_n_order_cols; c++) {
    /* The columns compareGroupsByOrderSpec gives to a compare function,
     * as it chooses them */
    const GBColTypeInfo* const type = orderGroupByType(m_order_spec[c]);
    if (type == nullptr) {
      continue;
    }
    const Uint32* e = keyEntryAt(key, key_len, m_order_spec[c].idx);
    if (e == nullptr) {
      continue;  // compareGroupsByOrderSpec skips the column too
    }
    const AttributeHeader ah(*e);
    if (ah.isNULL()) {
      continue;
    }
    /* The value against itself: what the compare function needs of
     * every value (its size for a fixed-size type, not NaN, a length
     * prefix inside it) */
    if (unlikely(!NdbSqlUtil::check_compare_values(
            type->typeId, e + 1, ah.getByteSize(), e + 1,
            ah.getByteSize()))) {
      return false;
    }
  }
  return true;
}

/* Bounded candidate heap for the LIMIT select phase: the WORST kept
 * group sits at the root, so a better-ordering arrival replaces the
 * root and sifts down.  "a worse than b" == compare(a, b) > 0. */
void JoinAggInterpreter::limitHeapSiftDown(Uint32 i) {
  const Uint32 n = m_lim_cand_count;
  while (true) {
    Uint32 largest = i;
    const Uint32 l = 2 * i + 1;
    const Uint32 rgt = 2 * i + 2;
    /* keyLen per entry: recompute from the record's link header — the
     * candidate pointers are group DATA pointers; key length is
     * stored in the group link header (GBHashTable layout). */
    if (l < n &&
        compareGroupsByOrderSpec(
            m_lim_cand[l], JoinGBHashTable::dataKeyLen(m_lim_cand[l]),
            m_lim_cand[largest],
            JoinGBHashTable::dataKeyLen(m_lim_cand[largest])) > 0) {
      largest = l;
    }
    if (rgt < n &&
        compareGroupsByOrderSpec(
            m_lim_cand[rgt], JoinGBHashTable::dataKeyLen(m_lim_cand[rgt]),
            m_lim_cand[largest],
            JoinGBHashTable::dataKeyLen(m_lim_cand[largest])) > 0) {
      largest = rgt;
    }
    if (largest == i) return;
    char* tmp = m_lim_cand[i];
    m_lim_cand[i] = m_lim_cand[largest];
    m_lim_cand[largest] = tmp;
    i = largest;
  }
}

static int cmpPtr(const void* a, const void* b) {
  const char* pa = *static_cast<char* const*>(a);
  const char* pb = *static_cast<char* const*>(b);
  return (pa < pb) ? -1 : (pa > pb) ? 1 : 0;
}

int JoinAggInterpreter::finalizeLimitSlice(Uint32 max_groups,
                                           Uint32 thread_id) {
  if (!m_has_limit || m_limit_finalized) {
    return 1;
  }
  if (m_n_gb_cols == 0 || m_gb_map == nullptr) {
    /* Scalar / keyless states: RonSQL only emits LIMIT trailers for
     * grouped CTEs; nothing to truncate. */
    m_limit_finalized = true;
    m_limit_finalizing = false;
    return 1;
  }
  if (!m_limit_finalizing) {
    if (m_limit >= m_gb_map->size()) {
      /* Limit covers every group — no work. */
      m_limit_finalized = true;
      return 1;
    }
    m_limit_finalizing = true;
    m_lim_select_done = false;
    m_lim_cand_count = 0;
    if (m_limit > 0) {
      m_lim_cand = static_cast<char**>(lc_ndbd_pool_malloc(
          sizeof(char*) * m_limit, RG_QUERY_MEMORY, thread_id, false));
      if (m_lim_cand == nullptr) {
        m_limit_finalizing = false;
        return -1;
      }
    }
    m_lim_bucket = 0;
    m_lim_raw = nullptr;
  }

  Uint32 processed = 0;

  if (!m_lim_select_done) {
    /* Phase 1: bounded top-N selection over a sliced walk. */
    JoinGBHashTable::Iterator it;
    if (m_lim_raw == nullptr) {
      it = m_gb_map->begin();
    } else {
      it = m_gb_map->iteratorAt(m_lim_bucket, m_lim_raw);
    }
    while (it.valid()) {
      if (processed >= max_groups) {
        m_lim_bucket = it.bucket();
        m_lim_raw = it.raw();
        return 0;
      }
      char* data = it.data();
      const Uint32 klen = it.keyLen();
      if (m_limit > 0) {
        if (m_lim_cand_count < m_limit) {
          m_lim_cand[m_lim_cand_count++] = data;
          if (m_lim_cand_count == m_limit) {
            /* Heapify once full (small N: sift each from the middle). */
            for (Int32 i = (Int32)(m_lim_cand_count / 2) - 1; i >= 0; i--) {
              limitHeapSiftDown((Uint32)i);
            }
          }
        } else if (compareGroupsByOrderSpec(
                       data, klen, m_lim_cand[0],
                       JoinGBHashTable::dataKeyLen(m_lim_cand[0])) < 0) {
          /* Better than the worst kept — replace the root. */
          m_lim_cand[0] = data;
          limitHeapSiftDown(0);
        }
      }
      processed++;
      m_gb_map->next(it);
    }
    /* Selection complete: sort candidates by pointer for the
     * membership test in the truncation walk. */
    if (m_lim_cand_count > 1) {
      qsort(m_lim_cand, m_lim_cand_count, sizeof(char*), cmpPtr);
    }
    m_lim_select_done = true;
    m_lim_bucket = 0;
    m_lim_raw = nullptr;
    /* Fall through into the truncation phase with the remaining
     * slice budget. */
  }

  /* Phase 2: erase every group not in the kept set. */
  {
    JoinGBHashTable::Iterator it;
    if (m_lim_raw == nullptr) {
      it = m_gb_map->begin();
    } else {
      it = m_gb_map->iteratorAt(m_lim_bucket, m_lim_raw);
    }
    while (it.valid()) {
      if (processed >= max_groups) {
        m_lim_bucket = it.bucket();
        m_lim_raw = it.raw();
        return 0;
      }
      char* data = it.data();
      bool kept = false;
      if (m_lim_cand_count > 0) {
        kept = (bsearch(&data, m_lim_cand, m_lim_cand_count,
                        sizeof(char*), cmpPtr) != nullptr);
      }
      processed++;
      if (kept) {
        m_gb_map->next(it);
      } else {
        AggResItem* slots =
            reinterpret_cast<AggResItem*>(data + it.keyLen());
        if (hasStringSlots()) {
          freeGroupStringSlots(slots);
        }
        m_gb_map->eraseAndNext(it);
        freeGroupData(data);
        if (m_n_groups > 0) m_n_groups--;
      }
    }
  }

  if (m_lim_cand != nullptr) {
    lc_ndbd_pool_free(m_lim_cand);
    m_lim_cand = nullptr;
  }
  m_limit_finalized = true;
  m_limit_finalizing = false;
  return 1;
}

bool JoinAggInterpreter::finalizeDropZeroSlice(Uint32 max_groups) {
  if (!m_has_drop_zero || m_drop_zero_finalized) {
    return true;
  }
  if (m_n_gb_cols == 0 || m_gb_map == nullptr) {
    /* Without GROUP BY the one result row is kept, whatever its COUNT
     * (MySQL returns COUNT 0 and NULL for the others). */
    m_drop_zero_finalized = true;
    m_drop_zero_finalizing = false;
    return true;
  }

  /* Resume from the saved cursor, or start from the beginning.  The
   * saved entry is the next one to examine, so it is still live, and
   * the table does not grow in the FINAL_REP..CTE_READY window
   * (AggHashTable iteratorAt). */
  JoinGBHashTable::Iterator it;
  if (!m_drop_zero_finalizing) {
    m_drop_zero_finalizing = true;
    it = m_gb_map->begin();
  } else {
    it = m_gb_map->iteratorAt(m_drop_zero_bucket, m_drop_zero_raw);
  }

  Uint32 processed = 0;
  while (it.valid()) {
    if (processed >= max_groups) {
      m_drop_zero_bucket = it.bucket();
      m_drop_zero_raw = it.raw();
      return false;
    }
    char* data = it.data();
    AggResItem* slots = reinterpret_cast<AggResItem*>(data + it.keyLen());
    const AggResItem& count = slots[m_drop_zero_slot];
    processed++;
    if (count.is_null || count.value.val_uint64 == 0) {
      if (hasStringSlots()) {
        freeGroupStringSlots(slots);
      }
      m_gb_map->eraseAndNext(it);
      freeGroupData(data);
      if (m_n_groups > 0) m_n_groups--;
    } else {
      m_gb_map->next(it);
    }
  }

  m_drop_zero_finalized = true;
  m_drop_zero_finalizing = false;
  return true;
}

/**
 * switchProgram — swap the active aggregation program for multi-leaf.
 *
 * Points to a different leaf's program and sets the accumulator offset.
 * The hash map, group rows, and all other interpreter state are unchanged.
 * Called before each processRecWithLinkedAttrs() to select the correct
 * leaf's program.
 *
 * @param prog             Pointer to the leaf's program words (must remain
 *                         valid for the lifetime of the interpreter)
 * @param prog_len         Program length in words
 * @param agg_prog_start   Instruction start offset within the program
 * @param acc_offset       Accumulator offset for this leaf (0 for leaf 0)
 */
// switchProgram removed — leaf program switching is now done inside
// processRecWithLinkedAttrs / processNullExtendedRow under mutex.

/**
 * cacheMultiLeafAggOps — pre-build combined agg_ops for multi-leaf merge.
 *
 * For MUTEX_FREE merge, mergeFrom() needs to know the aggregation opcode
 * for each accumulator slot. With multi-leaf, different slots belong to
 * different leaf programs. This method extracts ops from ALL leaf programs
 * into the combined m_cached_agg_ops array, with each leaf's ops placed
 * at its acc_offset.
 *
 * Must be called after Init() + setTotalAggResults(), before any merge.
 */
void JoinAggInterpreter::cacheMultiLeafAggOps(const LeafProgram* leaves,
                                               Uint32 num_leaves) {
  require(m_inited);
  require(m_cached_agg_ops != nullptr);
  memset(m_cached_agg_ops, 0, m_n_agg_results);

  for (Uint32 leaf = 0; leaf < num_leaves; leaf++) {
    // Extract ops from this leaf's program, writing at leaf's offset
    Uint32 exec_pos = leaves[leaf].m_agg_prog_start_pos;
    const Uint32* prog = leaves[leaf].m_agg_program;
    Uint32 prog_len = leaves[leaf].m_agg_program_len;
    Uint32 acc_offset = leaves[leaf].m_acc_offset;

    while (exec_pos < prog_len) {
      Uint32 value = prog[exec_pos++];
      Uint8 op = (value & 0xFC000000) >> 26;
      Uint32 agg_index;
      switch (op) {
        case kOpSum: case kOpSumBigint: case kOpSumDouble:
        case kOpMax: case kOpMaxBigint: case kOpMaxDouble:
        case kOpMin: case kOpMinBigint: case kOpMinDouble:
        case kOpCount:
          agg_index = (value & 0x0000FFFF) + acc_offset;
          if (agg_index < m_n_agg_results) m_cached_agg_ops[agg_index] = op;
          break;
        case kOpLoadCol: {
          Uint32 type = decodeLoadColType(value);
          if (type == NDB_TYPE_DECIMAL || type == NDB_TYPE_DECIMALUNSIGNED)
            exec_pos++;
          break;
        }
        case kOpLoadConst:
          exec_pos += 2;
          break;
        case kOpEmbeddedInterp: {
          Uint32 emb_len = value & 0xFFFF;
          exec_pos += emb_len;
          break;
        }
        case kOpSkip:
        case kOpSetRegNull:
          break;
        default:
          break;
      }
    }
  }
  m_agg_ops_cached = true;
}

/*
 * ProcessRec for join aggregation — includes linked attribute resolution
 */

/* Phase 5F-2: shared linked-attr capture — see JoinAggInterpreter.hpp.
 * Extracted verbatim from ProcessRec's kOpLoadCol linked branch so the
 * interpreter and the JIT facades share one walk + one metadata
 * resolution. load_program_offset < 0 skips the offset-keyed
 * LoadColumnMeta fallback (the JIT has no program offset; that rare
 * path degrades to the per-row interpreter fallback instead). */
Int32 JoinAggInterpreter::readLinkedAttrIntoBuf(
    Uint32 position, Int64 load_program_offset,
    AttributeHeader **out_header, Uint32 *out_w0, Uint32 *out_w1) {
  const Uint32* ah = CteLinkedAttr::linkedEntryAH(
      m_linked_attr_data, m_linked_attr_len, position);
  if (unlikely(ah == nullptr)) {
    g_eventLogger->debug("JoinAggInterpreter::readLinkedAttrIntoBuf "
        "ZAGG_OTHER_ERROR: linked position %u not found in buffer "
        "or malformed (linked_len=%u)", position, m_linked_attr_len);
    return ZAGG_OTHER_ERROR;
  }
  Uint32 linked_word0 = ah[-2];
  Uint32 linked_word1 = ah[-1];
  bool resolved = CteLinkedAttr::isCteMarker(linked_word0);
  if (!resolved) {
    const Uint32 linked_attr_id =
        AttributeHeader(*ah).getAttributeId();
    const ColumnMeta *column_meta =
        findColumnMeta(linked_word0, linked_word1, linked_attr_id);
    if (column_meta != nullptr) {
      linked_word0 = CteLinkedAttr::encodeWord0(column_meta->typeId,
                                                column_meta->maxBytes);
      linked_word1 = CteLinkedAttr::encodeWord1(column_meta->csNumber);
      resolved = true;
    } else if (load_program_offset >= 0) {
      const LoadColumnMeta *meta =
          findLoadColumnMeta((Uint32)load_program_offset);
      if (meta != nullptr) {
        linked_word0 = CteLinkedAttr::encodeWord0(meta->typeId,
                                                  meta->maxBytes);
        linked_word1 = CteLinkedAttr::encodeWord1(meta->csNumber);
        resolved = true;
      }
    }
    if (!resolved) {
      return ZAGG_OTHER_ERROR;
    }
  }
  const Uint32 words = 1 + AttributeHeader::getDataSize(*ah);
  if (unlikely(words > g_attr_read_buf_len_ - m_attr_read_pos)) {
    return ZAGG_OTHER_ERROR;
  }
  memcpy(m_attr_read_buf + m_attr_read_pos, ah, words * sizeof(Uint32));
  *out_header = reinterpret_cast<AttributeHeader*>(
      m_attr_read_buf + m_attr_read_pos);
  *out_w0 = linked_word0;
  *out_w1 = linked_word1;
  return 0;
}

/* Phase 5F-2: linked sibling of AggInterpreterBase::jitMinMaxStringCol
 * — the type and charset come from the resolved linked metadata words
 * instead of the local table descriptor; everything downstream is the
 * same protected load + public minMaxString kernel (which mutates the
 * AggResItem directly, so the JIT glue's writeback-mask discipline is
 * unchanged). */
Int32 JoinAggInterpreter::jitMinMaxStringLinked(
    Dbtup::KeyReqStruct *req_struct, Uint32 position, Uint32 agg_index,
    bool is_max, AggResItem *agg_res_ptr) {
  constexpr Uint32 kScratchReg = kRegTotal - 1;
  AttributeHeader *header = nullptr;
  Uint32 w0 = 0;
  Uint32 w1 = 0;
  m_attr_read_pos = 0;
  Int32 ret = readLinkedAttrIntoBuf(position, /*load_program_offset=*/-1,
                                    &header, &w0, &w1);
  if (ret != 0) {
    return ret;
  }
  const DataType type = CteLinkedAttr::decodeTypeId(w0);
  if (type != NDB_TYPE_CHAR && type != NDB_TYPE_VARCHAR &&
      type != NDB_TYPE_LONGVARCHAR) {
    return ZAGG_COL_TYPE_UNSUPPORTED;
  }
  Uint32 exec_pos_dummy = 0;
  Int32 lret = loadColumnTypedFromBuf(
      type, /*is_unsigned=*/false, kScratchReg, header,
      /*attrDescriptor=*/nullptr, /*linked_cte_attr=*/true, w0, w1,
      req_struct, exec_pos_dummy, "JitMinMaxStrLinked");
  if (lret != 0) {
    return lret;
  }
  return minMaxString(kScratchReg, agg_index, agg_res_ptr, is_max);
}

/* E-4: whether a BRANCH_*_OP_ARG style compare branches, from res1 as
 * the DBTUP handlers compute it.  The inequalities are inverted: LT
 * branches when the argument is less than the column. */
static bool nullRowCondHolds(Uint32 cond, int res1) {
  switch (cond) {
    case Interpreter::EQ: return res1 == 0;
    case Interpreter::NE: return res1 != 0;
    case Interpreter::LT: return res1 > 0;
    case Interpreter::LE: return res1 >= 0;
    case Interpreter::GT: return res1 < 0;
    case Interpreter::GE: return res1 <= 0;
    default: return false;
  }
}

/*
 * E-4: evaluate the embedded program of a kOpEmbeddedInterp (a CASE
 * condition or a WHERE filter over two tables) for a NULL-extended row
 * of an outer join.  The row has no tuple, so
 * Dbtup::interpreterAggEmbedded cannot run; every column of the
 * outer-joined (local) table is NULL instead.  The instructions a
 * condition on those columns uses are evaluated as DBTUP evaluates them
 * for a NULL column value: READ_ATTR_INTO_REG loads NULL, BRANCH_ATTR_*
 * take their NULL path, and output and exit work as in DBTUP.
 *
 * The parent (linked) columns of the row are not NULL: they are in
 * linked_attr_data as for any row of the leaf, and READ_LINKED_TO_MEM,
 * READ_LINKED_COLUMN_TO_REG, BRANCH_LINKED_*_NULL, BRANCH_MEM_OP_ARG,
 * BRANCH_MEM_OP_ARG_INLINE_TYPE and BRANCH_LINKED_OP_LINKED read and
 * compare them as the DBTUP handlers do.  BRANCH_MEM_OP_ARG takes the
 * column type from the parent table's descriptor through meta_tup;
 * without it the program is EMB_NULL_ROW_UNSUPPORTED.  Init has
 * validated the opcodes, the instruction lengths, that every branch
 * goes forward within the program to the first word of an instruction
 * and the type and collation of each BRANCH_MEM_OP_ARG_INLINE_TYPE; the
 * operand words are still bounded here.
 *
 * READ_AGG_REG_TO_REG copies one of agg_regs, the aggregation registers,
 * as Dbtup's handleReadAggRegToReg does, and fails as it does for a
 * register not in agg_regs_loaded, those this row loaded (K-1).
 * RonSQL's GREATEST / LEAST pair-op reads its two operands this way;
 * one that kOpLoadCol loaded from a column of the outer-joined table is
 * NULL, so the pair-op's BRANCH_REG_EQ_NULL guard makes the result
 * NULL, as in SQL.
 *
 * One difference: a register compare with a NULL operand is not taken,
 * where DBTUP fails the row with ZREGISTER_INIT_ERROR.  The API guards a
 * nullable column with BRANCH_REG_EQ_NULL before such a compare, so only
 * a NOT NULL column of the outer-joined table reaches it unguarded.  For
 * a compare that branches to the THEN arm when it holds, as mysqld's
 * CASE lowering emits, not taking it gives the SQL result: NULL > 5 is
 * not true, so the ELSE arm is taken.  The pair-op has no such arm, so
 * RonSQL guards its operands also for a NOT NULL column of an
 * outer-joined table.
 *
 * ADD_REG_REG, SUB_REG_REG and MUL_REG_REG compute as Dbtup's handlers
 * do, through the shared applyTypedArith (TypedRegisterOps.hpp): a NULL
 * operand gives NULL and overflow fails the row.  RonSQL emits them in
 * a WHERE filter over two INNER-joined tables above the outer-joined
 * one, such as a.x + 1 > b.y, whose columns are all linked.
 *
 * READ_*_MEM_TO_REG need DBTUP's memory; a program with one returns
 * EMB_NULL_ROW_UNSUPPORTED.  No API emits them in an embedded program.
 */
JoinAggInterpreter::EmbeddedNullRowResult
JoinAggInterpreter::evalEmbeddedForNullRow(const Uint32* emb_prog,
                                           Uint32 emb_len,
                                           const Uint32* linked_attr_data,
                                           Uint32 linked_attr_len,
                                           const Dbtup* meta_tup,
                                           const Register* agg_regs,
                                           Uint32 agg_regs_loaded,
                                           Uint32* skip_offset) {
  /* The 8 registers start NULL, as in Dbtup::interpreterJumpTable */
  Uint32 reg_type[8];
  Int64 reg_value[8];
  for (Uint32 i = 0; i < 8; i++) {
    reg_type[i] = Interpreter::REG_TYPE_NULL;
    reg_value[i] = 0;
  }
  /* The entry the last READ_LINKED_TO_MEM staged, nullptr for NULL */
  const Uint32* mem_entry = nullptr;
  bool output_defined = false;
  Uint32 output = 0;
  Uint32 pc = 0;
  while (pc < emb_len) {
    const Uint32 instr_pos = pc;
    const Uint32 instr = emb_prog[pc++];
    const Uint32 opcode = Interpreter::getOpCode(instr);
    const Uint32 reg = Interpreter::getReg1(instr);
    bool take_branch = false;
    switch (opcode) {
      case Interpreter::READ_ATTR_INTO_REG:  // a column of the local table
      case Interpreter::LOAD_CONST_NULL:
        reg_type[reg] = Interpreter::REG_TYPE_NULL;
        break;
      case Interpreter::LOAD_CONST16:
        reg_type[reg] = Interpreter::REG_TYPE_INT;
        reg_value[reg] = instr >> 16;
        break;
      case Interpreter::LOAD_CONST32:
        if (unlikely(emb_len - pc < 1)) return EMB_NULL_ROW_ERROR;
        reg_type[reg] = Interpreter::REG_TYPE_INT;
        reg_value[reg] = emb_prog[pc++];
        break;
      case Interpreter::LOAD_CONST64:
      case Interpreter::LOAD_DOUBLE_CONST:
        if (unlikely(emb_len - pc < 2)) return EMB_NULL_ROW_ERROR;
        reg_type[reg] = (opcode == Interpreter::LOAD_CONST64)
                            ? Interpreter::REG_TYPE_INT
                            : Interpreter::REG_TYPE_DOUBLE;
        memcpy(&reg_value[reg], &emb_prog[pc], sizeof(Int64));
        pc += 2;
        break;
      case Interpreter::READ_LINKED_TO_MEM:
        /* nullptr reads as NULL, as in Dbtup::readLinkedToMemBuffer */
        mem_entry = CteLinkedAttr::linkedEntryAH(
            linked_attr_data, linked_attr_len, (instr >> 16) & 0xFF);
        break;
      case Interpreter::READ_LINKED_COLUMN_TO_REG: {
        /* As Dbtup's handleReadLinkedColumnToReg: a missing entry, a
         * NULL one and one with fewer bytes than the type decodes
         * (CteLinkedAttr::linkedColumnBytes) read as NULL, so each arm
         * below has the bytes it reads.  A type the handler does not
         * load has 0 there and fails the row below. */
        const Uint32 ndb_type = (instr >> 24) & 0xFF;
        const Uint32* entry = CteLinkedAttr::linkedEntryAH(
            linked_attr_data, linked_attr_len, (instr >> 16) & 0xFF);
        if (entry == nullptr || AttributeHeader(*entry).isNULL() ||
            AttributeHeader(*entry).getByteSize() <
                CteLinkedAttr::linkedColumnBytes(ndb_type)) {
          reg_type[reg] = Interpreter::REG_TYPE_NULL;
          break;
        }
        const char* data = reinterpret_cast<const char*>(entry + 1);
        Uint32 type = Interpreter::REG_TYPE_INT;
        Int64 value = 0;
        switch (ndb_type) {
          case NDB_TYPE_TINYINT:
            value = *reinterpret_cast<const Int8*>(data);
            break;
          case NDB_TYPE_TINYUNSIGNED:
            type = Interpreter::REG_TYPE_UINT;
            value = *reinterpret_cast<const Uint8*>(data);
            break;
          case NDB_TYPE_SMALLINT:
            value = sint2korr(data);
            break;
          case NDB_TYPE_SMALLUNSIGNED:
            type = Interpreter::REG_TYPE_UINT;
            value = uint2korr(data);
            break;
          case NDB_TYPE_MEDIUMINT:
            value = sint3korr(data);
            break;
          case NDB_TYPE_MEDIUMUNSIGNED:
          case NDB_TYPE_DATE:
            type = Interpreter::REG_TYPE_UINT;
            value = uint3korr(data);
            break;
          case NDB_TYPE_INT:
            value = sint4korr(data);
            break;
          case NDB_TYPE_UNSIGNED:
            type = Interpreter::REG_TYPE_UINT;
            value = uint4korr(data);
            break;
          case NDB_TYPE_BIGINT:
          case NDB_TYPE_BIGUNSIGNED:
          case NDB_TYPE_DOUBLE:
            if (ndb_type == NDB_TYPE_BIGUNSIGNED) {
              type = Interpreter::REG_TYPE_UINT;
            } else if (ndb_type == NDB_TYPE_DOUBLE) {
              type = Interpreter::REG_TYPE_DOUBLE;
            }
            memcpy(&value, data, 8);
            break;
          case NDB_TYPE_FLOAT: {
            type = Interpreter::REG_TYPE_DOUBLE;
            float f;
            memcpy(&f, data, 4);
            const double d = static_cast<double>(f);
            memcpy(&value, &d, 8);
            break;
          }
          default:
            /* ZNO_INSTRUCTION_ERROR in DBTUP */
            return EMB_NULL_ROW_ERROR;
        }
        reg_type[reg] = type;
        reg_value[reg] = value;
        break;
      }
      case Interpreter::READ_AGG_REG_TO_REG: {
        /* As Dbtup's handleReadAggRegToReg */
        const Uint32 agg_reg = instr >> 16;
        if (unlikely(agg_reg >= kRegTotal)) return EMB_NULL_ROW_ERROR;
        /* Not loaded by this row (K-1): ZREGISTER_INIT_ERROR in DBTUP */
        if (unlikely(((agg_regs_loaded >> agg_reg) & 1) == 0)) {
          return EMB_NULL_ROW_ERROR;
        }
        const Register& src = agg_regs[agg_reg];
        if (src.is_null) {
          reg_type[reg] = Interpreter::REG_TYPE_NULL;
        } else if (src.type == NDB_TYPE_DOUBLE) {
          reg_type[reg] = Interpreter::REG_TYPE_DOUBLE;
          memcpy(&reg_value[reg], &src.value.val_double, 8);
        } else if (src.type == NDB_TYPE_BIGINT) {
          reg_type[reg] = src.is_unsigned ? Interpreter::REG_TYPE_UINT
                                          : Interpreter::REG_TYPE_INT;
          reg_value[reg] = src.value.val_int64;
        } else {
          /* ZREGISTER_INIT_ERROR in DBTUP */
          return EMB_NULL_ROW_ERROR;
        }
        break;
      }
      case Interpreter::ADD_REG_REG:
      case Interpreter::SUB_REG_REG:
      case Interpreter::MUL_REG_REG: {
        /* As Dbtup's handleAddRegReg, handleSubRegReg and handleMulRegReg:
         * ADD and SUB write Reg4, MUL writes Reg3.  A NULL operand gives
         * NULL; overflow fails the row as in DBTUP. */
        const Uint32 reg2 = Interpreter::getReg2(instr);
        const Uint32 dest = (opcode == Interpreter::MUL_REG_REG)
                                ? Interpreter::getReg3(instr)
                                : Interpreter::getReg4(instr);
        if (reg_type[reg] == Interpreter::REG_TYPE_NULL ||
            reg_type[reg2] == Interpreter::REG_TYPE_NULL) {
          reg_type[dest] = Interpreter::REG_TYPE_NULL;
          reg_value[dest] = 0;
          break;
        }
        char op = '*';
        if (opcode == Interpreter::ADD_REG_REG) {
          op = '+';
        } else if (opcode == Interpreter::SUB_REG_REG) {
          op = '-';
        }
        Uint32 result_type = Interpreter::REG_TYPE_NULL;
        Uint64 result_bits = 0;
        if (unlikely(applyTypedArith(
                         op, reg_type[reg], static_cast<Uint64>(reg_value[reg]),
                         reg_type[reg2], static_cast<Uint64>(reg_value[reg2]),
                         &result_type, &result_bits) != 0)) {
          return EMB_NULL_ROW_ERROR;
        }
        reg_type[dest] = result_type;
        reg_value[dest] = static_cast<Int64>(result_bits);
        break;
      }
      case Interpreter::BRANCH:
        take_branch = true;
        break;
      case Interpreter::BRANCH_REG_EQ_NULL:
        take_branch = (reg_type[reg] == Interpreter::REG_TYPE_NULL);
        break;
      case Interpreter::BRANCH_REG_NE_NULL:
        take_branch = (reg_type[reg] != Interpreter::REG_TYPE_NULL);
        break;
      case Interpreter::BRANCH_EQ_REG_REG:
      case Interpreter::BRANCH_NE_REG_REG:
      case Interpreter::BRANCH_LT_REG_REG:
      case Interpreter::BRANCH_LE_REG_REG:
      case Interpreter::BRANCH_GT_REG_REG:
      case Interpreter::BRANCH_GE_REG_REG: {
        /* A NULL operand is not taken, see above */
        const Uint32 reg2 = Interpreter::getReg2(instr);
        if (reg_type[reg] == Interpreter::REG_TYPE_NULL ||
            reg_type[reg2] == Interpreter::REG_TYPE_NULL) {
          break;
        }
        const int cmp = compareTypedRegs(
            reg_type[reg], static_cast<Uint64>(reg_value[reg]),
            reg_type[reg2], static_cast<Uint64>(reg_value[reg2]));
        switch (opcode) {
          case Interpreter::BRANCH_EQ_REG_REG: take_branch = (cmp == 0); break;
          case Interpreter::BRANCH_NE_REG_REG: take_branch = (cmp != 0); break;
          case Interpreter::BRANCH_LT_REG_REG: take_branch = (cmp < 0); break;
          case Interpreter::BRANCH_LE_REG_REG: take_branch = (cmp <= 0); break;
          case Interpreter::BRANCH_GT_REG_REG: take_branch = (cmp > 0); break;
          default: take_branch = (cmp >= 0); break;
        }
        break;
      }
      case Interpreter::BRANCH_ATTR_OP_ARG: {
        /* [instr][attrId << 16 | argLen][argLen bytes]: the column is
         * NULL, the result follows the instruction's null semantics as
         * in Dbtup's handleBranchAttrOp. */
        if (unlikely(emb_len - pc < 1)) return EMB_NULL_ROW_ERROR;
        const Uint32 arg_len = Interpreter::getBranchCol_Len(emb_prog[pc]);
        const Uint32 nulls = Interpreter::getNullSemantics(instr);
        if (nulls == Interpreter::IF_NULL_BREAK_OUT) {
          take_branch = true;
        } else if (nulls != Interpreter::IF_NULL_CONTINUE) {
          /* NULL_CMP_EQUAL: NULL equals NULL and is less than a value.
           * res1 and the conditions as Dbtup computes them for a NULL
           * column. */
          const Uint32 cond = Interpreter::getBinaryCondition(instr);
          int res1 = (arg_len == 0) ? 0 : -1;
          if (cond > Interpreter::NOT_LIKE) res1 = 1;
          switch (cond) {
            case Interpreter::EQ:
            case Interpreter::LIKE:
            case Interpreter::AND_EQ_MASK:
            case Interpreter::AND_EQ_ZERO:
              take_branch = (res1 == 0);
              break;
            case Interpreter::NE:
            case Interpreter::AND_NE_MASK:
            case Interpreter::AND_NE_ZERO:
              take_branch = (res1 != 0);
              break;
            case Interpreter::LT:
              take_branch = (res1 > 0);
              break;
            case Interpreter::LE:
              take_branch = (res1 >= 0);
              break;
            case Interpreter::GT:
              take_branch = (res1 < 0);
              break;
            case Interpreter::GE:
              take_branch = (res1 <= 0);
              break;
            case Interpreter::NOT_LIKE:
              take_branch = (res1 == 1);
              break;
            default:
              break;
          }
        }
        if (!take_branch) pc += 1 + ((arg_len + 3) >> 2);
        break;
      }
      case Interpreter::BRANCH_MEM_OP_ARG:
      case Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE: {
        /* The column staged by READ_LINKED_TO_MEM against an inline
         * argument, as Dbtup's handleBranchMemOpArg (type from the
         * parent table: [instr][attrId << 16 | argLen][tableId]
         * [schemaVersion][arg]) and handleBranchMemOpArgInlineType
         * ([instr][typeId << 16 | argLen][size << 16 | csNumber][arg]). */
        const bool inline_type =
            (opcode == Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE);
        const Uint32 meta_words = inline_type ? 2 : 3;
        if (unlikely(emb_len - pc < meta_words)) return EMB_NULL_ROW_ERROR;
        const Uint32 ins2 = emb_prog[pc];
        const Uint32 arg_len = Interpreter::getBranchCol_Len(ins2);
        const Uint32 operand_words = meta_words + ((arg_len + 3) >> 2);
        if (unlikely(emb_len - pc < operand_words)) return EMB_NULL_ROW_ERROR;
        Uint32 type_id = 0;
        Uint32 attr_len = 0;
        const CHARSET_INFO* cs = nullptr;
        if (inline_type) {
          type_id = Interpreter::getBranchCol_AttrId(ins2);
          attr_len = emb_prog[pc + 1] >> 16;
          const Uint32 cs_number = emb_prog[pc + 1] & 0xFFFF;
          /* A string type needs a known collation, the other types
           * none (validateEmbeddedProgram refused the others) */
          if (unlikely(!NdbSqlUtil::get_compare_collation(type_id,
                                                          cs_number, &cs))) {
            return EMB_NULL_ROW_ERROR;
          }
        } else {
          if (meta_tup == nullptr) return EMB_NULL_ROW_UNSUPPORTED;
          if (unlikely(meta_tup->getBranchMemColumnType(
                           emb_prog[pc + 1], emb_prog[pc + 2],
                           Interpreter::getBranchCol_AttrId(ins2), type_id,
                           attr_len, cs) != 0)) {
            return EMB_NULL_ROW_ERROR;
          }
        }
        /* The inline form needs a compare function also for NULL, as in
         * DBTUP */
        const NdbSqlUtil::Type& sql_type = NdbSqlUtil::getType(type_id);
        if (unlikely(inline_type && sql_type.m_cmp == nullptr)) {
          return EMB_NULL_ROW_ERROR;
        }
        const bool l_null =
            (mem_entry == nullptr) || AttributeHeader(*mem_entry).isNULL();
        const bool r_null = (arg_len == 0);
        bool done = false;
        if (l_null || r_null) {
          const Uint32 nulls = Interpreter::getNullSemantics(instr);
          if (nulls == Interpreter::IF_NULL_BREAK_OUT) {
            take_branch = true;
            done = true;
          } else if (nulls == Interpreter::IF_NULL_CONTINUE) {
            done = true;
          }
        }
        if (!done) {
          int res1;
          if (l_null || r_null) {
            res1 = (l_null && r_null) ? 0 : l_null ? -1 : 1;
          } else {
            if (unlikely(sql_type.m_cmp == nullptr)) return EMB_NULL_ROW_ERROR;
            /* The entry holds the column as stored; do not read past it */
            const Uint32 byte_size = AttributeHeader(*mem_entry).getByteSize();
            if (attr_len > byte_size) attr_len = byte_size;
            /* As DBTUP: only values the compare function takes, CHAR
             * values of different lengths padded */
            const char* const val_l =
                reinterpret_cast<const char*>(mem_entry + 1);
            const char* const val_r =
                reinterpret_cast<const char*>(&emb_prog[pc + meta_words]);
            if (unlikely(!NdbSqlUtil::check_compare_values(
                             type_id, val_l, attr_len, val_r, arg_len))) {
              return EMB_NULL_ROW_ERROR;
            }
            res1 = (*NdbSqlUtil::getStringResultCmp(type_id))(
                cs, val_l, attr_len, val_r, arg_len);
          }
          take_branch =
              nullRowCondHolds(Interpreter::getBinaryCondition(instr), res1);
        }
        if (!take_branch) pc += operand_words;
        break;
      }
      case Interpreter::BRANCH_LINKED_OP_LINKED: {
        /* Two linked entries, as Dbtup's handleBranchLinkedOpLinked:
         * [instr][posL << 16 | posR][typeId << 16 | csNumber]
         * [sizeL << 16 | sizeR] */
        if (unlikely(emb_len - pc < 3)) return EMB_NULL_ROW_ERROR;
        const Uint32 pos_word = emb_prog[pc];
        const Uint32 type_word = emb_prog[pc + 1];
        const Uint32 size_word = emb_prog[pc + 2];
        const NdbSqlUtil::Type& sql_type =
            NdbSqlUtil::getType(type_word >> 16);
        if (unlikely(sql_type.m_cmp == nullptr)) return EMB_NULL_ROW_ERROR;
        const CHARSET_INFO* cs = nullptr;
        if (unlikely(!NdbSqlUtil::get_compare_collation(
                         type_word >> 16, type_word & 0xFFFF, &cs))) {
          return EMB_NULL_ROW_ERROR;
        }
        const Uint32* left = CteLinkedAttr::linkedEntryAH(
            linked_attr_data, linked_attr_len, pos_word >> 16);
        const Uint32* right = CteLinkedAttr::linkedEntryAH(
            linked_attr_data, linked_attr_len, pos_word & 0xFFFF);
        const bool l_null = (left == nullptr) || AttributeHeader(*left).isNULL();
        const bool r_null =
            (right == nullptr) || AttributeHeader(*right).isNULL();
        bool done = false;
        if (l_null || r_null) {
          const Uint32 nulls = Interpreter::getNullSemantics(instr);
          if (nulls == Interpreter::IF_NULL_BREAK_OUT) {
            take_branch = true;
            done = true;
          } else if (nulls == Interpreter::IF_NULL_CONTINUE) {
            done = true;
          }
        }
        if (!done) {
          int res1;
          if (l_null || r_null) {
            res1 = (l_null && r_null) ? 0 : l_null ? -1 : 1;
          } else {
            Uint32 size_l = size_word >> 16;
            Uint32 size_r = size_word & 0xFFFF;
            if (size_l > AttributeHeader(*left).getByteSize()) {
              size_l = AttributeHeader(*left).getByteSize();
            }
            if (size_r > AttributeHeader(*right).getByteSize()) {
              size_r = AttributeHeader(*right).getByteSize();
            }
            const char* const val_l = reinterpret_cast<const char*>(left + 1);
            const char* const val_r =
                reinterpret_cast<const char*>(right + 1);
            if (unlikely(!NdbSqlUtil::check_compare_values(
                             type_word >> 16, val_l, size_l, val_r,
                             size_r))) {
              return EMB_NULL_ROW_ERROR;
            }
            res1 = (*NdbSqlUtil::getStringResultCmp(type_word >> 16))(
                cs, val_l, size_l, val_r, size_r);
          }
          take_branch =
              nullRowCondHolds(Interpreter::getBinaryCondition(instr), res1);
        }
        if (!take_branch) pc += 3;
        break;
      }
      case Interpreter::BRANCH_ATTR_EQ_NULL:
        take_branch = true;
        break;
      case Interpreter::BRANCH_ATTR_NE_NULL:
        pc++;  // the attribute id word
        break;
      case Interpreter::BRANCH_LINKED_EQ_NULL:
        take_branch =
            (mem_entry == nullptr) || AttributeHeader(*mem_entry).isNULL();
        break;
      case Interpreter::BRANCH_LINKED_NE_NULL:
        take_branch =
            (mem_entry != nullptr) && !AttributeHeader(*mem_entry).isNULL();
        break;
      case Interpreter::WRITE_INTERPRETER_OUTPUT: {
        const Uint32 output_inx = instr >> 16;
        if (unlikely(reg_type[reg] != Interpreter::REG_TYPE_INT ||
                     output_inx >=
                         AttributeHeader::MaxInterpreterOutputIndex)) {
          return EMB_NULL_ROW_ERROR;
        }
        if (output_inx == 0) {
          /* ProcessRec uses the first word of output 0 */
          Uint32 words[2];
          memcpy(words, &reg_value[reg], sizeof(words));
          output = words[0];
          output_defined = true;
        }
        break;
      }
      case Interpreter::EXIT_OK:
        if (unlikely(!output_defined)) return EMB_NULL_ROW_ERROR;
        *skip_offset = output;
        return EMB_NULL_ROW_OUTPUT;
      case Interpreter::EXIT_REFUSE: {
        /* The filter codes of Dbtup's handleExitRefuseAgg */
        const Uint32 code = instr >> 16;
        if (code == 0 || code == 626 || code == 899 ||
            (code >= 6000 && code <= 6999)) {
          return EMB_NULL_ROW_REJECT;
        }
        return EMB_NULL_ROW_ERROR;
      }
      default:
        /* READ_*_MEM_TO_REG */
        return EMB_NULL_ROW_UNSUPPORTED;
    }
    if (take_branch) {
      /* Relative to the branch instruction; Init allows forward only.
       * A zero offset would not move. */
      const Uint32 offset = (instr >> 16) & 0x7FFF;
      if (unlikely((instr >> 31) != 0 || offset == 0)) {
        return EMB_NULL_ROW_ERROR;
      }
      pc = instr_pos + offset;
    }
  }
  /* Ran past the end without EXIT_OK (ZOUTSIDE_OF_PROGRAM_ERROR) */
  return EMB_NULL_ROW_ERROR;
}

Int32 JoinAggInterpreter::ProcessRec(Dbtup* block_tup,
        Dbtup::KeyReqStruct* req_struct,
        Uint32 thread_id,
        EmulatedJamBuffer *jamBuf,
        uchar* xfrm_buf,
        Uint32 xfrm_buf_len,
        Uint32* attr_read_buf) {
  m_current_thread_id = thread_id;
  /*
   * Normal row processing binds m_attr_read_buf from DBTUP.  Null-extended
   * rows have no tuple to read and pass the per-LDM scratch buffer directly.
   */
  if (attr_read_buf != nullptr) {
    m_attr_read_buf = attr_read_buf;
  } else {
    require(block_tup != nullptr);
    m_attr_read_buf = block_tup->getAggAttrReadBuf();
  }
  if (!m_inited) {
    g_eventLogger->debug("AggInterpreter::ProcessRec ZAGG_OTHER_ERROR: not inited");
    return ZAGG_OTHER_ERROR;
  }
  if (!m_null_local_columns) {
    thrjam(jamBuf);
    if (req_struct->read_length != 0) {
      g_eventLogger->debug("AggInterpreter::ProcessRec ZAGG_OTHER_ERROR at entry: "
              "read_length=%u", req_struct->read_length);
      return ZAGG_OTHER_ERROR;
    }
  }

  AggResItem* agg_res_ptr = nullptr;
  if (m_n_gb_cols) {
    if (!m_gb_types_inited) {
      if (m_null_local_columns) {
        thrjam(jamBuf);
        Int32 err = initGBTypesForNullLocal(jamBuf);
        if (unlikely(err != 0)) return err;
      } else {
        thrjam(jamBuf);
        Int32 err = initGBTypes(block_tup,
                                req_struct,
                                m_linked_attr_data,
                                m_linked_attr_len,
                                /*requireMetadata=*/true,
                                jamBuf);
        if (unlikely(err != 0)) return err;
      }
    }
    char* agg_rec = nullptr;

    AttributeHeader* header = nullptr;
    m_attr_read_pos = 0;
    for (Uint32 i = 0; i < m_n_gb_cols; i++) {
      thrjamDebug(jamBuf);
      Uint32 attr_id = m_gb_cols[i] >> 16;
      if ((attr_id & 0x8000) != 0) {
        thrjamDebug(jamBuf);
        /* Linked GROUP BY column — must have a linked-attr buffer.
         * If the attr_id has the linked flag set but
         * m_linked_attr_data is null, the API caller didn't
         * addLinkedProjection() for the position the aggregator
         * references — fail cleanly rather than falling through to
         * the local-column path, which would read tabDescriptor at
         * attr_id=0x8000+pos and crash. */
        if (unlikely(m_linked_attr_data == nullptr)) {
          g_eventLogger->debug(
              "JoinAggInterpreter::ProcessRec: linked GB col %u "
              "(attr_id=0x%x) but m_linked_attr_data is NULL — "
              "API likely missing addLinkedProjection for the "
              "position", i, attr_id);
          return ZAGG_OTHER_ERROR;
        }
        Uint32 position = attr_id & 0x7FFF;
        thrjamDataDebug(jamBuf, position);
        thrjamDataDebug(jamBuf, m_linked_attr_len);
        const Uint32* ah = CteLinkedAttr::linkedEntryAH(
            m_linked_attr_data, m_linked_attr_len, position);
        if (unlikely(ah == nullptr)) {
          g_eventLogger->debug("JoinAggInterpreter::ProcessRec ZAGG_OTHER_ERROR: "
              "Linked GROUP BY position %u not found in linked buffer "
              "or malformed (linked_len=%u)", position, m_linked_attr_len);
          return ZAGG_OTHER_ERROR;
        }
        const Uint32 words = 1 + AttributeHeader::getDataSize(*ah);
        thrjamDataDebug(jamBuf, words);
        if (unlikely(words > g_attr_read_buf_len_ - m_attr_read_pos)) {
          g_eventLogger->debug("JoinAggInterpreter::ProcessRec ZAGG_OTHER_ERROR: "
              "Linked GROUP BY position %u does not fit the key buffer "
              "(pos=%u words=%u)", position, m_attr_read_pos, words);
          return ZAGG_OTHER_ERROR;
        }
        const Uint32 col_pos = m_attr_read_pos;
        memcpy(m_attr_read_buf + col_pos, ah, words * sizeof(Uint32));
        header = reinterpret_cast<AttributeHeader*>(m_attr_read_buf + col_pos);
        m_attr_read_pos += words;
        if (m_gb_types[i].substrPos != 0) {
          thrjamDebug(jamBuf);
          /* kOpGroupKeySubstr: the key is a SUBSTRING of the linked
           * column.  The value came in a request: one that is not of the
           * column's type fails the row. */
          Int32 err = applyGBKeySubstr(i, col_pos);
          if (unlikely(err != 0)) return err;
        } else if (m_gb_types[i].extractUnit != AGG_GB_EXTRACT_NONE) {
          thrjamDebug(jamBuf);
          /* kOpGroupKeyExtract: the key is the year of the linked
           * date.  A value that is not a DATE fails the row. */
          Int32 err = applyGBKeyExtract(i, col_pos);
          if (unlikely(err != 0)) return err;
        }
      } else {
        if (m_null_local_columns) {
          thrjam(jamBuf);
          AttributeHeader null_ah(attr_id, 0);
          m_attr_read_buf[m_attr_read_pos] = null_ah.m_value;
          header = reinterpret_cast<AttributeHeader*>(
              m_attr_read_buf + m_attr_read_pos);
          m_attr_read_pos += 1;
        } else {
          thrjam(jamBuf);
          /* Normal (non-linked) GROUP BY column.  Only a real scanned-table
           * request supplies a valid tablePtrP; a CTE agg feed sets it to
           * nullptr.  Abort rather than read a table column that does not
           * exist in this context (see initGBTypes for the rationale). */
          if (unlikely(req_struct == nullptr ||
                       req_struct->tablePtrP == nullptr)) {
            g_eventLogger->debug(
                "JoinAggInterpreter::ProcessRec: normal GROUP BY column %u "
                "referenced in a CTE agg-feed with no scanned table — "
                "aborting query", m_gb_cols[i] >> 16);
            return ZAGG_OTHER_ERROR;
          }
          const Uint32 col_pos = m_attr_read_pos;
          int ret = block_tup->readSingleAttribute(
              req_struct, m_gb_cols[i] >> 16,
              m_attr_read_buf + col_pos,
              g_attr_read_buf_len_ - col_pos);
          if (ret < 0) {
            DEB_AGG(("read group by column error: %d", ret));
            return -ret;
          }
          header = reinterpret_cast<AttributeHeader*>(m_attr_read_buf + col_pos);
          m_attr_read_pos += Uint32(ret);
          if (m_gb_types[i].substrPos != 0) {
            thrjamDebug(jamBuf);
            /* kOpGroupKeySubstr: the key is a SUBSTRING of the column.
             * The NULL of a NULL-extended row, above, stays a NULL. */
            Int32 err = applyGBKeySubstr(i, col_pos);
            if (unlikely(err != 0)) return err;
          } else if (m_gb_types[i].extractUnit != AGG_GB_EXTRACT_NONE) {
            thrjamDebug(jamBuf);
            /* kOpGroupKeyExtract: the key is the year of the date.
             * The NULL of a NULL-extended row, above, stays a NULL. */
            Int32 err = applyGBKeyExtract(i, col_pos);
            if (unlikely(err != 0)) return err;
          }
        }
      }
    }

    /* CTE mode: normalize each GB column's AttributeHeader attrId to
     * its column position (0..N-1) so stored keys match the virtual
     * CTE attrIds that DBSPJ uses to build CTE_LOOKUP keys. Preserves
     * byteSize/flags in the low 16 bits; only the attrId bits change. */
    if (m_cte_mode) {
      Uint32* p = m_attr_read_buf;
      Uint32* end = m_attr_read_buf + m_attr_read_pos;
      for (Uint32 i = 0; i < m_n_gb_cols && p < end; i++) {
        AttributeHeader ah(*p);
        *p = (i << 16) | (*p & 0x0000FFFF);
        p += 1 + ah.getDataSize();
      }
    }

    Uint32 len_in_char = m_attr_read_pos * sizeof(Uint32);
    /* A linked GROUP BY column's value comes from the linked buffer,
     * which DBSPJ copies from the API's P_DATA tokens, and its type
     * from a CTE marker or the setup metadata.  A VARCHAR value whose
     * length byte runs past it was hashed from past the key, and two
     * such rows in one bucket stopped the data node on cmpVarchar's
     * require, debug or release. */
    if (unlikely(!checkGroupKey(reinterpret_cast<const char*>(m_attr_read_buf),
                                len_in_char))) {
      g_eventLogger->debug("JoinAggInterpreter::ProcessRec ZAGG_OTHER_ERROR: "
          "a GROUP BY value its type cannot hash or compare (key_len=%u)",
          len_in_char);
      return ZAGG_OTHER_ERROR;
    }
    /* One hash per row: a new group is inserted into the bucket the
     * lookup used (nothing changes the table in between). */
    const Uint32 gb_bucket = m_gb_map->hashKey(
        reinterpret_cast<char*>(m_attr_read_buf), len_in_char,
        xfrm_buf, xfrm_buf_len);
    char* found = m_gb_map->findInBucket(
        gb_bucket, reinterpret_cast<char*>(m_attr_read_buf), len_in_char);
    if (found != nullptr) {
      header = reinterpret_cast<AttributeHeader*>(found);
      /* E-5: a collation-equal stored key can be longer or shorter than
       * this row's key; the accumulators follow the stored key. */
      agg_res_ptr = reinterpret_cast<AggResItem*>(
          found + m_gb_map->dataKeyLen(found));
      agg_res_ptr += m_acc_offset;
    } else {
      if (m_max_groups > 0 && m_n_groups >= m_max_groups) {
        return AGG_EVICT_NEEDED;
      }
      Uint32 alloc_error = 0;
      agg_rec = allocGroupData(len_in_char +
                               m_n_agg_results * sizeof(AggResItem),
                               len_in_char, &alloc_error);
      if (unlikely(agg_rec == nullptr)) {
        if (alloc_error == ZAGG_GROUP_TOO_LARGE) {
          /* The group does not fit one query memory chunk: no eviction
           * makes room for it, so fail at once, with a permanent error,
           * instead of evicting every group and then failing as out of
           * query memory. */
          return ZAGG_GROUP_TOO_LARGE;
        }
        /* Nothing may change before this return: handleJoinAggRow
         * evicts a group and re-runs ProcessRec, whose entry check
         * requires read_length == 0. */
        return AGG_EVICT_NEEDED;
      }
      if (req_struct != nullptr) {
        req_struct->read_length = (len_in_char +
                         m_n_agg_results * sizeof(AggResItem)) / sizeof(Int32);
      }
      m_result_size += len_in_char +
                       m_n_agg_results * sizeof(AggResItem);
      memset(agg_rec, 0, len_in_char +
                        m_n_agg_results * sizeof(AggResItem));
      memcpy(agg_rec, reinterpret_cast<char*>(m_attr_read_buf), len_in_char);

      m_gb_map->insertRawInBucket(gb_bucket, agg_rec, xfrm_buf, xfrm_buf_len);
      m_n_groups = m_gb_map->size();
      agg_res_ptr = reinterpret_cast<AggResItem*>(agg_rec + len_in_char);

      assert(m_n_agg_results <= MAX_AGG_N_RESULTS);
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        if (m_cached_agg_ops[i] == kOpCount) {
          /* COUNT starts at 0, see Init. */
          agg_res_ptr[i].type = NDB_TYPE_BIGINT;
          agg_res_ptr[i].value.val_uint64 = 0;
          agg_res_ptr[i].is_unsigned = true;
          agg_res_ptr[i].is_null = false;
          continue;
        }
        agg_res_ptr[i].type = NDB_TYPE_UNDEFINED;
        agg_res_ptr[i].value.val_int64 = 0;
        agg_res_ptr[i].is_unsigned = false;
        agg_res_ptr[i].is_null = true;
      }
      agg_res_ptr += m_acc_offset;
    }
  } else {
    agg_res_ptr = m_agg_results + m_acc_offset;
  }

  /* Phase 4 RONDB-1056: JIT path.
   *
   * Bypass the interpreter loop entirely when a JIT'd entry is
   * cached. Phase 8 GROUP BY lift: grouped programs dispatch too —
   * the group prologue above has already resolved agg_res_ptr to this
   * row's group record, so the JIT'd program runs against the right
   * slots (per-group SQL-NULL semantics come from the glue's
   * value_updated writeback). Multi-leaf (Phase 6-3): every leaf
   * compiles independently, and the per-row leaf switch installs the
   * CURRENT leaf's entry and accumulator count alongside m_prog and
   * m_acc_offset, so shifted layouts dispatch with matching code.
   *
   * The dispatch glue (in DbtupJitGlue.cpp) handles JitState
   * setup, accumulator copy in/out, and helper-context wiring.
   * Per-program decision; the branch predictor folds it after
   * a couple of iterations.
   *
   * NULL-EXTENDED ROWS NEVER DISPATCH (5C-3 verification fix, latent
   * since the outer-join merge): processNullExtendedRow calls in with
   * block_tup == req_struct == nullptr and m_null_local_columns set —
   * there is no local tuple, and only the interpreter loop's
   * kOpLoadCol knows to synthesize NULL AttributeHeaders for it. The
   * JIT has no representation of that mode (its load helpers read a
   * real row via req_struct — the unguarded m_linked_attr_data write
   * below segfaulted on nullptr), and processNullExtendedRow may also
   * have switched m_prog to a DIFFERENT leaf program than the one
   * m_jit_entry was compiled from. Run such rows on the interpreter —
   * the same convention as the per-row fallback. (No 4060 exemption
   * needed: block_tup is nullptr here, which the 4060 check below
   * already skips.) */
  if (m_jit_entry != nullptr && !m_null_local_columns) {
    /* Make this row's linked-attribute buffer visible to the JIT
     * cold-call helpers (ndb_jit_h_read_linked_to_mem reads it via
     * req_struct->m_linked_attr_data). The interpreter path sets these
     * around interpreterAggEmbedded; the JIT path must do the same or
     * every READ_LINKED_TO_MEM sees a NULL buffer (→ all rows treated
     * as linked-NULL). */
    req_struct->m_linked_attr_data = m_linked_attr_data;
    req_struct->m_linked_attr_len = m_linked_attr_len;
    /* Phase 6-3 multi-leaf: agg_res_ptr is ALREADY the leaf's slice
     * (the group prologue added m_acc_offset), the compiled code uses
     * leaf-LOCAL accumulator indices, and m_jit_leaf_n_agg is the
     * leaf's own count — m_n_agg_results holds the COMBINED total in
     * multi-leaf mode and would run the glue's copy/writeback loops
     * past the leaf's slice (and past the group record for the last
     * leaf). The interpreter re-run on a per-row fallback uses the
     * same offset pointer with the same leaf-local indices. */
    const Uint32 jit_n_agg =
        (m_jit_leaf_n_agg != 0) ? m_jit_leaf_n_agg : m_n_agg_results;
    int jit_rc = dbtup_jit_invoke(this, block_tup, req_struct,
                                  m_jit_entry, agg_res_ptr,
                                  jit_n_agg, this);
    req_struct->m_linked_attr_data = nullptr;
    req_struct->m_linked_attr_len = 0;
    if (jit_rc != NDB_JIT_ROW_FALLBACK) {
      m_processed_rows++;
      return jit_rc;
    }
    /* Phase 5A per-row fallback: the row hit a condition the JIT can't
     * represent (NULL column value) — its JIT run was discarded (no
     * writeback). Fall through and run THIS ROW on the interpreter
     * loop below (which re-sets the linked-attr fields itself and
     * counts m_processed_rows). */
  }

#ifdef ERROR_INSERT
  /* ERROR_INSERT 4060: makes JIT-fallback fatal. The MTR test
   * sets it before queries that MUST run on the JIT path; if
   * admission rejected the program (or m_jit_entry isn't set
   * for any other reason), we abort here instead of silently
   * falling through to the interpreter. Lets a test confirm
   * "did this query actually JIT?" without needing a separate
   * stats counter. Compiled out in release builds. */
  if (block_tup != nullptr && block_tup->jit_error_inserted(4060)) {
    g_eventLogger->error(
        "ERROR_INSERT 4060: aggregation program reached the "
        "interpreter loop instead of the JIT path "
        "(m_jit_entry=%p, m_n_gb_cols=%u). Aborting per test "
        "directive - the failing program was expected to admit "
        "+ compile.",
        m_jit_entry, m_n_gb_cols);
    abort();
  }
#endif

  Uint32 value;
  DataType type;
  bool is_unsigned;
  Uint32 reg_index;
  /* reg_index2 / agg_index used only by shared opcodes — moved to base
   * helper in Step 1.4. */
  const Uint32* attrDescriptor = nullptr;
  Uint32 linked_word0 = 0;
  Uint32 linked_word1 = 0;
  bool linked_cte_attr = false;
  /* decimal_info / precision / scale / dec_ret / dec_val_dbl /
   * dec_val_ll / dec_val_ull moved into
   * AggInterpreterBase::loadColumnTypedFromBuf in Step 3 Cand-B. */

  Uint32 exec_pos = m_agg_prog_start_pos;
  bool debug_print = (m_frag_id == DEBUG_PA_INTERP_PART_ID);
  /* New row: no string register points into m_attr_read_buf yet, and
   * no register is loaded (K-1, m_loaded_regs). */
  m_attr_read_hwm = 0;
  m_loaded_regs = 0;
  while (exec_pos < m_prog_len) {
    const Uint32 load_program_offset =
        ((m_acc_offset & 0xFFFF) << 16) | (exec_pos & 0xFFFF);
    value = m_prog[exec_pos++];
    Uint8 op = (value & 0xFC000000) >> 26;
    int ret = 0;
    /* Rewind to the string high-water mark, not to 0: a string loaded
     * earlier in this row still points into the buffer below the mark
     * (m_attr_read_hwm, AggInterpreterBase.hpp). */
    m_attr_read_pos = m_attr_read_hwm;
    AttributeHeader* header = nullptr;

    switch (op) {
      case kOpLoadCol: {
        type = decodeLoadColType(value);
        is_unsigned = IsUnsigned(type);
        reg_index = (value & 0x000F0000) >> 16;
        linked_word0 = 0;
        linked_word1 = 0;
        linked_cte_attr = false;
        Uint32 col_id_raw = value & 0x0000FFFF;
        if ((col_id_raw & 0x8000) != 0 && m_linked_attr_data != nullptr) {
          /* Phase 5F-2: the walk + metadata resolution is shared with
           * the JIT facades (readLinkedAttrIntoBuf) — zero drift. */
          Uint32 position = col_id_raw & 0x7FFF;
          Int32 lrret = readLinkedAttrIntoBuf(
              position, (Int64)load_program_offset,
              &header, &linked_word0, &linked_word1);
          if (lrret != 0) return lrret;
          linked_cte_attr = true;
          attrDescriptor = nullptr;
        } else if (m_null_local_columns) {
          AttributeHeader null_ah(col_id_raw, 0);
          m_attr_read_buf[m_attr_read_pos] = null_ah.m_value;
          header = reinterpret_cast<AttributeHeader*>(
              m_attr_read_buf + m_attr_read_pos);
          attrDescriptor = nullptr;
        } else {
          /* Normal (non-linked) column load.  The value still comes from the
           * scanned tuple, but type/charset metadata must come from the
           * JOIN_AGG_SETUP_REQ metadata cache. */
          const LoadColumnMeta *meta =
              findLoadColumnMeta(load_program_offset);
          if (unlikely(meta == nullptr)) {
            return ZAGG_OTHER_ERROR;
          }
          linked_word0 = CteLinkedAttr::encodeWord0(meta->typeId,
                                                    meta->maxBytes);
          linked_word1 = CteLinkedAttr::encodeWord1(meta->csNumber);
          linked_cte_attr = true;
          if (unlikely(req_struct == nullptr ||
                       req_struct->tablePtrP == nullptr)) {
            return ZAGG_OTHER_ERROR;
          }
          ret = block_tup->readSingleAttribute(
              req_struct, col_id_raw,
              m_attr_read_buf + m_attr_read_pos,
              g_attr_read_buf_len_ - m_attr_read_pos);
          if (ret < 0) {
            DEB_AGG(("read column error: %d", ret));
            return -ret;
          }
          header = reinterpret_cast<AttributeHeader*>(m_attr_read_buf + m_attr_read_pos);
          attrDescriptor = nullptr;
          assert(header->getAttributeId() == col_id_raw);
        }
        Int32 lret = loadColumnTypedFromBuf(
            type, is_unsigned, reg_index, header, attrDescriptor,
            linked_cte_attr, linked_word0, linked_word1,
            req_struct, exec_pos, "JoinAggInterpreter");
        if (lret != 0) return lret;
        break;
      }
      case kOpEmbeddedInterp:
      {
        Uint32 emb_len = value & 0xFFFF;
        if (exec_pos + emb_len > m_prog_len) return ZAGG_OTHER_ERROR;

        if (m_null_local_columns) {
          /*
           * Null-extended row: there is no tuple to run the embedded
           * interpreter on.  Evaluate the condition with the local
           * columns NULL, so that e.g. CASE WHEN oj.v > 5 takes the ELSE
           * arm (E-4).
           */
          thrjam(jamBuf);
          Uint32 skip_offset = 0;
          const EmbeddedNullRowResult res = evalEmbeddedForNullRow(
              &m_prog[exec_pos], emb_len, m_linked_attr_data,
              m_linked_attr_len, m_null_row_meta_tup, m_registers,
              m_loaded_regs, &skip_offset);
          if (unlikely(res == EMB_NULL_ROW_ERROR)) {
            return ZAGG_EMBEDDED_INTERP_ERROR;
          }
          if (res == EMB_NULL_ROW_UNSUPPORTED) {
            /*
             * The condition needs DBTUP (READ_*_MEM_TO_REG, or
             * BRANCH_MEM_OP_ARG without meta_tup).  Skip the embedded
             * program and take the THEN path as before; local column
             * reads return NULL there.
             */
            thrjam(jamBuf);
            exec_pos += emb_len;
          } else if (res == EMB_NULL_ROW_REJECT ||
                     skip_offset == AGG_EMBEDDED_INTERP_STOP_PROGRAM) {
            exec_pos = m_prog_len;
          } else if (unlikely(!embeddedSkipTarget(exec_pos + emb_len,
                                                  skip_offset, &exec_pos))) {
            return ZAGG_EMBEDDED_INTERP_ERROR;
          }
          break;
        }

        Uint32 saved_instr_count = req_struct->no_exec_instructions;
        req_struct->no_exec_instructions = 0;

        // Make linked attr data available to the NDB interpreter for
        // READ_LINKED_TO_MEM / BRANCH_MEM_OP_ARG instructions.
        req_struct->m_linked_attr_data = m_linked_attr_data;
        req_struct->m_linked_attr_len = m_linked_attr_len;

        /* Output slot 0 must be written by this embedded program, not
         * by an earlier one on the same row. */
        req_struct->m_interpreter_output_defined &= ~1U;
        int rc = block_tup->interpreterAggEmbedded(
            req_struct->signal, req_struct,
            &m_prog[exec_pos], emb_len,
            m_registers, m_loaded_regs);

        req_struct->no_exec_instructions = saved_instr_count;
        req_struct->m_linked_attr_data = nullptr;
        req_struct->m_linked_attr_len = 0;

        /* EXIT_REFUSE with a filter error code surfaces as
         * INTERPRETER_FILTER_REJECT: the row is filtered out, so stop
         * processing this row's aggregation program — identical to a
         * STOP_PROGRAM skip_offset. Any other negative rc is a genuine
         * interpreter error. */
        if (rc == Dbtup::INTERPRETER_FILTER_REJECT) {
          exec_pos = m_prog_len;
          break;
        }
        if (rc < 0) return ZAGG_EMBEDDED_INTERP_ERROR;

        if (unlikely((req_struct->m_interpreter_output_defined & 1U) == 0)) {
          return ZAGG_EMBEDDED_INTERP_ERROR;
        }
        Uint32 skip_offset = block_tup->c_interpreter_output[0];
        if (skip_offset == AGG_EMBEDDED_INTERP_STOP_PROGRAM) {
          exec_pos = m_prog_len;
        } else if (unlikely(!embeddedSkipTarget(exec_pos + emb_len,
                                                skip_offset, &exec_pos))) {
          return ZAGG_EMBEDDED_INTERP_ERROR;
        }
        break;
      }

      default: {
        /* Step 1.4: arithmetic / aggregate / mov / setnull / skip /
         * loadconst are handled by the shared base helper.  Per-class
         * arms above stay for kOpLoadCol (linked-attr / CTE / NULL
         * injection) and kOpEmbeddedInterp (req_struct linked-attr
         * setup). */
        bool op_handled = false;
        Int32 op_ret = executeStandardOpcode(op, value, exec_pos,
                                              agg_res_ptr, debug_print,
                                              &op_handled);
        if (!op_handled) return ZAGG_WRONG_OPERATION;
        if (op_ret != 0) return op_ret;
        break;
      }
    }
  }
  m_processed_rows++;
#ifdef DEBUG_CTE
  if ((m_processed_rows % 128) == 0) {
    DEB_CTE(("(0x%p)->m_processed_rows = %llu, ProcessRec",
      this, m_processed_rows));
  }
#endif
  return 0;
}

Int32 JoinAggInterpreter::processRecWithLinkedAttrs(
    Dbtup* block_tup,
    Dbtup::KeyReqStruct* req_struct,
    const Uint32* linked_attr_data,
    Uint32 linked_attr_len,
    Uint32 thread_id,
    EmulatedJamBuffer *jamBuf,
    const LeafProgram* leaf) {
  std::unique_lock<std::mutex> lock(m_mutex, std::defer_lock);
  if (m_use_mutex) lock.lock();

  // Switch to leaf program under mutex protection.
  // For single-leaf queries, leaf is nullptr — no switch needed.
  // Phase 6-3: the leaf's JIT entry and accumulator count switch WITH
  // the program — running leaf 0's compiled code against leaf N's
  // m_acc_offset layout would silently corrupt accumulators, which is
  // why the old compile gate (m_num_leaves == 1) existed. Every
  // multi-leaf row passes a non-null leaf (handleJoinAggRow decodes
  // leafIndex from the encoded state key), so the entry is always the
  // current leaf's.
  if (leaf != nullptr) {
    thrjam(jamBuf);
    m_prog = const_cast<Uint32*>(leaf->m_agg_program);
    m_prog_len = leaf->m_agg_program_len;
    m_agg_prog_start_pos = leaf->m_agg_prog_start_pos;
    m_insn_starts = leaf->m_insn_starts;
    m_acc_offset = leaf->m_acc_offset;
    m_jit_entry = leaf->m_jit_entry;
    /* ronsql_jit item 15: a single-leaf program's JIT'd kOpAvg writes
     * its COUNT into the hidden slots Init appended after the header's
     * count, so the dispatch/writeback count must include them; in
     * multi-leaf mode (m_agg_ops_cached) the hidden slots sit beyond
     * the COMBINED total and kOpAvg is not lowered — keep the leaf's
     * own slice count. */
    m_jit_leaf_n_agg = leaf->m_n_agg_results +
                       (m_agg_ops_cached ? 0 : m_n_hidden_slots);
  }

  m_linked_attr_data = linked_attr_data;
  m_linked_attr_len = linked_attr_len;

  // When called without a table reference (CTE_LOOKUP agg feed),
  // treat local columns as NULL to avoid nullptr dereference in ProcessRec.
  if (block_tup == nullptr) {
    thrjam(jamBuf);
    m_null_local_columns = true;
  }

  // D26: the build path runs on this LDM thread (block_tup is its own Dbtup),
  // so the group-key hash uses that thread's private xfrm scratch.
  Int32 ret = ProcessRec(block_tup, req_struct, thread_id, jamBuf,
                         block_tup->getAggXfrmBuf(),
                         block_tup->getAggXfrmBufLen());

  m_null_local_columns = false;
  m_linked_attr_data = nullptr;
  m_linked_attr_len = 0;
  return ret;
}

Int32 JoinAggInterpreter::evictOneGroup(Uint32* buf, Uint32 buf_words,
                                         Uint32* words_written,
                                         uchar* xfrm_buf,
                                         Uint32 xfrm_buf_len) {
  if (m_gb_map == nullptr || m_gb_map->empty()) {
    return -1;
  }

  static const Uint32 MAX_CHUNK_SCAN = 10;
  MemChunk* target = nullptr;
  Uint32 scanned = 0;
  for (MemChunk* c = m_chunks; c != nullptr && scanned < MAX_CHUNK_SCAN;
       c = c->next, scanned++) {
    if (c->group_list != nullptr &&
        (target == nullptr || c->live_groups < target->live_groups)) {
      target = c;
      if (target->live_groups == 1) break;
    }
  }

  require(target != nullptr);

  /* The group at the head of the chunk's list leaves the list below,
   * once it fits a result record: one that does not stays in the list
   * and the table, and the caller fails the operation. */
  char* raw = target->group_list;
  Uint32 key_len = *reinterpret_cast<Uint32*>(raw + 2 * sizeof(char*));
  char* data_ptr = raw + GROUP_LINK_OVERHEAD;
  Uint32 v_len_base = val_len();
  AggResItem* slots = reinterpret_cast<AggResItem*>(data_ptr + key_len);
  // Phase I.6 (F.2-K.5): include any appended string-payload region
  // in the wire-size budget; switch marker to AGG_CHAR_RESULT.
  const bool has_strings = hasStringSlots();
  const Uint32 marker = has_strings
      ? AttributeHeader::AGG_CHAR_RESULT
      : AttributeHeader::AGG_RESULT;
  const Uint32 payload_bytes = has_strings ? stringPayloadSize(slots) : 0;
  const Uint32 v_len_total = v_len_base + payload_bytes;
  const Uint32 data_words = (key_len + v_len_total) >> 2;
  const Uint32 total_words = 4 + data_words;

  if (total_words > buf_words ||
      unlikely(!resultLensFit(key_len, v_len_total))) {
    return -1;
  }
  target->group_list = *reinterpret_cast<char**>(raw);

  Uint32 pos = 0;
  buf[pos++] = marker << 16 | 0x0721;
  buf[pos++] = m_n_gb_cols << 16 | m_n_agg_results;
  buf[pos++] = 1;
  buf[pos++] = key_len << 16 | v_len_total;
  memcpy(&buf[pos], data_ptr, key_len + v_len_base);
  if (payload_bytes > 0) {
    encodeStringPayload(slots, reinterpret_cast<char*>(
        &buf[pos + ((key_len + v_len_base) >> 2)]));
  }
  pos += data_words;

  *words_written = pos;

  m_result_size -= (key_len + v_len_base);
  m_n_groups--;

  // Phase I.6 (F.2-K.4e): release per-(group, slot) string winner
  // buffers before the group leaves the local hash table.  K.5
  // wire-format emit has already substituted payload into the
  // outbound packet above, so val_ptr is safe to free here.
  freeGroupStringSlots(slots);
  m_gb_map->erase(data_ptr, key_len, xfrm_buf, xfrm_buf_len);
  freeGroupData(data_ptr);

  return 0;
}

Int32 JoinAggInterpreter::finalizeResults() {
  return 0;
}


static bool isStringAggType(DataType type) {
  return type == NDB_TYPE_CHAR ||
         type == NDB_TYPE_VARCHAR ||
         type == NDB_TYPE_LONGVARCHAR;
}

static Uint32 stringPrefixBytes(DataType type) {
  return type == NDB_TYPE_CHAR ? 0 :
         type == NDB_TYPE_VARCHAR ? 1 : 2;
}

static bool isMaxAggOp(Uint8 op) {
  return op == kOpMax || op == kOpMaxBigint || op == kOpMaxDouble;
}

static void freeStringAggSlot(AggResItem* slot) {
  if (isStringAggType(slot->type) && slot->value.val_ptr != nullptr) {
    lc_ndbd_pool_free(slot->value.val_ptr);
    slot->value.val_ptr = nullptr;
  }
}

static Int32 copyStringAggSlot(AggResItem* dst,
                               const AggResItem* src,
                               const StringResult* string_results,
                               Uint32 agg_index,
                               Uint32 thread_id) {
  const char* src_buf = static_cast<const char*>(src->value.val_ptr);
  if (src_buf == nullptr) {
    return ZAGG_OTHER_ERROR;
  }
  const Uint16 payload_len = *reinterpret_cast<const Uint16*>(src_buf);
  const Uint32 prefix = (string_results != nullptr) ?
      string_results[agg_index].prefix_bytes : stringPrefixBytes(src->type);
  const Uint32 byte_size = prefix + payload_len;
  Uint32 alloc_size = (4 + byte_size + 15) & ~15U;
  if (alloc_size < 16) alloc_size = 16;
  char* dst_buf = static_cast<char*>(
      lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY, thread_id, false));
  if (dst_buf == nullptr) {
    return ZAGG_ALLOC_MEM_FAILED;
  }
  Uint16* hdr = reinterpret_cast<Uint16*>(dst_buf);
  hdr[0] = payload_len;
  hdr[1] = static_cast<Uint16>(alloc_size - 4);
  if (byte_size > 0) {
    memcpy(dst_buf + 4, src_buf + 4, byte_size);
  }
  *dst = *src;
  dst->value.val_ptr = dst_buf;
  return 0;
}

static Int32 assignStringAggSlot(AggResItem* dst,
                                 AggResItem* src,
                                 const StringResult* string_results,
                                 Uint32 agg_index,
                                 Uint32 thread_id,
                                 bool move_src) {
  freeStringAggSlot(dst);
  if (move_src) {
    *dst = *src;
    src->value.val_ptr = nullptr;
    src->is_null = true;
    src->type = NDB_TYPE_UNDEFINED;
    return 0;
  }
  return copyStringAggSlot(dst, src, string_results, agg_index, thread_id);
}

static Int32 mergeStringAccumulator(AggResItem* dst,
                                    AggResItem* src,
                                    const StringResult* string_results,
                                    Uint32 agg_index,
                                    Uint8 op,
                                    Uint32 thread_id,
                                    bool move_src) {
  if (src->type == NDB_TYPE_UNDEFINED || src->is_null) {
    return 0;
  }
  if (dst->type == NDB_TYPE_UNDEFINED || dst->is_null) {
    return assignStringAggSlot(dst, src, string_results, agg_index,
                               thread_id, move_src);
  }
  const char* src_buf = static_cast<const char*>(src->value.val_ptr);
  const char* dst_buf = static_cast<const char*>(dst->value.val_ptr);
  if (src_buf == nullptr || dst_buf == nullptr) {
    return ZAGG_OTHER_ERROR;
  }
  const Uint16 src_payload_len = *reinterpret_cast<const Uint16*>(src_buf);
  const Uint16 dst_payload_len = *reinterpret_cast<const Uint16*>(dst_buf);
  const Uint32 prefix = (string_results != nullptr) ?
      string_results[agg_index].prefix_bytes : stringPrefixBytes(src->type);
  const Uint32 src_len = prefix + src_payload_len;
  const Uint32 dst_len = prefix + dst_payload_len;
  /* A CASE's arms can be CHAR columns of different sizes.  src->type is
   * CHAR, VARCHAR or LONGVARCHAR (mergeAccumulators calls this only for
   * those), each with a compare function. */
  NdbSqlUtil::Cmp* const cmp_fn = NdbSqlUtil::getStringResultCmp(src->type);
  const CHARSET_INFO* charset = (string_results != nullptr) ?
      string_results[agg_index].charset : nullptr;
  if (unlikely(charset == nullptr)) {
    /* The collation compare dereferences the charset.  A string slot
     * gets its collation from the setup metadata or from a local row; a
     * slot first described by a redistributed value has none, since the
     * collation is not sent.  That takes a request without the metadata,
     * which is API input: fail the query rather than the node. */
    return ZAGG_OTHER_ERROR;
  }
  const int cmp = (*cmp_fn)(charset,
                            src_buf + 4, src_len,
                            dst_buf + 4, dst_len);
  const bool replace = isMaxAggOp(op) ? (cmp > 0) : (cmp < 0);
  if (!replace) {
    return 0;
  }
  return assignStringAggSlot(dst, src, string_results, agg_index,
                             thread_id, move_src);
}

static Int32 mergeAccumulators(AggResItem* dst, AggResItem* src,
                               Uint32 n_agg_results,
                               const Uint8* agg_ops,
                               const StringResult* string_results,
                               Uint32 thread_id,
                               bool move_src_strings) {
  for (Uint32 i = 0; i < n_agg_results; i++) {
    if (src[i].type == NDB_TYPE_UNDEFINED) continue;
    if (isStringAggType(src[i].type)) {
      Int32 ret = mergeStringAccumulator(&dst[i], &src[i],
                                         string_results, i, agg_ops[i],
                                         thread_id, move_src_strings);
      if (ret != 0) {
        return ret;
      }
      continue;
    }
    if (dst[i].type == NDB_TYPE_UNDEFINED) {
      dst[i] = src[i];
      continue;
    }
    if (src[i].is_null) continue;
    if (dst[i].is_null) { dst[i] = src[i]; continue; }
    /* Both slots non-null and numeric — merge with the shared
     * signedness/promotion-correct helper (NdbAggregationCommon.hpp).
     * Propagate a numeric error just like a string-merge error: earlier
     * slots may already have changed, so the caller must abort. */
    const Int32 ret = aggMergeNumericSlot(&dst[i], src[i], agg_ops[i]);
    if (ret != 0) return ret;
  }
  return 0;
}

static Int32 decodeRedistributionStringSlots(
    AggResItem* slots,
    Uint32 n_agg_results,
    const char* appended,
    Uint32 appended_len,
    const StringResult* string_results,
    Uint32 thread_id) {
  const char* p = appended;
  const char* end = appended + appended_len;
  Int32 err = 0;
  Uint32 i = 0;
  for (; i < n_agg_results; i++) {
    if (!isStringAggType(slots[i].type) ||
        slots[i].is_null ||
        slots[i].value.val_ptr == nullptr) {
      continue;
    }
    if (p + sizeof(Uint32) > end) {
      err = ZAGG_OTHER_ERROR;
      break;
    }
    const Uint32 byte_size = *reinterpret_cast<const Uint32*>(p);
    p += sizeof(Uint32);
    const Uint32 padded = (byte_size + 3) & ~3U;
    if (p + padded > end) {
      err = ZAGG_OTHER_ERROR;
      break;
    }
    const Uint32 prefix = (string_results != nullptr) ?
        string_results[i].prefix_bytes : stringPrefixBytes(slots[i].type);
    if (byte_size < prefix) {
      err = ZAGG_OTHER_ERROR;
      break;
    }
    const Uint32 payload_len = byte_size - prefix;
    Uint32 alloc_size = (4 + byte_size + 15) & ~15U;
    if (alloc_size < 16) alloc_size = 16;
    char* dst_buf = static_cast<char*>(
        lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY, thread_id, false));
    if (dst_buf == nullptr) {
      err = ZAGG_ALLOC_MEM_FAILED;
      break;
    }
    Uint16* hdr = reinterpret_cast<Uint16*>(dst_buf);
    hdr[0] = static_cast<Uint16>(payload_len);
    hdr[1] = static_cast<Uint16>(alloc_size - 4);
    if (byte_size > 0) {
      memcpy(dst_buf + 4, p, byte_size);
    }
    slots[i].value.val_ptr = dst_buf;
    p += padded;
  }
  if (err != 0) {
    /* The slots from i on still carry the sender's pointer values (only
     * a presence flag here, addresses on another node): clear them so
     * the caller's cleanup frees only the buffers decoded above. */
    for (; i < n_agg_results; i++) {
      if (isStringAggType(slots[i].type)) {
        slots[i].value.val_ptr = nullptr;
      }
    }
  }
  return err;
}

static void extractAggOps(const Uint32* prog, Uint32 prog_len,
                          Uint32 agg_prog_start_pos,
                          Uint8* agg_ops, Uint32 n_agg_results,
                          const Uint16* avg_hidden_map,
                          Uint32 n_visible_results) {
  memset(agg_ops, 0, n_agg_results);
  Uint32 exec_pos = agg_prog_start_pos;
  while (exec_pos < prog_len) {
    Uint32 value = prog[exec_pos++];
    Uint8 op = (value & 0xFC000000) >> 26;
    Uint32 agg_index;
    switch (op) {
      case kOpSum: case kOpSumBigint: case kOpSumDouble:
      case kOpMax: case kOpMaxBigint: case kOpMaxDouble:
      case kOpMin: case kOpMinBigint: case kOpMinDouble:
      case kOpCount:
        agg_index = value & 0x0000FFFF;
        if (agg_index < n_agg_results) agg_ops[agg_index] = op;
        break;
      case kOpAvg:
        /* The visible dst merges as a SUM, the hidden companion as a
         * COUNT — both commutative, so the merge machinery treats an
         * AVG pair as two ordinary slots (cte_avg_plan.md). */
        agg_index = value & 0x0000FFFF;
        if (agg_index < n_visible_results) {
          agg_ops[agg_index] = kOpSum;
          if (avg_hidden_map != nullptr &&
              avg_hidden_map[agg_index] !=
                  AggInterpreterBase::AVG_NO_HIDDEN &&
              avg_hidden_map[agg_index] < n_agg_results) {
            agg_ops[avg_hidden_map[agg_index]] = kOpCount;
          }
        }
        break;
      case kOpLoadCol: {
        Uint32 type = AggInterpreterBase::decodeLoadColType(value);
        if (type == NDB_TYPE_DECIMAL || type == NDB_TYPE_DECIMALUNSIGNED)
          exec_pos++;
        break;
      }
      case kOpLoadConst:
        exec_pos += 2;
        break;
      case kOpEmbeddedInterp: {
        Uint32 emb_len = value & 0xFFFF;
        exec_pos += emb_len;
        break;
      }
      case kOpSkip:
      case kOpSetRegNull:
        break;
      default:
        break;
    }
  }
}

Int32 JoinAggInterpreter::mergeFrom(JoinAggInterpreter* other,
                                     Uint32 max_groups,
                                     Uint32& remaining,
                                     uchar* xfrm_buf,
                                     Uint32 xfrm_buf_len) {
  assert(other != nullptr);
  assert(m_n_agg_results == other->m_n_agg_results);

  remaining = 0;
  const Int32 string_ret = ensureStringResultsFrom(other->m_string_results);
  if (string_ret != 0) {
    return string_ret;
  }

  if (!m_agg_ops_cached) {
    extractAggOps(m_prog, m_prog_len, m_agg_prog_start_pos,
                  m_cached_agg_ops, m_n_agg_results,
                  m_avg_hidden_map, m_n_visible_results);
    m_agg_ops_cached = true;
  }

  if (m_n_gb_cols == 0) {
    if (other->m_agg_results != nullptr) {
      Int32 ret = mergeAccumulators(m_agg_results, other->m_agg_results,
                                    m_n_agg_results, m_cached_agg_ops,
                                    m_string_results, m_thread_id, true);
      if (ret != 0) {
        g_eventLogger->debug("mergeFrom scalar accumulator merge failed: %d",
                             ret);
        return ret;
      }
    }
    m_processed_rows += other->m_processed_rows;
    DEB_CTE(("(0x%p)->m_processed_rows = %llu, other: 0x%p, cols=0",
      this, m_processed_rows, other));
    return 0;
  }

  if (other->m_gb_map == nullptr || other->m_gb_map->empty()) {
    m_processed_rows += other->m_processed_rows;
    DEB_CTE(("(0x%p)->m_processed_rows = %llu, other: 0x%p, empty map",
      this, m_processed_rows, other));
    return 0;
  }

  endRowsPhase();  // other threads' groups join ours
  /* Drain `other` in bucket order (popNext resumes where the previous
   * batch stopped).  The two tables grow independently (linear hashing,
   * AggHashTable.hpp), so a group's bucket in this table is its source
   * bucket only while both have the same geometry; otherwise it is
   * rehashed on this table. */
  const Uint32 v_len = val_len();
  Uint32 count = 0;
  Uint32 src_b = 0;
  char* other_data;
  while ((other_data = other->m_gb_map->popNext(&src_b)) != nullptr) {
    Uint32 other_key_len =
      *reinterpret_cast<Uint32*>(other_data - JoinGBHashTable::OVERHEAD +
                                 JoinGBHashTable::KEY_LEN_OFFSET);

    const Uint32 b = m_gb_map->sameGeometry(*other->m_gb_map)
        ? src_b
        : m_gb_map->hashKey(other_data, other_key_len,
                            xfrm_buf, xfrm_buf_len);
    char* my_data = m_gb_map->findInBucket(b, other_data, other_key_len);
    if (my_data != nullptr) {
      AggResItem *other_items =
        reinterpret_cast<AggResItem *>(other_data + other_key_len);
      /* E-5: the keys are collation-equal, not always of equal length. */
      AggResItem *my_items =
        reinterpret_cast<AggResItem *>(my_data +
                                       m_gb_map->dataKeyLen(my_data));
      Int32 ret = mergeAccumulators(my_items, other_items, m_n_agg_results,
                                    m_cached_agg_ops, m_string_results,
                                    m_thread_id, true);
      /* The merge moved every winning string value into my_items and
       * cleared it in other_items; the losing values are still owned
       * by the source group, which leaves `other` here: free them with
       * it (the popped group is no longer reachable by teardown). */
      other->freeGroupStringSlots(other_items);
      if (ret != 0) {
        g_eventLogger->debug("mergeFrom group accumulator merge failed: %d",
                             ret);
        other->freeGroupData(other_data);
        return ret;
      }
      other->freeGroupData(other_data);
    } else {
      m_gb_map->insertRawInBucket(b, other_data, xfrm_buf, xfrm_buf_len);
      m_result_size += other_key_len + v_len;
    }
    count++;

    if (max_groups > 0 && count >= max_groups &&
        !other->m_gb_map->empty()) {
      m_n_groups = m_gb_map->size();
      remaining = other->m_gb_map->size();
      return 0;
    }
  }

  if (other->m_chunks != nullptr) {
    /* The moved groups' chunks become ours (MemChunk::owner). */
    for (MemChunk* c = other->m_chunks; c != nullptr; c = c->next) {
      c->owner = this;
    }
    other->m_chunks_tail->next = m_chunks;
    if (m_chunks != nullptr) {
      m_chunks->prev = other->m_chunks_tail;
    } else {
      m_chunks_tail = other->m_chunks_tail;
    }
    m_chunks = other->m_chunks;
    m_chunks->prev = nullptr;
    m_total_chunk_bytes += other->m_total_chunk_bytes;
    other->m_chunks = nullptr;
    other->m_chunks_tail = nullptr;
    other->m_current_chunk = nullptr;
    other->m_total_chunk_bytes = 0;
  }

  m_processed_rows += other->m_processed_rows;
  m_n_groups = m_gb_map->size();
  DEB_CTE(("(0x%p)->m_processed_rows = %llu, other: 0x%p",
    this, m_processed_rows, other));
  return 0;
}

Int32 JoinAggInterpreter::mergeOneGroup(const char* key, Uint32 keyLen,
                                         const char* accumulators,
                                         Uint32 accLen,
                                         uchar* xfrm_buf,
                                         Uint32 xfrm_buf_len) {
  /* Phase I.17e: scalar (no GROUP BY) redistribute reuses this entry
   * point with keyLen == 0 — dispatch to the accumulator-only merge. */
  if (keyLen == 0) {
    return mergeScalarAccumulators(accumulators, accLen);
  }
  if (m_gb_map == nullptr) return -1;

  if (!m_agg_ops_cached) {
    extractAggOps(m_prog, m_prog_len, m_agg_prog_start_pos,
                  m_cached_agg_ops, m_n_agg_results,
                  m_avg_hidden_map, m_n_visible_results);
    m_agg_ops_cached = true;
  }

  const Uint32 v_len = val_len();
  if (accLen < v_len) return -1;
  const Uint32 payload_len = accLen - v_len;
  AggResItem local_items[MAX_AGG_N_RESULTS];
  const AggResItem* src_const_items =
      reinterpret_cast<const AggResItem*>(accumulators);
  if (payload_len > 0) {
    if (m_n_agg_results > MAX_AGG_N_RESULTS) return -1;
    memcpy(local_items, src_const_items, v_len);
    Int32 ret = ensureStringResultsFromRedistribution(
        local_items, accumulators + v_len, payload_len);
    if (ret != 0) {
      return ret;
    }
    ret = decodeRedistributionStringSlots(
        local_items, m_n_agg_results, accumulators + v_len, payload_len,
        m_string_results, m_thread_id);
    if (ret != 0) {
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        freeStringAggSlot(&local_items[i]);
      }
      return ret;
    }
    src_const_items = local_items;
  }

  endRowsPhase();  // another node's groups join ours
  /* Look up key in local hash table; a new group goes into the same
   * bucket (one hash per redistributed group). */
  const Uint32 gb_bucket = m_gb_map->hashKey(key, keyLen,
                                             xfrm_buf, xfrm_buf_len);
  char* found = m_gb_map->findInBucket(gb_bucket, key, keyLen);

  if (found != nullptr) {
    /* Key exists — merge accumulators.  E-5: the stored key is
     * collation-equal to this one, not always of the same length. */
    AggResItem *my_items =
      reinterpret_cast<AggResItem *>(found + m_gb_map->dataKeyLen(found));
    AggResItem *src_items = const_cast<AggResItem*>(src_const_items);
    Int32 ret = mergeAccumulators(my_items, src_items, m_n_agg_results,
                                  m_cached_agg_ops, m_string_results,
                                  m_thread_id, false);
    if (ret != 0) {
      if (payload_len > 0) {
        for (Uint32 i = 0; i < m_n_agg_results; i++) {
          freeStringAggSlot(&local_items[i]);
        }
      }
      return ret;
    }
    if (payload_len > 0) {
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        freeStringAggSlot(&local_items[i]);
      }
    }
  } else {
    /* New key — allocate and insert */
    Uint32 alloc_error = 0;
    char *new_group = allocGroupData(keyLen + v_len, keyLen, &alloc_error);
    if (new_group == nullptr) {
      /* Out of query memory (ZAGG_ALLOC_MEM_FAILED), a temporary error,
       * or a group larger than one query memory chunk
       * (ZAGG_GROUP_TOO_LARGE), a permanent one; unlike the -1 returns
       * above for a malformed request. */
      if (payload_len > 0) {
        for (Uint32 i = 0; i < m_n_agg_results; i++) {
          freeStringAggSlot(&local_items[i]);
        }
      }
      return static_cast<Int32>(alloc_error);
    }

    memcpy(new_group, key, keyLen);
    if (payload_len > 0) {
      AggResItem* dst_items = reinterpret_cast<AggResItem*>(
          new_group + keyLen);
      memcpy(dst_items, src_const_items, v_len);
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        if (isStringAggType(dst_items[i].type) &&
            !dst_items[i].is_null &&
            dst_items[i].value.val_ptr != nullptr) {
          dst_items[i].value.val_ptr = nullptr;
          Int32 ret = copyStringAggSlot(&dst_items[i], &src_const_items[i],
                                        m_string_results, i, m_thread_id);
          if (ret != 0) {
            /* Only slots before i hold copies of their own; slot i is
             * null and the later slots still alias local_items (the
             * memcpy above), which are freed below — freeing them here
             * too was a double free. */
            for (Uint32 j = 0; j < i; j++) {
              freeStringAggSlot(&dst_items[j]);
            }
            freeGroupData(new_group);
            for (Uint32 j = 0; j < m_n_agg_results; j++) {
              freeStringAggSlot(&local_items[j]);
            }
            return ret;
          }
        }
      }
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        freeStringAggSlot(&local_items[i]);
      }
    } else {
      memcpy(new_group + keyLen, accumulators, v_len);
    }

    m_gb_map->insertRawInBucket(gb_bucket, new_group, xfrm_buf, xfrm_buf_len);
    m_n_groups = m_gb_map->size();
    m_result_size += keyLen + v_len;
  }
  return 0;
}

Uint32 JoinAggInterpreter::redistributionValueLen(
    const AggResItem* slots) const {
  return val_len() + (hasStringSlots() ? stringPayloadSize(slots) : 0);
}

Int32 JoinAggInterpreter::mergeScalarAccumulators(const char* accumulators,
                                                   Uint32 accLen) {
  if (m_n_gb_cols != 0) return -1;
  if (m_agg_results == nullptr) return -1;

  if (!m_agg_ops_cached) {
    extractAggOps(m_prog, m_prog_len, m_agg_prog_start_pos,
                  m_cached_agg_ops, m_n_agg_results,
                  m_avg_hidden_map, m_n_visible_results);
    m_agg_ops_cached = true;
  }

  const Uint32 v_len = val_len();
  if (accLen < v_len) return -1;

  const Uint32 payload_len = accLen - v_len;
  AggResItem local_items[MAX_AGG_N_RESULTS];
  const AggResItem* src_const_items =
      reinterpret_cast<const AggResItem*>(accumulators);
  if (payload_len > 0) {
    if (m_n_agg_results > MAX_AGG_N_RESULTS) return -1;
    memcpy(local_items, src_const_items, v_len);
    Int32 ret = ensureStringResultsFromRedistribution(
        local_items, accumulators + v_len, payload_len);
    if (ret != 0) {
      return ret;
    }
    ret = decodeRedistributionStringSlots(
        local_items, m_n_agg_results, accumulators + v_len, payload_len,
        m_string_results, m_thread_id);
    if (ret != 0) {
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        freeStringAggSlot(&local_items[i]);
      }
      return ret;
    }
    src_const_items = local_items;
  }
  AggResItem* src_items = const_cast<AggResItem*>(src_const_items);
  Int32 ret = mergeAccumulators(m_agg_results, src_items, m_n_agg_results,
                                m_cached_agg_ops, m_string_results,
                                m_thread_id, false);
  if (payload_len > 0) {
    for (Uint32 i = 0; i < m_n_agg_results; i++) {
      freeStringAggSlot(&local_items[i]);
    }
  }
  if (ret == 0) {
    /* Single-feeder rule companion (dtw-19b): a peer contributed, so
     * the cteScanAggFeed scalar gate (processed_rows() > 0) must pass
     * on this owner even when it scanned no local rows itself. */
    m_processed_rows++;
  }
  return ret;
}
Int32 JoinAggInterpreter::initGBTypesForNullLocal(EmulatedJamBuffer *jamBuf) {
  /*
   * Called when the first row is a null-extended row (m_null_local_columns).
   * JOIN_AGG_SETUP_REQ normally initializes GROUP BY metadata before any row
   * is processed.  This fallback only handles typed linked data that arrives
   * in the NULL-row request itself; otherwise metadata must already be cached.
   */
  for (Uint32 i = 0; i < m_n_gb_cols; i++) {
    Uint32 attr_id = m_gb_cols[i] >> 16;
    thrjamDebug(jamBuf);
    thrjamDataDebug(jamBuf, attr_id);
    GBColTypeInfo &info = m_gb_types[i];

    if ((attr_id & 0x8000) != 0) {
      thrjamDebug(jamBuf);
      if (unlikely(m_linked_attr_data == nullptr)) {
        return ZAGG_OTHER_ERROR;
      }
      const Uint32* ah = CteLinkedAttr::linkedEntryAH(
          m_linked_attr_data, m_linked_attr_len, attr_id & 0x7FFF);
      if (ah != nullptr) {
        Uint32 word0 = ah[-2];
        Uint32 word1 = ah[-1];
        if (CteLinkedAttr::isCteMarker(word0)) {
          thrjamDebug(jamBuf);
          /* As initGBTypes: the collation must fit the type */
          if (unlikely(!initGBColType(
                  info, CteLinkedAttr::decodeTypeId(word0),
                  CteLinkedAttr::decodeMaxBytes(word0),
                  CteLinkedAttr::decodeCsNumber(word1)))) {
            return ZAGG_OTHER_ERROR;
          }
        } else {
          thrjamDebug(jamBuf);
          Uint32 tableId = word0;
          Uint32 tableVersion = word1;
          Uint32 linkedAttrId = AttributeHeader(*ah).getAttributeId();
          if (unlikely(tableId == 0 || tableId == RNIL)) {
            g_eventLogger->debug("initGBTypesForNullLocal: linked GROUP BY "
                "column has untyped synthetic metadata prefix tableId=%u "
                "schemaVersion=%u", tableId, tableVersion);
            return ZAGG_OTHER_ERROR;
          }
          const ColumnMeta *meta =
              findColumnMeta(tableId, tableVersion, linkedAttrId);
          if (meta != nullptr) {
            thrjamDebug(jamBuf);
            if (unlikely(!initGBColType(info, meta->typeId, meta->maxBytes,
                                        meta->csNumber))) {
              return ZAGG_OTHER_ERROR;
            }
          } else {
            g_eventLogger->debug("initGBTypesForNullLocal: missing metadata "
                "for linked GROUP BY column tableId=%u schemaVersion=%u "
                "columnId=%u", tableId, tableVersion, linkedAttrId);
            return ZAGG_OTHER_ERROR;
          }
        }
      } else {
        return ZAGG_OTHER_ERROR;
      }
    } else {
      g_eventLogger->debug("initGBTypesForNullLocal: missing metadata "
          "for local GROUP BY column attr_id=%u", attr_id);
      return ZAGG_OTHER_ERROR;
    }
  }
  return publishGBTypes(jamBuf);
}

Int32 JoinAggInterpreter::processNullExtendedRow(
    Uint32* attr_read_buf,
    const Uint32* linked_attr_data,
    Uint32 linked_attr_len,
    Uint32 thread_id,
    EmulatedJamBuffer *jamBuf,
    uchar* xfrm_buf,
    Uint32 xfrm_buf_len,
    const Dbtup* meta_tup,
    const LeafProgram* leaf) {
  std::unique_lock<std::mutex> lock(m_mutex, std::defer_lock);
  if (m_use_mutex) lock.lock();

  if (leaf != nullptr) {
    thrjam(jamBuf);
    m_prog = const_cast<Uint32*>(leaf->m_agg_program);
    m_prog_len = leaf->m_agg_program_len;
    m_agg_prog_start_pos = leaf->m_agg_prog_start_pos;
    m_insn_starts = leaf->m_insn_starts;
    m_acc_offset = leaf->m_acc_offset;
    /* Phase 6-3: keep the JIT fields in sync with the program even
     * here — this row never dispatches (m_null_local_columns), but a
     * stale entry must not survive into any future dispatch path. */
    m_jit_entry = leaf->m_jit_entry;
    m_jit_leaf_n_agg = leaf->m_n_agg_results +
                       (m_agg_ops_cached ? 0 : m_n_hidden_slots);  /* item 15 */
  }

  m_linked_attr_data = linked_attr_data;
  m_linked_attr_len = linked_attr_len;
  m_null_local_columns = true;
  m_null_row_meta_tup = meta_tup;

  /*
   * Null-extended rows have no local tuple to read.  m_null_local_columns
   * drives kOpLoadCol to synthesize NULL AttributeHeaders into attr_read_buf.
   */
  Int32 ret = ProcessRec(nullptr, nullptr, thread_id, jamBuf,
                         xfrm_buf, xfrm_buf_len, attr_read_buf);

  m_null_local_columns = false;
  m_null_row_meta_tup = nullptr;
  m_linked_attr_data = nullptr;
  m_linked_attr_len = 0;
  return ret;
}

// release_string_results body lifted to AggInterpreterBase in Step 3a-A.

Int32 JoinAggInterpreter::ensureStringResultsFrom(
    const StringResult* source) {
  if (source == nullptr) {
    return 0;
  }
  if (m_string_results == nullptr) {
    const Uint32 nbytes = m_n_agg_results * sizeof(StringResult);
    m_string_results = static_cast<StringResult*>(
        lc_ndbd_pool_malloc(nbytes, RG_QUERY_MEMORY, m_thread_id, true));
    if (m_string_results == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
  }
  /* Slot by slot: this interpreter may have described some string slots
   * from its own rows but not a slot that only `source` saw values for.
   * The values moved in from `source` would then be merged and emitted
   * with no collation and a length-prefix size of 0.  A slot described
   * here keeps its description; both come from the same column. */
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    StringResult& slot = m_string_results[i];
    const StringResult& src = source[i];
    if (slot.declared_size != 0 || slot.charset != nullptr ||
        (src.declared_size == 0 && src.charset == nullptr)) {
      continue;
    }
    slot.prefix_bytes = src.prefix_bytes;
    slot.declared_size = src.declared_size;
    slot.charset = src.charset;
  }
  return 0;
}

/* Describes the string slots of a redistributed group when this
 * interpreter has no string slot yet.  The setup metadata the NDB API
 * sends describes every string MIN/MAX slot, on every interpreter of the
 * state, and a local row describes the slots it updates, so this runs
 * only for a request without that metadata.  The length-prefix size
 * follows from the type, but the collation is not sent: the slot gets
 * none, and a merge that must compare two of its values fails the query
 * (mergeStringAccumulator). */
Int32 JoinAggInterpreter::ensureStringResultsFromRedistribution(
    const AggResItem* slots,
    const char* appended,
    Uint32 appended_len) {
  if (m_string_results != nullptr) {
    return 0;
  }
  const Uint32 nbytes = m_n_agg_results * sizeof(StringResult);
  m_string_results = static_cast<StringResult*>(
      lc_ndbd_pool_malloc(nbytes, RG_QUERY_MEMORY, m_thread_id, true));
  if (m_string_results == nullptr) {
    return ZAGG_ALLOC_MEM_FAILED;
  }
  const char* p = appended;
  const char* end = appended + appended_len;
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    if (!isStringAggType(slots[i].type) ||
        slots[i].is_null ||
        slots[i].value.val_ptr == nullptr) {
      continue;
    }
    if (p + sizeof(Uint32) > end) {
      return ZAGG_OTHER_ERROR;
    }
    const Uint32 byte_size = *reinterpret_cast<const Uint32*>(p);
    p += sizeof(Uint32);
    const Uint32 prefix = stringPrefixBytes(slots[i].type);
    if (byte_size < prefix) {
      return ZAGG_OTHER_ERROR;
    }
    StringResult& sr = m_string_results[i];
    sr.ptr = nullptr;
    sr.length = 0;
    sr.size = 0;
    sr.prefix_bytes = static_cast<Uint16>(prefix);
    sr.declared_size = static_cast<Uint16>(byte_size - prefix);
    sr.charset = nullptr;
    p += (byte_size + 3) & ~3U;
    if (p > end) {
      return ZAGG_OTHER_ERROR;
    }
  }
  return 0;
}
