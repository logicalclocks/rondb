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

#include <algorithm>
#include <cstdint>
#include <cstring>
#include <utility>

#define DBTUP_C
#include "signaldata/TransIdAI.hpp"
#include "include/my_byteorder.h"
#include "AggInterpreter.hpp"
#include "InterpreterCommonOp.hpp"
#include "util/require.h"
#include "decimal.h"
#include "Dbtup.hpp"
#include "DbtupJitGlue.hpp"
#include <NdbSqlUtil.hpp>
#include <Interpreter.hpp>

#define JAM_FILE_ID 567

// g_attr_read_buf_len_ / g_result_header_size_ /
// g_result_header_size_per_group_ definitions moved to
// AggInterpreterBase.cpp in Step 3a-A.

/*
 * PA related
 * Turn on the DEBUG_PA_INTERP
 * to trace AggInterpreter on partition DEBUG_PA_INTERP_PART_ID
 */
#if (defined(VM_TRACE) || defined(ERROR_INSERT))
#undef DEBUG_PA_INTERP
// #define DEBUG_PA_INTERP 1
#define DEBUG_AGG 1
#endif
#define DEBUG_PA_INTERP_PART_ID 0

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
#endif // DEBUG_PA_INTERP

/*
 * VS related
 * Turn on the DEBUG_VS_INTERP
 * to trace AggInterpreter on partition DEBUG_VS_INTERP_PART_ID
 */
#undef DEBUG_VS_INTERP
// #define DEBUG_VS_INTERP 1
#define DEBUG_VS_INTERP_TABLE_ID 17
#define DEBUG_VS_INTERP_PART_ID 0
#ifdef DEBUG_VS_INTERP
#define VS_INTERP_TRACE(table_id, part_id, format, ...) \
  do {\
    if ((table_id == DEBUG_VS_INTERP_TABLE_ID) && \
        (part_id == DEBUG_VS_INTERP_PART_ID)) {\
      g_eventLogger->info("[VS_INTERP_TRACE] " format, ##__VA_ARGS__); \
    }\
  } while (0)
#else
#define VS_INTERP_TRACE(table_id, part_id, format, ...) {}
#endif // DEBUG_VS_INTERP

bool AggInterpreter::Init(const Uint32* prog) {
  if (m_inited) {
    return true;
  }
  require(prog != nullptr);

  /* Step 3 Cand-A: peek the program header (sets m_n_gb_cols /
   * m_n_agg_results).  A malformed header fails Init.  Version mismatch
   * returns true without setting m_inited so ProcessRec rejects on
   * entry. */
  bool compatible = true;
  if (!peekProgramHeader(prog, &compatible)) return false;
  if (!compatible) return true;

  /* Right-sized buffer-block carve.  Skip the m_gb_map_buf slot when
   * n_gb_cols == 0 — scalar aggregation never touches a hash table.
   * The program words are followed by its instruction-start bitmap.
   * The header counts are not checked yet: bound them here, a program
   * with larger ones is rejected right below. */
  if (initBufBlock(/*prog_words=*/m_prog_len + insnStartWords(m_prog_len),
                   /*n_gb_cols_alloc=*/
                   std::min(m_n_gb_cols, Uint32(MAX_AGG_N_GROUPBY_COLS)),
                   /*n_agg_results_alloc=*/
                   std::min(m_n_agg_results, Uint32(MAX_AGG_N_RESULTS)),
                   /*alloc_gb_map=*/m_n_gb_cols > 0,
                   /*extra_tail_bytes=*/0) == nullptr) {
    g_eventLogger->error("AggInterpreter::Init: m_buf_block allocation failed");
    return false;
  }
  if (!checkInitProgram(prog, "AggInterpreter")) {
    return false;
  }

  /* Common post-allocation steps. */
  initSharedAfterAlloc(prog);

  /* Grow through QueryMemory rather than imposing a fragment byte limit.
   * The remaining ceiling is the chunk allocator's Uint32 accounting;
   * ProcessRec requests a drain before reaching it. */
  if (m_n_gb_cols) {
    initChunkAllocator(m_thread_id,
                       /*budget_pages=*/1,
                       /*available_pages=*/UINT32_MAX / MEM_CHUNK_SIZE);
  }
  return true;
}


/*
 * Numeric / type aggregation kernels (TypeSupported, IsUnsigned,
 * AlignedType, PrintValue, Sum/SumBigint/SumDouble, Max/MaxBigint/MaxDouble,
 * Min/MinBigint/MinDouble, Count) live in the shared base class
 * AggInterpreterBase (AggInterpreterBase.{hpp,cpp}) and are reached here via
 * inherited name lookup.  See agg_interpreter_unification_plan.md, Step 1.
 */

/*
 * Success: RETURN 0
 * Failure: RETURN 1860+ by aggregation interpreter
 *          Others returned by readAttributes
 */
Int32 AggInterpreter::ProcessRec(Dbtup* block_tup,
        Dbtup::KeyReqStruct* req_struct,
        Uint32 thread_id,
        EmulatedJamBuffer *jamBuf) {
  m_current_thread_id = thread_id;
  /* Step 3 Cand-C: bind m_attr_read_buf to the per-LDM-thread scratch
   * buffer on the Dbtup block instance.  The buffer is reused across
   * concurrent AggInterpreter instances on the same thread because
   * ProcessRec runs single-threaded per LDM thread; the buffer's
   * liveness is per-ProcessRec-call. */
  require(block_tup != nullptr);
  m_attr_read_buf = block_tup->getAggAttrReadBuf();
  if (!m_inited || req_struct->read_length != 0) {
    g_eventLogger->debug("AggInterpreter::ProcessRec ZAGG_OTHER_ERROR at entry: "
            "inited=%d, read_length=%u",
            m_inited, req_struct->read_length);
    return ZAGG_OTHER_ERROR;
  }

  const Uint32 previous_chunk_bytes = m_total_chunk_bytes;
  AggResItem* agg_res_ptr = nullptr;
  if (m_n_gb_cols) {
    /* Step 2b: resolve GROUP BY column type metadata once.  Normal-scan
     * never has linked-attr columns, so pass nullptr / 0. */
    if (!m_gb_types_inited) {
      Int32 err = initGBTypes(block_tup, req_struct,
                              /*linked_attr_data=*/nullptr,
                              /*linked_attr_len=*/0,
                              /*requireMetadata=*/false,
                              jamBuf);
      if (unlikely(err != 0)) return err;
    }

    AttributeHeader* header = nullptr;
    m_attr_read_pos = 0;
    for (Uint32 i = 0; i < m_n_gb_cols; i++) {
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
        /* kOpGroupKeySubstr: the key is a SUBSTRING of the column */
        Int32 err = applyGBKeySubstr(i, col_pos);
        if (unlikely(err != 0)) return err;
      }
    }

    /* Step 2b: hash-table find / insert via the shared chunk allocator,
     * mirroring JoinAggInterpreter's group prologue minus the linked /
     * CTE / multi-leaf branches. */
    Uint32 len_in_char = m_attr_read_pos * sizeof(Uint32);
    /* D26: hash into this LDM thread's private xfrm scratch (block_tup is this
     * thread's Dbtup, required non-null above), never a shared buffer. */
    uchar* gb_xfrm_buf = block_tup->getAggXfrmBuf();
    Uint32 gb_xfrm_buf_len = block_tup->getAggXfrmBufLen();
    /* One hash per row: a new group is inserted into the bucket the
     * lookup used (nothing changes the table in between). */
    const Uint32 gb_bucket = m_gb_map->hashKey(
        reinterpret_cast<char*>(m_attr_read_buf), len_in_char,
        gb_xfrm_buf, gb_xfrm_buf_len);
    char* found = m_gb_map->findInBucket(
        gb_bucket, reinterpret_cast<char*>(m_attr_read_buf), len_in_char);
    if (found != nullptr) {
      /* E-5: the stored key is collation-equal to this row's key, not
       * always of the same length. */
      agg_res_ptr = reinterpret_cast<AggResItem*>(
          found + m_gb_map->dataKeyLen(found));
      PA_INTERP_TRACE(m_frag_id,
                      "Found group, len: %u", len_in_char);
    } else {
      Uint32 alloc_error = 0;
      char* agg_rec = allocGroupData(
          len_in_char + m_n_agg_results * sizeof(AggResItem),
          len_in_char, &alloc_error);
      if (agg_rec == nullptr) {
        /* ZAGG_GROUP_TOO_LARGE (permanent): the group does not fit one
         * query memory chunk.  ZAGG_ALLOC_MEM_FAILED (temporary): the
         * chunk budget or RG_QUERY_MEMORY is exhausted.  Nothing was
         * counted for the group yet. */
        return static_cast<Int32>(alloc_error);
      }
      /* read_length update keeps Dblqh::ScanRecord::m_curr_batch_size_bytes
       * tracking accurate even though aggregation uses its own batch
       * accounting via m_agg_curr_batch_size_bytes. */
      req_struct->read_length = (len_in_char +
                       m_n_agg_results * sizeof(AggResItem)) / sizeof(Int32);
      m_result_size += len_in_char +
                       m_n_agg_results * sizeof(AggResItem);
      memset(agg_rec, 0, len_in_char + m_n_agg_results * sizeof(AggResItem));
      memcpy(agg_rec, reinterpret_cast<char*>(m_attr_read_buf), len_in_char);
      m_gb_map->insertRawInBucket(gb_bucket, agg_rec,
                                  gb_xfrm_buf, gb_xfrm_buf_len);
      m_n_groups = m_gb_map->size();
      agg_res_ptr = reinterpret_cast<AggResItem*>(agg_rec + len_in_char);

      assert(m_n_agg_results <= MAX_AGG_N_RESULTS);
      for (Uint32 i = 0; i < m_n_agg_results; i++) {
        agg_res_ptr[i].type = NDB_TYPE_UNDEFINED;
        agg_res_ptr[i].value.val_int64 = 0;
        agg_res_ptr[i].is_unsigned = false;
        agg_res_ptr[i].is_null = true;
      }
    }
  } else {
    agg_res_ptr = m_agg_results;
  }

  /* Check on chunk growth and periodically for pressure from other queries
   * or string aggregate buffers. These snapshots are advisory; allocation
   * failures still follow the existing error path. */
  if (m_n_gb_cols &&
      (m_total_chunk_bytes != previous_chunk_bytes ||
       (m_processed_rows & 255) == 0)) {
    const Ndbd_mem_manager &mm = block_tup->m_ctx.m_mm;
    Resource_limit rl;
    ndbrequire(mm.get_resource_limit_nolock(RG_QUERY_MEMORY, rl));
    const Uint64 committed = Uint64(rl.m_curr) + rl.m_booked_pages;
    /* QueryMemory has no reserved pages and cannot grow beyond
     * m_max_high_prio at its LOW_PRIO_MEMORY priority. */
    const Uint32 limit = rl.m_max < rl.m_max_high_prio
                            ? rl.m_max : rl.m_max_high_prio;
    Uint64 available = limit > committed ? limit - committed : 0;
    const Uint32 shared =
        mm.get_resource_free_shared_nolock(RG_QUERY_MEMORY);
    if (available > shared) available = shared;
    /* Chunks come from per-thread lc_ndbd_pool pools, which take
     * QueryMemory in 2 MB segments, and other threads may take the last
     * pages between two checks here. Leave 5% headroom, but at least one
     * segment for each thread that may run a fragment scan. */
    const Uint64 segment_pages = (2 * 1024 * 1024) / GLOBAL_PAGE_SIZE;
    const Uint64 scan_threads =
        globalData.ndbMtQueryWorkers > 0 ? globalData.ndbMtQueryWorkers : 1;
    Uint64 headroom = (committed + available) / 20 + 1;
    if (headroom < scan_threads * segment_pages) {
      headroom = scan_threads * segment_pages;
    }
    m_drain_memory =
        available <= headroom ||
        m_total_chunk_bytes >= m_total_available - MEM_CHUNK_SIZE;
  }

#ifdef ERROR_INSERT
  /* Force the QueryMemory drain without real memory pressure. 4042 drains
   * on every 7th row, so each drain fits in one result record and the scan
   * resumes many times. 4043 waits until the resident groups need at least
   * two result records, so each drain spans several scan batches. */
  if (m_n_gb_cols && m_gb_map->size() > 2 &&
      ((block_tup->jit_error_inserted(4042) &&
        (m_processed_rows + 1) % 7 == 0) ||
       (block_tup->jit_error_inserted(4043) &&
        m_result_size >= 2 * DEF_AGG_RESULT_BATCH_BYTES))) {
    m_drain_memory = true;
  }
#endif

  /* Phase 6.5 RONDB-1056: standalone pushed aggregation JIT path.
   * This is the same scalar-aggregation dispatch shape used by
   * JoinAggInterpreter once setup has published a compiled entry.
   *
   * Phase 8 GROUP BY lift: grouped programs dispatch too. The group
   * prologue above has already resolved agg_res_ptr to this row's
   * group record (hash find/insert, fresh-group init), so the JIT'd
   * accumulator/filter program runs against the right slots; the
   * glue's value_updated/value_unsigned writeback preserves per-group
   * SQL-NULL and COUNT-unsignedness semantics. */
  if (m_jit_entry != nullptr) {
    Int32 jit_rc = dbtup_jit_invoke(this, block_tup, req_struct,
                                    m_jit_entry, agg_res_ptr,
                                    m_n_agg_results);
    if (jit_rc != NDB_JIT_ROW_FALLBACK) {
      m_processed_rows++;
      return jit_rc;
    }
    /* Phase 5A per-row fallback: the row hit a condition the JIT can't
     * represent (NULL column value) — its JIT run was discarded (no
     * writeback). Fall through and run THIS ROW on the interpreter
     * loop below, which counts m_processed_rows itself. */
  }

#ifdef ERROR_INSERT
  /* ERROR_INSERT 4060: makes JIT fallback fatal for canaries that
   * expect a standalone aggregation program to admit and compile. */
  if (block_tup != nullptr && block_tup->jit_error_inserted(4060)) {
    g_eventLogger->error(
        "ERROR_INSERT 4060: standalone aggregation program reached "
        "the interpreter loop instead of the JIT path "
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
  /* decimal_info / precision / scale / dec_ret / dec_buf_ptr /
   * dec_val_dbl / dec_val_ll / dec_val_ull moved into
   * AggInterpreterBase::loadColumnTypedFromBuf in Step 3 Cand-B. */

  Uint32 exec_pos = m_agg_prog_start_pos;
  bool debug_print = (m_frag_id == DEBUG_PA_INTERP_PART_ID);
  /* New row: no string register points into m_attr_read_buf yet, and
   * no register is loaded (K-1, m_loaded_regs). */
  m_attr_read_hwm = 0;
  m_loaded_regs = 0;
  while (exec_pos < m_prog_len) {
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
        const Uint32 col_id = value & 0x0000FFFF;
        ret = block_tup->readSingleAttribute(
            req_struct, col_id,
            m_attr_read_buf + m_attr_read_pos,
            g_attr_read_buf_len_ - m_attr_read_pos);
        if (ret < 0) {
          DEB_AGG(("read column error: %d", ret));
          return -ret;
        }
        header = reinterpret_cast<AttributeHeader*>(
            m_attr_read_buf + m_attr_read_pos);
        attrDescriptor =
            req_struct->tablePtrP->tabDescriptor + (col_id * ZAD_SIZE);
        assert(header->getAttributeId() == col_id);
        /* The type is a field of the program: NdbAggregator writes the
         * column's, a raw program any.  The value was decoded as the
         * program's type (a BIGINT of an INT column read 4 bytes past
         * it), and a debug data node failed an assert. */
        if (unlikely(type != AttributeDescriptor::getType(attrDescriptor[0]))) {
          g_eventLogger->debug("AggInterpreter::ProcessRec "
              "ZAGG_LOAD_COL_WRONG_TYPE: kOpLoadCol of column %u as type "
              "%u, the column's is %u", col_id, Uint32(type),
              AttributeDescriptor::getType(attrDescriptor[0]));
          return ZAGG_LOAD_COL_WRONG_TYPE;
        }
        Int32 lret = loadColumnTypedFromBuf(
            type, is_unsigned, reg_index, header, attrDescriptor,
            /*linked_cte_attr=*/false,
            /*linked_word0=*/0, /*linked_word1=*/0,
            req_struct, exec_pos, "AggInterpreter");
        if (lret != 0) return lret;
        break;
      }
      case kOpEmbeddedInterp:
      {
        Uint32 emb_len = value & 0xFFFF;
        if (exec_pos + emb_len > m_prog_len) {
          g_eventLogger->debug("AggInterpreter::ProcessRec ZAGG_OTHER_ERROR: "
              "embedded interp len overflow exec_pos=%u emb_len=%u "
              "prog_len=%u", exec_pos, emb_len, m_prog_len);
          return ZAGG_OTHER_ERROR;
        }

        /* Save and reset instruction counter (interpreterJumpTable
         * asserts it is 0 on entry). */
        Uint32 saved_instr_count = req_struct->no_exec_instructions;
        req_struct->no_exec_instructions = 0;

        /* Local tmp buffer — unused by the accepted agg-interp opcodes
         * (handleBranchAttrOp reads via readAttributes into tmpArea),
         * but sized for safety in case handlers use it. */
        Uint32 local_tmpArea[16];

        /* Output slot 0 must be written by this embedded program, not
         * by an earlier one on the same row. */
        req_struct->m_interpreter_output_defined &= ~1U;

        /* Phase C.3: delegate the embedded user bytecode to the
         * generalised jump-table interpreter with the aggregation
         * handler table and a backward-jump guard.  The old path
         * called interpreterNextLab, which also accepted opcodes the
         * agg-interp whitelist rejects — the new dispatch raises
         * ZNO_INSTRUCTION_ERROR for any non-whitelisted opcode at
         * runtime, so the invariants AggInterpreter relies on hold by
         * construction. */
        int rc = block_tup->interpreterAggEmbedded(
            req_struct->signal, req_struct,
            &m_prog[exec_pos], emb_len,   /* main program = embedded portion */
            local_tmpArea, 16,
            m_registers, m_loaded_regs);

        req_struct->no_exec_instructions = saved_instr_count;

        /* EXIT_REFUSE with a filter error code surfaces as
         * INTERPRETER_FILTER_REJECT: the row is filtered out, so stop
         * processing this row's aggregation program — identical to a
         * STOP_PROGRAM skip_offset. Any other negative rc is a genuine
         * interpreter error. */
        if (rc == Dbtup::INTERPRETER_FILTER_REJECT) {
          exec_pos = m_prog_len;
          break;
        }
        if (rc < 0) {
          return ZAGG_EMBEDDED_INTERP_ERROR;
        }

        /* Read skip_offset written by WRITE_INTERPRETER_OUTPUT in embedded prog */
        if (unlikely((req_struct->m_interpreter_output_defined & 1U) == 0)) {
          g_eventLogger->debug("AggInterpreter::ProcessRec "
              "ZAGG_EMBEDDED_INTERP_ERROR: embedded program exited "
              "without writing interpreter output 0");
          return ZAGG_EMBEDDED_INTERP_ERROR;
        }
        Uint32 skip_offset = block_tup->c_interpreter_output[0];
        if (skip_offset == AGG_EMBEDDED_INTERP_STOP_PROGRAM) {
          exec_pos = m_prog_len;
        } else if (unlikely(!embeddedSkipTarget(exec_pos + emb_len,
                                                skip_offset, &exec_pos))) {
          g_eventLogger->debug("AggInterpreter::ProcessRec "
              "ZAGG_EMBEDDED_INTERP_ERROR: skip %u lands inside an "
              "instruction", skip_offset);
          return ZAGG_EMBEDDED_INTERP_ERROR;
        }
        break;
      }

      default: {
        /* Step 1.4: every opcode other than kOpLoadCol /
         * kOpEmbeddedInterp is handled by the shared base helper.
         * AggInterpreter's normal-scan dispatch stays free of any
         * linked-attribute or CTE-specific machinery — those live in
         * JoinAggInterpreter's per-class arms only. */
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
  return 0;
}

Uint32 AggInterpreter::PrepareAggResIfNeeded(Signal* signal, bool force,
                                              Uint32* error_code) {
  *error_code = 0;
  if (!force && !m_drain_memory) {
    return 0;
  }
  /* Dblqh continues a memory drain with force=true until the map is empty,
   * then resumes scanning and obtains a fresh pressure estimate. */
  m_drain_memory = false;
  if (force &&
      (m_n_gb_cols != 0 && (m_gb_map == nullptr || m_gb_map->size() == 0))) {
    assert(m_result_size == 0);
    return 0;
  }
  Uint32* data_buf = (&signal->theData[25]);
  Uint32 pos = 0;
  assert(m_n_gb_cols < 0xFFFF);
  assert(m_n_agg_results < 0xFFFF);

  // Phase I.6 (F.2-K.5): when at least one string MIN/MAX slot has
  // been touched, switch the wire marker to AGG_CHAR_RESULT and
  // append a per-group string-payload region after the AggResItem
  // array.  Numeric-only queries continue to emit AGG_RESULT
  // unchanged.  Per-group val_len grows by stringPayloadSize(slots).
  // Mixed numeric+string queries: numeric slots keep their existing
  // AggResItem encoding; only string slots contribute to the
  // appended region.
  const bool has_strings = hasStringSlots();
  const Uint32 marker = has_strings
      ? AttributeHeader::AGG_CHAR_RESULT
      : AttributeHeader::AGG_RESULT;
  if (m_n_gb_cols) {
    data_buf[pos++] = marker << 16 | 0x0721;
    data_buf[pos++] = m_n_gb_cols << 16 | m_n_agg_results;
    Uint32 n_groups_pos = pos++;
    const Uint32 v_len_base = val_len();
    Uint32 n_groups = 0;
    /* Step 2b: iterate the JoinGBHashTable, emit each group, then
     * erase + freeGroupData.  Same emit→erase→free shape as
     * JoinAggInterpreter::evictOneGroup.  Emit one bounded record;
     * remaining groups are drained in later scan batches. */
    for (auto iter = m_gb_map->begin(); iter.valid();) {
      Uint32 key_len = iter.keyLen();
      char* key_ptr = iter.data();
      AggResItem* slots =
          reinterpret_cast<AggResItem*>(iter.data() + key_len);
      Uint32 payload_bytes = has_strings ? stringPayloadSize(slots) : 0;
      Uint32 v_len_total = v_len_base + payload_bytes;
      if (unlikely(!resultLensFit(key_len, v_len_total))) {
        /* The group stays in the table, which teardown frees. */
        *error_code = ZAGG_OTHER_ERROR;
        break;
      }
      assert(key_len % 4 == 0 && key_len < 0xFFFF);
      assert(v_len_total % 4 == 0 && v_len_total < 0xFFFF);
      const Uint32 group_bytes =
          g_result_header_size_per_group_ + key_len + v_len_total;
      // A group is indivisible and may exceed the normal batch target.
      if (n_groups > 0 &&
          pos * sizeof(Uint32) + group_bytes > DEF_AGG_RESULT_BATCH_BYTES) {
        break;
      }
      data_buf[pos++] = key_len << 16 | v_len_total;
      MEMCOPY_NO_WORDS(&data_buf[pos], key_ptr, key_len >> 2);
      MEMCOPY_NO_WORDS(&data_buf[pos + (key_len >> 2)], slots,
                       v_len_base >> 2);
      if (payload_bytes > 0) {
        encodeStringPayload(slots, reinterpret_cast<char*>(
            &data_buf[pos + ((key_len + v_len_base) >> 2)]));
      }
      pos += ((key_len + v_len_total) >> 2);
      /* Free per-group string val_ptr buffers (Phase I.6 F.2-K.4e) —
       * payload bytes already substituted into the wire above. */
      freeGroupStringSlots(slots);
      /* eraseAndNext removes the entry from the bucket chain and
       * advances iter past it; freeGroupData then releases the
       * group's chunk slot.  Hold key_ptr before erase so we still
       * have a valid pointer for freeGroupData. */
      m_gb_map->eraseAndNext(iter);
      freeGroupData(key_ptr);
      n_groups++;
      const Uint32 resident_bytes = key_len + v_len_base;
      ndbrequire(m_result_size >= resident_bytes);
      m_result_size -= resident_bytes;
    }
    data_buf[n_groups_pos] = n_groups;
    m_n_groups = m_gb_map->size();
    assert(!m_gb_map->empty() || m_result_size == 0);
    if (unlikely(*error_code != 0)) {
      return 0;
    }
  } else {
    const Uint32 v_len_base = m_n_agg_results * sizeof(AggResItem);
    const Uint32 payload_bytes =
        has_strings ? stringPayloadSize(m_agg_results) : 0;
    const Uint32 v_len_total = v_len_base + payload_bytes;
    if (unlikely(!resultLensFit(0, v_len_total))) {
      *error_code = ZAGG_OTHER_ERROR;
      return 0;
    }
    data_buf[pos++] = marker << 16 | 0x0721;
    data_buf[pos++] = m_n_gb_cols << 16 | m_n_agg_results;
    data_buf[pos++] = 0;
    data_buf[pos++] = 0 << 16 | v_len_total;
    assert(m_gb_map == nullptr);
    MEMCOPY_NO_WORDS(&data_buf[pos], m_agg_results, v_len_base >> 2);
    if (payload_bytes > 0) {
      encodeStringPayload(m_agg_results, reinterpret_cast<char*>(
          &data_buf[pos + (v_len_base >> 2)]));
    }
    pos += (v_len_total >> 2);
  }

#if defined(PA_CHECK) && !defined(NDEBUG)
  /*
   * PA related
   * Validation
   */
  Uint32 data_len = pos;
  Uint32 parse_pos = 0;

  while (parse_pos < data_len) {
    AttributeHeader agg_checker_ah(data_buf[parse_pos++]);
    const Uint32 marker_id = agg_checker_ah.getAttributeId();
    assert((marker_id == AttributeHeader::AGG_RESULT ||
            marker_id == AttributeHeader::AGG_CHAR_RESULT) &&
           agg_checker_ah.getByteSize() == 0x0721);
    const bool wire_has_strings =
        (marker_id == AttributeHeader::AGG_CHAR_RESULT);
    Uint32 n_gb_cols = data_buf[parse_pos] >> 16;
    Uint32 n_agg_results = data_buf[parse_pos++] & 0xFFFF;
    Uint32 n_res_items = data_buf[parse_pos++];
    // g_eventLogger->info("Moz, GB cols: %u, AGG results: %u, RES items: %u",
    //         n_gb_cols, n_agg_results, n_res_items);

    if (n_gb_cols) {
      // char log_buf[128];
      for (Uint32 i = 0; i < n_res_items; i++) {
        Uint32 gb_cols_len = data_buf[parse_pos] >> 16;
        Uint32 agg_res_len = data_buf[parse_pos++] & 0xFFFF;
        // remove compile warnings
        (void)gb_cols_len;
        (void)agg_res_len;
        // For AGG_CHAR_RESULT, agg_res_len includes the appended
        // string-payload region past the AggResItem array.  Capture
        // the absolute end position so we can skip the appended
        // region after walking the per-slot AggResItem entries.
        const Uint32 group_val_end =
            parse_pos + ((gb_cols_len + agg_res_len) >> 2);
        for (Uint32 j = 0; j < n_gb_cols; j++) {
          AttributeHeader ah(data_buf[parse_pos++]);
          // sprintf(log_buf,
          //     "[id: %u, sizeB: %u, sizeW: %u, gb_len: %u, "
          //     "res_len: %u, value: ",
          //     ah.getAttributeId(), ah.getByteSize(),
          //     ah.getDataSize(), gb_cols_len, agg_res_len);
          assert(ah.getDataPtr() != &data_buf[parse_pos]);
          // char* ptr = (char*)(&data_buf[parse_pos]);
          // for (Uint32 i = 0; i < ah.getByteSize(); i++) {
          //   sprintf(log_buf + strlen(log_buf), " %x", ptr[i]);
          // }
          parse_pos += ah.getDataSize();
          // sprintf(log_buf + strlen(log_buf), "]");
        }
        for (Uint32 i = 0; i < n_agg_results; i++) {
          // AggResItem* ptr = (AggResItem*)(&data_buf[parse_pos]);
          // sprintf(log_buf + strlen(log_buf), "(type: %u, is_unsigned: %u, is_null: %u, value: ",
          //         ptr->type, ptr->is_unsigned, ptr->is_null);
          // switch (ptr->type) {
          //   case NDB_TYPE_BIGINT:
          //     sprintf(log_buf + strlen(log_buf), "%15ld", ptr->value.val_int64);
          //     break;
          //   case NDB_TYPE_DOUBLE:
          //     sprintf(log_buf + strlen(log_buf), "%31.16f", ptr->value.val_double);
          //     break;
          //   default:
          //     assert(0);
          // }
          // sprintf(log_buf + strlen(log_buf), ")");
          parse_pos += (sizeof(AggResItem) >> 2);
        }
        // After the AggResItem array, skip any appended string
        // payload region (only present for AGG_CHAR_RESULT).
        assert(parse_pos <= group_val_end);
        parse_pos = group_val_end;
        // g_eventLogger->info("%s", log_buf);
      }
    } else {
      assert(n_gb_cols == 0);
      assert(n_agg_results == m_n_agg_results);
      assert(n_res_items == 0);
      Uint32 gb_cols_len = data_buf[parse_pos] >> 16;
      Uint32 agg_res_len = data_buf[parse_pos++] & 0xFFFF;
      assert(gb_cols_len == 0);
      // Numeric-only path: agg_res_len exactly fits the AggResItem
      // array.  AGG_CHAR_RESULT path: includes the appended
      // string-payload region; advance by the declared length.
      assert(wire_has_strings ||
             agg_res_len == m_n_agg_results * sizeof(AggResItem));
      parse_pos += (agg_res_len >> 2);
    }
  }
  assert(parse_pos == data_len);
#endif // PA_CHECK && !NDEBUG
  return pos;
}

Uint32 AggInterpreter::NumOfResRecords(bool last_time) {
  /*
   * Moz
   * NumOfResRecords is called after PrepareAggResIfNeeded
   * to see if there's no result left in the interpreter.
   * we use this return value to stop Dblqh::scanTupkeyRefLab
   * to send scanfragconf to TC wrongly
   * see [MOZ-COMMENT] there.
   */

  if (!last_time) {
    /*
     * if it's not the last time PrepareAggResIfNeeded,
     * here we can return the real value.
     * NOTICE:
     * always return 1 even if m_gb_map is empty().
     * In this situation: pushdown aggregation with filter and
     * group by. 99% rows has been filtered out which means
     * m_gb_map has big chance to stay empty. In order to stop
     * Dblqh::scanTupkeyRefLab send scanfragconf before aggregation
     * scan finishes. here return 1 to stop that.
     */
    if (m_gb_map) {
      return (m_gb_map->empty() ? 1 : m_gb_map->size());
    } else {
      /*
       * In non-groupby mode, before we send the result to API
       * at the last time. we always return 1.
       * NOTICE:
       * In non-groupby mode, we still need to stop scanTupkeyRefLab
       * send scanfragconf wrongly.
       */
      return 1;
    }
  } else {
    /*
     * This is the last time we call PrepareAggResIfNeeded, so the
     * aggregation is going to finish.
     * We assert all results have been sent and return 0 here.
     */
    if (m_gb_map) {
      assert(m_gb_map->empty());
    }
    return 0;
  }
}

// release_string_results body lifted to AggInterpreterBase in Step 3a-A.
