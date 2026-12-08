/*
 * Copyright (c) 2026, Hopsworks and/or its affiliates.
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

#ifndef AGGINTERPRETERBASE_H_
#define AGGINTERPRETERBASE_H_

#include <cstring>
#include "PushdownInterpreter.hpp"
#include "NdbAggregationCommon.hpp"
#include <AttributeHeader.hpp>   // AggHashTable's template methods use this
#include "AggHashTable.hpp"      // MemChunk, GBColTypeInfo, MEM_CHUNK_SIZE
#include "Dbtup.hpp"             // Dbtup::KeyReqStruct (nested) — needed by initGBTypes
#include "decimal.h"

/* Group-table size hints (m3_run6_plan.md D1a, DUMP 2367): 0 = not
 * applied, 1 = applied, 2 = forget them all.  AggInterpreterBase.cpp. */
void agg_gb_size_hints_control(Uint32 mode);

/* Phase 4 RONDB-1056: forward-declare the JIT engine's per-row
 * entry-pointer typedef so AggInterpreterBase can hold one without
 * pulling jit1.h transitively. The .cpp pulls jit1.h for the real
 * definition. */
struct JitState;
typedef void (*JitEntry)(JitState *);

/* ATTR_READ_BUF_WORD_SIZE retired in Step 3 Cand-C.  The scratch
 * buffer that used to live inline at this size is now an LDM-thread-
 * scoped Uint32 m_agg_attr_read_buf[MAX_TUPLE_SIZE_IN_WORDS] on the
 * Dbtup block instance; AggInterpreter::ProcessRec sets
 * m_attr_read_buf = block_tup->getAggAttrReadBuf() on entry.  See
 * Dbtup::AGG_ATTR_READ_BUF_WORD_SIZE. */

/**
 * AggInterpreterBase — shared base for AggInterpreter (normal-scan
 * aggregation) and JoinAggInterpreter (join / CTE aggregation).
 *
 * Step 1 of the interpreter unification (see
 * claude_files/pushdown_join_aggregation/agg_interpreter_unification_plan.md):
 * holds the numeric / type aggregation kernels that were previously
 * duplicated verbatim as file-static functions in both AggInterpreter.cpp
 * and JoinAggInterpreter.cpp.  They were verified to be logically identical
 * (differing only in cosmetics and the debug-only DEBUG_PA_INTERP trace
 * blocks), so a single canonical copy lives here.
 *
 * These kernels are pure functions over Register / AggResItem and carry no
 * interpreter state, so they are protected static methods; both subclasses
 * call them via ordinary inherited name lookup from their ProcessRec opcode
 * loops (every call site is inside a member function, so no qualification is
 * needed).
 *
 * Later steps of the plan will lift the shared fields, the string MIN/MAX
 * sidecar, and the opcode executor into this base as well.
 */
class AggInterpreterBase : public PushdownInterpreter {
 public:
  /* Shared between AggInterpreter and JoinAggInterpreter — both
   * subclasses used to #define DECIMAL_BUFF_LENGTH 9 in their own
   * headers; centralized here as an in-class constexpr in Step 1.3.
   * Not a macro: my_decimal.h declares its own `static constexpr int
   * DECIMAL_BUFF_LENGTH{9}` and a macro of the same name would
   * collide where both headers are transitively included. */
  static constexpr Uint32 AGG_DECIMAL_BUFF_LENGTH = 9;

  /* Step 2a — chunk-allocator overhead per group record.
   * `GBHashTable<...>::OVERHEAD` defines the same constant; centralized
   * here for the chunk-allocator side that doesn't take a template
   * parameter for bucket count. */
  static constexpr Uint32 GROUP_LINK_OVERHEAD = 24;

  /**
   * Step 4 — chunked teardown protocol.  When a high-cardinality
   * interpreter is released (e.g., on scan abort with thousands of
   * resident groups), walking the group list synchronously inside
   * ~AggInterpreterBase() can take many milliseconds and violate the
   * 10 µs block-thread latency contract.
   *
   * Callers that may face a non-empty m_gb_map should:
   *   1. interp->beginTeardown();
   *   2. While (!interp->tearDownChunk(N)) sendSignal CONTINUEB;
   *   3. PushdownInterpreter::Destruct(interp);
   *
   * tearDownChunk(N) processes up to N items per call, bounded the
   * same way at every phase: drain N groups from m_gb_map (each
   * freeGroupData also releases the underlying chunk slot when its
   * last group leaves), or — when the map is empty and chunks
   * remain because of partial accounting — release up to N chunks
   * from m_chunks.  Returns true once m_gb_map is empty, the chunk
   * list is drained, and the per-instance scratch (m_string_results,
   * m_xfrm_buf) has been freed; the subsequent Destruct call then
   * only releases m_buf_block.
   *
   * Synchronous Destruct (without beginTeardown/tearDownChunk) is
   * still safe for already-drained interpreters — the destructor is
   * idempotent and bails out via nullptr checks.  Use the CONTINUEB
   * path only when the map is potentially non-empty.
   */
  void beginTeardown() { m_tearing_down = true; }
  /* The table starts taking in other tables' groups (merge or
   * redistribution): freeze the size its own rows built, the size hint
   * tearDownChunk records (m3_run6_plan.md D1a). */
  void endRowsPhase() {
    if (m_size_hint_from_rows) {
      m_size_hint_rows_peak =
          (m_gb_map != nullptr) ? m_gb_map->peakSize() : 0;
      m_size_hint_from_rows = false;
    }
  }
  bool isTearingDown() const { return m_tearing_down; }
  bool tearDownChunk(Uint32 max_groups);

  /**
   * Step 3a-B — central teardown: release per-(group, slot) string
   * winner buffers (release_string_results), then free the chunk pages
   * (freeAllChunks), the xfrm scratch buffer, and m_buf_block.  Order
   * matters: the chunk allocator owns the memory that backs the
   * GBHashTable's stored entries, and m_buf_block backs the bucket
   * array itself, so anything that walks live groups must run first.
   */
  ~AggInterpreterBase() override;

  AggInterpreterBase(PushdownType type, Uint32 prog_len,
                     Int64 table_id, Int64 frag_id, Uint32 thread_id)
    : PushdownInterpreter(type, prog_len, table_id, frag_id, thread_id),
      m_prog(nullptr), m_agg_prog_start_pos(0), m_insn_starts(nullptr),
      m_n_agg_results(0), m_agg_results(nullptr), m_acc_offset(0),
      m_n_visible_results(0), m_n_hidden_slots(0),
      m_avg_hidden_map(nullptr), m_avg_finalized(false),
      m_loaded_regs(0),
      m_string_results(nullptr), m_current_thread_id(0),
      m_cur_pos(0), m_attr_read_pos(0), m_attr_read_hwm(0),
      m_processed_rows(0), m_result_size(0),
      m_n_gb_cols(0), m_gb_cols(nullptr),
      m_gb_map(nullptr), m_n_groups(0),
      m_attr_read_buf(nullptr), m_prog_buf(nullptr),
      m_gb_cols_buf(nullptr), m_agg_results_buf(nullptr),
      m_gb_map_buf(nullptr), m_buf_block(nullptr),
      m_tearing_down(false), m_prog_reusable(false),
      m_program_rejected(false),
      m_size_hint_key(0), m_size_hint_rows_peak(0),
      m_size_hint_from_rows(true),
      m_chunks(nullptr), m_chunks_tail(nullptr),
      m_current_chunk(nullptr), m_total_chunk_bytes(0),
      m_memory_budget(0), m_budget_increment(0),
      m_total_available(0),
      m_gb_types(nullptr), m_gb_types_inited(false),
      m_gb_key_substr(false),
      m_load_column_meta(nullptr), m_load_column_meta_count(0),
      m_load_column_meta_capacity(0),
      m_column_meta(nullptr), m_column_meta_count(0),
      m_column_meta_capacity(0),
      m_column_meta_hash(nullptr), m_column_meta_hash_size(0) {
    memset(m_decimal_buf, 0,
           sizeof(decimal_digit_t) * AGG_DECIMAL_BUFF_LENGTH);
    m_decimal.buf = m_decimal_buf;
    m_decimal.len = AGG_DECIMAL_BUFF_LENGTH;
  }

  /**
   * Step 3a-B — single-allocation buffer block setup.
   *
   * Allocates m_buf_block from RG_QUERY_MEMORY and carves it into the
   * six per-interpreter buffers (m_attr_read_buf / m_prog_buf /
   * m_gb_cols_buf / m_agg_results_buf / m_gb_map_buf / m_gb_types) in
   * the layout JoinAggInterpreter already used.  Subclasses pass their
   * own sizing:
   *
   *   prog_words           -- m_prog_buf word count (per-program; both
   *                            subclasses right-size to m_prog_len)
   *   n_gb_cols_alloc      -- m_gb_cols_buf / m_gb_types element count
   *                            (right-sized to m_n_gb_cols; pass 0 to
   *                            skip both)
   *   n_agg_results_alloc  -- m_agg_results_buf element count
   *                            (AggInterpreter right-sizes to
   *                            m_n_agg_results; JoinAgg passes
   *                            MAX_AGG_N_RESULTS to keep
   *                            setTotalAggResults flexibility)
   *   alloc_gb_map         -- true to carve a JoinGBHashTable for the
   *                            hash buckets, false to skip (no GB)
   *   extra_tail_bytes     -- additional bytes the subclass wants
   *                            appended (JoinAgg uses this for
   *                            m_cached_agg_ops at MAX size)
   *
   * On success returns the pointer to the start of the extra-tail
   * region (or one-past-end when extra_tail_bytes == 0); on
   * allocation failure returns nullptr.  m_buf_block / m_attr_read_buf
   * / m_prog_buf / m_gb_cols_buf / m_agg_results_buf / m_gb_map_buf /
   * m_gb_types are populated as a side effect.
   */
  char* initBufBlock(Uint32 prog_words,
                     Uint32 n_gb_cols_alloc,
                     Uint32 n_agg_results_alloc,
                     bool alloc_gb_map,
                     Uint32 extra_tail_bytes);

  /* Step 2a — chunk allocator (lifted from JoinAggInterpreter).
   * Group records live in MEM_CHUNK_SIZE pages allocated from
   * RG_QUERY_MEMORY; allocGroupData carves from the current chunk,
   * freeGroupData decrements the chunk's live count and releases the
   * page when it hits zero.  Same shape both interpreters end up using
   * in Step 2b.
   *
   * allocGroupData returns nullptr when it cannot carve the `len` bytes
   * of a group (its key, `key_len` of them, then its AggResItem slots),
   * with *error_code ZAGG_GROUP_TOO_LARGE when the group is larger than
   * one chunk holds, which no amount of query memory changes (a
   * permanent error: the API refuses only a key or values over the
   * 16-bit lengths of a result record, at the declared column sizes),
   * and ZAGG_ALLOC_MEM_FAILED when the chunk budget or RG_QUERY_MEMORY
   * is exhausted (temporary). */
  void initChunkAllocator(Uint32 thread_id, Uint32 budget_pages,
                          Uint32 available_pages);
  bool bookMoreMemory();
  MemChunk* allocNewChunk();
  char* allocGroupData(Uint32 len, Uint32 key_len, Uint32* error_code);
  void freeGroupData(char* ptr);
  void freeAllChunks();

  /* Step 3b — trivial accessors lifted from both subclasses (one-liner
   * inlines, byte-identical bodies pre-3b).  Reached via inherited
   * name lookup from AggInterpreter / JoinAggInterpreter pointers. */
  const JoinGBHashTable* gb_map() const { return m_gb_map; }
  Uint32 val_len() const { return m_n_agg_results * sizeof(AggResItem); }
  Uint32 n_gb_cols() const { return m_n_gb_cols; }
  Uint32 n_agg_results() const { return m_n_agg_results; }
  /* Visible (program-header) slot count — excludes hidden AVG-count
   * companions.  CTE emission paths deliver exactly these. */
  Uint32 n_visible_results() const { return m_n_visible_results; }
  /* kOpAvg: sentinel for "visible slot has no hidden COUNT companion"
   * in the avg-hidden map (public — file-static helpers use it). */
  static constexpr Uint16 AVG_NO_HIDDEN = 0xFFFF;
  const AggResItem* agg_results() const { return m_agg_results; }
  Uint64 processed_rows() const { return m_processed_rows; }
  /* Query memory in this interpreter's group-record chunks. */
  Uint32 chunk_bytes() const { return m_total_chunk_bytes; }
  /* Init() failed for want of query memory when this is still false
   * and program_rejected() is false; with the block allocated the
   * program itself was rejected. */
  bool has_buf_block() const { return m_buf_block != nullptr; }
  /* Init() rejected the program, also before it allocated the block
   * (a malformed header, peekProgramHeader). */
  bool program_rejected() const { return m_program_rejected; }
  /* prog[3] AGG_PROG_FLAG_REUSABLE — the client re-sends this program
   * across executions (RonSQL); the JIT compile pins its blob in the
   * reuse cache (Phase 8 Slice 4). */
  bool prog_reusable() const { return m_prog_reusable; }

  /* The largest DECIMAL precision and scale of a column, as MySQL's
   * DECIMAL_MAX_PRECISION and DECIMAL_MAX_SCALE. */
  static constexpr Int32 AGG_DECIMAL_MAX_PRECISION = 65;
  static constexpr Int32 AGG_DECIMAL_MAX_SCALE = 30;

  /* Words of the instruction-start bitmap of a prog_len word program. */
  static Uint32 insnStartWords(Uint32 prog_len) { return (prog_len + 31) >> 5; }

  /**
   * checkProgram — validate an aggregation program once, before any row
   * runs it.  The program comes from the API, and the per-row loops
   * (ProcessRec, executeStandardOpcode, loadColumnTypedFromBuf) index
   * the register file, the aggregate slots and the DECIMAL decoder with
   * fields of its words without checking them, so every such field is
   * checked here:
   *   - the header: the magic word, at most MAX_AGG_PROGRAM_WORD_SIZE
   *     words, at most MAX_AGG_N_RESULTS aggregate slots and
   *     MAX_AGG_N_GROUPBY_COLS GROUP BY columns, which fit in the
   *     program, a supported version and no flag bit other than
   *     AGG_PROG_FLAG_REUSABLE (checkProgramHeader);
   *   - the operand words of every instruction lie inside the program;
   *   - register fields are below kRegTotal (the fields are 4 bits);
   *   - aggregate slot fields are below the header's slot count.  These
   *     are all the slots the program's rows may touch: a leaf of a
   *     multi-leaf join aggregation sees its own slots only, from its
   *     offset in the combined row;
   *   - DECIMAL precision and scale are those of a possible column
   *     (bin2decimal trusts them);
   *   - constants have a type executeStandardOpcode loads;
   *   - embedded programs pass validateEmbeddedProgram, which also
   *     checks that each branch lands on an instruction, and the type
   *     and collation of each inline-type compare;
   *   - a kOpSkip lands on an instruction or at the end;
   *   - no aggregate slot may get both a string MIN / MAX and a number
   *     from another aggregate or a MIN / MAX of another type, or two
   *     different aggregates, and no arithmetic or aggregate other than
   *     MIN, MAX and COUNT may read a string register
   *     (PushdownInterpreter::checkAggSlotKinds).
   * insn_starts (insnStartWords(prog_len) words) gets a bit set for
   * every word where an instruction starts, for embeddedSkipTarget.
   * *uses_avg, unless nullptr, tells whether the program has kOpAvg.
   * Returns nullptr for a valid program, else the reason for the log.
   * Static: DblqhProxy checks every leaf of a join aggregation with it
   * at JOIN_AGG_SETUP_REQ, before any of them is optimized, compiled or
   * run.
   */
  static const char* checkProgram(const Uint32* prog, Uint32 prog_len,
                                  Uint32* insn_starts, bool* uses_avg);

  /**
   * The header words of a program of at least 8 words, as
   * NdbAggregator::Finalize writes them, for checkProgram and
   * peekProgramHeader: the magic word in prog[0], the version in prog[2]
   * and the flag bits in prog[3], and at most MAX_AGG_PROGRAM_WORD_SIZE
   * words.  Returns nullptr when they are valid, else the reason.
   * *newer_version (not a reason) tells the caller the version is above
   * PUSHDOWN_AGGREGATION_VERSION; the flag bits are then not checked, a
   * newer version may define them.
   */
  static const char* checkProgramHeader(const Uint32* prog, Uint32 prog_len,
                                        bool* newer_version);

  /**
   * OptimizeProgram — guard + delegate to OptimizeProgramBuffer.
   *
   * Step 1.2 of the interpreter unification: this used to live as a
   * byte-identical 7-line method in each subclass.  Both subclasses now
   * inherit the single definition here (non-virtual; callers reach it
   * through an AggInterpreter or JoinAggInterpreter pointer via ordinary
   * inheritance).
   */
  bool OptimizeProgram();

  /**
   * executeStandardOpcode — shared opcode handler for the
   * container-independent arms of the ProcessRec dispatch loop.
   *
   * Step 1.4 of the interpreter unification.  Handles 28 opcodes
   * whose bodies were byte-identical between AggInterpreter and
   * JoinAggInterpreter:
   *   - Generic arithmetic: kOpPlus / Minus / Mul / Div / DivInt / Mod
   *   - Typed arithmetic: kOpPlusBigint / PlusDouble / MinusBigint /
   *     MinusDouble / MulBigint / MulDouble / DivDouble / DivIntBigint
   *   - Aggregate-accumulate: kOpSum / SumBigint / SumDouble /
   *     Max / MaxBigint / MaxDouble / Min / MinBigint / MinDouble / Count
   *   - Misc: kOpLoadConst / kOpMov / kOpSetRegNull / kOpSkip
   *
   * The two divergent opcodes — `kOpLoadCol` (linked-attr / CTE /
   * NULL-injection in JoinAgg) and `kOpEmbeddedInterp` (req_struct
   * linked-attr setup in JoinAgg) — stay in each subclass's own
   * dispatch.  Per the maintainer: AggInterpreter must remain free
   * of linked-column machinery; subclasses use "different jump
   * tables" rather than a shared dispatch with dead branches.
   *
   * Verbose `DEB_AGG(...)` and `PA_INTERP_TRACE(...)` traces from
   * AggInterpreter's original form are preserved (JoinAgg gains
   * debug coverage in debug builds; production builds compile both
   * out via the standard DEB_AGG guard).
   *
   * Parameters
   *   op            (in)     decoded opcode byte
   *   value         (in)     the instruction word that op came from
   *   exec_pos      (in/out) program counter — bumped by kOpLoadConst
   *                          (+2 words) and kOpSkip (variable)
   *   agg_res_ptr   (in)     aggregate-slot base for the current row
   *   debug_print   (in)     PA_INTERP_TRACE gate from the caller
   *   handled       (out)    true if `op` matched one of the 28 arms
   * Returns 0 on success, a positive `ZAGG_*` error code on error.
   * The return value is meaningful only when `*handled == true`.
   */
  Int32 executeStandardOpcode(Uint8 op, Uint32 value, Uint32& exec_pos,
                               AggResItem* agg_res_ptr, bool debug_print,
                               bool* handled);

  /* K-1: the row's error when instruction op (ending at exec_pos) reads
   * a register not in m_loaded_regs: ZAGG_WRONG_OPERATION, as for a
   * program Init rejects. */
  Int32 unloadedRegisterError(Uint8 op, Uint32 exec_pos) const;

  /* Phase I.6 (F.2-K.5) string MIN/MAX helpers — bodies in
   * AggInterpreterBase.cpp.  Step 1.3 of the interpreter unification.
   * Operate on the lifted m_string_results / m_register_string_data /
   * m_registers fields below; the per-class destructor still owns the
   * top-level release_string_results because the group container
   * iteration differs (std::map vs GBHashTable).
   *
   * Public because DBLQH (DblqhMain.cpp wire-format emit + group eviction
   * paths) calls hasStringSlots / stringPayloadSize / encodeStringPayload
   * / string_results through a JoinAggInterpreter pointer; the internal
   * helpers (minMaxString, freeGroupStringSlots) are also exposed here
   * for symmetry — every call site is inside an aggregation-aware
   * caller. */
  Int32 minMaxString(Uint32 reg_index, Uint32 agg_index,
                     AggResItem* agg_res_ptr, bool is_max);
  /* Phase 5F-1 (RONDB-1056 JIT): fused string MIN/MAX for one row —
   * reads the column into the per-LDM attr scratch, runs the
   * protected load path into a scratch register (the JIT dispatch
   * never runs the interpreter loop, so clobbering a register is
   * harmless; minMaxString copies the payload before returning), then
   * the minMaxString kernel above. Called from the JIT cold-call
   * helper ndb_jit_h_minmax_str via the base-class pointer (works for
   * both subclasses). Returns 0 or a positive ZAGG_* error; NULL
   * column values return 0 (the kernel's skip). */
  Int32 jitMinMaxStringCol(Dbtup* block_tup,
                           Dbtup::KeyReqStruct* req_struct,
                           Uint32 col_id, Uint32 agg_index, bool is_max,
                           AggResItem* agg_res_ptr);
  void freeGroupStringSlots(AggResItem* slots);
  /* Step 3a-A: walk m_agg_results (scalar) + every group in m_gb_map,
   * freeing per-(group, slot) string winner buffers, then free the
   * m_string_results metadata array.  Adopts JoinAgg's defensive
   * `m_agg_results != nullptr` check.  Called by each subclass'
   * destructor before the group container itself is destroyed. */
  void release_string_results();
  Uint32 stringPayloadSize(const AggResItem* slots) const;
  Uint32 encodeStringPayload(const AggResItem* slots, char* dst) const;
  bool hasStringSlots() const { return m_string_results != nullptr; }
  const StringResult* string_results() const { return m_string_results; }
  /* A result record's length word is key_len << 16 | val_len, and its
   * readers (NdbAggregator::ProcessRes, Dblqh::sendEvictedAggGroup) take
   * each as a 16-bit field.  String MIN/MAX payloads can make val_len
   * larger: such a group fails the query, it is never packed. */
  static bool resultLensFit(Uint32 key_len, Uint32 val_len) {
    return key_len <= 0xFFFF && val_len <= 0xFFFF;
  }

  /* Phase 6.5 RONDB-1056: shared JIT hooks for both aggregation
   * interpreters. Join aggregation and standalone pushed aggregation
   * use the same per-row dispatch glue once their setup path has
   * published a compiled entry. */
  void setJitEntry(JitEntry e) { m_jit_entry = e; }
  /* ronsql_jit slice 3: lets the ERROR_INSERT 4064 strict-compile
   * check see whether the program actually compiled. */
  JitEntry jitEntry() const { return m_jit_entry; }
  /* Phase 8 RONDB-1056: opaque reuse-cache handle (NjpEntry*) for a
   * standalone aggregation program this interpreter OWNS. Set by
   * PushdownInterpreterFactory::Create; released in ~AggInterpreterBase.
   * Stays nullptr for join aggregation, where the proxy owns the leaf
   * program and m_jit_entry is a borrowed pointer (no double free). */
  void setJitCacheHandle(void *h) { m_jit_cache_handle = h; }
  const Uint32* agg_program() const { return m_prog; }
  Uint32 agg_prog_start_pos() const { return m_agg_prog_start_pos; }

  int readAttributeForJit(Dbtup *block_tup,
                          Dbtup::KeyReqStruct *req_struct,
                          Uint32 col_id,
                          Uint32 *read_buf,
                          Uint32 buf_words) {
    return block_tup->readSingleAttribute(req_struct, col_id,
                                          read_buf, buf_words);
  }

#ifdef ERROR_INSERT
  bool jitTraceEnabledForJit(Dbtup *block_tup,
                             Uint32 *trace_limit) const {
    if (block_tup == nullptr ||
        !block_tup->jit_error_inserted(4063)) {
      return false;
    }
    Uint32 limit = block_tup->jit_error_insert_extra();
    if (limit == 0) {
      limit = 16;
    }
    *trace_limit = limit;
    return true;
  }
#endif

 protected:

  /**
   * Step 3 Candidate A — peek the program header from the input prog
   * pointer before any m_buf_block allocation, so the subclass can
   * pass right-sized counts to initBufBlock.  Sets m_n_gb_cols /
   * m_n_agg_results from the header, unchecked: the subclass bounds
   * them for the allocation and checkProgram rejects them if too large.
   * The header comes from the API: when it is malformed
   * (checkProgramHeader, or a length word that differs from m_prog_len)
   * logs why, sets program_rejected() and returns false, and the caller
   * fails Init.  On version mismatch logs a warning and sets
   * *compatible = false; the caller is expected to `return true`
   * (m_inited stays false; ProcessRec rejects on entry).
   */
  bool peekProgramHeader(const Uint32* prog, bool* compatible);

  /**
   * Init's checkProgram call, after initBufBlock (so that an Init that
   * fails with the block allocated means a rejected program, see
   * has_buf_block) and before initSharedAfterAlloc.  The subclass
   * allocates insnStartWords(m_prog_len) words after the program copy
   * for the instruction-start bitmap.  Returns false, logging why, if
   * the program is rejected.
   */
  bool checkInitProgram(const Uint32* prog, const char* class_name);

  /**
   * Where a row continues after a kOpEmbeddedInterp.  after_emb is the
   * word after the embedded program (at most m_prog_len), skip_offset
   * what the embedded program wrote to interpreter output 0, other than
   * AGG_EMBEDDED_INTERP_STOP_PROGRAM.  A skip to or past the end ends
   * the row.  The embedded program computes the skip per row, from
   * registers that may hold column values, so this is the one jump
   * checkProgram cannot check: returns false when the skip lands on an
   * operand word (a constant, a DECIMAL precision word, an embedded
   * program), which the loop would run as an unchecked instruction.
   */
  bool embeddedSkipTarget(Uint32 after_emb, Uint32 skip_offset,
                          Uint32* exec_pos) const {
    if (skip_offset >= m_prog_len - after_emb) {
      *exec_pos = m_prog_len;
      return true;
    }
    const Uint32 target = after_emb + skip_offset;
    if (unlikely(((m_insn_starts[target >> 5] >> (target & 31)) & 1) == 0)) {
      return false;
    }
    *exec_pos = target;
    return true;
  }

  /**
   * Step 3 Candidate A — common post-allocation Init steps that were
   * byte-identical between AggInterpreter and JoinAggInterpreter.
   * Must be called after the subclass has done initBufBlock with its
   * own sizing args.
   *
   * Copies the program into m_prog_buf, zeroes scratch buffers, sets
   * m_cur_pos = 8 (past the 8-word header), copies the GB column ids,
   * configures m_gb_map for GROUP BY queries, initialises
   * m_agg_results slots to NULL_BIGINT, then sets m_inited / m_agg_prog_start_pos
   * and zeroes the register file.  After this returns, the subclass
   * does any class-specific tail work (AggInterpreter: chunk-allocator
   * budget; JoinAgg: Phase I.17 COUNT-slot pre-init).  The program must
   * have passed checkInitProgram.
   */
  void initSharedAfterAlloc(const Uint32* prog);

  /**
   * Step 3 Candidate B — shared post-prelude of the kOpLoadCol arm.
   *
   * Each subclass's ProcessRec kOpLoadCol dispatch arm has its own
   * prelude that reads the column data into m_attr_read_buf and sets
   * `header` (always non-null), `attrDescriptor` (non-null for
   * local-table reads, nullptr for linked-attr reads), and the linked
   * metadata (`linked_cte_attr` / `linked_word0` / `linked_word1`,
   * JoinAgg-only).  AggInterpreter's prelude is the simple local-
   * column path; JoinAgg's branches on linked-attr / NULL-extended
   * row / CTE marker.
   *
   * After the prelude, the remainder of the arm is identical in
   * shape: TypeSupported check, DECIMAL precision/scale word read
   * (advances exec_pos), ResetRegister + type/is_unsigned/is_null
   * setup with NULL early-return, then the typed-extraction switch.
   * For CHAR/VARCHAR/LONGVARCHAR, capture into
   * m_register_string_data[reg_index] and advance m_attr_read_pos
   * past the string so a subsequent kOpLoadCol in the same row
   * doesn't clobber the captured pointer.
   *
   * Returns 0 on success or a positive ZAGG_* error code.  Sets
   * exec_pos forward for DECIMAL.  When the linked-attr branches do
   * not apply (AggInterpreter), pass linked_cte_attr=false and
   * linked_word0=linked_word1=0; attrDescriptor must be non-null.
   */
  Int32 loadColumnTypedFromBuf(DataType type, bool is_unsigned,
                                Uint32 reg_index,
                                AttributeHeader* header,
                                const Uint32* attrDescriptor,
                                bool linked_cte_attr,
                                Uint32 linked_word0, Uint32 linked_word1,
                                Dbtup::KeyReqStruct* req_struct,
                                Uint32& exec_pos,
                                const char* class_name);

  /**
   * validateEmbeddedProgram — sanity-check an embedded program at
   * decode time.
   *
   * Step 1.2 of the interpreter unification: previously duplicated in
   * each subclass with subtly different rigor (AggInterpreter only
   * bounds-checked branch targets; JoinAggInterpreter additionally
   * enforced an opcode allow-list and rejected backward branches).  The
   * stricter JoinAgg form is adopted here for both — the allow-list
   * covers every opcode either path emits, and the backward-branch
   * reject closes a potential infinite-loop class, as does the reject
   * of a branch of offset 0, a branch to itself.  A branch must land on
   * the first word of an instruction, not on its operand words, which
   * would run as instructions that this check did not see.  Every
   * instruction must lie inside the program, and a
   * BRANCH_MEM_OP_ARG_INLINE_TYPE carry a collation exactly for a
   * string type (NdbSqlUtil::get_compare_collation).  Pure function
   * over arguments; no instance state needed.
   */
  static bool validateEmbeddedProgram(const Uint32* emb_prog, Uint32 emb_len);

 public:
  /* Decode the column type from a kOpLoadCol instruction word.
   * The type is 6 bits: the low 5 bits live in the historical position
   * (instruction bits 21-25), and the most-significant 6th bit lives in
   * bit 20 (previously unused, between the reg-id and type fields).
   * Every NDB type that existed before DATETIME2 (32) / TIMESTAMP2 (33)
   * is <= 31, so its bit 20 is 0 and the encoding is byte-identical to
   * the old 5-bit form — a kOpLoadCol built by any prior version decodes
   * unchanged here, and only DATETIME2/TIMESTAMP2 set bit 20.  The API
   * encoder (NdbAggregator) mirrors this layout.  Public + static so the
   * PushdownInterpreter optimize pass and file-static helpers can share it. */
  static inline Uint32 decodeLoadColType(Uint32 word) {
    return ((word >> 21) & 0x1F) | (((word >> 20) & 0x1) << 5);
  }

 protected:
  /* Shared aggregation kernels — definitions in AggInterpreterBase.cpp.
   * `print` is consumed only inside DEBUG_PA_INTERP debug-trace blocks. */
  static bool TypeSupported(DataType type);
  static bool IsUnsigned(DataType type);
  static DataType AlignedType(DataType type, int scale);
  [[maybe_unused]] static void PrintValue(const AggResItem* res, char* log_buf);
  static Int32 Sum(const Register& a, AggResItem* res, bool print);
  static Int32 SumBigint(const Register& a, AggResItem* res, bool print);
  static Int32 SumDouble(const Register& a, AggResItem* res, bool print);
  static Int32 Max(const Register& a, AggResItem* res, bool print);
  static Int32 MaxBigint(const Register& a, AggResItem* res, bool print);
  static Int32 MaxDouble(const Register& a, AggResItem* res, bool print);
  static Int32 Min(const Register& a, AggResItem* res, bool print);
  static Int32 MinBigint(const Register& a, AggResItem* res, bool print);
  static Int32 MinDouble(const Register& a, AggResItem* res, bool print);
  static Int32 Count(const Register& a, AggResItem* res, bool print);

  /* Phase 4 RONDB-1056: cached JIT entry pointer. nullptr means
   * fall-through to the interpreter loop (the path before this
   * field existed). Set by DblqhProxy via setJitEntry(); read
   * once at the top of ProcessRec. */
  JitEntry m_jit_entry = nullptr;

  /* Phase 8 RONDB-1056: reuse-cache handle for an OWNED standalone agg
   * program (nullptr otherwise — see setJitCacheHandle). Released in
   * ~AggInterpreterBase via dbtup_jit_release_agg. */
  void *m_jit_cache_handle = nullptr;

  /* Fields lifted from the subclasses in Step 1.2 to support the shared
   * OptimizeProgram — same fields, moved up the class hierarchy.  (The
   * old "sizeof(subclass) <= MEM_CHUNK_SIZE" static_asserts were removed
   * in Step 3a-B when the big inline buffers moved out to an externally
   * carved, right-sized m_buf_block.  The object is now allocated at its
   * own size, by PushdownInterpreterFactory and DblqhProxy, not in a
   * 32 KB chunk.) */
  Uint32* m_prog;
  Uint32 m_agg_prog_start_pos;
  /* m_prog's instruction-start bitmap from checkProgram, read by
   * embeddedSkipTarget.  Init's own lies after the program copy in
   * m_buf_block; the multi-leaf leaf switch installs the leaf's
   * (LeafProgram::m_insn_starts) with its program. */
  const Uint32* m_insn_starts;

  /* Fields lifted in Step 1.3 to support the shared string MIN/MAX
   * helpers (minMaxString / freeGroupStringSlots / stringPayloadSize /
   * encodeStringPayload) and the decimal scratch buffer used by the
   * Init / ProcessRec decimal paths.  Same total sizeof as before. */
  Uint32 m_n_agg_results;
  AggResItem* m_agg_results;

  /* Multi-leaf join aggregation: the current leaf's first slot in the
   * combined row.  The opcode handlers get agg_res_ptr already shifted
   * by it and leaf-local agg_index values, so a per-slot table indexed
   * like the combined row (m_string_results) needs m_acc_offset +
   * agg_index.  JoinAggInterpreter sets it with the per-row leaf
   * switch; it stays 0 for a single leaf and for AggInterpreter. */
  Uint32 m_acc_offset;

  /* kOpAvg support (cte_avg_plan.md).  m_n_agg_results counts the
   * TOTAL slots (visible + hidden AVG-count companions) so the group
   * record layout, merges, redistribute serialization and teardown all
   * cover the hidden slots automatically.  m_n_visible_results is the
   * program header's count — what CTE emission paths deliver.
   * m_avg_hidden_map maps a visible dst slot to its hidden COUNT
   * companion (AVG_NO_HIDDEN = none); allocated by
   * JoinAggInterpreter::Init in the buf-block tail, stays nullptr on
   * AggInterpreter (which rejects kOpAvg).  m_avg_finalized makes the
   * owner-side finalize divide idempotent.  (AVG_NO_HIDDEN itself is
   * declared public, above the accessors.) */
  Uint32 m_n_visible_results;
  Uint32 m_n_hidden_slots;
  Uint16* m_avg_hidden_map;
  bool m_avg_finalized;

  Register m_registers[kRegTotal];
  /* K-1: the registers the current row has loaded, bit r for register
   * r.  The ProcessRec loops clear it at the start of each row;
   * loadColumnTypedFromBuf, kOpLoadConst and kOpSetRegNull set a bit,
   * and kOpMov and the arithmetic ops set the bit of their result.
   * executeStandardOpcode fails the row when an instruction reads a
   * register without its bit: the registers keep their values from row
   * to row, so the program would read an undefined register or one of
   * an earlier row. */
  Uint32 m_loaded_regs;

  // Phase I.6 (F.2-K.4a): per-register string scratch.  When a
  // kOpLoadCol arm reads a CHAR / VARCHAR / Longvarchar column, it
  // also stashes (ptr-into-m_attr_read_buf, length, prefix_bytes,
  // declared_size, charset) here for the matching register so that a
  // subsequent kOpMin / kOpMax can compare and copy without
  // re-walking the AttributeDescriptor.
  StringResult m_register_string_data[kRegTotal];

  // Phase I.6 (F.2): per-slot string MIN/MAX sidecar.  Lazily
  // allocated (via lc_ndbd_pool_malloc) on the first row that
  // populates a string-typed slot; sized to m_n_agg_results entries.
  // Stays nullptr for programs with no string MIN/MAX so non-string
  // queries pay zero memory cost.  Freed via the subclass'
  // release_string_results() in the destructor — entries' own ptrs
  // are freed first via the shared freeGroupStringSlots helper, then
  // the array itself.
  StringResult* m_string_results;

  // Per-thread context for lc_ndbd_pool_malloc; set on each ProcessRec
  // entry by the subclass before the helpers can run.
  Uint32 m_current_thread_id;

  // Decimal decode scratch — used by kOpLoadCol DECIMAL arms in both
  // subclasses' opcode executors (the shared executor lands in 1.4).
  decimal_t m_decimal;
  decimal_digit_t m_decimal_buf[AGG_DECIMAL_BUFF_LENGTH];

  /* Step 3a-A — shared per-row + per-program scratch / accounting.
   * Both subclasses used these fields identically; lifted in 3a-A as
   * a zero-behavior-change consolidation. */
  Uint32 m_cur_pos;          // program-counter during Init parsing
  Uint32 m_attr_read_pos;    // position in m_attr_read_buf during GB key read
  /* Words of m_attr_read_buf owned by string registers captured so far
   * in the current row (kOpLoadCol of CHAR/VARCHAR/LONGVARCHAR stores a
   * POINTER into the buffer, consumed later by kOpMin/kOpMax via
   * minMaxString). Every opcode iteration rewinds m_attr_read_pos to
   * this high-water mark, not to 0, so a numeric load that follows a
   * string load cannot overwrite the bytes the string register still
   * points at. Reset to 0 at the start of each row. Fix for the
   * "COUNT(s), SUM(i), MAX(s)" data node crash (cmpLongvarchar
   * length require on a clobbered prefix), 2026-09-09. */
  Uint32 m_attr_read_hwm;
  Uint64 m_processed_rows;   // rows seen by ProcessRec
  Uint32 m_result_size;      // bytes accumulated since last drain — drives
                             // the per-batch streaming flush

  /* Step 3a-A — wire-format header sizes used by both interpreters.
   * Definitions live in AggInterpreterBase.cpp (each subclass used to
   * carry its own identical copies). */
  static Uint32 g_attr_read_buf_len_;
  static Uint32 g_result_header_size_;
  static Uint32 g_result_header_size_per_group_;

  /* Step 2b — shared GROUP BY column metadata + group store.
   * Both subclasses use the 1024-bucket JoinGBHashTable variant; the
   * storage backing `m_gb_map` is owned by the subclass (inline
   * buffer in AggInterpreter, m_buf_block-carved in
   * JoinAggInterpreter) and the pointer is set up at Init time. */
  Uint32 m_n_gb_cols;
  Uint32* m_gb_cols;
  JoinGBHashTable* m_gb_map;
  Uint32 m_n_groups;

  struct LoadColumnMeta {
    Uint32 programOffset;
    Uint32 typeId;
    Uint32 maxBytes;
    Uint32 csNumber;
  };
  struct ColumnMeta {
    Uint32 tableId;
    Uint32 tableVersion;
    Uint32 columnId;
    Uint32 typeId;
    Uint32 maxBytes;
    Uint32 csNumber;
    Uint32 nextIndex;
  };

  /* Step 2b — shared GROUP BY type-metadata initializer.
   * Resolves AttributeDescriptor / linked-attr metadata for each GB
   * column into m_gb_types[], allocates m_xfrm_buf if any column has
   * a charset, and publishes the metadata to m_gb_map via setTypeMeta.
   *
   * linked_attr_data / linked_attr_len are the per-row linked-attr
   * buffer JoinAgg passes in for join queries.  AggInterpreter
   * (normal scan) passes nullptr / 0 and requireMetadata=false, so local
   * GROUP BY metadata can still come from the scanned table descriptor.
   * JoinAgg passes requireMetadata=true and must have setup-time metadata. */
  Int32 initGBTypes(Dbtup* block_tup,
                    Dbtup::KeyReqStruct* req_struct,
                    const Uint32* linked_attr_data,
                    Uint32 linked_attr_len,
                    bool requireMetadata,
                    EmulatedJamBuffer *jamBuf);
  Int32 initGBTypesFromMetadata(const Uint32* metadata,
                                Uint32 metadataLen,
                                EmulatedJamBuffer *jamBuf);
  /* Describes a GROUP BY column in info from a type, size and collation
   * id that came in a request: the setup metadata, a CTE marker of a
   * linked entry, or the column metadata of a linked entry's table
   * column.  The collation must fit the type
   * (NdbSqlUtil::get_compare_collation): a CHAR GROUP BY column with
   * collation 0 left info.cs nullptr, and the ORDER BY top-N compare of
   * a CTE called cmpChar with it; a non-string column with a collation
   * failed the assert of its compare function in the group hash table.
   * Returns false for such a column.  CHAR keys compare padded
   * (NdbSqlUtil::getStringResultCmp). */
  static bool initGBColType(GBColTypeInfo& info,
                            Uint32 typeId,
                            Uint32 maxBytes,
                            Uint32 csNumber);
  Int32 initStringAggSlotFromMetadata(Uint32 aggIndex,
                                      Uint32 typeId,
                                      Uint32 maxBytes,
                                      Uint32 csNumber);
  Int32 initLoadColumnMetaFromMetadata(Uint32 programOffset,
                                       Uint32 typeId,
                                       Uint32 maxBytes,
                                       Uint32 csNumber,
                                       Uint32 entryCapacity);
  Int32 initColumnMetaFromMetadata(Uint32 tableId,
                                   Uint32 tableVersion,
                                   Uint32 columnId,
                                   Uint32 typeId,
                                   Uint32 maxBytes,
                                   Uint32 csNumber,
                                   Uint32 entryCapacity);
  const LoadColumnMeta* findLoadColumnMeta(Uint32 programOffset) const;
  const ColumnMeta* findColumnMeta(Uint32 tableId,
                                   Uint32 tableVersion,
                                   Uint32 columnId) const;
  /* Checks m_gb_types[] and publishes it to m_gb_map (m_gb_types_inited).
   * Refuses a GROUP BY column whose type has no compare function (BLOB,
   * TEXT, an undefined or unknown type), so every published cmpFn is
   * set.  A column with a kOpGroupKeySubstr transform gets the type of
   * its key here (NdbSqlUtil::substr_result_type), whichever of the
   * initGBTypes functions described the column; it is refused unless it
   * is a CHAR, VARCHAR or LONGVARCHAR with a collation.  A column with
   * a kOpGroupKeyExtract transform becomes an UNSIGNED; it is refused
   * unless it is a DATE. */
  Int32 publishGBTypes(EmulatedJamBuffer *jamBuf);

  /* kOpGroupKeySubstr: replaces the value of GROUP BY column gb_index,
   * which the caller has just written at word col_pos of m_attr_read_buf
   * (an AttributeHeader and the padded value, ending at m_attr_read_pos),
   * with its SUBSTRING, as a VARCHAR or LONGVARCHAR padded with zero
   * bytes, and moves m_attr_read_pos to its end.  A NULL stays a NULL.
   * The key of a CHAR column can be longer than the column by its length
   * prefix.  Call it for a column whose substrPos is not 0, once the
   * GROUP BY types are published.  Returns 0, or ZAGG_OTHER_ERROR when
   * the key does not fit the buffer or the value is not one of its type
   * (a linked value comes from a request). */
  Int32 applyGBKeySubstr(Uint32 gb_index, Uint32 col_pos);

  /* kOpGroupKeyExtract: replaces the value of GROUP BY column gb_index,
   * a DATE that the caller has just written at word col_pos of
   * m_attr_read_buf, with its year as an UNSIGNED.  The key takes the
   * word the date had, so m_attr_read_pos stays.  A NULL stays a NULL.
   * Call it for a column whose extractUnit is not AGG_GB_EXTRACT_NONE,
   * once the GROUP BY types are published.  Returns 0, or
   * ZAGG_OTHER_ERROR when the value is not three bytes (a linked value
   * comes from a request). */
  Int32 applyGBKeyExtract(Uint32 gb_index, Uint32 col_pos);

  /* Step 3a-B — m_buf_block-resident pointer buffers.
   * `initBufBlock` allocates one combined block from RG_QUERY_MEMORY
   * and carves it into these slots.  The subclass-specific sizing
   * lives in each subclass' Init; the layout (`m_attr_read_buf →
   * m_prog_buf → m_gb_cols_buf → m_agg_results_buf → m_gb_map_buf →
   * m_gb_types → extra-tail`) is shared.  AggInterpreter doesn't use
   * a tail; JoinAgg appends its `m_cached_agg_ops` merge cache. */
  Uint32* m_attr_read_buf;
  Uint32* m_prog_buf;
  Uint32* m_gb_cols_buf;
  AggResItem* m_agg_results_buf;
  JoinGBHashTable* m_gb_map_buf;
  void* m_buf_block;

  /* Step 4 — chunked-teardown protocol flag.  Set by beginTeardown(),
   * read by callers / asserts.  Drives the CONTINUEB-driven release
   * path described above on the public interface. */
  bool m_tearing_down;
  /* prog[3] bit 0 (AGG_PROG_FLAG_REUSABLE), parsed in
   * peekProgramHeader — see prog_reusable(). */
  bool m_prog_reusable;
  /* See program_rejected(). */
  bool m_program_rejected;
  /* m3_run6_plan.md D1a: key of this program's group-table size hint
   * (a hash of the program words and the table id), set with the
   * GROUP BY table in initSharedAfterAlloc; tearDownChunk records the
   * table's peak size under it for the next execution. */
  Uint64 m_size_hint_key;
  /* False once the table takes in other tables' groups (a merge
   * target or a redistribution receiver, endRowsPhase): from then on its
   * size is not what this thread's rows built, so the hint is the peak
   * it had reached by then (m_size_hint_rows_peak). */
  Uint32 m_size_hint_rows_peak;
  bool m_size_hint_from_rows;

  /* Step 2a — chunk allocator state lifted from JoinAggInterpreter.
   * MEM_CHUNK_SIZE pages are allocated lazily on first allocGroupData;
   * groups within a chunk form a singly-linked list via the chunk's
   * group_list head for O(1) eviction.  AggInterpreter doesn't engage
   * the chunk allocator until Step 2b — these fields stay
   * zero-initialized for normal-scan aggregation until then. */
  MemChunk* m_chunks;
  MemChunk* m_chunks_tail;
  MemChunk* m_current_chunk;
  Uint32 m_total_chunk_bytes;
  Uint32 m_memory_budget;
  Uint32 m_budget_increment;
  Uint32 m_total_available;

  /* Step 2a — GROUP BY per-column type metadata.  Populated by
   * initGBTypes (still per-class in 2a; lifted in 2b).  The
   * GBHashTable uses these for charset-aware hash + comparison. */
  GBColTypeInfo* m_gb_types;
  bool m_gb_types_inited;
  /* The program has a kOpGroupKeySubstr word: the key of a GROUP BY
   * column is a SUBSTRING of it (GBColTypeInfo::substrPos). */
  bool m_gb_key_substr;
  /* D26: the strnxfrm scratch buffer is no longer owned by this (thread-
   * shared) interpreter — the group-key hash takes a per-LDM-thread buffer
   * (Dbtup::getAggXfrmBuf) as a required argument instead. */

  LoadColumnMeta* m_load_column_meta;
  Uint32 m_load_column_meta_count;
  Uint32 m_load_column_meta_capacity;
  ColumnMeta* m_column_meta;
  Uint32 m_column_meta_count;
  Uint32 m_column_meta_capacity;
  Uint32* m_column_meta_hash;
  Uint32 m_column_meta_hash_size;
};

#endif  // AGGINTERPRETERBASE_H_
