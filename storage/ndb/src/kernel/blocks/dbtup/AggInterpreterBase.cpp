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

/*
 * AggInterpreterBase.cpp — shared numeric / type aggregation kernels.
 *
 * Step 1 of the interpreter unification
 * (claude_files/pushdown_join_aggregation/agg_interpreter_unification_plan.md):
 * these were previously duplicated verbatim as file-static functions in both
 * AggInterpreter.cpp and JoinAggInterpreter.cpp.  They are pure functions over
 * Register / AggResItem and were verified logically identical between the two
 * copies (differing only in cosmetics and the debug-only DEBUG_PA_INTERP trace
 * blocks, which are retained here).
 *
 * Include set and ordering mirror AggInterpreter.cpp (whence these bodies
 * came) so the kernels see exactly the symbols they did before.
 */
#include <atomic>
#include <cstdint>
#include <cstring>
#include <utility>
#include <cmath>     // std::isfinite
#include <climits>   // LLONG_MAX
#include <cstdio>    // sprintf
#include <cassert>   // assert
#include <new>       // placement new for initBufBlock

#define DBTUP_C
#include "signaldata/TransIdAI.hpp"
#include "include/my_byteorder.h"
#include "AggInterpreterBase.hpp"
#include <AggColumnLoad.hpp>
#include "Dbtup.hpp"
#include "DbtupJitGlue.hpp"   /* dbtup_jit_release_agg (Phase 8 Slice 3c) */
#include "InterpreterCommonOp.hpp"
#include "util/require.h"
#include "decimal.h"
#include <NdbSqlUtil.hpp>
#include <Interpreter.hpp>
#include <CteLinkedAttr.hpp>
#include "my_sys.h"
#include "../dblqh/Dblqh.hpp"

#define JAM_FILE_ID 572

/*
 * Group-table size hints (m3_run6_plan.md D1a), one table per data node.
 * A program that built large GROUP BY tables leaves their size here when
 * they are torn down (only tables that outgrew the inline buckets, last
 * writer wins); its next execution's tables take that many buckets at
 * their first split instead of splitting their way up (GBHashTable::
 * setGrowthHint).  The key hashes the program words and the table id: a
 * repeated statement (RonSQL, prepared statements) finds its hint, any
 * other statement grows as before.  Lock-free: a slot holds the key's
 * upper 32 bits and the group count in one word, so a reader sees a
 * matching pair or nothing; programs sharing a slot overwrite each
 * other's hint, which only costs the pre-sizing.
 */
static constexpr Uint32 GB_SIZE_HINT_SLOTS = 1024;
static std::atomic<Uint64> g_gb_size_hints[GB_SIZE_HINT_SLOTS];
static std::atomic<bool> g_gb_size_hints_applied{true};

/* DUMP 2367 (Dblqh): 0 = hints are recorded but not applied (an A/B
 * against splitting on one running cluster), 1 = applied (the default),
 * 2 = forget every hint (the next execution grows as a first one). */
void agg_gb_size_hints_control(Uint32 mode) {
  if (mode == 2) {
    for (Uint32 i = 0; i < GB_SIZE_HINT_SLOTS; i++) {
      g_gb_size_hints[i].store(0, std::memory_order_relaxed);
    }
    return;
  }
  g_gb_size_hints_applied.store(mode != 0, std::memory_order_relaxed);
}

static Uint32 gb_size_hint_lookup(Uint64 key) {
  if (!g_gb_size_hints_applied.load(std::memory_order_relaxed)) {
    return 0;
  }
  const Uint64 slot =
      g_gb_size_hints[key % GB_SIZE_HINT_SLOTS].load(std::memory_order_relaxed);
  return (slot >> 32) == (key >> 32) ? static_cast<Uint32>(slot) : 0;
}

static void gb_size_hint_record(Uint64 key, Uint32 groups) {
  g_gb_size_hints[key % GB_SIZE_HINT_SLOTS].store(
      ((key >> 32) << 32) | groups, std::memory_order_relaxed);
}

/*
 * DEBUG_PA_INTERP / DEBUG_AGG machinery (off by default).  The kernels'
 * debug-only trace blocks reference DEBUG_PA_INTERP / PrintValue, and
 * the executeStandardOpcode body references DEB_AGG for overflow
 * traces — both must compile out cleanly in production builds and be
 * re-enableable for tracing.  Keep these in sync with the matching
 * blocks in AggInterpreter.cpp and JoinAggInterpreter.cpp.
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

/**
 * Step 3 Candidate B — shared post-prelude of the kOpLoadCol arm.
 *
 * See AggInterpreterBase.hpp for the contract.  Each subclass arm
 * sets up `header` / `attrDescriptor` / linked-attr state, then calls
 * this helper for the bulk of the work (~270 lines pre-3-B): type
 * supported check, DECIMAL precision/scale word read (advances
 * exec_pos), register init with NULL early-return, big switch on
 * NDB_TYPE_*.  For string types, captures into
 * m_register_string_data and bumps m_attr_read_pos so subsequent
 * column reads don't overwrite the captured pointer.
 *
 * Verbose DEB_AGG / PA_INTERP_TRACE traces preserved from
 * AggInterpreter's original arm (debug-only; JoinAgg gains the trace
 * coverage in VM_TRACE builds).  The CTE linked-attr branch in the
 * string case is a JoinAgg-only path — AggInterpreter never enters
 * it because its prelude always sets attrDescriptor non-null.
 */
Int32 AggInterpreterBase::loadColumnTypedFromBuf(
    DataType type, bool is_unsigned, Uint32 reg_index,
    AttributeHeader* header, const Uint32* attrDescriptor,
    bool linked_cte_attr, Uint32 linked_word0, Uint32 linked_word1,
    Dbtup::KeyReqStruct* req_struct, Uint32& exec_pos,
    const char* class_name) {
  if (!TypeSupported(type)) {
    DEB_AGG(("Unsupported column type: %u", type));
    return ZAGG_COL_TYPE_UNSUPPORTED;
  }

  Int32 precision = 0;
  Int32 scale = 0;
  if (type == NDB_TYPE_DECIMAL ||
      type == NDB_TYPE_DECIMALUNSIGNED) {
    if (unlikely(exec_pos >= m_prog_len)) {
      g_eventLogger->debug("%s::ProcessRec ZAGG_OTHER_ERROR: "
          "kOpLoadCol DECIMAL overflow exec_pos=%u prog_len=%u",
          class_name, exec_pos, m_prog_len);
      return ZAGG_OTHER_ERROR;
    }
    const Int32 decimal_info =
        sint4korr(reinterpret_cast<char*>(&m_prog[exec_pos++]));
    precision = decimal_info >> 16;
    scale = decimal_info & 0xFFFF;
    /* checkProgram bounded precision and scale.  Whether they describe
     * this value can only be checked per row, as the stored size comes
     * with the row: bin2decimal reads decimal_bin_size(precision,
     * scale) bytes whatever the value's size. */
    if (unlikely(!header->isNULL() &&
                 static_cast<Uint32>(decimal_bin_size(precision, scale)) !=
                     header->getByteSize())) {
      g_eventLogger->debug("%s::ProcessRec ZAGG_DECIMAL_PARSE_ERROR: "
          "DECIMAL(%d,%d) for a value of %u bytes",
          class_name, precision, scale, header->getByteSize());
      return ZAGG_DECIMAL_PARSE_ERROR;
    }
  }

  /* The value of a linked column is an entry of the linked buffer, which
   * DBSPJ copies from the API's P_DATA tokens, typed by the program.
   * A fixed-size type decoded its bytes whatever the entry's size, so a
   * BIGINT of a 4-byte entry read 4 bytes from past it: from what the
   * per-LDM-thread read buffer held before, rows of other queries
   * included.  READ_LINKED_COLUMN_TO_REG reads such an entry as NULL; a
   * kOpLoadCol fails the row, as it does for a missing entry. */
  if (unlikely(!header->isNULL() &&
               header->getByteSize() <
                   CteLinkedAttr::linkedColumnBytes(type))) {
    g_eventLogger->debug("%s::ProcessRec ZAGG_LOAD_COL_WRONG_TYPE: "
        "type %u for a value of %u bytes",
        class_name, Uint32(type), header->getByteSize());
    return ZAGG_LOAD_COL_WRONG_TYPE;
  }

  /* The value decode is shared with aggregation in the RonSQL layer
   * (include/util/AggColumnLoad.hpp, RONDB-1124 WP-J J5), so both turn a
   * stored value into the same register.  Strings come back as
   * AggLoadStatus::String and are captured below. */
  Uint8* const data =
      reinterpret_cast<Uint8*>(&m_attr_read_buf[m_attr_read_pos + 1]);
  const AggLoadStatus load_status = aggLoadColumnValue(
      type, is_unsigned, precision, scale, data, header->getByteSize(),
      header->isNULL(), &m_decimal, &m_registers[reg_index]);
  switch (load_status) {
    case AggLoadStatus::Ok:
      m_loaded_regs |= 1U << reg_index;
      PA_INTERP_TRACE(m_frag_id,
                      "Load type %u null %u value 0x%llx",
                      type, (Uint32)m_registers[reg_index].is_null,
                      (unsigned long long)
                          m_registers[reg_index].value.val_uint64);
      return 0;
    case AggLoadStatus::String:
      break;
    case AggLoadStatus::WrongType:
      return ZAGG_LOAD_COL_WRONG_TYPE;
    case AggLoadStatus::DecimalParseOverflow:
    case AggLoadStatus::DecimalParseError:
    case AggLoadStatus::DecimalConvOverflow:
    case AggLoadStatus::DecimalConvError: {
      char log_buf[128];
      sprintf(log_buf, "Error while decoding decimal: ");
      for (Uint32 i = 0; i < header->getByteSize(); i++) {
        sprintf(log_buf + strlen(log_buf), "%x ", *(data + i));
      }
      DEB_AGG(("%s", log_buf));
      if (load_status == AggLoadStatus::DecimalParseOverflow)
        return ZAGG_DECIMAL_PARSE_OVERFLOW;
      if (load_status == AggLoadStatus::DecimalParseError)
        return ZAGG_DECIMAL_PARSE_ERROR;
      if (load_status == AggLoadStatus::DecimalConvOverflow)
        return ZAGG_DECIMAL_CONV_OVERFLOW;
      return ZAGG_DECIMAL_CONV_ERROR;
    }
  }

  switch (type) {
    case NDB_TYPE_CHAR:
    case NDB_TYPE_VARCHAR:
    case NDB_TYPE_LONGVARCHAR: {
      /* Phase I.6 (F.2-K.4b): stash a read-only view into
       * m_attr_read_buf for a subsequent kOpMin / kOpMax to compare and
       * copy without re-walking the AttributeDescriptor.  JoinAgg passes
       * attrDescriptor == nullptr and linked_cte_attr == true when string
       * metadata comes from JOIN_AGG_SETUP_REQ or a typed CTE linked attr.
       * AggInterpreter keeps the normal table-descriptor path. */
      const CHARSET_INFO* cs = nullptr;
      Uint32 declared = 0;
      if (attrDescriptor != nullptr) {
        const Uint32 TattrDesc1 = attrDescriptor[0];
        const Uint32 TattrDesc2 = attrDescriptor[1];
        if (AttributeOffset::getCharsetFlag(TattrDesc2)) {
          const Uint32 pos = AttributeOffset::getCharsetPos(TattrDesc2);
          cs = req_struct->tablePtrP->charsetArray[pos];
        }
        declared = AttributeDescriptor::getSizeInBytes(TattrDesc1);
      } else if (linked_cte_attr) {
        const Uint32 linked_type = CteLinkedAttr::decodeTypeId(linked_word0);
        if (linked_type != type) {
          return ZAGG_LOAD_COL_WRONG_TYPE;
        }
        declared = CteLinkedAttr::decodeMaxBytes(linked_word0);
        const Uint32 csNumber = CteLinkedAttr::decodeCsNumber(linked_word1);
        if (csNumber != 0) {
          cs = NdbSqlUtil::get_collation(csNumber);
          if (unlikely(cs == nullptr)) {
            return ZAGG_OTHER_ERROR;
          }
        }
      } else {
        return ZAGG_LOAD_COL_WRONG_TYPE;
      }
      char* base = reinterpret_cast<char*>(data);
      Uint16 prefix;
      Uint16 payload_len;
      aggStringPayload(type, data,
                       attrDescriptor != nullptr ? declared
                                                 : header->getByteSize(),
                       &prefix, &payload_len);
      /* The length prefix of a linked VARCHAR comes from the API: a
       * prefix past the value had kOpMax / kOpMin copy up to 65535
       * bytes of the read buffer past it into the result, rows of other
       * queries included. */
      if (unlikely(Uint32(prefix) + Uint32(payload_len) >
                   header->getByteSize())) {
        g_eventLogger->debug("%s::ProcessRec ZAGG_LOAD_COL_WRONG_TYPE: "
            "a string of %u + %u bytes in a value of %u bytes",
            class_name, Uint32(prefix), Uint32(payload_len),
            header->getByteSize());
        return ZAGG_LOAD_COL_WRONG_TYPE;
      }
      StringResult& sr = m_register_string_data[reg_index];
      sr.ptr = base;
      sr.length = payload_len;
      sr.size = 0;
      sr.prefix_bytes = prefix;
      sr.declared_size = static_cast<Uint16>(declared);
      sr.charset = cs;
      m_registers[reg_index].value.val_int64 = 0;
      /* Advance m_attr_read_pos past the AttributeHeader + string bytes
       * and publish it as the row's high-water mark: the ProcessRec
       * loops rewind m_attr_read_pos to m_attr_read_hwm (NOT to 0) on
       * every opcode, so a later numeric kOpLoadCol in the same row
       * reads above the captured string instead of over it. Numeric
       * loads extract into the register's 8-byte union and never move
       * the mark; strings need their bytes live until kOpMax / kOpMin
       * runs minMaxString. Before 2026-09-09 the loops rewound to 0
       * and `COUNT(s), SUM(i), MAX(s)` compared a clobbered prefix. */
      const Uint32 string_bytes = prefix + payload_len;
      const Uint32 words_consumed = 1 /*AttributeHeader*/ +
                                    ((string_bytes + 3) >> 2);
      if (unlikely(m_attr_read_pos + words_consumed >
                   g_attr_read_buf_len_)) {
        g_eventLogger->debug("%s::ProcessRec "
            "ZAGG_OTHER_ERROR: string attr buffer overflow "
            "pos=%u words=%u buf_words=%u",
            class_name, m_attr_read_pos, words_consumed,
            g_attr_read_buf_len_);
        return ZAGG_OTHER_ERROR;
      }
      m_attr_read_pos += words_consumed;
      m_attr_read_hwm = m_attr_read_pos;
      m_loaded_regs |= 1U << reg_index;
      return 0;
    }
    default:
      return ZAGG_LOAD_COL_WRONG_TYPE;
  }
}

/**
 * Step 3 Candidate A — peek and validate the program header from the
 * input prog buffer before m_buf_block is allocated.  Bodies in both
 * subclasses' Inits used to do this identically (after sed-collapsing
 * trivial comment differences).
 */
bool AggInterpreterBase::peekProgramHeader(const Uint32* prog,
                                            bool* compatible) {
  *compatible = true;
  /* K-1: the header comes from the API, so a malformed one fails Init
   * instead of an assert.  The callers pass at least 8 words; the
   * length check guards the reads below all the same. */
  const char* reason = nullptr;
  bool newer_version = false;
  if (m_prog_len < 8) {
    reason = "shorter than its header";
  } else if ((prog[0] & 0xFFFF) != m_prog_len) {
    reason = "header length differs from the program length";
  } else {
    reason = checkProgramHeader(prog, m_prog_len, &newer_version);
  }
  if (reason != nullptr) {
    g_eventLogger->warning("Aggregation program rejected: %s", reason);
    m_program_rejected = true;
    return false;
  }

  Uint32 hdr1 = prog[1];
  m_n_gb_cols = (hdr1 >> 16) & 0xFFFF;
  m_n_agg_results = hdr1 & 0xFFFF;

  if (newer_version) {
    g_eventLogger->warning("Pushdown aggregation program version(%u) is "
                           "not compatible with "
                           "the version (%u) on data node",
                           prog[2], PUSHDOWN_AGGREGATION_VERSION);
    *compatible = false;
    return true;
  }
  /* prog[3]: flags word. Bit 0 (AGG_PROG_FLAG_REUSABLE) marks a program
   * the client re-sends across executions (RonSQL / prepared
   * statements) — the JIT compile then pins the blob in the reuse
   * cache (Phase 8 Slice 4).  checkProgramHeader refused the other
   * bits. */
  m_prog_reusable = (prog[3] & AGG_PROG_FLAG_REUSABLE) != 0;
  /* m_n_gb_cols and m_n_agg_results come from the API: checkProgram
   * rejects them when too large, an assert here would stop a debug
   * build first. */
  return true;
}

const char* AggInterpreterBase::checkProgramHeader(const Uint32* prog,
                                                   Uint32 prog_len,
                                                   bool* newer_version) {
  *newer_version = false;
  if (((prog[0] >> 16) & 0xFFFF) != 0x0721) {
    return "bad magic word";
  }
  if (prog_len > MAX_AGG_PROGRAM_WORD_SIZE) {
    return "longer than MAX_AGG_PROGRAM_WORD_SIZE words";
  }
  if (prog[2] > PUSHDOWN_AGGREGATION_VERSION) {
    *newer_version = true;
    return nullptr;
  }
  /* Bit 31 marks a vector search program, which
   * PushdownInterpreterFactory::DetectType routes elsewhere; the other
   * bits are reserved. */
  if ((prog[3] & ~Uint32(AGG_PROG_FLAG_REUSABLE)) != 0) {
    return "reserved flag bits set";
  }
  return nullptr;
}

bool AggInterpreterBase::checkInitProgram(const Uint32* prog,
                                          const char* class_name) {
  Uint32* insn_starts = m_prog_buf + m_prog_len;
  const char* reason = checkProgram(prog, m_prog_len, insn_starts, nullptr);
  if (reason != nullptr) {
    g_eventLogger->warning("%s::Init: aggregation program rejected: %s",
                           class_name, reason);
    m_program_rejected = true;
    return false;
  }
  m_insn_starts = insn_starts;
  return true;
}

/**
 * Step 3 Candidate A — common Init steps that must run after the
 * subclass has called initBufBlock with its own sizing.  Copies the
 * program into m_prog_buf, configures m_gb_map for GROUP BY, inits
 * m_agg_results, sets m_inited / m_agg_prog_start_pos, and zeroes the
 * register file.
 */
void AggInterpreterBase::initSharedAfterAlloc(const Uint32* prog) {
  m_prog = m_prog_buf;
  memcpy(m_prog, prog, m_prog_len * sizeof(Uint32));
  /* m_attr_read_buf is now the Dbtup-instance scratch buffer
   * (Step 3 Cand-C); ProcessRec binds it on entry.  No init-time
   * memset needed — m_attr_read_pos rewinds on each opcode iteration
   * (to the row's string high-water mark, see m_attr_read_hwm). */
  memset(m_decimal_buf, 0, sizeof(Int32) * AGG_DECIMAL_BUFF_LENGTH);
  m_decimal.buf = m_decimal_buf;
  m_decimal.len = AGG_DECIMAL_BUFF_LENGTH;

  /* Header is 8 words (magic, n_gb_cols/n_agg_results, version, 5 reserved). */
  m_cur_pos = 8;

  if (m_n_gb_cols) {
    m_gb_cols = m_gb_cols_buf;
    Uint32 i = 0;
    while (i < m_n_gb_cols && m_cur_pos < m_prog_len) {
      m_gb_cols[i++] = m_prog[m_cur_pos++];
    }
    /* kOpGroupKeySubstr and kOpGroupKeyExtract: the SUBSTRING each key
     * is of its column, or the part of the date in it, wherever the
     * words are in the program.  checkProgram has checked them. */
    m_gb_key_substr = false;
    for (i = 0; i < m_n_gb_cols; i++) {
      m_gb_types[i].substrPos = 0;
      m_gb_types[i].substrLen = 0;
      m_gb_types[i].extractUnit = AGG_GB_EXTRACT_NONE;
    }
    for (Uint32 pos = m_cur_pos; pos < m_prog_len;
         pos += aggInstructionWords(m_prog[pos])) {
      const Uint32 word = m_prog[pos];
      if (aggProgramOp(word) == kOpGroupKeyExtract) {
        const Uint32 extract_index = aggGroupKeyExtractIndex(word);
        if (likely(extract_index < m_n_gb_cols)) {
          m_gb_types[extract_index].extractUnit =
              aggGroupKeyExtractUnit(word);
        }
        continue;
      }
      if (aggProgramOp(word) != kOpGroupKeySubstr) {
        continue;
      }
      const Uint32 gb_index = aggGroupKeySubstrIndex(word);
      if (unlikely(gb_index >= m_n_gb_cols)) {
        continue;
      }
      const Uint16 part_value = Uint16(aggGroupKeySubstrValue(word));
      if (aggGroupKeySubstrPart(word) == AGG_GB_SUBSTR_PART_POS) {
        m_gb_types[gb_index].substrPos = part_value;
        m_gb_key_substr = true;
      } else {
        m_gb_types[gb_index].substrLen = part_value;
      }
    }
    /* m_gb_map_buf was placement-new'd by initBufBlock; growth segments
     * are allocated on this interpreter's thread id. */
    m_gb_map = m_gb_map_buf;
    m_gb_map->init(m_thread_id);
    m_size_hint_key =
        rondb_xxhash_std(reinterpret_cast<const char*>(m_prog),
                         m_prog_len * sizeof(Uint32)) ^
        (static_cast<Uint64>(m_table_id) * 0x9e3779b97f4a7c15ULL);
    m_gb_map->setGrowthHint(gb_size_hint_lookup(m_size_hint_key));
  }

  if (m_n_agg_results) {
    m_agg_results = m_agg_results_buf;
    for (Uint32 i = 0; i < m_n_agg_results; i++) {
      m_agg_results[i].type = NDB_TYPE_UNDEFINED;
      m_agg_results[i].value.val_int64 = 0;
      m_agg_results[i].is_unsigned = false;
      m_agg_results[i].is_null = true;
    }
  }

  /* Header count = visible count.  JoinAggInterpreter::Init may later
   * append hidden AVG-count slots, bumping m_n_agg_results while this
   * stays put (cte_avg_plan.md). */
  m_n_visible_results = m_n_agg_results;

  m_inited = true;
  m_agg_prog_start_pos = m_cur_pos;
  memset(m_registers, 0, sizeof(m_registers));
}

/**
 * checkProgram — see AggInterpreterBase.hpp.  Instruction lengths are
 * those of the interpreters (aggInstructionWords).  The opcode fields
 * checked are those executeStandardOpcode and the subclasses' kOpLoadCol
 * arms decode; an opcode without a handler fails its row with
 * ZAGG_WRONG_OPERATION and is left alone here.
 */
const char* AggInterpreterBase::checkProgram(const Uint32* prog,
                                             Uint32 prog_len,
                                             Uint32* insn_starts,
                                             bool* uses_avg) {
  if (uses_avg != nullptr) {
    *uses_avg = false;
  }
  /* Header: 8 words, then the GROUP BY column ids. */
  if (prog_len < 8) {
    return "shorter than its header";
  }
  const Uint32 n_gb_cols = (prog[1] >> 16) & 0xFFFF;
  const Uint32 n_slots = prog[1] & 0xFFFF;
  bool newer_version = false;
  const char* header_reason =
      checkProgramHeader(prog, prog_len, &newer_version);
  if (header_reason != nullptr) {
    return header_reason;
  }
  if (newer_version) {
    return "unsupported version";
  }
  if (n_slots > MAX_AGG_N_RESULTS) {
    return "too many aggregate results";
  }
  if (n_gb_cols > MAX_AGG_N_GROUPBY_COLS || n_gb_cols > prog_len - 8) {
    return "too many GROUP BY columns";
  }
  memset(insn_starts, 0, insnStartWords(prog_len) * sizeof(Uint32));
  /* The kOpGroupKeySubstr words of each GROUP BY column: bit 0 for a
   * position, bit 1 for a length. */
  Uint8 substr_parts[MAX_AGG_N_GROUPBY_COLS];
  memset(substr_parts, 0, sizeof(substr_parts));
  /* The kOpGroupKeyExtract word of each GROUP BY column */
  bool extract_word[MAX_AGG_N_GROUPBY_COLS];
  memset(extract_word, 0, sizeof(extract_word));

  const Uint32 start = 8 + n_gb_cols;
  for (Uint32 pos = start; pos < prog_len;) {
    const Uint32 word = prog[pos];
    const Uint32 op = aggProgramOp(word);
    const Uint32 words = aggInstructionWords(word);
    if (words > prog_len - pos) {
      return "operand words past the end";
    }
    insn_starts[pos >> 5] |= 1U << (pos & 31);
    /* Register fields: bits 12-15 and 8-11 of two-register
     * instructions, bits 16-19 of the others. */
    const Uint32 reg_a = (word >> 12) & 0xF;
    const Uint32 reg_b = (word >> 8) & 0xF;
    const Uint32 reg = (word >> 16) & 0xF;
    switch (op) {
      case kOpPlus:
      case kOpMinus:
      case kOpMul:
      case kOpDiv:
      case kOpDivInt:
      case kOpMod:
      case kOpMov:
      case kOpPlusBigint:
      case kOpPlusDouble:
      case kOpMinusBigint:
      case kOpMinusDouble:
      case kOpMulBigint:
      case kOpMulDouble:
      case kOpDivDouble:
      case kOpDivIntBigint:
        if (reg_a >= kRegTotal || reg_b >= kRegTotal) {
          return "register out of range";
        }
        break;
      case kOpLoadCol: {
        if (reg >= kRegTotal) {
          return "register out of range";
        }
        const Uint32 type = decodeLoadColType(word);
        if (type == NDB_TYPE_DECIMAL || type == NDB_TYPE_DECIMALUNSIGNED) {
          /* Decoded as loadColumnTypedFromBuf does. */
          const Int32 decimal_info =
              sint4korr(reinterpret_cast<const char*>(&prog[pos + 1]));
          const Int32 precision = decimal_info >> 16;
          const Int32 scale = decimal_info & 0xFFFF;
          if (precision < 1 || precision > AGG_DECIMAL_MAX_PRECISION ||
              scale > AGG_DECIMAL_MAX_SCALE || scale > precision) {
            return "DECIMAL precision or scale out of range";
          }
        }
        break;
      }
      case kOpLoadConst: {
        if (reg >= kRegTotal) {
          return "register out of range";
        }
        const Uint32 type = (word >> 21) & 0x1F;
        if (type != NDB_TYPE_BIGINT && type != NDB_TYPE_BIGUNSIGNED &&
            type != NDB_TYPE_DOUBLE) {
          return "constant of an unsupported type";
        }
        break;
      }
      case kOpSetRegNull:
        if (reg >= kRegTotal) {
          return "register out of range";
        }
        break;
      case kOpAvg:
        if (uses_avg != nullptr) {
          *uses_avg = true;
        }
        [[fallthrough]];
      case kOpSum:
      case kOpMax:
      case kOpMin:
      case kOpCount:
      case kOpSumBigint:
      case kOpSumDouble:
      case kOpMaxBigint:
      case kOpMaxDouble:
      case kOpMinBigint:
      case kOpMinDouble:
        if (reg >= kRegTotal) {
          return "register out of range";
        }
        if ((word & 0xFFFF) >= n_slots) {
          return "aggregate slot out of range";
        }
        break;
      case kOpEmbeddedInterp:
        if (!validateEmbeddedProgram(&prog[pos + 1], words - 1)) {
          return "invalid embedded program";
        }
        break;
      case kOpGroupKeySubstr: {
        const Uint32 gb_index = aggGroupKeySubstrIndex(word);
        const Uint8 part_bit = Uint8(1U << aggGroupKeySubstrPart(word));
        if (gb_index >= n_gb_cols) {
          return "SUBSTRING of a GROUP BY column out of range";
        }
        if (aggGroupKeySubstrValue(word) == 0) {
          return "SUBSTRING of a GROUP BY column from position 0 or of "
                 "length 0";
        }
        if ((substr_parts[gb_index] & part_bit) != 0) {
          return "two SUBSTRING positions or lengths for a GROUP BY column";
        }
        substr_parts[gb_index] |= part_bit;
        break;
      }
      case kOpGroupKeyExtract: {
        const Uint32 gb_index = aggGroupKeyExtractIndex(word);
        if (gb_index >= n_gb_cols) {
          return "EXTRACT of a GROUP BY column out of range";
        }
        if (aggGroupKeyExtractUnit(word) != AGG_GB_EXTRACT_YEAR) {
          return "EXTRACT of a GROUP BY column with a unit other than YEAR";
        }
        if (extract_word[gb_index]) {
          return "two EXTRACT words for a GROUP BY column";
        }
        extract_word[gb_index] = true;
        break;
      }
      default:
        break;
    }
    pos += words;
  }
  for (Uint32 i = 0; i < n_gb_cols; i++) {
    if (substr_parts[i] == 2) {
      return "SUBSTRING length without a position for a GROUP BY column";
    }
    if (substr_parts[i] != 0 && extract_word[i]) {
      return "SUBSTRING and EXTRACT of one GROUP BY column";
    }
  }

  /* Skips are forward, so each target is known once every instruction
   * start is. */
  for (Uint32 pos = start; pos < prog_len;
       pos += aggInstructionWords(prog[pos])) {
    if (aggProgramOp(prog[pos]) == kOpSkip) {
      const Uint32 target = pos + 1 + (prog[pos] & 0xFFFF);
      if (target < prog_len &&
          ((insn_starts[target >> 5] >> (target & 31)) & 1) == 0) {
        return "kOpSkip into an instruction";
      }
    }
  }
  /* Last, as it relies on the checks above: no slot may get both a
   * string MIN / MAX and a number (bug 1c of the RonSQL analysis). */
  return PushdownInterpreter::checkAggSlotKinds(prog, prog_len, start);
}

/**
 * validateEmbeddedProgram — strict embedded-program sanity check.
 *
 * Step 1.2 of the interpreter unification.  The JoinAggInterpreter copy
 * was strictly more rigorous than the AggInterpreter copy: in addition
 * to bounds-checking branch targets, it enforced an opcode allow-list
 * and rejected backward branches.  The stricter form is adopted here
 * for both code paths.  Pure function over arguments.
 */
bool AggInterpreterBase::validateEmbeddedProgram(
    const Uint32* emb_prog, Uint32 emb_len) {
  /* checkProgram refused a longer program, so the bitmap below fits. */
  if (emb_len > MAX_AGG_PROGRAM_WORD_SIZE) {
    g_eventLogger->debug("validateEmbeddedProgram: %u words", emb_len);
    return false;
  }
  /* A bit for each word that a branch lands on.  A branch into the
   * operand words of an instruction (a constant, a length word or an
   * attribute header) runs them as instructions, which this walk does
   * not see.  Every branch goes forward, so the walk has recorded such a
   * branch by the end of the instruction it lands in. */
  Uint32 targets[(MAX_AGG_PROGRAM_WORD_SIZE + 31) >> 5];
  memset(targets, 0, insnStartWords(emb_len) * sizeof(Uint32));
  Uint32 pc = 0;
  while (pc < emb_len) {
    Uint32 instr = emb_prog[pc];
    Uint32 opCode = Interpreter::getOpCode(instr);

    switch (opCode) {
      case Interpreter::READ_ATTR_INTO_REG:
      case Interpreter::LOAD_CONST_NULL:
      case Interpreter::LOAD_CONST16:
      case Interpreter::LOAD_CONST32:
      case Interpreter::LOAD_CONST64:
      case Interpreter::LOAD_DOUBLE_CONST:
      case Interpreter::ADD_REG_REG:
      case Interpreter::SUB_REG_REG:
      case Interpreter::MUL_REG_REG:
      case Interpreter::BRANCH:
      case Interpreter::BRANCH_REG_EQ_NULL:
      case Interpreter::BRANCH_REG_NE_NULL:
      case Interpreter::BRANCH_EQ_REG_REG:
      case Interpreter::BRANCH_NE_REG_REG:
      case Interpreter::BRANCH_LT_REG_REG:
      case Interpreter::BRANCH_LE_REG_REG:
      case Interpreter::BRANCH_GT_REG_REG:
      case Interpreter::BRANCH_GE_REG_REG:
      case Interpreter::EXIT_OK:
      case Interpreter::EXIT_REFUSE:
      case Interpreter::BRANCH_ATTR_OP_ARG:
      case Interpreter::BRANCH_MEM_OP_ARG:
      case Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE:
      case Interpreter::BRANCH_ATTR_EQ_NULL:
      case Interpreter::BRANCH_ATTR_NE_NULL:
      case Interpreter::BRANCH_LINKED_EQ_NULL:
      case Interpreter::BRANCH_LINKED_NE_NULL:
      case Interpreter::READ_LINKED_TO_MEM:
      case Interpreter::READ_UINT8_MEM_TO_REG:
      case Interpreter::READ_UINT16_MEM_TO_REG:
      case Interpreter::READ_UINT32_MEM_TO_REG:
      case Interpreter::READ_INT64_MEM_TO_REG:
      case Interpreter::READ_AGG_REG_TO_REG:
      case Interpreter::READ_LINKED_COLUMN_TO_REG:
      case Interpreter::WRITE_INTERPRETER_OUTPUT:
        break;
      default:
        g_eventLogger->warning(
            "validateEmbeddedProgram: forbidden opcode %u at pc=%u",
            opCode, pc);
        return false;
    }

    bool is_branch = false;
    switch (opCode) {
      case Interpreter::BRANCH:
      case Interpreter::BRANCH_REG_EQ_NULL:
      case Interpreter::BRANCH_REG_NE_NULL:
      case Interpreter::BRANCH_EQ_REG_REG:
      case Interpreter::BRANCH_NE_REG_REG:
      case Interpreter::BRANCH_LT_REG_REG:
      case Interpreter::BRANCH_LE_REG_REG:
      case Interpreter::BRANCH_GT_REG_REG:
      case Interpreter::BRANCH_GE_REG_REG:
      case Interpreter::BRANCH_ATTR_OP_ARG:
      case Interpreter::BRANCH_MEM_OP_ARG:
      case Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE:
      case Interpreter::BRANCH_ATTR_EQ_NULL:
      case Interpreter::BRANCH_ATTR_NE_NULL:
      case Interpreter::BRANCH_LINKED_EQ_NULL:
      case Interpreter::BRANCH_LINKED_NE_NULL:
        is_branch = true;
        break;
      default:
        break;
    }

    if (is_branch) {
      Uint32 direction = instr >> 31;
      if (direction != 0) {
        g_eventLogger->warning(
            "validateEmbeddedProgram: backward branch at pc=%u", pc);
        return false;
      }
      Uint32 offset = (instr >> 16) & 0x7FFF;
      /* The offset counts from the branch word (Dbtup::brancher), so 0
       * is a branch to itself: taken once, it is taken again on the
       * same registers, and interpreterAggEmbedded runs without an
       * instruction limit. */
      if (offset == 0) {
        g_eventLogger->debug(
            "validateEmbeddedProgram: branch to itself at pc=%u", pc);
        return false;
      }
      Uint32 target = pc + offset;
      if (target >= emb_len) {
        g_eventLogger->warning(
            "validateEmbeddedProgram: branch target %u out of bounds "
            "(emb_len=%u) at pc=%u", target, emb_len, pc);
        return false;
      }
      targets[target >> 5] |= 1U << (target & 31);
    }

    /* getInstructionPreProcessingInfo reads the length of these from
     * their word 1. */
    if ((opCode == Interpreter::BRANCH_ATTR_OP_ARG ||
         opCode == Interpreter::BRANCH_MEM_OP_ARG ||
         opCode == Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE) &&
        emb_len - pc < 2) {
      g_eventLogger->debug(
          "validateEmbeddedProgram: instruction past the end at pc=%u", pc);
      return false;
    }
    Interpreter::InstructionPreProcessing processing;
    Uint32* next = Interpreter::getInstructionPreProcessingInfo(
        const_cast<Uint32*>(&emb_prog[pc]), processing);
    if (next == nullptr) {
      g_eventLogger->warning(
          "validateEmbeddedProgram: invalid instruction at pc=%u", pc);
      return false;
    }
    Uint32 instr_len = (Uint32)(next - &emb_prog[pc]);
    /* The DBTUP handlers read the operand words of an instruction
     * without checking them against the end of the program: an
     * instruction past the end took the words after the embedded
     * program, or after the whole program, as its operands. */
    if (instr_len > emb_len - pc) {
      g_eventLogger->debug(
          "validateEmbeddedProgram: instruction past the end at pc=%u", pc);
      return false;
    }
    for (Uint32 word = pc + 1; word < pc + instr_len; word++) {
      if (((targets[word >> 5] >> (word & 31)) & 1) != 0) {
        g_eventLogger->debug(
            "validateEmbeddedProgram: branch to word %u inside the "
            "instruction at pc=%u",
            word, pc);
        return false;
      }
    }
    if (opCode == Interpreter::BRANCH_MEM_OP_ARG_INLINE_TYPE) {
      /* [instr][typeId << 16 | argLen][size << 16 | csNumber][arg].  A
       * CHAR, VARCHAR or LONGVARCHAR needs a known collation and the
       * other types none: csNumber 0 on a string type reached cmpChar /
       * cmpVarchar with a null collation in Dbtup's
       * handleBranchMemOpArgInlineType and in evalEmbeddedForNullRow.
       * Refused here once, before any row. */
      const Uint32 type_id =
          Interpreter::getBranchCol_AttrId(emb_prog[pc + 1]);
      const Uint32 cs_number = emb_prog[pc + 2] & 0xFFFF;
      const CHARSET_INFO* cs = nullptr;
      if (!NdbSqlUtil::get_compare_collation(type_id, cs_number, &cs)) {
        g_eventLogger->warning(
            "validateEmbeddedProgram: type %u with collation %u at pc=%u",
            type_id, cs_number, pc);
        return false;
      }
    }
    pc += instr_len;
  }
  return true;
}

/**
 * OptimizeProgram — guard + delegate to the shared OptimizeProgramBuffer.
 *
 * Step 1.2 of the interpreter unification.  Previously a byte-identical
 * 7-line method on each subclass; now a single definition that both
 * subclasses inherit.  Uses m_inited / m_prog_len from PushdownInterpreter
 * and m_prog / m_agg_prog_start_pos from this class (fields lifted from
 * the subclasses in 1.2).
 */
bool AggInterpreterBase::OptimizeProgram() {
  if (!m_inited) {
    return false;
  }
  OptimizeProgramBuffer(m_prog, m_prog_len, m_agg_prog_start_pos);
  return true;
}

// The type lists and the value decode live in include/util/AggColumnLoad.hpp,
// shared with aggregation in the RonSQL layer (RONDB-1124 WP-J J5).
bool AggInterpreterBase::TypeSupported(DataType type) {
  return aggTypeSupported(type);
}

bool AggInterpreterBase::IsUnsigned(DataType type) {
  return aggIsUnsignedType(type);
}

DataType AggInterpreterBase::AlignedType(DataType type, int scale) {
  const DataType aligned = aggAlignedType(type, scale);
  assert(aligned != NDB_TYPE_UNDEFINED);
  return aligned;
}

void AggInterpreterBase::PrintValue(const AggResItem* res, char* log_buf) {
  if (res->type == NDB_TYPE_BIGINT) {
    if (res->is_unsigned) {
      sprintf(log_buf + strlen(log_buf), "[%llu, %d, %d, %d]",
          res->value.val_uint64, res->type, res->is_unsigned, res->is_null);
    } else {
      sprintf(log_buf + strlen(log_buf), "[%lld, %d, %d, %d]",
          res->value.val_int64, res->type, res->is_unsigned, res->is_null);
    }
  } else {
    assert(res->type == NDB_TYPE_DOUBLE);
    sprintf(log_buf + strlen(log_buf), "[%lf, %d, %d, %d]",
        res->value.val_double, res->type, res->is_unsigned, res->is_null);
  }
  g_eventLogger->info("[PA_INTERP_TRACE] %s", log_buf);
}

Int32 AggInterpreterBase::Sum(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (res->type == NDB_TYPE_UNDEFINED) {
    // Agg result first initialized
    *res = a;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "Sum() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 1;
  }

  if (a.is_null) {
    // Register has a null value
    return 1;
  }

  if (res->is_null) {
    assert(res->value.val_int64 == 0);
  }

  DataType res_type = NDB_TYPE_UNDEFINED;
  if (a.type == NDB_TYPE_DOUBLE || res->type == NDB_TYPE_DOUBLE) {
    res_type = NDB_TYPE_DOUBLE;
  } else {
    assert(a.type == NDB_TYPE_BIGINT &&
          (res->type == NDB_TYPE_BIGINT || res->type == NDB_TYPE_UNDEFINED));
    res_type = NDB_TYPE_BIGINT;
  }

  if (res_type == NDB_TYPE_BIGINT) {
    Int64 val0 = a.value.val_int64;
    Int64 val1 = res->value.val_int64;
    Int64 res_val = static_cast<Uint64>(val0) + static_cast<Uint64>(val1);
    bool res_unsigned = false;

    if (a.is_unsigned) {
      if (res->is_unsigned || val1 >= 0) {
        if (TestIfSumOverflowsUint64((Uint64)val0, (Uint64)val1)) {
          // overflows;
          return -1;
        } else {
          res_unsigned = true;
        }
      } else {
        if ((Uint64)val0 > (Uint64)(LLONG_MAX)) {
          res_unsigned = true;
        }
      }
    } else {
      if (res->is_unsigned) {
        if (val0 >= 0) {
          if (TestIfSumOverflowsUint64((Uint64)val0, (Uint64)val1)) {
            // overflows;
            return -1;
          } else {
            res_unsigned = true;
          }
        } else {
          if ((Uint64)val1 > (Uint64)(LLONG_MAX)) {
            res_unsigned = true;
          }
        }
      } else {
        if (val0 >= 0 && val1 >= 0) {
          res_unsigned = true;
        } else if (val0 < 0 && val1 < 0 && res_val >= 0) {
          // overflow
          return -1;
        }
      }
    }

    // Check if res_val is overflow
    bool unsigned_flag = (a.is_unsigned | res->is_unsigned);
    if ((unsigned_flag && !res_unsigned && res_val < 0) ||
        (!unsigned_flag && res_unsigned &&
         (Uint64)res_val > (Uint64)LLONG_MAX)) {
      return -1;
    } else {
      if (unsigned_flag) {
        res->value.val_uint64 = res_val;
      } else {
        res->value.val_int64 = res_val;
      }
    }
    res->is_unsigned = unsigned_flag;
  } else {
    double val0 = (a.type == NDB_TYPE_DOUBLE) ?
                     a.value.val_double :
                     ((a.is_unsigned == true) ?
                       static_cast<double>(a.value.val_uint64) :
                       static_cast<double>(a.value.val_int64));
    double val1 = (res->type == NDB_TYPE_DOUBLE) ?
                     res->value.val_double :
                     ((res->is_unsigned == true) ?
                       static_cast<double>(res->value.val_uint64) :
                       static_cast<double>(res->value.val_int64));
    double res_val = val0 + val1;
    if (std::isfinite(res_val)) {
      res->value.val_double = res_val;
    } else {
      // overflow
      return -1;
    }
    res->is_unsigned = false;
  }

  res->type = res_type;
  res->is_null = false;

#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "Sum(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

/**
 * SumBigint - Sum for BIGINT (handles both signed and unsigned dynamically)
 */
Int32 AggInterpreterBase::SumBigint(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_BIGINT;
    res->value.val_int64 = a.value.val_int64;
    res->is_unsigned = a.is_unsigned;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "SumBigint() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  Int64 val0 = a.value.val_int64;
  Int64 val1 = res->value.val_int64;
  Int64 res_val = static_cast<Uint64>(val0) + static_cast<Uint64>(val1);
  bool res_unsigned = false;

  if (a.is_unsigned) {
    if (res->is_unsigned || val1 >= 0) {
      if (TestIfSumOverflowsUint64((Uint64)val0, (Uint64)val1)) {
        return -1;
      }
      res_unsigned = true;
    } else {
      if ((Uint64)val0 > (Uint64)(LLONG_MAX)) {
        res_unsigned = true;
      }
    }
  } else {
    if (res->is_unsigned) {
      if (val0 >= 0) {
        if (TestIfSumOverflowsUint64((Uint64)val0, (Uint64)val1)) {
          return -1;
        }
        res_unsigned = true;
      } else {
        if ((Uint64)val1 > (Uint64)(LLONG_MAX)) {
          res_unsigned = true;
        }
      }
    } else {
      if (val0 >= 0 && val1 >= 0) {
        res_unsigned = true;
      } else if (val0 < 0 && val1 < 0 && res_val >= 0) {
        return -1;
      }
    }
  }

  bool unsigned_flag = (a.is_unsigned | res->is_unsigned);
  if ((unsigned_flag && !res_unsigned && res_val < 0) ||
      (!unsigned_flag && res_unsigned &&
       (Uint64)res_val > (Uint64)LLONG_MAX)) {
    return -1;
  }

  if (unsigned_flag) {
    res->value.val_uint64 = res_val;
  } else {
    res->value.val_int64 = res_val;
  }
  res->is_unsigned = unsigned_flag;
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "SumBigint(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

/**
 * SumDouble - Sum for double precision floats
 */
Int32 AggInterpreterBase::SumDouble(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_DOUBLE;
    res->value.val_double = a.value.val_double;
    res->is_unsigned = false;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "SumDouble() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  double res_val = a.value.val_double + res->value.val_double;

  if (unlikely(!std::isfinite(res_val))) {
    return -1;
  }

  res->value.val_double = res_val;
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "SumDouble(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

Int32 AggInterpreterBase::Max(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (res->type == NDB_TYPE_UNDEFINED || res->is_null) {
    // Agg result first initialized
    *res = a;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "Max(), init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 1;
  }

  if (a.is_null) {
    // Register has a null value
    return 1;
  }

  if (res->is_null) {
    assert(res->value.val_int64 == 0);
  }

  DataType res_type = NDB_TYPE_UNDEFINED;
  if (a.type == NDB_TYPE_DOUBLE || res->type == NDB_TYPE_DOUBLE) {
    res_type = NDB_TYPE_DOUBLE;
  } else {
    assert(a.type == NDB_TYPE_BIGINT &&
          (res->type == NDB_TYPE_BIGINT || res->type == NDB_TYPE_UNDEFINED));
    res_type = NDB_TYPE_BIGINT;
  }

  if (res_type == NDB_TYPE_BIGINT) {
    if (!a.is_unsigned && !res->is_unsigned) {
      res->value.val_int64 = (a.value.val_int64 > res->value.val_int64) ?
                              a.value.val_int64 : res->value.val_int64;
    } else if (a.is_unsigned && res->is_unsigned) {
      res->value.val_uint64 = (a.value.val_uint64 > res->value.val_uint64) ?
                              a.value.val_uint64 : res->value.val_uint64;
    } else if (a.is_unsigned && !res->is_unsigned) {
      if (res->value.val_int64 < 0) {
        res->value.val_uint64 = a.value.val_uint64;
      } else {
        res->value.val_uint64 = a.value.val_uint64 >
                static_cast<Uint64>(res->value.val_int64) ?
                a.value.val_uint64 :
                static_cast<Uint64>(res->value.val_int64);
      }
      res->is_unsigned = true;
    } else {
      assert(!a.is_unsigned && res->is_unsigned);
      /* Mixed-signedness CASE arms (big-06 family): the old code
       * assigned the COMPARISON RESULT (0/1) to the accumulator. */
      if (a.value.val_int64 < 0) {
        // res (unsigned) is already larger
      } else {
        res->value.val_uint64 =
            static_cast<Uint64>(a.value.val_int64) > res->value.val_uint64 ?
            static_cast<Uint64>(a.value.val_int64) : res->value.val_uint64;
      }
    }
  } else {
    assert(res_type == NDB_TYPE_DOUBLE);
    /* Either side may still be a BIGINT being promoted to DOUBLE —
     * convert like Sum() does instead of reading raw bits. */
    const double val0 = (a.type == NDB_TYPE_DOUBLE) ?
        a.value.val_double :
        (a.is_unsigned ? static_cast<double>(a.value.val_uint64)
                       : static_cast<double>(a.value.val_int64));
    const double val1 = (res->type == NDB_TYPE_DOUBLE) ?
        res->value.val_double :
        (res->is_unsigned ? static_cast<double>(res->value.val_uint64)
                          : static_cast<double>(res->value.val_int64));
    res->value.val_double = val0 > val1 ? val0 : val1;
    res->is_unsigned = false;
  }
  res->type = res_type;
  res->is_null = false;

#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "Max(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP

  return 0;
}

/**
 * MaxBigint - Max for BIGINT (handles both signed and unsigned dynamically)
 */
Int32 AggInterpreterBase::MaxBigint(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_BIGINT;
    res->value.val_int64 = a.value.val_int64;
    res->is_unsigned = a.is_unsigned;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "MaxBigint() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  if (!a.is_unsigned && !res->is_unsigned) {
    if (a.value.val_int64 > res->value.val_int64) {
      res->value.val_int64 = a.value.val_int64;
    }
  } else if (a.is_unsigned && res->is_unsigned) {
    if (a.value.val_uint64 > res->value.val_uint64) {
      res->value.val_uint64 = a.value.val_uint64;
    }
  } else if (a.is_unsigned && !res->is_unsigned) {
    if (res->value.val_int64 < 0) {
      res->value.val_uint64 = a.value.val_uint64;
      res->is_unsigned = true;
    } else {
      if (a.value.val_uint64 > static_cast<Uint64>(res->value.val_int64)) {
        res->value.val_uint64 = a.value.val_uint64;
        res->is_unsigned = true;
      }
    }
  } else {
    // !a.is_unsigned && res->is_unsigned
    if (a.value.val_int64 >= 0) {
      if (static_cast<Uint64>(a.value.val_int64) > res->value.val_uint64) {
        res->value.val_uint64 = static_cast<Uint64>(a.value.val_int64);
      }
    }
    // If a is negative and res is unsigned, res is already larger
  }
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "MaxBigint(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

/**
 * MaxDouble - Max for double precision floats
 */
Int32 AggInterpreterBase::MaxDouble(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_DOUBLE;
    res->value.val_double = a.value.val_double;
    res->is_unsigned = false;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "MaxDouble() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  if (a.value.val_double > res->value.val_double) {
    res->value.val_double = a.value.val_double;
  }
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "MaxDouble(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

Int32 AggInterpreterBase::Min(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (res->type == NDB_TYPE_UNDEFINED || res->is_null) {
    // Agg result first initialized
    *res = a;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "Min(), init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 1;
  }

  if (a.is_null) {
    // Register has a null value
    return 1;
  }

  if (res->is_null) {
    assert(res->value.val_int64 == 0);
  }

  DataType res_type = NDB_TYPE_UNDEFINED;
  if (a.type == NDB_TYPE_DOUBLE || res->type == NDB_TYPE_DOUBLE) {
    res_type = NDB_TYPE_DOUBLE;
  } else {
    assert(a.type == NDB_TYPE_BIGINT &&
          (res->type == NDB_TYPE_BIGINT || res->type == NDB_TYPE_UNDEFINED));
    res_type = NDB_TYPE_BIGINT;
  }

  if (res_type == NDB_TYPE_BIGINT) {
    if (!a.is_unsigned && !res->is_unsigned) {
      res->value.val_int64 = (a.value.val_int64 < res->value.val_int64) ?
                              a.value.val_int64 : res->value.val_int64;
    } else if (a.is_unsigned && res->is_unsigned) {
      res->value.val_uint64 = (a.value.val_uint64 < res->value.val_uint64) ?
                              a.value.val_uint64 : res->value.val_uint64;
    } else if (a.is_unsigned && !res->is_unsigned) {
      if (res->value.val_int64 < 0) {
      } else {
        res->value.val_uint64 = a.value.val_uint64 <
                static_cast<Uint64>(res->value.val_int64) ?
                a.value.val_uint64 :
                static_cast<Uint64>(res->value.val_int64);
        res->is_unsigned = true;
      }
    } else {
      assert(!a.is_unsigned && res->is_unsigned);
      if (a.value.val_int64 < 0) {
        res->value.val_int64 = a.value.val_int64;
        res->is_unsigned = false;
      } else {
        res->value.val_uint64 = static_cast<Uint64>(a.value.val_int64) <
                                res->value.val_uint64 ?
                                static_cast<Uint64>(a.value.val_int64) :
                                res->value.val_uint64;
      }
    }
  } else {
    assert(res_type == NDB_TYPE_DOUBLE);
    /* Either side may still be a BIGINT being promoted to DOUBLE —
     * convert like Sum() does instead of reading raw bits. */
    const double val0 = (a.type == NDB_TYPE_DOUBLE) ?
        a.value.val_double :
        (a.is_unsigned ? static_cast<double>(a.value.val_uint64)
                       : static_cast<double>(a.value.val_int64));
    const double val1 = (res->type == NDB_TYPE_DOUBLE) ?
        res->value.val_double :
        (res->is_unsigned ? static_cast<double>(res->value.val_uint64)
                          : static_cast<double>(res->value.val_int64));
    res->value.val_double = val0 < val1 ? val0 : val1;
    res->is_unsigned = false;
  }
  res->type = res_type;
  res->is_null = false;

#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "Min(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP

  return 0;
}

/**
 * MinBigint - Min for BIGINT (handles both signed and unsigned dynamically)
 */
Int32 AggInterpreterBase::MinBigint(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_BIGINT;
    res->value.val_int64 = a.value.val_int64;
    res->is_unsigned = a.is_unsigned;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "MinBigint() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  if (!a.is_unsigned && !res->is_unsigned) {
    if (a.value.val_int64 < res->value.val_int64) {
      res->value.val_int64 = a.value.val_int64;
    }
  } else if (a.is_unsigned && res->is_unsigned) {
    if (a.value.val_uint64 < res->value.val_uint64) {
      res->value.val_uint64 = a.value.val_uint64;
    }
  } else if (a.is_unsigned && !res->is_unsigned) {
    // a is unsigned, res is signed
    if (res->value.val_int64 < 0) {
      // res is negative, so res is smaller - keep res
    } else {
      if (a.value.val_uint64 < static_cast<Uint64>(res->value.val_int64)) {
        res->value.val_uint64 = a.value.val_uint64;
        res->is_unsigned = true;
      }
    }
  } else {
    // !a.is_unsigned && res->is_unsigned
    if (a.value.val_int64 < 0) {
      res->value.val_int64 = a.value.val_int64;
      res->is_unsigned = false;
    } else {
      if (static_cast<Uint64>(a.value.val_int64) < res->value.val_uint64) {
        res->value.val_uint64 = static_cast<Uint64>(a.value.val_int64);
      }
    }
  }
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "MinBigint(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

/**
 * MinDouble - Min for double precision floats
 */
Int32 AggInterpreterBase::MinDouble(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (unlikely(a.is_null)) {
    return 1;
  }

  if (unlikely(res->type == NDB_TYPE_UNDEFINED || res->is_null)) {
    res->type = NDB_TYPE_DOUBLE;
    res->value.val_double = a.value.val_double;
    res->is_unsigned = false;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "MinDouble() init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
    assert(res->type != NDB_TYPE_UNDEFINED);
    return 0;
  }

  if (a.value.val_double < res->value.val_double) {
    res->value.val_double = a.value.val_double;
  }
#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "MinDouble(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP
  return 0;
}

Int32 AggInterpreterBase::Count(const Register& a, AggResItem* res, bool print) {
  assert(a.type != NDB_TYPE_UNDEFINED);
  if (res->type == NDB_TYPE_UNDEFINED) {
    // Agg result first initialized
    res->type = NDB_TYPE_BIGINT;
    res->value.val_uint64 = 0;
    res->is_unsigned = true;
    res->is_null = false;
#ifdef DEBUG_PA_INTERP
    if (print) {
      char log_buf[128];
      sprintf(log_buf, "Count(), init AggRes to ");
      PrintValue(res, log_buf);
    }
#endif // DEBUG_PA_INTERP
  }

  if (a.is_null) {
    // Register has a null value
    return 1;
  }

  assert(res->type == NDB_TYPE_BIGINT &&
      res->is_null == false && res->is_unsigned == true);
  res->value.val_uint64 += 1;

#ifdef DEBUG_PA_INTERP
  if (print) {
    char log_buf[128];
    sprintf(log_buf, "Count(), update AggRes to ");
    PrintValue(res, log_buf);
  }
#endif // DEBUG_PA_INTERP

  return 0;
}

/*
 * Phase I.6 (F.2-K.5) string MIN/MAX helpers — bodies that used to live
 * verbatim in both AggInterpreter.cpp and JoinAggInterpreter.cpp.  Now
 * a single canonical copy on AggInterpreterBase; subclasses inherit
 * them.  See header for the per-method contract.  Step 1.3 of the
 * interpreter unification.
 */

// Phase I.6 (F.2-K.4e): release one group's string val_ptr buffers.
// Called from the per-batch drain (AggInterpreter) or from
// evictOneGroup (JoinAggInterpreter) after the wire-format emit has
// consumed the payload.  Cheap no-op when m_string_results is
// unallocated (program has no string MIN/MAX).
void AggInterpreterBase::freeGroupStringSlots(AggResItem* slots) {
  if (m_string_results == nullptr) {
    return;
  }
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    DataType t = slots[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) &&
        slots[i].value.val_ptr != nullptr) {
      lc_ndbd_pool_free(slots[i].value.val_ptr);
      slots[i].value.val_ptr = nullptr;
    }
  }
}

// Phase I.6 (F.2-K.5): bytes that one group's appended string-payload
// region will consume on the wire.  Walks the slot array, summing the
// size contribution of each string slot:
// `[Uint32 byte_size][prefix+payload, Uint32-padded]`.  Non-string
// slots and null string slots contribute zero bytes.
Uint32 AggInterpreterBase::stringPayloadSize(const AggResItem* slots) const {
  if (m_string_results == nullptr) {
    return 0;
  }
  Uint32 total = 0;
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    DataType t = slots[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) &&
        !slots[i].is_null && slots[i].value.val_ptr != nullptr) {
      const char* buf = static_cast<const char*>(slots[i].value.val_ptr);
      const Uint16 payload_len = *reinterpret_cast<const Uint16*>(buf);
      const Uint32 prefix = m_string_results[i].prefix_bytes;
      const Uint32 byte_size = prefix + payload_len;
      total += sizeof(Uint32);
      total += (byte_size + 3) & ~3U;
    }
  }
  return total;
}

// Phase I.6 (F.2-K.5): write one group's appended string-payload
// region into `dst`.  Caller must size `dst` from stringPayloadSize.
Uint32 AggInterpreterBase::encodeStringPayload(const AggResItem* slots,
                                                char* dst) const {
  if (m_string_results == nullptr) {
    return 0;
  }
  char* p = dst;
  for (Uint32 i = 0; i < m_n_agg_results; i++) {
    DataType t = slots[i].type;
    if ((t == NDB_TYPE_CHAR || t == NDB_TYPE_VARCHAR ||
         t == NDB_TYPE_LONGVARCHAR) &&
        !slots[i].is_null && slots[i].value.val_ptr != nullptr) {
      const char* buf = static_cast<const char*>(slots[i].value.val_ptr);
      const Uint16 payload_len = *reinterpret_cast<const Uint16*>(buf);
      const Uint32 prefix = m_string_results[i].prefix_bytes;
      const Uint32 byte_size = prefix + payload_len;
      *reinterpret_cast<Uint32*>(p) = byte_size;
      p += sizeof(Uint32);
      memcpy(p, buf + 4, byte_size);
      p += byte_size;
      const Uint32 pad = ((byte_size + 3) & ~3U) - byte_size;
      if (pad > 0) {
        memset(p, 0, pad);
        p += pad;
      }
    }
  }
  return static_cast<Uint32>(p - dst);
}

// Phase I.6 (F.2-K.4c): per-(group, slot) MIN/MAX string update.
// See header for layout and contract.
Int32 AggInterpreterBase::minMaxString(Uint32 reg_index, Uint32 agg_index,
                                       AggResItem* agg_res_ptr,
                                       bool is_max) {
  const Register& src_reg = m_registers[reg_index];
  if (src_reg.is_null) {
    return 0;
  }
  // Lazy-allocate the slot metadata array on the first string
  // MIN/MAX touch — non-string queries pay zero memory cost.
  if (m_string_results == nullptr) {
    Uint32 nbytes = m_n_agg_results * sizeof(StringResult);
    m_string_results = static_cast<StringResult*>(
        lc_ndbd_pool_malloc(nbytes, RG_QUERY_MEMORY,
                            m_current_thread_id, true));
    if (m_string_results == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
  }
  const StringResult& src = m_register_string_data[reg_index];
  /* agg_res_ptr is the current leaf's slice of the row and agg_index is
   * leaf-local, but m_string_results is indexed like the combined row
   * (setup metadata, stringPayloadSize, encodeStringPayload, merges):
   * on a later leaf the leaf-local index named another leaf's slot,
   * whose charset and length prefix then decided the compare. */
  StringResult& slot = m_string_results[m_acc_offset + agg_index];
  if (slot.declared_size == 0) {
    slot.charset = src.charset;
    slot.prefix_bytes = src.prefix_bytes;
    slot.declared_size = src.declared_size;
  }
  /* The slot compares and stores its values as the string type it was
   * described with: the first value, or the setup metadata.  A value of
   * another string type (the arm of a CASE, a register loaded as another
   * type than the metadata gives) was compared with the slot's length
   * prefix, and cmpVarchar or cmpLongvarchar failed its require, which
   * stopped any data node.  NdbAggregator::RepeatAgg refuses CASE arms
   * of different string types. */
  if (unlikely(slot.prefix_bytes != src.prefix_bytes)) {
    g_eventLogger->debug("AggInterpreterBase::minMaxString "
                         "ZAGG_WRONG_OPERATION: a value with a %u-byte "
                         "length prefix for slot %u of a %u-byte one",
                         Uint32(src.prefix_bytes), m_acc_offset + agg_index,
                         Uint32(slot.prefix_bytes));
    return ZAGG_WRONG_OPERATION;
  }
  AggResItem& dst = agg_res_ptr[agg_index];
  const Uint32 needed_payload = src.prefix_bytes + src.length;
  Uint32 alloc_size = (4 + needed_payload + 15) & ~15U;
  if (alloc_size < 16) alloc_size = 16;

  if (dst.value.val_ptr == nullptr) {
    char* buf = static_cast<char*>(
        lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY,
                            m_current_thread_id, false));
    if (buf == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
    Uint16* hdr = reinterpret_cast<Uint16*>(buf);
    hdr[0] = src.length;
    hdr[1] = static_cast<Uint16>(alloc_size - 4);
    if (needed_payload > 0) {
      memcpy(buf + 4, src.ptr, needed_payload);
    }
    dst.type = src_reg.type;
    dst.value.val_ptr = buf;
    dst.is_unsigned = false;
    dst.is_null = false;
    return 0;
  }

  char* old_buf = static_cast<char*>(dst.value.val_ptr);
  const Uint16* old_hdr = reinterpret_cast<const Uint16*>(old_buf);
  const Uint16 old_payload_len = old_hdr[0];
  const Uint16 old_capacity = old_hdr[1];
  const unsigned n_new = src.prefix_bytes + src.length;
  const unsigned n_old = slot.prefix_bytes + old_payload_len;
  const void* v_new = src.ptr;
  const void* v_old = old_buf + 4;
  const Uint32 type_id =
      (slot.prefix_bytes == 0) ? NDB_TYPE_CHAR :
      (slot.prefix_bytes == 1) ? NDB_TYPE_VARCHAR : NDB_TYPE_LONGVARCHAR;
  /* A CASE's arms can be CHAR columns of different sizes */
  NdbSqlUtil::Cmp* const cmp_fn = NdbSqlUtil::getStringResultCmp(type_id);
  if (unlikely(slot.charset == nullptr)) {
    /* The collation compare dereferences the charset.  A string column
     * always has one; a slot without it was described from a value that
     * came without it (a CTE row built from a slot first described by a
     * redistributed value, or API metadata with no charset).  Fail the
     * query rather than the node. */
    return ZAGG_OTHER_ERROR;
  }
  int cmp = (*cmp_fn)(slot.charset, v_new, n_new, v_old, n_old);
  const bool replace = is_max ? (cmp > 0) : (cmp < 0);
  if (!replace) return 0;

  if (needed_payload <= old_capacity) {
    Uint16* h = reinterpret_cast<Uint16*>(old_buf);
    h[0] = src.length;
    if (needed_payload > 0) {
      memcpy(old_buf + 4, src.ptr, needed_payload);
    }
  } else {
    // Allocate-then-free order keeps the existing winner intact on OOM.
    char* new_buf = static_cast<char*>(
        lc_ndbd_pool_malloc(alloc_size, RG_QUERY_MEMORY,
                            m_current_thread_id, false));
    if (new_buf == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
    Uint16* h = reinterpret_cast<Uint16*>(new_buf);
    h[0] = src.length;
    h[1] = static_cast<Uint16>(alloc_size - 4);
    if (needed_payload > 0) {
      memcpy(new_buf + 4, src.ptr, needed_payload);
    }
    dst.value.val_ptr = new_buf;
    lc_ndbd_pool_free(old_buf);
  }
  return 0;
}

Int32 AggInterpreterBase::jitMinMaxStringCol(
    Dbtup* block_tup, Dbtup::KeyReqStruct* req_struct,
    Uint32 col_id, Uint32 agg_index, bool is_max,
    AggResItem* agg_res_ptr) {
  /* Scratch register for the capture — see the header comment. */
  constexpr Uint32 kScratchReg = kRegTotal - 1;

  if (unlikely(col_id >= req_struct->tablePtrP->m_no_of_attributes)) {
    return ZAGG_OTHER_ERROR;
  }
  m_attr_read_pos = 0;
  int ret = block_tup->readSingleAttributeForJit(
      req_struct, col_id, m_attr_read_buf, g_attr_read_buf_len_);
  if (ret < 0) {
    return -ret;
  }
  AttributeHeader* header =
      reinterpret_cast<AttributeHeader*>(&m_attr_read_buf[0]);
  const Uint32* attrDescriptor =
      req_struct->tablePtrP->tabDescriptor + (col_id * ZAD_SIZE);
  const DataType type = AttributeDescriptor::getType(attrDescriptor[0]);
  if (type != NDB_TYPE_CHAR && type != NDB_TYPE_VARCHAR &&
      type != NDB_TYPE_LONGVARCHAR) {
    /* Schema drift — the bridge admitted by the wire's declared type. */
    return ZAGG_COL_TYPE_UNSUPPORTED;
  }
  Uint32 exec_pos_dummy = 0;
  Int32 lret = loadColumnTypedFromBuf(
      type, /*is_unsigned=*/false, kScratchReg, header, attrDescriptor,
      /*linked_cte_attr=*/false, /*linked_word0=*/0, /*linked_word1=*/0,
      req_struct, exec_pos_dummy, "JitMinMaxStr");
  if (lret != 0) {
    return lret;
  }
  return minMaxString(kScratchReg, agg_index, agg_res_ptr, is_max);
}

/*
 * Step 1.4 — shared opcode handler.
 *
 * Covers the 28 opcode arms that were byte-identical between the two
 * subclasses' ProcessRec dispatches.  See AggInterpreterBase.hpp for
 * the parameter contract and the list of opcodes handled.  The two
 * divergent opcodes (kOpLoadCol, kOpEmbeddedInterp) are still handled
 * in each subclass's own switch.
 */
Int32 AggInterpreterBase::unloadedRegisterError(Uint8 op,
                                                Uint32 exec_pos) const {
  g_eventLogger->debug("AggInterpreterBase::executeStandardOpcode "
                       "ZAGG_WRONG_OPERATION: opcode %u at %u reads a "
                       "register this row did not load (loaded 0x%x)",
                       op, exec_pos - 1, m_loaded_regs);
  return ZAGG_WRONG_OPERATION;
}

Int32 AggInterpreterBase::executeStandardOpcode(
    Uint8 op, Uint32 value, Uint32& exec_pos,
    AggResItem* agg_res_ptr, bool debug_print,
    bool* handled) {
  *handled = true;
  Uint32 reg_index;
  Uint32 reg_index2;
  Uint32 agg_index;
  Uint32 type;
  int ret;

  /* K-1: an instruction reads only registers this row loaded
   * (m_loaded_regs).  The skip after an embedded program is computed per
   * row, so checkProgram cannot see a row that skips a load; the read
   * would take an undefined register (an assert in a debug build) or a
   * value of an earlier row.  Two-register instructions read the
   * register in bits 8-11 and, except kOpMov, the one in bits 12-15,
   * and write the latter; the aggregates read the one in bits 16-19. */
  if ((op >= kOpPlus && op <= kOpMod) ||
      (op >= kOpPlusBigint && op <= kOpDivIntBigint) || op == kOpMov) {
    const Uint32 dst = (value >> 12) & 0x0F;
    Uint32 reads = 1U << ((value >> 8) & 0x0F);
    if (op != kOpMov) {
      reads |= 1U << dst;
    }
    if (unlikely((reads & ~m_loaded_regs) != 0)) {
      return unloadedRegisterError(op, exec_pos);
    }
    m_loaded_regs |= 1U << dst;
  } else if (aggIsSlotOp(op) || op == kOpAvg) {
    if (unlikely(((m_loaded_regs >> ((value >> 16) & 0x0F)) & 1) == 0)) {
      return unloadedRegisterError(op, exec_pos);
    }
  } else if (op == kOpLoadConst || op == kOpSetRegNull) {
    m_loaded_regs |= 1U << ((value >> 16) & 0x0F);
  }

  switch (op) {
    case kOpPlus:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegPlusReg(m_registers[reg_index], m_registers[reg_index2],
                       &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[PLUS], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMinus:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMinusReg(m_registers[reg_index], m_registers[reg_index2],
                        &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MINUS], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMul:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMulReg(m_registers[reg_index], m_registers[reg_index2],
                      &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MUL], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpDiv:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegDivReg(m_registers[reg_index], m_registers[reg_index2],
                      &m_registers[reg_index], false);
      if (ret < 0) {
        DEB_AGG(("Overflow[DIV], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpDivInt:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegDivReg(m_registers[reg_index], m_registers[reg_index2],
                      &m_registers[reg_index], true);
      if (ret < 0) {
        DEB_AGG(("Overflow[DIVINT], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMod:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegModReg(m_registers[reg_index], m_registers[reg_index2],
                      &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MOD], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    // Type-specific Plus operations
    case kOpPlusBigint:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegPlusBigint(m_registers[reg_index], m_registers[reg_index2],
                          &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[PlusBigint], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpPlusDouble:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegPlusDouble(m_registers[reg_index], m_registers[reg_index2],
                          &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[PlusDouble], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    // Type-specific Minus operations
    case kOpMinusBigint:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMinusBigint(m_registers[reg_index], m_registers[reg_index2],
                           &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MinusBigint], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMinusDouble:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMinusDouble(m_registers[reg_index], m_registers[reg_index2],
                           &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MinusDouble], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    // Type-specific Multiply operations
    case kOpMulBigint:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMulBigint(m_registers[reg_index], m_registers[reg_index2],
                         &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MulBigint], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMulDouble:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegMulDouble(m_registers[reg_index], m_registers[reg_index2],
                         &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[MulDouble], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    // Type-specific Division operations
    case kOpDivDouble:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegDivDouble(m_registers[reg_index], m_registers[reg_index2],
                         &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[DivDouble], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpDivIntBigint:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      ret = RegDivIntBigint(m_registers[reg_index], m_registers[reg_index2],
                            &m_registers[reg_index]);
      if (ret < 0) {
        DEB_AGG(("Overflow[DivIntBigint], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpLoadConst:
      type = (value & 0x03E00000) >> 21;
      reg_index = (value & 0x000F0000) >> 16;
      assert(type == NDB_TYPE_BIGINT || type == NDB_TYPE_BIGUNSIGNED ||
             type == NDB_TYPE_DOUBLE);
      ResetRegister(&m_registers[reg_index]);
      m_registers[reg_index].type = AlignedType(type, 0);
      m_registers[reg_index].is_unsigned = IsUnsigned(type);
      m_registers[reg_index].is_null = false;
      if (unlikely(exec_pos + 2 > m_prog_len)) {
        g_eventLogger->debug("AggInterpreterBase::executeStandardOpcode "
            "ZAGG_OTHER_ERROR: kOpLoadConst overflow exec_pos=%u "
            "prog_len=%u", exec_pos, m_prog_len);
        return ZAGG_OTHER_ERROR;
      }
      switch (type) {
        case NDB_TYPE_BIGINT:
          m_registers[reg_index].value.val_int64 =
              sint8korr(reinterpret_cast<char*>(&m_prog[exec_pos]));
          PA_INTERP_TRACE(m_frag_id,
                          "LoadConst[%u] NDB_TYPE_BIGINT %lld",
                          reg_index, m_registers[reg_index].value.val_int64);
          break;
        case NDB_TYPE_BIGUNSIGNED:
          m_registers[reg_index].value.val_uint64 =
              uint8korr(reinterpret_cast<char*>(&m_prog[exec_pos]));
          PA_INTERP_TRACE(m_frag_id,
                          "LoadConst[%u] NDB_TYPE_BIGUNSIGNED %llu",
                          reg_index, m_registers[reg_index].value.val_uint64);
          break;
        case NDB_TYPE_DOUBLE:
          m_registers[reg_index].value.val_double =
              doubleget(reinterpret_cast<unsigned char*>(&m_prog[exec_pos]));
          PA_INTERP_TRACE(m_frag_id,
                          "LoadConst[%u] NDB_TYPE_DOUBLE %lf",
                          reg_index, m_registers[reg_index].value.val_double);
          break;
        default:
          return ZAGG_LOAD_CONST_WRONG_TYPE;
      }
      exec_pos += 2;
      return 0;

    case kOpMov:
      reg_index = (value >> 12) & 0x0F;
      reg_index2 = (value >> 8) & 0x0F;
      m_registers[reg_index] = m_registers[reg_index2];
      /* A string register's value is its capture: a kOpMax / kOpMin of
       * the copy read the capture of an earlier load of reg_index, whose
       * bytes the buffer no longer holds (a length prefix that no longer
       * fits failed cmpVarchar's require). */
      m_register_string_data[reg_index] = m_register_string_data[reg_index2];
      PA_INTERP_TRACE(m_frag_id,
                      "Move [%u]->[%u]",
                      reg_index2, reg_index);
      return 0;

    case kOpSetRegNull:
      reg_index = (value & 0x000F0000) >> 16;
      if (m_registers[reg_index].type == NDB_TYPE_UNDEFINED) {
        m_registers[reg_index].type = NDB_TYPE_BIGINT;
        m_registers[reg_index].is_unsigned = false;
      }
      /* A NULL register holds 0, as a NULL load and a NULL result of
       * arithmetic leave it (SetRegisterNull).  The value the register
       * had before went into a group's slot with the NULL, when the
       * group's first row was NULL: Sum then asserted that a NULL slot
       * holds 0 on the next row, and a release build added the old
       * value to the sum. */
      m_registers[reg_index].value.val_int64 = 0;
      m_registers[reg_index].is_null = true;
      PA_INTERP_TRACE(m_frag_id, "SetRegNull[%u]", reg_index);
      return 0;

    case kOpSum:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      ret = Sum(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      if (ret < 0) {
        DEB_AGG(("Overflow[SUM], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpMax:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      if (m_registers[reg_index].type == NDB_TYPE_CHAR ||
          m_registers[reg_index].type == NDB_TYPE_VARCHAR ||
          m_registers[reg_index].type == NDB_TYPE_LONGVARCHAR) {
        /* minMaxString returns 0 on success or ZAGG_ALLOC_MEM_FAILED;
         * propagate as-is. */
        return minMaxString(reg_index, agg_index, agg_res_ptr, /*is_max=*/true);
      }
      /* Max returns 1 on "first row" / null short-circuit, 0 on a
       * normal update, never an error code.  Original dispatch
       * discarded the return value via `ret = ...; break;` — keep that
       * behavior here so a positive return doesn't surface as an
       * agg-interp failure. */
      Max(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpMin:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      if (m_registers[reg_index].type == NDB_TYPE_CHAR ||
          m_registers[reg_index].type == NDB_TYPE_VARCHAR ||
          m_registers[reg_index].type == NDB_TYPE_LONGVARCHAR) {
        return minMaxString(reg_index, agg_index, agg_res_ptr, /*is_max=*/false);
      }
      /* See kOpMax: Min's positive return is the null/first-row
       * short-circuit, not an error. */
      Min(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpCount:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      Count(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpAvg: {
      /* AVG(x) = Sum into the visible dst slot + Count into the hidden
       * companion slot assigned by JoinAggInterpreter::Init
       * (cte_avg_plan.md).  The owner divides at checkCteReady after
       * the redistribute completes.  AggInterpreter never builds the
       * hidden map, so kOpAvg fails cleanly there. */
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      if (m_avg_hidden_map == nullptr ||
          agg_index >= m_n_visible_results ||
          m_avg_hidden_map[agg_index] == AVG_NO_HIDDEN) {
        DEB_AGG(("kOpAvg without hidden-slot mapping"));
        return ZAGG_OTHER_ERROR;
      }
      ret = Sum(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      if (ret < 0) {
        DEB_AGG(("Overflow[AVG-SUM], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      Count(m_registers[reg_index],
            &agg_res_ptr[m_avg_hidden_map[agg_index]], debug_print);
      return 0;
    }

    case kOpOrderBy:
    case kOpLimit:
    case kOpDropZeroCount:
      /* Declarative ORDER BY / LIMIT trailer (cte_orderby_limit_plan.md)
       * and empty-group trailer (D-4) — no per-row work;
       * JoinAggInterpreter::Init parsed them. */
      return 0;

    case kOpGroupKeySubstr:
    case kOpGroupKeyExtract:
      /* Declarative: initSharedAfterAlloc parsed it, and the group key
       * of this row was built with it before the program ran. */
      return 0;

    // Type-specific Sum operations
    case kOpSumBigint:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      ret = SumBigint(m_registers[reg_index], &agg_res_ptr[agg_index],
                      debug_print);
      if (ret < 0) {
        DEB_AGG(("Overflow[SumBigint], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    case kOpSumDouble:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      ret = SumDouble(m_registers[reg_index], &agg_res_ptr[agg_index],
                      debug_print);
      if (ret < 0) {
        DEB_AGG(("Overflow[SumDouble], value is out of range"));
        return ZAGG_MATH_OVERFLOW;
      }
      return 0;

    // Type-specific Max operations
    case kOpMaxBigint:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      MaxBigint(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpMaxDouble:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      MaxDouble(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    // Type-specific Min operations
    case kOpMinBigint:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      MinBigint(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpMinDouble:
      reg_index = (value & 0x000F0000) >> 16;
      agg_index = (value & 0x0000FFFF);
      MinDouble(m_registers[reg_index], &agg_res_ptr[agg_index], debug_print);
      return 0;

    case kOpSkip: {
      Uint32 skip_count = value & 0xFFFF;
      exec_pos += skip_count;
      return 0;
    }

    default:
      *handled = false;
      return 0;
  }
}

/*
 * Step 2a — chunk allocator (lifted from JoinAggInterpreter).
 *
 * Per-group records live in MEM_CHUNK_SIZE (32 KB) pages allocated from
 * RG_QUERY_MEMORY.  Each page has a `MemChunk` header at offset 0 with
 * a singly-linked list of live groups carved from `data`; the doubly-
 * linked chunk list `m_chunks` / `m_chunks_tail` lets `freeGroupData`
 * unlink the page in O(1) once `live_groups` hits zero.
 *
 * No behavior change: both subclasses end up invoking this code via
 * inherited name lookup.  In Step 2a only JoinAggInterpreter actually
 * uses these methods; AggInterpreter still runs on its `std::map` +
 * inline `m_mem_buf` allocator until Step 2b switches it over.
 */
void AggInterpreterBase::initChunkAllocator(Uint32 thread_id,
                                             Uint32 budget_pages,
                                             Uint32 available_pages) {
  m_thread_id = thread_id;
  m_memory_budget = budget_pages * MEM_CHUNK_SIZE;
  m_budget_increment = m_memory_budget;
  m_total_available = available_pages * MEM_CHUNK_SIZE;
  m_chunks = nullptr;
  m_chunks_tail = nullptr;
  m_current_chunk = nullptr;
  m_total_chunk_bytes = 0;
}

bool AggInterpreterBase::bookMoreMemory() {
  Uint32 new_budget = m_memory_budget + m_budget_increment;
  if (new_budget > m_total_available) {
    return false;
  }
  m_memory_budget = new_budget;
  return true;
}

MemChunk* AggInterpreterBase::allocNewChunk() {
  if (m_total_chunk_bytes + MEM_CHUNK_SIZE > m_memory_budget) {
    if (!bookMoreMemory()) {
      return nullptr;
    }
  }
  void* page = lc_ndbd_pool_malloc(MEM_CHUNK_SIZE, RG_QUERY_MEMORY,
                                   m_thread_id, false);
  if (page == nullptr) {
    return nullptr;
  }
  MemChunk* chunk = static_cast<MemChunk*>(page);
  chunk->data = static_cast<char*>(page) + sizeof(MemChunk);
  chunk->capacity = MEM_CHUNK_SIZE - sizeof(MemChunk);
  chunk->used = 0;
  chunk->live_groups = 0;
  chunk->group_list = nullptr;
  chunk->owner = this;
  chunk->next = m_chunks;
  chunk->prev = nullptr;
  if (m_chunks != nullptr) {
    m_chunks->prev = chunk;
  } else {
    m_chunks_tail = chunk;
  }
  m_chunks = chunk;
  m_total_chunk_bytes += MEM_CHUNK_SIZE;
  return chunk;
}

char* AggInterpreterBase::allocGroupData(Uint32 len, Uint32 key_len,
                                         Uint32* error_code) {
  Uint32 total = ((GROUP_LINK_OVERHEAD + len) + 7) & ~7u;
  /* A chunk's capacity, as allocNewChunk sets it.  Checked before any
   * chunk is allocated: a larger group fits no chunk, and booking or
   * allocating one for it would only waste query memory. */
  static constexpr Uint32 chunk_capacity = MEM_CHUNK_SIZE - sizeof(MemChunk);
  if (unlikely(total > chunk_capacity)) {
    *error_code = ZAGG_GROUP_TOO_LARGE;
    return nullptr;
  }
  MemChunk* chunk = m_current_chunk;
  if (chunk == nullptr || chunk->used + total > chunk->capacity) {
    chunk = allocNewChunk();
    if (chunk == nullptr) {
      *error_code = ZAGG_ALLOC_MEM_FAILED;
      return nullptr;
    }
    m_current_chunk = chunk;
    if (unlikely(total > chunk->capacity)) {
      *error_code = ZAGG_GROUP_TOO_LARGE;
      return nullptr;
    }
  }
  Uint32 offset = chunk->used;
  char* raw = chunk->data + offset;
  chunk->used += total;
  chunk->live_groups++;

  *reinterpret_cast<char**>(raw) = chunk->group_list;
  *reinterpret_cast<char**>(raw + sizeof(char*)) = nullptr;
  *reinterpret_cast<Uint32*>(raw + 2 * sizeof(char*)) = key_len;
  *reinterpret_cast<Uint32*>(raw + 2 * sizeof(char*) + sizeof(Uint32)) = offset;
  chunk->group_list = raw;

  return raw + GROUP_LINK_OVERHEAD;
}

void AggInterpreterBase::freeGroupData(char* ptr) {
  char* raw = ptr - GROUP_LINK_OVERHEAD;
  Uint32 offset = *reinterpret_cast<Uint32*>(raw + 2 * sizeof(char*) + sizeof(Uint32));
  MemChunk* chunk = reinterpret_cast<MemChunk*>(raw - offset - sizeof(MemChunk));
  chunk->live_groups--;
  if (chunk->live_groups == 0) {
    /* Unlink from the owner's list: a group moved by mergeFrom is freed
     * through the target interpreter (teardown of slot 0 after an abort
     * in the middle of a batched merge) while its chunk is still on the
     * source's list; unlinking from this interpreter's list corrupted it
     * and left the source to free the chunk again. */
    AggInterpreterBase* const own = chunk->owner;
    if (chunk->prev != nullptr) {
      chunk->prev->next = chunk->next;
    } else {
      own->m_chunks = chunk->next;
    }
    if (chunk->next != nullptr) {
      chunk->next->prev = chunk->prev;
    } else {
      own->m_chunks_tail = chunk->prev;
    }
    if (own->m_current_chunk == chunk) {
      own->m_current_chunk = own->m_chunks;
    }
    own->m_total_chunk_bytes -= MEM_CHUNK_SIZE;
    lc_ndbd_pool_free(chunk);
  }
}

void AggInterpreterBase::freeAllChunks() {
  MemChunk* chunk = m_chunks;
  while (chunk != nullptr) {
    MemChunk* next = chunk->next;
    lc_ndbd_pool_free(chunk);
    chunk = next;
  }
  m_chunks = nullptr;
  m_chunks_tail = nullptr;
  m_current_chunk = nullptr;
  m_total_chunk_bytes = 0;
}

bool AggInterpreterBase::initGBColType(GBColTypeInfo& info,
                                       Uint32 typeId,
                                       Uint32 maxBytes,
                                       Uint32 csNumber) {
  info.typeId = typeId;
  info.maxBytes = maxBytes;
  info.cmpFn = NdbSqlUtil::getStringResultCmp(typeId);
  return NdbSqlUtil::get_compare_collation(typeId, csNumber, &info.cs);
}

/*
 * Step 2b — shared GROUP BY type-metadata initializer.
 *
 * Lifted from JoinAggInterpreter.  Resolves each GB column's type
 * info (typeId / maxBytes / charset / cmpFn) into m_gb_types[],
 * allocates m_xfrm_buf if any column has a charset (sized for the
 * widest strnxfrm_hash output), and publishes the metadata to
 * m_gb_map via setTypeMeta.
 *
 * linked_attr_data / linked_attr_len are the per-row linked-attr
 * buffer JoinAgg passes for join queries (kOpLoadCol-equivalent
 * linked-GB columns).  AggInterpreter (normal scan) passes
 * nullptr / 0 and requireMetadata=false, so local GROUP BY metadata
 * can still come from the scanned table descriptor.  JoinAgg passes
 * requireMetadata=true and must have setup-time metadata.
 */
Int32 AggInterpreterBase::initGBTypes(
    Dbtup* /*block_tup*/,
    Dbtup::KeyReqStruct* req_struct,
    const Uint32* linked_attr_data,
    Uint32 linked_attr_len,
    bool requireMetadata,
    EmulatedJamBuffer *jamBuf) {
  for (Uint32 i = 0; i < m_n_gb_cols; i++) {
    thrjamDebug(jamBuf);
    Uint32 attr_id = m_gb_cols[i] >> 16;
    thrjamDataDebug(jamBuf, attr_id);
    GBColTypeInfo &info = m_gb_types[i];

    if ((attr_id & 0x8000) != 0) {
      thrjam(jamBuf);
      if (unlikely(linked_attr_data == nullptr)) {
        g_eventLogger->debug(
            "initGBTypes: linked GB col %u (attr_id=0x%x) but "
            "linked_attr_data is NULL — API likely missing "
            "addLinkedProjection for the position", i, attr_id);
        return ZAGG_OTHER_ERROR;
      }
      Uint32 position = attr_id & 0x7FFF;
      const Uint32* ah = CteLinkedAttr::linkedEntryAH(
          linked_attr_data, linked_attr_len, position);
      if (unlikely(ah == nullptr)) {
        g_eventLogger->debug("initGBTypes: linked buffer too short or "
            "malformed for position %u (linked_len=%u)", position,
            linked_attr_len);
        return ZAGG_OTHER_ERROR;
      }
      Uint32 word0 = ah[-2];
      Uint32 word1 = ah[-1];

      if (CteLinkedAttr::isCteMarker(word0)) {
        thrjamDebug(jamBuf);
        /* The marker comes from DBLQH (a CTE row) or, copied by DBSPJ,
         * from the API (the virtual columns of a CTE_LOOKUP). */
        if (unlikely(!initGBColType(info,
                                    CteLinkedAttr::decodeTypeId(word0),
                                    CteLinkedAttr::decodeMaxBytes(word0),
                                    CteLinkedAttr::decodeCsNumber(word1)))) {
          g_eventLogger->debug("initGBTypes: linked GROUP BY column %u of "
              "type %u has a collation %u that does not fit it", i,
              CteLinkedAttr::decodeTypeId(word0),
              CteLinkedAttr::decodeCsNumber(word1));
          return ZAGG_OTHER_ERROR;
        }
      } else {
        thrjamDebug(jamBuf);
        Uint32 tableId = word0;
        Uint32 tableVersion = word1;
        Uint32 linkedAttrId = AttributeHeader(*ah).getAttributeId();
        if (unlikely(tableId == 0 || tableId == RNIL)) {
          g_eventLogger->debug("initGBTypes: linked GROUP BY column has "
              "untyped synthetic metadata prefix tableId=%u schemaVersion=%u",
              tableId, tableVersion);
          return ZAGG_OTHER_ERROR;
        }
        const ColumnMeta *meta =
            findColumnMeta(tableId, tableVersion, linkedAttrId);
        if (meta != nullptr) {
          thrjamDebug(jamBuf);
          if (unlikely(!initGBColType(info, meta->typeId, meta->maxBytes,
                                      meta->csNumber))) {
            g_eventLogger->debug("initGBTypes: linked GROUP BY column %u "
                "of type %u has a collation %u that does not fit it", i,
                meta->typeId, meta->csNumber);
            return ZAGG_OTHER_ERROR;
          }
          continue;
        }
        g_eventLogger->debug("initGBTypes: missing metadata for linked "
            "GROUP BY column tableId=%u schemaVersion=%u columnId=%u",
            tableId, tableVersion, linkedAttrId);
        return ZAGG_OTHER_ERROR;
      }
    } else {
      thrjam(jamBuf);
      if (requireMetadata) {
        g_eventLogger->debug("initGBTypes: missing metadata for local "
            "GROUP BY column attr_id=%u", attr_id);
        return ZAGG_OTHER_ERROR;
      }
      if (unlikely(req_struct == nullptr ||
                   req_struct->tablePtrP == nullptr)) {
        g_eventLogger->debug(
            "initGBTypes: local GROUP BY column attr_id=%u has no table "
            "metadata source", attr_id);
        return ZAGG_OTHER_ERROR;
      }
      /* attr_id is a field of the program: an id past the table read
       * the descriptor array out of bounds, and a charset position from
       * there indexed charsetArray. */
      if (unlikely(attr_id >= req_struct->tablePtrP->m_no_of_attributes)) {
        g_eventLogger->debug("initGBTypes: local GROUP BY column attr_id=%u "
            "past the table's %u columns", attr_id,
            Uint32(req_struct->tablePtrP->m_no_of_attributes));
        return ZATTRIBUTE_ID_ERROR;
      }
      const Uint32* attrDesc = req_struct->tablePtrP->tabDescriptor +
          attr_id * ZAD_SIZE;
      info.typeId = AttributeDescriptor::getType(attrDesc[0]);
      info.maxBytes = AttributeDescriptor::getSizeInBytes(attrDesc[0]);
      info.cs = nullptr;
      if (AttributeOffset::getCharsetFlag(attrDesc[1])) {
        thrjamDebug(jamBuf);
        Uint32 csPos = AttributeOffset::getCharsetPos(attrDesc[1]);
        info.cs = req_struct->tablePtrP->charsetArray[csPos];
      }
      /* The table's own type and collation, which fit each other */
      info.cmpFn = NdbSqlUtil::getStringResultCmp(info.typeId);
    }
  }
  return publishGBTypes(jamBuf);
}

Int32 AggInterpreterBase::initGBTypesFromMetadata(
    const Uint32* metadata,
    Uint32 metadataLen,
    EmulatedJamBuffer *jamBuf) {
  if (metadata == nullptr || metadataLen == 0) {
    return 0;
  }
  if (unlikely(metadataLen < 3 ||
               metadata[0] != JOIN_AGG_META_MARKER ||
               metadata[1] != JOIN_AGG_META_VERSION)) {
    return ZAGG_OTHER_ERROR;
  }

  const Uint32 entryCount = metadata[2];
  if (unlikely(entryCount == 0 ||
               entryCount > (metadataLen - 3) / JOIN_AGG_META_ENTRY_WORDS ||
               metadataLen != 3 + entryCount * JOIN_AGG_META_ENTRY_WORDS)) {
    return ZAGG_OTHER_ERROR;
  }

  bool found[MAX_AGG_N_GROUPBY_COLS];
  memset(found, 0, sizeof(found));
  Uint32 foundCount = 0;
  bool haveGroupByMetadata = false;
  const Uint32* entry = metadata + 3;
  for (Uint32 e = 0; e < entryCount; e++) {
    const Uint32 sourceKind = entry[0];
    const Uint32 tableId = entry[4];
    const Uint32 tableVersion = entry[5];
    const Uint32 columnId = entry[6];
    const Uint32 slotIndex = entry[3];
    const Uint32 typeId = entry[7];
    const Uint32 maxBytes = entry[8];
    const Uint32 csNumber = entry[9];
    const Uint32 flags = entry[11];
    const Uint32 knownFlags = JOIN_AGG_META_FLAG_UNSIGNED |
                              JOIN_AGG_META_FLAG_NULLABLE |
                              JOIN_AGG_META_FLAG_GROUP_BY |
                              JOIN_AGG_META_FLAG_LOAD_COLUMN;
    const bool isGroupBy =
        (flags & JOIN_AGG_META_FLAG_GROUP_BY) != 0;
    const bool isLoadColumn =
        (flags & JOIN_AGG_META_FLAG_LOAD_COLUMN) != 0;

    if (unlikely(sourceKind != JOIN_AGG_META_SOURCE_LOCAL_COLUMN &&
                 sourceKind != JOIN_AGG_META_SOURCE_LINKED_COLUMN &&
                 sourceKind != JOIN_AGG_META_SOURCE_CTE_COLUMN)) {
      return ZAGG_OTHER_ERROR;
    }
    if (unlikely((flags & ~knownFlags) != 0 ||
                 isGroupBy == isLoadColumn)) {
      return ZAGG_OTHER_ERROR;
    }
    Int32 ret = initColumnMetaFromMetadata(tableId, tableVersion, columnId,
                                           typeId, maxBytes, csNumber,
                                           entryCount);
    if (unlikely(ret != 0)) {
      return ret;
    }

    if (isGroupBy) {
      haveGroupByMetadata = true;
      if (m_gb_types_inited) {
        entry += JOIN_AGG_META_ENTRY_WORDS;
        continue;
      }
      if (unlikely(m_gb_map == nullptr ||
                   slotIndex >= m_n_gb_cols ||
                   slotIndex >= MAX_AGG_N_GROUPBY_COLS ||
                   found[slotIndex])) {
        return ZAGG_OTHER_ERROR;
      }

      /* Refused here, at JOIN_AGG_SETUP_REQ, before any row */
      if (unlikely(!initGBColType(m_gb_types[slotIndex], typeId, maxBytes,
                                  csNumber))) {
        g_eventLogger->debug("initGBTypesFromMetadata: GROUP BY column "
            "%u of type %u has a collation %u that does not fit it",
            slotIndex, typeId, csNumber);
        return ZAGG_OTHER_ERROR;
      }
      found[slotIndex] = true;
      foundCount++;
    }
    if (isLoadColumn) {
      ret = initLoadColumnMetaFromMetadata(entry[2], typeId, maxBytes,
                                           csNumber, entryCount);
      if (unlikely(ret != 0)) {
        return ret;
      }
      if (slotIndex != RNIL) {
        ret = initStringAggSlotFromMetadata(slotIndex, typeId, maxBytes,
                                            csNumber);
        if (unlikely(ret != 0)) {
          return ret;
        }
      }
    }
    entry += JOIN_AGG_META_ENTRY_WORDS;
  }

  if (m_gb_types_inited || !haveGroupByMetadata) {
    return 0;
  }
  if (unlikely(foundCount != m_n_gb_cols)) {
    return ZAGG_OTHER_ERROR;
  }

  return publishGBTypes(jamBuf);
}

Int32 AggInterpreterBase::publishGBTypes(EmulatedJamBuffer *jamBuf) {
  if (m_gb_types_inited || m_n_gb_cols == 0) {
    return 0;
  }
  if (unlikely(m_gb_map == nullptr)) {
    return ZAGG_OTHER_ERROR;
  }

  Uint32 max_xfrm_len = 0;
  for (Uint32 i = 0; i < m_n_gb_cols; i++) {
    thrjamDebug(jamBuf);
    if (m_gb_types[i].substrPos != 0) {
      thrjam(jamBuf);
      /* kOpGroupKeySubstr: the key is a SUBSTRING of the column that the
       * caller described.  The hash table, DBSPJ and DBLQH see the type
       * of the key; applyGBKeySubstr keeps the column's. */
      GBColTypeInfo &info = m_gb_types[i];
      NdbSqlUtil::SubstrType key_type;
      if (unlikely(!NdbSqlUtil::substr_result_type(info.typeId,
                                                   info.maxBytes, info.cs,
                                                   info.substrLen,
                                                   &key_type))) {
        g_eventLogger->debug("publishGBTypes: SUBSTRING of GROUP BY "
            "column %u of type %u, which is not a string with a collation",
            i, info.typeId);
        return ZAGG_OTHER_ERROR;
      }
      info.srcTypeId = info.typeId;
      info.typeId = key_type.typeId;
      info.maxBytes = key_type.lb + key_type.maxPayload;
      info.cmpFn = NdbSqlUtil::getStringResultCmp(key_type.typeId);
    } else if (m_gb_types[i].extractUnit != AGG_GB_EXTRACT_NONE) {
      thrjam(jamBuf);
      /* kOpGroupKeyExtract: the key is the year of the DATE that the
       * caller described, an UNSIGNED.  As for a SUBSTRING, the hash
       * table, DBSPJ and DBLQH see the type of the key, and
       * applyGBKeyExtract keeps the column's. */
      GBColTypeInfo &info = m_gb_types[i];
      if (unlikely(info.typeId != NDB_TYPE_DATE ||
                   info.extractUnit != AGG_GB_EXTRACT_YEAR)) {
        g_eventLogger->debug("publishGBTypes: EXTRACT unit %u of GROUP BY "
            "column %u of type %u, which is not the YEAR of a DATE",
            info.extractUnit, i, info.typeId);
        return ZAGG_OTHER_ERROR;
      }
      info.srcTypeId = info.typeId;
      info.typeId = NDB_TYPE_UNSIGNED;
      info.cs = nullptr;
      info.maxBytes = sizeof(Uint32);
      info.cmpFn = NdbSqlUtil::getStringResultCmp(NDB_TYPE_UNSIGNED);
    }
    /* A GROUP BY column needs a compare function: the group hash table
     * compares a column with a collation with it (findInBucket, DBLQH's
     * single-row CTE probe), and the ORDER BY top-N of a CTE every
     * GROUP BY column (compareGroupsByOrderSpec).  BLOB, TEXT, the
     * undefined type and an unknown type id have none.  The API refuses
     * a BLOB or TEXT group key (NdbAggregator::GroupBy), but the type of
     * a linked column comes from a request (a CTE marker, the setup
     * metadata), and a single-table aggregation program can name any
     * column of its table.  A TEXT column of the table has a collation:
     * its keys matched no group, so each row became a group of its own,
     * and hashing them asserted a string type for a NO PAD collation.
     * In the ORDER BY such a column failed every row (checkGroupKey).
     * Refused here, before any group, so that no published GROUP BY type
     * has a nullptr cmpFn. */
    if (unlikely(m_gb_types[i].cmpFn == nullptr)) {
      g_eventLogger->debug("publishGBTypes: GROUP BY column %u of type %u "
          "has no compare function", i, m_gb_types[i].typeId);
      return ZAGG_OTHER_ERROR;
    }
    if (m_gb_types[i].cs != nullptr) {
      Uint32 lb = 0;
      if (m_gb_types[i].typeId == NDB_TYPE_VARCHAR) lb = 1;
      else if (m_gb_types[i].typeId == NDB_TYPE_LONGVARCHAR) lb = 2;
      if (unlikely(m_gb_types[i].maxBytes < lb)) {
        return ZAGG_OTHER_ERROR;
      }
      Uint32 defLen = m_gb_types[i].maxBytes - lb;
      Uint32 xfrm_len = NdbSqlUtil::strnxfrm_hash_len(m_gb_types[i].cs,
                                                       defLen);
      if (xfrm_len > max_xfrm_len) max_xfrm_len = xfrm_len;
    }
  }
  /* D26: the group-key hash (AggHashTable::hashKeyFull) no longer uses a
   * scratch buffer owned by this thread-shared interpreter.  Every hash call
   * instead passes a per-LDM-thread buffer (Dbtup::getAggXfrmBuf,
   * AGG_XFRM_BUF_BYTE_SIZE), eliminating the cross-thread race.  That fixed
   * per-thread buffer must hold the widest single-column strnxfrm output;
   * reject a (pathological) GROUP BY key that would overflow it rather than
   * silently truncating the hash and corrupting bucket placement.  No buffer
   * is allocated here anymore. */
  if (unlikely(max_xfrm_len > Dbtup::AGG_XFRM_BUF_BYTE_SIZE)) {
    return ZAGG_OTHER_ERROR;
  }

  m_gb_types_inited = true;
  m_gb_map->setTypeMeta(m_gb_types, m_n_gb_cols);
  return 0;
}

Int32 AggInterpreterBase::applyGBKeySubstr(Uint32 gb_index, Uint32 col_pos) {
  const GBColTypeInfo &info = m_gb_types[gb_index];
  Uint32 *const header = m_attr_read_buf + col_pos;
  const AttributeHeader ah(*header);
  if (ah.isNULL()) {
    return 0;
  }
  /* The type of the key, as publishGBTypes set it.  The key is written
   * over the value: it takes no more than the type of the key allows,
   * and no more than is left of the buffer (whole words, so the padding
   * below fits too). */
  const Uint32 lb = (info.typeId == NDB_TYPE_LONGVARCHAR) ? 2 : 1;
  const Uint32 room =
      (g_attr_read_buf_len_ - (col_pos + 1)) * sizeof(Uint32);
  char *const value = reinterpret_cast<char*>(header + 1);
  const int key_bytes = NdbSqlUtil::substr_slice(
      info.srcTypeId, info.cs, value, ah.getByteSize(), info.substrPos,
      info.substrLen, lb, value,
      info.maxBytes < room ? info.maxBytes : room);
  if (unlikely(key_bytes < 0)) {
    g_eventLogger->debug("applyGBKeySubstr: GROUP BY column %u holds a "
        "value of %u bytes that is not one of type %u, or its SUBSTRING "
        "does not fit the key buffer (pos=%u)", gb_index,
        ah.getByteSize(), info.srcTypeId, col_pos);
    return ZAGG_OTHER_ERROR;
  }
  /* The empty string has its length prefix, so it is not a NULL */
  const Uint32 byte_size = Uint32(key_bytes);
  const Uint32 padded = (byte_size + 3) & ~Uint32(3);
  memset(value + byte_size, 0, padded - byte_size);
  AttributeHeader::init(header, ah.getAttributeId(), byte_size);
  m_attr_read_pos = col_pos + 1 + (padded >> 2);
  return 0;
}

Int32 AggInterpreterBase::applyGBKeyExtract(Uint32 gb_index, Uint32 col_pos) {
  Uint32 *const header = m_attr_read_buf + col_pos;
  const AttributeHeader ah(*header);
  if (ah.isNULL()) {
    return 0;
  }
  /* A DATE is three bytes in one word, and the key is that one word:
   * nothing after the value moves.  A linked value came in a request,
   * so its size is checked for every row. */
  if (unlikely(ah.getByteSize() != 3 || m_attr_read_pos != col_pos + 2)) {
    g_eventLogger->debug("applyGBKeyExtract: GROUP BY column %u holds a "
        "value of %u bytes, which is not a DATE (pos=%u end=%u)",
        gb_index, ah.getByteSize(), col_pos, m_attr_read_pos);
    return ZAGG_OTHER_ERROR;
  }
  const Uint32 year =
      aggDateYear(reinterpret_cast<const unsigned char*>(header + 1));
  header[1] = year;
  AttributeHeader::init(header, ah.getAttributeId(), sizeof(Uint32));
  return 0;
}

Int32 AggInterpreterBase::initStringAggSlotFromMetadata(
    Uint32 aggIndex,
    Uint32 typeId,
    Uint32 maxBytes,
    Uint32 csNumber) {
  if (typeId != NDB_TYPE_CHAR &&
      typeId != NDB_TYPE_VARCHAR &&
      typeId != NDB_TYPE_LONGVARCHAR) {
    return 0;
  }
  if (unlikely(aggIndex >= m_n_agg_results ||
               aggIndex >= MAX_AGG_N_RESULTS)) {
    return ZAGG_OTHER_ERROR;
  }

  const Uint32 prefix =
      typeId == NDB_TYPE_CHAR ? 0 :
      typeId == NDB_TYPE_VARCHAR ? 1 : 2;
  if (unlikely(maxBytes < prefix || maxBytes > UINT16_MAX)) {
    return ZAGG_OTHER_ERROR;
  }

  const CHARSET_INFO *cs = nullptr;
  if (csNumber != 0) {
    cs = NdbSqlUtil::get_collation(csNumber);
    if (unlikely(cs == nullptr)) {
      return ZAGG_OTHER_ERROR;
    }
  }

  if (m_string_results == nullptr) {
    Uint32 nbytes = m_n_agg_results * sizeof(StringResult);
    m_string_results = static_cast<StringResult*>(
        lc_ndbd_pool_malloc(nbytes, RG_QUERY_MEMORY, m_thread_id, true));
    if (m_string_results == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
  }

  StringResult &slot = m_string_results[aggIndex];
  if (unlikely(slot.ptr != nullptr)) {
    return ZAGG_OTHER_ERROR;
  }
  slot.length = 0;
  slot.size = 0;
  slot.prefix_bytes = static_cast<Uint16>(prefix);
  slot.declared_size = static_cast<Uint16>(maxBytes);
  slot.charset = cs;
  return 0;
}

Int32 AggInterpreterBase::initLoadColumnMetaFromMetadata(
    Uint32 programOffset,
    Uint32 typeId,
    Uint32 maxBytes,
    Uint32 csNumber,
    Uint32 entryCapacity) {
  if (unlikely(programOffset == RNIL)) {
    return ZAGG_OTHER_ERROR;
  }
  if (csNumber != 0 &&
      unlikely(NdbSqlUtil::get_collation(csNumber) == nullptr)) {
    return ZAGG_OTHER_ERROR;
  }

  for (Uint32 i = 0; i < m_load_column_meta_count; i++) {
    LoadColumnMeta &meta = m_load_column_meta[i];
    if (meta.programOffset == programOffset) {
      if (unlikely(meta.typeId != typeId ||
                   meta.maxBytes != maxBytes ||
                   meta.csNumber != csNumber)) {
        return ZAGG_OTHER_ERROR;
      }
      return 0;
    }
  }

  if (m_load_column_meta == nullptr) {
    if (unlikely(entryCapacity == 0)) {
      return ZAGG_OTHER_ERROR;
    }
    m_load_column_meta = static_cast<LoadColumnMeta*>(
        lc_ndbd_pool_malloc(entryCapacity * sizeof(LoadColumnMeta),
                            RG_QUERY_MEMORY, m_thread_id, false));
    if (m_load_column_meta == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
    m_load_column_meta_capacity = entryCapacity;
    m_load_column_meta_count = 0;
  }
  if (unlikely(m_load_column_meta_count >= m_load_column_meta_capacity)) {
    return ZAGG_OTHER_ERROR;
  }

  LoadColumnMeta &meta = m_load_column_meta[m_load_column_meta_count++];
  meta.programOffset = programOffset;
  meta.typeId = typeId;
  meta.maxBytes = maxBytes;
  meta.csNumber = csNumber;
  return 0;
}

static Uint32 joinAggColumnMetaHash(Uint32 tableId,
                                    Uint32 tableVersion,
                                    Uint32 columnId) {
  Uint32 h = tableId * 2654435761U;
  h ^= table_version_major(tableVersion) * 2246822519U;
  h ^= columnId * 3266489917U;
  h ^= h >> 16;
  return h;
}

static Uint32 joinAggColumnMetaHashSize(Uint32 entryCapacity) {
  Uint32 hashSize = 8;
  while (hashSize < entryCapacity * 2) {
    hashSize <<= 1;
  }
  return hashSize;
}

Int32 AggInterpreterBase::initColumnMetaFromMetadata(
    Uint32 tableId,
    Uint32 tableVersion,
    Uint32 columnId,
    Uint32 typeId,
    Uint32 maxBytes,
    Uint32 csNumber,
    Uint32 entryCapacity) {
  if (tableId == RNIL || tableId == 0 || tableVersion == 0) {
    return 0;
  }
  if (csNumber != 0 &&
      unlikely(NdbSqlUtil::get_collation(csNumber) == nullptr)) {
    return ZAGG_OTHER_ERROR;
  }

  if (m_column_meta == nullptr) {
    if (unlikely(entryCapacity == 0)) {
      return ZAGG_OTHER_ERROR;
    }
    const Uint32 hashSize = joinAggColumnMetaHashSize(entryCapacity);
    m_column_meta = static_cast<ColumnMeta*>(
        lc_ndbd_pool_malloc(entryCapacity * sizeof(ColumnMeta),
                            RG_QUERY_MEMORY, m_thread_id, false));
    if (m_column_meta == nullptr) {
      return ZAGG_ALLOC_MEM_FAILED;
    }
    m_column_meta_hash = static_cast<Uint32*>(
        lc_ndbd_pool_malloc(hashSize * sizeof(Uint32),
                            RG_QUERY_MEMORY, m_thread_id, false));
    if (m_column_meta_hash == nullptr) {
      lc_ndbd_pool_free(m_column_meta);
      m_column_meta = nullptr;
      return ZAGG_ALLOC_MEM_FAILED;
    }
    for (Uint32 i = 0; i < hashSize; i++) {
      m_column_meta_hash[i] = RNIL;
    }
    m_column_meta_capacity = entryCapacity;
    m_column_meta_hash_size = hashSize;
    m_column_meta_count = 0;
  }

  const Uint32 hash =
      joinAggColumnMetaHash(tableId, tableVersion, columnId) &
      (m_column_meta_hash_size - 1);
  Uint32 metaIndex = m_column_meta_hash[hash];
  while (metaIndex != RNIL) {
    ColumnMeta &meta = m_column_meta[metaIndex];
    if (meta.tableId == tableId &&
        table_version_major(meta.tableVersion) ==
            table_version_major(tableVersion) &&
        meta.columnId == columnId) {
      if (unlikely(meta.typeId != typeId ||
                   meta.maxBytes != maxBytes ||
                   meta.csNumber != csNumber)) {
        return ZAGG_OTHER_ERROR;
      }
      return 0;
    }
    metaIndex = meta.nextIndex;
  }

  if (unlikely(m_column_meta_count >= m_column_meta_capacity)) {
    return ZAGG_OTHER_ERROR;
  }
  ColumnMeta &meta = m_column_meta[m_column_meta_count];
  meta.tableId = tableId;
  meta.tableVersion = tableVersion;
  meta.columnId = columnId;
  meta.typeId = typeId;
  meta.maxBytes = maxBytes;
  meta.csNumber = csNumber;
  meta.nextIndex = m_column_meta_hash[hash];
  m_column_meta_hash[hash] = m_column_meta_count;
  m_column_meta_count++;
  return 0;
}

const AggInterpreterBase::LoadColumnMeta*
AggInterpreterBase::findLoadColumnMeta(Uint32 programOffset) const {
  for (Uint32 i = 0; i < m_load_column_meta_count; i++) {
    if (m_load_column_meta[i].programOffset == programOffset) {
      return &m_load_column_meta[i];
    }
  }
  return nullptr;
}

const AggInterpreterBase::ColumnMeta*
AggInterpreterBase::findColumnMeta(Uint32 tableId,
                                   Uint32 tableVersion,
                                   Uint32 columnId) const {
  if (m_column_meta_hash == nullptr ||
      m_column_meta_hash_size == 0 ||
      tableId == RNIL ||
      tableId == 0 ||
      tableVersion == 0) {
    return nullptr;
  }
  const Uint32 hash =
      joinAggColumnMetaHash(tableId, tableVersion, columnId) &
      (m_column_meta_hash_size - 1);
  Uint32 metaIndex = m_column_meta_hash[hash];
  while (metaIndex != RNIL) {
    const ColumnMeta &meta = m_column_meta[metaIndex];
    if (meta.tableId == tableId &&
        table_version_major(meta.tableVersion) ==
            table_version_major(tableVersion) &&
        meta.columnId == columnId) {
      return &meta;
    }
    metaIndex = meta.nextIndex;
  }
  return nullptr;
}

/*
 * Step 3a-A — wire-format header sizes used by both interpreters.
 * Definitions previously duplicated in each subclass .cpp.
 */
Uint32 AggInterpreterBase::g_attr_read_buf_len_ =
    Dbtup::AGG_ATTR_READ_BUF_WORD_SIZE;
Uint32 AggInterpreterBase::g_result_header_size_ = 3 * sizeof(Uint32);
Uint32 AggInterpreterBase::g_result_header_size_per_group_ = sizeof(Uint32);

/*
 * Step 4 — chunked teardown.  Drains up to max_groups groups from
 * m_gb_map per call.  When the map is empty, finishes the
 * per-instance cleanup (scalar string slots, m_string_results,
 * m_xfrm_buf, freeAllChunks) and returns true.  Subsequent
 * Destruct/~AggInterpreterBase() only needs to release m_buf_block —
 * the destructor body is nullptr-guarded throughout, so a clean
 * tearDownChunk run leaves it with no real work.
 *
 * Returning false means: at least one more tearDownChunk(N) call is
 * required.  Caller schedules a CONTINUEB and re-enters.
 *
 * Idempotent re-entry on a fully drained interpreter returns true
 * immediately (no work).
 */
bool AggInterpreterBase::tearDownChunk(Uint32 max_count) {
  /* Phase 1: drain up to max_count groups from m_gb_map.  Each
   * freeGroupData call releases the underlying chunk slot, so chunks
   * are freed incrementally as their last live group leaves. */
  if (m_gb_map != nullptr && !m_gb_map->empty()) {
    Uint32 count = 0;
    auto iter = m_gb_map->begin();
    while (iter.valid() && count < max_count) {
      Uint32 key_len = iter.keyLen();
      char* key_ptr = iter.data();
      if (m_string_results != nullptr) {
        AggResItem* slots =
            reinterpret_cast<AggResItem*>(key_ptr + key_len);
        freeGroupStringSlots(slots);
      }
      m_gb_map->eraseAndNext(iter);
      freeGroupData(key_ptr);
      count++;
    }
    if (!m_gb_map->empty()) {
      return false;  /* More groups remain — caller re-schedules. */
    }
  }
  /* The map is empty: return its growth segments (bounded by
   * GBHashTable::MAX_SEGMENTS; none unless the table grew).  A table
   * that grew on its own rows leaves that size as the next execution's
   * hint. */
  if (m_gb_map != nullptr) {
    const Uint32 rows_peak = m_size_hint_from_rows ? m_gb_map->peakSize()
                                                   : m_size_hint_rows_peak;
    if (rows_peak > JOIN_AGG_HASH_BUCKET_COUNT) {
      gb_size_hint_record(m_size_hint_key, rows_peak);
    }
    m_gb_map->release();
  }
  /* Phase 2: scalar (no-GROUP-BY) string winners + m_string_results
   * metadata array.  One-shot; idempotent on re-entry. */
  if (m_agg_results != nullptr && m_string_results != nullptr) {
    freeGroupStringSlots(m_agg_results);
  }
  if (m_string_results != nullptr) {
    lc_ndbd_pool_free(m_string_results);
    m_string_results = nullptr;
  }
  /* Phase 3: drain chunks.  In normal flow Phase 1 has already
   * released every chunk via freeGroupData (each chunk auto-frees
   * when its last live_groups hits zero), so m_chunks is nullptr by
   * the time we get here and this loop is a no-op.  The bounded walk
   * is defense-in-depth for cases where the live_groups accounting
   * leaves chunks behind — at the 10 µs budget per signal we don't
   * want a 4096-chunk fallback walk to run synchronously. */
  if (m_chunks != nullptr) {
    Uint32 count = 0;
    while (m_chunks != nullptr && count < max_count) {
      MemChunk* chunk = m_chunks;
      m_chunks = chunk->next;
      lc_ndbd_pool_free(chunk);
      count++;
    }
    if (m_chunks != nullptr) {
      return false;  /* More chunks remain — caller re-schedules. */
    }
    m_chunks_tail = nullptr;
    m_current_chunk = nullptr;
    m_total_chunk_bytes = 0;
  }
  /* D26: m_xfrm_buf removed — the group-key hash now uses a per-LDM-thread
   * Dbtup scratch (getAggXfrmBuf), so there is nothing to free here. */
  if (m_load_column_meta != nullptr) {
    lc_ndbd_pool_free(m_load_column_meta);
    m_load_column_meta = nullptr;
    m_load_column_meta_count = 0;
    m_load_column_meta_capacity = 0;
  }
  if (m_column_meta != nullptr) {
    lc_ndbd_pool_free(m_column_meta);
    m_column_meta = nullptr;
    m_column_meta_count = 0;
    m_column_meta_capacity = 0;
  }
  if (m_column_meta_hash != nullptr) {
    lc_ndbd_pool_free(m_column_meta_hash);
    m_column_meta_hash = nullptr;
    m_column_meta_hash_size = 0;
  }
  return true;
}

/*
 * Step 4 — central teardown.  The destructor expects an invariant
 * that no unbounded iteration is needed:
 *
 *   - m_gb_map is nullptr or empty — release_string_results' map walk
 *     iterates 0 times.
 *   - m_chunks is nullptr — freeAllChunks iterates 0 times.
 *
 * These hold when reaching the destructor via:
 *   (a) tearDownChunk → ... → true (CONTINUEB path).  Both m_gb_map
 *       and m_chunks are drained; m_string_results / m_xfrm_buf are
 *       already freed in tearDownChunk's tail; the destructor's
 *       remaining work is just m_buf_block.
 *   (b) the synchronous "empty map" fast path in
 *       init_release_scanrec.  By contract the periodic / end-of-scan
 *       drain has emptied the map; freeGroupData's per-group chunk
 *       release ensures m_chunks is nullptr in lock-step.  m_string_results
 *       and m_xfrm_buf may be present — both are O(1) frees here.
 *   (c) an interpreter that never processed rows (Init failure,
 *       version mismatch) — m_gb_map / m_chunks / m_string_results /
 *       m_xfrm_buf are all nullptr.
 *
 * Anything else means the caller bypassed the CONTINUEB protocol
 * while still holding live group state; the destructor would otherwise
 * walk thousands of groups synchronously and blow the 10 µs
 * block-thread budget (true even during graceful shutdown — other
 * blocks coordinate via signals and watchdogs).  Fail fast with
 * ndbrequire rather than silently freeze.
 */
AggInterpreterBase::~AggInterpreterBase() {
  ndbrequire(m_gb_map == nullptr || m_gb_map->empty());
  ndbrequire(m_chunks == nullptr);

  /* m_string_results may be present; O(1).  release_string_results' scalar
   * slot walk is bounded by m_n_agg_results ≤ MAX_AGG_N_RESULTS = 256, also
   * O(1).  D26: m_xfrm_buf removed (group-key hash uses a per-LDM-thread
   * Dbtup scratch), so nothing to free for it. */

  /* RONDB-1056 Phase 8: release an OWNED standalone agg program back to
   * the reuse cache (drops its refcount; the code-memory slot is freed
   * when the last holder releases). nullptr for join aggregation (the
   * proxy owns the leaf program) — a no-op, so no double free. */
  dbtup_jit_release_agg(m_jit_cache_handle);
  m_jit_cache_handle = nullptr;
  /* m_string_results / m_xfrm_buf may be present; both are O(1).
   * release_string_results' scalar slot walk is bounded by
   * m_n_agg_results ≤ MAX_AGG_N_RESULTS = 256, also O(1). */
  release_string_results();
  if (m_load_column_meta != nullptr) {
    lc_ndbd_pool_free(m_load_column_meta);
    m_load_column_meta = nullptr;
  }
  if (m_column_meta != nullptr) {
    lc_ndbd_pool_free(m_column_meta);
    m_column_meta = nullptr;
  }
  if (m_column_meta_hash != nullptr) {
    lc_ndbd_pool_free(m_column_meta_hash);
    m_column_meta_hash = nullptr;
  }
  /* The group table lives inside m_buf_block; its growth segments are
   * separate allocations. */
  if (m_gb_map_buf != nullptr) {
    m_gb_map_buf->release();
  }
  if (m_buf_block != nullptr) {
    lc_ndbd_pool_free(m_buf_block);
    m_buf_block = nullptr;
  }
}

/* GBHashTable growth (AggHashTable.hpp): bucket segments and their
 * directory come from query memory like the group chunks.  A failed
 * allocation stops the table's growth; the query continues. */
void* agg_gb_segment_alloc(size_t bytes, Uint32 thread_id) {
  return lc_ndbd_pool_malloc(bytes, RG_QUERY_MEMORY, thread_id, false);
}

void agg_gb_segment_free(void* ptr) {
  lc_ndbd_pool_free(ptr);
}

/*
 * Step 3a-B — single-allocation buffer-block carve.
 *
 * Allocates one block from RG_QUERY_MEMORY sized for the caller's
 * actual needs and slices it into the six per-interpreter buffers.
 * Layout matches JoinAggInterpreter's pre-3a Init carve so the call
 * sites converge on a single helper.
 *
 * Right-sizing: callers pass right-sized counts, except where setter
 * APIs (e.g. JoinAgg's setTotalAggResults) require MAX-sized
 * over-allocation.  Pass n_gb_cols_alloc == 0 to skip the GB-col +
 * GB-types carve; pass alloc_gb_map == false to skip the
 * JoinGBHashTable carve (e.g. scalar aggregation, n_gb_cols == 0).
 *
 * Returns the start of the extra-tail region (or one-past-end when
 * extra_tail_bytes == 0).  nullptr on allocation failure.
 */
char* AggInterpreterBase::initBufBlock(Uint32 prog_words,
                                       Uint32 n_gb_cols_alloc,
                                       Uint32 n_agg_results_alloc,
                                       bool alloc_gb_map,
                                       Uint32 extra_tail_bytes) {
  require(m_buf_block == nullptr);

  /* Step 3 Cand-C: m_attr_read_buf is no longer carved here — it lives
   * on the Dbtup block instance (per LDM thread) and is set on each
   * ProcessRec entry from block_tup->getAggAttrReadBuf().  The
   * m_buf_block carve is correspondingly smaller. */
  const Uint32 prog_bytes = prog_words * sizeof(Uint32);
  const Uint32 gb_cols_bytes = n_gb_cols_alloc * sizeof(Uint32);
  const Uint32 agg_results_bytes = n_agg_results_alloc * sizeof(AggResItem);
  const Uint32 gb_map_bytes = alloc_gb_map ? sizeof(JoinGBHashTable) : 0;
  const Uint32 gb_types_bytes = n_gb_cols_alloc * sizeof(GBColTypeInfo);

  const Uint32 total = prog_bytes + gb_cols_bytes +
                       agg_results_bytes + gb_map_bytes + gb_types_bytes +
                       extra_tail_bytes;

  m_buf_block = lc_ndbd_pool_malloc(total, RG_QUERY_MEMORY,
                                    m_thread_id, false);
  if (m_buf_block == nullptr) {
    return nullptr;
  }

  char* p = static_cast<char*>(m_buf_block);
  m_prog_buf = reinterpret_cast<Uint32*>(p);
  p += prog_bytes;
  if (gb_cols_bytes > 0) {
    m_gb_cols_buf = reinterpret_cast<Uint32*>(p);
    p += gb_cols_bytes;
  } else {
    m_gb_cols_buf = nullptr;
  }
  m_agg_results_buf = reinterpret_cast<AggResItem*>(p);
  p += agg_results_bytes;
  if (alloc_gb_map) {
    m_gb_map_buf = new (p) JoinGBHashTable();
    p += gb_map_bytes;
  } else {
    m_gb_map_buf = nullptr;
  }
  if (gb_types_bytes > 0) {
    m_gb_types = reinterpret_cast<GBColTypeInfo*>(p);
    memset(m_gb_types, 0, gb_types_bytes);
    p += gb_types_bytes;
  } else {
    m_gb_types = nullptr;
  }
  return p;  /* start of extra-tail region, or one-past-end */
}

/*
 * Step 3a-A — release per-(group, slot) string MIN/MAX winner buffers
 * plus the slot-level metadata array.  Walks m_agg_results (the
 * no-GROUP-BY scalar slot array) and every live group in m_gb_map.
 * Now that both subclasses use the same JoinGBHashTable container,
 * the bodies are byte-identical except for JoinAgg's defensive
 * `m_agg_results != nullptr` check; adopted here for both.
 *
 * Called by each subclass' destructor before the group container
 * itself is torn down.
 */
void AggInterpreterBase::release_string_results() {
  if (m_string_results == nullptr) {
    return;
  }
  if (m_agg_results != nullptr) {
    freeGroupStringSlots(m_agg_results);
  }
  if (m_gb_map != nullptr) {
    for (auto iter = m_gb_map->begin(); iter.valid(); m_gb_map->next(iter)) {
      Uint32 key_len = iter.keyLen();
      AggResItem* slots =
          reinterpret_cast<AggResItem*>(iter.data() + key_len);
      freeGroupStringSlots(slots);
    }
  }
  lc_ndbd_pool_free(m_string_results);
}
