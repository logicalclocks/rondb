/*
 * Copyright (c) 2024, 2025, Hopsworks and/or its affiliates.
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

#ifndef NDBAGGREGATIONCOMMON_H_
#define NDBAGGREGATIONCOMMON_H_
#include <cstring>
#include <cstdint>
#include <cassert>
#include <ndb_types.h>
#include <ndb_constants.h>

struct CHARSET_INFO;
/*
 * MOZ
 * Turn off the PA_CHECK to stop validate aggregation
 * network package on both data node and API node
 * in DEBUG binary
 */
#define PA_CHECK 1

// The data node's target for one result record (one scan batch), in wire
// bytes including result and group headers: it packs groups into a record
// up to this size, and a group larger than it goes alone in a record of
// its own.  The API receives a record of any size (its receive buffers
// grow), so this is not a limit on a group.
#define MAX_AGG_RESULT_BATCH_BYTES (16 * 1024)
#define DEF_AGG_RESULT_BATCH_BYTES MAX_AGG_RESULT_BATCH_BYTES
// A group in a result record has a length word key_len << 16 | val_len:
// its GROUP BY key (an AttributeHeader and the padded value of each
// column) and its values (the AggResItem slots and the string MIN/MAX
// payloads) take at most 0xFFFF bytes each (resultLensFit in the data
// node).  NdbAggregator::Finalize refuses a program whose group can need
// more, counted at the declared column sizes.  The data node also keeps
// each group's key and AggResItem slots (not its string payloads) in one
// 32 KB query memory chunk: it fails a query whose actual group does not
// fit with error 1873 (ZAGG_GROUP_TOO_LARGE), a permanent error.  That
// limit depends on the stored values, so the API does not check it.
#define MAX_AGG_GROUP_KEY_BYTES 0xFFFF
#define MAX_AGG_GROUP_VALUE_BYTES 0xFFFF
#define MAX_AGG_N_GROUPBY_COLS 128
#define MAX_AGG_N_RESULTS 256
#define MAX_AGG_PROGRAM_WORD_SIZE 1024
/*
 * VS related
 * Currently, we allocate only one page (32 KB) to store
 * the vector search (VS) program. This limits the maximum
 * program word size to 8192, which in turn determines the
 * upper limit of the vector dimension.
 * Therefore, we set the dimension slightly below 8192 — currently 8100.
 */
#define MAX_VEC_SEARCH_PROGRAM_WORD_SIZE 8192
#define MAX_VEC_DIMS 8100
#define MAX_CANDIDATE_SEGMENTS 256

/* Bit 15 in column ID: column is from parent table in a pushed join.
 * Used with GroupBy() and LoadColumn() to reference linked parent columns. */
#define AGG_LINKED_COL_FLAG 0x8000

/* GROUP BY column word encoding: (col_id << 16) | (col_type & 0xFF)
 * Lower 8 bits store the NdbDictionary::Column::Type enum value so that
 * linked GROUP BY columns are self-describing (the parent table's column
 * type is not otherwise available on the API result side). */
#define AGG_GB_COL_TYPE_MASK 0xFF

#define PUSHDOWN_AGGREGATION_VERSION 3

/* prog[3] flag bits for aggregation programs (vector-search programs use
 * bit 31 as their type marker in PushdownInterpreterFactory::DetectType;
 * all other bits are reserved-zero).
 *
 * Bit 0 (AGG_PROG_FLAG_REUSABLE): the client expects to re-send this
 * exact program across executions (RonSQL / prepared statements). The
 * data node then pins the JIT-compiled form in its program-reuse cache
 * so it survives refcount 0 and re-executions skip recompilation
 * (RONDB-1056 Phase 8 Slice 4). A pre-Slice-4 data node does not read
 * prog[3] for aggregation programs in release builds, so the bit
 * degrades harmlessly to "not pinned". */
#define AGG_PROG_FLAG_REUSABLE 0x1

/*
 * kOpEmbeddedInterp writes its control result through interpreter output
 * slot 0.  Normal CASE lowering writes a forward skip offset.  This
 * reserved value tells the aggregation interpreter to stop processing the
 * current row's aggregation program.  The embedded normal interpreter still
 * owns all comparison and branch semantics.
 */
#define AGG_EMBEDDED_INTERP_STOP_PROGRAM 0xFFFF

/**
 * CTE definitions marker in the KeyInfo agg section (Section 2).
 * Separates the main aggregation program from CTE definition data.
 * DBTC checks for this marker after parsing the main agg program.
 */
#define CTE_DEFS_MARKER 0xCDE00000

/*
 * Marker for the optional join aggregation column metadata container appended
 * after the main aggregation program and optional CTE definitions in the
 * API-to-DBTC aggregation payload. DBTC splits this container into the
 * per-aggregation ColumnMetaSectionNum section on JOIN_AGG_SETUP_REQ.
 */
#define JOIN_AGG_META_MARKER 0xA66D0000
#define JOIN_AGG_META_VERSION 1
#define JOIN_AGG_META_ENTRY_WORDS 12

#define JOIN_AGG_META_KIND_MAIN 0
#define JOIN_AGG_META_KIND_CTE 1

#define JOIN_AGG_META_SOURCE_LOCAL_COLUMN 0
#define JOIN_AGG_META_SOURCE_LINKED_COLUMN 1
#define JOIN_AGG_META_SOURCE_CTE_COLUMN 2

#define JOIN_AGG_META_FLAG_UNSIGNED 1
#define JOIN_AGG_META_FLAG_NULLABLE 2
#define JOIN_AGG_META_FLAG_GROUP_BY 4
#define JOIN_AGG_META_FLAG_LOAD_COLUMN 8
enum InterpreterOp {
  kOpUnknown = 0,
  kOpPlus,
  kOpMinus,
  kOpMul,
  kOpDiv,
  kOpDivInt,
  kOpMod,
  kOpLoadCol,
  kOpLoadConst,
  kOpMov,
  kOpSum,
  kOpMax,
  kOpMin,
  kOpCount,

  // Type-specific aggregations
  kOpSumBigint,       // Sum for BIGINT (handles signed/unsigned dynamically)
  kOpSumDouble,
  kOpMaxBigint,
  kOpMaxDouble,
  kOpMinBigint,
  kOpMinDouble,

  // Type-specific arithmetic operations
  kOpPlusBigint,      // Plus for BIGINT (handles signed/unsigned dynamically)
  kOpPlusDouble,
  kOpMinusBigint,
  kOpMinusDouble,
  kOpMulBigint,
  kOpMulDouble,
  kOpDivDouble,       // Floating point division (result is always double)
  kOpDivIntBigint,    // Integer division for BIGINT

  // Embedded interpreter support for CASE expressions
  kOpEmbeddedInterp,  // Invoke embedded old-interpreter code block
  kOpSkip,            // Unconditional forward skip in aggregation program
  kOpSetRegNull,      // Mark register NULL, preserving its value type

  /* AVG(x) as one opcode (cte_avg_plan.md): per-row executes the Sum
   * kernel into the VISIBLE dst slot (low 16 bits) and the Count
   * kernel into a HIDDEN companion slot the kernel interpreter
   * allocates at Init beyond the program header's n_agg_results (so
   * visible slot positions stay stable).  Both slots merge and
   * redistribute as ordinary commutative SUM/COUNT slots; the owner
   * divides sum/count into the visible slot (as DOUBLE; COUNT==0 =>
   * NULL) exactly once, after the CTE redistribute completes
   * (Dblqh::checkCteReady).  JoinAggInterpreter-only in v1. */
  kOpAvg,

  /* ORDER BY / LIMIT trailer for CTE aggregation programs
   * (cte_orderby_limit_plan.md).  Declarative no-ops per row; parsed
   * by JoinAggInterpreter::Init into the order spec + limit used by
   * the owner-side top-N finalize after the CTE redistribute.
   *   kOpOrderBy: (op << 26) | (is_agg_slot << 25) | (desc << 24)
   *               | (idx & 0xFFFF)
   *               idx = GROUP BY column position (is_agg_slot == 0)
   *               or visible aggregate slot index (is_agg_slot == 1).
   *   kOpLimit:   (op << 26) | (n & 0x03FFFFFF) — the row limit,
   *               capped at 2^26 - 1 by the API builder. */
  kOpOrderBy,
  kOpLimit,

  /* Empty-group trailer for grouped CTE aggregation programs (D-4).
   * Declarative no-op per row; parsed by JoinAggInterpreter::Init.
   *   kOpDropZeroCount: (op << 26) | (slot & 0xFFFF)
   *               slot = a visible kOpCount slot.
   * The owner erases every group whose COUNT in that slot is 0 after
   * the CTE redistribute, before the ORDER BY / LIMIT finalize and
   * before CTE_READY.  RonSQL names the hidden COUNT of the rows that
   * passed a cross-table filter: a group is created when a row
   * arrives, before the filter can stop the row. */
  kOpDropZeroCount,

  /* GROUP BY key transform: the key of GROUP BY column gb_index is
   * SUBSTRING(value, pos [, len]) of the column, not the column.
   * Declarative no-op per row; the aggregation interpreters parse the
   * words at Init and apply them when they build the group key of a row.
   *   kOpGroupKeySubstr: (op << 26) | (part << 25) | (gb_index << 16)
   *                      | (value & 0xFFFF)
   *               part 0: value = pos, the first character, from 1.
   *               part 1: value = len, a number of characters, at
   *                       least 1.  Without this word the substring
   *                       runs to the end of the value.
   * A column has at most one word of each part, and a part 1 word only
   * with a part 0 word.  The GROUP BY word still names the source
   * column, which is a CHAR, VARCHAR or LONGVARCHAR with a collation.
   * The key is the string MySQL's SUBSTRING returns, as a VARCHAR or
   * LONGVARCHAR in the column's collation
   * (NdbSqlUtil::substr_result_type), and NULL for a NULL column.
   * Needs a data node with ndbd_support_substr_pushdown(), which the
   * NDB API checks.  The program version is not raised for it, as an
   * older data node does not survive a program of a newer version;
   * it fails each row of a program with this word with
   * ZAGG_WRONG_OPERATION. */
  kOpGroupKeySubstr,

  /* GROUP BY key transform (RONDB-1124): the key of GROUP BY column
   * gb_index is a part of the date in the column, as MySQL's
   * EXTRACT(unit FROM date) gives it, not the column.  Declarative
   * no-op per row, parsed at Init and applied when the group key of a
   * row is built, like kOpGroupKeySubstr.
   *   kOpGroupKeyExtract: (op << 26) | (gb_index << 16) | (unit & 0xFFFF)
   *               unit: AGG_GB_EXTRACT_YEAR, the only one.
   * A column has at most one such word, and none together with a
   * kOpGroupKeySubstr word.  The GROUP BY word still names the source
   * column, which is a DATE.  The key is an UNSIGNED (four bytes), and
   * NULL for a NULL column.
   * Needs a data node with ndbd_support_group_key_extract(), which the
   * NDB API checks.  The program version is not raised for it, for the
   * reason given at kOpGroupKeySubstr; an older data node fails each
   * row of a program with this word with ZAGG_WRONG_OPERATION. */
  kOpGroupKeyExtract,

  kOpTotal
};

/* The fields of a kOpGroupKeySubstr word */
#define AGG_GB_SUBSTR_PART_POS 0
#define AGG_GB_SUBSTR_PART_LEN 1
static inline Uint32 aggGroupKeySubstrWord(Uint32 part, Uint32 gb_index,
                                           Uint32 value) {
  return (Uint32(kOpGroupKeySubstr) << 26) | ((part & 1) << 25) |
         ((gb_index & 0x1FF) << 16) | (value & 0xFFFF);
}
static inline Uint32 aggGroupKeySubstrPart(Uint32 word) {
  return (word >> 25) & 1;
}
static inline Uint32 aggGroupKeySubstrIndex(Uint32 word) {
  return (word >> 16) & 0x1FF;
}
static inline Uint32 aggGroupKeySubstrValue(Uint32 word) {
  return word & 0xFFFF;
}

/* The fields of a kOpGroupKeyExtract word.  Unit 0 is no transform. */
#define AGG_GB_EXTRACT_NONE 0
#define AGG_GB_EXTRACT_YEAR 1
static inline Uint32 aggGroupKeyExtractWord(Uint32 gb_index, Uint32 unit) {
  return (Uint32(kOpGroupKeyExtract) << 26) | ((gb_index & 0x1FF) << 16) |
         (unit & 0xFFFF);
}
static inline Uint32 aggGroupKeyExtractIndex(Uint32 word) {
  return (word >> 16) & 0x1FF;
}
static inline Uint32 aggGroupKeyExtractUnit(Uint32 word) {
  return word & 0xFFFF;
}
/* The year of a DATE value: three bytes, little-endian,
 * year << 9 | month << 5 | day. */
static inline Uint32 aggDateYear(const unsigned char* date) {
  const Uint32 packed = Uint32(date[0]) | (Uint32(date[1]) << 8) |
                        (Uint32(date[2]) << 16);
  return packed >> 9;
}

/*
 * Decoding of an aggregation program for the walks over it in the NDB API
 * (NdbAggregator::initForResults, the multi-leaf result program of
 * NdbQueryImpl::prepareAggregation).  The opcode is in bits 26-31 of an
 * instruction word.  Three instructions are followed by operand words
 * holding arbitrary data, which a walk must step over and never decode
 * as instructions (the high word 0x3FF00000 of the DOUBLE 1.0 reads as
 * kOpSumDouble on slot 0):
 *   kOpLoadConst       the 64-bit constant, two words
 *   kOpLoadCol         the precision/scale word of a DECIMAL column
 *   kOpEmbeddedInterp  the embedded interpreter program, (word & 0xFFFF)
 *                      words
 * Every other instruction is one word.  The kernel interpreters
 * (AggInterpreterBase, JoinAggInterpreter extractAggOps) use the same
 * lengths.
 */
static inline Uint32 aggProgramOp(Uint32 word) {
  return (word >> 26) & 0x3F;
}

/* The column type of a kOpLoadCol word: the low 5 bits at bits 21-25 and
 * the 6th bit at bit 20 (NdbAggregator encodeLoadColType). */
static inline Uint32 aggLoadColType(Uint32 word) {
  return ((word >> 21) & 0x1F) | (((word >> 20) & 0x1) << 5);
}

/* The number of program words of the instruction starting with `word`. */
static inline Uint32 aggInstructionWords(Uint32 word) {
  switch (aggProgramOp(word)) {
    case kOpLoadConst:
      return 3;
    case kOpLoadCol: {
      const Uint32 type = aggLoadColType(word);
      return (type == NDB_TYPE_DECIMAL ||
              type == NDB_TYPE_DECIMALUNSIGNED) ? 2 : 1;
    }
    case kOpEmbeddedInterp:
      return 1 + (word & 0xFFFF);
    default:
      return 1;
  }
}

/* True for COUNT, SUM, MIN and MAX in all their typed forms: the
 * instructions that update the aggregate slot (word & 0xFFFF). */
static inline bool aggIsSlotOp(Uint32 op) {
  return op >= kOpSum && op <= kOpMinDouble;
}

enum InterpreterRegisters {
  kReg1 = 0,
  kReg2,
  kReg3,
  kReg4,
  kReg5,
  kReg6,
  kReg7,
  kReg8,
  kRegTotal
};

union DataValue {
  Int64 val_int64;
  Uint64 val_uint64;
  double val_double;
  void* val_ptr;
};

typedef Uint32 DataType;
struct Register {
  DataType type;
  DataValue value;
  bool is_unsigned;
  bool is_null;
};

typedef Register AggResItem;

struct GBColInfo {
  DataType type;
  bool is_unsigned;
};

struct GBHashEntry {
  char *ptr;
  Uint32 len;
};

struct GBColMeta {
  Uint32 typeId;
  const CHARSET_INFO *cs;
};

struct GBCmpContext {
  Uint32 n_cols;
  bool all_binary_cmp;
  GBColMeta col_meta[MAX_AGG_N_GROUPBY_COLS];
};

struct GBHashEntryCmp {
  GBCmpContext *ctx;

  GBHashEntryCmp() : ctx(nullptr) {}
  explicit GBHashEntryCmp(GBCmpContext *c) : ctx(c) {}

  bool operator() (const GBHashEntry& n1, const GBHashEntry& n2) const;
};

/**
 * Shared numeric partial-aggregate MERGE helpers — used by the kernel
 * cross-thread/cross-node merges (JoinAggInterpreter mergeAccumulators)
 * and the API-side result merge (NdbAggregator::ProcessRes), which
 * cannot link the kernel implementations.
 *
 * Partial accumulators from different LDM threads / data nodes may
 * legitimately disagree in BIGINT signedness — and, for CASE arms of
 * mixed numeric types, in BIGINT-vs-DOUBLE — because the per-row
 * kernels (AggInterpreterBase::Sum / Max / Min) type each accumulator
 * from the values it actually saw: e.g. SUM(CASE WHEN c THEN
 * bigunsigned_col ELSE 0 END) yields signed partials on workers whose
 * rows all took the signed-constant arm and unsigned partials
 * elsewhere (the big-06 finding — the old ProcessRes merge asserted
 * on exactly this).  These helpers apply the same promotion rules as
 * the per-row kernels: SUM's merged signedness is the OR of the
 * contributions, MAX/MIN compare in the value domain across all four
 * signedness arms, and any DOUBLE contribution promotes the slot to
 * DOUBLE.
 *
 * Caller contract: src.type and dst->type are NDB_TYPE_BIGINT or
 * NDB_TYPE_DOUBLE (never UNDEFINED or a string type) and both slots
 * are non-null — string, NULL and first-contribution handling stay at
 * the call sites.  COUNT merges by unsigned addition (the per-row
 * Count() increments by one per row and cannot be reused for
 * merging).
 *
 * SUM and numeric-slot merging return 0 on success or a positive NDB
 * error code on failure.  Callers must abort the result on failure; earlier
 * slots or groups may already have been merged.
 *
 * BIGINT SUM returns error 1860 when the mathematical sum is outside
 * the result domain: signed 64-bit if both inputs are signed, unsigned
 * 64-bit otherwise. A failed addition leaves the destination unchanged.
 * DOUBLE follows IEEE arithmetic; COUNT still uses unsigned addition.
 */
static inline double aggSlotAsDouble(const AggResItem& v) {
  if (v.type == NDB_TYPE_DOUBLE) return v.value.val_double;
  return v.is_unsigned ? static_cast<double>(v.value.val_uint64)
                       : static_cast<double>(v.value.val_int64);
}

static inline Int32 aggMergeSum(AggResItem* dst, const AggResItem& src) {
  assert(!src.is_null && !dst->is_null);

  /*
   * A signed BIGINT zero is both a value and type identity.  This is the
   * common big-06 case: workers that only execute ELSE 0 contribute a
   * signed-zero partial.  Avoid the general mixed-signedness merge entirely,
   * regardless of which partial arrived first.
   *
   * Do not apply this shortcut to unsigned zero: its unsignedness affects the
   * result domain under the existing signedness-OR rule.
   */
  if (src.type == NDB_TYPE_BIGINT &&
      dst->type == NDB_TYPE_BIGINT) {
    if (!src.is_unsigned && src.value.val_int64 == 0) {
      return 0;
    }
    if (!dst->is_unsigned && dst->value.val_int64 == 0) {
      *dst = src;
      return 0;
    }
  }

  if (src.type == NDB_TYPE_DOUBLE || dst->type == NDB_TYPE_DOUBLE) {
    dst->value.val_double =
        aggSlotAsDouble(*dst) + aggSlotAsDouble(src);
    dst->type = NDB_TYPE_DOUBLE;
    dst->is_unsigned = false;
    return 0;
  }

  assert(src.type == NDB_TYPE_BIGINT &&
         dst->type == NDB_TYPE_BIGINT);
  if (!src.is_unsigned && !dst->is_unsigned) {
    const Int64 a = dst->value.val_int64;
    const Int64 b = src.value.val_int64;
    if ((b > 0 && a > INT64_MAX - b) ||
        (b < 0 && a < INT64_MIN - b))
      return 1860;
    dst->value.val_int64 = a + b;
    return 0;
  }

  // At least one input is unsigned. A negative signed contribution
  // subtracts its magnitude; it must not be reinterpreted as positive.
  const AggResItem& unsignedInput = dst->is_unsigned ? *dst : src;
  const AggResItem& other = dst->is_unsigned ? src : *dst;
  const Uint64 a = unsignedInput.value.val_uint64;
  Uint64 sum;
  if (!other.is_unsigned && other.value.val_int64 < 0) {
    // Unsigned subtraction also handles INT64_MIN without negating it.
    const Uint64 magnitude = Uint64(0) -
                             static_cast<Uint64>(other.value.val_int64);
    if (a < magnitude) return 1860;
    sum = a - magnitude;
  } else {
    const Uint64 b = other.is_unsigned
                         ? other.value.val_uint64
                         : static_cast<Uint64>(other.value.val_int64);
    if (b > UINT64_MAX - a) return 1860;
    sum = a + b;
  }
  dst->value.val_uint64 = sum;
  dst->is_unsigned = true;
  return 0;
}

static inline void aggMergeMax(AggResItem* dst, const AggResItem& src) {
  assert(!src.is_null && !dst->is_null);
  if (src.type == NDB_TYPE_DOUBLE || dst->type == NDB_TYPE_DOUBLE) {
    const double a = aggSlotAsDouble(src);
    const double b = aggSlotAsDouble(*dst);
    dst->type = NDB_TYPE_DOUBLE;
    dst->is_unsigned = false;
    dst->value.val_double = a > b ? a : b;
    return;
  }
  if (!src.is_unsigned && !dst->is_unsigned) {
    if (src.value.val_int64 > dst->value.val_int64)
      dst->value.val_int64 = src.value.val_int64;
  } else if (src.is_unsigned && dst->is_unsigned) {
    if (src.value.val_uint64 > dst->value.val_uint64)
      dst->value.val_uint64 = src.value.val_uint64;
  } else if (src.is_unsigned && !dst->is_unsigned) {
    if (dst->value.val_int64 < 0 ||
        src.value.val_uint64 > static_cast<Uint64>(dst->value.val_int64))
      dst->value.val_uint64 = src.value.val_uint64;
    dst->is_unsigned = true;
  } else {  // src signed, dst unsigned
    if (src.value.val_int64 >= 0 &&
        static_cast<Uint64>(src.value.val_int64) > dst->value.val_uint64)
      dst->value.val_uint64 = static_cast<Uint64>(src.value.val_int64);
    /* src negative: the unsigned dst is already larger. */
  }
}

static inline void aggMergeMin(AggResItem* dst, const AggResItem& src) {
  assert(!src.is_null && !dst->is_null);
  if (src.type == NDB_TYPE_DOUBLE || dst->type == NDB_TYPE_DOUBLE) {
    const double a = aggSlotAsDouble(src);
    const double b = aggSlotAsDouble(*dst);
    dst->type = NDB_TYPE_DOUBLE;
    dst->is_unsigned = false;
    dst->value.val_double = a < b ? a : b;
    return;
  }
  if (!src.is_unsigned && !dst->is_unsigned) {
    if (src.value.val_int64 < dst->value.val_int64)
      dst->value.val_int64 = src.value.val_int64;
  } else if (src.is_unsigned && dst->is_unsigned) {
    if (src.value.val_uint64 < dst->value.val_uint64)
      dst->value.val_uint64 = src.value.val_uint64;
  } else if (src.is_unsigned && !dst->is_unsigned) {
    if (dst->value.val_int64 >= 0) {
      if (src.value.val_uint64 < static_cast<Uint64>(dst->value.val_int64))
        dst->value.val_uint64 = src.value.val_uint64;
      dst->is_unsigned = true;
    }
    /* dst negative: the signed dst is already smaller. */
  } else {  // src signed, dst unsigned
    if (src.value.val_int64 < 0) {
      dst->value.val_int64 = src.value.val_int64;
      dst->is_unsigned = false;
    } else if (static_cast<Uint64>(src.value.val_int64) <
               dst->value.val_uint64) {
      dst->value.val_uint64 = static_cast<Uint64>(src.value.val_int64);
    }
  }
}

static inline Int32 aggMergeNumericSlot(AggResItem* dst,
                                       const AggResItem& src,
                                       Uint32 agg_op) {
  switch (agg_op) {
    case kOpCount:
      assert(src.type == NDB_TYPE_BIGINT &&
             dst->type == NDB_TYPE_BIGINT);
      assert(src.is_unsigned && dst->is_unsigned);
      dst->value.val_uint64 += src.value.val_uint64;
      return 0;
    case kOpSum:
    case kOpSumBigint:
    case kOpSumDouble:
      return aggMergeSum(dst, src);
    case kOpMax:
    case kOpMaxBigint:
    case kOpMaxDouble:
      aggMergeMax(dst, src);
      return 0;
    case kOpMin:
    case kOpMinBigint:
    case kOpMinDouble:
      aggMergeMin(dst, src);
      return 0;
    default:
      assert(false);
      return 0;
  }
}

#endif  // NDBAGGREGATIONCOMMON_H_
