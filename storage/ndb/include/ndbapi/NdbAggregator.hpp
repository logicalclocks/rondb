/*
 * Copyright (c) 2024, 2024, Hopsworks and/or its affiliates.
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

#ifndef NDBAGGREGATOR_H_
#define NDBAGGREGATOR_H_

#include "NdbDictionary.hpp"
#include "NdbAggregationCommon.hpp"
#include "NdbRecAttr.hpp"
#include <map>
#include <queue>
#include <vector>

class NdbTableImpl;

#define MAX_PROGRAM_SIZE 4096
#define MAX_AGGREGATION_OP_SIZE 256

typedef struct AggregationError {
  Uint32 errno_;
  const char* err_msg_;
} AggregationError;

enum NdbAggregatorError {
  kErrUnSupportedColumn = 0,
  kErrInvalidColumnName,
  kErrInvalidColumnId,
  kErrInvalidRegNo,
  kErrInvalidAggNo,
  kErrAggNoUsed,
  kErrEmptyProgram,
  kErrAlreadyFinalized,
  kErrTooBigResult,
  kErrTooBigProgram,
  kErrTooManyGroupbyCols,
  kErrEmptyAggResult,
  kErrTooManyAggResult,
  kErrUnsupportedStringOperation,
  kErrUnsupportedTemporalOperation,
  kErrMixedStringCaseArms,
  kErrTooBigGroupKey,
  kErrStringArithmetic,
  kErrSubstrColumn,
  kErrSubstrRange,
  kErrExtractColumn,
  kErrExtractUnit,
  kErrMaxErrno
};

static AggregationError g_errors_[] = {
  {kErrUnSupportedColumn, "Column type hasn't been supported"},
  {kErrInvalidColumnName, "Column name is invalid"},
  {kErrInvalidColumnId, "Column id is invalid"},
  {kErrInvalidRegNo, "Register id is invalid"},
  {kErrInvalidAggNo, "Aggregation id is invalid"},
  {kErrAggNoUsed, "Aggregation id is already used"},
  {kErrEmptyProgram, "Empty program"},
  {kErrAlreadyFinalized, "Already finalized"},
  {kErrTooBigResult, "The aggregate results of one group could be larger than 65535 bytes"},
  {kErrTooBigProgram, "Aggregation program should be less than 4K bytes"},
  {kErrTooManyGroupbyCols, "Number of group by columns should be less than 128"},
  {kErrEmptyAggResult, "Empty aggregation"},
  {kErrTooManyAggResult, "Number of aggregation results should be less than 256"},
  {kErrUnsupportedStringOperation, "String columns are only supported for MIN/MAX"},
  {kErrUnsupportedTemporalOperation, "Temporal (DATE/YEAR/DATETIME/TIME) columns are only supported for MIN/MAX/COUNT"},
  {kErrMixedStringCaseArms, "MIN/MAX over CASE arms needs strings of one type and collation in all arms, or in none"},
  {kErrTooBigGroupKey, "The GROUP BY columns of one group could be larger than 65535 bytes"},
  {kErrStringArithmetic, "Arithmetic on a string (CHAR/VARCHAR) register is not supported"},
  {kErrSubstrColumn, "SUBSTRING as a GROUP BY key needs a CHAR or VARCHAR column with a character set"},
  {kErrSubstrRange, "SUBSTRING as a GROUP BY key needs a position from 1 to 65535 and a length of at most 65535"},
  {kErrExtractColumn, "A part of a date (EXTRACT) as a GROUP BY key needs a DATE column"},
  {kErrExtractUnit, "A part of a date (EXTRACT) as a GROUP BY key is supported for the unit YEAR only"},
  {kErrMaxErrno, ""}
};

class NdbAggregator {
 public:
  class Column {
   public:
    Column(Uint32 id, NdbDictionary::Column::Type type, Uint32 byte_size,
           bool is_null, char* ptr, bool end) :
      id_(id), type_(type), byte_size_(byte_size), is_null_(is_null),
      ptr_(ptr), end_(end) {
      }
    Uint32 id() {
      return id_;
    }
    NdbDictionary::Column::Type type() {
      return type_;
    }
    Uint32 byte_size() {
      return byte_size_;
    }
    Uint32 is_null() {
      return is_null_;
    }
    const char* ptr() {
      return ptr_;
    }
    bool end() {
      return end_;
    }

    Int8 data_int8() {
      return *(Int8*)(ptr_);
    }
    Uint8 data_uint8() {
      return *(Uint8*)(ptr_);
    }
    Int16 data_int16() {
      return *(Int16*)(ptr_);
    }
    Uint16 data_uint16() {
      return *(Uint16*)(ptr_);
    }
    Int32 data_medium();
    Uint32 data_umedium();
    Int32 data_int32() {
      return *(Int32*)(ptr_);
    }
    Uint32 data_uint32() {
      return *(Uint32*)(ptr_);
    }
    Int64 data_int64() {
      return *(Int64*)(ptr_);
    }
    Uint64 data_uint64() {
      return *(Uint64*)(ptr_);
    }
    float data_float() {
      float val;
      memcpy(&val,ptr_,sizeof(val));
      return val;
    }
    double data_double() {
      double val;
      memcpy(&val,ptr_,sizeof(val));
      return val;
    }
    const char* data() {
      return ptr_;
    }

   private:
    Uint32 id_;
    NdbDictionary::Column::Type type_;
    Uint32 byte_size_;
    bool is_null_;
    char* ptr_;
    bool end_;
  };

  class Result {
   public:
    Result(AggResItem* item, bool end) :
      type_(NdbDictionary::Column::Type::Undefined),
      is_null_(true), is_unsigned_(false) {
      data_.val_int64 = 0;
      if (!end) {
        type_ = static_cast<NdbDictionary::Column::Type>(item->type);
        is_null_ = item->is_null;
        data_ = item->value;
        is_unsigned_ = item->is_unsigned;
        if (type_ == NdbDictionary::Column::Bigint && is_unsigned_) {
          type_ = NdbDictionary::Column::Bigunsigned;
        }
      }
      end_ = end;
    }

    NdbDictionary::Column::Type type() {
      return type_;
    }
    bool is_null() {
      return is_null_;
    }
    bool end() {
      return end_;
    }

    Int64 data_int64() {
      return data_.val_int64;
    }
    Uint64 data_uint64() {
      return data_.val_uint64;
    }
    double data_double() {
      return data_.val_double;
    }

    // Phase I.6 (F.2-K.5d-3): payload of a string MIN/MAX result.
    // Decodes the local val_ptr buffer set up by NdbAggregator's
    // resolveStringSlots: `[Uint16 payload_len][Uint16 capacity]
    // [prefix_bytes + payload]`.  Returns a pointer to the payload
    // bytes (past the wire-format prefix) and writes the payload
    // length to *payload_len.  Valid only when type() is one of
    // Char / Varchar / Longvarchar AND is_null() is false.
    const char* data_str(Uint32* payload_len) {
      const char* buf = static_cast<const char*>(data_.val_ptr);
      const Uint16 plen = *reinterpret_cast<const Uint16*>(buf);
      const Uint32 prefix =
          (type_ == NdbDictionary::Column::Char)        ? 0
        : (type_ == NdbDictionary::Column::Varchar)     ? 1
        : 2;  // Longvarchar
      if (payload_len != nullptr) {
        *payload_len = plen;
      }
      return buf + 4 + prefix;
    }

   private:
    NdbDictionary::Column::Type type_;
    bool is_null_;
    bool is_unsigned_;
    DataValue data_;
    bool end_;
  };

  class ResultRecord {
   public:
    ResultRecord(const NdbAggregator* aggregator,
        const GBHashEntry group, const GBHashEntry result, bool end) :
      aggregator_(aggregator), group_records_(group), curr_group_pos_(0),
      curr_gb_col_index_(0),
      result_records_(result), curr_result_pos_(0), end_(end) {
    }
    bool end() {
      return end_;
    }
    Column FetchGroupbyColumn();
    Result FetchAggregationResult();
   private:
    const NdbAggregator* aggregator_;
    GBHashEntry group_records_;
    Uint32 curr_group_pos_;
    Uint32 curr_gb_col_index_;
    GBHashEntry result_records_;
    Uint32 curr_result_pos_;
    bool end_;
  };

  NdbAggregator(const NdbDictionary::Table* table);
  ~NdbAggregator();
  const Uint32* buffer() const {
    return &buffer_[0];
  }
  Uint32 instructions_length() const {
    return instructions_length_;
  }
  Uint32 n_gb_cols() const {
    return n_gb_cols_;
  }
  bool finalized() const {
    return finalized_;
  }
  /* Mark the program as intended for repeated execution (RonSQL /
   * prepared statements): Finalize() then sets AGG_PROG_FLAG_REUSABLE
   * in prog[3] and the data node pins the JIT-compiled form in its
   * reuse cache, so re-sending the identical program skips
   * recompilation. Call before Finalize(); default off. */
  void set_reusable_program(bool v) {
    reusable_program_ = v;
  }
  bool finished() const {
    return finished_;
  }
  const AggregationError& GetError() {
    return error_;
  }
  const NdbTableImpl* table_impl() const {
    return table_impl_;
  }
  bool disk_columns() const {
    return disk_columns_;
  }
  // True if any LoadColumn encoded a column type > 31 (DATETIME2 /
  // TIMESTAMP2), which sets bit 20 in the kOpLoadCol instruction.  Such a
  // program must only be sent to data nodes that decode the 6-bit type field
  // (ndbd_support_agg_wide_type); the scan-send path checks this.
  bool uses_wide_type() const {
    return uses_wide_type_;
  }
  // True if a GROUP BY key is a SUBSTRING of its column (GroupBySubstr,
  // or a program with kOpGroupKeySubstr words given to initForResults).
  // Such a program must only be sent to data nodes with
  // ndbd_support_substr_pushdown: a scan and a primary-key read with it
  // fail with error 4576 otherwise.
  bool uses_group_key_substr() const {
    return uses_group_key_substr_;
  }
  // True if a GROUP BY key is a part of the date in its column
  // (GroupByExtract, or a program with kOpGroupKeyExtract words given
  // to initForResults).  Such a program must only be sent to data nodes
  // with ndbd_support_group_key_extract: a scan and a primary-key read
  // with it fail with error 4580 otherwise.
  bool uses_group_key_extract() const {
    return uses_group_key_extract_;
  }

  /* The bytes of a result record that holds one group whose strings are
   * short: the result and group headers, the GROUP BY key and the
   * values, with every variable-length string (VARCHAR / VARBINARY,
   * long or not) of a GROUP BY column or a string MIN / MAX counted at
   * most kTypicalStringBytes past its length prefix, and every other
   * column at its declared size.  Set by Finalize().  A receive buffer
   * sized from it mostly fits a record of one group; a larger record
   * grows the buffer (NdbReceiver::storeAggRecord,
   * NdbRecAttr::receive_agg_record). */
  Uint32 typical_record_bytes() const {
    return typical_record_bytes_;
  }
  /* The length assumed for a variable-length string by
   * typical_record_bytes(), in bytes.  Declared sizes are generous
   * (VARCHAR(255) in utf8mb4 is 1020 bytes) while most stored values,
   * names, codes and identifiers, are a few dozen bytes; a string
   * MIN / MAX keeps one stored value.  A longer value costs one growth
   * of a receive buffer, while sizing every buffer at the declared size
   * costs that memory for every receiver of every scan. */
  static constexpr Uint32 kTypicalStringBytes = 64;

  /**
   * Single-row CTE projection mode (cte_single_row_kernel_plan.md):
   * the program declares every projected column as a GROUP BY column
   * and carries ZERO aggregate slots — the materialized "group" IS the
   * row.  Finalize() then accepts n_agg_results == 0 (normally
   * kErrEmptyAggResult).  Only meaningful for a program passed to
   * NdbQueryBuilder::defineCte() together with the CTE_SINGLE_ROW
   * flag; the kernel stores the row as a key-only group record.
   */
  void SetSingleRowMode() {
    single_row_mode_ = true;
  }
  bool single_row_mode() const {
    return single_row_mode_;
  }

  /**
   * Initialize this aggregator for receiving results, given a program buffer.
   * Reads the program header to set n_gb_cols, n_agg_results, and allocates
   * the scalar result slots if needed. Must be called before ProcessRes()
   * when the aggregator was not built with GroupBy/Sum/etc. calls.
   *
   * @param gbColumns  Optional array of NdbDictionary::Column pointers for
   *                   each GROUP BY column (local and linked).  Provides full
   *                   column metadata (type, precision, charset, etc.) to
   *                   FetchGroupbyColumn().  May be nullptr for backward
   *                   compatibility (falls back to leaf table lookup).
   * @param nGbColumns Number of entries in gbColumns array.
   */
  void initForResults(const Uint32 *programBuffer, Uint32 programLen,
                      const NdbDictionary::Column *const *gbColumns = nullptr,
                      Uint32 nGbColumns = 0,
                      const NdbDictionary::Column *const *aggColumns = nullptr,
                      Uint32 nAggColumns = 0);

  const NdbDictionary::Column *const *gb_columns() const {
    return gb_columns_;
  }
  const NdbDictionary::Column *const *agg_columns() const {
    return agg_columns_;
  }

  // Returns the number of Uint32 words consumed on success, or a
  // negative NDB error code on failure. Callers must stop processing
  // results on failure and report the error through the scan/query.
  Int32 ProcessRes(char* buf);

  // Merges one partial result that was not received from a data node --
  // e.g. one row aggregated in the RonSQL layer (RONDB-1124 WP-J J5) --
  // exactly as ProcessRes merges a partial read from the wire.
  // gb_key / gb_len is the group key in the wire's group-by encoding (a
  // multiple of 4 bytes), or nullptr / 0 when there is no GROUP BY.
  // items holds one AggResItem per aggregate slot; a non-NULL string
  // slot's val_ptr points to a caller-owned buffer laid out as
  // [Uint16 payload_len][Uint16 capacity][length prefix + payload], which
  // the aggregator copies.  Returns 0, or the positive NDB error code of a
  // failed merge (1860, SUM out of range); as after a failed ProcessRes,
  // the result must then be abandoned.
  Int32 MergeLocalGroup(const char* gb_key, Uint32 gb_len,
                        const AggResItem* items);

  bool LoadColumn(const char* name, Uint32 reg_id);
  bool LoadColumn(Int32 col_id, Uint32 reg_id);
  bool LoadLinkedColumn(Uint32 position, Uint32 reg_id,
                        const NdbDictionary::Column *col);
  bool LoadUint64(Uint64 value, Uint32 reg_id);
  bool LoadInt64(Int64 value, Uint32 reg_id);
  bool LoadDouble(double value, Uint32 reg_id);
  bool Mov(Uint32 reg_1, Uint32 reg_2);
  /* reg_1 = reg_1 op reg_2.  A register holds at most 8 bytes, so one
   * loaded from a CHAR, VARCHAR or LONGVARCHAR column holds no value
   * arithmetic can use (only MIN, MAX and COUNT read it).  These refuse,
   * with kErrStringArithmetic, a register whose last load in program
   * order (LoadColumn, LoadLinkedColumn, or Mov of such a register) is a
   * string, as Sum, Avg and RepeatAgg of SUM / AVG refuse it with
   * kErrUnsupportedStringOperation.  They do not follow the CASE arms
   * (EmbeddedInterp, Skip): the data node still refuses a program in
   * which a string may reach arithmetic on some path. */
  bool Add(Uint32 reg_1, Uint32 reg_2);
  bool Minus(Uint32 reg_1, Uint32 reg_2);
  bool Mul(Uint32 reg_1, Uint32 reg_2);
  bool Div(Uint32 reg_1, Uint32 reg_2);
  bool DivInt(Uint32 reg_1, Uint32 reg_2);
  bool Mod(Uint32 reg_1, Uint32 reg_2);

  bool Sum(Uint32 agg_id, Uint32 reg_id);
  bool Max(Uint32 agg_id, Uint32 reg_id);
  bool Min(Uint32 agg_id, Uint32 reg_id);
  bool Count(Uint32 agg_id, Uint32 reg_id);
  /* AVG(x): one visible DOUBLE result slot; the kernel carries a
   * hidden SUM/COUNT pair through merge + CTE redistribute and divides
   * on the owner at CTE_READY (count == 0 => NULL).  CTE aggregators
   * only in v1 — see cte_avg_plan.md. */
  bool Avg(Uint32 agg_id, Uint32 reg_id);
  /* ORDER BY / LIMIT trailer for CTE aggregation programs: the owner
   * node selects the top-Limit(n) groups under the OrderBy spec after
   * the CTE redistribute (cte_orderby_limit_plan.md).  Declarative —
   * no per-row cost. */
  bool OrderBy(Uint32 idx, bool is_agg_result, bool descending);
  bool Limit(Uint32 n);
  /* Empty-group trailer for a grouped CTE aggregation program: the
   * owner node erases every group whose COUNT in slot agg_id (a Count()
   * slot) is 0 after the CTE redistribute.  Declarative — no per-row
   * cost. */
  bool DropZeroCountGroups(Uint32 agg_id);

  bool GroupBy(const char* name);
  bool GroupBy(Int32 col_id);
  bool GroupByLinked(Uint32 position, const NdbDictionary::Column *parentCol);
  /* GROUP BY SUBSTRING(column, pos [, len]).  pos is the position of
   * the first character, from 1, and len the number of characters, 0
   * for all up to the end of the value; both are at most 65535.  The
   * column is a CHAR, VARCHAR or LONGVARCHAR with a character set
   * (kErrSubstrColumn otherwise).  The key is the string MySQL's
   * SUBSTRING returns: positions count characters, a CHAR value loses
   * its trailing pad first, a position past the value gives the empty
   * string and a NULL column a NULL key.  Rows group under the column's
   * collation.  FetchGroupbyColumn() returns the key as a Varchar, or a
   * Longvarchar when it can be longer than 255 bytes
   * (NdbSqlUtil::substr_result_type), with the id of the column.
   * The words that tell the data node are added by Finalize().  Needs
   * data nodes with ndbd_support_substr_pushdown (error 4576).
   * GroupByLinkedSubstr is the same for a column of a parent table of a
   * pushed join, at `position` of the linked projection, as
   * GroupByLinked.  Not supported in a CTE: NdbQueryBuilder::defineCte
   * refuses such a program, since the columns of a CTE are typed from
   * the columns its body groups by. */
  bool GroupBySubstr(const char* name, Uint32 pos, Uint32 len);
  bool GroupBySubstr(Int32 col_id, Uint32 pos, Uint32 len);
  bool GroupByLinkedSubstr(Uint32 position,
                           const NdbDictionary::Column *parentCol,
                           Uint32 pos, Uint32 len);
  /* GROUP BY EXTRACT(unit FROM column) (RONDB-1124).  unit is
   * AGG_GB_EXTRACT_YEAR, the only one (kErrExtractUnit otherwise), and
   * the column a DATE (kErrExtractColumn otherwise).  The key is the
   * year MySQL's EXTRACT returns, from 0 to 9999, and NULL for a NULL
   * column.  FetchGroupbyColumn() returns it as an Unsigned of four
   * bytes, with the id of the column.  The column and a part of it can
   * both be keys of one program.
   * The word that tells the data node is added by Finalize().  Needs
   * data nodes with ndbd_support_group_key_extract (error 4580).
   * GroupByLinkedExtract is the same for a column of a parent table of
   * a pushed join, at `position` of the linked projection, as
   * GroupByLinked.  Not supported in a CTE, for the reason given at
   * GroupBySubstr. */
  bool GroupByExtract(const char* name, Uint32 unit);
  bool GroupByExtract(Int32 col_id, Uint32 unit);
  bool GroupByLinkedExtract(Uint32 position,
                            const NdbDictionary::Column *parentCol,
                            Uint32 unit);

  // Embedded interpreter support for CASE expressions
  bool EmbeddedInterp(Uint32 embedded_length);
  bool EmitEmbeddedWord(Uint32 word);
  bool Skip(Uint32 skip_count);
  bool SetRegNull(Uint32 reg_id);
  bool RepeatAgg(Uint32 agg_id, Uint32 reg_id);

  bool Finalize();

  void PrepareResults();
  ResultRecord FetchResultRecord();

  // GROUP BY groups merged so far, in arrival order (FetchResultRecord
  // returns them in GROUP BY key order after PrepareResults).  Group i's
  // key is group_key(i) and its AggResItem array group_result(i).
  Uint32 n_groups() const {
    return static_cast<Uint32>(groups_.size());
  }
  GBHashEntry group_key(Uint32 i) const {
    return GBHashEntry{groups_[i].rec, groups_[i].key_len};
  }
  GBHashEntry group_result(Uint32 i) const {
    return GBHashEntry{groups_[i].rec + groups_[i].key_len,
                       groups_[i].aggs_len};
  }

  class VectorSearchResult {
   #define MAX_N 20
   public:
    VectorSearchResult(double distance, int n_columns, NdbRecAttr** src)
      : distance_(distance), n_columns_(n_columns) {
      for (int i = 0; i < MAX_N; i++) {
        attrs_[i] = nullptr;
        if (i < n_columns) {
          attrs_[i] = (src[i])->clone();
        }
      }
    }
    ~VectorSearchResult() {
      for (int i = 0; i < MAX_N; i++) {
        if (attrs_[i] != nullptr) {
          delete attrs_[i];
          attrs_[i] = nullptr;
        }
      }
    }
    double distance_;
    int n_columns_;
    NdbRecAttr* attrs_[MAX_N];
  };

  struct ByDistance {
    bool operator()(const VectorSearchResult* lhs, const VectorSearchResult* rhs) {
      return lhs->distance_ < rhs->distance_ ? true : false;
    }
  };


  bool VectorSearch(const char* name, const float* vec, Uint32 dims,
                    Uint32 top_n);
  bool VecProcessRes(NdbRecAttr** userAttrs, Uint32 n_userAttrs,
                     NdbRecAttr* vecDistanceAttr);
  bool VecPrepareResults(NdbRecAttr** userAttrs, Uint32 n_userAttrs);
  bool VecFetchNextResult();

  enum Type {
    kAggregation = 0,
    kVectorSearch
  };
  Type type() {
    return type_;
  }

 private:
  bool TypeSupported(NdbDictionary::Column::Type type);
  bool isStringType(Uint32 type) const;
  bool isTemporalType(Uint32 type) const;
  void clearStringSlot(AggResItem *slot) const;
  void assignStringSlot(AggResItem *dst, const AggResItem *src) const;
  int compareStringSlots(const AggResItem *lhs,
                         const AggResItem *rhs,
                         Uint32 agg_id) const;
  void mergeStringSlot(AggResItem *dst,
                       const AggResItem *src,
                       Uint32 agg_id);
  // The per-slot merges shared by ProcessRes and MergeLocalGroup: a
  // partial `src` into one existing group's slots, and into the scalar
  // agg_results_.  `owned_src` is `src` when its string val_ptrs were
  // allocated for this merge (resolveStringSlots, copyStringSlots) and
  // nullptr otherwise; string buffers the merge did not take over are
  // released.  Return 0 or the NDB error code of a failed numeric merge.
  Int32 mergeGroupSlots(AggResItem* dst, const AggResItem* src,
                        AggResItem* owned_src);
  Int32 mergeScalarSlots(const AggResItem* src, AggResItem* owned_src);
  // RONDB-831: a new group's COUNT slots start at 0, never NULL.
  void fixupCountSlots(AggResItem* slots) const;

  /* GROUP BY merge (F24).  A hash index over groups_, with the equality
   * of the GBHashEntryCmp the groups are later sorted by: gb_cmp_ is
   * &gb_cmp_ctx_ once Finalize or initForResults has set it up from the
   * GROUP BY columns (setupGroupByCompare), nullptr (binary comparison)
   * without GROUP BY. */
  void setupGroupByCompare();
  Uint64 hashGroupKey(const char* key, Uint32 key_len) const;
  bool groupKeysEqual(const char* k1, Uint32 len1,
                      const char* k2, Uint32 len2) const;
  // The group's AggResItem array, or nullptr when the key is new.  When
  // found, *group_key (if given) is the group's stored key.
  AggResItem* findGroup(const char* key, Uint32 key_len, Uint64 hash,
                        char** group_key = nullptr) const;
  // A partial with key `key` merges into the group whose stored key is
  // `group_key`: a FLOAT / DOUBLE -0.0 there becomes the partial's 0.0.
  void preferPositiveZero(char* group_key, const char* key) const;
  // Adds a group whose record `rec` (key, then slots) this aggregator owns.
  void insertGroup(char* rec, Uint32 key_len, Uint32 aggs_len, Uint64 hash);
  void growGroupIndex();
  void freeUntransferredStrings(AggResItem* owned,
                                const AggResItem* dst) const;
  const NdbTableImpl* table_impl_;
  Uint32 buffer_[MAX_VEC_SEARCH_PROGRAM_WORD_SIZE];

  /* Column definitions for each GROUP BY column.  For local columns this
   * points into the child table's dictionary entry; for linked columns
   * (from a parent/grandparent) it points into that ancestor table's
   * dictionary entry.  Set during GroupBy()/GroupByLinked() on the build
   * side and transferred through NdbQueryOptions to the result-side
   * aggregator via initForResults(). */
  const NdbDictionary::Column *gb_columns_[MAX_AGG_N_GROUPBY_COLS];
  const NdbDictionary::Column *reg_columns_[kRegTotal];
  const NdbDictionary::Column *agg_columns_[MAX_AGG_N_RESULTS];
  /* A string MIN / MAX over a CASE: the largest declared size in bytes
   * of the column of an arm after the first (RepeatAgg), 0 if none.
   * agg_columns_ keeps the first arm's column. */
  Uint32 agg_arm_bytes_[MAX_AGG_N_RESULTS];
  Uint32 reg_types_[kRegTotal];

  /* GroupBySubstr: the key of GROUP BY column i is SUBSTRING(column,
   * gb_substr_pos_[i] [, gb_substr_len_[i]]).  A position 0 is a key
   * that is the column, a length 0 a substring to the end.
   * gb_columns_[i] stays the column. */
  Uint16 gb_substr_pos_[MAX_AGG_N_GROUPBY_COLS];
  Uint16 gb_substr_len_[MAX_AGG_N_GROUPBY_COLS];
  bool uses_group_key_substr_;
  bool gb_substr_words_added_;  // Finalize() has written the words
  /* GroupByExtract: the key of GROUP BY column i is the part
   * gb_extract_unit_[i] of the date in the column, or the column when
   * it is AGG_GB_EXTRACT_NONE.  gb_columns_[i] stays the column. */
  Uint16 gb_extract_unit_[MAX_AGG_N_GROUPBY_COLS];
  bool uses_group_key_extract_;
  bool gb_extract_words_added_;  // Finalize() has written the words

  Uint32 n_gb_cols_;
  Uint32 gb_col_ids_[MAX_AGG_N_GROUPBY_COLS];
  GBCmpContext gb_cmp_ctx_;
  Uint32 n_agg_results_;
  AggResItem* agg_results_;
  Uint32 agg_ops_[MAX_AGG_N_RESULTS];

  /* GROUP BY groups (F24).  ProcessRes / MergeLocalGroup merge every
   * per-fragment partial into these: groups_ in arrival order, each one
   * record `rec` holding the key and then the AggResItem slots;
   * group_slots_ an open-addressing index over them, a slot being 0
   * (empty) or (hash tag << 32 | group number + 1); result_order_ the
   * group numbers in GBHashEntryCmp order, built by PrepareResults.
   * This replaced a std::map, whose ordered inserts cost ~17 key
   * comparisons per partial with 150 k groups. */
  struct MergeGroup {
    char* rec;
    Uint32 key_len;
    Uint32 aggs_len;
    Uint64 hash;
  };
  std::vector<MergeGroup> groups_;
  std::vector<Uint64> group_slots_;
  std::vector<Uint32> result_order_;
  Uint32 result_pos_;
  GBCmpContext* gb_cmp_;
  bool gb_float_keys_;  // a GROUP BY column is FLOAT or DOUBLE

  // Phase I.6 (F.2-K.5d): for AGG_CHAR_RESULT wire results, walk the
  // appended string-payload region and replace each string slot's
  // val_ptr (zero on the wire) with a freshly-allocated local buffer
  // mirroring the kernel layout `[Uint16 payload_len][Uint16
  // capacity][prefix+payload]`.  The buffer is owned by the
  // aggregator and freed by freeStringSlots when the slot's group
  // is released (destructor).
  static void resolveStringSlots(AggResItem* slots, Uint32 n_slots,
                                  const char* appended_region);

  // Phase I.6 (F.2-K.5d): release string val_ptr buffers attached to
  // a slot array (scalar agg_results_ or one group's AggResItem
  // array within an agg_rec block).  Cheap no-op for non-string
  // slots and null string slots.
  static void freeStringSlots(AggResItem* slots, Uint32 n_slots);

  // MergeLocalGroup: replace each non-NULL string slot's caller-owned
  // val_ptr with a copy in the resolveStringSlots layout, owned by the
  // aggregator like a wire result's; NULL string slots get nullptr.
  static void copyStringSlots(AggResItem* slots, Uint32 n_slots);

  bool finalized_;
  bool finished_;
  bool reusable_program_;
  Uint32 curr_prog_pos_;
  Uint32 instructions_length_;

  AggregationError error_;
  void SetError(Uint32 err_no) {
    error_ = g_errors_[err_no];
  }
  bool CheckRegs(Uint32 reg_1, Uint32 reg_2);
  // CheckRegs, and kErrStringArithmetic when the last load into either
  // register is a string.
  bool CheckArithmetic(Uint32 reg_1, Uint32 reg_2);
  bool CheckAggAndReg(Uint32 agg_id, Uint32 reg_id);
  // False, with kErrTooBigProgram, when `words` more program words do not
  // fit in buffer_.
  bool HasRoom(Uint32 words);
  // False, with kErrTooManyGroupbyCols, when no GROUP BY column can be
  // added; else HasRoom(1).
  bool HasGroupByRoom();
  bool result_record_fetched_;
  /* GROUP BY key bytes of one group in a result record (an
   * AttributeHeader and the padded value of each column): at the
   * declared sizes, and as typical_record_bytes() counts them. */
  Uint32 gb_key_bytes_;
  Uint32 gb_key_bytes_typical_;
  Uint32 typical_record_bytes_;
  /* A GROUP BY key of type `type` and a declared size of `declared`
   * bytes, length prefix included. */
  void addGroupByKeyBytes(Uint32 type, Uint32 declared);
  /* The type and the declared size in bytes, length prefix included, of
   * GROUP BY key i, whose column gb_columns_[i] is known: those of the
   * column, of the SUBSTRING of it (GroupBySubstr) or of the part of
   * its date (GroupByExtract). */
  void groupByKeyType(Uint32 i, Uint32* type, Uint32* declared) const;
  // col_id is the id in the GROUP BY word: the attribute id of a column
  // of the table, or a linked position with AGG_LINKED_COL_FLAG.
  bool groupBySubstrColumn(const NdbDictionary::Column* col, Uint32 col_id,
                           Uint32 pos, Uint32 len);
  bool groupByExtractColumn(const NdbDictionary::Column* col, Uint32 col_id,
                            Uint32 unit);
  bool disk_columns_;
  bool uses_wide_type_;   // any LoadColumn type > 31 (DATETIME2/TIMESTAMP2)
  bool single_row_mode_;  // single-row CTE projection program: GROUP BY
                          // columns only, zero aggregate slots allowed

  // Vector Search
  Uint32 vec_top_n_;
  std::priority_queue<VectorSearchResult*,
    std::vector<VectorSearchResult*>,
    ByDistance>* vec_result_;

  std::vector<VectorSearchResult*> vec_result_final_;
  NdbRecAttr** userAttrs_;
  Uint32 n_userAttrs_;
  bool results_prepared_;
  Uint32 results_left_;
  Type type_;
};
#endif  // NDBAGGREGATOR_H_
