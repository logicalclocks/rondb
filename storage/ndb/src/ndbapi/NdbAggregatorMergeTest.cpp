/*
 * Copyright (c) 2026, 2026, Hopsworks and/or its affiliates.
 *
 * This program is free software; you can redistribute it and/or modify
 * it under the terms of the GNU General Public License, version 2.0,
 * as published by the Free Software Foundation.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
 * GNU General Public License, version 2.0, for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301 USA
 */

#include <ndb_global.h>
#include <mysql/strings/m_ctype.h>
#include <NdbAggregator.hpp>
#include "NdbDictionaryImpl.hpp"
#include <kernel/AttributeHeader.hpp>

#include <algorithm>
#include <cmath>
#include <cstdio>
#include <cstring>
#include <vector>

#define CHECK(condition)                                                \
  do {                                                                  \
    if (!(condition)) {                                                 \
      fprintf(stderr, "FAIL line %d: %s\n", __LINE__, #condition);        \
      return false;                                                     \
    }                                                                   \
  } while (0)

/* One wire record: MIN(string), SUM(BIGINT), MAX(string), optionally
 * grouped by one INT key. Both strings have one payload byte. */
static std::vector<Uint32>
makePacket(bool grouped, Uint32 stringType, bool nullStrings,
           char before, char after, Int64 number) {
  const Uint32 keyBytes = grouped ? 8 : 0;
  AggResItem slots[3] = {};
  slots[0].type = slots[2].type = stringType;
  slots[0].is_null = slots[2].is_null = nullStrings;
  slots[1].type = NDB_TYPE_BIGINT;
  slots[1].value.val_int64 = number;

  std::vector<Uint32> words(4 + keyBytes / 4 + sizeof(slots) / 4, 0);
  words[0] = AttributeHeader(AttributeHeader::AGG_CHAR_RESULT, 0).m_value;
  words[1] = (Uint32(grouped) << 16) | 3;
  words[2] = 1;
  if (grouped) {
    words[4] = AttributeHeader(0, sizeof(Int32)).m_value;
    words[5] = 7;
  }
  memcpy(words.data() + 4 + keyBytes / 4, slots, sizeof(slots));
  if (!nullStrings) {
    const Uint32 prefix = stringType == NDB_TYPE_CHAR ? 0 :
                          stringType == NDB_TYPE_VARCHAR ? 1 : 2;
    for (char value : {before, after}) {
      unsigned char bytes[4] = {};
      if (prefix != 0) bytes[0] = 1;
      bytes[prefix] = static_cast<unsigned char>(value);
      Uint32 payload;
      memcpy(&payload, bytes, sizeof(payload));
      words.push_back(prefix + 1);
      words.push_back(payload);
    }
  }
  const Uint32 valueBytes = (words.size() - 4) * 4 - keyBytes;
  words[3] = (keyBytes << 16) | valueBytes;
  return words;
}

static bool checkString(NdbAggregator::Result value, char expected) {
  CHECK(!value.end() && !value.is_null());
  CHECK(value.type() == NdbDictionary::Column::Char ||
        value.type() == NdbDictionary::Column::Varchar ||
        value.type() == NdbDictionary::Column::Longvarchar);
  Uint32 length = 0;
  const char *text = value.data_str(&length);
  CHECK(length == 1 && text[0] == expected);
  return true;
}

static bool runCase(bool grouped, Uint32 stringType, Uint32 ownershipCase) {
  /* Case 0 replaces the first string, case 1 retains it, and case 2
   * transfers a first non-NULL string into the accumulator. The trailing
   * string is decoded but not visited when SUM fails. */
  const bool nullSeed = ownershipCase == 2;
  const char before = ownershipCase == 1 ? 'z' : 'a';
  NdbDictionary::Column stringColumn("s");
  stringColumn.setType(
      static_cast<NdbDictionary::Column::Type>(stringType));
  stringColumn.setLength(stringType == NDB_TYPE_LONGVARCHAR ? 300 : 8);
  stringColumn.setCharset(&my_charset_bin);
  const NdbDictionary::Column *columns[] = {
    &stringColumn, nullptr, &stringColumn
  };

  std::vector<Uint32> program(8 + Uint32(grouped) + 3, 0);
  program[1] = (Uint32(grouped) << 16) | 3;
  if (grouped) program[8] = NDB_TYPE_INT;
  const Uint32 instructions = 8 + Uint32(grouped);
  program[instructions] = Uint32(kOpMin) << 26;
  program[instructions + 1] = (Uint32(kOpSum) << 26) | 1;
  program[instructions + 2] = (Uint32(kOpMax) << 26) | 2;

  auto seed = makePacket(grouped, stringType, nullSeed, 'm', 'm', INT64_MAX);
  auto contribution = makePacket(grouped, stringType, false, before, 'z', 1);

  {
    NdbAggregator agg(nullptr);
    agg.initForResults(program.data(), program.size(), nullptr, 0, columns, 3);
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(seed.data())) ==
          static_cast<Int32>(seed.size()));
    const Int32 result =
        agg.ProcessRes(reinterpret_cast<char*>(contribution.data()));
    CHECK(result == -1860);
    CHECK(!agg.finished());
    /* Destruction must free transferred strings exactly once. Run this
     * test with ASan/LSan to also check the untransferred temporary strings
     * released by ProcessRes, including the unvisited trailing slot. */
  }

  /* In-range values must still merge successfully. A fresh aggregator
   * also verifies recovery after failure/destruction. */
  seed = makePacket(grouped, stringType, nullSeed, 'm', 'm', 10);
  contribution = makePacket(grouped, stringType, false, before, 'z', 20);
  {
    NdbAggregator agg(nullptr);
    agg.initForResults(program.data(), program.size(), nullptr, 0, columns, 3);
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(seed.data())) ==
          static_cast<Int32>(seed.size()));
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(contribution.data())) ==
          static_cast<Int32>(contribution.size()));
    agg.PrepareResults();
    auto row = agg.FetchResultRecord();
    CHECK(!row.end());
    CHECK(checkString(row.FetchAggregationResult(),
                      ownershipCase == 1 ? 'm' : 'a'));
    auto sum = row.FetchAggregationResult();
    CHECK(!sum.end() && !sum.is_null());
    CHECK(sum.type() == NdbDictionary::Column::Bigint);
    CHECK(sum.data_int64() == 30);
    CHECK(checkString(row.FetchAggregationResult(), 'z'));
    CHECK(row.FetchAggregationResult().end());
    CHECK(agg.FetchResultRecord().end());
  }
  return true;
}

static AggResItem signedSlot(Int64 value) {
  AggResItem slot = {};
  slot.type = NDB_TYPE_BIGINT;
  slot.value.val_int64 = value;
  return slot;
}

static AggResItem unsignedSlot(Uint64 value) {
  AggResItem slot = {};
  slot.type = NDB_TYPE_BIGINT;
  slot.is_unsigned = true;
  slot.value.val_uint64 = value;
  return slot;
}

static AggResItem doubleSlot(double value) {
  AggResItem slot = {};
  slot.type = NDB_TYPE_DOUBLE;
  slot.value.val_double = value;
  return slot;
}

static bool checkValue(NdbAggregator::Result actual, AggResItem expected) {
  NdbAggregator::Result wanted(&expected, false);
  CHECK(!actual.end() && !actual.is_null());
  CHECK(actual.type() == wanted.type());
  if (expected.type == NDB_TYPE_DOUBLE)
    CHECK(actual.data_double() == expected.value.val_double);
  else if (expected.is_unsigned)
    CHECK(actual.data_uint64() == expected.value.val_uint64);
  else
    CHECK(actual.data_int64() == expected.value.val_int64);
  return true;
}

static std::vector<Uint32>
makeNumericPacket(bool grouped, const AggResItem& slot) {
  const Uint32 keyBytes = grouped ? 8 : 0;
  std::vector<Uint32> words(4 + keyBytes / 4 + sizeof(slot) / 4, 0);
  words[0] = AttributeHeader(AttributeHeader::AGG_RESULT, 0).m_value;
  words[1] = (Uint32(grouped) << 16) | 1;
  words[2] = 1;
  words[3] = (keyBytes << 16) | sizeof(slot);
  if (grouped) {
    words[4] = AttributeHeader(0, sizeof(Int32)).m_value;
    words[5] = 7;
  }
  memcpy(words.data() + 4 + keyBytes / 4, &slot, sizeof(slot));
  return words;
}

static bool runNumericCase(AggResItem left, AggResItem right,
                           AggResItem expected, bool overflow,
                           Uint32 op, bool grouped) {
  // Check the shared kernel/API helper, including no mutation on failure.
  AggResItem merged = left;
  CHECK(aggMergeNumericSlot(&merged, right, op) == (overflow ? 1860 : 0));
  CHECK(checkValue(NdbAggregator::Result(&merged, false),
                   overflow ? left : expected));

  std::vector<Uint32> program(9 + Uint32(grouped), 0);
  program[1] = (Uint32(grouped) << 16) | 1;
  if (grouped) program[8] = NDB_TYPE_INT;
  program[8 + Uint32(grouped)] = op << 26;
  auto seed = makeNumericPacket(grouped, left);
  auto contribution = makeNumericPacket(grouped, right);
  NdbAggregator agg(nullptr);
  agg.initForResults(program.data(), program.size());
  CHECK(agg.ProcessRes(reinterpret_cast<char*>(seed.data())) ==
        static_cast<Int32>(seed.size()));
  const Int32 result =
      agg.ProcessRes(reinterpret_cast<char*>(contribution.data()));
  if (overflow) {
    CHECK(result == -1860);
    CHECK(!agg.finished());
  } else {
    CHECK(result == static_cast<Int32>(contribution.size()));
    agg.PrepareResults();
    auto row = agg.FetchResultRecord();
    CHECK(!row.end());
    CHECK(checkValue(row.FetchAggregationResult(), expected));
    CHECK(row.FetchAggregationResult().end());
    CHECK(agg.FetchResultRecord().end());
  }
  return true;
}

static bool runNumericCases() {
  const auto S = signedSlot;
  const auto U = unsignedSlot;
  const auto D = doubleSlot;
  const Uint64 highBit = Uint64(1) << 63;
  struct Case {
    AggResItem left, right, expected;
    bool overflow = false;
  };
  const Case cases[] = {
    {S(INT64_MAX), S(1), {}, true},
    {S(INT64_MIN), S(-1), {}, true},
    {S(INT64_MAX), S(INT64_MAX), {}, true},
    {S(INT64_MIN), S(INT64_MIN), {}, true},
    {S(INT64_MAX - 1), S(1), S(INT64_MAX)},
    {S(INT64_MIN + 1), S(-1), S(INT64_MIN)},
    {S(INT64_MIN), S(INT64_MAX), S(-1)},
    {S(INT64_MAX), S(0), S(INT64_MAX)},
    {S(INT64_MIN), S(0), S(INT64_MIN)},
    {U(UINT64_MAX), U(1), {}, true},
    {U(UINT64_MAX), U(UINT64_MAX), {}, true},
    {U(UINT64_MAX - 1), U(1), U(UINT64_MAX)},
    {U(UINT64_MAX), U(0), U(UINT64_MAX)},
    {U(highBit), U(highBit), {}, true},
    {U(UINT64_MAX), S(1), {}, true},
    {U(UINT64_MAX - 1), S(1), U(UINT64_MAX)},
    {U(1), S(INT64_MAX), U(highBit)},
    {U(0), S(-1), {}, true},
    {U(1), S(-2), {}, true},
    {U(1), S(-1), U(0)},
    {U(2), S(-1), U(1)},
    {U(highBit - 1), S(INT64_MIN), {}, true},
    {U(highBit), S(INT64_MIN), U(0)},
    {U(UINT64_MAX), S(INT64_MIN), U(INT64_MAX)},
    {U(UINT64_MAX), S(-1), U(UINT64_MAX - 1)},
    {U(UINT64_MAX), S(0), U(UINT64_MAX)},
    {U(0), S(0), U(0)},
    {D(1.5), D(2.25), D(3.75)},
    {D(0.5), S(-2), D(-1.5)},
    {D(0.5), U(2), D(2.5)},
  };
  Uint32 index = 0;
  for (const auto& c : cases) {
    for (bool reverse : {false, true}) {
      for (bool grouped : {false, true}) {
        for (Uint32 op : {Uint32(kOpSum), Uint32(kOpSumBigint),
                          Uint32(kOpSumDouble)}) {
          if (!runNumericCase(reverse ? c.right : c.left,
                              reverse ? c.left : c.right,
                              c.expected, c.overflow, op, grouped)) {
            fprintf(stderr, "numeric case=%u reverse=%u grouped=%u op=%u\n",
                    index, unsigned(reverse), unsigned(grouped), op);
            return false;
          }
        }
      }
    }
    index++;
  }
  return true;
}

/* A synthetic column whose values take `bytes` bytes, length prefix
 * included, as Finalize counts them.  Synthetic dictionary sizes avoid
 * needing a cluster. */
static void setColumn(NdbColumnImpl &column, NdbDictionary::Column::Type type,
                      Uint32 bytes) {
  column.setType(type);
  if (type == NdbDictionary::Column::Char ||
      type == NdbDictionary::Column::Varchar ||
      type == NdbDictionary::Column::Longvarchar) {
    column.setCharset(&my_charset_bin);
  }
  column.m_attrSize = 1;
  column.m_arraySize = bytes;
}

static Uint32 padded(Uint32 bytes) { return (bytes + 3) & ~3U; }

static bool runResultSizeCases() {
  /* A group's values (16-byte slots, then a length word and the padded
   * value of each string MIN / MAX, at the declared size) and its GROUP
   * BY key (an AttributeHeader and the padded value of each column) may
   * each take up to 0xFFFF bytes, the 16-bit lengths of a result record.
   * Groups over the 16 KB batch target are accepted: the API's receive
   * buffers grow to their records.  0xFFFC is the largest multiple of 4
   * that fits. */
  const Uint32 sizes[] = {12 * 1024, 16 * 1024 + 4, 32 * 1024,
                          MAX_AGG_GROUP_VALUE_BYTES - 3,
                          MAX_AGG_GROUP_VALUE_BYTES + 1};
  for (Uint32 bytes : sizes) {
    const bool fits = bytes <= MAX_AGG_GROUP_VALUE_BYTES;
    // The values: one string MIN or MAX.
    for (Uint32 op : {Uint32(kOpMin), Uint32(kOpMax)}) {
      NdbColumnImpl column;
      setColumn(column, NdbDictionary::Column::Longvarchar,
                bytes - sizeof(AggResItem) - sizeof(Uint32));
      NdbAggregator agg(nullptr);
      CHECK(agg.LoadLinkedColumn(0, 0, &column));
      CHECK(op == kOpMin ? agg.Min(0, 0) : agg.Max(0, 0));
      const bool accepted = agg.Finalize();
      CHECK(accepted == fits);
      if (!accepted) CHECK(agg.GetError().errno_ == kErrTooBigResult);
    }
    // The GROUP BY key: one string column, with a COUNT.
    NdbColumnImpl key;
    setColumn(key, NdbDictionary::Column::Longvarchar,
              bytes - sizeof(Uint32));
    NdbAggregator agg(nullptr);
    CHECK(agg.GroupByLinked(0, &key));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    const bool accepted = agg.Finalize();
    CHECK(accepted == (bytes <= MAX_AGG_GROUP_KEY_BYTES));
    if (!accepted) CHECK(agg.GetError().errno_ == kErrTooBigGroupKey);
  }

  // Two GROUP BY columns that each fit, but not together.
  {
    NdbColumnImpl key;
    setColumn(key, NdbDictionary::Column::Longvarchar, 33000);
    NdbAggregator agg(nullptr);
    CHECK(agg.GroupByLinked(0, &key));
    CHECK(agg.GroupByLinked(1, &key));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(!agg.Finalize());
    CHECK(agg.GetError().errno_ == kErrTooBigGroupKey);
  }

  // Three string MAX slots that each fit, but not together.
  {
    NdbColumnImpl value;
    setColumn(value, NdbDictionary::Column::Longvarchar, 22000);
    NdbAggregator agg(nullptr);
    CHECK(agg.LoadLinkedColumn(0, 0, &value));
    CHECK(agg.Max(0, 0));
    CHECK(agg.Min(1, 0));
    CHECK(agg.Max(2, 0));
    CHECK(!agg.Finalize());
    CHECK(agg.GetError().errno_ == kErrTooBigResult);
  }

  // A key and values both at their limit: a record of about 128 KB.
  {
    NdbColumnImpl key;
    setColumn(key, NdbDictionary::Column::Longvarchar,
              MAX_AGG_GROUP_KEY_BYTES - 3 - sizeof(Uint32));
    NdbColumnImpl value;
    setColumn(value, NdbDictionary::Column::Longvarchar,
              MAX_AGG_GROUP_VALUE_BYTES - 3 - sizeof(AggResItem) -
                  sizeof(Uint32));
    NdbAggregator agg(nullptr);
    CHECK(agg.GroupByLinked(0, &key));
    CHECK(agg.LoadLinkedColumn(1, 0, &value));
    CHECK(agg.Max(0, 0));
    CHECK(agg.Finalize());
  }

  // COUNT over a wide string returns only a numeric slot, no payload.
  NdbColumnImpl column;
  setColumn(column, NdbDictionary::Column::Longvarchar,
            MAX_AGG_GROUP_VALUE_BYTES + 1);
  NdbAggregator count(nullptr);
  CHECK(count.LoadLinkedColumn(0, 0, &column));
  CHECK(count.Count(0, 0));
  CHECK(count.Finalize());

  // A string MAX over a CASE whose arms differ in size counts at its
  // widest arm, whichever arm that is (RepeatAgg). Counted at the first
  // arm, a wide later arm made groups the data node cannot send.
  for (Uint32 valueBytes : {Uint32(MAX_AGG_GROUP_VALUE_BYTES - 3),
                            Uint32(MAX_AGG_GROUP_VALUE_BYTES + 1)}) {
    for (Uint32 widePos = 0; widePos < 3; widePos++) {
      NdbColumnImpl narrow;
      setColumn(narrow, NdbDictionary::Column::Longvarchar, 300);
      NdbColumnImpl wide;
      setColumn(wide, NdbDictionary::Column::Longvarchar,
                valueBytes - sizeof(AggResItem) - sizeof(Uint32));

      NdbAggregator arms(nullptr);
      for (Uint32 arm = 0; arm < 3; arm++) {
        const NdbColumnImpl *col = arm == widePos ? &wide : &narrow;
        CHECK(arms.LoadLinkedColumn(arm, arm, col));
        CHECK(arm == 0 ? arms.Max(0, 0) : arms.RepeatAgg(0, arm));
      }
      const bool accepted = arms.Finalize();
      CHECK(accepted == (valueBytes <= MAX_AGG_GROUP_VALUE_BYTES));
      if (!accepted) CHECK(arms.GetError().errno_ == kErrTooBigResult);
    }
  }
  return true;
}

/*
 * RONDB-1124: arithmetic, SUM and AVG of a string register.  A register
 * holds at most 8 bytes, so one loaded from a CHAR, VARCHAR or
 * LONGVARCHAR column holds no value arithmetic can use (only MIN and MAX
 * read its capture).  The data node refuses a program in which an
 * arithmetic instruction, a SUM or an AVG may read one
 * (PushdownInterpreter::checkAggSlotKinds), when the scan runs.
 * NdbAggregator refuses the call when the last load into the register is
 * a string.
 */
typedef bool (NdbAggregator::*ArithmeticOp)(Uint32, Uint32);
static const ArithmeticOp kArithmeticOps[] = {
    &NdbAggregator::Add, &NdbAggregator::Minus, &NdbAggregator::Mul,
    &NdbAggregator::Div, &NdbAggregator::DivInt, &NdbAggregator::Mod};

static bool runStringArithmeticCases() {
  const NdbDictionary::Column::Type stringTypes[] = {
      NdbDictionary::Column::Char, NdbDictionary::Column::Varchar,
      NdbDictionary::Column::Longvarchar};
  for (NdbDictionary::Column::Type type : stringTypes) {
    NdbColumnImpl str;
    setColumn(str, type, 20);
    for (ArithmeticOp op : kArithmeticOps) {
      // The string as the left operand (the register written) and as the
      // right one.
      for (Uint32 stringReg = 0; stringReg < 2; stringReg++) {
        NdbAggregator agg(nullptr);
        CHECK(agg.LoadLinkedColumn(0, stringReg, &str));
        CHECK(agg.LoadInt64(3, 1 - stringReg));
        CHECK(!(agg.*op)(0, 1));
        CHECK(agg.GetError().errno_ == kErrStringArithmetic);
        // The refused call wrote nothing.  MIN, MAX and COUNT of the
        // string go, and so does the arithmetic once a number is loaded
        // over it.
        CHECK(agg.Max(0, stringReg));
        CHECK(agg.Min(1, stringReg));
        CHECK(agg.Count(2, stringReg));
        CHECK(agg.LoadInt64(4, stringReg));
        CHECK((agg.*op)(0, 1));
        CHECK(agg.Sum(3, 0));
        CHECK(agg.Finalize());
      }
    }
    NdbAggregator agg(nullptr);
    CHECK(agg.LoadLinkedColumn(0, 0, &str));
    CHECK(!agg.Sum(0, 0));
    CHECK(agg.GetError().errno_ == kErrUnsupportedStringOperation);
    CHECK(!agg.Avg(0, 0));
    CHECK(agg.GetError().errno_ == kErrUnsupportedStringOperation);
  }

  // A Mov copy of a string register is a string.
  NdbColumnImpl varchar;
  setColumn(varchar, NdbDictionary::Column::Varchar, 20);
  NdbAggregator agg(nullptr);
  CHECK(agg.LoadLinkedColumn(0, 0, &varchar));
  CHECK(agg.Mov(1, 0));
  CHECK(agg.LoadInt64(2, 2));
  CHECK(!agg.Add(2, 1));
  CHECK(agg.GetError().errno_ == kErrStringArithmetic);
  CHECK(!agg.Sum(0, 1));
  CHECK(agg.GetError().errno_ == kErrUnsupportedStringOperation);
  CHECK(agg.Max(0, 1));
  CHECK(agg.LoadDouble(1.5, 1));
  CHECK(agg.Mul(2, 1));
  CHECK(agg.Sum(1, 2));
  CHECK(agg.Finalize());

  // A constant load into a register past the last one is refused:
  // it wrote past reg_types_ and reg_columns_.
  NdbAggregator bad_reg(nullptr);
  CHECK(!bad_reg.LoadUint64(1, kRegTotal));
  CHECK(bad_reg.GetError().errno_ == kErrInvalidRegNo);
  CHECK(!bad_reg.LoadInt64(1, kRegTotal));
  CHECK(bad_reg.GetError().errno_ == kErrInvalidRegNo);
  CHECK(!bad_reg.LoadDouble(1.5, kRegTotal + 7));
  CHECK(bad_reg.GetError().errno_ == kErrInvalidRegNo);
  return true;
}

static bool runTypicalSizeCases() {
  /* typical_record_bytes(): the result header (3 words), the group
   * header (1 word), the key and the values, with a VARCHAR or
   * LONGVARCHAR counted at most kTypicalStringBytes past its length
   * prefix and any other column at its declared size. */
  const Uint32 headers = 4 * sizeof(Uint32);
  const Uint32 slot = sizeof(AggResItem);
  const Uint32 typical = NdbAggregator::kTypicalStringBytes;

  // COUNT without GROUP BY.
  {
    NdbAggregator agg(nullptr);
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
    CHECK(agg.typical_record_bytes() == headers + slot);
  }

  // A string MAX: a long LONGVARCHAR counts at 2 + kTypicalStringBytes, a
  // VARCHAR shorter than that and a CHAR at their declared sizes.
  {
    NdbColumnImpl lvc;
    setColumn(lvc, NdbDictionary::Column::Longvarchar, 10002);
    NdbColumnImpl vc;
    setColumn(vc, NdbDictionary::Column::Varchar, 21);
    NdbColumnImpl ch;
    setColumn(ch, NdbDictionary::Column::Char, 100);
    NdbAggregator agg(nullptr);
    CHECK(agg.LoadLinkedColumn(0, 0, &lvc));
    CHECK(agg.LoadLinkedColumn(1, 1, &vc));
    CHECK(agg.LoadLinkedColumn(2, 2, &ch));
    CHECK(agg.Max(0, 0));
    CHECK(agg.Min(1, 1));
    CHECK(agg.Max(2, 2));
    CHECK(agg.Finalize());
    CHECK(agg.typical_record_bytes() ==
          headers + 3 * slot + sizeof(Uint32) + padded(2 + typical) +
              sizeof(Uint32) + padded(21) + sizeof(Uint32) + padded(100));
  }

  // GROUP BY a VARCHAR(255) and an INT, with a COUNT.
  {
    NdbColumnImpl vc;
    setColumn(vc, NdbDictionary::Column::Varchar, 256);
    NdbColumnImpl intColumn;
    intColumn.setType(NdbDictionary::Column::Int);
    intColumn.m_attrSize = 4;
    intColumn.m_arraySize = 1;
    NdbAggregator agg(nullptr);
    CHECK(agg.GroupByLinked(0, &vc));
    CHECK(agg.GroupByLinked(1, &intColumn));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
    CHECK(agg.typical_record_bytes() ==
          headers + sizeof(Uint32) + padded(1 + typical) + sizeof(Uint32) +
              4 + slot);
  }

  // A MAX over CASE arms of 302 and 20002 bytes counts its widest arm,
  // at the typical length.
  {
    NdbColumnImpl narrow;
    setColumn(narrow, NdbDictionary::Column::Longvarchar, 302);
    NdbColumnImpl wide;
    setColumn(wide, NdbDictionary::Column::Longvarchar, 20002);
    NdbAggregator agg(nullptr);
    CHECK(agg.LoadLinkedColumn(0, 0, &narrow));
    CHECK(agg.Max(0, 0));
    CHECK(agg.LoadLinkedColumn(1, 1, &wide));
    CHECK(agg.RepeatAgg(0, 1));
    CHECK(agg.Finalize());
    CHECK(agg.typical_record_bytes() ==
          headers + slot + sizeof(Uint32) + padded(2 + typical));
  }

  // A group of about 60 KB at the declared sizes: a small typical record,
  // far under the 16 KB batch target.
  {
    NdbColumnImpl key;
    setColumn(key, NdbDictionary::Column::Longvarchar, 30000);
    NdbColumnImpl value;
    setColumn(value, NdbDictionary::Column::Longvarchar, 30000);
    NdbAggregator agg(nullptr);
    CHECK(agg.GroupByLinked(0, &key));
    CHECK(agg.LoadLinkedColumn(1, 0, &value));
    CHECK(agg.Max(0, 0));
    CHECK(agg.Finalize());
    const Uint32 expected = headers + sizeof(Uint32) + padded(2 + typical) +
                            slot + sizeof(Uint32) + padded(2 + typical);
    CHECK(agg.typical_record_bytes() == expected);
    CHECK(expected < MAX_AGG_RESULT_BATCH_BYTES);
  }
  return true;
}

/* COUNT, SUM, MIN and MAX grouped by one INT key. */
static const Uint32 kBatchOps[] = {kOpCount, kOpSum, kOpMin, kOpMax};
static const Uint32 kBatchSlots = sizeof(kBatchOps) / sizeof(kBatchOps[0]);

struct BatchGroup {
  Int32 key;
  Uint64 count;
  Int64 sum, min, max;
};

static BatchGroup mergeBatchGroups(const BatchGroup& a, const BatchGroup& b) {
  return {a.key, a.count + b.count, a.sum + b.sum,
          a.min < b.min ? a.min : b.min, a.max > b.max ? a.max : b.max};
}

/* Pack groups into wire records the way the data node does after bounded
 * result packing: stop before a group that would take the record past
 * MAX_AGG_RESULT_BATCH_BYTES, but always emit at least one group. */
static std::vector<std::vector<Uint32>>
packBatchGroups(const std::vector<BatchGroup>& groups) {
  const Uint32 keyBytes = 2 * sizeof(Uint32);
  const Uint32 valueBytes = kBatchSlots * sizeof(AggResItem);
  const Uint32 groupBytes = sizeof(Uint32) + keyBytes + valueBytes;
  std::vector<std::vector<Uint32>> records;
  size_t next = 0;
  while (next < groups.size()) {
    std::vector<Uint32> words = {
        AttributeHeader(AttributeHeader::AGG_RESULT, 0).m_value,
        (1u << 16) | kBatchSlots, 0};
    Uint32 n_groups = 0;
    while (next < groups.size() &&
           (n_groups == 0 || words.size() * sizeof(Uint32) + groupBytes <=
                                 MAX_AGG_RESULT_BATCH_BYTES)) {
      const BatchGroup& g = groups[next++];
      const AggResItem slots[kBatchSlots] = {
          unsignedSlot(g.count), signedSlot(g.sum), signedSlot(g.min),
          signedSlot(g.max)};
      words.push_back((keyBytes << 16) | valueBytes);
      words.push_back(AttributeHeader(0, sizeof(Int32)).m_value);
      words.push_back(static_cast<Uint32>(g.key));
      const Uint32 *raw = reinterpret_cast<const Uint32 *>(slots);
      words.insert(words.end(), raw, raw + valueBytes / sizeof(Uint32));
      n_groups++;
    }
    words[2] = n_groups;
    records.push_back(std::move(words));
  }
  return records;
}

/* Feed the records to a fresh aggregator and compare every merged group
 * against `expected`, indexed by key. */
static bool checkBatchRecords(
    const std::vector<std::vector<Uint32>>& records,
    const std::vector<BatchGroup>& expected) {
  NdbDictionary::Column keyColumn("k");
  keyColumn.setType(NdbDictionary::Column::Int);
  const NdbDictionary::Column *gbColumns[] = {&keyColumn};
  std::vector<Uint32> program(8 + 1 + kBatchSlots, 0);
  program[1] = (1u << 16) | kBatchSlots;
  program[8] = NDB_TYPE_INT;
  for (Uint32 i = 0; i < kBatchSlots; i++) {
    program[9 + i] = (kBatchOps[i] << 26) | i;
  }

  NdbAggregator agg(nullptr);
  agg.initForResults(program.data(), program.size(), gbColumns, 1);
  for (const auto& record : records) {
    CHECK(record.size() * sizeof(Uint32) <= MAX_AGG_RESULT_BATCH_BYTES);
    std::vector<Uint32> copy = record;
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(copy.data())) ==
          static_cast<Int32>(copy.size()));
  }
  agg.PrepareResults();
  std::vector<bool> seen(expected.size(), false);
  Uint32 rows = 0;
  for (auto row = agg.FetchResultRecord(); !row.end();
       row = agg.FetchResultRecord()) {
    auto key = row.FetchGroupbyColumn();
    CHECK(!key.end() && !key.is_null());
    const Int32 k = key.data_int32();
    CHECK(k >= 0 && Uint32(k) < expected.size() && !seen[k]);
    seen[k] = true;
    const BatchGroup& g = expected[k];
    CHECK(g.key == k);
    CHECK(checkValue(row.FetchAggregationResult(), unsignedSlot(g.count)));
    CHECK(checkValue(row.FetchAggregationResult(), signedSlot(g.sum)));
    CHECK(checkValue(row.FetchAggregationResult(), signedSlot(g.min)));
    CHECK(checkValue(row.FetchAggregationResult(), signedSlot(g.max)));
    CHECK(row.FetchAggregationResult().end());
    rows++;
  }
  CHECK(rows == expected.size());
  return true;
}

static bool runResultBatchCases() {
  const Uint32 groupBytes =
      3 * sizeof(Uint32) + kBatchSlots * sizeof(AggResItem);

  // One full record: more groups than the old 8 KB record could carry.
  const Uint32 fullGroups =
      (MAX_AGG_RESULT_BATCH_BYTES - 3 * sizeof(Uint32)) / groupBytes;
  std::vector<BatchGroup> groups;
  for (Uint32 k = 0; k < fullGroups; k++) {
    groups.push_back({Int32(k), 1, Int64(k), Int64(k), Int64(k)});
  }
  auto records = packBatchGroups(groups);
  CHECK(records.size() == 1);
  CHECK(records[0].size() * sizeof(Uint32) > 8192);
  CHECK(records[0].size() * sizeof(Uint32) + groupBytes >
        MAX_AGG_RESULT_BATCH_BYTES);
  if (!checkBatchRecords(records, groups)) return false;

  // One more group starts a second record.
  groups.push_back({Int32(fullGroups), 1, Int64(fullGroups),
                    Int64(fullGroups), Int64(fullGroups)});
  records = packBatchGroups(groups);
  CHECK(records.size() == 2 && records[1][2] == 1);
  if (!checkBatchRecords(records, groups)) return false;

  // A fragment drains under memory pressure, resumes scanning and drains
  // again at the end. Keys 500-999 arrive in both drains and must merge;
  // each drain spans several bounded records.
  std::vector<BatchGroup> first, second, expected;
  for (Int32 k = 0; k < 1000; k++) {
    first.push_back({k, 1, k, k, k});
  }
  for (Int32 k = 500; k < 1500; k++) {
    second.push_back({k, 2, 2 * k + 1000, k - 1000, k + 1000});
  }
  for (Int32 k = 0; k < 1500; k++) {
    if (k < 500) {
      expected.push_back(first[k]);
    } else if (k < 1000) {
      expected.push_back(mergeBatchGroups(first[k], second[k - 500]));
    } else {
      expected.push_back(second[k - 500]);
    }
  }
  records = packBatchGroups(first);
  CHECK(records.size() > 1);
  const auto resumed = packBatchGroups(second);
  CHECK(resumed.size() > 1);
  records.insert(records.end(), resumed.begin(), resumed.end());
  return checkBatchRecords(records, expected);
}

/* MergeLocalGroup (RONDB-1124 WP-J J5): the partials of runCase built in
 * memory, as aggregation in the RonSQL layer builds one per row, and
 * merged with the same results as ProcessRes gives for the wire form. */
static std::vector<char> localString(Uint32 stringType, char value) {
  const Uint32 prefix = stringType == NDB_TYPE_CHAR ? 0 :
                        stringType == NDB_TYPE_VARCHAR ? 1 : 2;
  std::vector<char> buf(16, 0);
  const Uint16 hdr[2] = {1, static_cast<Uint16>(buf.size() - 4)};
  memcpy(buf.data(), hdr, sizeof(hdr));
  if (prefix != 0) buf[4] = 1;
  buf[4 + prefix] = value;
  return buf;
}

static void makeLocalItems(AggResItem items[3], Uint32 stringType,
                           bool nullStrings, std::vector<char>& first,
                           std::vector<char>& last, Int64 number) {
  memset(items, 0, 3 * sizeof(AggResItem));
  items[0].type = items[2].type = stringType;
  items[0].is_null = items[2].is_null = nullStrings;
  items[0].value.val_ptr = nullStrings ? nullptr : first.data();
  items[2].value.val_ptr = nullStrings ? nullptr : last.data();
  items[1].type = NDB_TYPE_BIGINT;
  items[1].value.val_int64 = number;
}

static bool runLocalCase(bool grouped, Uint32 stringType,
                         Uint32 ownershipCase) {
  const bool nullSeed = ownershipCase == 2;
  const char before = ownershipCase == 1 ? 'z' : 'a';
  NdbDictionary::Column stringColumn("s");
  stringColumn.setType(
      static_cast<NdbDictionary::Column::Type>(stringType));
  stringColumn.setLength(stringType == NDB_TYPE_LONGVARCHAR ? 300 : 8);
  stringColumn.setCharset(&my_charset_bin);
  const NdbDictionary::Column *columns[] = {
    &stringColumn, nullptr, &stringColumn
  };
  std::vector<Uint32> program(8 + Uint32(grouped) + 3, 0);
  program[1] = (Uint32(grouped) << 16) | 3;
  if (grouped) program[8] = NDB_TYPE_INT;
  const Uint32 instructions = 8 + Uint32(grouped);
  program[instructions] = Uint32(kOpMin) << 26;
  program[instructions + 1] = (Uint32(kOpSum) << 26) | 1;
  program[instructions + 2] = (Uint32(kOpMax) << 26) | 2;
  // The group key of makePacket's grouped records: one INT column, 7.
  const Uint32 key[2] = {AttributeHeader(0, sizeof(Int32)).m_value, 7};
  const char *gbKey =
      grouped ? reinterpret_cast<const char *>(key) : nullptr;
  const Uint32 gbLen = grouped ? sizeof(key) : 0;

  auto seedFirst = localString(stringType, 'm');
  auto seedLast = localString(stringType, 'm');
  auto contribFirst = localString(stringType, before);
  auto contribLast = localString(stringType, 'z');
  AggResItem seed[3], contribution[3];

  {
    // SUM out of range: 1860, as ProcessRes reports -1860.  The copies
    // made for the merge are released (run with ASan/LSan to check).
    NdbAggregator agg(nullptr);
    agg.initForResults(program.data(), program.size(), nullptr, 0, columns, 3);
    makeLocalItems(seed, stringType, nullSeed, seedFirst, seedLast,
                   INT64_MAX);
    makeLocalItems(contribution, stringType, false, contribFirst,
                   contribLast, 1);
    CHECK(agg.MergeLocalGroup(gbKey, gbLen, seed) == 0);
    CHECK(agg.MergeLocalGroup(gbKey, gbLen, contribution) == 1860);
  }

  {
    NdbAggregator agg(nullptr);
    agg.initForResults(program.data(), program.size(), nullptr, 0, columns, 3);
    makeLocalItems(seed, stringType, nullSeed, seedFirst, seedLast, 10);
    makeLocalItems(contribution, stringType, false, contribFirst,
                   contribLast, 20);
    CHECK(agg.MergeLocalGroup(gbKey, gbLen, seed) == 0);
    CHECK(agg.MergeLocalGroup(gbKey, gbLen, contribution) == 0);
    // The aggregator keeps copies: the caller's buffers are its own.
    for (auto *buf : {&seedFirst, &seedLast, &contribFirst, &contribLast})
      std::fill(buf->begin() + 4, buf->end(), 'q');
    agg.PrepareResults();
    auto row = agg.FetchResultRecord();
    CHECK(!row.end());
    CHECK(checkString(row.FetchAggregationResult(),
                      ownershipCase == 1 ? 'm' : 'a'));
    auto sum = row.FetchAggregationResult();
    CHECK(!sum.end() && !sum.is_null());
    CHECK(sum.type() == NdbDictionary::Column::Bigint);
    CHECK(sum.data_int64() == 30);
    CHECK(checkString(row.FetchAggregationResult(), 'z'));
    CHECK(row.FetchAggregationResult().end());
    CHECK(agg.FetchResultRecord().end());
  }
  return true;
}

static bool runLocalCountCase() {
  // A new group's COUNT slot starts at 0 (RONDB-831), then per-row
  // partials of 1 add up.
  const NdbDictionary::Column *columns[] = {nullptr};
  std::vector<Uint32> program(8 + 1 + 1, 0);
  program[1] = (Uint32(1) << 16) | 1;
  program[8] = NDB_TYPE_INT;
  program[9] = Uint32(kOpCount) << 26;
  const Uint32 key[2] = {AttributeHeader(0, sizeof(Int32)).m_value, 7};
  NdbAggregator agg(nullptr);
  agg.initForResults(program.data(), program.size(), nullptr, 0, columns, 1);
  AggResItem undefinedCount = {};
  undefinedCount.type = NDB_TYPE_UNDEFINED;
  undefinedCount.is_null = true;
  CHECK(agg.MergeLocalGroup(reinterpret_cast<const char *>(key),
                            sizeof(key), &undefinedCount) == 0);
  AggResItem one = unsignedSlot(1);
  CHECK(agg.MergeLocalGroup(reinterpret_cast<const char *>(key),
                            sizeof(key), &one) == 0);
  CHECK(agg.MergeLocalGroup(reinterpret_cast<const char *>(key),
                            sizeof(key), &one) == 0);
  agg.PrepareResults();
  auto row = agg.FetchResultRecord();
  CHECK(!row.end());
  CHECK(checkValue(row.FetchAggregationResult(), unsignedSlot(2)));
  CHECK(agg.FetchResultRecord().end());
  return true;
}

/* E-1: initForResults takes each slot's aggregate function from the
 * instruction words only.  The data words of a DOUBLE constant (the high
 * word 0x3FF00000 of 1.0 reads as kOpSumDouble on slot 0, 0x40000000 of
 * 2.0 as kOpMaxBigint) and of an embedded program must not change it, or
 * the partials of slot 0 merge with the wrong function. */
static std::vector<Uint32> makeScalarPacket(const AggResItem *slots,
                                            Uint32 n) {
  const Uint32 valueBytes = n * sizeof(AggResItem);
  std::vector<Uint32> words(4 + valueBytes / 4, 0);
  words[0] = AttributeHeader(AttributeHeader::AGG_RESULT, 0).m_value;
  words[1] = n;
  words[2] = 1;
  words[3] = valueBytes;
  memcpy(words.data() + 4, slots, valueBytes);
  return words;
}

static bool runProgramDecodeCase(Uint32 variant) {
  // Slot 0 is MAX in variants 0 and 2 and SUM in variant 1; slot 1 is
  // the other one.
  NdbAggregator build(nullptr);
  switch (variant) {
    case 0:
      CHECK(build.Max(0, 0));
      CHECK(build.LoadDouble(1.0, 1));
      CHECK(build.Mul(0, 1));
      CHECK(build.Sum(1, 0));
      break;
    case 1:
      CHECK(build.Sum(0, 0));
      CHECK(build.LoadDouble(2.0, 1));
      CHECK(build.Mul(0, 1));
      CHECK(build.Max(1, 0));
      break;
    default:
      CHECK(build.Max(0, 0));
      CHECK(build.EmbeddedInterp(2));
      CHECK(build.EmitEmbeddedWord((Uint32(kOpCount) << 26) | 0));
      CHECK(build.EmitEmbeddedWord((Uint32(kOpSumBigint) << 26) | 0));
      CHECK(build.Sum(1, 0));
      break;
  }
  CHECK(build.Finalize());
  const bool slot0IsMax = variant != 1;

  NdbAggregator agg(nullptr);
  agg.initForResults(build.buffer(), build.instructions_length());
  for (Int64 value : {Int64(10), Int64(20)}) {
    const AggResItem slots[2] = {signedSlot(value), signedSlot(value)};
    auto packet = makeScalarPacket(slots, 2);
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(packet.data())) ==
          static_cast<Int32>(packet.size()));
  }
  agg.PrepareResults();
  auto row = agg.FetchResultRecord();
  CHECK(!row.end());
  CHECK(checkValue(row.FetchAggregationResult(),
                   signedSlot(slot0IsMax ? 20 : 30)));
  CHECK(checkValue(row.FetchAggregationResult(),
                   signedSlot(slot0IsMax ? 30 : 20)));
  CHECK(row.FetchAggregationResult().end());
  CHECK(agg.FetchResultRecord().end());
  return true;
}

/* Q-7: GROUP BY a DOUBLE whose partials have -0.0 and 0.0, on the
 * Finalize path and on the initForResults path of pushed joins.  They
 * are one group, which shows 0.0 when any partial has it and -0.0 when
 * all have -0.0. */
static std::vector<Uint32> makeDoubleGroupPacket(double key, Uint64 count) {
  const AggResItem slot = unsignedSlot(count);
  const Uint32 keyBytes = 3 * sizeof(Uint32);
  std::vector<Uint32> words(4 + 3 + sizeof(slot) / 4, 0);
  words[0] = AttributeHeader(AttributeHeader::AGG_RESULT, 0).m_value;
  words[1] = (1u << 16) | 1;
  words[2] = 1;
  words[3] = (keyBytes << 16) | sizeof(slot);
  words[4] = AttributeHeader(0, sizeof(double)).m_value;
  memcpy(words.data() + 5, &key, sizeof(key));
  memcpy(words.data() + 7, &slot, sizeof(slot));
  return words;
}

static bool runDoubleZeroCase(bool viaFinalize, bool withPositiveZero) {
  NdbDictionary::Column column("d");
  column.setType(NdbDictionary::Column::Double);
  const NdbDictionary::Column *columns[] = {&column};
  std::vector<Uint32> program(8 + 1 + 1, 0);
  program[1] = (1u << 16) | 1;
  program[8] = (Uint32(AGG_LINKED_COL_FLAG) << 16) | NDB_TYPE_DOUBLE;
  program[9] = Uint32(kOpCount) << 26;

  NdbAggregator agg(nullptr);
  if (viaFinalize) {
    CHECK(agg.GroupByLinked(0, &column));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
  } else {
    agg.initForResults(program.data(), program.size(), columns, 1);
  }
  const double keys[] = {-0.0, withPositiveZero ? 0.0 : -0.0, 1.5, -0.0};
  for (double key : keys) {
    auto packet = makeDoubleGroupPacket(key, 1);
    CHECK(agg.ProcessRes(reinterpret_cast<char*>(packet.data())) ==
          static_cast<Int32>(packet.size()));
  }
  CHECK(agg.n_groups() == 2);
  agg.PrepareResults();
  auto zero = agg.FetchResultRecord();
  CHECK(!zero.end());
  auto zeroKey = zero.FetchGroupbyColumn();
  CHECK(!zeroKey.end() && !zeroKey.is_null());
  CHECK(zeroKey.data_double() == 0.0);
  CHECK(std::signbit(zeroKey.data_double()) == !withPositiveZero);
  CHECK(checkValue(zero.FetchAggregationResult(), unsignedSlot(3)));
  auto other = agg.FetchResultRecord();
  CHECK(!other.end());
  CHECK(other.FetchGroupbyColumn().data_double() == 1.5);
  CHECK(checkValue(other.FetchAggregationResult(), unsignedSlot(1)));
  CHECK(agg.FetchResultRecord().end());
  return true;
}

/* F24: GROUP BY a latin1_swedish_ci string, COUNT per group, merged
 * through the hash index.  Keys equal under the collation ('a', 'A',
 * 'a ', 'A   ') must reach one group, also when their lengths in words
 * differ, and the rows come in collation order.  E-5: the same on the
 * initForResults path, which merges the partial groups of a pushed join
 * aggregation. */
static std::vector<Uint32> collationKey(Uint32 type, const char *text) {
  const Uint32 kCharLength = 4;
  std::vector<unsigned char> bytes;
  if (type == NDB_TYPE_CHAR) {
    bytes.assign(kCharLength, ' ');
    memcpy(bytes.data(), text, strlen(text));
  } else {
    bytes.push_back(static_cast<unsigned char>(strlen(text)));
    bytes.insert(bytes.end(), text, text + strlen(text));
  }
  std::vector<Uint32> key(1 + (bytes.size() + 3) / 4, 0);
  key[0] = AttributeHeader(0, Uint32(bytes.size())).m_value;
  memcpy(key.data() + 1, bytes.data(), bytes.size());
  return key;
}

static bool runCollationCase(Uint32 type, bool viaFinalize) {
  NdbDictionary::Column column("s");
  column.setType(static_cast<NdbDictionary::Column::Type>(type));
  column.setLength(type == NDB_TYPE_CHAR ? 4 : 8);
  column.setCharset(&my_charset_latin1);
  NdbAggregator agg(nullptr);
  if (viaFinalize) {
    CHECK(agg.GroupByLinked(0, &column));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
  } else {
    const NdbDictionary::Column *columns[] = {&column};
    std::vector<Uint32> program(8 + 1 + 1, 0);
    program[1] = (1u << 16) | 1;
    program[8] = (Uint32(AGG_LINKED_COL_FLAG) << 16) | type;
    program[9] = Uint32(kOpCount) << 26;
    agg.initForResults(program.data(), program.size(), columns, 1);
  }

  const AggResItem one = unsignedSlot(1);
  auto merge = [&](const char *text) {
    const std::vector<Uint32> key = collationKey(type, text);
    return agg.MergeLocalGroup(reinterpret_cast<const char *>(key.data()),
                               key.size() * sizeof(Uint32), &one) == 0;
  };
  for (const char *text : {"b", "a", "A", "B ", "a ", "A   "}) {
    CHECK(merge(text));
  }
  // 300 more groups, each in two cases, grow the index past its first
  // 64 slots.
  for (Uint32 i = 0; i < 300; i++) {
    char lower[4] = {char('c' + i / 26 % 20), char('a' + i % 26), 0, 0};
    char upper[4] = {char(lower[0] - 'a' + 'A'), char(lower[1] - 'a' + 'A'),
                     0, 0};
    CHECK(merge(lower));
    CHECK(merge(upper));
  }
  CHECK(agg.n_groups() == 302);

  agg.PrepareResults();
  Uint32 rows = 0;
  for (auto row = agg.FetchResultRecord(); !row.end();
       row = agg.FetchResultRecord()) {
    // 'a', 'A', 'a ' and 'A   ' first, then 'b' and 'B '.
    const Uint64 expected = rows == 0 ? 4 : 2;
    CHECK(checkValue(row.FetchAggregationResult(), unsignedSlot(expected)));
    rows++;
  }
  CHECK(rows == 302);
  return true;
}

/* GROUP BY SUBSTRING(column, 2, 3) of a CHAR(8) latin1_swedish_ci column
 * (GroupBySubstr).  Finalize adds the kOpGroupKeySubstr words after the
 * instructions, and initForResults reads them from a program.  On both
 * paths the keys are VARCHARs in the column's collation, not values of
 * the column: 'ab', 'AB' and 'ab ' merge into one group, the empty
 * string and NULL are groups of their own, and FetchGroupbyColumn gives
 * the type of the key. */
static bool mergeSubstrKey(NdbAggregator &agg, const char *text) {
  const AggResItem one = unsignedSlot(1);
  std::vector<Uint32> key;
  if (text == nullptr) {
    key.push_back(AttributeHeader(0, 0).m_value);
  } else {
    key = collationKey(NDB_TYPE_VARCHAR, text);
  }
  return agg.MergeLocalGroup(reinterpret_cast<const char *>(key.data()),
                             Uint32(key.size() * sizeof(Uint32)), &one) == 0;
}

static bool checkSubstrGroup(NdbAggregator &agg, bool isNull,
                             Uint32 keyLength, Uint64 count) {
  NdbAggregator::ResultRecord row = agg.FetchResultRecord();
  CHECK(!row.end());
  NdbAggregator::Column key = row.FetchGroupbyColumn();
  CHECK(!key.end());
  CHECK(key.type() == NdbDictionary::Column::Varchar);
  CHECK((key.is_null() != 0) == isNull);
  if (!isNull) {
    CHECK(key.byte_size() >= 1);
    CHECK(Uint32(static_cast<unsigned char>(key.data()[0])) == keyLength);
  }
  CHECK(row.FetchGroupbyColumn().end());
  CHECK(checkValue(row.FetchAggregationResult(), unsignedSlot(count)));
  return true;
}

static bool runGroupKeySubstrCase(bool viaFinalize) {
  NdbColumnImpl column;
  column.setName("s");
  column.setType(NdbDictionary::Column::Char);
  column.setCharset(&my_charset_latin1);
  column.m_attrSize = 1;
  column.m_arraySize = 8;
  column.m_attrId = 0;
  NdbDictionary::Table table("t");
  CHECK(table.addColumn(column) == 0);

  NdbAggregator agg(viaFinalize ? &table : nullptr);
  CHECK(!agg.uses_group_key_substr());
  if (viaFinalize) {
    CHECK(agg.GroupBySubstr(Int32(0), 2, 3));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
    /* Header, the GROUP BY word of the column, kOpLoadConst and its two
     * operand words, kOpCount, then the position and the length. */
    const Uint32 *program = agg.buffer();
    const Uint32 length = agg.instructions_length();
    CHECK(length == 8 + 1 + 3 + 1 + 2);
    CHECK((program[0] & 0xFFFF) == length);
    CHECK((program[8] >> 16) == 0);
    CHECK(program[length - 2] ==
          aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 0, 2));
    CHECK(program[length - 1] ==
          aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_LEN, 0, 3));
    /* The key counts as a VARCHAR of at most 3 bytes: a header word and
     * one word, not the three words of the CHAR(8). */
    CHECK(agg.typical_record_bytes() ==
          4 * sizeof(Uint32) + 2 * sizeof(Uint32) + sizeof(AggResItem));
  } else {
    const NdbDictionary::Column *columns[] = {&column};
    std::vector<Uint32> program(8 + 1 + 1 + 2, 0);
    program[1] = (1u << 16) | 1;
    program[8] = (Uint32(AGG_LINKED_COL_FLAG) << 16) | NDB_TYPE_CHAR;
    program[9] = Uint32(kOpCount) << 26;
    program[10] = aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 0, 2);
    program[11] = aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_LEN, 0, 3);
    agg.initForResults(program.data(), Uint32(program.size()), columns, 1);
  }
  CHECK(agg.uses_group_key_substr());

  CHECK(mergeSubstrKey(agg, "b"));
  CHECK(mergeSubstrKey(agg, "ab"));
  CHECK(mergeSubstrKey(agg, ""));
  CHECK(mergeSubstrKey(agg, "AB"));
  CHECK(mergeSubstrKey(agg, nullptr));
  CHECK(mergeSubstrKey(agg, "ab "));
  CHECK(mergeSubstrKey(agg, nullptr));
  CHECK(agg.n_groups() == 4);

  /* In the order of the collation, NULL first */
  agg.PrepareResults();
  CHECK(checkSubstrGroup(agg, true, 0, 2));
  CHECK(checkSubstrGroup(agg, false, 0, 1));
  CHECK(checkSubstrGroup(agg, false, 2, 3));
  CHECK(checkSubstrGroup(agg, false, 1, 1));
  CHECK(agg.FetchResultRecord().end());
  return true;
}

static bool runGroupKeySubstrRefusals() {
  NdbColumnImpl text;
  text.setName("s");
  text.setType(NdbDictionary::Column::Varchar);
  text.setCharset(&my_charset_latin1);
  text.m_attrSize = 1;
  text.m_arraySize = 21;
  text.m_attrId = 0;
  NdbColumnImpl number;
  number.setName("n");
  number.setType(NdbDictionary::Column::Int);
  number.m_attrSize = 4;
  number.m_arraySize = 1;
  number.m_attrId = 1;
  NdbDictionary::Table table("t");
  CHECK(table.addColumn(text) == 0);
  CHECK(table.addColumn(number) == 0);

  NdbAggregator agg(&table);
  CHECK(!agg.GroupBySubstr(Int32(1), 1, 2));
  CHECK(agg.GetError().errno_ == kErrSubstrColumn);
  CHECK(!agg.GroupBySubstr(Int32(0), 0, 2));
  CHECK(agg.GetError().errno_ == kErrSubstrRange);
  CHECK(!agg.GroupBySubstr(Int32(0), 65536, 2));
  CHECK(agg.GetError().errno_ == kErrSubstrRange);
  CHECK(!agg.GroupBySubstr(Int32(0), 1, 65536));
  CHECK(agg.GetError().errno_ == kErrSubstrRange);
  CHECK(!agg.GroupBySubstr(Int32(2), 1, 2));
  CHECK(agg.GetError().errno_ == kErrInvalidColumnId);
  CHECK(!agg.uses_group_key_substr());
  /* The largest position and length, and no length */
  CHECK(agg.GroupBySubstr(Int32(0), 65535, 65535));
  CHECK(agg.GroupBySubstr("s", 1, 0));
  CHECK(agg.uses_group_key_substr());
  CHECK(agg.LoadInt64(1, 0));
  CHECK(agg.Count(0, 0));
  CHECK(agg.Finalize());
  /* A position and a length for key 0, a position only for key 1 */
  const Uint32 *program = agg.buffer();
  const Uint32 length = agg.instructions_length();
  CHECK(length == 8 + 2 + 3 + 1 + 3);
  CHECK(program[length - 3] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 0, 65535));
  CHECK(program[length - 2] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_LEN, 0, 65535));
  CHECK(program[length - 1] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 1, 1));

  /* GroupByLinkedSubstr: a column of a parent table of a pushed join, at
   * position 3 of the linked projection.  The GROUP BY word has the
   * linked position, and Finalize adds the same words. */
  NdbAggregator linked(nullptr);
  CHECK(!linked.GroupByLinkedSubstr(3, nullptr, 2, 4));
  CHECK(linked.GetError().errno_ == kErrInvalidColumnId);
  CHECK(!linked.GroupByLinkedSubstr(3, &number, 2, 4));
  CHECK(linked.GetError().errno_ == kErrSubstrColumn);
  CHECK(!linked.GroupByLinkedSubstr(3, &text, 0, 4));
  CHECK(linked.GetError().errno_ == kErrSubstrRange);
  CHECK(!linked.uses_group_key_substr());
  CHECK(linked.GroupByLinkedSubstr(3, &text, 2, 4));
  CHECK(linked.uses_group_key_substr());
  CHECK(linked.LoadInt64(1, 0));
  CHECK(linked.Count(0, 0));
  CHECK(linked.Finalize());
  const Uint32 *linkedProgram = linked.buffer();
  const Uint32 linkedLength = linked.instructions_length();
  CHECK(linkedLength == 8 + 1 + 3 + 1 + 2);
  CHECK(linkedProgram[8] ==
        (((Uint32(3) | AGG_LINKED_COL_FLAG) << 16) | NDB_TYPE_VARCHAR));
  CHECK(linkedProgram[linkedLength - 2] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 0, 2));
  CHECK(linkedProgram[linkedLength - 1] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_LEN, 0, 4));
  return true;
}

/* GROUP BY EXTRACT(YEAR FROM column) of a DATE column (GroupByExtract,
 * RONDB-1124).  Finalize adds the kOpGroupKeyExtract word after the
 * instructions, and initForResults reads it from a program.  On both
 * paths the keys are UNSIGNEDs, as the data node sends them, not dates:
 * the groups of one year from two data nodes merge, NULL is a group of
 * its own, and FetchGroupbyColumn gives the type of the key. */
static const Uint32 kNoYear = 0xFFFFFFFF;

static bool mergeYearKey(NdbAggregator &agg, Uint32 year) {
  const AggResItem one = unsignedSlot(1);
  std::vector<Uint32> key;
  if (year == kNoYear) {
    key.push_back(AttributeHeader(0, 0).m_value);
  } else {
    key.push_back(AttributeHeader(0, sizeof(Uint32)).m_value);
    key.push_back(year);
  }
  return agg.MergeLocalGroup(reinterpret_cast<const char *>(key.data()),
                             Uint32(key.size() * sizeof(Uint32)), &one) == 0;
}

static void setDateColumn(NdbColumnImpl &column, const char *name,
                          Int32 attrId) {
  column.setName(name);
  column.setType(NdbDictionary::Column::Date);
  column.m_attrSize = 1;
  column.m_arraySize = 3;
  column.m_attrId = attrId;
}

static bool runGroupKeyExtractCase(bool viaFinalize) {
  NdbColumnImpl column;
  setDateColumn(column, "d", 0);
  NdbDictionary::Table table("t");
  CHECK(table.addColumn(column) == 0);

  NdbAggregator agg(viaFinalize ? &table : nullptr);
  CHECK(!agg.uses_group_key_extract());
  if (viaFinalize) {
    CHECK(agg.GroupByExtract(Int32(0), AGG_GB_EXTRACT_YEAR));
    CHECK(agg.LoadInt64(1, 0));
    CHECK(agg.Count(0, 0));
    CHECK(agg.Finalize());
    /* Header, the GROUP BY word of the column, kOpLoadConst and its two
     * operand words, kOpCount, then the word of the key. */
    const Uint32 *program = agg.buffer();
    const Uint32 length = agg.instructions_length();
    CHECK(length == 8 + 1 + 3 + 1 + 1);
    CHECK((program[0] & 0xFFFF) == length);
    CHECK(program[8] == ((Uint32(0) << 16) | NDB_TYPE_DATE));
    CHECK(program[length - 1] ==
          aggGroupKeyExtractWord(0, AGG_GB_EXTRACT_YEAR));
    /* The key is a header word and one word, as the date is. */
    CHECK(agg.typical_record_bytes() ==
          4 * sizeof(Uint32) + 2 * sizeof(Uint32) + sizeof(AggResItem));
  } else {
    const NdbDictionary::Column *columns[] = {&column};
    std::vector<Uint32> program(8 + 1 + 1 + 1, 0);
    program[1] = (1u << 16) | 1;
    program[8] = (Uint32(AGG_LINKED_COL_FLAG) << 16) | NDB_TYPE_DATE;
    program[9] = Uint32(kOpCount) << 26;
    program[10] = aggGroupKeyExtractWord(0, AGG_GB_EXTRACT_YEAR);
    agg.initForResults(program.data(), Uint32(program.size()), columns, 1);
  }
  CHECK(agg.uses_group_key_extract());
  CHECK(!agg.uses_group_key_substr());

  CHECK(mergeYearKey(agg, 1996));
  CHECK(mergeYearKey(agg, 1995));
  CHECK(mergeYearKey(agg, kNoYear));
  CHECK(mergeYearKey(agg, 1995));
  CHECK(mergeYearKey(agg, 0));
  CHECK(mergeYearKey(agg, 9999));
  CHECK(mergeYearKey(agg, kNoYear));
  CHECK(mergeYearKey(agg, 1995));
  CHECK(agg.n_groups() == 5);

  agg.PrepareResults();
  Uint32 rows = 0;
  Uint32 seen = 0;
  for (NdbAggregator::ResultRecord row = agg.FetchResultRecord();
       !row.end(); row = agg.FetchResultRecord()) {
    NdbAggregator::Column key = row.FetchGroupbyColumn();
    CHECK(!key.end());
    CHECK(key.type() == NdbDictionary::Column::Unsigned);
    CHECK(row.FetchGroupbyColumn().end());
    Uint64 expected = 0;
    if (key.is_null() != 0) {
      expected = 2;
      seen |= 1;
    } else {
      CHECK(key.byte_size() == sizeof(Uint32));
      const Uint32 year = key.data_uint32();
      if (year == 1995) {
        expected = 3;
        seen |= 2;
      } else if (year == 1996) {
        expected = 1;
        seen |= 4;
      } else if (year == 0) {
        expected = 1;
        seen |= 8;
      } else {
        CHECK(year == 9999);
        expected = 1;
        seen |= 16;
      }
    }
    CHECK(checkValue(row.FetchAggregationResult(), unsignedSlot(expected)));
    rows++;
  }
  CHECK(rows == 5);
  CHECK(seen == 31);
  return true;
}

static bool runGroupKeyExtractRefusals() {
  NdbColumnImpl date;
  setDateColumn(date, "d", 0);
  NdbColumnImpl number;
  number.setName("n");
  number.setType(NdbDictionary::Column::Int);
  number.m_attrSize = 4;
  number.m_arraySize = 1;
  number.m_attrId = 1;
  NdbColumnImpl text;
  text.setName("s");
  text.setType(NdbDictionary::Column::Varchar);
  text.setCharset(&my_charset_latin1);
  text.m_attrSize = 1;
  text.m_arraySize = 21;
  text.m_attrId = 2;
  NdbDictionary::Table table("t");
  CHECK(table.addColumn(date) == 0);
  CHECK(table.addColumn(number) == 0);
  CHECK(table.addColumn(text) == 0);

  NdbAggregator agg(&table);
  CHECK(!agg.GroupByExtract(Int32(1), AGG_GB_EXTRACT_YEAR));
  CHECK(agg.GetError().errno_ == kErrExtractColumn);
  CHECK(!agg.GroupByExtract("s", AGG_GB_EXTRACT_YEAR));
  CHECK(agg.GetError().errno_ == kErrExtractColumn);
  CHECK(!agg.GroupByExtract(Int32(0), AGG_GB_EXTRACT_NONE));
  CHECK(agg.GetError().errno_ == kErrExtractUnit);
  CHECK(!agg.GroupByExtract(Int32(0), AGG_GB_EXTRACT_YEAR + 1));
  CHECK(agg.GetError().errno_ == kErrExtractUnit);
  CHECK(!agg.GroupByExtract(Int32(3), AGG_GB_EXTRACT_YEAR));
  CHECK(agg.GetError().errno_ == kErrInvalidColumnId);
  CHECK(!agg.GroupByExtract("nosuch", AGG_GB_EXTRACT_YEAR));
  CHECK(agg.GetError().errno_ == kErrInvalidColumnName);
  CHECK(!agg.uses_group_key_extract());
  /* The date, its year and a SUBSTRING as three keys of one program:
   * the SUBSTRING words of key 2, then the EXTRACT word of key 1. */
  CHECK(agg.GroupBy(Int32(0)));
  CHECK(agg.GroupByExtract("d", AGG_GB_EXTRACT_YEAR));
  CHECK(agg.GroupBySubstr(Int32(2), 1, 2));
  CHECK(agg.uses_group_key_extract());
  CHECK(agg.uses_group_key_substr());
  CHECK(agg.LoadInt64(1, 0));
  CHECK(agg.Count(0, 0));
  CHECK(agg.Finalize());
  const Uint32 *program = agg.buffer();
  const Uint32 length = agg.instructions_length();
  CHECK(length == 8 + 3 + 3 + 1 + 3);
  /* Both name column 0; the word of a transformed key has its type */
  CHECK((program[8] >> 16) == 0);
  CHECK(program[9] == ((Uint32(0) << 16) | NDB_TYPE_DATE));
  CHECK(program[length - 3] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_POS, 2, 1));
  CHECK(program[length - 2] ==
        aggGroupKeySubstrWord(AGG_GB_SUBSTR_PART_LEN, 2, 2));
  CHECK(program[length - 1] ==
        aggGroupKeyExtractWord(1, AGG_GB_EXTRACT_YEAR));

  /* GroupByLinkedExtract: a column of a parent table of a pushed join,
   * at position 3 of the linked projection.  The GROUP BY word has the
   * linked position, and Finalize adds the same word. */
  NdbAggregator linked(nullptr);
  CHECK(!linked.GroupByLinkedExtract(3, nullptr, AGG_GB_EXTRACT_YEAR));
  CHECK(linked.GetError().errno_ == kErrInvalidColumnId);
  CHECK(!linked.GroupByLinkedExtract(3, &number, AGG_GB_EXTRACT_YEAR));
  CHECK(linked.GetError().errno_ == kErrExtractColumn);
  CHECK(!linked.GroupByLinkedExtract(3, &date, AGG_GB_EXTRACT_NONE));
  CHECK(linked.GetError().errno_ == kErrExtractUnit);
  CHECK(!linked.uses_group_key_extract());
  CHECK(linked.GroupByLinkedExtract(3, &date, AGG_GB_EXTRACT_YEAR));
  CHECK(linked.uses_group_key_extract());
  CHECK(linked.LoadInt64(1, 0));
  CHECK(linked.Count(0, 0));
  CHECK(linked.Finalize());
  const Uint32 *linkedProgram = linked.buffer();
  const Uint32 linkedLength = linked.instructions_length();
  CHECK(linkedLength == 8 + 1 + 3 + 1 + 1);
  CHECK(linkedProgram[8] ==
        (((Uint32(3) | AGG_LINKED_COL_FLAG) << 16) | NDB_TYPE_DATE));
  CHECK(linkedProgram[linkedLength - 1] ==
        aggGroupKeyExtractWord(0, AGG_GB_EXTRACT_YEAR));

  /* The year of a packed DATE: 1995-06-17 and the two ends */
  const unsigned char mid[3] = {0xD1, 0x96, 0x0F};
  CHECK(aggDateYear(mid) == 1995);
  const unsigned char low[3] = {0x00, 0x00, 0x00};
  CHECK(aggDateYear(low) == 0);
  const unsigned char high[3] = {0x9F, 0x1F, 0x4E};
  CHECK(aggDateYear(high) == 9999);
  return true;
}

int main() {
  if (ndb_init() != 0) return 1;
  bool passed = runNumericCases();
  if (!runResultSizeCases()) passed = false;
  if (!runTypicalSizeCases()) passed = false;
  if (!runStringArithmeticCases()) passed = false;
  if (!runResultBatchCases()) passed = false;
  for (bool grouped : {false, true}) {
    for (Uint32 type : {Uint32(NDB_TYPE_CHAR), Uint32(NDB_TYPE_VARCHAR),
                        Uint32(NDB_TYPE_LONGVARCHAR)}) {
      for (Uint32 ownershipCase = 0; ownershipCase < 3; ownershipCase++) {
        if (!runCase(grouped, type, ownershipCase)) {
          fprintf(stderr, "grouped=%u type=%u ownershipCase=%u\n",
                  unsigned(grouped), type, ownershipCase);
          passed = false;
        }
        if (!runLocalCase(grouped, type, ownershipCase)) {
          fprintf(stderr, "local grouped=%u type=%u ownershipCase=%u\n",
                  unsigned(grouped), type, ownershipCase);
          passed = false;
        }
      }
    }
  }
  if (!runLocalCountCase()) passed = false;
  for (bool viaFinalize : {true, false}) {
    for (Uint32 type : {Uint32(NDB_TYPE_CHAR), Uint32(NDB_TYPE_VARCHAR)}) {
      if (!runCollationCase(type, viaFinalize)) {
        fprintf(stderr, "collation type=%u viaFinalize=%u\n", type,
                unsigned(viaFinalize));
        passed = false;
      }
    }
    for (bool withPositiveZero : {true, false}) {
      if (!runDoubleZeroCase(viaFinalize, withPositiveZero)) {
        fprintf(stderr, "double zero viaFinalize=%u withPositiveZero=%u\n",
                unsigned(viaFinalize), unsigned(withPositiveZero));
        passed = false;
      }
    }
  }
  for (Uint32 variant = 0; variant < 3; variant++) {
    if (!runProgramDecodeCase(variant)) {
      fprintf(stderr, "program decode variant=%u\n", variant);
      passed = false;
    }
  }
  for (bool viaFinalize : {true, false}) {
    if (!runGroupKeySubstrCase(viaFinalize)) {
      fprintf(stderr, "group key substring viaFinalize=%u\n",
              unsigned(viaFinalize));
      passed = false;
    }
  }
  if (!runGroupKeySubstrRefusals()) passed = false;
  for (bool viaFinalize : {true, false}) {
    if (!runGroupKeyExtractCase(viaFinalize)) {
      fprintf(stderr, "group key extract viaFinalize=%u\n",
              unsigned(viaFinalize));
      passed = false;
    }
  }
  if (!runGroupKeyExtractRefusals()) passed = false;
  ndb_end(0);
  printf("%s\n", passed
      ? "PASSED: result-size boundaries, bounded result batches, "
        "string arithmetic refusals, "
        "numeric boundaries, 18 string failure/recovery cases, "
        "19 MergeLocalGroup cases, 4 collation merge cases, "
        "4 DOUBLE zero group cases, 3 program decode cases, "
        "3 SUBSTRING group key cases and 3 EXTRACT group key cases"
      : "FAILED");
  return passed ? 0 : 1;
}
