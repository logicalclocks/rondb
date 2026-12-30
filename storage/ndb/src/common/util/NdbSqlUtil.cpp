/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.

   This program is free software; you can redistribute it and/or modify
   it under the terms of the GNU General Public License, version 2.0,
   as published by the Free Software Foundation.

   This program is designed to work with certain software (including
   but not limited to OpenSSL) that is licensed under separate terms,
   as designated in a particular file or component or in included license
   documentation.  The authors of MySQL hereby grant you an additional
   permission to link the program and your derivative works with the
   separately licensed software that they have either included with
   the program or referenced in the documentation.

   This program is distributed in the hope that it will be useful,
   but WITHOUT ANY WARRANTY; without even the implied warranty of
   MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
   GNU General Public License, version 2.0, for more details.

   You should have received a copy of the GNU General Public License
   along with this program; if not, write to the Free Software
   Foundation, Inc., 51 Franklin St, Fifth Floor, Boston, MA 02110-1301  USA
*/

#include <NdbSqlUtil.hpp>
#include "my_config.h"
#include "util/require.h"

#include <atomic>
#include <cmath>
#include <mutex>

#include "my_byteorder.h"
#include "my_sys.h"
#include "mysql/strings/collations.h"
#include "mysql/strings/m_ctype.h"

/*
 * Data types.  The entries must be in the numerical order.
 */

const NdbSqlUtil::Type NdbSqlUtil::m_typeList[] = {
    {// 0
     Type::Undefined, nullptr, nullptr, nullptr},
    {// 1
     Type::Tinyint, cmpTinyint, nullptr, nullptr},
    {// 2
     Type::Tinyunsigned, cmpTinyunsigned, nullptr, nullptr},
    {// 3
     Type::Smallint, cmpSmallint, nullptr, nullptr},
    {// 4
     Type::Smallunsigned, cmpSmallunsigned, nullptr, nullptr},
    {// 5
     Type::Mediumint, cmpMediumint, nullptr, nullptr},
    {// 6
     Type::Mediumunsigned, cmpMediumunsigned, nullptr, nullptr},
    {// 7
     Type::Int, cmpInt, nullptr, nullptr},
    {// 8
     Type::Unsigned, cmpUnsigned, nullptr, nullptr},
    {// 9
     Type::Bigint, cmpBigint, nullptr, nullptr},
    {// 10
     Type::Bigunsigned, cmpBigunsigned, nullptr, nullptr},
    {// 11
     Type::Float, cmpFloat, nullptr, nullptr},
    {// 12
     Type::Double, cmpDouble, nullptr, nullptr},
    {// 13
     Type::Olddecimal, cmpOlddecimal, nullptr, nullptr},
    {// 14
     Type::Char, cmpChar, likeChar, nullptr},
    {// 15
     Type::Varchar, cmpVarchar, likeVarchar, nullptr},
    {// 16
     Type::Binary, cmpBinary, likeBinary, nullptr},
    {// 17
     Type::Varbinary, cmpVarbinary, likeVarbinary, nullptr},
    {// 18
     Type::Datetime, cmpDatetime, nullptr, nullptr},
    {// 19
     Type::Date, cmpDate, nullptr, nullptr},
    {// 20
     Type::Blob, nullptr, nullptr, nullptr},
    {// 21
     Type::Text, nullptr, nullptr, nullptr},
    {// 22
     Type::Bit, cmpBit, nullptr, maskBit},
    {// 23
     Type::Longvarchar, cmpLongvarchar, likeLongvarchar, nullptr},
    {// 24
     Type::Longvarbinary, cmpLongvarbinary, likeLongvarbinary, nullptr},
    {// 25
     Type::Time, cmpTime, nullptr, nullptr},
    {// 26
     Type::Year, cmpYear, nullptr, nullptr},
    {// 27
     Type::Timestamp, cmpTimestamp, nullptr, nullptr},
    {// 28
     Type::Olddecimalunsigned, cmpOlddecimalunsigned, nullptr, nullptr},
    {// 29
     Type::Decimal, cmpDecimal, nullptr, nullptr},
    {// 30
     Type::Decimalunsigned, cmpDecimalunsigned, nullptr, nullptr},
    {// 31
     Type::Time2, cmpTime2, nullptr, nullptr},
    {// 32
     Type::Datetime2, cmpDatetime2, nullptr, nullptr},
    {// 33
     Type::Timestamp2, cmpTimestamp2, nullptr, nullptr},
};

const NdbSqlUtil::Type &NdbSqlUtil::getType(Uint32 typeId) {
  if (typeId < sizeof(m_typeList) / sizeof(m_typeList[0]) &&
      m_typeList[typeId].m_typeId != Type::Undefined) {
    return m_typeList[typeId];
  }
  return m_typeList[Type::Undefined];
}

NdbSqlUtil::Cmp *NdbSqlUtil::getStringResultCmp(Uint32 typeId) {
  if (typeId == Type::Char) {
    return cmpCharAnyLength;
  }
  return getType(typeId).m_cmp;
}

bool NdbSqlUtil::check_compare_values(Uint32 typeId, const void *p1,
                                      unsigned n1, const void *p2,
                                      unsigned n2) {
  unsigned size = 0;
  switch (typeId) {
    case Type::Tinyint:
    case Type::Tinyunsigned:
    case Type::Year:
      size = 1;
      break;
    case Type::Smallint:
    case Type::Smallunsigned:
      size = 2;
      break;
    case Type::Mediumint:
    case Type::Mediumunsigned:
    case Type::Date:
    case Type::Time:
      size = 3;
      break;
    case Type::Int:
    case Type::Unsigned:
    case Type::Timestamp:
      size = 4;
      break;
    case Type::Bigint:
    case Type::Bigunsigned:
    case Type::Datetime:
      size = 8;
      break;
    case Type::Float: {
      /* NaN is not a value in SQL, though cmpFloat can order it */
      if (n1 != 4 || n2 != 4) return false;
      float v1, v2;
      memcpy(&v1, p1, 4);
      memcpy(&v2, p2, 4);
      return !std::isnan(v1) && !std::isnan(v2);
    }
    case Type::Double: {
      if (n1 != 8 || n2 != 8) return false;
      double v1, v2;
      memcpy(&v1, p1, 8);
      memcpy(&v2, p2, 8);
      return !std::isnan(v1) && !std::isnan(v2);
    }
    case Type::Olddecimal:
    case Type::Olddecimalunsigned:
    case Type::Decimal:
    case Type::Decimalunsigned:
    case Type::Binary:
    case Type::Time2:
    case Type::Datetime2:
    case Type::Timestamp2:
      return n1 == n2;
    case Type::Char:
      /* cmpCharAnyLength pads the shorter value */
      return true;
    case Type::Varchar:
    case Type::Varbinary:
    case Type::Longvarchar:
    case Type::Longvarbinary: {
      /* cmpVarchar and its siblings require the length in the prefix to
       * fit the value */
      Uint32 lb = 0;
      Uint32 len = 0;
      return get_var_length(typeId, p1, n1, lb, len) &&
             get_var_length(typeId, p2, n2, lb, len);
    }
    case Type::Bit:
      /* cmpBit compares the shorter length, which must not be 0 */
      return n1 != 0 && n2 != 0;
    default:
      /* Undefined, Blob and Text have no compare function */
      return false;
  }
  return n1 == size && n2 == size;
}

/*
 * Comparison functions.
 */

int NdbSqlUtil::cmpTinyint(const void *info [[maybe_unused]], const void *p1,
                           unsigned n1 [[maybe_unused]], const void *p2,
                           unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 1 && n2 == 1);
  Int8 v1, v2;
  memcpy(&v1, p1, 1);
  memcpy(&v2, p2, 1);
  int w1 = (int)v1;
  int w2 = (int)v2;
  return w1 - w2;
}

int NdbSqlUtil::cmpTinyunsigned(const void *info [[maybe_unused]],
                                const void *p1, unsigned n1 [[maybe_unused]],
                                const void *p2, unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 1 && n2 == 1);
  Uint8 v1, v2;
  memcpy(&v1, p1, 1);
  memcpy(&v2, p2, 1);
  int w1 = (int)v1;
  int w2 = (int)v2;
  return w1 - w2;
}

int NdbSqlUtil::cmpSmallint(const void *info [[maybe_unused]], const void *p1,
                            unsigned n1 [[maybe_unused]], const void *p2,
                            unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 2 && n2 == 2);
  Int16 v1, v2;
  memcpy(&v1, p1, 2);
  memcpy(&v2, p2, 2);
  int w1 = (int)v1;
  int w2 = (int)v2;
  return w1 - w2;
}

int NdbSqlUtil::cmpSmallunsigned(const void *info [[maybe_unused]],
                                 const void *p1, unsigned n1 [[maybe_unused]],
                                 const void *p2, unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 2 && n2 == 2);
  Uint16 v1, v2;
  memcpy(&v1, p1, 2);
  memcpy(&v2, p2, 2);
  int w1 = (int)v1;
  int w2 = (int)v2;
  return w1 - w2;
}

int NdbSqlUtil::cmpMediumint(const void *info [[maybe_unused]], const void *p1,
                             unsigned n1 [[maybe_unused]], const void *p2,
                             unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 3 && n2 == 3);
  uchar b1[4];
  uchar b2[4];
  memcpy(b1, p1, 3);
  b1[3] = 0;
  memcpy(b2, p2, 3);
  b2[3] = 0;
  int w1 = (int)sint3korr(b1);
  int w2 = (int)sint3korr(b2);
  return w1 - w2;
}

int NdbSqlUtil::cmpMediumunsigned(const void *info [[maybe_unused]],
                                  const void *p1, unsigned n1 [[maybe_unused]],
                                  const void *p2,
                                  unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 3 && n2 == 3);
  uchar b1[4];
  uchar b2[4];
  memcpy(b1, p1, 3);
  b1[3] = 0;
  memcpy(b2, p2, 3);
  b2[3] = 0;
  int w1 = (int)uint3korr(b1);
  int w2 = (int)uint3korr(b2);
  return w1 - w2;
}

int NdbSqlUtil::cmpInt(const void *info [[maybe_unused]], const void *p1,
                       unsigned n1 [[maybe_unused]], const void *p2,
                       unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 4 && n2 == 4);
  Int32 v1, v2;
  memcpy(&v1, p1, 4);
  memcpy(&v2, p2, 4);
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

int NdbSqlUtil::cmpUnsigned(const void *info [[maybe_unused]], const void *p1,
                            unsigned n1 [[maybe_unused]], const void *p2,
                            unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 4 && n2 == 4);
  Uint32 v1, v2;
  memcpy(&v1, p1, 4);
  memcpy(&v2, p2, 4);
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

int NdbSqlUtil::cmpBigint(const void *info [[maybe_unused]], const void *p1,
                          unsigned n1 [[maybe_unused]], const void *p2,
                          unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 8 && n2 == 8);
  Int64 v1, v2;
  memcpy(&v1, p1, 8);
  memcpy(&v2, p2, 8);
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

int NdbSqlUtil::cmpBigunsigned(const void *info [[maybe_unused]],
                               const void *p1, unsigned n1 [[maybe_unused]],
                               const void *p2, unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 8 && n2 == 8);
  Uint64 v1, v2;
  memcpy(&v1, p1, 8);
  memcpy(&v2, p2, 8);
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

/*
 * The order of FLOAT and DOUBLE values.  DBTUX needs a fixed order of all
 * values that a column can hold, and NaN is one of them: the MySQL server
 * does not store it, but an NDB API program can, or send it in a bound.
 * NaN is equal to NaN, whatever the sign and the other bits are, and
 * greater than all other values, infinity included.
 */
template <typename T>
static inline int cmpFloatingPoint(T v1, T v2) {
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  if (likely(v1 == v2)) return 0;
  // At least one of them is NaN
  return static_cast<int>(std::isnan(v1)) - static_cast<int>(std::isnan(v2));
}

int NdbSqlUtil::cmpFloat(const void *info [[maybe_unused]], const void *p1,
                         unsigned n1 [[maybe_unused]], const void *p2,
                         unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 4 && n2 == 4);
  float v1, v2;
  memcpy(&v1, p1, 4);
  memcpy(&v2, p2, 4);
  return cmpFloatingPoint(v1, v2);
}

int NdbSqlUtil::cmpDouble(const void *info [[maybe_unused]], const void *p1,
                          unsigned n1 [[maybe_unused]], const void *p2,
                          unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 8 && n2 == 8);
  double v1, v2;
  memcpy(&v1, p1, 8);
  memcpy(&v2, p2, 8);
  return cmpFloatingPoint(v1, v2);
}

int NdbSqlUtil::cmpOlddecimal(const void *info [[maybe_unused]], const void *p1,
                              unsigned n1, const void *p2,
                              unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  int sgn = +1;
  unsigned i = 0;
  while (i < n1) {
    int c1 = v1[i];
    int c2 = v2[i];
    if (c1 == c2) {
      if (c1 == '-') sgn = -1;
    } else if (c1 == '-') {
      return -1;
    } else if (c2 == '-') {
      return +1;
    } else if (c1 < c2) {
      return -1 * sgn;
    } else {
      return +1 * sgn;
    }
    i++;
  }
  return 0;
}

int NdbSqlUtil::cmpOlddecimalunsigned(const void *info, const void *p1,
                                      unsigned n1, const void *p2,
                                      unsigned n2) {
  return cmpOlddecimal(info, p1, n1, p2, n2);
}

int NdbSqlUtil::cmpDecimal(const void *info [[maybe_unused]], const void *p1,
                           unsigned n1, const void *p2,
                           unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

int NdbSqlUtil::cmpDecimalunsigned(const void *info [[maybe_unused]],
                                   const void *p1, unsigned n1, const void *p2,
                                   unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

int NdbSqlUtil::cmpChar(const void *info, const void *p1, unsigned n1,
                        const void *p2, unsigned n2) {
  // Require same lengths
  assert(info != nullptr && n1 == n2);
  return cmpCharAnyLength(info, p1, n1, p2, n2);
}

/*
 * Two CHAR values of different lengths compare as in SQL: a PAD SPACE
 * collation pads the shorter one with spaces (strnncollsp), and a NO_PAD
 * collation compares both without their trailing spaces.
 */
int NdbSqlUtil::cmpCharAnyLength(const void *info, const void *p1,
                                 unsigned n1, const void *p2, unsigned n2) {
  assert(info != nullptr);
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  const CHARSET_INFO *cs = (const CHARSET_INFO *)info;

  // Comparing with a NO_PAD collation requires trailing spaces to be stripped.
  if (cs->pad_attribute == NO_PAD) {
    n1 = cs->cset->lengthsp(cs, (const char *)p1, n1);
    n2 = cs->cset->lengthsp(cs, (const char *)p2, n2);
  }
  return (*cs->coll->strnncollsp)(cs, v1, n1, v2, n2);
}

int NdbSqlUtil::cmpVarchar(const void *info, const void *p1, unsigned n1,
                           const void *p2, unsigned n2) {
  assert(info != nullptr);
  const uint lb = 1;
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  uint m1 = v1[0];
  uint m2 = v2[0];
  require(lb + m1 <= n1 && lb + m2 <= n2);
  const CHARSET_INFO *cs = (const CHARSET_INFO *)info;
  // compare with space padding
  return (*cs->coll->strnncollsp)(cs, v1 + lb, m1, v2 + lb, m2);
}

int NdbSqlUtil::cmpBinary(const void *info [[maybe_unused]], const void *p1,
                          unsigned n1, const void *p2,
                          unsigned n2 [[maybe_unused]]) {
  // Require same lengths
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

static int cmpVarbinary(const void *p1, unsigned n1, const void *p2,
                        unsigned n2) {
  // Allow different lengths
  int k = 0;
  if (likely(n1 == n2)) {
    k = memcmp(p1, p2, n1);
  } else if (n1 < n2) {
    k = memcmp(p1, p2, n1);
    if (k == 0) k = -1;
  } else {  // (n1 > n2)
    k = memcmp(p1, p2, n2);
    if (k == 0) k = +1;
  }
  return k;
}

int NdbSqlUtil::cmpVarbinary(const void *info [[maybe_unused]], const void *p1,
                             unsigned n1, const void *p2, unsigned n2) {
  assert(info == nullptr);
  const uint lb = 1;
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  uint m1 = v1[0];
  uint m2 = v2[0];
  require(lb + m1 <= n1 && lb + m2 <= n2);
  return ::cmpVarbinary(v1 + lb, m1, v2 + lb, m2);
}

int NdbSqlUtil::cmpDatetime(const void *info [[maybe_unused]], const void *p1,
                            unsigned n1 [[maybe_unused]], const void *p2,
                            unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 8 && n2 == 8);
  Int64 v1, v2;
  memcpy(&v1, p1, sizeof(Int64));
  memcpy(&v2, p2, sizeof(Int64));
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

int NdbSqlUtil::cmpDate(const void *info [[maybe_unused]], const void *p1,
                        unsigned n1 [[maybe_unused]], const void *p2,
                        unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 3 && n2 == 3);
  uchar b1[4];
  uchar b2[4];
  memcpy(b1, p1, 3);
  b1[3] = 0;
  memcpy(b2, p2, 3);
  b2[3] = 0;
  // from Field_newdate::val_int
  int w1 = (int)uint3korr(b1);
  int w2 = (int)uint3korr(b2);
  return w1 - w2;
}

// not supported
int NdbSqlUtil::cmpBlob(const void * /*info*/, const void * /*p1*/,
                        unsigned /*n1*/, const void * /*p2*/, unsigned /*n2*/) {
  assert(false);
  return 0;
}

// not supported
int NdbSqlUtil::cmpText(const void * /*info*/, const void * /*p1*/,
                        unsigned /*n1*/, const void * /*p2*/, unsigned /*n2*/) {
  assert(false);
  return 0;
}

int NdbSqlUtil::cmpBit(const void *info, const void *p1, unsigned n1,
                       const void *p2, unsigned n2) {
  /* Bitfields are stored as 32-bit words
   * This means that a byte-by-byte comparison will not work on all platforms
   * We do a word-wise comparison of the significant bytes.
   * It is assumed that insignificant bits (but not bytes) are zeroed in the
   * passed values.
   */
  const Uint32 bytes = MIN(n1, n2);
  Uint32 words = (bytes + 3) >> 2;

  /* Don't expect either value to be length zero */
  assert(words);

  /* Check ptr alignment */
  if (unlikely(((((UintPtr)p1) & 3) != 0) || ((((UintPtr)p2) & 3) != 0))) {
    Uint32 copyP1[MAX_TUPLE_SIZE_IN_WORDS];
    Uint32 copyP2[MAX_TUPLE_SIZE_IN_WORDS];
    memcpy(copyP1, p1, words << 2);
    memcpy(copyP2, p2, words << 2);

    return cmpBit(info, copyP1, bytes, copyP2, bytes);
  }

  const Uint32 *wp1 = (const Uint32 *)p1;
  const Uint32 *wp2 = (const Uint32 *)p2;
  while (--words) {
    if (*wp1 < *wp2) return -1;
    if (*(wp1++) > *(wp2++)) return 1;
  }

  /* For the last word, we mask out any insignificant bytes */
  const Uint32 sigBytes = bytes & 3;  // 0..3; 0 == all bytes significant
  const Uint32 mask = sigBytes ? (1 << (sigBytes * 8)) - 1 : ~0;
  const Uint32 lastWord1 = *wp1 & mask;
  const Uint32 lastWord2 = *wp2 & mask;

  if (lastWord1 < lastWord2) return -1;
  if (lastWord1 > lastWord2) return 1;

  return 0;
}

int NdbSqlUtil::cmpTime(const void *info [[maybe_unused]], const void *p1,
                        unsigned n1 [[maybe_unused]], const void *p2,
                        unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 3 && n2 == 3);
  uchar b1[4];
  uchar b2[4];
  memcpy(b1, p1, 3);
  b1[3] = 0;
  memcpy(b2, p2, 3);
  b2[3] = 0;
  // from Field_time::val_int
  int j1 = (int)sint3korr(b1);
  int j2 = (int)sint3korr(b2);
  if (j1 < j2) return -1;
  if (j1 > j2) return +1;
  return 0;
}

// not yet

int NdbSqlUtil::cmpLongvarchar(const void *info, const void *p1, unsigned n1,
                               const void *p2, unsigned n2) {
  assert(info != nullptr);
  const uint lb = 2;
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  uint m1 = v1[0] | (v1[1] << 8);
  uint m2 = v2[0] | (v2[1] << 8);
  require(lb + m1 <= n1 && lb + m2 <= n2);
  const CHARSET_INFO *cs = (const CHARSET_INFO *)info;
  // compare with space padding
  return (*cs->coll->strnncollsp)(cs, v1 + lb, m1, v2 + lb, m2);
}

int NdbSqlUtil::cmpLongvarbinary(const void *info [[maybe_unused]],
                                 const void *p1, unsigned n1, const void *p2,
                                 unsigned n2) {
  assert(info == nullptr);
  const uint lb = 2;
  const uchar *v1 = (const uchar *)p1;
  const uchar *v2 = (const uchar *)p2;
  uint m1 = v1[0] | (v1[1] << 8);
  uint m2 = v2[0] | (v2[1] << 8);
  require(lb + m1 <= n1 && lb + m2 <= n2);
  return ::cmpVarbinary(v1 + lb, m1, v2 + lb, m2);
}

int NdbSqlUtil::cmpYear(const void *info [[maybe_unused]], const void *p1,
                        unsigned n1 [[maybe_unused]], const void *p2,
                        unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 1 && n2 == 1);
  Uint8 v1, v2;
  memcpy(&v1, p1, 1);
  memcpy(&v2, p2, 1);
  int w1 = (int)v1;
  int w2 = (int)v2;
  return w1 - w2;
}

int NdbSqlUtil::cmpTimestamp(const void *info [[maybe_unused]], const void *p1,
                             unsigned n1 [[maybe_unused]], const void *p2,
                             unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == 4 && n2 == 4);
  Uint32 v1, v2;
  memcpy(&v1, p1, 4);
  memcpy(&v2, p2, 4);
  if (v1 < v2) return -1;
  if (v1 > v2) return +1;
  return 0;
}

// times with fractional seconds are big-endian binary-comparable

int NdbSqlUtil::cmpTime2(const void *info [[maybe_unused]], const void *p1,
                         unsigned n1, const void *p2,
                         unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

int NdbSqlUtil::cmpDatetime2(const void *info [[maybe_unused]], const void *p1,
                             unsigned n1, const void *p2,
                             unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

int NdbSqlUtil::cmpTimestamp2(const void *info [[maybe_unused]], const void *p1,
                              unsigned n1, const void *p2,
                              unsigned n2 [[maybe_unused]]) {
  assert(info == nullptr && n1 == n2);
  return memcmp(p1, p2, n1);
}

// like

static const int ndb_wild_prefix = '\\';
static const int ndb_wild_one = '_';
static const int ndb_wild_many = '%';

/*
 * The ASCII fast path of LIKE (RONDB-1124, see
 * storage/ndb/claude_files/pushdown_join_aggregation/
 * like_ascii_fast_path_plan.md).
 *
 * The wildcmp of each collation listed below reads the value and the
 * pattern one character at a time, and whether a character of the
 * value matches a character of the pattern depends on those two
 * characters only (strings/):
 *   latin1_swedish_ci          my_wildcmp_8bit: sort_order[] of the bytes
 *   latin1_bin, binary         my_wildcmp_bin: the bytes
 *   utf8mb3_general_ci,        my_wildcmp_unicode: the caseinfo sort
 *   utf8mb4_general_ci           weights of the characters
 *   utf8mb3_bin, utf8mb4_bin,  my_wildcmp_mb_bin: the bytes
 *   utf8mb4_0900_bin
 *   utf8mb4_0900_ai_ci,        my_wildcmp_uca: my_uca_charcmp_900, the
 *   utf8mb4_0900_as_cs           weights of the characters
 * In each of them a byte below 0x80 is one character, the ASCII one.
 * For an ASCII value and a pattern without '_' and without the escape,
 * LIKE is then: split the pattern at '%' into pieces; the piece before
 * the first '%' must be at the start of the value, the piece after the
 * last '%' at its end, after the first one, and the pieces between in
 * that order in between, a character of a piece matching the character
 * of the value under it.  wildcmp searches every place of each piece
 * (and stops when a later piece is nowhere in the rest of the value);
 * taking the first place of each piece between gives the same answer,
 * as a piece placed earlier leaves more of the value to the ones after
 * it.  like_ascii_match does that.
 *
 * Which bytes match is a table per collation, fold[128]: value byte v
 * matches pattern byte p when fold[v] == fold[p].  The table is derived
 * from the collation's own wildcmp, from the one-character value v and
 * the one-character pattern p, for every v below 0x80 and every p that
 * the fast path takes in a pattern, and then checked against wildcmp
 * for all of them, with the pattern p and with the pattern '%p' (the
 * search after a '%' compares there).  A collation that fails the check
 * gets no fast path.  In utf8mb4_0900_ai_ci a control character such as
 * 0x01 has no weights: it matches another such character but no
 * printable one, so its fold is that of no pattern byte.
 *
 * The collation numbers are fixed (they are stored in table
 * definitions), and the name is compared as well before a table is
 * derived.  A tailored UCA collation such as utf8mb4_es_trad_0900_ai_ci
 * and the ucs2, utf16 and utf32 ones (a byte below 0x80 is not a
 * character there) are not on the list.
 *
 * init_like_ascii_fast_path derives the tables of all collations on the
 * list once, into like_ascii_storage (static, never freed), and
 * publishes each with a release store into like_ascii_tables, which
 * LIKE reads with an acquire load.  The data node calls it in
 * ndbd_run() before its block threads start, so the derivation (about
 * 23,500 one-character wildcmp calls per collation) never runs in a
 * signal.  LIKE never derives a table: in a process that did not call
 * init_like_ascii_fast_path (mysqld, an API program) every collation
 * uses wildcmp.
 */
namespace {

struct LikeAsciiCollation {
  Uint32 number;
  const char *name;
};

constexpr LikeAsciiCollation like_ascii_collations[] = {
    {8, "latin1_swedish_ci"},   {33, "utf8mb3_general_ci"},
    {45, "utf8mb4_general_ci"}, {46, "utf8mb4_bin"},
    {47, "latin1_bin"},         {63, "binary"},
    {83, "utf8mb3_bin"},        {255, "utf8mb4_0900_ai_ci"},
    {278, "utf8mb4_0900_as_cs"}, {309, "utf8mb4_0900_bin"}};

constexpr Uint32 like_ascii_collation_count =
    sizeof(like_ascii_collations) / sizeof(like_ascii_collations[0]);

constexpr Uint32 like_ascii_fold_size = 0x80;

/* The fold of a value byte that matches no pattern byte */
constexpr Uint8 like_ascii_no_class = 0xFF;

/* The table of each collation on the list, written once */
Uint8 like_ascii_storage[like_ascii_collation_count][like_ascii_fold_size];

/* By collation number: the table in like_ascii_storage of a collation
 * that has the fast path, nullptr for every other one */
std::atomic<const Uint8 *> like_ascii_tables[MY_ALL_CHARSETS_SIZE];

std::once_flag like_ascii_once;

/* The number of collations init_like_ascii_fast_path published */
Uint32 like_ascii_published = 0;

/* A byte the fast path takes as a character of a pattern */
inline bool like_ascii_literal(int b) {
  return b >= 0x20 && b <= 0x7E && b != ndb_wild_many && b != ndb_wild_one &&
         b != ndb_wild_prefix;
}

/* Whether cs's wildcmp matches the one-character value v to pattern */
bool like_ascii_wildcmp_match(const CHARSET_INFO *cs, int v,
                              const char *pattern, size_t patternLen) {
  const char value = static_cast<char>(v);
  return (*cs->coll->wildcmp)(cs, &value, &value + 1, pattern,
                              pattern + patternLen, ndb_wild_prefix,
                              ndb_wild_one, ndb_wild_many) == 0;
}

/*
 * Derive the table of cs into fold from its wildcmp and check it.
 * Returns false when cs is not ASCII-compatible or its LIKE does not
 * fit a table.
 */
bool like_ascii_derive(const CHARSET_INFO *cs, Uint8 *fold) {
  /* A byte below 0x80 is one character, the ASCII one */
  if (cs->mbminlen != 1) return false;
  for (int b = 0; b < 0x80; b++) {
    const uint8_t ch = static_cast<uint8_t>(b);
    my_wc_t wc = 0;
    if ((*cs->cset->mb_wc)(cs, &wc, &ch, &ch + 1) != 1 ||
        wc != static_cast<my_wc_t>(b)) {
      return false;
    }
  }
  /* The fold of v is the first pattern byte that v matches */
  for (int v = 0; v < 0x80; v++) {
    fold[v] = like_ascii_no_class;
    for (int p = 0x20; p <= 0x7E; p++) {
      if (!like_ascii_literal(p)) continue;
      const char single = static_cast<char>(p);
      if (like_ascii_wildcmp_match(cs, v, &single, 1)) {
        fold[v] = static_cast<Uint8>(p);
        break;
      }
    }
  }
  /* v matches p exactly when their folds are equal, at the start of a
   * pattern and after a '%' */
  for (int v = 0; v < 0x80; v++) {
    for (int p = 0x20; p <= 0x7E; p++) {
      if (!like_ascii_literal(p)) continue;
      const bool same = (fold[v] == fold[p]);
      const char anchored[1] = {static_cast<char>(p)};
      const char floating[2] = {static_cast<char>(ndb_wild_many),
                                static_cast<char>(p)};
      if (like_ascii_wildcmp_match(cs, v, anchored, 1) != same ||
          like_ascii_wildcmp_match(cs, v, floating, 2) != same) {
        return false;
      }
    }
  }
  return true;
}

/*
 * Derive and publish the table of every collation on the list that this
 * process has, whose name is the listed one and whose LIKE fits a
 * table.
 */
void like_ascii_init_once() {
  for (Uint32 i = 0; i < like_ascii_collation_count; i++) {
    const Uint32 number = like_ascii_collations[i].number;
    const CHARSET_INFO *cs = get_charset(number, MYF(0));
    if (cs == nullptr || cs->number != number || cs->m_coll_name == nullptr ||
        strcmp(cs->m_coll_name, like_ascii_collations[i].name) != 0) {
      continue;
    }
    if (!like_ascii_derive(cs, like_ascii_storage[i])) continue;
    like_ascii_tables[number].store(like_ascii_storage[i],
                                    std::memory_order_release);
    like_ascii_published++;
  }
}

/* The table of cs, or nullptr when cs has no fast path */
inline const Uint8 *like_ascii_fold(const CHARSET_INFO *cs) {
  if (unlikely(cs->number >= MY_ALL_CHARSETS_SIZE)) return nullptr;
  return like_ascii_tables[cs->number].load(std::memory_order_acquire);
}

/*
 * LIKE of an ASCII value and a pattern of '%' and characters, fold
 * telling which bytes match: 0 for a match, 1 for none.
 */
int like_ascii_match(const Uint8 *fold, const uchar *value, unsigned valueLen,
                     const uchar *pattern, unsigned patternLen) {
  /* The piece before the first '%' is at the start of the value */
  unsigned pi = 0;
  unsigned vi = 0;
  while (pi < patternLen && pattern[pi] != ndb_wild_many) {
    if (vi == valueLen || fold[value[vi]] != fold[pattern[pi]]) return 1;
    pi++;
    vi++;
  }
  if (pi == patternLen) {
    /* No '%': the pattern is the whole value */
    return (vi == valueLen) ? 0 : 1;
  }
  /* The piece after the last '%' is at the end, after the first piece */
  unsigned pe = patternLen;
  while (pattern[pe - 1] != ndb_wild_many) pe--;
  const unsigned lastLen = patternLen - pe;
  if (valueLen - vi < lastLen) return 1;
  const unsigned ve = valueLen - lastLen;
  for (unsigned k = 0; k < lastLen; k++) {
    if (fold[value[ve + k]] != fold[pattern[pe + k]]) return 1;
  }
  /* Each piece between, in order, at its first place in value[vi, ve);
   * pattern[pe - 1] is the last '%' */
  while (pi < pe) {
    if (pattern[pi] == ndb_wild_many) {
      pi++;
      continue;
    }
    unsigned pieceEnd = pi + 1;
    while (pattern[pieceEnd] != ndb_wild_many) pieceEnd++;
    const unsigned pieceLen = pieceEnd - pi;
    const Uint8 first = fold[pattern[pi]];
    for (;;) {
      if (ve - vi < pieceLen) return 1;
      if (fold[value[vi]] == first) {
        unsigned k = 1;
        while (k < pieceLen && fold[value[vi + k]] == fold[pattern[pi + k]]) {
          k++;
        }
        if (k == pieceLen) break;
      }
      vi++;
    }
    vi += pieceLen;
    pi = pieceEnd;
  }
  return 0;
}

}  // namespace

int NdbSqlUtil::like_ascii_fast_path(const CHARSET_INFO *cs,
                                     const uchar *value, unsigned valueLen,
                                     const uchar *pattern,
                                     unsigned patternLen) {
  const Uint8 *fold = like_ascii_fold(cs);
  if (fold == nullptr) return LikeAsciiNotApplicable;
  /* The pattern comes with the row: '%' and characters only */
  for (unsigned i = 0; i < patternLen; i++) {
    const int b = pattern[i];
    if (b != ndb_wild_many && !like_ascii_literal(b)) {
      return LikeAsciiNotApplicable;
    }
  }
  /* The value: no byte of 0x80 or more, 8 bytes at a time */
  Uint64 bits = 0;
  unsigned pos = 0;
  for (; pos + 8 <= valueLen; pos += 8) {
    Uint64 word;
    memcpy(&word, value + pos, 8);
    bits |= word;
  }
  for (; pos < valueLen; pos++) bits |= value[pos];
  if ((bits & 0x8080808080808080ULL) != 0) return LikeAsciiNotApplicable;
  return like_ascii_match(fold, value, valueLen, pattern, patternLen);
}

bool NdbSqlUtil::has_like_ascii_fast_path(const CHARSET_INFO *cs) {
  return like_ascii_fold(cs) != nullptr;
}

Uint32 NdbSqlUtil::init_like_ascii_fast_path() {
  std::call_once(like_ascii_once, like_ascii_init_once);
  return like_ascii_published;
}

int NdbSqlUtil::likeChar(const void *info, const void *p1, unsigned n1,
                         const void *p2, unsigned n2) {
  const char *v1 = (const char *)p1;
  const char *v2 = (const char *)p2;
  const CHARSET_INFO *cs = (const CHARSET_INFO *)(info);
  // strip end spaces to match (incorrect) MySQL behaviour
  n1 = (unsigned)(*cs->cset->lengthsp)(cs, v1, n1);
  const int fast = like_ascii_fast_path(cs, (const uchar *)v1, n1,
                                        (const uchar *)v2, n2);
  if (fast != LikeAsciiNotApplicable) return fast;
  int k = (*cs->coll->wildcmp)(cs, v1, v1 + n1, v2, v2 + n2, ndb_wild_prefix,
                               ndb_wild_one, ndb_wild_many);
  return k == 0 ? 0 : +1;
}

int NdbSqlUtil::likeBinary(const void *info [[maybe_unused]], const void *p1,
                           unsigned n1, const void *p2, unsigned n2) {
  assert(info == nullptr);
  return likeChar(&my_charset_bin, p1, n1, p2, n2);
}

int NdbSqlUtil::likeVarchar(const void *info, const void *p1, unsigned n1,
                            const void *p2, unsigned n2) {
  const unsigned lb = 1;
  if (n1 >= lb) {
    const uchar *v1 = (const uchar *)p1;
    const uchar *v2 = (const uchar *)p2;
    unsigned m1 = *v1;
    unsigned m2 = n2;
    if (lb + m1 <= n1) {
      const char *w1 = (const char *)v1 + lb;
      const char *w2 = (const char *)v2;
      const CHARSET_INFO *cs = (const CHARSET_INFO *)(info);
      const int fast = like_ascii_fast_path(cs, v1 + lb, m1, v2, m2);
      if (fast != LikeAsciiNotApplicable) return fast;
      int k =
          (*cs->coll->wildcmp)(cs, w1, w1 + m1, w2, w2 + m2, ndb_wild_prefix,
                               ndb_wild_one, ndb_wild_many);
      return k == 0 ? 0 : +1;
    }
  }
  return -1;
}

int NdbSqlUtil::likeVarbinary(const void *info [[maybe_unused]], const void *p1,
                              unsigned n1, const void *p2, unsigned n2) {
  assert(info == nullptr);
  return likeVarchar(&my_charset_bin, p1, n1, p2, n2);
}

int NdbSqlUtil::likeLongvarchar(const void *info, const void *p1, unsigned n1,
                                const void *p2, unsigned n2) {
  const unsigned lb = 2;
  if (n1 >= lb) {
    const uchar *v1 = (const uchar *)p1;
    const uchar *v2 = (const uchar *)p2;
    unsigned m1 = uint2korr(v1);
    unsigned m2 = n2;
    if (lb + m1 <= n1) {
      const char *w1 = (const char *)v1 + lb;
      const char *w2 = (const char *)v2;
      const CHARSET_INFO *cs = (const CHARSET_INFO *)(info);
      const int fast = like_ascii_fast_path(cs, v1 + lb, m1, v2, m2);
      if (fast != LikeAsciiNotApplicable) return fast;
      int k =
          (*cs->coll->wildcmp)(cs, w1, w1 + m1, w2, w2 + m2, ndb_wild_prefix,
                               ndb_wild_one, ndb_wild_many);
      return k == 0 ? 0 : +1;
    }
  }
  return -1;
}

int NdbSqlUtil::likeLongvarbinary(const void *info [[maybe_unused]],
                                  const void *p1, unsigned n1, const void *p2,
                                  unsigned n2) {
  assert(info == nullptr);
  return likeLongvarchar(&my_charset_bin, p1, n1, p2, n2);
}

// mask Functions

int NdbSqlUtil::maskBit(const void *data, unsigned dataLen, const void *mask,
                        unsigned maskLen, bool cmpZero) {
  /* Bitfields are stored in word oriented form, so we must compare them in that
   * style as well
   * It is assumed that insignificant bits (but not bytes) in the passed values
   * are zeroed
   */
  const Uint32 bytes = MIN(dataLen, maskLen);
  Uint32 words = (bytes + 3) >> 2;

  /* Don't expect either value to be length zero */
  assert(words);

  /* Check ptr alignment */
  if (unlikely(((((UintPtr)data) & 3) != 0) || ((((UintPtr)mask) & 3) != 0))) {
    Uint32 copydata[MAX_TUPLE_SIZE_IN_WORDS];
    Uint32 copymask[MAX_TUPLE_SIZE_IN_WORDS];
    memcpy(copydata, data, words << 2);
    memcpy(copymask, mask, words << 2);

    return maskBit(data, bytes, mask, bytes, cmpZero);
  }

  const Uint32 *wdata = (const Uint32 *)data;
  const Uint32 *wmask = (const Uint32 *)mask;

  if (cmpZero) {
    while (--words) {
      if ((*(wdata++) & *(wmask++)) != 0) return 1;
    }

    /* For the last word, we mask out any insignificant bytes */
    const Uint32 sigBytes = bytes & 3;  // 0..3; 0 == all bytes significant
    const Uint32 comparisonMask = sigBytes ? (1 << (sigBytes * 8)) - 1 : ~0;
    const Uint32 lastDataWord = *wdata & comparisonMask;
    const Uint32 lastMaskWord = *wmask & comparisonMask;

    if ((lastDataWord & lastMaskWord) != 0) return 1;

    return 0;
  } else {
    while (--words) {
      if ((*(wdata++) & *wmask) != *wmask) return 1;

      wmask++;
    }

    /* For the last word, we mask out any insignificant bytes */
    const Uint32 sigBytes = bytes & 3;  // 0..3; 0 == all bytes significant
    const Uint32 comparisonMask = sigBytes ? (1 << (sigBytes * 8)) - 1 : ~0;
    const Uint32 lastDataWord = *wdata & comparisonMask;
    const Uint32 lastMaskWord = *wmask & comparisonMask;

    if ((lastDataWord & lastMaskWord) != lastMaskWord) return 1;

    return 0;
  }
}

// check charset

uint NdbSqlUtil::check_column_for_pk(Uint32 typeId, const void *info) {
  const Type &type = getType(typeId);
  switch (type.m_typeId) {
    case Type::Char:
    case Type::Varchar:
    case Type::Longvarchar: {
      const CHARSET_INFO *cs = (const CHARSET_INFO *)info;
      if (cs != nullptr && cs->cset != nullptr && cs->coll != nullptr) {
        /**
         * Check that we can produce a hash value
         * - NO_PAD collations use the builtin hash_sort function
         *   creating a single 'ulong' value.
         */
        if (cs->pad_attribute == NO_PAD) {
          if (cs->coll->hash_sort != nullptr) return 0;
        }
        /**
         * 'Old' NO_PAD collations will 'multiply' the size of the
         * frm'ed result. Check that it is within supported limits.
         */
        else if (cs->strxfrm_multiply > 0 &&
                 cs->strxfrm_multiply <= MAX_XFRM_MULTIPLY) {
          return 0;
        }
      }
      // Fall through; can't 'hash' this charset.
      return 743;
    } break;
    case Type::Undefined:
    case Type::Blob:
    case Type::Text:
    case Type::Bit:
      break;
    default:
      return 0;
  }
  return 906;
}

uint NdbSqlUtil::check_column_for_hash_index(Uint32 typeId, const void *info) {
  return check_column_for_pk(typeId, info);
}

uint NdbSqlUtil::check_column_for_ordered_index(Uint32 typeId,
                                                const void *info) {
  const Type &type = getType(typeId);
  if (type.m_cmp == nullptr) return false;
  switch (type.m_typeId) {
    case Type::Char:
    case Type::Varchar:
    case Type::Longvarchar: {
      // Note: Only strnncollsp used for compare - no strnxfrm!
      const CHARSET_INFO *cs = (const CHARSET_INFO *)info;
      if (cs != nullptr && cs->cset != nullptr && cs->coll != nullptr &&
          cs->coll->strnncollsp != nullptr)
        return 0;
      else
        return 743;
    } break;
    case Type::Undefined:
    case Type::Blob:
    case Type::Text:
    case Type::Bit:  // can be fixed
      break;
    default:
      return 0;
  }
  return 906;
}

// utilities

bool NdbSqlUtil::get_var_length(Uint32 typeId, const void *p, unsigned attrlen,
                                Uint32 &lb, Uint32 &len) {
  const unsigned char *const src = (const unsigned char *)p;
  switch (typeId) {
    case NdbSqlUtil::Type::Varchar:
    case NdbSqlUtil::Type::Varbinary:
      lb = 1;
      if (attrlen >= lb) {
        len = src[0];
        if (attrlen >= lb + len) return true;
      }
      break;
    case NdbSqlUtil::Type::Longvarchar:
    case NdbSqlUtil::Type::Longvarbinary:
      lb = 2;
      if (attrlen >= lb) {
        len = src[0] + (src[1] << 8);
        if (attrlen >= lb + len) return true;
      }
      break;
    default:
      lb = 0;
      len = attrlen;
      return true;
      break;
  }
  return false;
}

bool NdbSqlUtil::substr_result_type(Uint32 srcTypeId, Uint32 srcMaxBytes,
                                    const CHARSET_INFO *cs, Uint32 len,
                                    SubstrType *res) {
  Uint32 srcLb = 0;
  switch (srcTypeId) {
    case Type::Char:
      srcLb = 0;
      break;
    case Type::Varchar:
      srcLb = 1;
      break;
    case Type::Longvarchar:
      srcLb = 2;
      break;
    default:
      return false;
  }
  if (cs == nullptr || srcMaxBytes < srcLb) {
    return false;
  }
  /* No more than the column holds, and no more than len characters take */
  Uint64 maxPayload = srcMaxBytes - srcLb;
  if (len != 0 && Uint64(len) * cs->mbmaxlen < maxPayload) {
    maxPayload = Uint64(len) * cs->mbmaxlen;
  }
  res->maxPayload = Uint32(maxPayload);
  if (maxPayload <= 255) {
    res->typeId = Type::Varchar;
    res->lb = 1;
  } else {
    res->typeId = Type::Longvarchar;
    res->lb = 2;
  }
  return true;
}

int NdbSqlUtil::substr_slice(Uint32 srcTypeId, const CHARSET_INFO *cs,
                             const void *src, Uint32 srcLen, Uint32 pos,
                             Uint32 len, Uint32 lb, void *dst,
                             Uint32 dstSize) {
  if (cs == nullptr || pos == 0 || (lb != 1 && lb != 2) ||
      (srcTypeId != Type::Char && srcTypeId != Type::Varchar &&
       srcTypeId != Type::Longvarchar)) {
    return -1;
  }
  Uint32 srcLb = 0;
  Uint32 valueLen = 0;
  if (!get_var_length(srcTypeId, src, srcLen, srcLb, valueLen)) {
    return -1;
  }
  const char *const value = (const char *)src + srcLb;
  if (srcTypeId == Type::Char) {
    valueLen = Uint32(cs->cset->lengthsp(cs, value, valueLen));
  }
  /* charpos gives a position past the value when the value has fewer
   * characters, and my_charpos_8bit does not look at the value at all. */
  size_t n = 0;
  const size_t start =
      cs->cset->charpos(cs, value, value + valueLen, pos - 1);
  if (start < valueLen) {
    n = valueLen - start;
    if (len != 0) {
      const size_t wanted = cs->cset->charpos(cs, value + start,
                                               value + valueLen, len);
      if (wanted < n) {
        n = wanted;
      }
    }
  }
  if (n > (lb == 1 ? 255u : 0xFFFFu) || lb + n > dstSize) {
    return -1;
  }
  uchar *const out = (uchar *)dst;
  /* dst may be src: move the bytes before the prefix overwrites them */
  memmove(out + lb, value + start, n);
  out[0] = uchar(n & 0xFF);
  if (lb == 2) {
    out[1] = uchar(n >> 8);
  }
  return int(lb + n);
}

/**
 * Normalize string for **hashing**.
 * To compare strings, use the NdbSqlUtil::cmp*() methods.
 *
 * xfrm'ed strings are guaranteed to be binary equal for
 * strings defined as equal by the specified charset collation.
 *
 * However, the opposite is not true: unequal strings may
 * be xfrm'ed into the same binary representation.
 */

/**
 * Backward bug compatible implementation of strnxfrm.
 *
 * Even if bug#7284: 'strnxfrm generates different results for equal strings'
 * is fixed long ago, we still have to keep this method:
 * The suggested fix for that bug was:
 *
 *   'Pad the result not with 0x00 character, but with weight
 *    corresponding to the space character'.
 *
 * However, only PAD SPACE collations do this; NO PAD collations
 * are likely to return a 'dst' not being completely padded
 * unless the MY_STRXFRM_PAD_TO_MAXLEN flag is given.
 *
 * So we still have to handle the 'unlikely' case 'n3 < (int)dstLen'.
 */

/**
 * Used to verify that the strnxfrm is only used for hashing:
 * zero-fill xfrm'ed string, which will give a valid hash pattern,
 * but break any misuse in strings compare
 */
static const bool verify_hash_only_usage = false;

static inline int strnxfrm_bug7284(const CHARSET_INFO *cs, uchar *dst,
                                   unsigned dstLen, const uchar *src,
                                   unsigned srcLen) {
  // strxfrm argument string - returns no error indication
  const int n3 =
      (int)(*cs->coll->strnxfrm)(cs, dst, dstLen, (uint)dstLen, src, srcLen, 0);

  if (unlikely(n3 < (int)dstLen)) {
    unsigned char nsp[20];  // native space char
    unsigned char xsp[20];  // strxfrm-ed space char
#ifdef VM_TRACE
    memset(nsp, 0x1f, sizeof(nsp));
    memset(xsp, 0x1f, sizeof(xsp));
#endif
    // convert from unicode codepoint for space
    const int n1 =
        (*cs->cset->wc_mb)(cs, (my_wc_t)0x20, nsp, nsp + sizeof(nsp));
    if (n1 <= 0) return -1;
    // strxfrm to binary
    const int n2 = (int)(*cs->coll->strnxfrm)(cs, xsp, sizeof(xsp),
                                              (uint)sizeof(xsp), nsp, n1, 0);
    if (n2 <= 0) return -1;

    // pad with strxfrm-ed space chars
    int n4 = n3;
    while (n4 < (int)dstLen) {
      dst[n4] = xsp[(n4 - n3) % n2];
      n4++;
    }
  }

  if (verify_hash_only_usage) memset(dst, 0, dstLen);

  // no check for partial last
  return dstLen;
}

int NdbSqlUtil::strnxfrm_hash(const CHARSET_INFO *cs, Uint32 typeId, uchar *dst,
                              unsigned bufLen, const uchar *src,
                              unsigned srcLen, unsigned maxLen) {
  /**
   * The NO_PAD Unicode-9.0 collations were introduced in MySQL-9.0.
   * As we dont have to be bug-compatible when these (new) collations
   * are used, we use the hash function provided by the collation
   * directly, and use the calculated hash value as our contribution
   * to the xfrm'ed hash string.
   */
  if (cs->pad_attribute == NO_PAD && cs != &my_charset_bin) {
    assert(typeId == NdbSqlUtil::Type::Char ||
           typeId == NdbSqlUtil::Type::Varchar ||
           typeId == NdbSqlUtil::Type::Longvarchar);

    // Fixed length char need trailing spaces to be stripped if NO_PAD
    if (typeId == NdbSqlUtil::Type::Char)
      srcLen =
          cs->cset->lengthsp(cs, reinterpret_cast<const char *>(src), srcLen);

    // Hash the string using the collations hash function.
    uint64 hash = 0, n2 = 0;
    (*cs->coll->hash_sort)(cs, src, srcLen, &hash, &n2);

    if (verify_hash_only_usage)  // Debug only
      hash = 0;

    // Store the hash as part of the normalized hash string:
    if (likely(sizeof(hash) <= bufLen)) {
      memcpy(dst, &hash, sizeof(hash));
      return sizeof(hash);
    }
  }
  /**
   * Need to be bug- and feature-compatible with older collations.
   * Produce the fully xfrm'ed and space padded string.
   * May unfortunately become quite huge, adding significant
   * overhead when later md5_hash'ing (the space padding)
   */
  else if (likely(cs->strxfrm_multiply > 0)) {
    /**
     * Old transformation, pre-8.0 unicode-9.0 charset:
     *
     * Varchar end-spaces are ignored in comparisons.  To get same hash
     * we blank-pad to maximum 'dstLen' via strnxfrm.
     */
    const Uint32 dstLen = cs->strxfrm_multiply * maxLen;

    // Sufficient buffer space should always be provided.
    if (likely(dstLen <= bufLen)) {
      return strnxfrm_bug7284(cs, dst, dstLen, src, srcLen);
    }
  }

  // Fall through, should never happen
  return -1;
}

/**
 * Get maximum length needed by the xfrm'ed string
 * as produced by strnxfrm_hash().
 *
 *  cs:     The Character set definition
 *  maxLen: The maximum (padded) length of the string
 */
Uint32 NdbSqlUtil::strnxfrm_hash_len(const CHARSET_INFO *cs, unsigned maxLen) {
  if (cs->pad_attribute == NO_PAD && cs != &my_charset_bin) {
    // The hash_sort() value, see strnxfrm_hash
    return sizeof(uint64);
  } else if (likely(cs->strxfrm_multiply > 0)) {
    // The full space-padded string will be produced
    return cs->strxfrm_multiply * maxLen;
  }

  // Fall through, should never happen.
  return 0;
}

/**
 * mysys puts every collation it knows in all_charsets once the collation
 * library is set up, but initialises a collation only when it is looked
 * up by id or name (get_charset() returns the default one as it is).  A
 * table's collations are looked up when DBDICT parses the table; one sent
 * in a pushed-down program may be used by no table on this node, and
 * all_charsets then gives it uninitialised: a UCA collation with a
 * tailoring without its weights.
 */
const CHARSET_INFO *NdbSqlUtil::get_collation(Uint32 csNumber) {
  if (unlikely(csNumber == 0 || csNumber >= MY_ALL_CHARSETS_SIZE)) {
    return nullptr;
  }
  const CHARSET_INFO *cs = all_charsets[csNumber];
  if (likely(cs != nullptr && (cs->state & MY_CS_READY) != 0)) {
    return cs;
  }
  /* Sets up the collation library once; nullptr for an unknown id */
  if (get_charset(csNumber, MYF(0)) == nullptr) {
    return nullptr;
  }
  /* Initialises the collation, the default one too, under a mutex */
  return mysql::collation::find_by_id(csNumber);
}

bool NdbSqlUtil::get_compare_collation(Uint32 typeId, Uint32 csNumber,
                                       const CHARSET_INFO **cs) {
  *cs = nullptr;
  switch (typeId) {
    case Type::Char:
    case Type::Varchar:
    case Type::Longvarchar:
      /* nullptr for 0 and for an unknown id */
      *cs = get_collation(csNumber);
      return *cs != nullptr;
    default:
      return csNumber == 0;
  }
}

#if defined(WORDS_BIGENDIAN) || defined(VM_TRACE)

static void determineParams(Uint32 typeId, Uint32 typeLog2Size,
                            Uint32 arrayType, Uint32 arraySize,
                            Uint32 dataByteSize, Uint32 &convSize,
                            Uint32 &convLen) {
  /* Some types need 'normal behaviour' over-ridden in
   * terms of endian-ness conversions
   */
  convSize = 0;
  convLen = 0;
  switch (typeId) {
    case NdbSqlUtil::Type::Datetime: {
      // Datetime is stored as 8x8, should be twiddled as 64 bit
      assert(typeLog2Size == 3);
      assert(arraySize == 8);
      assert(dataByteSize == 8);
      convSize = 64;
      convLen = 1;
      break;
    }
    case NdbSqlUtil::Type::Timestamp: {
      // Timestamp is stored as 4x8, should be twiddled as 32 bit
      assert(typeLog2Size == 3);
      assert(arraySize == 4);
      assert(dataByteSize == 4);
      convSize = 32;
      convLen = 1;
      break;
    }
    case NdbSqlUtil::Type::Bit: {
      // Bit is stored as bits, should be twiddled as 32 bit
      assert(typeLog2Size == 0);
      convSize = 32;
      convLen = (arraySize + 31) / 32;
      break;
    }
    case NdbSqlUtil::Type::Blob:
    case NdbSqlUtil::Type::Text: {
      if (arrayType == NDB_ARRAYTYPE_FIXED) {
        // Length of fixed size blob which is stored in first 64 bit's
        // has to be twiddled, the remaining byte stream left as is
        assert(typeLog2Size == 3);
        assert(arraySize > 8);
        assert(dataByteSize > 8);
        convSize = 64;
        convLen = 1;
        break;
      }
    }
      // Fall through - for Blob v2
      [[fallthrough]];
    default:
      /* Default determined by meta-info */
      convSize = 1 << typeLog2Size;
      convLen = arraySize;
      break;
  }

  const Uint32 unitBytes = (convSize >> 3);

  if (dataByteSize < (unitBytes * convLen)) {
    /* Actual data is shorter than expected, could
     * be VAR type or bad FIXED data (which some other
     * code should detect + handle)
     * We reduce convLen to avoid trampling
     */
    assert((dataByteSize % unitBytes) == 0);
    convLen = dataByteSize / unitBytes;
  }

  assert(convSize);
  assert(convLen);
  assert(dataByteSize >= (unitBytes * convLen));
}

static void doConvert(Uint32 convSize, Uint32 convLen, uchar *data) {
  switch (convSize) {
    case 8:
      /* Nothing to swap */
      break;
    case 16: {
      Uint16 *ptr = (Uint16 *)data;
      for (Uint32 i = 0; i < convLen; i++) {
        Uint16 val = ((*ptr & 0xFF00) >> 8) | ((*ptr & 0x00FF) << 8);
        *ptr = val;
        ptr++;
      }
      break;
    }
    case 32: {
      Uint32 *ptr = (Uint32 *)data;
      for (Uint32 i = 0; i < convLen; i++) {
        Uint32 val = ((*ptr & 0xFF000000) >> 24) | ((*ptr & 0x00FF0000) >> 8) |
                     ((*ptr & 0x0000FF00) << 8) | ((*ptr & 0x000000FF) << 24);
        *ptr = val;
        ptr++;
      }
      break;
    }
    case 64: {
      Uint64 *ptr = (Uint64 *)data;
      for (Uint32 i = 0; i < convLen; i++) {
        Uint64 val = ((*ptr & (Uint64)0xFF00000000000000LL) >> 56) |
                     ((*ptr & (Uint64)0x00FF000000000000LL) >> 40) |
                     ((*ptr & (Uint64)0x0000FF0000000000LL) >> 24) |
                     ((*ptr & (Uint64)0x000000FF00000000LL) >> 8) |
                     ((*ptr & (Uint64)0x00000000FF000000LL) << 8) |
                     ((*ptr & (Uint64)0x0000000000FF0000LL) << 24) |
                     ((*ptr & (Uint64)0x000000000000FF00LL) << 40) |
                     ((*ptr & (Uint64)0x00000000000000FFLL) << 56);
        *ptr = val;
        ptr++;
      }
      break;
    }
    default:
      abort();
      break;
  }
}
#endif

/**
 * Convert attribute byte order if necessary
 */
void NdbSqlUtil::convertByteOrder(Uint32 typeId [[maybe_unused]],
                                  Uint32 typeLog2Size [[maybe_unused]],
                                  Uint32 arrayType [[maybe_unused]],
                                  Uint32 arraySize [[maybe_unused]],
                                  uchar *data [[maybe_unused]],
                                  Uint32 dataByteSize [[maybe_unused]]) {
#if defined(WORDS_BIGENDIAN) || defined(VM_TRACE)
  Uint32 convSize;
  Uint32 convLen;
  determineParams(typeId, typeLog2Size, arrayType, arraySize, dataByteSize,
                  convSize, convLen);

  size_t mask = (((size_t)convSize) >> 3) - 1;  // Bottom 0,1,2,3 bits set
  bool aligned = (((size_t)data) & mask) == 0;
  uchar *dataPtr = data;
  const Uint32 bufSize = (MAX_TUPLE_SIZE_IN_WORDS + 1) / 2;
  Uint64 alignedBuf[bufSize];

  if (!aligned) {
    assert(dataByteSize <= 4 * MAX_TUPLE_SIZE_IN_WORDS);
    memcpy(alignedBuf, data, dataByteSize);
    dataPtr = (uchar *)alignedBuf;
  }

  /* Now have convSize and convLen, do the conversion */
  doConvert(convSize, convLen, dataPtr);

#ifdef VM_TRACE
#ifndef WORDS_BIGENDIAN
  // VM trace on little-endian performs double-convert
  doConvert(convSize, convLen, dataPtr);
#endif
#endif

  if (!aligned) {
    memcpy(data, alignedBuf, dataByteSize);
  }
#endif
}

// unpack and pack date/time types

// Year

void NdbSqlUtil::unpack_year(Year &s, const uchar *d) {
  s.year = (uint)(1900 + d[0]);
}

void NdbSqlUtil::pack_year(const Year &s, uchar *d) {
  d[0] = (uchar)(s.year - 1900);
}

// Date

void NdbSqlUtil::unpack_date(Date &s, const uchar *d) {
  uchar b[4];
  memcpy(b, d, 3);
  b[3] = 0;
  uint w = (uint)uint3korr(b);
  s.day = (w & 31);
  w >>= 5;
  s.month = (w & 15);
  w >>= 4;
  s.year = w;
}

void NdbSqlUtil::pack_date(const Date &s, uchar *d) {
  uint w = 0;
  w |= s.year;
  w <<= 4;
  w |= s.month;
  w <<= 5;
  w |= s.day;
  int3store(d, w);
}

// Time

void NdbSqlUtil::unpack_time(Time &s, const uchar *d) {
  uchar b[4];
  memcpy(b, d, 3);
  b[3] = 0;
  uint w = 0;
  int v = (int)sint3korr(b);
  if (v >= 0) {
    s.sign = 1;
    w = (uint)v;
  } else {
    s.sign = 0;
    w = (uint)(-v);
  }
  const uint f = (uint)100;
  s.second = (w % f);
  w /= f;
  s.minute = (w % f);
  w /= f;
  s.hour = w;
}

void NdbSqlUtil::pack_time(const Time &s, uchar *d) {
  const uint f = (uint)100;
  uint w = 0;
  w += s.hour;
  w *= f;
  w += s.minute;
  w *= f;
  w += s.second;
  int v = 0;
  if (s.sign == 1) {
    v = (int)w;
  } else {
    v = (int)w;
    v = -v;
  }
  int3store(d, v);
}

// Datetime

void NdbSqlUtil::unpack_datetime(Datetime &s, const uchar *d) {
  uint64 w;
  memcpy(&w, d, 8);
  const uint64 f = (uint64)100;
  s.second = (w % f);
  w /= f;
  s.minute = (w % f);
  w /= f;
  s.hour = (w % f);
  w /= f;
  s.day = (w % f);
  w /= f;
  s.month = (w % f);
  w /= f;
  s.year = (uint)w;
}

void NdbSqlUtil::pack_datetime(const Datetime &s, uchar *d) {
  const uint64 f = (uint64)100;
  uint64 w = 0;
  w += s.year;
  w *= f;
  w += s.month;
  w *= f;
  w += s.day;
  w *= f;
  w += s.hour;
  w *= f;
  w += s.minute;
  w *= f;
  w += s.second;
  memcpy(d, &w, 8);
}

// Timestamp

void NdbSqlUtil::unpack_timestamp(Timestamp &s, const uchar *d) {
  uint32 w;
  memcpy(&w, d, 4);
  s.second = (uint)w;
}

void NdbSqlUtil::pack_timestamp(const Timestamp &s, uchar *d) {
  uint32 w = s.second;
  memcpy(d, &w, 4);
}

// types with fractional seconds

static uint64 unpack_bigendian(const uchar *d, uint len) {
  assert(len <= 8);
  uint64 val = 0;
  int i = (int)len;
  int s = 0;
  while (i != 0) {
    i--;
    uint64 v = d[i];
    val += (v << s);
    s += 8;
  }
  return val;
}

static void pack_bigendian(uint64 val, uchar *d, uint len) {
  uchar b[8];
  uint i = 0;
  while (i < len) {
    b[i] = (uchar)(val & 255);
    val >>= 8;
    i++;
  }
  uint j = 0;
  while (i != 0) {
    i--;
    d[i] = b[j];
    j++;
  }
}

// Time2 : big-endian time(3 bytes).fraction(0-3 bytes)

void NdbSqlUtil::unpack_time2(Time2 &s, const uchar *d, uint prec) {
  const uint64 one = (uint64)1;
  uint flen = (1 + prec) / 2;
  uint fbit = 8 * flen;
  uint64 val = unpack_bigendian(&d[0], 3 + flen);
  uint spos = 23 + fbit;
  uint sign = (uint)((val & (one << spos)) >> spos);
  if (sign == 0)  // negative
    val = (one << spos) - val;
  uint64 w = (val >> fbit);
  s.second = (uint)(w & 63);
  w >>= 6;
  s.minute = (uint)(w & 63);
  w >>= 6;
  s.hour = (uint)(w & 1023);
  w >>= 10;
  s.interval = (uint)(w & 1);
  w >>= 1;
  s.sign = sign;
  uint f = (uint)(val & ((one << fbit) - 1));
  if (prec % 2 != 0) f /= 10;
  s.fraction = f;
}

void NdbSqlUtil::pack_time2(const Time2 &s, uchar *d, uint prec) {
  const uint64 one = (uint64)1;
  uint flen = (1 + prec) / 2;
  uint fbit = 8 * flen;
  uint spos = 23 + fbit;
  uint64 w = 0;
  w |= s.sign;
  w <<= 1;
  w |= s.interval;
  w <<= 10;
  w |= s.hour;
  w <<= 6;
  w |= s.minute;
  w <<= 6;
  w |= s.second;
  uint f = s.fraction;
  if (prec % 2 != 0) f *= 10;
  uint64 val = (w << fbit) | f;
  if (s.sign == 0) val = (one << spos) - val;
  pack_bigendian(val, &d[0], 3 + flen);
}

// Datetime2 : big-endian date(5 bytes).fraction(0-3 bytes)

void NdbSqlUtil::unpack_datetime2(Datetime2 &s, const uchar *d, uint prec) {
  const uint64 one = (uint64)1;
  uint flen = (1 + prec) / 2;
  uint fbit = 8 * flen;
  uint64 val = unpack_bigendian(&d[0], 5 + flen);
  uint spos = 39 + fbit;
  uint sign = (uint)((val & (one << spos)) >> spos);
  if (sign == 0)  // negative
    val = (one << spos) - val;
  uint64 w = (val >> fbit);
  s.second = (uint)(w & 63);
  w >>= 6;
  s.minute = (uint)(w & 63);
  w >>= 6;
  s.hour = (uint)(w & 31);
  w >>= 5;
  s.day = (uint)(w & 31);
  w >>= 5;
  uint year_month = (uint)(w & ((1 << 17) - 1));
  s.month = year_month % 13;
  s.year = year_month / 13;
  w >>= 17;
  s.sign = sign;
  uint f = (uint)(val & ((one << fbit) - 1));
  if (prec % 2 != 0) f /= 10;
  s.fraction = f;
}

void NdbSqlUtil::pack_datetime2(const Datetime2 &s, uchar *d, uint prec) {
  const uint64 one = (uint64)1;
  uint flen = (1 + prec) / 2;
  uint fbit = 8 * flen;
  uint spos = 39 + fbit;
  uint64 w = 0;
  w |= s.sign;
  w <<= 17;
  w |= (s.year * 13 + s.month);
  w <<= 5;
  w |= s.day;
  w <<= 5;
  w |= s.hour;
  w <<= 6;
  w |= s.minute;
  w <<= 6;
  w |= s.second;
  uint f = s.fraction;
  if (prec % 2 != 0) f *= 10;
  uint64 val = (w << fbit) | f;
  if (s.sign == 0) val = (one << spos) - val;
  pack_bigendian(val, &d[0], 5 + flen);
}

// Timestamp2 : big-endian non-negative unix time

void NdbSqlUtil::unpack_timestamp2(Timestamp2 &s, const uchar *d, uint prec) {
  uint flen = (1 + prec) / 2;
  uint w = (uint)unpack_bigendian(&d[0], 4);
  s.second = w;
  uint f = (uint)unpack_bigendian(&d[4], flen);
  if (prec % 2 != 0) f /= 10;
  s.fraction = f;
}

void NdbSqlUtil::pack_timestamp2(const Timestamp2 &s, uchar *d, uint prec) {
  uint flen = (1 + prec) / 2;
  uint w = s.second;
  pack_bigendian(w, &d[0], 4);
  uint f = s.fraction;
  if (prec % 2 != 0) f *= 10;
  pack_bigendian(f, &d[4], flen);
}

#ifdef TEST_NDBSQLUTIL

/*
 * Before using the pack/unpack test one must verify correctness
 * of unpack methods via sql and ndb_select_all.  Otherwise we are
 * just testing pack/unpack of some fantasy formats.
 */

#include <NdbEnv.h>
#include <NdbHost.h>
#include <ndb_rand.h>
#include <NdbOut.hpp>
#include <util/NdbTap.hpp>
#include <limits>

#define chk1(x)                                          \
  do {                                                   \
    if (x) break;                                        \
    ndbout << "line " << __LINE__ << ": " << #x << endl; \
    require(false);                                      \
  } while (0)

#define lln(x, n)           \
  do {                      \
    if (verbose < n) break; \
    ndbout << x << endl;    \
  } while (0)

#define ll0(x) lln(x, 0)
#define ll1(x) lln(x, 1)

static int seed = -1;  // random
static int loops = 10;
static int subloops = 100000;
static int verbose = 0;

static const uint maxprec = 6;

static uint maxfrac[1 + maxprec] = {0, 9, 99, 999, 9999, 99999, 999999};

static uint getrand(uint m) {
  assert(m != 0);
  uint n = ndb_rand();
  return n % m;
}

static uint getrand(uint m1, uint m2, bool &nz) {
  assert(m1 <= m2);
  // test zero and min and max more often
  uint n = 0;
  switch (getrand(10)) {
    case 0:
      n = 0;
      break;
    case 1:
      n = m1;
      break;
    case 2:
      n = m2;
      break;
    default:
      n = m1 + getrand(m2 - m1 + 1);
      break;
  }
  if (n != 0) nz = true;
  return n;
}

static void cmpyear(const NdbSqlUtil::Year &s1, const NdbSqlUtil::Year &s2) {
  chk1(s1.year == s2.year);
}

static void testyear() {
  NdbSqlUtil::Year s1;
  NdbSqlUtil::Year s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.year = getrand(1900, 2155, nz);
  if (!nz) s1.year = 1900;
  NdbSqlUtil::pack_year(s1, d1);
  NdbSqlUtil::unpack_year(s2, d1);
  cmpyear(s1, s2);
  NdbSqlUtil::pack_year(s2, d2);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void loopyear() {
  for (int i = 0; i < subloops; i++) {
    testyear();
  }
}

static void cmpdate(const NdbSqlUtil::Date &s1, const NdbSqlUtil::Date &s2) {
  chk1(s1.year == s2.year);
  chk1(s1.month == s2.month);
  chk1(s1.day == s2.day);
}

static void testdate() {
  NdbSqlUtil::Date s1;
  NdbSqlUtil::Date s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.year = getrand(1000, 9999, nz);
  s1.month = getrand(1, 12, nz);
  s1.day = getrand(1, 31, nz);
  if (!nz) s1.year = 1900;
  NdbSqlUtil::pack_date(s1, d1);
  NdbSqlUtil::unpack_date(s2, d1);
  cmpdate(s1, s2);
  NdbSqlUtil::pack_date(s2, d2);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void loopdate() {
  for (int i = 0; i < subloops; i++) {
    testdate();
  }
}

static void cmptime(const NdbSqlUtil::Time &s1, const NdbSqlUtil::Time &s2) {
  chk1(s1.sign == s2.sign);
  chk1(s1.hour == s2.hour);
  chk1(s1.minute == s2.minute);
  chk1(s1.second == s2.second);
}

static void testtime() {
  NdbSqlUtil::Time s1;
  NdbSqlUtil::Time s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.sign = getrand(0, 1, nz);
  s1.hour = getrand(0, 838, nz);
  s1.minute = getrand(0, 59, nz);
  s1.second = getrand(0, 59, nz);
  if (!nz) s1.sign = 1;
  NdbSqlUtil::pack_time(s1, d1);
  NdbSqlUtil::unpack_time(s2, d1);
  cmptime(s1, s2);
  NdbSqlUtil::pack_time(s2, d2);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void looptime() {
  for (int i = 0; i < subloops; i++) {
    testtime();
  }
}

static void cmpdatetime(const NdbSqlUtil::Datetime &s1,
                        const NdbSqlUtil::Datetime &s2) {
  chk1(s1.year == s2.year);
  chk1(s1.month == s2.month);
  chk1(s1.day == s2.day);
  chk1(s1.hour == s2.hour);
  chk1(s1.minute == s2.minute);
  chk1(s1.second == s2.second);
}

static void testdatetime() {
  NdbSqlUtil::Datetime s1;
  NdbSqlUtil::Datetime s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.year = getrand(1000, 9999, nz);
  s1.month = getrand(1, 12, nz);
  s1.day = getrand(1, 31, nz);
  s1.hour = getrand(0, 23, nz);
  s1.minute = getrand(0, 59, nz);
  s1.second = getrand(0, 59, nz);
  NdbSqlUtil::pack_datetime(s1, d1);
  NdbSqlUtil::unpack_datetime(s2, d1);
  cmpdatetime(s1, s2);
  NdbSqlUtil::pack_datetime(s2, d2);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void loopdatetime() {
  for (int i = 0; i < subloops; i++) {
    testdatetime();
  }
}

static void cmptimestamp(const NdbSqlUtil::Timestamp &s1,
                         const NdbSqlUtil::Timestamp &s2) {
  chk1(s1.second == s2.second);
}

static void testtimestamp() {
  NdbSqlUtil::Timestamp s1;
  NdbSqlUtil::Timestamp s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.second = getrand(0, 59, nz);
  NdbSqlUtil::pack_timestamp(s1, d1);
  NdbSqlUtil::unpack_timestamp(s2, d1);
  cmptimestamp(s1, s2);
  NdbSqlUtil::pack_timestamp(s2, d2);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void looptimestamp() {
  for (int i = 0; i < subloops; i++) {
    testtimestamp();
  }
}

static void cmptime2(const NdbSqlUtil::Time2 &s1, const NdbSqlUtil::Time2 &s2) {
  chk1(s1.sign == s2.sign);
  chk1(s1.interval == s2.interval);
  chk1(s1.hour == s2.hour);
  chk1(s1.minute == s2.minute);
  chk1(s1.second == s2.second);
  chk1(s1.fraction == s2.fraction);
}

static void testtime2(uint prec) {
  NdbSqlUtil::Time2 s1;
  NdbSqlUtil::Time2 s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.sign = getrand(0, 1, nz);
  s1.interval = 0;
  s1.hour = getrand(0, 838, nz);
  s1.minute = getrand(0, 59, nz);
  s1.second = getrand(0, 59, nz);
  s1.fraction = getrand(0, maxfrac[prec], nz);
  if (!nz) s1.sign = 1;
  NdbSqlUtil::pack_time2(s1, d1, prec);
  NdbSqlUtil::unpack_time2(s2, d1, prec);
  cmptime2(s1, s2);
  NdbSqlUtil::pack_time2(s2, d2, prec);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void looptime2() {
  for (uint prec = 0; prec <= maxprec; prec++) {
    for (int i = 0; i < subloops; i++) {
      testtime2(prec);
    }
  }
}

static void cmpdatetime2(const NdbSqlUtil::Datetime2 &s1,
                         const NdbSqlUtil::Datetime2 &s2) {
  chk1(s1.sign == s2.sign);
  chk1(s1.year == s2.year);
  chk1(s1.month == s2.month);
  chk1(s1.day == s2.day);
  chk1(s1.hour == s2.hour);
  chk1(s1.minute == s2.minute);
  chk1(s1.second == s2.second);
  chk1(s1.fraction == s2.fraction);
}

static void testdatetime2(uint prec) {
  NdbSqlUtil::Datetime2 s1;
  NdbSqlUtil::Datetime2 s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.sign = getrand(0, 1, nz);  // negative not yet in MySQL
  s1.year = getrand(0, 9999, nz);
  s1.month = getrand(1, 12, nz);
  s1.day = getrand(1, 31, nz);
  s1.hour = getrand(0, 23, nz);
  s1.minute = getrand(0, 59, nz);
  s1.second = getrand(0, 59, nz);
  s1.fraction = getrand(0, maxfrac[prec], nz);
  if (!nz) s1.sign = 1;
  NdbSqlUtil::pack_datetime2(s1, d1, prec);
  NdbSqlUtil::unpack_datetime2(s2, d1, prec);
  cmpdatetime2(s1, s2);
  NdbSqlUtil::pack_datetime2(s2, d2, prec);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void loopdatetime2() {
  for (uint prec = 0; prec <= maxprec; prec++) {
    for (int i = 0; i < subloops; i++) {
      testdatetime2(prec);
    }
  }
}

static void cmptimestamp2(const NdbSqlUtil::Timestamp2 &s1,
                          const NdbSqlUtil::Timestamp2 &s2) {
  chk1(s1.second == s2.second);
  chk1(s1.fraction == s2.fraction);
}

static void testtimestamp2(uint prec) {
  NdbSqlUtil::Timestamp2 s1;
  NdbSqlUtil::Timestamp2 s2;
  uchar d1[20];
  uchar d2[20];
  memset(&s1, 0x1f, sizeof(s1));
  memset(&s2, 0x1f, sizeof(s2));
  memset(d1, 0x1f, sizeof(d1));
  memset(d2, 0x1f, sizeof(d2));
  bool nz = false;
  s1.second = getrand(0, 59, nz);
  s1.fraction = getrand(0, maxfrac[prec], nz);
  NdbSqlUtil::pack_timestamp2(s1, d1, prec);
  NdbSqlUtil::unpack_timestamp2(s2, d1, prec);
  cmptimestamp2(s1, s2);
  NdbSqlUtil::pack_timestamp2(s2, d2, prec);
  chk1(memcmp(d1, d2, sizeof(d1)) == 0);
}

static void looptimestamp2() {
  for (uint prec = 0; prec <= maxprec; prec++) {
    for (int i = 0; i < subloops; i++) {
      testtimestamp2(prec);
    }
  }
}

/*
 * cmpFloat and cmpDouble: one order of all values, NaN included, as an
 * ordered index needs it.
 */
template <typename T>
static void testfloatingpoint(Uint32 typeId) {
  typedef std::numeric_limits<T> Limits;
  NdbSqlUtil::Cmp *const cmp = NdbSqlUtil::getType(typeId).m_cmp;
  const T qnan = Limits::quiet_NaN();
  /* In ascending order.  The values of one rank are equal. */
  const struct {
    int rank;
    T value;
  } v[] = {{0, -Limits::infinity()},
           {1, Limits::lowest()},
           {2, T(-1.5)},
           {3, -Limits::denorm_min()},
           {4, T(-0.0)},
           {4, T(0.0)},
           {5, Limits::denorm_min()},
           {6, T(1.5)},
           {7, Limits::max()},
           {8, Limits::infinity()},
           {9, qnan},
           {9, std::copysign(qnan, T(-1))},
           {9, Limits::signaling_NaN()}};
  for (const auto &a : v) {
    for (const auto &b : v) {
      const int res =
          (*cmp)(nullptr, &a.value, sizeof(T), &b.value, sizeof(T));
      chk1((res < 0) == (a.rank < b.rank));
      chk1((res > 0) == (a.rank > b.rank));
    }
  }
}

static void testrun() {
  loopyear();
  loopdate();
  looptime();
  loopdatetime();
  looptimestamp();
  looptime2();
  loopdatetime2();
  looptimestamp2();
  testfloatingpoint<float>(NdbSqlUtil::Type::Float);
  testfloatingpoint<double>(NdbSqlUtil::Type::Double);
}

/*
 * get_collation initialises a collation that nothing has looked up: once
 * the collation library is set up, all_charsets lists it uninitialised.
 * utf8mb4_es_trad_0900_ai_ci (270) sorts "ch" after "cz" only with its
 * tailoring; the root collation it is based on sorts it before.
 */
static void testcollation() {
  ll0("testcollation");
  chk1(NdbSqlUtil::get_collation(0) == nullptr);
  chk1(NdbSqlUtil::get_collation(MY_ALL_CHARSETS_SIZE) == nullptr);
  chk1(NdbSqlUtil::get_collation(0xFFFF) == nullptr);

  /* Sets up the collation library */
  const CHARSET_INFO *root = get_charset_by_name("utf8mb4_0900_ai_ci", MYF(0));
  chk1(root != nullptr);
  const uchar *ch = reinterpret_cast<const uchar *>("ch");
  const uchar *cz = reinterpret_cast<const uchar *>("cz");
  chk1(root->coll->strnncollsp(root, ch, 2, cz, 2) < 0);

  const Uint32 es_trad = 270;
  const CHARSET_INFO *listed = all_charsets[es_trad];
  chk1(listed != nullptr && (listed->state & MY_CS_READY) == 0);
  const CHARSET_INFO *cs = NdbSqlUtil::get_collation(es_trad);
  chk1(cs == listed && (cs->state & MY_CS_READY) != 0);
  chk1(strcmp(cs->m_coll_name, "utf8mb4_es_trad_0900_ai_ci") == 0);
  chk1(cs->coll->strnncollsp(cs, ch, 2, cz, 2) > 0);
  chk1(NdbSqlUtil::get_collation(es_trad) == cs);

  /* The default collation, which get_charset() leaves uninitialised */
  const CHARSET_INFO *latin1 = NdbSqlUtil::get_collation(8);
  chk1(latin1 != nullptr && (latin1->state & MY_CS_READY) != 0);

  /* An id without a collation */
  if (get_charset(2047, MYF(0)) == nullptr) {
    chk1(NdbSqlUtil::get_collation(2047) == nullptr);
  }

  /* get_compare_collation: a string type needs a known collation, the
   * other types none */
  const CHARSET_INFO *cmp_cs = latin1;
  chk1(!NdbSqlUtil::get_compare_collation(NdbSqlUtil::Type::Char, 0,
                                          &cmp_cs));
  chk1(cmp_cs == nullptr);
  chk1(!NdbSqlUtil::get_compare_collation(NdbSqlUtil::Type::Varchar, 0xFFFF,
                                          &cmp_cs));
  chk1(NdbSqlUtil::get_compare_collation(NdbSqlUtil::Type::Longvarchar, 8,
                                         &cmp_cs));
  chk1(cmp_cs == latin1);
  chk1(NdbSqlUtil::get_compare_collation(NdbSqlUtil::Type::Bigint, 0,
                                         &cmp_cs));
  chk1(cmp_cs == nullptr);
  chk1(!NdbSqlUtil::get_compare_collation(NdbSqlUtil::Type::Binary, 8,
                                          &cmp_cs));
}

/*
 * check_compare_values: the values of a compare that came in a request
 * must be what the compare function asserts or requires.
 * getStringResultCmp compares CHAR values of different lengths padded.
 */
static void testcomparevalues() {
  ll0("testcomparevalues");
  typedef NdbSqlUtil::Type T;
  const Uint32 i1 = 1;
  const Uint32 i2 = 2;
  const Uint64 b1 = 1;
  chk1(NdbSqlUtil::check_compare_values(T::Unsigned, &i1, 4, &i2, 4));
  chk1(!NdbSqlUtil::check_compare_values(T::Unsigned, &i1, 4, &b1, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Bigint, &b1, 8, &i1, 4));
  chk1(NdbSqlUtil::check_compare_values(T::Bigint, &b1, 8, &b1, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Mediumint, &i1, 4, &i2, 4));

  const double d1 = 1.5;
  const double dnan = std::numeric_limits<double>::quiet_NaN();
  const float fnan = std::numeric_limits<float>::quiet_NaN();
  const float f1 = 1.5f;
  chk1(NdbSqlUtil::check_compare_values(T::Double, &d1, 8, &d1, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Double, &d1, 8, &dnan, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Float, &fnan, 4, &f1, 4));
  chk1(NdbSqlUtil::check_compare_values(T::Float, &f1, 4, &f1, 4));

  /* One length for BINARY, any lengths for CHAR */
  const char abcd[] = "abcd        ";
  chk1(NdbSqlUtil::check_compare_values(T::Binary, abcd, 8, abcd, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Binary, abcd, 8, abcd, 12));
  chk1(NdbSqlUtil::check_compare_values(T::Char, abcd, 8, abcd, 12));
  chk1(NdbSqlUtil::check_compare_values(T::Char, abcd, 4, abcd, 0));

  /* VARCHAR: the length prefix must fit the value */
  const uchar v4[] = {4, 'a', 'b', 'c', 'd'};
  const uchar v9[] = {9, 'a', 'b', 'c', 'd'};
  chk1(NdbSqlUtil::check_compare_values(T::Varchar, v4, 5, v4, 5));
  chk1(NdbSqlUtil::check_compare_values(T::Varchar, v4, 5, v4, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Varchar, v4, 2, v4, 5));
  chk1(!NdbSqlUtil::check_compare_values(T::Varchar, v4, 5, v9, 5));
  chk1(!NdbSqlUtil::check_compare_values(T::Varchar, v4, 5, v4, 0));
  const uchar lv3[] = {3, 0, 'a', 'b', 'c'};
  chk1(NdbSqlUtil::check_compare_values(T::Longvarchar, lv3, 5, lv3, 5));
  chk1(!NdbSqlUtil::check_compare_values(T::Longvarchar, lv3, 4, lv3, 5));
  chk1(!NdbSqlUtil::check_compare_values(T::Varbinary, v9, 5, v4, 5));

  /* No compare for BLOB, TEXT and an unknown type */
  chk1(!NdbSqlUtil::check_compare_values(T::Blob, abcd, 8, abcd, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Text, abcd, 8, abcd, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Undefined, abcd, 8, abcd, 8));
  chk1(!NdbSqlUtil::check_compare_values(200, abcd, 8, abcd, 8));
  chk1(!NdbSqlUtil::check_compare_values(T::Bit, abcd, 0, abcd, 8));
  chk1(NdbSqlUtil::getStringResultCmp(T::Blob) == nullptr);
  chk1(NdbSqlUtil::getStringResultCmp(T::Text) == nullptr);
  chk1(NdbSqlUtil::getStringResultCmp(T::Undefined) == nullptr);
  /* The group hash table and the single-row CTE probe call the compare
   * function of a type only for values check_compare_values takes: it
   * takes none of a type without a compare function. */
  for (Uint32 t = 0; t < 256; t++) {
    if (NdbSqlUtil::getStringResultCmp(t) != nullptr) continue;
    for (unsigned n = 0; n <= 8; n++) {
      chk1(!NdbSqlUtil::check_compare_values(t, abcd, n, abcd, n));
    }
  }

  /* CHAR(8) and CHAR(12) of one value compare equal under a PAD SPACE
   * collation (latin1) and a NO PAD one (utf8mb4_0900_ai_ci) */
  NdbSqlUtil::Cmp *const cmp = NdbSqlUtil::getStringResultCmp(T::Char);
  chk1(cmp != nullptr && cmp != NdbSqlUtil::getType(T::Char).m_cmp);
  const CHARSET_INFO *latin1 = NdbSqlUtil::get_collation(8);
  const CHARSET_INFO *nopad = NdbSqlUtil::get_collation(255);
  chk1(latin1 != nullptr && nopad != nullptr);
  chk1((*cmp)(latin1, abcd, 8, abcd, 12) == 0);
  chk1((*cmp)(nopad, abcd, 8, abcd, 12) == 0);
  chk1((*cmp)(latin1, abcd, 4, abcd, 12) == 0);
  const char abce[] = "abce        ";
  chk1((*cmp)(latin1, abcd, 8, abce, 12) < 0);
  chk1((*cmp)(latin1, abce, 12, abcd, 8) > 0);
}

/*
 * substr_result_type and substr_slice: SUBSTRING(col, pos, len) of a
 * CHAR, VARCHAR or LONGVARCHAR value as MySQL evaluates it, written as a
 * VARCHAR or LONGVARCHAR value (RONDB-1167).
 */
static void testsubstr() {
  ll0("testsubstr");
  typedef NdbSqlUtil::Type T;
  const CHARSET_INFO *latin1 = NdbSqlUtil::get_collation(8);
  const CHARSET_INFO *utf8mb4 = NdbSqlUtil::get_collation(255);
  chk1(latin1 != nullptr && utf8mb4 != nullptr);

  /* The type: no longer than the column, nor than len characters */
  NdbSqlUtil::SubstrType st;
  chk1(NdbSqlUtil::substr_result_type(T::Char, 15, latin1, 2, &st));
  chk1(st.typeId == T::Varchar && st.lb == 1 && st.maxPayload == 2);
  chk1(NdbSqlUtil::substr_result_type(T::Varchar, 41, latin1, 0, &st));
  chk1(st.typeId == T::Varchar && st.lb == 1 && st.maxPayload == 40);
  chk1(NdbSqlUtil::substr_result_type(T::Longvarchar, 302, latin1, 0, &st));
  chk1(st.typeId == T::Longvarchar && st.lb == 2 && st.maxPayload == 300);
  chk1(NdbSqlUtil::substr_result_type(T::Longvarchar, 302, latin1, 10, &st));
  chk1(st.typeId == T::Varchar && st.lb == 1 && st.maxPayload == 10);
  chk1(NdbSqlUtil::substr_result_type(T::Char, 60, utf8mb4, 2, &st));
  chk1(st.typeId == T::Varchar && st.lb == 1 && st.maxPayload == 8);
  chk1(NdbSqlUtil::substr_result_type(T::Char, 60, utf8mb4, 100, &st));
  chk1(st.typeId == T::Varchar && st.lb == 1 && st.maxPayload == 60);
  chk1(NdbSqlUtil::substr_result_type(T::Longvarchar, 1026, utf8mb4, 64, &st));
  chk1(st.typeId == T::Longvarchar && st.lb == 2 && st.maxPayload == 256);
  chk1(!NdbSqlUtil::substr_result_type(T::Char, 15, nullptr, 2, &st));
  chk1(!NdbSqlUtil::substr_result_type(T::Binary, 15, latin1, 2, &st));
  chk1(!NdbSqlUtil::substr_result_type(T::Int, 4, nullptr, 2, &st));
  chk1(!NdbSqlUtil::substr_result_type(T::Longvarchar, 1, latin1, 2, &st));

  /* CHAR(15): the trailing pad is not part of the value */
  const char phone[] = "13-555-1234    ";
  uchar out[32];
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 1, 2, 1, out,
                                sizeof(out)) == 3);
  chk1(out[0] == 2 && memcmp(out + 1, "13", 2) == 0);
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 4, 3, 1, out,
                                sizeof(out)) == 4);
  chk1(out[0] == 3 && memcmp(out + 1, "555", 3) == 0);
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 10, 0, 1, out,
                                sizeof(out)) == 3);
  chk1(out[0] == 2 && memcmp(out + 1, "34", 2) == 0);
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 11, 5, 1, out,
                                sizeof(out)) == 2);
  chk1(out[0] == 1 && out[1] == '4');
  /* A position past the value is the empty string */
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 12, 2, 1, out,
                                sizeof(out)) == 1);
  chk1(out[0] == 0);
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, phone, 15, 100, 0, 1, out,
                                sizeof(out)) == 1);
  chk1(out[0] == 0);

  /* VARCHAR, and a 2-byte prefix on the result */
  const uchar hello[] = {5, 'h', 'e', 'l', 'l', 'o'};
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 2, 3, 1, out,
                                sizeof(out)) == 4);
  chk1(out[0] == 3 && memcmp(out + 1, "ell", 3) == 0);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 2, 3, 2, out,
                                sizeof(out)) == 5);
  chk1(out[0] == 3 && out[1] == 0 && memcmp(out + 2, "ell", 3) == 0);
  const uchar lhello[] = {5, 0, 'h', 'e', 'l', 'l', 'o'};
  chk1(NdbSqlUtil::substr_slice(T::Longvarchar, latin1, lhello, 7, 5, 9, 1,
                                out, sizeof(out)) == 2);
  chk1(out[0] == 1 && out[1] == 'o');

  /* In place: the result is written over the value it is taken from */
  uchar buf[16];
  memcpy(buf, hello, 6);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, buf, 6, 2, 0, 1, buf,
                                sizeof(buf)) == 5);
  chk1(buf[0] == 4 && memcmp(buf + 1, "ello", 4) == 0);
  memcpy(buf, "abcd  ", 6);
  chk1(NdbSqlUtil::substr_slice(T::Char, latin1, buf, 6, 1, 0, 1, buf,
                                sizeof(buf)) == 5);
  chk1(buf[0] == 4 && memcmp(buf + 1, "abcd", 4) == 0);
  memcpy(buf, hello, 6);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, buf, 6, 1, 0, 2, buf,
                                sizeof(buf)) == 7);
  chk1(buf[0] == 5 && buf[1] == 0 && memcmp(buf + 2, "hello", 5) == 0);

  /* Positions count characters: three characters of two bytes each */
  const uchar aao[] = {6, 0xC3, 0xA5, 0xC3, 0xA4, 0xC3, 0xB6};
  chk1(NdbSqlUtil::substr_slice(T::Varchar, utf8mb4, aao, 7, 2, 1, 1, out,
                                sizeof(out)) == 3);
  chk1(out[0] == 2 && out[1] == 0xC3 && out[2] == 0xA4);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, utf8mb4, aao, 7, 3, 5, 1, out,
                                sizeof(out)) == 3);
  chk1(out[0] == 2 && out[1] == 0xC3 && out[2] == 0xB6);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, utf8mb4, aao, 7, 1, 2, 1, out,
                                sizeof(out)) == 5);
  chk1(out[0] == 4 && out[1] == 0xC3 && out[4] == 0xA4);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, utf8mb4, aao, 7, 4, 1, 1, out,
                                sizeof(out)) == 1);
  chk1(out[0] == 0);

  /* Refused: position 0, a value shorter than its length prefix, a
   * result that fits neither the room nor a 1-byte prefix, a column
   * that is not a string with a collation */
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 0, 3, 1, out,
                                sizeof(out)) == -1);
  const uchar v9[] = {9, 'a', 'b'};
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, v9, 3, 1, 1, 1, out,
                                sizeof(out)) == -1);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 1, 0, 1, out,
                                5) == -1);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 1, 0, 1, out,
                                6) == 6);
  uchar longval[302];
  uchar longout[304];
  longval[0] = 300 & 0xFF;
  longval[1] = 300 >> 8;
  memset(longval + 2, 'x', 300);
  chk1(NdbSqlUtil::substr_slice(T::Longvarchar, latin1, longval, 302, 1, 0,
                                1, longout, sizeof(longout)) == -1);
  chk1(NdbSqlUtil::substr_slice(T::Longvarchar, latin1, longval, 302, 1, 0,
                                2, longout, sizeof(longout)) == 302);
  chk1(longout[0] == (300 & 0xFF) && longout[1] == (300 >> 8) &&
       longout[301] == 'x');
  chk1(NdbSqlUtil::substr_slice(T::Longvarchar, latin1, longval, 302, 46,
                                255, 1, longout, sizeof(longout)) == 256);
  chk1(longout[0] == 255);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, nullptr, hello, 6, 1, 0, 1, out,
                                sizeof(out)) == -1);
  chk1(NdbSqlUtil::substr_slice(T::Varbinary, latin1, hello, 6, 1, 0, 1,
                                out, sizeof(out)) == -1);
  chk1(NdbSqlUtil::substr_slice(T::Varchar, latin1, hello, 6, 1, 0, 3, out,
                                sizeof(out)) == -1);
}

/*
 * like_ascii_fast_path (RONDB-1124): the ASCII fast path of LIKE must
 * answer as the collation's wildcmp does.  For each collation on its
 * list: edge cases with known answers, values and patterns the fast
 * path must leave to wildcmp, and random cases from a fixed seed.  A
 * random value is 0-100 bytes of letters of both cases, digits,
 * punctuation, spaces, '%', '_', '\' and control characters, now and
 * then with a byte of 0x80 or more; a pattern is pieces of the value
 * in order (some with the case changed) or random pieces, joined by
 * one or more '%', with or without a '%' first and last, or a pattern
 * without '%', now and then with a '_', '\', control or non-ASCII
 * byte.  Each case is compared with wildcmp through the helper and
 * through the LIKE functions of VARCHAR, LONGVARCHAR and CHAR (CHAR
 * without its trailing spaces), and the helper must take the fast path
 * exactly when it applies.  Collations not on the list must not take
 * it.
 */

static const unsigned like_max_value = 100;
static const unsigned like_max_pattern = 128;

/* Generator with a fixed seed: the same cases and counts in every run */
class LikeRand {
 public:
  explicit LikeRand(Uint64 state) : m_state(state) {}
  /* 0 .. m - 1 */
  Uint32 next(Uint32 m) {
    m_state += 0x9E3779B97F4A7C15ULL;
    Uint64 z = m_state;
    z = (z ^ (z >> 30)) * 0xBF58476D1CE4E5B9ULL;
    z = (z ^ (z >> 27)) * 0x94D049BB133111EBULL;
    z ^= z >> 31;
    return static_cast<Uint32>(z % m);
  }

 private:
  Uint64 m_state;
};

struct LikeCounts {
  Uint32 cases;
  Uint32 matches;
  Uint32 fast;
};

static const char like_letters[] =
    "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ";
static const char like_common[] = "aAbBcCeEsS";
static const char like_punct[] = "0123456789.,;:!?-'\"()[]{}<>/@#&*+=~^`|$%_\\";
static const uchar like_controls[] = {0x00, 0x01, 0x09, 0x0A,
                                      0x0D, 0x1F, 0x7F};

/* What the LIKE functions return from wildcmp */
static int like_oracle(const CHARSET_INFO *cs, const uchar *v, unsigned vn,
                       const uchar *p, unsigned pn) {
  const char *value = (const char *)v;
  const char *pattern = (const char *)p;
  const int k =
      (*cs->coll->wildcmp)(cs, value, value + vn, pattern, pattern + pn,
                           ndb_wild_prefix, ndb_wild_one, ndb_wild_many);
  return k == 0 ? 0 : 1;
}

/* The gate of the fast path, written out again */
static bool like_value_ascii(const uchar *v, unsigned vn) {
  for (unsigned i = 0; i < vn; i++) {
    if (v[i] >= 0x80) return false;
  }
  return true;
}

static bool like_pattern_ascii(const uchar *p, unsigned pn) {
  for (unsigned i = 0; i < pn; i++) {
    const int b = p[i];
    if (b == '%') continue;
    if (b < 0x20 || b > 0x7E || b == '_' || b == '\\') return false;
  }
  return true;
}

/*
 * One case: value v, pattern p, collation cs.  binary: cs is
 * my_charset_bin and the binary types are called.  listed: cs is on the
 * list of the fast path.  pad: bytes after the value in the column.
 */
static void like_check(const CHARSET_INFO *cs, bool binary, bool listed,
                       const uchar *v, unsigned vn, const uchar *p,
                       unsigned pn, unsigned pad, LikeCounts *counts) {
  typedef NdbSqlUtil::Type T;
  const void *info = binary ? nullptr : cs;
  const int expected = like_oracle(cs, v, vn, p, pn);
  const int fast = NdbSqlUtil::like_ascii_fast_path(cs, v, vn, p, pn);
  const bool applies =
      listed && like_pattern_ascii(p, pn) && like_value_ascii(v, vn);
  chk1((fast != NdbSqlUtil::LikeAsciiNotApplicable) == applies);
  if (applies) chk1(fast == expected);

  uchar buf[2 + like_max_value + 8];
  require(vn <= like_max_value && pad <= 8);

  /* VARCHAR: a 1-byte length, the value, the rest of the column */
  buf[0] = (uchar)vn;
  memcpy(buf + 1, v, vn);
  memset(buf + 1 + vn, 'x', pad);
  NdbSqlUtil::Like *const likeVar =
      NdbSqlUtil::getType(binary ? T::Varbinary : T::Varchar).m_like;
  chk1((*likeVar)(info, buf, 1 + vn + pad, p, pn) == expected);

  /* LONGVARCHAR: a 2-byte length */
  buf[0] = (uchar)(vn & 0xFF);
  buf[1] = (uchar)(vn >> 8);
  memcpy(buf + 2, v, vn);
  memset(buf + 2 + vn, 'x', pad);
  NdbSqlUtil::Like *const likeLong =
      NdbSqlUtil::getType(binary ? T::Longvarbinary : T::Longvarchar).m_like;
  chk1((*likeLong)(info, buf, 2 + vn + pad, p, pn) == expected);

  /* CHAR: the value padded with spaces, which LIKE does not see */
  memcpy(buf, v, vn);
  memset(buf + vn, ' ', pad);
  const unsigned stripped =
      (unsigned)(*cs->cset->lengthsp)(cs, (const char *)buf, vn + pad);
  const int expectedChar = like_oracle(cs, buf, stripped, p, pn);
  NdbSqlUtil::Like *const likeFixed =
      NdbSqlUtil::getType(binary ? T::Binary : T::Char).m_like;
  chk1((*likeFixed)(info, buf, vn + pad, p, pn) == expectedChar);

  counts->cases++;
  if (expected == 0) counts->matches++;
  if (applies) counts->fast++;
}

static uchar like_random_char(LikeRand &rnd) {
  const Uint32 r = rnd.next(100);
  if (r < 40) {
    return (uchar)like_common[rnd.next((Uint32)sizeof(like_common) - 1)];
  }
  if (r < 65) {
    return (uchar)like_letters[rnd.next((Uint32)sizeof(like_letters) - 1)];
  }
  if (r < 80) return ' ';
  if (r < 94) {
    return (uchar)like_punct[rnd.next((Uint32)sizeof(like_punct) - 1)];
  }
  return like_controls[rnd.next((Uint32)sizeof(like_controls))];
}

static unsigned like_random_value(LikeRand &rnd, uchar *v) {
  const unsigned vn = rnd.next(like_max_value + 1);
  for (unsigned i = 0; i < vn; i++) v[i] = like_random_char(rnd);
  /* Now and then a byte of 0x80 or more */
  if (vn > 0 && rnd.next(10) == 0) {
    v[rnd.next(vn)] = (uchar)(0x80 + rnd.next(0x80));
  }
  return vn;
}

static void like_put(uchar *p, unsigned *pn, uchar b) {
  require(*pn < like_max_pattern);
  p[(*pn)++] = b;
}

/* A byte of the value taken into the pattern: perhaps with the other
 * case, and mostly not a byte the fast path leaves to wildcmp */
static uchar like_pattern_char(LikeRand &rnd, uchar b, bool flip) {
  if (flip && rnd.next(2) == 0) {
    if (b >= 'a' && b <= 'z') return (uchar)(b - 'a' + 'A');
    if (b >= 'A' && b <= 'Z') return (uchar)(b - 'A' + 'a');
  }
  const bool literal =
      b >= 0x20 && b <= 0x7E && b != '%' && b != '_' && b != '\\';
  if (!literal && rnd.next(10) != 0) return 'q';
  return b;
}

static void like_percents(LikeRand &rnd, uchar *p, unsigned *pn) {
  const Uint32 n = (rnd.next(5) == 0) ? 2 + rnd.next(2) : 1;
  for (Uint32 i = 0; i < n; i++) like_put(p, pn, '%');
}

/*
 * A piece of the pattern: a piece of the value from *from on (where 0:
 * anywhere after it, 1: at it, 2: at the end of the value), or random
 * characters, perhaps none.
 */
static void like_piece(LikeRand &rnd, const uchar *v, unsigned vn,
                       unsigned *from, int where, bool flip, uchar *p,
                       unsigned *pn) {
  if (*from >= vn || rnd.next(5) == 0) {
    const unsigned len = rnd.next(5);
    for (unsigned i = 0; i < len; i++) {
      like_put(p, pn,
               (uchar)like_common[rnd.next((Uint32)sizeof(like_common) - 1)]);
    }
    return;
  }
  const unsigned left = vn - *from;
  const unsigned len = 1 + rnd.next(left < 8 ? left : 8);
  unsigned start = *from;
  if (where == 2) {
    start = vn - len;
  } else if (where == 0) {
    start += rnd.next(left - len + 1);
  }
  for (unsigned i = start; i < start + len; i++) {
    like_put(p, pn, like_pattern_char(rnd, v[i], flip));
  }
  *from = start + len;
}

static unsigned like_random_pattern(LikeRand &rnd, const uchar *v,
                                    unsigned vn, uchar *p) {
  unsigned pn = 0;
  unsigned from = 0;
  const bool flip = (rnd.next(4) == 0);
  if (rnd.next(8) == 0) {
    /* No '%': the whole value or a piece of it */
    if (rnd.next(2) == 0) {
      for (unsigned i = 0; i < vn; i++) {
        like_put(p, &pn, like_pattern_char(rnd, v[i], flip));
      }
    } else {
      like_piece(rnd, v, vn, &from, 0, flip, p, &pn);
    }
  } else {
    const bool lead = (rnd.next(2) == 0);
    const bool trail = (rnd.next(2) == 0);
    const Uint32 pieces = 1 + rnd.next(3);
    if (lead) like_percents(rnd, p, &pn);
    for (Uint32 i = 0; i < pieces; i++) {
      if (i > 0) like_percents(rnd, p, &pn);
      int where = 0;
      if (i == 0 && !lead && rnd.next(4) != 0) where = 1;
      if (i + 1 == pieces && !trail && rnd.next(4) != 0) where = 2;
      like_piece(rnd, v, vn, &from, where, flip, p, &pn);
    }
    if (trail) like_percents(rnd, p, &pn);
  }
  /* Now and then a byte the fast path leaves to wildcmp */
  if (rnd.next(10) == 0) {
    static const uchar odd[] = {'_', '\\', 0x01, 0x7F, 0xC3, 0xE9, 0x80};
    const unsigned at = rnd.next(pn + 1);
    like_put(p, &pn, 0);
    memmove(p + at + 1, p + at, pn - 1 - at);
    p[at] = odd[rnd.next((Uint32)sizeof(odd))];
  }
  return pn;
}

struct LikeEdgeCase {
  const char *value;
  const char *pattern;
  int insensitive;  // the answer of a case-insensitive collation
  int sensitive;    // the answer of a case-sensitive or binary one
};

static const LikeEdgeCase like_edge_cases[] = {
    {"", "", 0, 0},
    {"", "%", 0, 0},
    {"", "%%", 0, 0},
    {"", "a", 1, 1},
    {"a", "", 1, 1},
    {"abc", "abc", 0, 0},
    {"ABC", "abc", 0, 1},
    {"abc", "ab", 1, 1},
    {"ab", "abc", 1, 1},
    {"abc", "a%c", 0, 0},
    {"ac", "a%c", 0, 0},
    {"ab", "a%%b", 0, 0},
    {"abc", "%c", 0, 0},
    {"abcabc", "%abc", 0, 0},
    {"abcab", "%abc", 1, 1},
    {"aaab", "%aab", 0, 0},
    {"aXbXc", "%x%x%", 0, 1},
    {"ab", "ab%b", 1, 1},
    {"aba", "ab%ba", 1, 1},
    {"abba", "ab%ba", 0, 0},
    {"abab", "%ab%ab%", 0, 0},
    {"aab", "%ab%ab%", 1, 1},
    {"special requests", "%special%requests%", 0, 0},
    {"Special Requests", "%special%requests%", 0, 1},
    {"requests special", "%special%requests%", 1, 1},
    {"furiously special foxes; requests sleep", "%special%requests%", 0, 0},
    {"x\001y", "xy", 1, 1},
    {"x\001y", "x%y", 0, 0},
    {"a\001", "a", 1, 1},
    {"a\001", "a%", 0, 0},
    {"ab ", "ab", 1, 1},
    {"ab", "ab ", 1, 1},
    {"a%b", "a%b", 0, 0},
    {"a_b", "a%", 0, 0},
    {"a\\b", "a%b", 0, 0},
    {"special", "zz%", 1, 1},
    {"zz top", "zz%", 0, 0},
    {"Zz top", "zz%", 0, 1},
};

/* Values and patterns that the fast path must leave to wildcmp */
static const char *const like_odd_values[] = {
    "sp\xC3\xA9"
    "cial requests",
    "sp\xE9"
    "cial requests",
    "special requests\x80"};
static const char *const like_odd_patterns[] = {
    "%sp_cial%",      "%special\\%",
    "%spe\001cial%",  "%spe\177cial%",
    "%sp\xC3\xA9"
    "cial%",
    "%sp\xE9"
    "cial%",          "special requests_"};

static void like_collation(const CHARSET_INFO *cs, const char *name,
                           bool binary, bool listed, bool ci,
                           Uint32 randomCases) {
  LikeCounts counts = {0, 0, 0};
  chk1(NdbSqlUtil::has_like_ascii_fast_path(cs) == listed);

  const unsigned edgeCount =
      sizeof(like_edge_cases) / sizeof(like_edge_cases[0]);
  for (unsigned i = 0; i < edgeCount; i++) {
    const LikeEdgeCase &e = like_edge_cases[i];
    const uchar *v = (const uchar *)e.value;
    const uchar *p = (const uchar *)e.pattern;
    const unsigned vn = (unsigned)strlen(e.value);
    const unsigned pn = (unsigned)strlen(e.pattern);
    if (listed) {
      const int answer = ci ? e.insensitive : e.sensitive;
      chk1(like_oracle(cs, v, vn, p, pn) == answer);
      chk1(NdbSqlUtil::like_ascii_fast_path(cs, v, vn, p, pn) == answer);
    }
    like_check(cs, binary, listed, v, vn, p, pn, i % 4, &counts);
  }

  const unsigned oddValues =
      sizeof(like_odd_values) / sizeof(like_odd_values[0]);
  const unsigned oddPatterns =
      sizeof(like_odd_patterns) / sizeof(like_odd_patterns[0]);
  static const char *const plainPatterns[] = {"%special%", "%requests"};
  static const char *const plainValues[] = {"special requests",
                                            "Special requests!"};
  for (unsigned i = 0; i < oddValues; i++) {
    const uchar *v = (const uchar *)like_odd_values[i];
    const unsigned vn = (unsigned)strlen(like_odd_values[i]);
    for (unsigned j = 0; j < 2; j++) {
      const uchar *p = (const uchar *)plainPatterns[j];
      const unsigned pn = (unsigned)strlen(plainPatterns[j]);
      chk1(NdbSqlUtil::like_ascii_fast_path(cs, v, vn, p, pn) ==
           NdbSqlUtil::LikeAsciiNotApplicable);
      like_check(cs, binary, listed, v, vn, p, pn, j, &counts);
    }
  }
  for (unsigned i = 0; i < oddPatterns; i++) {
    const uchar *p = (const uchar *)like_odd_patterns[i];
    const unsigned pn = (unsigned)strlen(like_odd_patterns[i]);
    for (unsigned j = 0; j < 2; j++) {
      const uchar *v = (const uchar *)plainValues[j];
      const unsigned vn = (unsigned)strlen(plainValues[j]);
      chk1(NdbSqlUtil::like_ascii_fast_path(cs, v, vn, p, pn) ==
           NdbSqlUtil::LikeAsciiNotApplicable);
      like_check(cs, binary, listed, v, vn, p, pn, j, &counts);
    }
  }

  LikeRand rnd(0x5EEDBA5EULL + cs->number);
  uchar v[like_max_value];
  uchar p[like_max_pattern];
  for (Uint32 i = 0; i < randomCases; i++) {
    const unsigned vn = like_random_value(rnd, v);
    const unsigned pn = like_random_pattern(rnd, v, vn, p);
    like_check(cs, binary, listed, v, vn, p, pn, rnd.next(4), &counts);
  }

  ll0("testlikeascii " << name << ": " << counts.cases << " cases, "
                       << counts.matches << " matches, " << counts.fast
                       << " took the fast path");
  /* The cases are not all one answer, and on the list most are fast */
  chk1(counts.matches > 0 && counts.matches < counts.cases);
  if (listed) {
    chk1(counts.fast * 4 >= counts.cases);
  } else {
    chk1(counts.fast == 0);
  }
}

static void testlikeascii() {
  ll0("testlikeascii");
  /* As ndbd_run() does: every collation on the list gets its table, and
   * a second call derives nothing again */
  chk1(NdbSqlUtil::init_like_ascii_fast_path() == 10);
  chk1(NdbSqlUtil::init_like_ascii_fast_path() == 10);
  struct Listed {
    Uint32 number;
    const char *name;
    bool ci;
  };
  static const Listed listed[] = {{8, "latin1_swedish_ci", true},
                                  {33, "utf8mb3_general_ci", true},
                                  {45, "utf8mb4_general_ci", true},
                                  {46, "utf8mb4_bin", false},
                                  {47, "latin1_bin", false},
                                  {63, "binary", false},
                                  {83, "utf8mb3_bin", false},
                                  {255, "utf8mb4_0900_ai_ci", true},
                                  {278, "utf8mb4_0900_as_cs", false},
                                  {309, "utf8mb4_0900_bin", false}};
  for (const Listed &c : listed) {
    /* The binary types use my_charset_bin, the others a collation as
     * DBTUP has it */
    const bool binary = (c.number == 63);
    const CHARSET_INFO *cs =
        binary ? &my_charset_bin : NdbSqlUtil::get_collation(c.number);
    chk1(cs != nullptr && cs->number == c.number);
    chk1(strcmp(cs->m_coll_name, c.name) == 0);
    like_collation(cs, c.name, binary, true, c.ci, 20000);
  }

  /* é is two bytes in UTF-8, and matches e in utf8mb4_0900_ai_ci: an
   * ASCII-only comparison would say no match */
  const CHARSET_INFO *ai = NdbSqlUtil::get_collation(255);
  const char *accented = like_odd_values[0];
  const uchar *special = (const uchar *)"%special%";
  chk1(like_oracle(ai, (const uchar *)accented, (unsigned)strlen(accented),
                   special, 9) == 0);

  /* Not on the list: a byte below 0x80 is one character, but LIKE
   * differs (tailored UCA, other UCA versions, ascii) */
  static const char *const notListed[] = {
      "utf8mb4_unicode_ci", "utf8mb4_unicode_520_ci", "utf8mb4_0900_as_ci",
      "utf8mb4_es_trad_0900_ai_ci", "latin1_german2_ci", "ascii_general_ci"};
  for (const char *name : notListed) {
    const CHARSET_INFO *cs = get_charset_by_name(name, MYF(0));
    chk1(cs != nullptr);
    like_collation(cs, name, false, false, false, 3000);
  }
  /* Not on the list: a byte below 0x80 is not a character */
  static const char *const wide[] = {"ucs2_general_ci", "utf16_general_ci",
                                     "utf32_general_ci"};
  const uchar *abc = (const uchar *)"abc";
  const uchar *anyB = (const uchar *)"%b%";
  for (const char *name : wide) {
    const CHARSET_INFO *cs = get_charset_by_name(name, MYF(0));
    chk1(cs != nullptr);
    chk1(!NdbSqlUtil::has_like_ascii_fast_path(cs));
    chk1(NdbSqlUtil::like_ascii_fast_path(cs, abc, 3, anyB, 3) ==
         NdbSqlUtil::LikeAsciiNotApplicable);
  }
}

static int testmain() {
  ndb_init();
#ifdef NDB_USE_GET_ENV
  struct {
    const char *env;
    int *val;
  } opt[] = {{"TEST_NDB_SQL_UTIL_SEED", &seed},
             {"TEST_NDB_SQL_UTIL_LOOPS", &loops},
             {"TEST_NDB_SQL_UTIL_VERBOSE", &verbose},
             {0, 0}};
  for (int i = 0; opt[i].env != 0; i++) {
    const char *p = NdbEnv_GetEnv(opt[i].env, (char *)0, 0);
    if (p != 0) *opt[i].val = atoi(p);
  }
#endif
#ifdef VM_TRACE
  signal(SIGABRT, SIG_DFL);
#endif
  testcollation();  // once: it checks first-time initialisation
  testcomparevalues();
  testsubstr();
  testlikeascii();
  if (seed == 0)
    ll0("random seed: loop number");
  else {
    if (seed < 0) seed = NdbHost_GetProcessId();
    ll0("random seed " << seed);
    ndb_srand(seed);
  }
  for (int i = 0; i < loops; i++) {
    ll0("loop:" << i << "/" << loops);
    if (seed == 0) ndb_srand(seed);
    testrun();  // aborts on any error
  }
  ll0("passed");
  return 0;
}

TAPTEST(NdbSqlUtil) {
  int ret = testmain();
  return (ret == 0);
}

#endif
