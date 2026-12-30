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

#ifndef NDB_SQL_UTIL_HPP
#define NDB_SQL_UTIL_HPP

#include <kernel/ndb_limits.h>
#include <ndb_global.h>

struct CHARSET_INFO;

/**
 * Helper class with comparison functions on NDB (column) data types.
 *
 * Notes: this Helper class
 * - is used by kernel code
 * - provides non-elementary functions
 * - is not generic, template-based code
 * - has link/library dependencies upon MySQL code
 * (in contrast to other type utility classes, like ./NdbTypesUtil).
 */
class NdbSqlUtil {
 public:
  /**
   * Compare attribute values.  Returns negative, zero, positive for
   * less, equal, greater.  We trust DBTUP to validate all data and
   * mysql upgrade to not invalidate them.  Bad values (such as a VARCHAR
   * longer than its bytes) causing undefined results crash here always
   * (require, not assert) since they are likely to cause a more obscure
   * crash in DBTUX.
   * wl4163_todo: API probably should not crash.
   *
   * A NaN in a FLOAT or DOUBLE is not such a value: DBTUP does not refuse
   * it, and any NDB API program can send it.  It has a place in the order,
   * see cmpFloatingPoint.
   *
   * Parameters are pointers to values (no alignment requirements) and
   * their lengths in bytes.  First parameter is a pointer to type
   * specific extra info.  Char types receive CHARSET_INFO in it.
   */
  typedef int Cmp(const void *info, const void *p1, uint n1, const void *p2,
                  uint n2);

  /**
   * Prototype for "like" comparison.  Defined for string types.  First
   * argument can be fixed or var* type, second argument is fixed.
   * Returns 0 on match, +1 on no match, and -1 on bad data.
   *
   * Uses default special chars ( \ % _ ).
   */
  typedef int Like(const void *info, const void *p1, unsigned n1,
                   const void *p2, unsigned n2);

  /**
   * Prototype for mask comparisons.  Defined for bit type.
   *
   * If common portion of data AND Mask is equal to mask
   * return 0, else return 1.
   * If cmpZero, compare data AND Mask to zero.
   */
  typedef int AndMask(const void *data, unsigned dataLen, const void *mask,
                      unsigned maskLen, bool cmpZero);

  struct Type {
    enum Enum {
      Undefined = NDB_TYPE_UNDEFINED,
      Tinyint = NDB_TYPE_TINYINT,
      Tinyunsigned = NDB_TYPE_TINYUNSIGNED,
      Smallint = NDB_TYPE_SMALLINT,
      Smallunsigned = NDB_TYPE_SMALLUNSIGNED,
      Mediumint = NDB_TYPE_MEDIUMINT,
      Mediumunsigned = NDB_TYPE_MEDIUMUNSIGNED,
      Int = NDB_TYPE_INT,
      Unsigned = NDB_TYPE_UNSIGNED,
      Bigint = NDB_TYPE_BIGINT,
      Bigunsigned = NDB_TYPE_BIGUNSIGNED,
      Float = NDB_TYPE_FLOAT,
      Double = NDB_TYPE_DOUBLE,
      Olddecimal = NDB_TYPE_OLDDECIMAL,
      Char = NDB_TYPE_CHAR,
      Varchar = NDB_TYPE_VARCHAR,
      Binary = NDB_TYPE_BINARY,
      Varbinary = NDB_TYPE_VARBINARY,
      Datetime = NDB_TYPE_DATETIME,
      Date = NDB_TYPE_DATE,
      Blob = NDB_TYPE_BLOB,
      Text = NDB_TYPE_TEXT,
      Bit = NDB_TYPE_BIT,
      Longvarchar = NDB_TYPE_LONGVARCHAR,
      Longvarbinary = NDB_TYPE_LONGVARBINARY,
      Time = NDB_TYPE_TIME,
      Year = NDB_TYPE_YEAR,
      Timestamp = NDB_TYPE_TIMESTAMP,
      Olddecimalunsigned = NDB_TYPE_OLDDECIMALUNSIGNED,
      Decimal = NDB_TYPE_DECIMAL,
      Decimalunsigned = NDB_TYPE_DECIMALUNSIGNED,
      Time2 = NDB_TYPE_TIME2,
      Datetime2 = NDB_TYPE_DATETIME2,
      Timestamp2 = NDB_TYPE_TIMESTAMP2
    };
    Enum m_typeId;    // redundant
    Cmp *m_cmp;       // comparison method
    Like *m_like;     // "like" comparison method
    AndMask *m_mask;  // Mask comparison method
  };

  /**
   * Get type by id.  Can return the Undefined type.
   */
  static const Type &getType(Uint32 typeId);

  /**
   * The comparison method for string MIN/MAX results of type typeId.  As
   * getType(typeId).m_cmp, except that two CHAR values may have different
   * lengths: a MIN/MAX over a CASE takes its values from CHAR columns of
   * different sizes, and cmpChar requires one length.  Also the method
   * for a compare whose values came in a request (check_compare_values),
   * and for GROUP BY keys.
   */
  static Cmp *getStringResultCmp(Uint32 typeId);

  /**
   * Whether getStringResultCmp(typeId) can compare the values p1 of n1
   * bytes and p2 of n2 bytes, which came in a request (an operand of an
   * interpreted program, an entry of a linked attribute buffer) and are
   * not NULL.  The compare functions only assert or require what they
   * need: a type of fixed size needs both values of that size; BINARY,
   * DECIMAL and the fractional-second temporal types need one length;
   * VARCHAR, VARBINARY and their long forms need each length prefix
   * inside its value; BIT needs two values of at least one byte.  CHAR
   * takes any lengths (cmpCharAnyLength).  A type without a compare
   * function (BLOB, TEXT, an unknown id) takes none.  A NaN is refused
   * too: cmpFloat and cmpDouble have a place for it in the order of an
   * index, but it is not a value in SQL.  The collation is checked by
   * get_compare_collation.
   */
  static bool check_compare_values(Uint32 typeId, const void *p1,
                                   unsigned n1, const void *p2, unsigned n2);

  /**
   * Check character set.
   */
  static uint check_column_for_pk(Uint32 typeId, const void *info);
  static uint check_column_for_hash_index(Uint32 typeId, const void *info);
  static uint check_column_for_ordered_index(Uint32 typeId, const void *info);

  /**
   * Get number of length bytes and length from variable length string.
   * Returns false on error (invalid data).  For other types returns
   * zero length bytes and the fixed attribute length.
   */
  static bool get_var_length(Uint32 typeId, const void *p, unsigned attrlen,
                             Uint32 &lb, Uint32 &len);

  /**
   * The type of SUBSTRING(col, pos, len) pushed to the data nodes
   * (RONDB-1167): a VARCHAR in the collation of the column, or a
   * LONGVARCHAR when it can be longer than 255 bytes.  The API and the
   * data nodes take the type from here, since both hash and compare a
   * GROUP BY key of it.
   */
  struct SubstrType {
    Uint32 typeId;      // Type::Varchar or Type::Longvarchar
    Uint32 lb;          // Bytes of its length prefix, 1 or 2
    Uint32 maxPayload;  // Most bytes of a value, without the prefix
  };

  /**
   * Set *res to the type of SUBSTRING(col, pos, len) for a column of type
   * srcTypeId, srcMaxBytes bytes (the attribute size, with the length
   * prefix of a VARCHAR) and collation cs.  len is in characters, and 0
   * is the form without a length, which reads to the end of the value.
   * Returns false when the column is not a CHAR, VARCHAR or LONGVARCHAR
   * with a collation.
   */
  static bool substr_result_type(Uint32 srcTypeId, Uint32 srcMaxBytes,
                                 const CHARSET_INFO *cs, Uint32 len,
                                 SubstrType *res);

  /**
   * SUBSTRING(value, pos, len) as MySQL evaluates it
   * (Item_func_substr::val_str).  src is the stored value of a column of
   * type srcTypeId, srcLen bytes with its length prefix; a CHAR value
   * loses its trailing pad first, as when MySQL reads one.  pos is the
   * position of the first character, from 1, and len the number of
   * characters, 0 for all up to the end.  Writes a length prefix of lb
   * bytes (1 or 2) and the bytes of the substring to dst, which has room
   * for dstSize bytes and may be src: the value is moved before the
   * prefix is written.  A position past the value gives the empty
   * string.  Returns the number of bytes written, or -1: the column is
   * not a string with a collation, pos is 0, the length prefix of src
   * does not fit srcLen, or the substring fits neither lb nor dstSize.
   */
  static int substr_slice(Uint32 srcTypeId, const CHARSET_INFO *cs,
                          const void *src, Uint32 srcLen, Uint32 pos,
                          Uint32 len, Uint32 lb, void *dst, Uint32 dstSize);

  static int strnxfrm_hash(const CHARSET_INFO *cs, Uint32 typeId, uchar *dst,
                           unsigned dstLen, const uchar *src, unsigned srcLen,
                           unsigned maxLen);

  static Uint32 strnxfrm_hash_len(const CHARSET_INFO *cs, unsigned maxLen);

  /**
   * The collation with id csNumber, initialised, or nullptr when there is
   * no such collation (0 is none).  Use it, not all_charsets, for a
   * collation id that came in a request rather than from a table.
   */
  static const CHARSET_INFO *get_collation(Uint32 csNumber);

  /**
   * The collation for a compare of type typeId, from a collation id
   * csNumber that came in a request (the inline type word of an
   * interpreted program).  CHAR, VARCHAR and LONGVARCHAR compare with a
   * collation, so they need a known one; the other types compare
   * without one, so csNumber must be 0.  Sets *cs (nullptr for the other
   * types) and returns true, or returns false: for a string type with 0
   * or an unknown id, whose compare function would dereference a null
   * collation, and for another type with an id, whose compare function
   * asserts that it has none.
   */
  static bool get_compare_collation(Uint32 typeId, Uint32 csNumber,
                                    const CHARSET_INFO **cs);

  /**
   * like_ascii_fast_path returns this when it does not apply.
   */
  static constexpr int LikeAsciiNotApplicable = -2;

  /**
   * LIKE without the collation's wildcmp, for an ASCII value and a
   * pattern whose only wildcard is '%' (RONDB-1124).  value is the
   * value without its length prefix (a CHAR value already without its
   * trailing spaces), pattern the pattern, both valueLen / patternLen
   * bytes.  Returns 0 when value matches pattern, 1 when it does not,
   * as cs->coll->wildcmp with the escape '\', the wildcards '_' and '%'
   * would answer, or LikeAsciiNotApplicable, and the caller asks
   * wildcmp: when cs is not one of the collations whose LIKE compares
   * one character with one character (has_like_ascii_fast_path), when
   * the pattern has a byte other than '%' and printable ASCII
   * (0x20-0x7E) or has '_' or '\', or when the value has a byte of
   * 0x80 or more.  likeChar, likeVarchar, likeLongvarchar and the
   * binary ones call it first.
   */
  static int like_ascii_fast_path(const CHARSET_INFO *cs, const uchar *value,
                                  unsigned valueLen, const uchar *pattern,
                                  unsigned patternLen);

  /**
   * True when like_ascii_fast_path applies to collation cs:
   * init_like_ascii_fast_path ran, cs is on its list and its table,
   * derived from cs->coll->wildcmp, passed the check.
   */
  static bool has_like_ascii_fast_path(const CHARSET_INFO *cs);

  /**
   * Derive the tables of like_ascii_fast_path for every collation on its
   * list (about 23,500 one-character wildcmp calls each) and publish
   * them; returns how many collations have the fast path.  Runs once
   * per process, later calls return the same number.  The data node
   * calls it in ndbd_run() before its block threads start, so no signal
   * pays for it.  Without this call like_ascii_fast_path never applies
   * and LIKE uses wildcmp.
   */
  static Uint32 init_like_ascii_fast_path();

  /**
   * Convert attribute data to/from network byte order
   * This method converts the passed data of the passed type
   * between host and network byte order.
   * On little-endian (network order) hosts, it has no effect.
   */
  static void convertByteOrder(Uint32 typeId, Uint32 typeLog2Size,
                               Uint32 arrayType, Uint32 arraySize, uchar *data,
                               Uint32 dataByteSize);

  /**
   * Unpack and pack date/time types.  There is no check that the data
   * is valid for MySQL.  Random input gives equally random output.
   * Fractional seconds wl#946 introduce new formats (type names with
   * suffix 2).  The methods for these take an extra precision argument
   * with range 0-6 which translates to 0-3 bytes.
   */
  struct Year {
    uint year;
  };
  struct Date {
    uint year, month, day;
  };
  struct Time {
    uint sign;  // as in Time2
    uint hour, minute, second;
  };
  struct Datetime {
    uint year, month, day;
    uint hour, minute, second;
  };
  struct Timestamp {
    uint second;
  };
  struct Time2 {
    uint sign;
    uint interval;
    uint hour, minute, second;
    uint fraction;
  };
  struct Datetime2 {
    uint sign;
    uint year, month, day;
    uint hour, minute, second;
    uint fraction;
  };
  struct Timestamp2 {
    uint second;
    uint fraction;
  };
  // bytes to struct
  static void unpack_year(Year &, const uchar *);
  static void unpack_date(Date &, const uchar *);
  static void unpack_time(Time &, const uchar *);
  static void unpack_datetime(Datetime &, const uchar *);
  static void unpack_timestamp(Timestamp &, const uchar *);
  static void unpack_time2(Time2 &, const uchar *, uint prec);
  static void unpack_datetime2(Datetime2 &, const uchar *, uint prec);
  static void unpack_timestamp2(Timestamp2 &, const uchar *, uint prec);
  // struct to bytes
  static void pack_year(const Year &, uchar *);
  static void pack_date(const Date &, uchar *);
  static void pack_time(const Time &, uchar *);
  static void pack_datetime(const Datetime &, uchar *);
  static void pack_timestamp(const Timestamp &, uchar *);
  static void pack_time2(const Time2 &, uchar *, uint prec);
  static void pack_datetime2(const Datetime2 &, uchar *, uint prec);
  static void pack_timestamp2(const Timestamp2 &, uchar *, uint prec);

 private:
  friend class NdbPack;
  /**
   * List of all types.  Must match Type::Enum.
   */
  static const Type m_typeList[];
  /**
   * Comparison methods.
   */
  static Cmp cmpTinyint;
  static Cmp cmpTinyunsigned;
  static Cmp cmpSmallint;
  static Cmp cmpSmallunsigned;
  static Cmp cmpMediumint;
  static Cmp cmpMediumunsigned;
  static Cmp cmpInt;
  static Cmp cmpUnsigned;
  static Cmp cmpBigint;
  static Cmp cmpBigunsigned;
  static Cmp cmpFloat;
  static Cmp cmpDouble;
  static Cmp cmpOlddecimal;
  static Cmp cmpChar;
  static Cmp cmpCharAnyLength;
  static Cmp cmpVarchar;
  static Cmp cmpBinary;
  static Cmp cmpVarbinary;
  static Cmp cmpDatetime;
  static Cmp cmpDate;
  static Cmp cmpBlob;
  static Cmp cmpText;
  static Cmp cmpBit;
  static Cmp cmpLongvarchar;
  static Cmp cmpLongvarbinary;
  static Cmp cmpTime;
  static Cmp cmpYear;
  static Cmp cmpTimestamp;
  static Cmp cmpOlddecimalunsigned;
  static Cmp cmpDecimal;
  static Cmp cmpDecimalunsigned;
  static Cmp cmpTime2;
  static Cmp cmpDatetime2;
  static Cmp cmpTimestamp2;
  //
  static Like likeChar;
  static Like likeBinary;
  static Like likeVarchar;
  static Like likeVarbinary;
  static Like likeLongvarchar;
  static Like likeLongvarbinary;
  //
  static AndMask maskBit;
};

#endif
