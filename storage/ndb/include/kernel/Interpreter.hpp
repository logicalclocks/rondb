/*
   Copyright (c) 2003, 2026, Oracle and/or its affiliates.
   Copyright (c) 2024, 2025, Hopsworks and/or its affiliates.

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

#ifndef NDB_INTERPRETER_HPP
#define NDB_INTERPRETER_HPP

#include <ndb_types.h>
#include <EventLogger.hpp>

#define JAM_FILE_ID 215

#define OVERFLOW_OPCODE 64

class Interpreter {
 public:
  inline static Uint32 mod4(Uint32 len) { return len + ((4 - (len & 3)) & 3); }

  /*
   * Register type word (Phase I.18)
   *
   * Each interpreter register is laid out as 4 Uint32 slots:
   *
   *   slot 0   type word (one byte per flag)
   *   slot 1   reserved / scratch (used by READ_ATTR_INTO_REG for the
   *            AttributeHeader during the attribute-into-reg path)
   *   slots 2-3   64-bit value (Int64, Uint64, or double bit pattern)
   *
   * The type word encodes one flag per byte so most CPUs can read or
   * write each flag with a single-byte load/store and avoid shift /
   * mask sequences:
   *
   *   byte 0 (bits  0.. 7)   NOT_NULL byte    1 = value, 0 = NULL
   *   byte 1 (bits  8..15)   UNSIGNED byte    1 = unsigned integer
   *   byte 2 (bits 16..23)   FLOAT byte       1 = double-precision float
   *   byte 3 (bits 24..31)   reserved (always 0 today)
   *
   * Resulting slot 0 Uint32 values:
   *
   *   REG_TYPE_NULL    0x00000000   (== legacy NULL_INDICATOR)
   *   REG_TYPE_INT     0x00000001   (== legacy NOT_NULL_INDICATOR — signed Int64)
   *   REG_TYPE_UINT    0x00000101   (unsigned Uint64)
   *   REG_TYPE_DOUBLE  0x00010001   (IEEE-754 double in 8 bytes)
   *
   * Properties preserved by this encoding:
   *
   *   - `slot == 0`            → NULL  (matches legacy NULL_INDICATOR)
   *   - `slot != 0`            → non-NULL (every non-NULL encoding has byte 0 set)
   *   - `(left & right) != 0`  → both operands are non-NULL
   *
   * The legacy NULL_INDICATOR / NOT_NULL_INDICATOR macros remain
   * bit-identical to REG_TYPE_NULL / REG_TYPE_INT so producers that
   * already write a signed Int64 stay correct without changes.
   * Unsigned and floating-point producers must explicitly write
   * REG_TYPE_UINT / REG_TYPE_DOUBLE.
   */
  static constexpr Uint32 REG_TW_NOT_NULL_BYTE = 0;
  static constexpr Uint32 REG_TW_UNSIGNED_BYTE = 1;
  static constexpr Uint32 REG_TW_FLOAT_BYTE    = 2;
  static constexpr Uint32 REG_TW_RESERVED_BYTE = 3;

  static constexpr Uint32 REG_TYPE_NULL   = 0x00000000u;
  static constexpr Uint32 REG_TYPE_INT    = 0x00000001u;
  static constexpr Uint32 REG_TYPE_UINT   = 0x00000101u;
  static constexpr Uint32 REG_TYPE_DOUBLE = 0x00010001u;

  /**
   * General Mnemonic format
   *
   * i = Instruction            -  5 Bits ( 0 - 5 ) max 63
   * x = Register 1             -  3 Bits ( 6 - 8 ) max 7
   * y = Register 2             -  3 Bits ( 9 -11 ) max 7
   * z = Register 3             -  3 Bits ( 12 -14 ) max 7
   * w = Register 4             -  3 Bits ( 16 -18 ) max 7
   * b = Branch offset (only branches)
   * b can also be constant, column id, ...
   *
   *           1111111111222222222233
   * 01234567890123456789012345678901
   * iiiiiixxxyyyzzz bbbbbbbbbbbbbbbb
   *
   *
   */

  /**
   * Instructions
   */
  static constexpr Uint32 READ_ATTR_INTO_REG = 1;
  static constexpr Uint32 BINARY_SEARCH_64 =
                          READ_ATTR_INTO_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 WRITE_ATTR_FROM_REG = 2;
  static constexpr Uint32 BINARY_SEARCH_32 =
                          WRITE_ATTR_FROM_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 LOAD_CONST_NULL = 3;
  static constexpr Uint32 BINARY_SEARCH_16 =
                          LOAD_CONST_NULL + OVERFLOW_OPCODE;
  static constexpr Uint32 LOAD_CONST16 = 4;
  static constexpr Uint32 BINARY_SEARCH_ODD =
                          LOAD_CONST16 + OVERFLOW_OPCODE;
  static constexpr Uint32 LOAD_CONST32 = 5;
  static constexpr Uint32 SEARCH_INTERVAL_64 =
                          LOAD_CONST32 + OVERFLOW_OPCODE;
  static constexpr Uint32 LOAD_CONST64 = 6;
  static constexpr Uint32 SEARCH_INTERVAL_32 =
                          LOAD_CONST64 + OVERFLOW_OPCODE;
  static constexpr Uint32 ADD_REG_REG = 7;
  static constexpr Uint32 ADD_REG_CONST =
                          ADD_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 SUB_REG_REG = 8;
  static constexpr Uint32 SUB_REG_CONST =
                          SUB_REG_REG + OVERFLOW_OPCODE;

  static constexpr Uint32 BRANCH = 9;
  static constexpr Uint32 SEARCH_INTERVAL_16 =
                          BRANCH + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_REG_EQ_NULL = 10;
  static constexpr Uint32 SEARCH_INTERVAL_ODD =
                          BRANCH_REG_EQ_NULL + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_REG_NE_NULL = 11;
  static constexpr Uint32 STRING_SEARCH =
                          BRANCH_REG_NE_NULL + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_EQ_REG_REG = 12;
  static constexpr Uint32 BRANCH_EQ_REG_CONST =
                          BRANCH_EQ_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_NE_REG_REG = 13;
  static constexpr Uint32 BRANCH_NE_REG_CONST =
                          BRANCH_NE_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_LT_REG_REG = 14;
  static constexpr Uint32 BRANCH_LT_REG_CONST =
                          BRANCH_LT_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_LE_REG_REG = 15;
  static constexpr Uint32 BRANCH_LE_REG_CONST =
                          BRANCH_LE_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_GT_REG_REG = 16;
  static constexpr Uint32 BRANCH_GT_REG_CONST =
                          BRANCH_GT_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 BRANCH_GE_REG_REG = 17;
  static constexpr Uint32 BRANCH_GE_REG_CONST =
                          BRANCH_GE_REG_REG + OVERFLOW_OPCODE;

  static constexpr Uint32 EXIT_OK = 18;
  static constexpr Uint32 QSORT =
                          EXIT_OK + OVERFLOW_OPCODE;
  static constexpr Uint32 EXIT_REFUSE = 19;
  static constexpr Uint32 COMPRESS_NUM_ARRAY =
                          EXIT_REFUSE + OVERFLOW_OPCODE;
  /* Overflow constant 20-22 free */
  static constexpr Uint32 CALL = 20;
  static constexpr Uint32 RETURN = 21;
  static constexpr Uint32 EXIT_OK_LAST = 22;
  static constexpr Uint32 BRANCH_ATTR_OP_ARG = 23;
  /* OVERFLOW_OPCODE used */
  static constexpr Uint32 BRANCH_ATTR_EQ_NULL = 24;
  /* Overflow constant 24 free */
  static constexpr Uint32 BRANCH_ATTR_NE_NULL = 25;
  /* Overflow constant 25 free */
  static constexpr Uint32 BRANCH_ATTR_OP_PARAM = 26;
  /* OVERFLOW_OPCODE used */
  static constexpr Uint32 BRANCH_ATTR_OP_ATTR = 27;
  /* OVERFLOW_OPCODE used */

  static constexpr Uint32 LSHIFT_REG_REG = 28;
  static constexpr Uint32 LSHIFT_REG_CONST =
                          LSHIFT_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 RSHIFT_REG_REG = 29;
  static constexpr Uint32 RSHIFT_REG_CONST =
                          RSHIFT_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 MUL_REG_REG = 30;
  static constexpr Uint32 MUL_REG_CONST =
                          MUL_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 DIV_REG_REG = 31;
  static constexpr Uint32 DIV_REG_CONST =
                          DIV_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 AND_REG_REG = 32;
  static constexpr Uint32 AND_REG_CONST =
                          AND_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 OR_REG_REG = 33;
  static constexpr Uint32 OR_REG_CONST =
                          OR_REG_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 XOR_REG_REG = 34;
  static constexpr Uint32 XOR_REG_CONST =
                          XOR_REG_REG + OVERFLOW_OPCODE;

  static constexpr Uint32 MOD_REG_REG = 35;
  static constexpr Uint32 MOD_REG_CONST =
                          MOD_REG_REG + OVERFLOW_OPCODE;

  static constexpr Uint32 NOT_REG_REG = 36;
  /* Overflow constant 36 free */
  static constexpr Uint32 STR_TO_INT64 = 37;
  static constexpr Uint32 INT64_TO_STR =
                          STR_TO_INT64 + OVERFLOW_OPCODE;

  /**
   * BRANCH_MEM_OP_ARG: Like BRANCH_ATTR_OP_ARG but reads the column value
   * from interpreter heap memory (cheapMemory) instead of calling
   * readAttributes(). Used by the aggregation embedded interpreter when
   * the CASE condition column is a linked (parent-table) column whose value
   * was pre-loaded into memory by kOpLoadLinkedToMem.
   *
   * Word layout identical to BRANCH_ATTR_OP_ARG:
   *   Word 0: opcode | cond | null_semantics | branch_offset
   *   Word 1: (attrId << 16) | arg_byte_len
   *            attrId is used ONLY for type/charset lookup in the table
   *            descriptor — data is read from cheapMemory[0] instead.
   *   Words 2..N: inline constant data
   */
  static constexpr Uint32 BRANCH_MEM_OP_ARG = 38;
  /* Overflow constant 38 free */

  /**
   * READ_LINKED_TO_MEM: Read a linked (parent-table) column value from
   * req_struct->m_linked_attr_data into cheapMemory[0].
   * The linked buffer contains [tableId, schemaVersion, AttrHeader, data...]
   * entries; position selects the Nth entry.
   *
   * Encoding: READ_LINKED_TO_MEM | (position << 16)
   *   position: index in the linked attribute buffer
   *   Data (AttrHeader + payload) is written to cheapMemory[0].
   *   Single-word instruction (no register operands).
   */
  static constexpr Uint32 READ_LINKED_TO_MEM = 39;
  /* Overflow constant 39 free */

  /**
   * BRANCH_MEM_OP_ARG_INLINE_TYPE: Like BRANCH_MEM_OP_ARG but carries
   * type/length/charset info inline rather than indirecting through
   * tablerec[tableId]. Used by CTE filter mode to compare against
   * synthesized aggregate result values (SUM produces Bigint, COUNT
   * produces Bigunsigned) for which no real registered NDB column
   * descriptor exists.
   *
   * Word layout:
   *   Word 0: opcode | cond | null_semantics | branch_offset
   *           (same shape as BranchMem)
   *   Word 1: (typeId << 16) | arg_byte_len
   *           typeId is an NdbDictionary::Column::Type value (fits in
   *           ~5 bits, comfortably inside the 16-bit field).
   *           arg_byte_len is the inline constant length in bytes.
   *   Word 2: (columnSizeBytes << 16) | csNumber
   *           columnSizeBytes — full on-wire size of the column data
   *             in m_linked_attr_data[position] (matches what
   *             AttributeDescriptor::getSizeInBytes returns for a
   *             registered column). For VARCHAR includes the
   *             1-or-2-byte length prefix.
   *           csNumber — CHARSET_INFO::number for charset-bearing
   *             types, 0 otherwise. Resolved server-side via
   *             all_charsets[csNumber] (the kernel-wide registry
   *             that Dbdict / DbtupMeta populate as tables load).
   *           Both fit in 16 bits comfortably (max VARCHAR is
   *           65537 bytes including 2-byte prefix; MySQL charset
   *           numbers are well under 1024).
   *   Words 3..N: inline constant data, padded to whole words.
   */
  static constexpr Uint32 BRANCH_MEM_OP_ARG_INLINE_TYPE = 40;
  /* Overflow constant 40 free */

  /**
   * BRANCH_LINKED_EQ_NULL / BRANCH_LINKED_NE_NULL: Branch based on
   * the AttributeHeader.isNULL() flag of the entry already loaded
   * into cheapMemory[0] by READ_LINKED_TO_MEM.  Linked counterparts
   * of BRANCH_ATTR_EQ_NULL / BRANCH_ATTR_NE_NULL — used by CTE
   * filter mode for `WHERE col IS NULL` / `WHERE col IS NOT NULL`
   * on a CTE column or aggregate output.
   *
   * Word layout (single word):
   *   opcode | branch_offset
   *   No operand word — the position is implicit from the
   *   immediately-preceding READ_LINKED_TO_MEM.
   */
  static constexpr Uint32 BRANCH_LINKED_EQ_NULL = 41;
  /* Overflow constant 41 free */

  static constexpr Uint32 BRANCH_LINKED_NE_NULL = 42;
  /* Overflow constant 42 free */

  /*
   * READ_AGG_REG_TO_REG: aggregation-embedded-only instruction.
   * Copies an aggregation interpreter register into a normal interpreter
   * register.  Not available in normal interpreted code or CTE filters.
   *
   * Encoding: READ_AGG_REG_TO_REG | (agg_reg << 16) | (interp_reg << 6)
   */
  static constexpr Uint32 READ_AGG_REG_TO_REG = 43;

  /*
   * READ_LINKED_COLUMN_TO_REG: type-aware linked-attr-buffer load
   * (Phase I.5 v5).  Walks the linked buffer to the requested
   * position, reads the AttributeHeader, and decodes the value into
   * a normal interpreter register.  Replaces the two-word
   * READ_LINKED_TO_MEM + READ_*_MEM_TO_REG_CONST sequence for the
   * integer family and adds correct sign extension for signed
   * sub-64-bit widths.
   *
   * Encoding: READ_LINKED_COLUMN_TO_REG
   *           | (RegDest << 6)        // bits  6.. 8 (3 bits)
   *           | (Position << 16)      // bits 16..23 (8 bits)
   *           | (NdbColumnType << 24) // bits 24..31 (8 bits)
   *
   * Supported NdbColumnType values: Tinyint, Tinyunsigned, Smallint,
   * Smallunsigned, Mediumint, Mediumunsigned, Int, Unsigned, Bigint,
   * Bigunsigned; Float and Double (Phase I.5 v3, widened to
   * REG_TYPE_DOUBLE); Date (loads like Mediumunsigned — the 3-byte
   * packed value is order-preserving as an unsigned int).  Any other
   * type code is rejected at runtime with ZNO_INSTRUCTION_ERROR.
   *
   * NULL handling: if the linked-attr buffer is missing, the
   * position is out of range, or the AttributeHeader marks the
   * column NULL, the destination register's NULL_INDICATOR slot is
   * set so the existing BRANCH_REG_EQ_NULL / BRANCH_REG_NE_NULL
   * branches behave consistently with READ_AGG_REG_TO_REG.
   */
  static constexpr Uint32 READ_LINKED_COLUMN_TO_REG = 44;
  /* Overflow constant 44 free */

  /* LOAD_DOUBLE_CONST — Phase I.18: load an IEEE-754 double immediate
   * (encoded as two program words after the opcode word) into a
   * register, marking it REG_TYPE_DOUBLE.  Counterpart of LOAD_CONST64
   * (slot 6) for the floating-point family.  Signed-Int64 constants
   * stay on LOAD_CONST64 — its existing semantics (NOT_NULL_INDICATOR
   * == REG_TYPE_INT) match the new typed convention. */
  static constexpr Uint32 LOAD_DOUBLE_CONST = 45;
  /* Overflow constant 45 free */

  /**
   * BRANCH_LINKED_OP_LINKED: Compare TWO linked-buffer entries (by
   * position) with inline type metadata — the column-vs-column
   * counterpart of BRANCH_MEM_OP_ARG_INLINE_TYPE.  Used by CTE filter
   * mode for string comparisons between two CTE outputs, or between a
   * linked ancestor projection and a CTE output (numeric pairs ride
   * READ_LINKED_COLUMN_TO_REG + reg-vs-reg branches instead, which
   * cannot carry strings — registers are 64-bit).
   *
   * Word layout:
   *   Word 0: opcode | null_semantics | cond | branch offset
   *           (same field packing as BranchMem — see BranchLinkedLinked)
   *   Word 1: (posL << 16) | posR — entry positions in the linked
   *           attribute buffer, the same position space as
   *           READ_LINKED_TO_MEM / READ_LINKED_COLUMN_TO_REG.
   *   Word 2: (typeId << 16) | csNumber — shared
   *           NdbDictionary::Column::Type + CHARSET_INFO::number
   *           (0 = no charset), resolved server-side via
   *           all_charsets[csNumber].
   *   Word 3: (columnSizeL << 16) | columnSizeR — per-side on-wire
   *           data sizes in bytes.  The kernel clamps each to the
   *           entry's AttributeHeader byte size, so a malformed
   *           program cannot read past the linked buffer.
   *
   * NULL handling: a NULL entry — or a position beyond the buffer —
   * follows the null_semantics field like the other branch ops.
   */
  static constexpr Uint32 BRANCH_LINKED_OP_LINKED = 46;
  /* Overflow constant 46 free */
  static constexpr Uint32 READ_PARTIAL_ATTR_TO_MEM = 47;
  /* Overflow constant 47 free */
  static constexpr Uint32 READ_ATTR_TO_MEM = 48;

  /**
   * READ_ATTR_SUBSTR_TO_MEM: SUBSTRING(column, pos, len) of a CHAR,
   * VARCHAR or LONGVARCHAR column of the row, written to cheapMemory[0]
   * as an AttributeHeader and a VARCHAR or LONGVARCHAR value in the
   * collation of the column (RONDB-1167).  A NULL column gives a NULL
   * header.  The BRANCH_MEM_OP_ARG_INLINE_TYPE that follows compares the
   * value with a constant of that type, so a scan filter can test
   * SUBSTRING(col, pos, len) <op> 'literal'.  The substring is the one
   * MySQL returns (NdbSqlUtil::substr_slice): positions count
   * characters, and a CHAR value loses its trailing pad first.
   *
   * Word layout:
   *   Word 0: opcode | (longPrefix << 6) | (attrId << 16)
   *           longPrefix: the value written has a length prefix of 2
   *             bytes (LONGVARCHAR) instead of 1 (VARCHAR).  The API
   *             chooses 2 when the substring or the constant it is
   *             compared with can be longer than 255 bytes.
   *   Word 1: (pos << 16) | len
   *           pos: position of the first character, from 1.
   *           len: number of characters, 0 for all up to the end.
   *
   * Only in the normal interpreter: CTE filters and the programs
   * embedded in aggregation programs do not take it.  Needs data nodes
   * that ndbd_support_substr_pushdown() is true for; an older one fails
   * the operation with error 871.
   */
  static constexpr Uint32 READ_ATTR_SUBSTR_TO_MEM =
                          READ_ATTR_TO_MEM + OVERFLOW_OPCODE;

  static constexpr Uint32 READ_UINT8_MEM_TO_REG = 49;
  static constexpr Uint32 READ_UINT8_REG_TO_REG =
                          READ_UINT8_MEM_TO_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 READ_UINT16_MEM_TO_REG = 50;
  static constexpr Uint32 READ_UINT16_REG_TO_REG =
                          READ_UINT16_MEM_TO_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 READ_UINT32_MEM_TO_REG = 51;
  static constexpr Uint32 READ_UINT32_REG_TO_REG =
                          READ_UINT32_MEM_TO_REG + OVERFLOW_OPCODE;
  static constexpr Uint32 READ_INT64_MEM_TO_REG = 52;
  static constexpr Uint32 READ_INT64_REG_TO_REG =
                          READ_INT64_MEM_TO_REG + OVERFLOW_OPCODE;

  static constexpr Uint32 WRITE_UINT8_REG_TO_MEM = 53;
  static constexpr Uint32 WRITE_UINT8_REG_TO_REG =
                          WRITE_UINT8_REG_TO_MEM + OVERFLOW_OPCODE;
  static constexpr Uint32 WRITE_UINT16_REG_TO_MEM = 54;
  static constexpr Uint32 WRITE_UINT16_REG_TO_REG =
                          WRITE_UINT16_REG_TO_MEM + OVERFLOW_OPCODE;
  static constexpr Uint32 WRITE_UINT32_REG_TO_MEM = 55;
  static constexpr Uint32 WRITE_UINT32_REG_TO_REG =
                          WRITE_UINT32_REG_TO_MEM + OVERFLOW_OPCODE;
  static constexpr Uint32 WRITE_INT64_REG_TO_MEM = 56;
  static constexpr Uint32 WRITE_INT64_REG_TO_REG =
                          WRITE_INT64_REG_TO_MEM + OVERFLOW_OPCODE;

  static constexpr Uint32 WRITE_ATTR_FROM_MEM = 57;
  static constexpr Uint32 READ_INTERPRETER_INPUT =
                          WRITE_ATTR_FROM_MEM + OVERFLOW_OPCODE;
  static constexpr Uint32 APPEND_ATTR_FROM_MEM = 58;
  static constexpr Uint32 WRITE_PARTIAL_ATTR_FROM_MEM =
                          APPEND_ATTR_FROM_MEM + OVERFLOW_OPCODE;

  static constexpr Uint32 LOAD_CONST_MEM = 59;
  static constexpr Uint32 WRITE_INTERPRETER_OUTPUT =
                          LOAD_CONST_MEM + OVERFLOW_OPCODE;
  static constexpr Uint32 CONVERT_SIZE = 60;
  static constexpr Uint32 WRITE_SIZE_MEM =
                          CONVERT_SIZE + OVERFLOW_OPCODE;
  static constexpr Uint32 LOAD_OP_TYPE = 61;
  static constexpr Uint32 BZERO_MEM =
                          LOAD_OP_TYPE + OVERFLOW_OPCODE;
  /* WRITE_REG_TO_MEM_ANY — Phase I.18: 8-byte memcpy from register
   * slots 2-3 to heap memory regardless of source type.  Strict-typed
   * writers (WRITE_UINT8/16/32_REG_TO_MEM, WRITE_INT64_REG_TO_MEM)
   * reject non-matching source types; this opcode is the type-agnostic
   * escape hatch for producers that need to spill any non-NULL
   * register (signed Int64, Uint64, IEEE-754 double — the bit pattern
   * is already canonical 64-bit) to memory.  Rejects NULL only. */
  static constexpr Uint32 WRITE_REG_TO_MEM_ANY = 62;
  /* Overflow constant 62 free */
  static constexpr Uint32 SPECIAL_INSTR = 63;

  /**
   * Instructions using SPECIAL_INSTR
   */

  /**
   * Macros for creating code
   */
  static Uint32 Read(Uint32 AttrId, Uint32 RegDest);
  static Uint32 ReadFull(Uint32 AttrId, Uint32 RegMemOffset, Uint32 RegDest);
  static Uint32 ReadSubstr(Uint32 AttrId, bool LongPrefix);
  static Uint32 ReadSubstr_2(Uint32 Pos, Uint32 Len);
  static bool getReadSubstr_LongPrefix(Uint32 op);
  static Uint32 getReadSubstr_Pos(Uint32 op2);
  static Uint32 getReadSubstr_Len(Uint32 op2);
  static Uint32 ReadPartial(Uint32 AttrId,
                            Uint32 RegMemOffset,
                            Uint32 RegPos,
                            Uint32 RegSize,
                            Uint32 RegDest);
  static Uint32 Write(Uint32 AttrId, Uint32 RegSource);
  static Uint32 WriteFromMem(Uint32 attrId,
                             Uint32 RegMemOffset,
                             Uint32 RegSize);
  static Uint32 WritePartialFromMem(Uint32 attrId,
                                    Uint32 RegMemOffset,
                                    Uint32 RegSize,
                                    Uint32 RegStartPos);
  static Uint32 AppendFromMem(Uint32 attrId,
                              Uint32 RegMemOffset,
                              Uint32 RegSize);
  
  static Uint32 LoadNull(Uint32 Register);
  static Uint32 LoadConst16(Uint32 Register, Uint32 Value);
  static Uint32 LoadConst32(Uint32 Register); // Value in next word
  static Uint32 LoadConst64(Uint32 Register); // Value in next 2 words
  static Uint32 LoadDoubleConst(Uint32 Register); // IEEE-754 double in next 2 words
  static Uint32 LoadConstMem(Uint32 RegMemoryOffset,
                             Uint32 RegSize,
                             Uint16 ConstantSize); //Value in words after
  static Uint32 Bzero(Uint32 RegMemoryOffset, Uint32 RegSize);

  static Uint32 LoadOpType(Uint32 Register);

  static Uint32 Add(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Sub(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Lshift(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Rshift(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Mul(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Div(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 And(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Or(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Xor(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);

  static Uint32 Mod(Uint32 DstReg, Uint32 SrcReg1, Uint32 SrcReg2);
  static Uint32 Not(Uint32 DstReg, Uint32 SrcReg1);

  static Uint32 AddC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 SubC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 LshiftC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 RshiftC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 MulC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 DivC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 AndC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 OrC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 XorC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);
  static Uint32 ModC(Uint32 DstReg, Uint32 SrcReg1, Uint16 Constant);

  static Uint32 ConvertSize(Uint32 DstSizeReg, Uint32 RegOffset);
  static Uint32 WriteSizeMem(Uint32 DstSizeReg, Uint32 RegOffset);
  static Uint32 StrToInt64(Uint32 RegDestValue,
                           Uint32 RegOffset,
                           Uint32 RegSize);
  static Uint32 Int64ToStr(Uint32 RegDestSize,
                           Uint32 RegOffset,
                           Uint32 RegValue);
  static Uint32 BinarySearch64(Uint32 RegOrdinal,
                               Uint32 RegOffset,
                               Uint32 RegNumElems,
                               Uint32 RegResult,
                               Uint32 SearchType);
  static Uint32 BinarySearch32(Uint32 RegOrdinal,
                               Uint32 RegOffset,
                               Uint32 RegNumElems,
                               Uint32 RegResult,
                               Uint32 SearchType);
  static Uint32 BinarySearch16(Uint32 RegOrdinal,
                               Uint32 RegOffset,
                               Uint32 RegNumElems,
                               Uint32 RegResult,
                               Uint32 SearchType);
  static Uint32 BinarySearchOdd(Uint32 RegOrdinal,
                                Uint32 RegOffset,
                                Uint32 RegNumElems,
                                Uint32 RegResult,
                                Uint32 SearchType,
                                Uint32 NumberSize);
  static Uint32 SearchInterval64(Uint32 RegOrdinal,
                                 Uint32 RegOffset,
                                 Uint32 RegNumElems,
                                 Uint32 RegResult,
                                 Uint32 SearchType);
  static Uint32 SearchInterval32(Uint32 RegOrdinal,
                                 Uint32 RegOffset,
                                 Uint32 RegNumElems,
                                 Uint32 RegResult,
                                 Uint32 SearchType);
  static Uint32 SearchInterval16(Uint32 RegOrdinal,
                                 Uint32 RegOffset,
                                 Uint32 RegNumElems,
                                 Uint32 RegResult,
                                 Uint32 SearchType);
  static Uint32 SearchIntervalOdd(Uint32 RegOrdinal,
                                  Uint32 RegOffset,
                                  Uint32 RegNumElems,
                                  Uint32 RegResult,
                                  Uint32 SearchType,
                                  Uint32 NumberSize);
  static Uint32 StringSearch(Uint32 RegOffsetString,
                             Uint32 RegStringLen,
                             Uint32 RegOffsetSearch,
                             Uint32 RegSearchLen,
                             Uint32 RegResult);
  static Uint32 QSort(Uint32 RegOffset,
                      Uint32 RegNumElems,
                      Uint32 NumberSize);
  static Uint32 CompressNumArray(Uint32 RegOffset,
                                 Uint32 RegNumElems,
                                 Uint32 NumberSizeIn,
                                 Uint32 NumberSizeOut);

  static Uint32 ReadInterpreterInput(Uint32 RegValue, Uint32 InputIndex);
  static Uint32 WriteInterpreterOutput(Uint32 RegValue, Uint32 OutputIndex);
  static Uint32 ReadAggRegIntoReg(Uint32 AggReg, Uint32 RegDest);
  // Phase I.5 v5: emit READ_LINKED_COLUMN_TO_REG.  Position is the
  // linked-attr-buffer position (8-bit); NdbColumnType is the
  // NDB_TYPE_* code for the source column.  Range-checked to the
  // integer family (Tinyint .. Bigunsigned) by the kernel handler at
  // runtime; the encoder accepts any 8-bit type code so the same
  // helper can be reused if the type set widens later.
  static Uint32 ReadLinkedColumnIntoReg(Uint32 RegDest,
                                        Uint32 Position,
                                        Uint32 NdbColumnType);
  static Uint32 ReadUint8FromMemIntoRegConst(Uint32 DstReg, Uint16 Constant);
  static Uint32 ReadUint16FromMemIntoRegConst(Uint32 DstReg, Uint16 Constant);
  static Uint32 ReadUint32FromMemIntoRegConst(Uint32 DstReg, Uint16 Constant);
  static Uint32 ReadInt64FromMemIntoRegConst(Uint32 DstReg, Uint16 Constant);

  static Uint32 ReadUint8FromMemIntoRegReg(Uint32 DstReg, Uint32 RegOffset);
  static Uint32 ReadUint16FromMemIntoRegReg(Uint32 DstReg, Uint32 RegOffset);
  static Uint32 ReadUint32FromMemIntoRegReg(Uint32 DstReg, Uint32 RegOffset);
  static Uint32 ReadInt64FromMemIntoRegReg(Uint32 DstReg, Uint32 RegOffset);

  static Uint32 WriteUint8RegIntoMemConst(Uint32 SrcReg, Uint16 Constant);
  static Uint32 WriteUint16RegIntoMemConst(Uint32 SrcReg, Uint16 Constant);
  static Uint32 WriteUint32RegIntoMemConst(Uint32 SrcReg, Uint16 Constant);
  static Uint32 WriteInt64RegIntoMemConst(Uint32 SrcReg, Uint16 Constant);

  static Uint32 WriteUint8RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset);
  static Uint32 WriteUint16RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset);
  static Uint32 WriteUint32RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset);
  static Uint32 WriteInt64RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset);

  /* Phase I.18: type-agnostic 8-byte register-to-memory write
   * (immediate offset).  Source register may be any non-NULL type
   * (signed Int64, Uint64, IEEE-754 double); the in-register bit
   * pattern is copied verbatim. */
  static Uint32 WriteRegToMemAnyConst(Uint32 SrcReg, Uint16 Constant);

  static Uint32 BranchConstant(Uint32 Inst, Uint32 Reg1, Uint16 Constant);
  static Uint32 Branch(Uint32 Inst, Uint32 Reg1, Uint32 Reg2);
  static Uint32 ExitOK();
  static Uint32 ExitLastOK();

  static Uint32 StringToInt64(Uint32 RegDestValue,
                              Uint32 RegOffset,
                              Uint32 RegSize);
  static Uint32 Int64ToString(Uint32 RegDestSize,
                              Uint32 RegOffset,
                              Uint32 RegValue);

  /**
   * Branch OP_ARG (Attr1 <op> <value arg>)
   *
   * i = Instruction              -  6 Bits ( 0 - 5 ) max 63
   * n = NULL cmp semantic        -  2 bits ( 6 - 7 )
   * a = Attribute id             -  16 bits
   * l = Length of string (bytes) -  16 bits OP_ARG
   * p = parameter no             -  16 bits OP_PARAM
   * b = Branch offset (words)    -  16 bits
   * t = branch type              -  4 bits
   * d = Array length diff  // UNUSED
   * v = Varchar flag       // UNUSED
   *
   *           1111111111222222222233
   * 01234567890123456789012345678901
   * iiiiii   ddvttttbbbbbbbbbbbbbbbb
   * aaaaaaaaaaaaaaaallllllllllllllll
   * -string....                    -
   *
   *
   * Branch OP_PARAM (Attr1 <op> <ParamNo>)
   *
   * i = Instruction              -  6 Bits ( 0 - 5 ) max 63
   * n = NULL cmp semantic        -  2 bits ( 6 - 7 )
   * a = Attribute id             -  16 bits
   * p = parameter no             -  16 bits OP_PARAM
   * b = Branch offset (words)    -  16 bits
   * t = branch type              -  4 bits
   *
   *           1111111111222222222233
   * 01234567890123456789012345678901
   * iiiiii      ttttbbbbbbbbbbbbbbbb
   * aaaaaaaaaaaaaaaapppppppppppppppp
   *
   *
   * Branch OP_ATTR (Attr1 <op> Attr2)
   *
   * i = Instruction              -  6 Bits ( 0 - 5 ) max 63
   * n = NULL cmp semantic        -  2 bits ( 6 - 7 )
   * a = Attribute id1            -  16 bits
   * A = Attribute id2            -  16 bits
   * b = Branch offset (words)    -  16 bits
   * t = branch type              -  4 bits
   *
   *           1111111111222222222233
   * 01234567890123456789012345678901
   * iiiiii      ttttbbbbbbbbbbbbbbbb
   * aaaaaaaaaaaaaaaaAAAAAAAAAAAAAAAA
   */

  enum UnaryCondition { IS_NULL = 0, IS_NOT_NULL = 1 };

  enum BinaryCondition {
    EQ = 0,
    NE = 1,
    LT = 2,
    LE = 3,
    GT = 4,
    GE = 5,
    LIKE = 6,
    NOT_LIKE = 7,
    AND_EQ_MASK = 8,
    AND_NE_MASK = 9,
    AND_EQ_ZERO = 10,
    AND_NE_ZERO = 11
  };

  enum NullSemantics {
    NULL_CMP_EQUAL = 0x0,     // Old cmp mode; 'NULL == NULL' and 'NULL < x'
    IF_NULL_BREAK_OUT = 0x2,  // Jump to branch destination IF NULL
    IF_NULL_CONTINUE = 0x3    // Ignore IF NULL, continue with next OP
  };

  // Compare Attr with literal
  static Uint32 BranchCol(BinaryCondition cond, NullSemantics nulls);
  static Uint32 BranchCol_2(Uint32 AttrId);
  static Uint32 BranchCol_2(Uint32 AttrId, Uint32 Len);

  // Compare Attr with parameter
  static Uint32 BranchColParameter(BinaryCondition cond, NullSemantics nulls);
  static Uint32 BranchColParameter_2(Uint32 AttrId, Uint32 ParamNo);

  // Compare two Attr from same table
  static Uint32 BranchColAttrId(BinaryCondition cond, NullSemantics nulls);
  static Uint32 BranchColAttrId_2(Uint32 AttrId1, Uint32 AttrId2);

  // Compare memory (pre-loaded linked column) with literal.
  // Data is read from cheapMemory[0] instead of readAttributes().
  // Word 0: opcode | cond | null_semantics | (branch_offset << 16)
  // Word 1: (attrId << 16) | arg_byte_len
  // Word 2: tableId (for type/charset lookup in the correct table descriptor)
  // Word 3: schemaVersion (validated against the table)
  // Words 4..N: inline constant data
  static Uint32 BranchMem(BinaryCondition cond, NullSemantics nulls);
  static Uint32 BranchMem_2(Uint32 AttrId, Uint32 Len);

  // BRANCH_LINKED_OP_LINKED
  // Word 0: BranchLinkedLinked(cond, nulls) — same packing as BranchMem
  // Word 1: BranchLinkedLinked_2(posL, posR)
  // Word 2: (typeId << 16) | csNumber
  // Word 3: (columnSizeL << 16) | columnSizeR
  static Uint32 BranchLinkedLinked(BinaryCondition cond,
                                   NullSemantics nulls);
  static Uint32 BranchLinkedLinked_2(Uint32 PosL, Uint32 PosR);

  static Uint32 getNullSemantics(Uint32 op);
  static Uint32 getBinaryCondition(Uint32 op1);
  static Uint32 getBranchCol_AttrId(Uint32 op2);
  static Uint32 getBranchCol_AttrId2(Uint32 op2);
  static Uint32 getBranchCol_Len(Uint32 op2);
  static Uint32 getBranchCol_ParamNo(Uint32 op2);

  /**
   * Macros for decoding code
   */
  static Uint32 getOpCode(Uint32 op);
  static Uint32 getReg1(Uint32 op);
  static Uint32 getReg2(Uint32 op);
  static Uint32 getReg3(Uint32 op);
  static Uint32 getReg4(Uint32 op);
  static Uint32 getReg5(Uint32 op);
  static Uint32 enum5(Uint32 op);
  static Uint32 enum6(Uint32 op);
  static Uint32 getLabel(Uint32 op);

  /**
   * Instruction pre-processing required.
   */
  enum InstructionPreProcessing {
    NONE,
    LABEL_ADDRESS_REPLACEMENT,
    SUB_ADDRESS_REPLACEMENT
  };

  /* This method is used to determine what sort of
   * instruction processing is required, and the address
   * of the next instruction in the stream
   */
  static Uint32 *getInstructionPreProcessingInfo(
      Uint32 *op, InstructionPreProcessing &processing);
};

inline Uint32 Interpreter::Read(Uint32 AttrId, Uint32 Register) {
  return (AttrId << 16) + (Register << 6) + READ_ATTR_INTO_REG;
}

inline Uint32
Interpreter::ReadFull(Uint32 AttrId,
                      Uint32 RegMemOffset,
                      Uint32 RegDest) {
  return (AttrId << 16) +
         (RegMemOffset << 6) +
         (RegDest << 12) +
         READ_ATTR_TO_MEM;
}

/* Bit 15 makes READ_ATTR_TO_MEM the opcode READ_ATTR_SUBSTR_TO_MEM */
inline Uint32 Interpreter::ReadSubstr(Uint32 AttrId, bool LongPrefix) {
  return (AttrId << 16) + (1 << 15) + ((LongPrefix ? 1 : 0) << 6) +
         READ_ATTR_TO_MEM;
}

inline Uint32 Interpreter::ReadSubstr_2(Uint32 Pos, Uint32 Len) {
  return (Pos << 16) + Len;
}

inline bool Interpreter::getReadSubstr_LongPrefix(Uint32 op) {
  return ((op >> 6) & 1) != 0;
}

inline Uint32 Interpreter::getReadSubstr_Pos(Uint32 op2) {
  return (op2 >> 16) & 0xFFFF;
}

inline Uint32 Interpreter::getReadSubstr_Len(Uint32 op2) {
  return op2 & 0xFFFF;
}

inline Uint32
Interpreter::ReadPartial(Uint32 AttrId,
                         Uint32 RegMemOffset,
                         Uint32 RegPos,
                         Uint32 RegSize,
                         Uint32 RegDest) {
  return (AttrId << 19) +
         (RegMemOffset << 6) +
         (RegPos << 9) +
         (RegSize << 16) +
         (RegDest << 12) + READ_PARTIAL_ATTR_TO_MEM;
}

inline Uint32
Interpreter::Write(Uint32 AttrId, Uint32 Register) {
  return (AttrId << 16) + (Register << 6) + WRITE_ATTR_FROM_REG;
}

inline Uint32
Interpreter::WriteFromMem(Uint32 AttrId,
                          Uint32 RegMemoryOffset,
                          Uint32 RegSize) {
  return (AttrId << 16) +
         (RegMemoryOffset << 6) +
         (RegSize << 9) +
         WRITE_ATTR_FROM_MEM;
}

inline Uint32
Interpreter::AppendFromMem(Uint32 AttrId,
                           Uint32 RegMemoryOffset,
                           Uint32 RegSize) {
  return (AttrId << 16) +
         (RegMemoryOffset << 6) +
         (RegSize << 9) +
         APPEND_ATTR_FROM_MEM;
}

inline Uint32
Interpreter::WritePartialFromMem(Uint32 AttrId,
                                 Uint32 RegMemoryOffset,
                                 Uint32 RegSize,
                                 Uint32 RegStartPos) {
  return (AttrId << 16) +
         (RegMemoryOffset << 6) +
         (RegSize << 9) +
         (RegStartPos << 12) +
         APPEND_ATTR_FROM_MEM +
         (1 << 15);
}


inline Uint32 Interpreter::LoadNull(Uint32 Register) {
  return (Register << 6) + LOAD_CONST_NULL;
}

inline Uint32 Interpreter::LoadConst16(Uint32 Register, Uint32 Value) {
  return (Value << 16) + (Register << 6) + LOAD_CONST16;
}

inline Uint32 Interpreter::LoadConst32(Uint32 Register) {
  return (Register << 6) + LOAD_CONST32;
}

inline Uint32 Interpreter::LoadConst64(Uint32 Register) {
  return (Register << 6) + LOAD_CONST64;
}

inline Uint32 Interpreter::LoadDoubleConst(Uint32 Register) {
  return (Register << 6) + LOAD_DOUBLE_CONST;
}

inline Uint32
Interpreter::LoadConstMem(Uint32 RegisterOffset,
                          Uint32 RegSize,
                          Uint16 ConstantSize) {
  return (RegisterOffset << 6) +
         (RegSize << 9) +
         (ConstantSize << 16) +
         LOAD_CONST_MEM;
}

inline Uint32 Interpreter::Bzero(Uint32 RegMemoryOffset, Uint32 RegSize) {
  return (RegMemoryOffset << 6) + (RegSize << 9) +
          LOAD_OP_TYPE + (1 << 15);
}

inline Uint32 Interpreter::LoadOpType(Uint32 Register) {
  return (Register << 6) + LOAD_OP_TYPE;
}

inline Uint32 Interpreter::Add(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 16) + ADD_REG_REG;
}

inline Uint32 Interpreter::Sub(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 16) + SUB_REG_REG;
}

inline Uint32
Interpreter::Lshift(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + LSHIFT_REG_REG;
}

inline Uint32
Interpreter::Rshift(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + RSHIFT_REG_REG;
}

inline Uint32
Interpreter::Mul(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + MUL_REG_REG;
}

inline Uint32
Interpreter::Div(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + DIV_REG_REG;
}

inline Uint32
Interpreter::And(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + AND_REG_REG;
}

inline Uint32
Interpreter::Or(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + OR_REG_REG;
}

inline Uint32
Interpreter::Xor(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + XOR_REG_REG;
}

inline Uint32
Interpreter::Mod(Uint32 Dcoleg, Uint32 SrcReg1, Uint32 SrcReg2) {
  return (SrcReg1 << 6) + (SrcReg2 << 9) + (Dcoleg << 12) + MOD_REG_REG;
}

inline Uint32
Interpreter::Not(Uint32 Dcoleg, Uint32 SrcReg1) {
  return (SrcReg1 << 6) + (Dcoleg << 12) + NOT_REG_REG;
}

inline Uint32
Interpreter::AddC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* ADD_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         ADD_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::SubC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* SUB_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         SUB_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::LshiftC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* LSHIFT_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         LSHIFT_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::RshiftC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* RSHIFT_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         RSHIFT_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::MulC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* MUL_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         MUL_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::DivC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* DIV_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         DIV_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::AndC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* AND_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         AND_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::OrC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* OR_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         OR_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::XorC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* XOR_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         XOR_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::ModC(Uint32 Dcoleg, Uint32 SrcReg1, Uint16 Constant) {
  /* MOD_REG_CONST */
  return (SrcReg1 << 6) +
         (Dcoleg << 12) +
         (Constant << 16) +
         MOD_REG_REG +
         (1 << 15);
}

inline Uint32
Interpreter::ConvertSize(Uint32 DstSizeReg, Uint32 RegOffset) {
  return (RegOffset << 6) + (DstSizeReg << 9) + CONVERT_SIZE;
}

inline Uint32
Interpreter::WriteSizeMem(Uint32 DstSizeReg, Uint32 RegOffset) {
  /* WRITE_SIZE_MEM */
  return (RegOffset << 6) +
         (DstSizeReg << 9) +
         CONVERT_SIZE +
         (1 << 15);
}

inline Uint32
Interpreter::StrToInt64(Uint32 RegDestValue,
                        Uint32 RegOffset,
                        Uint32 RegSize) {
  return (RegOffset << 6) +
         (RegSize << 9) +
         (RegDestValue << 12) +
         STR_TO_INT64;
}

inline Uint32
Interpreter::Int64ToStr(Uint32 RegDestSize,
                        Uint32 RegOffset,
                        Uint32 RegValue) {
  /* INT64_TO_STR */
  return (RegOffset << 6) +
         (RegValue << 9) +
         (RegDestSize << 12) +
         STR_TO_INT64 +
         (1 << 15);
}

inline Uint32
Interpreter::BinarySearch64(Uint32 RegOrdinal,
                            Uint32 RegOffset,
                            Uint32 RegNumElems,
                            Uint32 RegResult,
                            Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         READ_ATTR_INTO_REG +
         (1 << 15);
}

inline Uint32
Interpreter::BinarySearch32(Uint32 RegOrdinal,
                            Uint32 RegOffset,
                            Uint32 RegNumElems,
                            Uint32 RegResult,
                            Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         WRITE_ATTR_FROM_REG +
         (1 << 15);
}

inline Uint32
Interpreter::BinarySearch16(Uint32 RegOrdinal,
                            Uint32 RegOffset,
                            Uint32 RegNumElems,
                            Uint32 RegResult,
                            Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         LOAD_CONST_NULL +
         (1 << 15);
}

inline Uint32
Interpreter::BinarySearchOdd(Uint32 RegOrdinal,
                             Uint32 RegOffset,
                             Uint32 RegNumElems,
                             Uint32 RegResult,
                             Uint32 SearchType,
                             Uint32 NumberSize) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         (NumberSize << 23) +
         LOAD_CONST16 +
         (1 << 15);
}

inline Uint32
Interpreter::SearchInterval64(Uint32 RegOrdinal,
                              Uint32 RegOffset,
                              Uint32 RegNumElems,
                              Uint32 RegResult,
                              Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         LOAD_CONST32 +
         (1 << 15);
}

inline Uint32
Interpreter::SearchInterval32(Uint32 RegOrdinal,
                              Uint32 RegOffset,
                              Uint32 RegNumElems,
                              Uint32 RegResult,
                              Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         LOAD_CONST64 +
         (1 << 15);
}

inline Uint32
Interpreter::SearchInterval16(Uint32 RegOrdinal,
                              Uint32 RegOffset,
                              Uint32 RegNumElems,
                              Uint32 RegResult,
                              Uint32 SearchType) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         BRANCH +
         (1 << 15);
}

inline Uint32
Interpreter::SearchIntervalOdd(Uint32 RegOrdinal,
                               Uint32 RegOffset,
                               Uint32 RegNumElems,
                               Uint32 RegResult,
                               Uint32 SearchType,
                               Uint32 NumberSize) {
  return (RegOrdinal << 6) +
         (RegOffset << 9) +
         (RegNumElems << 12) +
         (RegResult << 16) +
         (SearchType << 19) +
         (NumberSize << 23) +
         BRANCH_REG_EQ_NULL +
         (1 << 15);
}

inline Uint32
Interpreter::StringSearch(Uint32 RegOffsetString,
                          Uint32 RegStringLen,
                          Uint32 RegOffsetSearch,
                          Uint32 RegSearchLen,
                          Uint32 RegResult) {
  return (RegOffsetString << 6) +
         (RegStringLen << 9) +
         (RegOffsetSearch << 12) +
         (RegSearchLen << 16) +
         (RegResult << 19) +
         BRANCH_REG_NE_NULL +
         (1 << 15);
}

inline Uint32
Interpreter::QSort(Uint32 RegOffset,
                   Uint32 RegNumElems,
                   Uint32 NumberSize) {
  return (RegOffset << 6) +
         (RegNumElems << 9) +
         (NumberSize << 19) +
         EXIT_OK +
         (1 << 15);
}

inline Uint32
Interpreter::CompressNumArray(Uint32 RegOffset,
                              Uint32 RegNumElems,
                              Uint32 NumberSizeIn,
                              Uint32 NumberSizeOut) {
  return (RegOffset << 6) +
         (RegNumElems << 9) +
         (NumberSizeIn << 19) +
         (NumberSizeOut << 23) +
         EXIT_REFUSE +
         (1 << 15);
}

inline Uint32
Interpreter::ReadInterpreterInput(Uint32 RegValue,
                                  Uint32 InputIndex) {
  /* READ_INTERPRETER_INPUT */
  return (RegValue << 6) +
         (InputIndex << 16) +
         WRITE_ATTR_FROM_MEM +
         (1 << 15);
}

inline Uint32
Interpreter::WriteInterpreterOutput(Uint32 RegValue,
                                    Uint32 OutputIndex) {
  /* WRITE_INTERPRETER_OUTPUT */
  return (RegValue << 6) +
         (OutputIndex << 16) +
         LOAD_CONST_MEM +
         (1 << 15);
}

inline Uint32
Interpreter::ReadAggRegIntoReg(Uint32 AggReg, Uint32 RegDest) {
  return (AggReg << 16) + (RegDest << 6) + READ_AGG_REG_TO_REG;
}

inline Uint32
Interpreter::ReadLinkedColumnIntoReg(Uint32 RegDest,
                                     Uint32 Position,
                                     Uint32 NdbColumnType) {
  return ((NdbColumnType & 0xFF) << 24)
       | ((Position & 0xFF) << 16)
       | (RegDest << 6)
       | READ_LINKED_COLUMN_TO_REG;
}

inline Uint32
Interpreter::ReadUint8FromMemIntoRegConst(Uint32 Dcoleg, Uint16 Constant) {
  return (Dcoleg << 6) + (Constant << 16) + READ_UINT8_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadUint16FromMemIntoRegConst(Uint32 Dcoleg, Uint16 Constant) {
  return (Dcoleg << 6) + (Constant << 16) + READ_UINT16_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadUint32FromMemIntoRegConst(Uint32 Dcoleg, Uint16 Constant) {
  return (Dcoleg << 6) + (Constant << 16) + READ_UINT32_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadInt64FromMemIntoRegConst(Uint32 Dcoleg, Uint16 Constant) {
  return (Dcoleg << 6) + (Constant << 16) + READ_INT64_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadUint8FromMemIntoRegReg(Uint32 Dcoleg, Uint32 RegOffset) {
  /* READ_UINT8_REG_TO_REG */
  return (Dcoleg << 9) +
         (RegOffset << 6) +
         (1 << 15) +
         READ_UINT8_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadUint16FromMemIntoRegReg(Uint32 Dcoleg, Uint32 RegOffset) {
  /* READ_UINT16_REG_TO_REG */
  return (Dcoleg << 9) +
         (RegOffset << 6) +
         (1 << 15) +
         READ_UINT16_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadUint32FromMemIntoRegReg(Uint32 Dcoleg, Uint32 RegOffset) {
  /* READ_UINT32_REG_TO_REG */
  return (Dcoleg << 9) +
         (RegOffset << 6) +
         (1 << 15) +
         READ_UINT32_MEM_TO_REG;
}

inline Uint32
Interpreter::ReadInt64FromMemIntoRegReg(Uint32 Dcoleg, Uint32 RegOffset) {
  /* READ_INT64_REG_TO_REG */
  return (Dcoleg << 9) +
         (RegOffset << 6) +
         (1 << 15) +
         READ_INT64_MEM_TO_REG;
}

inline Uint32
Interpreter::WriteUint8RegIntoMemConst(Uint32 SrcReg, Uint16 Constant) {
  return (SrcReg << 6) + (Constant << 16) + WRITE_UINT8_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteUint16RegIntoMemConst(Uint32 SrcReg, Uint16 Constant) {
  return (SrcReg << 6) + (Constant << 16) + WRITE_UINT16_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteUint32RegIntoMemConst(Uint32 SrcReg, Uint16 Constant) {
  return (SrcReg << 6) + (Constant << 16) + WRITE_UINT32_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteInt64RegIntoMemConst(Uint32 SrcReg, Uint16 Constant) {
  return (SrcReg << 6) + (Constant << 16) + WRITE_INT64_REG_TO_MEM;
}


inline Uint32
Interpreter::WriteUint8RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset) {
  /* WRITE_UINT8_REG_TO_REG */
  return (SrcReg << 6) +
         (RegOffset << 9) +
         (1 << 15) +
         WRITE_UINT8_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteUint16RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset) {
  /* WRITE_UINT16_REG_TO_REG */
  return (SrcReg << 6) +
         (RegOffset << 9) +
         (1 << 15) +
         WRITE_UINT16_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteUint32RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset) {
  /* WRITE_UINT32_REG_TO_REG */
  return (SrcReg << 6) +
         (RegOffset << 9) +
         (1 << 15) +
         WRITE_UINT32_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteInt64RegIntoMemReg(Uint32 SrcReg, Uint32 RegOffset) {
  /* WRITE_INT64_REG_TO_REG */
  return (SrcReg << 6) +
         (RegOffset << 9) +
         (1 << 15) +
         WRITE_INT64_REG_TO_MEM;
}

inline Uint32
Interpreter::WriteRegToMemAnyConst(Uint32 SrcReg, Uint16 Constant) {
  return (SrcReg << 6) + (Constant << 16) + WRITE_REG_TO_MEM_ANY;
}


inline Uint32
Interpreter::Branch(Uint32 Inst, Uint32 Reg1, Uint32 Reg2) {
  return (Reg1 << 9) + (Reg2 << 6) + Inst;
}

inline Uint32
Interpreter::BranchConstant(Uint32 Inst, Uint32 Reg1, Uint16 Constant) {
  /**
   * BRANCH_EQ_REG_CONST
   * BRANCH_NE_REG_CONST
   * BRANCH_LT_REG_CONST
   * BRANCH_LE_REG_CONST
   * BRANCH_GT_REG_CONST
   * BRANCH_GE_REG_CONST
   */
  return (Reg1 << 6) +
         (Constant << 9) +
         (1 << 15) +
         Inst;
}

inline Uint32
Interpreter::BranchColAttrId(BinaryCondition cond, NullSemantics nulls) {
  return
    BRANCH_ATTR_OP_ATTR +     // Compare two ATTRs
    (nulls << 6) + (cond << 12);
}

inline Uint32 Interpreter::BranchColAttrId_2(Uint32 AttrId1, Uint32 AttrId2) {
  return (AttrId1 << 16) + AttrId2;
}

inline Uint32 Interpreter::BranchCol(BinaryCondition cond,
                                     NullSemantics nulls) {
  return BRANCH_ATTR_OP_ARG + (nulls << 6) + (cond << 12);
}

inline Uint32 Interpreter::BranchColParameter(BinaryCondition cond,
                                              NullSemantics nulls) {
  return BRANCH_ATTR_OP_PARAM + (nulls << 6) + (cond << 12);
}

inline Uint32 Interpreter::BranchColParameter_2(Uint32 AttrId, Uint32 ParamNo) {
  return (AttrId << 16) + ParamNo;
}

inline Uint32 Interpreter::BranchCol_2(Uint32 AttrId, Uint32 Len) {
  return (AttrId << 16) + Len;
}

inline Uint32 Interpreter::BranchCol_2(Uint32 AttrId) { return (AttrId << 16); }

inline Uint32 Interpreter::BranchMem(BinaryCondition cond,
                                     NullSemantics nulls) {
  return BRANCH_MEM_OP_ARG + (nulls << 6) + (cond << 12);
}

inline Uint32 Interpreter::BranchMem_2(Uint32 AttrId, Uint32 Len) {
  return (AttrId << 16) + Len;
}

inline Uint32 Interpreter::BranchLinkedLinked(BinaryCondition cond,
                                              NullSemantics nulls) {
  return BRANCH_LINKED_OP_LINKED + (nulls << 6) + (cond << 12);
}

inline Uint32 Interpreter::BranchLinkedLinked_2(Uint32 PosL, Uint32 PosR) {
  return (PosL << 16) + PosR;
}

inline Uint32 Interpreter::getNullSemantics(Uint32 op) {
  return ((op >> 6) & 0x3);
}

inline Uint32 Interpreter::getBinaryCondition(Uint32 op) {
  return (op >> 12) & 0xf;
}

inline Uint32 Interpreter::getBranchCol_AttrId(Uint32 op) {
  return (op >> 16) & 0xFFFF;
}

inline Uint32 Interpreter::getBranchCol_AttrId2(Uint32 op) {
  return op & 0xFFFF;
}

inline Uint32 Interpreter::getBranchCol_Len(Uint32 op) { return op & 0xFFFF; }

inline Uint32 Interpreter::getBranchCol_ParamNo(Uint32 op) {
  return op & 0xFFFF;
}

inline Uint32 Interpreter::ExitOK() { return EXIT_OK; }

inline Uint32 Interpreter::ExitLastOK() { return EXIT_OK_LAST; }

/* Opcode is bit 0-5 and bit 15, giving a range of 0-127 */
inline Uint32 Interpreter::getOpCode(Uint32 op) {
  return (op & 0x3f) + (((op >> 15) & 1) << 6);
}

inline Uint32 Interpreter::getReg1(Uint32 op) { return (op >> 6) & 0x7; }

inline Uint32 Interpreter::getReg2(Uint32 op) { return (op >> 9) & 0x7; }

inline Uint32 Interpreter::getReg3(Uint32 op) { return (op >> 12) & 0x7; }

inline Uint32 Interpreter::getReg4(Uint32 op) { return (op >> 16) & 0x7; }

inline Uint32 Interpreter::getReg5(Uint32 op) { return (op >> 19) & 0x7; }

inline Uint32 Interpreter::enum5(Uint32 op) { return (op >> 19) & 0xF; }

inline Uint32 Interpreter::enum6(Uint32 op) { return (op >> 23) & 0xF; }

inline Uint32 Interpreter::getLabel(Uint32 op) { return (op >> 16) & 0xffff; }

inline Uint32 *Interpreter::getInstructionPreProcessingInfo(
    Uint32 *op, InstructionPreProcessing &processing) {
  /* Given an instruction, get a pointer to the
   * next instruction in the stream.
   * Returns NULL on error.
   */
  processing= NONE;
  Uint32 opCode= getOpCode(*op);

  switch( opCode )
  {
    case READ_ATTR_INTO_REG:
    case WRITE_ATTR_FROM_REG:
    case WRITE_ATTR_FROM_MEM:
    case APPEND_ATTR_FROM_MEM:
    case WRITE_PARTIAL_ATTR_FROM_MEM:
      return op + 1;

    case BZERO_MEM:
    case LOAD_CONST_NULL:
    case LOAD_CONST16:
    case LOAD_OP_TYPE:
    case WRITE_INTERPRETER_OUTPUT:
    case READ_INTERPRETER_INPUT:
      return op + 1;
    case LOAD_CONST32:
      return op + 2;
    case LOAD_CONST64:
    case LOAD_DOUBLE_CONST:
      return op + 3;
    case LOAD_CONST_MEM:
    {
      Uint32 instruction = *op;
      Uint32 byte_length = instruction >> 16;
      Uint32 word_length = (byte_length + 3) / 4;
      return op + 1 + word_length;
    }

    case ADD_REG_REG:
    case ADD_REG_CONST:
    case SUB_REG_REG:
    case SUB_REG_CONST:
    case LSHIFT_REG_REG:
    case LSHIFT_REG_CONST:
    case RSHIFT_REG_CONST:
    case RSHIFT_REG_REG:
    case MUL_REG_REG:
    case MUL_REG_CONST:
    case DIV_REG_REG:
    case DIV_REG_CONST:
    case AND_REG_REG:
    case AND_REG_CONST:
    case OR_REG_REG:
    case OR_REG_CONST:
    case XOR_REG_REG:
    case XOR_REG_CONST:
    case MOD_REG_REG:
    case MOD_REG_CONST:
    case NOT_REG_REG:

    case READ_PARTIAL_ATTR_TO_MEM:
    case READ_ATTR_TO_MEM:
    case READ_LINKED_TO_MEM:
    case READ_AGG_REG_TO_REG:
    case READ_LINKED_COLUMN_TO_REG:

    case BINARY_SEARCH_64:
    case BINARY_SEARCH_32:
    case BINARY_SEARCH_16:
    case BINARY_SEARCH_ODD:
    case SEARCH_INTERVAL_64:
    case SEARCH_INTERVAL_32:
    case SEARCH_INTERVAL_16:
    case SEARCH_INTERVAL_ODD:
    case STRING_SEARCH:
    case QSORT:
    case COMPRESS_NUM_ARRAY:

    case CONVERT_SIZE:
    case WRITE_SIZE_MEM:
    case READ_UINT8_MEM_TO_REG:
    case READ_UINT16_MEM_TO_REG:
    case READ_UINT32_MEM_TO_REG:
    case READ_INT64_MEM_TO_REG:

    case WRITE_UINT8_REG_TO_MEM:
    case WRITE_UINT16_REG_TO_MEM:
    case WRITE_UINT32_REG_TO_MEM:
    case WRITE_INT64_REG_TO_MEM:
    case WRITE_REG_TO_MEM_ANY:

    case READ_UINT8_REG_TO_REG:
    case READ_UINT16_REG_TO_REG:
    case READ_UINT32_REG_TO_REG:
    case READ_INT64_REG_TO_REG:
    case WRITE_UINT8_REG_TO_REG:
    case WRITE_UINT16_REG_TO_REG:
    case WRITE_UINT32_REG_TO_REG:
    case WRITE_INT64_REG_TO_REG:
      return op + 1;
    case BRANCH:
    case BRANCH_REG_EQ_NULL:
    case BRANCH_REG_NE_NULL:

    case BRANCH_EQ_REG_REG:
    case BRANCH_NE_REG_REG:
    case BRANCH_LT_REG_REG:
    case BRANCH_LE_REG_REG:
    case BRANCH_GT_REG_REG:
    case BRANCH_GE_REG_REG:

    case BRANCH_EQ_REG_CONST:
    case BRANCH_NE_REG_CONST:
    case BRANCH_LT_REG_CONST:
    case BRANCH_LE_REG_CONST:
    case BRANCH_GT_REG_CONST:
    case BRANCH_GE_REG_CONST:
      processing= LABEL_ADDRESS_REPLACEMENT;
      return op + 1;
    case BRANCH_ATTR_OP_ARG:
    case (BRANCH_ATTR_OP_ARG + OVERFLOW_OPCODE):
    {
      /* We need to take the length from the second word of the
       * branch instruction so we can skip over the inline const
       * comparison data.
       */
      processing = LABEL_ADDRESS_REPLACEMENT;
      Uint32 byteLength = getBranchCol_Len(*(op + 1));
      Uint32 wordLength = (byteLength + 3) >> 2;
      return op + 2 + wordLength;
    }
    case BRANCH_MEM_OP_ARG:
    {
      /* Same as BRANCH_ATTR_OP_ARG but with 2 extra words for
       * tableId and schemaVersion before the inline constant data.
       */
      processing = LABEL_ADDRESS_REPLACEMENT;
      Uint32 byteLength = getBranchCol_Len(*(op + 1));
      Uint32 wordLength = (byteLength + 3) >> 2;
      return op + 4 + wordLength;  // +4: opcode, attrId/len, tableId, schemaVer
    }
    case BRANCH_MEM_OP_ARG_INLINE_TYPE:
    {
      /* Like BRANCH_MEM_OP_ARG but the tableId+schemaVer indirection
       * is replaced by a single word packing columnSizeBytes (high
       * 16) and csNumber (low 16) — see opcode declaration.
       */
      processing = LABEL_ADDRESS_REPLACEMENT;
      Uint32 byteLength = getBranchCol_Len(*(op + 1));
      Uint32 wordLength = (byteLength + 3) >> 2;
      return op + 3 + wordLength;  // +3: opcode, typeId/len, packed-meta
    }
    case BRANCH_ATTR_OP_PARAM:
    case BRANCH_ATTR_OP_ATTR:
    case (BRANCH_ATTR_OP_PARAM + OVERFLOW_OPCODE):
    case (BRANCH_ATTR_OP_ATTR + OVERFLOW_OPCODE):
    {
      /* Second word of the branch instruction refer either paramNo
       * or attrId to be compared -> fixed length.
       */
      processing = LABEL_ADDRESS_REPLACEMENT;
      return op + 2;
    }
    case BRANCH_ATTR_EQ_NULL:
    case BRANCH_ATTR_NE_NULL:
      processing = LABEL_ADDRESS_REPLACEMENT;
      return op + 2;
    case READ_ATTR_SUBSTR_TO_MEM:
      /* The instruction word and the position and length word */
      return op + 2;
    case BRANCH_LINKED_EQ_NULL:
    case BRANCH_LINKED_NE_NULL:
      /* Single-word branch — no operand.  Position implicit from
       * the immediately-preceding READ_LINKED_TO_MEM.
       */
      processing = LABEL_ADDRESS_REPLACEMENT;
      return op + 1;
    case BRANCH_LINKED_OP_LINKED:
      /* Fixed 4 words: header, positions, typeId|csNumber, sizes. */
      processing = LABEL_ADDRESS_REPLACEMENT;
      return op + 4;
    case EXIT_OK:
    case EXIT_OK_LAST:
    case EXIT_REFUSE:
      return op + 1;
    case STR_TO_INT64:
    case INT64_TO_STR:
      return op + 1;
    case CALL:
      processing = SUB_ADDRESS_REPLACEMENT;
      return op + 1;
    case RETURN:
      return op + 1;
    case SPECIAL_INSTR:
    {
      /* Prepared for future extensions of interpreter instructions */
      return op + 1;
    }
    default:
    {
      return nullptr;
    }
  }
}

#undef JAM_FILE_ID

#endif
