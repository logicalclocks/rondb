/*
 * Copyright (C) 2023, 2026 Hopsworks AB
 *
 * This program is free software; you can redistribute it and/or
 * modify it under the terms of the GNU General Public License
 * as published by the Free Software Foundation; either version 2
 * of the License, or (at your option) any later version.
 *
 * This program is distributed in the hope that it will be useful,
 * but WITHOUT ANY WARRANTY; without even the implied warranty of
 * MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE.  See the
 * GNU General Public License for more details.
 *
 * You should have received a copy of the GNU General Public License
 * along with this program; if not, write to the Free Software
 * Foundation, Inc., 51 Franklin Street, Fifth Floor, Boston, MA  02110-1301,
 * USA.
 */

#include "pkr_response.hpp"
#include "src/buffer_chain.hpp"
#include "src/mystring.hpp"
#include "src/rdrs_const.h"
#include "my_compiler.h"

#include <mysql.h>
#include <mysql/strings/dtoa.h>
#include <sql_string.h>
#include <decimal_utils.hpp>
#include <my_time.h>
#include <charconv>
#include <cmath>
#include <cstdio>
#include <iostream>
#include <cassert>
#include <memory>
#include <new>
#include <ndb_limits.h>
#include "buffer_sizes.hpp"

PKRResponse::PKRResponse(const RS_Buffer &home, RS_BufferChain *chain,
                         Uint32 op_index)
    : m_home(home), m_chain(chain), m_op_index(op_index) {
  this->writeHeader = PK_RESP_HEADER_END;
  this->WriteHeaderField(PK_RESP_OP_TYPE_IDX, RDRS_PK_RESP_ID);
  this->WriteHeaderField(PK_RESP_CAPACITY_IDX, m_home.size);
}

RS_Status PKRResponse::Overflow(const char *what, Uint64 required) {
  m_overflow = true;
  return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_RESPONSE_BUFFER_OVERFLOW)) + " " +
      what + ". Buffer Remaining Capacity: " +
      std::to_string(GetRemainingCapacity()) +
      " Required: " + std::to_string(required));
}

RS_Status PKRResponse::WriteHeaderField(Uint32 index, Uint32 value) {
  Uint32 *b = reinterpret_cast<Uint32 *>(m_home.buffer);
  b[index] = value;
  return RS_OK;
}

RS_Status PKRResponse::SetStatus(Uint32 value, const char *message) {
  this->WriteHeaderField(PK_RESP_OP_STATUS_IDX, value);
  Uint32 addr = this->writeHeader;
  RS_Status status = this->Append_cstring(message, strlen(message));
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  this->WriteHeaderField(PK_RESP_OP_MESSAGE_IDX, addr);
  return RS_OK;
}

RS_Status PKRResponse::Close(Uint32 &response_length) {
  /* The length field counts home view bytes only; spilled bytes are
   * accounted by their column entries. The reader's sanity check
   * (capacity >= length) therefore holds unchanged. */
  this->WriteHeaderField(PK_RESP_LENGTH_IDX, writeHeader);
  response_length = writeHeader;
  if (m_chain != nullptr) {
    m_chain->finish_op(m_op_index, writeHeader, m_spilled, m_tail_off);
  }
  return RS_OK;
}

RS_Status PKRResponse::SetOperationID(const char *opID) {
  if (opID == nullptr) {
    this->WriteHeaderField(PK_RESP_OP_ID_IDX, 0);
    return RS_OK;
  }
  Uint32 addr = this->writeHeader;
  RS_Status status = this->Append_cstring(opID, strlen(opID));
  if (unlikely(status.http_code != SUCCESS)) {
    return status;
  }
  this->WriteHeaderField(PK_RESP_OP_ID_IDX, addr);
  return RS_OK;
}

RS_Status PKRResponse::Append_cstring(const char *str, Uint32 len) {
  Uint32 strl = len + 1;  // for null terminator
  if (unlikely(strl > GetRemainingCapacity())) {
    return Overflow("string", strl);
  }
  memcpy(m_home.buffer + writeHeader, str, len);
  m_home.buffer[writeHeader + len] = '\0';
  writeHeader += strl;
  return RS_OK;
}

RS_Status PKRResponse::SetNoOfColumns(Uint32 cols) {
  // 4 bytes alignment
  if (this->writeHeader % ADDRESS_SIZE != 0) {
    this->writeHeader += ADDRESS_SIZE - this->writeHeader % ADDRESS_SIZE;
  }
  // per column: value length, value address, isNULL, data type; plus the
  // column count in front
  Uint32 spaceNeeded4Pointers = 1 * ADDRESS_SIZE + (cols * ADDRESS_SIZE * 4);
  if (unlikely(spaceNeeded4Pointers > GetRemainingCapacity())) {
    return Overflow("column table", spaceNeeded4Pointers);
  }
  Uint32 colAddr = (this->writeHeader);
  WriteHeaderField(PK_RESP_COLS_IDX, colAddr);
  /* Zeroed so an entry no value was written for reads as a zero-length
   * value, never as garbage. */
  memset(m_home.buffer + colAddr, 0, spaceNeeded4Pointers);
  Uint32 *b = reinterpret_cast<Uint32 *>(m_home.buffer + colAddr);
  b[0] = cols;
  this->writeHeader = (this->writeHeader + spaceNeeded4Pointers);
  this->colsToWrite = cols;
  return RS_OK;
}

RS_Status PKRResponse::SetColumnDataNull() {
  return SetColumnDataInt(nullptr, RDRS_UNKNOWN_DATATYPE, 0);
}

RS_Status PKRResponse::SetColumnData(const char *value, Uint32 type,
                                     Uint32 len) {
  return this->SetColumnDataInt(value, type, len);
}

Uint32 *PKRResponse::ColumnEntry(Uint32 slot) {
  Uint32 *b = reinterpret_cast<Uint32 *>(m_home.buffer);
  Uint32 start = b[PK_RESP_COLS_IDX];
  start += ADDRESS_SIZE;  // skip the count
  return b + (start + (slot * 4 * ADDRESS_SIZE)) / ADDRESS_SIZE;
}

void PKRResponse::SetBlobLen(Uint32 slot, Uint32 len) {
  ColumnEntry(slot)[0] = len;
}

RS_Status PKRResponse::SetColumnDataInt(const char *value, Uint32 type,
                                        Uint32 len) {
  Uint32 *entry = ColumnEntry(m_slot);
  entry[0] = len;
  if (value == nullptr) {
    entry[1] = 0;                      // value address not set
    entry[2] = 1;                      // isNULL
    entry[3] = RDRS_UNKNOWN_DATATYPE;  // data type
  } else {
    Uint32 valueAddress = this->writeHeader;
    RS_Status status = Append_cstring(value, len);
    if (unlikely(status.http_code != SUCCESS)) {
      return status;
    }
    entry[1] = valueAddress;  // value address
    entry[2] = 0;             // isNULL
    entry[3] = type;          // data type
  }
  return RS_OK;
}

Uint64 PKRResponse::CurrentVirtualOffset() const {
  if (m_spilled) {
    return static_cast<Uint64>(m_tail_base) + m_tail_off;
  }
  return writeHeader;
}

RS_Status PKRResponse::BeginRawColumn(Uint32 type) {
  const Uint64 offset = CurrentVirtualOffset();
  if (unlikely(offset > 0xFFFFFFFFULL)) {
    return Overflow("raw column start", offset);
  }
  Uint32 *entry = ColumnEntry(m_slot);
  entry[0] = 0;                             // length, set by SetBlobLen
  entry[1] = static_cast<Uint32>(offset);
  entry[2] = 0;                             // not NULL
  entry[3] = type;
  return RS_OK;
}

RS_Status PKRResponse::Spill() {
  if (m_chain == nullptr) {
    return Overflow("spill without a buffer chain", 0);
  }
  Uint32 owner_index = 0;
  RS_Status status = m_chain->take_continuation(&owner_index);
  if (unlikely(status.http_code != SUCCESS)) {
    return status;  // 503, not an overflow
  }
  /* The virtual stream continues where the buffer just filled ended. */
  m_tail_base += m_spilled ? m_tail.size : m_home.size;
  m_tail = m_chain->owner(owner_index);
  m_tail_off = 0;
  m_spilled = true;
  return RS_OK;
}

RS_Status PKRResponse::AppendRawWithSpill(const char *src, Uint32 len) {
  Uint32 left = len;
  while (left > 0) {
    char *dst;
    Uint32 space;
    if (m_spilled) {
      dst = m_tail.buffer + m_tail_off;
      space = m_tail.size - m_tail_off;
    } else {
      dst = m_home.buffer + writeHeader;
      space = m_home.size - writeHeader;
    }
    const Uint32 take = left < space ? left : space;
    if (take > 0) {
      memcpy(dst, src, take);
      src += take;
      left -= take;
      if (m_spilled) {
        m_tail_off += take;
      } else {
        writeHeader += take;
      }
    }
    if (left > 0) {
      /* The current buffer is full to its last byte; continue in the next
       * one. Filling to the last byte is what lets the reader derive the
       * segments from the offset, the length and the chain alone. */
      RS_Status status = Spill();
      if (unlikely(status.http_code != SUCCESS)) {
        return status;
      }
    }
  }
  return RS_OK;
}

char *PKRResponse::GetResponseBuffer() {
  return m_home.buffer;
}

Uint32 PKRResponse::GetMaxCapacity() const {
  return m_home.size;
}

Uint32 PKRResponse::GetRemainingCapacity() const {
  return GetMaxCapacity() - GetWriteHeader();
}

Uint32 PKRResponse::GetWriteHeader() const {
  return this->writeHeader;
}

void *PKRResponse::GetWritePointer() {
  return m_home.buffer + writeHeader;
}

void PKRResponse::AdvanceWritePointer(Uint32 add) {
  writeHeader += add;
}

RS_Status PKRResponse::Append_bin(const char *buffer, Uint32 value_len,
                                  Uint32 type) {
  if (unlikely(value_len + 1 > GetRemainingCapacity())) {
    return Overflow("binary value", static_cast<Uint64>(value_len) + 1);
  }
  return SetColumnData(buffer, type, value_len);
}

RS_Status PKRResponse::Append_i8(Int8 num) {
  return Append_i64(num);
}

RS_Status PKRResponse::Append_iu8(Uint8 num) {
  return Append_iu64(num);
}

RS_Status PKRResponse::Append_i16(Int16 num) {
  return Append_i64(num);
}

RS_Status PKRResponse::Append_iu16(Uint16 num) {
  return Append_iu64(num);
}

RS_Status PKRResponse::Append_i24(int num) {
  return Append_i64(num);
}

RS_Status PKRResponse::Append_iu24(Uint32 num) {
  return Append_iu64(num);
}

RS_Status PKRResponse::Append_iu32(Uint32 num) {
  return Append_iu64(num);
}

RS_Status PKRResponse::Append_i32(Int32 num) {
  return Append_i64(num);
}

namespace {
/*
 * Writes to buf, which must hold FLOATING_POINT_BUFFER + 1 bytes, the text
 * MySQL's SELECT returns for a DOUBLE or FLOAT column
 * (Protocol_text::store_double / store_float): the shortest text that
 * reads back as the same double, and 6 significant digits for a float.
 * Returns its length. my_gcvt() prints "0" for NaN and infinity, so those
 * are printed with "%g" ("inf", "-inf", "nan").
 */
size_t floating_point_text(double num, my_gcvt_arg_type type, char *buf) {
  if (!std::isfinite(num)) {
    return static_cast<size_t>(
        snprintf(buf, FLOATING_POINT_BUFFER + 1, "%g", num));
  }
  return my_gcvt(num, type, FLOATING_POINT_BUFFER, buf, nullptr);
}
}  // namespace

RS_Status PKRResponse::Append_f32(float num) {
  char text[FLOATING_POINT_BUFFER + 1];
  size_t len = floating_point_text(num, MY_GCVT_ARG_FLOAT, text);
  return this->SetColumnData(text, RDRS_FLOAT_DATATYPE, len);
}

RS_Status PKRResponse::Append_d64(double num) {
  char text[FLOATING_POINT_BUFFER + 1];
  size_t len = floating_point_text(num, MY_GCVT_ARG_DOUBLE, text);
  return this->SetColumnData(text, RDRS_FLOAT_DATATYPE, len);
}

RS_Status PKRResponse::Append_datetime2(const unsigned char *bin,
                                        Uint32 precision) {
  longlong numericDate = my_datetime_packed_from_binary(bin, precision);
  MYSQL_TIME lTime;
  TIME_from_longlong_datetime_packed(&lTime, numericDate);
  char to[MAX_DATE_STRING_REP_LENGTH];
  int len = my_TIME_to_str(lTime, to, precision);
  return this->SetColumnData(to, RDRS_DATETIME_DATATYPE, len);
}

RS_Status PKRResponse::Append_time2(const unsigned char *bin,
                                    Uint32 precision) {
  longlong numericTime = my_time_packed_from_binary(bin, precision);
  MYSQL_TIME lTime;
  TIME_from_longlong_time_packed(&lTime, numericTime);
  char to[MAX_DATE_STRING_REP_LENGTH];
  int len = my_TIME_to_str(lTime, to, precision);
  return this->SetColumnData(to, RDRS_DATETIME_DATATYPE, len);
}

RS_Status PKRResponse::Append_decimal(const void *bin, int bin_len,
                                      int precision, int scale) {
  char decStr[DECIMAL_MAX_STR_LEN_IN_BYTES];
  int ret = decimal_bin2str(bin, bin_len, precision, scale, decStr,
                            DECIMAL_MAX_STR_LEN_IN_BYTES);
  if (unlikely(ret != E_DEC_OK)) {
    return RS_SERVER_ERROR(
      std::string(rdrsErrorMessage(ERROR_INVALID_COLUMN_DATA)) +
      std::string(" Invalid decimal, error ") + std::to_string(ret));
  }
  return this->SetColumnData(decStr, RDRS_FLOAT_DATATYPE, strlen(decStr));
}

RS_Status PKRResponse::Append_iu64(Uint64 num) {
  char text[20];  // UINT64_MAX is 20 digits
  const std::to_chars_result end =
      std::to_chars(text, text + sizeof(text), num);
  return this->SetColumnData(text, RDRS_INTEGER_DATATYPE, end.ptr - text);
}

RS_Status PKRResponse::Append_i64(Int64 num) {
  char text[20];  // INT64_MIN is 20 characters with its sign
  const std::to_chars_result end =
      std::to_chars(text, text + sizeof(text), num);
  return this->SetColumnData(text, RDRS_INTEGER_DATATYPE, end.ptr - text);
}

/* True when every byte is printable ASCII that JSON does not escape
 * (0x20..0x7f except '"' and '\\'). For an ASCII-based charset such a value
 * is already well-formed utf8mb4 and escape_string leaves it unchanged, so
 * the conversion and escaping can be skipped. Branch-free so it vectorizes. */
static inline bool is_plain_json_ascii(const char *buff, Uint32 len) {
  const unsigned char *p = reinterpret_cast<const unsigned char *>(buff);
  unsigned bad = 0;
  for (Uint32 i = 0; i < len; i++) {
    const unsigned c = p[i];
    bad |= (c < 0x20) | (c >= 0x80) | (c == '"') | (c == '\\');
  }
  return bad == 0;
}

/* Length after Append_char's trailing-space trim; a value of spaces only
 * trims to empty, as MySQL returns it. */
static inline Uint32 trimmed_len(const char *buff, Uint32 len) {
  Uint32 end = len;
  while (end > 0 && buff[end - 1] == ' ') end--;
  return end;
}

/* The common case of FormatChar/Append_char: plain ASCII in an ASCII-based
 * charset. Returns false when the general path is needed. */
static inline bool plain_ascii_char(const char *fromBuff, Uint32 fromBuffLen,
                                    const CHARSET_INFO *fromCS,
                                    bool trimSpaces, Uint32 *outLen) {
  if (!my_charset_is_ascii_based(fromCS) ||
      !is_plain_json_ascii(fromBuff, fromBuffLen)) {
    return false;
  }
  *outLen = trimSpaces ? trimmed_len(fromBuff, fromBuffLen) : fromBuffLen;
  return true;
}

namespace {
/* utf8mb4 bytes Append_char converts at a time, on the stack. Several
 * characters long, so well_formed_copy_nchars() tells a character cut at
 * the end of the chunk from a malformed one. */
constexpr Uint32 CHAR_CONVERSION_CHUNK = 4096;

/* A value with bytes at error_pos that are not valid in from_cs or have
 * no utf8mb4 form. */
RS_Status invalid_string(const char *error_pos, const char *from_end,
                         CHARSET_INFO *from_cs) {
  char printable_buff[32];
  convert_to_printable(printable_buff,
                       sizeof(printable_buff),
                       error_pos,
                       from_end - error_pos,
                       from_cs,
                       6);
  return RS_SERVER_ERROR(
    std::string(rdrsErrorMessage(ERROR_INVALID_COLUMN_DATA)) +
    std::string(" Invalid string: ") +
    std::string(printable_buff));
}

RS_Status buffer_too_small(Uint64 buffer_size, Uint64 bytes_left) {
  return RS_SERVER_ERROR(
    std::string(rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)) +
    std::string(" Buffer size: ") +
    std::to_string(buffer_size) +
    std::string(". Bytes left to copy: ") +
    std::to_string(bytes_left));
}
}  // namespace

RS_Status PKRResponse::FormatChar(const char *fromBuff, Uint32 fromBuffLen,
                                  CHARSET_INFO *fromCS, std::string &out) {
  Uint32 plainLen;
  if (likely(plain_ascii_char(fromBuff, fromBuffLen, fromCS, false,
                              &plainLen))) {
    out.assign(fromBuff, plainLen);
    return RS_OK;
  }
  //  from_buffer -> printable string  -> escaped string
  // allocate a buffer large enough to hold the formatted string
  const CHARSET_INFO* toCS = &my_charset_utf8mb4_bin;
  Uint64 estimated_bytes =
    (fromBuffLen / fromCS->mbminlen + 1) * toCS->mbmaxlen + 1;
  estimated_bytes = std::min(estimated_bytes, static_cast<Uint64>(UINT_MAX32));
  /* A TEXT value can make this large (RONDB-1144), so a failed allocation
   * is an error status, not an exception. */
  std::unique_ptr<char[]> tempBuff(new (std::nothrow) char[estimated_bytes]);
  if (unlikely(tempBuff == nullptr)) {
    return RS_SERVER_ERROR(std::string(
      rdrsErrorMessage(ERROR_MEMORY_ALLOCATION_FAILURE)));
  }
  const char *well_formed_error_pos = nullptr;
  const char *cannot_convert_error_pos = nullptr;
  const char *from_end_pos = nullptr;
  const char *error_pos = nullptr;
  size_t bytesFormed = well_formed_copy_nchars(toCS,
                                               tempBuff.get(),
                                               estimated_bytes,
                                               fromCS,
                                               fromBuff,
                                               fromBuffLen,
                                               UINT32_MAX,
                                               &well_formed_error_pos,
                                               &cannot_convert_error_pos,
                                               &from_end_pos);
  error_pos = well_formed_error_pos ?
    well_formed_error_pos : cannot_convert_error_pos;
  if (unlikely(error_pos)) {
    return invalid_string(error_pos, fromBuff + fromBuffLen, fromCS);
  } else if (unlikely(from_end_pos < fromBuff + fromBuffLen)) {
    /*
      result is longer than UINT_MAX32 and doesn't fit into String
    */
    return buffer_too_small(estimated_bytes,
                            (fromBuff + fromBuffLen) - from_end_pos);
  }
  out = escape_string(std::string(tempBuff.get(), bytesFormed));
  return RS_OK;
}

RS_Status PKRResponse::Append_char(const char *fromBuff,
                                   Uint32 fromBuffLen,
                                   CHARSET_INFO *fromCS,
                                   bool trimSpaces) {
  Uint32 plainLen;
  if (likely(plain_ascii_char(fromBuff, fromBuffLen, fromCS, trimSpaces,
                              &plainLen))) {
    // +1 for null terminator
    if (unlikely((plainLen + 1) > GetRemainingCapacity())) {
      return Overflow("character value", plainLen + 1);
    }
    return this->SetColumnData(fromBuff, RDRS_STRING_DATATYPE, plainLen);
  }
  /* Converted a chunk at a time on the stack and escaped straight into the
   * response buffer, so the value is not copied anywhere else. A piece is
   * written only if it fits with a NUL after it; len counts on past that,
   * so an overflow reports the whole size. Trailing spaces of a CHAR value
   * are held back and dropped at the end: only the trimmed value has to
   * fit. */
  const Uint64 remaining = GetRemainingCapacity();
  char *dst = m_home.buffer + writeHeader;
  Uint64 len = 0;
  Uint64 held_spaces = 0;
  char chunk[CHAR_CONVERSION_CHUNK];
  const char *from = fromBuff;
  const char *from_end = fromBuff + fromBuffLen;
  while (from < from_end) {
    const char *well_formed_error_pos = nullptr;
    const char *cannot_convert_error_pos = nullptr;
    const char *from_end_pos = nullptr;
    size_t converted = well_formed_copy_nchars(&my_charset_utf8mb4_bin,
                                               chunk,
                                               sizeof(chunk),
                                               fromCS,
                                               from,
                                               from_end - from,
                                               UINT32_MAX,
                                               &well_formed_error_pos,
                                               &cannot_convert_error_pos,
                                               &from_end_pos);
    const char *error_pos = well_formed_error_pos ?
      well_formed_error_pos : cannot_convert_error_pos;
    if (unlikely(error_pos)) {
      return invalid_string(error_pos, from_end, fromCS);
    }
    if (unlikely(from_end_pos == from)) {
      // an incomplete character at the end of the value
      return buffer_too_small(sizeof(chunk), from_end - from);
    }
    for (size_t i = 0; i < converted; i++) {
      if (trimSpaces && chunk[i] == ' ') {
        held_spaces++;
        continue;
      }
      if (held_spaces > 0) {
        if (len + held_spaces < remaining) {
          memset(dst + len, ' ', held_spaces);
        }
        len += held_spaces;
        held_spaces = 0;
      }
      char escaped[6];
      size_t escaped_len = escape_char(chunk[i], escaped);
      if (len + escaped_len < remaining) {
        memcpy(dst + len, escaped, escaped_len);
      }
      len += escaped_len;
    }
    from = from_end_pos;
  }
  // +1 for null terminator
  if (unlikely(len + 1 > remaining)) {
    return Overflow("character value", len + 1);
  }
  dst[len] = '\0';
  Uint32 *entry = ColumnEntry(m_slot);
  entry[0] = static_cast<Uint32>(len);
  entry[1] = writeHeader;
  entry[2] = 0;
  entry[3] = RDRS_STRING_DATATYPE;
  writeHeader += static_cast<Uint32>(len) + 1;
  return RS_OK;
}
