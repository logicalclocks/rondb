/*
 * Copyright (C) 2026 Hopsworks AB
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

/*
 * RONDB-1172: the text the pk-read path writes for DATETIME, TIME, DECIMAL,
 * integer and CHAR/VARCHAR columns, and that writing it calls operator new
 * nowhere. The expected strings are literals: what MySQL's SELECT returns,
 * JSON-escaped. Cluster-free.
 */

#include <gtest/gtest.h>

#include <NdbMutex.h>
#include <decimal.h>
#include <decimal_utils.hpp>
#include <my_time.h>
#include <mysql/strings/m_ctype.h>

#include <atomic>
#include <cstdint>
#include <cstdlib>
#include <cstring>
#include <functional>
#include <iterator>
#include <limits>
#include <new>
#include <string>
#include <vector>

#include "db_operations/pk/pkr_response.hpp"
#include "mystring.hpp"
#include "rdrs_const.h"

/* Owned by main.cc in the server binary; test binaries provide their own
 * (same pattern as error_handling_test.cpp). */
NdbMutex *globalConfigsMutex = nullptr;

namespace {

constexpr Uint32 kBufferSize = 64 * 1024;

/* A one-column response over its own buffer, for one append. */
struct OneColumn {
  std::vector<char> storage;
  RS_Buffer view;
  PKRResponse resp;

  explicit OneColumn(Uint32 size = kBufferSize)
      : storage(size), view{storage.data(), size}, resp(view, nullptr, 0) {
    EXPECT_EQ(resp.SetNoOfColumns(1).http_code, SUCCESS);
    resp.SetSlot(0);
  }

  /* The value written to the column, from its column table entry (length,
   * address). */
  std::string text() const {
    const Uint32 *hdr = reinterpret_cast<const Uint32 *>(storage.data());
    const Uint32 *table = reinterpret_cast<const Uint32 *>(
        storage.data() + hdr[PK_RESP_COLS_IDX]);
    return std::string(storage.data() + table[1 + 1], table[1 + 0]);
  }
};

template <typename Append>
std::string append_text(Append append) {
  OneColumn col;
  RS_Status status = append(col.resp);
  EXPECT_EQ(status.http_code, SUCCESS) << status.message;
  return col.text();
}

std::vector<unsigned char> datetime2_bin(const MYSQL_TIME &t,
                                         unsigned int dec) {
  std::vector<unsigned char> bin(8);
  my_datetime_packed_to_binary(TIME_to_longlong_datetime_packed(t),
                               bin.data(), dec);
  return bin;
}

std::vector<unsigned char> time2_bin(const MYSQL_TIME &t, unsigned int dec) {
  std::vector<unsigned char> bin(6);
  my_time_packed_to_binary(TIME_to_longlong_time_packed(t), bin.data(), dec);
  return bin;
}

MYSQL_TIME datetime(unsigned int year, unsigned int month, unsigned int day,
                    unsigned int hour, unsigned int minute,
                    unsigned int second, unsigned long micro) {
  MYSQL_TIME t{};
  t.year = year;
  t.month = month;
  t.day = day;
  t.hour = hour;
  t.minute = minute;
  t.second = second;
  t.second_part = micro;
  t.time_type = MYSQL_TIMESTAMP_DATETIME;
  return t;
}

MYSQL_TIME time_of(bool neg, unsigned int hour, unsigned int minute,
                   unsigned int second, unsigned long micro) {
  MYSQL_TIME t{};
  t.neg = neg;
  t.hour = hour;
  t.minute = minute;
  t.second = second;
  t.second_part = micro;
  t.time_type = MYSQL_TIMESTAMP_TIME;
  return t;
}

std::vector<unsigned char> decimal_bin(const char *text, int precision,
                                       int scale) {
  std::vector<unsigned char> bin(decimal_bin_size(precision, scale));
  EXPECT_EQ(decimal_str2bin(text, static_cast<int>(strlen(text)), precision,
                            scale, bin.data(), static_cast<int>(bin.size())),
            E_DEC_OK);
  return bin;
}

std::string char_text(const std::string &value, CHARSET_INFO *cs,
                      bool trim) {
  return append_text([&](PKRResponse &r) {
    return r.Append_char(value.data(), static_cast<Uint32>(value.size()), cs,
                         trim);
  });
}

/* Calls of the replaced global operator new below, in the whole binary. */
std::atomic<uint64_t> g_heap_allocations{0};

}  // namespace

void *operator new(std::size_t size) {
  g_heap_allocations.fetch_add(1, std::memory_order_relaxed);
  if (void *p = std::malloc(size == 0 ? 1 : size)) {
    return p;
  }
  throw std::bad_alloc();
}

void operator delete(void *p) noexcept { std::free(p); }

void operator delete(void *p, std::size_t) noexcept { std::free(p); }

TEST(PkrAppendTest, DatetimeMatchesSelectText) {
  struct Case {
    MYSQL_TIME value;
    unsigned int dec;
    const char *text;
  };
  const Case cases[] = {
    {datetime(2026, 12, 9, 10, 32, 4, 0), 0, "2026-12-09 10:32:04"},
    {datetime(2026, 12, 9, 10, 32, 4, 120000), 3, "2026-12-09 10:32:04.120"},
    {datetime(2026, 12, 9, 10, 32, 4, 123456), 6,
     "2026-12-09 10:32:04.123456"},
    {datetime(1000, 1, 1, 0, 0, 0, 1), 6, "1000-01-01 00:00:00.000001"},
    {datetime(9999, 12, 31, 23, 59, 59, 999999), 6,
     "9999-12-31 23:59:59.999999"},
  };
  for (const Case &c : cases) {
    std::vector<unsigned char> bin = datetime2_bin(c.value, c.dec);
    EXPECT_EQ(append_text([&](PKRResponse &r) {
                return r.Append_datetime2(bin.data(), c.dec);
              }),
              c.text);
  }
}

TEST(PkrAppendTest, TimeMatchesSelectText) {
  struct Case {
    MYSQL_TIME value;
    unsigned int dec;
    const char *text;
  };
  const Case cases[] = {
    {time_of(false, 838, 59, 59, 0), 0, "838:59:59"},
    {time_of(true, 838, 59, 59, 0), 6, "-838:59:59.000000"},
    {time_of(false, 0, 0, 0, 500000), 1, "00:00:00.5"},
    {time_of(true, 1, 2, 3, 456789), 6, "-01:02:03.456789"},
  };
  for (const Case &c : cases) {
    std::vector<unsigned char> bin = time2_bin(c.value, c.dec);
    EXPECT_EQ(append_text([&](PKRResponse &r) {
                return r.Append_time2(bin.data(), c.dec);
              }),
              c.text);
  }
}

TEST(PkrAppendTest, DecimalMatchesSelectText) {
  struct Case {
    const char *value;
    int precision;
    int scale;
    const char *text;
  };
  const Case cases[] = {
    {"12345678901234567890123456789012345.123456789012345678901234567890",
     65, 30,
     "12345678901234567890123456789012345.123456789012345678901234567890"},
    {"-0.5", 5, 1, "-0.5"},
    {"1234.5", 10, 2, "1234.50"},
    {"0", 10, 0, "0"},
  };
  for (const Case &c : cases) {
    std::vector<unsigned char> bin =
        decimal_bin(c.value, c.precision, c.scale);
    EXPECT_EQ(append_text([&](PKRResponse &r) {
                return r.Append_decimal(bin.data(),
                                        static_cast<int>(bin.size()),
                                        c.precision, c.scale);
              }),
              c.text);
  }
}

TEST(PkrAppendTest, DecimalThatDoesNotConvertIsAnError) {
  /* DECIMAL(18,0) is two 4-byte groups of 9 digits. All bytes 0xff give a
   * group of 2147483647, above 999999999, which bin2decimal() rejects. */
  std::vector<unsigned char> bin(decimal_bin_size(18, 0), 0xff);
  OneColumn col;
  RS_Status status = col.resp.Append_decimal(
      bin.data(), static_cast<int>(bin.size()), 18, 0);
  EXPECT_NE(status.http_code, SUCCESS);
  EXPECT_FALSE(col.resp.Overflowed());
}

TEST(PkrAppendTest, IntegersMatchSelectText) {
  const Int64 int64_min = std::numeric_limits<Int64>::min();
  const Int64 int64_max = std::numeric_limits<Int64>::max();
  const Uint64 uint64_max = std::numeric_limits<Uint64>::max();
  EXPECT_EQ(
      append_text([&](PKRResponse &r) { return r.Append_i64(int64_min); }),
      "-9223372036854775808");
  EXPECT_EQ(
      append_text([&](PKRResponse &r) { return r.Append_i64(int64_max); }),
      "9223372036854775807");
  EXPECT_EQ(
      append_text([&](PKRResponse &r) { return r.Append_iu64(uint64_max); }),
      "18446744073709551615");
  EXPECT_EQ(append_text([](PKRResponse &r) { return r.Append_i64(0); }), "0");
  EXPECT_EQ(append_text([](PKRResponse &r) { return r.Append_i8(-128); }),
            "-128");
  EXPECT_EQ(append_text([](PKRResponse &r) {
              return r.Append_iu32(4294967295U);
            }),
            "4294967295");
}

TEST(PkrAppendTest, CharIsUtf8AndJsonEscaped) {
  CHARSET_INFO *utf8mb4 = &my_charset_utf8mb4_bin;
  CHARSET_INFO *latin1 = &my_charset_latin1;
  EXPECT_EQ(char_text("hello", utf8mb4, false), "hello");
  EXPECT_EQ(char_text("", utf8mb4, false), "");
  EXPECT_EQ(char_text("\xe8\xbf\x99\xe6\x98\xaf", utf8mb4, false),
            "\xe8\xbf\x99\xe6\x98\xaf");
  // latin1 e-acute (0xe9) becomes its two UTF-8 bytes
  EXPECT_EQ(char_text("caf\xe9", latin1, false), "caf\xc3\xa9");
  /* Every escape class: quote, backslash, the five named controls, other
   * controls as \u00XX, and DEL and non-ASCII as they are. */
  const std::string raw = "q\"b\\b\bf\fn\nr\rt\tc\x01\x1f" "d\x7f";
  const std::string json =
      "q\\\"b\\\\b\\bf\\fn\\nr\\rt\\tc\\u0001\\u001f" "d\x7f";
  EXPECT_EQ(char_text(raw, utf8mb4, false), json);
  EXPECT_EQ(char_text(raw, latin1, false), json);
  EXPECT_EQ(escape_string(raw), json);
  EXPECT_EQ(char_text(std::string("\0", 1), utf8mb4, false), "\\u0000");
}

TEST(PkrAppendTest, CharTrimsTrailingSpacesOnly) {
  CHARSET_INFO *latin1 = &my_charset_latin1;
  EXPECT_EQ(char_text("abc   ", latin1, true), "abc");
  EXPECT_EQ(char_text("  a b  ", latin1, true), "  a b");
  EXPECT_EQ(char_text("a\n  ", latin1, true), "a\\n");
  EXPECT_EQ(char_text("abc   ", latin1, false), "abc   ");
  // a CHAR holding '' is stored as spaces only; SELECT returns ''
  EXPECT_EQ(char_text("     ", latin1, true), "");
  EXPECT_EQ(char_text("     ", latin1, false), "     ");
}

TEST(PkrAppendTest, LongCharCrossesConversionChunks) {
  CHARSET_INFO *utf8mb4 = &my_charset_utf8mb4_bin;
  CHARSET_INFO *latin1 = &my_charset_latin1;
  /* A 3-byte character on every byte offset around 4096, where one stack
   * chunk of conversion ends. */
  for (size_t prefix = 4090; prefix <= 4097; prefix++) {
    const std::string value =
        std::string(prefix, 'a') + "\xe4\xb8\xad" + std::string(5000, 'b');
    EXPECT_EQ(char_text(value, utf8mb4, false), value) << "prefix " << prefix;
  }
  // 9000 latin1 bytes that each convert to 2 UTF-8 bytes
  std::string utf8;
  for (int i = 0; i < 9000; i++) {
    utf8 += "\xc3\xa9";
  }
  EXPECT_EQ(char_text(std::string(9000, '\xe9'), latin1, false), utf8);
}

TEST(PkrAppendTest, CharWithInvalidBytesIsAnError) {
  CHARSET_INFO *utf8mb4 = &my_charset_utf8mb4_bin;
  for (const std::string &value :
       {std::string("ok\xff"), std::string(5000, 'a') + "\xc3\x28",
        std::string("\xe4\xb8")}) {
    OneColumn col;
    RS_Status status = col.resp.Append_char(
        value.data(), static_cast<Uint32>(value.size()), utf8mb4, false);
    EXPECT_NE(status.http_code, SUCCESS) << value.size();
    EXPECT_FALSE(col.resp.Overflowed()) << value.size();
  }
  /* A converting charset: one UTF-32 character and two bytes of an
   * incomplete one. well_formed_copy_nchars() stops there without an error
   * position; it is the buffer-too-small error, as before. */
  const std::string utf32("\0\0\0a\0\0", 6);
  OneColumn col;
  RS_Status status =
      col.resp.Append_char(utf32.data(), static_cast<Uint32>(utf32.size()),
                           &my_charset_utf32_unicode_ci, false);
  EXPECT_NE(status.http_code, SUCCESS);
  EXPECT_FALSE(col.resp.Overflowed());
  EXPECT_NE(strstr(status.message,
                   rdrsErrorMessage(ERROR_PROGRAMMING_BUFFER_TOO_SMALL)),
            nullptr)
      << status.message;
}

TEST(PkrAppendTest, CharThatDoesNotFitOverflows) {
  CHARSET_INFO *latin1 = &my_charset_latin1;
  /* Room for 100 bytes of value: the header, a one-column table, then the
   * value. */
  OneColumn probe;
  const Uint32 used = probe.resp.GetWriteHeader();
  const Uint32 room = 100;

  struct Case {
    std::string value;
    bool trim;
    bool fits;
    const char *what;
  };
  const Case cases[] = {
    {std::string(room - 1, 'x'), false, true, "99 bytes and the NUL"},
    {std::string(room, 'x'), false, false, "100 bytes and the NUL"},
    {std::string(room - 2, 'x') + "\"", false, false,
     "99 bytes that escape to 100"},
    {std::string(room - 1, '\xe9'), false, false,
     "99 latin1 bytes that convert to 198"},
    {std::string(room - 1, 'x') + std::string(50, ' '), true, true,
     "fits once its trailing spaces are trimmed"},
  };
  for (const Case &c : cases) {
    OneColumn col(used + room);
    RS_Status status = col.resp.Append_char(
        c.value.data(), static_cast<Uint32>(c.value.size()), latin1, c.trim);
    if (c.fits) {
      EXPECT_EQ(status.http_code, SUCCESS) << c.what;
      EXPECT_FALSE(col.resp.Overflowed()) << c.what;
      EXPECT_EQ(col.text(), std::string(room - 1, 'x')) << c.what;
    } else {
      EXPECT_NE(status.http_code, SUCCESS) << c.what;
      EXPECT_TRUE(col.resp.Overflowed()) << c.what;
      EXPECT_EQ(col.resp.GetWriteHeader(), used) << c.what;
    }
  }
}

TEST(PkrAppendTest, AppendMakesNoOperatorNewCall) {
  /* Counts operator new only, which is where a std::string temporary's
   * buffer comes from. Values whose text is longer than std::string's
   * inline capacity (15 bytes in libstdc++, 22 in libc++), so the old code
   * allocated for each. */
  const std::vector<unsigned char> dt =
      datetime2_bin(datetime(2026, 12, 9, 10, 32, 4, 123456), 6);
  const std::vector<unsigned char> tm =
      time2_bin(time_of(true, 838, 59, 59, 999999), 6);
  const std::vector<unsigned char> dec = decimal_bin(
      "12345678901234567890123456789012345.123456789012345678901234567890", 65,
      30);
  const std::string latin1_value =
      "caf\xe9 \"quoted\" \\ back\tslash\n and \x01 control" "      ";
  const std::string utf8_value =
      "\xe8\xbf\x99\xe6\x98\xaf\xe4\xb8\x80\xe4\xb8\xaa\xe6\xb5\x8b\xe9\xaa\x8c"
      " \"twenty-four bytes\"";

  struct Append {
    const char *what;
    std::function<RS_Status(PKRResponse &)> append;
  };
  const Append appends[] = {
    {"DATETIME(6)",
     [&](PKRResponse &r) { return r.Append_datetime2(dt.data(), 6); }},
    {"TIME(6)", [&](PKRResponse &r) { return r.Append_time2(tm.data(), 6); }},
    {"DECIMAL(65,30)",
     [&](PKRResponse &r) {
       return r.Append_decimal(dec.data(), static_cast<int>(dec.size()), 65,
                               30);
     }},
    {"BIGINT",
     [](PKRResponse &r) {
       return r.Append_i64(std::numeric_limits<Int64>::min());
     }},
    {"BIGINT UNSIGNED",
     [](PKRResponse &r) {
       return r.Append_iu64(std::numeric_limits<Uint64>::max());
     }},
    {"latin1 CHAR",
     [&](PKRResponse &r) {
       return r.Append_char(latin1_value.data(),
                            static_cast<Uint32>(latin1_value.size()),
                            &my_charset_latin1, true);
     }},
    {"utf8mb4 VARCHAR",
     [&](PKRResponse &r) {
       return r.Append_char(utf8_value.data(),
                            static_cast<Uint32>(utf8_value.size()),
                            &my_charset_utf8mb4_bin, false);
     }},
  };

  std::vector<char> storage(kBufferSize);
  RS_Buffer view{storage.data(), kBufferSize};
  PKRResponse resp(view, nullptr, 0);
  ASSERT_EQ(resp.SetNoOfColumns(std::size(appends)).http_code, SUCCESS);
  Uint32 slot = 0;
  for (const Append &a : appends) {
    resp.SetSlot(slot++);
    uint64_t before = g_heap_allocations.load();
    RS_Status status = a.append(resp);
    uint64_t made = g_heap_allocations.load() - before;
    EXPECT_EQ(status.http_code, SUCCESS) << a.what;
    EXPECT_EQ(made, 0u) << a.what;
  }
}
